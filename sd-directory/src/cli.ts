import { mkdirSync } from 'node:fs';
import { readFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { DirectoryDB } from './db.js';
import { InstanceServer, type DirectoryOps } from './server.js';
import { InstanceLocalDB, PublisherDB } from './standalone-db.js';
import { createStandaloneAdminHandler } from './standalone-server.js';
import { runPublisherRound, syncRulesRound } from './standalone-publisher.js';
import type { GroupRule, Labels } from './types.js';

function loadJson(path: string): any {
  return JSON.parse(readFileSync(path, 'utf8'));
}

function dbPathFromArg(): string {
  const flag = process.argv.find((a) => a.startsWith('--db='));
  if (!flag) throw new Error('缺少 --db=<sqlite 文件路径>');
  return flag.slice('--db='.length);
}

function option(name: string): string | undefined {
  const flag = process.argv.find((a) => a.startsWith(`--${name}=`));
  return flag?.slice(name.length + 3);
}

function mode(): 'shared' | 'standalone' {
  const m = option('mode') ?? 'shared';
  if (m !== 'shared' && m !== 'standalone') throw new Error(`未知模式: ${m}`);
  return m;
}

function print(obj: unknown): void {
  console.log(JSON.stringify(obj, null, 2));
}

async function runInstance(): Promise<void> {
  const instanceId = option('instance');
  const port = Number(option('port') ?? 0);
  if (!instanceId) throw new Error('缺少 --instance=<实例ID>');
  const dbPath = dbPathFromArg();
  mkdirSync(dirname(dbPath), { recursive: true });
  let server: InstanceServer;
  if (mode() === 'standalone') {
    // 独立部署：实例只持有自己的 SQLite 文件，发布端失联也照常服务
    const db = new InstanceLocalDB(dbPath, instanceId);
    server = new InstanceServer(instanceId, db as DirectoryOps, {
      admin: createStandaloneAdminHandler(db),
    });
  } else {
    // 共享库：所有实例与发布端共用同一个 SQLite 文件
    server = new InstanceServer(instanceId, new DirectoryDB(dbPath));
  }
  const actualPort = await server.start(port);
  console.log(`INSTANCE_READY ${instanceId} ${actualPort}`);
  const shutdown = (): void => server.stop();
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

async function runPublisher(): Promise<void> {
  if (mode() === 'standalone') return runStandalonePublisher();
  const dbPath = dbPathFromArg();
  mkdirSync(dirname(dbPath), { recursive: true });
  const db = new DirectoryDB(dbPath);
  const args = process.argv.slice(3).filter((a) => !a.startsWith('--'));
  const cmd = args[0];
  const rest = args.slice(1);
  try {
    switch (cmd) {
      case 'add-rules': {
        const rules = loadJson(rest[0]!) as GroupRule[];
        const v = db.addRuleVersion(rules, option('note'));
        print({ ok: true, ruleVersion: v.version });
        break;
      }
      case 'release': {
        const payload = loadJson(rest[0]!) as { rules: GroupRule[]; batches: string[][]; note?: string };
        const out = db.createRelease(payload);
        print({ ok: true, ...out });
        break;
      }
      case 'pause':
        print({ ok: true, status: db.pauseRelease() });
        break;
      case 'resume':
        print({ ok: true, status: db.resumeRelease() });
        break;
      case 'rollback': {
        const initial = Number(option('initial-drain') ?? 32);
        print({ ok: true, status: db.rollbackRelease(initial) });
        break;
      }
      case 'status':
        print({ ok: true, status: db.releaseStatus() });
        break;
      case 'tick': {
        const n = Number(option('n') ?? 1);
        const actions: string[] = [];
        for (let i = 0; i < n; i++) actions.push(db.tick());
        print({ ok: true, actions, status: db.releaseStatus() });
        break;
      }
      case 'instances':
        print({ ok: true, instances: db.listInstances() });
        break;
      case 'work-log': {
        const releaseId = option('release') ?? db.latestRelease()?.release_id;
        if (!releaseId) throw new Error('没有发布记录');
        const instances = db.listInstances();
        print({
          ok: true,
          releaseId,
          perInstance: instances.map((it) => ({
            instanceId: it.instanceId,
            switch: db.workLogged(releaseId, it.instanceId, 'switch'),
            rollback: db.workLogged(releaseId, it.instanceId, 'rollback'),
          })),
        });
        break;
      }
      default:
        throw new Error(`未知 publisher 命令: ${cmd ?? ''}`);
    }
  } finally {
    db.close();
  }
}

/**
 * 独立部署模式的发布端。每次命令都是独立短进程，状态全在发布端自己的
 * SQLite 文件里；进程被杀后重跑命令即可从断点继续（回执丢失靠重发恢复）。
 */
async function runStandalonePublisher(): Promise<void> {
  const dbPath = dbPathFromArg();
  mkdirSync(dirname(dbPath), { recursive: true });
  const args = process.argv.slice(3).filter((a) => !a.startsWith('--'));
  const cmd = args[0];
  const rest = args.slice(1);
  // 纯读命令用只读连接：即使发布端守护进程正在运行也可安全查询
  if (cmd === 'status' || cmd === 'instances') {
    const ro = new PublisherDB(dbPath, true);
    try {
      if (cmd === 'status') print({ ok: true, status: ro.releaseStatus() });
      else print({ ok: true, instances: ro.listInstances() });
    } finally {
      ro.close();
    }
    return;
  }
  const db = new PublisherDB(dbPath);
  const maxCommands = option('max-commands') ? Number(option('max-commands')) : undefined;
  if (cmd === 'run') {
    // 常驻推进循环：模拟真实部署中的发布端进程；可随时 SIGKILL，重跑即续
    const interval = Number(option('interval') ?? 200);
    console.log('PUBLISHER_RUN_READY');
    let busy = false;
    const timer = setInterval(() => {
      if (busy) return;
      busy = true;
      void runPublisherRound(db, { maxCommands })
        .catch((err) => console.error('round 出错:', (err as Error).message))
        .finally(() => {
          busy = false;
        });
    }, interval);
    const shutdown = (): void => {
      clearInterval(timer);
      db.close();
      process.exit(0);
    };
    process.on('SIGTERM', shutdown);
    process.on('SIGINT', shutdown);
    return; // 常驻，不进入 finally 关闭 db
  }
  try {
    switch (cmd) {
      case 'add-rules': {
        const rules = loadJson(rest[0]!) as GroupRule[];
        const v = db.addRuleVersion(rules, option('note'));
        print({ ok: true, ruleVersion: v.version });
        break;
      }
      case 'add-instance': {
        const instanceId = option('instance');
        const url = option('url');
        if (!instanceId || !url) throw new Error('缺少 --instance=<id> --url=<http://host:port>');
        db.upsertInstance(instanceId, url);
        print({ ok: true, instanceId, url });
        break;
      }
      case 'sync-rules': {
        const actions = await syncRulesRound(db, { onlyInstance: option('instance') });
        print({ ok: true, actions, instances: db.listInstances() });
        break;
      }
      case 'release': {
        const payload = loadJson(rest[0]!) as { rules: GroupRule[]; batches: string[][]; note?: string };
        const out = db.createRelease(payload);
        print({ ok: true, ...out });
        break;
      }
      case 'pause':
        print({ ok: true, status: db.pauseRelease() });
        break;
      case 'resume':
        print({ ok: true, status: db.resumeRelease() });
        break;
      case 'rollback': {
        // 进入 reverting 后立即推进若干回合；--max-commands 可模拟中途被强杀
        const status = db.beginRollback();
        const rounds = Number(option('rounds') ?? 1);
        const actions: string[] = [];
        for (let i = 0; i < rounds; i++) actions.push(...(await runPublisherRound(db, { maxCommands })));
        print({ ok: true, actions, status: db.releaseStatus(status.id) });
        break;
      }
      case 'tick': {
        const n = Number(option('n') ?? 1);
        const actions: string[] = [];
        for (let i = 0; i < n; i++) actions.push(...(await runPublisherRound(db, { maxCommands })));
        print({ ok: true, actions, status: db.releaseStatus() });
        break;
      }
      default:
        throw new Error(`未知 publisher(standalone) 命令: ${cmd ?? ''}`);
    }
  } finally {
    db.close();
  }
}

/**
 * demo-data：把一份本地端点数据文件灌入指定实例。
 * 共享库模式：独立短进程直写共享 SQLite（崩溃不影响数据）。
 * 独立部署模式：每个实例的 SQLite 文件由实例进程独占持有，
 * 一律通过实例的 HTTP API 灌入（--url），不从旁路打开它的数据文件。
 */
async function runDemoData(): Promise<void> {
  const instanceId = option('instance');
  const file = process.argv.slice(3).find((a) => !a.startsWith('--'));
  if (!instanceId || !file) throw new Error('用法: demo-data --db=.. --instance=.. <数据文件>');
  const payload = loadJson(file) as {
    endpoints: Array<{ id: string; address: string; labels: Labels }>;
  };
  if (mode() === 'standalone') {
    const url = option('url');
    if (!url) throw new Error('独立部署模式需要 --url=<实例地址>（通过实例 HTTP API 灌入）');
    let count = 0;
    for (const ep of payload.endpoints) {
      const res = await fetch(`${url}/register`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(ep),
      });
      const json = (await res.json()) as any;
      if (!res.ok || json.ok === false) {
        throw new Error(`登记 ${ep.id} 失败: ${json.error ?? res.status}`);
      }
      count++;
    }
    const state = (await (await fetch(`${url}/state`)).json()) as unknown;
    print({ ok: true, instanceId, registered: count, state });
    return;
  }
  const dbPath = dbPathFromArg();
  const db = new DirectoryDB(dbPath);
  try {
    let count = 0;
    for (const ep of payload.endpoints) {
      db.register(instanceId, ep);
      count++;
    }
    print({ ok: true, instanceId, registered: count, state: db.instanceState(instanceId) });
  } finally {
    db.close();
  }
}

const role = process.argv[2];
if (role === 'instance') {
  await runInstance();
} else if (role === 'publisher') {
  await runPublisher();
} else if (role === 'demo-data') {
  await runDemoData();
} else {
  console.error('用法: cli.ts <instance|publisher|demo-data> [--mode=shared|standalone] ...');
  process.exit(2);
}

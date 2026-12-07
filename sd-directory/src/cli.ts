import { mkdirSync, readFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { DirectoryDB } from './db.js';
import { InstanceServer } from './server.js';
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

function print(obj: unknown): void {
  console.log(JSON.stringify(obj, null, 2));
}

async function runInstance(): Promise<void> {
  const instanceId = option('instance');
  const port = Number(option('port') ?? 0);
  const tickMs = Number(option('tick-ms') ?? 200);
  if (!instanceId) throw new Error('缺少 --instance=<实例ID>');
  const dbPath = dbPathFromArg();
  mkdirSync(dirname(dbPath), { recursive: true });
  const server = new InstanceServer(instanceId, dbPath, tickMs);
  const actualPort = await server.start(port);
  console.log(`INSTANCE_READY ${instanceId} ${actualPort}`);
  const shutdown = (): void => server.stop();
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

/**
 * 控制端常驻节拍进程：只跑批次栅栏（放行/收尾/暂停闸门）。
 * 实例自确认由各实例进程自己完成；控制端离线（本进程被强杀）不影响已放行批次收尾。
 */
async function runController(): Promise<void> {
  const dbPath = dbPathFromArg();
  mkdirSync(dirname(dbPath), { recursive: true });
  const db = new DirectoryDB(dbPath);
  const interval = Number(option('interval') ?? 200);
  console.log(`CONTROLLER_READY interval=${interval}ms db=${dbPath}`);
  const timer = setInterval(() => {
    try {
      const action = db.tick();
      if (process.env.SD_CONTROLLER_VERBOSE === '1') console.log(`[controller] ${action}`);
    } catch (err) {
      console.error('[controller] tick 出错:', (err as Error).message);
    }
  }, interval);
  const stop = (): void => {
    clearInterval(timer);
    db.close();
    process.exit(0);
  };
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
}

function runPublisher(): void {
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
      case 'confirmations': {
        // 查看目标实例自确认审计：每条确认的 confirmed_by 必须等于实例自己
        const releaseId = option('release') ?? db.latestRelease()?.release_id;
        if (!releaseId) throw new Error('没有发布记录');
        print({ ok: true, releaseId, confirmations: db.listConfirmations(releaseId) });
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
 * demo-data：把一份本地端点数据文件灌入指定实例（独立短进程，崩溃不影响数据）
 */
function runDemoData(): void {
  const dbPath = dbPathFromArg();
  const instanceId = option('instance');
  const file = process.argv.slice(3).find((a) => !a.startsWith('--'));
  if (!instanceId || !file) throw new Error('用法: demo-data --db=.. --instance=.. <数据文件>');
  const db = new DirectoryDB(dbPath);
  try {
    const payload = loadJson(file) as {
      endpoints: Array<{ id: string; address: string; labels: Labels }>;
    };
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
} else if (role === 'controller') {
  await runController();
} else if (role === 'publisher') {
  runPublisher();
} else if (role === 'demo-data') {
  runDemoData();
} else {
  console.error('用法: cli.ts <instance|controller|publisher|demo-data> ...');
  process.exit(2);
}

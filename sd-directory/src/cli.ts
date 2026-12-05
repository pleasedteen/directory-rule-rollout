import { mkdirSync, readFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { PublisherDB, type SendFn } from './publisher-db.js';
import { InstanceServer } from './server.js';
import type { ActionAck, ActionEnvelope, ActionKind, GroupRule, Labels, ReleaseWork } from './types.js';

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

/** 实例地址配置：{ "inst-a": "http://127.0.0.1:9100", ... } */
function loadInstanceConfig(): Record<string, string> {
  const path = option('config') ?? 'data/instances.json';
  return loadJson(path) as Record<string, string>;
}

/** 把动作信封 POST 给实例并取回提交确认；网络失败抛异常（动作保持 pending 等重发） */
const httpSend: SendFn = async (url: string, env: ActionEnvelope): Promise<ActionAck> => {
  const res = await fetch(`${url}/actions`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(env),
    signal: AbortSignal.timeout(2000),
  });
  const json = (await res.json()) as ActionAck & { error?: string };
  if (!res.ok || json.ok === false) {
    throw new Error(json.error ?? `HTTP ${res.status}`);
  }
  return json;
};

async function runInstance(): Promise<void> {
  const instanceId = option('instance');
  const port = Number(option('port') ?? 0);
  if (!instanceId) throw new Error('缺少 --instance=<实例ID>');
  const dbPath = dbPathFromArg();
  mkdirSync(dirname(dbPath), { recursive: true });
  const server = new InstanceServer(instanceId, dbPath);
  const actualPort = await server.start(port);
  console.log(`INSTANCE_READY ${instanceId} ${actualPort}`);
  const shutdown = (): void => server.stop();
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

function openPublisher(): PublisherDB {
  const dbPath = dbPathFromArg();
  mkdirSync(dirname(dbPath), { recursive: true });
  const db = new PublisherDB(dbPath);
  db.syncInstances(loadInstanceConfig());
  return db;
}

async function runPublisher(): Promise<void> {
  const db = openPublisher();
  const args = process.argv.slice(3).filter((a) => !a.startsWith('--'));
  const cmd = args[0];
  const rest = args.slice(1);
  const crashAfterAcks = Number(option('crash-after-acks') ?? 0);
  if (crashAfterAcks > 0) db.crashAfterAcks = crashAfterAcks;
  let keepOpen = false; // serve 常驻，不能关闭 DB
  try {
    switch (cmd) {
      case 'add-rules': {
        const rules = loadJson(rest[0]!) as GroupRule[];
        const v = db.addRuleVersion(rules, option('note'));
        print({ ok: true, ruleVersion: v.version });
        break;
      }
      case 'release': {
        const payload = loadJson(rest[0]!) as {
          rules: GroupRule[];
          batches: string[][];
          note?: string;
        };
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
      case 'rollback':
        print({ ok: true, status: db.rollbackRelease() });
        break;
      case 'status':
        print({ ok: true, status: db.releaseStatus() });
        break;
      case 'tick': {
        // 手动跑 N 轮投递（状态机推进 + 动作投递 + 确认落盘）
        const n = Number(option('n') ?? 1);
        const events: string[] = [];
        for (let i = 0; i < n; i++) events.push(...(await db.dispatchOnce(httpSend)));
        print({ ok: true, events, status: db.releaseStatus() });
        break;
      }
      case 'serve': {
        // 发布端常驻进程：周期性从 outbox 投递并推进发布；被强杀后重启本命令即可继续
        const interval = Number(option('interval-ms') ?? 150);
        console.log(`PUBLISHER_READY interval=${interval}ms`);
        const timer = setInterval(() => {
          void db.dispatchOnce(httpSend).catch((err) => {
            console.error('dispatch 出错:', (err as Error).message);
          });
        }, interval);
        keepOpen = true;
        const shutdown = (): void => {
          clearInterval(timer);
          db.close();
          process.exit(0);
        };
        process.on('SIGTERM', shutdown);
        process.on('SIGINT', shutdown);
        return;
      }
      case 'instances':
        print({ ok: true, instances: db.listInstances() });
        break;
      case 'work-log': {
        // 逐实例拉取重归类进度（实例离线时标注不可达，不影响其他实例）
        const releaseId = option('release') ?? db.latestRelease()?.release_id;
        if (!releaseId) throw new Error('没有发布记录');
        const perInstance = [];
        for (const inst of db.listInstances()) {
          try {
            const res = await fetch(`${inst.url}/release-work?release=${encodeURIComponent(releaseId)}`, {
              signal: AbortSignal.timeout(2000),
            });
            const work = (await res.json()) as ReleaseWork;
            perInstance.push({
              instanceId: inst.instanceId,
              switch: work.switch.logged,
              switchPending: work.switch.pending,
              rollback: work.rollback.logged,
              rollbackPending: work.rollback.pending,
              actions: work.applied.length,
            });
          } catch {
            perInstance.push({ instanceId: inst.instanceId, unreachable: true });
          }
        }
        print({ ok: true, releaseId, perInstance });
        break;
      }
      case 'replay-action': {
        // 重放一条已生成的动作（演示迟到动作不会覆盖后续结果）
        const instanceId = option('instance');
        const kind = option('kind') as ActionKind;
        if (!instanceId || !kind) throw new Error('用法: replay-action --instance=.. --kind=switch|rollback|sync-rules');
        const ack = await db.replayAction(instanceId, kind, httpSend);
        print({ ok: true, ack });
        break;
      }
      default:
        throw new Error(`未知 publisher 命令: ${cmd ?? ''}`);
    }
  } finally {
    if (!keepOpen) db.close();
  }
}

/** demo-data：通过实例的目录接口灌入端点数据（独立短进程，走真实 HTTP 路径） */
async function runDemoData(): Promise<void> {
  const url = option('url');
  const file = process.argv.slice(3).find((a) => !a.startsWith('--'));
  if (!url || !file) throw new Error('用法: demo-data --url=http://127.0.0.1:PORT <数据文件>');
  const payload = loadJson(file) as {
    endpoints: Array<{ id: string; address: string; labels: Labels }>;
  };
  let count = 0;
  for (const ep of payload.endpoints) {
    const res = await fetch(`${url}/register`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(ep),
      signal: AbortSignal.timeout(2000),
    });
    const json = (await res.json()) as { ok?: boolean; error?: string };
    if (!res.ok || json.ok === false) throw new Error(`登记 ${ep.id} 失败: ${json.error ?? res.status}`);
    count++;
  }
  const state = (await (await fetch(`${url}/state`)).json()) as { activeEndpoints: number };
  print({ ok: true, registered: count, state });
}

const role = process.argv[2];
if (role === 'instance') {
  await runInstance();
} else if (role === 'publisher') {
  await runPublisher();
} else if (role === 'demo-data') {
  await runDemoData();
} else {
  console.error('用法: cli.ts <instance|publisher|demo-data> ...');
  process.exit(2);
}

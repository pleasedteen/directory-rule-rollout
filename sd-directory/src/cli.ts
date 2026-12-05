import { mkdirSync, readFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { InstanceLocalStore } from './local-store.js';
import { ReleaseHub } from './hub.js';
import { DirectoryInstance } from './instance-server.js';
import type { GroupRule, Labels } from './types.js';

function loadJson(path: string): any {
  return JSON.parse(readFileSync(path, 'utf8'));
}

function option(name: string): string | undefined {
  const flag = process.argv.find((a) => a.startsWith(`--${name}=`));
  return flag?.slice(name.length + 3);
}

function requireOption(name: string): string {
  const v = option(name);
  if (!v) throw new Error(`缺少 --${name}=<值>`);
  return v;
}

function print(obj: unknown): void {
  console.log(JSON.stringify(obj, null, 2));
}

/**
 * 目录实例进程：本地 SQLite（目录 + 最后生效规则 + 迁移台账）+ 本地 HTTP API
 * + 访问发布状态库 Hub 的节拍。Hub 不可达时所有目录能力照常工作。
 */
async function runInstance(): Promise<void> {
  const instanceId = requireOption('instance');
  const dbPath = requireOption('db');
  const hubUrl = option('hub') ?? 'http://127.0.0.1:9190';
  const port = Number(option('port') ?? 0);
  const tickMs = Number(option('tick-ms') ?? 200);
  const workerEnabled = process.argv.includes('--no-worker') ? false : true;
  mkdirSync(dirname(dbPath), { recursive: true });
  const server = new DirectoryInstance(instanceId, dbPath, hubUrl, tickMs, workerEnabled);
  const actualPort = await server.start(port);
  console.log(`INSTANCE_READY ${instanceId} ${actualPort}`);
  const shutdown = (): void => server.stop();
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

/** 发布状态库服务进程 */
async function runHub(): Promise<void> {
  const dbPath = requireOption('db');
  const port = Number(option('port') ?? 9190);
  const tickMs = Number(option('tick-ms') ?? 200);
  const workerEnabled = !process.argv.includes('--suspend-worker');
  mkdirSync(dirname(dbPath), { recursive: true });
  const hub = new ReleaseHub(dbPath, tickMs, workerEnabled);
  const actualPort = await hub.start(port);
  console.log(`HUB_READY ${actualPort}`);
  const shutdown = (): void => hub.stop();
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

/**
 * init-instance：初始化一个目录实例的本地库——写入初始规则版本与该实例的
 * 40 条端点。这是「已初始化的目录实例」的准备步骤，之后实例进程即使遇到
 * 发布库故障也能凭本地状态独立查组与确认写操作。
 */
function runInitInstance(): void {
  const dbPath = requireOption('db');
  const instanceId = requireOption('instance');
  const rulesFile = requireOption('rules');
  const dataFile = requireOption('data');
  mkdirSync(dirname(dbPath), { recursive: true });
  const store = new InstanceLocalStore(dbPath, instanceId);
  try {
    const rules = loadJson(rulesFile) as GroupRule[];
    const rule = store.addRuleVersion(rules, '初始规则 v1');
    const payload = loadJson(dataFile) as {
      endpoints: Array<{ id: string; address: string; labels: Labels }>;
    };
    let count = 0;
    for (const ep of payload.endpoints) {
      store.register({ id: ep.id, address: ep.address, labels: ep.labels ?? {} });
      count++;
    }
    print({
      ok: true,
      instanceId,
      db: dbPath,
      ruleVersion: rule.version,
      registered: count,
      state: store.instanceState(),
    });
  } finally {
    store.close();
  }
}

/** 发布端短命令：全部通过 Hub HTTP API 操作发布状态库 */
async function runPublisher(): Promise<void> {
  const hubUrl = option('hub') ?? 'http://127.0.0.1:9190';
  const args = process.argv.slice(3).filter((a) => !a.startsWith('--'));
  const cmd = args[0];
  const rest = args.slice(1);
  const base = hubUrl.replace(/\/$/, '');

  async function call<T>(path: string, init?: RequestInit): Promise<T> {
    const res = await fetch(`${base}${path}`, {
      ...init,
      headers: init?.body ? { 'content-type': 'application/json' } : undefined,
    });
    const json = (await res.json()) as any;
    if (!res.ok || json.ok === false) {
      throw new Error(`publisher ${cmd} 失败: HTTP ${res.status} ${json.error ?? ''}`);
    }
    return json as T;
  }

  switch (cmd) {
    case 'add-rules': {
      const rules = loadJson(rest[0]!) as GroupRule[];
      const out = await call<{ ok: true; version: number }>('/rules', {
        method: 'POST',
        body: JSON.stringify({ rules, note: option('note') }),
      });
      print({ ok: true, ruleVersion: out.version });
      break;
    }
    case 'release': {
      const payload = loadJson(rest[0]!) as {
        rules: GroupRule[];
        batches: string[][];
        note?: string;
        baseVersion?: number;
      };
      print(await call('/release', { method: 'POST', body: JSON.stringify(payload) }));
      break;
    }
    case 'pause':
      print(await call('/release/pause', { method: 'POST' }));
      break;
    case 'resume':
      print(await call('/release/resume', { method: 'POST' }));
      break;
    case 'rollback':
      print(await call('/release/rollback', { method: 'POST' }));
      break;
    case 'status':
      print(await call('/release/status'));
      break;
    case 'events':
      print(await call('/events'));
      break;
    case 'tick': {
      const n = Number(option('n') ?? 1);
      const actions: string[] = [];
      let status: unknown;
      for (let i = 0; i < n; i++) {
        const out = await call<{ action: string; status: unknown }>('/tick', { method: 'POST' });
        actions.push(out.action);
        status = out.status;
      }
      print({ ok: true, actions, status });
      break;
    }
    default:
      throw new Error(`未知 publisher 命令: ${cmd ?? ''}`);
  }
}

const role = process.argv[2];
if (role === 'instance') {
  await runInstance();
} else if (role === 'hub') {
  await runHub();
} else if (role === 'init-instance') {
  runInitInstance();
} else if (role === 'publisher') {
  await runPublisher();
} else {
  console.error('用法: cli.ts <hub|instance|init-instance|publisher> ...');
  process.exit(2);
}

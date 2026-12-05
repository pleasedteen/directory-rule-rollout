import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { existsSync, mkdirSync, rmSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { InstanceLocalDB, PublisherDB } from './standalone-db.js';
import type { GroupQueryResult, GroupRule, Labels, StandaloneReleaseStatus } from './types.js';

/**
 * 独立部署模式演示：发布端与每个实例各持自己的 SQLite 文件，
 * 验证 —— 断连照常服务 / 暂停后已开批收尾 / 批次等待确认 / 回退等待确认 /
 * 迟到切换不覆盖回退 / 重启与回执丢失后续跑 / 重复确认一致。
 */
const ROOT = join(import.meta.dirname, '..');
const DATA = join(ROOT, 'data');
const RUN = join(ROOT, 'run', 'standalone');
const PUB_DB = join(RUN, 'publisher.sqlite');
const INSTANCES = ['inst-a', 'inst-b', 'inst-c', 'inst-d'];
const instDbFile = (id: string): string => join(RUN, `${id}.sqlite`);
const BASE_PORT = 9200;
const DEADLINE_MS = 80_000;
const startedAt = Date.now();

const failures: string[] = [];
function check(name: string, cond: boolean, detail = ''): void {
  const tag = cond ? 'PASS' : 'FAIL';
  console.log(`  [${tag}] ${name}${detail ? ` — ${detail}` : ''}`);
  if (!cond) failures.push(name);
}
function elapsed(): string {
  return `${((Date.now() - startedAt) / 1000).toFixed(1)}s`;
}
function heading(text: string): void {
  console.log(`\n=== ${text} (${elapsed()}) ===`);
}

async function http<T>(port: number, path: string, init?: { method?: string; body?: unknown }): Promise<T> {
  const res = await fetch(`http://127.0.0.1:${port}${path}`, {
    method: init?.method ?? 'GET',
    headers: init?.body ? { 'content-type': 'application/json' } : undefined,
    body: init?.body ? JSON.stringify(init.body) : undefined,
  });
  const json = (await res.json()) as any;
  if (!res.ok || json.ok === false) {
    throw new Error(`HTTP ${res.status} ${path}: ${json.error ?? 'unknown error'}`);
  }
  return json as T;
}

interface Proc {
  id: string;
  port: number;
  pid: number;
  proc: ChildProcess;
}

function spawnCli(args: string[], readyMark: string): Promise<Proc> {
  return new Promise((resolve, reject) => {
    const proc = spawn(process.execPath, ['--import', 'tsx', join(ROOT, 'src', 'cli.ts'), ...args], {
      cwd: ROOT,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) reject(new Error(`进程启动超时: ${args.join(' ')}`));
    }, 10_000);
    proc.stdout.on('data', (buf: Buffer) => {
      const line = buf.toString().trim();
      if (line.startsWith(readyMark) && !settled) {
        settled = true;
        clearTimeout(timer);
        const portStr = line.split(' ').pop()!;
        resolve({ id: args.find((a) => a.startsWith('--instance='))?.split('=')[1] ?? 'publisher', port: Number(portStr) || 0, pid: proc.pid!, proc });
      }
      if (line && !line.startsWith(readyMark)) console.log(`  [proc:out] ${line}`);
    });
    proc.stderr.on('data', (buf: Buffer) => {
      const line = buf.toString().trim();
      if (line && !line.includes('ExperimentalWarning') && !line.includes('trace-warnings')) {
        console.log(`  [proc:err] ${line}`);
      }
    });
    proc.on('exit', (code, signal) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error(`进程提前退出 code=${code} signal=${signal}: ${args.join(' ')}`));
      }
    });
  });
}

const startInstance = (id: string, port: number): Promise<Proc> =>
  spawnCli(['instance', '--mode=standalone', `--instance=${id}`, `--db=${instDbFile(id)}`, `--port=${port}`], 'INSTANCE_READY');

const startPublisherDaemon = (interval = 150): Promise<Proc> =>
  spawnCli(['publisher', '--mode=standalone', `--db=${PUB_DB}`, 'run', `--interval=${interval}`], 'PUBLISHER_RUN_READY');

function killHard(p: Proc): void {
  try {
    p.proc.kill('SIGKILL');
  } catch {
    /* 已退出 */
  }
}
async function waitExit(p: Proc): Promise<void> {
  if (p.proc.exitCode === null) await new Promise((res) => p.proc.on('exit', res));
}

/** 发布端命令：每次都是独立短进程（状态全在发布端自己的 SQLite 里） */
function publisher(args: string[]): any {
  const res = spawnSync(
    process.execPath,
    ['--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'publisher', '--mode=standalone', `--db=${PUB_DB}`, ...args],
    { cwd: ROOT },
  );
  if (res.status !== 0) {
    throw new Error(`publisher ${args.join(' ')} 失败: ${res.stderr.toString()}`);
  }
  return JSON.parse(res.stdout.toString());
}

async function waitFor(desc: string, fn: () => boolean, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fn()) return;
    await delay(100);
  }
  throw new Error(`等待超时: ${desc}`);
}

async function main(): Promise<void> {
  console.log('本地服务发现目录 — 独立部署模式（断连 / 批次等待 / 回退）演示');
  console.log(`总时限: 80 秒（安装依赖时间另计），开始于 ${new Date().toISOString()}`);

  // ---------- 0. 清理与准备 ----------
  heading('步骤 0  清理 run/standalone 并准备数据');
  rmSync(RUN, { recursive: true, force: true });
  mkdirSync(RUN, { recursive: true });
  const seed = spawnSync(process.execPath, ['--import', 'tsx', join(ROOT, 'src', 'seed-data.ts')], { cwd: ROOT });
  if (seed.status !== 0) throw new Error(seed.stderr.toString());
  process.stdout.write(seed.stdout);

  // ---------- 1. 发布端写入规则 v1（自己的 SQLite） ----------
  heading('步骤 1  发布端写入规则 v1（发布端自己的 SQLite 文件）');
  const v1 = publisher(['add-rules', join(DATA, 'rules-v1.json'), '--note=初始规则']);
  console.log(`  规则版本 v${v1.ruleVersion} 已提交到 ${PUB_DB}`);

  // ---------- 2. 启动 4 个实例（各自独立的 SQLite 文件） ----------
  heading('步骤 2  启动 4 个目录实例（每个实例一个进程 + 一个自己的 SQLite 文件）');
  const procs = new Map<string, Proc>();
  for (let i = 0; i < INSTANCES.length; i++) {
    const id = INSTANCES[i]!;
    const p = await startInstance(id, BASE_PORT + i);
    procs.set(id, p);
    console.log(`  ${id} 已启动 pid=${p.pid} port=${p.port} db=${instDbFile(id)}`);
  }
  const portOf = (id: string): number => procs.get(id)!.port;
  const dbFiles = [PUB_DB, ...INSTANCES.map(instDbFile)];
  check('发布端与 4 个实例各自持有独立 SQLite 文件',
    dbFiles.every((f) => existsSync(f) && statSync(f).size >= 0) && new Set(dbFiles).size === 5,
    dbFiles.map((f) => f.split('/').pop()).join(', '));

  // ---------- 3. 名册登记 + 规则同步 + 灌数据 ----------
  heading('步骤 3  发布端登记实例名册、同步规则 v1、每实例灌入 40 条登记');
  for (const id of INSTANCES) {
    publisher(['add-instance', `--instance=${id}`, `--url=http://127.0.0.1:${portOf(id)}`]);
  }
  const sync = publisher(['sync-rules']);
  console.log(`  规则同步: ${(sync.actions as string[]).join(', ')}`);
  check('4 个实例都确认同步 v1', (sync.actions as string[]).filter((a) => a.startsWith('synced:') && a.includes('@v1')).length === 4);
  // 独立部署下实例的 SQLite 文件由实例进程独占持有，灌数据走实例 HTTP API
  for (const id of INSTANCES) {
    const r = spawnSync(
      process.execPath,
      ['--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'demo-data', '--mode=standalone',
       `--instance=${id}`, `--url=http://127.0.0.1:${portOf(id)}`, join(DATA, `endpoints-${id}.json`)],
      { cwd: ROOT },
    );
    if (r.status !== 0) throw new Error(r.stderr.toString());
    const out = JSON.parse(r.stdout.toString());
    console.log(`  ${id}: 登记 ${out.registered} 条，活动端点 ${out.state.activeEndpoints}`);
  }

  // ---------- 4. 断连：没有任何发布端进程，实例照常对外服务 ----------
  heading('步骤 4  发布端失联（无任何发布端进程）：实例照常登记/改标/注销/查询');
  // 此刻系统里不存在任何发布端进程，实例完全靠自己的 SQLite 服务。
  // 改标 inst-a-ep-01（seq=1，扫描最前面）使其命中 v1-canary，便于在 32 条检查预算内观察到。
  await http(portOf('inst-a'), '/labels', {
    method: 'POST',
    body: { id: 'inst-a-ep-01', labels: { env: 'canary', zone: 'edge', instance: 'inst-a' } satisfies Labels },
  });
  await http(portOf('inst-a'), '/register', {
    method: 'POST',
    body: { id: 'dc-ep', address: '10.98.0.1:9000', labels: { env: 'canary', zone: 'edge' } },
  });
  await http(portOf('inst-a'), '/deregister', { method: 'POST', body: { id: 'inst-a-ep-02' } });
  console.log('  断连期间已改标 inst-a-ep-01、登记 dc-ep、注销 inst-a-ep-02');
  const stA = await http<{ lastSnapshot: number; activeRuleVersion: number }>(portOf('inst-a'), '/state');
  const q1 = await http<GroupQueryResult>(portOf('inst-a'), '/groups?group=canary&limit=10');
  console.log(`  canary 成员 ${q1.members.length} 条，版本 v${q1.ruleVersion}，快照 #${q1.snapshot}，检查 ${q1.inspected} 条`);
  check('断连期间查询按本地生效规则返回 v1', q1.ruleVersion === 1 && stA.activeRuleVersion === 1);
  check('查询成员与版本属同一快照', q1.snapshot === stA.lastSnapshot,
    `snapshot=${q1.snapshot}, lastSnapshot=${stA.lastSnapshot}`);
  check('断连期间的改标在查询中可见（inst-a-ep-01 命中 canary 且在首位）',
    q1.members.length > 0 && q1.members[0]!.endpointId === 'inst-a-ep-01');
  const epsA4 = await http<{ endpoints: Array<{ id: string; deregisteredAt: string | null }> }>(portOf('inst-a'), '/endpoints');
  check('断连期间的登记/注销已生效（dc-ep 活动、inst-a-ep-02 已注销）',
    epsA4.endpoints.some((e) => e.id === 'dc-ep' && e.deregisteredAt === null) &&
      epsA4.endpoints.find((e) => e.id === 'inst-a-ep-02')!.deregisteredAt !== null);
  check('检查条数 ≤ 返回条数 + 32', q1.inspected <= q1.members.length + 32,
    `inspected=${q1.inspected}, returned=${q1.members.length}`);
  // 只读直连实例自己的 SQLite 复核：HTTP 与库内同快照结果一致
  const instAReader = new InstanceLocalDB(instDbFile('inst-a'), 'inst-a', true);
  const direct = instAReader.queryGroup('inst-a', 'canary', 10);
  check('HTTP 与实例本地库直连同快照结果一致',
    direct.snapshot === q1.snapshot && direct.ruleVersion === q1.ruleVersion &&
      direct.members.length === q1.members.length &&
      direct.members.every((m, i) => m.endpointId === q1.members[i]!.endpointId),
    `direct=#${direct.snapshot}/${direct.members.length}, http=#${q1.snapshot}/${q1.members.length}`);
  instAReader.close();
  const qEmpty = await http<GroupQueryResult>(portOf('inst-b'), '/groups?group=no-such-group&limit=5');
  check('空组查询恰好检查 32 条后停止', qEmpty.inspected === 32 && qEmpty.members.length === 0,
    `inspected=${qEmpty.inspected}`);

  // ---------- 5. 提交发布并立即暂停：暂停态不首发任何命令 ----------
  heading('步骤 5  发布端提交 v2 与两批名单后立即暂停：暂停态 tick 不首发命令');
  const rel = publisher(['release', join(DATA, 'release-v2.json')]);
  const releaseId: string = rel.releaseId;
  console.log(`  发布 ${releaseId} 已创建，目标版本 v${rel.targetVersion}`);
  publisher(['pause']);
  const tickPaused = publisher(['tick']);
  check('暂停态回合空转（paused）', (tickPaused.actions as string[]).join(',') === 'paused',
    (tickPaused.actions as string[]).join(','));
  const pubDb = new PublisherDB(PUB_DB, true);
  const st5 = pubDb.releaseStatus(releaseId)!;
  check('暂停态下未发出任何切换命令（所有实例 attempts=0）',
    st5.batches.every((b) => b.instances.every((i) => i.switchAttempts === 0)));
  check('暂停态下所有实例仍是 v1',
    INSTANCES.every((id) => new InstanceLocalDB(instDbFile(id), id, true).instanceState().activeRuleVersion === 1));

  // ---------- 6. 回执丢失：实例已生效但发布端没收到回执 ----------
  heading('步骤 6  恢复发布后 inst-a/inst-b 回执丢失：实例已生效 v2，发布端视为未确认');
  publisher(['resume']);
  for (const id of ['inst-a', 'inst-b']) {
    await http(portOf(id), '/admin/drop-receipts', { method: 'POST', body: { enabled: true } });
  }
  const tickDrop = publisher(['tick', '--max-commands=2']);
  console.log(`  回合动作: ${(tickDrop.actions as string[]).join(', ')}`);
  check('两条切换命令都因回执丢失记为发送失败',
    (tickDrop.actions as string[]).filter((a) => a.startsWith('send-error:')).length === 2);
  const st6 = pubDb.releaseStatus(releaseId)!;
  check('发布端视角：inst-a/inst-b 仍未确认（attempts=1）',
    st6.batches[0]!.instances.every((i) => i.switchState === 'pending' && i.switchAttempts === 1));
  const instAState6 = new InstanceLocalDB(instDbFile('inst-a'), 'inst-a', true).instanceState();
  check('但实例本地已实际生效 v2 并照常服务（回执丢失不影响实例）',
    instAState6.activeRuleVersion === 2);
  const lostReceiptSnapshot = instAState6.lastSnapshot;
  console.log(`  inst-a 首次生效快照 #${lostReceiptSnapshot}（稍后期望发布端收到同一个）`);

  // ---------- 7. 暂停后已开批收尾：重试拿到与首次一致的回执 ----------
  heading('步骤 7  再次暂停：已开批可收尾（重试已发命令），不开新批、不首发');
  publisher(['pause']);
  for (const id of ['inst-a', 'inst-b']) {
    await http(portOf(id), '/admin/drop-receipts', { method: 'POST', body: { enabled: false } });
  }
  const tickFinish = publisher(['tick']);
  console.log(`  回合动作: ${(tickFinish.actions as string[]).join(', ')}`);
  check('暂停态重试已发命令并确认 inst-a/inst-b',
    (tickFinish.actions as string[]).some((a) => a.startsWith('confirmed:inst-a')) &&
      (tickFinish.actions as string[]).some((a) => a.startsWith('confirmed:inst-b')));
  check('暂停态当前批收尾完成（batch-done:0(paused)）',
    (tickFinish.actions as string[]).some((a) => a === 'batch-done:0(paused)'));
  const st7 = pubDb.releaseStatus(releaseId)!;
  const instAProgress = st7.batches[0]!.instances.find((i) => i.instanceId === 'inst-a')!;
  check('重复确认结果一致：发布端收到的快照与 inst-a 首次生效快照相同',
    instAProgress.switchSnapshot === lostReceiptSnapshot,
    `switchSnapshot=${instAProgress.switchSnapshot}, 首次=${lostReceiptSnapshot}`);
  check('暂停态不开下一批（batch1 未激活，inst-c/inst-d 未收到命令）',
    st7.batches[1]!.state === 'pending' && st7.batches[1]!.activatedAt === null &&
      st7.batches[1]!.instances.every((i) => i.switchAttempts === 0));
  check('inst-c/inst-d 仍是 v1',
    ['inst-c', 'inst-d'].every((id) => new InstanceLocalDB(instDbFile(id), id, true).instanceState().activeRuleVersion === 1));
  const tickPausedAgain = publisher(['tick']);
  check('暂停态再次回合不首发新命令', (tickPausedAgain.actions as string[]).join(',') === 'paused');

  // ---------- 8. 批次等待：强杀 inst-d + 强杀发布端守护进程 ----------
  heading('步骤 8  恢复发布：强杀 inst-d 后批次等待其确认；随后强杀发布端');
  publisher(['resume']);
  const dProc = procs.get('inst-d')!;
  killHard(dProc);
  await waitExit(dProc);
  console.log(`  inst-d(pid=${dProc.pid}) 已被 SIGKILL（第二批将缺一个实例）`);
  let daemon = await startPublisherDaemon();
  console.log(`  发布端守护进程已启动 pid=${daemon.pid}，开始自动推进回合`);
  await waitFor('inst-c 被确认', () => {
    const s = new PublisherDB(PUB_DB, true).releaseStatus(releaseId)!;
    return s.batches[1]!.instances.find((i) => i.instanceId === 'inst-c')!.switchState === 'confirmed';
  });
  await delay(600); // 给守护进程足够时间：inst-d 失联期间批次必须停住
  const st8 = new PublisherDB(PUB_DB, true).releaseStatus(releaseId)!;
  const dProgress = st8.batches[1]!.instances.find((i) => i.instanceId === 'inst-d')!;
  check('批次等待：inst-d 失联时第二批不收尾、发布不完成',
    st8.state === 'running' && st8.batches[1]!.state === 'active' && dProgress.switchState === 'pending');
  check('发布端已对 inst-d 做过失败尝试（attempts ≥ 1，回执/连接丢失可恢复）', dProgress.switchAttempts >= 1);
  killHard(daemon);
  await waitExit(daemon);
  console.log(`  发布端守护进程(pid=${daemon.pid}) 已被 SIGKILL`);
  const st8b = new PublisherDB(PUB_DB, true).releaseStatus(releaseId)!;
  check('发布端被强杀后状态完整保留在库中（仍 running、第二批进行中）',
    st8b.state === 'running' && st8b.currentBatch === 1);

  // ---------- 9. 双双重启：实例用自己的 SQLite 恢复，发布端接着跑到完成 ----------
  heading('步骤 9  inst-d 与发布端双双重启：从各自 SQLite 断点续跑到发布完成');
  const dRestarted = await startInstance('inst-d', dProc.port);
  procs.set('inst-d', dRestarted);
  const dState = await http<{ activeRuleVersion: number; activeEndpoints: number }>(dRestarted.port, '/state');
  check('inst-d 重启后状态从自己的 SQLite 恢复（v1、40 条端点不丢）',
    dState.activeRuleVersion === 1 && dState.activeEndpoints === 40,
    `v${dState.activeRuleVersion}, endpoints=${dState.activeEndpoints}`);
  daemon = await startPublisherDaemon();
  console.log(`  发布端守护进程重启 pid=${daemon.pid}，重发 inst-d 的切换命令`);
  await waitFor('发布完成', () => new PublisherDB(PUB_DB, true).releaseStatus(releaseId)!.state === 'complete');
  check('发布端重启后接着跑：inst-d 确认 v2，发布完成',
    INSTANCES.every((id) => new InstanceLocalDB(instDbFile(id), id, true).instanceState().activeRuleVersion === 2));
  const stamps = new PublisherDB(PUB_DB, true).batchTimestamps(releaseId);
  console.log('  批次时间戳（持久化证据）:');
  for (const s of stamps) console.log(`    批次${s.batchIndex}: state=${s.state}, activated=${s.activatedAt}, done=${s.doneAt}`);
  check('第二批激活不早于第一批收尾（批次栅栏）',
    stamps.length === 2 && stamps[0]!.doneAt !== null && stamps[1]!.activatedAt !== null &&
      stamps[0]!.doneAt! <= stamps[1]!.activatedAt!);
  killHard(daemon);
  await waitExit(daemon);

  // ---------- 10. 完成后查询 + 让实例 worker 消化切换队列 ----------
  heading('步骤 10  完成后查询 inst-c；恢复实例 worker 消化重归类队列（≤32 硬上限）');
  const q2 = await http<GroupQueryResult>(portOf('inst-c'), '/groups?group=canary&limit=8');
  console.log(`  canary 成员 ${q2.members.length} 条，版本 v${q2.ruleVersion}，快照 #${q2.snapshot}，检查 ${q2.inspected} 条`);
  check('查询版本为 v2 且成员均来自 v2 规则', q2.ruleVersion === 2 &&
    q2.members.every((m) => m.matchedRule === 'v2-canary'));
  check('检查条数 ≤ 返回 + 32', q2.inspected <= q2.members.length + 32,
    `inspected=${q2.inspected}, returned=${q2.members.length}`);
  for (const id of INSTANCES) await http(portOf(id), '/worker/resume', { method: 'POST' });
  await waitFor('切换重归类消化到 32 条上限', () =>
    INSTANCES.every((id) => new InstanceLocalDB(instDbFile(id), id, true).workLogged(releaseId, 'switch') === 32));
  for (const id of INSTANCES) await http(portOf(id), '/worker/suspend', { method: 'POST' });
  for (const id of INSTANCES) {
    const n = new InstanceLocalDB(instDbFile(id), id, true).workLogged(releaseId, 'switch');
    check(`${id} 切换重新归类 = ${n}（≤ 32 硬上限）`, n <= 32 && n === 32, `actual=${n}`);
  }

  // ---------- 11. 回退：等待已切换实例确认，发布端中途"被强杀" ----------
  heading('步骤 11  回退：--max-commands=2 模拟发布端中途被强杀，reverting 等待确认');
  const rb = publisher(['rollback', '--max-commands=2']);
  console.log(`  回合动作: ${(rb.actions as string[]).join(', ')}`);
  const st11 = rb.status as StandaloneReleaseStatus;
  check('回退进入 reverting（未全部确认前不是 reverted）', st11.state === 'reverting');
  check('inst-a/inst-b 已确认回退到各自发布前版本 v1',
    ['inst-a', 'inst-b'].every((id) => new InstanceLocalDB(instDbFile(id), id, true).instanceState().activeRuleVersion === 1));
  check('inst-c/inst-d 尚未收到回退命令，仍是 v2（等待后续回合）',
    ['inst-c', 'inst-d'].every((id) => new InstanceLocalDB(instDbFile(id), id, true).instanceState().activeRuleVersion === 2));

  // ---------- 12. 回退期间的目录变更继续有效；重复确认一致 ----------
  heading('步骤 12  reverting 期间目录变更继续有效；重复回退确认返回同一回执');
  await http(portOf('inst-b'), '/register', {
    method: 'POST',
    body: { id: 'reverting-ep', address: '10.97.0.1:9000', labels: { env: 'canary' } },
  });
  await http(portOf('inst-a'), '/labels', {
    method: 'POST',
    body: { id: 'inst-a-ep-03', labels: { region: 'ap', tier: 'std', env: 'prod', zone: 'core', instance: 'inst-a' } satisfies Labels },
  });
  const rulesV1 = JSON.parse(String((await import('node:fs')).readFileSync(join(DATA, 'rules-v1.json')))) as GroupRule[];
  const dupBody = { releaseId, kind: 'rollback', targetVersion: 1, baseVersion: 1, rules: rulesV1 };
  const dup1 = await http<{ snapshot: number; applied: boolean }>(portOf('inst-a'), '/admin/command', { method: 'POST', body: dupBody });
  const dup2 = await http<{ snapshot: number; applied: boolean }>(portOf('inst-a'), '/admin/command', { method: 'POST', body: dupBody });
  check('重复回退确认结果一致（同一快照、去重不重复生效）',
    dup1.applied === false && dup2.applied === false && dup1.snapshot === dup2.snapshot,
    `snapshot=${dup1.snapshot}`);

  // ---------- 13. 发布端"重启"续跑回退到终态 ----------
  heading('步骤 13  发布端重开进程接着跑：inst-c/inst-d 确认后进入 reverted');
  const tickRb = publisher(['tick']);
  console.log(`  回合动作: ${(tickRb.actions as string[]).join(', ')}`);
  check('所有已切换实例确认后发布进入 reverted',
    (tickRb.status as StandaloneReleaseStatus).state === 'reverted');
  check('4 个实例都回到各自的发布前版本 v1',
    INSTANCES.every((id) => new InstanceLocalDB(instDbFile(id), id, true).instanceState().activeRuleVersion === 1));
  const epsB = new InstanceLocalDB(instDbFile('inst-b'), 'inst-b', true).listEndpoints();
  check('reverting 期间登记的 reverting-ep 仍然有效', epsB.some((e) => e.id === 'reverting-ep' && e.deregisteredAt === null));
  const epsA = new InstanceLocalDB(instDbFile('inst-a'), 'inst-a', true).listEndpoints();
  check('断连期间的变更全部保留（dc-ep 活动、inst-a-ep-02 已注销）',
    epsA.some((e) => e.id === 'dc-ep' && e.deregisteredAt === null) &&
      epsA.find((e) => e.id === 'inst-a-ep-02')!.deregisteredAt !== null);
  check('reverting 期间的改标保留（inst-a-ep-03 env=prod）',
    epsA.find((e) => e.id === 'inst-a-ep-03')!.labels.env === 'prod');

  // ---------- 14. 迟到的切换请求不能覆盖已完成的回退 ----------
  heading('步骤 14  迟到的切换请求撞上已完成的回退：被拒绝且不生效');
  const rulesV2 = JSON.parse(String((await import('node:fs')).readFileSync(join(DATA, 'rules-v2.json')))) as GroupRule[];
  const late = await http<{ applied: boolean; rejected?: string; effectiveVersion: number }>(
    portOf('inst-a'), '/admin/command',
    { method: 'POST', body: { releaseId, kind: 'switch', targetVersion: 2, baseVersion: 1, rules: rulesV2 } },
  );
  check('实例拒绝迟到的切换（release-already-reverted）',
    late.applied === false && late.rejected === 'release-already-reverted' && late.effectiveVersion === 1);
  check('inst-a 保持 v1 不被覆盖',
    new InstanceLocalDB(instDbFile('inst-a'), 'inst-a', true).instanceState().activeRuleVersion === 1);
  const tickIdle = publisher(['tick']);
  check('发布端回合空转（idle），回退终态不被扰动',
    (tickIdle.actions as string[]).join(',') === 'idle' &&
      (tickIdle.status as StandaloneReleaseStatus).state === 'reverted');

  // ---------- 15. 强杀 inst-d 重启：残留回退队列跨进程消化，硬上限 32 ----------
  heading('步骤 15  强杀 inst-d 后重启：残留回退重归类队列由新进程接着消化（≤32）');
  const before = new InstanceLocalDB(instDbFile('inst-d'), 'inst-d', true).workLogged(releaseId, 'rollback');
  check('强杀前 inst-d 回退重归类尚未消化（worker 挂起）', before === 0, `before=${before}`);
  const dProc2 = procs.get('inst-d')!;
  killHard(dProc2);
  await waitExit(dProc2);
  const dRestarted2 = await startInstance('inst-d', dProc2.port);
  procs.set('inst-d', dRestarted2);
  await waitFor('inst-d 重启后回退队列消化到 32 条上限',
    () => new InstanceLocalDB(instDbFile('inst-d'), 'inst-d', true).workLogged(releaseId, 'rollback') === 32, 10_000);
  for (const id of ['inst-a', 'inst-b', 'inst-c']) {
    await http(portOf(id), '/worker/tick', { method: 'POST' });
  }
  for (const id of INSTANCES) {
    const n = new InstanceLocalDB(instDbFile(id), id, true).workLogged(releaseId, 'rollback');
    check(`${id} 回退额外重新归类 = ${n}（≤ 32 硬上限）`, n <= 32 && n === 32, `actual=${n}`);
  }

  // ---------- 汇总 ----------
  heading('汇总');
  const totalMs = Date.now() - startedAt;
  const pubFinal = new PublisherDB(PUB_DB, true);
  const status = pubFinal.releaseStatus(releaseId)!;
  console.log(`  发布最终状态: ${status.state}（paused=${status.paused}）`);
  for (const id of INSTANCES) {
    const db = new InstanceLocalDB(instDbFile(id), id, true);
    const st = db.instanceState();
    console.log(`    - ${id}: 生效版本 v${st.activeRuleVersion}, 快照 #${st.lastSnapshot}, 活动端点 ${st.activeEndpoints}, switch重归类=${db.workLogged(releaseId, 'switch')}, rollback重归类=${db.workLogged(releaseId, 'rollback')}`);
    db.close();
  }
  console.log(`  查询检查登记数示例: q1=${q1.inspected}（返回${q1.members.length}）, q2=${q2.inspected}（返回${q2.members.length}）, 空组=${qEmpty.inspected}`);
  pubFinal.close();
  pubDb.close();

  for (const p of procs.values()) killHard(p);
  console.log(`\n总耗时 ${(totalMs / 1000).toFixed(1)} 秒（限制 80 秒）`);
  if (failures.length > 0) {
    console.error(`\n演示失败，${failures.length} 项检查未通过:\n - ${failures.join('\n - ')}`);
    process.exit(1);
  }
  if (totalMs > DEADLINE_MS) {
    console.error('\n演示超时：超过 80 秒');
    process.exit(1);
  }
  console.log('\n全部检查通过 ✅');
}

main().catch((err) => {
  console.error('演示异常退出:', err);
  process.exit(1);
});

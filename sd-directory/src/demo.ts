import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { rmSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { DirectoryDB } from './db.js';
import type { GroupQueryResult, Labels, ReleaseStatus } from './types.js';

const ROOT = join(import.meta.dirname, '..');
const DATA = join(ROOT, 'data');
const RUN = join(ROOT, 'run');
const DB_FILE = join(RUN, 'directory.sqlite');
const INSTANCES = ['inst-a', 'inst-b', 'inst-c', 'inst-d'];
// 两批名单：第一批 2 个实例，第二批 2 个实例
const BATCHES = [
  ['inst-a', 'inst-b'],
  ['inst-c', 'inst-d'],
];
const LIMIT_QUERY = 10;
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

interface InstanceProc {
  id: string;
  port: number;
  pid: number;
  proc: ChildProcess;
}

function startInstance(id: string, port: number): Promise<InstanceProc> {
  return new Promise((resolve, reject) => {
    const proc = spawn(
      process.execPath,
      ['--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'instance',
       `--instance=${id}`, `--db=${DB_FILE}`, `--port=${port}`],
      { cwd: ROOT, stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) reject(new Error(`实例 ${id} 启动超时`));
    }, 10_000);
    proc.stdout.on('data', (buf: Buffer) => {
      const line = buf.toString().trim();
      if (line.startsWith('INSTANCE_READY') && !settled) {
        settled = true;
        clearTimeout(timer);
        const [, , portStr] = line.split(' ');
        resolve({ id, port: Number(portStr), pid: proc.pid!, proc });
      }
      if (line) console.log(`  [${id}:out] ${line}`);
    });
    proc.stderr.on('data', (buf: Buffer) => {
      const line = buf.toString().trim();
      if (line && !line.includes('ExperimentalWarning') && !line.includes('trace-warnings')) {
        console.log(`  [${id}:err] ${line}`);
      }
    });
    proc.on('exit', (code, signal) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error(`实例 ${id} 提前退出 code=${code} signal=${signal}`));
      }
    });
  });
}

/** SIGKILL 强杀（无法捕获、无法优雅退出），模拟强制终止 */
function killHard(p: InstanceProc): void {
  try {
    p.proc.kill('SIGKILL');
  } catch {
    /* 已退出 */
  }
}

async function waitExit(p: InstanceProc): Promise<void> {
  if (p.proc.exitCode === null) {
    await new Promise((res) => p.proc.on('exit', res));
  }
}

function publisher(args: string[]): any {
  const res = spawnSync(
    process.execPath,
    ['--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'publisher', `--db=${DB_FILE}`, ...args],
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
  console.log('本地服务发现目录 — 分批发布 / 暂停 / 回退 / 崩溃恢复 演示');
  console.log(`总时限: 80 秒（安装依赖时间另计），开始于 ${new Date().toISOString()}`);

  // ---------- 0. 清理与准备 ----------
  heading('步骤 0  清理 run/ 并准备数据');
  rmSync(RUN, { recursive: true, force: true });
  mkdirSync(RUN, { recursive: true });
  const seed = spawnSync(process.execPath, ['--import', 'tsx', join(ROOT, 'src', 'seed-data.ts')], {
    cwd: ROOT,
  });
  if (seed.status !== 0) throw new Error(seed.stderr.toString());
  process.stdout.write(seed.stdout);

  // ---------- 1. 发布端写入规则 v1 ----------
  heading('步骤 1  发布端写入规则 v1');
  const v1 = publisher(['add-rules', join(DATA, 'rules-v1.json'), '--note=初始规则']);
  console.log(`  规则版本 v${v1.ruleVersion} 已提交`);

  // ---------- 2. 启动 4 个目录实例 ----------
  heading('步骤 2  启动 4 个目录实例（独立进程，共享 SQLite 文件）');
  const procs = new Map<string, InstanceProc>();
  const basePort = 9100;
  for (let i = 0; i < INSTANCES.length; i++) {
    const id = INSTANCES[i]!;
    const p = await startInstance(id, basePort + i);
    procs.set(id, p);
    console.log(`  ${id} 已启动 pid=${p.pid} port=${p.port}`);
  }
  const portOf = (id: string): number => procs.get(id)!.port;

  // ---------- 3. 灌入本地端点数据（每实例 40 条） ----------
  heading('步骤 3  灌入本地端点数据（每实例 40 条登记）');
  for (const id of INSTANCES) {
    const r = spawnSync(
      process.execPath,
      ['--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'demo-data',
       `--db=${DB_FILE}`, `--instance=${id}`, join(DATA, `endpoints-${id}.json`)],
    );
    if (r.status !== 0) throw new Error(r.stderr.toString());
    const out = JSON.parse(r.stdout.toString());
    console.log(`  ${id}: 登记 ${out.registered} 条，活动端点 ${out.state.activeEndpoints}`);
  }

  // ---------- 4. 发布前查询：快照一致性 + 检查条数预算 ----------
  heading('步骤 4  发布前查询 inst-a（验证快照一致性与 inspected ≤ 返回 + 32）');
  const q1 = await http<GroupQueryResult>(portOf('inst-a'), `/groups?group=default&limit=${LIMIT_QUERY}`);
  console.log(`  default 组成员 ${q1.members.length} 条，规则版本 v${q1.ruleVersion}，快照 #${q1.snapshot}，检查 ${q1.inspected} 条`);
  check('返回版本为 v1', q1.ruleVersion === 1);
  check('检查条数 ≤ 返回条数 + 32', q1.inspected <= q1.members.length + 32,
    `inspected=${q1.inspected}, returned=${q1.members.length}`);
  // 用 DB 直连复核：成员与版本确实属于同一时刻的已提交状态
  // 只读连接：观察者不与实例进程争抢写锁（WAL 下读写互不阻塞）
  const db = new DirectoryDB(DB_FILE, true);
  const direct = db.queryGroup('inst-a', 'default', LIMIT_QUERY);
  check('HTTP 与 DB 直连同快照结果一致',
    direct.ruleVersion === q1.ruleVersion &&
      direct.members.length === q1.members.length &&
      direct.members.every((m, i) => m.endpointId === q1.members[i]!.endpointId));

  // ---------- 5. 挂起所有 worker，提交 v2 规则与两批名单 ----------
  heading('步骤 5  挂起各实例 worker 后，发布端提交 v2 规则与分批名单（2 批 × 2 实例）');
  for (const id of INSTANCES) {
    await http(portOf(id), '/worker/suspend', { method: 'POST' });
  }
  const rel = publisher(['release', join(DATA, 'release-v2.json')]);
  const releaseId: string = rel.releaseId;
  console.log(`  发布 ${releaseId} 已创建，目标版本 v${rel.targetVersion}（worker 挂起中，尚无实例切换）`);
  check('挂起期间没有任何实例切换版本',
    INSTANCES.every((id) => db.instanceState(id).activeRuleVersion === 1));
  publisher(['pause']);
  check('发布创建后可立即暂停，暂停态持久化',
    (publisher(['status']).status as ReleaseStatus).paused === true);

  // ---------- 6. 全程 worker 挂起，用确定性手动节拍验证暂停语义 ----------
  heading('步骤 6  手动节拍：暂停态 tick 不激活实例；恢复后一次 tick 仅激活 inst-a，再暂停');
  // 暂停态下手动 tick：只允许收尾，不允许激活（当前无已切换实例，应空转）
  const tickPaused = await http<{ ok: boolean; action: string }>(portOf('inst-a'), '/worker/tick', { method: 'POST' });
  check('暂停态手动 tick 不激活任何实例', tickPaused.action === 'paused', `action=${tickPaused.action}`);
  check('暂停态下所有实例仍停留在 v1',
    INSTANCES.every((id) => db.instanceState(id).activeRuleVersion === 1));

  // 恢复发布，但所有定时器 worker 仍挂起；只对 inst-a 手动 tick 一次，确定性地只激活它
  publisher(['resume']);
  const tickA = await http<{ ok: boolean; action: string }>(portOf('inst-a'), '/worker/tick', { method: 'POST' });
  check('一次手动节拍激活 inst-a', tickA.action === 'activated:inst-a', `action=${tickA.action}`);
  check('inst-a 实际启用 v2', db.instanceState('inst-a').activeRuleVersion === 2);
  publisher(['pause']);
  // 暂停态再 tick：当前批已切换的 inst-a 只能收尾，inst-b/后续批次不会被激活
  const drainTick = await http<{ ok: boolean; action: string }>(portOf('inst-a'), '/worker/tick', { method: 'POST' });
  check('暂停态 tick 仅做收尾（paused-drain 或 paused）',
    drainTick.action.startsWith('paused'), `action=${drainTick.action}`);
  const tickB = await http<{ ok: boolean; action: string }>(portOf('inst-b'), '/worker/tick', { method: 'POST' });
  check('暂停态 inst-b 的 tick 不激活自己', tickB.action === 'paused', `action=${tickB.action}`);
  console.log('  inst-a 已启用 v2，发布再次暂停（所有定时器 worker 仍挂起）');
  check('暂停后同批 inst-b 仍停留在 v1（后续实例不启动）',
    db.instanceState('inst-b').activeRuleVersion === 1);
  check('暂停后第二批 inst-c/inst-d 仍停留在 v1（后续批次不启动）',
    db.instanceState('inst-c').activeRuleVersion === 1 &&
      db.instanceState('inst-d').activeRuleVersion === 1);
  // 暂停期间当前批已切换实例的队列仍可收尾：再手动 tick 一次 inst-a（暂停态只收尾）
  await http(portOf('inst-a'), '/worker/tick', { method: 'POST' });
  const drainedWhilePaused = db.workLogged(releaseId, 'inst-a', 'switch');
  console.log(`  暂停期间 inst-a 收尾重新归类 ${drainedWhilePaused} 条（上限 32）`);
  check('暂停期间当前批可收尾（switch 记录 > 0 且 ≤ 32）',
    drainedWhilePaused > 0 && drainedWhilePaused <= 32);

  // ---------- 7. 暂停期内的目录变更，回退后仍须有效 ----------
  heading('步骤 7  暂停期间在 inst-a 上做登记 / 标签更新 / 注销');
  await http(portOf('inst-a'), '/register', {
    method: 'POST',
    body: { id: 'pause-ep', address: '10.99.0.1:9000', labels: { env: 'canary', zone: 'edge' } },
  });
  await http(portOf('inst-a'), '/labels', {
    method: 'POST',
    body: { id: 'inst-a-ep-01', labels: { region: 'eu', tier: 'gpu', env: 'canary', zone: 'edge', instance: 'inst-a' } satisfies Labels },
  });
  await http(portOf('inst-a'), '/deregister', { method: 'POST', body: { id: 'inst-a-ep-02' } });
  console.log('  已登记 pause-ep、更新 inst-a-ep-01 标签、注销 inst-a-ep-02');

  // ---------- 8. 强杀 inst-b 后重启，暂停状态保留，恢复发布 ----------
  heading('步骤 8  强杀 inst-b（SIGKILL）后以同一数据文件重启：暂停状态与已确认变更保留');
  const bProc = procs.get('inst-b')!;
  const bPort = bProc.port;
  killHard(bProc);
  await waitExit(bProc);
  console.log(`  inst-b(pid=${bProc.pid}) 已被 SIGKILL`);
  const bRestarted = await startInstance('inst-b', bPort);
  procs.set('inst-b', bRestarted);
  await http(bRestarted.port, '/worker/suspend', { method: 'POST' });
  console.log(`  inst-b 重启完成 pid=${bRestarted.pid}，状态从 SQLite 恢复，worker 已挂起`);
  await delay(500);
  check('重启后 inst-b 仍在 v1（暂停状态保留，未被激活）',
    db.instanceState('inst-b').activeRuleVersion === 1);
  publisher(['resume']);
  console.log('  发布已继续');

  // ---------- 9. 分批栅栏：确定性手动节拍推进，再用真实定时器 worker 复核 ----------
  heading('步骤 9  手动节拍推进发布：批次栅栏 + 发布端重启恢复');
  // 所有定时器 worker 保持挂起，用显式 tick 确定性推进直到完成
  const tickInst = async (id: string): Promise<string> =>
    (await http<{ action: string }>(portOf(id), '/worker/tick', { method: 'POST' })).action;
  let guard = 0;
  while (db.releaseStatus(releaseId)!.state !== 'complete' && guard < 50) {
    for (const id of INSTANCES) await tickInst(id);
    guard++;
  }
  check('手动节拍下发布推进到完成', db.releaseStatus(releaseId)!.state === 'complete');
  const stamps = db.batchTimestamps(releaseId);
  console.log('  批次时间戳（持久化证据）:');
  for (const s of stamps) {
    console.log(`    批次${s.batchIndex}: state=${s.state}, activated=${s.activatedAt}, done=${s.doneAt}`);
  }
  check('第一批激活早于其收尾，第二批激活不早于第一批收尾',
    stamps.length === 2 &&
      stamps[0]!.activatedAt !== null && stamps[0]!.doneAt !== null &&
      stamps[1]!.activatedAt !== null &&
      stamps[0]!.activatedAt! < stamps[0]!.doneAt! &&
      stamps[0]!.doneAt! <= stamps[1]!.activatedAt!);
  // “发布端被强制终止并重启”：发布端每次命令都是独立进程、状态全在 SQLite；
  // 这里显式以独立连接重开一次，验证重启后能读到完整发布状态
  {
    const restarted = new DirectoryDB(DB_FILE);
    const s = restarted.releaseStatus(releaseId)!;
    check('发布端重启后可读到完整发布状态', s.id === releaseId && s.state === 'complete');
    restarted.close();
  }
  const stComplete = db.releaseStatus(releaseId)!;
  check('发布完成，4 个实例全部 v2',
    stComplete.state === 'complete' &&
      INSTANCES.every((id) => db.instanceState(id).activeRuleVersion === 2));
  console.log('  发布完成：所有实例规则版本 v2（手动节拍）');
  // 恢复真实定时器 worker，确认自动节拍模式在已完成发布上空转、不改状态
  for (const id of INSTANCES) await http(portOf(id), '/worker/resume', { method: 'POST' });
  await delay(500);
  check('真实定时器 worker 模式下状态保持 complete',
    db.releaseStatus(releaseId)!.state === 'complete' &&
      INSTANCES.every((id) => db.instanceState(id).activeRuleVersion === 2));
  // 复核后重新挂起，使回退段的 initial-drain 保持确定性（步骤 13 再让重启进程自动驱动）
  for (const id of INSTANCES) await http(portOf(id), '/worker/suspend', { method: 'POST' });

  // ---------- 10. 完成后的查询 ----------
  heading('步骤 10  发布完成后查询 inst-c 的 canary 组');
  const q2 = await http<GroupQueryResult>(portOf('inst-c'), '/groups?group=canary&limit=8');
  console.log(`  canary 成员 ${q2.members.length} 条，版本 v${q2.ruleVersion}，快照 #${q2.snapshot}，检查 ${q2.inspected} 条`);
  check('查询版本为 v2 且检查条数 ≤ 返回 + 32',
    q2.ruleVersion === 2 && q2.inspected <= q2.members.length + 32,
    `inspected=${q2.inspected}, returned=${q2.members.length}`);
  check('成员与版本同快照（matchedRule 均来自 v2 规则名）',
    q2.members.every((m) => m.matchedRule === 'v2-canary'));

  // 边界：查询一个当前没有成员的组，必须在检查 32 条非成员登记后停止
  const qEmpty = await http<GroupQueryResult>(portOf('inst-c'), '/groups?group=no-such-group&limit=5');
  console.log(`  空组 no-such-group：返回 ${qEmpty.members.length} 条，检查 ${qEmpty.inspected} 条（预算 = 0 + 32）`);
  check('空组查询恰好检查 32 条后停止', qEmpty.inspected === 32 && qEmpty.members.length === 0);

  // ---------- 11. 回退（模拟发布端处理到一半被强杀，留下残留队列） ----------
  heading('步骤 11  回退到发布前规则 v1；挂起 worker 后每实例先只处理 10 条，模拟发布端中途被强杀');
  // 挂起所有定时器 worker，保证回退命令的 initial-drain=10 不被并发节拍提前补足
  for (const id of INSTANCES) await http(portOf(id), '/worker/suspend', { method: 'POST' });
  const rb = publisher(['rollback', '--initial-drain=10']);
  check('回退后发布状态为 reverted', rb.status.state === 'reverted');
  await waitFor('所有实例恢复 v1（版本恢复与重归类队列相互独立）', () =>
    INSTANCES.every((id) => db.instanceState(id).activeRuleVersion === 1));
  for (const id of INSTANCES) {
    const n = db.workLogged(releaseId, id, 'rollback');
    console.log(`  ${id}: 回退已重新归类 ${n} 条，剩余队列待 worker 消化（最终上限 32）`);
    check(`${id} 回退首批处理为 10 条`, n === 10, `actual=${n}`);
  }

  // ---------- 12. 回退后目录变更仍然有效 ----------
  heading('步骤 12  验证回退后期间确认的登记/标签/注销继续有效');
  const epsA = db.listEndpoints('inst-a');
  check('暂停期登记的 pause-ep 仍然存在且活动',
    epsA.some((e) => e.id === 'pause-ep' && e.deregisteredAt === null));
  const ep1 = epsA.find((e) => e.id === 'inst-a-ep-01')!;
  check('inst-a-ep-01 的标签更新保留', ep1.labels.zone === 'edge' && ep1.labels.env === 'canary');
  check('inst-a-ep-02 保持已注销',
    epsA.find((e) => e.id === 'inst-a-ep-02')!.deregisteredAt !== null);
  const q3 = await http<GroupQueryResult>(portOf('inst-a'), '/groups?group=canary&limit=20');
  check('回退后查询返回 v1 版本', q3.ruleVersion === 1);
  check('回退后查询仍满足检查条数预算', q3.inspected <= q3.members.length + 32,
    `inspected=${q3.inspected}, returned=${q3.members.length}`);

  // ---------- 13. 强杀 inst-d 后重启，残留回退队列跨进程继续消化且不超 32 ----------
  heading('步骤 13  强杀 inst-d 后重启：残留回退队列由新进程接着消化，硬上限 32');
  // 此时所有定时器 worker 挂起，回退命令的 initial-drain=10 未被并发节拍补足
  const before = db.workLogged(releaseId, 'inst-d', 'rollback');
  check('强杀前 inst-d 确实存在残留回退队列', before === 10, `before=${before}`);
  const dProc = procs.get('inst-d')!;
  killHard(dProc);
  await waitExit(dProc);
  // 新进程默认开启定时器 worker：由它自动消化残留队列，验证真实 worker 跨进程恢复
  const dRestarted = await startInstance('inst-d', dProc.port);
  procs.set('inst-d', dRestarted);
  await waitFor('inst-d 重启后回退队列消化到 32 条上限',
    () => db.workLogged(releaseId, 'inst-d', 'rollback') === 32, 10_000);
  const after = db.workLogged(releaseId, 'inst-d', 'rollback');
  check('重启后残留队列由新进程继续消化且不超 32', after === 32, `before=${before}, after=${after}`);
  // 其余实例用手动节拍确定性收尾（回退态下任一拍都会消化全部实例的队列，32 条硬上限不变）
  let drainGuard = 0;
  while (!INSTANCES.every((id) => db.workLogged(releaseId, id, 'rollback') === 32) && drainGuard < 20) {
    await http(portOf('inst-a'), '/worker/tick', { method: 'POST' });
    drainGuard++;
  }
  for (const id of INSTANCES) {
    check(`${id} 回退额外重新归类 ≤ 32`,
      db.workLogged(releaseId, id, 'rollback') <= 32,
      `actual=${db.workLogged(releaseId, id, 'rollback')}`);
  }

  db.close();

  // ---------- 汇总 ----------
  heading('汇总');
  const totalMs = Date.now() - startedAt;
  const db2 = new DirectoryDB(DB_FILE, true);
  const status = db2.releaseStatus(releaseId)!;
  console.log('  每实例回退额外重新归类登记数:');
  for (const id of INSTANCES) {
    console.log(`    - ${id}: switch=${db2.workLogged(releaseId, id, 'switch')}, rollback=${db2.workLogged(releaseId, id, 'rollback')}`);
  }
  console.log(`  发布最终状态: ${status.state}（paused=${status.paused}），各实例规则版本:`,
    INSTANCES.map((id) => `${id}=v${db2.instanceState(id).activeRuleVersion}`).join(', '));
  console.log(`  查询检查登记数示例: q1=${q1.inspected}（返回${q1.members.length}）, q2=${q2.inspected}（返回${q2.members.length}）, q3=${q3.inspected}（返回${q3.members.length}）`);
  db2.close();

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

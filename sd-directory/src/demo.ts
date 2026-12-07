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
  console.log('本地服务发现目录 — 目标实例自确认分批发布 / 暂停收尾 / 回退 / 崩溃恢复 演示');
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
  const tickInst = async (id: string): Promise<string> =>
    (await http<{ action: string }>(portOf(id), '/worker/tick', { method: 'POST' })).action;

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
  // 只读连接复核：成员与版本属于同一时刻的已提交状态（观察者不与实例争写锁）
  const db = new DirectoryDB(DB_FILE, true);
  const direct = db.queryGroup('inst-a', 'default', LIMIT_QUERY);
  check('HTTP 与 DB 直连同快照结果一致',
    direct.ruleVersion === q1.ruleVersion &&
      direct.members.length === q1.members.length &&
      direct.members.every((m, i) => m.endpointId === q1.members[i]!.endpointId));

  // ---------- 5. 挂起所有 worker，提交 v2 与两批名单，立即暂停 ----------
  heading('步骤 5  挂起各实例 worker 后，发布端提交 v2 规则与分批名单（2 批 × 2 实例）并暂停');
  for (const id of INSTANCES) {
    await http(portOf(id), '/worker/suspend', { method: 'POST' });
  }
  const rel = publisher(['release', join(DATA, 'release-v2.json')]);
  const releaseId: string = rel.releaseId;
  console.log(`  发布 ${releaseId}（round=${rel.roundSeq}）已创建，目标版本 v${rel.targetVersion}`);
  check('创建后尚无实例切换版本',
    INSTANCES.every((id) => db.instanceState(id).activeRuleVersion === 1));
  publisher(['pause']);
  check('发布创建后可立即暂停，暂停态持久化',
    (publisher(['status']).status as ReleaseStatus).paused === true);

  // ---------- 6. 暂停闸门：控制端不放行；实例自己的节拍也没有可确认派发 ----------
  heading('步骤 6  暂停态：控制端 tick 不放行批次；实例 tick 空转，无任何版本切换');
  const ctrlPaused = publisher(['tick']);
  check('暂停态控制端节拍返回 paused（第一批都不放行）',
    ctrlPaused.actions?.[0] === 'paused', `actions=${JSON.stringify(ctrlPaused.actions)}`);
  const tickIdleA = await tickInst('inst-a');
  check('暂停且未放行时 inst-a 自确认节拍为空转 idle', tickIdleA === 'idle', `action=${tickIdleA}`);
  check('暂停态下所有实例仍停留在 v1、批次仍 pending',
    INSTANCES.every((id) => db.instanceState(id).activeRuleVersion === 1) &&
    db.releaseStatus(releaseId)!.batches.every((b) => b.state === 'pending'));

  // ---------- 7. 恢复后控制端只“放行”第一批，不代任何实例切换 ----------
  heading('步骤 7  恢复发布；控制端一个节拍放行第一批（a/b 派发栅栏令牌），但不写实例版本');
  publisher(['resume']);
  const dispatched = publisher(['tick']);
  check('控制端节拍放行第一批 released:batch0',
    dispatched.actions?.[0] === 'released:batch0', `actions=${JSON.stringify(dispatched.actions)}`);
  const stDispatch = db.releaseStatus(releaseId)!;
  const b0 = stDispatch.batches[0]!;
  check('第一批 a/b 均为 dispatched 且各有派发令牌',
    b0.instances.every((i) => i.state === 'dispatched' && !!i.assignmentToken),
    b0.instances.map((i) => `${i.instanceId}:${i.state}`).join(','));
  check('放行不等于切换：4 个实例版本仍全是 v1，确认表为空（发布端未代确认）',
    INSTANCES.every((id) => db.instanceState(id).activeRuleVersion === 1) &&
    db.listConfirmations(releaseId).length === 0);

  // ---------- 8. 目标实例自己确认：只有 inst-a 的进程能确认 inst-a ----------
  heading('步骤 8  inst-a 用自己的 worker 节拍确认实际生效 v2；重复节拍幂等，不能代 inst-b 确认');
  const tickA = await tickInst('inst-a');
  check('inst-a 自确认动作 confirmed:<release>@v2',
    tickA.startsWith(`confirmed:${releaseId}@v2`), `action=${tickA}`);
  check('inst-a 实际启用 v2，确认审计 confirmed_by=inst-a',
    db.instanceState('inst-a').activeRuleVersion === 2 &&
    db.listConfirmations(releaseId).some(
      (c) => c.instanceId === 'inst-a' && c.confirmedBy === 'inst-a' && c.targetVersion === 2));
  const tickA2 = await tickInst('inst-a');
  check('inst-a 重复节拍识别已确认进度（confirmed-idle），确认仍只有 1 条',
    tickA2 === 'confirmed-idle' || tickA2.startsWith('confirmed-idle|'), `action=${tickA2}`);
  check('inst-a 的节拍没有代 inst-b 确认：inst-b 仍 dispatched/v1',
    db.instanceState('inst-b').activeRuleVersion === 1 &&
    b0.instances.length === 2 &&
    db.releaseStatus(releaseId)!.batches[0]!.instances
      .find((i) => i.instanceId === 'inst-b')!.state === 'dispatched' &&
    db.listConfirmations(releaseId).length === 1);

  // ---------- 9. 再次暂停：已放行第一批的 a/b 仍可自行确认收尾，第二批被闸门挡住 ----------
  heading('步骤 9  再次暂停：inst-b 在暂停中自行确认收尾；控制端收尾第一批但不放行第二批');
  publisher(['pause']);
  const drainA = await tickInst('inst-a');
  console.log(`  暂停中 inst-a 收尾节拍: ${drainA}`);
  const tickB = await tickInst('inst-b');
  check('暂停不阻止已放行的 inst-b 自行确认 v2',
    tickB.startsWith(`confirmed:${releaseId}@v2`) &&
    db.instanceState('inst-b').activeRuleVersion === 2, `action=${tickB}`);
  check('暂停期间当前批 switch 重新归类照常收尾（a/b 各 32 条硬上限）',
    db.workLogged(releaseId, 'inst-a', 'switch') === 32 &&
    db.workLogged(releaseId, 'inst-b', 'switch') === 32,
    `a=${db.workLogged(releaseId, 'inst-a', 'switch')}, b=${db.workLogged(releaseId, 'inst-b', 'switch')}`);
  const closeWhilePaused = publisher(['tick']);
  check('本批确认齐全后暂停态仍收尾第一批（batch-done-paused:0）',
    closeWhilePaused.actions?.[0] === 'batch-done-paused:0',
    `actions=${JSON.stringify(closeWhilePaused.actions)}`);
  const stPaused = db.releaseStatus(releaseId)!;
  console.log('  批次时间戳（持久化证据）:');
  for (const s of db.batchTimestamps(releaseId)) {
    console.log(`    批次${s.batchIndex}: state=${s.state}, activated=${s.activatedAt}, done=${s.doneAt}`);
  }
  check('第一批 done 且有 done_at；第二批仍 pending，inst-c/d 保持 v1',
    stPaused.batches[0]!.state === 'done' && stPaused.batches[0]!.doneAt !== null &&
    stPaused.batches[1]!.state === 'pending' &&
    db.instanceState('inst-c').activeRuleVersion === 1 &&
    db.instanceState('inst-d').activeRuleVersion === 1);

  // ---------- 10. 暂停期内的目录变更，回退后仍须有效 ----------
  heading('步骤 10  暂停期间在 inst-a 上做登记 / 标签更新 / 注销');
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

  // ---------- 11. 强杀未放行的 inst-c 后重启：暂停与 pending 栅栏保留 ----------
  heading('步骤 11  强杀 inst-c（SIGKILL）后以同一数据文件重启：暂停态与批次栅栏保留');
  const cProc = procs.get('inst-c')!;
  const cPort = cProc.port;
  killHard(cProc);
  await waitExit(cProc);
  console.log(`  inst-c(pid=${cProc.pid}) 已被 SIGKILL`);
  const cRestarted = await startInstance('inst-c', cPort);
  procs.set('inst-c', cRestarted);
  await http(cRestarted.port, '/worker/suspend', { method: 'POST' });
  console.log(`  inst-c 重启完成 pid=${cRestarted.pid}，状态从 SQLite 恢复，worker 已挂起`);
  await delay(400);
  check('重启后 inst-c 仍在 v1 且第二批仍 pending（暂停态保留、未被放行）',
    db.instanceState('inst-c').activeRuleVersion === 1 &&
    db.releaseStatus(releaseId)!.batches[1]!.instances[0]!.state === 'pending');
  publisher(['resume']);
  console.log('  发布已继续');

  // ---------- 12. 确定性推进：实例只自确认，控制端 tick 管栅栏；再验证自动 worker ----------
  heading('步骤 12  手动节拍推进发布：实例自确认 + 控制端批次栅栏 + 发布端连接重开恢复');
  let guard = 0;
  while (db.releaseStatus(releaseId)!.state !== 'complete' && guard < 60) {
    for (const id of INSTANCES) await tickInst(id); // 每个实例只确认自己
    publisher(['tick']); // 控制端：收尾齐整批次 / 放行下一批 / 完成
    guard++;
  }
  check('手动节拍下发布推进到完成', db.releaseStatus(releaseId)!.state === 'complete');
  const stamps = db.batchTimestamps(releaseId);
  check('第一批激活早于其收尾，第二批激活不早于第一批收尾',
    stamps.length === 2 &&
      stamps[0]!.activatedAt !== null && stamps[0]!.doneAt !== null &&
      stamps[1]!.activatedAt !== null &&
      stamps[0]!.activatedAt! < stamps[0]!.doneAt! &&
      stamps[0]!.doneAt! <= stamps[1]!.activatedAt!);
  // “发布端被强制终止并重启”：发布端每次命令都是独立进程、状态全在 SQLite；
  // 这里显式以独立读写连接重开一次，验证重启后能读到完整发布状态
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
  const confs = db.listConfirmations(releaseId);
  check('4 条自确认全部由目标实例本人写入（发布端/其他实例无法代确认）',
    confs.length === 4 &&
      confs.every((c) => c.confirmedBy === c.instanceId) &&
      INSTANCES.every((id) => confs.some((c) => c.instanceId === id && c.targetVersion === 2)));
  console.log('  发布完成：所有实例规则版本 v2，且每条确认都来自实例自己');
  // 恢复真实定时器 worker，确认自动节拍模式在已完成发布上空转、不改状态
  for (const id of INSTANCES) await http(portOf(id), '/worker/resume', { method: 'POST' });
  await delay(500);
  check('真实定时器 worker 模式下状态保持 complete',
    db.releaseStatus(releaseId)!.state === 'complete' &&
      INSTANCES.every((id) => db.instanceState(id).activeRuleVersion === 2));
  // 复核后重新挂起，使回退段的 initial-drain 保持确定性（步骤 14 再让重启进程自动驱动）
  for (const id of INSTANCES) await http(portOf(id), '/worker/suspend', { method: 'POST' });

  // ---------- 13. 完成后的查询 ----------
  heading('步骤 13  发布完成后查询 inst-c 的 canary 组');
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

  // ---------- 14. 回退（模拟发布端处理到一半被强杀，留下残留队列） ----------
  heading('步骤 14  回退到发布前规则 v1；挂起 worker 后每实例先只处理 10 条，模拟发布端中途被强杀');
  for (const id of INSTANCES) await http(portOf(id), '/worker/suspend', { method: 'POST' });
  const rb = publisher(['rollback', '--initial-drain=10']);
  check('回退后发布状态为 reverted', rb.status.state === 'reverted');
  await waitFor('所有实例恢复 v1（版本恢复与重归类队列相互独立）', () =>
    INSTANCES.every((id) => db.instanceState(id).activeRuleVersion === 1));
  for (const id of INSTANCES) {
    const n = db.workLogged(releaseId, id, 'rollback');
    console.log(`  ${id}: 回退已重新归类 ${n} 条，剩余队列待实例 worker 消化（最终上限 32）`);
    check(`${id} 回退首批处理为 10 条`, n === 10, `actual=${n}`);
  }

  // ---------- 15. 回退后目录变更仍然有效 ----------
  heading('步骤 15  验证回退后期间确认的登记/标签/注销继续有效');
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

  // ---------- 16. 强杀 inst-d 后重启，残留回退队列跨进程继续消化且不超 32 ----------
  heading('步骤 16  强杀 inst-d 后重启：残留回退队列由新进程接着消化，硬上限 32');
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
  // 其余实例用各自的确定性节拍收尾（每个实例只消化自己的队列，32 条硬上限不变）
  let drainGuard = 0;
  while (!INSTANCES.every((id) => db.workLogged(releaseId, id, 'rollback') === 32) && drainGuard < 20) {
    for (const id of INSTANCES) await tickInst(id);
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
  console.log('  每实例 switch/rollback 重新归类登记数与自确认:');
  for (const id of INSTANCES) {
    console.log(`    - ${id}: switch=${db2.workLogged(releaseId, id, 'switch')}, ` +
      `rollback=${db2.workLogged(releaseId, id, 'rollback')}, ` +
      `confirmBy=${db2.listConfirmations(releaseId).filter((c) => c.instanceId === id).map((c) => c.confirmedBy).join('|') || '-'}`);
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

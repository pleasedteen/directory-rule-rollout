import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { existsSync, mkdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { InstanceDB } from './instance-db.js';
import { PublisherDB } from './publisher-db.js';
import type {
  ActionAck,
  GroupQueryResult,
  InstanceState,
  Labels,
  ReleaseStatus,
  ReleaseWork,
} from './types.js';

const ROOT = join(import.meta.dirname, '..');
const DATA = join(ROOT, 'data');
const RUN = join(ROOT, 'run');
const PUBLISHER_DB = join(RUN, 'publisher.sqlite');
const instanceDbFile = (id: string): string => join(RUN, `${id}.sqlite`);
const INSTANCES = ['inst-a', 'inst-b', 'inst-c', 'inst-d'];
const PORTS = new Map(INSTANCES.map((id, i) => [id, 9100 + i]));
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
  role: string;
  pid: number;
  proc: ChildProcess;
}

function spawnLogged(role: string, args: string[], readyLine: string): Promise<Proc> {
  return new Promise((resolve, reject) => {
    const proc = spawn(process.execPath, args, { cwd: ROOT, stdio: ['ignore', 'pipe', 'pipe'] });
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) reject(new Error(`${role} 启动超时`));
    }, 10_000);
    proc.stdout.on('data', (buf: Buffer) => {
      for (const line of buf.toString().split('\n')) {
        const t = line.trim();
        if (!t) continue;
        if (t.startsWith(readyLine) && !settled) {
          settled = true;
          clearTimeout(timer);
          resolve({ role, pid: proc.pid!, proc });
        }
        if (!t.startsWith(readyLine)) console.log(`  [${role}:out] ${t}`);
      }
    });
    proc.stderr.on('data', (buf: Buffer) => {
      const line = buf.toString().trim();
      if (line && !line.includes('ExperimentalWarning') && !line.includes('trace-warnings')) {
        console.log(`  [${role}:err] ${line}`);
      }
    });
    proc.on('exit', (code, signal) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error(`${role} 提前退出 code=${code} signal=${signal}`));
      }
    });
  });
}

function startInstance(id: string): Promise<Proc> {
  return spawnLogged(`instance:${id}`, [
    '--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'instance',
    `--instance=${id}`, `--db=${instanceDbFile(id)}`, `--port=${PORTS.get(id)}`,
  ], 'INSTANCE_READY');
}

function startPublisherDaemon(crashAfterAcks = 0): Promise<Proc> {
  const args = [
    '--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'publisher',
    `--db=${PUBLISHER_DB}`, `--config=${join(DATA, 'instances.json')}`, 'serve',
  ];
  if (crashAfterAcks > 0) args.push(`--crash-after-acks=${crashAfterAcks}`);
  return spawnLogged('publisher:serve', args, 'PUBLISHER_READY');
}

/** SIGKILL 强杀（无法捕获、无法优雅退出），模拟强制终止 */
function killHard(p: Proc): void {
  try {
    p.proc.kill('SIGKILL');
  } catch {
    /* 已退出 */
  }
}

async function waitExit(p: Proc): Promise<void> {
  if (p.proc.exitCode === null && p.proc.signalCode === null) {
    await new Promise((res) => p.proc.on('exit', res));
  }
}

/** 发布端一次性命令（独立短进程，状态全在发布端自己的 SQLite 文件里） */
function publisher(args: string[], opts: { expectKill?: boolean } = {}): any {
  const res = spawnSync(
    process.execPath,
    ['--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'publisher',
     `--db=${PUBLISHER_DB}`, `--config=${join(DATA, 'instances.json')}`, ...args],
  );
  if (opts.expectKill) {
    if (res.signal !== 'SIGKILL') {
      throw new Error(`publisher ${args.join(' ')} 本应被 SIGKILL，实际 signal=${res.signal} status=${res.status}`);
    }
    return null;
  }
  if (res.status !== 0) {
    throw new Error(`publisher ${args.join(' ')} 失败: ${res.stderr.toString()}`);
  }
  return JSON.parse(res.stdout.toString());
}

async function waitFor(desc: string, fn: () => boolean | Promise<boolean>, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await delay(100);
  }
  throw new Error(`等待超时: ${desc}`);
}

const portOf = (id: string): number => PORTS.get(id)!;
const stateOf = (id: string): Promise<InstanceState> => http<InstanceState>(portOf(id), '/state');
const workOf = (id: string, releaseId: string): Promise<ReleaseWork> =>
  http<ReleaseWork>(portOf(id), `/release-work?release=${releaseId}`);

/** 打印批次进度（发布端视角：按每个目标实例的实际提交确认） */
function printProgress(status: ReleaseStatus): void {
  console.log(
    `  发布 ${status.id} state=${status.state} paused=${status.paused} 当前批=${status.currentBatch} 目标=v${status.targetVersion}`,
  );
  for (const b of status.batches) {
    const members = status.instances
      .filter((i) => i.batchIndex === b.index)
      .map(
        (i) =>
          `${i.instanceId}[${i.state}${i.baseVersion !== null ? ` base=v${i.baseVersion}` : ''} 投递${i.attempts}次]`,
      )
      .join(' ');
    console.log(`    批次${b.index}(${b.state}): ${members}`);
  }
}

/** 打印某实例当前分组结果（分组查询样例） */
async function printGroups(id: string, groups: string[], limit = 5): Promise<void> {
  for (const g of groups) {
    const q = await http<GroupQueryResult>(portOf(id), `/groups?group=${g}&limit=${limit}`);
    const sample = q.members
      .slice(0, 3)
      .map((m) => m.endpointId)
      .join(', ');
    console.log(
      `    ${id} 组=${g}: 返回 ${q.members.length} 条（v${q.ruleVersion} 快照#${q.snapshot} 检查${q.inspected}条）${sample ? ` 如 ${sample}` : ''}`,
    );
  }
}

async function main(): Promise<void> {
  console.log('本地服务发现目录 — 发布端/实例各自独立 SQLite 文件 + 动作投递协议 演示');
  console.log('场景：目标离线 / 确认丢失 / 两端分别强杀重启 / 暂停 / 回退 / 迟到动作');
  console.log(`总时限: 80 秒（安装依赖时间另计），开始于 ${new Date().toISOString()}`);

  // ---------- 0. 清理与准备 ----------
  heading('步骤 0  清理 run/ 并准备数据');
  // 清掉上一次演示可能残留的实例/发布端进程（端口被占用会导致启动失败）
  spawnSync('pkill', ['-f', 'cli.ts (instance|publisher)'], { stdio: 'ignore' });
  await delay(300);
  rmSync(RUN, { recursive: true, force: true });
  mkdirSync(RUN, { recursive: true });
  const seed = spawnSync(process.execPath, ['--import', 'tsx', join(ROOT, 'src', 'seed-data.ts')], {
    cwd: ROOT,
  });
  if (seed.status !== 0) throw new Error(seed.stderr.toString());
  process.stdout.write(seed.stdout);

  // ---------- 1. 启动 4 个目录实例（各自独立 SQLite 文件） ----------
  heading('步骤 1  启动 4 个目录实例（每个实例一个进程、一个独立 SQLite 文件）');
  const procs = new Map<string, Proc>();
  for (const id of INSTANCES) {
    const p = await startInstance(id);
    procs.set(id, p);
    console.log(`  ${id} 已启动 pid=${p.pid} port=${portOf(id)} db=run/${id}.sqlite`);
  }
  check('4 个实例各自使用独立 SQLite 文件',
    INSTANCES.every((id) => existsSync(instanceDbFile(id))));

  // ---------- 2. 发布端写入规则 v1 并投递到各实例 ----------
  heading('步骤 2  发布端写入规则 v1，dispatcher 投递 sync-rules 到全部实例');
  publisher(['add-rules', join(DATA, 'rules-v1.json'), '--note=初始规则']);
  const t1 = publisher(['tick']);
  console.log(`  投递事件: ${t1.events.join(' | ')}`);
  check('发布端使用自己的 SQLite 文件（与 4 个实例文件相互独立）',
    existsSync(PUBLISHER_DB) &&
      INSTANCES.every((id) => existsSync(instanceDbFile(id)) && instanceDbFile(id) !== PUBLISHER_DB));
  for (const id of INSTANCES) {
    const st = await stateOf(id);
    check(`${id} 收到并启用 v1`, st.activeRuleVersion === 1, `v${st.activeRuleVersion}`);
  }

  // ---------- 3. 灌入端点数据（走实例目录接口，每实例 40 条） ----------
  heading('步骤 3  经实例目录接口灌入本地端点数据（每实例 40 条登记）');
  for (const id of INSTANCES) {
    const r = spawnSync(
      process.execPath,
      ['--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'demo-data',
       `--url=http://127.0.0.1:${portOf(id)}`, join(DATA, `endpoints-${id}.json`)],
    );
    if (r.status !== 0) throw new Error(r.stderr.toString());
    const out = JSON.parse(r.stdout.toString());
    console.log(`  ${id}: 登记 ${out.registered} 条，活动端点 ${out.state.activeEndpoints}`);
  }

  // ---------- 4. 发布前查询：快照一致性 + 检查条数预算 + 分组结果 ----------
  heading('步骤 4  发布前查询 inst-a（快照一致性、inspected ≤ 返回 + 32、分组结果）');
  const q1 = await http<GroupQueryResult>(portOf('inst-a'), '/groups?group=default&limit=10');
  console.log(`  default 组成员 ${q1.members.length} 条，规则版本 v${q1.ruleVersion}，快照 #${q1.snapshot}，检查 ${q1.inspected} 条`);
  check('返回版本为 v1', q1.ruleVersion === 1);
  check('检查条数 ≤ 返回条数 + 32', q1.inspected <= q1.members.length + 32,
    `inspected=${q1.inspected}, returned=${q1.members.length}`);
  // 用只读连接直开实例自己的文件复核：成员与版本确实属于同一时刻的已提交状态
  const instA = new InstanceDB('inst-a', instanceDbFile('inst-a'), true);
  const direct = instA.queryGroup('default', 10);
  check('HTTP 与直开实例文件同快照结果一致',
    direct.ruleVersion === q1.ruleVersion &&
      direct.members.length === q1.members.length &&
      direct.members.every((m, i) => m.endpointId === q1.members[i]!.endpointId));
  instA.close();
  const qEmpty0 = await http<GroupQueryResult>(portOf('inst-a'), '/groups?group=no-such-group&limit=5');
  check('空组查询恰好检查 32 条后停止', qEmpty0.inspected === 32 && qEmpty0.members.length === 0,
    `inspected=${qEmpty0.inspected}`);
  console.log('  分组结果（v1）:');
  await printGroups('inst-a', ['gpu-pool', 'canary', 'default']);

  // ---------- 5. 目标离线：强杀 inst-b 后创建发布，第一批只确认 inst-a ----------
  heading('步骤 5  目标离线：SIGKILL inst-b，发布 v2 后第一批只有 inst-a 确认');
  killHard(procs.get('inst-b')!);
  await waitExit(procs.get('inst-b')!);
  console.log('  inst-b 已被 SIGKILL（目标离线）');
  const rel = publisher(['release', join(DATA, 'release-v2.json')]);
  const releaseId: string = rel.releaseId;
  console.log(`  发布 ${releaseId} 已创建，目标版本 v${rel.targetVersion}`);
  const t2 = publisher(['tick']);
  console.log(`  投递事件: ${t2.events.join(' | ')}`);
  const pub = new PublisherDB(PUBLISHER_DB, true); // 只读观察连接，轮询不 spawn 进程
  printProgress(pub.releaseStatus(releaseId)!);
  check('inst-a 已确认切换到 v2', (await stateOf('inst-a')).activeRuleVersion === 2);
  check('inst-b 离线未确认（动作 pending，等待重发）',
    pub.releaseStatus(releaseId)!.instances.find((i) => i.instanceId === 'inst-b')!.state === 'sent');
  for (const id of ['inst-c', 'inst-d']) {
    const st = await stateOf(id);
    check(`后续批次 ${id} 未放行（仍 v1 且只应用过 sync-rules）`,
      st.activeRuleVersion === 1 && st.appliedActions === 1,
      `v${st.activeRuleVersion} actions=${st.appliedActions}`);
  }

  // ---------- 6. 暂停：已放行批次收尾（inst-b 确认丢失→重发去重），后续批次不放行 ----------
  heading('步骤 6  暂停 + 确认丢失：inst-b 应用切换后被强杀，确认丢失，重发只生效一次');
  publisher(['pause']);
  check('暂停态持久化', pub.releaseStatus(releaseId)!.paused === true);
  // inst-b 重启，但注入故障：应用 switch 并提交后、应答前 SIGKILL 自己 → 确认丢失
  procs.set('inst-b', await startInstance('inst-b'));
  await http(portOf('inst-b'), '/admin/crash-on-apply', { method: 'POST', body: { kinds: ['switch'] } });
  const t3 = publisher(['tick']);
  console.log(`  投递事件: ${t3.events.join(' | ')}`);
  check('inst-b 应用切换后在应答前被强杀（投递失败，动作仍 pending）',
    t3.events.some((e: string) => e.startsWith('fail:switch:inst-b')));
  await waitFor('inst-b 进程已退出', () => procs.get('inst-b')!.proc.exitCode !== null || procs.get('inst-b')!.proc.signalCode !== null, 5_000);
  // 重启 inst-b：它自己的文件里已是 v2（提交在前、强杀在后），但发布端还以为没确认
  procs.set('inst-b', await startInstance('inst-b'));
  const stB = await stateOf('inst-b');
  check('确认丢失：inst-b 实际已提交 v2，发布端仍显示未确认',
    stB.activeRuleVersion === 2 &&
      pub.releaseStatus(releaseId)!.instances.find((i) => i.instanceId === 'inst-b')!.state === 'sent',
    `实例=v${stB.activeRuleVersion}, 发布端=sent`);
  const t4 = publisher(['tick']);
  console.log(`  投递事件: ${t4.events.join(' | ')}`);
  check('重发同一切换动作只生效一次（实例应答 duplicate）',
    t4.events.some((e: string) => e === 'ack:switch:inst-b:duplicate:v2'));
  const stB2 = await stateOf('inst-b');
  check('inst-b 动作去重生效（仅 2 条已应用动作：sync-rules + switch）',
    stB2.appliedActions === 2 && stB2.duplicateActions >= 1,
    `applied=${stB2.appliedActions} dup=${stB2.duplicateActions}`);
  const st6 = pub.releaseStatus(releaseId)!;
  printProgress(st6);
  check('暂停下已放行批次收尾：第一批全部确认、批次 done',
    st6.batches[0]!.state === 'done' &&
      st6.instances.filter((i) => i.batchIndex === 0).every((i) => i.state === 'switched'));
  check('暂停闸住后续批次：第二批仍 pending，inst-c/inst-d 仍 v1',
    st6.batches[1]!.state === 'pending' &&
      (await stateOf('inst-c')).activeRuleVersion === 1 &&
      (await stateOf('inst-d')).activeRuleVersion === 1);

  // ---------- 7. 断联自治：无发布端进程时实例照常处理目录请求并消化已收到批次 ----------
  heading('步骤 7  断联自治：发布端无进程运行，实例照常处理目录请求、消化已收到批次');
  // 此刻没有任何发布端进程存活；inst-b 的本地 worker 自动消化切换重归类队列
  await waitFor('inst-b 本地 worker 把切换重归类消化到 32 条上限（无需发布端）', async () =>
    (await workOf('inst-b', releaseId)).switch.logged === 32, 10_000);
  const workB = await workOf('inst-b', releaseId);
  check('inst-b 断联期间完成已收到批次的收尾（switch 重归类 32 条）',
    workB.switch.logged === 32, `logged=${workB.switch.logged}`);
  // 暂停/断联期间在 inst-a 上做目录变更（回退后必须仍然有效）
  await http(portOf('inst-a'), '/register', {
    method: 'POST',
    body: { id: 'pause-ep', address: '10.99.0.1:9000', labels: { env: 'canary', zone: 'edge' } },
  });
  await http(portOf('inst-a'), '/labels', {
    method: 'POST',
    body: { id: 'inst-a-ep-01', labels: { region: 'eu', tier: 'gpu', env: 'canary', zone: 'edge', instance: 'inst-a' } satisfies Labels },
  });
  await http(portOf('inst-a'), '/deregister', { method: 'POST', body: { id: 'inst-a-ep-02' } });
  const qPause = await http<GroupQueryResult>(portOf('inst-a'), '/groups?group=canary&limit=25');
  check('断联期间目录请求照常处理（登记/标签/注销/查询）',
    qPause.members.some((m) => m.endpointId === 'pause-ep'),
    `canary 成员 ${qPause.members.length} 条含 pause-ep`);

  // ---------- 8. 继续发布：发布端常驻进程被强杀后重启，第二批完成 ----------
  heading('步骤 8  继续发布：publisher serve 进程记录 1 条确认后被 SIGKILL，重启后完成第二批');
  publisher(['resume']);
  const daemon1 = await startPublisherDaemon(1); // 记录 1 条确认后强杀自己
  await waitExit(daemon1);
  console.log(`  publisher serve(pid=${daemon1.pid}) 记录 1 条确认后被 SIGKILL`);
  check('发布端强杀：inst-c 已确认 v2，inst-d 尚未收到切换动作',
    (await stateOf('inst-c')).activeRuleVersion === 2 &&
      (await stateOf('inst-d')).activeRuleVersion === 1);
  printProgress(pub.releaseStatus(releaseId)!);
  const daemon2 = await startPublisherDaemon(); // 发布端重启：从 outbox 继续
  await waitFor('发布端重启后继续投递，发布完成', () => {
    // 只读连接每次重新查询（WAL 下能读到新提交）
    const s = new PublisherDB(PUBLISHER_DB, true);
    const st = s.releaseStatus(releaseId)!;
    s.close();
    return st.state === 'complete';
  }, 15_000);
  check('inst-d 在发布端重启后收到切换并确认', (await stateOf('inst-d')).activeRuleVersion === 2);
  const st8 = pub.releaseStatus(releaseId)!;
  printProgress(st8);
  check('发布完成，4 个实例全部确认 v2',
    st8.state === 'complete' &&
      (await Promise.all(INSTANCES.map(stateOf))).every((s) => s.activeRuleVersion === 2));
  const stamps = pub.batchTimestamps(releaseId);
  for (const s of stamps) {
    console.log(`    批次${s.batchIndex}: state=${s.state}, activated=${s.activatedAt}, done=${s.doneAt}`);
  }
  check('第二批放行不早于第一批全部确认收尾（持久化时间戳）',
    stamps.length === 2 &&
      stamps[0]!.activatedAt !== null && stamps[0]!.doneAt !== null &&
      stamps[1]!.activatedAt !== null &&
      stamps[0]!.doneAt! <= stamps[1]!.activatedAt!);
  console.log('  分组结果（v2，inst-c）:');
  await printGroups('inst-c', ['canary', 'edge', 'gpu-pool']);
  const qEmpty = await http<GroupQueryResult>(portOf('inst-c'), '/groups?group=no-such-group&limit=5');
  check('v2 下空组查询仍恰好检查 32 条', qEmpty.inspected === 32 && qEmpty.members.length === 0);
  daemon2.proc.kill('SIGTERM');
  await waitExit(daemon2);

  // ---------- 9. 回退：发布端强杀于投递中途 + 确认丢失 + 实例强杀重启 ----------
  heading('步骤 9  回退：发布端投递 2 条确认后被强杀；inst-c 确认丢失；inst-d 应用后被强杀');
  publisher(['rollback']);
  // 故障注入：inst-c 提交后丢弃 1 条确认；inst-d 提交后、应答前强杀自己
  await http(portOf('inst-c'), '/admin/drop-acks', { method: 'POST', body: { count: 1 } });
  await http(portOf('inst-d'), '/admin/crash-on-apply', { method: 'POST', body: { kinds: ['rollback'] } });
  // 发布端记录 2 条确认（inst-a、inst-b）后被 SIGKILL —— 投递中途崩溃
  publisher(['tick', '--crash-after-acks=2'], { expectKill: true });
  console.log('  发布端 tick 进程记录 2 条确认后被 SIGKILL（inst-c/inst-d 的回退动作尚未投递）');
  const st9a = pub.releaseStatus(releaseId)!;
  printProgress(st9a);
  check('发布端重启后可见：inst-a/inst-b 已确认回退，inst-c/inst-d 仍待投递',
    st9a.instances.find((i) => i.instanceId === 'inst-a')!.state === 'reverted' &&
      st9a.instances.find((i) => i.instanceId === 'inst-b')!.state === 'reverted' &&
      st9a.instances.find((i) => i.instanceId === 'inst-c')!.state === 'reverting' &&
      st9a.instances.find((i) => i.instanceId === 'inst-d')!.state === 'reverting');
  check('inst-a/inst-b 已恢复 v1，inst-c/inst-d 仍是 v2',
    (await stateOf('inst-a')).activeRuleVersion === 1 &&
      (await stateOf('inst-b')).activeRuleVersion === 1 &&
      (await stateOf('inst-c')).activeRuleVersion === 2 &&
      (await stateOf('inst-d')).activeRuleVersion === 2);
  // 发布端重启（新进程）继续投递：inst-c 确认被丢弃、inst-d 应用后强杀自己
  const t9 = publisher(['tick']);
  console.log(`  投递事件: ${t9.events.join(' | ')}`);
  check('inst-c 确认丢失 + inst-d 应用后被强杀（两条投递都失败）',
    t9.events.some((e: string) => e.startsWith('fail:rollback:inst-c')) &&
      t9.events.some((e: string) => e.startsWith('fail:rollback:inst-d')));
  const stC = await stateOf('inst-c');
  check('确认丢失：inst-c 实际已提交回退（v1），发布端仍显示 reverting',
    stC.activeRuleVersion === 1 &&
      pub.releaseStatus(releaseId)!.instances.find((i) => i.instanceId === 'inst-c')!.state === 'reverting',
    `实例=v${stC.activeRuleVersion}`);
  await waitFor('inst-d 进程已退出', () => procs.get('inst-d')!.proc.signalCode !== null, 5_000);
  // inst-d 重启：自己文件里已是 v1；发布端重发回退动作，两端各自恢复
  procs.set('inst-d', await startInstance('inst-d'));
  const t10 = publisher(['tick']);
  console.log(`  投递事件: ${t10.events.join(' | ')}`);
  check('重发回退动作只生效一次（inst-c/inst-d 均应答 duplicate）',
    t10.events.some((e: string) => e.startsWith('ack:rollback:inst-c:duplicate')) &&
      t10.events.some((e: string) => e.startsWith('ack:rollback:inst-d:duplicate')));
  const st9b = pub.releaseStatus(releaseId)!;
  printProgress(st9b);
  check('全部实例确认回退完成',
    st9b.state === 'reverted' && st9b.instances.every((i) => i.state === 'reverted'));
  const [stC2, stD2] = await Promise.all([stateOf('inst-c'), stateOf('inst-d')]);
  check('inst-c/inst-d 动作去重（各 3 条已应用：sync-rules + switch + rollback）',
    stC2.appliedActions === 3 && stC2.duplicateActions >= 1 &&
      stD2.appliedActions === 3 && stD2.duplicateActions >= 1,
    `inst-c applied=${stC2.appliedActions} dup=${stC2.duplicateActions}; inst-d applied=${stD2.appliedActions} dup=${stD2.duplicateActions}`);

  // ---------- 10. 回退结果：各实例恢复发布前版本，期间目录变更保留，重归类 ≤32 ----------
  heading('步骤 10  回退结果：版本恢复 v1、暂停期目录变更保留、重归类上限 32');
  await waitFor('inst-d 重启后本地 worker 把回退重归类消化到 32 条上限', async () =>
    (await workOf('inst-d', releaseId)).rollback.logged === 32, 10_000);
  for (const id of INSTANCES) {
    const w = await workOf(id, releaseId);
    console.log(`  ${id}: switch 重归类 ${w.switch.logged} 条, rollback 重归类 ${w.rollback.logged} 条（上限各 32）`);
    check(`${id} 切换/回退额外重新归类均 ≤ 32`,
      w.switch.logged <= 32 && w.rollback.logged <= 32,
      `switch=${w.switch.logged} rollback=${w.rollback.logged}`);
  }
  const workC = await workOf('inst-c', releaseId);
  check('inst-c 回退队列未因重发重复入队（40 条入队 = 32 已归类 + 8 残留）',
    workC.rollback.logged + workC.rollback.pending === 40,
    `logged=${workC.rollback.logged} pending=${workC.rollback.pending}`);
  const epsA = (await http<{ endpoints: any[] }>(portOf('inst-a'), '/endpoints')).endpoints;
  check('暂停期登记的 pause-ep 仍然存在且活动',
    epsA.some((e) => e.id === 'pause-ep' && e.deregisteredAt === null));
  check('inst-a-ep-01 的标签更新保留',
    (() => { const e = epsA.find((x) => x.id === 'inst-a-ep-01')!; return e.labels.zone === 'edge' && e.labels.env === 'canary'; })());
  check('inst-a-ep-02 保持已注销',
    epsA.find((e) => e.id === 'inst-a-ep-02')!.deregisteredAt !== null);
  const q3 = await http<GroupQueryResult>(portOf('inst-a'), '/groups?group=canary&limit=20');
  check('回退后查询返回 v1 版本且满足检查条数预算',
    q3.ruleVersion === 1 && q3.inspected <= q3.members.length + 32,
    `v${q3.ruleVersion} inspected=${q3.inspected} returned=${q3.members.length}`);
  console.log('  分组结果（回退后 v1，inst-a）:');
  await printGroups('inst-a', ['gpu-pool', 'canary', 'default']);

  // ---------- 11. 迟到动作：重发只生效一次；作废动作迟到送达被拒绝 ----------
  heading('步骤 11  迟到动作：重发同一动作只生效一次；被回退作废的切换动作迟到送达被拒绝');
  const replaySwitch = publisher(['replay-action', '--instance=inst-a', '--kind=switch']);
  const ackS = replaySwitch.ack as ActionAck;
  console.log(`  重放 switch(seq=${pub.findAction('inst-a', 'switch')!.seq}) → result=${ackS.result} 当前=v${ackS.activeRuleVersion} lastSeq=${ackS.lastSeq}`);
  check('重发同一切换动作被去重（duplicate），实例保持 v1',
    ackS.result === 'duplicate' && ackS.activeRuleVersion === 1);
  // 构造真正的迟到动作：inst-b 离线时放行新发布的第一批（switch 生成但投递失败），
  // 随即回退作废该 switch；inst-b 上线后只收到 rollback；此时作废的 switch 迟到送达
  killHard(procs.get('inst-b')!);
  await waitExit(procs.get('inst-b')!);
  const { readFileSync, writeFileSync } = await import('node:fs');
  const rulesV2 = JSON.parse(readFileSync(join(DATA, 'rules-v2.json'), 'utf8')) as unknown[];
  writeFileSync(
    join(RUN, 'release-late.json'),
    JSON.stringify({ note: '迟到动作验证', rules: rulesV2, batches: [['inst-b']] }),
  );
  const rel2 = publisher(['release', join(RUN, 'release-late.json')]);
  const t11a = publisher(['tick']);
  console.log(`  inst-b 离线中，放行发布 ${rel2.releaseId} 第一批: ${t11a.events.join(' | ')}`);
  check('inst-b 离线，切换动作投递失败留在 outbox',
    t11a.events.some((e: string) => e.startsWith('fail:switch:inst-b')));
  publisher(['rollback']);
  procs.set('inst-b', await startInstance('inst-b'));
  const t11b = publisher(['tick']);
  console.log(`  inst-b 上线后投递: ${t11b.events.join(' | ')}`);
  check('inst-b 只收到回退动作（作废的 switch 不再投递），从未切换直接确认',
    t11b.events.some((e: string) => e.startsWith('ack:rollback:inst-b:applied')) &&
      !t11b.events.some((e: string) => e.startsWith('ack:switch:inst-b')));
  const replayLate = publisher(['replay-action', '--instance=inst-b', '--kind=switch']);
  const ackL = replayLate.ack as ActionAck;
  console.log(`  作废 switch 迟到送达 → result=${ackL.result} 当前=v${ackL.activeRuleVersion} lastSeq=${ackL.lastSeq}`);
  check('作废切换动作迟到送达被按序号拒绝（stale），实例保持 v1',
    ackL.result === 'stale' && ackL.activeRuleVersion === 1);
  check('发布端状态未被迟到动作改写（两个发布均 reverted）',
    pub.releaseStatus(releaseId)!.state === 'reverted' &&
      pub.releaseStatus(rel2.releaseId)!.state === 'reverted' &&
      pub.releaseStatus(rel2.releaseId)!.instances[0]!.state === 'reverted');
  const stA = await stateOf('inst-a');
  const stB3 = await stateOf('inst-b');
  check('实例记录了被去重/拒绝的迟到动作',
    stA.duplicateActions >= 1 && stB3.staleActions >= 1,
    `inst-a dup=${stA.duplicateActions}; inst-b stale=${stB3.staleActions}`);

  // ---------- 汇总 ----------
  heading('汇总');
  const finalStatus = pub.releaseStatus(releaseId)!;
  printProgress(finalStatus);
  console.log(`  迟到动作验证发布 ${rel2.releaseId}: state=${pub.releaseStatus(rel2.releaseId)!.state}`);
  console.log('  各实例最终状态:');
  for (const id of INSTANCES) {
    const st = await stateOf(id);
    const w = await workOf(id, releaseId);
    console.log(
      `    ${id}: 规则 v${st.activeRuleVersion} 快照#${st.lastSnapshot} 端点 ${st.activeEndpoints} ` +
        `动作 applied=${st.appliedActions} dup=${st.duplicateActions} stale=${st.staleActions} ` +
        `重归类 switch=${w.switch.logged} rollback=${w.rollback.logged}`,
    );
  }
  console.log('  分组结果（最终，全部实例 v1 规则）:');
  for (const id of INSTANCES) {
    const q = await http<GroupQueryResult>(portOf(id), '/groups?group=default&limit=3');
    console.log(`    ${id}: default 组返回 ${q.members.length} 条（v${q.ruleVersion} 快照#${q.snapshot} 检查${q.inspected}条）`);
  }
  pub.close();

  for (const p of procs.values()) killHard(p);
  const totalMs = Date.now() - startedAt;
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

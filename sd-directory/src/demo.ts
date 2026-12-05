import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { rmSync, mkdirSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { ReleaseStore } from './release-store.js';
import { InstanceLocalStore } from './local-store.js';
import type { GroupQueryResult, HubStatus } from './types.js';

const ROOT = join(import.meta.dirname, '..');
const DATA = join(ROOT, 'data');
const RUN = join(ROOT, 'run');
const HUB_DB = join(RUN, 'release.sqlite');
const HUB_PORT = 9190;
const HUB_URL = `http://127.0.0.1:${HUB_PORT}`;
const INSTANCES = ['inst-a', 'inst-b', 'inst-c', 'inst-d'] as const;
const INST_PORT: Record<string, number> = {
  'inst-a': 9100,
  'inst-b': 9101,
  'inst-c': 9102,
  'inst-d': 9103,
};
const dbOf = (id: string): string => join(RUN, `${id}.sqlite`);
const releaseFile = join(DATA, 'release-v2.json');
const rulesV1File = join(DATA, 'rules-v1.json');
const LIMIT_QUERY = 50;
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

// ---------------- HTTP 辅助 ----------------

async function api<T>(port: number, path: string, init?: { method?: string; body?: unknown }): Promise<T> {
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

async function hubApi<T>(path: string, init?: { method?: string; body?: unknown }): Promise<T> {
  return api<T>(HUB_PORT, path, init);
}

async function waitFor(desc: string, fn: () => boolean, timeoutMs = 12_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fn()) return;
    await delay(100);
  }
  throw new Error(`等待超时: ${desc}`);
}

// ---------------- 进程编排 ----------------

interface ProcHandle {
  id: string;
  port: number;
  pid: number;
  proc: ChildProcess;
}

const tracked: ChildProcess[] = [];

function spawnReady(
  label: string,
  args: string[],
  readyPrefix: string,
  readyParse: (line: string) => { port: number } | null,
): Promise<ProcHandle & { readyLine: string }> {
  return new Promise((resolve, reject) => {
    const proc = spawn(process.execPath, ['--import', 'tsx', ...args], {
      cwd: ROOT,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    tracked.push(proc);
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) reject(new Error(`${label} 启动超时`));
    }, 15_000);
    proc.stdout?.on('data', (buf: Buffer) => {
      const line = buf.toString().trim();
      if (!line) return;
      if (line.startsWith(readyPrefix) && !settled) {
        const parsed = readyParse(line);
        if (parsed) {
          settled = true;
          clearTimeout(timer);
          resolve({ id: label, port: parsed.port, pid: proc.pid!, proc, readyLine: line });
        }
      }
      console.log(`  [${label}:out] ${line}`);
    });
    proc.stderr?.on('data', (buf: Buffer) => {
      const line = buf.toString().trim();
      if (line && !line.includes('ExperimentalWarning') && !line.includes('trace-warnings') && !line.includes('SQLite is an experimental')) {
        console.log(`  [${label}:err] ${line}`);
      }
    });
    proc.on('exit', (code, signal) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error(`${label} 提前退出 code=${code} signal=${signal}`));
      }
    });
  });
}

function startHub(worker: boolean): Promise<ProcHandle> {
  return spawnReady(
    'hub',
    [join(ROOT, 'src', 'cli.ts'), 'hub', `--db=${HUB_DB}`, `--port=${HUB_PORT}`,
     '--tick-ms=150', ...(worker ? [] : ['--suspend-worker'])],
    'HUB_READY',
    (line) => ({ port: Number(line.split(' ')[1]) }),
  );
}

function startInstance(id: string, port: number, worker: boolean): Promise<ProcHandle> {
  return spawnReady(
    id,
    [join(ROOT, 'src', 'cli.ts'), 'instance', `--instance=${id}`, `--db=${dbOf(id)}`,
     `--port=${port}`, `--hub=${HUB_URL}`, '--tick-ms=150',
     ...(worker ? [] : ['--no-worker'])],
    'INSTANCE_READY',
    (line) => ({ port: Number(line.split(' ')[2]) }),
  );
}

function killHard(p: ProcHandle | ChildProcess | null): void {
  if (!p) return;
  const proc = 'proc' in p ? p.proc : p;
  try {
    proc.kill('SIGKILL');
  } catch {
    /* 已退出 */
  }
}

async function waitExit(p: ProcHandle): Promise<void> {
  if (p.proc.exitCode === null && p.proc.signalCode === null) {
    await new Promise<void>((res) => p.proc.on('exit', () => res()));
  }
}

function pub(args: string[]): any {
  const r = spawnSync(
    process.execPath,
    ['--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'publisher', `--hub=${HUB_URL}`, ...args],
    { cwd: ROOT },
  );
  if (r.status !== 0) {
    throw new Error(`publisher ${args.join(' ')} 失败:\n${r.stderr.toString()}\n${r.stdout.toString()}`);
  }
  return JSON.parse(r.stdout.toString());
}

function cleanupAll(): void {
  for (const p of tracked) {
    try {
      if (p.exitCode === null) p.kill('SIGKILL');
    } catch {
      /* ignore */
    }
  }
}
process.on('SIGINT', () => {
  cleanupAll();
  process.exit(130);
});
process.on('SIGTERM', () => {
  cleanupAll();
  process.exit(143);
});

// ---------------- 主流程 ----------------

async function main(): Promise<void> {
  console.log('本地服务发现目录 — 发布状态库故障 / 实例独立读写 / 重启补确认 / 自动恢复 核对演示');
  console.log(`一条离线命令 run-demo.sh 驱动；硬上限 80 秒，开始于 ${new Date().toISOString()}`);

  // ---------- 步骤 0：清理与数据 ----------
  heading('步骤 0  清理 run/ 并重新生成离线数据（规则 v1/v2、每实例 40 条端点）');
  rmSync(RUN, { recursive: true, force: true });
  mkdirSync(RUN, { recursive: true });
  const seed = spawnSync(process.execPath, ['--import', 'tsx', join(ROOT, 'src', 'seed-data.ts')], {
    cwd: ROOT,
  });
  if (seed.status !== 0) throw new Error(seed.stderr.toString());
  process.stdout.write(seed.stdout);

  // ---------- 步骤 1：发布状态库 Hub + 规则 v1 ----------
  heading('步骤 1  启动发布状态库 Hub（run/release.sqlite），提交规则 v1 目录');
  let hub = await startHub(false); // 首进程定时器挂起，编排用确定性 /tick
  console.log(`  Hub pid=${hub.pid} port=${hub.port}`);
  const v1 = pub(['add-rules', rulesV1File, '--note=初始规则']);
  check('发布状态库已提交规则 v1', v1.ruleVersion === 1, `version=${v1.ruleVersion}`);
  const health = await hubApi<{ ok: boolean; role: string }>('/health');
  check('Hub 健康检查正常', health.ok === true && health.role === 'hub');

  // ---------- 步骤 2：初始化 4 个实例各自的本地库 ----------
  heading('步骤 2  初始化 4 个目录实例的本地库（各自 SQLite：v1 规则 + 40 条登记）并启动进程');
  const procs = new Map<string, ProcHandle>();
  for (const id of INSTANCES) {
    const init = spawnSync(
      process.execPath,
      ['--import', 'tsx', join(ROOT, 'src', 'cli.ts'), 'init-instance',
       `--db=${dbOf(id)}`, `--instance=${id}`, `--rules=${rulesV1File}`,
       `--data=${join(DATA, `endpoints-${id}.json`)}`],
      { cwd: ROOT },
    );
    if (init.status !== 0) throw new Error(init.stderr.toString());
    const out = JSON.parse(init.stdout.toString()) as { registered: number; state: { activeRuleVersion: number; activeEndpoints: number } };
    const p = await startInstance(id, INST_PORT[id]!, false); // 定时器挂起，确定性节拍驱动
    procs.set(id, p);
    console.log(`  ${id}: 本地初始化登记 ${out.registered} 条；进程 pid=${p.pid} port=${p.port}`);
  }
  const portOf = (id: string): number => procs.get(id)!.port;

  // 演示自身用只读连接独立核对各库（不经过被试进程的 API）
  const hubRo = new ReleaseStore(HUB_DB, true);
  const ro = new Map<string, InstanceLocalStore>();
  for (const id of INSTANCES) ro.set(id, new InstanceLocalStore(dbOf(id), id, true));
  const roOf = (id: string): InstanceLocalStore => ro.get(id)!;

  for (const id of INSTANCES) {
    const s = roOf(id).instanceState();
    check(`${id} 已初始化：本地生效 v1、40 条活动登记`,
      s.activeRuleVersion === 1 && s.activeEndpoints === 40,
      `v${s.activeRuleVersion}, ${s.activeEndpoints} endpoints`);
  }

  // ---------- 步骤 3：发布前查询不变量 ----------
  heading('步骤 3  发布前查询：按本地最后生效规则 v1 查组；快照一致；inspected ≤ 返回+32');
  const q1 = await api<GroupQueryResult>(portOf('inst-a'), '/groups?group=default&limit=10');
  console.log(`  inst-a default: 返回 ${q1.members.length}，v${q1.ruleVersion}，快照 #${q1.snapshot}，检查 ${q1.inspected}`);
  check('发布前查询版本为 v1', q1.ruleVersion === 1);
  check('inspected ≤ 返回条数 + 32', q1.inspected <= q1.members.length + 32,
    `inspected=${q1.inspected}, returned=${q1.members.length}`);
  const direct1 = roOf('inst-a').queryGroup('default', 10);
  check('HTTP 查询与只读直连同一本地快照结果一致',
    direct1.ruleVersion === q1.ruleVersion &&
      direct1.members.length === q1.members.length &&
      direct1.members.every((m, i) => m.endpointId === q1.members[i]!.endpointId));
  const qEmpty = await api<GroupQueryResult>(portOf('inst-c'), '/groups?group=no-such-group&limit=5');
  check('空组查询恰好检查 32 条后停止', qEmpty.inspected === 32 && qEmpty.members.length === 0,
    `inspected=${qEmpty.inspected}`);

  // ---------- 步骤 4：创建发布 + 暂停语义 ----------
  heading('步骤 4  Hub 提交 v2 两批名单（批0=a,b；批1=c,d）；立即暂停，暂停态不激活任何实例');
  const rel = pub(['release', releaseFile]) as { ok: true; releaseId: string; targetVersion: number };
  const releaseId = rel.releaseId;
  console.log(`  同一发布 ${releaseId}，目标 v${rel.targetVersion}`);
  const stCreated = pub(['status']).status as HubStatus;
  check('发布创建：running、currentBatch=-1、2 批、4 实例均 pending 且各自 base=v1',
    stCreated.state === 'running' && stCreated.currentBatch === -1 && stCreated.totalBatches === 2 &&
      stCreated.instances.length === 4 &&
      stCreated.instances.every((i) => i.switchState === 'pending' && i.baseVersion === 1));
  pub(['pause']);
  const stPaused = (pub(['status']).status as HubStatus);
  check('暂停标志持久化在发布状态库', stPaused.paused === true);
  const hubTickPaused = await hubApi<{ action: string }>('/tick', { method: 'POST' });
  check('暂停态 Hub 节拍不激活批次', hubTickPaused.action.startsWith('paused'), `action=${hubTickPaused.action}`);
  const tickAIdle = await api<{ actions: string[] }>(portOf('inst-a'), '/worker/tick', { method: 'POST', body: {} });
  check('暂停态实例 pull 不到命令（idle）', tickAIdle.actions.includes('idle'),
    `actions=${tickAIdle.actions.join(',')}`);
  check('暂停期间 4 实例本地全部停留 v1', INSTANCES.every((id) => roOf(id).instanceState().activeRuleVersion === 1));

  // ---------- 步骤 5：第一批放行；inst-a 落盘确认；inst-b 落盘后确认前被强杀 ----------
  heading('步骤 5  继续后放行第一批：inst-a 落盘并确认；inst-b 落盘后、确认前被 SIGKILL');
  pub(['resume']);
  const t0 = await hubApi<{ action: string }>('/tick', { method: 'POST' });
  check('Hub 节拍激活第一批（a,b 命令可取）', t0.action === 'activated-batch:0', `action=${t0.action}`);
  const stBatch0 = hubRo.status(releaseId)!;
  check('第一批批次 active，a/b switch=available，第二批仍 pending',
    stBatch0.batches[0]!.state === 'active' &&
      stBatch0.instances.filter((i) => i.batchIndex === 0).every((i) => i.switchState === 'available') &&
      stBatch0.batches[1]!.state === 'pending');

  // inst-a：一个确定性节拍完成 应用v2 → 本地重归类32 → ack 确认
  const tickA = await api<{ actions: string[] }>(portOf('inst-a'), '/worker/tick', { method: 'POST', body: {} });
  console.log(`  inst-a 节拍动作: ${tickA.actions.join(' | ')}`);
  const keyA = `${releaseId}:inst-a:switch`;
  check('inst-a 本地实际落盘切换 v2', roOf('inst-a').instanceState().activeRuleVersion === 2);
  check('inst-a 节拍含 applied/drained=32/acked',
    tickA.actions.some((a) => a.startsWith('applied:switch->v2')) &&
      tickA.actions.some((a) => a === 'drained:switch=32') &&
      tickA.actions.some((a) => a.includes(keyA)));
  check('inst-a switch 重归类硬预算 = 32', roOf('inst-a').workLogged(releaseId, 'switch') === 32);
  const infoA = hubRo.status(releaseId)!.instances.find((i) => i.instanceId === 'inst-a')!;
  check('发布库在实例落盘后才登记 inst-a 确认',
    infoA.switchState === 'confirmed' && infoA.switchConfirmedAt !== null);

  // inst-b：先做一条重启前必须可见的目录变更，再武装「落盘后崩溃」
  await api(portOf('inst-b'), '/register', {
    method: 'POST',
    body: { id: 'precrash-b-ep', address: '10.99.0.2:9000', labels: { env: 'canary', zone: 'edge' } },
  });
  check('inst-b 崩溃前登记 precrash-b-ep 已本地确认',
    roOf('inst-b').getEndpoint('precrash-b-ep')?.deregisteredAt === null);
  await api(portOf('inst-b'), '/admin/fault', { method: 'POST', body: { crashAfterApply: 'switch' } });
  let crashHttpError = false;
  try {
    await api(portOf('inst-b'), '/worker/tick', { method: 'POST', body: {} });
  } catch {
    crashHttpError = true;
  }
  const bProc = procs.get('inst-b')!;
  await waitExit(bProc);
  const keyB = `${releaseId}:inst-b:switch`;
  const tb = roOf('inst-b').getTransition(keyB);
  console.log(`  inst-b(pid=${bProc.pid}) 已 SIGKILL（HTTP 中断=${crashHttpError}）；台账:`,
    tb ? `v${tb.fromVersion}->v${tb.toVersion} applied=${tb.appliedAt} acked=${tb.ackedAt ?? 'NULL'}` : '缺失');
  check('inst-b 切换已实际落盘到本地库（v2 台账存在）', !!tb && tb.toVersion === 2);
  check('落盘后确认前被强杀：本地 ackedAt 为空（待补确认）', tb?.ackedAt === null);
  check('本地只生效一次：该 key 生效事件恰好 1 条', roOf('inst-b').applyEventCount(keyB) === 1);
  check('强杀后 inst-b 版本已是最后生效规则 v2', roOf('inst-b').instanceState().activeRuleVersion === 2);
  check('崩溃窗口内 inst-b switch 重归类尚未执行（work_log=0）',
    roOf('inst-b').workLogged(releaseId, 'switch') === 0);
  const infoB = hubRo.status(releaseId)!.instances.find((i) => i.instanceId === 'inst-b')!;
  check('发布状态库此时仍未收到 inst-b 确认（确认发生在落盘之后）',
    infoB.switchState === 'available' && infoB.switchConfirmedAt === null);

  // ---------- 步骤 6：暂停 + 发布状态库故障 ----------
  heading('步骤 6  暂停发布（暂停态落库）后 SIGKILL Hub：发布状态库暂时不可读写');
  pub(['pause']);
  check('故障前暂停态已持久化', (pub(['status']).status as HubStatus).paused === true);
  killHard(hub);
  await waitExit(hub);
  let hubReachable = true;
  try {
    await hubApi('/health');
  } catch {
    hubReachable = false;
  }
  check('发布状态库不可读写：Hub 端口连接被拒', hubReachable === false);
  let publisherWorksDuringOutage = true;
  try {
    pub(['status']);
  } catch {
    publisherWorksDuringOutage = false;
  }
  check('发布端短命令在库故障时失败（目录实例能力不依赖它）', publisherWorksDuringOutage === false);
  console.log('  run/ 下各库文件仍在（状态持久化）:',
    ['release.sqlite', 'inst-a.sqlite', 'inst-b.sqlite', 'inst-c.sqlite', 'inst-d.sqlite']
      .map((f) => `${f}=${existsSync(join(RUN, f))}`).join(' '));

  // ---------- 步骤 7：故障中重启 inst-b + 故障期目录读写 ----------
  heading('步骤 7  故障中以同一本地库重启 inst-b（真实定时器 worker）：独立读写、重启前变更可见');
  const bRestarted = await startInstance('inst-b', INST_PORT['inst-b']!, true);
  procs.set('inst-b', bRestarted);
  await delay(900); // 让重启进程的节拍在 Hub 不可达期间跑若干轮
  const bState = await api<{ activeRuleVersion: number; pendingAcks: number }>(portOf('inst-b'), '/state');
  check('重启后 inst-b 凭本地库恢复最后生效规则 v2', bState.activeRuleVersion === 2, `v${bState.activeRuleVersion}`);
  check('重启后补确认 outbox 仍有 1 条（跨重启保留）', bState.pendingAcks === 1, `pendingAcks=${bState.pendingAcks}`);
  const qb = await api<GroupQueryResult>(portOf('inst-b'), `/groups?group=canary&limit=${LIMIT_QUERY}`);
  check('故障中按自己最后生效的 v2 规则查组，成员均命中 v2-canary',
    qb.ruleVersion === 2 && qb.members.length > 0 && qb.members.every((m) => m.matchedRule === 'v2-canary'),
    `members=${qb.members.length}`);
  check('重启前已确认的 precrash-b-ep 重启后仍可见',
    qb.members.some((m) => m.endpointId === 'precrash-b-ep'));
  const bEndpoints = await api<{ endpoints: Array<{ id: string; deregisteredAt: string | null }> }>(
    portOf('inst-b'), '/endpoints');
  check('重启前 40 条种子登记全部可见',
    bEndpoints.endpoints.filter((e) => e.id.startsWith('inst-b-ep-') && e.deregisteredAt === null).length === 40);
  await waitFor('故障期间重启实例本地仍把 switch 重归类消化到 32 上限',
    () => roOf('inst-b').workLogged(releaseId, 'switch') === 32, 8000);
  check('Hub 不可达期间 inst-b 的待确认行仍未被错误标记',
    roOf('inst-b').getTransition(keyB)?.ackedAt === null);

  heading('步骤 7b  发布库故障期间，inst-a / inst-b 继续确认登记、改标、注销');
  // inst-a（长运行进程，当前生效 v2）
  await api(portOf('inst-a'), '/register', {
    method: 'POST',
    body: { id: 'outage-a-ep', address: '10.99.0.1:9000', labels: { env: 'canary', zone: 'edge' } },
  });
  await api(portOf('inst-a'), '/labels', {
    method: 'POST',
    body: { id: 'inst-a-ep-01', labels: { region: 'eu', tier: 'gpu', env: 'canary', zone: 'edge', instance: 'inst-a' } },
  });
  await api(portOf('inst-a'), '/deregister', { method: 'POST', body: { id: 'inst-a-ep-02' } });
  // inst-b（故障中重启的进程）
  await api(portOf('inst-b'), '/register', {
    method: 'POST',
    body: { id: 'outage-b-ep', address: '10.99.0.2:9001', labels: { env: 'prod', region: 'us', tier: 'std', zone: 'core' } },
  });
  await api(portOf('inst-b'), '/labels', {
    method: 'POST',
    body: { id: 'inst-b-ep-01', labels: { region: 'us', tier: 'std', env: 'prod', zone: 'core', instance: 'inst-b', outage: 'yes' } },
  });
  await api(portOf('inst-b'), '/deregister', { method: 'POST', body: { id: 'inst-b-ep-03' } });
  console.log('  故障期写入：inst-a 登记 outage-a-ep / 改 inst-a-ep-01 标 / 注销 inst-a-ep-02；' +
    'inst-b 登记 outage-b-ep / 改 inst-b-ep-01 标 / 注销 inst-b-ep-03（HTTP 均本地确认）');
  check('故障期登记 outage-a-ep 本地可见且活动', roOf('inst-a').getEndpoint('outage-a-ep')?.deregisteredAt === null);
  check('故障期改标 inst-a-ep-01 已落盘（zone=edge）', roOf('inst-a').getEndpoint('inst-a-ep-01')?.labels.zone === 'edge');
  check('故障期注销 inst-a-ep-02 已落盘', roOf('inst-a').getEndpoint('inst-a-ep-02')?.deregisteredAt !== null);
  check('故障期登记 outage-b-ep（重启实例）本地可见', roOf('inst-b').getEndpoint('outage-b-ep')?.deregisteredAt === null);
  check('故障期改标 inst-b-ep-01 已落盘（outage=yes）', roOf('inst-b').getEndpoint('inst-b-ep-01')?.labels.outage === 'yes');
  check('故障期注销 inst-b-ep-03 已落盘', roOf('inst-b').getEndpoint('inst-b-ep-03')?.deregisteredAt !== null);
  // 故障期查询仍按最后生效规则：inst-a 已是 v2，canary 规则首条命中，
  // 且此时 canary 成员足够多、扫描预算内能到达 seq=41 的新登记
  const qCanOutageA = await api<GroupQueryResult>(portOf('inst-a'), `/groups?group=canary&limit=${LIMIT_QUERY}`);
  check('故障期 inst-a 按最后生效 v2 查 canary 组并包含 outage-a-ep',
    qCanOutageA.ruleVersion === 2 &&
      qCanOutageA.members.some((m) => m.endpointId === 'outage-a-ep') &&
      qCanOutageA.members.every((m) => m.matchedRule === 'v2-canary'),
    `members=${qCanOutageA.members.length}, inspected=${qCanOutageA.inspected}`);
  const clsOutageA = await api<{ ruleVersion: number; group: string; matchedRule: string | null }>(
    portOf('inst-a'), '/admin/classify?endpointId=outage-a-ep');
  check('故障期单端点归类也由本地最后生效的 v2 规则决定（outage-a-ep → canary/v2-canary）',
    clsOutageA.ruleVersion === 2 && clsOutageA.group === 'canary' && clsOutageA.matchedRule === 'v2-canary',
    JSON.stringify(clsOutageA));

  // ---------- 步骤 8：库恢复 → 自动接续同一发布/批次 + 补确认 + 暂停批收尾 ----------
  heading('步骤 8  发布状态库恢复：Hub 同库重启；实例自动补确认，同一发布/批次接续，暂停的第一批收尾');
  const hub2 = await startHub(true); // 真实定时器 worker，验证自动恢复
  hub = hub2;
  console.log(`  Hub 恢复 pid=${hub2.pid} port=${hub2.port}（复用 run/release.sqlite）`);
  await waitFor('inst-b 补确认 switch 且第一批在暂停态收尾', () => {
    const s = hubRo.status(releaseId);
    if (!s) return false;
    const ib = s.instances.find((i) => i.instanceId === 'inst-b')!;
    return ib.switchState === 'confirmed' && s.batches[0]!.state === 'done' &&
      s.paused === true && s.currentBatch === 0;
  }, 12_000);
  const batch0Stamp = hubRo.batchTimestamps(releaseId)[0]!;
  check('第一批收尾时间戳已落库（doneAt 非空）', batch0Stamp.doneAt !== null, `doneAt=${batch0Stamp.doneAt}`);
  const sRecovered = hubRo.status(releaseId)!;
  const infoBAfter = sRecovered.instances.find((i) => i.instanceId === 'inst-b')!;
  const tBAfter = roOf('inst-b').getTransition(keyB)!;
  check('库恢复后自动接续的是同一发布（releaseId 不变，未新建）', sRecovered.id === releaseId);
  check('暂停态在库中保留（paused=true）', sRecovered.paused === true);
  check('inst-b 落盘后的确认被补登到发布库',
    infoBAfter.switchState === 'confirmed' && infoBAfter.switchConfirmedAt !== null,
    `confirmedAt=${infoBAfter.switchConfirmedAt}`);
  check('inst-b 本地 outbox 已补确认（ackedAt 落时间）', tBAfter.ackedAt !== null);
  check('补确认/重放后本地迁移仍只生效一次（apply_events=1）', roOf('inst-b').applyEventCount(keyB) === 1);
  const allHubEvents = hubRo.events();
  check('Hub 两次启动均有 hub-start 事件（故障重启留痕）',
    allHubEvents.filter((e) => e.kind === 'hub-start').length === 2);
  check('Hub 事件流含 inst-b 的补确认 ack',
    hubRo.events(releaseId).some((e) => e.kind === 'ack' && e.detail.includes(keyB)));
  await delay(700); // 两个真实定时器多跑几轮，确认暂停栅栏不放行第二批
  const sStillPaused = hubRo.status(releaseId)!;
  check('暂停未继续前：第二批保持 pending，inst-c/d 仍 v1',
    sStillPaused.batches[1]!.state === 'pending' &&
      sStillPaused.instances.filter((i) => i.batchIndex === 1).every((i) => i.switchState === 'pending') &&
      roOf('inst-c').instanceState().activeRuleVersion === 1 &&
      roOf('inst-d').instanceState().activeRuleVersion === 1);

  // ---------- 步骤 9：继续 → 前批确认后放行第二批 → 完成 + 栅栏时间戳 ----------
  heading('步骤 9  操作者继续发布：第二批在前批确认收尾后自动放行；确定性节拍应用 c/d，Hub 自动收尾完成');
  pub(['resume']);
  await waitFor('继续后 Hub 自动激活第二批（前批已确认）', () => {
    const s = hubRo.status(releaseId)!;
    return s.batches[1]!.state === 'active' &&
      s.instances.filter((i) => i.batchIndex === 1).every((i) => i.switchState === 'available');
  }, 8000);
  const stampsEarly = hubRo.batchTimestamps(releaseId);
  check('批次栅栏：第一批激活 < 收尾 ≤ 第二批激活',
    stampsEarly[0]!.activatedAt !== null && stampsEarly[0]!.doneAt !== null &&
      stampsEarly[1]!.activatedAt !== null &&
      stampsEarly[0]!.activatedAt! < stampsEarly[0]!.doneAt! &&
      stampsEarly[0]!.doneAt! <= stampsEarly[1]!.activatedAt!,
    `b0 done=${stampsEarly[0]!.doneAt}, b1 activated=${stampsEarly[1]!.activatedAt}`);
  // 停掉 Hub 与 inst-b 的自动定时器，c/d 用确定性节拍（c/d 本就 --no-worker）
  await hubApi('/worker/suspend', { method: 'POST' });
  await api(portOf('inst-b'), '/worker/suspend', { method: 'POST' });
  const tickC = await api<{ actions: string[] }>(portOf('inst-c'), '/worker/tick', { method: 'POST', body: {} });
  const tickD = await api<{ actions: string[] }>(portOf('inst-d'), '/worker/tick', { method: 'POST', body: {} });
  console.log(`  inst-c 节拍: ${tickC.actions.join(' | ')}`);
  console.log(`  inst-d 节拍: ${tickD.actions.join(' | ')}`);
  check('inst-c 应用 v2 并确认、重归类 32',
    tickC.actions.some((a) => a.startsWith('applied:switch->v2')) &&
      tickC.actions.some((a) => a === 'drained:switch=32') &&
      hubRo.status(releaseId)!.instances.find((i) => i.instanceId === 'inst-c')!.switchState === 'confirmed');
  check('inst-d 应用 v2 并确认、重归类 32',
    tickD.actions.some((a) => a.startsWith('applied:switch->v2')) &&
      tickD.actions.some((a) => a === 'drained:switch=32') &&
      hubRo.status(releaseId)!.instances.find((i) => i.instanceId === 'inst-d')!.switchState === 'confirmed');
  // 恢复 Hub 定时器，由它把「第二批全部确认」推进到 complete（自动模式）
  await hubApi('/worker/resume', { method: 'POST' });
  await waitFor('第二批确认后发布自动进入 complete', () => hubRo.status(releaseId)!.state === 'complete', 8000);
  const sComplete = hubRo.status(releaseId)!;
  check('同一发布完成：state=complete，4 实例本地全部 v2',
    sComplete.id === releaseId && sComplete.state === 'complete' &&
      INSTANCES.every((id) => roOf(id).instanceState().activeRuleVersion === 2));
  const pubStatus = pub(['status']) as { status: HubStatus };
  check('发布端独立短进程重连 Hub 读到完整完成状态', pubStatus.status.id === releaseId && pubStatus.status.state === 'complete');
  await hubApi('/worker/suspend', { method: 'POST' });
  for (const id of INSTANCES) await api(portOf(id), '/worker/suspend', { method: 'POST' });
  await delay(400);
  check('全部定时器挂起后状态稳定（无偷跑/回退）',
    hubRo.status(releaseId)!.state === 'complete' &&
      INSTANCES.every((id) => roOf(id).instanceState().activeRuleVersion === 2));

  // ---------- 步骤 10：完成后查询核对 ----------
  heading('步骤 10  发布完成后的目录查询：v2 同快照成员、预算、故障期变更可查');
  const qC = await api<GroupQueryResult>(portOf('inst-c'), '/groups?group=canary&limit=8');
  check('inst-c canary 查询为 v2 且成员均命中 v2-canary',
    qC.ruleVersion === 2 && qC.members.length === 8 && qC.members.every((m) => m.matchedRule === 'v2-canary'),
    `members=${qC.members.length}, inspected=${qC.inspected}`);
  check('查询检查条数预算仍成立', qC.inspected <= qC.members.length + 32);
  const qCEmpty2 = await api<GroupQueryResult>(portOf('inst-c'), '/groups?group=ghost-group&limit=5');
  check('未被任何变更触及的 inst-c 空组查询恰好检查 32 条', qCEmpty2.inspected === 32 && qCEmpty2.members.length === 0);
  const qAcanary = await api<GroupQueryResult>(portOf('inst-a'), `/groups?group=canary&limit=${LIMIT_QUERY}`);
  check('inst-a v2 canary 含故障期登记的 outage-a-ep',
    qAcanary.ruleVersion === 2 && qAcanary.members.some((m) => m.endpointId === 'outage-a-ep'));
  const ep01InQuery = qAcanary.members.find((m) => m.endpointId === 'inst-a-ep-01');
  check('故障期改标的 inst-a-ep-01 在 v2 下按新标签归入 canary（标签值保留）',
    !!ep01InQuery && ep01InQuery.labels.zone === 'edge' && ep01InQuery.matchedRule === 'v2-canary');
  const qBcanary = await api<GroupQueryResult>(portOf('inst-b'), `/groups?group=canary&limit=${LIMIT_QUERY}`);
  check('inst-b v2 canary 含崩溃前登记 precrash-b-ep',
    qBcanary.ruleVersion === 2 && qBcanary.members.some((m) => m.endpointId === 'precrash-b-ep'));

  // ---------- 步骤 11：回退（各自 base 版本 + rollback 崩溃补确认 + 32 预算） ----------
  heading('步骤 11  回退：各实例恢复本次发布前各自版本；a/b/c 先处理 10 条；inst-d 落盘后确认前被强杀');
  for (const id of INSTANCES) await api(portOf(id), '/worker/suspend', { method: 'POST' });
  await hubApi('/worker/suspend', { method: 'POST' });
  const rb = pub(['rollback']) as { ok: true; status: HubStatus };
  check('回退已创建：发布进入 reverting', rb.status.state === 'reverting');
  const sRb0 = hubRo.status(releaseId)!;
  check('4 个实例均生成 rollback 命令且目标为各自 base=v1',
    sRb0.instances.length === 4 &&
      sRb0.instances.every((i) => i.rollbackState === 'available' &&
        i.rollbackKey === `${releaseId}:${i.instanceId}:rollback` && i.baseVersion === 1));

  for (const id of ['inst-a', 'inst-b', 'inst-c'] as const) {
    const tr = await api<{ actions: string[] }>(portOf(id), '/worker/tick', {
      method: 'POST',
      body: { drainLimit: 10 },
    });
    const keyRb = `${releaseId}:${id}:rollback`;
    check(`${id} 回退节拍：应用 rollback→v1、首批重归类 10、ack`,
      tr.actions.some((a) => a.startsWith('applied:rollback->v1')) &&
        tr.actions.some((a) => a === 'drained:rollback=10') &&
        tr.actions.some((a) => a.includes(keyRb)),
      `actions=${tr.actions.join(',')}`);
    check(`${id} 已实际恢复发布前版本 v1`, roOf(id).instanceState().activeRuleVersion === 1);
    check(`${id} 回退重归类首批 = 10`, roOf(id).workLogged(releaseId, 'rollback') === 10,
      `actual=${roOf(id).workLogged(releaseId, 'rollback')}`);
    const info = hubRo.status(releaseId)!.instances.find((i) => i.instanceId === id)!;
    check(`${id} 回退落盘确认已登记 Hub`, info.rollbackState === 'confirmed' && info.rollbackConfirmedAt !== null);
  }

  // inst-d：武装 rollback 落盘后崩溃
  await api(portOf('inst-d'), '/admin/fault', { method: 'POST', body: { crashAfterApply: 'rollback' } });
  try {
    await api(portOf('inst-d'), '/worker/tick', { method: 'POST', body: { drainLimit: 10 } });
  } catch {
    /* 进程被强杀，HTTP 可能中断 */
  }
  const dProc = procs.get('inst-d')!;
  await waitExit(dProc);
  const keyDRb = `${releaseId}:inst-d:rollback`;
  const td = roOf('inst-d').getTransition(keyDRb);
  console.log(`  inst-d(pid=${dProc.pid}) rollback 落盘后被 SIGKILL；台账:`,
    td ? `v${td.fromVersion}->v${td.toVersion} acked=${td.ackedAt ?? 'NULL'}` : '缺失');
  check('inst-d 回退已落盘恢复 v1，但确认未发出',
    roOf('inst-d').instanceState().activeRuleVersion === 1 && td?.ackedAt === null && td?.toVersion === 1);
  check('inst-d rollback 本地只生效一次（apply_events=1）', roOf('inst-d').applyEventCount(keyDRb) === 1);
  check('inst-d 崩溃时回退重归类尚未执行（work_log=0）', roOf('inst-d').workLogged(releaseId, 'rollback') === 0);
  check('Hub 中 inst-d 回退仍待确认，发布仍 reverting（3/4）',
    hubRo.status(releaseId)!.instances.find((i) => i.instanceId === 'inst-d')!.rollbackState === 'available' &&
      hubRo.status(releaseId)!.state === 'reverting');

  heading('步骤 12  故障中重启 inst-d：新进程真实 worker 补回退确认、消化到 32，Hub 判定回退完成');
  const dRestarted = await startInstance('inst-d', INST_PORT['inst-d']!, true);
  procs.set('inst-d', dRestarted);
  await waitFor('inst-d 重启后补确认 + 回退消化 32 + 发布 reverted', () => {
    const s = hubRo.status(releaseId);
    return !!s && s.state === 'reverted' &&
      roOf('inst-d').workLogged(releaseId, 'rollback') === 32 &&
      roOf('inst-d').getTransition(keyDRb)?.ackedAt !== null;
  }, 12_000);
  const sReverted = hubRo.status(releaseId)!;
  check('回退完成：同一发布 state=reverted 且有 revertedAt',
    sReverted.id === releaseId && sReverted.state === 'reverted' && sReverted.revertedAt !== null);
  check('inst-d 补确认后本地 rollback 仍只生效一次', roOf('inst-d').applyEventCount(keyDRb) === 1);
  check('inst-d 重启后回退重归类由新进程消化到 32（硬上限）',
    roOf('inst-d').workLogged(releaseId, 'rollback') === 32);

  // a/b/c 用确定性节拍把剩余预算补足到 32（每实例各自本地队列）
  for (const id of ['inst-a', 'inst-b', 'inst-c'] as const) {
    await api(portOf(id), '/worker/tick', { method: 'POST', body: {} });
  }
  for (const id of INSTANCES) {
    const sw = roOf(id).workLogged(releaseId, 'switch');
    const rbN = roOf(id).workLogged(releaseId, 'rollback');
    check(`${id} switch/rollback 重归类均为 32 且不超限`, sw === 32 && rbN === 32, `switch=${sw}, rollback=${rbN}`);
  }
  check('Hub 中 4 个实例 rollback 确认全部到齐（按 key 幂等）',
    hubRo.status(releaseId)!.instances.every((i) => i.rollbackState === 'confirmed'));

  // ---------- 步骤 13：回退后目录变更保留 + 版本优先级恢复可观测 ----------
  heading('步骤 13  回退保留故障/发布期已确认的目录变更；各实例恢复 v1 规则优先级');
  const epsA = roOf('inst-a').listEndpoints();
  check('故障期登记的 outage-a-ep 回退后仍活动', epsA.some((e) => e.id === 'outage-a-ep' && e.deregisteredAt === null));
  check('故障期改标的 inst-a-ep-01 标签更新保留',
    epsA.find((e) => e.id === 'inst-a-ep-01')!.labels.zone === 'edge' &&
      epsA.find((e) => e.id === 'inst-a-ep-01')!.labels.env === 'canary');
  check('故障期注销的 inst-a-ep-02 保持注销', epsA.find((e) => e.id === 'inst-a-ep-02')!.deregisteredAt !== null);
  const epsB = roOf('inst-b').listEndpoints();
  check('崩溃前登记 precrash-b-ep 与故障期 outage-b-ep 回退后均在',
    epsB.some((e) => e.id === 'precrash-b-ep' && e.deregisteredAt === null) &&
      epsB.some((e) => e.id === 'outage-b-ep' && e.deregisteredAt === null));
  check('inst-b 故障期改标/注销保留',
    epsB.find((e) => e.id === 'inst-b-ep-01')!.labels.outage === 'yes' &&
      epsB.find((e) => e.id === 'inst-b-ep-03')!.deregisteredAt !== null);
  const qGpuA = await api<GroupQueryResult>(portOf('inst-a'), `/groups?group=gpu-pool&limit=${LIMIT_QUERY}`);
  const ep01Gpu = qGpuA.members.find((m) => m.endpointId === 'inst-a-ep-01');
  check('回退后 inst-a 生效 v1：改标后的 ep-01 按 v1 首条规则归入 gpu-pool（v1-gpu）',
    qGpuA.ruleVersion === 1 && !!ep01Gpu && ep01Gpu.matchedRule === 'v1-gpu',
    `ruleVersion=${qGpuA.ruleVersion}, matched=${ep01Gpu?.matchedRule ?? 'absent'}`);
  const qCanA1 = await api<GroupQueryResult>(portOf('inst-a'), `/groups?group=canary&limit=${LIMIT_QUERY}`);
  check('回退后 inst-a canary 查询版本为 v1 且满足检查预算（晚登记端点受 32 非成员扫描上限保护）',
    qCanA1.ruleVersion === 1 && qCanA1.inspected <= qCanA1.members.length + 32,
    `inspected=${qCanA1.inspected}, returned=${qCanA1.members.length}`);
  // 晚登记端点（seq=41）在 v1 优先级下会落在组查询的 32 条非成员扫描预算之外，
  // 因此用与查询同一套 classify 逻辑的 /admin/classify 核对其归类由恢复后的 v1 规则决定
  const clsOutageA1 = await api<{ ruleVersion: number; group: string; matchedRule: string | null }>(
    portOf('inst-a'), '/admin/classify?endpointId=outage-a-ep');
  check('回退后保留变更 outage-a-ep 按恢复的各自版本 v1 归类 canary/v1-canary（标签未被回退改动）',
    clsOutageA1.ruleVersion === 1 && clsOutageA1.group === 'canary' && clsOutageA1.matchedRule === 'v1-canary',
    JSON.stringify(clsOutageA1));
  const qCanB1 = await api<GroupQueryResult>(portOf('inst-b'), `/groups?group=canary&limit=${LIMIT_QUERY}`);
  check('回退后 inst-b canary 查询版本为 v1 且预算成立',
    qCanB1.ruleVersion === 1 && qCanB1.inspected <= qCanB1.members.length + 32,
    `inspected=${qCanB1.inspected}, returned=${qCanB1.members.length}`);
  const clsPrecrashB1 = await api<{ ruleVersion: number; group: string; matchedRule: string | null }>(
    portOf('inst-b'), '/admin/classify?endpointId=precrash-b-ep');
  check('回退后 inst-b 崩溃前登记的 precrash-b-ep 按 v1 规则归类 canary/v1-canary（变更保留+版本恢复）',
    clsPrecrashB1.ruleVersion === 1 && clsPrecrashB1.group === 'canary' &&
      clsPrecrashB1.matchedRule === 'v1-canary',
    JSON.stringify(clsPrecrashB1));
  check('回退后查询预算约束仍成立',
    qGpuA.inspected <= qGpuA.members.length + 32 &&
      qCanA1.inspected <= qCanA1.members.length + 32 &&
      qCanB1.inspected <= qCanB1.members.length + 32);

  // ---------- 步骤 14：恢复真实定时器，验证自动模式稳定 ----------
  heading('步骤 14  恢复 Hub 与全部实例的真实定时器 worker：自动模式下最终状态稳定');
  await hubApi('/worker/resume', { method: 'POST' });
  for (const id of INSTANCES) await api(portOf(id), '/worker/resume', { method: 'POST' });
  await delay(800);
  const sFinal = hubRo.status(releaseId)!;
  check('真实定时器模式下发布保持 reverted、四实例保持各自 v1',
    sFinal.state === 'reverted' && INSTANCES.every((id) => roOf(id).instanceState().activeRuleVersion === 1));
  check('自动节拍未突破 32 预算、未产生重复迁移效果',
    INSTANCES.every((id) =>
      roOf(id).workLogged(releaseId, 'switch') === 32 &&
      roOf(id).workLogged(releaseId, 'rollback') === 32 &&
      roOf(id).allTransitions().every((t) => roOf(id).applyEventCount(t.key) === 1)));

  // ---------- 汇总核对报告（打印故障 / 重启 / 自动恢复全程的目录与批次状态） ----------
  heading('汇总  目录与批次状态核对总表');
  const finalStatus = hubRo.status(releaseId)!;
  console.log(`  发布 ${finalStatus.id}`);
  console.log(`    状态=${finalStatus.state} paused=${finalStatus.paused} 当前批=${finalStatus.currentBatch} ` +
    `base=v${finalStatus.baseVersion} target=v${finalStatus.targetVersion} revertedAt=${finalStatus.revertedAt}`);
  console.log('  批次栅栏时间戳:');
  for (const b of hubRo.batchTimestamps(releaseId)) {
    console.log(`    批次${b.batchIndex}: ${b.state} activated=${b.activatedAt ?? '-'} done=${b.doneAt ?? '-'}`);
  }
  console.log('  Hub 事件流（故障/重启/恢复留痕）:');
  for (const e of hubRo.events(releaseId)) {
    console.log(`    ${e.at.slice(11, 19)} ${e.kind.padEnd(18)} ${e.detail}`);
  }
  console.log('  各目录实例本地状态（独立 SQLite）:');
  for (const id of INSTANCES) {
    const s = roOf(id).instanceState();
    const trs = roOf(id).allTransitions();
    const trDesc = trs.map((t) =>
      `${t.kind} ${t.fromVersion}->${t.toVersion}${t.ackedAt ? ' acked' : ' UNACKED'} events=${roOf(id).applyEventCount(t.key)}`).join('; ');
    console.log(`    ${id}: db=${dbOf(id).split('/').pop()} 生效=v${s.activeRuleVersion} 快照=#${s.lastSnapshot} ` +
      `活动端点=${s.activeEndpoints} 待补确认=${s.pendingAcks} switch=${roOf(id).workLogged(releaseId, 'switch')} ` +
      `rollback=${roOf(id).workLogged(releaseId, 'rollback')}`);
    console.log(`      迁移台账: ${trDesc || '(无)'}`);
    const info = finalStatus.instances.find((i) => i.instanceId === id)!;
    console.log(`      Hub 确认: switch=${info.switchState}@${info.switchConfirmedAt?.slice(11, 19) ?? '-'} ` +
      `rollback=${info.rollbackState}@${info.rollbackConfirmedAt?.slice(11, 19) ?? '-'}`);
  }
  console.log('  关键查询检查条数: ' +
    `q1(default,a)=${q1.inspected}/${q1.members.length}返回; ` +
    `qEmpty(c)=${qEmpty.inspected}; qC(canary,c)=${qC.inspected}/${qC.members.length}; ` +
    `qGpuA(gpu-pool,a)=${qGpuA.inspected}/${qGpuA.members.length}`);

  // 关闭只读连接并清理进程
  for (const s of ro.values()) s.close();
  hubRo.close();
  for (const p of procs.values()) killHard(p);
  killHard(hub);
  await delay(200);
  cleanupAll();

  const totalMs = Date.now() - startedAt;
  console.log(`\n演示墙钟耗时 ${(totalMs / 1000).toFixed(1)} 秒（run-demo.sh 另设 80 秒硬超时）`);
  if (failures.length > 0) {
    console.error(`\n演示失败：${failures.length} 项核对未通过:\n - ${failures.join('\n - ')}`);
    process.exit(1);
  }
  if (totalMs > DEADLINE_MS) {
    console.error(`\n演示超时：超过 80 秒（${(totalMs / 1000).toFixed(1)}s）`);
    process.exit(1);
  }
  console.log('\n全部核对通过 ✅  故障期间实例独立读写、重启补确认且本地一次生效、库恢复自动接续同一发布与批次、回退按各自版本恢复并保留期间变更。');
}

main().catch((err) => {
  console.error('演示异常退出:', err);
  cleanupAll();
  process.exit(1);
});

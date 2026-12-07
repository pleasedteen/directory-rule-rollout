/**
 * 一条离线命令的验证脚本（由 run-offline.sh 以 80 秒 timeout 包裹）：
 *   场景 1 离线等待：控制端进程被 SIGKILL 离线，已放行批次由目标实例自行确认，
 *                    控制端恢复后从已确认进度收尾；
 *   场景 2 暂停收尾：发布暂停时，已放行批次仍由各目标实例确认/收尾，
 *                    下一批必须等本批确认齐全且发布未暂停才放行；
 *   场景 3 旧库确认：旧 schema 库升级，保留生效版本/暂停态/目录数据，
 *                    进行中的旧切换记录必须经对应实例重新自确认才能放行；
 *   场景 4 强杀恢复：实例自确认事务提交后、控制端聚合前被 SIGKILL，
 *                    重启后从已确认进度继续（确认不重复、队列继续消化）；
 *   附加     同时间戳两轮发布的 round_seq 栅栏与上一轮迟到操作隔离。
 *
 * 架构与主演示一致：编排进程只持有【只读】观察连接；所有写入来自短生命周期的
 * publisher/demo-data 进程与各目标实例进程，状态全部在 SQLite(WAL)。
 * 全程只访问 127.0.0.1 与本地文件，不依赖网络或外部服务。
 */
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { mkdirSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { DirectoryDB } from './db.js';
import { writeLegacyFixture, LEGACY_RELEASE_ID } from './legacy-fixture.js';
import type { GroupRule } from './types.js';

const ROOT = join(import.meta.dirname, '..');
const DATA = join(ROOT, 'data');
const RUN = join(ROOT, 'run', 'offline');
const CLI = join(ROOT, 'src', 'cli.ts');
const DEADLINE_MS = 80_000;
const startedAt = Date.now();

const failures: string[] = [];
const scenarioResults: Array<{ key: string; ok: boolean; detail: string }> = [];
const allProcs: ChildProcess[] = [];

function elapsed(): string {
  return `${((Date.now() - startedAt) / 1000).toFixed(1)}s`;
}
function heading(text: string): void {
  console.log(`\n=== ${text} (${elapsed()}) ===`);
}
function check(name: string, cond: boolean, detail = ''): void {
  console.log(`  [${cond ? 'PASS' : 'FAIL'}] ${name}${detail ? ` — ${detail}` : ''}`);
  if (!cond) failures.push(name);
}
function scenarioResult(key: string, ok: boolean, detail: string): void {
  scenarioResults.push({ key, ok, detail });
  console.log(`\n  ▶ 结果【${key}】${ok ? '通过' : '失败'}：${detail}`);
}

function readJson(file: string): any {
  return JSON.parse(readFileSync(file, 'utf8'));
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

function spawnCli(args: string[], envExtra?: NodeJS.ProcessEnv): ChildProcess {
  const proc = spawn(process.execPath, ['--import', 'tsx', CLI, ...args], {
    cwd: ROOT,
    stdio: ['ignore', 'pipe', 'pipe'],
    env: { ...process.env, ...(envExtra ?? {}) },
  });
  allProcs.push(proc);
  proc.stdout?.on('data', (buf: Buffer) => {
    const line = buf.toString().trim();
    if (
      line &&
      (line.startsWith('INSTANCE_READY') ||
        line.startsWith('CONTROLLER_READY') ||
        line.includes('CRASH_INJECT'))
    ) {
      console.log(`  [proc] ${line}`);
    }
  });
  proc.stderr?.on('data', (buf: Buffer) => {
    const line = buf.toString().trim();
    if (line && !line.includes('ExperimentalWarning') && !line.includes('trace-warnings')) {
      console.log(`  [proc:err] ${line}`);
    }
  });
  return proc;
}

function startInstance(
  id: string,
  dbPath: string,
  port: number,
  opts: { suspended?: boolean; crash?: boolean } = {},
): Promise<InstanceProc> {
  const args = ['instance', `--instance=${id}`, `--db=${dbPath}`, `--port=${port}`];
  const envExtra: NodeJS.ProcessEnv = {};
  if (opts.suspended) envExtra.SD_WORKER_SUSPENDED = '1';
  if (opts.crash) envExtra.SD_CRASH_AFTER_CONFIRM = '1';
  const proc = spawnCli(args, envExtra);
  return new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) reject(new Error(`实例 ${id} 启动超时`));
    }, 10_000);
    proc.stdout?.on('data', (buf: Buffer) => {
      const line = buf.toString().trim();
      if (line.startsWith('INSTANCE_READY') && !settled) {
        settled = true;
        clearTimeout(timer);
        const parts = line.split(' ');
        resolve({ id, port: Number(parts[2]), pid: proc.pid!, proc });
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

function startController(dbPath: string, intervalMs = 100): Promise<ChildProcess> {
  const proc = spawnCli(['controller', `--db=${dbPath}`, `--interval=${intervalMs}`]);
  return new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) reject(new Error('controller 启动超时'));
    }, 10_000);
    proc.stdout?.on('data', (buf: Buffer) => {
      const line = buf.toString().trim();
      if (line.startsWith('CONTROLLER_READY') && !settled) {
        settled = true;
        clearTimeout(timer);
        resolve(proc);
      }
    });
    proc.on('exit', () => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error('controller 提前退出'));
      }
    });
  });
}

function killHard(p: ChildProcess): void {
  try {
    p.kill('SIGKILL');
  } catch {
    /* 已退出 */
  }
}

function waitExit(p: ChildProcess, timeoutMs = 5000): Promise<{ code: number | null; signal: string | null }> {
  if (p.exitCode !== null || p.signalCode !== null) {
    return Promise.resolve({ code: p.exitCode, signal: p.signalCode });
  }
  return new Promise((resolve) => {
    const timer = setTimeout(
      () => resolve({ code: p.exitCode, signal: p.signalCode }),
      timeoutMs,
    );
    p.once('exit', (code, signal) => {
      clearTimeout(timer);
      resolve({ code, signal });
    });
  });
}

function publisher(dbPath: string, args: string[]): any {
  const res = spawnSync(process.execPath, ['--import', 'tsx', CLI, 'publisher', `--db=${dbPath}`, ...args], {
    cwd: ROOT,
    encoding: 'utf8',
  });
  if (res.status !== 0) {
    throw new Error(`publisher ${args.join(' ')} 失败: ${res.stderr}`);
  }
  return JSON.parse(res.stdout);
}

async function waitFor(desc: string, fn: () => boolean, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fn()) return;
    await delay(100);
  }
  throw new Error(`等待超时: ${desc}`);
}

/**
 * 用一个短生命周期写连接完成准备（规则 + 端点 + 发布单），随后立即关闭，
 * 让后续所有写入都来自独立进程（publisher / 实例）；编排进程只保留只读观察连接。
 */
function setupDatabase(
  dbPath: string,
  setup: (db: DirectoryDB) => { releaseId: string; targetVersion: number },
): { releaseId: string; targetVersion: number } {
  const db = new DirectoryDB(dbPath);
  try {
    const v1 = readJson(join(DATA, 'rules-v1.json')) as GroupRule[];
    db.addRuleVersion(v1, '离线演示初始规则');
    return setup(db);
  } finally {
    db.close();
  }
}

function seedEndpoints(db: DirectoryDB, ids: string[]): void {
  for (const id of ids) {
    const payload = readJson(join(DATA, `endpoints-${id}.json`)) as {
      endpoints: Array<{ id: string; address: string; labels: Record<string, string> }>;
    };
    for (const ep of payload.endpoints) db.register(id, ep);
  }
}

const rulesV2 = readJson(join(DATA, 'rules-v2.json')) as GroupRule[];
const releaseV2Payload = readJson(join(DATA, 'release-v2.json')) as {
  rules: GroupRule[];
  batches: string[][];
  note?: string;
};

async function scenario1OfflineWait(): Promise<void> {
  heading('场景 1/4  离线等待：控制端进程强杀离线，已放行批次由目标实例自行确认');
  const dbPath = join(RUN, 's1.sqlite');
  const rel = setupDatabase(dbPath, (db) => {
    seedEndpoints(db, ['inst-a', 'inst-b']);
    return db.createRelease({
      rules: rulesV2,
      batches: [['inst-a', 'inst-b']],
      note: '离线等待场景：单批两实例',
    });
  });
  console.log(`  发布 ${rel.releaseId}（目标 v${rel.targetVersion}）已创建，准备写连接已关闭`);
  const db = new DirectoryDB(dbPath, true); // 只读观察
  const failBefore = failures.length;
  try {
    // 控制端常驻进程先放行批次，随后被 SIGKILL —— 控制端离线
    const controller = await startController(dbPath, 100);
    await waitFor('控制端放行第一批', () =>
      db.releaseStatus(rel.releaseId)!.batches[0]!.state === 'released',
    );
    const dispatch = db.releaseStatus(rel.releaseId)!;
    check(
      '控制端节拍已放行批次（dispatched 令牌已下发）',
      dispatch.batches[0]!.instances.every((i) => i.state === 'dispatched' && !!i.assignmentToken),
    );
    check(
      '放行只下发指令：两个实例版本仍为 v1、零确认',
      db.instanceState('inst-a').activeRuleVersion === 1 &&
        db.instanceState('inst-b').activeRuleVersion === 1 &&
        db.listConfirmations(rel.releaseId).length === 0,
    );

    killHard(controller);
    const exitInfo = await waitExit(controller);
    check('控制端进程被 SIGKILL，进入离线状态', exitInfo.signal === 'SIGKILL',
      `signal=${exitInfo.signal}, code=${exitInfo.code}`);

    // 控制端离线期间，启动两个目标实例（定时器挂起，用确定性手动节拍）
    const a = await startInstance('inst-a', dbPath, 9401, { suspended: true });
    const b = await startInstance('inst-b', dbPath, 9402, { suspended: true });
    try {
      const tickA = await http<{ action: string }>(a.port, '/worker/tick', { method: 'POST' });
      console.log(`  inst-a 自确认节拍动作: ${tickA.action}`);
      check(
        'inst-a 只能确认自己：动作是 confirmed 且目标 v2',
        tickA.action.startsWith(`confirmed:${rel.releaseId}@v2`),
        tickA.action,
      );
      check(
        'inst-a 实际生效 v2，确认审计 confirmed_by=inst-a',
        db.instanceState('inst-a').activeRuleVersion === 2 &&
          db.listConfirmations(rel.releaseId).some(
            (c) => c.instanceId === 'inst-a' && c.confirmedBy === 'inst-a' && c.targetVersion === 2,
          ),
      );

      const tickA2 = await http<{ action: string }>(a.port, '/worker/tick', { method: 'POST' });
      check(
        'inst-a 重复节拍从已确认进度继续（confirmed-idle，确认仍只有 1 条）',
        tickA2.action === 'confirmed-idle' || tickA2.action.startsWith('confirmed-idle|'),
        tickA2.action,
      );
      check(
        'inst-a 的节拍没有代 inst-b 确认（inst-b 仍 dispatched/v1）',
        db.instanceState('inst-b').activeRuleVersion === 1 &&
          db.releaseStatus(rel.releaseId)!.batches[0]!.instances
            .find((i) => i.instanceId === 'inst-b')!.state === 'dispatched' &&
          db.listConfirmations(rel.releaseId).length === 1,
      );

      const tickB = await http<{ action: string }>(b.port, '/worker/tick', { method: 'POST' });
      check(
        'inst-b 在控制端离线期间自行确认 v2',
        tickB.action.startsWith(`confirmed:${rel.releaseId}@v2`) &&
          db.instanceState('inst-b').activeRuleVersion === 2,
        tickB.action,
      );

      // 另开只读连接（模拟控制端重启/观察者）在控制端尚未聚合时读到已确认进度
      const ro = new DirectoryDB(dbPath, true);
      try {
        const st = ro.releaseStatus(rel.releaseId)!;
        check(
          '独立只读连接读到两个实例均已 confirmed（提交即持久化）',
          st.batches[0]!.instances.every((i) => i.state === 'confirmed'),
        );
      } finally {
        ro.close();
      }

      // 控制端恢复：publisher 短进程一个节拍收尾
      const rec = publisher(dbPath, ['tick']);
      check(
        '控制端恢复后一个节拍收尾发布为 complete',
        rec.actions?.[0] === 'complete' || rec.status?.state === 'complete',
        `actions=${JSON.stringify(rec.actions)}`,
      );
      const audit = publisher(dbPath, ['confirmations']);
      check(
        '发布端审计看到 2 条实例自确认且确认人各自为本人',
        audit.confirmations.length === 2 &&
          audit.confirmations.every((c: any) => c.confirmedBy === c.instanceId),
      );

      scenarioResult(
        '离线等待',
        failures.length === failBefore,
        '控制端 SIGKILL 离线期间，inst-a/inst-b 凭各自进程完成 v2 自确认；' +
          '其他实例/发布端无法代确认；控制端恢复后按已确认进度收尾 complete。',
      );
    } finally {
      killHard(a.proc);
      killHard(b.proc);
      await Promise.all([waitExit(a.proc), waitExit(b.proc)]);
    }
  } finally {
    db.close();
  }
}

async function scenario2PauseFinish(): Promise<void> {
  heading('场景 2/4  暂停收尾：暂停后已放行批次仍收尾，下一批等确认齐全且未暂停');
  const dbPath = join(RUN, 's2.sqlite');
  const rel = setupDatabase(dbPath, (db) => {
    seedEndpoints(db, ['inst-a', 'inst-b', 'inst-c', 'inst-d']);
    return db.createRelease(releaseV2Payload);
  });
  console.log(`  发布 ${rel.releaseId}：两批 [a,b] / [c,d]，目标 v${rel.targetVersion}`);
  const db = new DirectoryDB(dbPath, true);
  const failBefore = failures.length;
  try {
    // 先放行第一批，再暂停（制造“已放行批次遭遇暂停”）
    const dispatch = publisher(dbPath, ['tick']);
    check('暂停前控制端放行第一批', dispatch.actions?.[0] === 'released:batch0',
      JSON.stringify(dispatch.actions));
    publisher(dbPath, ['pause']);
    check('发布已暂停并持久化', publisher(dbPath, ['status']).status.paused === true);

    const ports = [9411, 9412, 9413, 9414];
    const ids = ['inst-a', 'inst-b', 'inst-c', 'inst-d'];
    const procs: InstanceProc[] = [];
    for (let i = 0; i < 4; i++) {
      procs.push(await startInstance(ids[i]!, dbPath, ports[i]!, { suspended: true }));
    }
    try {
      const pausedTick = publisher(dbPath, ['tick']);
      check(
        '暂停态控制端对未确认齐的批次报 waiting-confirm:0/2',
        pausedTick.actions?.[0] === 'waiting-confirm:0/2',
        JSON.stringify(pausedTick.actions),
      );

      const tA = await http<{ action: string }>(procs[0]!.port, '/worker/tick', { method: 'POST' });
      const tB = await http<{ action: string }>(procs[1]!.port, '/worker/tick', { method: 'POST' });
      console.log(`  暂停中 inst-a: ${tA.action}`);
      console.log(`  暂停中 inst-b: ${tB.action}`);
      check(
        '暂停不阻止已放行的 inst-a/inst-b 自行确认并切换 v2',
        tA.action.startsWith(`confirmed:${rel.releaseId}@v2`) &&
          tB.action.startsWith(`confirmed:${rel.releaseId}@v2`) &&
          db.instanceState('inst-a').activeRuleVersion === 2 &&
          db.instanceState('inst-b').activeRuleVersion === 2,
      );
      check(
        '暂停期间当前批重新归类照常收尾（每实例 switch 记录 32 条上限）',
        db.workLogged(rel.releaseId, 'inst-a', 'switch') === 32 &&
          db.workLogged(rel.releaseId, 'inst-b', 'switch') === 32,
        `a=${db.workLogged(rel.releaseId, 'inst-a', 'switch')}, b=${db.workLogged(rel.releaseId, 'inst-b', 'switch')}`,
      );

      await http(procs[0]!.port, '/register', {
        method: 'POST',
        body: { id: 'pause-finish-ep', address: '10.77.0.9:9000', labels: { env: 'canary', zone: 'edge' } },
      });
      check('暂停收尾期间目录登记仍确认落盘',
        db.getEndpoint('inst-a', 'pause-finish-ep')?.deregisteredAt === null);

      const closeTick = publisher(dbPath, ['tick']);
      check(
        '本批确认齐全后暂停态仍可收尾第一批（batch-done-paused:0）',
        closeTick.actions?.[0] === 'batch-done-paused:0',
        JSON.stringify(closeTick.actions),
      );
      const stMid = db.releaseStatus(rel.releaseId)!;
      check(
        '第一批留 done_at；第二批仍 pending，inst-c/d 保持 v1',
        stMid.batches[0]!.state === 'done' && stMid.batches[0]!.doneAt !== null &&
          stMid.batches[1]!.state === 'pending' &&
          db.instanceState('inst-c').activeRuleVersion === 1 &&
          db.instanceState('inst-d').activeRuleVersion === 1,
      );

      publisher(dbPath, ['resume']);
      const nextTick = publisher(dbPath, ['tick']);
      check('恢复且第一批已齐全 -> 放行第二批', nextTick.actions?.[0] === 'released:batch1',
        JSON.stringify(nextTick.actions));
      const tC = await http<{ action: string }>(procs[2]!.port, '/worker/tick', { method: 'POST' });
      const tD = await http<{ action: string }>(procs[3]!.port, '/worker/tick', { method: 'POST' });
      check(
        '第二批 inst-c/inst-d 各自确认 v2',
        tC.action.startsWith(`confirmed:${rel.releaseId}@v2`) &&
          tD.action.startsWith(`confirmed:${rel.releaseId}@v2`) &&
          db.instanceState('inst-c').activeRuleVersion === 2 &&
          db.instanceState('inst-d').activeRuleVersion === 2,
      );
      const done = publisher(dbPath, ['tick']);
      check(
        '第二批确认齐全后发布 complete',
        done.actions?.[0] === 'complete' && db.releaseStatus(rel.releaseId)!.state === 'complete',
        JSON.stringify(done.actions),
      );
      check(
        '4 条确认全部来自目标实例本人',
        db.listConfirmations(rel.releaseId).length === 4 &&
          db.listConfirmations(rel.releaseId).every((c) => c.confirmedBy === c.instanceId),
      );

      scenarioResult(
        '暂停收尾',
        failures.length === failBefore,
        '暂停只挡“下一批放行”，不挡已放行批次：a/b 在暂停中自确认并把 switch 队列收尾到 32；' +
          '第一批 done 后第二批保持 pending，resume 后才放行 c/d 并完成。',
      );
    } finally {
      for (const p of procs) killHard(p.proc);
      await Promise.all(procs.map((p) => waitExit(p.proc)));
    }
  } finally {
    db.close();
  }
}

async function scenario3LegacyConfirm(): Promise<void> {
  heading('场景 3/4  旧库确认：旧库升级保留生效版本/暂停/目录数据，旧切换须实例重新确认');
  const dbPath = join(RUN, 's3-legacy.sqlite');
  const fixture = writeLegacyFixture(dbPath); // 先落一个真正的 schema-v1 旧库
  // 短生命周期写连接执行迁移并关闭；之后编排进程只用只读连接观察
  const migrator = new DirectoryDB(dbPath);
  migrator.close();
  const db = new DirectoryDB(dbPath, true);
  const failBefore = failures.length;
  try {
    const totalEp = Object.values(fixture.endpointCounts).reduce((a, b) => a + b, 0);
    const totalSnaps = Object.values(fixture.snapshotCounts).reduce((a, b) => a + b, 0);
    check('升级保留暂停状态 paused=1', db.releaseStatus(LEGACY_RELEASE_ID)!.paused === true);
    check(
      '升级保留各实例生效版本（inst-a=v2 旧代写已生效，其余=v1）',
      db.instanceState('inst-a').activeRuleVersion === 2 &&
        db.instanceState('inst-b').activeRuleVersion === 1 &&
        db.instanceState('inst-c').activeRuleVersion === 1 &&
        db.instanceState('inst-d').activeRuleVersion === 1,
    );
    const epCount = ['inst-a', 'inst-b', 'inst-c', 'inst-d'].reduce(
      (n, id) => n + db.listEndpoints(id).length,
      0,
    );
    const snapCount = (db.db.prepare('SELECT COUNT(*) AS c FROM snapshot_log').get() as { c: number }).c;
    check(
      `升级保留已确认目录数据（端点 ${epCount}/${totalEp}，快照 ${snapCount}/${totalSnaps}）`,
      epCount === totalEp && snapCount === totalSnaps,
      `endpoints=${epCount}, snapshots=${snapCount}`,
    );

    const st0 = db.releaseStatus(LEGACY_RELEASE_ID)!;
    const a0 = st0.batches[0]!.instances.find((i) => i.instanceId === 'inst-a')!;
    const b0 = st0.batches[0]!.instances.find((i) => i.instanceId === 'inst-b')!;
    check(
      '旧 switched/active 记录降级为 dispatched+legacy 并补发栅栏令牌（不被新栅栏直接信任）',
      a0.state === 'dispatched' && a0.legacy === true && !!a0.assignmentToken &&
        b0.state === 'dispatched' && b0.legacy === true && !!b0.assignmentToken,
      `a=${a0.state}/legacy=${a0.legacy}, b=${b0.state}/legacy=${b0.legacy}`,
    );
    check(
      '旧批次0 视为已放行(released)，批次1 仍 pending；确认表为空',
      st0.batches[0]!.state === 'released' &&
        st0.batches[1]!.state === 'pending' &&
        db.listConfirmations(LEGACY_RELEASE_ID).length === 0 &&
        st0.roundSeq === 1,
    );

    const ports = [9421, 9422, 9423, 9424];
    const ids = ['inst-a', 'inst-b', 'inst-c', 'inst-d'];
    const procs: InstanceProc[] = [];
    for (let i = 0; i < 4; i++) {
      procs.push(await startInstance(ids[i]!, dbPath, ports[i]!, { suspended: true }));
    }
    try {
      const ctrl = publisher(dbPath, ['tick']);
      check('升级后控制端 tick 报 waiting-confirm:0/2（旧记录不算确认）',
        ctrl.actions?.[0] === 'waiting-confirm:0/2', JSON.stringify(ctrl.actions));
      check('控制端/发布端没有改动任何生效版本',
        db.instanceState('inst-a').activeRuleVersion === 2 &&
        db.instanceState('inst-b').activeRuleVersion === 1);

      const tCearly = await http<{ action: string }>(procs[2]!.port, '/worker/tick', { method: 'POST' });
      check(
        '未放行批次的 inst-c 节拍为空转，不能代第一批实例确认',
        tCearly.action === 'idle' || tCearly.action.startsWith('idle|'),
        tCearly.action,
      );
      check('此时仍无任何新自确认', db.listConfirmations(LEGACY_RELEASE_ID).length === 0);

      const tA = await http<{ action: string }>(procs[0]!.port, '/worker/tick', { method: 'POST' });
      check(
        '旧记录 inst-a 经对应实例自己确认（其实际生效版本本就是 v2，被实例核验）',
        tA.action.startsWith(`confirmed:${LEGACY_RELEASE_ID}@v2`) &&
          db.listConfirmations(LEGACY_RELEASE_ID).some(
            (c) => c.instanceId === 'inst-a' && c.confirmedBy === 'inst-a' && c.observedVersion === 2,
          ),
        tA.action,
      );
      check('控制端仍只看到 1/2 确认',
        publisher(dbPath, ['tick']).actions?.[0] === 'waiting-confirm:1/2');

      const tB = await http<{ action: string }>(procs[1]!.port, '/worker/tick', { method: 'POST' });
      check(
        '旧记录 inst-b 经对应实例自己在确认事务中从 v1 切到 v2',
        tB.action.startsWith(`confirmed:${LEGACY_RELEASE_ID}@v2`) &&
          db.instanceState('inst-b').activeRuleVersion === 2 &&
          db.listConfirmations(LEGACY_RELEASE_ID).some(
            (c) => c.instanceId === 'inst-b' && c.confirmedBy === 'inst-b' && c.observedVersion === 2,
          ),
        tB.action,
      );

      const close = publisher(dbPath, ['tick']);
      check(
        '暂停态下第一批旧切换经实例确认齐全后收尾，但第二批仍被暂停闸门挡住',
        close.actions?.[0] === 'batch-done-paused:0',
        JSON.stringify(close.actions),
      );
      check(
        '第二批 inst-c/d 仍 v1 且 pending',
        db.releaseStatus(LEGACY_RELEASE_ID)!.batches[1]!.state === 'pending' &&
          db.instanceState('inst-c').activeRuleVersion === 1 &&
          db.instanceState('inst-d').activeRuleVersion === 1,
      );

      publisher(dbPath, ['resume']);
      check('恢复后旧发布第二批放行',
        publisher(dbPath, ['tick']).actions?.[0] === 'released:batch1');
      const tC = await http<{ action: string }>(procs[2]!.port, '/worker/tick', { method: 'POST' });
      const tD = await http<{ action: string }>(procs[3]!.port, '/worker/tick', { method: 'POST' });
      check(
        '第二批旧库实例同样经本人确认完成',
        tC.action.startsWith(`confirmed:${LEGACY_RELEASE_ID}@v2`) &&
          tD.action.startsWith(`confirmed:${LEGACY_RELEASE_ID}@v2`) &&
          publisher(dbPath, ['tick']).actions?.[0] === 'complete',
      );
      check(
        '升级后发布 complete，4 个实例全部 v2，确认人均为本人，目录数据仍在',
        db.releaseStatus(LEGACY_RELEASE_ID)!.state === 'complete' &&
          ['inst-a', 'inst-b', 'inst-c', 'inst-d'].every(
            (id) => db.instanceState(id).activeRuleVersion === 2,
          ) &&
          db.listConfirmations(LEGACY_RELEASE_ID).length === 4 &&
          db.listEndpoints('inst-a').length === fixture.endpointCounts['inst-a'],
      );

      scenarioResult(
        '旧库确认',
        failures.length === failBefore,
        `旧库 ${totalEp} 条端点、快照、生效版本与 paused=1 全部保留；旧进行中切换记录被标记为待实例确认，` +
          '经 a/b（及恢复后的 c/d）对应实例逐一自确认后才继续放行并完成。',
      );
    } finally {
      for (const p of procs) killHard(p.proc);
      await Promise.all(procs.map((p) => waitExit(p.proc)));
    }
  } finally {
    db.close();
  }
}

async function scenario4KillRecovery(): Promise<void> {
  heading('场景 4/4  强杀恢复：确认提交后控制端未聚合即被 SIGKILL，重启从已确认进度继续');
  const dbPath = join(RUN, 's4-kill.sqlite');
  const instanceId = 'inst-recover';
  const port = 9431;
  const rel = setupDatabase(dbPath, (db) => {
    // setupDatabase 已写入规则 v1；这里直接灌 40 条登记，发布目标即 v2
    for (let i = 0; i < 40; i++) {
      db.register(instanceId, {
        id: `recover-ep-${String(i + 1).padStart(2, '0')}`,
        address: `10.66.0.${(i * 7) % 250 + 1}:8443`,
        labels: {
          region: ['us', 'eu', 'ap'][i % 3]!,
          tier: i % 2 ? 'gpu' : 'std',
          env: i % 4 === 0 ? 'canary' : 'prod',
        },
      });
    }
    return db.createRelease({ rules: rulesV2, batches: [[instanceId]], note: '强杀恢复' });
  });
  const db = new DirectoryDB(dbPath, true);
  const failBefore = failures.length;
  try {
    check('控制端放行唯一批次', publisher(dbPath, ['tick']).actions?.[0] === 'released:batch0');

    // 带故障注入的实例：手动 tick 触发自确认，事务提交后、响应前 SIGKILL；定时器挂起避免抢跑
    const crashed = await startInstance(instanceId, dbPath, port, { suspended: true, crash: true });
    const exitInfoPromise = waitExit(crashed.proc);
    try {
      try {
        await http<{ action: string }>(port, '/worker/tick', { method: 'POST' });
        check('故障注入请求未正常返回（进程已被杀）', false);
      } catch {
        check('确认节拍触发后 HTTP 连接随进程死亡而中断（符合强杀预期）', true);
      }
      const exitInfo = await exitInfoPromise;
      check('实例进程确实被 SIGKILL', exitInfo.signal === 'SIGKILL',
        `signal=${exitInfo.signal}, code=${exitInfo.code}`);

      // 控制端尚未跑任何聚合节拍；另开只读连接检查“已提交的确认进度”
      const ro = new DirectoryDB(dbPath, true);
      try {
        const ri = ro.releaseStatus(rel.releaseId)!.batches[0]!.instances[0]!;
        const confs = ro.listConfirmations(rel.releaseId);
        const pendingSwitch = (
          ro.db
            .prepare(
              "SELECT COUNT(*) AS c FROM work_queue WHERE release_id=? AND instance_id=? AND kind='switch' AND status='pending'",
            )
            .get(rel.releaseId, instanceId) as { c: number }
        ).c;
        const logged = ro.workLogged(rel.releaseId, instanceId, 'switch');
        check(
          '强杀后确认已持久化：ri=confirmed、生效版本 v2、确认人=实例本人（控制端尚未聚合）',
          ri.state === 'confirmed' &&
            ri.confirmedVersion === 2 &&
            ro.instanceState(instanceId).activeRuleVersion === 2 &&
            confs.length === 1 &&
            confs[0]!.confirmedBy === instanceId,
        );
        check(
          '崩溃点在确认提交后、重新归类消化前（40 条切换队列入队、work_log=0）',
          pendingSwitch === 40 && logged === 0,
          `pending=${pendingSwitch}, logged=${logged}`,
        );
      } finally {
        ro.close();
      }
    } finally {
      killHard(crashed.proc);
      await waitExit(crashed.proc);
    }

    // 同端口重启：不带故障注入，真实定时器 worker 自动从已确认进度继续消化
    const restarted = await startInstance(instanceId, dbPath, port);
    try {
      await waitFor(
        '重启后新进程把切换重新归类消化到 32 硬上限',
        () => db.workLogged(rel.releaseId, instanceId, 'switch') === 32,
        10_000,
      );
      check(
        '重启后的 worker 从已确认进度继续，switch 重新归类恰好到 32 上限',
        db.workLogged(rel.releaseId, instanceId, 'switch') === 32,
        `logged=${db.workLogged(rel.releaseId, instanceId, 'switch')}`,
      );
      check('确认记录始终只有 1 条（重启不重复确认）',
        db.listConfirmations(rel.releaseId).length === 1);

      const again = await http<{ action: string }>(port, '/worker/tick', { method: 'POST' });
      check(
        '重启实例节拍报告 confirmed-idle（从已确认状态续跑）',
        again.action === 'confirmed-idle' || again.action.startsWith('confirmed-idle|'),
        again.action,
      );
      check('32 预算不被重启/多节拍突破',
        db.workLogged(rel.releaseId, instanceId, 'switch') <= 32);

      const done = publisher(dbPath, ['tick']);
      check(
        '控制端聚合后发布 complete，实例保持 v2',
        done.actions?.[0] === 'complete' &&
          db.releaseStatus(rel.releaseId)!.state === 'complete' &&
          db.instanceState(instanceId).activeRuleVersion === 2,
        JSON.stringify(done.actions),
      );

      scenarioResult(
        '强杀恢复',
        failures.length === failBefore,
        '实例在自确认事务落盘后被 SIGKILL（控制端未聚合）；重启后确认不重复、' +
          '生效版本保留 v2，新进程 worker 续跑队列至 32 硬上限，控制端随后收尾 complete。',
      );
    } finally {
      killHard(restarted.proc);
      await waitExit(restarted.proc);
    }
  } finally {
    db.close();
  }
}

async function scenario5SameTimestampFence(): Promise<void> {
  heading('附加检查  两轮发布时间戳相同：round_seq 栅栏 + 上一轮迟到操作隔离');
  const dbPath = join(RUN, 's5-fence.sqlite');
  const db = new DirectoryDB(dbPath); // 本场景无外部进程，编排进程直接用写连接
  const failBefore = failures.length;
  try {
    db.addRuleVersion(readJson(join(DATA, 'rules-v1.json')) as GroupRule[], '栅栏 v1');
    const inst = 'inst-fence';
    for (let i = 0; i < 6; i++) {
      db.register(inst, {
        id: `fep-${i}`,
        address: `10.9.0.${i}:1`,
        labels: { tier: i % 2 ? 'gpu' : 'std' },
      });
    }
    const r1 = db.createRelease({ rules: rulesV2, batches: [[inst]], note: '第一轮' });
    db.tick();
    db.confirmOwnPending(inst);
    db.drainQueue(r1.releaseId, inst, 'switch');
    db.tick(); // complete

    const r2 = db.createRelease({
      rules: [{ name: 'v3-only', match: { tier: 'gpu' }, group: 'gpu-pool' }],
      batches: [[inst]],
      note: '第二轮',
    });
    db.tick(); // 放行第二轮
    const sameTs = '2026-12-07T08:00:00.000Z';
    db.db.prepare('UPDATE releases SET created_at=? WHERE release_id IN (?,?)')
      .run(sameTs, r1.releaseId, r2.releaseId);

    check(
      '两轮 created_at 完全相同，latest 仍按 round_seq 取到第二轮',
      db.latestRelease()!.release_id === r2.releaseId && r2.roundSeq === r1.roundSeq + 1,
    );

    const token2 = db.releaseStatus(r2.releaseId)!.batches[0]!.instances[0]!.assignmentToken!;
    const stale = db.submitConfirmation({
      releaseId: r2.releaseId,
      instanceId: inst,
      fenceToken: 'previous-round-late-token',
    });
    check('上一轮的迟到/错误栅栏令牌不能确认新一轮派发（stale-fence）',
      stale.status === 'rejected' && stale.reason === 'stale-fence');
    check(
      '被拒后第二轮仍 dispatched、版本仍停在第一轮目标 v2',
      db.releaseStatus(r2.releaseId)!.batches[0]!.instances[0]!.state === 'dispatched' &&
        db.instanceState(inst).activeRuleVersion === 2,
    );

    const replay = db.submitConfirmation({ releaseId: r1.releaseId, instanceId: inst, fenceToken: 'x' });
    check(
      '重放上一轮确认只返回 already-confirmed，不重放版本写入',
      replay.status === 'already-confirmed' &&
        db.instanceState(inst).activeRuleVersion === 2 &&
        db.listConfirmations(r1.releaseId).length === 1,
    );

    const ok2 = db.confirmOwnPending(inst);
    check(
      '新一轮由目标实例用当前令牌确认到 v3',
      ok2.status === 'confirmed' &&
        ok2.version === 3 &&
        db.instanceState(inst).activeRuleVersion === 3 &&
        db.listConfirmations(r2.releaseId)[0]!.fenceToken === token2,
    );
    db.drainQueue(r2.releaseId, inst, 'switch');
    check(
      '两轮 work_log/队列按 release_id 隔离（各 6 条，互不串账）',
      db.workLogged(r1.releaseId, inst, 'switch') === 6 &&
        db.workLogged(r2.releaseId, inst, 'switch') === 6,
    );
    check('第二轮可正常收尾 complete', db.tick() === 'complete');

    console.log(
      `\n  ▶ 附加栅栏检查${failures.length === failBefore ? '通过' : '失败'}：` +
        '相同时间戳下 round_seq + 每派发令牌保证上一轮迟到操作无法影响新一轮。',
    );
  } finally {
    db.close();
  }
}

async function main(): Promise<void> {
  console.log('离线发布确认改造 — 四场景验证（离线等待 / 暂停收尾 / 旧库确认 / 强杀恢复）');
  console.log(`时限 80 秒，开始于 ${new Date().toISOString()}`);
  rmSync(RUN, { recursive: true, force: true });
  mkdirSync(RUN, { recursive: true });

  try {
    await scenario1OfflineWait();
    await scenario2PauseFinish();
    await scenario3LegacyConfirm();
    await scenario4KillRecovery();
    await scenario5SameTimestampFence();
  } catch (err) {
    console.error('\n离线演示异常:', err);
    failures.push(`异常: ${(err as Error).message}`);
  } finally {
    for (const p of allProcs) killHard(p);
    await delay(200);
  }

  heading('汇总：四条离线命令要求的结果');
  for (const r of scenarioResults) {
    console.log(`  [${r.ok ? 'PASS' : 'FAIL'}] ${r.key}: ${r.detail}`);
  }
  const totalMs = Date.now() - startedAt;
  console.log(`\n墙钟耗时 ${(totalMs / 1000).toFixed(1)} 秒（硬上限 80 秒）`);
  if (failures.length > 0) {
    console.error(`\n离线验证失败，${failures.length} 项:\n - ${failures.join('\n - ')}`);
    process.exit(1);
  }
  if (totalMs > DEADLINE_MS) {
    console.error('\n离线验证超时：超过 80 秒');
    process.exit(1);
  }
  console.log('\nOFFLINE_DEMO_ALL_PASS ✅  四个场景（离线等待/暂停收尾/旧库确认/强杀恢复）全部通过');
}

main().catch((err) => {
  console.error('离线演示异常退出:', err);
  process.exit(1);
});

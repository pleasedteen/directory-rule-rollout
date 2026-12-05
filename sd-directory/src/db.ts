import { DatabaseSync } from 'node:sqlite';
import { classify, validateRules } from './rules.js';
import type {
  Endpoint,
  GroupQueryResult,
  Labels,
  ReleaseState,
  ReleaseStatus,
  ReclassifyStats,
  RuleVersion,
} from './types.js';

/** 每次查询允许的额外检查条数 / 每次回退每实例额外重新归类上限 */
export const BUDGET = 32;

const now = (): string => new Date().toISOString();

interface DirStateRow {
  instance_id: string;
  active_rule_version: number;
  last_snapshot: number;
  updated_at?: string;
  [key: string]: unknown;
}
interface RuleRow {
  version: number;
  rules_json: string;
  note: string | null;
  created_at: string;
  [key: string]: unknown;
}
interface EndpointRow {
  endpoint_id: string;
  address: string;
  labels_json: string;
  seq: number;
  registered_at: string;
  updated_at: string;
  deregistered_at: string | null;
  [key: string]: unknown;
}
interface ReleaseRow {
  release_id: string;
  state: ReleaseState;
  paused: number;
  base_version: number;
  target_version: number;
  current_batch: number;
  note: string | null;
  created_at: string;
  updated_at: string;
  [key: string]: unknown;
}
interface ReleaseInstanceRow {
  release_id: string;
  instance_id: string;
  batch_index: number;
  base_version: number;
  state: string;
  switched_at: string | null;
  [key: string]: unknown;
}
interface BatchRow {
  release_id: string;
  batch_index: number;
  state: string;
  activated_at: string | null;
  done_at: string | null;
  [key: string]: unknown;
}

/**
 * 目录 + 发布端共享的 SQLite 持久化层。
 * 所有状态都在数据库里：进程被 kill -9 后重新打开同一文件即可接着工作，
 * 内存中不保存任何不可重建的状态。
 */
export class DirectoryDB {
  readonly db: DatabaseSync;

  /**
   * @param readonly 只读打开：观察者/演示进程用，避免与实例进程争抢写锁。
   *                 WAL 模式下读不会阻塞写、写也不会阻塞读。
   */
  constructor(dbPath: string, readonly = false) {
    this.db = new DatabaseSync(dbPath, { readOnly: readonly });
    if (!readonly) {
      this.db.exec('PRAGMA journal_mode=WAL');
      this.db.exec('PRAGMA synchronous=NORMAL');
    }
    this.db.exec('PRAGMA busy_timeout=5000');
    this.db.exec('PRAGMA foreign_keys=ON');
    if (!readonly) this.initSchema();
  }

  close(): void {
    this.db.close();
  }

  private tx<T>(fn: () => T): T {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const out = fn();
      this.db.exec('COMMIT');
      return out;
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }

  private initSchema(): void {
    this.db.exec(`
CREATE TABLE IF NOT EXISTS meta(
  k TEXT PRIMARY KEY,
  v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rule_versions(
  version INTEGER PRIMARY KEY,
  rules_json TEXT NOT NULL,
  note TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS endpoints(
  instance_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  address TEXT NOT NULL,
  labels_json TEXT NOT NULL,
  seq INTEGER NOT NULL,
  registered_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  deregistered_at TEXT,
  PRIMARY KEY(instance_id, endpoint_id)
);
CREATE INDEX IF NOT EXISTS idx_endpoints_inst_seq
  ON endpoints(instance_id, seq);
CREATE TABLE IF NOT EXISTS snapshot_log(
  snapshot INTEGER PRIMARY KEY AUTOINCREMENT,
  instance_id TEXT NOT NULL,
  reason TEXT NOT NULL,
  ref TEXT,
  at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dir_state(
  instance_id TEXT PRIMARY KEY,
  active_rule_version INTEGER NOT NULL,
  last_snapshot INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS releases(
  release_id TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  paused INTEGER NOT NULL DEFAULT 0,
  base_version INTEGER NOT NULL,
  target_version INTEGER NOT NULL,
  current_batch INTEGER NOT NULL DEFAULT -1,
  note TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS release_batches(
  release_id TEXT NOT NULL,
  batch_index INTEGER NOT NULL,
  state TEXT NOT NULL,
  activated_at TEXT,
  done_at TEXT,
  PRIMARY KEY(release_id, batch_index)
);
CREATE TABLE IF NOT EXISTS release_instances(
  release_id TEXT NOT NULL,
  instance_id TEXT NOT NULL,
  batch_index INTEGER NOT NULL,
  base_version INTEGER NOT NULL,
  state TEXT NOT NULL,
  switched_at TEXT,
  PRIMARY KEY(release_id, instance_id)
);
CREATE TABLE IF NOT EXISTS work_queue(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  release_id TEXT NOT NULL,
  instance_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,  kind TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wq_claim
  ON work_queue(release_id, instance_id, status, id);
CREATE TABLE IF NOT EXISTS work_log(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  release_id TEXT NOT NULL,
  instance_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  rule_version INTEGER NOT NULL,
  at TEXT NOT NULL
);
    `);
  }

  // ---------- 规则版本 ----------

  addRuleVersion(rules: Parameters<typeof validateRules>[0], note?: string): RuleVersion {
    validateRules(rules);
    return this.tx(() => {
      const max = this.db.prepare('SELECT MAX(version) AS m FROM rule_versions').get() as {
        m: number | null;
      };
      const version = (max.m ?? 0) + 1;
      this.db
        .prepare(
          'INSERT INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,?,?)',
        )
        .run(version, JSON.stringify(rules), note ?? null, now());
      return this.getRuleVersion(version)!;
    });
  }

  getRuleVersion(version: number): RuleVersion | null {
    const row = this.db
      .prepare('SELECT * FROM rule_versions WHERE version=?')
      .get(version) as RuleRow | undefined;
    if (!row) return null;
    return {
      version: row.version,
      rules: JSON.parse(row.rules_json) as RuleVersion['rules'],
      createdAt: row.created_at,
      note: row.note ?? undefined,
    };
  }

  latestRuleVersion(): number {
    const row = this.db
      .prepare('SELECT MAX(version) AS m FROM rule_versions')
      .get() as { m: number | null };
    if (row.m == null) {
      throw new Error('尚无规则版本，请先通过 publisher add-rules 创建');
    }
    return row.m;
  }

  // ---------- 实例目录状态 ----------

  private ensureState(instanceId: string): DirStateRow {
    let row = this.db
      .prepare('SELECT * FROM dir_state WHERE instance_id=?')
      .get(instanceId) as DirStateRow | undefined;
    if (!row) {
      const version = this.latestRuleVersion();
      this.db
        .prepare(
          'INSERT INTO dir_state(instance_id, active_rule_version, last_snapshot, updated_at) VALUES(?,?,0,?)',
        )
        .run(instanceId, version, now());
      row = this.db
        .prepare('SELECT * FROM dir_state WHERE instance_id=?')
        .get(instanceId) as DirStateRow;
    }
    return row;
  }

  private commitSnapshot(instanceId: string, reason: string, ref?: string): number {
    const info = this.db
      .prepare('INSERT INTO snapshot_log(instance_id, reason, ref, at) VALUES(?,?,?,?)')
      .run(instanceId, reason, ref ?? null, now());
    const snapshot = Number(info.lastInsertRowid);
    this.db
      .prepare('UPDATE dir_state SET last_snapshot=?, updated_at=? WHERE instance_id=?')
      .run(snapshot, now(), instanceId);
    return snapshot;
  }

  instanceState(instanceId: string): {
    instanceId: string;
    activeRuleVersion: number;
    lastSnapshot: number;
    activeEndpoints: number;
  } {
    const row = this.db
      .prepare('SELECT * FROM dir_state WHERE instance_id=?')
      .get(instanceId) as DirStateRow | undefined;
    const count = this.db
      .prepare(
        'SELECT COUNT(*) AS c FROM endpoints WHERE instance_id=? AND deregistered_at IS NULL',
      )
      .get(instanceId) as { c: number };
    if (!row) {
      return { instanceId, activeRuleVersion: 0, lastSnapshot: 0, activeEndpoints: count.c };
    }
    return {
      instanceId,
      activeRuleVersion: row.active_rule_version,
      lastSnapshot: row.last_snapshot,
      activeEndpoints: count.c,
    };
  }

  /** 列出实例的活动端点（CLI / 演示用） */
  listEndpoints(instanceId: string): Endpoint[] {
    const rows = this.db
      .prepare('SELECT * FROM endpoints WHERE instance_id=? ORDER BY seq')
      .all(instanceId) as EndpointRow[];
    return rows.map((row) => ({
      id: row.endpoint_id,
      address: row.address,
      labels: JSON.parse(row.labels_json) as Labels,
      seq: row.seq,
      registeredAt: row.registered_at,
      updatedAt: row.updated_at,
      deregisteredAt: row.deregistered_at,
    }));
  }

  listInstances(): Array<{ instanceId: string; activeRuleVersion: number }> {
    const rows = this.db.prepare('SELECT * FROM dir_state ORDER BY instance_id').all() as
      | DirStateRow[]
      | undefined;
    return (rows ?? []).map((r) => ({
      instanceId: r.instance_id,
      activeRuleVersion: r.active_rule_version,
    }));
  }

  // ---------- 端点登记 / 标签 / 注销（各自独立提交，确认即持久化） ----------

  register(
    instanceId: string,
    input: { id: string; address: string; labels: Labels },
  ): Endpoint {
    return this.tx(() => {
      this.ensureState(instanceId);
      const existing = this.db
        .prepare('SELECT * FROM endpoints WHERE instance_id=? AND endpoint_id=?')
        .get(instanceId, input.id) as EndpointRow | undefined;
      if (existing && existing.deregistered_at === null) {
        throw new Error(`端点 ${input.id} 已在实例 ${instanceId} 登记`);
      }
      const maxSeq = this.db
        .prepare('SELECT MAX(seq) AS m FROM endpoints WHERE instance_id=?')
        .get(instanceId) as { m: number | null };
      const seq = (maxSeq.m ?? 0) + 1;
      const ts = now();
      this.db
        .prepare(
          `INSERT INTO endpoints(instance_id, endpoint_id, address, labels_json, seq,
             registered_at, updated_at, deregistered_at)
           VALUES(?,?,?,?,?,?,?,NULL)
           ON CONFLICT(instance_id, endpoint_id) DO UPDATE SET
             address=excluded.address, labels_json=excluded.labels_json, seq=excluded.seq,
             registered_at=excluded.registered_at, updated_at=excluded.updated_at,
             deregistered_at=NULL`,
        )
        .run(instanceId, input.id, input.address, JSON.stringify(input.labels ?? {}), seq, ts, ts);
      this.commitSnapshot(instanceId, 'register', input.id);
      return this.getEndpoint(instanceId, input.id)!;
    });
  }

  updateLabels(instanceId: string, endpointId: string, labels: Labels): Endpoint {
    return this.tx(() => {
      this.ensureState(instanceId);
      const row = this.db
        .prepare('SELECT * FROM endpoints WHERE instance_id=? AND endpoint_id=?')
        .get(instanceId, endpointId) as EndpointRow | undefined;
      if (!row || row.deregistered_at !== null) {
        throw new Error(`活动端点 ${endpointId} 不存在，无法更新标签`);
      }
      this.db
        .prepare('UPDATE endpoints SET labels_json=?, updated_at=? WHERE instance_id=? AND endpoint_id=?')
        .run(JSON.stringify(labels), now(), instanceId, endpointId);
      this.commitSnapshot(instanceId, 'update-labels', endpointId);
      return this.getEndpoint(instanceId, endpointId)!;
    });
  }

  deregister(instanceId: string, endpointId: string): void {
    this.tx(() => {
      this.ensureState(instanceId);
      const row = this.db
        .prepare('SELECT * FROM endpoints WHERE instance_id=? AND endpoint_id=?')
        .get(instanceId, endpointId) as EndpointRow | undefined;
      if (!row || row.deregistered_at !== null) {
        throw new Error(`活动端点 ${endpointId} 不存在，无法注销`);
      }
      const ts = now();
      this.db
        .prepare(
          'UPDATE endpoints SET deregistered_at=?, updated_at=? WHERE instance_id=? AND endpoint_id=?',
        )
        .run(ts, ts, instanceId, endpointId);
      this.commitSnapshot(instanceId, 'deregister', endpointId);
    });
  }

  /** 读取单个端点（含已注销），不存在返回 null */
  getEndpoint(instanceId: string, endpointId: string): Endpoint | null {
    const row = this.db
      .prepare('SELECT * FROM endpoints WHERE instance_id=? AND endpoint_id=?')
      .get(instanceId, endpointId) as EndpointRow | undefined;
    if (!row) return null;
    return {
      id: row.endpoint_id,
      address: row.address,
      labels: JSON.parse(row.labels_json) as Labels,
      seq: row.seq,
      registeredAt: row.registered_at,
      updatedAt: row.updated_at,
      deregisteredAt: row.deregistered_at,
    };
  }

  /**
   * 单组查询：整个查询在一个只读事务里完成，成员与规则版本来自同一份
   * 已提交目录快照。按 seq 顺序检查，最多检查 返回条数 + 32 条登记。
   */
  queryGroup(instanceId: string, group: string, limit: number): GroupQueryResult {
    if (limit <= 0) throw new Error('limit 必须为正整数');
    this.db.exec('BEGIN');
    try {
      const state = this.db
        .prepare('SELECT * FROM dir_state WHERE instance_id=?')
        .get(instanceId) as DirStateRow | undefined;
      if (!state) throw new Error(`实例 ${instanceId} 尚未初始化`);
      const ruleRow = this.db
        .prepare('SELECT * FROM rule_versions WHERE version=?')
        .get(state.active_rule_version) as RuleRow;
      const rules = JSON.parse(ruleRow.rules_json) as RuleVersion['rules'];

      const members: GroupQueryResult['members'] = [];
      let inspected = 0;
      let cursor = 0;
      const pageSize = 64;
      const pageStmt = this.db.prepare(
        `SELECT endpoint_id, address, labels_json, seq FROM endpoints
         WHERE instance_id=? AND deregistered_at IS NULL AND seq > ?
         ORDER BY seq ASC LIMIT ?`,
      );
      // 停止条件：收满 limit 条，或已检查 32 条非本组登记
      while (members.length < limit && inspected - members.length < BUDGET) {
        const rows = pageStmt.all(instanceId, cursor, pageSize) as Array<{
          endpoint_id: string;
          address: string;
          labels_json: string;
          seq: number;
        }>;
        if (rows.length === 0) break;
        for (const r of rows) {
          inspected += 1;
          const labels = JSON.parse(r.labels_json) as Labels;
          const result = classify(rules, labels, 'default');
          if (result.group === group && members.length < limit) {
            members.push({
              endpointId: r.endpoint_id,
              address: r.address,
              labels,
              matchedRule: result.matchedRule,
            });
          }
          if (members.length >= limit || inspected - members.length >= BUDGET) break;
        }
        const last = rows[rows.length - 1]!;
        cursor = last.seq;
        if (rows.length < pageSize) break;
      }
      this.db.exec('COMMIT');
      return {
        group,
        ruleVersion: state.active_rule_version,
        members,
        inspected,
        snapshot: state.last_snapshot,
      };
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }

  // ---------- 发布 ----------

  createRelease(input: {
    rules: RuleVersion['rules'];
    batches: string[][];
    note?: string;
  }): { releaseId: string; targetVersion: number } {
    const instances = input.batches.flat();
    if (instances.length === 0) throw new Error('分批名单不能为空');
    if (new Set(instances).size !== instances.length) {
      throw new Error('同一实例在分批名单中出现了多次');
    }
    validateRules(input.rules);
    return this.tx(() => {
      const running = this.db
        .prepare("SELECT 1 FROM releases WHERE state='running' LIMIT 1")
        .get();
      if (running) throw new Error('已有进行中的发布，请先收尾或回退');

      const maxV = this.db.prepare('SELECT MAX(version) AS m FROM rule_versions').get() as {
        m: number | null;
      };
      const targetVersion = (maxV.m ?? 0) + 1;
      this.db
        .prepare(
          'INSERT INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,?,?)',
        )
        .run(targetVersion, JSON.stringify(input.rules), input.note ?? null, now());

      const releaseId = `rel-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
      const ts = now();
      let base = 0;
      for (const id of instances) {
        const state = this.db
          .prepare('SELECT * FROM dir_state WHERE instance_id=?')
          .get(id) as DirStateRow | undefined;
        if (!state) throw new Error(`实例 ${id} 尚未登记过任何端点，无法纳入发布`);
        base = state.active_rule_version;
      }
      this.db
        .prepare(
          `INSERT INTO releases(release_id, state, paused, base_version, target_version,
             current_batch, note, created_at, updated_at)
           VALUES(?, 'running', 0, ?, ?, -1, ?, ?, ?)`,
        )
        .run(releaseId, base, targetVersion, input.note ?? null, ts, ts);
      input.batches.forEach((batch, index) => {
        this.db
          .prepare(
            'INSERT INTO release_batches(release_id, batch_index, state) VALUES(?,?,?)',
          )
          .run(releaseId, index, 'pending');
        for (const instanceId of batch) {
          const state = this.db
            .prepare('SELECT * FROM dir_state WHERE instance_id=?')
            .get(instanceId) as DirStateRow;
          this.db
            .prepare(
              `INSERT INTO release_instances(release_id, instance_id, batch_index,
                 base_version, state, switched_at) VALUES(?,?,?,?,'pending',NULL)`,
            )
            .run(releaseId, instanceId, index, state.active_rule_version);
        }
      });
      return { releaseId, targetVersion };
    });
  }

  latestRelease(): ReleaseRow | null {
    return (
      (this.db
        .prepare('SELECT * FROM releases ORDER BY created_at DESC LIMIT 1')
        .get() as ReleaseRow | undefined) ?? null
    );
  }

  pauseRelease(): ReleaseStatus {
    return this.tx(() => {
      const r = this.requireLatestRelease();
      if (r.state !== 'running') throw new Error('发布不在进行中，无法暂停');
      this.db
        .prepare('UPDATE releases SET paused=1, updated_at=? WHERE release_id=?')
        .run(now(), r.release_id);
      return this.releaseStatus(r.release_id)!;
    });
  }

  resumeRelease(): ReleaseStatus {
    return this.tx(() => {
      const r = this.requireLatestRelease();
      if (r.state !== 'running' || r.paused !== 1) throw new Error('发布未处于暂停态');
      this.db
        .prepare('UPDATE releases SET paused=0, updated_at=? WHERE release_id=?')
        .run(now(), r.release_id);
      return this.releaseStatus(r.release_id)!;
    });
  }

  private requireLatestRelease(): ReleaseRow {
    const r = this.latestRelease();
    if (!r) throw new Error('没有任何发布记录');
    return r;
  }

  /**
   * 回退：所有已切换实例恢复到本次发布前各自的规则版本；
   * 端点表不动，因此发布期间确认的登记/标签更新/注销继续有效。
   * 每个实例最多产生 32 条额外重新归类工作（work_log 硬上限）。
   * @param initialDrain 回退事务提交后每个实例立即消化的条数；
   *        模拟发布端在处理中途被强杀时传小于 32 的值，残留由 worker/重启后继续。
   */
  rollbackRelease(initialDrain = BUDGET): ReleaseStatus {
    const releaseId = this.tx(() => {
      const r = this.requireLatestRelease();
      if (r.state === 'reverted') throw new Error('该发布已经回退');
      const ts = now();
      this.db
        .prepare(
          'UPDATE releases SET paused=1, state=?, updated_at=? WHERE release_id=?',
        )
        .run('reverted', ts, r.release_id);

      const rows = this.db
        .prepare('SELECT * FROM release_instances WHERE release_id=?')
        .all(r.release_id) as ReleaseInstanceRow[];
      for (const ri of rows) {
        if (ri.state === 'switched') {
          // 恢复发布前版本
          this.db
            .prepare(
              'UPDATE dir_state SET active_rule_version=?, updated_at=? WHERE instance_id=?',
            )
            .run(ri.base_version, ts, ri.instance_id);
          // 未处理完的切换工作作废；回退的重新归类单独计数、单独 32 条预算
          this.db
            .prepare(
              "UPDATE work_queue SET status='cancelled' WHERE release_id=? AND instance_id=? AND kind='switch' AND status='pending'",
            )
            .run(r.release_id, ri.instance_id);
          this.enqueueWork(r.release_id, ri.instance_id, 'rollback');
          this.commitSnapshot(ri.instance_id, 'rollback', `${r.release_id}@v${ri.base_version}`);
        }
        this.db
          .prepare(
            "UPDATE release_instances SET state='reverted', switched_at=COALESCE(switched_at, ?) WHERE release_id=? AND instance_id=?",
          )
          .run(ts, r.release_id, ri.instance_id);
      }
      this.db
        .prepare("UPDATE release_batches SET state='done' WHERE release_id=?")
        .run(r.release_id);
      return r.release_id;
    });
    // 回退后立即按每实例 32 条的预算处理一部分，剩余的由 worker/重启后继续
    const status = this.releaseStatus(releaseId)!;
    for (const batch of status.batches) {
      for (const instanceId of batch.instances) {
        this.drainQueue(releaseId, instanceId, 'rollback', initialDrain);
      }
    }
    return status;
  }

  releaseStatus(releaseId?: string): ReleaseStatus | null {
    const id = releaseId ?? this.latestRelease()?.release_id;
    if (!id) return null;
    const r = this.db.prepare('SELECT * FROM releases WHERE release_id=?').get(id) as
      | ReleaseRow
      | undefined;
    if (!r) return null;
    const batches = this.db
      .prepare('SELECT * FROM release_batches WHERE release_id=? ORDER BY batch_index')
      .all(id) as BatchRow[];
    const instRows = this.db
      .prepare('SELECT * FROM release_instances WHERE release_id=? ORDER BY instance_id')
      .all(id) as ReleaseInstanceRow[];
    return {
      id: r.release_id,
      state: r.state,
      paused: r.paused === 1,
      baseVersion: r.base_version,
      targetVersion: r.target_version,
      totalBatches: batches.length,
      currentBatch: r.current_batch,
      createdAt: r.created_at,
      updatedAt: r.updated_at,
      batches: batches.map((b) => ({
        index: b.batch_index,
        state: b.state as ReleaseStatus['batches'][number]['state'],
        instances: instRows
          .filter((ri) => ri.batch_index === b.batch_index)
          .map((ri) => ri.instance_id),
      })),
    };
  }

  /** 批次激活/完成时间戳：用于证明下一批的激活不早于上一批的收尾 */
  batchTimestamps(releaseId: string): Array<{
    batchIndex: number;
    state: string;
    activatedAt: string | null;
    doneAt: string | null;
  }> {
    const rows = this.db
      .prepare('SELECT * FROM release_batches WHERE release_id=? ORDER BY batch_index')
      .all(releaseId) as BatchRow[];
    return rows.map((r) => ({
      batchIndex: r.batch_index,
      state: r.state,
      activatedAt: r.activated_at,
      doneAt: r.done_at,
    }));
  }

  /** 实例维度的发布状态，供 worker 判断 */
  private instanceReleaseState(
    releaseId: string,
    instanceId: string,
  ): ReleaseInstanceRow | undefined {
    return this.db
      .prepare('SELECT * FROM release_instances WHERE release_id=? AND instance_id=?')
      .get(releaseId, instanceId) as ReleaseInstanceRow | undefined;
  }

  private enqueueWork(releaseId: string, instanceId: string, kind: 'switch' | 'rollback'): void {
    const endpoints = this.db
      .prepare(
        'SELECT endpoint_id FROM endpoints WHERE instance_id=? AND deregistered_at IS NULL ORDER BY seq',
      )
      .all(instanceId) as Array<{ endpoint_id: string }>;
    const ins = this.db.prepare(
      "INSERT INTO work_queue(release_id, instance_id, endpoint_id, kind, status, created_at) VALUES(?,?,?,?,'pending',?)",
    );
    const ts = now();
    for (const e of endpoints) ins.run(releaseId, instanceId, e.endpoint_id, kind, ts);
  }

  /**
   * 处理某实例某发布的重新归类队列。
   * 硬性上限：同一发布在同一实例上、同一工作种类（切换/回退）最多记录 32 条
   * 重新归类，即使多个进程并发 drain 也不会突破（在同一写事务内按 work_log 计数裁剪）。
   */
  drainQueue(
    releaseId: string,
    instanceId: string,
    kind: 'switch' | 'rollback',
    maxClaim = BUDGET,
  ): ReclassifyStats {
    return this.tx(() => {
      const done = this.db
        .prepare(
          'SELECT COUNT(*) AS c FROM work_log WHERE release_id=? AND instance_id=? AND kind=?',
        )
        .get(releaseId, instanceId, kind) as { c: number };
      const claim = Math.min(maxClaim, BUDGET - done.c);
      const remainingRow = this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM work_queue WHERE release_id=? AND instance_id=? AND status='pending' AND kind=?",
        )
        .get(releaseId, instanceId, kind) as { c: number };
      if (claim <= 0 || remainingRow.c === 0) {
        return { reclassified: 0, remaining: remainingRow.c };
      }
      const rows = this.db
        .prepare(
          `SELECT id, endpoint_id, kind FROM work_queue
           WHERE release_id=? AND instance_id=? AND status='pending' AND kind=?
           ORDER BY id LIMIT ?`,
        )
        .all(releaseId, instanceId, kind, claim) as Array<{
          id: number;
          endpoint_id: string;
          kind: string;
        }>;
      const state = this.db
        .prepare('SELECT * FROM dir_state WHERE instance_id=?')
        .get(instanceId) as DirStateRow;
      const logIns = this.db.prepare(
        'INSERT INTO work_log(release_id, instance_id, kind, endpoint_id, rule_version, at) VALUES(?,?,?,?,?,?)',
      );
      const doneUpd = this.db.prepare("UPDATE work_queue SET status='done' WHERE id=?");
      const ts = now();
      for (const row of rows) {
        logIns.run(releaseId, instanceId, row.kind, row.endpoint_id, state.active_rule_version, ts);
        doneUpd.run(row.id);
      }
      const left = this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM work_queue WHERE release_id=? AND instance_id=? AND status='pending' AND kind=?",
        )
        .get(releaseId, instanceId, kind) as { c: number };
      return { reclassified: rows.length, remaining: left.c };
    });
  }

  /** work_log 中某实例（可按 kind 过滤）已完成的重新归类条数，用于演示与校验 */
  workLogged(releaseId: string, instanceId: string, kind?: 'switch' | 'rollback'): number {
    if (kind) {
      return (
        this.db
          .prepare(
            'SELECT COUNT(*) AS c FROM work_log WHERE release_id=? AND instance_id=? AND kind=?',
          )
          .get(releaseId, instanceId, kind) as { c: number }
      ).c;
    }
    return (
      this.db
        .prepare('SELECT COUNT(*) AS c FROM work_log WHERE release_id=? AND instance_id=?')
        .get(releaseId, instanceId) as { c: number }
    ).c;
  }

  // ---------- worker 节拍：推进批次 + 消化队列（可被任意重启的进程执行） ----------

  /**
   * 推进一次发布。返回本次节拍做了什么，便于演示观察。
   * 暂停时只允许当前批收尾（已激活实例的队列消化），不启动新批次/新实例。
   */
  tick(): string {
    const r = this.latestRelease();
    if (!r) return 'no-release';

    // 回退态：只消化残留队列（重启后也靠这里继续）
    if (r.state === 'reverted') {
      const inst = this.db
        .prepare('SELECT instance_id FROM release_instances WHERE release_id=?')
        .all(r.release_id) as Array<{ instance_id: string }>;
      let worked = 0;
      for (const row of inst) {
        worked += this.drainQueue(r.release_id, row.instance_id, 'rollback').reclassified;
      }
      return worked > 0 ? `drained:${worked}` : 'reverted-idle';
    }
    if (r.state !== 'running') return 'idle';

    // 暂停：当前批已切换实例的收尾工作可以继续，新批次/新实例不启动
    if (r.paused === 1) {
      const current = r.current_batch;
      if (current < 0) return 'paused';
      const rows = this.db
        .prepare(
          "SELECT instance_id FROM release_instances WHERE release_id=? AND batch_index=? AND state='switched'",
        )
        .all(r.release_id, current) as Array<{ instance_id: string }>;
      let worked = 0;
      for (const row of rows) {
        worked += this.drainQueue(r.release_id, row.instance_id, 'switch').reclassified;
      }
      return worked > 0 ? `paused-drain:${worked}` : 'paused';
    }

    // 运行中：确保当前批已启动
    this.tx(() => {
      const cur = this.latestRelease()!;
      if (cur.current_batch === -1) {
        this.db
          .prepare('UPDATE releases SET current_batch=0, updated_at=? WHERE release_id=?')
          .run(now(), cur.release_id);
        this.db
          .prepare(
            "UPDATE release_batches SET state='active', activated_at=COALESCE(activated_at, ?) WHERE release_id=? AND batch_index=0",
          )
          .run(now(), cur.release_id);
        this.db
          .prepare(
            "UPDATE release_instances SET state='active' WHERE release_id=? AND batch_index=0 AND state='pending'",
          )
          .run(cur.release_id);
      }
    });

    // 先消化所有已切换实例的残留切换队列（每实例每节拍最多 32 条）
    const cur = this.latestRelease()!;
    const switchedRows = this.tx(() =>
      this.db
        .prepare(
          "SELECT DISTINCT instance_id FROM release_instances WHERE release_id=? AND state='switched'",
        )
        .all(cur.release_id) as Array<{ instance_id: string }>,
    );
    let drained = 0;
    for (const row of switchedRows) {
      drained += this.drainQueue(cur.release_id, row.instance_id, 'switch').reclassified;
    }
    void drained;

    // 找当前批中第一个待切换实例并激活
    const candidate = this.tx(() => {
      const row = this.db
        .prepare(
          `SELECT * FROM release_instances
           WHERE release_id=? AND batch_index=? AND state='active'
           ORDER BY instance_id LIMIT 1`,
        )
        .get(cur.release_id, cur.current_batch) as ReleaseInstanceRow | undefined;
      return row ?? null;
    });
    if (candidate) {
      this.activateInstance(cur.release_id, candidate.instance_id);
      return `activated:${candidate.instance_id}`;
    }

    // 当前批全部 switched -> 收尾队列后推进下一批（或完成）
    this.tx(() => {
      const latest = this.latestRelease()!;
      const switched = this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM release_instances WHERE release_id=? AND batch_index=? AND state='switched'",
        )
        .get(latest.release_id, latest.current_batch) as { c: number };
      const total = this.db
        .prepare(
          'SELECT COUNT(*) AS c FROM release_instances WHERE release_id=? AND batch_index=?',
        )
        .get(latest.release_id, latest.current_batch) as { c: number };
      if (switched.c !== total.c || total.c === 0) return;
      this.db
        .prepare("UPDATE release_batches SET state='done', done_at=? WHERE release_id=? AND batch_index=?")
        .run(now(), latest.release_id, latest.current_batch);
      const nextBatch = latest.current_batch + 1;
      const batchCount = this.db
        .prepare('SELECT COUNT(*) AS c FROM release_batches WHERE release_id=?')
        .get(latest.release_id) as { c: number };
      if (nextBatch >= batchCount.c) {
        this.db
          .prepare("UPDATE releases SET state='complete', updated_at=? WHERE release_id=?")
          .run(now(), latest.release_id);
      } else {
        this.db
          .prepare('UPDATE releases SET current_batch=?, updated_at=? WHERE release_id=?')
          .run(nextBatch, now(), latest.release_id);
        this.db
          .prepare("UPDATE release_batches SET state='active', activated_at=? WHERE release_id=? AND batch_index=?")
          .run(now(), latest.release_id, nextBatch);
        this.db
          .prepare(
            "UPDATE release_instances SET state='active' WHERE release_id=? AND batch_index=? AND state='pending'",
          )
          .run(latest.release_id, nextBatch);
      }
    });
    const latest = this.latestRelease()!;
    return latest.state === 'complete' ? 'complete' : `advanced:batch${latest.current_batch}`;
  }

  private activateInstance(releaseId: string, instanceId: string): void {
    this.tx(() => {
      const r = this.db.prepare('SELECT * FROM releases WHERE release_id=?').get(releaseId) as
        | ReleaseRow
        | undefined;
      if (!r || r.state !== 'running' || r.paused === 1) return;
      const ri = this.instanceReleaseState(releaseId, instanceId);
      if (!ri || ri.state !== 'active') return;
      const ts = now();
      this.db
        .prepare('UPDATE dir_state SET active_rule_version=?, updated_at=? WHERE instance_id=?')
        .run(r.target_version, ts, instanceId);
      this.db
        .prepare(
          "UPDATE release_instances SET state='switched', switched_at=? WHERE release_id=? AND instance_id=?",
        )
        .run(ts, releaseId, instanceId);
      this.enqueueWork(releaseId, instanceId, 'switch');
      this.commitSnapshot(instanceId, 'activate', `${releaseId}@v${r.target_version}`);
    });
    this.drainQueue(releaseId, instanceId, 'switch');
  }
}

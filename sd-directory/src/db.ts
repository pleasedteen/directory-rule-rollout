import { DatabaseSync } from 'node:sqlite';
import { randomUUID } from 'node:crypto';
import { classify, validateRules } from './rules.js';
import type {
  ConfirmResult,
  Endpoint,
  GroupQueryResult,
  InstanceConfirmation,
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
  round_seq: number;
  fence_token: string;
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
  assignment_token: string | null;
  legacy: number;
  switched_at: string | null;
  confirmed_at: string | null;
  confirmed_version: number | null;
  confirmation_fence: string | null;
  [key: string]: unknown;
}
interface ConfirmationRow {
  release_id: string;
  instance_id: string;
  fence_token: string;
  observed_version: number;
  target_version: number;
  confirmed_by: string;
  at: string;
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
    if (!readonly) {
      this.initSchema();
      this.migrateSchema();
    }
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
  round_seq INTEGER NOT NULL DEFAULT 0,
  fence_token TEXT NOT NULL DEFAULT '',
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
  assignment_token TEXT,
  legacy INTEGER NOT NULL DEFAULT 0,
  switched_at TEXT,
  confirmed_at TEXT,
  confirmed_version INTEGER,
  confirmation_fence TEXT,
  PRIMARY KEY(release_id, instance_id)
);
-- 目标实例自确认审计：只有目标实例自己的进程能写入（见 confirmOwnPending）。
-- 每个 (发布, 实例) 至多一条；fence_token 唯一，拒绝旧派发令牌的迟到确认。
CREATE TABLE IF NOT EXISTS instance_confirmations(
  release_id TEXT NOT NULL,
  instance_id TEXT NOT NULL,
  fence_token TEXT NOT NULL,
  observed_version INTEGER NOT NULL,
  target_version INTEGER NOT NULL,
  confirmed_by TEXT NOT NULL,
  at TEXT NOT NULL,
  PRIMARY KEY(release_id, instance_id),
  UNIQUE(fence_token)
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

  /**
   * 旧库（schema v1：发布切换由任意节拍进程代写 switched）升级到 v2：
   * - 只增列/增表，绝不删除或改写目录数据、生效版本与暂停标志；
   * - 为旧发布补 round_seq / fence_token（同时间戳也能按轮次区分）；
   * - 仍在运行的旧发布里 active/switched 记录一律降级为 dispatched(legacy=1)，
   *   旧代码代写的“已切换”不被新栅栏信任，必须由对应实例重新自确认后才能放行后续批次。
   * 升级完成后写入 meta.schema_version='2'；已升级时直接返回，多进程重复打开也安全。
   * 注意：schema_version 标记只能由本方法在迁移末尾写入，initSchema 不得提前盖戳，
   * 否则旧库会在列补齐之前被误判为新版本。
   */
  private migrateSchema(): void {
    const marker = this.db
      .prepare("SELECT v FROM meta WHERE k='schema_version'")
      .get() as { v: string } | undefined;
    if (marker?.v === '2') return;

    const columnsOf = (table: string): Set<string> =>
      new Set(
        (this.db.prepare(`PRAGMA table_info(${table})`).all() as Array<{ name: string }>).map(
          (c) => c.name,
        ),
      );

    const relCols = columnsOf('releases');
    if (!relCols.has('round_seq')) {
      this.db.exec('ALTER TABLE releases ADD COLUMN round_seq INTEGER NOT NULL DEFAULT 0');
    }
    if (!relCols.has('fence_token')) {
      this.db.exec("ALTER TABLE releases ADD COLUMN fence_token TEXT NOT NULL DEFAULT ''");
    }
    const riCols = columnsOf('release_instances');
    const addRiColumn = (name: string, ddl: string): void => {
      if (!riCols.has(name)) this.db.exec(`ALTER TABLE release_instances ADD COLUMN ${name} ${ddl}`);
    };
    addRiColumn('assignment_token', 'TEXT');
    addRiColumn('legacy', 'INTEGER NOT NULL DEFAULT 0');
    addRiColumn('confirmed_at', 'TEXT');
    addRiColumn('confirmed_version', 'INTEGER');
    addRiColumn('confirmation_fence', 'TEXT');

    // 按物理插入顺序补单调轮次号与栅栏令牌（created_at 可能相同，不能依赖时间排序）。
    const oldReleases = this.db
      .prepare('SELECT release_id, rowid FROM releases ORDER BY rowid')
      .all() as Array<{ release_id: string; rowid: number }>;
    oldReleases.forEach((r, i) => {
      this.db
        .prepare(
          `UPDATE releases
             SET round_seq=?,
                 fence_token=CASE WHEN fence_token='' THEN ? ELSE fence_token END
           WHERE release_id=?`,
        )
        .run(i + 1, `legacy-fence-${r.release_id}`, r.release_id);
    });

    // 进行中的旧切换记录：降级为“已派发、待目标实例确认”，并补发本轮派发令牌。
    this.db.exec(`
      UPDATE release_instances
         SET state='dispatched', legacy=1,
             assignment_token=COALESCE(assignment_token,
               'legacy-assign-' || release_id || '-' || instance_id)
       WHERE state IN ('active','switched')
         AND EXISTS (
           SELECT 1 FROM releases r
            WHERE r.release_id = release_instances.release_id AND r.state='running'
         )
    `);
    this.db.exec(`
      UPDATE release_batches
         SET state='released'
       WHERE state='active'
         AND EXISTS (
           SELECT 1 FROM releases r
            WHERE r.release_id = release_batches.release_id AND r.state='running'
         )
    `);

    this.db
      .prepare(
        `INSERT INTO meta(k, v) VALUES('schema_version', '2')
         ON CONFLICT(k) DO UPDATE SET v=excluded.v`,
      )
      .run();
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
  }): { releaseId: string; targetVersion: number; roundSeq: number } {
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

      const seqRow = this.db
        .prepare('SELECT COALESCE(MAX(round_seq), 0) + 1 AS s FROM releases')
        .get() as { s: number };
      const roundSeq = seqRow.s;
      const fenceToken = randomUUID();
      const releaseId = `rel-r${roundSeq}-${Date.now().toString(36)}-${Math.random()
        .toString(36)
        .slice(2, 8)}`;
      const ts = now();
      const firstState = this.db
        .prepare('SELECT * FROM dir_state WHERE instance_id=?')
        .get(instances[0]!) as DirStateRow | undefined;
      if (!firstState) throw new Error(`实例 ${instances[0]} 尚未登记过任何端点，无法纳入发布`);
      const base = firstState.active_rule_version;
      this.db
        .prepare(
          `INSERT INTO releases(release_id, round_seq, fence_token, state, paused, base_version,
             target_version, current_batch, note, created_at, updated_at)
           VALUES(?,?,?, 'running', 0, ?, ?, -1, ?, ?, ?)`,
        )
        .run(
          releaseId,
          roundSeq,
          fenceToken,
          base,
          targetVersion,
          input.note ?? null,
          ts,
          ts,
        );
      input.batches.forEach((batch, index) => {
        this.db
          .prepare(
            'INSERT INTO release_batches(release_id, batch_index, state) VALUES(?,?,?)',
          )
          .run(releaseId, index, 'pending');
        for (const instanceId of batch) {
          const state = this.db
            .prepare('SELECT * FROM dir_state WHERE instance_id=?')
            .get(instanceId) as DirStateRow | undefined;
          if (!state) throw new Error(`实例 ${instanceId} 尚未登记过任何端点，无法纳入发布`);
          this.db
            .prepare(
              `INSERT INTO release_instances(release_id, instance_id, batch_index,
                 base_version, state, assignment_token, legacy, switched_at)
               VALUES(?,?,?,?,'pending',NULL,0,NULL)`,
            )
            .run(releaseId, instanceId, index, state.active_rule_version);
        }
      });
      return { releaseId, targetVersion, roundSeq };
    });
  }

  latestRelease(): ReleaseRow | null {
    return (
      (this.db
        .prepare('SELECT * FROM releases ORDER BY round_seq DESC, rowid DESC LIMIT 1')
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
   * 回退（沿用现有发布窗口的人工回退）：所有已由目标实例确认切换的实例恢复到
   * 本次发布前各自的规则版本；端点表不动，因此发布期间确认的登记/标签更新/注销继续有效。
   * 每个实例最多产生 32 条额外重新归类工作（work_log 硬上限）。
   * 尚未自确认的 dispatched 实例没有被任何代确认写过版本，无需恢复，直接作废其切换队列。
   * @param initialDrain 回退事务提交后每个实例立即消化的条数；
   *        模拟发布端在处理中途被强杀时传小于 32 的值，残留由实例 worker/重启后继续。
   */
  rollbackRelease(initialDrain = BUDGET): ReleaseStatus {
    const restored = this.tx(() => {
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
      const restoredIds: string[] = [];
      for (const ri of rows) {
        // confirmed：新协议下目标实例已自确认；switched：旧库已结束发布里的遗留状态
        const didSwitch = ri.state === 'confirmed' || ri.state === 'switched';
        if (didSwitch) {
          // 恢复发布前版本（回退版本写入仍由发布端的回退操作负责，属现有回退窗口）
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
          restoredIds.push(ri.instance_id);
        } else {
          this.db
            .prepare(
              "UPDATE work_queue SET status='cancelled' WHERE release_id=? AND instance_id=? AND kind='switch' AND status='pending'",
            )
            .run(r.release_id, ri.instance_id);
        }
        this.db
          .prepare(
            "UPDATE release_instances SET state='reverted', switched_at=COALESCE(switched_at, ?) WHERE release_id=? AND instance_id=?",
          )
          .run(ts, r.release_id, ri.instance_id);
      }
      this.db
        .prepare("UPDATE release_batches SET state='done', done_at=COALESCE(done_at, ?) WHERE release_id=?")
        .run(ts, r.release_id);
      return { releaseId: r.release_id, restoredIds };
    });
    // 回退后立即按每实例 32 条的预算处理一部分，剩余的由实例 worker/重启后继续
    const status = this.releaseStatus(restored.releaseId)!;
    for (const instanceId of restored.restoredIds) {
      this.drainQueue(restored.releaseId, instanceId, 'rollback', initialDrain);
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
      roundSeq: r.round_seq,
      fenceToken: r.fence_token,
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
        state: b.state,
        activatedAt: b.activated_at,
        doneAt: b.done_at,
        instances: instRows
          .filter((ri) => ri.batch_index === b.batch_index)
          .map((ri) => ({
            instanceId: ri.instance_id,
            state: ri.state,
            baseVersion: ri.base_version,
            confirmedVersion: ri.confirmed_version,
            confirmedAt: ri.confirmed_at,
            assignmentToken: ri.assignment_token,
            legacy: ri.legacy === 1,
          })),
      })),
    };
  }

  /** 目标实例自确认审计记录（可按发布过滤） */
  listConfirmations(releaseId?: string): InstanceConfirmation[] {
    const rows = (
      releaseId
        ? this.db
            .prepare('SELECT * FROM instance_confirmations WHERE release_id=? ORDER BY at')
            .all(releaseId)
        : this.db.prepare('SELECT * FROM instance_confirmations ORDER BY at').all()
    ) as ConfirmationRow[];
    return rows.map((r) => ({
      releaseId: r.release_id,
      instanceId: r.instance_id,
      fenceToken: r.fence_token,
      observedVersion: r.observed_version,
      targetVersion: r.target_version,
      confirmedBy: r.confirmed_by,
      at: r.at,
    }));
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

  // ---------- 角色拆分的节拍：控制端栅栏 vs 目标实例自确认 ----------

  /**
   * 控制端节拍（publisher tick / controller 进程调用）。
   * 只做批次栅栏：放行下一批、在本批确认齐全后收尾；绝不替任何实例写规则版本或确认。
   * 暂停时：已放行批次的确认收尾不受阻（目标实例仍可自行确认），但下一批不放行。
   * 返回可读动作，便于演示断言。
   */
  tick(): string {
    const r = this.latestRelease();
    if (!r) return 'no-release';
    if (r.state === 'reverted') return 'reverted-idle';
    if (r.state === 'complete') return 'complete-idle';
    if (r.state !== 'running') return 'idle';
    return this.tx(() => this.controllerTickLocked(r.release_id));
  }

  private mintAssignmentToken(r: ReleaseRow, instanceId: string): string {
    return `r${r.round_seq}.${r.fence_token}.${instanceId}.${randomUUID()}`;
  }

  /** 放行指定批次：批次与其中仍 pending 的实例进入 dispatched，并生成每实例栅栏令牌。 */
  private releaseBatchLocked(r: ReleaseRow, batchIndex: number): void {
    const ts = now();
    this.db
      .prepare('UPDATE releases SET current_batch=?, updated_at=? WHERE release_id=?')
      .run(batchIndex, ts, r.release_id);
    this.db
      .prepare(
        "UPDATE release_batches SET state='released', activated_at=COALESCE(activated_at, ?) WHERE release_id=? AND batch_index=?",
      )
      .run(ts, r.release_id, batchIndex);
    const rows = this.db
      .prepare(
        "SELECT * FROM release_instances WHERE release_id=? AND batch_index=? AND state='pending'",
      )
      .all(r.release_id, batchIndex) as ReleaseInstanceRow[];
    for (const ri of rows) {
      this.db
        .prepare(
          "UPDATE release_instances SET state='dispatched', assignment_token=? WHERE release_id=? AND instance_id=?",
        )
        .run(this.mintAssignmentToken(r, ri.instance_id), r.release_id, ri.instance_id);
    }
  }

  private closeBatchLocked(releaseId: string, batchIndex: number): void {
    this.db
      .prepare(
        "UPDATE release_batches SET state='done', done_at=COALESCE(done_at, ?) WHERE release_id=? AND batch_index=?",
      )
      .run(now(), releaseId, batchIndex);
  }

  private controllerTickLocked(releaseId: string): string {
    const cur = this.db
      .prepare('SELECT * FROM releases WHERE release_id=?')
      .get(releaseId) as ReleaseRow;
    if (cur.state !== 'running') return `release-${cur.state}`;

    if (cur.current_batch === -1) {
      if (cur.paused === 1) return 'paused';
      this.releaseBatchLocked(cur, 0);
      return 'released:batch0';
    }

    const batch = this.db
      .prepare('SELECT * FROM release_batches WHERE release_id=? AND batch_index=?')
      .get(cur.release_id, cur.current_batch) as BatchRow | undefined;
    if (!batch) return 'error:missing-batch';

    if (batch.state === 'pending') {
      if (cur.paused === 1) return 'paused';
      this.releaseBatchLocked(cur, cur.current_batch);
      return `released:batch${cur.current_batch}`;
    }

    if (batch.state === 'released') {
      const confirmed = this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM release_instances WHERE release_id=? AND batch_index=? AND state='confirmed'",
        )
        .get(cur.release_id, cur.current_batch) as { c: number };
      const total = this.db
        .prepare(
          'SELECT COUNT(*) AS c FROM release_instances WHERE release_id=? AND batch_index=?',
        )
        .get(cur.release_id, cur.current_batch) as { c: number };
      if (confirmed.c < total.c) {
        return `waiting-confirm:${confirmed.c}/${total.c}`;
      }
      // 本批确认齐全 -> 收尾（暂停也允许收尾已放行批次）
      this.closeBatchLocked(cur.release_id, cur.current_batch);
    }

    // 当前批已收尾：决定完成或放行下一批（下一批必须确认齐全且发布未暂停）
    const nextBatch = cur.current_batch + 1;
    const batchCount = this.db
      .prepare('SELECT COUNT(*) AS c FROM release_batches WHERE release_id=?')
      .get(cur.release_id) as { c: number };
    if (nextBatch >= batchCount.c) {
      this.db
        .prepare("UPDATE releases SET state='complete', updated_at=? WHERE release_id=?")
        .run(now(), cur.release_id);
      return 'complete';
    }
    if (cur.paused === 1) {
      return `batch-done-paused:${cur.current_batch}`;
    }
    this.releaseBatchLocked(cur, nextBatch);
    return `released:batch${nextBatch}`;
  }

  // ---------- 目标实例自己的确认路径（server 只以本进程 instanceId 调用） ----------

  /**
   * 目标实例节拍的第一步：找到属于【本实例】、属于当前 running 发布的切换记录。
   * - dispatched：由本实例亲自把生效版本切到目标版本并写入自确认；
   * - confirmed：确认已持久化（例如确认提交后进程被强杀、重启），幂等返回，从已确认进度继续；
   * - pending/无记录：本批尚未放行，无事可做。
   * 发布端连接和其他实例的 instanceId 都只能读到自己的记录，无法替目标确认。
   */
  confirmOwnPending(instanceId: string): ConfirmResult {
    return this.tx(() => {
      const ri = this.db
        .prepare(
          `SELECT ri.* FROM release_instances ri
             JOIN releases r ON r.release_id = ri.release_id
            WHERE ri.instance_id = ? AND r.state = 'running'
            ORDER BY r.round_seq DESC, ri.rowid DESC LIMIT 1`,
        )
        .get(instanceId) as ReleaseInstanceRow | undefined;
      if (!ri) return { status: 'no-assignment', instanceId };
      if (ri.state === 'confirmed') {
        return {
          status: 'already-confirmed',
          instanceId,
          releaseId: ri.release_id,
          version: ri.confirmed_version ?? undefined,
        };
      }
      if (ri.state !== 'dispatched') {
        return { status: 'no-assignment', instanceId, releaseId: ri.release_id };
      }
      return this.submitConfirmationLocked(
        ri.release_id,
        instanceId,
        ri.assignment_token ?? undefined,
      );
    });
  }

  /**
   * 带栅栏令牌的自确认入口（也用于迟到操作的负向测试）。
   * 这是唯一会写入 instance_confirmations 并把 release_instances 置为 confirmed 的地方；
   * 生产路径上只有目标实例自己的进程经 confirmOwnPending 调用它。
   */
  submitConfirmation(input: {
    releaseId: string;
    instanceId: string;
    fenceToken?: string;
  }): ConfirmResult {
    return this.tx(() =>
      this.submitConfirmationLocked(input.releaseId, input.instanceId, input.fenceToken),
    );
  }

  private submitConfirmationLocked(
    releaseId: string,
    instanceId: string,
    fenceToken?: string,
  ): ConfirmResult {
    const r = this.db
      .prepare('SELECT * FROM releases WHERE release_id=?')
      .get(releaseId) as ReleaseRow | undefined;
    if (!r) return { status: 'rejected', instanceId, releaseId, reason: 'no-release' };
    const ri = this.instanceReleaseState(releaseId, instanceId);
    if (!ri) return { status: 'rejected', instanceId, releaseId, reason: 'no-assignment' };
    if (ri.state === 'confirmed') {
      // 崩溃恢复/重复提交：确认已持久化，幂等返回，绝不重放版本写入
      return {
        status: 'already-confirmed',
        instanceId,
        releaseId,
        version: ri.confirmed_version ?? r.target_version,
      };
    }
    if (r.state !== 'running') {
      return { status: 'rejected', instanceId, releaseId, reason: `release-${r.state}` };
    }
    if (ri.state !== 'dispatched') {
      return { status: 'rejected', instanceId, releaseId, reason: `state-${ri.state}` };
    }
    // 栅栏：迟到的旧令牌/错误令牌不能确认当前派发（两轮 created_at 相同也不例外）
    if (fenceToken !== undefined && fenceToken !== ri.assignment_token) {
      return { status: 'rejected', instanceId, releaseId, reason: 'stale-fence' };
    }
    const targetRule = this.getRuleVersion(r.target_version);
    if (!targetRule) throw new Error(`目标规则版本 v${r.target_version} 不存在`);
    const state = this.db
      .prepare('SELECT * FROM dir_state WHERE instance_id=?')
      .get(instanceId) as DirStateRow | undefined;
    if (!state) throw new Error(`实例 ${instanceId} 的目录状态不存在`);

    const previousVersion = state.active_rule_version;
    const ts = now();
    // 目标实例在自己的写事务里使目标版本实际生效（旧库遗留记录可能此前已是目标版本）
    if (previousVersion !== r.target_version) {
      this.db
        .prepare('UPDATE dir_state SET active_rule_version=?, updated_at=? WHERE instance_id=?')
        .run(r.target_version, ts, instanceId);
    }
    const effective = this.db
      .prepare('SELECT active_rule_version AS v FROM dir_state WHERE instance_id=?')
      .get(instanceId) as { v: number };
    if (effective.v !== r.target_version) {
      throw new Error(
        `实例 ${instanceId} 实际生效版本 v${effective.v} 与目标 v${r.target_version} 不一致`,
      );
    }

    const fence = ri.assignment_token ?? this.mintAssignmentToken(r, instanceId);
    this.db
      .prepare(
        `INSERT INTO instance_confirmations
           (release_id, instance_id, fence_token, observed_version, target_version, confirmed_by, at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(releaseId, instanceId, fence, effective.v, r.target_version, instanceId, ts);
    this.db
      .prepare(
        `UPDATE release_instances
            SET state='confirmed', confirmed_at=?, confirmed_version=?, confirmation_fence=?
          WHERE release_id=? AND instance_id=? AND state='dispatched'`,
      )
      .run(ts, r.target_version, fence, releaseId, instanceId);
    // 切换即时生效；受影响登记的重新归类入队，由本实例后续节拍按 32 预算消化
    this.enqueueWork(releaseId, instanceId, 'switch');
    this.commitSnapshot(
      instanceId,
      'instance-confirm',
      `${releaseId}@v${r.target_version} round=${r.round_seq}`,
    );
    return {
      status: 'confirmed',
      instanceId,
      releaseId,
      version: r.target_version,
      previousVersion,
    };
  }

  /** 消化【本实例】名下所有发布的待处理队列（switch/rollback 各自 32 预算）。 */
  drainOwnQueues(instanceId: string): number {
    const queues = this.db
      .prepare(
        `SELECT DISTINCT release_id, kind FROM work_queue
          WHERE instance_id=? AND status='pending'`,
      )
      .all(instanceId) as Array<{ release_id: string; kind: 'switch' | 'rollback' }>;
    let worked = 0;
    for (const q of queues) {
      worked += this.drainQueue(q.release_id, instanceId, q.kind).reclassified;
    }
    return worked;
  }

  /**
   * 实例进程的完整节拍（定时器共用）：
   * 只处理本实例自己的自确认与队列，绝不推进批次栅栏（那是控制端 tick 的职责）。
   */
  instanceTick(instanceId: string): string {
    return formatInstanceAction(
      this.confirmOwnPending(instanceId),
      this.drainOwnQueues(instanceId),
    );
  }
}

/** 把自确认结果与本次消化条数格式化为稳定的节拍动作字符串 */
export function formatInstanceAction(c: ConfirmResult, drained: number): string {
  if (c.status === 'confirmed') {
    return `confirmed:${c.releaseId}@v${c.version}${drained > 0 ? `|drain${drained}` : ''}`;
  }
  if (c.status === 'already-confirmed') {
    return drained > 0 ? `confirmed-idle|drain${drained}` : 'confirmed-idle';
  }
  if (c.status === 'rejected') return `confirm-rejected:${c.reason}`;
  return drained > 0 ? `idle|drain${drained}` : 'idle';
}

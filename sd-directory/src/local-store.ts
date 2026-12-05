import { DatabaseSync } from 'node:sqlite';
import { classify, validateRules } from './rules.js';
import type {
  Endpoint,
  GroupQueryResult,
  GroupRule,
  Labels,
  ReclassifyStats,
  TransitionCommand,
  TransitionRecord,
} from './types.js';

/** 每次查询允许的额外检查条数 / 每实例每类迁移额外重新归类上限 */
export const BUDGET = 32;

const now = (): string => new Date().toISOString();

interface DirStateRow {
  instance_id: string;
  active_rule_version: number;
  last_snapshot: number;
  updated_at: string;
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
interface TransitionRow {
  key: string;
  release_id: string;
  kind: TransitionCommand['kind'];
  from_version: number;
  to_version: number;
  applied_at: string;
  acked_at: string | null;
  ack_attempts: number;
  [key: string]: unknown;
}

export interface DrainGroupResult extends ReclassifyStats {
  releaseId: string;
  kind: TransitionCommand['kind'];
}

/**
 * 一个目录实例自己的本地持久化层（每个实例一个 SQLite 文件）。
 *
 * 关键性质：
 *  - 端点登记/改标/注销、规则版本、当前生效版本全部在本地事务里落盘，
 *    完全不依赖发布状态库（Hub）——Hub 不可读写时实例照常查组、照常确认写操作；
 *  - `transition_log` 是迁移的落盘台账兼补确认 outbox：迁移命令按 key 幂等，
 *    首次应用在单个事务内完成「规则落盘 + 版本切换 + 台账 + 生效事件 + 重归类队列」，
 *    之后无论命令重投还是进程重启重放，本地都只生效一次；
 *  - `acked_at IS NULL` 的台账行由实例节拍/重启后的 worker 反复补确认。
 */
export class InstanceLocalStore {
  readonly db: DatabaseSync;
  readonly instanceId: string;

  constructor(dbPath: string, instanceId: string, readonly = false) {
    this.instanceId = instanceId;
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
-- 迁移台账：key 幂等；一行即一次「已落盘的迁移」，兼作补确认 outbox
CREATE TABLE IF NOT EXISTS transition_log(
  key TEXT PRIMARY KEY,
  release_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  from_version INTEGER NOT NULL,
  to_version INTEGER NOT NULL,
  rules_json TEXT,
  applied_at TEXT NOT NULL,
  acked_at TEXT,
  ack_attempts INTEGER NOT NULL DEFAULT 0
);
-- 追加式生效事件：证明每个 key 的本地效果恰好发生一次
CREATE TABLE IF NOT EXISTS apply_events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  transition_key TEXT NOT NULL,
  at TEXT NOT NULL,
  detail TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS work_queue(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  release_id TEXT NOT NULL,
  instance_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wq_claim
  ON work_queue(release_id, instance_id, status, kind, id);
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

  // ---------- 规则版本（本地目录） ----------

  addRuleVersion(rules: Parameters<typeof validateRules>[0], note?: string): { version: number } {
    validateRules(rules);
    return this.tx(() => {
      const max = this.db.prepare('SELECT MAX(version) AS m FROM rule_versions').get() as {
        m: number | null;
      };
      const version = (max.m ?? 0) + 1;
      this.db
        .prepare('INSERT INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,?,?)')
        .run(version, JSON.stringify(rules), note ?? null, now());
      return { version };
    });
  }

  getRuleVersion(version: number): { version: number; rules: GroupRule[]; note?: string } | null {
    const row = this.db
      .prepare('SELECT * FROM rule_versions WHERE version=?')
      .get(version) as RuleRow | undefined;
    if (!row) return null;
    return {
      version: row.version,
      rules: JSON.parse(row.rules_json) as GroupRule[],
      note: row.note ?? undefined,
    };
  }

  // ---------- 实例目录状态 ----------

  private ensureState(): DirStateRow {
    let row = this.db
      .prepare('SELECT * FROM dir_state WHERE instance_id=?')
      .get(this.instanceId) as DirStateRow | undefined;
    if (!row) {
      const max = this.db.prepare('SELECT MAX(version) AS m FROM rule_versions').get() as {
        m: number | null;
      };
      if (max.m == null) throw new Error(`实例 ${this.instanceId} 本地尚无规则版本，无法初始化`);
      this.db
        .prepare(
          'INSERT INTO dir_state(instance_id, active_rule_version, last_snapshot, updated_at) VALUES(?,?,0,?)',
        )
        .run(this.instanceId, max.m, now());
      row = this.db
        .prepare('SELECT * FROM dir_state WHERE instance_id=?')
        .get(this.instanceId) as DirStateRow;
    }
    return row;
  }

  private commitSnapshot(reason: string, ref?: string): number {
    const info = this.db
      .prepare('INSERT INTO snapshot_log(instance_id, reason, ref, at) VALUES(?,?,?,?)')
      .run(this.instanceId, reason, ref ?? null, now());
    const snapshot = Number(info.lastInsertRowid);
    this.db
      .prepare('UPDATE dir_state SET last_snapshot=?, updated_at=? WHERE instance_id=?')
      .run(snapshot, now(), this.instanceId);
    return snapshot;
  }

  instanceState(): {
    instanceId: string;
    activeRuleVersion: number;
    lastSnapshot: number;
    activeEndpoints: number;
    pendingAcks: number;
  } {
    const row = this.db
      .prepare('SELECT * FROM dir_state WHERE instance_id=?')
      .get(this.instanceId) as DirStateRow | undefined;
    const count = this.db
      .prepare('SELECT COUNT(*) AS c FROM endpoints WHERE instance_id=? AND deregistered_at IS NULL')
      .get(this.instanceId) as { c: number };
    const pending = this.db
      .prepare('SELECT COUNT(*) AS c FROM transition_log WHERE acked_at IS NULL')
      .get() as { c: number };
    return {
      instanceId: this.instanceId,
      activeRuleVersion: row?.active_rule_version ?? 0,
      lastSnapshot: row?.last_snapshot ?? 0,
      activeEndpoints: count.c,
      pendingAcks: pending.c,
    };
  }

  listEndpoints(): Endpoint[] {
    const rows = this.db
      .prepare('SELECT * FROM endpoints WHERE instance_id=? ORDER BY seq')
      .all(this.instanceId) as EndpointRow[];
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

  // ---------- 登记 / 改标 / 注销：只写本地库，提交即向调用方确认 ----------

  register(input: { id: string; address: string; labels: Labels }): Endpoint {
    return this.tx(() => {
      this.ensureState();
      const existing = this.db
        .prepare('SELECT * FROM endpoints WHERE instance_id=? AND endpoint_id=?')
        .get(this.instanceId, input.id) as EndpointRow | undefined;
      if (existing && existing.deregistered_at === null) {
        throw new Error(`端点 ${input.id} 已在实例 ${this.instanceId} 登记`);
      }
      const maxSeq = this.db
        .prepare('SELECT MAX(seq) AS m FROM endpoints WHERE instance_id=?')
        .get(this.instanceId) as { m: number | null };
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
        .run(this.instanceId, input.id, input.address, JSON.stringify(input.labels ?? {}), seq, ts, ts);
      this.commitSnapshot('register', input.id);
      return this.getEndpoint(input.id)!;
    });
  }

  updateLabels(endpointId: string, labels: Labels): Endpoint {
    return this.tx(() => {
      this.ensureState();
      const row = this.db
        .prepare('SELECT * FROM endpoints WHERE instance_id=? AND endpoint_id=?')
        .get(this.instanceId, endpointId) as EndpointRow | undefined;
      if (!row || row.deregistered_at !== null) {
        throw new Error(`活动端点 ${endpointId} 不存在，无法更新标签`);
      }
      this.db
        .prepare('UPDATE endpoints SET labels_json=?, updated_at=? WHERE instance_id=? AND endpoint_id=?')
        .run(JSON.stringify(labels), now(), this.instanceId, endpointId);
      this.commitSnapshot('update-labels', endpointId);
      return this.getEndpoint(endpointId)!;
    });
  }

  deregister(endpointId: string): void {
    this.tx(() => {
      this.ensureState();
      const row = this.db
        .prepare('SELECT * FROM endpoints WHERE instance_id=? AND endpoint_id=?')
        .get(this.instanceId, endpointId) as EndpointRow | undefined;
      if (!row || row.deregistered_at !== null) {
        throw new Error(`活动端点 ${endpointId} 不存在，无法注销`);
      }
      const ts = now();
      this.db
        .prepare(
          'UPDATE endpoints SET deregistered_at=?, updated_at=? WHERE instance_id=? AND endpoint_id=?',
        )
        .run(ts, ts, this.instanceId, endpointId);
      this.commitSnapshot('deregister', endpointId);
    });
  }

  getEndpoint(endpointId: string): Endpoint | null {
    const row = this.db
      .prepare('SELECT * FROM endpoints WHERE instance_id=? AND endpoint_id=?')
      .get(this.instanceId, endpointId) as EndpointRow | undefined;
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
   * 用实例「当前最后生效」的本地规则计算单个端点的归类。
   * 供核对：晚登记端点可能落在组查询的 32 条非成员扫描预算之外，
   * 但归类结果仍必须由本地已生效规则与已落盘标签决定。
   */
  classifyEndpoint(endpointId: string): {
    endpointId: string;
    ruleVersion: number;
    group: string;
    matchedRule: string | null;
    labels: Labels;
  } {
    const ep = this.getEndpoint(endpointId);
    if (!ep || ep.deregisteredAt !== null) {
      throw new Error(`活动端点 ${endpointId} 不存在，无法归类`);
    }
    const state = this.db
      .prepare('SELECT active_rule_version FROM dir_state WHERE instance_id=?')
      .get(this.instanceId) as DirStateRow;
    const ruleRow = this.db
      .prepare('SELECT rules_json FROM rule_versions WHERE version=?')
      .get(state.active_rule_version) as RuleRow;
    const rules = JSON.parse(ruleRow.rules_json) as GroupRule[];
    const result = classify(rules, ep.labels, 'default');
    return {
      endpointId,
      ruleVersion: state.active_rule_version,
      group: result.group,
      matchedRule: result.matchedRule,
      labels: ep.labels,
    };
  }

  /**
   * 单组查询：只读事务内同时读取本地生效规则版本、规则与端点，
   * 成员与规则版本属于同一份已提交本地快照。按 seq 顺序扫描，
   * 最多检查 返回条数 + 32 条登记（空组恰好 32）。
   */
  queryGroup(group: string, limit: number): GroupQueryResult {
    if (limit <= 0) throw new Error('limit 必须为正整数');
    this.db.exec('BEGIN');
    try {
      const state = this.db
        .prepare('SELECT * FROM dir_state WHERE instance_id=?')
        .get(this.instanceId) as DirStateRow | undefined;
      if (!state) throw new Error(`实例 ${this.instanceId} 尚未初始化`);
      const ruleRow = this.db
        .prepare('SELECT * FROM rule_versions WHERE version=?')
        .get(state.active_rule_version) as RuleRow;
      const rules = JSON.parse(ruleRow.rules_json) as GroupRule[];

      const members: GroupQueryResult['members'] = [];
      let inspected = 0;
      let cursor = 0;
      const pageSize = 64;
      const pageStmt = this.db.prepare(
        `SELECT endpoint_id, address, labels_json, seq FROM endpoints
         WHERE instance_id=? AND deregistered_at IS NULL AND seq > ?
         ORDER BY seq ASC LIMIT ?`,
      );
      while (members.length < limit && inspected - members.length < BUDGET) {
        const rows = pageStmt.all(this.instanceId, cursor, pageSize) as Array<{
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

  // ---------- 迁移命令：幂等应用 + 落盘台账 + 补确认 ----------

  private mapTransition(row: TransitionRow): TransitionRecord {
    return {
      key: row.key,
      releaseId: row.release_id,
      instanceId: this.instanceId,
      kind: row.kind,
      fromVersion: row.from_version,
      toVersion: row.to_version,
      appliedAt: row.applied_at,
      ackedAt: row.acked_at,
      ackAttempts: row.ack_attempts,
    };
  }

  getTransition(key: string): TransitionRecord | null {
    const row = this.db.prepare('SELECT * FROM transition_log WHERE key=?').get(key) as
      | TransitionRow
      | undefined;
    return row ? this.mapTransition(row) : null;
  }

  allTransitions(): TransitionRecord[] {
    // transition_log 的 key 形如 `${releaseId}:${instanceId}:${kind}`，
    // 本库就是某一个实例的本地库，全量即该实例的迁移台账。
    const rows = this.db
      .prepare('SELECT * FROM transition_log ORDER BY applied_at, key')
      .all() as TransitionRow[];
    return rows.map((r) => this.mapTransition(r));
  }

  /** 某 key 的本地生效事件数（强证据：恰好 1 表示本地只生效一次） */
  applyEventCount(key: string): number {
    return (
      this.db.prepare('SELECT COUNT(*) AS c FROM apply_events WHERE transition_key=?').get(key) as {
        c: number;
      }
    ).c;
  }

  pendingAcks(): TransitionRecord[] {
    const rows = this.db
      .prepare('SELECT * FROM transition_log WHERE acked_at IS NULL ORDER BY applied_at, key')
      .all() as TransitionRow[];
    return rows.map((r) => this.mapTransition(r));
  }

  bumpAckAttempt(key: string): void {
    this.db
      .prepare('UPDATE transition_log SET ack_attempts=ack_attempts+1 WHERE key=?')
      .run(key);
  }

  markAcked(key: string): void {
    this.db
      .prepare('UPDATE transition_log SET acked_at=? WHERE key=? AND acked_at IS NULL')
      .run(now(), key);
  }

  /**
   * 应用一条切换/回退命令。
   * 首次应用在一个写事务内原子完成；重复 key（重投或崩溃后重放）直接返回
   * alreadyApplied，不重复切换版本、不重复入队 —— 本地效果恰好一次。
   */
  applyTransition(cmd: TransitionCommand): {
    applied: boolean;
    alreadyApplied: boolean;
    record: TransitionRecord;
  } {
    return this.tx(() => {
      const existing = this.db.prepare('SELECT * FROM transition_log WHERE key=?').get(cmd.key) as
        | TransitionRow
        | undefined;
      if (existing) {
        return { applied: false, alreadyApplied: true, record: this.mapTransition(existing) };
      }

      // 命令携带的目标规则先落本地规则目录（switch 必带；rollback 一般已有）
      if (cmd.rules && cmd.rules.length > 0) {
        validateRules(cmd.rules);
        const has = this.db
          .prepare('SELECT 1 FROM rule_versions WHERE version=?')
          .get(cmd.toVersion);
        if (!has) {
          this.db
            .prepare('INSERT INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,?,?)')
            .run(cmd.toVersion, JSON.stringify(cmd.rules), cmd.note ?? null, now());
        }
      }
      const state = this.ensureState();
      const fromVersion = state.active_rule_version;
      const targetRule = this.db
        .prepare('SELECT version FROM rule_versions WHERE version=?')
        .get(cmd.toVersion);
      if (!targetRule) {
        throw new Error(`本地缺少规则版本 v${cmd.toVersion}，无法应用 ${cmd.kind} 命令 ${cmd.key}`);
      }

      const ts = now();
      this.db
        .prepare('UPDATE dir_state SET active_rule_version=?, updated_at=? WHERE instance_id=?')
        .run(cmd.toVersion, ts, this.instanceId);
      this.db
        .prepare(
          `INSERT INTO transition_log
             (key, release_id, kind, from_version, to_version, rules_json, applied_at, acked_at, ack_attempts)
           VALUES(?,?,?,?,?,?,?,NULL,0)`,
        )
        .run(
          cmd.key,
          cmd.releaseId,
          cmd.kind,
          fromVersion,
          cmd.toVersion,
          cmd.rules ? JSON.stringify(cmd.rules) : null,
          ts,
        );
      this.db
        .prepare('INSERT INTO apply_events(transition_key, at, detail) VALUES(?,?,?)')
        .run(cmd.key, ts, `apply ${cmd.kind} v${fromVersion}->v${cmd.toVersion}`);
      this.commitSnapshot(cmd.kind, `${cmd.key}@v${cmd.toVersion}`);
      this.enqueueWork(cmd.releaseId, cmd.kind);

      const row = this.db.prepare('SELECT * FROM transition_log WHERE key=?').get(cmd.key) as TransitionRow;
      return { applied: true, alreadyApplied: false, record: this.mapTransition(row) };
    });
  }

  private enqueueWork(releaseId: string, kind: TransitionCommand['kind']): void {
    const endpoints = this.db
      .prepare(
        'SELECT endpoint_id FROM endpoints WHERE instance_id=? AND deregistered_at IS NULL ORDER BY seq',
      )
      .all(this.instanceId) as Array<{ endpoint_id: string }>;
    const ins = this.db.prepare(
      "INSERT INTO work_queue(release_id, instance_id, endpoint_id, kind, status, created_at) VALUES(?,?,?,?,'pending',?)",
    );
    const ts = now();
    for (const e of endpoints) ins.run(releaseId, this.instanceId, e.endpoint_id, kind, ts);
  }

  /**
   * 消化某发布某类迁移的本地重归类队列。
   * 硬上限：同一 (release, kind) 最多 work_log 记录 BUDGET 条，
   * 在写事务内按已完成数裁剪，多节拍/多进程并发也不突破。
   */
  drainQueue(
    releaseId: string,
    kind: TransitionCommand['kind'],
    maxClaim = BUDGET,
  ): ReclassifyStats {
    return this.tx(() => {
      const done = this.db
        .prepare(
          'SELECT COUNT(*) AS c FROM work_log WHERE release_id=? AND instance_id=? AND kind=?',
        )
        .get(releaseId, this.instanceId, kind) as { c: number };
      const claim = Math.max(0, Math.min(maxClaim, BUDGET - done.c));
      const remainingRow = this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM work_queue WHERE release_id=? AND instance_id=? AND status='pending' AND kind=?",
        )
        .get(releaseId, this.instanceId, kind) as { c: number };
      if (claim <= 0 || remainingRow.c === 0) {
        return { reclassified: 0, remaining: remainingRow.c };
      }
      const rows = this.db
        .prepare(
          `SELECT id, endpoint_id, kind FROM work_queue
           WHERE release_id=? AND instance_id=? AND status='pending' AND kind=?
           ORDER BY id LIMIT ?`,
        )
        .all(releaseId, this.instanceId, kind, claim) as Array<{
        id: number;
        endpoint_id: string;
        kind: TransitionCommand['kind'];
      }>;
      const state = this.db
        .prepare('SELECT * FROM dir_state WHERE instance_id=?')
        .get(this.instanceId) as DirStateRow;
      const logIns = this.db.prepare(
        'INSERT INTO work_log(release_id, instance_id, kind, endpoint_id, rule_version, at) VALUES(?,?,?,?,?,?)',
      );
      const doneUpd = this.db.prepare("UPDATE work_queue SET status='done' WHERE id=?");
      const ts = now();
      for (const row of rows) {
        logIns.run(releaseId, this.instanceId, row.kind, row.endpoint_id, state.active_rule_version, ts);
        doneUpd.run(row.id);
      }
      const left = this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM work_queue WHERE release_id=? AND instance_id=? AND status='pending' AND kind=?",
        )
        .get(releaseId, this.instanceId, kind) as { c: number };
      return { reclassified: rows.length, remaining: left.c };
    });
  }

  /** 消化本实例所有尚有待处理队列的 (release, kind) 分组（节拍调用） */
  drainAllQueues(maxClaim = BUDGET): DrainGroupResult[] {
    const groups = this.db
      .prepare(
        "SELECT DISTINCT release_id AS releaseId, kind FROM work_queue WHERE status='pending'",
      )
      .all() as Array<{ releaseId: string; kind: TransitionCommand['kind'] }>;
    const out: DrainGroupResult[] = [];
    for (const g of groups) {
      const stats = this.drainQueue(g.releaseId, g.kind, maxClaim);
      out.push({ releaseId: g.releaseId, kind: g.kind, ...stats });
    }
    return out;
  }

  workLogged(releaseId: string, kind: TransitionCommand['kind']): number {
    return (
      this.db
        .prepare(
          'SELECT COUNT(*) AS c FROM work_log WHERE release_id=? AND instance_id=? AND kind=?',
        )
        .get(releaseId, this.instanceId, kind) as { c: number }
    ).c;
  }
}

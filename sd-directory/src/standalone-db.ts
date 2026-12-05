import { DatabaseSync } from 'node:sqlite';
import { classify, validateRules } from './rules.js';
import { BUDGET } from './db.js';
import type {
  CommandReceipt,
  Endpoint,
  GroupQueryResult,
  Labels,
  ReclassifyStats,
  RuleVersion,
  StandaloneCommand,
  StandaloneInstanceProgress,
  StandaloneReleaseState,
  StandaloneReleaseStatus,
} from './types.js';

const now = (): string => new Date().toISOString();

interface RuleRow {
  version: number;
  rules_json: string;
  note: string | null;
  created_at: string;
  [key: string]: unknown;
}

function ruleFromRow(row: RuleRow): RuleVersion {
  return {
    version: row.version,
    rules: JSON.parse(row.rules_json) as RuleVersion['rules'],
    createdAt: row.created_at,
    note: row.note ?? undefined,
  };
}

/* ======================================================================
 * 实例本地库：独立部署模式下每个目录实例各自持有的 SQLite 文件。
 * 端点登记/标签/注销、规则副本、命令收件箱、重归类队列全部在本地，
 * 发布端失联时实例照常对外服务（本地生效规则 + 本地快照）。
 * ==================================================================== */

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
interface LocalStateRow {
  id: number;
  active_rule_version: number;
  last_snapshot: number;
  updated_at: string;
  [key: string]: unknown;
}
interface InboxRow {
  command_id: string;
  release_id: string;
  kind: string;
  target_version: number;
  applied_version: number;
  receipt_snapshot: number;
  applied_at: string;
  [key: string]: unknown;
}

export class InstanceLocalDB {
  readonly db: DatabaseSync;
  readonly instanceId: string;

  constructor(dbPath: string, instanceId: string, readonly = false) {
    this.db = new DatabaseSync(dbPath, { readOnly: readonly });
    this.instanceId = instanceId;
    if (!readonly) {
      this.db.exec('PRAGMA journal_mode=WAL');
      this.db.exec('PRAGMA synchronous=NORMAL');
      this.initSchema();
      // 元信息记录实例身份，防止把别的实例的数据文件挂错进程
      const meta = this.db.prepare("SELECT v FROM meta WHERE k='instance_id'").get() as
        | { v: string }
        | undefined;
      if (meta && meta.v !== instanceId) {
        throw new Error(`数据文件属于实例 ${meta.v}，不能用身份 ${instanceId} 打开`);
      }
      this.db
        .prepare('INSERT OR IGNORE INTO meta(k, v) VALUES(?, ?)')
        .run('instance_id', instanceId);
    } else {
      this.instanceId = instanceId;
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
  endpoint_id TEXT PRIMARY KEY,
  address TEXT NOT NULL,
  labels_json TEXT NOT NULL,
  seq INTEGER NOT NULL,
  registered_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  deregistered_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_endpoints_seq ON endpoints(seq);
CREATE TABLE IF NOT EXISTS snapshot_log(
  snapshot INTEGER PRIMARY KEY AUTOINCREMENT,
  reason TEXT NOT NULL,
  ref TEXT,
  at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dir_state(
  id INTEGER PRIMARY KEY CHECK(id=1),
  active_rule_version INTEGER NOT NULL DEFAULT 0,
  last_snapshot INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS inbox(
  command_id TEXT PRIMARY KEY,
  release_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  target_version INTEGER NOT NULL,
  applied_version INTEGER NOT NULL,
  receipt_snapshot INTEGER NOT NULL,
  applied_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS work_queue(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  release_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wq_claim ON work_queue(release_id, status, id);
CREATE TABLE IF NOT EXISTS work_log(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  release_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  rule_version INTEGER NOT NULL,
  at TEXT NOT NULL
);
    `);
  }

  // ---------- 本地目录状态 ----------

  private ensureState(): LocalStateRow {
    let row = this.db.prepare('SELECT * FROM dir_state WHERE id=1').get() as
      | LocalStateRow
      | undefined;
    if (!row) {
      this.db
        .prepare('INSERT INTO dir_state(id, active_rule_version, last_snapshot, updated_at) VALUES(1,0,0,?)')
        .run(now());
      row = this.db.prepare('SELECT * FROM dir_state WHERE id=1').get() as LocalStateRow;
    }
    return row;
  }

  private commitSnapshot(reason: string, ref?: string): number {
    const info = this.db
      .prepare('INSERT INTO snapshot_log(reason, ref, at) VALUES(?,?,?)')
      .run(reason, ref ?? null, now());
    const snapshot = Number(info.lastInsertRowid);
    this.db
      .prepare('UPDATE dir_state SET last_snapshot=?, updated_at=? WHERE id=1')
      .run(snapshot, now());
    return snapshot;
  }

  instanceState(_instanceId?: string): {
    instanceId: string;
    activeRuleVersion: number;
    lastSnapshot: number;
    activeEndpoints: number;
  } {
    const row = this.db.prepare('SELECT * FROM dir_state WHERE id=1').get() as
      | LocalStateRow
      | undefined;
    const count = this.db
      .prepare('SELECT COUNT(*) AS c FROM endpoints WHERE deregistered_at IS NULL')
      .get() as { c: number };
    return {
      instanceId: this.instanceId,
      activeRuleVersion: row?.active_rule_version ?? 0,
      lastSnapshot: row?.last_snapshot ?? 0,
      activeEndpoints: count.c,
    };
  }

  // ---------- 端点登记 / 标签 / 注销（本地独立提交，确认即持久化） ----------

  register(_instanceId: string, input: { id: string; address: string; labels: Labels }): Endpoint {
    return this.tx(() => {
      this.ensureState();
      const existing = this.db
        .prepare('SELECT * FROM endpoints WHERE endpoint_id=?')
        .get(input.id) as EndpointRow | undefined;
      if (existing && existing.deregistered_at === null) {
        throw new Error(`端点 ${input.id} 已在实例 ${this.instanceId} 登记`);
      }
      const maxSeq = this.db.prepare('SELECT MAX(seq) AS m FROM endpoints').get() as {
        m: number | null;
      };
      const seq = (maxSeq.m ?? 0) + 1;
      const ts = now();
      this.db
        .prepare(
          `INSERT INTO endpoints(endpoint_id, address, labels_json, seq, registered_at, updated_at, deregistered_at)
           VALUES(?,?,?,?,?,?,NULL)
           ON CONFLICT(endpoint_id) DO UPDATE SET
             address=excluded.address, labels_json=excluded.labels_json, seq=excluded.seq,
             registered_at=excluded.registered_at, updated_at=excluded.updated_at,
             deregistered_at=NULL`,
        )
        .run(input.id, input.address, JSON.stringify(input.labels ?? {}), seq, ts, ts);
      this.commitSnapshot('register', input.id);
      return this.getEndpoint(input.id)!;
    });
  }

  updateLabels(_instanceId: string, endpointId: string, labels: Labels): Endpoint {
    return this.tx(() => {
      this.ensureState();
      const row = this.db
        .prepare('SELECT * FROM endpoints WHERE endpoint_id=?')
        .get(endpointId) as EndpointRow | undefined;
      if (!row || row.deregistered_at !== null) {
        throw new Error(`活动端点 ${endpointId} 不存在，无法更新标签`);
      }
      this.db
        .prepare('UPDATE endpoints SET labels_json=?, updated_at=? WHERE endpoint_id=?')
        .run(JSON.stringify(labels), now(), endpointId);
      this.commitSnapshot('update-labels', endpointId);
      return this.getEndpoint(endpointId)!;
    });
  }

  deregister(_instanceId: string, endpointId: string): void {
    this.tx(() => {
      this.ensureState();
      const row = this.db
        .prepare('SELECT * FROM endpoints WHERE endpoint_id=?')
        .get(endpointId) as EndpointRow | undefined;
      if (!row || row.deregistered_at !== null) {
        throw new Error(`活动端点 ${endpointId} 不存在，无法注销`);
      }
      const ts = now();
      this.db
        .prepare('UPDATE endpoints SET deregistered_at=?, updated_at=? WHERE endpoint_id=?')
        .run(ts, ts, endpointId);
      this.commitSnapshot('deregister', endpointId);
    });
  }

  getEndpoint(endpointId: string): Endpoint | null {
    const row = this.db
      .prepare('SELECT * FROM endpoints WHERE endpoint_id=?')
      .get(endpointId) as EndpointRow | undefined;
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

  listEndpoints(_instanceId?: string): Endpoint[] {
    const rows = this.db
      .prepare('SELECT * FROM endpoints ORDER BY seq')
      .all() as EndpointRow[];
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

  /**
   * 单组查询：整个查询在一个只读事务里完成，成员与本地生效规则版本
   * 来自同一份已提交目录快照。按 seq 顺序检查，最多检查 返回条数 + 32 条。
   */
  queryGroup(_instanceId: string, group: string, limit: number): GroupQueryResult {
    if (limit <= 0) throw new Error('limit 必须为正整数');
    this.db.exec('BEGIN');
    try {
      const state = this.db.prepare('SELECT * FROM dir_state WHERE id=1').get() as
        | LocalStateRow
        | undefined;
      if (!state || state.active_rule_version === 0) {
        throw new Error(`实例 ${this.instanceId} 尚未从发布端同步到任何规则版本`);
      }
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
         WHERE deregistered_at IS NULL AND seq > ?
         ORDER BY seq ASC LIMIT ?`,
      );
      while (members.length < limit && inspected - members.length < BUDGET) {
        const rows = pageStmt.all(cursor, pageSize) as Array<{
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

  // ---------- 规则同步与命令应用（发布端 → 实例） ----------

  getRuleVersion(version: number): RuleVersion | null {
    const row = this.db.prepare('SELECT * FROM rule_versions WHERE version=?').get(version) as
      | RuleRow
      | undefined;
    return row ? ruleFromRow(row) : null;
  }

  private putRuleVersion(version: number, rules: RuleVersion['rules'], note?: string): void {
    validateRules(rules);
    this.db
      .prepare(
        'INSERT OR IGNORE INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,?,?)',
      )
      .run(version, JSON.stringify(rules), note ?? null, now());
  }

  /**
   * 发布端推送最新规则版本。只落库不切换；实例还没有任何生效版本时
   * （首次引导）直接激活该版本。幂等：重复推送同一版本结果一致。
   */
  syncRules(version: number, rules: RuleVersion['rules'], note?: string): {
    activeRuleVersion: number;
    snapshot: number;
  } {
    return this.tx(() => {
      this.putRuleVersion(version, rules, note);
      const state = this.ensureState();
      if (state.active_rule_version === 0) {
        this.db
          .prepare('UPDATE dir_state SET active_rule_version=?, updated_at=? WHERE id=1')
          .run(version, now());
        this.commitSnapshot('sync-rules', `v${version}`);
      }
      const after = this.ensureState();
      return { activeRuleVersion: after.active_rule_version, snapshot: after.last_snapshot };
    });
  }

  private inboxGet(commandId: string): InboxRow | undefined {
    return this.db.prepare('SELECT * FROM inbox WHERE command_id=?').get(commandId) as
      | InboxRow
      | undefined;
  }

  private receiptFromInbox(row: InboxRow): CommandReceipt {
    return {
      ok: true,
      releaseId: row.release_id,
      kind: row.kind as CommandReceipt['kind'],
      instanceId: this.instanceId,
      effectiveVersion: row.applied_version,
      snapshot: row.receipt_snapshot,
      applied: false,
    };
  }

  /**
   * 应用发布端命令（切换 / 回退）。整个应用在一个写事务里完成：
   * 规则落库、版本切换、重归类入队、快照提交、收件箱登记同时生效。
   *
   * 幂等与防护：
   * - 同一 (releaseId, kind) 重复送达 → 返回首次持久化的同一回执（重复确认结果一致）；
   * - 该发布已完成回退后迟到的切换命令 → 拒绝，不覆盖回退结果。
   */
  applyCommand(cmd: StandaloneCommand): CommandReceipt {
    return this.tx(() => {
      // 回退防护优先于去重：该发布一旦完成回退，迟到的切换命令（包括
      // 回执丢失后的重试）一律拒绝并回当前真实生效版本，不覆盖回退结果
      if (cmd.kind === 'switch') {
        const reverted = this.inboxGet(`${cmd.releaseId}:rollback`);
        if (reverted) {
          const state = this.ensureState();
          return {
            ok: true,
            releaseId: cmd.releaseId,
            kind: 'switch',
            instanceId: this.instanceId,
            effectiveVersion: state.active_rule_version,
            snapshot: state.last_snapshot,
            applied: false,
            rejected: 'release-already-reverted',
          };
        }
      }
      const commandId = `${cmd.releaseId}:${cmd.kind}`;
      const existing = this.inboxGet(commandId);
      if (existing) return this.receiptFromInbox(existing);

      this.putRuleVersion(cmd.targetVersion, cmd.rules, cmd.note);
      this.ensureState();
      if (cmd.kind === 'rollback') {
        // 未处理完的切换工作作废；回退的重新归类单独计数、单独 32 条预算
        this.db
          .prepare(
            "UPDATE work_queue SET status='cancelled' WHERE release_id=? AND kind='switch' AND status='pending'",
          )
          .run(cmd.releaseId);
      }
      this.db
        .prepare('UPDATE dir_state SET active_rule_version=?, updated_at=? WHERE id=1')
        .run(cmd.targetVersion, now());
      this.enqueueWork(cmd.releaseId, cmd.kind);
      const snapshot = this.commitSnapshot(
        cmd.kind,
        `${cmd.releaseId}@v${cmd.targetVersion}`,
      );
      this.db
        .prepare(
          `INSERT INTO inbox(command_id, release_id, kind, target_version, applied_version, receipt_snapshot, applied_at)
           VALUES(?,?,?,?,?,?,?)`,
        )
        .run(commandId, cmd.releaseId, cmd.kind, cmd.targetVersion, cmd.targetVersion, snapshot, now());
      return {
        ok: true,
        releaseId: cmd.releaseId,
        kind: cmd.kind,
        instanceId: this.instanceId,
        effectiveVersion: cmd.targetVersion,
        snapshot,
        applied: true,
      };
    });
  }

  /** 收件箱内容（演示 / 排查用） */
  inboxList(): Array<{
    commandId: string;
    releaseId: string;
    kind: string;
    appliedVersion: number;
    receiptSnapshot: number;
    appliedAt: string;
  }> {
    const rows = this.db.prepare('SELECT * FROM inbox ORDER BY applied_at, command_id').all() as
      | InboxRow[]
      | undefined;
    return (rows ?? []).map((r) => ({
      commandId: r.command_id,
      releaseId: r.release_id,
      kind: r.kind,
      appliedVersion: r.applied_version,
      receiptSnapshot: r.receipt_snapshot,
      appliedAt: r.applied_at,
    }));
  }

  // ---------- 重新归类队列（切换/回退各自 32 条预算，重启后接着消化） ----------

  private enqueueWork(releaseId: string, kind: 'switch' | 'rollback'): void {
    const endpoints = this.db
      .prepare('SELECT endpoint_id FROM endpoints WHERE deregistered_at IS NULL ORDER BY seq')
      .all() as Array<{ endpoint_id: string }>;
    const ins = this.db.prepare(
      "INSERT INTO work_queue(release_id, endpoint_id, kind, status, created_at) VALUES(?,?,?,'pending',?)",
    );
    const ts = now();
    for (const e of endpoints) ins.run(releaseId, e.endpoint_id, kind, ts);
  }

  /**
   * 消化某发布的重新归类队列。硬性上限：同一发布同一工作种类最多记录 32 条
   * （在同一写事务内按 work_log 计数裁剪，并发 drain 也不会突破）。
   */
  drainQueue(releaseId: string, kind: 'switch' | 'rollback', maxClaim = BUDGET): ReclassifyStats {
    return this.tx(() => {
      const done = this.db
        .prepare('SELECT COUNT(*) AS c FROM work_log WHERE release_id=? AND kind=?')
        .get(releaseId, kind) as { c: number };
      const claim = Math.min(maxClaim, BUDGET - done.c);
      const remainingRow = this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM work_queue WHERE release_id=? AND status='pending' AND kind=?",
        )
        .get(releaseId, kind) as { c: number };
      if (claim <= 0 || remainingRow.c === 0) {
        return { reclassified: 0, remaining: remainingRow.c };
      }
      const rows = this.db
        .prepare(
          `SELECT id, endpoint_id, kind FROM work_queue
           WHERE release_id=? AND status='pending' AND kind=?
           ORDER BY id LIMIT ?`,
        )
        .all(releaseId, kind, claim) as Array<{ id: number; endpoint_id: string; kind: string }>;
      const state = this.ensureState();
      const logIns = this.db.prepare(
        'INSERT INTO work_log(release_id, kind, endpoint_id, rule_version, at) VALUES(?,?,?,?,?)',
      );
      const doneUpd = this.db.prepare("UPDATE work_queue SET status='done' WHERE id=?");
      const ts = now();
      for (const row of rows) {
        logIns.run(releaseId, row.kind, row.endpoint_id, state.active_rule_version, ts);
        doneUpd.run(row.id);
      }
      const left = this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM work_queue WHERE release_id=? AND status='pending' AND kind=?",
        )
        .get(releaseId, kind) as { c: number };
      return { reclassified: rows.length, remaining: left.c };
    });
  }

  workLogged(releaseId: string, kind?: 'switch' | 'rollback'): number {
    if (kind) {
      return (
        this.db
          .prepare('SELECT COUNT(*) AS c FROM work_log WHERE release_id=? AND kind=?')
          .get(releaseId, kind) as { c: number }
      ).c;
    }
    return (
      this.db
        .prepare('SELECT COUNT(*) AS c FROM work_log WHERE release_id=?')
        .get(releaseId) as { c: number }
    ).c;
  }

  /** 实例 worker 节拍：消化本实例所有残留重归类队列（崩溃重启后靠它继续） */
  tick(): string {
    const rows = this.db
      .prepare("SELECT DISTINCT release_id, kind FROM work_queue WHERE status='pending'")
      .all() as Array<{ release_id: string; kind: 'switch' | 'rollback' }>;
    let worked = 0;
    for (const row of rows) {
      worked += this.drainQueue(row.release_id, row.kind).reclassified;
    }
    return worked > 0 ? `drained:${worked}` : 'idle';
  }
}

/* ======================================================================
 * 发布端库：独立部署模式下发布端各自持有的 SQLite 文件。
 * 保存规则版本、实例名册、发布状态机与每实例确认进度；
 * 发布端进程随时被杀，重开后从库里的状态接着推进。
 * ==================================================================== */

interface InstanceRegRow {
  instance_id: string;
  url: string;
  synced_version: number;
  effective_version: number;
  created_at: string;
  updated_at: string;
  [key: string]: unknown;
}
interface SReleaseRow {
  release_id: string;
  state: StandaloneReleaseState;
  paused: number;
  target_version: number;
  current_batch: number;
  note: string | null;
  created_at: string;
  updated_at: string;
  [key: string]: unknown;
}
interface SBatchRow {
  release_id: string;
  batch_index: number;
  state: string;
  activated_at: string | null;
  done_at: string | null;
  [key: string]: unknown;
}
interface SReleaseInstanceRow {
  release_id: string;
  instance_id: string;
  batch_index: number;
  base_version: number;
  switch_state: string;
  switch_attempts: number;
  switch_snapshot: number | null;
  rollback_state: string;
  rollback_attempts: number;
  rollback_snapshot: number | null;
  updated_at: string;
  [key: string]: unknown;
}

export class PublisherDB {
  readonly db: DatabaseSync;

  constructor(dbPath: string, readonly = false) {
    this.db = new DatabaseSync(dbPath, { readOnly: readonly });
    if (!readonly) {
      this.db.exec('PRAGMA journal_mode=WAL');
      this.db.exec('PRAGMA synchronous=NORMAL');
      this.initSchema();
    }
    this.db.exec('PRAGMA busy_timeout=5000');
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
CREATE TABLE IF NOT EXISTS rule_versions(
  version INTEGER PRIMARY KEY,
  rules_json TEXT NOT NULL,
  note TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS instances(
  instance_id TEXT PRIMARY KEY,
  url TEXT NOT NULL,
  synced_version INTEGER NOT NULL DEFAULT 0,
  effective_version INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS releases(
  release_id TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  paused INTEGER NOT NULL DEFAULT 0,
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
  switch_state TEXT NOT NULL DEFAULT 'pending',
  switch_attempts INTEGER NOT NULL DEFAULT 0,
  switch_snapshot INTEGER,
  rollback_state TEXT NOT NULL DEFAULT 'none',
  rollback_attempts INTEGER NOT NULL DEFAULT 0,
  rollback_snapshot INTEGER,
  updated_at TEXT NOT NULL,
  PRIMARY KEY(release_id, instance_id)
);
    `);
  }

  // ---------- 规则版本 ----------

  addRuleVersion(rules: RuleVersion['rules'], note?: string): RuleVersion {
    validateRules(rules);
    return this.tx(() => {
      const max = this.db.prepare('SELECT MAX(version) AS m FROM rule_versions').get() as {
        m: number | null;
      };
      const version = (max.m ?? 0) + 1;
      this.db
        .prepare('INSERT INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,?,?)')
        .run(version, JSON.stringify(rules), note ?? null, now());
      return this.getRuleVersion(version)!;
    });
  }

  getRuleVersion(version: number): RuleVersion | null {
    const row = this.db.prepare('SELECT * FROM rule_versions WHERE version=?').get(version) as
      | RuleRow
      | undefined;
    return row ? ruleFromRow(row) : null;
  }

  latestRuleVersion(): number {
    const row = this.db.prepare('SELECT MAX(version) AS m FROM rule_versions').get() as {
      m: number | null;
    };
    if (row.m == null) throw new Error('尚无规则版本，请先 add-rules');
    return row.m;
  }

  // ---------- 实例名册 ----------

  upsertInstance(instanceId: string, url: string): void {
    this.tx(() => {
      const ts = now();
      this.db
        .prepare(
          `INSERT INTO instances(instance_id, url, synced_version, effective_version, created_at, updated_at)
           VALUES(?,?,0,0,?,?)
           ON CONFLICT(instance_id) DO UPDATE SET url=excluded.url, updated_at=excluded.updated_at`,
        )
        .run(instanceId, url, ts, ts);
    });
  }

  listInstances(): Array<{
    instanceId: string;
    url: string;
    syncedVersion: number;
    effectiveVersion: number;
  }> {
    const rows = this.db.prepare('SELECT * FROM instances ORDER BY instance_id').all() as
      | InstanceRegRow[]
      | undefined;
    return (rows ?? []).map((r) => ({
      instanceId: r.instance_id,
      url: r.url,
      syncedVersion: r.synced_version,
      effectiveVersion: r.effective_version,
    }));
  }

  getInstance(instanceId: string): { instanceId: string; url: string } | null {
    const row = this.db.prepare('SELECT * FROM instances WHERE instance_id=?').get(instanceId) as
      | InstanceRegRow
      | undefined;
    return row ? { instanceId: row.instance_id, url: row.url } : null;
  }

  /** 记录规则同步回执：实例确认收到的版本与当前生效版本 */
  recordSyncReceipt(instanceId: string, syncedVersion: number, effectiveVersion: number): void {
    this.tx(() => {
      this.db
        .prepare('UPDATE instances SET synced_version=?, effective_version=?, updated_at=? WHERE instance_id=?')
        .run(syncedVersion, effectiveVersion, now(), instanceId);
    });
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
      const busy = this.db
        .prepare("SELECT 1 FROM releases WHERE state IN ('running','reverting') LIMIT 1")
        .get();
      if (busy) throw new Error('已有进行中/回退中的发布，请先收尾');

      const maxV = this.db.prepare('SELECT MAX(version) AS m FROM rule_versions').get() as {
        m: number | null;
      };
      const targetVersion = (maxV.m ?? 0) + 1;
      this.db
        .prepare('INSERT INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,?,?)')
        .run(targetVersion, JSON.stringify(input.rules), input.note ?? null, now());

      const releaseId = `rel-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
      const ts = now();
      this.db
        .prepare(
          `INSERT INTO releases(release_id, state, paused, target_version, current_batch, note, created_at, updated_at)
           VALUES(?, 'running', 0, ?, -1, ?, ?, ?)`,
        )
        .run(releaseId, targetVersion, input.note ?? null, ts, ts);
      input.batches.forEach((batch, index) => {
        this.db
          .prepare('INSERT INTO release_batches(release_id, batch_index, state) VALUES(?,?,?)')
          .run(releaseId, index, 'pending');
        for (const instanceId of batch) {
          const reg = this.db
            .prepare('SELECT * FROM instances WHERE instance_id=?')
            .get(instanceId) as InstanceRegRow | undefined;
          if (!reg) throw new Error(`实例 ${instanceId} 未在名册中（先 add-instance）`);
          if (reg.effective_version === 0) {
            throw new Error(`实例 ${instanceId} 尚未同步过规则（先 sync-rules）`);
          }
          this.db
            .prepare(
              `INSERT INTO release_instances(release_id, instance_id, batch_index, base_version,
                 switch_state, switch_attempts, rollback_state, rollback_attempts, updated_at)
               VALUES(?,?,?,?,'pending',0,'none',0,?)`,
            )
            .run(releaseId, instanceId, index, reg.effective_version, ts);
        }
      });
      return { releaseId, targetVersion };
    });
  }

  latestRelease(): SReleaseRow | null {
    return (
      (this.db
        .prepare('SELECT * FROM releases ORDER BY created_at DESC LIMIT 1')
        .get() as SReleaseRow | undefined) ?? null
    );
  }

  private requireLatestRelease(): SReleaseRow {
    const r = this.latestRelease();
    if (!r) throw new Error('没有任何发布记录');
    return r;
  }

  pauseRelease(): StandaloneReleaseStatus {
    return this.tx(() => {
      const r = this.requireLatestRelease();
      if (r.state !== 'running') throw new Error('发布不在进行中，无法暂停');
      this.db
        .prepare('UPDATE releases SET paused=1, updated_at=? WHERE release_id=?')
        .run(now(), r.release_id);
      return this.releaseStatus(r.release_id)!;
    });
  }

  resumeRelease(): StandaloneReleaseStatus {
    return this.tx(() => {
      const r = this.requireLatestRelease();
      if (r.state !== 'running' || r.paused !== 1) throw new Error('发布未处于暂停态');
      this.db
        .prepare('UPDATE releases SET paused=0, updated_at=? WHERE release_id=?')
        .run(now(), r.release_id);
      return this.releaseStatus(r.release_id)!;
    });
  }

  releaseStatus(releaseId?: string): StandaloneReleaseStatus | null {
    const id = releaseId ?? this.latestRelease()?.release_id;
    if (!id) return null;
    const r = this.db.prepare('SELECT * FROM releases WHERE release_id=?').get(id) as
      | SReleaseRow
      | undefined;
    if (!r) return null;
    const batches = this.db
      .prepare('SELECT * FROM release_batches WHERE release_id=? ORDER BY batch_index')
      .all(id) as SBatchRow[];
    const instRows = this.db
      .prepare(
        'SELECT * FROM release_instances WHERE release_id=? ORDER BY batch_index, instance_id',
      )
      .all(id) as SReleaseInstanceRow[];
    return {
      id: r.release_id,
      state: r.state,
      paused: r.paused === 1,
      targetVersion: r.target_version,
      currentBatch: r.current_batch,
      createdAt: r.created_at,
      updatedAt: r.updated_at,
      batches: batches.map((b) => ({
        index: b.batch_index,
        state: b.state as 'pending' | 'active' | 'done',
        activatedAt: b.activated_at,
        doneAt: b.done_at,
        instances: instRows
          .filter((ri) => ri.batch_index === b.batch_index)
          .map(
            (ri): StandaloneInstanceProgress => ({
              instanceId: ri.instance_id,
              batchIndex: ri.batch_index,
              baseVersion: ri.base_version,
              switchState: ri.switch_state as 'pending' | 'confirmed',
              switchAttempts: ri.switch_attempts,
              switchSnapshot: ri.switch_snapshot,
              rollbackState: ri.rollback_state as 'none' | 'pending' | 'confirmed',
              rollbackAttempts: ri.rollback_attempts,
              rollbackSnapshot: ri.rollback_snapshot,
            }),
          ),
      })),
    };
  }

  batchTimestamps(releaseId: string): Array<{
    batchIndex: number;
    state: string;
    activatedAt: string | null;
    doneAt: string | null;
  }> {
    const rows = this.db
      .prepare('SELECT * FROM release_batches WHERE release_id=? ORDER BY batch_index')
      .all(releaseId) as SBatchRow[];
    return rows.map((r) => ({
      batchIndex: r.batch_index,
      state: r.state,
      activatedAt: r.activated_at,
      doneAt: r.done_at,
    }));
  }

  // ---------- 回合推进所需的原子操作（供 standalone-publisher 调用） ----------

  /** 确保第一批已激活（current_batch=0）。返回当前发布行。 */
  ensureFirstBatch(releaseId: string): SReleaseRow {
    return this.tx(() => {
      const cur = this.db
        .prepare('SELECT * FROM releases WHERE release_id=?')
        .get(releaseId) as SReleaseRow;
      if (cur.current_batch === -1 && cur.state === 'running') {
        const ts = now();
        this.db
          .prepare('UPDATE releases SET current_batch=0, updated_at=? WHERE release_id=?')
          .run(ts, releaseId);
        this.db
          .prepare(
            "UPDATE release_batches SET state='active', activated_at=COALESCE(activated_at, ?) WHERE release_id=? AND batch_index=0",
          )
          .run(ts, releaseId);
      }
      return this.db
        .prepare('SELECT * FROM releases WHERE release_id=?')
        .get(releaseId) as SReleaseRow;
    });
  }

  /**
   * 当前批待确认的切换命令。
   * @param onlyAttempted 暂停态收尾：只重试已发出过但未收到回执的命令，不首发新命令
   */
  pendingSwitchSends(releaseId: string, batchIndex: number, onlyAttempted: boolean): SReleaseInstanceRow[] {
    const rows = this.db
      .prepare(
        `SELECT * FROM release_instances
         WHERE release_id=? AND batch_index=? AND switch_state='pending'
           AND (?=0 OR switch_attempts>0)
         ORDER BY instance_id`,
      )
      .all(releaseId, batchIndex, onlyAttempted ? 1 : 0) as SReleaseInstanceRow[];
    return rows;
  }

  /** 切换命令发出前登记一次尝试（即使进程随后被杀，回退时也会把该实例列入必须确认名单） */
  markSwitchAttempt(releaseId: string, instanceId: string): void {
    this.tx(() => {
      this.db
        .prepare(
          'UPDATE release_instances SET switch_attempts=switch_attempts+1, updated_at=? WHERE release_id=? AND instance_id=?',
        )
        .run(now(), releaseId, instanceId);
    });
  }

  /** 记录切换回执。已确认过的重复回执不再改写（重复确认结果一致）。 */
  recordSwitchReceipt(releaseId: string, instanceId: string, receipt: CommandReceipt): void {
    this.tx(() => {
      this.db
        .prepare(
          `UPDATE release_instances SET switch_state='confirmed', switch_snapshot=?, updated_at=?
           WHERE release_id=? AND instance_id=? AND switch_state='pending'`,
        )
        .run(receipt.snapshot, now(), releaseId, instanceId);
      this.db
        .prepare('UPDATE instances SET effective_version=?, updated_at=? WHERE instance_id=?')
        .run(receipt.effectiveVersion, now(), instanceId);
    });
  }

  /** 当前批全部确认后收尾（标记 done）。返回是否本次新收尾。 */
  finishBatchIfConfirmed(releaseId: string): boolean {
    return this.tx(() => {
      const r = this.db.prepare('SELECT * FROM releases WHERE release_id=?').get(releaseId) as
        | SReleaseRow
        | undefined;
      if (!r || r.current_batch < 0) return false;
      const batch = this.db
        .prepare('SELECT * FROM release_batches WHERE release_id=? AND batch_index=?')
        .get(releaseId, r.current_batch) as SBatchRow;
      if (batch.state === 'done') return false;
      const pending = this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM release_instances WHERE release_id=? AND batch_index=? AND switch_state!='confirmed'",
        )
        .get(releaseId, r.current_batch) as { c: number };
      if (pending.c > 0) return false;
      this.db
        .prepare("UPDATE release_batches SET state='done', done_at=? WHERE release_id=? AND batch_index=?")
        .run(now(), releaseId, r.current_batch);
      return true;
    });
  }

  /**
   * 当前批已收尾后推进：激活下一批，或全部完成。
   * 只在未暂停的运行态调用 —— 下一批的激活一定晚于上一批全部实例确认。
   */
  advanceOrComplete(releaseId: string): 'advanced' | 'complete' | 'none' {
    return this.tx(() => {
      const r = this.db.prepare('SELECT * FROM releases WHERE release_id=?').get(releaseId) as
        | SReleaseRow
        | undefined;
      if (!r || r.state !== 'running' || r.paused === 1 || r.current_batch < 0) return 'none';
      const batch = this.db
        .prepare('SELECT * FROM release_batches WHERE release_id=? AND batch_index=?')
        .get(releaseId, r.current_batch) as SBatchRow;
      if (batch.state !== 'done') return 'none';
      const ts = now();
      const batchCount = this.db
        .prepare('SELECT COUNT(*) AS c FROM release_batches WHERE release_id=?')
        .get(releaseId) as { c: number };
      const nextBatch = r.current_batch + 1;
      if (nextBatch >= batchCount.c) {
        this.db
          .prepare("UPDATE releases SET state='complete', updated_at=? WHERE release_id=?")
          .run(ts, releaseId);
        return 'complete';
      }
      this.db
        .prepare('UPDATE releases SET current_batch=?, updated_at=? WHERE release_id=?')
        .run(nextBatch, ts, releaseId);
      this.db
        .prepare(
          "UPDATE release_batches SET state='active', activated_at=? WHERE release_id=? AND batch_index=?",
        )
        .run(ts, releaseId, nextBatch);
      return 'advanced';
    });
  }

  // ---------- 回退 ----------

  /**
   * 发起回退：发布进入 reverting。
   * 凡切换命令曾发出过的实例（可能已生效）都必须确认回退；
   * 从未发出过切换命令的实例仍在发布前版本，直接视为已确认。
   */
  beginRollback(): StandaloneReleaseStatus {
    return this.tx(() => {
      const r = this.requireLatestRelease();
      if (r.state === 'reverted') throw new Error('该发布已经回退');
      if (r.state === 'reverting') throw new Error('该发布正在回退中');
      const ts = now();
      this.db
        .prepare("UPDATE releases SET state='reverting', paused=0, updated_at=? WHERE release_id=?")
        .run(ts, r.release_id);
      this.db
        .prepare(
          `UPDATE release_instances SET rollback_state=CASE WHEN switch_attempts>0 THEN 'pending' ELSE 'confirmed' END, updated_at=?
           WHERE release_id=?`,
        )
        .run(ts, r.release_id);
      return this.releaseStatus(r.release_id)!;
    });
  }

  pendingRollbackSends(releaseId: string): SReleaseInstanceRow[] {
    return this.db
      .prepare(
        "SELECT * FROM release_instances WHERE release_id=? AND rollback_state='pending' ORDER BY instance_id",
      )
      .all(releaseId) as SReleaseInstanceRow[];
  }

  markRollbackAttempt(releaseId: string, instanceId: string): void {
    this.tx(() => {
      this.db
        .prepare(
          'UPDATE release_instances SET rollback_attempts=rollback_attempts+1, updated_at=? WHERE release_id=? AND instance_id=?',
        )
        .run(now(), releaseId, instanceId);
    });
  }

  /** 记录回退回执（实例确认其发布前版本已生效）。重复回执不改写已确认记录。 */
  recordRollbackReceipt(releaseId: string, instanceId: string, receipt: CommandReceipt): void {
    this.tx(() => {
      this.db
        .prepare(
          `UPDATE release_instances SET rollback_state='confirmed', rollback_snapshot=?, updated_at=?
           WHERE release_id=? AND instance_id=? AND rollback_state='pending'`,
        )
        .run(receipt.snapshot, now(), releaseId, instanceId);
      this.db
        .prepare('UPDATE instances SET effective_version=?, updated_at=? WHERE instance_id=?')
        .run(receipt.effectiveVersion, now(), instanceId);
    });
  }

  /** 所有已切换实例都确认回退后，发布进入 reverted 终态。 */
  finishRollbackIfConfirmed(releaseId: string): boolean {
    return this.tx(() => {
      const r = this.db.prepare('SELECT * FROM releases WHERE release_id=?').get(releaseId) as
        | SReleaseRow
        | undefined;
      if (!r || r.state !== 'reverting') return false;
      const pending = this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM release_instances WHERE release_id=? AND rollback_state='pending'",
        )
        .get(releaseId) as { c: number };
      if (pending.c > 0) return false;
      const ts = now();
      this.db
        .prepare("UPDATE releases SET state='reverted', updated_at=? WHERE release_id=?")
        .run(ts, releaseId);
      this.db
        .prepare("UPDATE release_batches SET state='done', done_at=COALESCE(done_at, ?) WHERE release_id=?")
        .run(ts, releaseId);
      return true;
    });
  }

  /** 供回合逻辑读取的原始行 */
  getRelease(releaseId: string): SReleaseRow | null {
    return (
      (this.db.prepare('SELECT * FROM releases WHERE release_id=?').get(releaseId) as
        | SReleaseRow
        | undefined) ?? null
    );
  }

  releaseInstanceRows(releaseId: string): SReleaseInstanceRow[] {
    return this.db
      .prepare('SELECT * FROM release_instances WHERE release_id=? ORDER BY instance_id')
      .all(releaseId) as SReleaseInstanceRow[];
  }
}

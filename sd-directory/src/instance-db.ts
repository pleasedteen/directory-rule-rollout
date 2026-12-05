import { DatabaseSync } from 'node:sqlite';
import { classify, validateRules } from './rules.js';
import type {
  ActionAck,
  ActionEnvelope,
  Endpoint,
  GroupQueryResult,
  GroupRule,
  InstanceState,
  Labels,
  ReclassifyStats,
  ReleaseWork,
  RuleVersion,
} from './types.js';

/** 每次查询允许的额外检查条数 / 每次切换或回退额外重新归类上限 */
export const BUDGET = 32;

const now = (): string => new Date().toISOString();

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
interface DirStateRow {
  id: number;
  active_rule_version: number;
  last_snapshot: number;
  updated_at: string;
  [key: string]: unknown;
}
interface AppliedRow {
  action_id: string;
  seq: number;
  kind: string;
  release_id: string;
  version: number;
  base_version: number | null;
  result: string;
  applied_at: string;
  [key: string]: unknown;
}

/**
 * 目录实例自己的 SQLite 持久化层（每个实例一个独立文件）。
 * 目录数据（端点/快照）、已收到的规则版本、已应用动作、重新归类队列全部在
 * 本实例自己的文件里：与发布端断联时实例照常处理目录请求，并继续执行已收到的
 * 可执行批次（切换/回退后的重归类收尾）；进程被 kill -9 后重开同一文件即可继续。
 */
export class InstanceDB {
  readonly db: DatabaseSync;
  readonly instanceId: string;

  constructor(instanceId: string, dbPath: string, readonly = false) {
    this.instanceId = instanceId;
    this.db = new DatabaseSync(dbPath, { readOnly: readonly });
    if (!readonly) {
      this.db.exec('PRAGMA journal_mode=WAL');
      this.db.exec('PRAGMA synchronous=NORMAL');
    }
    this.db.exec('PRAGMA busy_timeout=5000');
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
CREATE TABLE IF NOT EXISTS applied_actions(
  action_id TEXT PRIMARY KEY,
  seq INTEGER NOT NULL,
  kind TEXT NOT NULL,
  release_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  base_version INTEGER,
  result TEXT NOT NULL,
  applied_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS release_bases(
  release_id TEXT PRIMARY KEY,
  base_version INTEGER NOT NULL,
  target_version INTEGER NOT NULL,
  switched_at TEXT NOT NULL,
  reverted_at TEXT
);
CREATE TABLE IF NOT EXISTS work_queue(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  release_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wq_claim ON work_queue(release_id, status, kind, id);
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

  private metaGet(k: string, dflt: number): number {
    const row = this.db.prepare('SELECT v FROM meta WHERE k=?').get(k) as
      | { v: string }
      | undefined;
    return row ? Number(row.v) : dflt;
  }

  private metaSet(k: string, v: number): void {
    this.db
      .prepare('INSERT INTO meta(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v=excluded.v')
      .run(k, String(v));
  }

  private metaBump(k: string): void {
    this.metaSet(k, this.metaGet(k, 0) + 1);
  }

  // ---------- 规则版本（由发布端动作送达，实例本地留存） ----------

  private storeRules(version: number, rules: GroupRule[]): void {
    validateRules(rules);
    // 规则版本不可变：同版本重复送达直接忽略
    this.db
      .prepare(
        'INSERT INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,NULL,?) ON CONFLICT(version) DO NOTHING',
      )
      .run(version, JSON.stringify(rules), now());
  }

  getRuleVersion(version: number): RuleVersion | null {
    const row = this.db.prepare('SELECT * FROM rule_versions WHERE version=?').get(version) as
      | RuleRow
      | undefined;
    if (!row) return null;
    return {
      version: row.version,
      rules: JSON.parse(row.rules_json) as GroupRule[],
      createdAt: row.created_at,
      note: row.note ?? undefined,
    };
  }

  private state(): DirStateRow {
    let row = this.db.prepare('SELECT * FROM dir_state WHERE id=1').get() as
      | DirStateRow
      | undefined;
    if (!row) {
      this.db
        .prepare('INSERT INTO dir_state(id, active_rule_version, last_snapshot, updated_at) VALUES(1,0,0,?)')
        .run(now());
      row = this.db.prepare('SELECT * FROM dir_state WHERE id=1').get() as DirStateRow;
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

  instanceState(workerSuspended = false): InstanceState {
    const st = this.state();
    const count = this.db
      .prepare('SELECT COUNT(*) AS c FROM endpoints WHERE deregistered_at IS NULL')
      .get() as { c: number };
    const applied = this.db.prepare('SELECT COUNT(*) AS c FROM applied_actions').get() as {
      c: number;
    };
    const pending = this.db
      .prepare("SELECT COUNT(*) AS c FROM work_queue WHERE status='pending'")
      .get() as { c: number };
    return {
      instanceId: this.instanceId,
      activeRuleVersion: st.active_rule_version,
      lastSnapshot: st.last_snapshot,
      activeEndpoints: count.c,
      workerSuspended,
      appliedActions: applied.c,
      duplicateActions: this.metaGet('dup_actions', 0),
      staleActions: this.metaGet('stale_actions', 0),
      lastSeq: this.metaGet('last_seq', 0),
      pendingWork: pending.c,
    };
  }

  listEndpoints(): Endpoint[] {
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

  // ---------- 端点登记 / 标签 / 注销（各自独立提交，确认即持久化在本实例文件里） ----------

  register(input: { id: string; address: string; labels: Labels }): Endpoint {
    return this.tx(() => {
      this.state();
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

  updateLabels(endpointId: string, labels: Labels): Endpoint {
    return this.tx(() => {
      this.state();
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

  deregister(endpointId: string): void {
    this.tx(() => {
      this.state();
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

  /**
   * 单组查询：整个查询在一个只读事务里完成，成员与规则版本来自同一份
   * 已提交目录快照。按 seq 顺序检查，最多检查 返回条数 + 32 条登记。
   */
  queryGroup(group: string, limit: number): GroupQueryResult {
    if (limit <= 0) throw new Error('limit 必须为正整数');
    this.db.exec('BEGIN');
    try {
      const state = this.state();
      if (state.active_rule_version === 0) {
        throw new Error(`实例 ${this.instanceId} 尚未收到任何规则版本`);
      }
      const ruleRow = this.db
        .prepare('SELECT * FROM rule_versions WHERE version=?')
        .get(state.active_rule_version) as RuleRow | undefined;
      if (!ruleRow) {
        throw new Error(`实例 ${this.instanceId} 缺少规则版本 v${state.active_rule_version}`);
      }
      const rules = JSON.parse(ruleRow.rules_json) as GroupRule[];

      const members: GroupQueryResult['members'] = [];
      let inspected = 0;
      let cursor = 0;
      const pageSize = 64;
      const pageStmt = this.db.prepare(
        `SELECT endpoint_id, address, labels_json, seq FROM endpoints
         WHERE deregistered_at IS NULL AND seq > ?
         ORDER BY seq ASC LIMIT ?`,
      );
      // 停止条件：收满 limit 条，或已检查 32 条非本组登记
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

  // ---------- 发布端动作：幂等应用 + 序号防迟到 ----------

  /**
   * 应用发布端动作。整个应用在一个写事务里完成，确认（返回值）即代表已提交：
   * - 同一 actionId 重发只生效一次（applied_actions 去重），重复投递只重新确认；
   * - seq 不高于已应用序号的迟到动作直接拒绝，不覆盖后续结果；
   * - switch 记录本实例发布前版本；rollback 恢复该版本，端点数据不动。
   */
  applyAction(env: ActionEnvelope): ActionAck {
    return this.tx(() => {
      const base = {
        ok: true,
        actionId: env.actionId,
        instanceId: this.instanceId,
        kind: env.kind,
      };
      const st = this.state();
      const lastSeq = this.metaGet('last_seq', 0);
      const current = (): Omit<ActionAck, 'result'> => ({
        ...base,
        activeRuleVersion: this.state().active_rule_version,
        lastSeq: this.metaGet('last_seq', 0),
        baseVersion: this.baseOf(env.releaseId),
        snapshot: this.state().last_snapshot,
      });

      // 1) 同一动作重发：不重复生效，直接按当前已提交状态重新确认
      const dup = this.db
        .prepare('SELECT * FROM applied_actions WHERE action_id=?')
        .get(env.actionId) as AppliedRow | undefined;
      if (dup) {
        this.metaBump('dup_actions');
        return { ...current(), result: 'duplicate' };
      }
      // 2) 迟到动作：序号不高于已应用值，说明后续动作已生效，拒绝覆盖
      if (env.seq <= lastSeq) {
        this.metaBump('stale_actions');
        return { ...current(), result: 'stale' };
      }
      // 3) 正常应用
      switch (env.kind) {
        case 'sync-rules': {
          this.storeRules(env.version, env.rules);
          // 实例还没有任何生效版本时才激活；已有版本时仅留存，不擅自切换
          if (st.active_rule_version === 0) {
            this.db
              .prepare('UPDATE dir_state SET active_rule_version=?, updated_at=? WHERE id=1')
              .run(env.version, now());
          }
          this.recordApplied(env, null);
          this.commitSnapshot('sync-rules', `v${env.version}`);
          break;
        }
        case 'switch': {
          this.storeRules(env.version, env.rules);
          const baseVersion = st.active_rule_version;
          // 旧发布的残留重归类作废，不与本次预算混算
          this.db.prepare("UPDATE work_queue SET status='cancelled' WHERE status='pending'").run();
          this.enqueueWork(env.releaseId, 'switch');
          this.db
            .prepare(
              `INSERT INTO release_bases(release_id, base_version, target_version, switched_at)
               VALUES(?,?,?,?)
               ON CONFLICT(release_id) DO NOTHING`,
            )
            .run(env.releaseId, baseVersion, env.version, now());
          this.db
            .prepare('UPDATE dir_state SET active_rule_version=?, updated_at=? WHERE id=1')
            .run(env.version, now());
          this.recordApplied(env, baseVersion);
          this.commitSnapshot('switch', `${env.releaseId}@v${env.version}`);
          break;
        }
        case 'rollback': {
          // 实例自己记录的发布前版本为准；发布端信封里的版本仅作兜底
          const recorded = this.baseOf(env.releaseId);
          const restore = recorded ?? (env.version > 0 ? env.version : null);
          if (restore === null) {
            // 本实例从未切换到该发布的目标版本：无需恢复，确认即可
            this.recordApplied(env, null);
            break;
          }
          if (env.rules.length > 0) this.storeRules(env.version, env.rules);
          if (this.getRuleVersion(restore) === null) {
            throw new Error(`实例缺少待恢复的规则版本 v${restore}，无法回退`);
          }
          this.db
            .prepare(
              "UPDATE work_queue SET status='cancelled' WHERE status='pending' AND kind='switch'",
            )
            .run();
          this.enqueueWork(env.releaseId, 'rollback');
          this.db
            .prepare('UPDATE dir_state SET active_rule_version=?, updated_at=? WHERE id=1')
            .run(restore, now());
          this.db
            .prepare('UPDATE release_bases SET reverted_at=? WHERE release_id=?')
            .run(now(), env.releaseId);
          this.recordApplied(env, restore);
          this.commitSnapshot('rollback', `${env.releaseId}@v${restore}`);
          break;
        }
      }
      return { ...current(), result: 'applied' };
    });
  }

  private recordApplied(env: ActionEnvelope, baseVersion: number | null): void {
    this.db
      .prepare(
        `INSERT INTO applied_actions(action_id, seq, kind, release_id, version, base_version, result, applied_at)
         VALUES(?,?,?,?,?,?,?,?)`,
      )
      .run(env.actionId, env.seq, env.kind, env.releaseId, env.version, baseVersion, 'applied', now());
    this.metaSet('last_seq', env.seq);
  }

  private baseOf(releaseId: string): number | null {
    const row = this.db
      .prepare('SELECT base_version FROM release_bases WHERE release_id=?')
      .get(releaseId) as { base_version: number } | undefined;
    return row ? row.base_version : null;
  }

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
   * 处理本实例某发布的重新归类队列。
   * 硬性上限：同一发布、同一工作种类（切换/回退）最多记录 32 条重新归类，
   * 即使多个进程并发 drain 也不会突破（在同一写事务内按 work_log 计数裁剪）。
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
      const st = this.state();
      const logIns = this.db.prepare(
        'INSERT INTO work_log(release_id, kind, endpoint_id, rule_version, at) VALUES(?,?,?,?,?)',
      );
      const doneUpd = this.db.prepare("UPDATE work_queue SET status='done' WHERE id=?");
      const ts = now();
      for (const row of rows) {
        logIns.run(releaseId, row.kind, row.endpoint_id, st.active_rule_version, ts);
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

  /** 后台节拍：消化本实例所有残留重归类队列（断联/重启后都靠它继续） */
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

  workLogged(releaseId: string, kind?: 'switch' | 'rollback'): number {
    if (kind) {
      return (
        this.db
          .prepare('SELECT COUNT(*) AS c FROM work_log WHERE release_id=? AND kind=?')
          .get(releaseId, kind) as { c: number }
      ).c;
    }
    return (
      this.db.prepare('SELECT COUNT(*) AS c FROM work_log WHERE release_id=?').get(releaseId) as {
        c: number;
      }
    ).c;
  }

  private workPending(releaseId: string, kind: 'switch' | 'rollback'): number {
    return (
      this.db
        .prepare(
          "SELECT COUNT(*) AS c FROM work_queue WHERE release_id=? AND kind=? AND status='pending'",
        )
        .get(releaseId, kind) as { c: number }
    ).c;
  }

  /** 某发布在本实例上的重归类进度与已应用动作（供发布端 work-log 汇总） */
  releaseWork(releaseId: string): ReleaseWork {
    const applied = this.db
      .prepare(
        'SELECT action_id, kind, seq, result, applied_at FROM applied_actions WHERE release_id=? ORDER BY seq',
      )
      .all(releaseId) as Array<{
      action_id: string;
      kind: ReleaseWork['applied'][number]['kind'];
      seq: number;
      result: string;
      applied_at: string;
    }>;
    return {
      releaseId,
      switch: { logged: this.workLogged(releaseId, 'switch'), pending: this.workPending(releaseId, 'switch') },
      rollback: {
        logged: this.workLogged(releaseId, 'rollback'),
        pending: this.workPending(releaseId, 'rollback'),
      },
      applied: applied.map((a) => ({
        actionId: a.action_id,
        kind: a.kind,
        seq: a.seq,
        result: a.result,
        appliedAt: a.applied_at,
      })),
    };
  }
}

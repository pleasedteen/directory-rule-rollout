import { DatabaseSync } from 'node:sqlite';
import { validateRules } from './rules.js';
import type {
  AckPayload,
  HubEvent,
  HubReleaseState,
  HubStatus,
  InstanceReleaseInfo,
  GroupRule,
  TransitionCommand,
} from './types.js';

const now = (): string => new Date().toISOString();

interface RuleRow {
  version: number;
  rules_json: string;
  note: string | null;
  created_at: string;
  [key: string]: unknown;
}
interface ReleaseRow {
  release_id: string;
  state: HubReleaseState;
  paused: number;
  base_version: number;
  target_version: number;
  current_batch: number;
  note: string | null;
  created_at: string;
  updated_at: string;
  reverted_at: string | null;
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
interface ReleaseInstanceRow {
  release_id: string;
  instance_id: string;
  batch_index: number;
  base_version: number;
  switch_state: 'pending' | 'available' | 'confirmed';
  switch_key: string | null;
  switched_at: string | null;
  [key: string]: unknown;
}
interface ConfirmationRow {
  key: string;
  release_id: string;
  instance_id: string;
  kind: 'switch' | 'rollback';
  to_version: number;
  state: 'available' | 'confirmed';
  created_at: string;
  confirmed_at: string | null;
  [key: string]: unknown;
}

export interface CreateReleaseInput {
  rules: GroupRule[];
  batches: string[][];
  note?: string;
  /** 各实例本次发布前的基准版本（种子里全部为 v1；逐行也会各自记录） */
  baseVersion?: number;
}

/**
 * 发布状态库（Hub 独占的 SQLite）。
 *
 * 它只持有发布编排状态：规则目录、发布/批次/实例名单、迁移确认台账、事件流。
 * 目录数据在各实例自己的本地库中，因此本库暂时不可读写（Hub 进程被杀/文件不可达）
 * 不影响已初始化实例的查询与登记/改标/注销。
 *
 * 协议为「实例 pull 命令 + 实例落盘后 push ack」：
 *  - tick 只负责把当前批次的实例确认状态推进为 available（命令可取）；
 *  - 实例实际落盘后才 POST /ack，ack 在单个事务内幂等登记并触发批次收尾；
 *  - 崩溃在「落盘后、ack 前」时，实例重启后凭本地 outbox 补同一 key 的 ack，
 *    本库按 key 去重，批次栅栏与发布状态只前进不回退。
 */
export class ReleaseStore {
  readonly db: DatabaseSync;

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
CREATE TABLE IF NOT EXISTS rule_versions(
  version INTEGER PRIMARY KEY,
  rules_json TEXT NOT NULL,
  note TEXT,
  created_at TEXT NOT NULL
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
  updated_at TEXT NOT NULL,
  reverted_at TEXT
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
  switch_key TEXT,
  switched_at TEXT,
  PRIMARY KEY(release_id, instance_id)
);
-- 迁移确认台账：key = release:instance:kind，ack 按 key 幂等
CREATE TABLE IF NOT EXISTS transition_confirmations(
  key TEXT PRIMARY KEY,
  release_id TEXT NOT NULL,
  instance_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  to_version INTEGER NOT NULL,
  state TEXT NOT NULL DEFAULT 'available',
  created_at TEXT NOT NULL,
  confirmed_at TEXT
);
CREATE TABLE IF NOT EXISTS hub_events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  at TEXT NOT NULL,
  release_id TEXT,
  kind TEXT NOT NULL,
  detail TEXT NOT NULL
);
    `);
  }

  recordEvent(kind: string, detail: string, releaseId?: string | null): void {
    this.db
      .prepare('INSERT INTO hub_events(at, release_id, kind, detail) VALUES(?,?,?,?)')
      .run(now(), releaseId ?? null, kind, detail);
  }

  events(releaseId?: string, limit = 100): HubEvent[] {
    const rows = releaseId
      ? (this.db
          .prepare('SELECT * FROM hub_events WHERE release_id=? ORDER BY id DESC LIMIT ?')
          .all(releaseId, limit) as Array<Record<string, unknown>>)
      : (this.db
          .prepare('SELECT * FROM hub_events ORDER BY id DESC LIMIT ?')
          .all(limit) as Array<Record<string, unknown>>);
    return rows
      .map((r) => ({
        id: Number(r.id),
        at: String(r.at),
        releaseId: (r.release_id as string | null) ?? null,
        kind: String(r.kind),
        detail: String(r.detail),
      }))
      .reverse();
  }

  // ---------- 规则目录 ----------

  addRuleVersion(rules: GroupRule[], note?: string): { version: number } {
    validateRules(rules);
    return this.tx(() => {
      const max = this.db.prepare('SELECT MAX(version) AS m FROM rule_versions').get() as {
        m: number | null;
      };
      const version = (max.m ?? 0) + 1;
      this.db
        .prepare('INSERT INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,?,?)')
        .run(version, JSON.stringify(rules), note ?? null, now());
      this.recordEvent('rules-added', `rule v${version}（${rules.length} 条）${note ? ` ${note}` : ''}`);
      return { version };
    });
  }

  getRuleVersion(version: number): { version: number; rules: GroupRule[] } | null {
    const row = this.db.prepare('SELECT * FROM rule_versions WHERE version=?').get(version) as
      | RuleRow
      | undefined;
    if (!row) return null;
    return { version: row.version, rules: JSON.parse(row.rules_json) as GroupRule[] };
  }

  // ---------- 发布创建 / 暂停 / 继续 ----------

  createRelease(input: CreateReleaseInput): { releaseId: string; targetVersion: number } {
    const instances = input.batches.flat();
    if (instances.length === 0) throw new Error('分批名单不能为空');
    if (new Set(instances).size !== instances.length) {
      throw new Error('同一实例在分批名单中出现了多次');
    }
    validateRules(input.rules);
    const baseVersion = input.baseVersion ?? 1;
    return this.tx(() => {
      const active = this.db
        .prepare("SELECT 1 FROM releases WHERE state IN ('running','reverting') LIMIT 1")
        .get();
      if (active) throw new Error('已有进行中的发布，请先收尾或回退');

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
          `INSERT INTO releases(release_id, state, paused, base_version, target_version,
             current_batch, note, created_at, updated_at, reverted_at)
           VALUES(?, 'running', 0, ?, ?, -1, ?, ?, ?, NULL)`,
        )
        .run(releaseId, baseVersion, targetVersion, input.note ?? null, ts, ts);
      input.batches.forEach((batch, index) => {
        this.db
          .prepare('INSERT INTO release_batches(release_id, batch_index, state) VALUES(?,?,?)')
          .run(releaseId, index, 'pending');
        for (const instanceId of batch) {
          // 每个实例逐行记录自己本次发布前的基准版本（回退时各自恢复）
          this.db
            .prepare(
              `INSERT INTO release_instances(release_id, instance_id, batch_index, base_version,
                 switch_state, switch_key, switched_at)
               VALUES(?,?,?,?,'pending',NULL,NULL)`,
            )
            .run(releaseId, instanceId, index, baseVersion);
        }
      });
      this.recordEvent(
        'release-created',
        `${releaseId} target=v${targetVersion} base=v${baseVersion} batches=${input.batches.length}`,
        releaseId,
      );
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

  private requireLatestRelease(): ReleaseRow {
    const r = this.latestRelease();
    if (!r) throw new Error('没有任何发布记录');
    return r;
  }

  pause(): HubStatus {
    return this.tx(() => {
      const r = this.requireLatestRelease();
      if (r.state !== 'running') throw new Error('发布不在进行中，无法暂停');
      this.db
        .prepare('UPDATE releases SET paused=1, updated_at=? WHERE release_id=?')
        .run(now(), r.release_id);
      this.recordEvent('release-paused', '发布已暂停：当前批可收尾，后续批次不启动', r.release_id);
      return this.status(r.release_id)!;
    });
  }

  resume(): HubStatus {
    return this.tx(() => {
      const r = this.requireLatestRelease();
      if (r.state !== 'running' || r.paused !== 1) throw new Error('发布未处于暂停态');
      this.db
        .prepare('UPDATE releases SET paused=0, updated_at=? WHERE release_id=?')
        .run(now(), r.release_id);
      this.recordEvent('release-resumed', '发布已继续：等待前批确认后放行后续批次', r.release_id);
      return this.status(r.release_id)!;
    });
  }

  // ---------- 状态组装 ----------

  status(releaseId?: string): HubStatus | null {
    const id = releaseId ?? this.latestRelease()?.release_id;
    if (!id) return null;
    const r = this.db.prepare('SELECT * FROM releases WHERE release_id=?').get(id) as
      | ReleaseRow
      | undefined;
    if (!r) return null;
    const batches = this.db
      .prepare('SELECT * FROM release_batches WHERE release_id=? ORDER BY batch_index')
      .all(id) as BatchRow[];
    const riRows = this.db
      .prepare('SELECT * FROM release_instances WHERE release_id=? ORDER BY batch_index, instance_id')
      .all(id) as ReleaseInstanceRow[];
    const confRows = this.db
      .prepare('SELECT * FROM transition_confirmations WHERE release_id=?')
      .all(id) as ConfirmationRow[];

    const instances: InstanceReleaseInfo[] = riRows.map((ri) => {
      const sw = confRows.find((c) => c.key === ri.switch_key);
      const rb = confRows.find((c) => c.kind === 'rollback' && c.instance_id === ri.instance_id);
      return {
        instanceId: ri.instance_id,
        batchIndex: ri.batch_index,
        baseVersion: ri.base_version,
        switchState: ri.switch_state,
        switchKey: ri.switch_key,
        switchConfirmedAt: ri.switched_at,
        rollbackState: rb ? rb.state : 'none',
        rollbackKey: rb ? rb.key : null,
        rollbackConfirmedAt: rb?.confirmed_at ?? null,
      };
    });

    return {
      id: r.release_id,
      state: r.state,
      paused: r.paused === 1,
      baseVersion: r.base_version,
      targetVersion: r.target_version,
      currentBatch: r.current_batch,
      totalBatches: batches.length,
      batches: batches.map((b) => ({
        index: b.batch_index,
        state: b.state as HubStatus['batches'][number]['state'],
        instances: riRows.filter((ri) => ri.batch_index === b.batch_index).map((ri) => ri.instance_id),
      })),
      instances,
      createdAt: r.created_at,
      updatedAt: r.updated_at,
      revertedAt: r.reverted_at,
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
      .all(releaseId) as BatchRow[];
    return rows.map((r) => ({
      batchIndex: r.batch_index,
      state: r.state,
      activatedAt: r.activated_at,
      doneAt: r.done_at,
    }));
  }

  // ---------- 状态机节拍 ----------

  /** 激活某一批：批次置 active，批内实例的 switch 命令置 available 可取 */
  private activateBatch(releaseId: string, batchIndex: number): void {
    const ts = now();
    this.db
      .prepare('UPDATE releases SET current_batch=?, updated_at=? WHERE release_id=?')
      .run(batchIndex, ts, releaseId);
    this.db
      .prepare(
        "UPDATE release_batches SET state='active', activated_at=COALESCE(activated_at, ?) WHERE release_id=? AND batch_index=?",
      )
      .run(ts, releaseId, batchIndex);
    const riRows = this.db
      .prepare('SELECT * FROM release_instances WHERE release_id=? AND batch_index=?')
      .all(releaseId, batchIndex) as ReleaseInstanceRow[];
    const r = this.db.prepare('SELECT * FROM releases WHERE release_id=?').get(releaseId) as ReleaseRow;
    for (const ri of riRows) {
      const key = `${releaseId}:${ri.instance_id}:switch`;
      this.db
        .prepare("UPDATE release_instances SET switch_state='available', switch_key=? WHERE release_id=? AND instance_id=?")
        .run(key, releaseId, ri.instance_id);
      this.db
        .prepare(
          `INSERT INTO transition_confirmations(key, release_id, instance_id, kind, to_version, state, created_at)
           VALUES(?,?,?, 'switch', ?, 'available', ?)
           ON CONFLICT(key) DO NOTHING`,
        )
        .run(key, releaseId, ri.instance_id, r.target_version, ts);
    }
    this.recordEvent(
      'batch-activated',
      `批次 ${batchIndex} 放行：${riRows.map((r2) => r2.instance_id).join(',')}（目标 v${r.target_version}）`,
      releaseId,
    );
  }

  /** 当前批全部实例 switch 已确认则批次收尾（幂等；重复调用不重复发事件） */
  private closeBatchIfConfirmed(releaseId: string, batchIndex: number): boolean {
    if (batchIndex < 0) return false;
    const batch = this.db
      .prepare('SELECT state FROM release_batches WHERE release_id=? AND batch_index=?')
      .get(releaseId, batchIndex) as { state: string } | undefined;
    if (!batch) return false;
    if (batch.state === 'done') return true;
    const total = this.db
      .prepare('SELECT COUNT(*) AS c FROM release_instances WHERE release_id=? AND batch_index=?')
      .get(releaseId, batchIndex) as { c: number };
    const confirmed = this.db
      .prepare(
        "SELECT COUNT(*) AS c FROM release_instances WHERE release_id=? AND batch_index=? AND switch_state='confirmed'",
      )
      .get(releaseId, batchIndex) as { c: number };
    if (total.c === 0 || confirmed.c !== total.c) return false;
    const ts = now();
    this.db
      .prepare("UPDATE release_batches SET state='done', done_at=? WHERE release_id=? AND batch_index=?")
      .run(ts, releaseId, batchIndex);
    this.recordEvent('batch-done', `批次 ${batchIndex} 全部实例落盘确认，批次收尾`, releaseId);
    return true;
  }

  /**
   * 推进一个节拍（Hub 定时器或 POST /tick 调用；任意重启后的新进程都能从库里接续）。
   * 返回可读动作，便于演示核对。
   */
  tick(): string {
    const r = this.latestRelease();
    if (!r) return 'no-release';

    if (r.state === 'reverted') return 'reverted-idle';
    if (r.state === 'reverting') {
      const completed = this.tx(() => this.maybeCompleteRollback(r.release_id));
      return completed ? 'rollback-complete' : 'reverting';
    }
    if (r.state !== 'running') return 'idle';

    // 暂停：只核对当前已放行批次能否收尾；绝不激活新批次/新实例
    if (r.paused === 1) {
      this.tx(() => this.closeBatchIfConfirmed(r.release_id, r.current_batch));
      const st = this.status(r.release_id)!;
      const b = st.batches.find((x) => x.index === st.currentBatch);
      if (!b) return 'paused';
      const info = st.instances.filter((i) => i.batchIndex === b.index);
      const conf = info.filter((i) => i.switchState === 'confirmed').length;
      return `paused:batch${b.index}:${conf}/${info.length}confirmed`;
    }

    if (r.current_batch === -1) {
      this.tx(() => this.activateBatch(r.release_id, 0));
      return 'activated-batch:0';
    }

    const outcome = this.tx(() => {
      const closed = this.closeBatchIfConfirmed(r.release_id, r.current_batch);
      if (!closed) return 'waiting';
      const batchCount = this.db
        .prepare('SELECT COUNT(*) AS c FROM release_batches WHERE release_id=?')
        .get(r.release_id) as { c: number };
      const next = r.current_batch + 1;
      if (next >= batchCount.c) {
        this.db
          .prepare("UPDATE releases SET state='complete', updated_at=? WHERE release_id=?")
          .run(now(), r.release_id);
        this.recordEvent('release-complete', '全部批次确认完成，发布成功', r.release_id);
        return 'complete' as const;
      }
      this.activateBatch(r.release_id, next);
      return 'advanced' as const;
    });
    if (outcome === 'complete') return 'complete';
    if (outcome === 'advanced') return `advanced-batch:${this.latestRelease()!.current_batch}`;

    const waiting = this.db
      .prepare(
        `SELECT instance_id, switch_state FROM release_instances
         WHERE release_id=? AND batch_index=? ORDER BY instance_id LIMIT 1`,
      )
      .get(r.release_id, r.current_batch) as { instance_id: string; switch_state: string } | undefined;
    return waiting ? `waiting:${waiting.instance_id}:${waiting.switch_state}` : 'running';
  }

  /** 实例 pull：取该实例下一条待应用的迁移命令（at-least-once，靠 key 幂等） */
  pollCommand(instanceId: string): TransitionCommand | null {
    const r = this.latestRelease();
    if (!r) return null;

    if (r.state === 'running') {
      const row = this.db
        .prepare(
          `SELECT c.key AS key, c.release_id AS release_id, c.kind AS kind, c.to_version AS to_version
             FROM transition_confirmations c
            WHERE c.instance_id=? AND c.kind='switch' AND c.state='available'
            ORDER BY (SELECT batch_index FROM release_instances ri
                       WHERE ri.release_id=c.release_id AND ri.instance_id=c.instance_id) ASC,
                     c.created_at ASC
            LIMIT 1`,
        )
        .get(instanceId) as
        | { key: string; release_id: string; kind: 'switch'; to_version: number }
        | undefined;
      if (row) {
        const rule = this.getRuleVersion(row.to_version);
        return {
          key: row.key,
          releaseId: row.release_id,
          instanceId,
          kind: 'switch',
          toVersion: row.to_version,
          rules: rule?.rules,
        };
      }
    }

    if (r.state === 'reverting') {
      const row = this.db
        .prepare(
          `SELECT c.key AS key, c.release_id AS release_id, c.to_version AS to_version,
                  ri.base_version AS base_version
             FROM transition_confirmations c
             JOIN release_instances ri
               ON ri.release_id=c.release_id AND ri.instance_id=c.instance_id
            WHERE c.instance_id=? AND c.kind='rollback' AND c.state='available'
            LIMIT 1`,
        )
        .get(instanceId) as
        | { key: string; release_id: string; to_version: number; base_version: number }
        | undefined;
      if (row) {
        const targetVersion = row.base_version; // 恢复该实例本次发布前各自的版本
        const rule = this.getRuleVersion(targetVersion);
        return {
          key: row.key,
          releaseId: row.release_id,
          instanceId,
          kind: 'rollback',
          toVersion: targetVersion,
          rules: rule?.rules,
        };
      }
    }
    return null;
  }

  /**
   * 登记实例「已实际落盘」后的确认。按 key 幂等：
   * 崩溃补确认/重复 ack 不会重复推进状态。
   */
  recordAck(payload: AckPayload): { ok: true; duplicate: boolean } {
    return this.tx(() => {
      const existing = this.db
        .prepare('SELECT state FROM transition_confirmations WHERE key=?')
        .get(payload.key) as { state: string } | undefined;
      let duplicate = false;
      const ts = now();
      if (!existing) {
        // 容错：收到台账外的补确认也登记，避免实例 outbox 永久悬挂
        this.db
          .prepare(
            `INSERT INTO transition_confirmations(key, release_id, instance_id, kind, to_version, state, created_at, confirmed_at)
             VALUES(?,?,?,?,?, 'confirmed', ?, ?)`,
          )
          .run(
            payload.key,
            payload.releaseId,
            payload.instanceId,
            payload.kind,
            payload.toVersion,
            payload.appliedAt,
            ts,
          );
      } else if (existing.state === 'confirmed') {
        duplicate = true;
      } else {
        this.db
          .prepare("UPDATE transition_confirmations SET state='confirmed', confirmed_at=? WHERE key=?")
          .run(ts, payload.key);
      }

      if (payload.kind === 'switch') {
        this.db
          .prepare(
            "UPDATE release_instances SET switch_state='confirmed', switched_at=COALESCE(switched_at, ?) WHERE release_id=? AND instance_id=?",
          )
          .run(ts, payload.releaseId, payload.instanceId);
        const r = this.db.prepare('SELECT * FROM releases WHERE release_id=?').get(payload.releaseId) as
          | ReleaseRow
          | undefined;
        if (r && r.state === 'running') {
          this.closeBatchIfConfirmed(payload.releaseId, r.current_batch);
        }
      } else {
        this.maybeCompleteRollback(payload.releaseId);
      }

      this.recordEvent(
        'ack',
        `${payload.kind} ${payload.key} -> confirmed${duplicate ? '（重复 ack 幂等忽略）' : ''}`,
        payload.releaseId,
      );
      return { ok: true, duplicate };
    });
  }

  /** 回退：为所有已确认切换的实例创建 rollback 命令，目标是各自 base_version */
  createRollback(): HubStatus {
    return this.tx(() => {
      const r = this.requireLatestRelease();
      if (r.state === 'reverted') throw new Error('该发布已经回退完成');
      if (r.state === 'reverting') return this.status(r.release_id)!;

      const rows = this.db
        .prepare(
          "SELECT * FROM release_instances WHERE release_id=? AND switch_state='confirmed' ORDER BY batch_index, instance_id",
        )
        .all(r.release_id) as ReleaseInstanceRow[];
      if (rows.length === 0) throw new Error('没有已确认切换的实例，无法回退');

      const ts = now();
      this.db
        .prepare("UPDATE releases SET state='reverting', paused=1, updated_at=? WHERE release_id=?")
        .run(ts, r.release_id);
      for (const ri of rows) {
        const key = `${r.release_id}:${ri.instance_id}:rollback`;
        this.db
          .prepare(
            `INSERT INTO transition_confirmations(key, release_id, instance_id, kind, to_version, state, created_at)
             VALUES(?,?,?, 'rollback', ?, 'available', ?)
             ON CONFLICT(key) DO UPDATE SET state='available'`,
          )
          .run(key, r.release_id, ri.instance_id, ri.base_version, ts);
      }
      this.recordEvent(
        'rollback-created',
        `回退已放行 ${rows.length} 个实例，各自恢复发布前版本：${rows
          .map((ri) => `${ri.instance_id}=v${ri.base_version}`)
          .join(', ')}`,
        r.release_id,
      );
      return this.status(r.release_id)!;
    });
  }

  /** 所有 rollback 确认到齐 -> 发布 reverted（幂等） */
  private maybeCompleteRollback(releaseId: string): boolean {
    const total = this.db
      .prepare("SELECT COUNT(*) AS c FROM transition_confirmations WHERE release_id=? AND kind='rollback'")
      .get(releaseId) as { c: number };
    const confirmed = this.db
      .prepare(
        "SELECT COUNT(*) AS c FROM transition_confirmations WHERE release_id=? AND kind='rollback' AND state='confirmed'",
      )
      .get(releaseId) as { c: number };
    if (total.c === 0 || confirmed.c !== total.c) return false;
    const r = this.db.prepare('SELECT state FROM releases WHERE release_id=?').get(releaseId) as
      | { state: string }
      | undefined;
    if (r && r.state !== 'reverted') {
      const ts = now();
      this.db
        .prepare("UPDATE releases SET state='reverted', paused=1, reverted_at=?, updated_at=? WHERE release_id=?")
        .run(ts, ts, releaseId);
      this.recordEvent('release-reverted', '所有实例已落盘恢复各自发布前版本，回退完成', releaseId);
    }
    return true;
  }
}

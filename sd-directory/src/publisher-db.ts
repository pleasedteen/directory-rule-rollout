import { DatabaseSync } from 'node:sqlite';
import { randomUUID } from 'node:crypto';
import { validateRules } from './rules.js';
import type {
  ActionAck,
  ActionEnvelope,
  ActionKind,
  GroupRule,
  ReleaseInstanceInfo,
  ReleaseState,
  ReleaseStatus,
  RuleVersion,
} from './types.js';

const now = (): string => new Date().toISOString();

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
  base_version: number | null;
  state: string;
  switched_at: string | null;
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
export interface ActionRow {
  action_id: string;
  release_id: string;
  instance_id: string;
  batch_index: number;
  seq: number;
  kind: ActionKind;
  version: number;
  rules_json: string;
  state: string;
  attempts: number;
  last_sent_at: string | null;
  acked_at: string | null;
  created_at: string;
  [key: string]: unknown;
}

/** 动作投递函数：把信封 POST 给实例并取回提交确认；网络失败时抛异常 */
export type SendFn = (url: string, env: ActionEnvelope) => Promise<ActionAck>;

/**
 * 发布端自己的 SQLite 持久化层（发布端一个独立文件，与各实例的文件互不相干）。
 * 发布状态机、批次名单、动作 outbox、每实例单调序号全部落盘：
 * 发布端进程在任意时刻被 kill -9，重启后都能从 outbox 继续投递/推进。
 * 批次进度完全按各目标实例返回的提交确认（ack）推进。
 */
export class PublisherDB {
  readonly db: DatabaseSync;
  /** 测试钩子：本进程记录 N 条确认后立刻 SIGKILL 自己（模拟发布端被强杀） */
  crashAfterAcks = 0;
  private acksThisRun = 0;

  constructor(dbPath: string, readonly = false) {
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
CREATE TABLE IF NOT EXISTS rule_versions(
  version INTEGER PRIMARY KEY,
  rules_json TEXT NOT NULL,
  note TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS instances(
  instance_id TEXT PRIMARY KEY,
  url TEXT NOT NULL,
  next_seq INTEGER NOT NULL DEFAULT 1,
  last_confirmed_version INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS releases(
  release_id TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  paused INTEGER NOT NULL DEFAULT 0,
  base_version INTEGER NOT NULL DEFAULT 0,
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
  base_version INTEGER,
  state TEXT NOT NULL,
  switched_at TEXT,
  reverted_at TEXT,
  PRIMARY KEY(release_id, instance_id)
);
CREATE TABLE IF NOT EXISTS actions(
  action_id TEXT PRIMARY KEY,
  release_id TEXT NOT NULL,
  instance_id TEXT NOT NULL,
  batch_index INTEGER NOT NULL,
  seq INTEGER NOT NULL,
  kind TEXT NOT NULL,
  version INTEGER NOT NULL,
  rules_json TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  last_sent_at TEXT,
  acked_at TEXT,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_actions_due ON actions(state, instance_id, seq);
    `);
  }

  // ---------- 实例注册表（来自配置文件，发布端据此投递） ----------

  /** 把配置文件里的 实例→地址 映射同步进发布端库（已存在的保留其单调序号） */
  syncInstances(map: Record<string, string>): void {
    this.tx(() => {
      for (const [instanceId, url] of Object.entries(map)) {
        this.db
          .prepare(
            `INSERT INTO instances(instance_id, url, created_at) VALUES(?,?,?)
             ON CONFLICT(instance_id) DO UPDATE SET url=excluded.url`,
          )
          .run(instanceId, url, now());
      }
    });
  }

  listInstances(): Array<{
    instanceId: string;
    url: string;
    lastConfirmedVersion: number;
    nextSeq: number;
  }> {
    const rows = this.db
      .prepare('SELECT * FROM instances ORDER BY instance_id')
      .all() as Array<{
      instance_id: string;
      url: string;
      next_seq: number;
      last_confirmed_version: number;
    }>;
    return rows.map((r) => ({
      instanceId: r.instance_id,
      url: r.url,
      lastConfirmedVersion: r.last_confirmed_version,
      nextSeq: r.next_seq,
    }));
  }

  private instanceUrl(instanceId: string): string | null {
    const row = this.db
      .prepare('SELECT url FROM instances WHERE instance_id=?')
      .get(instanceId) as { url: string } | undefined;
    return row?.url ?? null;
  }

  /** 该实例的下一个动作序号（单调递增，崩溃不回退，因为与动作创建同事务） */
  private nextSeqTx(instanceId: string): number {
    const row = this.db
      .prepare('SELECT next_seq FROM instances WHERE instance_id=?')
      .get(instanceId) as { next_seq: number } | undefined;
    if (!row) throw new Error(`未知实例 ${instanceId}（不在注册表里）`);
    this.db
      .prepare('UPDATE instances SET next_seq=? WHERE instance_id=?')
      .run(row.next_seq + 1, instanceId);
    return row.next_seq;
  }

  // ---------- 规则版本 ----------

  /**
   * 登记新规则版本，并为每个已知实例生成一条 sync-rules 动作（outbox）。
   * 动作由 dispatcher 至少投递一次；实例已有生效版本时只留存不切换。
   */
  addRuleVersion(rules: GroupRule[], note?: string): RuleVersion {
    validateRules(rules);
    return this.tx(() => {
      const max = this.db.prepare('SELECT MAX(version) AS m FROM rule_versions').get() as {
        m: number | null;
      };
      const version = (max.m ?? 0) + 1;
      this.db
        .prepare('INSERT INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,?,?)')
        .run(version, JSON.stringify(rules), note ?? null, now());
      const instances = this.db
        .prepare('SELECT instance_id FROM instances ORDER BY instance_id')
        .all() as Array<{ instance_id: string }>;
      for (const inst of instances) {
        this.createActionTx({
          releaseId: '',
          instanceId: inst.instance_id,
          batchIndex: -1,
          kind: 'sync-rules',
          version,
          rules,
        });
      }
      return this.getRuleVersion(version)!;
    });
  }

  getRuleVersion(version: number): RuleVersion | null {
    const row = this.db.prepare('SELECT * FROM rule_versions WHERE version=?').get(version) as
      | { version: number; rules_json: string; note: string | null; created_at: string }
      | undefined;
    if (!row) return null;
    return {
      version: row.version,
      rules: JSON.parse(row.rules_json) as GroupRule[],
      createdAt: row.created_at,
      note: row.note ?? undefined,
    };
  }

  private createActionTx(input: {
    releaseId: string;
    instanceId: string;
    batchIndex: number;
    kind: ActionKind;
    version: number;
    rules: GroupRule[];
  }): string {
    const actionId = `act-${input.kind}-${randomUUID()}`;
    const seq = this.nextSeqTx(input.instanceId);
    this.db
      .prepare(
        `INSERT INTO actions(action_id, release_id, instance_id, batch_index, seq, kind, version, rules_json, state, created_at)
         VALUES(?,?,?,?,?,?,?,?, 'pending', ?)`,
      )
      .run(
        actionId,
        input.releaseId,
        input.instanceId,
        input.batchIndex,
        seq,
        input.kind,
        input.version,
        JSON.stringify(input.rules),
        now(),
      );
    return actionId;
  }

  // ---------- 发布 ----------

  createRelease(input: {
    rules: GroupRule[];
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
      const known = new Set(
        (this.db.prepare('SELECT instance_id FROM instances').all() as Array<{
          instance_id: string;
        }>).map((r) => r.instance_id),
      );
      for (const id of instances) {
        if (!known.has(id)) throw new Error(`实例 ${id} 不在注册表（instances 配置）里`);
      }

      const maxV = this.db.prepare('SELECT MAX(version) AS m FROM rule_versions').get() as {
        m: number | null;
      };
      const targetVersion = (maxV.m ?? 0) + 1;
      this.db
        .prepare('INSERT INTO rule_versions(version, rules_json, note, created_at) VALUES(?,?,?,?)')
        .run(targetVersion, JSON.stringify(input.rules), input.note ?? null, now());

      const releaseId = `rel-${Date.now().toString(36)}-${randomUUID().slice(0, 8)}`;
      const ts = now();
      this.db
        .prepare(
          `INSERT INTO releases(release_id, state, paused, base_version, target_version,
             current_batch, note, created_at, updated_at)
           VALUES(?, 'running', 0, 0, ?, -1, ?, ?, ?)`,
        )
        .run(releaseId, targetVersion, input.note ?? null, ts, ts);
      input.batches.forEach((batch, index) => {
        this.db
          .prepare('INSERT INTO release_batches(release_id, batch_index, state) VALUES(?,?,?)')
          .run(releaseId, index, 'pending');
        for (const instanceId of batch) {
          this.db
            .prepare(
              `INSERT INTO release_instances(release_id, instance_id, batch_index,
                 base_version, state, switched_at, reverted_at) VALUES(?,?,?,NULL,'pending',NULL,NULL)`,
            )
            .run(releaseId, instanceId, index);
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

  private requireLatestRelease(): ReleaseRow {
    const r = this.latestRelease();
    if (!r) throw new Error('没有任何发布记录');
    return r;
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

  /**
   * 回退：为每个已放行批次的实例生成 rollback 动作（at-least-once 投递）。
   * 实例恢复各自在切换时记录的发布前版本；未放行批次的实例从未变更，直接标记。
   * 未投递完的 switch 动作作废（superseded），不会再发送；
   * 即使迟到送达，实例也会因序号过旧而拒绝。
   */
  rollbackRelease(): ReleaseStatus {
    return this.tx(() => {
      const r = this.requireLatestRelease();
      if (r.state === 'reverted') throw new Error('该发布已经回退');
      const ts = now();
      this.db
        .prepare("UPDATE releases SET paused=1, state='reverted', updated_at=? WHERE release_id=?")
        .run(ts, r.release_id);
      this.db
        .prepare(
          "UPDATE actions SET state='superseded' WHERE release_id=? AND kind='switch' AND state='pending'",
        )
        .run(r.release_id);
      const rows = this.db
        .prepare('SELECT * FROM release_instances WHERE release_id=?')
        .all(r.release_id) as ReleaseInstanceRow[];
      for (const ri of rows) {
        if (ri.state === 'sent' || ri.state === 'switched') {
          // 已放行：实例可能已切换（确认可能丢失），必须送达回退动作
          const exists = this.db
            .prepare(
              "SELECT 1 FROM actions WHERE release_id=? AND instance_id=? AND kind='rollback' LIMIT 1",
            )
            .get(r.release_id, ri.instance_id);
          if (!exists) {
            const base = ri.base_version ?? 0;
            const rules = base > 0 ? (this.getRuleVersion(base)?.rules ?? []) : [];
            this.createActionTx({
              releaseId: r.release_id,
              instanceId: ri.instance_id,
              batchIndex: ri.batch_index,
              kind: 'rollback',
              version: base,
              rules,
            });
          }
          this.db
            .prepare(
              "UPDATE release_instances SET state='reverting' WHERE release_id=? AND instance_id=?",
            )
            .run(r.release_id, ri.instance_id);
        } else {
          // 未放行：实例从未收到切换动作，无需恢复
          this.db
            .prepare(
              "UPDATE release_instances SET state='reverted', reverted_at=? WHERE release_id=? AND instance_id=?",
            )
            .run(ts, r.release_id, ri.instance_id);
        }
      }
      this.db
        .prepare(
          "UPDATE release_batches SET state='done', done_at=COALESCE(done_at, ?) WHERE release_id=?",
        )
        .run(ts, r.release_id);
      return this.releaseStatus(r.release_id)!;
    });
  }

  // ---------- 状态查询 ----------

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
      .prepare(
        'SELECT * FROM release_instances WHERE release_id=? ORDER BY batch_index, instance_id',
      )
      .all(id) as ReleaseInstanceRow[];
    const attempts = this.db
      .prepare(
        "SELECT instance_id, SUM(attempts) AS s FROM actions WHERE release_id=? AND state != 'superseded' GROUP BY instance_id",
      )
      .all(id) as Array<{ instance_id: string; s: number }>;
    const attemptOf = new Map(attempts.map((a) => [a.instance_id, a.s]));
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
      instances: instRows.map(
        (ri): ReleaseInstanceInfo => ({
          instanceId: ri.instance_id,
          batchIndex: ri.batch_index,
          state: ri.state as ReleaseInstanceInfo['state'],
          baseVersion: ri.base_version,
          attempts: attemptOf.get(ri.instance_id) ?? 0,
          switchedAt: ri.switched_at,
          revertedAt: ri.reverted_at,
        }),
      ),
    };
  }

  /** 批次激活/完成时间戳：用于证明下一批的放行不早于上一批全部确认 */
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

  // ---------- 发布状态机推进（暂停只闸住新批次放行，已放行批次照常收尾） ----------

  /**
   * 推进一次状态机（不放网络）：放行下一批 / 按确认收尾当前批 / 完成发布。
   * 暂停时：已放行批次继续收尾并允许标记 done，但不放行新批次。
   */
  advance(): string[] {
    return this.tx(() => {
      const events: string[] = [];
      for (;;) {
        const r = this.latestRelease();
        if (!r || r.state !== 'running') break;
        if (r.current_batch === -1) {
          if (r.paused === 1) break;
          this.releaseBatchTx(r, 0);
          events.push('released:batch0');
          continue;
        }
        const batch = this.db
          .prepare('SELECT * FROM release_batches WHERE release_id=? AND batch_index=?')
          .get(r.release_id, r.current_batch) as BatchRow;
        if (batch.state === 'pending') {
          if (r.paused === 1) break; // 后续批次等继续后再放行
          this.releaseBatchTx(r, batch.batch_index);
          events.push(`released:batch${batch.batch_index}`);
          continue;
        }
        // 已放行批次：按每个目标实例的实际提交确认判断是否收尾
        const unconfirmed = this.db
          .prepare(
            "SELECT COUNT(*) AS c FROM release_instances WHERE release_id=? AND batch_index=? AND state != 'switched'",
          )
          .get(r.release_id, batch.batch_index) as { c: number };
        if (unconfirmed.c > 0) break;
        this.db
          .prepare(
            "UPDATE release_batches SET state='done', done_at=? WHERE release_id=? AND batch_index=?",
          )
          .run(now(), r.release_id, batch.batch_index);
        events.push(`done:batch${batch.batch_index}`);
        const total = this.db
          .prepare('SELECT COUNT(*) AS c FROM release_batches WHERE release_id=?')
          .get(r.release_id) as { c: number };
        if (batch.batch_index + 1 >= total.c) {
          this.db
            .prepare("UPDATE releases SET state='complete', updated_at=? WHERE release_id=?")
            .run(now(), r.release_id);
          events.push('complete');
          break;
        }
        this.db
          .prepare('UPDATE releases SET current_batch=?, updated_at=? WHERE release_id=?')
          .run(batch.batch_index + 1, now(), r.release_id);
        // 下一批是否放行由下一轮循环按 paused 决定
      }
      return events;
    });
  }

  /** 放行一个批次：为每个目标实例生成 switch 动作（自包含目标规则内容；已存在则跳过，并发 dispatcher 也不会重复放行） */
  private releaseBatchTx(r: ReleaseRow, batchIndex: number): void {
    const ts = now();
    this.db
      .prepare('UPDATE releases SET current_batch=?, updated_at=? WHERE release_id=?')
      .run(batchIndex, ts, r.release_id);
    this.db
      .prepare(
        "UPDATE release_batches SET state='active', activated_at=COALESCE(activated_at, ?) WHERE release_id=? AND batch_index=?",
      )
      .run(ts, r.release_id, batchIndex);
    const rules = this.getRuleVersion(r.target_version)!.rules;
    const rows = this.db
      .prepare(
        "SELECT * FROM release_instances WHERE release_id=? AND batch_index=? AND state='pending'",
      )
      .all(r.release_id, batchIndex) as ReleaseInstanceRow[];
    for (const ri of rows) {
      const exists = this.db
        .prepare(
          "SELECT 1 FROM actions WHERE release_id=? AND instance_id=? AND kind='switch' LIMIT 1",
        )
        .get(r.release_id, ri.instance_id);
      if (!exists) {
        this.createActionTx({
          releaseId: r.release_id,
          instanceId: ri.instance_id,
          batchIndex,
          kind: 'switch',
          version: r.target_version,
          rules,
        });
      }
      this.db
        .prepare(
          "UPDATE release_instances SET state='sent' WHERE release_id=? AND instance_id=?",
        )
        .run(r.release_id, ri.instance_id);
    }
  }

  // ---------- 动作投递（dispatcher） ----------

  /** 待投递动作：pending 状态，按实例分组后在实例内按 seq 排序（队首阻塞保序） */
  private collectDue(): ActionRow[] {
    return this.db
      .prepare("SELECT * FROM actions WHERE state='pending' ORDER BY instance_id, seq")
      .all() as ActionRow[];
  }

  private envelopeOf(a: ActionRow): ActionEnvelope {
    return {
      actionId: a.action_id,
      releaseId: a.release_id,
      instanceId: a.instance_id,
      seq: a.seq,
      kind: a.kind,
      version: a.version,
      rules: JSON.parse(a.rules_json) as GroupRule[],
      sentAt: now(),
    };
  }

  private recordSend(actionId: string): void {
    this.tx(() => {
      this.db
        .prepare('UPDATE actions SET attempts=attempts+1, last_sent_at=? WHERE action_id=?')
        .run(now(), actionId);
    });
  }

  /** 记录实例的提交确认：动作落为 acked，并按种类推进该实例的发布进度 */
  private recordAck(action: ActionRow, ack: ActionAck): void {
    this.tx(() => {
      const ts = now();
      this.db
        .prepare("UPDATE actions SET state='acked', acked_at=? WHERE action_id=?")
        .run(ts, action.action_id);
      if (action.kind === 'switch') {
        // 只从 sent 推进；若实例已进入回退流程（reverting/reverted），迟到的切换确认不改写
        this.db
          .prepare(
            `UPDATE release_instances SET state='switched', base_version=?, switched_at=?
             WHERE release_id=? AND instance_id=? AND state='sent'`,
          )
          .run(ack.baseVersion, ts, action.release_id, action.instance_id);
        if (ack.baseVersion !== null) {
          this.db
            .prepare(
              'UPDATE releases SET base_version=? WHERE release_id=? AND base_version=0',
            )
            .run(ack.baseVersion, action.release_id);
        }
      } else if (action.kind === 'rollback') {
        this.db
          .prepare(
            `UPDATE release_instances SET state='reverted', reverted_at=?
             WHERE release_id=? AND instance_id=? AND state='reverting'`,
          )
          .run(ts, action.release_id, action.instance_id);
      }
      this.db
        .prepare('UPDATE instances SET last_confirmed_version=? WHERE instance_id=?')
        .run(ack.activeRuleVersion, action.instance_id);
    });
  }

  /**
   * 一轮投递：推进状态机 → 投递全部到期动作（每实例队首阻塞）→ 记录确认 → 再推进。
   * 返回本轮发生的事件（供演示与日志观察）。
   */
  async dispatchOnce(send: SendFn): Promise<string[]> {
    const events = this.advance();
    const due = this.collectDue();
    const byInstance = new Map<string, ActionRow[]>();
    for (const a of due) {
      const list = byInstance.get(a.instance_id) ?? [];
      list.push(a);
      byInstance.set(a.instance_id, list);
    }
    for (const [instanceId, actions] of byInstance) {
      const url = this.instanceUrl(instanceId);
      if (!url) {
        events.push(`no-url:${instanceId}`);
        continue;
      }
      for (const action of actions) {
        this.recordSend(action.action_id);
        let ack: ActionAck;
        try {
          ack = await send(url, this.envelopeOf(action));
        } catch (err) {
          events.push(`fail:${action.kind}:${instanceId}:${(err as Error).message}`);
          break; // 该实例剩余动作等下一轮，保持顺序
        }
        this.recordAck(action, ack);
        events.push(`ack:${action.kind}:${instanceId}:${ack.result}:v${ack.activeRuleVersion}`);
        if (this.crashAfterAcks > 0 && ++this.acksThisRun >= this.crashAfterAcks) {
          // 故障注入：确认已落盘后立刻强杀自己，模拟发布端崩溃
          process.kill(process.pid, 'SIGKILL');
        }
      }
    }
    events.push(...this.advance());
    return events;
  }

  /** 找到某实例最近一条指定种类的动作（演示迟到动作重放用） */
  findAction(instanceId: string, kind: ActionKind): ActionRow | null {
    return (
      (this.db
        .prepare(
          'SELECT * FROM actions WHERE instance_id=? AND kind=? ORDER BY seq DESC LIMIT 1',
        )
        .get(instanceId, kind) as ActionRow | undefined) ?? null
    );
  }

  /** 重放一条已生成的动作（不改任何状态），返回实例的应答——用于验证迟到动作不覆盖后续结果 */
  async replayAction(instanceId: string, kind: ActionKind, send: SendFn): Promise<ActionAck> {
    const action = this.findAction(instanceId, kind);
    if (!action) throw new Error(`实例 ${instanceId} 没有 ${kind} 动作`);
    const url = this.instanceUrl(instanceId);
    if (!url) throw new Error(`实例 ${instanceId} 不在注册表里`);
    return send(url, this.envelopeOf(action));
  }
}

import type { PublisherDB } from './standalone-db.js';
import type { CommandReceipt, StandaloneCommand } from './types.js';

/**
 * 独立部署模式的发布端推进逻辑。
 * 每个回合（round）都是一组「读库 → 发命令 → 落回执」的小步骤，
 * 任意时刻进程被杀，重开后从库里的状态接着跑：
 * - 命令发出前先在库里登记尝试次数，回执丢失/进程被杀 → 下回合重发；
 * - 实例侧按 (releaseId, kind) 幂等去重，重复确认返回同一回执。
 */

/** 传输层：向实例地址发 POST 并取回 JSON。可注入假实现做离线测试。 */
export type PostJson = (url: string, path: string, body: unknown) => Promise<any>;

export const httpPostJson: PostJson = async (url, path, body) => {
  const res = await fetch(`${url}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(3000),
  });
  const json = (await res.json()) as any;
  if (!res.ok || json?.ok === false) {
    throw new Error(`HTTP ${res.status} ${path}: ${json?.error ?? 'unknown error'}`);
  }
  return json;
};

export interface RoundOptions {
  /** 本回合最多发出的命令条数（演示用它模拟发布端中途被强杀） */
  maxCommands?: number;
  post?: PostJson;
}

/** 把最新规则版本推送到实例（只同步不切换；实例首次引导时自动激活） */
export async function syncRulesRound(
  db: PublisherDB,
  opts: { onlyInstance?: string; post?: PostJson } = {},
): Promise<string[]> {
  const post = opts.post ?? httpPostJson;
  const version = db.latestRuleVersion();
  const rule = db.getRuleVersion(version)!;
  const targets = db
    .listInstances()
    .filter((i) => !opts.onlyInstance || i.instanceId === opts.onlyInstance);
  const actions: string[] = [];
  for (const inst of targets) {
    try {
      const receipt = (await post(inst.url, '/admin/sync-rules', {
        version,
        rules: rule.rules,
        note: rule.note,
      })) as { ok: true; activeRuleVersion: number; snapshot: number };
      db.recordSyncReceipt(inst.instanceId, version, receipt.activeRuleVersion);
      actions.push(`synced:${inst.instanceId}@v${receipt.activeRuleVersion}`);
    } catch (err) {
      actions.push(`sync-error:${inst.instanceId}:${(err as Error).message}`);
    }
  }
  return actions;
}

/**
 * 推进一个回合。返回本回合动作列表（演示与日志用）。
 *
 * 状态机：
 * - running 未暂停：首发/重发当前批切换命令；当前批全部确认 → 收尾并开下一批（或完成）
 * - running 已暂停：只重试已发出的命令让已开批收尾，不首发、不开新批
 * - reverting：向已切换实例发回退命令，全部确认后进入 reverted
 * - complete / reverted：空转
 */
export async function runPublisherRound(db: PublisherDB, opts: RoundOptions = {}): Promise<string[]> {
  const post = opts.post ?? httpPostJson;
  const budget = opts.maxCommands ?? Number.POSITIVE_INFINITY;
  const actions: string[] = [];
  let sent = 0;

  const release = db.latestRelease();
  if (!release) return ['no-release'];
  if (release.state === 'complete') return ['idle'];
  if (release.state === 'reverted') return ['idle'];

  const sendCommand = async (
    instanceId: string,
    cmd: StandaloneCommand,
    kind: 'switch' | 'rollback',
  ): Promise<boolean> => {
    const inst = db.getInstance(instanceId);
    if (!inst) {
      actions.push(`error:${instanceId}:未在名册中`);
      return false;
    }
    if (kind === 'switch') db.markSwitchAttempt(release.release_id, instanceId);
    else db.markRollbackAttempt(release.release_id, instanceId);
    sent += 1;
    try {
      const receipt = (await post(inst.url, '/admin/command', cmd)) as CommandReceipt;
      if (receipt.rejected) {
        actions.push(`rejected:${instanceId}:${receipt.rejected}`);
        return false;
      }
      if (kind === 'switch') db.recordSwitchReceipt(release.release_id, instanceId, receipt);
      else db.recordRollbackReceipt(release.release_id, instanceId, receipt);
      actions.push(
        `${kind === 'switch' ? 'confirmed' : 'rollback-confirmed'}:${instanceId}@v${receipt.effectiveVersion}#${receipt.snapshot}`,
      );
      return true;
    } catch (err) {
      actions.push(`send-error:${instanceId}:${(err as Error).message}`);
      return false;
    }
  };

  if (release.state === 'reverting') {
    // 回退：等所有已切换实例确认各自的发布前版本已生效
    for (const row of db.pendingRollbackSends(release.release_id)) {
      if (sent >= budget) break;
      const rule = db.getRuleVersion(row.base_version);
      if (!rule) throw new Error(`发布端缺少基线规则版本 v${row.base_version}`);
      await sendCommand(
        row.instance_id,
        {
          releaseId: release.release_id,
          kind: 'rollback',
          targetVersion: row.base_version,
          baseVersion: row.base_version,
          rules: rule.rules,
        },
        'rollback',
      );
    }
    if (db.finishRollbackIfConfirmed(release.release_id)) actions.push('reverted');
    return actions.length > 0 ? actions : ['reverting'];
  }

  // running 且暂停：已开批可以收尾 —— 只重试已发出但未确认的命令，
  // 不首发新命令、不激活新批次（current_batch 都不要在暂停态初始化）
  if (release.paused === 1) {
    if (release.current_batch < 0) return ['paused'];
    for (const row of db.pendingSwitchSends(release.release_id, release.current_batch, true)) {
      if (sent >= budget) break;
      const rule = db.getRuleVersion(release.target_version)!;
      await sendCommand(
        row.instance_id,
        {
          releaseId: release.release_id,
          kind: 'switch',
          targetVersion: release.target_version,
          baseVersion: row.base_version,
          rules: rule.rules,
        },
        'switch',
      );
    }
    if (db.finishBatchIfConfirmed(release.release_id)) {
      actions.push(`batch-done:${release.current_batch}(paused)`);
    }
    return actions.length > 0 ? actions : ['paused'];
  }

  // 运行中：确保当前批已启动，给当前批所有未确认实例发切换命令（含重试）
  const cur = db.ensureFirstBatch(release.release_id);
  const rule = db.getRuleVersion(cur.target_version)!;
  for (const row of db.pendingSwitchSends(release.release_id, cur.current_batch, false)) {
    if (sent >= budget) break;
    await sendCommand(
      row.instance_id,
      {
        releaseId: release.release_id,
        kind: 'switch',
        targetVersion: cur.target_version,
        baseVersion: row.base_version,
        rules: rule.rules,
      },
      'switch',
    );
  }
  if (db.finishBatchIfConfirmed(release.release_id)) {
    actions.push(`batch-done:${cur.current_batch}`);
  }
  const advanced = db.advanceOrComplete(release.release_id);
  if (advanced !== 'none') actions.push(advanced);
  return actions.length > 0 ? actions : ['idle'];
}

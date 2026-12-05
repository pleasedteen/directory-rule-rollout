// 公共类型定义

/** 端点标签集合（键值对），规则按标签匹配 */
export interface Labels {
  [key: string]: string;
}

/** 一条分组规则：按优先顺序逐条匹配，端点归入第一条命中规则指定的组 */
export interface GroupRule {
  /** 规则名（同一规则版本内唯一） */
  name: string;
  /** 需要全部满足的标签条件；空条件表示匹配任意端点 */
  match: Labels;
  /** 命中后归入的组名 */
  group: string;
}

/** 一个不可变的规则版本 */
export interface RuleVersion {
  version: number;
  rules: GroupRule[];
  createdAt: string;
  note?: string;
}

/** 端点登记记录 */
export interface Endpoint {
  id: string;
  address: string;
  labels: Labels;
  /** 登记序号（单调递增），用于查询与分批重归类时的稳定顺序 */
  seq: number;
  registeredAt: string;
  updatedAt: string;
  deregisteredAt: string | null;
}

/** 实例上的发布批次状态 */
export type InstanceBatchState =
  | 'pending' // 尚未轮到该批次
  | 'active' // 批次进行中，等待本实例切换
  | 'switched' // 本实例已切换到目标版本
  | 'reverted'; // 回退完成，本实例已恢复发布前版本

/** 发布整体状态 */
export type ReleaseState =
  | 'running' // 发布进行中（可能处于暂停态）
  | 'complete' // 全部批次切换完成
  | 'reverted'; // 已回退

export interface BatchInfo {
  index: number;
  instances: string[];
  state: InstanceBatchState;
}

export interface ReleaseStatus {
  id: string;
  state: ReleaseState;
  paused: boolean;
  baseVersion: number;
  targetVersion: number;
  totalBatches: number;
  currentBatch: number; // -1 表示尚未开始
  batches: BatchInfo[];
  createdAt: string;
  updatedAt: string;
}

/** 单组查询结果中的成员 */
export interface GroupMember {
  endpointId: string;
  address: string;
  labels: Labels;
  matchedRule: string | null; // null 表示落入默认组
}

export interface GroupQueryResult {
  group: string;
  /** 与成员同属一份已提交目录状态的规则版本 */
  ruleVersion: number;
  members: GroupMember[];
  /** 本次查询实际检查过的登记条数 */
  inspected: number;
  /** 查询所基于的目录快照版本（单调递增） */
  snapshot: number;
}

export interface ReclassifyStats {
  /** 本次处理重新归类的登记条数（上限 32） */
  reclassified: number;
  /** 残留待处理登记数 */
  remaining: number;
}

// ---------- 独立部署模式（发布端与实例各自持有 SQLite，靠命令/回执同步） ----------

/** 发布端下发给实例的命令种类 */
export type StandaloneCommandKind = 'switch' | 'rollback';

/**
 * 发布端 → 实例的命令。命令自带目标版本的完整规则，
 * 实例落库后即时生效；同一 (releaseId, kind) 重复送达时幂等。
 */
export interface StandaloneCommand {
  releaseId: string;
  kind: StandaloneCommandKind;
  /** 要切换到的规则版本（回退时为该实例的发布前版本） */
  targetVersion: number;
  /** 该实例的发布前版本（回退命令的回退目标） */
  baseVersion: number;
  /** 目标版本的完整规则内容 */
  rules: GroupRule[];
  note?: string;
}

/**
 * 实例 → 发布端的回执。同一命令重复确认时返回完全一致的回执
 * （snapshot 取自首次生效时持久化的收件箱记录）。
 */
export interface CommandReceipt {
  ok: true;
  releaseId: string;
  kind: StandaloneCommandKind;
  instanceId: string;
  /** 命令生效后的规则版本 */
  effectiveVersion: number;
  /** 命令生效时提交的目录快照号 */
  snapshot: number;
  /** false 表示本次为去重命中（重复确认），未重复生效 */
  applied: boolean;
  /** 非空表示命令被拒绝（如迟到的切换撞上已完成的回退） */
  rejected?: string;
}

/** 独立部署模式下发布端记录的整体状态 */
export type StandaloneReleaseState =
  | 'running' // 发布进行中（可能暂停）
  | 'complete' // 全部批次确认完成
  | 'reverting' // 回退进行中：等待已切换实例确认发布前版本生效
  | 'reverted'; // 回退完成

/** 发布端看到的单实例进度 */
export interface StandaloneInstanceProgress {
  instanceId: string;
  batchIndex: number;
  /** 该实例的发布前版本（回退目标） */
  baseVersion: number;
  switchState: 'pending' | 'confirmed';
  switchAttempts: number;
  switchSnapshot: number | null;
  rollbackState: 'none' | 'pending' | 'confirmed';
  rollbackAttempts: number;
  rollbackSnapshot: number | null;
}

export interface StandaloneBatchStatus {
  index: number;
  state: 'pending' | 'active' | 'done';
  activatedAt: string | null;
  doneAt: string | null;
  instances: StandaloneInstanceProgress[];
}

export interface StandaloneReleaseStatus {
  id: string;
  state: StandaloneReleaseState;
  paused: boolean;
  targetVersion: number;
  currentBatch: number;
  createdAt: string;
  updatedAt: string;
  batches: StandaloneBatchStatus[];
}

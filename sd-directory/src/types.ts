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

// ---------- 拆分架构：实例本地库 + 发布状态库（Hub） ----------

/** 迁移种类：切换到新版本 / 回退到发布前版本 */
export type TransitionKind = 'switch' | 'rollback';

/**
 * 发布端（Hub）投递给目标实例的一次版本迁移命令。
 * 至少一次投递（pull 模型），接收方必须用 key 做幂等：
 * 同一 key 本地只生效一次，重复投递/崩溃重启后重放都不再改版本、不再入队。
 */
export interface TransitionCommand {
  /** 幂等键：`${releaseId}:${instanceId}:${kind}` */
  key: string;
  releaseId: string;
  instanceId: string;
  kind: TransitionKind;
  /** 目标规则版本号 */
  toVersion: number;
  /** switch 时随命令携带的完整规则集（实例落盘到本地规则目录） */
  rules?: GroupRule[];
  note?: string;
}

/** 实例本地迁移台账一行：落盘事实 + 待补确认 outbox */
export interface TransitionRecord {
  key: string;
  releaseId: string;
  instanceId: string;
  kind: TransitionKind;
  fromVersion: number;
  toVersion: number;
  /** 本地事务提交（真正落盘）的时间 */
  appliedAt: string;
  /** 发布状态库确认收到 ack 的时间；null 表示尚未确认（重启后需补确认） */
  ackedAt: string | null;
  ackAttempts: number;
}

/** 实例落盘后发给发布状态库的确认载荷 */
export interface AckPayload {
  key: string;
  releaseId: string;
  instanceId: string;
  kind: TransitionKind;
  fromVersion: number;
  toVersion: number;
  appliedAt: string;
}

/** 发布库中单个实例的切换确认状态 */
export type SwitchConfirmState = 'pending' | 'available' | 'confirmed';
/** 发布库中单个实例的回退确认状态 */
export type RollbackConfirmState = 'none' | 'available' | 'confirmed';

export interface InstanceReleaseInfo {
  instanceId: string;
  batchIndex: number;
  /** 该实例本次发布前各自记录的基准版本（回退目标） */
  baseVersion: number;
  switchState: SwitchConfirmState;
  switchKey: string | null;
  switchConfirmedAt: string | null;
  rollbackState: RollbackConfirmState;
  rollbackKey: string | null;
  rollbackConfirmedAt: string | null;
}

/** Hub 批次状态：pending 未放行 / active 已放行待确认 / done 本批全部落盘确认 */
export type HubBatchState = 'pending' | 'active' | 'done';

export interface HubBatchInfo {
  index: number;
  state: HubBatchState;
  instances: string[];
}

/** Hub 发布状态（reverting 为回退进行中） */
export type HubReleaseState = ReleaseState | 'reverting';

export interface HubStatus {
  id: string;
  state: HubReleaseState;
  paused: boolean;
  baseVersion: number;
  targetVersion: number;
  currentBatch: number; // -1 尚未开始
  totalBatches: number;
  batches: HubBatchInfo[];
  instances: InstanceReleaseInfo[];
  createdAt: string;
  updatedAt: string;
  revertedAt: string | null;
}

export interface HubEvent {
  id: number;
  at: string;
  releaseId: string | null;
  kind: string;
  detail: string;
}

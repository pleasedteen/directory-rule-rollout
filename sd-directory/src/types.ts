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

/**
 * 批次状态（控制端栅栏视角）：
 * pending 尚未放行；released 已放行、目标实例正在自行确认；done 本批确认齐全并收尾。
 */
export type BatchState = 'pending' | 'released' | 'done';

/**
 * 实例在一次发布中的切换记录状态：
 * - pending：所属批次尚未放行
 * - dispatched：批次已放行，派发了栅栏令牌，等待【目标实例自己】确认实际生效版本
 * - confirmed：目标实例已提交自确认（唯一可信的放行依据）
 * - reverted：回退完成，本实例已恢复发布前版本
 * - switched：旧库遗留状态（仅存在于已结束的旧发布中，只读展示）
 */
export type InstanceReleaseState =
  | 'pending'
  | 'dispatched'
  | 'confirmed'
  | 'reverted'
  | 'switched';

/** 发布整体状态 */
export type ReleaseState =
  | 'running' // 发布进行中（可能处于暂停态）
  | 'complete' // 全部批次确认完成
  | 'reverted'; // 已回退

export interface InstanceReleaseInfo {
  instanceId: string;
  state: InstanceReleaseState | string;
  baseVersion: number;
  /** 目标实例自确认时记录的实际生效版本 */
  confirmedVersion: number | null;
  confirmedAt: string | null;
  /** 本次派发的栅栏令牌（每轮唯一，迟到操作必须原样携带才可能被接受） */
  assignmentToken: string | null;
  /** 是否为旧库升级迁移出来的进行中记录（必须重新经对应实例确认） */
  legacy: boolean;
}

export interface BatchInfo {
  index: number;
  state: BatchState | string;
  activatedAt: string | null;
  doneAt: string | null;
  instances: InstanceReleaseInfo[];
}

export interface ReleaseStatus {
  id: string;
  /** 单调递增的发布轮次序号：即使 created_at 相同也能区分两轮 */
  roundSeq: number;
  /** 本轮发布的全局栅栏令牌 */
  fenceToken: string;
  state: ReleaseState;
  paused: boolean;
  baseVersion: number;
  targetVersion: number;
  totalBatches: number;
  currentBatch: number; // -1 表示尚未开始
  createdAt: string;
  updatedAt: string;
  batches: BatchInfo[];
}

/** 实例自确认提交结果 */
export interface ConfirmResult {
  status: 'confirmed' | 'already-confirmed' | 'no-assignment' | 'rejected';
  instanceId: string;
  releaseId?: string;
  /** 确认后该实例实际生效的规则版本 */
  version?: number;
  /** 确认事务内切换前读到的版本（正常新切换为 base，旧库遗留可能已是 target） */
  previousVersion?: number;
  reason?: string;
}

/** 实例自确认审计记录 */
export interface InstanceConfirmation {
  releaseId: string;
  instanceId: string;
  fenceToken: string;
  observedVersion: number;
  targetVersion: number;
  confirmedBy: string;
  at: string;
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

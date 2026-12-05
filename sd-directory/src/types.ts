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

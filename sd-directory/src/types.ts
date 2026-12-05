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

/** 发布整体状态 */
export type ReleaseState =
  | 'running' // 发布进行中（可能处于暂停态）
  | 'complete' // 全部批次切换完成
  | 'reverted'; // 已回退

/** 发布端记录的单个目标实例进度（按实例实际提交确认推进） */
export type InstanceReleaseState =
  | 'pending' // 所在批次尚未放行，还没有为该实例生成动作
  | 'sent' // 切换动作已生成/已投递，等待实例提交确认
  | 'switched' // 实例已确认提交切换
  | 'reverting' // 回退动作已生成/已投递，等待实例提交确认
  | 'reverted'; // 实例已确认恢复发布前版本（或从未被放行，无需回退）

export interface BatchInfo {
  index: number;
  instances: string[];
  state: 'pending' | 'active' | 'done';
}

export interface ReleaseInstanceInfo {
  instanceId: string;
  batchIndex: number;
  state: InstanceReleaseState;
  /** 实例在提交确认里上报的发布前版本（确认前为 null） */
  baseVersion: number | null;
  /** 动作投递尝试次数（含失败重发） */
  attempts: number;
  switchedAt: string | null;
  revertedAt: string | null;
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
  instances: ReleaseInstanceInfo[];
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

// ---------- 发布端 → 实例 动作协议 ----------

/** 动作种类：同步规则版本 / 切换到目标版本 / 回退到发布前版本 */
export type ActionKind = 'sync-rules' | 'switch' | 'rollback';

/**
 * 发布端发给实例的动作信封。动作至少投递一次；
 * 实例按 actionId 去重（同一动作只生效一次），按 seq 拒绝迟到动作。
 */
export interface ActionEnvelope {
  /** 全局唯一动作 ID（发布端生成，重发时保持不变） */
  actionId: string;
  releaseId: string;
  instanceId: string;
  /** 发布端为每个实例维护的单调递增序号；实例拒绝 seq 不高于已应用值的动作 */
  seq: number;
  kind: ActionKind;
  /** switch/sync-rules：目标规则版本；rollback：发布端已知的发布前版本（0 表示未知，由实例自己记录为准） */
  version: number;
  /** 该版本的完整规则内容（自包含，实例无需预先同步） */
  rules: GroupRule[];
  sentAt: string;
}

/** 实例对动作的提交确认（ack） */
export interface ActionAck {
  ok: boolean;
  actionId: string;
  instanceId: string;
  kind: ActionKind;
  /** applied=本次生效；duplicate=重复投递未重复生效；stale=迟到动作被拒绝 */
  result: 'applied' | 'duplicate' | 'stale';
  /** 实例当前生效规则版本（确认时刻的真实提交状态） */
  activeRuleVersion: number;
  /** 实例已应用的最大动作序号 */
  lastSeq: number;
  /** switch 时实例记录的发布前版本 */
  baseVersion: number | null;
  /** 实例目录快照号 */
  snapshot: number;
  error?: string;
}

/** 实例 /state 响应 */
export interface InstanceState {
  instanceId: string;
  activeRuleVersion: number;
  lastSnapshot: number;
  activeEndpoints: number;
  workerSuspended: boolean;
  /** 已应用动作数（applied_actions 行数） */
  appliedActions: number;
  /** 重复投递被去重的次数 */
  duplicateActions: number;
  /** 迟到动作被拒绝的次数 */
  staleActions: number;
  lastSeq: number;
  pendingWork: number;
}

/** 实例 /release-work 响应：某发布在本实例上的重新归类进度 */
export interface ReleaseWork {
  releaseId: string;
  switch: { logged: number; pending: number };
  rollback: { logged: number; pending: number };
  applied: Array<{ actionId: string; kind: ActionKind; seq: number; result: string; appliedAt: string }>;
}

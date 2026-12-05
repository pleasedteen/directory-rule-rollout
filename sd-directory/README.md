# 本地服务发现目录：发布状态库故障下的实例自治 / 分批发布 / 补确认 / 回退恢复

多个**互相独立的目录实例**各自维护本地 SQLite（端点登记、最后生效规则、迁移台账），
一个**发布状态库 Hub**（独立 SQLite + 本地 HTTP 服务）持有发布、批次、确认台账。
规则按数组顺序优先匹配，端点归入**第一条命中**规则的组，全部未命中进入 `default`。

本仓库的核心保证：**发布状态库暂时不可读写时，已初始化的目录实例仍按自己最后生效的
规则查组，并能本地确认登记、改标、注销；故障中重启后实例独立读写、重启前已确认的变更
可见；库恢复后自动接续同一发布和批次；切换/回退都在目标实例实际落盘后才确认，落盘后
确认前被强杀的，重启补确认且本地只生效一次；回退恢复各实例本次发布前各自的版本，
保留故障与发布期间已确认的目录变更。**

## 一条命令验证（80 秒内，全程本地离线）

```bash
npm install        # 依赖安装时间不计入 80 秒（Node.js ≥ 22，使用内置 node:sqlite）
./run-demo.sh      # 或 npm run demo；80 秒硬超时，实测 7~13 秒，105 项 [PASS] 核对
```

`run-demo.sh` 运行 `src/demo.ts`：自动重建 `run/`、生成数据、启动 1 个 Hub + 4 个实例
（含两次 SIGKILL 强杀与同库重启、一次 Hub 故障与恢复），逐步打印可读状态与
`[PASS]/[FAIL]` 核对、事件流和末尾的「目录与批次状态核对总表」；任一核对失败或超过
80 秒即退出非零。脚本用 `timeout --preserve-status 80` 兜底。

- 单元/协议测试：`npm test`（16 项：规则优先级、查询预算、本地一次生效、并发 32 上限、
  Hub 批次栅栏/幂等 ack/暂停/回退、HTTP 端到端）
- 类型检查 / 构建：`npm run typecheck` / `npm run build`

## 故障演示覆盖的场景（与需求逐条对应）

演示编排为确定性的手动节拍 + 关键段真实定时器，所有断言都有持久化证据：

| 需求 | 演示中的证据 |
| --- | --- |
| 发布库不可读写时实例仍按最后生效规则查组、确认登记/改标/注销 | 步骤 6 `SIGKILL` Hub（端口拒连、发布端命令失败）；步骤 7b 在 Hub 死亡期间对 inst-a/inst-b 做 6 次写操作，HTTP 均返回 `confirmed:true` 且只读直连本地库可见；inst-a 以 v2 查 canary、`/admin/classify` 归类正确 |
| 故障中重启后实例独立读写，重启前变更可见 | 步骤 7 以**同一本地文件**重启 inst-b（真实 worker）：`/state` 显示 v2、`pendingAcks=1`；`precrash-b-ep`（崩溃前登记）与 40 条种子在重启后查询中可见；重启后又写入 `outage-b-ep` 等变更 |
| 库恢复后自动接续**同一发布和批次** | 步骤 8 Hub 用同一 `run/release.sqlite` 重启，`releaseId` 不变；`hub_events` 有两次 `hub-start`；inst-b 的 outbox 自动补 ack |
| 暂停时已放行批次可收尾；后续批次等继续且前批确认后再放行 | 故障前 `pause` 落库；恢复后 `paused=true` 保留，第一批靠 inst-b 补确认在暂停态 `done`；第二批仍 `pending`、c/d 仍 v1；`resume` 后 Hub 定时器自动激活第二批；时间戳证明 `批0.done ≤ 批1.activated` |
| 切换/回退由目标实例**实际落盘后确认** | ack 只在实例 `applyTransition` 写事务提交后发出；崩溃窗口检查：本地台账已存在、`ackedAt=NULL`，而 Hub 仍是 `available` |
| 落盘后确认前被强杀 → 重启补确认、本地只生效一次 | inst-b（switch）与 inst-d（rollback）各被武装故障：落盘提交后、drain/ack 前 `SIGKILL`；重启后新进程补同一 key 的 ack；每 key `apply_events=1`、`transition_log` 仅 1 行、队列不重复入队 |
| 回退恢复**各实例本次发布前各自的版本**，保留期间目录变更 | Hub 逐行记录 `release_instances.base_version`，rollback 命令目标为该值；实例台账另记 `from_version`；4 实例最终各自回到 v1；故障期 6 项目录变更（含崩溃前登记）全部保留；`inst-a-ep-01` 改标后在 v1 优先级下经 `v1-gpu` 入 `gpu-pool`（查询可见，seq=1 在预算内） |
| 32 条检查/重归类预算不被突破 | 空组查询恰好 `inspected=32`；每次查询 `inspected ≤ 返回+32`；每实例 switch/rollback `work_log` 均恰好 32；a/b/c 回退先处理 10 条、inst-d 崩溃重启后自动补足 32 |

## 架构与协议

```
                         发布状态库（Hub，长进程）
                         run/release.sqlite  ── ReleaseStore (src/release-store.ts)
                         /rules /release /pause /resume /rollback /status /events
                         GET /poll?instance=   POST /ack
                              ▲  pull 命令          ▲  落盘后确认（按 key 幂等）
                              │                     │
        ┌─────────────────────┴──────────┐  ┌───────┴────────────────────────┐
        │ 目录实例 inst-a（独立进程）     │  │ inst-b / inst-c / inst-d …      │
        │ run/inst-a.sqlite             │  │ run/inst-{b,c,d}.sqlite         │
        │ InstanceLocalStore            │  │ （每个实例一个本地 SQLite）       │
        │  endpoints / rule_versions    │  │                                 │
        │  dir_state(最后生效版本)      │  │  HTTP: /register /labels        │
        │  transition_log(台账+outbox)  │  │       /deregister /groups       │
        │  apply_events / work_queue   │  │       /state /admin/classify    │
        │  worker 节拍 cycle():        │  │       /worker/tick /admin/fault │
        │   A pull+幂等应用 → B 本地    │  │                                 │
        │     重归类 drain(32 预算)     │  │                                 │
        │   → C 刷新 ack outbox        │  │                                 │
        └───────────────────────────────┘  └─────────────────────────────────┘
                  全部走 127.0.0.1 回环；无外部服务、无外网依赖
```

**为什么库故障不影响目录能力**：端点、规则集、当前生效版本、迁移台账都在实例自己的
SQLite 写事务里；`/register`、`/labels`、`/deregister`、`/groups` 完全不调用 Hub。
Hub 不可达时节拍把错误记为 `hub-down`/`ack-wait`，本地 drain 与写操作照常。

**恰好一次的迁移**：迁移命令带幂等键 `key = ${releaseId}:${instanceId}:${kind}`
（at-least-once 投递，Hub 在确认前会重复下发）。实例 `applyTransition` 在一个
`BEGIN IMMEDIATE` 事务内完成「规则落盘（若缺）→ 版本切换 → `transition_log` 插入 →
`apply_events` 追加 → 快照 → 重归类队列入队」；同一 key 再次到达（重投或崩溃重启重放）
只返回 `alreadyApplied`，不改版本、不重复入队。`transition_log.acked_at IS NULL`
就是补确认 outbox，节拍与重启后的 worker 反复 POST `/ack`；Hub 的
`transition_confirmations` 以 key 为主键，重复 ack 返回 `duplicate` 且不重复推进状态。

**批次栅栏**：Hub 状态机 `pending → available（批次放行，命令可 pull）→ confirmed
（实例落盘后 ack）`；一批全部 confirmed 才 `batch-done`，`tick` 在未暂停时才激活下一批；
`paused=1` 持久化在库中，暂停态节拍只核对当前批收尾。回退是第二类迁移
（`kind=rollback`）：Hub 为每个已确认切换的实例生成命令，目标版本取该实例行的
`base_version`，全部 rollback ack 到齐后发布置 `reverted`。端点表从不被版本回退修改，
所以故障与发布期间确认的目录变更持续有效。

## 目录结构

```
src/
  types.ts             公共类型（含 TransitionCommand / AckPayload / HubStatus）
  rules.ts             规则顺序优先匹配、默认组归类、规则校验
  local-store.ts       实例本地 SQLite：目录操作 + 同快照查询 + 幂等迁移台账/outbox + 32 预算队列
  release-store.ts     发布状态库 SQLite：规则目录、发布/批次/实例、确认台账、状态机、事件流
  hub.ts               发布状态库 HTTP 服务（发布端 API + 实例 /poll、/ack + 节拍定时器）
  instance-server.ts   目录实例 HTTP 服务 + 对账节拍 + 落盘后崩溃故障注入
  cli.ts               入口：hub / instance / init-instance / publisher(HTTP 客户端)
  seed-data.ts         生成 data/ 下规则 v1/v2、release-v2.json、4 实例各 40 条端点
  demo.ts              一条命令的故障编排与 105 项核对（run-demo.sh 调用）
  rules.test.ts        规则匹配 + 本地查询预算测试
  fault.test.ts        本地一次生效/重启可见、Hub 栅栏/幂等/回退、HTTP 端到端测试
data/                  种子数据（demo 每次重新生成）
run/                   运行期 SQLite（release.sqlite + inst-*.sqlite，已 gitignore，demo 每次重建）
run-demo.sh            一条命令：80 秒 timeout 兜底运行 demo
```

## 手动操作

```bash
# 准备数据
npm run seed

# 启动发布状态库（终端 1）
node --import tsx src/cli.ts hub --db=run/release.sqlite --port=9190

# 初始化并启动 4 个目录实例（各自独立本地库；终端 2~5）
for i in a b c d; do
  node --import tsx src/cli.ts init-instance --db=run/inst-$i.sqlite \
    --instance=inst-$i --rules=data/rules-v1.json --data=data/endpoints-inst-$i.json
  node --import tsx src/cli.ts instance --instance=inst-$i --db=run/inst-$i.sqlite \
    --port=$((9100 + i)) --hub=http://127.0.0.1:9190 &
done

# 发布端短命令（全部走 Hub HTTP；Hub 故障时这些命令会失败，但实例目录能力不受影响）
node --import tsx src/cli.ts publisher --hub=http://127.0.0.1:9190 add-rules data/rules-v1.json
node --import tsx src/cli.ts publisher --hub=http://127.0.0.1:9190 release data/release-v2.json
node --import tsx src/cli.ts publisher --hub=http://127.0.0.1:9190 pause
node --import tsx src/cli.ts publisher --hub=http://127.0.0.1:9190 resume
node --import tsx src/cli.ts publisher --hub=http://127.0.0.1:9190 status
node --import tsx src/cli.ts publisher --hub=http://127.0.0.1:9190 tick --n=3
node --import tsx src/cli.ts publisher --hub=http://127.0.0.1:9190 rollback
node --import tsx src/cli.ts publisher --hub=http://127.0.0.1:9190 events
```

实例 HTTP API：`POST /register`、`POST /labels`、`POST /deregister`（本地事务提交即
`confirmed:true`）、`GET /groups?group=canary&limit=10`（返回 `members/ruleVersion/
snapshot/inspected`）、`GET /state`、`GET /endpoints`、`GET /admin/classify?endpointId=`、
`GET /admin/transitions`、`POST /worker/tick`（可带 `{"drainLimit":10}` 做确定性小批）、
`POST /worker/suspend|resume`、`POST /admin/fault {"crashAfterApply":"switch"|"rollback"}`
（测试用：迁移落盘后、确认前 SIGKILL 本进程）。

## 关键不变量

- **查询预算**：按 `seq` 顺序扫描活动登记，命中组计入返回；`inspected - returned ≤ 32`
  或收满 `limit` 即停；空组查询恰好检查 32 条。成员与 `ruleVersion` 在同一个只读事务快照内。
- **重归类预算**：switch / rollback 各为每实例每发布独立 32 条，`work_log` 在写事务内按
  已完成数裁剪，多节拍/多连接并发也不突破（有并发测试）。版本切换本身即时生效，队列只
  记录受影响登记的重新归类处理。
- **持久化与重启**：所有编排状态在 SQLite（WAL），内存中无可变发布状态；Hub 或实例
  任意时刻被 `SIGKILL`，用同一文件重启后，节拍与 outbox 对账从断点继续。

# 本地服务发现目录（分批规则发布 / 暂停 / 回退 / 断联自治 / 崩溃恢复）

多个独立的目录实例，各自处理端点**登记、标签更新、注销**；操作者把**新版分组规则和分批名单**
提交给发布端，按批次灰度启用。规则按数组顺序优先匹配，端点归入**第一条命中**规则的组，
全部未命中进入 `default` 默认组。

**发布端与每个实例各自使用独立的 SQLite 文件**，通过 HTTP 动作投递协议协作：
发布端把动作（同步规则 / 切换 / 回退）至少投递一次，实例幂等应用并返回提交确认；
断联时实例照常处理目录请求并执行已收到的批次；任一端被 `SIGKILL` 强杀后重启都能接着工作。

## 一条命令验证

```bash
npm install          # 依赖安装时间不计入 80 秒
./run-demo.sh        # 或 npm run demo；80 秒硬上限，实测约 6-9 秒
```

演示用**真实进程和独立 SQLite 文件**验证：目标离线、确认丢失、发布端与实例分别被
`SIGKILL` 强杀后的恢复、重发去重、迟到动作拒绝，并打印每一步的**批次进度**和**分组结果**。

- 单元测试（含并发 drain 不突破 32 上限、端到端离线/回退/迟到动作）：`npm test`
- 类型检查 / 构建：`npm run typecheck` / `npm run build`

要求 Node.js ≥ 22（使用内置的 `node:sqlite`，无需原生编译）。

## 目录结构

```
src/
  types.ts          公共类型 + 动作协议（ActionEnvelope / ActionAck）
  rules.ts          规则优先匹配、默认组归类、规则校验
  instance-db.ts    实例自己的 SQLite：目录操作 + 动作幂等应用 + 重归类队列
  publisher-db.ts   发布端自己的 SQLite：发布状态机 + 动作 outbox + 批次推进
  server.ts         目录实例 HTTP 服务（目录接口 + /actions 投递入口 + 后台 worker）
  cli.ts            进程入口：instance（实例）/ publisher（发布端）/ demo-data（灌数据）
  seed-data.ts      生成本地端点数据、规则文件、实例地址配置到 data/
  demo.ts           故障演示编排（起进程、强杀重启、暂停/继续/回退、断言）
  directory.test.ts node:test 单元测试
data/               生成的本地数据（规则 v1/v2、4 个实例各 40 条端点、发布名单、实例地址）
run/                运行期 SQLite 文件：publisher.sqlite + 每实例一个 <实例>.sqlite（演示每次重建，已 gitignore）
```

## 架构：各自的 SQLite 文件 + 动作投递协议

```
┌─────────────┐   POST /actions（至少一次，失败重发）   ┌─────────────┐
│  发布端进程   │ ───────────────────────────────────▶ │  实例进程     │
│ publisher.  │                                        │ inst-a.sqlite│
│   sqlite    │ ◀─────────────────────────────────── │ inst-b.sqlite│
└─────────────┘     提交确认 ack（applied/duplicate/stale）└─────────────┘
```

- **发布端**（`publisher-db.ts`）：`releases / release_batches / release_instances` 状态机 +
  `actions` outbox。每个动作有全局唯一 `actionId` 和**每实例单调递增序号 `seq`**。
  dispatcher（`publisher tick` 单轮 / `publisher serve` 常驻）从 outbox 投递动作、
  把实例返回的**提交确认**落盘，并据此推进批次。发布端在任意时刻被强杀，
  重启后从 outbox 继续，不丢进度。
- **实例**（`instance-db.ts`）：端点、快照、已收到的规则版本、`applied_actions`（去重表）、
  `release_bases`（本实例发布前版本）、重归类队列全部在自己的文件里。
  应用动作是单个写事务：**确认即代表已提交**。
  - 同一 `actionId` 重发 → 查去重表，**只生效一次**，按当前已提交状态重新确认（`duplicate`）；
  - `seq` 不高于已应用序号的**迟到动作** → 拒绝覆盖后续结果（`stale`），应答当前真实状态；
  - 断联时实例照常处理目录请求，本地 worker 继续消化已收到批次留下的重归类队列。

## 数据模型与关键约束如何落地

| 需求 | 实现 |
| --- | --- |
| 发布端和各实例各自的 SQLite 文件 | `run/publisher.sqlite` + `run/<实例>.sqlite`；两端只通过 HTTP 动作协议协作，无共享状态 |
| 规则按优先级、首条命中、否则默认组 | `src/rules.ts` 的 `matchRule` 顺序扫描；未命中返回 `null`，`classify` 归入 `default` |
| 查询成员与规则版本属同一份已提交状态 | `queryGroup` 在单个 `BEGIN…COMMIT` 只读事务内同时读取 `dir_state`、规则与端点；返回带 `snapshot` 序号 |
| 每次查询最多检查 `返回条数 + 32` 条登记 | 按 `seq` 顺序扫描，命中计入返回；`inspected - returned == 32` 或收满 `limit` 即停（空组恰好 32 条） |
| 每实例独立处理登记/标签/注销 | 每个实例只写自己的文件，每次操作独立写事务并追加 `snapshot_log`，确认即落盘 |
| 断联时实例仍能处理目录请求和已收到的可执行批次 | 目录接口只读本实例文件；已应用的切换/回退动作留下的重归类队列由本实例 worker 消化，无需发布端在线 |
| 暂停后只让已放行批次收尾，后续批次等继续后再放行 | `releases.paused` 持久化；`advance()` 在暂停时不再放行新批次（不生成新动作），但已放行批次的动作照常投递/重发/收尾 |
| 切换和回退都按本批每个目标实例的实际提交确认进度 | 批次 `done` 的条件是该批全部实例的动作为 `acked`（`release_instances.state='switched'`）；回退同理按 `reverted` 确认；确认丢失时发布端保持 `sent/reverting` 并重发 |
| 回退恢复各实例发布前的版本并保留已确认的目录变更 | 实例在应用切换时把当时的生效版本记入 `release_bases`；回退动作恢复该版本，端点表不动，发布期间确认的登记/标签/注销继续有效 |
| 确认丢失或任一端重启后仍能继续 | 动作至少投递一次：确认丢失/进程崩溃 → 动作保持 `pending` → 重启后重发；两端状态全在各自 SQLite（WAL），重开文件即恢复 |
| 重发同一动作只生效一次 | 实例 `applied_actions` 按 `actionId` 去重；重发只重新确认，不重复入队、不改状态 |
| 迟到动作不能覆盖后续结果 | 实例按 `seq` 拒绝不高于已应用序号的动作；发布端回退时把未投递的切换动作置为 `superseded` 不再发送，即使迟到送达也被实例拒绝 |
| 每次回退/切换每实例最多额外重新归类 32 条 | `work_log` 按 `(release, kind)` 计数，`drainQueue` 在写事务内按 `32 - 已完成` 裁剪，并发也不突破 |

## 启动与操作

### 1. 准备本地数据

```bash
npm run seed
# data/rules-v1.json、rules-v2.json、release-v2.json、instances.json（实例地址表）
# data/endpoints-inst-{a,b,c,d}.json（每个实例 40 条登记）
```

### 2. 启动目录实例（每实例一个进程、一个独立 SQLite 文件）

```bash
node --import tsx src/cli.ts instance --instance=inst-a --db=./run/inst-a.sqlite --port=9100
node --import tsx src/cli.ts instance --instance=inst-b --db=./run/inst-b.sqlite --port=9101
# 实例每 200ms 跑一个本地 worker 节拍消化重归类队列（不需要发布端在线）
```

实例 HTTP API（目录接口与之前一致）：

| 方法 路径 | 作用 |
| --- | --- |
| `POST /register`   `{id,address,labels}` | 端点登记 |
| `POST /labels`     `{id,labels}`         | 标签更新 |
| `POST /deregister` `{id}`                | 注销 |
| `GET  /groups?group=canary&limit=10`     | 单组查询，返回 `members`、`ruleVersion`、`snapshot`、`inspected` |
| `GET  /state` / `GET /endpoints`         | 实例状态（含动作去重/迟到计数）/ 端点列表 |
| `POST /actions`                          | 发布端动作投递入口（幂等应用 + 提交确认） |
| `GET  /release-work?release=<id>`        | 本实例上某发布的重归类进度与已应用动作 |
| `POST /worker/suspend`、`POST /worker/resume`、`POST /worker/tick` | 本进程 worker 控制 / 手动节拍 |
| `POST /admin/drop-acks`、`POST /admin/crash-on-apply` | 故障注入（演示确认丢失/应用后崩溃，仅内存） |

### 3. 发布端操作（`--db` 是发布端自己的文件；`--config` 指向实例地址表）

```bash
PUB="node --import tsx src/cli.ts publisher --db=./run/publisher.sqlite --config=data/instances.json"

$PUB add-rules data/rules-v1.json --note=初始规则   # 登记规则版本，生成 sync-rules 动作
$PUB tick                                           # 跑一轮投递（状态机推进 + 动作投递 + 确认落盘）
node --import tsx src/cli.ts demo-data --url=http://127.0.0.1:9100 data/endpoints-inst-a.json

$PUB release data/release-v2.json   # 提交新版规则 + 分批名单，创建发布
$PUB pause                          # 暂停（已放行批次可收尾，后续批次不放行）
$PUB resume                         # 继续
$PUB status                         # 查看批次进度（按实例确认状态）
$PUB tick [--n=10]                  # 手动推进投递
$PUB serve [--interval-ms=150]      # 常驻 dispatcher：自动投递/推进（强杀后重启本命令即可）
$PUB rollback                       # 回退（为已放行实例生成回退动作）
$PUB work-log                       # 逐实例拉取切换/回退重归类条数（上限各 32）
$PUB replay-action --instance=inst-a --kind=switch  # 重放旧动作（验证迟到动作不覆盖）
```

发布端命令大多是独立短进程，状态全在 `publisher.sqlite`；`serve` 是常驻进程，
被 `SIGKILL` 后重新启动即从 outbox 继续。`tick`/`serve` 支持 `--crash-after-acks=N`
（故障注入：记录 N 条确认后强杀自己，演示用）。

## 怎么查看批次进度

```bash
$PUB status
```

输出包含整体 `state`（`running` / `complete` / `reverted`）、`paused`、`currentBatch`、
每个批次的 `state`（`pending` / `active` / `done`），以及**每个目标实例的确认进度**
（`pending` 未放行 / `sent` 待确认 / `switched` 已确认切换 / `reverting` 待回退确认 /
`reverted` 已确认恢复）和投递尝试次数。`work-log` 给出每实例已完成的切换/回退重新归类条数。
实例侧 `GET /state` 返回当前生效规则版本、快照号与动作去重/迟到计数。

## 故障演示涵盖的场景（`npm run demo`）

1. 4 实例各自独立 SQLite 文件；发布端投递 sync-rules 后全部启用 v1；查询校验快照一致性与
   `inspected ≤ 返回 + 32`（含空组恰好 32），并打印 v1 分组结果。
2. **目标离线**：`SIGKILL` inst-b 后创建发布，第一批只有 inst-a 确认；inst-b 的动作留在
   outbox 等重发；后续批次（inst-c/inst-d）未放行。
3. **暂停 + 确认丢失**：暂停后 inst-b 重启但注入"应用切换后、应答前强杀自己"——实例已提交
   v2 而发布端收不到确认；发布端重发同一动作，实例去重（`duplicate`）后批次 0 收尾；
   暂停闸住批次 1 不放行。
4. **断联自治**：无任何发布端进程时，inst-b 本地 worker 把切换重归类消化到 32 条上限，
   inst-a 照常处理登记/标签/注销/查询。
5. **发布端强杀重启**：`publisher serve` 记录 1 条确认后被 `SIGKILL`，inst-d 的动作尚未投递；
   重启 `serve` 后从 outbox 继续，发布完成；持久化时间戳证明批次 1 放行不早于批次 0 收尾。
6. **回退**：发布端 `tick` 记录 2 条确认后被 `SIGKILL`（投递中途崩溃）；inst-c 注入"确认丢失"
   （提交后丢弃应答），inst-d 注入"应用后强杀自己"；发布端重启重发，实例去重确认，
   全部恢复 v1 且重发未重复入队；暂停期的目录变更保留；每实例回退重归类 ≤ 32。
7. **迟到动作**：重放已应用的 switch（去重 `duplicate`）；再构造"离线时放行、随即回退作废"
   的切换动作，实例上线后只收到回退，作废动作迟到送达被按序号拒绝（`stale`），两端状态不变。

## 设计说明

- **为什么各自一个 SQLite 文件**：发布端与实例是独立的故障域。每端把全部状态
  （发布端：状态机 + outbox + 序号；实例：目录 + 去重表 + 基准版本 + 队列）放进自己
  WAL 模式的 SQLite，任何进程重启后重开自己的文件即可继续，无需共享存储或 leader 选举。
- **为什么动作自包含规则内容**：switch/sync-rules 动作携带完整规则版本内容，
  实例无需额外的规则同步通道；rollback 以实例自己记录的发布前版本为准，
  发布端已知的基准版本与规则内容仅作兜底。
- **为什么按实例保序 + 队首阻塞**：同一实例的动作按 `seq` 顺序投递，前一个失败就等下轮，
  避免乱序应用；不同实例之间互不影响。配合每实例单调序号，迟到动作天然被识别。
- **确认即提交**：实例在单个写事务里完成动作应用并落盘后才应答；发布端收到确认后
  在同一个写事务里更新动作与实例进度。确认在传输中丢失或任一端崩溃，
  最坏结果只是重发一次，而重发被去重。
- **重新归类预算**：切换/回退各有独立的每实例 32 条预算，靠 `work_log` 计数在事务内裁剪，
  多进程并发 `drainQueue` 总数也严格不超过 32；预算耗尽后残留项保留，
  由后续节拍或重启后的进程继续（不再计入额外归类）。

# 本地服务发现目录（分批规则发布 / 暂停 / 回退 / 崩溃恢复）

多个独立的目录实例，各自处理端点**登记、标签更新、注销**；操作者把**新版分组规则和分批名单**
提交给发布端，按批次灰度启用。规则按数组顺序优先匹配，端点归入**第一条命中**规则的组，
全部未命中进入 `default` 默认组。全部状态持久化在一个 SQLite 文件里，发布端和目录实例
被 `SIGKILL` 强杀后重启都能接着工作。

## 一条命令验证

```bash
npm install          # 依赖安装时间不计入 80 秒
./run-demo.sh        # 或 npm run demo；80 秒硬上限，实测约 5 秒
```

脚本会输出每一步的可读结果、每个 `[PASS]/[FAIL]` 检查、**每次查询检查的登记数**
（`inspected`）和**每次回退额外重新归类的登记数**（每实例 `rollback=32`），并在最后打印墙钟耗时。

- 单元测试（含并发 drain 不突破 32 上限）：`npm test`
- 类型检查 / 构建：`npm run typecheck` / `npm run build`

要求 Node.js ≥ 22（使用内置的 `node:sqlite`，无需原生编译）。

## 目录结构

```
src/
  types.ts          公共类型
  rules.ts          规则优先匹配、默认组归类、规则校验
  db.ts             SQLite 持久化层：目录操作 + 发布状态机 + 重归类队列（核心）
  server.ts         目录实例 HTTP 服务 + 后台 worker 节拍
  cli.ts            进程入口：instance（实例）/ publisher（发布端命令）/ demo-data（灌数据）
  seed-data.ts      生成本地端点数据和规则文件到 data/
  demo.ts           故障演示编排（起进程、强杀重启、暂停/继续/回退、断言）
  directory.test.ts node:test 单元测试
data/               生成的本地数据（规则 v1/v2、4 个实例各 40 条端点、发布名单）
run/                运行期 SQLite 文件（演示每次重建，已 gitignore）
```

## 数据模型与关键约束如何落地

| 需求 | 实现 |
| --- | --- |
| 规则按优先级、首条命中、否则默认组 | `src/rules.ts` 的 `matchRule` 顺序扫描；未命中返回 `null`，`classify` 归入 `default` |
| 查询成员与规则版本属同一份已提交状态 | `queryGroup` 在单个 `BEGIN…COMMIT` 只读事务内同时读取 `dir_state.active_rule_version`、规则与端点，WAL 保证读到一致快照；返回里带 `snapshot` 序号 |
| 每次查询最多检查 `返回条数 + 32` 条登记 | 按 `seq` 顺序扫描，命中组计入返回，非命中计数；`inspected - returned == 32` 或收满 `limit` 即停（空组查询恰好检查 32 条） |
| 每实例独立处理登记/标签/注销 | 端点表按 `(instance_id, endpoint_id)` 主键，每次操作独立写事务并追加一条 `snapshot_log`，确认即落盘 |
| 等当前批所有实例**实际启用**新版再下一批 | 发布状态机：实例 `pending→active→switched`（`switched` 仅在规则版本已切换的同一事务写入）；当前批全部 `switched` 且批次收尾后才激活下一批，`release_batches` 留 `activated_at/done_at` 时间戳 |
| 暂停后当前批可收尾、后续批次不启动 | `releases.paused` 持久化；暂停态 worker 只对当前批已 `switched` 实例 `drainQueue`，不激活新实例/新批次 |
| 完成后、下次发布前可回退 | `rollback` 把每个已切换实例的 `active_rule_version` 恢复为该实例记录的 `base_version`；端点表不动，期间确认的登记/标签/注销继续有效 |
| 每次回退每实例最多额外重新归类 32 条 | 回退入独立 `rollback` 队列；`work_log` 按 `(release, instance, kind)` 计数，`drainQueue` 在写事务内按 `32 - 已完成` 裁剪，多进程并发也不突破 |
| 强杀重启后接着发布/回退，保留暂停态与已确认变更 | 所有状态都在 SQLite（WAL），内存中无可变发布状态；任意重启的实例 worker 重新跑 `tick()` 即可从断点继续；暂停标志在库里 |

`work_queue` 是重新归类工作队列（`switch`/`rollback` 两类，各自独立 32 条预算）。
切换与回退的**规则版本切换是即时生效的**，队列记录的是受影响登记的重新归类处理，
预算耗尽后剩余项保留为 `pending`，由后续节拍或重启后的进程继续；回退时未完成的
`switch` 队列会标记 `cancelled`，不与回退预算混算。

## 启动与操作

### 1. 准备本地数据

```bash
npm run seed
# data/rules-v1.json、rules-v2.json、release-v2.json
# data/endpoints-inst-{a,b,c,d}.json（每个实例 40 条登记）
```

### 2. 启动目录实例（每个实例一个进程，共享同一 SQLite 文件）

```bash
DB=./run/directory.sqlite
node --import tsx src/cli.ts instance --instance=inst-a --db=$DB --port=9100
node --import tsx src/cli.ts instance --instance=inst-b --db=$DB --port=9101
# 实例每 200ms 跑一个 worker 节拍推进发布；也可用 publisher tick 手动驱动
```

实例 HTTP API：

| 方法 路径 | 作用 |
| --- | --- |
| `POST /register`   `{id,address,labels}` | 端点登记 |
| `POST /labels`     `{id,labels}`         | 标签更新 |
| `POST /deregister` `{id}`                | 注销 |
| `GET  /groups?group=canary&limit=10`     | 单组查询，返回 `members`、`ruleVersion`、`snapshot`、`inspected` |
| `GET  /state` / `GET /endpoints`         | 实例状态 / 端点列表 |
| `POST /worker/suspend`、`POST /worker/resume` | 挂起/恢复本进程定时器 worker（只影响本进程节拍，发布状态仍由 SQLite 决定） |
| `POST /worker/tick` | 手动执行一个确定性节拍（不依赖定时器），返回动作如 `activated:inst-a` / `paused` / `complete` |

查询响应示例：

```json
{
  "group": "canary",
  "ruleVersion": 2,
  "snapshot": 166,
  "inspected": 16,
  "members": [ { "endpointId": "inst-c-ep-02", "address": "...", "labels": {...}, "matchedRule": "v2-canary" } ]
}
```

### 3. 发布端操作（每次命令是独立短进程，状态全在 SQLite）

```bash
# 提交初始规则版本
node --import tsx src/cli.ts publisher --db=$DB add-rules data/rules-v1.json --note=初始规则

# 灌入端点数据（独立短进程）
node --import tsx src/cli.ts demo-data --db=$DB --instance=inst-a data/endpoints-inst-a.json

# 提交新版规则 + 分批名单，创建发布（名单格式见 data/release-v2.json）
node --import tsx src/cli.ts publisher --db=$DB release data/release-v2.json

node --import tsx src/cli.ts publisher --db=$DB pause      # 暂停（当前批可收尾）
node --import tsx src/cli.ts publisher --db=$DB resume     # 继续
node --import tsx src/cli.ts publisher --db=$DB status     # 查看批次进度
node --import tsx src/cli.ts publisher --db=$DB tick       # 手动推进一个节拍（--n=10 推进多次）
node --import tsx src/cli.ts publisher --db=$DB rollback   # 回退（--initial-drain=N 可模拟中途被杀）
node --import tsx src/cli.ts publisher --db=$DB work-log   # 查看每实例 switch/rollback 重新归类条数
```

## 怎么查看批次进度

```bash
node --import tsx src/cli.ts publisher --db=./run/directory.sqlite status
```

输出包含整体 `state`（`running` / `complete` / `reverted`）、`paused`、`currentBatch`
以及每个批次的 `state`（`pending` / `active` / `done`）和实例名单。
`work-log` 给出每个实例已完成的切换/回退重新归类条数（上限各 32）。
实例侧 `GET /state` 返回当前生效规则版本与最近快照号。

## 故障演示涵盖的场景（`npm run demo`）

为避免“暂停命令与并行 worker 节拍”之间的时序竞态让断言变得不稳定，演示把实例定时器
worker 挂起，改用 `POST /worker/tick` 的**确定性手动节拍**驱动发布；步骤 9、13 再分别
恢复/重启真实定时器 worker 验证自动模式。下面每一条都有对应 `[PASS]` 断言。

1. 4 实例各 40 条登记，发布前查询校验快照一致性与 `inspected ≤ 返回 + 32`（含空组恰好 32）。
2. 挂起 worker 后提交 v2 与两批名单，确认无实例偷跑；暂停态手动 tick 空转、不激活任何实例。
3. 恢复后对 inst-a 手动 tick 一次 → 仅 inst-a 启用 v2，随即再暂停：inst-b 与第二批保持 v1，当前批队列仍收尾。
4. 暂停期间做登记/标签更新/注销。
5. `SIGKILL` 强杀 inst-b 再以同一 DB 重启：暂停态保留、未被激活；随后继续发布。
6. 手动节拍推进到完成，用 `activated_at/done_at` 持久化时间戳证明第二批激活不早于第一批收尾；发布端独立连接重开验证状态恢复；再恢复定时器 worker 复核自动模式。
7. 完成后查询校验成员与 v2 规则同快照。
8. 回退时挂起 worker、每实例先只处理 10 条（`--initial-drain=10`，模拟发布端中途被强杀），版本立即恢复 v1 且期间变更仍有效。
9. 强杀前确认 inst-d 残留 10 条，`SIGKILL` 强杀后重启，由新进程的真实 worker 自动消化到 32 条硬上限；所有实例最终 `rollback ≤ 32`。

## 设计说明

- **为什么用一个 SQLite 文件**：实例与发布端都可能被强杀。把发布状态机、批次名单、
  实例基准版本、重归类队列、暂停标志全部放进 WAL 模式的 SQLite，任何进程重启后
  重新跑 `tick()` 就能恢复，无需 leader 选举或内存协调。写事务用 `BEGIN IMMEDIATE`
  串行化，观察者可用 `new DirectoryDB(path, true)` 只读连接，避免与实例争写锁。
- **为什么 worker 有挂起开关**：多个实例并行跑节拍时，暂停命令落地前可能已激活多个实例。
  挂起只影响本进程节拍（不持久化、不改变正确性），让演示能确定性地观察“暂停后不启动新实例”；
  真实部署中暂停由库里的 `paused` 标志保证，节拍间隔调小即可，不依赖该开关。
- **重新归类预算**：切换/回退各有独立的每实例 32 条预算，靠 `work_log` 计数在事务内裁剪，
  因此即使多个进程并发 `drainQueue`，总数也严格不超过 32。

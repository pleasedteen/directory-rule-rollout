# 本地服务发现目录（目标实例自确认的分批规则发布 / 暂停 / 回退 / 旧库升级 / 崩溃恢复）

多个独立的目录实例，各自处理端点**登记、标签更新、注销**；操作者把**新版分组规则和分批名单**
提交给发布端，按批次灰度启用。规则按数组顺序优先匹配，端点归入**第一条命中**规则的组，
全部未命中进入 `default` 默认组。全部状态持久化在一个 SQLite 文件里，发布端、控制端
常驻进程和目录实例被 `SIGKILL` 强杀后重启都能接着工作。

**核心协议（本次改造）**：一次规则切换是否生效，只能由**目标实例自己**确认——
目标实例进程在自己的写事务里把本实例 `dir_state.active_rule_version` 切到目标版本，
并写入一条带派发栅栏令牌的 `instance_confirmations`；发布端（publisher/controller）
只做批次栅栏（放行/收尾/暂停闸门），**不写任何实例版本、不能代任何实例确认**；
其他实例的节拍只读取/处理自己的记录，也不能代确认。

## 一条离线命令验证四个指定结果（80 秒内，实测约 4 秒）

```bash
npm install          # 依赖安装时间不计入 80 秒
./run-offline.sh     # 或 npm run offline；等价于 timeout 80 node --import tsx src/offline-demo.ts
```

该命令全程只访问 `127.0.0.1` 与本地 SQLite/文件，不访问网络，依次输出并断言：

| 场景 | 输出中的结果块 | 验证内容 |
| --- | --- | --- |
| 离线等待 | `▶ 结果【离线等待】通过` | 控制端常驻进程被 `SIGKILL` 离线；已放行的单批两个实例仍凭各自 worker 完成 v2 自确认；发布端/其他实例无法代确认；控制端恢复后一个节拍收尾 `complete` |
| 暂停收尾 | `▶ 结果【暂停收尾】通过` | 暂停后已放行的第一批 a/b 仍自行确认并把 switch 队列收尾到 32；第一批 `done` 后第二批保持 `pending`；`resume` 且第一批确认齐全后才放行 c/d 并完成 |
| 旧库确认 | `▶ 结果【旧库确认】通过` | 用旧 schema 构造的库升级：生效版本（inst-a=v2、其余=v1）、`paused=1`、20 条端点与快照全部保留；旧 `switched/active` 记录降级为 `dispatched+legacy`，必须经对应实例重新自确认后才放行第二批 |
| 强杀恢复 | `▶ 结果【强杀恢复】通过` | 实例在自确认事务提交后、响应前被注入 `SIGKILL`（控制端尚未聚合）；重启后确认不重复（仅 1 条）、版本保留 v2，新进程 worker 把重新归类续到 32 硬上限，控制端随后收尾 |

另有附加检查 `▶ 附加栅栏检查通过`：强制两轮发布 `created_at` 完全相同，
`round_seq` 仍把 `latestRelease` 指向第二轮；上一轮的迟到/错误栅栏令牌被拒（`stale-fence`），
重放上一轮确认只返回 `already-confirmed` 且不重放版本写入；两轮 `work_log/队列` 按
`release_id` 隔离。每个检查都打印 `[PASS]/[FAIL]`，末尾有汇总表与墙钟耗时，
任一断言失败或超过 80 秒则退出码非 0。

## 完整回归演示与测试

```bash
./run-demo.sh        # 或 npm run demo；80 秒硬上限，实测约 4 秒，45 项 [PASS]
npm test             # node:test 单元测试（13 项，含并发 drain 32 上限、自确认栅栏、旧库迁移、同时间戳轮次隔离）
npm run typecheck    # 类型检查
npm run build        # 构建到 dist/
```

`run-demo.sh` 在离线四场景之外还覆盖：发布前快照一致性与 `inspected ≤ 返回 + 32`
（含空组恰好 32）、暂停期登记/改标签/注销在回退后仍有效、强杀未放行实例重启保留栅栏、
批次 `activated_at/done_at` 先后证据、发布端独立连接重开、回退 `--initial-drain=10`
模拟中途被杀、强杀 inst-d 后真实定时器 worker 把回退队列消化到 32。

要求 Node.js ≥ 22（使用内置的 `node:sqlite`，无需原生编译）。

## 目录结构

```
src/
  types.ts            公共类型（批次/实例状态、自确认结果与审计）
  rules.ts            规则优先匹配、默认组归类、规则校验
  db.ts               SQLite 持久化层：目录操作 + 发布栅栏状态机 + 实例自确认 + 重归类队列 + 旧库迁移（核心）
  legacy-fixture.ts   构造 schema-v1 旧库（旧表结构 + 生效版本/暂停态/目录数据/进行中旧切换记录）
  server.ts           目录实例 HTTP 服务 + 仅驱动本实例的后台 worker 节拍 + 强杀注入钩子
  cli.ts              进程入口：instance（实例）/ controller（控制端常驻节拍）/ publisher（发布端命令）/ demo-data
  seed-data.ts        生成本地端点数据和规则文件到 data/
  demo.ts             完整故障演示编排（起进程、强杀重启、暂停/继续/回退、断言）
  offline-demo.ts     一条离线命令的四场景 + 同时间戳栅栏验证
  directory.test.ts   node:test 单元测试
data/                 生成的本地数据（规则 v1/v2、4 个实例各 40 条端点、发布名单）
run/                  运行期 SQLite 文件（演示每次重建，已 gitignore）；离线场景在 run/offline/
run-demo.sh           完整演示入口（timeout 80）
run-offline.sh        离线四场景入口（timeout 80，即题目要求的一条命令）
```

## 数据模型与关键约束如何落地

| 需求 | 实现 |
| --- | --- |
| 规则按优先级、首条命中、否则默认组 | `src/rules.ts` 的 `matchRule` 顺序扫描；未命中返回 `null`，`classify` 归入 `default` |
| 查询成员与规则版本属同一份已提交状态 | `queryGroup` 在单个 `BEGIN…COMMIT` 只读事务内同时读取 `dir_state.active_rule_version`、规则与端点，WAL 保证读到一致快照；返回里带 `snapshot` 序号 |
| 每次查询最多检查 `返回条数 + 32` 条登记 | 按 `seq` 顺序扫描，命中组计入返回，非命中计数；`inspected - returned == 32` 或收满 `limit` 即停（空组查询恰好检查 32 条） |
| 每实例独立处理登记/标签/注销 | 端点表按 `(instance_id, endpoint_id)` 主键，每次操作独立写事务并追加一条 `snapshot_log`，确认即落盘 |
| **目标实例自己确认实际生效版本，发布端/其他实例不能代确认** | 批次放行时为每个实例生成唯一 `assignment_token`，记录置 `dispatched`；只有实例进程的 `/worker/tick` 与定时器调用 `db.confirmOwnPending(本实例ID)`，在同一写事务内把本实例 `dir_state` 切到目标版本、复核读后版本==目标、插入 `instance_confirmations(confirmed_by=本实例)` 并把记录置 `confirmed`。`publisher tick`/`controller` 只跑 `controllerTickLocked` 栅栏，代码路径上不触碰 `dir_state` 与确认表；其他实例以自己的 ID 查询，查不到也写不到别人的派发 |
| 控制端离线 / 暂停时已放行批次仍可收尾 | 实例自确认不看 `paused`、不依赖控制端进程（状态全在 SQLite）；控制端节拍对 `released` 批次只数 `confirmed`，齐了就写 `done_at` 收尾——暂停也允许收尾当前批 |
| 下一批要等本批确认齐全且发布未暂停才放行 | `controllerTickLocked`：当前批 `confirmed/total` 不齐 → `waiting-confirm:c/t`；齐了先 `closeBatchLocked`；存在下一批时若 `paused=1` 返回 `batch-done-paused:<i>` 且不生成下一批令牌；`resume` 后才 `releaseBatchLocked` 把下一批置 `released` |
| 收尾后按现有窗口继续或回退 | 继续：恢复暂停后控制端放行后续批次直至 `complete`；回退：`publisher rollback` 把每个 `confirmed` 实例恢复为该实例记录的 `base_version`，端点表不动，期间确认的登记/标签/注销继续有效；回退队列独立 32 预算 |
| 旧库升级保留生效版本/暂停/已确认目录数据 | 构造函数先建表再 `migrateSchema()`（`meta.schema_version` 标记，幂等）：只 `ADD COLUMN`/建 `instance_confirmations` 新表，不改写 `dir_state`、`releases.paused`、`endpoints`、`snapshot_log`；为旧发布按 `rowid` 补单调 `round_seq` 与 `fence_token` |
| 进行中的旧切换记录须经对应实例确认才可用于放行 | 迁移把仍在 `running` 的旧发布里 `state IN ('active','switched')` 的实例记录一律降级为 `dispatched + legacy=1` 并补发 `assignment_token`；旧代码代写的 `switched` 不被新栅栏信任，控制端计数时只认 `confirmed`，必须由对应实例的新 worker 走自确认（旧记录里 `dir_state` 已是目标版本时，实例核验实际生效版本后直接确认，`observed_version=target`） |
| 实例提交后控制端没看到就被强杀，重启从已确认进度继续 | 确认、版本切换、入队在同一事务提交；`InstanceServer` 支持 `SD_CRASH_AFTER_CONFIRM=1` 在确认返回后立即 `SIGKILL`（离线场景 4 用它制造“提交即被杀”）。重启后 `confirmOwnPending` 读到 `confirmed` 直接返回 `already-confirmed`，不重复确认、不重放版本；队列由新进程 `drainOwnQueues` 续消化；`instance_confirmations` 主键 `(release_id, instance_id)` 保证只有一条 |
| 两轮发布时间相同也不受上一轮迟到操作影响 | 每发布有单调 `round_seq`（`createRelease` 取 `MAX(round_seq)+1`，迁移按物理顺序回填），`latestRelease` 按 `round_seq DESC, rowid DESC` 排序，不依赖 `created_at`；每派发有独立栅栏令牌，`submitConfirmation` 校验令牌一致，迟到/旧令牌返回 `rejected:stale-fence`；所有队列/日志按 `release_id` 隔离 |
| 每实例回退/切换最多额外重新归类 32 条 | `work_log` 按 `(release, instance, kind)` 计数，`drainQueue` 在写事务内按 `32 - 已完成` 裁剪，多进程并发也不突破 |

`work_queue` 是重新归类工作队列（`switch`/`rollback` 两类，各自独立 32 条预算）。
切换与回退的**规则版本切换是即时生效的**，队列记录的是受影响登记的重新归类处理；
预算耗尽后剩余项保留为 `pending`（按设计不再额外归类），已完成的 `work_log` 计数是硬上限。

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
# 实例每 200ms 跑一个【本实例】worker 节拍：自确认 + 消化自己的队列
# 环境变量 SD_WORKER_SUSPENDED=1 启动即挂起定时器；SD_CRASH_AFTER_CONFIRM=1 为强杀注入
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
| `POST /worker/tick` | 手动执行一个**本实例**确定性节拍（先自确认自己的派发，再消化自己的队列），返回 `confirmed:<release>@v<n>|drain<k>` / `confirmed-idle` / `idle` |

### 3. 控制端与发布端命令（每次命令是独立短进程，状态全在 SQLite）

```bash
# 提交初始规则版本
node --import tsx src/cli.ts publisher --db=$DB add-rules data/rules-v1.json --note=初始规则

# 灌入端点数据（独立短进程）
node --import tsx src/cli.ts demo-data --db=$DB --instance=inst-a data/endpoints-inst-a.json

# 提交新版规则 + 分批名单，创建发布（名单格式见 data/release-v2.json）
node --import tsx src/cli.ts publisher --db=$DB release data/release-v2.json

# 控制端栅栏节拍（可手动多次；生产中用常驻 controller 进程每 200ms 跑一次）
node --import tsx src/cli.ts publisher --db=$DB tick          # 动作：paused / released:batch<i>
                                                             #       waiting-confirm:c/t / batch-done-paused:i / complete
node --import tsx src/cli.ts controller --db=$DB --interval=200   # 常驻控制端（可被 SIGKILL，离线场景即杀它）

node --import tsx src/cli.ts publisher --db=$DB pause      # 暂停（当前已放行批可收尾，下一批不放开）
node --import tsx src/cli.ts publisher --db=$DB resume        # 继续
node --import tsx src/cli.ts publisher --db=$DB status       # 批次/每实例状态、roundSeq、令牌、确认版本
node --import tsx src/cli.ts publisher --db=$DB confirmations      # 目标实例自确认审计（confirmed_by 必须等于实例本人）
node --import tsx src/cli.ts publisher --db=$DB rollback    # 回退（--initial-drain=N 可模拟中途被杀）
node --import tsx src/cli.ts publisher --db=$DB work-log   # 每实例 switch/rollback 重新归类条数（上限各 32）
```

典型推进顺序：`publisher release` →（未暂停时）`publisher tick` 放行第一批 →
各目标实例自己的 worker/`POST /worker/tick` 自确认 → `publisher tick` 见确认齐全收尾并放行下一批
（暂停时只收尾不放行）→ 全部批次 `complete`。

## 故障演示涵盖的场景

- `npm run demo`（`src/demo.ts`，确定性手动节拍为主，步骤 12/16 再用真实定时器验证自动模式）：
  发布前预算与快照一致性；暂停态控制端不放行、实例空转；恢复后控制端只放行不代切；
  inst-a 自确认后重复节拍幂等且不能代 inst-b；暂停中 inst-b 自行确认收尾；
  暂停期目录变更；强杀未放行的 inst-c 重启保留暂停与 pending 栅栏；
  栅栏推进 + 批次时间戳 + 发布端连接重开 + 4 条本人确认审计；完成后查询；
  回退首批 10 条与目录数据保留；强杀 inst-d 后新进程自动消化回退队列到 32。
- `npm run offline`（`src/offline-demo.ts`，题目要求的一条离线命令）：
  **离线等待 / 暂停收尾 / 旧库确认 / 强杀恢复** 四个结果块 + 同时间戳两轮栅栏附加检查。

## 设计说明

- **为什么确认权必须在目标实例**：旧实现里任意进程的全局 `tick()` 都能把某个实例的
  `dir_state` 直接改成目标版本并把记录写成 `switched`——发布端和别的实例事实上可以代它确认，
  无法证明“目标实例真的启用了该版本”。新协议把“应用版本 + 核验读后版本 + 写自确认 + 入队”
  放进目标实例进程的同一个写事务；控制端状态机只依据 `instance_confirmations`/`confirmed`
  做批次栅栏。共享 SQLite 只是本演示的部署形态；在真实多机部署里，`confirmOwnPending`
  对应的就是实例本地应用规则后向控制端提交的带栅栏确认，语义不变。
- **为什么用一个 SQLite 文件**：实例与发布端都可能被强杀。发布状态机、批次名单、
  实例基准版本、派发令牌、自确认审计、重归类队列、暂停标志全部在 WAL 模式的 SQLite，
  任何进程重启后重新跑自己的节拍即可恢复，无需 leader 选举或内存协调。写事务用
  `BEGIN IMMEDIATE` 串行化；观察者用 `new DirectoryDB(path, true)` 只读连接，
  WAL 下读写互不阻塞。
- **为什么编排/观察者用只读连接**：离线/主演示脚本自身不持有长期写连接，所有状态写入都来自
  短生命周期 CLI 与实例进程，避免编排进程与被编排进程之间的写连接长持；这也最贴近
  “控制端离线、实例独立推进”的故障模型。
- **为什么 worker 有挂起开关与崩溃注入**：多个实例并行跑节拍时，暂停命令落地前可能已有
  节拍推进；挂起只影响本进程节拍（不持久化、不改变正确性），让演示能确定性观察
  暂停/栅栏语义。`SD_CRASH_AFTER_CONFIRM=1` 把强杀点精确放在确认事务提交之后，
  用于验证“提交即持久化、重启从已确认进度继续”。真实部署中暂停由库里的 `paused`
  标志与实例自确认协议保证，节拍间隔调小即可，不依赖这些测试开关。
- **栅栏与轮次**：`round_seq` 单调、`created_at` 可能相同；每派发令牌唯一且随确认校验；
  旧轮次的迟到确认/队列操作在状态机里被令牌与 `release_id` 双重隔离。
- **重新归类预算**：切换/回退各有独立的每实例 32 条预算，靠 `work_log` 计数在事务内裁剪，
  因此即使多个进程并发 `drainQueue`，总数也严格不超过 32。

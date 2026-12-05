# 本地服务发现目录（分批规则发布 / 暂停 / 回退 / 崩溃恢复）

多个独立的目录实例，各自处理端点**登记、标签更新、注销**；操作者把**新版分组规则和分批名单**
提交给发布端，按批次灰度启用。规则按数组顺序优先匹配，端点归入**第一条命中**规则的组，
全部未命中进入 `default` 默认组。

系统支持两种部署模式（`--mode` 选择，默认 `shared`）：

- **共享库模式（shared）**：发布端与所有实例共用同一个 SQLite 文件。全部状态持久化在一个
  文件里，发布端和目录实例被 `SIGKILL` 强杀后重启都能接着工作。
- **独立部署模式（standalone）**：发布端和每个实例**各用自己的 SQLite 文件**，靠
  「命令 + 回执」协议同步。发布端失联时实例照常对外服务（本地生效规则、本地快照），
  回执丢失/进程重启后靠幂等重发恢复一致。

## 一条命令验证

```bash
npm install                    # 依赖安装时间不计入 80 秒
./run-demo.sh                  # 共享库模式演示；80 秒硬上限，实测约 4 秒
./run-standalone-demo.sh       # 独立部署模式演示（断连/批次等待/回退）；实测约 6 秒
```

两个脚本都会输出每一步的可读结果、每个 `[PASS]/[FAIL]` 检查、**每次查询检查的登记数**
（`inspected`）和**每次回退额外重新归类的登记数**（每实例 `rollback=32`），并在最后打印墙钟耗时。

- 单元测试（含并发 drain 不突破 32 上限、独立模式命令幂等与回退防护）：`npm test`
- 类型检查 / 构建：`npm run typecheck` / `npm run build`

要求 Node.js ≥ 22（使用内置的 `node:sqlite`，无需原生编译）。

## 目录结构

```
src/
  types.ts               公共类型（含独立部署的命令/回执协议类型）
  rules.ts               规则优先匹配、默认组归类、规则校验
  db.ts                  共享库模式：目录操作 + 发布状态机 + 重归类队列
  standalone-db.ts       独立部署模式：实例本地库（收件箱幂等）+ 发布端库（确认进度）
  standalone-publisher.ts 独立部署模式：发布端回合推进（发命令/收回执/批次栅栏/回退）
  server.ts              目录实例 HTTP 服务（两种模式共用，DirectoryOps 抽象 + /admin 挂载点）
  standalone-server.ts   独立部署模式实例的 /admin 处理器（规则同步、命令应用、回执丢失演示钩子）
  cli.ts                 进程入口：instance / publisher / demo-data（--mode=shared|standalone）
  seed-data.ts           生成本地端点数据和规则文件到 data/
  demo.ts                共享库模式故障演示编排
  demo-standalone.ts     独立部署模式演示编排（断连/批次等待/回退/重启续跑）
  directory.test.ts      共享库模式单元测试
  standalone.test.ts     独立部署模式单元测试
data/                    生成的本地数据（规则 v1/v2、4 个实例各 40 条端点、发布名单）
run/                     运行期 SQLite 文件（演示每次重建，已 gitignore）
```

## 数据模型与关键约束如何落地（共享库模式）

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

## 独立部署模式（standalone）：断连仍可服务

共享库模式要求所有进程都能访问同一个 SQLite 文件；一旦发布端（或共享存储）失联，
目录的发布协调能力就受损。独立部署模式把状态拆开：**发布端一个 SQLite 文件，每个实例
各一个 SQLite 文件**，实例的目录数据（端点、规则副本、快照、重归类队列）全部在本地，
发布端失联时实例照常处理登记/改标/注销，并按**本地生效规则**返回**同一快照**的成员和版本。

### 同步协议：命令 + 回执

```
发布端 PublisherDB（publisher.sqlite）          实例 InstanceLocalDB（inst-x.sqlite）
releases / release_batches /                    endpoints / rule_versions(副本) /
release_instances(每实例确认进度)      ──────►   dir_state / snapshot_log /
instances(名册+地址)                    命令     inbox(命令去重) / work_queue
        ◄────── 回执 {effectiveVersion, snapshot}
```

- 发布端每个**回合**（`tick` 或 `run` 守护循环）读取库中状态，向当前批未确认实例
  发送 `switch` 命令（自带目标版本完整规则）；实例在**一个写事务**里落规则、切版本、
  入重归类队列、提交快照、登记收件箱，然后返回回执。
- **回执丢失/进程被杀**：命令发出前发布端先在库里登记尝试次数，没收到回执就下回合重发；
  实例收件箱按 `(releaseId, kind)` 去重，重复命令返回**首次持久化的同一回执**
  （重复确认结果一致），不会重复生效。
- **暂停**：暂停态回合只重试已发出的命令（已开批可以收尾），不首发新命令、不激活新批次；
  恢复发布后仍要等当前批**所有实例确认**新版生效才开下一批（`release_batches` 时间戳为证）。
- **回退**：发布进入 `reverting`，凡切换命令曾发出过的实例都必须确认其**各自的发布前
  版本**（`release_instances.base_version`）已生效，全部确认后才进入 `reverted` 终态；
  期间实例上的登记/改标/注销继续有效（端点表不动）。
- **迟到的切换不能覆盖已完成的回退**：实例收件箱里该发布已有 `rollback` 记录时，
  同发布的 `switch` 命令一律拒绝（返回当前真实生效版本），发布端进入 `reverted` 后
  也不会再发切换命令。

### 一条命令验证（断连 / 批次等待 / 回退）

```bash
./run-standalone-demo.sh     # 或 npm run demo:standalone；80 秒硬上限，实测约 6 秒
```

演示覆盖（每条都有 `[PASS]` 断言）：发布端与 4 实例各自持有独立 SQLite 文件；发布端失联时
登记/改标/注销/查询照常且成员与版本同快照；回执丢失后实例已生效而发布端未确认、暂停态
重试收尾拿回**同一快照**的回执；暂停不首发、不开新批；强杀实例与发布端守护进程后批次
停在原地等待，双双重启后断点续跑到完成（批次栅栏时间戳）；回退等待已切换实例逐一确认
（`reverting`→`reverted`）；回退期间目录变更继续有效；迟到的切换请求被拒绝且不覆盖
回退终态；强杀实例重启后残留回退队列由新进程消化到 32 条硬上限。

### 独立部署模式启动方式

```bash
PUB=./run/standalone/publisher.sqlite
# 1. 发布端写规则、登记实例名册、同步规则（每个命令都是独立短进程）
node --import tsx src/cli.ts publisher --mode=standalone --db=$PUB add-rules data/rules-v1.json
node --import tsx src/cli.ts publisher --mode=standalone --db=$PUB add-instance --instance=inst-a --url=http://127.0.0.1:9200
# 2. 启动实例（各自独立的 SQLite 文件）
node --import tsx src/cli.ts instance --mode=standalone --instance=inst-a --db=./run/standalone/inst-a.sqlite --port=9200
# 3. 同步规则 → 灌数据（走实例 HTTP API）→ 创建发布
node --import tsx src/cli.ts publisher --mode=standalone --db=$PUB sync-rules
node --import tsx src/cli.ts demo-data --mode=standalone --instance=inst-a --url=http://127.0.0.1:9200 data/endpoints-inst-a.json
node --import tsx src/cli.ts publisher --mode=standalone --db=$PUB release data/release-v2.json
# 4. 推进：手动回合，或常驻守护循环（可随时 SIGKILL，重跑即续）
node --import tsx src/cli.ts publisher --mode=standalone --db=$PUB tick --n=3
node --import tsx src/cli.ts publisher --mode=standalone --db=$PUB run --interval=200
# 5. 暂停 / 继续 / 状态 / 回退（status、instances 为只读命令，守护进程运行期间也可调用）
node --import tsx src/cli.ts publisher --mode=standalone --db=$PUB pause
node --import tsx src/cli.ts publisher --mode=standalone --db=$PUB rollback --max-commands=2
```

实例侧在共享 API 之外多出 `/admin/*`：`POST /admin/sync-rules`（规则同步）、
`POST /admin/command`（切换/回退命令，幂等）、`GET /admin/inbox`（收件箱）、
`POST /admin/drop-receipts`（演示钩子：生效后断开连接模拟回执丢失）。

### 独立部署模式的文件纪律

每个 SQLite 文件同一时刻只由其**专属进程**读写：实例库只有实例进程写（灌数据走 HTTP
API，不从旁路打开它的文件），发布端库由串行的短命令或唯一的守护进程写；其他进程一律
用**只读连接**观察（WAL 下读写互不阻塞）。这样即使在不支持跨进程 POSIX 锁的挂载
（如某些 virtiofs/网络盘）上，也不会出现共享 WAL 被旁路连接误删、写入进入孤儿 inode
的问题——这正是独立部署模式相比共享库模式在存储上的额外韧性。

## 启动与操作（共享库模式）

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

## 故障演示涵盖的场景（`npm run demo`，共享库模式）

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

- **为什么共享库模式用一个 SQLite 文件**：实例与发布端都可能被强杀。把发布状态机、批次名单、
  实例基准版本、重归类队列、暂停标志全部放进 WAL 模式的 SQLite，任何进程重启后
  重新跑 `tick()` 就能恢复，无需 leader 选举或内存协调。写事务用 `BEGIN IMMEDIATE`
  串行化，观察者可用 `new DirectoryDB(path, true)` 只读连接，避免与实例争写锁。
- **为什么独立部署模式拆成多个 SQLite 文件**：发布端失联（进程崩溃、网络分区、共享存储
  不可用）时，实例的目录数据与规则副本都在本地，登记/改标/注销/查询完全自治；
  恢复后靠幂等命令重发对齐状态，不需要在实例间做任何选主或数据搬迁。
- **为什么 worker 有挂起开关**：多个实例并行跑节拍时，暂停命令落地前可能已激活多个实例。
  挂起只影响本进程节拍（不持久化、不改变正确性），让演示能确定性地观察“暂停后不启动新实例”；
  真实部署中暂停由库里的 `paused` 标志保证，节拍间隔调小即可，不依赖该开关。
- **重新归类预算**：切换/回退各有独立的每实例 32 条预算，靠 `work_log` 计数在事务内裁剪，
  因此即使多个进程并发 `drainQueue`，总数也严格不超过 32。

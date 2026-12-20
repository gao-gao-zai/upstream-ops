# UpstreamOps 分阶段重构

独立版和 NewAPI 集成版共用本仓库的业务逻辑。宿主仓库固定 Worker 提交。升级时先验证两种模式并发布可获取的 Ops 提交，再单独审查宿主的子模块指针变化。

## 第一批工作树

| 分支 | 写入范围 | 验收重点 |
| --- | --- | --- |
| `refactor/integration-1219` | 集成、打包回归与文档 | 合并各分支后跑全量测试，核对两种资源路径及认证边界 |
| `refactor/runtime-1219` | `cmd/server` 启动逻辑 | 单独验证独立运行、托管 Unix、网络桥接的配置组合及错误 |
| `refactor/logfeed-1219` | `backend/downstream/native_log_events*.go` | 写入、健康处理、ACK 顺序不变，重放安全，清理失败不阻断消费 |
| `refactor/health-1219` | 健康证据、评估和状态转移 | 用相同时间序列回放冷却、半开、恢复、过期和慢探测 |
| `fix/probe-retry-1219` | 主动探测记录与健康查询 | 一个目标每轮一个判定，重试保留实际消耗，共享探测不重复计费 |

工作树从同一基线创建。健康提取和重试修复分别触及 `service.go` 的不同函数，合并时先验收纯提取，再看计数变化。工作树隔离文件，不隔离 Git 引用和外部数据库。各分支用独立临时数据库、配置和任务目录。

## 回归步骤

1. 后端运行 `go test -count=1 ./...`。前端在 `frontend` 按锁文件执行 `npm ci`、`npm test` 和 `npm run typecheck`。
2. 在 Linux 宿主运行以下示例。每次构建会覆盖先前二进制，切换路径时重建前端。为防止独立版监听到真实网络，进程测试要求仅有回环接口的网络命名空间。示例依赖 Bash、PowerShell、iproute2 和创建命名空间的权限。

```bash
set -euo pipefail
out="$(mktemp -d)"
pwsh -NoProfile -File scripts/build-host.ps1 -Architecture amd64
cp host-dist/linux/amd64/upstream-ops "$out/standalone"
pwsh -NoProfile -File scripts/build-host.ps1 -Architecture amd64 -BasePath /upstreamops-app/
cp host-dist/linux/amd64/upstream-ops "$out/managed"
TEST_OPS_STANDALONE_BINARY="$out/standalone" TEST_OPS_MANAGED_BINARY="$out/managed" \
  unshare -n bash -ec 'ip link set lo up; go test -count=1 -v -run "^TestPackagedModes$" ./cmd/server'
```

3. 确认两个子用例均为 PASS。只在这条隔离命令设置两个环境变量。覆盖空库启动、内嵌资源、匿名访问拒绝、托管模式无公开 TCP 监听和正常退出。网络桥接的真实证书、宿主租约及生产数据不在本测试范围内。
4. 变更日志消费时，模拟保存、健康处理、ACK 与清理各阶段故障，并验证可重放性。计数变化用 `TestProbeRetriesOneHealthVerdict` 和 `TestSharedProbeRetriesOneVerdictPerTarget` 检查。旧观测行不能可靠区分重试，禁止按时间间隔猜测合并。

## 第二批工作树

四个工作树从同一集成提交开始，包含主线的探测重试修复。拆分不改数据库结构。合入集成分支后一起测试，单独决定发布范围。

| 分支 | 代码入口 | 约束 |
| --- | --- | --- |
| `refactor/feed-timing-1219` | `backend/downstream/native_log_events*.go` | 先保存，再写健康记录，成功后才 ACK。清理失败不阻断下一页 |
| `refactor/health-store-1219` | `backend/storage/health_observations.go`、`health_probe_usage.go` | 健康查询在计数和分页前排除重试。消费保留物理尝试，再按请求 ID 去重。旧 NULL 记录保留 |
| `refactor/scheduler-1219` | `backend/scheduler/scheduler.go` | 所有任务注册成功才启动。并发启动只注册一次。停止后用新实例启动 |
| `refactor/collection-1219` | `backend/health/collection.go`、`passive.go`、`active_probe.go` | 被动入库不触发供应商调用。轮询部分成功时保留进度，记录错误类型。无数据且读取出错时返回错误 |

### 看日志消费耗时

在 Worker 的应用日志中搜索 `native log feed timing`。这类记录遵循 Worker 的日志级别和输出格式。有流量时每 30 秒汇总，异常首次报告后限频。耗时在各阶段返回时记录，仍在阻塞的调用需结合宿主待确认事件数和最早未确认时间排查。

- 先看 `more_pages`、`latest_page_more` 和 `oldest_log_age_at_snapshot_seconds`。日志年龄包含请求自身的时间，不能直接当成队列等待时间。`received_items` 和 `acked_items` 是窗口内的处理量，重放会重复接收。
- 对比 `read`、`save`、`ingest`、`ack`、`mark_drained`、`prune` 的次数、失败、超时、累计和最长耗时。空页长轮询单列为 `empty_poll`。错误后的暂停单列为 `retry_wait`。
- 保存、健康处理或 ACK 失败后验证同页重放。清理慢时检查 `prune` 的超时数。不要通过手动 ACK、清空租约或推进游标来掩盖积压。

### 第二批回归

除全量测试与两种运行模式外，对调度和消费执行并发检查。重复执行应使用独立的测试进程及临时数据库。

```bash
go vet ./backend/...
go test -race -count=1 ./backend/scheduler ./backend/downstream
go test -race -count=1 ./backend/health -run '^Test(PassiveIngestionContinuesDuringProbe|CollectionInterruptedPoll|ProbeRetriesOneHealthVerdict|SharedProbeRetriesOneVerdictPerTarget)$'
```

## 日志确认与探测消费隔离

原生消费循环收到一页后，依次执行保存、健康入库、宿主 ACK 和完成标记。以前健康入库与探测消费采集共用一把锁。消费任务逐个访问供应商，在整个调用期间持锁，导致宿主仍在等待已保存那一页的确认。默认每刻钟第 17 秒发起消费采集。日志消费租约为 60 秒，过期时宿主会拒绝 ACK，消费者需要重新取页并重放。

- `ingestMu` 串行化同一服务内的被动入库并保护同步时间。`probeUsageMu` 只在费用采集之间互斥。两条路径保持独立；不得提前 ACK、延长租约或清空未确认事件。
- 离线复现用 `TestPassiveIngestionContinuesDuringProbeUsage`。阻塞用量读取后，第二次用量读取仍需排队，日志入库和快照更新应能完成。
- 现场验证要覆盖一次完整的 `health_probe_usage_collect`。以宿主 `recorded_at` 为准分组，对已确认行统计 `acked_at - recorded_at`，未确认行单列数量和最老年龄。同时核对任务完成事件、收件箱推进、租约和缺口计数。比较前要统一数据库时区。

## 第三批工作树

| 分支 | 变更 | 需要覆盖的边界 |
| --- | --- | --- |
| `refactor/freshness-1219` | MySQL 分批按目标、来源查询最近一次有效观测，复用现有索引 | 没有上游探测、连续无效结果、旧 NULL、重复 ID 和跨批次，不缩短历史窗口 |
| `refactor/probe-budget-1219` | 根据实际请求分组和重试预算派发探测 | 相同计划下的不同参数、跨轮在途上限、取消前已完成的尝试和费用去重 |
| `refactor/reload-1219` | 配置热更新在任务交接前校验配置和运行条件 | 原有任务及事件发布完成、取消、忙时重试、独立草稿、旧配置保持可用 |

取消探测后不再派发新组。已返回的中间尝试保留为消费证据，不参与健康失败判定。若供应商忽略取消，请求实际返回前继续占用名额，迟到结果不会由后台协程另行写库。调度热更新会等待短暂的空闲期，持续繁忙时保留原调度器并拒绝本次更新。定时器不会补跑交接瞬间错过的触发。

### 验证最近观测查询

仅使用一次性空库。MySQL 查询对照测试使用 `TEST_HEALTH_LATEST_MYSQL_DSN`，数据库名限定为 `health_latest_test`。跨库回归使用 `TEST_HEALTH_MYSQL_DSN` 和 `TEST_HEALTH_POSTGRES_DSN`，数据库名均限定为 `health_ops_test`。两个 MySQL 连接都需启用 `parseTime=true`。各测试会自行建表并清理，可跨包并行运行。使用同一连接的 `Handler_read_*` 增量对比读操作次数，耗时仅供参考。

```bash
# 配置 TEST_HEALTH_LATEST_MYSQL_DSN 后执行，确认测试没有跳过。
go test -count=1 -v -run '^TestHealthLatestObservationTimesMySQL$' ./backend/storage
# 配置 TEST_HEALTH_MYSQL_DSN 和 TEST_HEALTH_POSTGRES_DSN，确认三个子测试实际执行。
go test -count=1 -v -run '^TestPassiveHealthDatabaseMatrix$' ./backend/health
go test -race -count=1 ./backend/runtimeconfig ./backend/scheduler ./backend/config ./backend/api
go test -race -count=1 -run '^Test(ProbeBudget.*|PassiveIngestionContinuesDuringProbe.*)$' ./backend/health
```

### 跨轮次探测与取消

- 计算提前探测时间时，上轮尚未返回的调用仍占名额。当前轮已有执行中的探测且有其他组排队时，上轮释放的空位可用于唤醒派发。若全部名额由旧轮占用且本轮尚未启动任何组，直接推迟到下轮。
- 新鲜度查询继承本轮采集上下文，取消后不继续查询下一批。已完成尝试的费用记录仍按原规则保留。

## 按账号采集专用 Key 费用

同一轮按上游渠道 ID 和账号版本分组。NewAPI 在同一组只校验一次会话、读取一次计价单位、遍历一次消费日志，按正数 `token_id` 分给本轮请求的 Key。缺失、未知或无效的 Key 不参与分配。Sub2API 仍按 Key 请求，保留明细不可用时的累计值语义。只有明确不支持批量的连接器才回退，已发起的批量请求遇错后不逐个重扫。

- NewAPI 的 `/api/log/self` 可能把日志 ID 改写为展示序号。新记录使用专用 Key 的本地生命周期、消费秒、模型、分组、额度和用量字段标识同类费用，以同类记录在完整窗口中的出现次数区分同秒多笔。重新确认同一把 Key 不产生第二份账单。升级时按相同明细扣除窗口内已存的旧格式记录，保留旧记录及计划归属。此逻辑不修复已离开窗口的历史错账。
- 查询截至上一完整秒。探测批次检测页码错位、总数漂移、已知总数下的提前结束、整页重复，以及带有请求 ID 的同 Key 跨页重叠。异常时放弃该批，等下一轮重读。普通毛利查询仍允许实时窗口增长。供应商不提供稳定请求 ID、总数或实际分页大小时，客户端无法证明每页都来自同一快照。
- 账号切换时清除旧会话。在会话锁内复查身份，拉取后在账号锁内重读 Key 生命周期。供应商调用期间不持有账号锁或日志入库锁。每把 Key 一次读取计划区间，整秒跨多个不同计划时，保留费用并留空归属。解除计划绑定不会解除 Key 的专用身份，释放空档内的费用不归属旧计划。接管前的业务消费和接管当秒的模糊费用仍排除。
- 同一账号收集到的费用在一个数据库事务内分批写入。对同一账号，自动刷新凭据不改变身份版本。账号锁和会话锁只协调同一个 Worker 进程，运行时仍需保持唯一调度者。

回归覆盖见 `TestProbeUsageByKeySharesOneWindow`、`TestCollectProbeUsageDisplayIDsPreserveMultiplicityAndLegacyCharges`、`TestProbeKeyPlansAtMatchesSingleQueries` 和 `TestPassiveHealthDatabaseMatrix`。数据库回放使用空的隔离库，供应商请求使用本地测试服务。

## 健康概览与快照刷新

概览只在单次请求内共享目标、设置、按目标分桶的观测和允许读取的快照。查询先读取设置再加载渠道。如果旧库没有设置行，读取渠道后会复查一次。若期间已完成迁移，则重读渠道以应用已提交的覆盖项，否则只在内存中推导旧字段。普通概览沿用可见快照状态和原因脱敏规则。原生渠道投影在上游账号权限不完整时跳过快照，状态保持 `unknown`。请求统计保留实际下游请求，健康判定仍按策略排除干扰项。探测消费独立查询，包含未绑定目标的费用及重试支出。

入站日志只按本批下游和渠道查询身份，已停用但尚未退役的渠道仍接收日志。主动补测只读取符合条件的目标状态。定向刷新只查询指定目标及其快照。被动到达和周期刷新仍推进所有目标的时钟，未启用、已退役和远端停用的渠道无需读取判定证据。重放可能修正旧观测，不能依据新增行数跳过评估。

每轮按统一时刻评估，在同一事务内复查上一次状态，写入快照和转换记录。发生变化的快照分批写入。只有窗口时间变化时合并更新三列，完全相同则跳过写入。按目标原顺序检查探测缺失并在事务内写入事件日志，提交后广播。参见[事件可靠性边界](event-system.md#可靠性边界)。数据库锁保护已存在的快照，首次创建仍依赖唯一后台执行者。

| 回归场景 | 可验证的结果 |
| --- | --- |
| `TestOverviewReadModelUsesOneSettingsReadAndRespectsScope` | 已有设置时普通概览 7 次查询。设置缺失且未发生并发迁移时，普通概览 8 次查询，受限与完整渠道视图分别 4 次和 5 次 |
| `TestSaveSnapshotsGroupedWrites` | 502 个目标、两种时间窗口、仅时间变化时，2 次批量读取和 3 次更新时间。相同输入重放时不发出更新 |
| `TestPassiveHealthDatabaseMatrix` | 同一序列的单条和批量处理在 SQLite、MySQL、PostgreSQL 中产生相同快照和转换内容 |
| `TestSnapshotRefreshAtomicPassiveReplay`、`TestRefreshCancellationDrainsCompletedProbeGroups` | 事务失败可重放，静默渠道保留时间判断，取消中已完成的探测费用可追溯 |

以上是隔离用例的查询次数与行为断言。线上延迟和吞吐量需要在发布后另行测量。

### 采集超时与恢复

- 对账和主动探测共用较短的截止时间，为最后一次全量刷新保留剩余时间的四分之一，最多 15 秒。外部取消仍生效。每个服务最多允许一次未结束的供应商对账查询，超过期限的返回值不参与写入。
- 探测刷新或入库出错时停止派发，继续保存已经返回的组。写入失败的观测按原请求标识重试一次，整批重试共享 1 秒。写库重试不发起新探测。持续写入失败仍可能导致费用明细不完整。
- 半开恢复先排除无效证据，再选取最近的连续记录和必要的失败记录。最大失败次数设为零时，一次有效失败就重新熔断。设置预览按拟议策略补读历史。回归入口包括 `TestPreviewRecoveryUsesProposedFailureLimits`、`TestSnapshotRefreshHalfOpenHistoryWithDefaultFailureLimit` 和三库矩阵的 `bounded_recovery_evidence`。

## API Key 清单和账号归属

- NewAPI 与 Sub2API 共用分页和分组元数据补全规则。请求参数、分组标识和倍率回退仍由各自的连接器处理。分组查询失败时保留已取得的 Key 清单。清单本身解析失败时停止后续查询，并保留原有错误字段路径。
- 当前渠道先校验候选，再根据显式绑定、指纹及账号版本消歧。共用同一账号、分组和倍率的多把 Key 可以提供路由信息，但不会指定其中一把用于探测或费用归属。仅供诊断的结果不写入关联表。
- 结算按请求选择 Key 的时间匹配历史区间。区间包含起点，排除过期和退役时刻。缺少凭据证据或同时命中多个有效区间时，保留日志并将归属留空。每批查询最多 100 个渠道，整个窗口最多读取 10,000 条归属记录，超限返回错误。

### 离线回归

```sh
go test -count=1 -run 'TestListAPIKeysContract|TestNativeKeyDecision|TestNativeOwnerStatus|TestNativeSharedBindingMetadata|TestNativeAutomaticKeyVersion|TestRequestAssociations' ./backend/connector ./backend/downstream ./backend/storage
go test -count=1 -v -run 'TestNativeKeyAssociationInventoryAndMigration|TestNativeManualAssociationDatabaseMatrix|TestOrphanBindingCleanupDatabaseMatrix' ./backend/downstream
```

第一条命令使用本地 HTTP 桩和临时 SQLite 数据库。第二条命令的 MySQL 和 PostgreSQL 子测试需要分别设置 `TEST_NATIVE_OPS_MYSQL_DSN` 和 `TEST_NATIVE_OPS_POSTGRES_DSN`，两者都指向独占的临时库 `native_ops_test`。测试会重建表。检查 `margin-across-key-rotation` 在三个数据库的新建和迁移场景均通过，避免将跳过计作成功。

## 毛利结算、模型覆盖与定价

- 结算共用分桶、收入累计、用量差额和回填质量规则。独立版使用当前绑定，逐条换算充值倍率。原生版只接受请求时的归属，按账号、Key 和小时汇总，再按同一时段的收入分摊。累计用量快照已经计入充值倍率。
- 路由规划分别计算原始模型声明、策略排除、健康筛选三个阶段的覆盖缺口。优先补足所需模型，保留成本、健康和已有主渠道的排序规则。模型交给 NewAPI 托管时，模拟采用入选渠道的权重。
- 定价分开处理毛利证据、倍率搜索和自动化限制。成本下限向上取整。计算底线修复时从起点再向上尝试最多 64 格，全部失败时返回起点。计划仍会检查各模型的压力场景，任一失败都不能自动执行调价。

### 回归入口

```sh
go test -count=1 -run '^Test(SettlementSnapshot|PlannerCoverage|PricingDecision)' ./backend/margin ./backend/strategy
go test -count=1 -v -run '^TestNativeStrategyExecutionDatabaseMatrix$' ./backend/strategy
```

第一组测试使用固定数据，可把三个新增测试文件分别复制到重构前的源码上对照运行。第二组使用模拟宿主和隔离数据库，配置上一节所列的两个 DSN，确保 MySQL 和 PostgreSQL 实际运行。策略矩阵会创建表并写测试数据，须使用空白临时库。

### 小时结算与成本底线的修复

- 独立版与原生版按累计快照之间的实际时间跨度线性估算各小时的成本。整点快照 10 → 10.5 → 11.25 分别计入 0.5 和 0.75。相邻窗口只取各自的重叠部分。快照缺边、计数重置或非法值不能证明该时段成本为零。
- 分摊只使用同一小时、同一归属的收入。若两小时累计增量为 4，仅后一小时有下游记录，则只归集后半段的 2。收入覆盖率仅表示有成本依据的收入占比，不能用它证明上游总扣费已对齐。未归因部分不能转嫁到其他小时。
- 逐条用量中明确的零成本仍为有效观测。没有记录的小时不再沿用相邻小时的精确标记。NewAPI 缺少 quota 时拒绝采用该用量，Sub2API 缺少 actual_cost 时沿用既有累计回退，缺少 quota_used 时不能建立累计快照。独立版读取快照异常时沿用缺失处理，原生版存储读取失败时中止替换。
- 历史重算覆盖所选小时的完整区间，含起点、不含终点。独立版当前小时只结算已完成的秒，下游 NewAPI 必须返回 items 数组和 total 总数。缺页、总数变化、重复日志 ID 会中止本次替换。独立版在同一事务中删除和写入，写失败时旧行仍在。原生版继续保留旧版兼容行。
- 精度为两位、现价为 0.139、底线为 0.14 时，成本修复产生实际调价动作。超单次自动涨幅上限时保留人工建议。执行记录中的微小非零幅度计入冷却与连续次数。审批界面保留现价精度，显示转人工原因。

本次没有迁移或重算历史数据。以下回归使用本地模拟源，外部数据库矩阵需分别将 MARGIN_TEST_MYSQL_DSN 和 MARGIN_TEST_POSTGRES_DSN 指向空白临时库 `margin_ops_test`。未提供对应变量时须检查跳过项。

```sh
go test -count=1 -run '^Test(SettlementSnapshot|MarginLogs|MarginUsageRequiresExplicitQuota|GetMarginUsageRequiresExplicitCosts|BuildPlanCostFloorGrid|CostFloor)' ./backend/margin ./backend/downstream ./backend/connector/newapi ./backend/connector/sub2api ./backend/strategy
go test -count=1 -v -run '^TestMarginSettlementDatabaseMatrix$' ./backend/storage
```

## 第十一批与第十二批

两批以 `ee9fbe5` 为共同基线，先在独立工作树内实现，再在集成分支交叉审查。宿主继续固定已发布的 Worker，集成分支的提交不会自行更新宿主。

### 健康设置、渠道与查询

- 健康设置的草稿转换和阈值编辑各有独立模块。预演与保存使用同一次校验得到的配置。健康只读会话可检查设置，不能触发采集、供应商加载、预演、保存或探测计划变更。局部渠道范围不能打开全局设置。管理权限被收回时，丢弃原表单并拦截预演后尚未发送的保存。已发出的请求可能完成并刷新页面，撤权不能撤销服务端已经执行的操作。
- 新增、卡片编辑和底部工具条共用一个渠道表单。请求只携带当前认证模式需要的字段。编辑 Sub2API 时，只提交访问令牌会替换整组凭据并清空刷新令牌，界面必须先确认，取消后保留草稿。不要自动沿用旧账户的刷新令牌。
- 独立和嵌入页面都只从 Key 列表获取元数据，查看完整值使用现有的单条提权接口。Key 相关的外部机器 API 调用方式保持不变。渠道操作、配置、倍率和凭据各自检查权限，局部范围不能同步全部渠道。实际权限仍由服务端执行。
- 数据查询按请求路径和刷新标识去重。相同请求刷新时保留原数据，切换查询时隔离旧结果。写入后显式刷新会取代旧的在途请求。健康概览只有一处定时刷新，页面隐藏时暂停。

### 事件、调度与 Worker

- 本地通知路由按委托和订阅决定投递对象。桥启用时，短暂失败由桥重试，不切回本地重复告警。原生通知分离读取、事件投影、拆批、投递与确认。单条恢复事件被永久拒绝时，撤销未提交的投影变化并重新判断后续事件。其他事件单条永久拒绝后直接推进游标，不计为宿主确认。
- 按原始事件日志判断过期，不使用过滤后的序号推断缺失。空表复核时，先读取序列分配器高水位（没有计数器时取现存最大序号），再确认该范围已清空，避免吞掉随后写入的事件。查询失败时退避，不能跨缺口提交。回放恢复可清除读取故障，投递失败仍需真实 ACK。已有积压折叠规则和事件格式保持兼容。
- 调度任务统一记录耗时、失败或完成。未执行和关闭时被中断的任务不产生完成事件。临时倍率任务每次失败都尝试发布，成功只报告首次和故障后的恢复。成功事件写入失败会在下一次成功时重试。清理任务只汇总日志，不增加通知。
- 宿主就绪检查、数据库租约保护与网络续租各自独立。续租必须匹配原持有者和任期。启动或监听失败进入清理流程，网络模式在退出前尝试释放原租约。失租时拒绝新工作，已经发出的外部请求无法撤销。

### 认证、健康设置与通知边界

- 登录、退出及刷新身份时隔离共享查询和短缓存。同一用户的授权渠道也可能变化。嵌入版按服务端返回的 `native_key_mutation_allowed` 判断本地下游的密钥修改和删除权限，单条查看与创建仍分别判定。
- 查询探测来源会访问供应商。浏览器 `GET /api/health/probe-sources` 与机器 `GET /v1/health/probe-sources` 均要求 `health:manage`。原先只有 `health:read` 的客户端应停用此调用，确需访问供应商时再单独授权。浏览器读取设置或目标时显式指定 `sync=true` 也需管理权限。普通概览、趋势与设置仍可只读访问。
- 保存与预演检查全部草稿。折叠项有错时提示渠道、字段和范围，可直接定位。观察时间和样本过期时间至少为实际采集间隔的两倍。
- 启动失败和有序退出共用退出时限。仅在必需监听地址全部绑定后启动密钥盘点、发布启动事件。超时强制退出时，未释放的租约仍需等待过期。
- 首次启用通知先确定消费起点，再允许盘点发布登录事件。登录失败后首次有效的采集成功可同时解除登录告警和对应任务告警。读取与投递分别退避，空读成功只重置读取退避。

### 验收和升级

1. 执行前文的全量测试与双模式进程检查。额外运行 `go vet ./...` 和 `go test -race -count=1 ./backend/notify ./backend/nativenotify ./backend/scheduler ./backend/nativedata ./backend/api ./cmd/server`。进程测试须传入实际二进制路径，确认两个子测试都执行。
2. 分别用 `VITE_BASE=/` 和 `VITE_BASE=/upstreamops-app/` 构建前端。在相同路径变量下从 frontend 运行 `node app/__tests__/health-settings.browser.mjs`。浏览器使用模拟 API，覆盖桌面、平板、手机、英文和只读用户，嵌入版另验局部范围。此项不能证明生产管理员会话和网关策略正确。
3. 不涉及数据库迁移、宿主新接口或新增必填字段。独立版依赖列表中明文 Key 的调用方须先迁移到已有的提权查看接口。网络版升级仍须核实旧进程退出、租约交接、唯一调度、双向就绪、日志确认和通知游标。回退时保留现有数据，不能同时运行两个调度进程。回退到旧版会同时撤回本批界面权限保护和列表脱敏。

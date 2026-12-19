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

搜索 `native log feed timing`。有流量时每 30 秒汇总，异常首次报告后限频。耗时在各阶段返回时记录，仍在阻塞的调用需结合宿主待确认事件数和最早未确认时间排查。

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

## 后续批次的并行边界

| 顺序 | 可以同时开展的工作 | 合并前的约束 |
| --- | --- | --- |
| 1 | 消费慢点验证、调度热重载交接 | 根据分阶段耗时定位实际等待点，核对新旧实例交接与任务重叠 |
| 2 | 探测计划分组及并发预算、健康读模型 | 对同一输入回放前后状态、快照及通知，检查跨渠道权限与探测消费 |
| 3 | 两类连接器的契约测试、渠道绑定及账号解析 | 使用离线供应商桩。核对 Key 轮换、共享及历史归属 |
| 4 | 毛利计算基线、路由覆盖、定价约束 | 冻结同一数据快照做决策对比，保留成本下限和模型覆盖约束，不执行真实写操作 |
| 5 | 健康设置表单、渠道配置、前端数据访问 | 固定接口契约，分别验收独立和嵌入页面、权限、语言和小屏交互 |
| 6 | 通知、运行指标、宿主与 Worker 独立升级 | 验证旧事件兼容、告警去重、后台唯一性和回退流程 |

每批从经过验证的集成提交新建分支。涉及公共模型、迁移或接口的改动由一条分支先提交契约，其他分支在该提交上继续。需要独立发布的修复保留自己的提交和回归测试。

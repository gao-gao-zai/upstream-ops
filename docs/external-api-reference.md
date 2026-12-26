# 外部 API HTTP 参考

本文是 `/v1` 外部业务 API 的路由索引。外部端口默认是 `8420`；以下路径均相对于 `http(s)://<host>:8420`。WebUI 的 `/api/*` 管理接口和登录接口不属于本文范围。

## 返回体示例

- [健康接口响应示例与字段说明](./external-api-health-responses.md)：健康概览、空数据、目标趋势、观测分页、状态迁移、常见写操作和错误响应。
- [渠道、下游与倍率响应示例](./external-api-resource-responses.md)：常用业务读取接口的非空返回体。

以上示例按当前业务路由及外部字段过滤逻辑核对，示例值为虚构值；不是从 WebUI 或旧只读 DTO 直接复制。示例覆盖常用对接接口，不代表下表每个管理接口都有完整 Schema。

## 通用约定

### 鉴权与请求头

所有 `/v1` HTTP 请求都必须携带：

```http
Authorization: Bearer uoe_<key_id>_<secret>
Accept: application/json
```

发送 JSON 时增加 `Content-Type: application/json`。可选的 `X-Request-ID` 和 `X-Trace-ID` 会原样用于链路关联；服务端始终在响应头返回这两个 ID。

所有 `POST`、`PUT`、`DELETE` 必须携带 `Idempotency-Key`。服务端保留 24 小时结果，幂等键按“客户端 + 方法 + 路径 + 查询参数 + 请求体”隔离。相同 Key 用于其他请求会得到 `409 idempotency_key_reused`，处理中会得到 `409 idempotency_in_progress`；完成后的响应（包括 5xx）也会被保存并重放。

### 响应格式

成功响应：

```json
{"data": {}}
```

请求链路 ID 通过 `X-Request-ID` 和 `X-Trace-ID` 响应头返回。列表可能直接是 `data` 数组（渠道、下游渠道、倍率分组、健康趋势），也可能是 `data.items` 分页对象（倍率历史、健康观测等），不能统一按 `data.items` 解析。外部中间件错误示例：

```json
{
  "error": {"code": "scope_required", "message": "缺少访问该接口所需的 scope", "details": {"scope": "channels:read"}},
  "request_id": "uoe_req_..."
}
```

### 错误字段与缺省值

`error.code` 和 `error.message` 用于识别错误。外部鉴权、路由与幂等中间件返回顶层 `request_id` 和 `error.details`（无详情时为 `null`）；普通业务 handler 的错误可能只有 `error.code/message`。关联日志请优先使用响应头，不要强制要求错误体包含 `request_id`。

健康响应中的可选指标缺失表示没有样本；集合可能为数组或 `null`，以接口示例为准。当前 HTTP 通用过滤器会删除名称含 `token` 的字段，包括 Token 计数和原始观测的 `first_token_ms`；健康概览的聚合 `ttft_*_ms` 字段仍保留。

### Scope

| Scope | 能力 |
| --- | --- |
| `events:subscribe` | 连接 `/v1/events/ws` |
| `channels:read` | 渠道配置、状态、充值/订阅信息和余额历史读取 |
| `channels:manage` | 渠道增删改、启停和清理登录信息 |
| `channels:operate` | 登录测试、同步、刷新、兑换、充值和订阅操作 |
| `channels:credentials:read` | 渠道 API Key 元数据和分组读取 |
| `channels:keys:manage` | 所有上游账号的密钥预览、管理和操作回执 |
| `channels:credentials:write` | 与密钥管理权限共同允许一次性揭示明文 |
| `downstream:read` | 下游实例、汇总、渠道和临时倍率读取 |
| `downstream:manage` | 下游配置和临时倍率修改 |
| `bindings:manage` | 上下游绑定、倍率覆写和绑定候选读取 |
| `rates:read` | 倍率分组、倍率历史和渠道倍率读取 |
| `health:read` | 健康概览、设置、目标、趋势、观测、状态迁移读取 |
| `health:manage` | 健康设置、目标、探测 Key 和计划管理 |
| `health:operate` | 立即健康采集和探测用量采集 |
| `strategy:read` | 策略、计划和执行记录读取 |
| `strategy:manage` | 策略修改、评估、计划审批和拒绝 |
| `strategy:execute` | 执行计划或计划动作 |
| `notifications:read` | 通知渠道元数据和通知日志读取 |
| `notifications:manage` | 通知渠道增删改和测试 |
| `captcha:manage` | 验证码配置增删改和余额刷新 |
| `margins:read` | 毛利汇总、趋势、分解、明细和任务读取 |
| `margins:operate` | 毛利刷新和清算 |
| `dashboard:read` | 仪表盘汇总/趋势和版本读取 |
| `logs:read` | 监控日志和公告读取 |
| `settings:read` | 脱敏后的运行设置读取 |
| `settings:manage` | 允许范围内的运行设置修改和应用 |

## 路由索引

请求体字段以 JSON DTO 为准；没有请求体的动作使用空 JSON `{}` 或省略 body。路径中的 `:id`、`:channel_id`、`:key_id`、`:action_id`、`:group` 为路径参数。

### 渠道

| 方法 | 路径 | Scope | 说明 |
| --- | --- | --- | --- |
| GET | `/v1/channels` | `channels:read` | 渠道列表 |
| POST | `/v1/channels` | `channels:manage` | 创建渠道 |
| GET | `/v1/channels/:id` | `channels:read` | 渠道详情 |
| PUT | `/v1/channels/:id` | `channels:manage` | 更新渠道 |
| DELETE | `/v1/channels/:id` | `channels:manage` | 删除渠道 |
| POST | `/v1/channels/sync-all` | `channels:operate` | 同步全部渠道 |
| POST | `/v1/channels/:id/clear-login-info` | `channels:manage` | 清理登录信息 |
| POST | `/v1/channels/:id/enable` | `channels:manage` | 启用渠道 |
| POST | `/v1/channels/:id/disable` | `channels:manage` | 禁用渠道 |
| POST | `/v1/channels/:id/test-login` | `channels:operate` | 测试登录 |
| POST | `/v1/channels/:id/refresh-balance` | `channels:operate` | 刷新余额 |
| POST | `/v1/channels/:id/refresh-rates` | `channels:operate` | 刷新倍率 |
| POST | `/v1/channels/:id/redeem` | `channels:operate` | 兑换余额/套餐 |
| GET | `/v1/channels/:id/recharge-info` | `channels:read` | 充值能力和参数 |
| POST | `/v1/channels/:id/recharge` | `channels:operate` | 发起充值 |
| GET | `/v1/channels/:id/subscription-info` | `channels:read` | 订阅能力和参数 |
| POST | `/v1/channels/:id/subscription` | `channels:operate` | 发起订阅 |
| GET | `/v1/channels/:id/subscription-usage` | `channels:read` | 订阅用量 |
| POST | `/v1/channels/:id/sync` | `channels:operate` | 同步单个渠道 |
| GET | `/v1/channels/:id/rates` | `rates:read` | 渠道倍率 |
| GET | `/v1/channels/:id/balance-history` | `channels:read` | 余额历史 |

### 渠道 API Key

| 方法 | 路径 | Scope | 说明 |
| --- | --- | --- | --- |
| GET | `/v1/channels/:id/api-keys/groups` | `channels:credentials:read` | Key 分组 |
| GET | `/v1/channels/:id/api-keys` | `channels:credentials:read` | Key 元数据列表 |
| POST | `/v1/channels/:id/api-keys/prepare` | `channels:keys:manage` | 读取上游并生成单次确认，揭示预览还需明文权限 |
| GET | `/v1/channels/:id/api-keys/operations/:operation_id` | `channels:keys:manage` | 查询本客户端的操作回执 |
| POST | `/v1/channels/:id/api-keys` | `channels:keys:manage` | 确认创建 Key |
| PUT | `/v1/channels/:id/api-keys/:key_id` | `channels:keys:manage` | 确认修改未引用的 Key |
| DELETE | `/v1/channels/:id/api-keys/:key_id` | `channels:keys:manage` | 确认删除未引用的 Key |
| POST | `/v1/channels/:id/api-keys/:key_id/rotate` | `channels:keys:manage` | 确认创建替代 Key，保留旧 Key |
| POST | `/v1/channels/:id/api-keys/:key_id/reveal` | `channels:keys:manage` + `channels:credentials:write` | 确认一次性揭示明文 |

旧写权限须重新授权。明文只在首次成功的 reveal 响应中出现，重放返回 409。详见[密钥操作和迁移指南](./external-api-keys.md)。

### 下游与绑定

| 方法 | 路径 | Scope | 说明 |
| --- | --- | --- | --- |
| GET | `/v1/downstream` | `downstream:read` | 下游详情 |
| PUT | `/v1/downstream` | `downstream:manage` | 保存下游配置 |
| DELETE | `/v1/downstream` | `downstream:manage` | 删除下游配置 |
| POST | `/v1/downstream/test` | `downstream:manage` | 测试下游连接 |
| GET | `/v1/downstream/summary` | `downstream:read` | 下游汇总 |
| GET | `/v1/downstream/channels` | `downstream:read` | 下游渠道及绑定 |
| GET | `/v1/downstream/temporary-group-ratios` | `downstream:read` | 临时倍率列表 |
| PUT | `/v1/downstream/groups/:group/temporary-ratio` | `downstream:manage` | 设置临时倍率 |
| DELETE | `/v1/downstream/groups/:group/temporary-ratio` | `downstream:manage` | 清除临时倍率 |
| GET | `/v1/downstream/key-options` | `bindings:manage` | 可绑定的上游 Key 选项 |
| PUT | `/v1/downstream/channels/:channel_id/binding` | `bindings:manage` | 创建或更新绑定 |
| PUT | `/v1/downstream/channels/:channel_id/ratio-override` | `bindings:manage` | 设置倍率覆写 |
| DELETE | `/v1/downstream/channels/:channel_id/binding` | `bindings:manage` | 删除绑定 |

### 倍率、健康与毛利

| 方法 | 路径 | Scope |
| --- | --- | --- |
| GET | `/v1/rate-groups` | `rates:read` |
| GET | `/v1/rate-changes` | `rates:read` |
| GET | `/v1/health/overview` | `health:read` |
| GET | `/v1/health/settings` | `health:read` |
| GET | `/v1/health/probe-sources` | `health:manage` |
| POST | `/v1/health/probe-keys` | `health:manage` |
| POST | `/v1/health/probe-plans/dedicated` | `health:manage` |
| POST | `/v1/health/probe-plans` | `health:manage` |
| PUT | `/v1/health/probe-plans/:id` | `health:manage` |
| DELETE | `/v1/health/probe-plans/:id` | `health:manage` |
| POST | `/v1/health/settings/preview` | `health:manage` |
| PUT | `/v1/health/settings` | `health:manage` |
| GET | `/v1/health/targets` | `health:read` |
| PUT | `/v1/health/targets` | `health:manage` |
| POST | `/v1/health/collect` | `health:operate` |
| POST | `/v1/health/probe-usage/collect` | `health:operate` |
| GET | `/v1/health/channels/:id/trend` | `health:read` |
| GET | `/v1/health/channels/:id/observations` | `health:read` |
| GET | `/v1/health/channels/:id/transitions` | `health:read` |
| GET | `/v1/downstream/margins/summary` | `margins:read` |
| GET | `/v1/downstream/margins/trend` | `margins:read` |
| GET | `/v1/downstream/margins/breakdown` | `margins:read` |
| GET | `/v1/downstream/margins/detail` | `margins:read` |
| POST | `/v1/downstream/margins/refresh` | `margins:operate` |
| POST | `/v1/downstream/margins/reconcile` | `margins:operate` |
| GET | `/v1/downstream/margins/jobs` | `margins:read` |

### 策略

| 方法 | 路径 | Scope |
| --- | --- | --- |
| GET | `/v1/strategy/overview` | `strategy:read` |
| GET/PUT | `/v1/strategy/policy` | `strategy:read` / `strategy:manage` |
| POST | `/v1/strategy/evaluate` | `strategy:manage` |
| GET | `/v1/strategy/plans` | `strategy:read` |
| GET | `/v1/strategy/plans/:id` | `strategy:read` |
| POST | `/v1/strategy/plans/:id/approve` | `strategy:manage` |
| POST | `/v1/strategy/plans/:id/reject` | `strategy:manage` |
| POST | `/v1/strategy/plans/:id/execute` | `strategy:execute` |
| POST | `/v1/strategy/plans/:id/actions/:action_id/execute` | `strategy:execute` |
| POST | `/v1/strategy/plans/:id/actions/:action_id/confirm-execute` | `strategy:execute` |
| GET | `/v1/strategy/executions` | `strategy:read` |
| GET | `/v1/strategy/executions/:id` | `strategy:read` |

### 通知、验证码、仪表盘和设置

| 方法 | 路径 | Scope |
| --- | --- | --- |
| GET | `/v1/notifications/channels` | `notifications:read` |
| POST | `/v1/notifications/channels` | `notifications:manage` |
| PUT | `/v1/notifications/channels/:id` | `notifications:manage` |
| DELETE | `/v1/notifications/channels/:id` | `notifications:manage` |
| POST | `/v1/notifications/channels/:id/test` | `notifications:manage` |
| GET | `/v1/notifications/logs` | `notifications:read` |
| GET/POST | `/v1/captcha-configs` | `captcha:manage` |
| PUT/DELETE | `/v1/captcha-configs/:id` | `captcha:manage` |
| POST | `/v1/captcha-configs/:id/refresh-balance` | `captcha:manage` |
| GET | `/v1/dashboard/summary` | `dashboard:read` |
| GET | `/v1/dashboard/balance-trend` | `dashboard:read` |
| GET | `/v1/dashboard/cost-trend` | `dashboard:read` |
| GET | `/v1/monitor-logs` | `logs:read` |
| GET | `/v1/announcements` | `logs:read` |
| GET | `/v1/version` | `dashboard:read` |
| GET | `/v1/settings/config` | `settings:read` |
| PUT | `/v1/settings/config` | `settings:manage` |
| POST | `/v1/settings/apply` | `settings:manage` |
| POST | `/v1/settings/proxy/test` | `settings:manage` |

## 查询参数

分页参数以各接口 handler 为准，不能统一假设默认 20、最大 100。倍率历史使用 `page=1`、`page_size=20`；健康观测使用 `page=1`、`page_size=50`，存储层上限 200。请传入合法正整数，具体返回包装和边界见上方响应示例。健康概览、趋势和观测支持 `window=15m|1h|6h|24h|7d|30d`（默认 `1h`），也可成对传入 `start` / `end` Unix 秒；自定义时间范围最大 31 天。健康状态迁移仅使用 `limit`，不按 `window/start/end` 过滤。其他接口的时间和分页参数不得直接套用健康接口规则。外部调用 `GET /v1/health/settings` 或 `GET /v1/health/targets` 时不能使用 `sync=true`；需要同步时应由服务端定时任务或具备相应管理权限的内部流程执行。

## 设置和敏感数据边界

`PUT /v1/settings/config` 和 `POST /v1/settings/apply` 的冲突响应按 `error.code` 区分。原幂等键在 24 小时内仍会重放旧的 409。

- `settings_busy` 表示另一个请求正在更新设置、调度任务繁忙或提交前等待超时。此次请求未提交变更，首次响应包含 `Retry-After: 5`。其他写入可能在等待期间完成。等待 5 秒后先重新读取并核对配置，合并修改后再使用新幂等键提交。禁止自动重试。
- `settings_changed` 表示本次请求读取后检测到文件版本变化，未覆盖文件或切换运行配置。禁止自动重试。先用 `GET /v1/settings/config?stable=true` 重新读取，合并需要保留的改动并核对完整分区，再用新键提交或应用。
- `settings_saved_not_applied` 表示 `PUT` 已成功替换配置文件，但超时、取消或停机阻止了运行态切换。禁止自动重试或盲目回写旧文件。重读并核对文件后，若仍需应用，请用新键请求 `POST /v1/settings/apply`。

冲突后使用 `GET /v1/settings/config?stable=true`（需要 `settings:read`）读取脱敏草稿。若当前 Worker 仍有更新正在进行，读取会返回 409，请等待后再读。读取成功不会锁定下一次提交。

后两类冲突均不提供 `Retry-After` 或自动重试标志。其他冲突或请求结果未知时，请先核对原请求状态。

`PUT` 会同时保存并应用变更。`POST` 应用已有文件，失败时保留原运行配置及文件中的草稿。

`GET /v1/settings/config` 只返回脱敏视图：认证密码、Token Secret、数据库、加密主密钥、外部 API 监听配置等不会返回。`PUT /v1/settings/config` 只能修改 `app`、`display`、`scheduler`、`notifications`、`proxy`（代理密码仅在非空时更新）和 `upstream`；提交 `auth`、`security`、`database`、`server`、`externalAPI` 或 `log` 分区会被拒绝。

渠道凭据、Cookie、Token、代理密码、通知凭据以及事件内部审计字段均不会在普通响应中返回。上游密钥只在明确的 reveal 操作中返回一次。

## WebSocket

事件订阅不属于 HTTP 请求体。请参阅[外部事件 WebSocket API](./external-event-api.md)；总览和部署说明见[外部 API 总览](./external-api.md)。

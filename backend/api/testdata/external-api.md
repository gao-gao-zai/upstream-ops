# UpstreamOps 外部 API

> 文档导航：
> [快速开始](./external-api-quickstart.md) ·
> [HTTP API 参考](./external-api-reference.md) ·
> [健康接口响应示例](./external-api-health-responses.md) ·
> [常用资源响应示例](./external-api-resource-responses.md) ·
> [事件 WebSocket 参考](./external-event-api.md)

## 1. 概述

UpstreamOps 外部 API 面向自动化程序、监控平台、消息中间件和其他机器客户端。
它与 WebUI API 使用独立的监听端口和 API Key 鉴权体系，不能使用 WebUI 登录
Token。

当前版本提供独立的业务 HTTP API 和 WebSocket 事件 API：

```text
业务 HTTP API：`/v1/*`
WebSocket 事件订阅：`GET /v1/events/ws`
```

外部程序可以按事件类型、来源、级别和业务对象订阅事件，也可以使用 `*` 接收
全部事件。事件在发送前已经持久化，客户端可以使用事件序号在断线后补发。

> 外部 API 是一套可扩展的机器接口。各 HTTP API 是独立接口，外部程序可以按需
> 拉取数据，再结合 WebSocket 事件实现局部刷新。

## 2. 与 WebUI API 的区别

| 项目 | 外部 API | WebUI API |
| --- | --- | --- |
| 使用方 | 外部程序 | 管理员和浏览器前端 |
| 默认端口 | `8420` | `8418` |
| 鉴权 | 独立 API Key | WebUI 登录 Token |
| 路径 | `/v1/*` | `/api/*` |
| 当前能力 | 业务资源读写、动作执行和 WebSocket 事件订阅 | 系统管理与浏览器交互 |

外部 API Key 不能访问 `/api/*`，WebUI 登录 Token 也不能用于连接
`/v1/events/ws`。

## 3. 典型使用场景

- 自动化程序监听余额告警并执行补充流程。
- 监听策略计划、动作和执行结果。
- 将系统事件同步到 Kafka、RabbitMQ、NATS 或其他消息系统。
- 将失败事件发送到告警平台。
- 将审计事件写入独立的数据仓库。
- 在外部程序中维护事件驱动的业务状态。

## 4. 启用外部 API

### 4.1 配置文件

在 UpstreamOps 配置中启用独立监听端口：

```yaml
externalAPI:
  enabled: true
  host: 0.0.0.0
  port: 8420
  handshakeTimeoutSeconds: 10
  subscribeTimeoutSeconds: 10
  heartbeatSeconds: 30
  writeTimeoutSeconds: 10
  clientQueueSize: 512
  replayLimit: 1000
  allowedOrigins: []
```

也可以使用环境变量覆盖基础配置：

```text
EXTERNAL_API_ENABLED=true
EXTERNAL_API_HOST=0.0.0.0
EXTERNAL_API_PORT=8420
```

### 4.2 Docker Compose

容器必须额外映射外部 API 端口：

```yaml
services:
  app:
    environment:
      EXTERNAL_API_ENABLED: "true"
      EXTERNAL_API_HOST: "0.0.0.0"
      EXTERNAL_API_PORT: "8420"
    ports:
      - "8081:8418"
      - "8420:8420"
```

重新创建容器后，外部 WebSocket 地址为：

```text
ws://<server>:8420/v1/events/ws
```

生产环境应通过反向代理提供 `wss://`，并限制可以访问 `8420` 的网络来源。

## 5. 管理 API Key

在 WebUI 中进入：

```text
系统设置 → 外部 API
```

可以执行：

- 创建客户端。
- 启用或禁用客户端。
- 设置过期时间。
- 设置最大并发连接数。
- 轮换 API Key。
- 撤销客户端。

API Key 格式：

```text
uoe_<key_id>_<secret>
```

完整 API Key 只在创建或轮换时显示一次。服务端只保存 secret 摘要，丢失后不能
找回，只能轮换。轮换后旧 Key 立即失效。

API Key 权限由 scope 控制：

```text
events:subscribe
channels:read
dashboard:read
```

| scope | 允许访问 |
| --- | --- |
| `events:subscribe` | `/v1/events/ws` |
| `channels:read/manage/operate` | 渠道查询、配置变更和运行操作 |
| `channels:credentials:read` | 渠道 API Key 元数据和分组读取 |
| `channels:keys:manage` | 全部上游账号的 Key 预览、创建、修改、分阶段轮换、删除和回执查询 |
| `channels:credentials:write` | 配合 `channels:keys:manage` 一次性揭示明文 |
| `downstream:read/manage` | 下游查询和配置管理 |
| `bindings:manage` | 上下游渠道绑定和倍率覆写 |
| `rates:read` | 倍率分组和倍率变化历史 |
| `health:read/manage/operate` | 健康查询、配置和采集操作 |
| `strategy:read/manage/execute` | 策略查询、审批和执行 |
| `margins:read/operate` | 毛利查询、刷新和清算 |
| `notifications:read/manage` | 通知查询、配置和测试 |
| `captcha:manage` | 验证码配置和余额刷新 |
| `dashboard:read`、`logs:read` | 仪表盘、版本、监控日志和公告 |
| `settings:read/manage` | 脱敏设置读取和允许范围内的设置修改 |

WebUI 可以为每个客户端选择 scope。新建客户端默认只有事件和只读 scope，写权限必须
显式选择；已有客户端不会自动提权。事件 API 本身不保存事件类型、来源或级别限制，具体过滤
条件由每次 WebSocket 连接发送的订阅消息决定。

## 6. HTTP API

所有 HTTP 请求都使用 Bearer API Key：

```http
Authorization: Bearer uoe_<key_id>_<secret>
```

成功响应使用 `{"data": ...}` 包装；服务端通过 `X-Request-ID` 和 `X-Trace-ID` 响应头返回请求链路 ID。外部中间件错误包含顶层 `request_id`，普通业务错误不一定包含，应优先读取响应头。写操作必须携带 `Idempotency-Key`，相同客户端、相同 Key、方法、路径、查询参数和请求体会重放第一次响应。
外部 API 不接受 WebUI 登录 Token。

### 6.1 渠道

```text
GET    /v1/channels
POST   /v1/channels
GET    /v1/channels/{id}
PUT    /v1/channels/{id}
DELETE /v1/channels/{id}
POST   /v1/channels/sync-all
POST   /v1/channels/{id}/clear-login-info
POST   /v1/channels/{id}/enable
POST   /v1/channels/{id}/disable
POST   /v1/channels/{id}/test-login
POST   /v1/channels/{id}/sync
POST   /v1/channels/{id}/refresh-balance
POST   /v1/channels/{id}/refresh-rates
POST   /v1/channels/{id}/redeem
GET    /v1/channels/{id}/recharge-info
POST   /v1/channels/{id}/recharge
GET    /v1/channels/{id}/subscription-info
POST   /v1/channels/{id}/subscription
GET    /v1/channels/{id}/subscription-usage
```

读取需要 `channels:read`，配置变更需要 `channels:manage`，外部动作需要
`channels:operate`。

### 6.2 渠道 API Key

```text
GET    /v1/channels/{id}/api-keys
GET    /v1/channels/{id}/api-keys/groups
POST   /v1/channels/{id}/api-keys/prepare
GET    /v1/channels/{id}/api-keys/operations/{operation_id}
POST   /v1/channels/{id}/api-keys
PUT    /v1/channels/{id}/api-keys/{key_id}
DELETE /v1/channels/{id}/api-keys/{key_id}
POST   /v1/channels/{id}/api-keys/{key_id}/rotate
POST   /v1/channels/{id}/api-keys/{key_id}/reveal
```

列表和分组沿用 `channels:credentials:read`。其他接口需要显式授予 `channels:keys:manage`，
只有揭示还需 `channels:credentials:write`。旧客户端须重新授权，写请求须先预览、再确认。
轮换先创建替代项并保留旧 Key。请查看[密钥操作和迁移指南](./external-api-keys.md)。

### 6.3 下游和绑定

```text
GET    /v1/downstream
PUT    /v1/downstream
DELETE /v1/downstream
POST   /v1/downstream/test
GET    /v1/downstream/summary
GET    /v1/downstream/channels
GET    /v1/downstream/key-options
PUT    /v1/downstream/channels/{channel_id}/binding
PUT    /v1/downstream/channels/{channel_id}/ratio-override
DELETE /v1/downstream/channels/{channel_id}/binding
```

下游配置需要 `downstream:manage`，绑定需要 `bindings:manage`，其余查询需要
`downstream:read`。临时倍率接口位于 `/v1/downstream/groups/{group}/temporary-ratio`。

### 6.4 健康、策略和毛利

健康接口沿用 `/v1/health/*`，查询使用 `health:read`，设置/探测计划使用
`health:manage`，立即采集使用 `health:operate`。

策略接口沿用 `/v1/strategy/*`：查询使用 `strategy:read`，策略和计划审批使用
`strategy:manage`，执行计划或动作使用 `strategy:execute`。

毛利接口沿用 `/v1/downstream/margins/*`：查询使用 `margins:read`，刷新和清算使用
`margins:operate`。

### 6.5 通知、验证码、仪表盘和设置

```text
/v1/notifications/channels/*
/v1/notifications/logs
/v1/captcha-configs/*
/v1/dashboard/summary
/v1/dashboard/balance-trend
/v1/dashboard/cost-trend
/v1/monitor-logs
/v1/announcements
/v1/settings/config
/v1/settings/apply
/v1/settings/proxy/test
/v1/version
```

对应 scope 为 `notifications:read/manage`、`captcha:manage`、`dashboard:read`、
`logs:read`、`settings:read/manage`。外部设置只允许修改 app、display、scheduler、
notifications、proxy 的非凭据字段和 upstream；认证配置、数据库、加密主密钥、
外部 API 监听配置及代理密码不会通过外部接口读取或修改。

### 6.6 下游实例

```text
GET /v1/downstream
```

需要 `downstream:read`。未配置下游实例时返回 `{"data": null}`。当前 HTTP 响应
包含 `site_url`、`user_id`、`excluded_user_ids` 和 `exclude_*` 配置，以及
`has_access_token` 标记，但不包含访问令牌明文或密文。完整示例见
[常用资源响应示例](./external-api-resource-responses.md)。

### 6.7 下游渠道及绑定

```text
GET /v1/downstream/channels
```

需要 `downstream:read`。返回下游渠道、优先级、权重、分组、倍率、余额和当前绑定
信息。绑定信息包含上游渠道、上游 Key 元数据和倍率覆写状态，但不包含上游 Key
明文。

### 6.8 倍率分组

```text
GET /v1/rate-groups?scope=bound
```

需要 `rates:read`。`scope` 支持 `all`、`with_key`、`bound`，默认是 `all`。
`bound` 只返回已经绑定到下游的上游倍率分组。

### 6.9 倍率变化历史

```text
GET /v1/rate-changes?scope=bound&page=1&page_size=50&channel_id=7
```

需要 `rates:read`。`page` 默认 `1`，`page_size` 默认 `20`，最大 `100`；
`channel_id` 可选，用于按上游渠道过滤。响应格式：

```json
{
  "data": {
    "items": [],
    "total": 0,
    "page": 1,
    "page_size": 50,
    "pages": 1
  }
}
```

### 6.10 健康概览

```text
GET /v1/health/overview?window=24h
```

需要 `health:read`。默认查询最近 `1h`，`window` 支持 `15m`、`1h`、`6h`、
`24h`、`7d` 和 `30d`。也可以使用 Unix 秒指定时间范围：

```text
GET /v1/health/overview?start=1785751200&end=1785837600
```

自定义查询范围最大为 31 天。响应包含：

- 全部渠道的健康状态和基于实际请求计算的总可用率。
- 按下游分组实际请求判定的健康状态、指标和趋势。
- 各渠道的健康状态、指标和上游渠道归属。
- 健康指标趋势和基于实际请求的总可用率趋势。
- 全部及各探测计划的请求数、成功数、用量记录数和费用。

完整 JSON、空数据示例和字段定义见[健康接口响应示例](./external-api-health-responses.md)。当前 HTTP 返回的渠道身份位于 `channels[].target`，不是平铺的渠道 DTO。通用字段过滤器会删除 Token 计数字段，因此当前 HTTP 响应不含 Token 消耗数量。

外部响应会过滤上游 Key ID/名称、`backfill_model`、API 格式和有效阈值等字段，但不是删除所有健康运行配置；仍保留目标身份、部分运行标记，以及分组标识和分组轮询间隔。以响应示例中列出的具体字段为准。

## 7. 建立 WebSocket 连接

握手请求必须携带 Bearer API Key：

```http
GET /v1/events/ws HTTP/1.1
Host: example.com:8420
Authorization: Bearer uoe_<key_id>_<secret>
Upgrade: websocket
Connection: Upgrade
```

连接成功后，客户端必须在配置的 `subscribeTimeoutSeconds` 内发送第一条
`subscribe` 消息，否则服务端会关闭连接。

## 8. 订阅事件

### 8.1 订阅全部事件

```json
{
  "op": "subscribe",
  "event_types": ["*"]
}
```

`*` 会匹配当前所有事件以及系统后续新增的事件类型。

### 8.2 按事件前缀订阅

```json
{
  "op": "subscribe",
  "event_types": [
    "strategy.*",
    "scheduler.job.*"
  ]
}
```

事件类型支持：

| 形式 | 示例 | 含义 |
| --- | --- | --- |
| 精确匹配 | `strategy.execution.completed` | 只订阅指定事件 |
| 前缀匹配 | `strategy.*` | 订阅该前缀下的全部事件 |
| 全部事件 | `*` | 订阅所有事件 |

只允许在规则末尾使用 `*`。

### 8.3 使用其他过滤条件

```json
{
  "op": "subscribe",
  "event_types": ["monitor.*"],
  "sources": ["monitor"],
  "severities": ["warning", "error", "critical"],
  "aggregate": {
    "type": "channel",
    "ids": ["12", "18"]
  },
  "after_sequence": 12340
}
```

字段说明：

| 字段 | 必需 | 说明 |
| --- | --- | --- |
| `op` | 是 | 固定为 `subscribe` |
| `event_types` | 是 | 一个或多个事件类型规则 |
| `sources` | 否 | 只接收指定来源 |
| `severities` | 否 | `info`、`warning`、`error`、`critical` |
| `aggregate.type` | 否 | 业务对象类型，例如 `channel` |
| `aggregate.ids` | 否 | 业务对象 ID 列表 |
| `after_sequence` | 否 | 从该序号之后补发事件 |

不填写来源、级别或聚合条件表示不使用对应过滤。

## 9. 服务端消息

### 9.1 订阅确认

```json
{
  "op": "ready",
  "connection_id": "89b9a15d-7899-49ee-b80e-f3f56826cfc9",
  "subscription_id": "deed9139-b06f-46fc-a249-552a7bf4ab54",
  "heartbeat_seconds": 30,
  "high_watermark": 12382
}
```

`high_watermark` 是建立可靠实时流时的事件高水位。服务端会先补发
`after_sequence` 到该高水位之间的事件，再发送实时事件。

### 9.2 事件消息

```json
{
  "op": "event",
  "sequence": 12383,
  "event": {
    "id": "ab67648f-58dd-4531-8243-b896af3ebd4f",
    "type": "strategy.execution.completed",
    "version": 1,
    "source": "strategy",
    "aggregate_type": "strategy_execution",
    "aggregate_id": "35",
    "occurred_at": "2026-07-15T10:30:00+08:00",
    "severity": "info",
    "summary": "策略执行已完成",
    "data": {
      "run_id": 35,
      "plan_id": 18,
      "action_count": 2,
      "status": "applied"
    }
  }
}
```

重要字段：

- `sequence`：全局递增的持久化事件序号，用于断线补发。
- `event.id`：事件唯一 ID。
- `event.type`：事件类型。
- `event.version`：事件结构版本。
- `aggregate_type`、`aggregate_id`：事件关联的业务对象。
- `severity`：事件级别。
- `data`：经过外部事件目录投影后的业务数据。

外部 DTO 不包含 Actor、IP、Trace、Correlation、Causation 和内部 Visibility。

### 9.3 心跳

```json
{
  "op": "heartbeat",
  "sent_at": "2026-07-15T10:30:30+08:00",
  "high_sequence": 12383
}
```

心跳用于连接保活，也用于检查客户端凭据是否已被禁用、撤销或过期。

## 10. 断线重连

客户端应在成功处理事件后持久化最后一个 `sequence`：

```text
1. 收到 sequence=12383
2. 完成业务处理
3. 持久化 12383
4. 断线重连时发送 after_sequence=12383
```

服务端会补发序号大于 `12383` 的历史事件，然后无缝切换到实时流。

推荐消费端同时做到：

- 按 `sequence` 保存消费进度。
- 按 `event.id` 或 `sequence` 实现幂等。
- 只在业务处理成功后提交进度。
- 使用指数退避重新连接。
- 收到 `cursor_expired` 后执行全量同步或从可用游标重新开始。

## 11. JavaScript 示例

Node.js 可以使用 `ws`：

```javascript
import WebSocket from "ws";

const endpoint = "ws://127.0.0.1:8420/v1/events/ws";
const apiKey = process.env.UPSTREAM_OPS_API_KEY;
let lastSequence = Number(process.env.LAST_SEQUENCE || 0);

const ws = new WebSocket(endpoint, {
  headers: {
    Authorization: `Bearer ${apiKey}`,
  },
});

ws.on("open", () => {
  ws.send(JSON.stringify({
    op: "subscribe",
    event_types: ["*"],
    after_sequence: lastSequence,
  }));
});

ws.on("message", async (raw) => {
  const message = JSON.parse(raw.toString());

  if (message.op === "ready") {
    console.log("subscription ready", message.subscription_id);
    return;
  }

  if (message.op === "heartbeat") {
    return;
  }

  if (message.op === "error") {
    console.error("external API error", message.code, message.message);
    return;
  }

  if (message.op === "event") {
    await handleEvent(message.event);
    lastSequence = message.sequence;
    await saveSequence(lastSequence);
  }
});
```

`handleEvent` 和 `saveSequence` 应由消费程序实现。

## 12. 错误处理

### 12.1 WebSocket 握手错误

| HTTP 状态 | 含义 |
| --- | --- |
| `401` | API Key 无效、禁用、撤销或过期 |
| `403` | 浏览器 Origin 不在允许列表 |
| `429` | 超过客户端最大并发连接数 |
| `503` | 外部 API 服务不可用 |

### 12.2 协议错误

```json
{
  "op": "error",
  "code": "cursor_expired",
  "message": "游标已过期，当前最早可用 sequence 为 20000"
}
```

主要错误码：

| 错误码 | 含义 |
| --- | --- |
| `invalid_subscribe` | 订阅消息格式或过滤条件无效 |
| `invalid_cursor` | 游标超过当前事件高水位 |
| `cursor_expired` | 游标对应的历史事件已被清理 |
| `replay_limit_exceeded` | 单次补发事件数超过限制 |
| `stream_unavailable` | 事件流或事件存储暂不可用 |
| `credential_revoked` | 已建立连接对应的凭据失效 |

慢消费者不会阻塞业务事件发布。客户端队列溢出时，服务端会断开连接，客户端应
使用最后成功持久化的 `sequence` 重新连接。

## 13. 常用事件类型

当前系统包括以下事件域：

| 事件域 | 示例 |
| --- | --- |
| 系统生命周期 | `system.started`、`system.shutdown` |
| 上游渠道 | `channel.created`、`channel.login.failed` |
| 监控 | `monitor.balance.threshold_crossed`、`monitor.scan.completed` |
| 下游控制 | `downstream.control.updated`、`downstream.channel.bound` |
| 毛利任务 | `margin.sync.started`、`margin.sync.failed` |
| 策略 | `strategy.plan.generated`、`strategy.action.succeeded` |
| 调度任务 | `scheduler.job.completed`、`scheduler.job.failed` |
| 安全审计 | `security.login.succeeded`、`security.login.failed` |
| 外部 API 审计 | `external_api.action.requested`、`external_api.client.connected`、`external_api.slow_consumer` |

WebUI 管理接口：

```text
GET /api/external-clients/catalog
```

可以返回当前已知事件类型。该列表用于发现事件，不是订阅白名单；订阅 `*` 仍会
接收后续新增的事件类型。

## 14. 安全建议

- 生产环境只使用 `wss://`。
- 不要把 API Key 写入前端代码、日志或版本库。
- 为不同外部程序创建不同客户端，不要共用 Key。
- 设置合理的过期时间和最大连接数。
- 定期轮换 API Key。
- 使用防火墙或反向代理限制访问来源。
- `allowedOrigins` 为空时只允许不发送 Origin 的机器客户端；浏览器客户端必须
  显式配置允许的 Origin。
- 外部程序不再使用时应立即撤销对应客户端。

更底层的协议说明参见
[外部事件 WebSocket API](./external-event-api.md)。

## 15. HTTP 请求约定

请求示例：

```http
POST /v1/channels/12/refresh-balance HTTP/1.1
Authorization: Bearer uoe_<key_id>_<secret>
Idempotency-Key: refresh-balance-12-20260815-001
X-Request-ID: automation-req-001
X-Trace-ID: automation-trace-001
```

成功响应始终包含 `data`，并返回 `X-Request-ID` 和 `X-Trace-ID`。错误响应格式为：

```json
{
  "error": {
    "code": "scope_required",
    "message": "缺少访问该接口所需的 scope",
    "details": {"scope": "channels:operate"}
  },
  "request_id": "uoe_evt_..."
}
```

所有 `POST`、`PUT`、`DELETE` 请求都必须带 `Idempotency-Key`。服务端保留 24 小时的
结果；幂等键按客户端、方法、路径、查询参数和请求体隔离。相同 Key 用于不同请求时返回
`409 idempotency_key_reused`，相同请求正在执行时返回 `409 idempotency_in_progress`；请求
完成后的响应（包括 5xx）会被保存并重放，避免远程副作用结果未知时因重试造成重复操作。
上游密钥揭示例外，明文只返回一次，同键重放返回 409。

当前业务 HTTP 响应复用业务 handler 的返回结构，再由外部中间件递归过滤字段；
事件 `data` 则使用事件目录投影。两者并非同一套 DTO。HTTP 过滤包含字段名匹配，
会同时移除部分非敏感统计字段（如 Token 计数），具体见[健康接口响应示例](./external-api-health-responses.md)。

# 外部事件 WebSocket API

> 相关文档：[快速开始](./external-api-quickstart.md) ·
> [HTTP API 参考](./external-api-reference.md) ·
> [外部 API 总览](./external-api.md)

外部事件 API 与 WebUI HTTP API 使用不同端口和不同鉴权体系。外部程序只能连接：

```text
GET /v1/events/ws
```

它不能复用 WebUI 登录 Token，也不能访问 `/api/*`。

## 启用服务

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

环境变量支持：

```text
EXTERNAL_API_ENABLED=true
EXTERNAL_API_HOST=0.0.0.0
EXTERNAL_API_PORT=8420
```

`allowedOrigins` 为空时只接受不发送 `Origin` Header 的机器客户端。浏览器连接必须显式配置允许的 Origin。生产环境应通过 TLS 反向代理暴露为 `wss://`，并用防火墙限制来源。

## 创建机器凭据

凭据由已有 WebUI 管理 API 管理，所以这些接口仍受 WebUI 管理员鉴权保护。API Key 只负责身份鉴权、scope、启用状态、过期时间和并发连接数；不会在客户端记录事件类型、来源或级别限制。

建立 WebSocket 连接至少需要 `events:subscribe`。新建客户端默认只有事件和只读
scope，业务写权限必须在 WebUI 中显式授予：

```text
GET    /api/external-clients/catalog
GET    /api/external-clients
POST   /api/external-clients
PUT    /api/external-clients/:id
DELETE /api/external-clients/:id
POST   /api/external-clients/:id/rotate
```

创建示例：

```http
POST /api/external-clients
Content-Type: application/json

{
  "name": "balance-automation",
  "max_connections": 2
}
```

响应中的 `api_key` 只返回一次：

```json
{
  "data": {
    "client": {
      "id": 1,
      "name": "balance-automation",
      "key_id": "0123456789abcdef",
      "enabled": true
    },
    "api_key": "uoe_0123456789abcdef_<secret>"
  }
}
```

数据库只保存 secret 的 SHA-256 摘要。丢失明文后必须调用 rotate，旧 Key 会立即失效。撤销或过期凭据的存量连接最迟在下一个心跳周期关闭。

## WebSocket 鉴权与订阅

握手：

```http
GET /v1/events/ws
Authorization: Bearer uoe_<key_id>_<secret>
Upgrade: websocket
Connection: Upgrade
```

连接后必须在 `subscribeTimeoutSeconds` 内发送一条订阅消息：

```json
{
  "op": "subscribe",
  "event_types": [
    "monitor.balance.threshold_crossed",
    "monitor.balance.recovered"
  ],
  "sources": ["monitor"],
  "severities": ["warning", "error", "critical"],
  "aggregate": {
    "type": "channel",
    "ids": ["12", "18"]
  },
  "after_sequence": 12340
}
```

事件类型支持精确值、末尾 `*` 前缀规则以及全局 `*`。来源、级别和聚合条件也只属于当前连接的订阅过滤。当前没有系统级事件类型白名单，使用 `"event_types": ["*"]` 可以接收所有事件类型，包括系统后续新增的事件。

服务端确认：

```json
{
  "op": "ready",
  "connection_id": "uuid",
  "subscription_id": "uuid",
  "heartbeat_seconds": 30,
  "high_watermark": 12382
}
```

事件：

```json
{
  "op": "event",
  "sequence": 12383,
  "event": {
    "id": "uuid",
    "type": "monitor.balance.threshold_crossed",
    "version": 1,
    "source": "monitor",
    "aggregate_type": "channel",
    "aggregate_id": "12",
    "occurred_at": "2026-07-14T12:00:00+08:00",
    "severity": "warning",
    "summary": "主渠道余额跌破阈值",
    "data": {
      "channel_id": 12,
      "balance": 8.5,
      "threshold": 10
    }
  }
}
```

心跳：

```json
{
  "op": "heartbeat",
  "sent_at": "2026-07-14T12:00:30+08:00",
  "high_sequence": 12383
}
```

客户端应在处理完事件后持久化最后一个 `sequence`。断线重连时把它作为 `after_sequence`，服务端会先按序补发历史事件，再切换到实时流，不产生历史/实时切换缺口。消费逻辑仍应按 `event.id` 或 `sequence` 做幂等。

## 事件范围

`/api/external-clients/catalog` 返回当前已知事件类型，便于客户端生成订阅配置。它不是安全白名单。精确事件类型、末尾 `*` 前缀匹配和全局 `*` 都可以订阅，尚未出现在 catalog 中的新事件类型也会正常发送。

外部 DTO 仍不会包含 Actor、IP、Trace、Correlation、Causation 或内部 Visibility。事件
`data` 只返回经过事件目录声明的字段，未声明字段不会对外发送。

`monitor.channel.failed` 的 `data` 带 `job`（`balance`、`rates` 或 `subscription`），升级前记录的历史事件没有该字段。
`monitor.channel.succeeded`（`channel_id`、`job`）在同一渠道、同一任务失败后的首次成功或进程启动后的首次成功时发布。
同一渠道登录失败且尚未恢复时，任一监控任务首次成功也会发布该事件，同时表示登录已恢复。后续正常采集不重复发布。
若 NewAPI 单条拒绝了恢复通知，下一次对应采集成功时可再次发布恢复事件。
`temporary_group_ratios` 的 `scheduler.job.completed` 只在该任务失败后或进程启动后的首次成功时发布。

嵌入 NewAPI 且宿主开启 `UPSTREAMOPS_NATIVE_NOTIFY_ENABLED` 与工单通知时，Ops 另有一个内部转发器（持久消费者
`newapi_notify_v1`）把需关注的事件经私有 socket 交给 NewAPI 工单通知系统，只发送白名单字段和错误分类码，不发送错误原文。
它不经过本 WebSocket，也不影响外部客户端的订阅与游标；Ops 自带的通知订阅照常发送，两边都订阅同一状况时会重复推送。

## 错误

握手阶段：

- `401`：API Key 无效、禁用或过期。
- `429`：超过该客户端的最大并发连接数。
- `403`：请求带有未允许的浏览器 Origin。

连接后的错误消息：

```json
{"op":"error","code":"cursor_expired","message":"游标已过期，当前最早可用 sequence 为 20000"}
```

主要错误码：

- `invalid_subscribe`
- `invalid_cursor`
- `cursor_expired`
- `replay_limit_exceeded`
- `stream_unavailable`
- `credential_revoked`

慢消费者不会阻塞业务事件发布。其有界队列满后服务端会断开连接，并记录 `external_api.slow_consumer` 内部审计事件；客户端应使用最后持久化的 Sequence 重连补发。

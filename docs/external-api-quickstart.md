# 外部 API 快速开始

本文用一个最小流程验证外部 API：启用监听端口、在 WebUI 创建客户端、发送一次读取请求，再发送一次带幂等键的写请求。

## 1. 启用服务

在配置文件中增加或修改：

```yaml
externalAPI:
  enabled: true
  host: 0.0.0.0
  port: 8420
```

也可以使用环境变量：

```text
EXTERNAL_API_ENABLED=true
EXTERNAL_API_HOST=0.0.0.0
EXTERNAL_API_PORT=8420
```

如果使用 Docker Compose，需要额外映射 `8420`：

```yaml
ports:
  - "8081:8418"
  - "8420:8420"
```

重启服务后，HTTP 基础地址为 `http://<server>:8420`，事件地址为
`ws://<server>:8420/v1/events/ws`。生产环境请在反向代理上终止 TLS，并使用 `https://` / `wss://`。

## 2. 创建 API Client

使用 WebUI 管理员账号进入“系统设置 → 外部 API”，创建一个客户端。也可以调用 WebUI 管理接口：

```http
POST /api/external-clients
Authorization: Bearer <webui-session-token>
Content-Type: application/json

{
  "name": "ops-automation",
  "enabled": true,
  "max_connections": 2,
  "scopes": ["events:subscribe", "channels:read", "dashboard:read"]
}
```

响应中的 `api_key` 只显示一次，格式为 `uoe_<key_id>_<secret>`。请立即保存到密钥管理系统；服务端只保存 secret 摘要，无法找回明文。忘记后使用 WebUI 的 rotate 操作生成新 Key，旧 Key 会立即失效。

新客户端未指定 scope 时，默认授予事件订阅和只读 scope。所有写权限都必须显式授予，建议按用途创建不同客户端并遵循最小权限原则。

## 3. 第一个读取请求

```bash
export UPSTREAM_OPS_API_KEY='uoe_<key_id>_<secret>'
curl --fail-with-body \
  -H "Authorization: Bearer ${UPSTREAM_OPS_API_KEY}" \
  -H "Accept: application/json" \
  http://127.0.0.1:8420/v1/dashboard/summary
```

成功响应使用统一 `data` 包装：

```json
{
  "data": {"...": "..."}
}
```

响应头还会返回 `X-Request-ID` 和 `X-Trace-ID`。外部鉴权、路由和幂等中间件错误包含顶层 `request_id`，普通业务错误不一定包含，因此关联日志应优先读取响应头。可以自行传入同名请求头。上面的 `...` 仅表示包装格式，实际字段示例见[健康接口响应](./external-api-health-responses.md)和[渠道、下游与倍率响应](./external-api-resource-responses.md)。

## 4. 第一个写请求

所有 `POST`、`PUT`、`DELETE` 请求都必须带 `Idempotency-Key`。下面的例子触发一次渠道余额刷新：

```bash
curl --fail-with-body -X POST \
  -H "Authorization: Bearer ${UPSTREAM_OPS_API_KEY}" \
  -H "Idempotency-Key: balance-refresh-channel-12-20260815-001" \
  -H "Content-Type: application/json" \
  http://127.0.0.1:8420/v1/channels/12/refresh-balance
```

相同客户端在 24 小时内使用相同幂等键、方法、路径、查询参数和请求体，会重放第一次响应；把同一个键用于其他请求会得到 `409 idempotency_key_reused`。请求正在执行时会得到 `409 idempotency_in_progress`；请求完成后的响应（包括 5xx）也会被保存并重放，请先核对业务状态再决定是否使用新幂等键重试。

上游密钥揭示的明文不可重放。外部 Agent 管理上游密钥前，请先阅读[授权和分阶段轮换流程](./external-api-keys.md)。旧版写权限需要重新授权，预览和确认分别使用独立幂等键。

设置变更返回 `409 settings_busy` 时，本次变更尚未提交。等待 5 秒后先用 `GET /v1/settings/config?stable=true`（需要 `settings:read`）重新读取并核对配置。确认仍需提交时再用新幂等键，不要自动重试。旧键会重放原冲突。

遇到 `409 settings_changed` 或 `409 settings_saved_not_applied` 时不要自动重试。先用 `GET /v1/settings/config?stable=true` 重读文件，核对并合并修改后，再使用新幂等键提交或应用。旧键仍会重放原冲突。

若重读仍返回 409，请稍后再读，勿提交旧草稿。

## 5. 订阅事件

API Key 必须包含 `events:subscribe`。握手时使用 Bearer Key，连接建立后在超时时间内发送：

```json
{
  "op": "subscribe",
  "event_types": ["monitor.balance.*"],
  "after_sequence": 0
}
```

服务端先返回 `ready`，然后按 `sequence` 发送事件和心跳。客户端应在业务处理成功后保存最后一个 sequence，断线重连时作为 `after_sequence` 发送。完整协议见[事件 WebSocket 参考](./external-event-api.md)。

## 6. 常见错误

| HTTP 状态 | 错误码 | 处理建议 |
| --- | --- | --- |
| `400` | `invalid_json` / `idempotency_key_required` | 检查 JSON 格式，并为写请求补充幂等键 |
| `401` | `unauthorized` | 检查 Bearer Key 是否完整、客户端是否启用、是否过期或已撤销 |
| `403` | `scope_required` | 在 WebUI 为客户端增加错误信息中 `details.scope` 指定的 scope |
| `404` | `not_found` | 检查资源 ID 和路径版本 |
| `409` | `idempotency_key_reused` / `idempotency_in_progress` | 使用新的幂等键，或等待原请求完成 |
| `409` | `settings_busy` | 等待 5 秒后重读并核对配置，禁止自动重试 |
| `409` | `settings_changed` | 文件已被其他写入者修改，重读并合并，禁止自动重试 |
| `409` | `settings_saved_not_applied` | 文件已保存，运行配置未切换，核对后再应用，禁止自动重试 |
| `503` | `external_api_unavailable` / `settings_unavailable` | 检查服务是否启用及运行时依赖 |

错误响应示例：

```json
{
  "error": {
    "code": "scope_required",
    "message": "缺少访问该接口所需的 scope",
    "details": {"scope": "channels:operate"}
  },
  "request_id": "uoe_req_..."
}
```

## 7. 下一步

- [HTTP API 参考](./external-api-reference.md)：完整路由、scope、查询参数和请求体约定。
- [事件 WebSocket 参考](./external-event-api.md)：订阅过滤、游标补发、心跳和错误处理。
- [外部 API 总览](./external-api.md)：部署配置、安全边界和设计说明。

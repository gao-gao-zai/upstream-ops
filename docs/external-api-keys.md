# 外部 Agent 管理上游密钥

这里的 `id` 是 UpstreamOps 上游账号 ID，`key_id` 是该供应商签发的密钥 ID。嵌入部署将下文路径接到 `/api/upstreamops/external` 后。使用独立外部客户端的 Bearer 凭据。不要将明文密钥、凭据、客户信息写入名称、请求标识、幂等键或对话。

## 权限与升级

- 原有 `channels:credentials:read` 可读列表和分组。列表会请求供应商，调用前按操作环境的审批规则取得授权。
- 所有密钥写操作、预览和回执查询需要新增的 `channels:keys:manage`。该权限覆盖**所有上游账号**，默认关闭。授予此权限或轮换带此权限的客户端凭据，需要全渠道范围、外部凭据管理及渠道凭据管理权限。若 Agent 只能接触部分渠道，请勿授予该全局权限。
- 旧 `channels:credentials:write` 单独使用会收到 403。只有 `reveal` 需要同时具备两项权限。创建和轮换仅返回操作回执，不返回明文。新流程不接受 `custom_key`。
- 在 WebUI 评估并按需更新客户端，避免给普通自动化客户端附加明文权限。旧版直接提交的写请求会被拒绝。升级迁移会清除旧密钥写接口的响应正文，保留幂等记录。新版本拒绝重放旧格式的响应。备份和旧版本副本需要单独管理。

## 预览、确认和查询

每个写请求都使用 JSON 和独立的 `Idempotency-Key`。预览会访问上游列表，更新或删除预览在列表脱敏时还会读取目标密钥做内部比对。预览不会创建、修改或删除供应商密钥。调用前说明涉及的上游读取和写入，按客户端的审批规则获取授权。协议中的 `confirm` 表示客户端已确认，服务端无法替代人工审核。

例如上游账号 7 的密钥 9 需要轮换。先发送 `POST /v1/channels/7/api-keys/prepare`。

```json
{"action":"rotate","key_id":9,"create":{"name":"client-next","group":"default","remain_quota":50000}}
```

检查响应的 `data.operation_id`、`provider`、`channel_id`、`current_name`、`key_id`、`command` 及 `expires_at`。预览有效期五分钟。核对额度、分组、有效期、IP 和模型限制后取得明确确认。发送 `POST /v1/channels/7/api-keys/9/rotate`，使用新的幂等键并替换下面的示例操作 ID。

```json
{"action":"rotate","key_id":9,"create":{"name":"client-next","group":"default","remain_quota":50000},"operation_id":"00000000-0000-4000-8000-000000000000","confirm":true}
```

确认必须使用同一客户端和原命令。业务参数、账号身份、目标密钥身份或授权变化可能导致拒绝。每个预览最多执行一次。通过 `GET /v1/channels/7/api-keys/operations/{operation_id}` 查询本客户端的持久化回执，该查询不会请求供应商。

| 状态 | 处理方式 |
| --- | --- |
| `prepared` | 尚未发起上游变更，过期后重新预览 |
| `replacement_created` | 新密钥 ID 在 `result_key_id`，旧密钥仍保留，下游仍需切换 |
| `succeeded` | 操作已成功，揭示的回执不包含密钥 |
| `unknown` | 已占用执行资格，可能仍在执行或结果不明。核对上游列表和实际引用，禁止自动重试或换幂等键再做一次 |

轮换使用明确的新配置，不复制原密钥限制。新密钥产生后，另行授权切换消费者和下游，验证业务并解除旧密钥引用。最后对旧 ID 重新预览 `delete` 并单独确认。此 API 不自动切换 NewAPI、解绑、停止探测或回滚。供应商操作和下游变更之间没有跨系统事务，切换期间应避免并行修改。

## 命令与执行路径

以下路径相对 `/v1/channels/:id/api-keys`。所有操作先将对应命令发到 `POST /prepare`，确认时在原命令顶层增加 `operation_id` 和 `confirm: true`。DELETE 也必须保留 JSON 请求体。

| action | 预览命令中的其他字段 | 确认请求 |
| --- | --- | --- |
| `create` | `create` 对象 | POST 到基础路径 |
| `rotate` | `key_id` 和 `create` 对象 | `POST /:key_id/rotate` |
| `delete` | `key_id` | `DELETE /:key_id` |
| `update` | `key_id` 和 `update` 对象 | `PUT /:key_id` |
| `reveal` | `key_id` | `POST /:key_id/reveal` |

创建时 `name` 必须非空、两端无空白、最多 128 字节且账号内无同名项。创建与轮换示例只展示部分参数，提交前应明确核对限制。不同站点的额度单位不能互换。

- NewAPI 使用正整数 `remain_quota`（站点原始额度单位）或明确的 `unlimited_quota: true`。可指定 `group`、`expired_time`（Unix 秒，-1 表示不设到期时间）、`allow_ips`、`model_limits_enabled`、`model_limits` 和 `cross_group_retry`。
- Sub2API 使用 `quota`（非负数，0 的含义须先核对站点）。可指定正整数 `group_id`、`expires_in_days`、`ip_whitelist`、`ip_blacklist`、`rate_limit_5h`、`rate_limit_1d` 和 `rate_limit_7d`。
- 状态只接受 `active` 和 `disabled`。NewAPI 的状态变更单独提交，例如 `"update":{"status":"disabled"}`。普通编辑是整份替换，必须同时提交 `name`、`group`、`remain_quota`、`unlimited_quota`、`expired_time`、`model_limits_enabled`、`model_limits`、`allow_ips`、`cross_group_retry`。只传名称或把状态和其他字段混用都会被拒绝。核对剩余额度时须留意站点并发消费。
- Sub2API 更新必须显式提供两个 IP 列表，空数组表示清空。有效期使用 `expires_at`，支持 RFC3339 时间。更新会回读列表核对结果。上游忽略了写入、返回值尚未同步或无法核对时，记录为 `unknown`，请先核实，勿自动重试。
- 修改和删除会检查手工绑定、探测计划和专用密钥、原生关联、待恢复的换钥命令，以及原生网关所有可核对的密钥槽位。命中引用或无法排除引用时拒绝执行。独立部署已配置远端下游且无法核实实时槽位时也会拒绝。系统无法发现外部应用私下使用的密钥。
- 明文只在首次成功的 `reveal` 响应中出现，交给受控凭据存储直接处理。同一幂等键重放返回 `409 key_already_revealed`。不要把此响应交给模型或写入日志。

## 错误处理

`400` 表示命令或确认格式错误。权限不足返回 `403`。其他客户端的回执对当前客户端不可见。遇到 `409 key_in_use`、`key_impact_unknown`、`key_identity_unknown`、`key_inventory_incomplete`、`key_name_conflict` 或确认失效时先核对目标和引用。列表只接受总数一致、页码完整且 ID 唯一的结果，最多 100 页和 10000 项。超时、连接中断、`502 key_outcome_unknown` 或任何无法确定提交结果的情况，先查回执和上游状态。除一次性揭示外，同一幂等键和完全相同请求在 24 小时内重放已保存的响应。

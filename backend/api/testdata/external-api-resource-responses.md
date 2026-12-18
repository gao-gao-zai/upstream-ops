# 外部 API 常用资源响应示例

本文补充 [HTTP 路由参考](./external-api-reference.md)，只覆盖渠道列表/详情、下游详情/汇总/渠道、倍率分组/变化历史，以及一个已核实的删除成功响应，不展开全部路由。路径相对于外部服务地址（默认端口 `8420`），不是 WebUI `/api`。

**所有名称、域名、ID、金额、倍率、版本和时间均为虚构示例值。结构来自当前工作区代码静态核对，并非线上抓包或已执行请求。** 示例为特定状态下的完整 JSON；未出现的可选字段见说明。对象键顺序不构成协议。

## 1. 实际返回链路

[cmd/server/main.go](../cmd/server/main.go) 调用 `api.RegisterExternal`：`/v1/events/ws` 交给事件服务器，其他 `/v1/` 请求交给外部 Gin router。即使启动代码调用了事件服务器的 `SetReadDependencies`，HTTP 资源请求也不是依据 [backend/externalapi/read.go](../backend/externalapi/read.go) 的 DTO 输出。

[backend/api/external_router.go](../backend/api/external_router.go) 的 `RegisterExternal` 注册共享业务 handler；`externalResponseMiddleware` 在 handler 输出 JSON 后递归删除敏感键，再重新编码。它不会统一改写数组为分页对象，也不会给成功正文添加 `request_id`。请求关联值由 `X-Request-ID`、`X-Trace-ID` 响应头返回。

GET 请求需 `Authorization: Bearer uoe_<key_id>_<secret>`，权限分别为 `channels:read`、`downstream:read`、`rates:read`。DELETE 示例需要 `downstream:manage` 和 `Idempotency-Key`。本文成功示例均为 HTTP `200`。

| 路由 | 成功时 `data` 形状 |
| --- | --- |
| `GET /v1/channels`，未指定非空 `page/page_size` | 数组 |
| `GET /v1/channels?page=1&page_size=20` | 分页对象 |
| `GET /v1/channels/:id` | 单个对象 |
| `GET /v1/downstream` | 单个对象；未配置时为 `null` |
| `GET /v1/downstream/summary` | 汇总对象 |
| `GET /v1/downstream/channels` | 数组 |
| `GET /v1/rate-groups` | 数组 |
| `GET /v1/rate-changes` | 分页对象 |

上述列表无数据时返回 `[]`，分页接口为 `items: []`。分页字段为 `items/total/page/page_size/pages`，`total` 是筛选后的总记录数；当前实现即使 `total=0` 也返回 `pages=1`。

本文时间字段来自 Go `time.Time`，JSON 为带时区的 RFC 3339 字符串，可含小数秒，不是 Unix 数字。示例用 `+08:00`，不保证所有部署都用这个时区。带 `omitempty` 的指针为 nil 时字段省略，不是 `null`；非 nil 指针指向 `0` 时仍输出。数字为 JSON number，不保证固定小数位数。

## 2. 渠道列表与详情

来源：[backend/api/channels.go](../backend/api/channels.go) 的 `listChannels`、`getChannel`、`channelOutputFor`、`parseChannelPageQuery`；[backend/storage/model.go](../backend/storage/model.go) 的 `Channel`；[backend/storage/channels.go](../backend/storage/channels.go) 的 `List/ListPage`。

### 不分页列表

`GET /v1/channels`：

```json
{
  "data": [
    {
      "id": 11,
      "name": "示例上游 A",
      "type": "newapi",
      "site_url": "https://upstream.example.com",
      "username": "demo-user",
      "sort_order": 1,
      "captcha_type": "turnstile",
      "turnstile_enabled": false,
      "ignore_announcements": false,
      "subscription_enabled": false,
      "proxy_enabled": false,
      "balance_threshold": 10,
      "recharge_multiplier": 1,
      "recharge_multiplier_mode": "divide",
      "monitor_enabled": true,
      "last_balance": 125.5,
      "last_balance_at": "2026-06-01T12:00:00+08:00",
      "today_cost": 3.25,
      "total_cost": 74.5,
      "created_at": "2026-05-01T09:00:00+08:00",
      "updated_at": "2026-06-01T12:00:00+08:00",
      "user_id": "42"
    }
  ]
}
```

### 分页列表

`page` 或 `page_size` 查询值非空就启用分页包装。`page` 默认 `1` 且必须为正整数；`page_size` 默认 `20`，超过 `100` 截为 `100`。**渠道列表单独支持 `page_size=-1` 返回全部记录，但仍为分页包装，`pages=1`。** 此特例不适用于倍率历史。

`GET /v1/channels?page=1&page_size=20`，示例渠道尚无采集结果：

```json
{
  "data": {
    "items": [
      {
        "id": 12,
        "name": "示例上游 B",
        "type": "sub2api",
        "site_url": "https://sub.example.com",
        "username": "demo@example.com",
        "sort_order": 1,
        "captcha_type": "turnstile",
        "turnstile_enabled": false,
        "ignore_announcements": false,
        "subscription_enabled": false,
        "proxy_enabled": false,
        "balance_threshold": 0,
        "recharge_multiplier_mode": "divide",
        "monitor_enabled": true,
        "created_at": "2026-06-01T09:00:00+08:00",
        "updated_at": "2026-06-01T09:00:00+08:00"
      }
    ],
    "total": 1,
    "page": 1,
    "page_size": 20,
    "pages": 1
  }
}
```

### 详情

`GET /v1/channels/12` 与列表元素使用相同 `channelOutput`，不是另一种精简 DTO：

```json
{
  "data": {
    "id": 12,
    "name": "示例上游 B",
    "type": "sub2api",
    "site_url": "https://sub.example.com",
    "username": "demo@example.com",
    "sort_order": 1,
    "captcha_type": "turnstile",
    "turnstile_enabled": false,
    "ignore_announcements": false,
    "subscription_enabled": false,
    "proxy_enabled": false,
    "balance_threshold": 0,
    "recharge_multiplier_mode": "divide",
    "monitor_enabled": true,
    "created_at": "2026-06-01T09:00:00+08:00",
    "updated_at": "2026-06-01T09:00:00+08:00"
  }
}
```

字段说明：

- `id` 为本系统上游渠道 ID；`type` 为字符串 `newapi/sub2api`，不是下游渠道数字类型。`site_url/username` 当前会保留。
- 列表按 `sort_order` 降序、`id` 升序；`monitor_enabled` 为监控开关。上游渠道响应没有 `enabled` 字段。
- `captcha_type`、`turnstile_enabled`、`ignore_announcements`、`subscription_enabled`、`proxy_enabled` 是配置。`captcha_config_id` 为可选数字，nil 时省略。
- `balance_threshold` 是余额阈值，`recharge_multiplier` 是可选充值倍率配置，`recharge_multiplier_mode` 是对应模式，不是余额。
- `last_balance/last_balance_at/today_cost/total_cost` 是可选采集结果，nil 时省略，缺省不等于零。`last_error` 仅非空时输出。
- `user_id` 是可选字符串，NewAPI 渠道可能从凭据或已存会话取得；无可用值或不是 NewAPI 时省略。
- `PasswordCipher` 在模型 JSON 层已隐藏；`credential_mode` 虽是模式仍命中 sanitizer 的 `credential` 子串而被删除；`login_extra_params` 同样被删除。普通读取不输出密码、Cookie 或 Token。

## 3. 下游详情

来源：[backend/api/downstream.go](../backend/api/downstream.go) 的 `makeDownstreamOutput` 和 GET handler；[backend/storage/model.go](../backend/storage/model.go) 的 `Downstream`；[backend/downstream/service.go](../backend/downstream/service.go) 的 `Get/DecodeExcludedUserIDs`。

`GET /v1/downstream`：

```json
{
  "data": {
    "id": 1,
    "name": "示例下游",
    "type": "newapi",
    "site_url": "https://downstream.example.com",
    "user_id": "1",
    "enabled": true,
    "exclude_period_consumed": true,
    "exclude_total_balance": true,
    "exclude_total_consumed": false,
    "exclude_margin": true,
    "remote_version": "v0.0.0-example",
    "remote_role": 100,
    "last_test_at": "2026-06-01T11:55:00+08:00",
    "created_at": "2026-05-01T09:00:00+08:00",
    "updated_at": "2026-06-01T11:55:00+08:00",
    "has_access_token": true,
    "excluded_user_ids": ["99"]
  }
}
```

- 下游为单例配置，没有配置时成功返回 `{"data":null}`，不是连接失败。
- `site_url/user_id` 是当前生产输出的一部分。`has_access_token` 表示已保存加密 Token，不保证仍有效；该布尔键是 sanitizer 明确保留的例外。Token 密文本身通过 `json:"-"` 隐藏。
- `excluded_user_ids` 通常为字符串数组，不是数据库保存的 JSON 字符串；正常保存的空列表为 `[]`，旧记录若保存为空白字符串则解码为 nil，输出 `null`。四个 `exclude_*` 是是否在对应统计中排除这些用户的开关，不会删除统计字段。
- `remote_version/last_error` 非空才出现，`remote_role` 非零才出现，其值来自下游；`last_test_at` 非 nil 才出现。

## 4. 下游汇总

来源：[backend/api/downstream.go](../backend/api/downstream.go) 的 summary handler；[backend/downstream/service.go](../backend/downstream/service.go) 的 `Summary` 结构及方法、`aggregateUsers`、`periodConsumption`、`startOfPeriod`。

`GET /v1/downstream/summary?days=1`：

```json
{
  "data": {
    "user_count": 120,
    "active_user_count": 112,
    "total_balance": 2860.125,
    "total_consumed": 18420.5,
    "period_consumed": 325.75,
    "channel_count": 8,
    "enabled_channel_count": 7,
    "period_days": 1,
    "period_start": "2026-06-01T00:00:00+08:00",
    "period_end": "2026-06-01T12:00:00+08:00",
    "refreshed_at": "2026-06-01T12:00:00+08:00"
  }
}
```

- `days` 默认 `1`，范围 `1..365`。`period_start` 是服务器本地时区当天零点向前移动 `days-1` 天；`period_end` 为聚合时刻，不是固定滚动的 `days * 24h` 窗口。
- `user_count` 是下游报告的用户总数；`active_user_count` 按用户 `status == 1` 计数，不是最近访问人数。排除用户不会从这两个计数扣除。
- `total_balance/total_consumed/period_consumed` 为对应 quota 除以下游 `quota_per_unit` 后保留到四位精度的数值，不是原始 quota 或 Token 数，币种展示应结合下游配置。对应 `exclude_*` 开关影响统计口径。
- `channel_count/enabled_channel_count` 来自下游渠道统计。此示例所有字段均无 `omitempty`。
- 结果按 `days` 缓存 15 秒，命中时 `refreshed_at` 不更新为本次请求时间。未配置下游时此接口返回 404，而非详情接口的 `data:null`；停用或聚合失败走错误响应。

## 5. 下游渠道与绑定

来源：[backend/api/downstream.go](../backend/api/downstream.go)；[backend/downstream/service.go](../backend/downstream/service.go) 的 `RemoteChannel/ListChannels/listChannels/attachDownstreamGroupRatios`；[backend/storage/model.go](../backend/storage/model.go) 的 `DownstreamKeyBinding`。以下已应用外部 sanitizer。

`GET /v1/downstream/channels`：

```json
{
  "data": [
    {
      "id": 201,
      "name": "示例下游渠道",
      "type": 1,
      "status": 1,
      "models": "gpt-4o,gpt-4o-mini",
      "priority": 10,
      "weight": 100,
      "group": "default",
      "groups": ["default", "premium"],
      "downstream_group_ratios": {"default": 1, "premium": 1.5},
      "base_url": "https://upstream.example.com",
      "balance": 125.5,
      "binding": {
        "id": 31,
        "downstream_id": 1,
        "downstream_channel_id": 201,
        "downstream_channel_name": "示例下游渠道",
        "downstream_priority": 10,
        "downstream_weight": 100,
        "upstream_channel_id": 11,
        "upstream_channel_name": "示例上游 A",
        "upstream_group_description": "默认分组",
        "upstream_ratio": 0.8,
        "created_at": "2026-05-02T09:00:00+08:00",
        "updated_at": "2026-06-01T12:00:00+08:00"
      }
    }
  ]
}
```

- `id`、数字 `type/status`、`models`、`priority/weight`、`balance` 来自远端下游渠道。`models` 是字符串，不是数组；不要套用上游 `type` 字符串枚举。
- 服务端内部每页 100 条读取远端，聚合为一个数组，不向调用者返回内部页码。
- `group` 是远端单值，空时可回退到解析后首个分组；`groups` 是解析后的列表，空时省略。`downstream_group_ratios` 按所属分组附加下游倍率，缺失或非正倍率回退 `1`，没有分组时省略。
- `base_url` 为可选字符串指针，nil 时省略；当前 sanitizer 不删除它。无绑定时 `binding` 省略，不是 `null`。
- `binding` 为本地保存的元数据，`downstream_priority/weight` 不保证与当前远端值实时一致。其 `upstream_group_id`、`upstream_group_description`、`upstream_ratio_override`、`upstream_ratio_override_mode`、`upstream_ratio_override_base` 可选；示例无覆写且无分组 ID。
- `upstream_key_id/upstream_key_name/upstream_key_status/upstream_key_group` 因键名含 `upstream_key` 全部被递归删除，**不只是隐藏 Key 明文**。`upstream_group_id/upstream_channel_id/upstream_ratio` 保留。绑定的 `DownstreamGroups` 存储字符串已有 `json:"-"`，渠道顶层 `groups` 才是此处的分组列表。

## 6. 倍率分组

来源：[backend/api/rates.go](../backend/api/rates.go)；[backend/storage/rates.go](../backend/storage/rates.go) 的 `ParseRateScope/RateGroupView/ListRateGroups/loadRateContext`；[backend/storage/model.go](../backend/storage/model.go) 的 `RateSnapshot`。

`GET /v1/rate-groups?scope=all`：

```json
{
  "data": [
    {
      "id": 301,
      "channel_id": 11,
      "model_name": "default",
      "description": "默认分组",
      "ratio": 0.8,
      "initial_ratio": 1,
      "completion_ratio": 1,
      "key_count": 2,
      "first_seen_at": "2026-05-01T09:00:00+08:00",
      "last_seen_at": "2026-06-01T12:00:00+08:00",
      "upstream_name": "示例上游 A",
      "upstream_type": "newapi",
      "bindings": [
        {
          "downstream_channel_id": 201,
          "downstream_channel_name": "示例下游渠道",
          "groups": ["default", "premium"]
        }
      ]
    }
  ]
}
```

- `scope` 可为 `all`（默认）、`with_key`、`bound`，选择全部、有 Key、已绑定的倍率范围，非法值报错。接口不分页，按 `channel_id/model_name` 升序。
- `id` 是快照 ID，`channel_id` 是上游渠道 ID。`model_name` 为沿用的存储字段名，此处可以承载分组名，不能自行改为 `group_name`。
- `group_id` 为可选数字，主要用于提供稳定分组 ID 的上游，本示例为按名称关联的 NewAPI 分组故省略。`description` 非空、`initial_ratio` 非 nil 时出现。
- `ratio` 是当前快照倍率，`completion_ratio` 为补全倍率，`key_count` 是记录的 Key 数。`key_count` 不等于敏感键 `key`，会保留。
- `bindings` 是下游引用数组，无绑定时为 `[]`。其中 `groups` 没有 `omitempty`，底层分组为空或未能解码时可能为 `null`，不能假定总是非空数组。

## 7. 非空倍率变化历史

来源：[backend/api/rates.go](../backend/api/rates.go)；[backend/api/channels.go](../backend/api/channels.go) 的 `parsePageQuery`；[backend/storage/rates.go](../backend/storage/rates.go) 的 `RateChangeView/ListChangeViewsPage`；[backend/storage/model.go](../backend/storage/model.go) 的 `RateChangeLog`。

`GET /v1/rate-changes?channel_id=11&scope=all&page=1&page_size=20`：

```json
{
  "data": {
    "items": [
      {
        "id": 401,
        "channel_id": 11,
        "model_name": "default",
        "old_ratio": 1,
        "new_ratio": 0.8,
        "old_completion_ratio": 1,
        "new_completion_ratio": 1,
        "changed_at": "2026-06-01T12:00:00+08:00",
        "initial_ratio": 1,
        "current_ratio": 0.8,
        "key_count": 2,
        "upstream_name": "示例上游 A",
        "upstream_type": "newapi",
        "bindings": [
          {
            "downstream_channel_id": 201,
            "downstream_channel_name": "示例下游渠道",
            "groups": ["default", "premium"]
          }
        ]
      }
    ],
    "total": 1,
    "page": 1,
    "page_size": 20,
    "pages": 1
  }
}
```

- 始终分页，默认 `page=1&page_size=20`；两者必须为正整数，页大小超过 100 截为 100，不接受 `-1`。`channel_id` 省略或为 `0` 表示不按渠道筛选；`scope` 同上节。
- 按 `changed_at DESC, id DESC` 排序；`id` 为变化日志 ID，不是快照 ID。
- `old_ratio/new_ratio`、`old_completion_ratio/new_completion_ratio` 是本条变更的前后值，不存在 `before/after` 或统一 `ratio` 替代字段。旧值指针 nil 时省略，新值始终输出。`group_id` 同样可选。
- `current_ratio` 来自查询时仍存在的快照，可能不同于历史记录的 `new_ratio`；无快照时省略，`key_count` 保持零值。
- `initial_ratio` 优先随当前快照读取；无快照时取日志初始值；仍为空但有 `old_ratio` 时回退到旧值，否则省略。它不保证等于本条 `old_ratio`。
- `upstream_name/upstream_type/bindings` 是查询时补充的上下文，不是完整历史快照。无绑定时 `bindings: []`，引用中的 `groups` 可能为 `null`。

## 8. 已核实的删除成功响应

`DELETE /v1/downstream`，携带 `downstream:manage` 授权和 `Idempotency-Key`；业务删除成功后为 HTTP `200`：

```json
{
  "data": {
    "deleted": true
  }
}
```

来源：[backend/api/downstream.go](../backend/api/downstream.go) 的 DELETE handler，执行 `DownstreamSvc.Delete()` 后明确返回此对象；[backend/api/external_router.go](../backend/api/external_router.go) 不删除 `deleted`。它不是 `204` 空响应或通用 `success/message` 对象。此例仅说明响应，不建议为验证文档删除真实配置；其他操作成功体须逐个核对，不可外推。

## 9. 脱敏及旧文档差异

- 当前边界是模型 JSON 标签加递归键名过滤，不是统一资源 DTO。`externalSensitiveKey` 按子串过滤 `password/token/secret/cookie/credential/api_key/apikey/config_cipher/login_extra_params/upstream_key` 等，以及精确键 `key/extra`，还包含健康内部字段规则。本文示例按此链路构造。
- 敏感字段被删除，不是替换为 `"***"` 或 `null`；`has_access_token` 等为明确例外。过滤器不自动扫描字符串内容，不应把自由文本脱敏视为无条件保证。动态 map 的键也参与过滤，例如含敏感子串的分组名可能从倍率 map 中移除。
- 当前渠道默认列表、下游渠道列表、倍率分组列表的 `data` 均为数组；指定分页参数的渠道列表和倍率变化历史使用分页对象，调用方应按具体路由解析。
- 本文源码相对链接以 `upstream-ops` 检出目录为基准；仅复制文档到其他项目后，浏览源码仍需原仓库及对应目录结构。
- 不要依据 [backend/externalapi/read.go](../backend/externalapi/read.go) 的 `downstreamView` 推断生产 HTTP 隐藏 `site_url/user_id`，也不要依据其 `downstreamChannelView` 推断不存在 `base_url`。当前生产接线的业务输出包含这些字段，可选性见上文。
- 本文包含当前工作区 [backend/downstream/service.go](../backend/downstream/service.go) 已有的 `downstream_group_ratios` 行为。该文件可能有尚未发布的本地修改；同步到其他检出或对照旧部署时，须同时核对服务版本和实际接线，不能把本文当作所有历史版本的保证。

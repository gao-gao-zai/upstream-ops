# 外部健康 API 响应示例

> 导航：[HTTP API 参考](./external-api-reference.md) · [渠道、下游与倍率响应示例](./external-api-resource-responses.md)

本文覆盖健康曲线对接所需的读取接口和常见健康写操作，不是全部管理接口的完整 Schema。JSON 中的名称、ID、时间和数值为虚构示例，不是线上采集结果；字段结构按当前代码的实际 HTTP 返回路径核对。

## 1. 代码依据与重要差异

生产入口 `cmd/server/main.go` 将 `/v1/*` HTTP 请求交给 `api.RegisterExternal`，只有 `/v1/events/ws` 交给事件服务。响应依据是 `backend/api/health.go`、`backend/health/metrics.go`、`backend/storage/model.go`，然后经过 `backend/api/external_router.go` 的 `sanitizeExternalValueForPath` 过滤。不要把 `backend/externalapi/read.go` 中旧的只读 DTO 当作当前 HTTP 返回结构。

- 成功响应的业务值在 `data` 内；对象、数组、分页对象并不相同。
- 概览的渠道标识在 `data.channels[].target.id`，不是 `data.channels[].target_id`。
- `target.id` 是健康目标 ID；`target.downstream_channel_id` 是下游渠道 ID；`target.upstream_channel_id` 是上游渠道 ID。调用 `/health/channels/:id/*` 使用的是第一个 ID。
- 当前通用过滤器会删除名称含 `token` 的字段，包括统计值 `prompt_tokens`、`completion_tokens`、`cache_tokens`、`total_tokens`，以及观测记录中的 `first_token_ms`。这是当前实现行为，不表示服务端没有采集这些数据。聚合字段 `ttft_p50_ms`、`ttft_p95_ms` 不受影响。
- `upstream_key_*`、`backfill_model`、`backfill_api_format`、`effective_thresholds` 等字段也被过滤。概览分组的 `key`、`poll_interval_min_seconds` 和 `poll_interval_max_seconds` 是显式保留的例外。
- 返回时间是 Go `time.Time` 的 RFC 3339 字符串，可含小数秒和时区偏移；请求的 `start`、`end` 则是 Unix **秒**，不是毫秒。
- 标注为可选的字段通常通过 `omitempty` 缺省，不保证返回 `null`。缺失的指标表示没有样本，不应显示为 0% 或零延迟。

## 2. 健康概览

```http
GET /v1/health/overview?window=1h
Authorization: Bearer <EXTERNAL_API_KEY>
```

所需 scope：`health:read`。成功状态：`200 OK`。

### 有数据的完整结构示例

下面示例在一个时间桶内有 2 次成功的下游请求，展示必返字段及常见可选字段；没有展示的可选字段见后续表格。`probe_consumption` 展示无探测用量的情况。

<!-- response-type: overview -->
```json
{
  "data": {
    "start": "2026-08-04T10:00:00Z",
    "end": "2026-08-04T11:00:00Z",
    "summary": {
      "healthy": 1,
      "degraded": 0,
      "open": 0,
      "half_open": 0,
      "unknown": 0,
      "manual_off": 0,
      "request_count": 2,
      "availability": 1,
      "unknown_count": 0,
      "ignored_count": 0
    },
    "groups": [
      {
        "key": "downstream:default",
        "name": "default",
        "state": "healthy",
        "reason": "该分组近期实际请求表现正常",
        "observed_at": "2026-08-04T10:01:00Z",
        "channel_count": 1,
        "enabled_channel_count": 1,
        "healthy": 1,
        "degraded": 0,
        "open": 0,
        "half_open": 0,
        "unknown": 0,
        "manual_off": 0,
        "poll_interval_min_seconds": 30,
        "poll_interval_max_seconds": 30,
        "metrics": {
          "request_count": 2,
          "success_count": 2,
          "failure_count": 0,
          "client_error_count": 0,
          "ignored_error_count": 0,
          "availability": 1,
          "conservative_availability": 0.34237195288961925,
          "ttft_p50_ms": 200,
          "ttft_p95_ms": 300,
          "latency_p50_ms": 1000,
          "latency_p95_ms": 1500,
          "output_tps_p50": 40,
          "output_tps_p95": 50,
          "downstream_count": 2,
          "upstream_count": 0,
          "unknown_count": 0
        },
        "trend": [
          {
            "time": "2026-08-04T10:00:00Z",
            "availability": 1,
            "ttft_p95_ms": 300,
            "output_tps_p50": 40,
            "request_count": 2
          }
        ],
        "request_metrics": {
          "request_count": 2,
          "success_count": 2,
          "failure_count": 0,
          "client_error_count": 0,
          "ignored_error_count": 0,
          "availability": 1,
          "conservative_availability": 0.34237195288961925,
          "ttft_p50_ms": 200,
          "ttft_p95_ms": 300,
          "latency_p50_ms": 1000,
          "latency_p95_ms": 1500,
          "output_tps_p50": 40,
          "output_tps_p95": 50,
          "downstream_count": 2,
          "upstream_count": 0,
          "unknown_count": 0
        }
      }
    ],
    "channels": [
      {
        "target": {
          "id": 12,
          "downstream_id": 1,
          "downstream_channel_id": 101,
          "name": "Example Channel",
          "remote_status": 1,
          "enabled": true,
          "strategy_healthy_states": [
            "healthy"
          ],
          "auto_backfill_enabled": false,
          "upstream_channel_id": 7,
          "upstream_channel_name": "Example Upstream",
          "upstream_group": "default",
          "last_seen_at": "2026-08-04T10:59:30Z",
          "last_collected_at": "2026-08-04T10:59:30Z",
          "created_at": "2026-08-01T00:00:00Z",
          "updated_at": "2026-08-04T10:59:30Z"
        },
        "downstream_groups": [
          "default"
        ],
        "state": "healthy",
        "observed_at": "2026-08-04T10:01:00Z",
        "metrics": {
          "request_count": 2,
          "success_count": 2,
          "failure_count": 0,
          "client_error_count": 0,
          "ignored_error_count": 0,
          "availability": 1,
          "conservative_availability": 0.34237195288961925,
          "ttft_p50_ms": 200,
          "ttft_p95_ms": 300,
          "latency_p50_ms": 1000,
          "latency_p95_ms": 1500,
          "output_tps_p50": 40,
          "output_tps_p95": 50,
          "downstream_count": 2,
          "upstream_count": 0,
          "unknown_count": 0
        },
        "downstream_failure_matched": 0,
        "request_metrics": {
          "request_count": 2,
          "success_count": 2,
          "failure_count": 0,
          "client_error_count": 0,
          "ignored_error_count": 0,
          "availability": 1,
          "conservative_availability": 0.34237195288961925,
          "ttft_p50_ms": 200,
          "ttft_p95_ms": 300,
          "latency_p50_ms": 1000,
          "latency_p95_ms": 1500,
          "output_tps_p50": 40,
          "output_tps_p95": 50,
          "downstream_count": 2,
          "upstream_count": 0,
          "unknown_count": 0
        }
      }
    ],
    "trend": [
      {
        "time": "2026-08-04T10:00:00Z",
        "availability": 1,
        "ttft_p95_ms": 300,
        "output_tps_p50": 40,
        "request_count": 2
      }
    ],
    "total_availability_trend": [
      {
        "time": "2026-08-04T10:00:00Z",
        "availability": 1,
        "ttft_p95_ms": 300,
        "output_tps_p50": 40,
        "request_count": 2
      }
    ],
    "probe_consumption": {
      "total": {
        "request_count": 0,
        "success_count": 0,
        "usage_record_count": 0,
        "actual_cost": 0
      },
      "plans": [],
      "legacy_observation_count": 0
    }
  }
}
```

### 顶层与渠道字段

| 字段 | 类型 | 含义与边界 |
| --- | --- | --- |
| `start` / `end` | string | 本次统计范围；状态字段来自当前快照，不是指定历史时刻的状态回放 |
| `summary` | object | 仅统计未退役且启用监控的目标；六个状态计数不是所有 `channels` 的简单合计 |
| `summary.request_count` | integer | 有效下游实际请求数，不包含上游补全探测 |
| `summary.availability` | number，可选 | 有效下游请求成功数 / 请求数，范围 0 到 1；没有有效请求则缺省 |
| `groups` | array 或 null | 按下游分组聚合；无分组时当前实现可为 `null` |
| `channels` | array 或 null | 包含禁用或已退役目标；无目标时当前实现可为 `null` |
| `trend` | array | 健康指标趋势，按目标优先选用下游观测，没有有效下游证据时可使用上游观测 |
| `total_availability_trend` | array | 仅有效下游实际请求的趋势，适合绘制总体实际可用率 |
| `probe_consumption` | object | 全局探测请求和用量统计，不限于当前可见或启用的目标 |
| `channels[].target` | object | 目标身份与部分运行配置；与外部 `GET /v1/health/targets` 的单项一样经过字段过滤，不是原始 `storage.HealthTarget` 的全部 JSON 字段 |
| `target.strategy_healthy_states` | array | 策略允许的健康状态；不要把它当作当前状态 |
| `target.probe_plan_id` | integer，可选 | 关联探测计划 |
| `target.auto_backfill_enabled` | boolean | 是否开启自动补全 |
| `target.last_seen_at` | string | 最近一次看到下游渠道的时间 |
| `target.last_collected_at` | string，可选 | 最近一次采集时间 |
| `target.retired_at` | string，可选 | 存在时说明目标已退役 |
| `target.upstream_channel_name` / `target.upstream_group` | string，可选 | 上游归属；未绑定时 `upstream_channel_id` 可为 0 |
| `channels[].downstream_groups` | array | 该目标所属下游分组，不在 `target` 内 |
| `channels[].state` | string | 当前快照状态：`healthy`、`degraded`、`open`、`half_open`、`unknown`、`manual_off` |
| `channels[].reason` / `observed_at` | string，可选 | 状态原因和快照最近证据时间 |
| `channels[].downstream_failure_matched` | integer | 查询范围内已匹配到上游记录的下游失败观测数量 |

### 指标与分组

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `metrics.request_count` | integer | 参与健康计算的有效请求数，等于 `success_count + failure_count` |
| `metrics.success_count` / `failure_count` | integer | 有效成功数 / 失败数 |
| `metrics.ignored_error_count` | integer | 按目标策略排除的观测数，不进入有效请求分母 |
| `metrics.client_error_count` | integer | 被排除的下游客户端错误数，是忽略错误的子集 |
| `metrics.availability` | number，可选 | 成功比例，0 到 1；展示百分比时乘以 100 |
| `metrics.conservative_availability` | number，可选 | 成功比例的 Wilson 下界，用于保守判断；不是另一份实际成功比例 |
| `metrics.ttft_p50_ms` / `ttft_p95_ms` | integer，可选 | 首 Token 延迟 P50 / P95，毫秒 |
| `metrics.latency_p50_ms` / `latency_p95_ms` | integer，可选 | 总延迟 P50 / P95，毫秒 |
| `metrics.output_tps_p50` / `output_tps_p95` | number，可选 | 输出速率 P50 / P95，Token/秒 |
| `metrics.downstream_count` / `upstream_count` | integer | 有效观测中两种来源各自的数量 |
| `groups[].key` | string | 分组标识，当前格式如 `downstream:default`，不是密钥 |
| `groups[].name` | string | 下游分组名 |
| `groups[].channel_count` / `enabled_channel_count` | integer | 未退役目标的总数 / 其中启用监控的数量 |
| `groups[].healthy` 等六个计数 | integer | 组内未退役目标的当前渠道状态数量，包含禁用监控目标；这是渠道快照计数，不是分组自身状态 |
| `groups[].poll_interval_min_seconds` / `poll_interval_max_seconds` | integer | 组内目标的最短 / 最长轮询间隔，秒 |
| `groups[].metrics` / `trend` | object / array | 依请求实际下游分组归属统计有效下游请求；旧记录缺少分组时回退到目标的分组列表 |
| `groups[].state` / `groups[].reason` | string | 按该分组实际下游请求，用全局健康阈值判定；不把组内渠道健康简单合成分组状态 |

没有启用监控目标时分组为 `manual_off`。否则只用该分组评估窗口内的有效下游请求判定 `open` / `degraded` / `unknown` / `healthy`，即使组内某个渠道因探测或其他分组请求已故障，只要本分组实际请求正常仍可判定为健康。不要对分组比例取简单平均来替代 `summary.availability`，旧记录的分组回退也可能让同一请求出现在多个分组里。

`probe_consumption.total` 与 `probe_consumption.plans[]` 均包含 `request_count`、`success_count`、`usage_record_count`、`actual_cost`。每个计划项另外包含 `name` 和可选的 `probe_plan_id`；未关联计划的项可没有 ID。请求计数按探测请求标识去重，`usage_record_count` 是用量记录数，`actual_cost` 是服务端归一化费用之和，不能当作 Token 数。`legacy_observation_count` 是没有探测请求标识的旧观测数。当前 HTTP 过滤后**没有 Token 消耗数量字段**。

### 完全没有目标、观测或探测用量

<!-- response-type: overview -->
```json
{
  "data": {
    "start": "2026-08-04T10:00:00Z",
    "end": "2026-08-04T11:00:00Z",
    "summary": {
      "healthy": 0,
      "degraded": 0,
      "open": 0,
      "half_open": 0,
      "unknown": 0,
      "manual_off": 0,
      "request_count": 0,
      "unknown_count": 0,
      "ignored_count": 0
    },
    "groups": null,
    "channels": null,
    "trend": [],
    "total_availability_trend": [],
    "probe_consumption": {
      "total": {
        "request_count": 0,
        "success_count": 0,
        "usage_record_count": 0,
        "actual_cost": 0
      },
      "plans": [],
      "legacy_observation_count": 0
    }
  }
}
```

前端可以用 `data.groups ?? []`、`data.channels ?? []` 归一化集合，但不要用 `availability ?? 0` 把无数据变成故障。

## 3. 单目标趋势

```http
GET /v1/health/channels/12/trend?window=1h
```

所需 scope：`health:read`。`12` 是健康目标 ID。成功状态：`200 OK`，`data` **直接是数组**，没有 `items` 或 `start/end` 包装。

<!-- response-type: trend -->
```json
{
  "data": [
    {"time": "2026-08-04T10:00:00Z", "availability": 1, "ttft_p95_ms": 300, "output_tps_p50": 40, "request_count": 2},
    {"time": "2026-08-04T10:05:00Z", "availability": 0, "request_count": 1}
  ]
}
```

第二个点的请求全部失败，且没有延迟和速率样本，因此这些可选指标缺省。无观测时返回 `{"data": []}`。

`time` 是时间桶起点，点按时间升序排列。服务端只返回有样本的桶，不会自动填满整个查询区间；空桶应显示为数据缺口。时间向桶边界截断，第一个桶起点可能早于请求的 `start`。

| 查询跨度 | 时间桶宽度 |
| --- | --- |
| 不超过 1 小时 | 5 分钟 |
| 超过 1 小时，不超过 6 小时 | 15 分钟 |
| 超过 6 小时，不超过 24 小时 | 30 分钟 |
| 超过 24 小时，不超过 7 天 | 1 小时 |
| 超过 7 天 | 6 小时 |

概览中的三处趋势数组也使用这一规则。`window` 默认 `1h`，支持 `15m`、`1h`、`6h`、`24h`、`7d`、`30d`；也可成对传入 `start/end`，优先于 `window`，要求 `end > start` 且跨度不超过 31 天。

## 4. 原始观测记录

```http
GET /v1/health/channels/12/observations?window=1h&page=1&page_size=50
```

所需 scope：`health:read`。成功状态：`200 OK`。这是原始观测列表，不等于过滤后参与可用率计算的样本集合。

<!-- response-type: observations -->
```json
{
  "data": {
    "items": [
      {
        "id": 9001,
        "target_id": 12,
        "source": "downstream",
        "source_record_id": "8001",
        "request_id": "example-request-1",
        "downstream_channel_id": 101,
        "downstream_group": "default",
        "upstream_channel_id": 7,
        "channel_name": "Example Channel",
        "model_name": "example-model",
        "success": true,
        "status_code": 200,
        "started_at": "2026-08-04T10:01:00Z",
        "total_latency_ms": 1500,
        "output_duration_ms": 1200,
        "output_tps": 50,
        "output_tps_estimated": false,
        "reconcile_status": "complete",
        "reconcile_attempts": 0,
        "collected_at": "2026-08-04T10:01:30Z",
        "created_at": "2026-08-04T10:01:30Z",
        "updated_at": "2026-08-04T10:01:30Z"
      }
    ],
    "total": 1,
    "page": 1,
    "page_size": 50,
    "pages": 1
  }
}
```

| 字段 | 说明 |
| --- | --- |
| `items[].id` / `target_id` | 本地观测记录 ID / 健康目标 ID |
| `source` / `source_record_id` | 来源（如 `downstream`、`upstream`）和来源记录标识；后者是字符串 |
| `request_id` | 可选，业务请求标识；不是 HTTP 响应头中的链路 ID |
| `probe_request_id` / `probe_plan_id` | 可选，探测请求标识与探测计划 ID |
| `upstream_record_id` | 可选，匹配的上游用量记录 ID |
| `downstream_group` / `model_name` | 可选，实际请求分组和模型名 |
| `success` / `status_code` | 是否成功和可选的 HTTP 状态码 |
| `error_class` / `failure_origin` / `error_message` | 可选，错误分类、失败归属和错误信息 |
| `total_latency_ms` / `output_duration_ms` | 可选，总延迟 / 输出时长，毫秒 |
| `output_tps` / `output_tps_estimated` | 可选输出速率及其是否由估算得到的标记 |
| `reconcile_status` / `reconcile_attempts` | 补全状态和已尝试次数 |
| `match_confidence` / `reconciled_at` | 可选，匹配置信标记与完成补全时间 |

本接口默认 `page=1`、`page_size=50`，存储层将每页条数上限设为 **200**，不是通用索引里原先写的 100。请显式传入合法的正整数且 `page_size <= 200`；当前 handler 回显原始分页值，存储层修正非法值后不会同步修正响应分页元数据。记录按 `started_at DESC` 排序，同一时间的记录没有额外排序保证。

## 5. 状态迁移

```http
GET /v1/health/channels/12/transitions?limit=100
```

所需 scope：`health:read`。成功状态：`200 OK`。仅按目标和 `limit` 查询，**不使用** `window/start/end`。

<!-- response-type: transitions -->
```json
{
  "data": [
    {
      "id": 301,
      "target_id": 12,
      "from_state": "unknown",
      "to_state": "healthy",
      "reason": "健康检查通过",
      "changed_at": "2026-08-04T10:02:00Z"
    }
  ]
}
```

`data` 直接是数组，`reason` 可缺省；按 `changed_at DESC` 返回，同一时间的记录没有额外排序保证。`limit` 默认 100，非正数回退到 100，当前实现没有设置最大值，建议保持合理数量。绘制状态历史应使用这里的 `changed_at`，而不是把可用率趋势点推断成状态切换。

## 6. 常见写操作成功响应

下列接口均要求对应写 scope 和 `Idempotency-Key`；成功均为 `200 OK`。

`POST /v1/health/collect` 和 `POST /v1/health/probe-usage/collect`（`health:operate`）：

```json
{"data": {"collected": true}}
```

`PUT /v1/health/targets` 或 `PUT /v1/health/settings`（`health:manage`），示例更新了 1 个目标：

```json
{"data": {"updated": 1}}
```

`DELETE /v1/health/probe-plans/3`（`health:manage`）：

```json
{"data": {"deleted": true}}
```

## 7. 错误响应的实际差异

缺少 scope 时为 `403 Forbidden`，外部中间件返回 `details` 和顶层 `request_id`：

```json
{
  "error": {
    "code": "scope_required",
    "message": "缺少访问该接口所需的 scope",
    "details": {"scope": "health:read"}
  },
  "request_id": "example-http-request-1"
}
```

查询 `GET /v1/health/overview?window=2h` 为 `400 Bad Request`。普通业务 handler 的 `fail` 错误经外部中间件转换后，**没有**顶层 `request_id`，也没有 `details`：

```json
{
  "error": {
    "code": "bad_request",
    "message": "window 必须是 15m、1h、6h、24h、7d 或 30d"
  }
}
```

两类错误均应优先从响应头读取 `X-Request-ID`、`X-Trace-ID`；不要要求每个错误体都含 `request_id`。外部鉴权/幂等/路由中间件错误的 `details` 无内容时可为 `null`。本次仅记录当前返回行为，没有修改服务端过滤、分页或错误处理逻辑。

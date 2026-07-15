# 事件广播系统

事件系统用于记录和广播内部业务事实，默认不面向普通业务用户。

## 组成

- `backend/eventbus`：事件模型、上下文元数据、进程内订阅与广播。
- `backend/storage/events.go`：`event_logs` 持久化和筛选查询。
- `backend/api/events.go`：列表、详情和 SSE 实时流。
- 前端 `/events`：管理员事件预览页。

发布顺序为：

1. 业务操作成功；
2. `EventBus.Publish` 将事件写入 `event_logs`；
3. 按全局 `Sequence` 向每个进程内订阅者的有界队列顺序广播。

订阅者失败或 panic 不会影响业务流程。SSE 消费者过慢时可能丢弃实时副本，但已持久化的事件仍可通过列表接口查询。可靠订阅者队列满时会收到 overflow 并断开，随后使用 Sequence 从事件日志补发。

供外部程序使用的独立 WebSocket API、机器凭据和协议见 [external-event-api.md](external-event-api.md)。

## API

- `GET /api/events`
- `GET /api/events/:id`
- `GET /api/events/stream`

列表和实时流支持：

- `type`
- `source`
- `aggregate_type`
- `aggregate_id`
- `severity`
- `visibility`
- `trace_id`
- `correlation_id`
- `search`
- `start` / `end`（RFC3339）

## 发布事件

业务服务通过 `SetEventPublisher` 注入发布器：

```go
service.SetEventPublisher(events)
```

操作成功后发布已经发生的事实：

```go
s.publish(ctx, eventbus.Event{
    Type:          "channel.created",
    Source:        "channel",
    AggregateType: "channel",
    AggregateID:   fmt.Sprint(channel.ID),
    Summary:       "创建上游渠道",
    Data: map[string]any{
        "channel_id": channel.ID,
        "name":       channel.Name,
    },
})
```

禁止在 `Data` 中放入密码、Cookie、Token、API Key 明文或其它凭据。

## 保留策略

`scheduler.retention.eventLogsDays` 控制事件记录保留天数，默认 180 天。设置为 `0` 表示永久保留。

## 可靠性边界

当前实现是“业务提交后同步写事件表 + 进程内广播”。事件写入失败不会回滚已经完成的业务操作。

如果未来要求业务数据与事件绝对一致，应升级为 Transactional Outbox：在同一个数据库事务中写业务数据和 outbox，再由后台 worker 投递。

# 事件广播系统

事件系统用于记录和广播内部业务事实，默认不面向普通业务用户。

## 组成

- `backend/eventbus`：事件模型、上下文元数据、进程内订阅与广播。
- `backend/storage/events.go`：`event_logs` 持久化和筛选查询。
- `backend/api/events.go`：列表、详情和 SSE 实时流。
- 前端 `/events`：管理员事件预览页。

普通业务事件采用以下发布顺序。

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

普通事件在业务提交后写入事件表。事件写入失败不会回滚已经完成的业务操作。

独立版和 NewAPI 集成版均将健康快照刷新产生的状态变化、故障确认和探测缺失相关事件与快照、转换记录写入同一个数据库事务。每批事件按目标处理顺序分配连续的全局序号，提交后才向进程内订阅者广播。如果写事件失败，快照及转换一起回滚，缺失提醒计时器也保留原值。下一次刷新可以重新评估。单独编辑设置时产生的提醒解除仍走普通事件路径。

如果提交后进程在广播中退出，策略消费者和原生通知桥会按保存的消费位置从 `event_logs` 重放。新启用通知桥时会先保存当前高水位，包括零，再启动被动采集。首次读取或保存消费位置连续三次失败会阻止该 Worker 启动，需先恢复数据库可用性。通知桥关闭时不要求初始化该位置。

持久化保证只覆盖已提交的事件记录。实时订阅仍依赖有界队列，外部接收方需要按事件标识去重。消费者还需在日志保留期内追上进度。探测缺失的等待起点仍在内存中，重启后会重新计时。

package eventbus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"

	"github.com/bejix/upstream-ops/backend/storage"
)

type Subscriber func(context.Context, Event) error

// Bus 先持久化事件，再按 Sequence 向每个进程内订阅者顺序广播。
//
// 发布过程只向订阅者的有界队列写入，不等待订阅者执行。普通订阅者队列满时丢弃
// 实时副本；可靠订阅者队列满时会收到 overflow 信号并停止接收，调用方应断开连接
// 后使用 Sequence 从持久化事件日志补发。
type Bus struct {
	repo *storage.Events
	log  *slog.Logger

	publishGate chan struct{}
	memorySeq   uint64

	mu          sync.RWMutex
	nextID      uint64
	subscribers map[uint64]*namedSubscriber
}

type namedSubscriber struct {
	name       string
	handler    Subscriber
	queue      chan Event
	ctx        context.Context
	cancel     context.CancelFunc
	reliable   bool
	overflow   chan struct{}
	overflowMu sync.Once
}

func New(repo *storage.Events, log *slog.Logger) *Bus {
	return &Bus{
		repo:        repo,
		publishGate: make(chan struct{}, 1),
		log:         log,
		subscribers: make(map[uint64]*namedSubscriber),
	}
}

func (b *Bus) Publish(ctx context.Context, event Event) error {
	if ctx == nil {
		ctx = context.Background()
	}

	// 持久化和投递入队必须使用同一把锁，否则并发 Publish 可能按 11、10 的顺序
	// 进入订阅队列，破坏 Sequence 的顺序语义。
	b.publishGate <- struct{}{}
	defer func() { <-b.publishGate }()

	record, err := prepareRecord(ctx, &event)
	if err != nil {
		return err
	}
	if b.repo != nil {
		if err := b.repo.Append(&record); err != nil {
			return fmt.Errorf("persist event: %w", err)
		}
		event.Sequence = record.Sequence
	} else {
		b.memorySeq++
		event.Sequence = b.memorySeq
	}

	b.broadcast(event)
	return nil
}

func prepareRecord(ctx context.Context, event *Event) (storage.EventRecord, error) {
	if err := normalize(event, ctx); err != nil {
		return storage.EventRecord{}, err
	}
	dataJSON, err := json.Marshal(event.Data)
	if err != nil {
		return storage.EventRecord{}, fmt.Errorf("marshal event data: %w", err)
	}
	actorJSON := []byte(nil)
	if event.Actor != nil {
		actorJSON, err = json.Marshal(event.Actor)
		if err != nil {
			return storage.EventRecord{}, fmt.Errorf("marshal event actor: %w", err)
		}
	}
	return storage.EventRecord{
		ID:            event.ID,
		Type:          event.Type,
		Version:       event.Version,
		Source:        event.Source,
		AggregateType: event.AggregateType,
		AggregateID:   event.AggregateID,
		OccurredAt:    event.OccurredAt,
		Severity:      string(event.Severity),
		Visibility:    string(event.Visibility),
		ActorJSON:     string(actorJSON),
		TraceID:       event.TraceID,
		CorrelationID: event.CorrelationID,
		CausationID:   event.CausationID,
		Summary:       event.Summary,
		DataJSON:      string(dataJSON),
	}, nil
}

// Batch collects events for one business transaction. Records and live
// copies stay in the same order. No subscriber can see a rolled-back batch.
type Batch struct {
	events  []Event
	records []storage.EventRecord
	err     error
}

func (p *Batch) Publish(ctx context.Context, event Event) error {
	if p.err != nil {
		return p.err
	}
	record, err := prepareRecord(ctx, &event)
	if err != nil {
		p.err = err
		return err
	}
	p.events = append(p.events, event)
	p.records = append(p.records, record)
	return nil
}

// Records returns the slice to persist in the caller's transaction. The
// storage layer assigns its sequences in place.
func (p *Batch) Records() ([]storage.EventRecord, error) {
	return p.records, p.err
}

// CommitBatch serializes the transaction with Publish and ReliableStream.
// The callback must persist batch.Records() in the same DB as the bus and
// return only after commit. Subscribers replay from that log after restart.
func (b *Bus) CommitBatch(ctx context.Context, commit func(*Batch) error) error {
	select {
	case b.publishGate <- struct{}{}:
		defer func() { <-b.publishGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var batch Batch
	if err := commit(&batch); err != nil {
		return err
	}
	if batch.err != nil {
		return batch.err
	}
	for i, event := range batch.events {
		event.Sequence = batch.records[i].Sequence
		b.broadcast(event)
	}
	return nil
}

func (b *Bus) Durable() bool { return b.repo != nil }

// Caller holds publishGate.
func (b *Bus) broadcast(event Event) {
	var overflowed []uint64
	b.mu.RLock()
	for id, subscriber := range b.subscribers {
		select {
		case subscriber.queue <- event:
		default:
			if subscriber.reliable {
				subscriber.signalOverflow()
				overflowed = append(overflowed, id)
			} else if b.log != nil {
				b.log.Warn("event subscriber queue full; dropping live copy",
					"subscriber", subscriber.name,
					"event", event.Type,
					"sequence", event.Sequence,
				)
			}
		}
	}
	b.mu.RUnlock()
	if len(overflowed) > 0 {
		b.mu.Lock()
		for _, id := range overflowed {
			delete(b.subscribers, id)
		}
		b.mu.Unlock()
	}
}

func (s *namedSubscriber) signalOverflow() {
	s.overflowMu.Do(func() { close(s.overflow) })
}

func (b *Bus) runSubscriber(subscriber *namedSubscriber) {
	for {
		select {
		case <-subscriber.ctx.Done():
			return
		case event := <-subscriber.queue:
			b.deliver(subscriber.ctx, subscriber, event)
		}
	}
}

func (b *Bus) deliver(ctx context.Context, subscriber *namedSubscriber, event Event) {
	defer func() {
		if recovered := recover(); recovered != nil && b.log != nil {
			b.log.Error("event subscriber panic", "subscriber", subscriber.name, "event", event.Type, "panic", recovered)
		}
	}()
	if err := subscriber.handler(ctx, event); err != nil && b.log != nil {
		b.log.Warn("event subscriber failed", "subscriber", subscriber.name, "event", event.Type, "err", err)
	}
}

func (b *Bus) subscribe(name string, buffer int, reliable bool, handler Subscriber) (<-chan struct{}, func()) {
	if handler == nil {
		closed := make(chan struct{})
		close(closed)
		return closed, func() {}
	}
	if buffer <= 0 {
		buffer = 64
	}
	ctx, cancelContext := context.WithCancel(context.Background())
	subscriber := &namedSubscriber{
		name:     name,
		handler:  handler,
		queue:    make(chan Event, buffer),
		ctx:      ctx,
		cancel:   cancelContext,
		reliable: reliable,
		overflow: make(chan struct{}),
	}

	b.mu.Lock()
	b.nextID++
	id := b.nextID
	b.subscribers[id] = subscriber
	b.mu.Unlock()
	go b.runSubscriber(subscriber)

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			b.mu.Lock()
			delete(b.subscribers, id)
			b.mu.Unlock()
			subscriber.cancel()
		})
	}
	return subscriber.overflow, cancel
}

func (b *Bus) Subscribe(name string, handler Subscriber) func() {
	_, cancel := b.subscribe(name, 256, false, handler)
	return cancel
}

// Stream 创建一个有界实时事件流。消费者太慢时丢弃实时副本，但持久化记录不会丢。
func (b *Bus) Stream(buffer int) (<-chan Event, func()) {
	if buffer <= 0 {
		buffer = 64
	}
	ch := make(chan Event, buffer)
	_, cancel := b.subscribe("stream", buffer, false, func(ctx context.Context, event Event) error {
		select {
		case ch <- event:
		case <-ctx.Done():
		default:
		}
		return nil
	})
	return ch, cancel
}

// ReliableStream 原子地注册可靠实时订阅并读取当时的持久化高水位。
//
// 调用方先补发 (afterSequence, highWatermark]，再消费 live 中 Sequence 大于
// highWatermark 的事件，即可在历史补发和实时流切换时避免缺口和重复。
func (b *Bus) ReliableStream(buffer int) (
	live <-chan Event,
	overflow <-chan struct{},
	highWatermark uint64,
	cancel func(),
	err error,
) {
	if buffer <= 0 {
		buffer = 256
	}
	ch := make(chan Event)

	b.publishGate <- struct{}{}
	defer func() { <-b.publishGate }()
	overflow, cancel = b.subscribe("external-api", buffer, true, func(ctx context.Context, event Event) error {
		select {
		case ch <- event:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if b.repo != nil {
		highWatermark, err = b.repo.HighWatermark()
		if err != nil {
			cancel()
			return nil, nil, 0, func() {}, err
		}
	} else {
		highWatermark = b.memorySeq
	}
	return ch, overflow, highWatermark, cancel, nil
}

func (b *Bus) Replay(after, through uint64, limit int) ([]Event, error) {
	if b.repo == nil {
		return []Event{}, nil
	}
	records, err := b.repo.ListRange(after, through, limit)
	if err != nil {
		return nil, err
	}
	events := make([]Event, 0, len(records))
	for i := range records {
		event, decodeErr := eventFromRecord(&records[i])
		if decodeErr != nil {
			return nil, decodeErr
		}
		events = append(events, event)
	}
	return events, nil
}

func (b *Bus) EarliestSequence() (uint64, error) {
	if b.repo == nil {
		if b.memorySeq == 0 {
			return 0, nil
		}
		return 1, nil
	}
	return b.repo.EarliestSequence()
}

func (b *Bus) List(filter storage.EventFilter) ([]Event, int64, error) {
	if b.repo == nil {
		return []Event{}, 0, nil
	}
	records, total, err := b.repo.List(filter)
	if err != nil {
		return nil, 0, err
	}
	events := make([]Event, 0, len(records))
	for i := range records {
		event, decodeErr := eventFromRecord(&records[i])
		if decodeErr != nil {
			return nil, 0, decodeErr
		}
		events = append(events, event)
	}
	return events, total, nil
}

func (b *Bus) Find(id string) (*Event, error) {
	if b.repo == nil {
		return nil, fmt.Errorf("event store is disabled")
	}
	record, err := b.repo.Find(id)
	if err != nil {
		return nil, err
	}
	event, err := eventFromRecord(record)
	if err != nil {
		return nil, err
	}
	return &event, nil
}

func eventFromRecord(record *storage.EventRecord) (Event, error) {
	event := Event{
		Sequence:      record.Sequence,
		ID:            record.ID,
		Type:          record.Type,
		Version:       record.Version,
		Source:        record.Source,
		AggregateType: record.AggregateType,
		AggregateID:   record.AggregateID,
		OccurredAt:    record.OccurredAt,
		Severity:      Severity(record.Severity),
		Visibility:    Visibility(record.Visibility),
		TraceID:       record.TraceID,
		CorrelationID: record.CorrelationID,
		CausationID:   record.CausationID,
		Summary:       record.Summary,
		Data:          map[string]any{},
	}
	if record.DataJSON != "" {
		if err := json.Unmarshal([]byte(record.DataJSON), &event.Data); err != nil {
			return Event{}, fmt.Errorf("decode event %s data: %w", record.ID, err)
		}
	}
	if record.ActorJSON != "" {
		var actor Actor
		if err := json.Unmarshal([]byte(record.ActorJSON), &actor); err != nil {
			return Event{}, fmt.Errorf("decode event %s actor: %w", record.ID, err)
		}
		event.Actor = &actor
	}
	return event, nil
}

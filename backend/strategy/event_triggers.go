package strategy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
)

const (
	EventTriggerUpstreamRate  = "upstream_rate_changed"
	EventTriggerChannelHealth = "channel_health_changed"
	EventTriggerChannelBind   = "channel_binding_changed"
	EventTriggerMarginData    = "margin_data_updated"
)

var eventTriggerOrder = []string{
	EventTriggerUpstreamRate,
	EventTriggerChannelHealth,
	EventTriggerChannelBind,
	EventTriggerMarginData,
}

var eventTriggerPlanNames = map[string]string{
	EventTriggerUpstreamRate:  "event:upstream_rate",
	EventTriggerChannelHealth: "event:channel_health",
	EventTriggerChannelBind:   "event:channel_binding",
	EventTriggerMarginData:    "event:margin_data",
}

var errInvalidStrategyEvent = errors.New("invalid strategy trigger event")
var errReliableStreamOverflow = errors.New("reliable strategy event stream overflow")
var errEventTriggerManagerClosed = errors.New("event trigger manager is closed")

type reliableEventSource interface {
	ReliableStream(int) (<-chan eventbus.Event, <-chan struct{}, uint64, func(), error)
	Replay(after, through uint64, limit int) ([]eventbus.Event, error)
}

type eventTriggerStore interface {
	ConsumerOffset(string) (uint64, error)
	AcknowledgeStrategyEvent(string, uint64, *storage.StrategyTriggerInbox, time.Duration) error
	OpenStrategyTriggers(string, time.Time, int) ([]storage.StrategyTriggerInbox, error)
	ClaimStrategyTriggers(string, []uint, string, time.Time, time.Time) ([]storage.StrategyTriggerInbox, error)
	CompleteStrategyTriggers(string, string, []uint, time.Time) error
	RetryStrategyTriggers(string, string, []uint, time.Time, string) error
}

func normalizeEventTriggers(values []string) ([]string, error) {
	selected := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		known := false
		for _, candidate := range eventTriggerOrder {
			if value == candidate {
				known = true
				break
			}
		}
		if !known {
			return nil, fmt.Errorf("不支持的策略事件触发器 %q", value)
		}
		selected[value] = struct{}{}
	}
	out := make([]string, 0, len(selected))
	for _, value := range eventTriggerOrder {
		if _, ok := selected[value]; ok {
			out = append(out, value)
		}
	}
	return out, nil
}

func eventTriggerEnabled(policy *storage.StrategyPolicy, trigger string) bool {
	if policy == nil || !policy.Enabled {
		return false
	}
	for _, value := range policy.EventTriggers {
		if value == trigger {
			return true
		}
	}
	return false
}

type eventTriggerTarget interface {
	Policy() (*storage.StrategyPolicy, error)
	Evaluate(context.Context, string) (*PlanDetail, error)
	IsUpstreamChannelBound(uint) (bool, error)
}

// EventTriggerManager translates business events into coalesced strategy
// evaluations. It intentionally remains separate from cron scheduling so every
// trigger path uses the same planner and execution gates.
type EventTriggerManager struct {
	target    eventTriggerTarget
	publisher eventbus.Publisher
	log       *slog.Logger

	mu            sync.Mutex
	timer         *time.Timer
	generation    uint64
	pending       map[string]eventbus.Event
	closed        bool
	running       sync.WaitGroup
	consumeCancel context.CancelFunc
	workerWake    chan struct{}

	// runCtx parents event-triggered evaluations. Close lets them finish for
	// closeGrace, then cancels runCtx and waits at most closeCancelWait so a
	// slow evaluation cannot block process shutdown indefinitely.
	runCtx          context.Context
	runCancel       context.CancelFunc
	closeGrace      time.Duration
	closeCancelWait time.Duration
}

func NewEventTriggerManager(target eventTriggerTarget, publisher eventbus.Publisher, log *slog.Logger) *EventTriggerManager {
	if publisher == nil {
		publisher = eventbus.NopPublisher{}
	}
	runCtx, runCancel := context.WithCancel(context.Background())
	return &EventTriggerManager{
		target: target, publisher: publisher, log: log,
		pending: make(map[string]eventbus.Event), workerWake: make(chan struct{}, 1),
		runCtx: runCtx, runCancel: runCancel,
		closeGrace: 10 * time.Second, closeCancelWait: 5 * time.Second,
	}
}

func (m *EventTriggerManager) HandleEvent(_ context.Context, event eventbus.Event) error {
	if m == nil || m.target == nil {
		return nil
	}
	trigger, delay, accepted, err := m.classifyEvent(event)
	if err != nil || !accepted {
		return err
	}
	if !m.enqueue(trigger, event, delay) {
		return errEventTriggerManagerClosed
	}
	return nil
}

func (m *EventTriggerManager) classifyEvent(event eventbus.Event) (string, time.Duration, bool, error) {
	trigger, ok := strategyTriggerForEvent(event)
	if !ok {
		return "", 0, false, nil
	}
	policy, err := m.target.Policy()
	if err != nil {
		return "", 0, false, fmt.Errorf("load strategy policy for event trigger: %w", err)
	}
	if !eventTriggerEnabled(policy, trigger) {
		return "", 0, false, nil
	}
	if trigger == EventTriggerUpstreamRate {
		channelValue := event.Data["channel_id"]
		if channelValue == nil {
			channelValue = event.Data["upstream_channel_id"]
		}
		channelID, ok := eventUint(channelValue)
		if !ok || channelID == 0 {
			return "", 0, false, fmt.Errorf("%w: rate event is missing channel_id", errInvalidStrategyEvent)
		}
		bound, err := m.target.IsUpstreamChannelBound(channelID)
		if err != nil {
			return "", 0, false, fmt.Errorf("check upstream binding for event trigger: %w", err)
		}
		if !bound {
			return "", 0, false, nil
		}
	}
	delay := time.Duration(policy.EventDebounceSecs) * time.Second
	if delay < 0 {
		delay = 0
	}
	return trigger, delay, true, nil
}

// Start launches a durable strategy-event consumer. Events are first replayed
// from the persisted consumer offset and then read from an atomic reliable
// stream. A stream overflow simply causes the consumer to reconnect and replay
// from its last acknowledged sequence.
func (m *EventTriggerManager) Start(ctx context.Context, source reliableEventSource, store eventTriggerStore, consumer string) error {
	if m == nil {
		return errors.New("event trigger manager is nil")
	}
	if source == nil || store == nil {
		return errors.New("reliable event source and trigger store are required")
	}
	consumer = strings.TrimSpace(consumer)
	if consumer == "" {
		return errors.New("event consumer name is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	last, err := store.ConsumerOffset(consumer)
	if err != nil {
		return fmt.Errorf("load event consumer offset: %w", err)
	}
	consumeCtx, cancel := context.WithCancel(ctx)
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		cancel()
		return errors.New("event trigger manager is closed")
	}
	if m.consumeCancel != nil {
		m.mu.Unlock()
		cancel()
		return fmt.Errorf("event consumer %q is already running", consumer)
	}
	m.consumeCancel = cancel
	m.running.Add(2)
	m.mu.Unlock()
	go func() {
		defer m.running.Done()
		m.consumeLoop(consumeCtx, source, store, consumer, last)
	}()
	go func() {
		defer m.running.Done()
		m.workerLoop(consumeCtx, store, consumer)
	}()
	m.wakeWorker()
	return nil
}

func (m *EventTriggerManager) consumeLoop(ctx context.Context, source reliableEventSource, store eventTriggerStore, consumer string, last uint64) {
	defer func() {
		m.mu.Lock()
		m.consumeCancel = nil
		m.mu.Unlock()
	}()
	backoff := 100 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		err := m.consumeSession(ctx, source, store, consumer, &last)
		if err == nil || errors.Is(err, context.Canceled) {
			if ctx.Err() != nil {
				return
			}
			backoff = 100 * time.Millisecond
			continue
		}
		if errors.Is(err, errReliableStreamOverflow) {
			if m.log != nil {
				m.log.Warn("strategy event stream overflow; replaying from offset", "consumer", consumer, "sequence", last)
			}
			backoff = 100 * time.Millisecond
			continue
		}
		if m.log != nil {
			m.log.Warn("strategy event consumer paused; retrying", "consumer", consumer, "sequence", last, "err", err)
		}
		if !waitForConsumerRetry(ctx, backoff) {
			return
		}
		if backoff < 5*time.Second {
			backoff *= 2
			if backoff > 5*time.Second {
				backoff = 5 * time.Second
			}
		}
	}
}

func waitForConsumerRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (m *EventTriggerManager) consumeSession(ctx context.Context, source reliableEventSource, store eventTriggerStore, consumer string, last *uint64) error {
	live, overflow, highWatermark, cancel, err := source.ReliableStream(256)
	if err != nil {
		return fmt.Errorf("open reliable event stream: %w", err)
	}
	defer cancel()

	buffer := newLiveEventBuffer()
	drainCtx, stopDrain := context.WithCancel(ctx)
	defer stopDrain()
	go buffer.drain(drainCtx, live, overflow)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		events, replayErr := source.Replay(*last, highWatermark, 256)
		if replayErr != nil {
			return fmt.Errorf("replay strategy events: %w", replayErr)
		}
		if len(events) == 0 {
			break
		}
		for _, event := range events {
			if event.Sequence <= *last {
				continue
			}
			if err := m.handleConsumedEvent(ctx, store, consumer, event, last); err != nil {
				return err
			}
		}
		if len(events) < 256 {
			break
		}
	}

	for {
		event, overflowed, ok := buffer.next(ctx)
		if overflowed {
			return errReliableStreamOverflow
		}
		if !ok {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return errReliableStreamOverflow
		}
		if event.Sequence <= *last {
			continue
		}
		if err := m.handleConsumedEvent(ctx, store, consumer, event, last); err != nil {
			return err
		}
	}
}

func (m *EventTriggerManager) handleConsumedEvent(ctx context.Context, store eventTriggerStore, consumer string, event eventbus.Event, last *uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	trigger, delay, accepted, err := m.classifyEvent(event)
	if err != nil {
		if errors.Is(err, errInvalidStrategyEvent) {
			if m.log != nil {
				m.log.Warn("ignoring malformed strategy trigger event", "event", event.Type, "sequence", event.Sequence, "err", err)
			}
		} else {
			return fmt.Errorf("handle strategy event %d: %w", event.Sequence, err)
		}
	}
	if event.Sequence == 0 {
		return nil
	}
	var inbox *storage.StrategyTriggerInbox
	if accepted {
		dataJSON, marshalErr := json.Marshal(event.Data)
		if marshalErr != nil {
			return fmt.Errorf("encode strategy event %d: %w", event.Sequence, marshalErr)
		}
		now := time.Now()
		inbox = &storage.StrategyTriggerInbox{
			EventID: event.ID, TriggerType: trigger, EventType: event.Type,
			OccurredAt: event.OccurredAt, TraceID: event.TraceID,
			CorrelationID: event.CorrelationID, CausationID: event.CausationID,
			DataJSON: string(dataJSON), ReadyAt: now.Add(delay), NextAttemptAt: now.Add(delay),
		}
	}
	// Cancellation during policy lookup leaves this event for the next
	// replay. Once acknowledged, always advance last with the durable offset.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := store.AcknowledgeStrategyEvent(consumer, event.Sequence, inbox, maxTriggerWait(delay)); err != nil {
		return fmt.Errorf("save event consumer offset %d: %w", event.Sequence, err)
	}
	*last = event.Sequence
	if inbox != nil {
		m.wakeWorker()
	}
	return nil
}

func maxTriggerWait(debounce time.Duration) time.Duration {
	wait := 4 * debounce
	if wait < 2*time.Minute {
		wait = 2 * time.Minute
	}
	return wait
}

func (m *EventTriggerManager) wakeWorker() {
	select {
	case m.workerWake <- struct{}{}:
	default:
	}
}

func (m *EventTriggerManager) workerLoop(ctx context.Context, store eventTriggerStore, consumer string) {
	for ctx.Err() == nil {
		now := time.Now()
		items, err := store.OpenStrategyTriggers(consumer, now, 256)
		if err != nil {
			if m.log != nil {
				m.log.Warn("load strategy trigger inbox failed", "consumer", consumer, "err", err)
			}
			if !m.waitForWorker(ctx, time.Second) {
				return
			}
			continue
		}
		ids, nextWake := readyTriggerIDs(items, now)
		if len(ids) == 0 {
			if !m.waitForWorker(ctx, nextWake) {
				return
			}
			continue
		}

		if ctx.Err() != nil {
			return
		}
		leaseToken := eventbus.NewID()
		claimed, err := store.ClaimStrategyTriggers(
			consumer, ids, leaseToken, now, now.Add(6*time.Minute),
		)
		if err != nil {
			if m.log != nil {
				m.log.Warn("claim strategy trigger inbox failed", "consumer", consumer, "err", err)
			}
			if !m.waitForWorker(ctx, time.Second) {
				return
			}
			continue
		}
		if len(claimed) == 0 {
			continue
		}

		claimedIDs := strategyTriggerIDs(claimed)
		// Release a claim that raced cancellation without starting a new evaluation.
		err = ctx.Err()
		if err == nil {
			err = m.evaluateInboxBatch(ctx, claimed)
		}
		finishedAt := time.Now()
		if err == nil {
			completeErr := retryInboxTransition(ctx, func() error {
				return store.CompleteStrategyTriggers(consumer, leaseToken, claimedIDs, finishedAt)
			})
			if completeErr != nil && !errors.Is(completeErr, context.Canceled) {
				if m.log != nil {
					m.log.Warn("complete strategy trigger inbox failed", "consumer", consumer, "err", completeErr)
				}
			}
			if ctx.Err() != nil {
				return
			}
			continue
		}
		delay := strategyTriggerRetryDelay(claimed)
		if ctx.Err() != nil {
			delay = 0
		}
		retryErr := retryInboxTransition(ctx, func() error {
			return store.RetryStrategyTriggers(consumer, leaseToken, claimedIDs, finishedAt.Add(delay), err.Error())
		})
		if retryErr != nil && !errors.Is(retryErr, context.Canceled) {
			if m.log != nil {
				m.log.Warn("schedule strategy trigger retry failed", "consumer", consumer, "err", retryErr)
			}
		} else if m.log != nil {
			m.log.Warn("strategy trigger evaluation will retry", "consumer", consumer, "events", len(claimed), "after", delay, "err", err)
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func retryInboxTransition(ctx context.Context, operation func() error) error {
	backoff := 100 * time.Millisecond
	for {
		if err := operation(); err == nil {
			return nil
		} else if errors.Is(err, storage.ErrStrategyTriggerLeaseLost) {
			return err
		} else if ctx.Err() != nil {
			return errors.Join(ctx.Err(), err)
		}
		if !waitForConsumerRetry(ctx, backoff) {
			return ctx.Err()
		}
		if backoff < 5*time.Second {
			backoff *= 2
			if backoff > 5*time.Second {
				backoff = 5 * time.Second
			}
		}
	}
}

func readyTriggerIDs(items []storage.StrategyTriggerInbox, now time.Time) ([]uint, time.Duration) {
	ids := make([]uint, 0, len(items))
	var next time.Time
	for _, item := range items {
		dueAt := item.ReadyAt
		if item.NextAttemptAt.After(dueAt) {
			dueAt = item.NextAttemptAt
		}
		if item.Status == storage.StrategyTriggerProcessing {
			if item.LeaseUntil == nil {
				dueAt = now
			} else {
				dueAt = *item.LeaseUntil
			}
		}
		if !dueAt.After(now) {
			ids = append(ids, item.ID)
			continue
		}
		if next.IsZero() || dueAt.Before(next) {
			next = dueAt
		}
	}
	if len(ids) > 0 {
		return ids, 0
	}
	if next.IsZero() {
		return nil, time.Minute
	}
	delay := time.Until(next)
	if delay < 0 {
		delay = 0
	}
	return nil, delay
}

func (m *EventTriggerManager) waitForWorker(ctx context.Context, delay time.Duration) bool {
	if delay < 0 {
		delay = 0
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-m.workerWake:
		return true
	case <-timer.C:
		return true
	}
}

func strategyTriggerIDs(items []storage.StrategyTriggerInbox) []uint {
	ids := make([]uint, len(items))
	for i := range items {
		ids[i] = items[i].ID
	}
	return ids
}

func strategyTriggerRetryDelay(items []storage.StrategyTriggerInbox) time.Duration {
	attempts := 1
	for _, item := range items {
		if item.Attempts+1 > attempts {
			attempts = item.Attempts + 1
		}
	}
	delay := time.Second
	for i := 1; i < attempts && delay < 5*time.Minute; i++ {
		delay *= 2
	}
	if delay > 5*time.Minute {
		delay = 5 * time.Minute
	}
	return delay
}

func (m *EventTriggerManager) evaluateInboxBatch(ctx context.Context, items []storage.StrategyTriggerInbox) error {
	pending := make(map[string]eventbus.Event)
	for _, item := range items {
		event := eventbus.Event{
			Sequence: item.EventSequence, ID: item.EventID, Type: item.EventType,
			OccurredAt: item.OccurredAt, TraceID: item.TraceID,
			CorrelationID: item.CorrelationID, CausationID: item.CausationID,
			Data: map[string]any{},
		}
		if item.DataJSON != "" {
			if err := json.Unmarshal([]byte(item.DataJSON), &event.Data); err != nil {
				return fmt.Errorf("decode strategy trigger event %d: %w", item.EventSequence, err)
			}
		}
		current, exists := pending[item.TriggerType]
		if !exists || event.Sequence > current.Sequence {
			pending[item.TriggerType] = event
		}
	}
	return m.evaluatePending(ctx, pending)
}

type liveEventBuffer struct {
	mu         sync.Mutex
	events     chan eventbus.Event
	notify     chan struct{}
	overflowed bool
}

func newLiveEventBuffer() *liveEventBuffer {
	return &liveEventBuffer{events: make(chan eventbus.Event, 256), notify: make(chan struct{}, 1)}
}

func (b *liveEventBuffer) drain(ctx context.Context, live <-chan eventbus.Event, overflow <-chan struct{}) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-overflow:
			b.mu.Lock()
			b.overflowed = true
			b.mu.Unlock()
			select {
			case b.notify <- struct{}{}:
			default:
			}
			return
		case event, ok := <-live:
			if !ok {
				b.mu.Lock()
				b.overflowed = true
				b.mu.Unlock()
				select {
				case b.notify <- struct{}{}:
				default:
				}
				return
			}
			select {
			case b.events <- event:
			default:
				b.mu.Lock()
				b.overflowed = true
				b.mu.Unlock()
				select {
				case b.notify <- struct{}{}:
				default:
				}
				return
			}
			select {
			case b.notify <- struct{}{}:
			default:
			}
		}
	}
}

func (b *liveEventBuffer) next(ctx context.Context) (eventbus.Event, bool, bool) {
	for {
		b.mu.Lock()
		if b.overflowed {
			b.mu.Unlock()
			return eventbus.Event{}, true, false
		}
		select {
		case event := <-b.events:
			b.mu.Unlock()
			return event, false, true
		default:
		}
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return eventbus.Event{}, false, false
		case <-b.notify:
		}
	}
}

func (m *EventTriggerManager) enqueue(trigger string, event eventbus.Event, delay time.Duration) bool {
	if delay < 0 {
		delay = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	m.pending[trigger] = event
	m.generation++
	generation := m.generation
	if m.timer != nil {
		m.timer.Stop()
	}
	m.timer = time.AfterFunc(delay, func() { m.fire(generation) })
	return true
}

func (m *EventTriggerManager) fire(generation uint64) {
	m.mu.Lock()
	if m.closed || generation != m.generation {
		m.mu.Unlock()
		return
	}
	pending := m.pending
	m.pending = make(map[string]eventbus.Event)
	m.timer = nil
	m.running.Add(1)
	m.mu.Unlock()
	defer m.running.Done()

	if err := m.evaluatePending(m.runCtx, pending); err != nil && m.log != nil {
		m.log.Warn("event-triggered strategy evaluation failed", "err", err)
	}
}

func (m *EventTriggerManager) evaluatePending(parent context.Context, pending map[string]eventbus.Event) error {
	policy, err := m.target.Policy()
	if err != nil {
		return fmt.Errorf("load strategy policy before event-triggered evaluation: %w", err)
	}
	if parent != nil && parent.Err() != nil {
		return parent.Err()
	}
	if policy == nil || !policy.Enabled {
		return nil
	}
	for trigger := range pending {
		if !eventTriggerEnabled(policy, trigger) {
			delete(pending, trigger)
		}
	}

	triggers := make([]string, 0, len(pending))
	causeTypes := make([]string, 0, len(pending))
	var cause eventbus.Event
	for trigger, event := range pending {
		triggers = append(triggers, trigger)
		causeTypes = append(causeTypes, event.Type)
		if cause.OccurredAt.IsZero() || event.OccurredAt.After(cause.OccurredAt) {
			cause = event
		}
	}
	sort.Strings(triggers)
	sort.Strings(causeTypes)
	if len(triggers) == 0 {
		return nil
	}
	planTrigger := "event:multiple"
	if len(triggers) == 1 {
		planTrigger = eventTriggerPlanNames[triggers[0]]
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx := eventbus.WithMetadata(
		parent,
		nil,
		cause.TraceID,
		firstNonEmpty(cause.CorrelationID, cause.ID),
		cause.ID,
	)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	_ = m.publisher.Publish(ctx, eventbus.Event{
		Type:    "strategy.evaluation.triggered",
		Source:  "strategy",
		Summary: "业务事件触发策略评估",
		Data: map[string]any{
			"trigger": planTrigger, "event_triggers": triggers, "cause_types": causeTypes,
		},
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	plan, err := m.target.Evaluate(ctx, planTrigger)
	if err != nil {
		_ = m.publisher.Publish(ctx, eventbus.Event{
			Type:     "strategy.evaluation.failed",
			Source:   "strategy",
			Severity: eventbus.SeverityWarning,
			Summary:  "事件触发的策略评估失败",
			Data: map[string]any{
				"trigger": planTrigger, "cause_types": causeTypes, "error": err.Error(),
			},
		})
		return fmt.Errorf("evaluate strategy for %s: %w", planTrigger, err)
	}
	if plan == nil {
		return fmt.Errorf("event-triggered strategy evaluation returned no plan for %s", planTrigger)
	}
	_ = m.publisher.Publish(ctx, eventbus.Event{
		Type:    "strategy.evaluation.completed",
		Source:  "strategy",
		Summary: "事件触发的策略评估完成",
		Data: map[string]any{
			"trigger": planTrigger, "cause_types": causeTypes, "plan_id": plan.ID, "status": plan.Status,
		},
	})
	return nil
}

func (m *EventTriggerManager) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	m.generation++
	if m.timer != nil {
		m.timer.Stop()
		m.timer = nil
	}
	consumeCancel := m.consumeCancel
	m.consumeCancel = nil
	m.pending = nil
	m.mu.Unlock()
	if consumeCancel != nil {
		consumeCancel()
	}
	// Replay and inbox operations can block inside a store call without a
	// context. Share the same bounded drain with in-flight evaluations.
	defer m.runCancel()
	if waitGroupWithin(&m.running, m.closeGrace) {
		return
	}
	if m.log != nil {
		m.log.Warn("strategy event workers still running at close; cancelling", "grace", m.closeGrace)
	}
	m.runCancel()
	if !waitGroupWithin(&m.running, m.closeCancelWait) && m.log != nil {
		m.log.Error("strategy event workers ignored cancellation; abandoning them", "wait", m.closeCancelWait)
	}
}

// waitGroupWithin waits for wg up to d and reports whether it finished.
func waitGroupWithin(wg *sync.WaitGroup, d time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func strategyTriggerForEvent(event eventbus.Event) (string, bool) {
	switch event.Type {
	case "monitor.rate.changed",
		"monitor.rate.structure_changed",
		"channel.recharge_multiplier_changed",
		"downstream.binding.ratio_override_changed":
		return EventTriggerUpstreamRate, true
	case "health.channel.state_changed":
		return EventTriggerChannelHealth, true
	case "downstream.channel.bound", "downstream.channel.unbound":
		return EventTriggerChannelBind, true
	case "margin.sync.completed":
		job, _ := event.Data["job"].(string)
		switch strings.TrimSpace(job) {
		case "settle", "backfill", "reconcile":
			return EventTriggerMarginData, true
		}
	}
	return "", false
}

func eventUint(value any) (uint, bool) {
	switch typed := value.(type) {
	case uint:
		return typed, true
	case uint64:
		return uint(typed), uint64(uint(typed)) == typed
	case int:
		return uint(typed), typed >= 0
	case int64:
		return uint(typed), typed >= 0 && int64(uint(typed)) == typed
	case float64:
		return uint(typed), typed >= 0 && float64(uint(typed)) == typed
	case json.Number:
		parsed, err := strconv.ParseUint(string(typed), 10, 64)
		return uint(parsed), err == nil && uint64(uint(parsed)) == parsed
	case string:
		parsed, err := strconv.ParseUint(strings.TrimSpace(typed), 10, 64)
		return uint(parsed), err == nil && uint64(uint(parsed)) == parsed
	default:
		return 0, false
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

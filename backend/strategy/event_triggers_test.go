package strategy

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
)

type fakeEventTriggerTarget struct {
	mu           sync.Mutex
	policy       storage.StrategyPolicy
	bound        map[uint]bool
	evaluations  chan string
	evaluateErrs []error
}

type fakeReliableEventSource struct {
	mu        sync.Mutex
	events    []eventbus.Event
	streams   int
	lives     []chan eventbus.Event
	overflows []chan struct{}
}

func (f *fakeReliableEventSource) ReliableStream(_ int) (<-chan eventbus.Event, <-chan struct{}, uint64, func(), error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	live := make(chan eventbus.Event)
	overflow := make(chan struct{})
	f.streams++
	f.lives = append(f.lives, live)
	f.overflows = append(f.overflows, overflow)
	var high uint64
	if len(f.events) > 0 {
		high = f.events[len(f.events)-1].Sequence
	}
	return live, overflow, high, func() {}, nil
}

func (f *fakeReliableEventSource) Replay(after, through uint64, limit int) ([]eventbus.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	result := make([]eventbus.Event, 0, limit)
	for _, event := range f.events {
		if event.Sequence <= after || (through > 0 && event.Sequence > through) {
			continue
		}
		result = append(result, event)
		if len(result) >= limit {
			break
		}
	}
	return result, nil
}

func (f *fakeReliableEventSource) Add(event eventbus.Event) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, event)
}

func (f *fakeReliableEventSource) Overflow(index int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	close(f.overflows[index])
}

type fakeEventOffsetStore struct {
	mu      sync.Mutex
	offsets map[string]uint64
	nextID  uint
	inbox   []storage.StrategyTriggerInbox
}

func (f *fakeEventOffsetStore) ConsumerOffset(consumer string) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.offsets[consumer], nil
}

func (f *fakeEventOffsetStore) AcknowledgeStrategyEvent(consumer string, sequence uint64, item *storage.StrategyTriggerInbox, _ time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if sequence > f.offsets[consumer] {
		f.offsets[consumer] = sequence
	}
	if item != nil {
		for _, existing := range f.inbox {
			if existing.Consumer == consumer && existing.EventSequence == sequence {
				return nil
			}
		}
		f.nextID++
		value := *item
		value.ID = f.nextID
		value.Consumer = consumer
		value.EventSequence = sequence
		value.Status = storage.StrategyTriggerPending
		f.inbox = append(f.inbox, value)
	}
	return nil
}

func (f *fakeEventOffsetStore) OpenStrategyTriggers(consumer string, now time.Time, limit int) ([]storage.StrategyTriggerInbox, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	result := make([]storage.StrategyTriggerInbox, 0, limit)
	for _, item := range f.inbox {
		if item.Consumer != consumer || item.Status == storage.StrategyTriggerCompleted {
			continue
		}
		if item.Status == storage.StrategyTriggerProcessing && (item.LeaseUntil == nil || item.LeaseUntil.After(now)) {
			continue
		}
		result = append(result, item)
		if len(result) == limit {
			break
		}
	}
	return result, nil
}

func (f *fakeEventOffsetStore) ClaimStrategyTriggers(consumer string, ids []uint, leaseToken string, now, leaseUntil time.Time) ([]storage.StrategyTriggerInbox, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	wanted := make(map[uint]struct{}, len(ids))
	for _, id := range ids {
		wanted[id] = struct{}{}
	}
	var claimed []storage.StrategyTriggerInbox
	for i := range f.inbox {
		item := &f.inbox[i]
		_, selected := wanted[item.ID]
		if !selected || item.Consumer != consumer || item.ReadyAt.After(now) || item.NextAttemptAt.After(now) {
			continue
		}
		if item.Status == storage.StrategyTriggerProcessing && (item.LeaseUntil == nil || item.LeaseUntil.After(now)) {
			continue
		}
		item.Status, item.LeaseToken, item.LeaseUntil = storage.StrategyTriggerProcessing, leaseToken, &leaseUntil
		claimed = append(claimed, *item)
	}
	return claimed, nil
}

func (f *fakeEventOffsetStore) CompleteStrategyTriggers(consumer, leaseToken string, ids []uint, processedAt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	wanted := make(map[uint]struct{}, len(ids))
	for _, id := range ids {
		wanted[id] = struct{}{}
	}
	for i := range f.inbox {
		item := &f.inbox[i]
		_, selected := wanted[item.ID]
		if selected && item.Consumer == consumer && item.LeaseToken == leaseToken {
			item.Status, item.ProcessedAt, item.LeaseToken, item.LeaseUntil = storage.StrategyTriggerCompleted, &processedAt, "", nil
			item.LastError = ""
		}
	}
	return nil
}

func (f *fakeEventOffsetStore) RetryStrategyTriggers(consumer, leaseToken string, ids []uint, nextAttempt time.Time, lastError string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	wanted := make(map[uint]struct{}, len(ids))
	for _, id := range ids {
		wanted[id] = struct{}{}
	}
	for i := range f.inbox {
		item := &f.inbox[i]
		_, selected := wanted[item.ID]
		if selected && item.Consumer == consumer && item.LeaseToken == leaseToken {
			item.Status, item.ReadyAt, item.NextAttemptAt = storage.StrategyTriggerRetrying, nextAttempt, nextAttempt
			item.Attempts, item.LastError, item.LeaseToken, item.LeaseUntil = item.Attempts+1, lastError, "", nil
		}
	}
	return nil
}

func (f *fakeEventTriggerTarget) Policy() (*storage.StrategyPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	value := f.policy
	value.EventTriggers = append([]string(nil), f.policy.EventTriggers...)
	return &value, nil
}

func (f *fakeEventTriggerTarget) Evaluate(_ context.Context, trigger string) (*PlanDetail, error) {
	f.mu.Lock()
	var err error
	if len(f.evaluateErrs) > 0 {
		err = f.evaluateErrs[0]
		f.evaluateErrs = f.evaluateErrs[1:]
	}
	f.mu.Unlock()
	if f.evaluations != nil {
		f.evaluations <- trigger
	}
	if err != nil {
		return nil, err
	}
	return &PlanDetail{RecommendationPlan: storage.RecommendationPlan{ID: 7, Status: "ready", Trigger: trigger}}, nil
}

func (f *fakeEventTriggerTarget) IsUpstreamChannelBound(channelID uint) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.bound[channelID], nil
}

func TestStrategyTriggerForEvent(t *testing.T) {
	tests := []struct {
		event eventbus.Event
		want  string
		ok    bool
	}{
		{event: eventbus.Event{Type: "monitor.rate.changed"}, want: EventTriggerUpstreamRate, ok: true},
		{event: eventbus.Event{Type: "monitor.rate.structure_changed"}, want: EventTriggerUpstreamRate, ok: true},
		{event: eventbus.Event{Type: "channel.recharge_multiplier_changed"}, want: EventTriggerUpstreamRate, ok: true},
		{event: eventbus.Event{Type: "downstream.binding.ratio_override_changed"}, want: EventTriggerUpstreamRate, ok: true},
		{event: eventbus.Event{Type: "health.channel.state_changed"}, want: EventTriggerChannelHealth, ok: true},
		{event: eventbus.Event{Type: "downstream.channel.bound"}, want: EventTriggerChannelBind, ok: true},
		{event: eventbus.Event{Type: "downstream.channel.unbound"}, want: EventTriggerChannelBind, ok: true},
		{event: eventbus.Event{Type: "margin.sync.completed", Data: map[string]any{"job": "settle"}}, want: EventTriggerMarginData, ok: true},
		{event: eventbus.Event{Type: "margin.sync.completed", Data: map[string]any{"job": "collect"}}, ok: false},
		{event: eventbus.Event{Type: "strategy.plan.generated"}, ok: false},
	}
	for _, test := range tests {
		got, ok := strategyTriggerForEvent(test.event)
		if got != test.want || ok != test.ok {
			t.Fatalf("%s => (%q, %v), want (%q, %v)", test.event.Type, got, ok, test.want, test.ok)
		}
	}
}

func TestEventTriggerManagerIgnoresUnboundRateChanges(t *testing.T) {
	target := &fakeEventTriggerTarget{
		policy: storage.StrategyPolicy{
			Enabled: true, EventTriggers: []string{EventTriggerUpstreamRate}, EventDebounceSecs: 0,
		},
		bound:       map[uint]bool{},
		evaluations: make(chan string, 1),
	}
	manager := NewEventTriggerManager(target, eventbus.NopPublisher{}, nil)
	defer manager.Close()

	err := manager.HandleEvent(context.Background(), eventbus.Event{
		Type: "monitor.rate.changed", Data: map[string]any{"channel_id": uint(9)},
	})
	if err != nil {
		t.Fatalf("HandleEvent: %v", err)
	}
	select {
	case trigger := <-target.evaluations:
		t.Fatalf("unexpected evaluation %q", trigger)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestEventTriggerManagerAcceptsBindingOverrideUpstreamChannelID(t *testing.T) {
	target := &fakeEventTriggerTarget{
		policy: storage.StrategyPolicy{
			Enabled: true, EventTriggers: []string{EventTriggerUpstreamRate}, EventDebounceSecs: 0,
		},
		bound:       map[uint]bool{9: true},
		evaluations: make(chan string, 1),
	}
	manager := NewEventTriggerManager(target, eventbus.NopPublisher{}, nil)
	defer manager.Close()

	err := manager.HandleEvent(context.Background(), eventbus.Event{
		Type: "downstream.binding.ratio_override_changed",
		Data: map[string]any{"upstream_channel_id": uint(9)},
	})
	if err != nil {
		t.Fatalf("HandleEvent: %v", err)
	}
	select {
	case trigger := <-target.evaluations:
		if trigger != eventTriggerPlanNames[EventTriggerUpstreamRate] {
			t.Fatalf("trigger = %q", trigger)
		}
	case <-time.After(time.Second):
		t.Fatal("binding override did not trigger evaluation")
	}
}

func TestEventTriggerManagerCoalescesBusinessEvents(t *testing.T) {
	target := &fakeEventTriggerTarget{
		policy: storage.StrategyPolicy{
			Enabled: true,
			EventTriggers: []string{
				EventTriggerUpstreamRate,
				EventTriggerChannelHealth,
			},
			EventDebounceSecs: 1,
		},
		bound:       map[uint]bool{9: true},
		evaluations: make(chan string, 2),
	}
	manager := NewEventTriggerManager(target, eventbus.NopPublisher{}, nil)
	defer manager.Close()

	if err := manager.HandleEvent(context.Background(), eventbus.Event{
		ID: "rate-event", Type: "monitor.rate.changed", OccurredAt: time.Now(),
		Data: map[string]any{"channel_id": float64(9)},
	}); err != nil {
		t.Fatalf("rate event: %v", err)
	}
	if err := manager.HandleEvent(context.Background(), eventbus.Event{
		ID: "health-event", Type: "health.channel.state_changed", OccurredAt: time.Now(),
	}); err != nil {
		t.Fatalf("health event: %v", err)
	}

	select {
	case trigger := <-target.evaluations:
		if trigger != "event:multiple" {
			t.Fatalf("trigger = %q", trigger)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("event-triggered evaluation did not run")
	}
	select {
	case trigger := <-target.evaluations:
		t.Fatalf("duplicate evaluation %q", trigger)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestEventTriggerManagerDropsDisabledPendingTrigger(t *testing.T) {
	target := &fakeEventTriggerTarget{
		policy: storage.StrategyPolicy{
			Enabled: true, EventTriggers: []string{EventTriggerChannelHealth}, EventDebounceSecs: 1,
		},
		bound:       map[uint]bool{},
		evaluations: make(chan string, 1),
	}
	manager := NewEventTriggerManager(target, eventbus.NopPublisher{}, nil)
	defer manager.Close()

	if err := manager.HandleEvent(context.Background(), eventbus.Event{Type: "health.channel.state_changed"}); err != nil {
		t.Fatalf("HandleEvent: %v", err)
	}
	target.mu.Lock()
	target.policy.EventTriggers = nil
	target.mu.Unlock()

	select {
	case trigger := <-target.evaluations:
		t.Fatalf("evaluation ran after trigger was disabled: %q", trigger)
	case <-time.After(1200 * time.Millisecond):
	}
}

func TestNormalizeEventTriggersOrdersAndDeduplicates(t *testing.T) {
	got, err := normalizeEventTriggers([]string{
		EventTriggerMarginData,
		EventTriggerUpstreamRate,
		EventTriggerMarginData,
	})
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	want := []string{EventTriggerUpstreamRate, EventTriggerMarginData}
	if len(got) != len(want) {
		t.Fatalf("got %#v", got)
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("got %#v want %#v", got, want)
		}
	}
	if _, err := normalizeEventTriggers([]string{"unknown"}); err == nil {
		t.Fatal("expected unknown trigger validation error")
	}
}

func TestStrategyPolicyEventTriggersRoundTrip(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	policy, err := repo.EnsureDefaultPolicy()
	if err != nil {
		t.Fatalf("EnsureDefaultPolicy: %v", err)
	}
	policy.EventTriggers = []string{EventTriggerUpstreamRate, EventTriggerChannelHealth}
	policy.EventDebounceSecs = 45
	if err := repo.SavePolicy(policy); err != nil {
		t.Fatalf("SavePolicy: %v", err)
	}
	reloaded, err := repo.Policy()
	if err != nil {
		t.Fatalf("Policy: %v", err)
	}
	if reloaded.EventDebounceSecs != 45 {
		t.Fatalf("event debounce = %d", reloaded.EventDebounceSecs)
	}
	if len(reloaded.EventTriggers) != 2 ||
		reloaded.EventTriggers[0] != EventTriggerUpstreamRate ||
		reloaded.EventTriggers[1] != EventTriggerChannelHealth {
		t.Fatalf("event triggers = %#v", reloaded.EventTriggers)
	}
}

func TestEventTriggerManagerReplaysBeforeStartupAndPersistsOffset(t *testing.T) {
	target := &fakeEventTriggerTarget{
		policy:      storage.StrategyPolicy{Enabled: true, EventTriggers: []string{EventTriggerChannelHealth}},
		evaluations: make(chan string, 1),
	}
	source := &fakeReliableEventSource{events: []eventbus.Event{{Sequence: 3, Type: "health.channel.state_changed"}}}
	offsets := &fakeEventOffsetStore{offsets: make(map[string]uint64)}
	manager := NewEventTriggerManager(target, eventbus.NopPublisher{}, nil)
	if err := manager.Start(context.Background(), source, offsets, "strategy-event-triggers"); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer manager.Close()
	select {
	case trigger := <-target.evaluations:
		if trigger != eventTriggerPlanNames[EventTriggerChannelHealth] {
			t.Fatalf("trigger = %q", trigger)
		}
	case <-time.After(time.Second):
		t.Fatal("replayed event did not trigger evaluation")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if value, _ := offsets.ConsumerOffset("strategy-event-triggers"); value == 3 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("consumer offset was not persisted")
}

func TestEventTriggerManagerRecoversAfterStreamOverflow(t *testing.T) {
	target := &fakeEventTriggerTarget{
		policy:      storage.StrategyPolicy{Enabled: true, EventTriggers: []string{EventTriggerChannelHealth}},
		evaluations: make(chan string, 2),
	}
	source := &fakeReliableEventSource{events: []eventbus.Event{{Sequence: 1, Type: "health.channel.state_changed"}}}
	offsets := &fakeEventOffsetStore{offsets: make(map[string]uint64)}
	manager := NewEventTriggerManager(target, eventbus.NopPublisher{}, nil)
	if err := manager.Start(context.Background(), source, offsets, "strategy-event-triggers"); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer manager.Close()
	select {
	case <-target.evaluations:
	case <-time.After(time.Second):
		t.Fatal("initial replay did not trigger evaluation")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		source.mu.Lock()
		streams := source.streams
		source.mu.Unlock()
		if streams >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	source.Add(eventbus.Event{Sequence: 2, Type: "health.channel.state_changed"})
	source.Overflow(0)
	select {
	case <-target.evaluations:
	case <-time.After(2 * time.Second):
		t.Fatal("overflow replay did not trigger evaluation")
	}
	if value, _ := offsets.ConsumerOffset("strategy-event-triggers"); value != 2 {
		t.Fatalf("offset = %d, want 2", value)
	}
}

func TestEventTriggerManagerRetriesFailedInboxEvaluation(t *testing.T) {
	target := &fakeEventTriggerTarget{
		policy: storage.StrategyPolicy{
			Enabled: true, EventTriggers: []string{EventTriggerChannelHealth},
		},
		evaluations:  make(chan string, 2),
		evaluateErrs: []error{errors.New("temporary evaluation failure")},
	}
	source := &fakeReliableEventSource{events: []eventbus.Event{{
		Sequence: 1, ID: "event-1", Type: "health.channel.state_changed", OccurredAt: time.Now(),
	}}}
	store := &fakeEventOffsetStore{offsets: make(map[string]uint64)}
	manager := NewEventTriggerManager(target, eventbus.NopPublisher{}, nil)
	if err := manager.Start(context.Background(), source, store, "strategy-event-triggers"); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer manager.Close()

	select {
	case trigger := <-target.evaluations:
		if trigger != eventTriggerPlanNames[EventTriggerChannelHealth] {
			t.Fatalf("first attempt trigger = %q", trigger)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first evaluation attempt did not run")
	}

	retryDeadline := time.Now().Add(500 * time.Millisecond)
	retrying := false
	for time.Now().Before(retryDeadline) {
		store.mu.Lock()
		if len(store.inbox) == 1 {
			item := store.inbox[0]
			store.mu.Unlock()
			if item.Status == storage.StrategyTriggerRetrying {
				if item.Attempts != 1 || item.LastError == "" {
					t.Fatalf("retry state = %#v", item)
				}
				retrying = true
				break
			}
		} else {
			store.mu.Unlock()
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !retrying {
		t.Fatal("failed evaluation did not enter retrying state")
	}

	select {
	case trigger := <-target.evaluations:
		if trigger != eventTriggerPlanNames[EventTriggerChannelHealth] {
			t.Fatalf("second attempt trigger = %q", trigger)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("second evaluation attempt did not run")
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		if len(store.inbox) == 1 {
			item := store.inbox[0]
			store.mu.Unlock()
			if item.Status == storage.StrategyTriggerCompleted {
				if item.Attempts != 1 {
					t.Fatalf("attempts = %d, want 1", item.Attempts)
				}
				if item.LastError != "" {
					t.Fatalf("last error was not cleared: %q", item.LastError)
				}
				return
			}
		} else {
			store.mu.Unlock()
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("inbox event was not completed after retry")
}

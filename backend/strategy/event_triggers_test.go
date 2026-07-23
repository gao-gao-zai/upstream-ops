package strategy

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
)

type fakeEventTriggerTarget struct {
	mu          sync.Mutex
	policy      storage.StrategyPolicy
	bound       map[uint]bool
	evaluations chan string
}

func (f *fakeEventTriggerTarget) Policy() (*storage.StrategyPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	value := f.policy
	value.EventTriggers = append([]string(nil), f.policy.EventTriggers...)
	return &value, nil
}

func (f *fakeEventTriggerTarget) Evaluate(_ context.Context, trigger string) (*PlanDetail, error) {
	f.evaluations <- trigger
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

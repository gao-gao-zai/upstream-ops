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

	mu         sync.Mutex
	timer      *time.Timer
	generation uint64
	pending    map[string]eventbus.Event
	closed     bool
	running    sync.WaitGroup
}

func NewEventTriggerManager(target eventTriggerTarget, publisher eventbus.Publisher, log *slog.Logger) *EventTriggerManager {
	if publisher == nil {
		publisher = eventbus.NopPublisher{}
	}
	return &EventTriggerManager{
		target: target, publisher: publisher, log: log,
		pending: make(map[string]eventbus.Event),
	}
}

func (m *EventTriggerManager) HandleEvent(_ context.Context, event eventbus.Event) error {
	if m == nil || m.target == nil {
		return nil
	}
	trigger, ok := strategyTriggerForEvent(event)
	if !ok {
		return nil
	}
	policy, err := m.target.Policy()
	if err != nil {
		return fmt.Errorf("load strategy policy for event trigger: %w", err)
	}
	if !eventTriggerEnabled(policy, trigger) {
		return nil
	}
	if trigger == EventTriggerUpstreamRate {
		channelValue := event.Data["channel_id"]
		if channelValue == nil {
			channelValue = event.Data["upstream_channel_id"]
		}
		channelID, ok := eventUint(channelValue)
		if !ok || channelID == 0 {
			return errors.New("rate event is missing channel_id")
		}
		bound, err := m.target.IsUpstreamChannelBound(channelID)
		if err != nil {
			return fmt.Errorf("check upstream binding for event trigger: %w", err)
		}
		if !bound {
			return nil
		}
	}
	m.enqueue(trigger, event, time.Duration(policy.EventDebounceSecs)*time.Second)
	return nil
}

func (m *EventTriggerManager) enqueue(trigger string, event eventbus.Event, delay time.Duration) {
	if delay < 0 {
		delay = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	m.pending[trigger] = event
	m.generation++
	generation := m.generation
	if m.timer != nil {
		m.timer.Stop()
	}
	m.timer = time.AfterFunc(delay, func() { m.fire(generation) })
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

	policy, err := m.target.Policy()
	if err != nil {
		if m.log != nil {
			m.log.Warn("load strategy policy before event-triggered evaluation", "err", err)
		}
		return
	}
	if policy == nil || !policy.Enabled {
		return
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
		return
	}
	planTrigger := "event:multiple"
	if len(triggers) == 1 {
		planTrigger = eventTriggerPlanNames[triggers[0]]
	}
	ctx := eventbus.WithMetadata(
		context.Background(),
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
	plan, err := m.target.Evaluate(ctx, planTrigger)
	if err != nil {
		if m.log != nil {
			m.log.Warn("event-triggered strategy evaluation failed", "trigger", planTrigger, "events", causeTypes, "err", err)
		}
		_ = m.publisher.Publish(ctx, eventbus.Event{
			Type:     "strategy.evaluation.failed",
			Source:   "strategy",
			Severity: eventbus.SeverityWarning,
			Summary:  "事件触发的策略评估失败",
			Data: map[string]any{
				"trigger": planTrigger, "cause_types": causeTypes, "error": err.Error(),
			},
		})
		return
	}
	if plan == nil {
		if m.log != nil {
			m.log.Warn("event-triggered strategy evaluation returned no plan", "trigger", planTrigger, "events", causeTypes)
		}
		return
	}
	_ = m.publisher.Publish(ctx, eventbus.Event{
		Type:    "strategy.evaluation.completed",
		Source:  "strategy",
		Summary: "事件触发的策略评估完成",
		Data: map[string]any{
			"trigger": planTrigger, "cause_types": causeTypes, "plan_id": plan.ID, "status": plan.Status,
		},
	})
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
	m.pending = nil
	m.mu.Unlock()
	m.running.Wait()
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

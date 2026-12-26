package notify

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

// SetNativeBridgeStatusProvider 注入 NewAPI 通知桥运行态探针。
// 仅当桥实际启用（Enabled=true）时，DelegatedEvents 才会抑制 Ops 自带通知。
func (d *Dispatcher) SetNativeBridgeStatusProvider(fn func() NativeBridgeStatus) {
	d.mu.Lock()
	d.bridgeStatusFn = fn
	d.mu.Unlock()
}

// CoordinationState 返回当前生效的通知协调快照（桥状态、已配置委托事件与实际生效委托事件）。
func (d *Dispatcher) CoordinationState() CoordinationState {
	d.mu.RLock()
	configured := slices.Clone(d.policy.DelegatedEvents)
	statusFn := d.bridgeStatusFn
	d.mu.RUnlock()

	var bridge NativeBridgeStatus
	if statusFn != nil {
		bridge = statusFn()
	}
	effective := []storage.NotificationEvent{}
	if bridge.Enabled {
		effective = slices.Clone(configured)
	}
	return CoordinationState{
		Bridge:           bridge,
		ConfiguredEvents: configured,
		EffectiveEvents:  effective,
	}
}

func (d *Dispatcher) isDelegated(event storage.NotificationEvent) bool {
	if event == "" {
		return false
	}
	state := d.CoordinationState()
	return slices.Contains(state.EffectiveEvents, event)
}

// 委托优先于冷却。桥暂时不健康时仍由它负责重试，避免本地重复告警。
func (d *Dispatcher) shouldDeliverLocally(msg Message) bool {
	if d.isDelegated(msg.Event) {
		if d.log != nil {
			d.log.Debug("notification delegated to NewAPI bridge",
				"event", msg.Event,
				"channel_id", msg.ChannelID,
			)
		}
		return false
	}
	return !d.suppress(msg)
}

// cooldownFor 定义需要按上游和事件分别去重的告警。
func (policy Policy) cooldownFor(event storage.NotificationEvent) time.Duration {
	switch event {
	case storage.EventBalanceLow:
		return policy.BalanceLowCooldown
	case storage.EventSubscriptionDailyLow, storage.EventSubscriptionWeeklyLow, storage.EventSubscriptionMonthlyLow, storage.EventSubscriptionExpiring:
		return policy.SubscriptionAlertCooldown
	default:
		return 0
	}
}

func (d *Dispatcher) suppress(msg Message) bool {
	cooldown := d.Policy().cooldownFor(msg.Event)
	if msg.ChannelID == 0 || cooldown <= 0 {
		return false
	}
	ok, err := d.cooldown.TryClaimCooldown(msg.ChannelID, msg.Event, cooldown)
	if err != nil {
		if d.log != nil {
			d.log.Warn("cooldown lookup failed, sending anyway",
				"err", err, "channel_id", msg.ChannelID, "event", msg.Event)
		}
		return false
	}
	if !ok && d.log != nil {
		d.log.Debug("notification suppressed by cooldown",
			"event", msg.Event,
			"channel_id", msg.ChannelID,
			"cooldown", cooldown,
		)
	}
	return !ok
}

// 每个目的地只解析一次订阅。逐条发送时即使前一条失败，也要继续处理该渠道剩余消息和其他渠道。
func (d *Dispatcher) fanout(ctx context.Context, route func([]Subscription, func(Message))) error {
	channels, err := d.repo.ListEnabledChannels()
	if err != nil {
		return err
	}
	var errs []error
	for i := range channels {
		ch := &channels[i]
		if groupSubscription(ch.GroupAlerts).Only {
			continue
		}
		// 兼容旧配置，空订阅及解析失败都沿用订阅全部的行为。
		subs, _ := ParseSubscriptions(ch.Subscriptions)
		route(subs, func(msg Message) {
			if err := d.sendOne(ctx, ch, msg); err != nil {
				errs = append(errs, err)
			}
		})
	}
	return errors.Join(errs...)
}

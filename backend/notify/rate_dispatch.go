package notify

import (
	"context"

	"github.com/bejix/upstream-ops/backend/storage"
)

// DispatchRateBatch 把一次扫描收集到的多条 RateChange 按 Policy 合并 / 过滤后推送。
//
//   - 先按 MinChangePct 过滤掉小变动
//   - 然后对每个通知渠道：先用它自己的 Subscriptions 切片出它关心的 changes，
//     再按 BatchRateChanges 决定合并发送 1 条还是逐条发送
//
// 关键：合并消息只包含订阅匹配的子集，避免"全合并后 ModelName=” 被 groups 模式订阅过滤掉"的边界。
func (d *Dispatcher) DispatchRateBatch(ctx context.Context, channel *storage.Channel, changes []RateChange) error {
	return d.DispatchRateEventBatch(ctx, channel, storage.EventRateChanged, changes)
}

func (d *Dispatcher) DispatchRateEventBatch(ctx context.Context, channel *storage.Channel, event storage.NotificationEvent, changes []RateChange) error {
	if channel == nil || len(changes) == 0 {
		return nil
	}
	policy := d.Policy()

	filtered := make([]RateChange, 0, len(changes))
	for _, c := range changes {
		if event != storage.EventRateChanged || c.ChangePctAbove(policy.MinChangePct) {
			filtered = append(filtered, c)
		}
	}
	if len(filtered) == 0 {
		return nil
	}

	return d.fanout(ctx, func(subs []Subscription, send func(Message)) {
		matching := subsetForSubscriptions(channel.ID, event, filtered, subs)
		if len(matching) == 0 {
			return
		}
		if policy.BatchRateChanges {
			send(BuildRateBatchMessage(channel, event, matching))
			return
		}
		for _, c := range matching {
			send(BuildRateBatchMessage(channel, event, []RateChange{c}))
		}
	})
}

func (d *Dispatcher) DispatchRateStructureBatch(ctx context.Context, channel *storage.Channel, change RateStructureChange) error {
	if channel == nil || len(change.Added)+len(change.Removed) == 0 {
		return nil
	}
	return d.fanout(ctx, func(subs []Subscription, send func(Message)) {
		matching := RateStructureChange{
			Added:   subsetForSubscriptions(channel.ID, storage.EventRateStructureChanged, change.Added, subs),
			Removed: subsetForSubscriptions(channel.ID, storage.EventRateStructureChanged, change.Removed, subs),
		}
		if len(matching.Added)+len(matching.Removed) > 0 {
			send(BuildRateStructureMessage(channel, matching))
		}
	})
}

// subsetForSubscriptions 把 changes 过滤成"匹配 subs 订阅规则"的子集。
// subs 为空（订阅一切）→ 返回全部。
func subsetForSubscriptions(upstreamID uint, event storage.NotificationEvent, changes []RateChange, subs []Subscription) []RateChange {
	if len(subs) == 0 {
		return changes
	}
	out := make([]RateChange, 0, len(changes))
	for _, c := range changes {
		stub := Message{
			Event:     event,
			ChannelID: upstreamID,
			GroupID:   c.GroupID,
			ModelName: c.GroupName,
		}
		if AnyMatch(subs, stub) {
			out = append(out, c)
		}
	}
	return out
}

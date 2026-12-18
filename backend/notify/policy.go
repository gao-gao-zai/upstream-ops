package notify

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

// DelegatableEvents 是允许由 NewAPI 通知桥接管的 Ops 通知事件白名单。
// 仅包含双方重叠事件，避免误委托 Ops 独有事件（如倍率变化、公告、订阅到期）造成漏报。
var DelegatableEvents = []storage.NotificationEvent{
	storage.EventBalanceLow,
	storage.EventLoginFailed,
	storage.EventMonitorFailed,
}

// NativeBridgeStatus 描述 NewAPI 通知桥在当前进程中的运行状态。
type NativeBridgeStatus struct {
	Enabled         bool
	Healthy         bool
	PendingCount    int
	LastAckAt       time.Time
	LastErrorAt     time.Time
	LastErrorStatus int
}

// CoordinationState 描述 Ops 自带通知与 NewAPI 通知桥当前的按事件类型协调状态。
type CoordinationState struct {
	Bridge           NativeBridgeStatus
	ConfiguredEvents []storage.NotificationEvent
	EffectiveEvents  []storage.NotificationEvent
}

// DelegatedEventsFromStrings 将配置字符串规整为去重、有序且仅限白名单的事件切片。
func DelegatedEventsFromStrings(raw []string) []storage.NotificationEvent {
	seen := make(map[storage.NotificationEvent]struct{}, len(raw))
	for _, item := range raw {
		ev := storage.NotificationEvent(strings.TrimSpace(item))
		if slices.Contains(DelegatableEvents, ev) {
			seen[ev] = struct{}{}
		}
	}
	return normalizeDelegatedEventsMap(seen)
}

func normalizeDelegatedEvents(events []storage.NotificationEvent) []storage.NotificationEvent {
	seen := make(map[storage.NotificationEvent]struct{}, len(events))
	for _, ev := range events {
		if slices.Contains(DelegatableEvents, ev) {
			seen[ev] = struct{}{}
		}
	}
	return normalizeDelegatedEventsMap(seen)
}

func normalizeDelegatedEventsMap(seen map[storage.NotificationEvent]struct{}) []storage.NotificationEvent {
	out := make([]storage.NotificationEvent, 0, len(seen))
	for _, allowed := range DelegatableEvents {
		if _, ok := seen[allowed]; ok {
			out = append(out, allowed)
		}
	}
	return out
}

// Policy 通知去抖策略。所有字段都是面向"少烦用户"取向：
//   - BatchRateChanges：同次扫描中合并多条倍率相关通知
//   - MinChangePct：涨跌幅小于阈值时跳过推送（仍写入 RateChangeLog 表）
//   - BalanceLowCooldown：同渠道 balance_low 在窗口内不重复发送
//   - SendMaxAttempts：单条消息最多发送尝试次数（含首发），<=1 表示不重试
type Policy struct {
	NotificationPrefix                       string
	BatchRateChanges                         bool
	MinChangePct                             float64
	BalanceLowCooldown                       time.Duration
	SubscriptionDailyRemainingThresholdPct   float64
	SubscriptionWeeklyRemainingThresholdPct  float64
	SubscriptionMonthlyRemainingThresholdPct float64
	SubscriptionExpiryThreshold              time.Duration
	SubscriptionAlertCooldown                time.Duration
	SendMaxAttempts                          int
	DelegatedEvents                          []storage.NotificationEvent
}

// CooldownStore Dispatcher 用来判断某个 (channelID, event) 是否还在冷却窗口。
//
// 抽象成 interface 是为了让 dispatcher 不依赖具体存储；
// 生产实现是 *storage.Notifications.TryClaimCooldown；
// 测试时可以注入一个内存 stub。
type CooldownStore interface {
	TryClaimCooldown(channelID uint, event storage.NotificationEvent, cooldown time.Duration) (bool, error)
}

// RateChange 是一条待发送的倍率相关记录（去抖 / 合并的基本单元）。
type RateChange struct {
	GroupID   *int64
	GroupName string
	OldRatio  float64
	NewRatio  float64
	OldComp   float64
	NewComp   float64
	ChangedAt time.Time
}

type RateStructureChange struct {
	Added   []RateChange
	Removed []RateChange
}

// ChangePctAbove 涨跌幅是否达到阈值。
// minPct = 0 表示不过滤。OldRatio = 0 时按"新出现的分组"处理，永远算"达到阈值"。
func (rc RateChange) ChangePctAbove(minPct float64) bool {
	if minPct <= 0 {
		return true
	}
	if rc.OldRatio == 0 {
		return true
	}
	pct := math.Abs(rc.NewRatio-rc.OldRatio) / math.Abs(rc.OldRatio) * 100
	return pct >= minPct
}

// BuildBatchMessage 把多条 RateChange 合并成一条 notify.Message。
// 当只有 1 条时仍走这个路径，但 Subject / Body 自然退化成单条提醒。
func BuildBatchMessage(channel *storage.Channel, changes []RateChange) Message {
	return BuildRateBatchMessage(channel, storage.EventRateChanged, changes)
}

func BuildRateBatchMessage(channel *storage.Channel, event storage.NotificationEvent, changes []RateChange) Message {
	if len(changes) == 0 {
		return Message{}
	}
	now := time.Now()
	if len(changes) == 1 {
		c := changes[0]
		if event == storage.EventRateAdded {
			return Message{
				Event:     storage.EventRateAdded,
				ChannelID: channel.ID,
				GroupID:   c.GroupID,
				ModelName: c.GroupName,
				Subject:   fmt.Sprintf("【分组新增提醒】%s · %s", channel.Name, c.GroupName),
				Body: fmt.Sprintf(
					"渠道：%s\n新增分组：%s\n倍率：%g\n发现时间：%s",
					channel.Name, c.GroupName, c.NewRatio, now.Format("2006-01-02 15:04"),
				),
			}
		}
		if event == storage.EventRateRemoved {
			return Message{
				Event:     storage.EventRateRemoved,
				ChannelID: channel.ID,
				GroupID:   c.GroupID,
				ModelName: c.GroupName,
				Subject:   fmt.Sprintf("【分组删除提醒】%s · %s", channel.Name, c.GroupName),
				Body: fmt.Sprintf(
					"渠道：%s\n删除分组：%s\n原倍率：%g\n发现时间：%s",
					channel.Name, c.GroupName, c.OldRatio, now.Format("2006-01-02 15:04"),
				),
			}
		}
		return Message{
			Event:     storage.EventRateChanged,
			ChannelID: channel.ID,
			GroupID:   c.GroupID,
			ModelName: c.GroupName,
			Subject:   fmt.Sprintf("【倍率变化提醒】%s · %s", channel.Name, c.GroupName),
			Body: fmt.Sprintf(
				"渠道：%s\n分组倍率：%s 由 %g %s至 %g\n变化时间：%s",
				channel.Name, c.GroupName, c.OldRatio, arrowFor(c.OldRatio, c.NewRatio), c.NewRatio,
				now.Format("2006-01-02 15:04"),
			),
		}
	}

	// 合并多条：subject 简短，body 列出每条。
	var b strings.Builder
	switch event {
	case storage.EventRateAdded:
		fmt.Fprintf(&b, "渠道：%s\n共 %d 个新增分组：\n", channel.Name, len(changes))
		for _, c := range changes {
			fmt.Fprintf(&b, "  · %s：倍率 %g\n", c.GroupName, c.NewRatio)
		}
		fmt.Fprintf(&b, "时间：%s", now.Format("2006-01-02 15:04"))
		return Message{
			Event:     storage.EventRateAdded,
			ChannelID: channel.ID,
			ModelName: "",
			Subject:   fmt.Sprintf("【分组新增提醒】%s · %d 个分组", channel.Name, len(changes)),
			Body:      b.String(),
		}
	case storage.EventRateRemoved:
		fmt.Fprintf(&b, "渠道：%s\n共 %d 个删除分组：\n", channel.Name, len(changes))
		for _, c := range changes {
			fmt.Fprintf(&b, "  · %s：原倍率 %g\n", c.GroupName, c.OldRatio)
		}
		fmt.Fprintf(&b, "时间：%s", now.Format("2006-01-02 15:04"))
		return Message{
			Event:     storage.EventRateRemoved,
			ChannelID: channel.ID,
			ModelName: "",
			Subject:   fmt.Sprintf("【分组删除提醒】%s · %d 个分组", channel.Name, len(changes)),
			Body:      b.String(),
		}
	default:
		fmt.Fprintf(&b, "渠道：%s\n共 %d 个分组倍率变化：\n", channel.Name, len(changes))
		for _, c := range changes {
			fmt.Fprintf(&b, "  · %s：%g %s至 %g\n",
				c.GroupName, c.OldRatio, arrowFor(c.OldRatio, c.NewRatio), c.NewRatio)
		}
		fmt.Fprintf(&b, "时间：%s", now.Format("2006-01-02 15:04"))
	}

	// ModelName 在合并消息里没有单一值；填空，订阅过滤改在 Dispatcher 里按"先按订阅切片再合并"处理。
	return Message{
		Event:     storage.EventRateChanged,
		ChannelID: channel.ID,
		ModelName: "",
		Subject:   fmt.Sprintf("【倍率变化提醒】%s · %d 个分组变动", channel.Name, len(changes)),
		Body:      b.String(),
	}
}

func BuildRateStructureMessage(channel *storage.Channel, change RateStructureChange) Message {
	total := len(change.Added) + len(change.Removed)
	if channel == nil || total == 0 {
		return Message{}
	}
	now := time.Now()
	var b strings.Builder
	fmt.Fprintf(&b, "渠道：%s\n共 %d 个分组变动", channel.Name, total)
	if len(change.Added) > 0 {
		fmt.Fprintf(&b, "\n\n新增 %d 个分组：\n", len(change.Added))
		for _, c := range change.Added {
			fmt.Fprintf(&b, "  · %s：倍率 %g\n", c.GroupName, c.NewRatio)
		}
	}
	if len(change.Removed) > 0 {
		fmt.Fprintf(&b, "\n删除 %d 个分组：\n", len(change.Removed))
		for _, c := range change.Removed {
			fmt.Fprintf(&b, "  · %s：原倍率 %g\n", c.GroupName, c.OldRatio)
		}
	}
	fmt.Fprintf(&b, "\n时间：%s", now.Format("2006-01-02 15:04"))

	return Message{
		Event:     storage.EventRateStructureChanged,
		ChannelID: channel.ID,
		ModelName: "",
		Subject:   fmt.Sprintf("[分组变动通知] %s · 新增 %d / 删除 %d", channel.Name, len(change.Added), len(change.Removed)),
		Body:      b.String(),
	}
}

func arrowFor(oldV, newV float64) string {
	switch {
	case newV > oldV:
		return "上涨"
	case newV < oldV:
		return "下调"
	default:
		return "调整"
	}
}

package notify

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

const groupPoll = 5 * time.Second

// StartGroupAlerts observes the existing health and strategy ledgers. It never
// triggers a probe, requests a plan, or performs a routing write.
func StartGroupAlerts(parent context.Context, db *gorm.DB, dispatcher *Dispatcher, bridge GroupBridge, log *slog.Logger) func() {
	ctx, cancel := context.WithCancel(parent)
	wake := make(chan struct{}, 1)
	var workers sync.WaitGroup
	var nativeWake chan struct{}
	if bridge.DownstreamID != 0 && bridge.Client != nil {
		nativeWake = make(chan struct{}, 1)
		workers.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-nativeWake:
					if err := bridge.flush(ctx, db, time.Now()); err != nil && log != nil && ctx.Err() == nil {
						log.Warn("native group alert outbox failed", "err", err)
					}
				}
			}
		})
	} else {
		bridge.DownstreamID = 0
	}
	workers.Go(func() {
		ticker := time.NewTicker(groupPoll)
		defer ticker.Stop()
		for ctx.Err() == nil {
			scan, stop := context.WithTimeout(ctx, 15*time.Second)
			err := scanGroupAlerts(db.WithContext(scan), time.Now(), bridge.DownstreamID)
			stop()
			if err != nil && log != nil && ctx.Err() == nil {
				log.Warn("group alert scan failed", "err", err)
			}
			select {
			case nativeWake <- struct{}{}:
			default:
			}
			select {
			case wake <- struct{}{}:
			default:
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
	workers.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-wake:
			}
			if err := flushGroupAlerts(ctx, db, time.Now(), dispatcher.sendOne); err != nil && log != nil && ctx.Err() == nil {
				log.Warn("group alert outbox failed", "err", err)
			}
		}
	})
	return func() { cancel(); workers.Wait() }
}

func scanGroupAlerts(db *gorm.DB, now time.Time, nativeID uint) error {
	var channels []storage.NotificationChannel
	if err := db.Select("id, group_alerts").Where("enabled = ? AND group_alerts <> ?", true, "").Find(&channels).Error; err != nil {
		return err
	}
	if len(channels) == 0 && nativeID == 0 {
		return nil
	}
	subs := map[uint]GroupSubscription{}
	for _, c := range channels {
		subs[c.ID] = groupSubscription(c.GroupAlerts)
	}
	evidence, err := health.GroupAlertEvidence(storage.NewHealth(db), now)
	if err != nil {
		return err
	}
	var stored []storage.GroupIncident
	if err := db.Find(&stored).Error; err != nil {
		return err
	}
	states := make(map[health.GroupKey]storage.GroupIncident)
	for _, row := range stored {
		key := health.GroupKey{DownstreamID: row.DownstreamID, Name: row.GroupName}
		states[key] = row
		if _, ok := evidence[key]; !ok && row.OpenedAt != nil {
			// Losing monitoring while awaiting a result is not recovery.
			if evidence == nil {
				evidence = make(map[health.GroupKey]*health.GroupEvidence)
			}
			evidence[key] = nil
		}
	}

	var strategy *groupStrategy
	for key, g := range evidence {
		var recipients []uint
		for id, sub := range subs {
			if sub.matches(key.Name) {
				recipients = append(recipients, id)
			}
		}
		native := nativeID != 0 && key.DownstreamID == nativeID
		if len(recipients) == 0 && !native {
			continue
		}
		state := states[key]
		before := state
		if state.OpenedAt == nil {
			var cutoff time.Time
			if state.ClosedAt != nil {
				cutoff = *state.ClosedAt
			}
			fault, _, probe, at := g.Verdict(cutoff, now)
			if !fault {
				continue
			}
			state = storage.GroupIncident{
				Key:          fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%d/%s", key.DownstreamID, key.Name)))),
				DownstreamID: key.DownstreamID, GroupName: key.Name, Version: state.Version, OpenedAt: &at, ProbeOnly: probe,
			}
		}
		if state.AppliedAt == nil && !state.Alerted && strategy == nil {
			value, err := loadGroupStrategy(db, now.Add(-10*time.Minute))
			if err != nil {
				return err
			}
			strategy = &value
		}
		msg := advanceGroup(&state, g, strategy, now)
		if state == before {
			continue
		}
		if err := saveGroupAlert(db, state, recipients, native, msg, now); err != nil {
			return err
		}
	}
	return nil
}

type groupTransition struct {
	Message
	reason string
}

func advanceGroup(state *storage.GroupIncident, g *health.GroupEvidence, strategy *groupStrategy, now time.Time) groupTransition {
	var reason string
	if !state.Alerted && state.AppliedAt == nil {
		if state.Deadline == nil {
			wait := 120
			if strategy.policy != nil {
				wait = min(300, max(wait, strategy.policy.EventDebounceSecs+60))
			}
			deadline := now.Add(time.Duration(wait) * time.Second)
			state.Deadline = &deadline
		}
		if g == nil {
			reason = "no_routes"
		} else {
			reason = strategy.assess(state, g.CanTrigger || g.AwaitingSnapshot)
		}
		if state.AppliedAt != nil {
			deadline := state.AppliedAt.Add(2 * time.Minute)
			state.Deadline = &deadline
		}
	}
	after := *state.OpenedAt
	if state.AppliedAt != nil {
		after = *state.AppliedAt
	}
	fault, recovered, probe, at := g.Verdict(after, now)
	if recovered {
		reason = "healthy"
		if state.AppliedAt != nil {
			reason = "switched_healthy"
		}
		msg := groupMessage(*state, storage.EventGroupRecovered, reason)
		state.OpenedAt, state.ClosedAt = nil, &at
		return msg
	}
	if state.Alerted {
		return groupTransition{}
	}
	if state.AppliedAt != nil && fault && !probe {
		reason = "switched_fault"
	} else if state.AppliedAt != nil && fault && probe {
		reason = "switched_probe_fault"
	}
	if reason == "" && !now.Before(*state.Deadline) {
		reason = "timeout"
		if state.AppliedAt != nil {
			reason = "switched_unverified"
		}
	}
	if reason == "" {
		return groupTransition{}
	}
	state.Alerted = true
	return groupMessage(*state, storage.EventGroupFault, reason)
}

// The bridge forwards only these stable reason codes, never rendered text.
var groupReasonText = map[string]string{
	"no_routes":             "已无该分组的在用渠道，无法验证处置结果",
	"healthy":               "该组后续实际请求已连续成功，达到健康恢复阈值",
	"switched_healthy":      "路由调整后，该组新请求已连续成功，达到健康恢复阈值",
	"switched_fault":        "路由调整后，该组新请求仍达到故障阈值",
	"switched_probe_fault":  "路由调整后，全部在用渠道仍有新的故障探测",
	"timeout":               "等待自动处置超时，未确认分组恢复",
	"switched_unverified":   "路由已调整，限时内缺少足够的分组恢复证据",
	"execution_failed":      "路由执行失败或已回滚",
	"confirmation_required": "故障切换受限，需人工确认",
	"plan_failed":           "计划未能自动完成故障切换",
	"execution_unconfirmed": "自动评估结束，未确认路由执行成功",
	"blocked":               "分组策略受限，无法自动处置",
	"no_action":             "评估完成，没有可执行的故障切换",
	"no_signal":             "分组已故障，暂无可触发切换的渠道健康信号",
	"evaluation_failed":     "健康事件触发的策略评估失败",
	"disabled":              "未启用自动故障切换",
	"trigger_disabled":      "未启用渠道健康事件触发",
}

func groupMessage(s storage.GroupIncident, event storage.NotificationEvent, reason string) groupTransition {
	title := "下游分组故障"
	source := "分组实际请求"
	if s.ProbeOnly {
		title, source = "下游分组探测异常", "全部在用渠道的故障探测"
	}
	if event == storage.EventGroupRecovered {
		title = "下游分组恢复"
	}
	body := fmt.Sprintf("下游 #%d · 分组 %s\n%s\n首次判定依据：%s（%s）", s.DownstreamID, s.GroupName, groupReasonText[reason], source, s.OpenedAt.Format(time.RFC3339))
	if s.PlanID != 0 {
		body += fmt.Sprintf("\n策略计划 #%d", s.PlanID)
	}
	return groupTransition{Message: Message{Event: event, Subject: fmt.Sprintf("【%s】%s", title, s.GroupName), Body: body}, reason: reason}
}

// State and all intended recipients commit together. The version check also
// prevents concurrent workers from enqueueing duplicate transitions.
func saveGroupAlert(db *gorm.DB, state storage.GroupIncident, recipients []uint, native bool, msg groupTransition, now time.Time) error {
	return db.Transaction(func(tx *gorm.DB) error {
		state.Version++
		if state.Version == 1 {
			if err := tx.Create(&state).Error; err != nil {
				return err
			}
		} else {
			res := tx.Model(&storage.GroupIncident{}).Where(&storage.GroupIncident{Key: state.Key, Version: state.Version - 1}).Select("*").Updates(&state)
			if res.Error != nil || res.RowsAffected == 0 {
				return res.Error
			}
		}
		if msg.Event == "" {
			return nil
		}
		// A late retry must never deliver a stale fault after recovery.
		if err := tx.Where("incident = ?", state.Key).Delete(&storage.GroupDelivery{}).Error; err != nil {
			return err
		}
		if err := tx.Where("incident = ?", state.Key).Delete(&storage.NativeGroupDelivery{}).Error; err != nil {
			return err
		}
		if native {
			row := storage.NativeGroupDelivery{
				Incident: state.Key, Version: state.Version, DownstreamID: state.DownstreamID, GroupName: state.GroupName,
				Event: msg.Event, Reason: msg.reason, ProbeOnly: state.ProbeOnly, OccurredAt: now.UTC(), DueAt: now.UTC(),
			}
			if err := tx.Create(&row).Error; err != nil {
				return err
			}
		}
		for _, channel := range recipients {
			if err := tx.Create(&storage.GroupDelivery{
				Incident: state.Key, ChannelID: channel, GroupName: state.GroupName,
				Event: msg.Event, Subject: msg.Subject, Body: msg.Body, DueAt: now.UTC(),
			}).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

type groupSend func(context.Context, *storage.NotificationChannel, Message) error

func flushGroupAlerts(ctx context.Context, db *gorm.DB, now time.Time, send groupSend) error {
	// SQLite stores wall-clock timestamps as text. Keep leases and comparisons
	// in UTC, using elapsed time for later rows in the same slow batch.
	now = now.UTC()
	started := time.Now()
	db = db.WithContext(ctx)
	var rows []storage.GroupDelivery
	if err := db.Where("due_at <= ?", now).Order("due_at, id").Limit(64).Find(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Claim before I/O. A crash releases the lease after one minute.
		claim := db.Model(&storage.GroupDelivery{}).Where("id = ? AND attempts = ? AND due_at <= ?", row.ID, row.Attempts, now).
			Updates(map[string]any{"attempts": row.Attempts + 1, "due_at": now.Add(time.Since(started) + time.Minute)})
		if claim.Error != nil {
			return claim.Error
		}
		if claim.RowsAffected == 0 {
			continue
		}
		ch, err := storage.NewNotifications(db).FindChannel(row.ChannelID)
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if err == nil && ch.Enabled && row.Attempts < 3 && groupSubscription(ch.GroupAlerts).matches(row.GroupName) {
			attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
			err = send(attempt, ch, Message{Event: row.Event, Subject: row.Subject, Body: row.Body,
				Extra: map[string]any{"downstream_group": row.GroupName, "delivery_id": row.ID}})
			cancel()
			if err != nil && row.Attempts < 2 {
				continue
			}
		}
		if err := db.Where("id = ? AND attempts = ?", row.ID, row.Attempts+1).Delete(&storage.GroupDelivery{}).Error; err != nil {
			return err
		}
	}
	return nil
}

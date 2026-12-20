// Package monitor 周期性扫描渠道，采集余额 / 倍率并写入快照、变化日志和通知。
package monitor

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/progress"
	"github.com/bejix/upstream-ops/backend/storage"
)

// Service 监控扫描服务。
type Service struct {
	channels      *storage.Channels
	announcements *storage.UpstreamAnnouncements
	rates         *storage.Rates
	monitorLogs   *storage.MonitorLogs
	channelSvc    *channel.Service
	dispatcher    *notify.Dispatcher
	events        eventbus.Publisher
	log           *slog.Logger

	// Missing means no outcome yet, empty means awaiting recovery. Otherwise
	// keep the latest success ID so a late rejection cannot undo a newer event.
	jobMu      sync.Mutex
	jobSuccess map[channelJob]string
}

type channelJob struct {
	channelID uint
	job       string
}

// Monitor jobs carried by monitor.channel.failed and monitor.channel.succeeded.
const (
	channelJobBalance      = "balance"
	channelJobRates        = "rates"
	channelJobSubscription = "subscription"
)

// Internal condition shared by all jobs, never sent as a monitor job.
const channelLogin = "login"

func NewService(
	channels *storage.Channels,
	announcements *storage.UpstreamAnnouncements,
	rates *storage.Rates,
	monitorLogs *storage.MonitorLogs,
	channelSvc *channel.Service,
	dispatcher *notify.Dispatcher,
	log *slog.Logger,
) *Service {
	return &Service{
		channels:      channels,
		announcements: announcements,
		rates:         rates,
		monitorLogs:   monitorLogs,
		channelSvc:    channelSvc,
		dispatcher:    dispatcher,
		log:           log,
	}
}

func (s *Service) SetEventPublisher(p eventbus.Publisher) {
	if p == nil {
		s.events = eventbus.NopPublisher{}
		return
	}
	s.events = p
}

func (s *Service) publish(ctx context.Context, event eventbus.Event) error {
	if s.events == nil {
		return nil
	}
	return s.events.Publish(ctx, event)
}

// ChannelEventPublisher passes channel events to the same bus. Serialize login
// outcomes with monitor publication: an asynchronous subscriber could miss a
// failure or observe it only after a successful refresh was suppressed.
func (s *Service) ChannelEventPublisher() eventbus.Publisher {
	return channelEventPublisher{s}
}

type channelEventPublisher struct{ monitor *Service }

func (p channelEventPublisher) Publish(ctx context.Context, event eventbus.Event) error {
	s := p.monitor
	switch event.Type {
	case "channel.login.failed", "channel.login.succeeded", "channel.session.refreshed":
		// Live events come directly from channel.Service, before JSON encoding.
		if id, ok := event.Data["channel_id"].(uint); ok && id != 0 {
			s.jobMu.Lock()
			defer s.jobMu.Unlock()
			if event.ID == "" {
				event.ID = eventbus.NewID()
			}
			if err := s.publish(ctx, event); err != nil {
				return err
			}
			successID := event.ID
			if event.Type == "channel.login.failed" {
				successID = ""
			}
			s.recordChannelOutcomeLocked(id, channelLogin, successID)
			return nil
		}
	}
	return s.publish(ctx, event)
}

// ScanAllBalances 扫描所有启用监控的渠道余额。单个失败不影响其他。
func (s *Service) ScanAllBalances(ctx context.Context) {
	s.ScanAllBalancesWithConcurrency(ctx, 1)
}

func (s *Service) ScanAllBalancesWithConcurrency(ctx context.Context, concurrency int) {
	started := time.Now()
	list, err := s.channels.ListMonitorEnabled()
	if err != nil {
		s.log.Error("list channels", "err", err)
		s.publish(ctx, eventbus.Event{
			Type:     "monitor.scan.failed",
			Source:   "monitor",
			Severity: eventbus.SeverityError,
			Summary:  "余额扫描失败",
			Data:     map[string]any{"job": "balance", "error": err.Error()},
		})
		return
	}
	failed := scanChannels(ctx, list, concurrency, func(c *storage.Channel) error {
		if err := s.RefreshBalance(ctx, c); err != nil {
			s.log.Warn("refresh balance failed", "channel", c.Name, "err", err)
			return err
		}
		if err := s.CheckSubscriptionUsageAlerts(ctx, c); err != nil {
			s.log.Warn("check subscription usage failed", "channel", c.Name, "err", err)
		}
		return nil
	})
	s.publish(ctx, eventbus.Event{
		Type:   "monitor.scan.completed",
		Source: "monitor",
		Severity: func() eventbus.Severity {
			if failed > 0 {
				return eventbus.SeverityWarning
			}
			return eventbus.SeverityInfo
		}(),
		Summary: "余额扫描完成",
		Data:    map[string]any{"job": "balance", "channels": len(list), "failed": failed, "duration_ms": time.Since(started).Milliseconds()},
	})
}

// ScanAllRates 扫描所有启用监控的渠道倍率。
func (s *Service) ScanAllRates(ctx context.Context) {
	s.ScanAllRatesWithConcurrency(ctx, 1)
}

func (s *Service) ScanAllRatesWithConcurrency(ctx context.Context, concurrency int) {
	started := time.Now()
	list, err := s.channels.ListMonitorEnabled()
	if err != nil {
		s.log.Error("list channels", "err", err)
		s.publish(ctx, eventbus.Event{
			Type:     "monitor.scan.failed",
			Source:   "monitor",
			Severity: eventbus.SeverityError,
			Summary:  "倍率扫描失败",
			Data:     map[string]any{"job": "rates", "error": err.Error()},
		})
		return
	}
	failed := scanChannels(ctx, list, concurrency, func(c *storage.Channel) error {
		if err := s.RefreshRates(ctx, c); err != nil {
			s.log.Warn("refresh rates failed", "channel", c.Name, "err", err)
			return err
		}
		return nil
	})
	s.publish(ctx, eventbus.Event{
		Type:   "monitor.scan.completed",
		Source: "monitor",
		Severity: func() eventbus.Severity {
			if failed > 0 {
				return eventbus.SeverityWarning
			}
			return eventbus.SeverityInfo
		}(),
		Summary: "倍率扫描完成",
		Data:    map[string]any{"job": "rates", "channels": len(list), "failed": failed, "duration_ms": time.Since(started).Milliseconds()},
	})
}

func scanChannels(
	ctx context.Context,
	list []storage.Channel,
	concurrency int,
	scan func(*storage.Channel) error,
) int {
	if len(list) == 0 {
		return 0
	}
	if concurrency <= 0 {
		concurrency = 1
	}
	if concurrency > len(list) {
		concurrency = len(list)
	}

	jobs := make(chan int)
	var failed atomic.Int64
	var workers sync.WaitGroup
	workers.Add(concurrency)
	for range concurrency {
		go func() {
			defer workers.Done()
			for index := range jobs {
				if err := scan(&list[index]); err != nil {
					failed.Add(1)
				}
			}
		}()
	}

sendLoop:
	for index := range list {
		select {
		case jobs <- index:
		case <-ctx.Done():
			break sendLoop
		}
	}
	close(jobs)
	workers.Wait()
	return int(failed.Load())
}

// RefreshBalance 单个渠道余额刷新，可被 API 手动触发。
func (s *Service) RefreshBalance(ctx context.Context, c *storage.Channel) error {
	resolved, conn, session, err := s.prepare(ctx, c)
	if err != nil {
		s.notifyError(ctx, c, storage.EventLoginFailed, channelJobBalance, "登录失败", err)
		return err
	}

	progress.Start(ctx, progress.StageBalance, "拉取余额…")
	started := time.Now()
	res, err := conn.GetBalance(ctx, resolved, session)
	finished := time.Now()
	_ = s.monitorLogs.Append(&storage.MonitorLog{
		ChannelID:    c.ID,
		Job:          storage.MonitorJobBalance,
		Success:      err == nil,
		ErrorMessage: errString(err),
		StartedAt:    started,
		FinishedAt:   finished,
	})
	if err != nil {
		progress.Fail(ctx, progress.StageBalance, err.Error())
		s.notifyError(ctx, c, storage.EventMonitorFailed, channelJobBalance, "余额采集失败", err)
		return err
	}

	sampledAt := res.SampledAt
	if sampledAt.IsZero() {
		sampledAt = time.Now()
	}
	if err := s.channels.UpdateBalance(c.ID, res.Balance, &sampledAt, ""); err != nil {
		return err
	}
	previousBalance := c.LastBalance
	_ = s.rates.AppendBalance(&storage.BalanceSnapshot{
		ChannelID: c.ID,
		Balance:   res.Balance,
		SampledAt: sampledAt,
	})
	balanceData := map[string]any{
		"channel_id":   c.ID,
		"channel_name": c.Name,
		"balance":      res.Balance,
		"sampled_at":   sampledAt,
	}
	if previousBalance != nil {
		balanceData["previous_balance"] = *previousBalance
		if *previousBalance != res.Balance {
			s.publish(ctx, eventbus.Event{
				Type:          "monitor.balance.changed",
				Source:        "monitor",
				AggregateType: "channel",
				AggregateID:   fmt.Sprint(c.ID),
				Summary:       fmt.Sprintf("%s 余额发生变化", c.Name),
				Data:          balanceData,
			})
		}
	} else {
		s.publish(ctx, eventbus.Event{
			Type:          "monitor.balance.sampled",
			Source:        "monitor",
			AggregateType: "channel",
			AggregateID:   fmt.Sprint(c.ID),
			Summary:       fmt.Sprintf("%s 首次采集余额", c.Name),
			Data:          balanceData,
		})
	}
	if c.BalanceThreshold > 0 {
		wasLow := previousBalance != nil && *previousBalance < c.BalanceThreshold
		isLow := res.Balance < c.BalanceThreshold
		switch {
		case !wasLow && isLow:
			s.publish(ctx, eventbus.Event{
				Type:          "monitor.balance.threshold_crossed",
				Source:        "monitor",
				AggregateType: "channel",
				AggregateID:   fmt.Sprint(c.ID),
				Severity:      eventbus.SeverityWarning,
				Summary:       fmt.Sprintf("%s 余额跌破阈值", c.Name),
				Data: map[string]any{
					"channel_id":       c.ID,
					"balance":          res.Balance,
					"threshold":        c.BalanceThreshold,
					"previous_balance": previousBalance,
				},
			})
		case wasLow && !isLow:
			s.publish(ctx, eventbus.Event{
				Type:          "monitor.balance.recovered",
				Source:        "monitor",
				AggregateType: "channel",
				AggregateID:   fmt.Sprint(c.ID),
				Summary:       fmt.Sprintf("%s 余额恢复正常", c.Name),
				Data: map[string]any{
					"channel_id":       c.ID,
					"balance":          res.Balance,
					"threshold":        c.BalanceThreshold,
					"previous_balance": previousBalance,
				},
			})
		}
	}
	progress.OK(ctx, progress.StageBalance, fmt.Sprintf("当前余额 %.4f", res.Balance),
		map[string]any{"balance": res.Balance})

	progress.Start(ctx, progress.StageCost, "拉取消费…")
	costRes, err := conn.GetCosts(ctx, resolved, session)
	if err != nil {
		_ = s.channels.SetLastError(c.ID, "北京时间消费采集失败："+err.Error())
		progress.Fail(ctx, progress.StageCost, err.Error())
		s.notifyError(ctx, c, storage.EventMonitorFailed, channelJobBalance, "消费采集失败", err)
		return err
	}
	costSampledAt := costRes.SampledAt
	if costSampledAt.IsZero() {
		costSampledAt = connector.CostReportingTime(time.Now())
	}
	if err := s.channels.RecordCosts(ctx, c.ID, costRes.TodayCost, costRes.TotalCost, costSampledAt); err != nil {
		_ = s.channels.SetLastError(c.ID, "消费统计保存失败："+err.Error())
		progress.Fail(ctx, progress.StageCost, err.Error())
		return err
	}
	progress.OK(ctx, progress.StageCost, fmt.Sprintf("今日 %0.4f / 累计 %0.4f", costRes.TodayCost, costRes.TotalCost),
		map[string]any{"today_cost": costRes.TodayCost, "total_cost": costRes.TotalCost})

	if c.BalanceThreshold > 0 && res.Balance < c.BalanceThreshold {
		body := fmt.Sprintf("当前余额: %.4f，阈值: %.4f", res.Balance, c.BalanceThreshold)
		_ = s.dispatcher.Dispatch(ctx, notify.Message{
			Event:     storage.EventBalanceLow,
			ChannelID: c.ID,
			Subject:   fmt.Sprintf("%s 余额低于阈值", c.Name),
			Body:      body,
		})
	}
	s.channelJobSucceeded(ctx, c, channelJobBalance)
	return nil
}

// RefreshRates 单个渠道倍率刷新，可被 API 手动触发。
func (s *Service) RefreshRates(ctx context.Context, c *storage.Channel) error {
	resolved, conn, session, err := s.prepare(ctx, c)
	if err != nil {
		s.notifyError(ctx, c, storage.EventLoginFailed, channelJobRates, "登录失败", err)
		return err
	}

	progress.Start(ctx, progress.StageRates, "拉取分组倍率…")
	started := time.Now()
	results, err := conn.GetRates(ctx, resolved, session)
	finished := time.Now()
	_ = s.monitorLogs.Append(&storage.MonitorLog{
		ChannelID:    c.ID,
		Job:          storage.MonitorJobRates,
		Success:      err == nil,
		ErrorMessage: errString(err),
		StartedAt:    started,
		FinishedAt:   finished,
	})
	if err != nil {
		progress.Fail(ctx, progress.StageRates, err.Error())
		s.notifyError(ctx, c, storage.EventMonitorFailed, channelJobRates, "倍率采集失败", err)
		return err
	}
	keyCountsByID, keyCountsByName, keyMetadata, keyCountsErr := listAPIKeyGroupCounts(ctx, conn, resolved, session)
	if keyCountsErr == nil {
		// Refresh verified metadata in place. Invalidating the entire inventory
		// here creates a billing gap until the next inventory job runs.
		if err := s.channelSvc.RefreshNativeKeyMetadata(ctx, c, keyMetadata); err != nil {
			return err
		}
		bindingMetadata := make([]storage.KeyBindingMetadata, 0, len(keyMetadata))
		for _, key := range keyMetadata {
			group := strings.TrimSpace(key.GroupName)
			if group == "" {
				group = strings.TrimSpace(key.Group)
			}
			bindingMetadata = append(bindingMetadata, storage.KeyBindingMetadata{KeyID: key.ID, KeyName: key.Name, KeyStatus: key.Status, GroupID: key.GroupID, GroupName: group, GroupDescription: key.GroupDescription, GroupRatio: key.GroupRatio})
		}
		if err := s.rates.SyncKeyBindingMetadata(c.ID, bindingMetadata); err != nil {
			s.log.Warn("key binding metadata update failed", "channel", c.Name, "err", err)
		}
	}

	now := time.Now()
	existing, err := s.rates.ListByChannel(c.ID)
	if err != nil {
		return err
	}
	isFirstSync := len(existing) == 0
	remaining := make(map[uint]storage.RateSnapshot, len(existing))
	for _, snapshot := range existing {
		remaining[snapshot.ID] = snapshot
	}
	changes := make([]notify.RateChange, 0, len(results))
	added := make([]notify.RateChange, 0)
	upsertFailed := false
	for _, r := range results {
		prev, err := s.rates.Upsert(&storage.RateSnapshot{
			ChannelID:       c.ID,
			GroupID:         r.GroupID,
			ModelName:       r.ModelName,
			Description:     r.Description,
			Ratio:           r.Ratio,
			CompletionRatio: r.CompletionRatio,
			LastSeenAt:      now,
		})
		if err != nil {
			upsertFailed = true
			s.log.Warn("rate upsert failed", "channel", c.Name, "model", r.ModelName, "err", err)
			continue
		}
		if prev == nil {
			if !isFirstSync {
				added = append(added, notify.RateChange{
					GroupID:   r.GroupID,
					GroupName: r.ModelName,
					NewRatio:  r.Ratio,
					NewComp:   r.CompletionRatio,
					ChangedAt: now,
				})
			}
			continue
		}
		delete(remaining, prev.ID)
		if prev.Ratio == r.Ratio && prev.CompletionRatio == r.CompletionRatio {
			continue
		}
		oldRatio := prev.Ratio
		oldComp := prev.CompletionRatio
		_ = s.rates.AppendChange(&storage.RateChangeLog{
			ChannelID:          c.ID,
			GroupID:            r.GroupID,
			ModelName:          r.ModelName,
			InitialRatio:       prev.InitialRatio,
			OldRatio:           &oldRatio,
			NewRatio:           r.Ratio,
			OldCompletionRatio: &oldComp,
			NewCompletionRatio: r.CompletionRatio,
			ChangedAt:          now,
		})
		changes = append(changes, notify.RateChange{
			GroupID:   r.GroupID,
			GroupName: r.ModelName,
			OldRatio:  oldRatio,
			NewRatio:  r.Ratio,
			OldComp:   oldComp,
			NewComp:   r.CompletionRatio,
			ChangedAt: now,
		})
	}
	removed := make([]notify.RateChange, 0)
	if upsertFailed {
		remaining = nil
	}
	for _, snapshot := range remaining {
		if err := s.rates.DeleteSnapshot(c.ID, snapshot.GroupID, snapshot.ModelName); err != nil {
			s.log.Warn("rate delete failed", "channel", c.Name, "model", snapshot.ModelName, "err", err)
			continue
		}
		removed = append(removed, notify.RateChange{
			GroupID:   snapshot.GroupID,
			GroupName: snapshot.ModelName,
			OldRatio:  snapshot.Ratio,
			OldComp:   snapshot.CompletionRatio,
			ChangedAt: now,
		})
	}
	if keyCountsErr != nil {
		s.log.Debug("rate key presence sync skipped", "channel", c.Name, "err", keyCountsErr)
	} else {
		if err := s.rates.ReplaceKeyCounts(c.ID, keyCountsByID, keyCountsByName); err != nil {
			s.log.Warn("rate key presence update failed", "channel", c.Name, "err", err)
		}
	}
	// 一次扫描的所有变化打包推送：去抖策略（合并 / 涨跌幅过滤）由 Dispatcher.Policy 决定。
	if len(changes) > 0 {
		_ = s.dispatcher.DispatchRateBatch(ctx, c, changes)
		s.publish(ctx, eventbus.Event{
			Type:          "monitor.rate.changed",
			Source:        "monitor",
			AggregateType: "channel",
			AggregateID:   fmt.Sprint(c.ID),
			Summary:       fmt.Sprintf("%s 倍率发生变化", c.Name),
			Data:          map[string]any{"channel_id": c.ID, "changes": changes},
		})
	}
	if len(added)+len(removed) > 0 {
		_ = s.dispatcher.DispatchRateStructureBatch(ctx, c, notify.RateStructureChange{
			Added:   added,
			Removed: removed,
		})
		s.publish(ctx, eventbus.Event{
			Type:          "monitor.rate.structure_changed",
			Source:        "monitor",
			AggregateType: "channel",
			AggregateID:   fmt.Sprint(c.ID),
			Summary:       fmt.Sprintf("%s 倍率结构发生变化", c.Name),
			Data: map[string]any{
				"channel_id": c.ID,
				"added":      added,
				"removed":    removed,
			},
		})
	}
	if err := s.syncAnnouncements(ctx, c, resolved, conn, session); err != nil {
		s.log.Warn("sync announcements failed", "channel", c.Name, "err", err)
	}
	progress.OK(ctx, progress.StageRates, fmt.Sprintf("拉到 %d 个分组", len(results)),
		map[string]any{"count": len(results)})
	s.channelJobSucceeded(ctx, c, channelJobRates)
	return nil
}

func listAPIKeyGroupCounts(ctx context.Context, conn connector.Connector, ch *connector.Channel, session *connector.AuthSession) (map[int64]int, map[string]int, []connector.APIKey, error) {
	const pageSize = 100
	countsByID := make(map[int64]int)
	countsByName := make(map[string]int)
	metadata := make([]connector.APIKey, 0)
	for page := 1; page <= 1000; page++ {
		result, err := conn.ListAPIKeys(ctx, ch, session, connector.APIKeyQuery{
			Page:     page,
			PageSize: pageSize,
		})
		if err != nil {
			return nil, nil, nil, err
		}
		if result == nil {
			return nil, nil, nil, fmt.Errorf("invalid api key page")
		}
		for _, key := range result.Items {
			group := strings.TrimSpace(key.GroupName)
			if group == "" {
				group = strings.TrimSpace(key.Group)
			}
			if key.GroupID != nil {
				countsByID[*key.GroupID]++
			} else if group != "" {
				countsByName[group]++
			}
			metadata = append(metadata, key)
		}
		complete := len(result.Items) == 0
		if result.Total > 0 {
			complete = int64(len(metadata)) >= result.Total
		} else if result.Pages > 0 {
			complete = page >= result.Pages
		}
		if len(result.Items) == 0 && !complete {
			return nil, nil, nil, fmt.Errorf("incomplete api key list")
		}
		if complete {
			return countsByID, countsByName, metadata, nil
		}
	}
	return nil, nil, nil, fmt.Errorf("api key pagination exceeded limit")
}

func (s *Service) CheckSubscriptionUsageAlerts(ctx context.Context, c *storage.Channel) error {
	if c == nil || !c.MonitorEnabled || !c.SubscriptionEnabled || c.Type != storage.ChannelTypeSub2API {
		return nil
	}
	policy := s.dispatcher.Policy()
	if policy.SubscriptionDailyRemainingThresholdPct <= 0 &&
		policy.SubscriptionWeeklyRemainingThresholdPct <= 0 &&
		policy.SubscriptionMonthlyRemainingThresholdPct <= 0 &&
		policy.SubscriptionExpiryThreshold <= 0 {
		return nil
	}
	info, err := s.channelSvc.GetSubscriptionUsage(ctx, c.ID)
	if err != nil {
		progress.Fail(ctx, progress.StageSubscription, err.Error())
		s.notifyError(ctx, c, storage.EventMonitorFailed, channelJobSubscription, "订阅用量采集失败", err)
		return err
	}
	s.dispatchSubscriptionWindowAlert(ctx, c, storage.EventSubscriptionDailyLow, "每日", policy.SubscriptionDailyRemainingThresholdPct, info.Items, func(item connector.SubscriptionUsage) *connector.SubscriptionUsageWindow {
		return item.Daily
	})
	s.dispatchSubscriptionWindowAlert(ctx, c, storage.EventSubscriptionWeeklyLow, "每周", policy.SubscriptionWeeklyRemainingThresholdPct, info.Items, func(item connector.SubscriptionUsage) *connector.SubscriptionUsageWindow {
		return item.Weekly
	})
	s.dispatchSubscriptionWindowAlert(ctx, c, storage.EventSubscriptionMonthlyLow, "每月", policy.SubscriptionMonthlyRemainingThresholdPct, info.Items, func(item connector.SubscriptionUsage) *connector.SubscriptionUsageWindow {
		return item.Monthly
	})
	s.dispatchSubscriptionExpiryAlert(ctx, c, policy.SubscriptionExpiryThreshold, info.Items)
	progress.OK(ctx, progress.StageSubscription, fmt.Sprintf("检查订阅用量 %d 项", len(info.Items)),
		map[string]any{"count": len(info.Items)})
	s.channelJobSucceeded(ctx, c, channelJobSubscription)
	return nil
}

func (s *Service) dispatchSubscriptionWindowAlert(ctx context.Context, c *storage.Channel, event storage.NotificationEvent, label string, threshold float64, items []connector.SubscriptionUsage, pick func(connector.SubscriptionUsage) *connector.SubscriptionUsageWindow) {
	if threshold <= 0 {
		return
	}
	lines := make([]string, 0)
	for _, item := range items {
		w := pick(item)
		if w == nil || w.LimitUSD <= 0 || w.RemainingPercent > threshold {
			continue
		}
		reset := "—"
		if w.ResetsAt != nil && !w.ResetsAt.IsZero() {
			reset = w.ResetsAt.Format("01-02 15:04")
		}
		lines = append(lines, fmt.Sprintf("· %s：已用 $%.4f / $%.4f，剩余 $%.4f（%.1f%%），重置 %s",
			subscriptionGroupName(item), w.UsedUSD, w.LimitUSD, w.RemainingUSD, w.RemainingPercent, reset))
	}
	if len(lines) == 0 {
		return
	}
	body := fmt.Sprintf("渠道：%s\n维度：%s\n阈值：剩余 %.1f%%\n%s", c.Name, label, threshold, strings.Join(lines, "\n"))
	_ = s.dispatcher.Dispatch(ctx, notify.Message{
		Event:     event,
		ChannelID: c.ID,
		Subject:   fmt.Sprintf("%s 订阅%s剩余额度不足", c.Name, label),
		Body:      body,
	})
}

func (s *Service) dispatchSubscriptionExpiryAlert(ctx context.Context, c *storage.Channel, threshold time.Duration, items []connector.SubscriptionUsage) {
	if threshold <= 0 {
		return
	}
	now := time.Now()
	lines := make([]string, 0)
	for _, item := range items {
		if item.ExpiresAt == nil || item.ExpiresAt.IsZero() {
			continue
		}
		remaining := item.ExpiresAt.Sub(now)
		if remaining > threshold {
			continue
		}
		lines = append(lines, fmt.Sprintf("· %s：到期 %s，剩余 %s",
			subscriptionGroupName(item), item.ExpiresAt.Format("2006-01-02 15:04"), formatDurationHours(remaining)))
	}
	if len(lines) == 0 {
		return
	}
	body := fmt.Sprintf("渠道：%s\n类型：订阅即将到期\n阈值：剩余 %.0f 小时\n%s", c.Name, threshold.Hours(), strings.Join(lines, "\n"))
	_ = s.dispatcher.Dispatch(ctx, notify.Message{
		Event:     storage.EventSubscriptionExpiring,
		ChannelID: c.ID,
		Subject:   fmt.Sprintf("%s 订阅即将到期", c.Name),
		Body:      body,
	})
}

func subscriptionGroupName(item connector.SubscriptionUsage) string {
	if strings.TrimSpace(item.GroupName) != "" {
		return strings.TrimSpace(item.GroupName)
	}
	if item.GroupID > 0 {
		return fmt.Sprintf("分组 %d", item.GroupID)
	}
	return fmt.Sprintf("订阅 %d", item.ID)
}

func formatDurationHours(d time.Duration) string {
	if d <= 0 {
		return "已到期"
	}
	hours := d.Hours()
	if hours < 1 {
		return fmt.Sprintf("%.0f 分钟", d.Minutes())
	}
	return fmt.Sprintf("%.1f 小时", hours)
}

func (s *Service) prepare(ctx context.Context, c *storage.Channel) (*connector.Channel, connector.Connector, *connector.AuthSession, error) {
	resolved, err := s.channelSvc.Resolve(ctx, c)
	if err != nil {
		return nil, nil, nil, err
	}
	conn, err := connector.For(resolved.Type)
	if err != nil {
		return nil, nil, nil, err
	}
	s.channelSvc.ApplyHTTPConfig(conn)
	s.channelSvc.ApplyProxy(conn, resolved)
	session, err := s.channelSvc.EnsureSession(ctx, c, resolved, conn)
	if err != nil {
		return nil, nil, nil, err
	}
	return resolved, conn, session, nil
}

func (s *Service) notifyError(ctx context.Context, c *storage.Channel, event storage.NotificationEvent, job, subject string, err error) {
	if c == nil || err == nil {
		return
	}
	// The outcome and its event change under one lock, so a concurrent
	// refresh of the same channel and job cannot log them in another order.
	s.jobMu.Lock()
	s.recordChannelOutcomeLocked(c.ID, job, "")
	if event == storage.EventLoginFailed {
		s.recordChannelOutcomeLocked(c.ID, channelLogin, "")
	}
	s.publish(ctx, eventbus.Event{
		Type:          "monitor.channel.failed",
		Source:        "monitor",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Severity:      eventbus.SeverityError,
		Summary:       fmt.Sprintf("%s %s", c.Name, subject),
		Data: map[string]any{
			"channel_id":         c.ID,
			"notification_event": event,
			"job":                job,
			"error":              err.Error(),
		},
	})
	s.jobMu.Unlock()

	// Legacy notification I/O must not postpone the failure's ordering or
	// hold the outcome lock while a newer refresh reports recovery.
	_ = s.dispatcher.Dispatch(ctx, notify.Message{
		Event:     event,
		ChannelID: c.ID,
		Subject:   fmt.Sprintf("%s %s", c.Name, subject),
		Body:      err.Error(),
	})
}

func (s *Service) recordChannelOutcomeLocked(channelID uint, job, successID string) {
	if s.jobSuccess == nil {
		s.jobSuccess = make(map[channelJob]string)
	}
	s.jobSuccess[channelJob{channelID, job}] = successID
}

// RearmChannelRecovery allows the next real successful collection to report
// a permanently rejected recovery. Never republish directly from the callback.
func (s *Service) RearmChannelRecovery(channelID uint, eventID, job string, login bool) {
	if eventID == "" {
		return
	}
	s.jobMu.Lock()
	defer s.jobMu.Unlock()
	if job != "" && s.jobSuccess[channelJob{channelID, job}] == eventID {
		s.recordChannelOutcomeLocked(channelID, job, "")
	}
	if login && s.jobSuccess[channelJob{channelID, channelLogin}] == eventID {
		s.recordChannelOutcomeLocked(channelID, channelLogin, "")
	}
}

// The first success per job after restart clears failures from an earlier
// process. Any successful job also recovers a pending login for this channel.
func (s *Service) channelJobSucceeded(ctx context.Context, c *storage.Channel, job string) {
	if c == nil {
		return
	}
	s.jobMu.Lock()
	defer s.jobMu.Unlock()
	if s.jobSuccess[channelJob{c.ID, job}] != "" && s.jobSuccess[channelJob{c.ID, channelLogin}] != "" {
		return
	}
	eventID := eventbus.NewID()
	err := s.publish(ctx, eventbus.Event{
		ID:            eventID,
		Type:          "monitor.channel.succeeded",
		Source:        "monitor",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Summary:       fmt.Sprintf("%s 采集恢复正常", c.Name),
		Data:          map[string]any{"channel_id": c.ID, "job": job},
	})
	// A failed append leaves both conditions eligible for the next success.
	if err == nil {
		s.recordChannelOutcomeLocked(c.ID, job, eventID)
		s.recordChannelOutcomeLocked(c.ID, channelLogin, eventID)
	}
}

func (s *Service) syncAnnouncements(ctx context.Context, c *storage.Channel, resolved *connector.Channel, conn connector.Connector, session *connector.AuthSession) error {
	if s.announcements == nil {
		return nil
	}
	if c.IgnoreAnnouncements {
		return nil
	}
	items, err := conn.GetAnnouncements(ctx, resolved, session)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	records := make([]storage.UpstreamAnnouncement, 0, len(items))
	for _, item := range items {
		records = append(records, storage.UpstreamAnnouncement{
			ChannelID:       c.ID,
			SourceKey:       item.SourceKey,
			Title:           item.Title,
			Content:         item.Content,
			Type:            item.Type,
			Link:            item.Link,
			PublishedAt:     item.PublishedAt,
			SourceUpdatedAt: item.SourceUpdatedAt,
		})
	}
	existingCount, err := s.announcements.CountByChannel(c.ID)
	if err != nil {
		return err
	}
	newRecords, err := s.announcements.Sync(c.ID, records)
	if err != nil {
		return err
	}
	if existingCount == 0 {
		return nil
	}
	for i := range newRecords {
		rec := newRecords[i]
		s.publish(ctx, eventbus.Event{
			Type:          "monitor.announcement.detected",
			Source:        "monitor",
			AggregateType: "channel",
			AggregateID:   fmt.Sprint(c.ID),
			Summary:       announcementSubject(c, rec),
			Data: map[string]any{
				"channel_id":      c.ID,
				"announcement_id": rec.ID,
				"source_key":      rec.SourceKey,
				"title":           rec.Title,
				"type":            rec.Type,
				"link":            rec.Link,
			},
		})
		_ = s.dispatcher.Dispatch(ctx, notify.Message{
			Event:     storage.EventAnnouncement,
			ChannelID: c.ID,
			Subject:   announcementSubject(c, rec),
			Body:      announcementBody(c, rec),
			Extra: map[string]any{
				"announcement_id": rec.ID,
				"source_key":      rec.SourceKey,
				"title":           rec.Title,
				"type":            rec.Type,
				"link":            rec.Link,
			},
		})
	}
	return nil
}

func announcementSubject(c *storage.Channel, a storage.UpstreamAnnouncement) string {
	title := strings.TrimSpace(a.Title)
	if title == "" {
		title = strings.TrimSpace(a.Content)
	}
	if title == "" {
		title = "上游公告"
	}
	if len([]rune(title)) > 40 {
		title = string([]rune(title)[:40])
	}
	return fmt.Sprintf("%s 公告 · %s", c.Name, title)
}

func announcementBody(c *storage.Channel, a storage.UpstreamAnnouncement) string {
	var b strings.Builder
	if a.Content != "" {
		b.WriteString(a.Content)
	}
	if a.Link != "" {
		if b.Len() > 0 {
			b.WriteString("\n")
		}
		b.WriteString("来源：")
		b.WriteString(a.Link)
	}
	if a.PublishedAt != nil {
		if b.Len() > 0 {
			b.WriteString("\n")
		}
		b.WriteString("发布时间：")
		b.WriteString(a.PublishedAt.Format("2006-01-02 15:04"))
	}
	return b.String()
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

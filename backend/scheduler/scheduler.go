// Package scheduler 用 robfig/cron 触发周期性扫描。
package scheduler

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/bejix/upstream-ops/backend/captcha"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/monitor"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/robfig/cron/v3"
)

type Scheduler struct {
	cfg                   config.SchedulerConfig
	log                   *slog.Logger
	cron                  *cron.Cron
	monitor               *monitor.Service
	monLogs               *storage.MonitorLogs
	rates                 *storage.Rates
	notifies              *storage.Notifications
	announcements         *storage.UpstreamAnnouncements
	captchas              *storage.Captchas
	cipher                *crypto.Cipher
	proxy                 config.ProxyConfig
	margin                marginService
	health                healthService
	strategy              strategyService
	temporaryRatios       temporaryGroupRatioService
	events                eventbus.Publisher
	eventRecords          *storage.Events
	healthRunning         atomic.Bool
	probeUsageRunning     atomic.Bool
	temporaryRatioRunning atomic.Bool
}

func (s *Scheduler) SetEventPublisher(p eventbus.Publisher) {
	if p == nil {
		s.events = eventbus.NopPublisher{}
		return
	}
	s.events = p
}

func (s *Scheduler) SetEventStore(store *storage.Events) {
	s.eventRecords = store
}

func (s *Scheduler) publish(ctx context.Context, event eventbus.Event) {
	if s.events == nil {
		return
	}
	_ = s.events.Publish(ctx, event)
}

type marginService interface {
	Collect(ctx context.Context) error
	Backfill(ctx context.Context) error
	Settle(ctx context.Context, start, end time.Time, backfill bool) error
	Reconcile(ctx context.Context) error
	DeleteFactsBefore(cutoff time.Time) (int64, error)
}

type strategyService interface {
	EvaluateScheduled(ctx context.Context) error
}

type temporaryGroupRatioService interface {
	EvaluateTemporaryGroupRatios(ctx context.Context) error
}

type healthService interface {
	Collect(ctx context.Context) error
	CollectProbeUsage(ctx context.Context) error
	DeleteObservationsBefore(cutoff time.Time) (int64, error)
	DeleteProbeUsageBefore(cutoff time.Time) (int64, error)
}

func New(
	cfg config.SchedulerConfig,
	m *monitor.Service,
	monLogs *storage.MonitorLogs,
	rates *storage.Rates,
	notifies *storage.Notifications,
	announcements *storage.UpstreamAnnouncements,
	captchas *storage.Captchas,
	cipher *crypto.Cipher,
	proxy config.ProxyConfig,
	margin marginService,
	health healthService,
	strategy strategyService,
	log *slog.Logger,
) *Scheduler {
	return &Scheduler{
		cfg:           cfg,
		log:           log,
		cron:          cron.New(cron.WithSeconds()),
		monitor:       m,
		monLogs:       monLogs,
		rates:         rates,
		notifies:      notifies,
		announcements: announcements,
		captchas:      captchas,
		cipher:        cipher,
		proxy:         proxy,
		margin:        margin,
		health:        health,
		strategy:      strategy,
	}
}

func (s *Scheduler) SetTemporaryGroupRatioService(service temporaryGroupRatioService) {
	s.temporaryRatios = service
}

func (s *Scheduler) Start() error {
	if s.temporaryRatios != nil {
		if _, err := s.cron.AddFunc("@every 30s", s.runTemporaryGroupRatios); err != nil {
			return err
		}
	}
	if s.cfg.BalanceCron != "" {
		if _, err := s.cron.AddFunc(s.cfg.BalanceCron, s.runBalance); err != nil {
			return err
		}
	}
	if s.cfg.RateCron != "" {
		if _, err := s.cron.AddFunc(s.cfg.RateCron, s.runRates); err != nil {
			return err
		}
	}
	if s.health != nil && s.cfg.HealthCollectCron != "" {
		if _, err := s.cron.AddFunc(s.cfg.HealthCollectCron, s.runHealthCollect); err != nil {
			return err
		}
	}
	if s.health != nil && s.cfg.HealthProbeUsageCron != "" {
		if _, err := s.cron.AddFunc(s.cfg.HealthProbeUsageCron, s.runHealthProbeUsageCollect); err != nil {
			return err
		}
	}
	if s.margin != nil && s.cfg.MarginCollectCron != "" {
		if _, err := s.cron.AddFunc(s.cfg.MarginCollectCron, s.runMarginCollect); err != nil {
			return err
		}
	}
	if s.margin != nil && s.cfg.MarginSettleCron != "" {
		if _, err := s.cron.AddFunc(s.cfg.MarginSettleCron, s.runMarginSettle); err != nil {
			return err
		}
	}
	if s.margin != nil && s.cfg.MarginReconcileCron != "" {
		if _, err := s.cron.AddFunc(s.cfg.MarginReconcileCron, s.runMarginReconcile); err != nil {
			return err
		}
	}
	if s.strategy != nil && s.cfg.StrategyCron != "" {
		if _, err := s.cron.AddFunc(s.cfg.StrategyCron, s.runStrategy); err != nil {
			return err
		}
	}
	if s.cfg.Retention.Cron != "" && s.hasRetention() {
		if _, err := s.cron.AddFunc(s.cfg.Retention.Cron, s.runRetention); err != nil {
			return err
		}
	}
	s.cron.Start()
	s.log.Info(
		"scheduler started",
		"balanceCron", s.cfg.BalanceCron,
		"rateCron", s.cfg.RateCron,
		"healthCollectCron", s.cfg.HealthCollectCron,
		"healthProbeUsageCron", s.cfg.HealthProbeUsageCron,
		"marginCollectCron", s.cfg.MarginCollectCron,
		"marginSettleCron", s.cfg.MarginSettleCron,
		"strategyCron", s.cfg.StrategyCron,
		"retentionCron", s.cfg.Retention.Cron,
		"concurrency", s.cfg.Concurrency,
	)
	return nil
}

func (s *Scheduler) runTemporaryGroupRatios() {
	if !s.temporaryRatioRunning.CompareAndSwap(false, true) {
		return
	}
	defer s.temporaryRatioRunning.Store(false)

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	if err := s.temporaryRatios.EvaluateTemporaryGroupRatios(ctx); err != nil {
		s.log.Warn("temporary group ratio evaluation failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "临时分组倍率检查失败", Data: map[string]any{"job": "temporary_group_ratios", "error": err.Error()}})
	}
}

func (s *Scheduler) Stop() {
	if s.cron != nil {
		<-s.cron.Stop().Done()
	}
}

func (s *Scheduler) runBalance() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	started := time.Now()
	s.monitor.ScanAllBalancesWithConcurrency(ctx, s.cfg.Concurrency)
	if s.captchas != nil && s.cipher != nil {
		if _, err := captcha.RefreshAllBalancesWithProxy(ctx, s.captchas, s.cipher, s.log, s.proxy); err != nil {
			s.log.Warn("refresh captcha balances failed", "err", err)
		}
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "余额监控任务完成", Data: map[string]any{"job": "balance", "duration_ms": time.Since(started).Milliseconds()}})
}

func (s *Scheduler) runRates() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	started := time.Now()
	s.monitor.ScanAllRatesWithConcurrency(ctx, s.cfg.Concurrency)
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "倍率监控任务完成", Data: map[string]any{"job": "rates", "duration_ms": time.Since(started).Milliseconds()}})
}

func (s *Scheduler) runHealthCollect() {
	if !s.healthRunning.CompareAndSwap(false, true) {
		s.log.Debug("health collect skipped because previous run is still active")
		return
	}
	defer s.healthRunning.Store(false)

	ctx := context.Background()
	if err := s.health.Collect(ctx); err != nil {
		s.log.Warn("health collect failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "渠道健康采集任务失败", Data: map[string]any{"job": "health_collect", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "渠道健康采集任务完成", Data: map[string]any{"job": "health_collect"}})
}

func (s *Scheduler) runHealthProbeUsageCollect() {
	if !s.probeUsageRunning.CompareAndSwap(false, true) {
		s.log.Debug("health probe usage collect skipped because previous run is still active")
		return
	}
	defer s.probeUsageRunning.Store(false)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if err := s.health.CollectProbeUsage(ctx); err != nil {
		s.log.Warn("health probe usage collect failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "探测消费采集任务失败", Data: map[string]any{"job": "health_probe_usage_collect", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "探测消费采集任务完成", Data: map[string]any{"job": "health_probe_usage_collect"}})
}

func (s *Scheduler) runMarginCollect() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if err := s.margin.Collect(ctx); err != nil {
		s.log.Warn("margin collect failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "利润采集任务失败", Data: map[string]any{"job": "margin_collect", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "利润采集任务完成", Data: map[string]any{"job": "margin_collect"}})
}

func (s *Scheduler) runMarginSettle() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	end := time.Now().Truncate(time.Hour)
	if err := s.margin.Settle(ctx, end.Add(-time.Hour), end, false); err != nil {
		s.log.Warn("margin settle failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "利润结算任务失败", Data: map[string]any{"job": "margin_settle", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "利润结算任务完成", Data: map[string]any{"job": "margin_settle"}})
}

func (s *Scheduler) runStrategy() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if err := s.strategy.EvaluateScheduled(ctx); err != nil {
		s.log.Warn("strategy evaluation failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "策略评估任务失败", Data: map[string]any{"job": "strategy", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "策略评估任务完成", Data: map[string]any{"job": "strategy"}})
}

func (s *Scheduler) runMarginReconcile() {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	if err := s.margin.Reconcile(ctx); err != nil {
		s.log.Warn("margin reconcile failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "利润对账任务失败", Data: map[string]any{"job": "margin_reconcile", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "利润对账任务完成", Data: map[string]any{"job": "margin_reconcile"}})
}

func (s *Scheduler) hasRetention() bool {
	r := s.cfg.Retention
	return r.MonitorLogsDays > 0 ||
		r.BalanceSnapshotsDays > 0 ||
		r.NotificationLogsDays > 0 ||
		r.EventLogsDays > 0 ||
		r.AnnouncementsDays > 0 ||
		r.MarginFactsDays > 0 ||
		r.HealthObservationsDays > 0
}

// runRetention 按配置删除过期历史。任一表失败不影响其它，全部错误写日志。
func (s *Scheduler) runRetention() {
	r := s.cfg.Retention
	now := time.Now()

	if r.MonitorLogsDays > 0 {
		cutoff := now.AddDate(0, 0, -r.MonitorLogsDays)
		n, err := s.monLogs.DeleteBefore(cutoff)
		if err != nil {
			s.log.Warn("retention monitor_logs failed", "err", err)
		} else if n > 0 {
			s.log.Info("retention monitor_logs deleted", "rows", n, "before", cutoff)
		}
	}

	if r.BalanceSnapshotsDays > 0 {
		cutoff := now.AddDate(0, 0, -r.BalanceSnapshotsDays)
		n, err := s.rates.DeleteBalanceSnapshotsBefore(cutoff)
		if err != nil {
			s.log.Warn("retention balance_snapshots failed", "err", err)
		} else if n > 0 {
			s.log.Info("retention balance_snapshots deleted", "rows", n, "before", cutoff)
		}

		n, err = s.rates.DeleteCostSnapshotsBefore(cutoff)
		if err != nil {
			s.log.Warn("retention cost_snapshots failed", "err", err)
		} else if n > 0 {
			s.log.Info("retention cost_snapshots deleted", "rows", n, "before", cutoff)
		}
	}

	if r.NotificationLogsDays > 0 {
		cutoff := now.AddDate(0, 0, -r.NotificationLogsDays)
		n, err := s.notifies.DeleteLogsBefore(cutoff)
		if err != nil {
			s.log.Warn("retention notification_logs failed", "err", err)
		} else if n > 0 {
			s.log.Info("retention notification_logs deleted", "rows", n, "before", cutoff)
		}
	}
	if r.EventLogsDays > 0 {
		cutoff := now.AddDate(0, 0, -r.EventLogsDays)
		if s.eventRecords != nil {
			n, err := s.eventRecords.DeleteBefore(cutoff)
			if err != nil {
				s.log.Warn("retention event_logs failed", "err", err)
			} else if n > 0 {
				s.log.Info("retention event_logs deleted", "rows", n, "before", cutoff)
			}
		}
	}

	if r.AnnouncementsDays > 0 && s.announcements != nil {
		cutoff := now.AddDate(0, 0, -r.AnnouncementsDays)
		n, err := s.announcements.DeleteBefore(cutoff)
		if err != nil {
			s.log.Warn("retention announcements failed", "err", err)
		} else if n > 0 {
			s.log.Info("retention announcements deleted", "rows", n, "before", cutoff)
		}
	}
	if r.MarginFactsDays > 0 && s.margin != nil {
		cutoff := now.AddDate(0, 0, -r.MarginFactsDays)
		if _, err := s.margin.DeleteFactsBefore(cutoff); err != nil {
			s.log.Warn("retention margin_facts failed", "err", err)
		}
	}
	if r.HealthObservationsDays > 0 && s.health != nil {
		cutoff := now.AddDate(0, 0, -r.HealthObservationsDays)
		if _, err := s.health.DeleteObservationsBefore(cutoff); err != nil {
			s.log.Warn("retention health observations failed", "err", err)
		}
		if _, err := s.health.DeleteProbeUsageBefore(cutoff); err != nil {
			s.log.Warn("retention health probe usage failed", "err", err)
		}
	}
}

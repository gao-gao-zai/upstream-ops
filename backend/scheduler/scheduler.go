// Package scheduler 用 robfig/cron 触发周期性扫描。
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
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

// Stop first lets running jobs finish for stopGrace, then cancels their shared
// context and waits up to stopCancelWait before giving up. Without this bound a
// job looping over unreachable upstreams (each request timing out) kept the
// process alive after shutdown until docker stop sent SIGKILL.
const (
	defaultStopGrace      = 10 * time.Second
	defaultStopCancelWait = 5 * time.Second
)

type Scheduler struct {
	mu       sync.RWMutex
	cron     *cron.Cron
	stopped  bool
	retiring context.Context // pending publication, expires even if storage stalls
	active   int
	idle     chan struct{} // closed when the last callback finishes publishing

	cfg             config.SchedulerConfig
	log             *slog.Logger
	monitor         *monitor.Service
	monLogs         *storage.MonitorLogs
	rates           *storage.Rates
	notifies        *storage.Notifications
	announcements   *storage.UpstreamAnnouncements
	captchas        *storage.Captchas
	cipher          *crypto.Cipher
	proxy           config.ProxyConfig
	margin          marginService
	health          healthService
	strategy        strategyService
	temporaryRatios temporaryGroupRatioService
	events          eventbus.Publisher
	eventRecords    *storage.Events
	// The temporary ratio job skips overlapping runs. Publish only the first
	// success and successes that follow a failure.
	temporaryRatioSucceeded bool

	// ctx is the parent of every job context; Stop cancels it.
	ctx            context.Context
	cancel         context.CancelFunc
	stopGrace      time.Duration
	stopCancelWait time.Duration
	stopOnce       sync.Once
}

func (s *Scheduler) SetEventPublisher(p eventbus.Publisher) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = p
}

func (s *Scheduler) SetEventStore(store *storage.Events) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.eventRecords = store
}

func (s *Scheduler) publish(ctx context.Context, event eventbus.Event) bool {
	if s.ctx.Err() != nil {
		return false
	}
	s.mu.RLock()
	publisher := s.events
	s.mu.RUnlock()
	if publisher == nil {
		return false
	}
	// Report deadline failures using the scheduler context so a
	// context-aware publisher can still deliver them.
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		ctx = s.ctx
	}
	if err := publisher.Publish(ctx, event); err != nil {
		s.log.Warn("scheduler event could not be published", "type", event.Type, "err", err)
		return false
	}
	return true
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
	ctx, cancel := context.WithCancel(context.Background())
	return &Scheduler{
		ctx:            ctx,
		cancel:         cancel,
		stopGrace:      defaultStopGrace,
		stopCancelWait: defaultStopCancelWait,
		cfg:            cfg,
		log:            log,
		monitor:        m,
		monLogs:        monLogs,
		rates:          rates,
		notifies:       notifies,
		announcements:  announcements,
		captchas:       captchas,
		cipher:         cipher,
		proxy:          proxy,
		margin:         margin,
		health:         health,
		strategy:       strategy,
	}
}

func (s *Scheduler) SetTemporaryGroupRatioService(service temporaryGroupRatioService) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.temporaryRatios = service
}

type scheduledJob struct {
	name        string
	spec        string
	enabled     bool
	timeout     time.Duration
	skipOverlap bool
	run         func(context.Context)
}

// Start registers all enabled jobs before starting cron. Concurrent starts on
// the same scheduler share one registration. Create a new scheduler after Stop.
func (s *Scheduler) Start() error {
	return s.StartReplacing(context.Background(), nil, nil, nil)
}

var ErrBusy = errors.New("scheduler busy; retry configuration update")

// StartReplacing registers a new engine before touching the live scheduler.
// prepare may perform I/O while old jobs keep running. commit must be brief
// and must not perform I/O or call either scheduler.
func (s *Scheduler) StartReplacing(ctx context.Context, old *Scheduler, prepare, commit func() error) error {
	return s.StartReplacingWithPersistence(ctx, old, prepare, nil, commit)
}

// StartReplacingWithPersistence reserves a quiet interval for persist, up to
// ctx's deadline. Old ticks skip this interval without blocking on storage.
// If persist succeeds, cancellation or Stop can still prevent the in-memory
// commit. The caller must distinguish this from a failed write.
func (s *Scheduler) StartReplacingWithPersistence(ctx context.Context, old *Scheduler, prepare, persist, commit func() error) error {
	if old == s {
		return errors.New("cannot replace scheduler with itself")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return errors.New("scheduler is stopped")
	}
	if s.cron != nil {
		if old != nil || prepare != nil || persist != nil || commit != nil {
			return errors.New("replacement scheduler already running")
		}
		return nil
	}

	jobs := []scheduledJob{
		{name: "temporary_group_ratios", spec: "@every 30s", enabled: s.temporaryRatios != nil, timeout: 25 * time.Second, skipOverlap: true, run: s.runTemporaryGroupRatios},
		{name: "balance", spec: s.cfg.BalanceCron, enabled: true, timeout: 5 * time.Minute, run: s.runBalance},
		{name: "rates", spec: s.cfg.RateCron, enabled: true, timeout: 5 * time.Minute, run: s.runRates},
		{name: "health_collect", spec: s.cfg.HealthCollectCron, enabled: s.health != nil, skipOverlap: true, run: s.runHealthCollect},
		{name: "health_probe_usage_collect", spec: s.cfg.HealthProbeUsageCron, enabled: s.health != nil, timeout: 10 * time.Minute, skipOverlap: true, run: s.runHealthProbeUsageCollect},
		{name: "margin_collect", spec: s.cfg.MarginCollectCron, enabled: s.margin != nil, timeout: 10 * time.Minute, run: s.runMarginCollect},
		{name: "margin_settle", spec: s.cfg.MarginSettleCron, enabled: s.margin != nil, timeout: 10 * time.Minute, run: s.runMarginSettle},
		{name: "margin_reconcile", spec: s.cfg.MarginReconcileCron, enabled: s.margin != nil, timeout: 20 * time.Minute, run: s.runMarginReconcile},
		{name: "strategy", spec: s.cfg.StrategyCron, enabled: s.strategy != nil, timeout: 5 * time.Minute, run: s.runStrategy},
		{name: "retention", spec: s.cfg.Retention.Cron, enabled: s.hasRetention(), run: s.runRetention},
	}

	engine := cron.New(cron.WithSeconds())
	for _, job := range jobs {
		if !job.enabled || job.spec == "" {
			continue
		}
		if _, err := engine.AddFunc(job.spec, s.wrapJob(job)); err != nil {
			return fmt.Errorf("register scheduler job %s: %w", job.name, err)
		}
	}
	if old != nil {
		if err := old.waitIdle(ctx); err != nil {
			return err
		}
	}
	if prepare != nil {
		if err := prepare(); err != nil {
			return err
		}
	}
	if old != nil {
		// A job may have started while verifying the cluster lease.
		// Never wait on I/O in the admission critical section.
		if err := old.retire(ctx, persist, commit); err != nil {
			return err
		}
		s.temporaryRatioSucceeded = old.temporaryRatioSucceeded
		old.Stop()
	} else {
		if err := ctx.Err(); err != nil {
			return err
		}
		if persist != nil {
			if err := persist(); err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if commit != nil {
			if err := commit(); err != nil {
				return err
			}
		}
	}
	s.cron = engine
	engine.Start()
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

// Continue scheduling while waiting for a quiet point. Timeout leaves
// the current tasks and their contexts intact, even if a job is stuck.
func (s *Scheduler) waitIdle(ctx context.Context) error {
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		s.mu.Lock()
		if s.stopped {
			s.mu.Unlock()
			return errors.New("scheduler is stopped")
		}
		if s.active == 0 {
			s.mu.Unlock()
			return nil
		}
		if s.idle == nil {
			s.idle = make(chan struct{})
		}
		idle := s.idle
		s.mu.Unlock()
		select {
		case <-idle:
		case <-wait.Done():
			return fmt.Errorf("%w: %w", ErrBusy, wait.Err())
		}
	}
}

func (s *Scheduler) reserveHandoff(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return errors.New("scheduler is stopped")
	}
	if s.active != 0 || s.retiring != nil {
		return ErrBusy
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.retiring = ctx
	return nil
}

func (s *Scheduler) retire(ctx context.Context, persist, commit func() error) error {
	if err := s.reserveHandoff(ctx); err != nil {
		return err
	}
	var err error
	if persist != nil {
		err = persist()
	}
	// Admission resumes as soon as ctx expires, even if persist hasn't
	// returned. Check that same context under the admission lock so a late
	// write can never publish a new scheduler alongside a resumed old job.
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retiring = nil
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.stopped {
		return errors.New("scheduler is stopped")
	}
	if commit != nil {
		if err := commit(); err != nil {
			return err
		}
	}
	s.stopped = true
	return nil
}

func (s *Scheduler) wakeWaiters() {
	if s.idle != nil {
		close(s.idle)
		s.idle = nil
	}
}

func (s *Scheduler) finishJob() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active--
	if s.active == 0 {
		s.wakeWaiters()
	}
}

// wrapJob keeps the overlap guard until the callback returns, even if its
// deadline has already passed.
func (s *Scheduler) wrapJob(job scheduledJob) func() {
	var running atomic.Bool
	return func() {
		if job.skipOverlap {
			if !running.CompareAndSwap(false, true) {
				s.log.Debug("scheduler job skipped because previous run is still active", "job", job.name)
				return
			}
			defer running.Store(false)
		}

		s.mu.Lock()
		if s.stopped || (s.retiring != nil && s.retiring.Err() == nil) {
			s.mu.Unlock()
			return
		}
		s.active++
		s.mu.Unlock()
		defer s.finishJob()
		ctx := s.ctx
		if job.timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, job.timeout)
			defer cancel()
		}
		job.run(ctx)
	}
}

func (s *Scheduler) runTemporaryGroupRatios(ctx context.Context) {
	s.mu.RLock()
	service := s.temporaryRatios
	s.mu.RUnlock()
	if service == nil {
		return
	}
	s.observeJob(ctx, "temporary_group_ratios", "临时分组倍率检查", "temporary group ratio evaluation failed", service.EvaluateTemporaryGroupRatios)
}

// Stop prevents new runs and waits a bounded time for running jobs. Jobs still
// running after the grace period have their context cancelled; if they ignore
// cancellation Stop returns anyway so process shutdown cannot hang on them.
func (s *Scheduler) Stop() {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopped = true
		s.wakeWaiters()
		engine := s.cron
		s.mu.Unlock()

		if s.cancel == nil {
			return
		}
		defer s.cancel()
		if engine == nil {
			return
		}
		done := engine.Stop().Done()
		grace := time.NewTimer(s.stopGrace)
		defer grace.Stop()
		select {
		case <-done:
			return
		case <-grace.C:
		}
		s.log.Warn("scheduler jobs still running after grace period; cancelling", "grace", s.stopGrace)
		s.cancel()
		wait := time.NewTimer(s.stopCancelWait)
		defer wait.Stop()
		select {
		case <-done:
			s.log.Info("scheduler jobs exited after cancellation")
		case <-wait.C:
			s.log.Error("scheduler jobs ignored cancellation; abandoning them", "wait", s.stopCancelWait)
		}
	})
}

// observeJob runs inside wrapJob's admission and overlap guards. Report only
// after the service returns, including when it outlives its deadline.
func (s *Scheduler) observeJob(ctx context.Context, job, title, warning string, run func(context.Context) error) {
	started := time.Now()
	err := run(ctx)
	elapsed := time.Since(started).Milliseconds()
	if err == nil {
		err = ctx.Err()
	}
	if s.ctx.Err() != nil {
		s.log.Info("scheduler job interrupted by stop", "job", job, "duration_ms", elapsed, "err", err)
		return
	}

	// This frequent job publishes every failure but only its first success
	// and recoveries. The flag is handed off to the replacement scheduler.
	if job == "temporary_group_ratios" {
		if err == nil && s.temporaryRatioSucceeded {
			return
		}
		if err != nil {
			s.temporaryRatioSucceeded = false
		}
	}

	data := map[string]any{"job": job, "duration_ms": elapsed}
	if err != nil {
		s.log.Warn(warning, "job", job, "duration_ms", elapsed, "err", err)
		data["error"] = err.Error()
		s.publish(ctx, eventbus.Event{
			Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError,
			Summary: title + "失败", Data: data,
		})
		return
	}
	published := s.publish(ctx, eventbus.Event{
		Type: "scheduler.job.completed", Source: "scheduler",
		Summary: title + "完成", Data: data,
	})
	if job == "temporary_group_ratios" {
		// A failed append must not suppress the next recovery attempt.
		s.temporaryRatioSucceeded = published
	}
}

// Monitor reports individual channel errors. Only a scan deadline or stop
// changes the scheduler outcome, including when captcha refresh fails.
func (s *Scheduler) runBalance(ctx context.Context) {
	s.observeJob(ctx, "balance", "余额监控任务", "scheduler scan did not complete", func(ctx context.Context) error {
		s.monitor.ScanAllBalancesWithConcurrency(ctx, s.cfg.Concurrency)
		if ctx.Err() == nil && s.captchas != nil && s.cipher != nil {
			if _, err := captcha.RefreshAllBalancesWithProxy(ctx, s.captchas, s.cipher, s.log, s.proxy); err != nil {
				s.log.Warn("refresh captcha balances failed", "err", err)
			}
		}
		return nil
	})
}

func (s *Scheduler) runRates(ctx context.Context) {
	s.observeJob(ctx, "rates", "倍率监控任务", "scheduler scan did not complete", func(ctx context.Context) error {
		s.monitor.ScanAllRatesWithConcurrency(ctx, s.cfg.Concurrency)
		return nil
	})
}

func (s *Scheduler) runHealthCollect(ctx context.Context) {
	s.observeJob(ctx, "health_collect", "渠道健康采集任务", "health collect failed", s.health.Collect)
}

func (s *Scheduler) runHealthProbeUsageCollect(ctx context.Context) {
	s.observeJob(ctx, "health_probe_usage_collect", "探测消费采集任务", "health probe usage collect failed", s.health.CollectProbeUsage)
}

func (s *Scheduler) runMarginCollect(ctx context.Context) {
	s.observeJob(ctx, "margin_collect", "利润采集任务", "margin collect failed", s.margin.Collect)
}

func (s *Scheduler) runMarginSettle(ctx context.Context) {
	s.observeJob(ctx, "margin_settle", "利润结算任务", "margin settle failed", func(ctx context.Context) error {
		end := time.Now().Truncate(time.Hour)
		return s.margin.Settle(ctx, end.Add(-time.Hour), end, false)
	})
}

func (s *Scheduler) runStrategy(ctx context.Context) {
	s.observeJob(ctx, "strategy", "策略评估任务", "strategy evaluation failed", s.strategy.EvaluateScheduled)
}

func (s *Scheduler) runMarginReconcile(ctx context.Context) {
	s.observeJob(ctx, "margin_reconcile", "利润对账任务", "margin reconcile failed", s.margin.Reconcile)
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
func (s *Scheduler) runRetention(ctx context.Context) {
	r := s.cfg.Retention
	now := time.Now()
	failures := 0
	remove := func(name string, days int, logRows bool, deleteBefore func(time.Time) (int64, error)) {
		if days <= 0 || ctx.Err() != nil {
			return
		}
		cutoff := now.AddDate(0, 0, -days)
		n, err := deleteBefore(cutoff)
		if err != nil {
			failures++
			s.log.Warn("retention "+name+" failed", "err", err)
		} else if logRows && n > 0 {
			s.log.Info("retention "+name+" deleted", "rows", n, "before", cutoff)
		}
	}

	remove("monitor_logs", r.MonitorLogsDays, true, s.monLogs.DeleteBefore)
	remove("balance_snapshots", r.BalanceSnapshotsDays, true, s.rates.DeleteBalanceSnapshotsBefore)
	remove("cost_snapshots", r.BalanceSnapshotsDays, true, s.rates.DeleteCostSnapshotsBefore)
	remove("notification_logs", r.NotificationLogsDays, true, s.notifies.DeleteLogsBefore)
	if r.EventLogsDays > 0 && ctx.Err() == nil {
		s.mu.RLock()
		eventRecords := s.eventRecords
		s.mu.RUnlock()
		if eventRecords != nil {
			remove("event_logs", r.EventLogsDays, true, eventRecords.DeleteBefore)
		}
	}
	if s.announcements != nil {
		remove("announcements", r.AnnouncementsDays, true, s.announcements.DeleteBefore)
	}
	if s.margin != nil {
		remove("margin_facts", r.MarginFactsDays, false, s.margin.DeleteFactsBefore)
	}
	if s.health != nil {
		remove("health observations", r.HealthObservationsDays, false, s.health.DeleteObservationsBefore)
		remove("health probe usage", r.HealthObservationsDays, false, s.health.DeleteProbeUsageBefore)
	}

	// Retention is log-only. Preserve the per-table warnings without creating
	// another warning or a new notification event for the aggregate result.
	outcome := "completed"
	if ctx.Err() != nil {
		outcome = "interrupted"
	} else if failures > 0 {
		outcome = "failed"
	}
	s.log.Info("retention finished", "job", "retention", "duration_ms", time.Since(now).Milliseconds(),
		"outcome", outcome, "failed_tables", failures)
}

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

func (s *Scheduler) publish(ctx context.Context, event eventbus.Event) {
	if s.ctx.Err() != nil {
		return
	}
	s.mu.RLock()
	publisher := s.events
	s.mu.RUnlock()
	if publisher == nil {
		return
	}
	// Report deadline failures using the scheduler context so a
	// context-aware publisher can still deliver them.
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		ctx = s.ctx
	}
	_ = publisher.Publish(ctx, event)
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
	if err := jobError(ctx, service.EvaluateTemporaryGroupRatios(ctx)); err != nil {
		if s.interrupted("temporary_group_ratios", err) {
			return
		}
		s.log.Warn("temporary group ratio evaluation failed", "err", err)
		s.temporaryRatioSucceeded = false
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "临时分组倍率检查失败", Data: map[string]any{"job": "temporary_group_ratios", "error": err.Error()}})
		return
	}
	if !s.temporaryRatioSucceeded {
		s.temporaryRatioSucceeded = true
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "临时分组倍率检查完成", Data: map[string]any{"job": "temporary_group_ratios"}})
	}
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

// interrupted reports whether a job error was caused by Stop cancelling the
// shared context. Such runs are logged once and not published as failures.
func (s *Scheduler) interrupted(job string, err error) bool {
	if s.ctx.Err() == nil {
		return false
	}
	s.log.Info("scheduler job interrupted by stop", "job", job, "err", err)
	return true
}

// A service that returns nil after its deadline still timed out.
func jobError(ctx context.Context, err error) error {
	if err != nil {
		return err
	}
	return ctx.Err()
}

func (s *Scheduler) runBalance(ctx context.Context) {
	started := time.Now()
	s.monitor.ScanAllBalancesWithConcurrency(ctx, s.cfg.Concurrency)
	if ctx.Err() == nil && s.captchas != nil && s.cipher != nil {
		if _, err := captcha.RefreshAllBalancesWithProxy(ctx, s.captchas, s.cipher, s.log, s.proxy); err != nil {
			s.log.Warn("refresh captcha balances failed", "err", err)
		}
	}
	s.publishScanResult(ctx, "balance", "余额监控任务完成", "余额监控任务失败", started)
}

func (s *Scheduler) runRates(ctx context.Context) {
	started := time.Now()
	s.monitor.ScanAllRatesWithConcurrency(ctx, s.cfg.Concurrency)
	s.publishScanResult(ctx, "rates", "倍率监控任务完成", "倍率监控任务失败", started)
}

// The monitor scans report individual channel errors themselves. Their
// scheduler event also records when the scan ran past its deadline.
func (s *Scheduler) publishScanResult(ctx context.Context, job, success, failure string, started time.Time) {
	data := map[string]any{"job": job, "duration_ms": time.Since(started).Milliseconds()}
	if err := ctx.Err(); err != nil {
		if s.interrupted(job, err) {
			return
		}
		s.log.Warn("scheduler scan did not complete", "job", job, "err", err)
		data["error"] = err.Error()
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: failure, Data: data})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: success, Data: data})
}

func (s *Scheduler) runHealthCollect(ctx context.Context) {
	if err := jobError(ctx, s.health.Collect(ctx)); err != nil {
		if s.interrupted("health_collect", err) {
			return
		}
		s.log.Warn("health collect failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "渠道健康采集任务失败", Data: map[string]any{"job": "health_collect", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "渠道健康采集任务完成", Data: map[string]any{"job": "health_collect"}})
}

func (s *Scheduler) runHealthProbeUsageCollect(ctx context.Context) {
	if err := jobError(ctx, s.health.CollectProbeUsage(ctx)); err != nil {
		if s.interrupted("health_probe_usage_collect", err) {
			return
		}
		s.log.Warn("health probe usage collect failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "探测消费采集任务失败", Data: map[string]any{"job": "health_probe_usage_collect", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "探测消费采集任务完成", Data: map[string]any{"job": "health_probe_usage_collect"}})
}

func (s *Scheduler) runMarginCollect(ctx context.Context) {
	if err := jobError(ctx, s.margin.Collect(ctx)); err != nil {
		if s.interrupted("margin_collect", err) {
			return
		}
		s.log.Warn("margin collect failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "利润采集任务失败", Data: map[string]any{"job": "margin_collect", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "利润采集任务完成", Data: map[string]any{"job": "margin_collect"}})
}

func (s *Scheduler) runMarginSettle(ctx context.Context) {
	end := time.Now().Truncate(time.Hour)
	if err := jobError(ctx, s.margin.Settle(ctx, end.Add(-time.Hour), end, false)); err != nil {
		if s.interrupted("margin_settle", err) {
			return
		}
		s.log.Warn("margin settle failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "利润结算任务失败", Data: map[string]any{"job": "margin_settle", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "利润结算任务完成", Data: map[string]any{"job": "margin_settle"}})
}

func (s *Scheduler) runStrategy(ctx context.Context) {
	if err := jobError(ctx, s.strategy.EvaluateScheduled(ctx)); err != nil {
		if s.interrupted("strategy", err) {
			return
		}
		s.log.Warn("strategy evaluation failed", "err", err)
		s.publish(ctx, eventbus.Event{Type: "scheduler.job.failed", Source: "scheduler", Severity: eventbus.SeverityError, Summary: "策略评估任务失败", Data: map[string]any{"job": "strategy", "error": err.Error()}})
		return
	}
	s.publish(ctx, eventbus.Event{Type: "scheduler.job.completed", Source: "scheduler", Summary: "策略评估任务完成", Data: map[string]any{"job": "strategy"}})
}

func (s *Scheduler) runMarginReconcile(ctx context.Context) {
	if err := jobError(ctx, s.margin.Reconcile(ctx)); err != nil {
		if s.interrupted("margin_reconcile", err) {
			return
		}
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
func (s *Scheduler) runRetention(ctx context.Context) {
	r := s.cfg.Retention
	now := time.Now()
	active := func(days int) bool { return days > 0 && ctx.Err() == nil }

	if active(r.MonitorLogsDays) {
		cutoff := now.AddDate(0, 0, -r.MonitorLogsDays)
		n, err := s.monLogs.DeleteBefore(cutoff)
		if err != nil {
			s.log.Warn("retention monitor_logs failed", "err", err)
		} else if n > 0 {
			s.log.Info("retention monitor_logs deleted", "rows", n, "before", cutoff)
		}
	}

	if active(r.BalanceSnapshotsDays) {
		cutoff := now.AddDate(0, 0, -r.BalanceSnapshotsDays)
		n, err := s.rates.DeleteBalanceSnapshotsBefore(cutoff)
		if err != nil {
			s.log.Warn("retention balance_snapshots failed", "err", err)
		} else if n > 0 {
			s.log.Info("retention balance_snapshots deleted", "rows", n, "before", cutoff)
		}

		if ctx.Err() != nil {
			return
		}
		n, err = s.rates.DeleteCostSnapshotsBefore(cutoff)
		if err != nil {
			s.log.Warn("retention cost_snapshots failed", "err", err)
		} else if n > 0 {
			s.log.Info("retention cost_snapshots deleted", "rows", n, "before", cutoff)
		}
	}

	if active(r.NotificationLogsDays) {
		cutoff := now.AddDate(0, 0, -r.NotificationLogsDays)
		n, err := s.notifies.DeleteLogsBefore(cutoff)
		if err != nil {
			s.log.Warn("retention notification_logs failed", "err", err)
		} else if n > 0 {
			s.log.Info("retention notification_logs deleted", "rows", n, "before", cutoff)
		}
	}
	if active(r.EventLogsDays) {
		cutoff := now.AddDate(0, 0, -r.EventLogsDays)
		s.mu.RLock()
		eventRecords := s.eventRecords
		s.mu.RUnlock()
		if eventRecords != nil {
			n, err := eventRecords.DeleteBefore(cutoff)
			if err != nil {
				s.log.Warn("retention event_logs failed", "err", err)
			} else if n > 0 {
				s.log.Info("retention event_logs deleted", "rows", n, "before", cutoff)
			}
		}
	}

	if active(r.AnnouncementsDays) && s.announcements != nil {
		cutoff := now.AddDate(0, 0, -r.AnnouncementsDays)
		n, err := s.announcements.DeleteBefore(cutoff)
		if err != nil {
			s.log.Warn("retention announcements failed", "err", err)
		} else if n > 0 {
			s.log.Info("retention announcements deleted", "rows", n, "before", cutoff)
		}
	}
	if active(r.MarginFactsDays) && s.margin != nil {
		cutoff := now.AddDate(0, 0, -r.MarginFactsDays)
		if _, err := s.margin.DeleteFactsBefore(cutoff); err != nil {
			s.log.Warn("retention margin_facts failed", "err", err)
		}
	}
	if active(r.HealthObservationsDays) && s.health != nil {
		cutoff := now.AddDate(0, 0, -r.HealthObservationsDays)
		if _, err := s.health.DeleteObservationsBefore(cutoff); err != nil {
			s.log.Warn("retention health observations failed", "err", err)
		}
		if ctx.Err() != nil {
			return
		}
		if _, err := s.health.DeleteProbeUsageBefore(cutoff); err != nil {
			s.log.Warn("retention health probe usage failed", "err", err)
		}
	}
}

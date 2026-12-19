package runtimeconfig

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/egress"
	"github.com/bejix/upstream-ops/backend/identity"
	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/scheduler"
	"github.com/gin-gonic/gin"
)

type SchedulerFactory func(config.SchedulerConfig, config.ProxyConfig) *scheduler.Scheduler

type Manager struct {
	// Serialize edits. Shutdown only waits for in-memory publication, never
	// for the idle window, filesystem or identity database work.
	updateMu         sync.RWMutex
	mu               sync.RWMutex
	configPath       string
	statFile         func(string) (os.FileInfo, error)
	prepareCommit    func(*config.StagedFile, context.Context) (func() error, error)
	securitySecret   string
	log              *slog.Logger
	dispatcher       *notify.Dispatcher
	channelSvc       *channel.Service
	schedulerFactory SchedulerFactory
	signer           *auth.Signer
	identitySvc      *identity.Service
	scheduler        *scheduler.Scheduler
	proxyConfig      config.ProxyConfig
	upstreamConfig   config.UpstreamConfig
	schedulerConfig  config.SchedulerConfig
	schedulerStopped bool
}

type ApplyResult struct {
	AppliedSections []string `json:"applied_sections"`
	Message         string   `json:"message"`
}

func New(
	configPath string,
	securitySecret string,
	log *slog.Logger,
	dispatcher *notify.Dispatcher,
	channelSvc *channel.Service,
	signer *auth.Signer,
	identitySvc *identity.Service,
	schedulerSvc *scheduler.Scheduler,
	proxyConfig config.ProxyConfig,
	upstreamConfig config.UpstreamConfig,
	schedulerFactory SchedulerFactory,
) *Manager {
	return &Manager{
		configPath:       configPath,
		statFile:         os.Stat,
		prepareCommit:    (*config.StagedFile).PrepareCommit,
		securitySecret:   securitySecret,
		log:              log,
		dispatcher:       dispatcher,
		channelSvc:       channelSvc,
		schedulerFactory: schedulerFactory,
		signer:           signer,
		identitySvc:      identitySvc,
		scheduler:        schedulerSvc,
		proxyConfig:      proxyConfig,
		upstreamConfig:   upstreamConfig.WithDefaults(),
	}
}

func (m *Manager) ConfigPath() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.configPath
}

// CurrentSigner 返回 token 签名器。nil 表示鉴权关闭（AUTH_ENABLED=false）。
func (m *Manager) CurrentSigner() *auth.Signer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.signer
}

// CurrentIdentity 返回身份服务。多用户部署下始终非 nil（与鉴权开关无关），
// 供登录与用户管理接口使用。
func (m *Manager) CurrentIdentity() *identity.Service {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.identitySvc
}

// AuthEnabled 报告鉴权是否开启。
func (m *Manager) AuthEnabled() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.signer != nil
}

func (m *Manager) CurrentProxy() config.ProxyConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.proxyConfig
}

func (m *Manager) CurrentUpstream() config.UpstreamConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.upstreamConfig
}

func (m *Manager) SetSchedulerConfig(cfg config.SchedulerConfig) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.schedulerConfig = cfg
}

func (m *Manager) CurrentSchedulerConcurrency() int {
	m.mu.RLock()
	concurrency := m.schedulerConfig.Concurrency
	m.mu.RUnlock()
	if concurrency <= 0 {
		return 1
	}
	return concurrency
}

// StopScheduler stops the scheduler that is current at shutdown time. Config
// reloads replace the scheduler, so stopping the instance created at startup
// would leave the live one running. Later reloads are rejected.
func (m *Manager) StopScheduler() {
	m.mu.Lock()
	current := m.scheduler
	m.scheduler = nil
	m.schedulerStopped = true
	m.mu.Unlock()
	if current != nil {
		current.Stop()
	}
}

// authWhitelist 是免鉴权路径。
var authWhitelist = map[string]struct{}{
	"/healthz":         {},
	"/api/version":     {},
	"/api/auth/login":  {},
	"/api/auth/logout": {},
}

// AuthMiddleware 认证中间件：解析 token 并注入 Principal。
//
// 三个分支：
//  1. 白名单路径直接放行（登录、登出、版本探测不需要身份）。
//  2. 鉴权关闭（signer == nil）注入匿名超管 —— Guard 对超管全放行，
//     行为与旧版 AUTH_ENABLED=false 完全一致。
//  3. 鉴权开启：验签 → identity 装载 Principal（含停用/删除/token_version
//     校验，不通过一律 401，不区分原因防探测）。
func (m *Manager) AuthMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if _, ok := authWhitelist[c.FullPath()]; ok {
			c.Next()
			return
		}
		if _, ok := authWhitelist[c.Request.URL.Path]; ok {
			c.Next()
			return
		}
		m.mu.RLock()
		signer := m.signer
		identitySvc := m.identitySvc
		m.mu.RUnlock()

		if signer == nil {
			authz.WithPrincipal(c, authz.AnonymousSuperAdmin(c.ClientIP()))
			c.Next()
			return
		}

		token := auth.ExtractToken(c.Request)
		claims, err := signer.Verify(token)
		if err != nil {
			unauthorized(c)
			return
		}
		userID, err := strconv.ParseUint(claims.Sub, 10, 64)
		if err != nil || userID == 0 {
			unauthorized(c)
			return
		}
		if identitySvc == nil {
			// 装配异常：宁可拒绝也不放行。
			unauthorized(c)
			return
		}
		principal, err := identitySvc.ResolvePrincipal(uint(userID), claims.Ver)
		if err != nil {
			unauthorized(c)
			return
		}
		if claims.Elev > 0 {
			principal.ElevatedUntil = time.Unix(claims.Elev, 0)
		}
		authz.WithPrincipal(c, principal)
		c.Next()
	}
}

func unauthorized(c *gin.Context) {
	c.Header("WWW-Authenticate", "Bearer")
	c.Header("Cache-Control", "no-store")
	c.AbortWithStatusJSON(401, gin.H{"error": "authentication required"})
}

var (
	ErrBusy            = scheduler.ErrBusy
	ErrChanged         = errors.New("settings file changed")
	ErrSavedNotApplied = errors.New("settings saved but not applied")
	ErrRead            = errors.New("read settings")
	ErrWrite           = errors.New("write settings")
)

// ReadSettingsFile optionally excludes overlapping updates by this Manager.
// A stable read is for conflict review. It does not reserve the next write.
func (m *Manager) ReadSettingsFile(stable bool) (*config.Config, error) {
	if stable {
		if !m.updateMu.TryRLock() {
			return nil, ErrBusy
		}
		defer m.updateMu.RUnlock()
	}
	return config.LoadFile(m.ConfigPath())
}

func (m *Manager) ApplyFromFile() (*ApplyResult, error) {
	return m.UpdateFile(context.Background(), nil, true)
}

// UpdateFile serializes edits with reloads. The Web UI can save a draft;
// the external API saves and applies in one request. A successful rename
// cannot be rolled back safely if shutdown or cancellation wins the race.
func (m *Manager) UpdateFile(ctx context.Context, edit func(*config.Config), apply bool) (result *ApplyResult, err error) {
	if !m.updateMu.TryLock() {
		return nil, ErrBusy
	}
	defer m.updateMu.Unlock()
	// Leave time for the HTTP response within the default 10s write timeout.
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	defer func() {
		if errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrSavedNotApplied) {
			err = fmt.Errorf("%w: %w", ErrBusy, err)
		}
	}()
	m.mu.RLock()
	stopped, path, oldScheduler := m.schedulerStopped, m.configPath, m.scheduler
	authWasEnabled := m.signer != nil
	m.mu.RUnlock()
	if stopped {
		return nil, errors.New("runtime config is shutting down")
	}

	var staged *config.StagedFile
	var cfg *config.Config
	initial, statErr := m.statFile(path)
	if path != "" && statErr != nil && !os.IsNotExist(statErr) {
		return nil, fmt.Errorf("%w: %w", ErrRead, statErr)
	}
	if edit == nil {
		cfg, err = config.Load(path)
	} else {
		draft, readErr := config.LoadFile(path)
		if readErr != nil {
			return nil, fmt.Errorf("%w: %w", ErrRead, readErr)
		}
		edit(draft)
		staged, err = config.Stage(ctx, path, draft)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrWrite, err)
		}
		defer staged.Close()
		if apply {
			cfg, err = staged.Load()
		}
	}
	if err != nil {
		return nil, err
	}

	var rename func() error
	prepare := func() error {
		// An apply-only reload can lose its lease while waiting for idle too.
		if staged == nil {
			if err := egress.CheckClusterLease(ctx); err != nil {
				return err
			}
		} else {
			var err error
			rename, err = m.prepareCommit(staged, ctx)
			if err != nil {
				return fmt.Errorf("%w: %w", ErrWrite, err)
			}
		}
		// Keep admissions open throughout the potentially slow shared-volume
		// check. StartReplacing rechecks idle afterwards, before publication.
		if path != "" {
			current, err := m.statFile(path)
			if err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("%w: %w", ErrRead, err)
			}
			if !sameFile(initial, statErr, current, err) {
				return ErrChanged
			}
		}
		return ctx.Err()
	}
	// Called with m.mu held. Recheck after each potentially blocking step.
	check := func() error {
		if m.schedulerStopped {
			return errors.New("runtime config is shutting down")
		}
		return ctx.Err()
	}
	saved := false
	persist := func() error {
		if rename == nil {
			return nil
		}
		m.mu.RLock()
		err := check()
		m.mu.RUnlock()
		if err != nil {
			return err
		}
		if err := rename(); err != nil {
			return fmt.Errorf("%w: %w", ErrWrite, err)
		}
		saved = true
		return nil
	}
	if !apply {
		if err := prepare(); err != nil {
			return nil, err
		}
		return nil, persist()
	}
	newSigner, err := buildSigner(cfg.Auth, m.securitySecret)
	if err != nil {
		return nil, err
	}
	if m.schedulerFactory == nil {
		return nil, errors.New("scheduler factory is nil")
	}
	newScheduler := m.schedulerFactory(cfg.Scheduler, cfg.Proxy)
	if newScheduler == nil {
		return nil, errors.New("scheduler factory returned nil")
	}
	err = newScheduler.StartReplacingWithPersistence(ctx, oldScheduler, prepare, persist, func() error {
		m.mu.Lock()
		defer m.mu.Unlock()
		if err := check(); err != nil {
			return err
		}
		m.applyServices(cfg)
		m.signer = newSigner
		m.scheduler = newScheduler
		m.proxyConfig = cfg.Proxy
		m.upstreamConfig = cfg.Upstream.WithDefaults()
		m.schedulerConfig = cfg.Scheduler
		return nil
	})
	if err != nil {
		if newScheduler != oldScheduler {
			newScheduler.Stop()
		}
		if saved {
			return nil, fmt.Errorf("%w: %w", ErrSavedNotApplied, err)
		}
		return nil, err
	}

	// Startup already bootstraps every installation. Only recheck when
	// enabling auth, since bootstrapping also rewrites the built-in roles.
	if !authWasEnabled && newSigner != nil && m.identitySvc != nil {
		if err := m.identitySvc.EnsureBootstrapAdmin(cfg.Auth); err != nil && m.log != nil {
			m.log.Error("开启鉴权后确认引导管理员失败", "err", err)
		}
	}

	if m.log != nil {
		m.log.Info("runtime config applied",
			"sections", []string{"app", "auth", "scheduler", "notifications", "retention", "proxy", "upstream"},
			"config_path", path,
		)
	}

	return &ApplyResult{
		AppliedSections: []string{"app", "auth", "scheduler", "notifications", "retention", "proxy", "upstream"},
		Message:         "app、auth、scheduler、notifications、retention、proxy、upstream 已立即生效",
	}, nil
}

func sameFile(a os.FileInfo, aErr error, b os.FileInfo, bErr error) bool {
	if os.IsNotExist(aErr) && os.IsNotExist(bErr) {
		return true
	}
	return aErr == nil && bErr == nil && os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

func (m *Manager) applyServices(cfg *config.Config) {
	dispatcher, channelSvc := m.dispatcher, m.channelSvc
	if dispatcher != nil {
		dispatcher.UpdatePolicy(notify.Policy{
			NotificationPrefix:                       cfg.App.NotificationPrefix,
			BatchRateChanges:                         cfg.Notifications.BatchRateChanges,
			MinChangePct:                             cfg.Notifications.MinChangePct,
			BalanceLowCooldown:                       time.Duration(cfg.Notifications.BalanceLowCooldownMinutes) * time.Minute,
			SubscriptionDailyRemainingThresholdPct:   cfg.Notifications.SubscriptionDailyRemainingThresholdPct,
			SubscriptionWeeklyRemainingThresholdPct:  cfg.Notifications.SubscriptionWeeklyRemainingThresholdPct,
			SubscriptionMonthlyRemainingThresholdPct: cfg.Notifications.SubscriptionMonthlyRemainingThresholdPct,
			SubscriptionExpiryThreshold:              time.Duration(cfg.Notifications.SubscriptionExpiryThresholdHours) * time.Hour,
			SubscriptionAlertCooldown:                time.Duration(cfg.Notifications.SubscriptionAlertCooldownMinutes) * time.Minute,
			SendMaxAttempts:                          cfg.Notifications.SendMaxAttempts,
			DelegatedEvents:                          notify.DelegatedEventsFromStrings(cfg.Notifications.DelegatedEvents),
		})
		dispatcher.UpdateProxyConfig(cfg.Proxy)
	}
	if channelSvc != nil {
		channelSvc.UpdateProxyConfig(cfg.Proxy)
		channelSvc.UpdateUpstreamConfig(cfg.Upstream)
	}
}

// buildSigner 依据配置构造签名器。Enabled=false 返回 nil（鉴权关闭）。
// Username/Password 已降级为仅引导用（EnsureBootstrapAdmin 消费），不再参与签名。
func buildSigner(cfg config.AuthConfig, securitySecret string) (*auth.Signer, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	tokenSecret := cfg.TokenSecret
	if tokenSecret == "" {
		tokenSecret = securitySecret
	}
	signer, err := auth.NewSigner(
		tokenSecret,
		time.Duration(cfg.SessionTTLHours)*time.Hour,
	)
	if err != nil {
		return nil, fmt.Errorf("init auth signer: %w", err)
	}
	return signer, nil
}

// Package api 注册所有 HTTP 路由，组装各业务 handler。
//
// 鉴权链：NativeAuth 或 runtimeconfig.AuthMiddleware（认证 → Principal）→ authz.Guard（授权，
// fail-closed）→ 业务 handler。用户/角色管理走 users 表（identity 包）。
package api

import (
	"context"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/externalapi"
	healthservice "github.com/bejix/upstream-ops/backend/health"
	marginservice "github.com/bejix/upstream-ops/backend/margin"
	"github.com/bejix/upstream-ops/backend/nativeauth"
	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/storage"
	strategyservice "github.com/bejix/upstream-ops/backend/strategy"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type monitorService interface {
	RefreshBalance(ctx context.Context, c *storage.Channel) error
	RefreshRates(ctx context.Context, c *storage.Channel) error
	CheckSubscriptionUsageAlerts(ctx context.Context, c *storage.Channel) error
}

type channelService interface {
	Create(in channel.CreateInput) (*storage.Channel, error)
	Update(id uint, in channel.UpdateInput) (*storage.Channel, error)
	Delete(id uint) error
	ClearLoginInfo(id uint) (*storage.Channel, error)
	TestLogin(ctx context.Context, channelID uint) error
	RedeemCode(ctx context.Context, channelID uint, code string) (*connector.RedeemResult, error)
	GetRechargeInfo(ctx context.Context, channelID uint) (*connector.RechargeInfo, error)
	CreateRecharge(ctx context.Context, channelID uint, req connector.RechargeRequest) (*connector.RechargeLaunch, error)
	GetSubscriptionInfo(ctx context.Context, channelID uint) (*connector.SubscriptionInfo, error)
	CreateSubscription(ctx context.Context, channelID uint, req connector.SubscriptionRequest) (*connector.SubscriptionLaunch, error)
	GetSubscriptionUsage(ctx context.Context, channelID uint) (*connector.SubscriptionUsageInfo, error)
	ListAPIKeys(ctx context.Context, channelID uint, query connector.APIKeyQuery) (*connector.APIKeyPage, error)
	FindAPIKey(ctx context.Context, channelID uint, keyID int64) (*connector.APIKey, error)
	ListAPIKeyGroups(ctx context.Context, channelID uint) ([]connector.APIKeyGroup, error)
	CreateAPIKey(ctx context.Context, channelID uint, req connector.APIKeyCreateRequest) (*connector.APIKey, error)
	UpdateAPIKey(ctx context.Context, channelID uint, keyID int64, req connector.APIKeyUpdateRequest) (*connector.APIKey, error)
	DeleteAPIKey(ctx context.Context, channelID uint, keyID int64) error
	RevealAPIKey(ctx context.Context, channelID uint, keyID int64) (string, error)
	GetMarginUsage(ctx context.Context, channelID uint, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error)
	ProbeAPIKey(ctx context.Context, channelID uint, keyID int64, request connector.HealthProbeRequest) (*connector.HealthProbeResult, error)
}

type marginService interface {
	Summary(ctx context.Context, start, end time.Time) (*marginservice.Summary, error)
	Trend(start, end time.Time, interval string) ([]marginservice.TrendPoint, error)
	Breakdown(scope string, start, end time.Time, page, pageSize int, sortValue string) (*marginservice.Breakdown, error)
	Detail(scope, id string, start, end time.Time) ([]storage.MarginFact, error)
	Refresh(ctx context.Context) error
	Settle(ctx context.Context, start, end time.Time, backfill bool) error
	Jobs() ([]storage.MarginJobState, error)
}

type downstreamService interface {
	Get() (*storage.Downstream, error)
	Save(in downstream.SaveInput) (*storage.Downstream, error)
	Delete() error
	Test(ctx context.Context) (*downstream.ProbeResult, error)
	Summary(ctx context.Context, days int) (*downstream.Summary, error)
	ListChannels(ctx context.Context) ([]downstream.RemoteChannel, error)
	ListTemporaryGroupRatios() ([]storage.TemporaryGroupRatio, error)
	ApplyTemporaryGroupRatio(ctx context.Context, group string, input downstream.TemporaryGroupRatioInput) (*storage.TemporaryGroupRatio, error)
	CancelTemporaryGroupRatio(ctx context.Context, group string) (*storage.TemporaryGroupRatio, error)
	BindChannel(ctx context.Context, downstreamChannelID int64, downstreamChannelName string, upstream storage.Channel, key connector.APIKey, plaintext string) (*storage.DownstreamKeyBinding, error)
	SetBindingRatioOverride(downstreamChannelID int64, ratio *float64, mode string, currentRatio float64) (*storage.DownstreamKeyBinding, error)
	UnbindChannel(ctx context.Context, downstreamChannelID int64) error
}

type strategyService interface {
	Policy() (*storage.StrategyPolicy, error)
	UpdatePolicy(input strategyservice.PolicyUpdate) (*storage.StrategyPolicy, error)
	Overview() (*strategyservice.Overview, error)
	Evaluate(ctx context.Context, trigger string) (*strategyservice.PlanDetail, error)
	ListPlans(limit int) ([]strategyservice.RecommendationPlanSummary, error)
	Plan(id uint) (*strategyservice.PlanDetail, error)
	Approve(planID uint, actor string) (*strategyservice.PlanDetail, error)
	Reject(planID uint, reason string) error
	Execute(ctx context.Context, planID uint, actor string) (*strategyservice.ExecutionDetail, error)
	ExecuteAction(ctx context.Context, planID, actionID uint, actor string) (*strategyservice.ExecutionDetail, error)
	ConfirmAndExecuteAction(ctx context.Context, planID, actionID uint, actor, reason string) (*strategyservice.ExecutionDetail, error)
	ListExecutions(limit int) ([]storage.StrategyExecutionRun, error)
	Execution(id uint) (*strategyservice.ExecutionDetail, error)
}

type healthService interface {
	SyncTargets(ctx context.Context) error
	Collect(ctx context.Context) error
	Overview(start, end time.Time) (*healthservice.Overview, error)
	OverviewContext(ctx context.Context, start, end time.Time) (*healthservice.Overview, error)
	Targets(includeRetired bool) ([]storage.HealthTarget, error)
	Settings(includeRetired bool) (*healthservice.SettingsView, error)
	UpdateSettings(settings storage.HealthSettings, updates []storage.HealthTargetSettingsUpdate) error
	CreateProbePlan(plan storage.HealthProbePlan) (*storage.HealthProbePlan, error)
	UpdateProbePlan(plan storage.HealthProbePlan) (*storage.HealthProbePlan, error)
	UpdateProbePlanModel(id uint, model string) (*storage.HealthProbePlan, error)
	DeleteProbePlan(id uint) error
	PreviewSettings(settings storage.HealthSettings, updates []storage.HealthTargetSettingsUpdate) (*healthservice.ThresholdPreview, error)
	CollectNow(ctx context.Context) error
	CollectProbeUsage(ctx context.Context) error
	UpdateTargets(updates []storage.HealthTargetUpdate) error
	TargetTrend(targetID uint, start, end time.Time) ([]healthservice.TrendPoint, error)
	Observations(targetID uint, start, end time.Time, page, pageSize int) ([]storage.HealthObservation, int64, error)
	Transitions(targetID uint, limit int) ([]storage.HealthStateTransition, error)
}

// Deps 把所有 handler 需要的依赖打包传入。
type Deps struct {
	DB              *gorm.DB
	Cipher          *crypto.Cipher
	Runtime         *runtimeconfig.Manager
	NativeAuth      gin.HandlerFunc
	AgentVerifier   *nativeauth.Verifier
	Channels        *storage.Channels
	Sessions        *storage.AuthSessions
	Captchas        *storage.Captchas
	Notifies        *storage.Notifications
	Announcements   *storage.UpstreamAnnouncements
	Rates           *storage.Rates
	MonLogs         *storage.MonitorLogs
	ChannelSvc      channelService
	DownstreamSvc   downstreamService
	MarginSvc       marginService
	StrategySvc     strategyService
	HealthSvc       healthService
	Monitor         monitorService
	Dispatcher      *notify.Dispatcher
	Events          *eventbus.Bus
	ExternalClients *storage.ExternalAPIClients
	ExternalAuth    *externalapi.Authenticator
	Log             *slog.Logger

	// Frontend 可选：传入嵌入的前端 dist 文件系统。nil 表示不挂载（本地开发用 vite dev server）。
	Frontend fs.FS
}

// Register 把所有路由挂到给定 gin engine。
func Register(r *gin.Engine, d *Deps) { // 安全响应头（LOW）：此前全后端无任何安全头。
	// CSP 对 SPA 放行 inline style（样式库普遍内联）与 self 资源；
	// connect-src 允许同源 API 与 WebSocket（事件订阅）。
	r.Use(securityHeadersMiddleware())

	r.GET("/healthz", func(c *gin.Context) {
		sqlDB, err := d.DB.DB()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"status": "down"})
			return
		}
		if err := sqlDB.Ping(); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "db_down"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	api := r.Group("/api")
	if d.NativeAuth != nil {
		api.Use(d.NativeAuth)
	} else if d.Runtime != nil {
		api.Use(d.Runtime.AuthMiddleware())
	}
	// 授权守卫（fail-closed）：所有 /api 路由必须在 authz.Rules() 里声明；
	// 未声明的路由在测试 TestEveryAPIRouteDeclaresPermission 里强制对齐，
	// 运行时直接 403 route_not_declared，不会默默放行。
	api.Use(nativeRequestAudit(d), nativeScopeGuard(), authz.Guard(denyGuard))
	api.Use(nativeScopedReads(d))
	api.Use(eventContextMiddleware())
	{
		registerVersion(api, d)
		registerAuth(api, d)
		registerChannels(api, d)
		registerDownstream(api, d)
		registerMargins(api, d)
		registerStrategy(api, d)
		registerHealth(api, d)
		registerCaptchas(api, d)
		registerNotifications(api, d)
		registerAnnouncements(api, d)
		registerRates(api, d)
		registerMonitorLogs(api, d)
		registerDashboard(api, d)
		registerSettings(api, d)
		registerEvents(api, d)
		registerExternalClients(api, d)
		registerUsers(api, d)
		registerRoles(api, d)
		registerAudit(api, d)
	}

	if d.Frontend != nil {
		registerFrontend(r, d.Frontend)
	}
}

// denyGuard 是 authz.Guard 的拒绝回调：统一错误码 + 前端可读 payload。
//
//   - 401 authentication required：无 Principal（未登录/会话失效）
//   - 403 route_not_declared：路由未在 authz.Rules() 声明（fail-closed）
//   - 403 permission_denied：已登录但权限不足（附 required，前端可提示申请）
//   - 403 step_up_required：高危操作需重新输口令（前端弹密码框后重放）
func denyGuard(c *gin.Context, status int, code, message string, extra map[string]any) {
	payload := gin.H{"error": message}
	if code == "permission_denied" {
		payload["code"] = code
		payload["required"] = extra["required"]
	} else if code == "step_up_required" {
		payload["code"] = code
		payload["required"] = extra["required"]
	} else {
		payload["code"] = code
	}
	c.Header("Cache-Control", "no-store")
	c.AbortWithStatusJSON(status, payload)
}

// securityHeadersMiddleware 给所有响应加安全头。
// - X-Content-Type-Options: nosniff —— 阻止 MIME 嗅探
// - X-Frame-Options: DENY —— 防点击劫持
// - Referrer-Policy: no-referrer —— 避免内网地址经 Referer 外泄
// - Content-Security-Policy —— 限制脚本/连接/帧来源
// 注：`frame-ancestors 'none'` 与 X-Frame-Options 叠加，覆盖旧浏览器。
func securityHeadersMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.Writer.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy",
			"default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "+
				"img-src 'self' data:; connect-src 'self' ws: wss:; frame-ancestors 'none'; "+
				"base-uri 'self'; form-action 'self'")
		c.Next()
	}
}

// registerFrontend 把嵌入的前端 dist 挂在根路径，并处理 SPA fallback：
//
//   - GET /assets/*  → 直接返回文件
//   - GET /          → 返回 index.html
//   - GET /channels  → 返回 index.html（React Router 客户端路由）
//
// /api/*、/healthz 都已被前面的具体路由占了，不会走到这里。
// 安全起见仍然做一次前缀拦截，避免任何意外情况下"未鉴权读 index.html"压到 /api 上。
func registerFrontend(r *gin.Engine, dist fs.FS) {
	fileServer := http.FileServer(http.FS(dist))

	r.NoRoute(func(c *gin.Context) {
		path := c.Request.URL.Path

		// 永远不让 SPA fallback 覆盖 API / 健康检查路径。
		if strings.HasPrefix(path, "/api/") || path == "/healthz" {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}

		// 文件存在就直接 serve，否则回落到 index.html。
		clean := strings.TrimPrefix(path, "/")
		if clean == "" {
			clean = "index.html"
		}
		if _, err := fs.Stat(dist, clean); err != nil {
			c.Request.URL.Path = "/"
		}
		fileServer.ServeHTTP(c.Writer, c.Request)
	})
}

// fail 统一错误响应。
func fail(c *gin.Context, status int, err error) {
	c.JSON(status, gin.H{"error": err.Error()})
}

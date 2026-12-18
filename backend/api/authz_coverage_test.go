package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/externalapi"
	marginservice "github.com/bejix/upstream-ops/backend/margin"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/storage"
	strategyservice "github.com/bejix/upstream-ops/backend/strategy"
)

// newCoverageRouter 构造与生产 Register 相同形态的完整路由树。
// registerEvents / registerExternalClients / registerStrategy / registerMargins
// 在依赖为 nil 时提前返回，因此这里必须装配非空依赖，否则路由表残缺、
// 覆盖率测试出现假阴/假阳。
func newCoverageRouter(t *testing.T) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	db, err := gorm.Open(sqlite.Open("file::memory:?cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	events := eventbus.New(storage.NewEvents(db), log)
	externalClients := storage.NewExternalAPIClients(db)
	externalCatalog := externalapi.DefaultCatalog()
	externalAuth := externalapi.NewAuthenticator(externalClients, externalCatalog)
	marginSvc := marginservice.NewService(
		storage.NewMargins(db), storage.NewDownstreams(db), nil,
		storage.NewChannels(db), storage.NewRates(db), nil, log,
	)
	strategySvc, err := strategyservice.NewService(
		storage.NewStrategies(db), storage.NewMargins(db), storage.NewDownstreams(db),
		storage.NewRates(db), storage.NewChannels(db), storage.NewHealth(db), nil, log,
	)
	if err != nil {
		t.Fatalf("strategy service: %v", err)
	}

	runtime := runtimeconfig.New("", "", nil, nil, nil, nil, nil, nil, config.ProxyConfig{}, config.UpstreamConfig{}, nil)
	_ = runtime
	Register(r, &Deps{
		DB:              db,
		Events:          events,
		ExternalClients: externalClients,
		ExternalAuth:    externalAuth,
		MarginSvc:       marginSvc,
		StrategySvc:     strategySvc,
	})
	return r
}

// TestEveryAPIRouteDeclaresPermission 是权限体系的防缺口关键测试：
// 遍历 gin 注册的全部 /api 路由，逐条比对 authz.Rules() 声明表。
// 出现未声明的路由 → 新代码忘了授权声明 → fail-closed 会把用户挡在门外，
// 必须先补声明再合并。
func TestEveryAPIRouteDeclaresPermission(t *testing.T) {
	r := newCoverageRouter(t)
	rules := authz.Rules()
	declared := make(map[string]struct{}, len(rules))
	for _, rule := range rules {
		declared[rule.Method+" "+rule.Pattern] = struct{}{}
	}

	var missing []string
	for _, route := range r.Routes() {
		if !strings.HasPrefix(route.Path, "/api") {
			continue // /healthz 与前端静态资源不走授权链
		}
		key := route.Method + " " + route.Path
		if _, ok := declared[key]; !ok {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		t.Fatalf("以下 %d 条 /api 路由未在 authz.Rules() 声明（fail-closed 将拒绝访问，请补声明）：\n  %s",
			len(missing), strings.Join(missing, "\n  "))
	}
}

// TestNoStaleAuthzRule 反向对齐：声明表里不允许有已经不存在的路由（幽灵规则）。
// 幽灵规则让人误以为有保护，实际路由早已删除。
func TestNoStaleAuthzRule(t *testing.T) {
	r := newCoverageRouter(t)
	existing := make(map[string]struct{}, len(r.Routes()))
	for _, route := range r.Routes() {
		if strings.HasPrefix(route.Path, "/api") {
			existing[route.Method+" "+route.Path] = struct{}{}
		}
	}
	rules := authz.Rules()
	var stale []string
	for _, rule := range rules {
		key := rule.Method + " " + rule.Pattern
		if _, ok := existing[key]; !ok {
			stale = append(stale, key)
		}
	}
	if len(stale) > 0 {
		t.Fatalf("以下 %d 条 authz 规则对应的路由已不存在（幽灵规则，请清理）：\n  %s",
			len(stale), strings.Join(stale, "\n  "))
	}
}

// TestGuardBlocksUndeclaredRouteWithoutPrincipal 验证 fail-closed 语义：
// 未登录（无 Principal）访问声明路由 → 401；本测试用真实中间件链验证。
func TestGuardRejectsUnauthenticated(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	apiGroup := r.Group("/api")
	// 不挂 AuthMiddleware（模拟"装配遗漏"），Guard 必须仍拦住。
	apiGroup.Use(authz.Guard(denyGuard))
	apiGroup.GET("/channels", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"data": []any{}})
	})

	req := httptest.NewRequest(http.MethodGet, "/api/channels", nil)
	resp := httptest.NewRecorder()
	r.ServeHTTP(resp, req)
	if resp.Code != http.StatusUnauthorized {
		t.Fatalf("未认证请求 status = %d, want 401, body = %s", resp.Code, resp.Body.String())
	}
}

// TestGuardBlocksPermissionlessPrincipal 已登录但无权限 → 403 permission_denied。
func TestGuardBlocksPermissionlessPrincipal(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	apiGroup := r.Group("/api")
	apiGroup.Use(func(c *gin.Context) {
		authz.WithPrincipal(c, &authz.Principal{
			UserID:      7,
			Username:    "limited",
			Permissions: []string{"dashboard:read"},
		})
		c.Next()
	})
	apiGroup.Use(authz.Guard(denyGuard))
	apiGroup.GET("/channels", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"data": []any{}})
	})

	req := httptest.NewRequest(http.MethodGet, "/api/channels", nil)
	resp := httptest.NewRecorder()
	r.ServeHTTP(resp, req)
	if resp.Code != http.StatusForbidden {
		t.Fatalf("无权限请求 status = %d, want 403, body = %s", resp.Code, resp.Body.String())
	}
	if !strings.Contains(resp.Body.String(), "permission_denied") {
		t.Fatalf("错误码应为 permission_denied: %s", resp.Body.String())
	}
}

// TestGuardPassesWithPermission 有权限的 Principal 放行。
func TestGuardPassesWithPermission(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	apiGroup := r.Group("/api")
	apiGroup.Use(func(c *gin.Context) {
		authz.WithPrincipal(c, &authz.Principal{
			UserID:      7,
			Username:    "operator",
			Permissions: []string{"channels:read"},
		})
		c.Next()
	})
	apiGroup.Use(authz.Guard(denyGuard))
	apiGroup.GET("/channels", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"data": []any{}})
	})

	req := httptest.NewRequest(http.MethodGet, "/api/channels", nil)
	resp := httptest.NewRecorder()
	r.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK {
		t.Fatalf("有权限请求 status = %d, want 200, body = %s", resp.Code, resp.Body.String())
	}
}

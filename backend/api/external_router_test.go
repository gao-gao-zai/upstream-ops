package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/externalapi"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestExternalRouterHasIndependentAuthScopeAndRedaction(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "router.db")})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	channels := storage.NewChannels(db)
	if err := channels.Create(&storage.Channel{
		Name: "private", Type: storage.ChannelTypeNewAPI, SiteURL: "https://upstream.invalid",
		CredentialMode: storage.CredentialModePassword, LoginExtraParams: `{"secret":"do-not-return"}`,
	}); err != nil {
		t.Fatalf("create channel: %v", err)
	}
	clients := storage.NewExternalAPIClients(db)
	auth := externalapi.NewAuthenticator(clients, externalapi.DefaultCatalog())
	credential, err := auth.Create(externalapi.ClientInput{
		Name: "reader", Enabled: true, Scopes: []string{externalapi.ScopeChannelsRead},
	})
	if err != nil {
		t.Fatalf("create credential: %v", err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	router := gin.New()
	RegisterExternal(router, &Deps{
		DB: db, Channels: channels, ExternalAuth: auth,
		Events: eventbus.New(storage.NewEvents(db), log), Log: log,
	})

	request := httptest.NewRequest(http.MethodGet, "/v1/channels", nil)
	request.Header.Set("Authorization", "Bearer "+credential.APIKey)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("list status=%d body=%s", response.Code, response.Body.String())
	}
	if strings.Contains(response.Body.String(), "login_extra_params") || strings.Contains(response.Body.String(), "do-not-return") {
		t.Fatalf("sensitive channel data leaked: %s", response.Body.String())
	}
	if response.Header().Get("X-Request-ID") == "" || response.Header().Get("X-Trace-ID") == "" {
		t.Fatal("external request/trace IDs were not returned")
	}

	request = httptest.NewRequest(http.MethodPost, "/v1/channels", strings.NewReader(`{"name":"x"}`))
	request.Header.Set("Authorization", "Bearer "+credential.APIKey)
	response = httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), "scope_required") {
		t.Fatalf("write scope status=%d body=%s", response.Code, response.Body.String())
	}

	request = httptest.NewRequest(http.MethodGet, "/v1/auth/me", nil)
	request.Header.Set("Authorization", "Bearer "+credential.APIKey)
	response = httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusNotFound {
		t.Fatalf("webui route unexpectedly exposed: status=%d body=%s", response.Code, response.Body.String())
	}
	writer, err := auth.Create(externalapi.ClientInput{
		Name: "writer", Enabled: true, Scopes: []string{externalapi.ScopeChannelsManage},
	})
	if err != nil {
		t.Fatalf("create writer credential: %v", err)
	}
	request = httptest.NewRequest(http.MethodPost, "/v1/channels", strings.NewReader(`{"name":"x"}`))
	request.Header.Set("Authorization", "Bearer "+writer.APIKey)
	response = httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "idempotency_key_required") {
		t.Fatalf("missing idempotency status=%d body=%s", response.Code, response.Body.String())
	}
	request = httptest.NewRequest(http.MethodPost, "/v1/channels", strings.NewReader(`{"name":"x"}`))
	request.Header.Set("Authorization", "Bearer "+writer.APIKey)
	request.Header.Set("Idempotency-Key", "router-replay-1")
	first := httptest.NewRecorder()
	router.ServeHTTP(first, request)
	request = httptest.NewRequest(http.MethodPost, "/v1/channels", strings.NewReader(`{"name":"x"}`))
	request.Header.Set("Authorization", "Bearer "+writer.APIKey)
	request.Header.Set("Idempotency-Key", "router-replay-1")
	second := httptest.NewRecorder()
	router.ServeHTTP(second, request)
	if first.Code != http.StatusBadRequest || second.Code != first.Code || second.Body.String() != first.Body.String() || second.Header().Get("X-Idempotent-Replay") != "true" {
		t.Fatalf("idempotency replay mismatch: first=%d/%s second=%d/%s replay=%q", first.Code, first.Body.String(), second.Code, second.Body.String(), second.Header().Get("X-Idempotent-Replay"))
	}

	request = httptest.NewRequest(http.MethodPost, "/v1/channels?mode=first", strings.NewReader(`{"name":"x"}`))
	request.Header.Set("Authorization", "Bearer "+writer.APIKey)
	request.Header.Set("Idempotency-Key", "router-query-1")
	response = httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("query idempotency first status=%d body=%s", response.Code, response.Body.String())
	}
	request = httptest.NewRequest(http.MethodPost, "/v1/channels?mode=second", strings.NewReader(`{"name":"x"}`))
	request.Header.Set("Authorization", "Bearer "+writer.APIKey)
	request.Header.Set("Idempotency-Key", "router-query-1")
	response = httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "idempotency_key_reused") {
		t.Fatalf("query idempotency reuse status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestExternalResponseReplaysServerErrors(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "server-error.db")})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := &externalapi.AuthorizedClient{Client: &storage.ExternalAPIClient{ID: 1}}
	calls := 0
	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set(externalAuthorizedClientKey, client)
		c.Next()
	}, externalResponseMiddleware(&Deps{DB: db, Log: log}))
	router.POST("/test", func(c *gin.Context) {
		calls++
		c.JSON(http.StatusInternalServerError, gin.H{"error": "remote operation outcome is unknown"})
	})

	request := httptest.NewRequest(http.MethodPost, "/test", strings.NewReader(`{}`))
	request.Header.Set("Idempotency-Key", "server-error-1")
	first := httptest.NewRecorder()
	router.ServeHTTP(first, request)
	request = httptest.NewRequest(http.MethodPost, "/test", strings.NewReader(`{}`))
	request.Header.Set("Idempotency-Key", "server-error-1")
	second := httptest.NewRecorder()
	router.ServeHTTP(second, request)
	if first.Code != http.StatusInternalServerError || second.Code != first.Code || second.Body.String() != first.Body.String() || second.Header().Get("X-Idempotent-Replay") != "true" {
		t.Fatalf("server error replay mismatch: first=%d/%s second=%d/%s replay=%q", first.Code, first.Body.String(), second.Code, second.Body.String(), second.Header().Get("X-Idempotent-Replay"))
	}
	if calls != 1 {
		t.Fatalf("server error handler calls=%d, want 1", calls)
	}
}

func TestExternalRouteGuardRejectsHealthSyncSideEffects(t *testing.T) {
	gin.SetMode(gin.TestMode)
	called := false
	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set(externalAuthorizedClientKey, &externalapi.AuthorizedClient{
			Client:      &storage.ExternalAPIClient{ID: 1},
			Permissions: externalapi.ClientPermissions{Scopes: []string{externalapi.ScopeHealthRead}},
		})
		c.Next()
	}, externalRouteGuard(nil))
	router.GET("/v1/health/settings", func(c *gin.Context) {
		called = true
		c.JSON(http.StatusOK, gin.H{"data": true})
	})

	request := httptest.NewRequest(http.MethodGet, "/v1/health/settings?sync=true", nil)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "sync_not_supported") || called {
		t.Fatalf("health sync guard status=%d body=%s handler_called=%v", response.Code, response.Body.String(), called)
	}
}

func TestExternalResponseRedactsSensitiveValues(t *testing.T) {
	gin.SetMode(gin.TestMode)
	value := sanitizeExternalValue(map[string]any{
		"key": "secret", "api_key": "secret", "has_access_token": true,
		"nested": map[string]any{"password": "secret", "name": "safe"},
	}, false)
	result, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("sanitized value type=%T", value)
	}
	if _, exists := result["key"]; exists {
		t.Fatal("key was not redacted")
	}
	if _, exists := result["api_key"]; exists {
		t.Fatal("api_key was not redacted")
	}
	if result["has_access_token"] != true {
		t.Fatal("safe capability marker was redacted")
	}
	nested, _ := result["nested"].(map[string]any)
	if _, exists := nested["password"]; exists {
		t.Fatal("nested password was not redacted")
	}
}

func TestExternalResponsePreservesHealthGroupIdentity(t *testing.T) {
	value := sanitizeExternalValueForPath(map[string]any{
		"data": map[string]any{
			"groups": []any{map[string]any{
				"key": "downstream:Plus", "name": "Plus", "state": "healthy",
				"metrics":                   map[string]any{"request_count": 1},
				"poll_interval_min_seconds": 30, "poll_interval_max_seconds": 60,
				"api_key": "must-not-leak",
			}},
		},
	}, false, "/v1/health/overview")
	data := value.(map[string]any)["data"].(map[string]any)
	group := data["groups"].([]any)[0].(map[string]any)
	if group["key"] != "downstream:Plus" {
		t.Fatalf("health group key = %#v", group["key"])
	}
	if group["poll_interval_min_seconds"] != 30 || group["poll_interval_max_seconds"] != 60 {
		t.Fatalf("health group polling fields = %#v", group)
	}
	if _, exists := group["api_key"]; exists {
		t.Fatal("health group leaked api_key")
	}
}

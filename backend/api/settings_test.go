package api

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/externalapi"
	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/scheduler"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetSettingsStableReviewUsesDraftAndRejectsConcurrentWriter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, config.Save(path, &config.Config{Auth: config.AuthConfig{Enabled: false}}))
	mgr := runtimeconfig.New(path, "", nil, nil, nil, &auth.Signer{}, nil, nil, config.ProxyConfig{}, config.UpstreamConfig{}, nil)
	router := gin.New()
	registerSettings(router.Group("/api"), &Deps{Runtime: mgr})
	read := func(suffix string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/settings/config"+suffix, nil))
		return rec
	}
	const stable = "?stable=true"
	_, err := mgr.UpdateFile(t.Context(), func(cfg *config.Config) {
		cfg.App.Title = "next draft"
		busy := read(stable)
		require.Equal(t, http.StatusConflict, busy.Code)
		require.Contains(t, busy.Body.String(), "settings_busy")
		require.Equal(t, http.StatusOK, read("").Code)
	}, false)
	require.NoError(t, err)
	for _, suffix := range []string{"", stable} {
		rec := read(suffix)
		require.Equal(t, http.StatusOK, rec.Code)
		var payload struct {
			Data struct {
				Config settingsConfigView
			}
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &payload))
		require.Equal(t, "next draft", payload.Data.Config.App.Title)
		require.Equal(t, suffix == "", payload.Data.Config.Auth.Enabled)
	}
}

func TestGetSettingsDoesNotExposeAuthenticationSecrets(t *testing.T) {
	gin.SetMode(gin.TestMode)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := config.Save(path, &config.Config{Auth: config.AuthConfig{
		Enabled: true, Username: "admin", Password: "private-password", TokenSecret: "private-token-secret",
	}}); err != nil {
		t.Fatalf("save config: %v", err)
	}
	router := gin.New()
	registerSettings(router.Group("/api"), &Deps{
		Runtime: runtimeconfig.New(path, "", nil, nil, nil, nil, nil, nil, config.ProxyConfig{}, config.UpstreamConfig{}, nil),
	})
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/settings/config", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if strings.Contains(response.Body.String(), "private-password") || strings.Contains(response.Body.String(), "private-token-secret") {
		t.Fatalf("settings response exposed an authentication secret: %s", response.Body.String())
	}
	var payload struct {
		Data struct {
			Config struct {
				Auth settingsAuthView `json:"auth"`
			} `json:"config"`
		} `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !payload.Data.Config.Auth.PasswordConfigured || !payload.Data.Config.Auth.TokenSecretConfigured {
		t.Fatalf("configuration indicators = %#v", payload.Data.Config.Auth)
	}
}

func TestSaveSettingsKeepsAppVersion(t *testing.T) {
	gin.SetMode(gin.TestMode)

	path := filepath.Join(t.TempDir(), "config.yaml")
	cfg := &config.Config{
		App: config.AppConfig{
			Title:              "Old",
			NotificationPrefix: "[Old] ",
		},
	}
	if err := config.Save(path, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}

	r := gin.New()
	api := r.Group("/api")
	registerSettings(api, &Deps{
		Runtime: runtimeconfig.New(path, "", nil, nil, nil, nil, nil, nil, config.ProxyConfig{}, config.UpstreamConfig{}, nil),
	})

	body := `{
		"app":{"title":"New","notificationPrefix":"[New] "},
		"display":{"rateChangesScope":"with_key","channelRateScope":"bound"},
		"auth":{"enabled":false,"username":"admin","password":"","tokenSecret":"","sessionTTLHours":168},
		"scheduler":{"balanceCron":"37 */15 * * * *","rateCron":"13 */30 * * * *","concurrency":4,"retention":{"cron":"0 17 3 * * *","monitorLogsDays":30,"balanceSnapshotsDays":90,"notificationLogsDays":90,"announcementsDays":90}},
		"notifications":{"batchRateChanges":true,"minChangePct":0,"balanceLowCooldownMinutes":60,"subscriptionDailyRemainingThresholdPct":0,"subscriptionWeeklyRemainingThresholdPct":0,"subscriptionMonthlyRemainingThresholdPct":0,"subscriptionExpiryThresholdHours":0,"subscriptionAlertCooldownMinutes":1440,"sendMaxAttempts":3},
		"proxy":{"enabled":true,"versionCheckEnabled":true,"protocol":"socks5","host":"127.0.0.1","port":1080,"username":"u","password":"p"},
		"upstream":{"timeoutSeconds":45,"userAgent":"custom-agent"}
	}`
	req := httptest.NewRequest(http.MethodPut, "/api/settings/config", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	got, err := config.LoadFile(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if got.App.Title != "New" {
		t.Fatalf("title = %q", got.App.Title)
	}
	if got.App.NotificationPrefix != "[New] " {
		t.Fatalf("notification prefix = %q", got.App.NotificationPrefix)
	}
	if got.Display.RateChangesScope != "with_key" || got.Display.ChannelRateScope != "bound" {
		t.Fatalf("display = %#v", got.Display)
	}
	if !got.Proxy.Enabled || !got.Proxy.VersionCheckEnabled || got.Proxy.Protocol != "socks5" || got.Proxy.Host != "127.0.0.1" || got.Proxy.Port != 1080 || got.Proxy.Username != "u" || got.Proxy.Password != "p" {
		t.Fatalf("proxy = %#v", got.Proxy)
	}
	if got.Upstream.TimeoutSeconds != 45 || got.Upstream.UserAgent != "custom-agent" {
		t.Fatalf("upstream = %#v", got.Upstream)
	}
}

func TestSettingsAndNotificationsDelegationCoordination(t *testing.T) {
	gin.SetMode(gin.TestMode)
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, config.Save(path, &config.Config{}))

	dispatcher := notify.NewDispatcher(nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), notify.Policy{
		DelegatedEvents: []storage.NotificationEvent{storage.EventBalanceLow},
	})
	bridgeEnabled := false
	ackTime := time.Unix(1796528400, 0)
	dispatcher.SetNativeBridgeStatusProvider(func() notify.NativeBridgeStatus {
		if !bridgeEnabled {
			return notify.NativeBridgeStatus{}
		}
		return notify.NativeBridgeStatus{
			Enabled:   true,
			Healthy:   true,
			LastAckAt: ackTime,
		}
	})

	deps := &Deps{
		Runtime:    runtimeconfig.New(path, "", nil, dispatcher, nil, nil, nil, nil, config.ProxyConfig{}, config.UpstreamConfig{}, nil),
		Dispatcher: dispatcher,
	}
	r := gin.New()
	apiGroup := r.Group("/api")
	registerSettings(apiGroup, deps)
	registerNotifications(apiGroup, deps)

	// Reject non-delegatable event with 400.
	badBody := `{
		"app":{"title":"Ops","notificationPrefix":"[Ops] "},
		"auth":{"enabled":false,"username":"admin","password":"","tokenSecret":"","sessionTTLHours":168},
		"scheduler":{"balanceCron":"37 */15 * * * *","rateCron":"13 */30 * * * *","concurrency":4,"retention":{"cron":"0 17 3 * * *"}},
		"notifications":{"batchRateChanges":true,"balanceLowCooldownMinutes":60,"sendMaxAttempts":3,"delegatedEvents":["balance_low","rate_changed"]}
	}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/api/settings/config", strings.NewReader(badBody))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)

	// Accept valid delegatable events, deduplicate and canonicalize.
	goodBody := `{
		"app":{"title":"Ops","notificationPrefix":"[Ops] "},
		"auth":{"enabled":false,"username":"admin","password":"","tokenSecret":"","sessionTTLHours":168},
		"scheduler":{"balanceCron":"37 */15 * * * *","rateCron":"13 */30 * * * *","concurrency":4,"retention":{"cron":"0 17 3 * * *"}},
		"notifications":{"batchRateChanges":true,"balanceLowCooldownMinutes":60,"sendMaxAttempts":3,"delegatedEvents":["monitor_failed","balance_low","balance_low"]}
	}`
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPut, "/api/settings/config", strings.NewReader(goodBody))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)

	saved, err := config.LoadFile(path)
	require.NoError(t, err)
	assert.Equal(t, []string{"balance_low", "monitor_failed"}, saved.Notifications.DelegatedEvents)

	// Bridge disabled: effective_delegated_events is empty on both endpoints.
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/notifications/coordination", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	var coordResp struct {
		Data notifyCoordinationView `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &coordResp))
	assert.False(t, coordResp.Data.BridgeEnabled)
	assert.Equal(t, []string{"balance_low", "login_failed", "monitor_failed"}, coordResp.Data.DelegatableEvents)
	assert.Equal(t, []string{"balance_low"}, coordResp.Data.ConfiguredDelegatedEvents)
	assert.Empty(t, coordResp.Data.EffectiveDelegatedEvents)

	// Enable bridge and check GET /api/settings/config carries live coordination.
	bridgeEnabled = true
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/settings/config", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	var cfgResp struct {
		Data struct {
			NotifyCoordination notifyCoordinationView `json:"notify_coordination"`
			Config             struct {
				Notifications config.NotificationsConfig `json:"notifications"`
			} `json:"config"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &cfgResp))
	assert.True(t, cfgResp.Data.NotifyCoordination.BridgeEnabled)
	assert.True(t, cfgResp.Data.NotifyCoordination.BridgeHealthy)
	require.NotNil(t, cfgResp.Data.NotifyCoordination.LastAckAt)
	assert.Equal(t, ackTime.Unix(), *cfgResp.Data.NotifyCoordination.LastAckAt)
	assert.Equal(t, []string{"balance_low"}, cfgResp.Data.NotifyCoordination.EffectiveDelegatedEvents)
	assert.Equal(t, []string{"balance_low", "monitor_failed"}, cfgResp.Data.Config.Notifications.DelegatedEvents)
}

func TestExternalSettingsBusyReplayAndRetry(t *testing.T) {
	gin.SetMode(gin.TestMode)
	t.Setenv("AUTH_ENABLED", "false")
	db := openTestDB(t)
	auth := externalapi.NewAuthenticator(storage.NewExternalAPIClients(db), externalapi.DefaultCatalog())
	credential, err := auth.Create(externalapi.ClientInput{Name: "settings", Enabled: true, Scopes: []string{externalapi.ScopeSettingsManage, externalapi.ScopeSettingsRead}})
	require.NoError(t, err)
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPut, "/v1/settings/config", `{"app":{"title":"updated"}}`},
		{http.MethodPost, "/v1/settings/apply", `{}`},
	} {
		t.Run(tc.method, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, config.Save(path, &config.Config{App: config.AppConfig{Title: "original"}}))
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			entered, release := make(chan struct{}), make(chan struct{})
			starts := 0
			mgr := runtimeconfig.New(path, "", log, nil, nil, nil, nil, nil, config.ProxyConfig{}, config.UpstreamConfig{}, func(sc config.SchedulerConfig, pc config.ProxyConfig) *scheduler.Scheduler {
				if sc.RateCron == "invalid" {
					close(entered)
					<-release
				} else {
					starts++
				}
				return scheduler.New(sc, nil, nil, nil, nil, nil, nil, nil, pc, nil, nil, nil, log)
			})
			defer mgr.StopScheduler()
			router := gin.New()
			RegisterExternal(router, &Deps{DB: db, ExternalAuth: auth, Runtime: mgr, Log: log})
			request := func(method, path, body, key string) *httptest.ResponseRecorder {
				req := httptest.NewRequest(method, path, strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer "+credential.APIKey)
				req.Header.Set("Idempotency-Key", tc.method+"-"+key)
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				return rec
			}
			send := func(key string) *httptest.ResponseRecorder { return request(tc.method, tc.path, tc.body, key) }
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				done <- request(http.MethodPut, "/v1/settings/config", `{"app":{"title":"candidate"},"scheduler":{"rateCron":"invalid"}}`, "blocker")
			}()
			select {
			case <-entered:
			case rec := <-done:
				t.Fatalf("settings request returned early: %d", rec.Code)
			}
			busy := send("busy")
			close(release)
			invalid := <-done
			require.Equal(t, http.StatusInternalServerError, invalid.Code)
			require.Contains(t, invalid.Body.String(), "settings_apply_failed")
			require.Equal(t, http.StatusConflict, busy.Code)
			require.Equal(t, "5", busy.Header().Get("Retry-After"))
			var response struct {
				Error struct {
					Code    string
					Details map[string]bool
				}
			}
			require.NoError(t, json.Unmarshal(busy.Body.Bytes(), &response))
			require.Equal(t, "settings_busy", response.Error.Code)
			require.True(t, response.Error.Details["reread_required"])
			require.NotContains(t, response.Error.Details, "retry_with_new_idempotency_key")
			cfg, err := config.LoadFile(path)
			require.NoError(t, err)
			require.Equal(t, "original", cfg.App.Title)
			replay := send("busy")
			require.Equal(t, http.StatusConflict, replay.Code)
			require.Equal(t, "true", replay.Header().Get("X-Idempotent-Replay"))
			require.Equal(t, busy.Body.String(), replay.Body.String())
			conflict := request(tc.method, tc.path, `{"app":{"title":"other"}}`, "busy")
			require.Equal(t, http.StatusConflict, conflict.Code)
			require.Contains(t, conflict.Body.String(), "idempotency_key_reused")
			require.NotContains(t, conflict.Body.String(), "retry_with_new_idempotency_key")
			require.Zero(t, starts)
			success := send("fresh")
			require.Equal(t, http.StatusOK, success.Code, success.Body.String())
			replay = send("fresh")
			require.Equal(t, http.StatusOK, replay.Code)
			require.Equal(t, "true", replay.Header().Get("X-Idempotent-Replay"))
			require.Equal(t, success.Body.String(), replay.Body.String())
			require.Equal(t, 1, starts)

			// A concurrent draft can also succeed. Replaying the conflict must
			// never apply or overwrite that draft, even after its writer exits.
			writing, finish := make(chan struct{}), make(chan struct{})
			written := make(chan error, 1)
			go func() {
				_, err := mgr.UpdateFile(t.Context(), func(cfg *config.Config) {
					cfg.App.Title = "concurrent draft"
					close(writing)
					<-finish
				}, false)
				written <- err
			}()
			select {
			case <-writing:
			case err := <-written:
				t.Fatalf("draft writer returned early: %v", err)
			}
			review := request(http.MethodGet, "/v1/settings/config?stable=true", "", "read")
			pending := send("during-save")
			close(finish)
			require.NoError(t, <-written)
			require.Equal(t, http.StatusConflict, review.Code)
			require.Contains(t, review.Body.String(), "settings_busy")
			fresh := request(http.MethodGet, "/v1/settings/config?stable=true", "", "read")
			require.Equal(t, http.StatusOK, fresh.Code)
			require.Contains(t, fresh.Body.String(), "concurrent draft")
			require.Equal(t, http.StatusConflict, pending.Code)
			require.Contains(t, pending.Body.String(), "reread_required")
			require.NotContains(t, pending.Body.String(), "retry_with_new_idempotency_key")
			replay = send("during-save")
			require.Equal(t, "true", replay.Header().Get("X-Idempotent-Replay"))
			require.Equal(t, pending.Body.String(), replay.Body.String())
			cfg, err = config.LoadFile(path)
			require.NoError(t, err)
			require.Equal(t, "concurrent draft", cfg.App.Title)
			require.Equal(t, 1, starts)
		})
	}
}

func TestSettingsChangedRequiresMergeAndReplaysConflict(t *testing.T) {
	gin.SetMode(gin.TestMode)
	t.Setenv("AUTH_ENABLED", "false")
	db := openTestDB(t)
	auth := externalapi.NewAuthenticator(storage.NewExternalAPIClients(db), externalapi.DefaultCatalog())
	credential, err := auth.Create(externalapi.ClientInput{Name: "settings", Enabled: true, Scopes: []string{externalapi.ScopeSettingsManage}})
	require.NoError(t, err)
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPut, "/v1/settings/config", `{"app":{"title":"stale"}}`},
		{http.MethodPost, "/v1/settings/apply", `{}`},
		{http.MethodPost, "/api/settings/apply", `{}`},
	} {
		t.Run(tc.path, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, config.Save(path, &config.Config{}))
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			attempts := 0
			mgr := runtimeconfig.New(path, "", log, nil, nil, nil, nil, nil, config.ProxyConfig{}, config.UpstreamConfig{}, func(sc config.SchedulerConfig, pc config.ProxyConfig) *scheduler.Scheduler {
				attempts++
				require.NoError(t, config.Save(path, &config.Config{App: config.AppConfig{Title: "other writer"}}))
				return scheduler.New(sc, nil, nil, nil, nil, nil, nil, nil, pc, nil, nil, nil, log)
			})
			defer mgr.StopScheduler()
			router := gin.New()
			deps := &Deps{DB: db, ExternalAuth: auth, Runtime: mgr, Log: log}
			RegisterExternal(router, deps)
			registerSettings(router.Group("/api"), deps)
			send := func() *httptest.ResponseRecorder {
				req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer "+credential.APIKey)
				req.Header.Set("Idempotency-Key", tc.method+"-changed")
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				return rec
			}
			rec := send()
			require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
			require.Empty(t, rec.Header().Get("Retry-After"))
			require.Contains(t, rec.Body.String(), `"code":"settings_changed"`)
			require.Contains(t, rec.Body.String(), "重新读取并合并")
			require.NotContains(t, rec.Body.String(), "retry_with_new_idempotency_key")
			if strings.HasPrefix(tc.path, "/v1/") {
				replay := send()
				require.Equal(t, http.StatusConflict, replay.Code)
				require.Equal(t, "true", replay.Header().Get("X-Idempotent-Replay"))
				require.Equal(t, rec.Body.String(), replay.Body.String())
				require.Empty(t, replay.Header().Get("Retry-After"))
			}
			require.Equal(t, 1, attempts)
			cfg, err := config.LoadFile(path)
			require.NoError(t, err)
			require.Equal(t, "other writer", cfg.App.Title)
		})
	}
}

func TestExternalSettingsSavedButNotAppliedDisallowsRetry(t *testing.T) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPut, "/v1/settings/config", nil)
	respondExternalSettings(c, nil, runtimeconfig.ErrSavedNotApplied)
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Empty(t, rec.Header().Get("Retry-After"))
	require.Contains(t, rec.Body.String(), "settings_saved_not_applied")
	require.NotContains(t, rec.Body.String(), "retry_with_new_idempotency_key")
}

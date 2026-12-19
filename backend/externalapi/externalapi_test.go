package externalapi

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/storage"
	"golang.org/x/net/websocket"
)

type externalTestEnv struct {
	bus     *eventbus.Bus
	repo    *storage.ExternalAPIClients
	auth    *Authenticator
	catalog *Catalog
}

func newExternalTestEnv(t *testing.T) externalTestEnv {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "external-api.db"),
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	catalog := DefaultCatalog()
	repo := storage.NewExternalAPIClients(db)
	return externalTestEnv{
		bus:     eventbus.New(storage.NewEvents(db), log),
		repo:    repo,
		auth:    NewAuthenticator(repo, catalog),
		catalog: catalog,
	}
}

func TestAuthenticatorCreateRotateDisableAndExpire(t *testing.T) {
	env := newExternalTestEnv(t)
	credential, err := env.auth.Create(ClientInput{
		Name:           "worker",
		Enabled:        true,
		EventTypes:     []string{"monitor.balance.*"},
		MaxConnections: 2,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !strings.HasPrefix(credential.APIKey, "uoe_") {
		t.Fatalf("api key = %q", credential.APIKey)
	}
	if credential.Client.SecretHash == "" || strings.Contains(credential.APIKey, credential.Client.SecretHash) {
		t.Fatal("secret hash was not stored safely")
	}
	permissions, err := PermissionsFromRecord(&credential.Client)
	if err != nil {
		t.Fatalf("PermissionsFromRecord: %v", err)
	}
	for _, scope := range DefaultScopes() {
		if !contains(permissions.Scopes, scope) {
			t.Fatalf("default scopes %v do not include %q", permissions.Scopes, scope)
		}
	}
	if contains(permissions.Scopes, ScopeChannelsManage) || contains(permissions.Scopes, ScopeStrategyExecute) {
		t.Fatalf("default scopes unexpectedly include write permission: %v", permissions.Scopes)
	}
	if _, err := env.auth.Authenticate("Bearer " + credential.APIKey); err != nil {
		t.Fatalf("Authenticate: %v", err)
	}

	newKey, err := env.auth.Rotate(&credential.Client)
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if _, err := env.auth.Authenticate("Bearer " + credential.APIKey); err == nil {
		t.Fatal("old API key remained valid after rotation")
	}
	if _, err := env.auth.Authenticate("bearer " + newKey); err != nil {
		t.Fatalf("new API key: %v", err)
	}

	credential.Client.Enabled = false
	if err := env.repo.Save(&credential.Client); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if _, err := env.auth.Authenticate("Bearer " + newKey); err == nil {
		t.Fatal("disabled client authenticated")
	}

	expiredAt := time.Now().Add(-time.Minute)
	expired, err := env.auth.Create(ClientInput{
		Name:       "expired",
		Enabled:    true,
		EventTypes: []string{"scheduler.job.failed"},
		ExpiresAt:  &expiredAt,
	})
	if err != nil {
		t.Fatalf("create expired: %v", err)
	}
	if _, err := env.auth.Authenticate("Bearer " + expired.APIKey); err == nil {
		t.Fatal("expired client authenticated")
	}
}

func TestCatalogProjectionDropsInternalMetadataAndUnapprovedData(t *testing.T) {
	event := eventbus.Event{
		ID: "event-1", Type: "strategy.execution.started", Version: 1, Source: "strategy",
		AggregateType: "strategy_execution", AggregateID: "9",
		OccurredAt: time.Now(), Severity: eventbus.SeverityInfo,
		Actor:   &eventbus.Actor{Type: "user", ID: "admin", IP: "127.0.0.1"},
		TraceID: "trace-secret",
		Data: map[string]any{
			"run_id": 3, "plan_id": 2, "action_count": 1,
			"actor": "admin", "secret": "must-not-leak",
		},
	}
	projected, ok := DefaultCatalog().Project(event)
	if !ok {
		t.Fatal("event was not exported")
	}
	body, err := json.Marshal(projected)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	text := string(body)
	for _, forbidden := range []string{"trace-secret", "127.0.0.1", "must-not-leak", `"actor"`} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("projection leaked %q: %s", forbidden, text)
		}
	}
}

func TestCatalogExportsUnknownEventTypes(t *testing.T) {
	catalog := DefaultCatalog()
	projected, ok := catalog.Project(eventbus.Event{
		Type:   "future.component.changed",
		Source: "future",
		Data:   map[string]any{"value": "available"},
	})
	if !ok || projected.Type != "future.component.changed" || len(projected.Data) != 0 {
		t.Fatalf("projected = %#v, ok=%v", projected, ok)
	}
	if !catalog.Has("future.component.changed") || !contains(catalog.Types(), "*") {
		t.Fatalf("catalog does not advertise unrestricted event types: %#v", catalog.Types())
	}
}

func TestCatalogProjectsStrategyActionConfirmation(t *testing.T) {
	projected, ok := DefaultCatalog().Project(eventbus.Event{
		Type: "strategy.action.confirmed",
		Data: map[string]any{
			"plan_id": 2, "action_id": 7, "actor": "auditor",
			"reason": "已核验", "blocked_reason": "健康状态未知",
			"secret": "must-not-leak",
		},
	})
	if !ok {
		t.Fatal("confirmation event was not exported")
	}
	if projected.Data["plan_id"] != 2 || projected.Data["action_id"] != 7 ||
		projected.Data["actor"] != "auditor" || projected.Data["reason"] != "已核验" ||
		projected.Data["blocked_reason"] != "健康状态未知" {
		t.Fatalf("confirmation projection = %#v", projected.Data)
	}
	if _, exists := projected.Data["secret"]; exists {
		t.Fatalf("confirmation projection leaked secret: %#v", projected.Data)
	}
}

func TestWebSocketSubscribesReplaysFiltersAndStreams(t *testing.T) {
	env := newExternalTestEnv(t)
	credential, err := env.auth.Create(ClientInput{
		Name:           "subscriber",
		Enabled:        true,
		EventTypes:     []string{"monitor.balance.*"},
		Sources:        []string{"monitor"},
		MaxConnections: 1,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := env.bus.Publish(context.Background(), eventbus.Event{
		Type: "monitor.balance.threshold_crossed", Source: "monitor",
		AggregateType: "channel", AggregateID: "12",
		Severity: eventbus.SeverityWarning,
		Data:     map[string]any{"channel_id": 12, "balance": 8.5, "threshold": 10.0, "secret": "hidden"},
	}); err != nil {
		t.Fatalf("publish replay event: %v", err)
	}

	serverImpl := NewServer(ServerConfig{
		SubscribeTimeout: 2 * time.Second,
		Heartbeat:        time.Hour,
		WriteTimeout:     2 * time.Second,
		ClientQueueSize:  32,
		ReplayLimit:      10,
	}, env.bus, env.auth, env.catalog, slog.New(slog.NewTextHandler(io.Discard, nil)))
	httpServer := httptest.NewServer(serverImpl.Handler())
	defer httpServer.Close()
	defer serverImpl.Close()

	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/v1/events/ws"
	config, err := websocket.NewConfig(wsURL, httpServer.URL)
	if err != nil {
		t.Fatalf("NewConfig: %v", err)
	}
	config.Header.Set("Authorization", "Bearer "+credential.APIKey)
	serverImpl.cfg.AllowedOrigins = []string{httpServer.URL}
	ws, err := websocket.DialConfig(config)
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	defer ws.Close()

	if err := websocket.JSON.Send(ws, SubscribeRequest{
		Op:         "subscribe",
		EventTypes: []string{"monitor.balance.threshold_crossed"},
		Aggregate: &struct {
			Type string   `json:"type"`
			IDs  []string `json:"ids,omitempty"`
		}{Type: "channel", IDs: []string{"12"}},
		AfterSequence: 0,
	}); err != nil {
		t.Fatalf("send subscribe: %v", err)
	}
	var ready ReadyMessage
	if err := websocket.JSON.Receive(ws, &ready); err != nil {
		t.Fatalf("receive ready: %v", err)
	}
	if ready.Op != "ready" || ready.HighWatermark == 0 {
		t.Fatalf("ready = %#v", ready)
	}

	var replayed EventMessage
	if err := websocket.JSON.Receive(ws, &replayed); err != nil {
		t.Fatalf("receive replay: %v", err)
	}
	if replayed.Op != "event" || replayed.Event.Type != "monitor.balance.threshold_crossed" {
		t.Fatalf("replayed = %#v", replayed)
	}
	body, _ := json.Marshal(replayed)
	if strings.Contains(string(body), "hidden") || strings.Contains(string(body), "trace_id") {
		t.Fatalf("external payload leaked internal fields: %s", body)
	}

	if err := env.bus.Publish(context.Background(), eventbus.Event{
		Type: "monitor.balance.recovered", Source: "monitor",
		AggregateType: "channel", AggregateID: "12",
	}); err != nil {
		t.Fatalf("publish filtered event: %v", err)
	}
	if err := env.bus.Publish(context.Background(), eventbus.Event{
		Type: "monitor.balance.threshold_crossed", Source: "monitor",
		AggregateType: "channel", AggregateID: "12",
		Severity: eventbus.SeverityWarning,
		Data:     map[string]any{"channel_id": 12, "balance": 7.0, "threshold": 10.0},
	}); err != nil {
		t.Fatalf("publish live event: %v", err)
	}
	var live EventMessage
	if err := websocket.JSON.Receive(ws, &live); err != nil {
		t.Fatalf("receive live: %v", err)
	}
	if live.Event.Type != "monitor.balance.threshold_crossed" || live.Sequence <= replayed.Sequence {
		t.Fatalf("live = %#v", live)
	}
}

func TestWebSocketDoesNotApplyLegacyClientFilters(t *testing.T) {
	env := newExternalTestEnv(t)
	credential, err := env.auth.Create(ClientInput{
		Name:       "generic-client",
		Enabled:    true,
		EventTypes: []string{"monitor.balance.*"},
		Sources:    []string{"monitor"},
		Severities: []string{"warning"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	serverImpl := NewServer(ServerConfig{
		SubscribeTimeout: 2 * time.Second,
		Heartbeat:        time.Hour,
		WriteTimeout:     2 * time.Second,
	}, env.bus, env.auth, env.catalog, slog.New(slog.NewTextHandler(io.Discard, nil)))
	httpServer := httptest.NewServer(serverImpl.Handler())
	defer httpServer.Close()
	defer serverImpl.Close()
	serverImpl.cfg.AllowedOrigins = []string{httpServer.URL}

	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/v1/events/ws"
	config, err := websocket.NewConfig(wsURL, httpServer.URL)
	if err != nil {
		t.Fatalf("NewConfig: %v", err)
	}
	config.Header.Set("Authorization", "Bearer "+credential.APIKey)
	ws, err := websocket.DialConfig(config)
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	defer ws.Close()

	if err := websocket.JSON.Send(ws, SubscribeRequest{
		Op:         "subscribe",
		EventTypes: []string{"scheduler.job.failed"},
	}); err != nil {
		t.Fatalf("send subscribe: %v", err)
	}
	var ready ReadyMessage
	if err := websocket.JSON.Receive(ws, &ready); err != nil {
		t.Fatalf("receive ready: %v", err)
	}
	if ready.Op != "ready" {
		t.Fatalf("ready = %#v", ready)
	}

	if err := env.bus.Publish(context.Background(), eventbus.Event{
		Type:     "scheduler.job.failed",
		Source:   "scheduler",
		Severity: eventbus.SeverityError,
		Data:     map[string]any{"job": "rates", "error": "timeout"},
	}); err != nil {
		t.Fatalf("publish event: %v", err)
	}
	var message EventMessage
	if err := websocket.JSON.Receive(ws, &message); err != nil {
		t.Fatalf("receive event: %v", err)
	}
	if message.Event.Type != "scheduler.job.failed" {
		t.Fatalf("event = %#v", message)
	}
}

func TestWebSocketCanSubscribeToAnyEventType(t *testing.T) {
	env := newExternalTestEnv(t)
	credential, err := env.auth.Create(ClientInput{Name: "all-events", Enabled: true})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	serverImpl := NewServer(ServerConfig{
		SubscribeTimeout: 2 * time.Second,
		Heartbeat:        time.Hour,
		WriteTimeout:     2 * time.Second,
	}, env.bus, env.auth, env.catalog, slog.New(slog.NewTextHandler(io.Discard, nil)))
	httpServer := httptest.NewServer(serverImpl.Handler())
	defer httpServer.Close()
	defer serverImpl.Close()
	serverImpl.cfg.AllowedOrigins = []string{httpServer.URL}

	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/v1/events/ws"
	config, err := websocket.NewConfig(wsURL, httpServer.URL)
	if err != nil {
		t.Fatalf("NewConfig: %v", err)
	}
	config.Header.Set("Authorization", "Bearer "+credential.APIKey)
	ws, err := websocket.DialConfig(config)
	if err != nil {
		t.Fatalf("DialConfig: %v", err)
	}
	defer ws.Close()

	if err := websocket.JSON.Send(ws, SubscribeRequest{Op: "subscribe", EventTypes: []string{"*"}}); err != nil {
		t.Fatalf("send subscribe: %v", err)
	}
	var ready ReadyMessage
	if err := websocket.JSON.Receive(ws, &ready); err != nil || ready.Op != "ready" {
		t.Fatalf("ready=%#v err=%v", ready, err)
	}

	if err := env.bus.Publish(context.Background(), eventbus.Event{
		Type:   "security.login.succeeded",
		Source: "security",
		Data:   map[string]any{"username": "external-user"},
	}); err != nil {
		t.Fatalf("publish event: %v", err)
	}
	_ = ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		var message EventMessage
		if err := websocket.JSON.Receive(ws, &message); err != nil {
			t.Fatalf("receive event: %v", err)
		}
		if message.Event.Type == "security.login.succeeded" {
			if message.Event.Data["username"] != "external-user" {
				t.Fatalf("event = %#v", message)
			}
			break
		}
	}
	_ = ws.SetReadDeadline(time.Time{})
}

func TestWebSocketRejectsInvalidCredential(t *testing.T) {
	env := newExternalTestEnv(t)
	serverImpl := NewServer(ServerConfig{}, env.bus, env.auth, env.catalog, slog.New(slog.NewTextHandler(io.Discard, nil)))
	httpServer := httptest.NewServer(serverImpl.Handler())
	defer httpServer.Close()

	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/v1/events/ws"
	location, _ := url.Parse(wsURL)
	origin, _ := url.Parse(httpServer.URL)
	config := &websocket.Config{
		Location: location,
		Origin:   origin,
		Header:   map[string][]string{"Authorization": {"Bearer invalid"}},
	}
	if ws, err := websocket.DialConfig(config); err == nil {
		_ = ws.Close()
		t.Fatal("invalid credential was accepted")
	}
}

func TestWebSocketEnforcesConnectionLimitAndClosesRevokedClient(t *testing.T) {
	env := newExternalTestEnv(t)
	credential, err := env.auth.Create(ClientInput{
		Name:           "single-connection",
		Enabled:        true,
		EventTypes:     []string{"scheduler.job.failed"},
		MaxConnections: 1,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	serverImpl := NewServer(ServerConfig{
		SubscribeTimeout: 2 * time.Second,
		Heartbeat:        50 * time.Millisecond,
		WriteTimeout:     time.Second,
	}, env.bus, env.auth, env.catalog, slog.New(slog.NewTextHandler(io.Discard, nil)))
	httpServer := httptest.NewServer(serverImpl.Handler())
	defer httpServer.Close()
	defer serverImpl.Close()
	serverImpl.cfg.AllowedOrigins = []string{httpServer.URL}

	dial := func() (*websocket.Conn, error) {
		wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/v1/events/ws"
		config, configErr := websocket.NewConfig(wsURL, httpServer.URL)
		if configErr != nil {
			return nil, configErr
		}
		config.Header.Set("Authorization", "Bearer "+credential.APIKey)
		return websocket.DialConfig(config)
	}
	first, err := dial()
	if err != nil {
		t.Fatalf("first dial: %v", err)
	}
	defer first.Close()
	if err := websocket.JSON.Send(first, SubscribeRequest{
		Op: "subscribe", EventTypes: []string{"scheduler.job.failed"},
	}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	var ready ReadyMessage
	if err := websocket.JSON.Receive(first, &ready); err != nil || ready.Op != "ready" {
		t.Fatalf("ready=%#v err=%v", ready, err)
	}

	if second, err := dial(); err == nil {
		_ = second.Close()
		t.Fatal("second connection exceeded max_connections")
	}

	if err := env.repo.Revoke(credential.Client.ID, time.Now()); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	// A heartbeat may already be queued while the second dial or Revoke
	// completes. Keep one deadline across all reads so a missing revocation
	// still fails even if the server continues to send heartbeats.
	if err := first.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		var message ErrorMessage
		if err := websocket.JSON.Receive(first, &message); err != nil {
			t.Fatalf("receive revocation: %v", err)
		}
		if message.Op == "heartbeat" {
			continue
		}
		if message.Op != "error" || message.Code != "credential_revoked" {
			t.Fatalf("message = %#v", message)
		}
		break
	}
}

type fakeDownstreamReader struct {
	item     *storage.Downstream
	channels []downstream.RemoteChannel
}

func (f fakeDownstreamReader) Get() (*storage.Downstream, error) {
	return f.item, nil
}

func (f fakeDownstreamReader) ListChannels(context.Context) ([]downstream.RemoteChannel, error) {
	return f.channels, nil
}

type fakeRatesReader struct {
	groupsScope  storage.RateScope
	changesScope storage.RateScope
	page         int
	pageSize     int
}

func (f *fakeRatesReader) ListRateGroups(scope storage.RateScope) ([]storage.RateGroupView, error) {
	f.groupsScope = scope
	return []storage.RateGroupView{{RateSnapshot: storage.RateSnapshot{
		ChannelID: 7, ModelName: "group-a", Ratio: 1.2,
	}}}, nil
}

func (f *fakeRatesReader) ListChangeViewsPage(_ uint, scope storage.RateScope, page, pageSize int) ([]storage.RateChangeView, int64, error) {
	f.changesScope, f.page, f.pageSize = scope, page, pageSize
	return []storage.RateChangeView{{RateChangeLog: storage.RateChangeLog{
		ChannelID: 7, ModelName: "group-a", NewRatio: 1.3,
	}}}, 51, nil
}

type fakeHealthReader struct {
	start time.Time
	end   time.Time
}

func (f *fakeHealthReader) Overview(start, end time.Time) (*health.Overview, error) {
	f.start, f.end = start, end
	availability := 0.75
	return &health.Overview{
		Start: start,
		End:   end,
		Summary: health.OverviewSummary{
			Healthy: 1, Degraded: 1, RequestCount: 4, Availability: &availability,
		},
		Groups: []health.GroupOverview{{
			Key: "downstream:default", Name: "默认组", State: storage.HealthStateDegraded,
			ChannelCount: 2, EnabledChannelCount: 2,
			Metrics: health.Metrics{RequestCount: 4, SuccessCount: 3, FailureCount: 1},
			Trend:   []health.TrendPoint{{Time: start, Availability: &availability, RequestCount: 4}},
		}},
		Channels: []health.ChannelOverview{{
			Target: storage.HealthTarget{
				ID: 7, DownstreamChannelID: 9, Name: "channel-a",
				Enabled: true, RemoteStatus: 1, UpstreamChannelID: 3,
				UpstreamChannelName: "upstream-a", UpstreamGroup: "group-a",
				UpstreamKeyID: 88, UpstreamKeyName: "key-secret",
				ProbePlanID:       func() *uint { value := uint(4); return &value }(),
				BackfillModel:     "probe-secret-model",
				BackfillAPIFormat: "private-format",
			},
			DownstreamGroups: []string{"默认组"}, State: storage.HealthStateHealthy,
			Metrics:                  health.Metrics{RequestCount: 2, SuccessCount: 2, Availability: &availability},
			DownstreamFailureMatched: 1,
		}},
		Trend:                  []health.TrendPoint{{Time: start, Availability: &availability, RequestCount: 4}},
		TotalAvailabilityTrend: []health.TrendPoint{{Time: start, Availability: &availability, RequestCount: 3}},
		ProbeConsumption: health.ProbeConsumptionOverview{
			Total: health.ProbeConsumption{RequestCount: 2, SuccessCount: 2, TotalTokens: 10},
			Plans: []health.ProbePlanConsumption{{
				ProbePlanID: func() *uint { value := uint(4); return &value }(),
				Name:        "默认探测计划",
				ProbeConsumption: health.ProbeConsumption{
					RequestCount: 2, SuccessCount: 2, TotalTokens: 10,
				},
			}},
		},
	}, nil
}

func TestExternalReadAPIsAuthenticateAndProjectData(t *testing.T) {
	env := newExternalTestEnv(t)
	credential, err := env.auth.Create(ClientInput{
		Name:    "readonly",
		Enabled: true,
		Scopes:  []string{ScopeDownstreamRead, ScopeRatesRead, ScopeHealthRead},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	eventOnly, err := env.auth.Create(ClientInput{
		Name:    "events-only",
		Enabled: true,
		Scopes:  []string{ScopeEventsSubscribe},
	})
	if err != nil {
		t.Fatalf("Create events-only: %v", err)
	}

	var fakeRates fakeRatesReader
	var fakeHealth fakeHealthReader
	serverImpl := NewServer(ServerConfig{}, env.bus, env.auth, env.catalog, slog.New(slog.NewTextHandler(io.Discard, nil)))
	serverImpl.SetReadDependencies(
		fakeDownstreamReader{
			item: &storage.Downstream{
				ID: 1, Name: "newapi", Type: "newapi", SiteURL: "https://private.example",
				UserID: "user-secret", AccessTokenCipher: "ciphertext-secret",
				Enabled: true, RemoteVersion: "1.2.3",
			},
			channels: []downstream.RemoteChannel{{
				ID: 9, Name: "channel-a", Type: 1, Status: 1, Models: "gpt-4",
				Binding: &storage.DownstreamKeyBinding{
					DownstreamChannelID: 9, UpstreamChannelID: 7, UpstreamKeyID: 11,
					UpstreamKeyName: "key-a", UpstreamKeyStatus: "enabled",
				},
			}},
		},
		&fakeRates,
		&fakeHealth,
	)
	server := httptest.NewServer(serverImpl.Handler())
	defer server.Close()

	request := func(path, key string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, server.URL+path, nil)
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		response := httptest.NewRecorder()
		serverImpl.Handler().ServeHTTP(response, req)
		return response
	}

	if response := request("/v1/downstream", ""); response.Code != http.StatusUnauthorized {
		t.Fatalf("missing key status=%d body=%s", response.Code, response.Body.String())
	}
	if response := request("/v1/downstream", eventOnly.APIKey); response.Code != http.StatusForbidden {
		t.Fatalf("missing scope status=%d body=%s", response.Code, response.Body.String())
	}
	response := request("/v1/downstream", credential.APIKey)
	if response.Code != http.StatusOK {
		t.Fatalf("downstream status=%d body=%s", response.Code, response.Body.String())
	}
	body := response.Body.String()
	for _, forbidden := range []string{"ciphertext-secret", "user-secret", "private.example"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("downstream response leaked %q: %s", forbidden, body)
		}
	}

	response = request("/v1/downstream/channels", credential.APIKey)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "key-a") {
		t.Fatalf("channels status=%d body=%s", response.Code, response.Body.String())
	}
	response = request("/v1/rate-groups?scope=bound", credential.APIKey)
	if response.Code != http.StatusOK || fakeRates.groupsScope != storage.RateScopeBound {
		t.Fatalf("rate groups status=%d scope=%q body=%s", response.Code, fakeRates.groupsScope, response.Body.String())
	}
	response = request("/v1/rate-changes?scope=bound&page=2&page_size=50&channel_id=7", credential.APIKey)
	if response.Code != http.StatusOK || fakeRates.changesScope != storage.RateScopeBound ||
		fakeRates.page != 2 || fakeRates.pageSize != 50 {
		t.Fatalf("rate changes status=%d scope=%q page=%d size=%d body=%s",
			response.Code, fakeRates.changesScope, fakeRates.page, fakeRates.pageSize, response.Body.String())
	}
	if response = request("/v1/rate-changes?page_size=101", credential.APIKey); response.Code != http.StatusBadRequest {
		t.Fatalf("invalid page_size status=%d body=%s", response.Code, response.Body.String())
	}

	if response = request("/v1/health/overview", ""); response.Code != http.StatusUnauthorized {
		t.Fatalf("health missing key status=%d body=%s", response.Code, response.Body.String())
	}
	if response = request("/v1/health/overview", eventOnly.APIKey); response.Code != http.StatusForbidden {
		t.Fatalf("health missing scope status=%d body=%s", response.Code, response.Body.String())
	}
	response = request("/v1/health/overview?window=24h", credential.APIKey)
	if response.Code != http.StatusOK {
		t.Fatalf("health status=%d body=%s", response.Code, response.Body.String())
	}
	body = response.Body.String()
	for _, expected := range []string{
		`"summary"`, `"groups"`, `"channels"`, `"trend"`,
		`"total_availability_trend"`, `"probe_consumption"`,
		`downstream:default`,
	} {
		if !strings.Contains(body, expected) {
			t.Fatalf("health response missing %q: %s", expected, body)
		}
	}
	for _, forbidden := range []string{
		"key-secret", "probe-secret-model", "private-format",
		"effective_thresholds", "threshold_overrides",
	} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("health response leaked %q: %s", forbidden, body)
		}
	}
	if fakeHealth.end.Sub(fakeHealth.start) != 24*time.Hour {
		t.Fatalf("health window = %s", fakeHealth.end.Sub(fakeHealth.start))
	}

	start := time.Unix(1_700_000_000, 0)
	end := start.Add(2 * time.Hour)
	response = request(
		"/v1/health/overview?start="+strconv.FormatInt(start.Unix(), 10)+"&end="+strconv.FormatInt(end.Unix(), 10),
		credential.APIKey,
	)
	if response.Code != http.StatusOK || !fakeHealth.start.Equal(start) || !fakeHealth.end.Equal(end) {
		t.Fatalf("health range status=%d start=%s end=%s body=%s",
			response.Code, fakeHealth.start, fakeHealth.end, response.Body.String())
	}
	if response = request("/v1/health/overview?window=2h", credential.APIKey); response.Code != http.StatusBadRequest {
		t.Fatalf("invalid health window status=%d body=%s", response.Code, response.Body.String())
	}
}

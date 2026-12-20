package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	healthservice "github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/identity"
	marginservice "github.com/bejix/upstream-ops/backend/margin"
	"github.com/bejix/upstream-ops/backend/nativeauth"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/storage"
	strategyservice "github.com/bejix/upstream-ops/backend/strategy"
)

const testAdminPassword = "this-is-a-long-test-password"

type nativeScopeMarginSource struct{ item storage.Downstream }

func (s *nativeScopeMarginSource) Get() (*storage.Downstream, error) {
	copy := s.item
	return &copy, nil
}
func (s *nativeScopeMarginSource) MarginPricing(context.Context) (*downstream.MarginPricing, error) {
	return nil, errors.New("unexpected pricing collection")
}
func (s *nativeScopeMarginSource) MarginLogs(context.Context, time.Time, time.Time) ([]downstream.MarginLog, error) {
	return nil, errors.New("unexpected log collection")
}
func (s *nativeScopeMarginSource) ListChannels(context.Context) ([]downstream.RemoteChannel, error) {
	return nil, errors.New("unexpected inventory collection")
}

type nativeScopeReader struct{ nativedata.Reader }

func (nativeScopeReader) Capabilities(context.Context) (*nativedata.Capabilities, error) {
	return &nativedata.Capabilities{ProtocolVersion: 1, LocalReads: true, SiteURL: "https://local.invalid"}, nil
}

func (nativeScopeReader) Snapshot(context.Context, url.Values) (*nativedata.Snapshot, error) {
	return &nativedata.Snapshot{Channels: []nativedata.Channel{{ID: 70}, {ID: 80}}, GroupRatios: map[string]float64{"allowed-group": 1}, MonitoringGroups: []string{"allowed-group"}}, nil
}

func TestNativeScopedReadDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db, _ := nativeIdentityStore(t, dialect)
			models := []any{&storage.Channel{}, &storage.Downstream{}, &storage.DownstreamKeyBinding{}, &storage.DownstreamChannelBinding{}, &storage.RateSnapshot{}, &storage.RateChangeLog{}, &storage.BalanceSnapshot{}, &storage.CostSnapshot{}, &storage.HealthTarget{}, &storage.HealthObservation{}, &storage.HealthSnapshot{}, &storage.HealthSettings{}, &storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.HealthProbeKeyAssignment{}, &storage.HealthProbeUsageRecord{}, &storage.HealthStateTransition{}, &storage.MarginFact{}, &storage.MarginPriceSnapshot{}, &storage.StrategyPolicy{}, &storage.RecommendationPlan{}, &storage.RecommendationAction{}, &storage.StrategyScenarioResult{}, &storage.StrategyExecutionRun{}, &storage.StrategyExecutionStep{}, &storage.EventRecord{}, &storage.EventSequenceCounter{}}
			if dialect != "sqlite" {
				require.NoError(t, db.Migrator().DropTable(models...))
				require.NoError(t, db.Migrator().DropTable(&storage.NativeKeyAssociation{}))
			}
			require.NoError(t, db.AutoMigrate(models...))
			now := time.Now().In(marginAPILocation).Truncate(time.Hour)
			// Health ranges use time.Unix (time.Local); margin buckets use the business zone.
			healthTime := now.In(time.Local)
			require.NoError(t, db.AutoMigrate(&storage.NativeKeyAssociation{}))
			down := storage.Downstream{ID: 1, Type: "newapi", Name: "local", SiteURL: "https://local.invalid"}
			require.NoError(t, db.Create(&down).Error)
			downstreamSvc := downstream.NewService(storage.NewDownstreams(db), nil)
			attached, err := downstreamSvc.AttachNative(context.Background(), nativeScopeReader{})
			require.NoError(t, err)
			require.True(t, attached)
			require.Equal(t, down.ID, downstreamSvc.NativeDownstreamID())
			for _, id := range []uint{7, 8} {
				balance := 12.0
				name := "allowed-account"
				if id == 8 {
					balance, name = 999, "hidden-account"
				}
				require.NoError(t, db.Create(&storage.Channel{ID: id, Name: name, Type: storage.ChannelTypeNewAPI, LastBalance: &balance}).Error)
				var account storage.Channel
				require.NoError(t, db.First(&account, id).Error)
				require.NoError(t, db.Create(&storage.HealthProbeKey{UpstreamChannelID: id, UpstreamKeyID: int64(id), Name: name + "-probe-key", Source: "legacy", State: "unused", AccountVersion: storage.ProbeAccountVersion(&account)}).Error)
				require.NoError(t, db.Create(&storage.RateSnapshot{ChannelID: id, ModelName: name, Ratio: 1, KeyCount: 1, FirstSeenAt: now, LastSeenAt: now}).Error)
				require.NoError(t, db.Create(&storage.RateChangeLog{ChannelID: id, ModelName: name, ChangedAt: now}).Error)
				require.NoError(t, db.Create(&storage.BalanceSnapshot{ChannelID: id, Balance: balance, SampledAt: now}).Error)
				require.NoError(t, db.Create(&storage.CostSnapshot{ChannelID: id, TodayCost: balance, SampledAt: now}).Error)
			}
			for _, binding := range []storage.DownstreamKeyBinding{{DownstreamID: 1, DownstreamChannelID: 70, DownstreamChannelName: "allowed-local", UpstreamChannelID: 7, UpstreamKeyGroup: "allowed-account"}, {DownstreamID: 1, DownstreamChannelID: 80, DownstreamChannelName: "hidden-local", UpstreamChannelID: 7, UpstreamKeyGroup: "hidden-bound-group"}, {DownstreamID: 2, DownstreamChannelID: 70, DownstreamChannelName: "hidden-foreign", UpstreamChannelID: 7, UpstreamKeyGroup: "hidden-foreign-group"}} {
				require.NoError(t, db.Create(&binding).Error)
			}
			for _, target := range []storage.HealthTarget{{ID: 42, DownstreamID: 1, DownstreamChannelID: 70, UpstreamChannelID: 7, Name: "allowed-target", Enabled: true, RemoteStatus: 1, DownstreamGroups: `["allowed-group"]`}, {ID: 43, DownstreamID: 1, DownstreamChannelID: 80, UpstreamChannelID: 8, Name: "hidden-target", Enabled: true, RemoteStatus: 1}, {ID: 44, DownstreamID: 2, DownstreamChannelID: 70, UpstreamChannelID: 7, Name: "hidden-foreign-target", Enabled: true, RemoteStatus: 1}} {
				target.LastSeenAt = now
				require.NoError(t, db.Create(&target).Error)
			}
			for _, observation := range []storage.HealthObservation{{TargetID: 42, DownstreamChannelID: 70, UpstreamChannelID: 7, Source: "downstream", SourceRecordID: "allowed", ChannelName: "allowed-observation", StartedAt: healthTime, CollectedAt: healthTime, Success: true}, {TargetID: 42, DownstreamChannelID: 70, UpstreamChannelID: 8, Source: "downstream", SourceRecordID: "hidden-history", ChannelName: "hidden-history", StartedAt: healthTime, CollectedAt: healthTime}, {TargetID: 43, DownstreamChannelID: 80, UpstreamChannelID: 8, Source: "downstream", SourceRecordID: "hidden", ChannelName: "hidden-observation", StartedAt: healthTime, CollectedAt: healthTime}} {
				require.NoError(t, db.Create(&observation).Error)
			}
			for _, observation := range []storage.HealthObservation{{TargetID: 0, UpstreamChannelID: 7, Source: "upstream", SourceRecordID: "dedicated-allowed", ProbeRequestID: "allowed-probe", MatchConfidence: "active_probe", StartedAt: healthTime, CollectedAt: healthTime, Success: true}, {TargetID: 0, UpstreamChannelID: 8, Source: "upstream", SourceRecordID: "dedicated-hidden", ProbeRequestID: "hidden-probe", MatchConfidence: "active_probe", StartedAt: healthTime, CollectedAt: healthTime}} {
				require.NoError(t, db.Create(&observation).Error)
			}
			require.NoError(t, db.Create(&storage.HealthSnapshot{TargetID: 42, State: storage.HealthStateHealthy, Reason: "hidden-old-diagnostic", WindowStart: now, WindowEnd: now.Add(time.Hour), EvaluatedAt: now, StateSince: now}).Error)
			for i, fact := range []storage.MarginFact{{DownstreamID: 1, DownstreamChannelID: 70, UpstreamChannelID: 7, Revenue: 5, Cost: 2, Quality: storage.MarginQualityExact}, {DownstreamID: 1, DownstreamChannelID: 80, UpstreamChannelID: 7, Revenue: 999}, {DownstreamID: 2, DownstreamChannelID: 70, UpstreamChannelID: 7, Revenue: 888}, {DownstreamID: 1, DownstreamChannelID: 70, UpstreamChannelID: 8, Revenue: 777}} {
				fact.BucketStart, fact.BucketEnd, fact.SettlementStatus = now, now.Add(time.Hour), "settled"
				fact.DownstreamGroup, fact.ModelName, fact.DownstreamChannelName = "allowed-group", strconv.Itoa(i), "allowed-local"
				if i != 0 {
					fact.DownstreamChannelName = "hidden-local"
				}
				require.NoError(t, db.Create(&fact).Error)
			}
			bus := eventbus.New(storage.NewEvents(db), slog.New(slog.NewTextHandler(io.Discard, nil)))
			eventIDs := []string{}
			for _, event := range []eventbus.Event{
				{Type: "monitor.balance.changed", Source: "monitor", AggregateType: "channel", AggregateID: "7", Summary: "allowed-event"},
				{Type: "monitor.balance.changed", Source: "monitor", AggregateType: "channel", AggregateID: "8", Summary: "hidden-event"},
				{Type: "strategy.plan.created", Source: "strategy", AggregateType: "strategy_plan", AggregateID: "7", Summary: "hidden-global-event"},
				{Type: "health.channel.state_changed", Source: "health", AggregateType: "downstream_channel", AggregateID: "70", Summary: "allowed-health-event", Data: map[string]any{"downstream_id": 1, "upstream_channel_id": 7}},
				{Type: "health.channel.state_changed", Source: "health", AggregateType: "downstream_channel", AggregateID: "70", Summary: "hidden-foreign-event", Data: map[string]any{"downstream_id": 2, "upstream_channel_id": 7}},
				{Type: "health.channel.state_changed", Source: "health", AggregateType: "downstream_channel", AggregateID: "70", Summary: "hidden-history-event", Data: map[string]any{"downstream_id": 1, "upstream_channel_id": 8}},
				{Type: "health.channel.state_changed", Source: "health", AggregateType: "downstream_channel", AggregateID: "70", Summary: "hidden-unproven-event"},
				{Type: "monitor.balance.changed", Source: "monitor", AggregateType: "channel", AggregateID: "7", Summary: "hidden-admin-event", Visibility: eventbus.VisibilityAdmin},
			} {
				event.ID = eventbus.NewID()
				eventIDs = append(eventIDs, event.ID)
				require.NoError(t, bus.Publish(context.Background(), event))
			}
			strategySvc, err := strategyservice.NewService(storage.NewStrategies(db), nil, nil, nil, nil, nil, nil, nil)
			require.NoError(t, err)
			for i, after := range []string{`{"channels":[{"id":70,"priority":2}]}`, `{"channels":[{"id":80,"priority":2}]}`, `{"channels":[{"id":70,"priority":2},{"id":80,"priority":2}]}`} {
				plan := storage.RecommendationPlan{ID: uint(i + 1), PolicyID: 1, Status: "ready", PlanDigest: strconv.Itoa(i), SummaryJSON: `{"hidden-global-profit":999}`, BlockedReason: "hidden-diagnostic", ObservationAt: now, ValidUntil: now.Add(time.Hour)}
				require.NoError(t, db.Create(&plan).Error)
				before := strings.ReplaceAll(after, `"priority":2`, `"priority":1`)
				require.NoError(t, db.Create(&storage.RecommendationAction{PlanID: plan.ID, ActionType: "set_group_routing", ScopeType: "group", ScopeID: "allowed-group", BeforeJSON: before, AfterJSON: after, ImpactJSON: `{"hidden-impact":999}`, Status: "pending"}).Error)
			}
			// A visible routing member does not expose a linked pricing or
			// unauthorized member of the same atomic execution group.
			sharedPlan := storage.RecommendationPlan{ID: 4, PolicyID: 1, Status: "ready", PlanDigest: "linked-plan", ObservationAt: now, ValidUntil: now.Add(time.Hour)}
			require.NoError(t, db.Create(&sharedPlan).Error)
			for _, action := range []storage.RecommendationAction{{PlanID: 4, ExecutionGroup: "mixed", ActionType: "set_group_routing", BeforeJSON: `{"channels":[{"id":70,"priority":1}]}`, AfterJSON: `{"channels":[{"id":70,"priority":2}]}`, Status: "pending"}, {PlanID: 4, ExecutionGroup: "mixed", ActionType: "set_group_ratio", BeforeJSON: `{"ratio":1}`, AfterJSON: `{"ratio":2}`, Status: "pending"}} {
				require.NoError(t, db.Create(&action).Error)
			}
			// Repeat migration preserves representative existing records,
			// counts and uniqueness guarantees, including probe-key metadata.
			require.NoError(t, db.AutoMigrate(models...))
			var count int64
			require.NoError(t, db.Model(&storage.MarginFact{}).Count(&count).Error)
			require.Equal(t, int64(4), count)
			public, private, err := ed25519.GenerateKey(nil)
			require.NoError(t, err)
			verifier, err := nativeauth.NewVerifier(public)
			require.NoError(t, err)
			healthSvc := healthservice.NewService(storage.NewHealth(db), nil, nil, nil)
			marginSvc := marginservice.NewService(storage.NewMargins(db), storage.NewDownstreams(db), &nativeScopeMarginSource{item: down}, storage.NewChannels(db), storage.NewRates(db), nil, nil)
			router := gin.New()
			deps := &Deps{DB: db, DownstreamSvc: downstreamSvc, NativeAuth: NativeAuthMiddleware(verifier), Channels: storage.NewChannels(db), Rates: storage.NewRates(db), Events: bus, HealthSvc: healthSvc, MarginSvc: marginSvc, StrategySvc: strategySvc}
			Register(router, deps)
			authorization := nativeauth.Authorization{Permissions: []string{authz.PermDashboardRead, authz.PermRatesRead, authz.PermHealthRead, authz.PermMarginsRead, authz.PermStrategyRead, authz.PermEventsRead, authz.PermEventsSubscribe}, Scope: nativeauth.ChannelScope{UpstreamChannelIDs: []uint{7}, NewAPIChannelIDs: []int{70}}, NewAPIChannelRead: true}
			newRequest := func(path string) *http.Request {
				req := httptest.NewRequest(http.MethodGet, path, nil)
				claims := nativeTestClaims(req, nil)
				claims.Nonce = base64.RawURLEncoding.EncodeToString([]byte(eventbus.NewID())[:16])
				claims.Version, claims.Root, claims.Authorization = 2, false, &authorization
				req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, claims))
				return req
			}
			request := func(path string) *httptest.ResponseRecorder {
				w := httptest.NewRecorder()
				router.ServeHTTP(w, newRequest(path))
				return w
			}
			rangeQuery := "?start=" + strconv.FormatInt(now.Unix(), 10) + "&end=" + strconv.FormatInt(now.Add(time.Hour).Unix(), 10)
			for _, path := range []string{"/api/dashboard/summary", "/api/dashboard/balance-trend", "/api/dashboard/cost-trend", "/api/rate-groups", "/api/rate-groups?scope=bound", "/api/rate-changes?page=1&page_size=1", "/api/health/targets", "/api/health/settings", "/api/health/overview" + rangeQuery, "/api/health/channels/42/observations" + rangeQuery, "/api/health/channels/42/trend" + rangeQuery, "/api/downstream/margins/summary" + rangeQuery, "/api/downstream/margins/trend" + rangeQuery, "/api/downstream/margins/breakdown" + rangeQuery + "&scope=channel", "/api/downstream/margins/detail" + rangeQuery + "&scope=channel&id=70", "/api/strategy/overview", "/api/strategy/plans?limit=1", "/api/strategy/plans/1", "/api/events?page=1&page_size=1"} {
				response := request(path)
				require.Equal(t, 200, response.Code, path+": "+response.Body.String())
				require.NotContains(t, response.Body.String(), "hidden", path)
			}
			require.Contains(t, request("/api/rate-changes?page=1&page_size=1").Body.String(), `"total":1`)
			require.Contains(t, request("/api/health/settings").Body.String(), "allowed-account-probe-key")
			require.Contains(t, request("/api/events?page=1&page_size=1").Body.String(), `"total":2`)
			require.Contains(t, request("/api/health/overview"+rangeQuery).Body.String(), `"request_count":1`)
			require.Contains(t, request("/api/health/overview"+rangeQuery).Body.String(), `"success_count":1`)
			require.Contains(t, request("/api/downstream/margins/summary"+rangeQuery).Body.String(), `"revenue":5`)
			for _, path := range []string{"/api/health/channels/43/trend" + rangeQuery, "/api/health/channels/44/observations" + rangeQuery, "/api/strategy/plans/2", "/api/strategy/plans/3", "/api/strategy/plans/4", "/api/events/" + eventIDs[1], "/api/events/" + eventIDs[4], "/api/events/" + eventIDs[5], "/api/events/" + eventIDs[6], "/api/events/" + eventIDs[7]} {
				require.Equal(t, 404, request(path).Code, path)
			}
			require.Equal(t, 403, request("/api/health/targets?sync=true").Code)
			// Priming a global cache or changing a live scope cannot reuse another
			// administrator's aggregate, binding metadata or health result.
			authorization.Scope = nativeauth.ChannelScope{AllChannels: true}
			require.Contains(t, request("/api/dashboard/summary").Body.String(), "hidden-account")
			authorization.Scope = nativeauth.ChannelScope{UpstreamChannelIDs: []uint{7}, NewAPIChannelIDs: []int{70}}
			require.NotContains(t, request("/api/dashboard/summary").Body.String(), "hidden")
			authorization.Scope = nativeauth.ChannelScope{UpstreamChannelIDs: []uint{8}, NewAPIChannelIDs: []int{80}}
			require.NotContains(t, request("/api/dashboard/summary").Body.String(), "allowed-account")
			authorization.Scope = nativeauth.ChannelScope{UpstreamChannelIDs: []uint{7}, NewAPIChannelIDs: []int{70}}
			authorization.NewAPIChannelRead = false
			require.Contains(t, request("/api/downstream/margins/summary"+rangeQuery).Body.String(), `"revenue":0`)
			require.NotContains(t, request("/api/rate-groups").Body.String(), "allowed-local")
			authorization.NewAPIChannelRead = true
			// A row's type alone is never enough to grant local gateway access.
			deps.DownstreamSvc = downstream.NewService(storage.NewDownstreams(db), nil)
			require.Equal(t, 404, request("/api/health/channels/42/observations"+rangeQuery).Code)
			deps.DownstreamSvc = downstreamSvc
			if dialect == "sqlite" {
				server := httptest.NewServer(router)
				defer server.Close()
				req := newRequest("/api/events/stream")
				req.URL.Scheme, req.URL.Host = "http", strings.TrimPrefix(server.URL, "http://")
				req.RequestURI = ""
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				req = req.WithContext(ctx)
				response, err := server.Client().Do(req)
				require.NoError(t, err)
				defer response.Body.Close()
				require.Equal(t, 200, response.StatusCode)
				require.NoError(t, bus.Publish(context.Background(), eventbus.Event{Type: "monitor.balance.changed", Source: "monitor", AggregateType: "channel", AggregateID: "8", Summary: "hidden-live"}))
				require.NoError(t, bus.Publish(context.Background(), eventbus.Event{Type: "monitor.balance.changed", Source: "monitor", AggregateType: "channel", AggregateID: "7", Summary: "allowed-live"}))
				reader := bufio.NewReader(response.Body)
				for {
					line, err := reader.ReadString('\n')
					require.NoError(t, err)
					require.NotContains(t, line, "hidden-live")
					if strings.HasPrefix(line, "data:") {
						require.Contains(t, line, "allowed-live")
						break
					}
				}
				cancel()
			}
		})
	}
}

func nativeIdentityStore(t *testing.T, dialect string) (*gorm.DB, *identity.Service) {
	t.Helper()
	var driver gorm.Dialector = sqlite.Open(filepath.Join(t.TempDir(), "native-auth.db"))
	if dialect == "mysql" {
		dsn := os.Getenv("TEST_UPSTREAMOPS_MYSQL_DSN")
		if dsn == "" {
			t.Skip("TEST_UPSTREAMOPS_MYSQL_DSN is required for the MySQL fixture")
		}
		driver = mysql.Open(dsn)
	}
	if dialect == "postgres" {
		dsn := os.Getenv("TEST_UPSTREAMOPS_POSTGRES_DSN")
		if dsn == "" {
			t.Skip("TEST_UPSTREAMOPS_POSTGRES_DSN is required")
		}
		driver = postgres.Open(dsn)
	}
	db, err := gorm.Open(driver, &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	models := []any{&storage.UserRole{}, &storage.UserChannelGrant{}, &storage.AuthAuditLog{}, &storage.User{}, &storage.Role{}}
	if dialect != "sqlite" {
		require.NoError(t, db.Migrator().DropTable(models...))
	}
	require.NoError(t, db.AutoMigrate(models...))
	versionQuery := "SELECT sqlite_version()"
	if dialect == "mysql" {
		versionQuery = "SELECT VERSION()"
	}
	if dialect == "postgres" {
		versionQuery = "SELECT VERSION()"
	}
	var version string
	require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
	t.Logf("Ops storage: %s %s", dialect, version)
	svc := identity.NewService(db, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, svc.EnsureBootstrapAdmin(config.AuthConfig{Enabled: true, Username: "admin", Password: testAdminPassword}))
	return db, svc
}

func nativeAuthRequest(t *testing.T, runtime *runtimeconfig.Manager, method, path, body string, verified bool) *httptest.ResponseRecorder {
	t.Helper()
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	router := gin.New()
	Register(router, &Deps{Runtime: runtime, NativeAuth: NativeAuthMiddleware(verifier)})
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "native-auth-fixture")
	claims := nativeTestClaims(req, []byte(body))
	claims.Verified = verified
	req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, claims))
	// A stale Ops cookie must neither select an identity nor be cleared in native mode.
	req.AddCookie(&http.Cookie{Name: authCookieName, Value: "stale-ops-session"})
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)
	return resp
}

type nativeScopedDownstreamFixture struct {
	downstreamService
	items            []downstream.RemoteChannel
	associationCalls int
	keyControlCalls  int
	keyControlErr    error
}

func (f *nativeScopedDownstreamFixture) RelayKeyControlsReady() bool { return true }
func (f *nativeScopedDownstreamFixture) NativeRelayKeyChoices(context.Context, int64, string) (*downstream.NativeRelayKeyView, error) {
	f.keyControlCalls++
	return &downstream.NativeRelayKeyView{Choices: []downstream.NativeRelayKeyChoice{}}, nil
}
func (f *nativeScopedDownstreamFixture) ApplyNativeRelayKey(_ context.Context, _ string, _ []byte, recovery bool, reveal func(context.Context, uint, int64) (string, error)) (*nativedata.RelayKeyResult, error) {
	f.keyControlCalls++
	if recovery && reveal != nil {
		return nil, errors.New("recovery must not receive supplier access")
	}
	return &nativedata.RelayKeyResult{CommandID: "synthetic-command"}, f.keyControlErr
}

func (f *nativeScopedDownstreamFixture) NativeAssociationChoices(context.Context, int64) (*downstream.NativeAssociationView, error) {
	f.associationCalls++
	return &downstream.NativeAssociationView{ChannelID: 70, Entries: []downstream.NativeAssociationEntry{}}, nil
}

func (f *nativeScopedDownstreamFixture) ApplyNativeAssociation(context.Context, int64, string, []byte) (*storage.NativeAssociationResult, error) {
	f.associationCalls++
	return &storage.NativeAssociationResult{CommandID: "synthetic-command"}, nil
}

func TestNativeAssociationAuthorization(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	fixture := &nativeScopedDownstreamFixture{}
	router := gin.New()
	Register(router, &Deps{DownstreamSvc: fixture, NativeAuth: NativeAuthMiddleware(verifier)})
	authorization := nativeauth.Authorization{Permissions: []string{authz.PermBindingsManage, authz.PermChannelsCredentialsRead}, Scope: nativeauth.ChannelScope{AllChannels: true}, NewAPIChannelRead: true}
	request := func(method, path string, verified bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader("{}"))
		if method == http.MethodGet {
			req = httptest.NewRequest(method, path, nil)
		}
		req.Header.Set("Content-Type", "application/json")
		body := []byte("{}")
		if method == http.MethodGet {
			body = nil
		}
		claims := nativeTestClaims(req, body)
		claims.Version = 2
		claims.Root = false
		claims.Verified = verified
		claims.Authorization = &authorization
		var nonce [16]byte
		_, err := rand.Read(nonce[:])
		require.NoError(t, err)
		claims.Nonce = base64.RawURLEncoding.EncodeToString(nonce[:])
		req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, claims))
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		return response
	}
	path := "/api/downstream/channels/70/native-association"
	require.Equal(t, 200, request("GET", path, false).Code)
	require.Contains(t, request("POST", path, false).Body.String(), "SECURITY_PROOF_REQUIRED")
	require.Equal(t, 200, request("POST", path, true).Code)
	require.Equal(t, 2, fixture.associationCalls)
	authorization.Permissions = []string{authz.PermBindingsManage}
	require.Equal(t, 403, request("GET", path, false).Code)
	require.Equal(t, 403, request("POST", path, true).Code)
	authorization.Permissions = []string{authz.PermChannelsCredentialsRead}
	require.Equal(t, 403, request("GET", path, false).Code)
	authorization.Permissions = []string{authz.PermBindingsManage, authz.PermChannelsCredentialsRead}
	authorization.NewAPIChannelRead = false
	require.Equal(t, 403, request("GET", path, false).Code)
	authorization.NewAPIChannelRead = true
	authorization.Scope = nativeauth.ChannelScope{UpstreamChannelIDs: []uint{7}, NewAPIChannelIDs: []int{70}}
	require.Equal(t, 403, request("GET", path, false).Code)
	require.Equal(t, 403, request("POST", path, true).Code)
	authorization.Scope = nativeauth.ChannelScope{AllChannels: true}
	require.Equal(t, 400, request("GET", "/api/downstream/channels/070/native-association", false).Code)
	require.Equal(t, 400, request("POST", path+"?force=true", true).Code)
	require.Equal(t, 2, fixture.associationCalls, "denied calls never reach the ownership service")
	keyPath := "/api/downstream/channels/70/native-key-control"
	require.Equal(t, 403, request("GET", keyPath, false).Code)
	authorization.Permissions = append(authorization.Permissions, authz.PermChannelsCredentialsWrite)
	require.Equal(t, 200, request("GET", keyPath, false).Code)
	for _, path := range []string{"/api/downstream/native-key-control", "/api/downstream/native-key-recover"} {
		require.Contains(t, request("POST", path, false).Body.String(), "SECURITY_PROOF_REQUIRED")
		require.Equal(t, 200, request("POST", path, true).Code)
		require.Equal(t, 400, request("POST", path+"?force=true", true).Code)
	}
	fixture.keyControlErr = errors.Join(downstream.ErrRelayKeyNotRegistered, errors.New("private cause"))
	notRegistered := request("POST", "/api/downstream/native-key-control", true)
	require.Equal(t, http.StatusConflict, notRegistered.Code)
	require.Contains(t, notRegistered.Body.String(), "RELAY_KEY_COMMAND_NOT_REGISTERED")
	require.NotContains(t, notRegistered.Body.String(), "private cause")
	recovery := request("POST", "/api/downstream/native-key-recover", true)
	require.Equal(t, http.StatusConflict, recovery.Code)
	require.NotContains(t, recovery.Body.String(), "RELAY_KEY_COMMAND_NOT_REGISTERED")
	fixture.keyControlErr = downstream.ErrRelayKeyReceiptNotFound
	missing := request("POST", "/api/downstream/native-key-recover", true)
	require.Equal(t, http.StatusConflict, missing.Code)
	require.Contains(t, missing.Body.String(), "RELAY_KEY_RECEIPT_NOT_FOUND")
	require.NotContains(t, missing.Body.String(), "RELAY_KEY_COMMAND_NOT_REGISTERED")
	fixture.keyControlErr = errors.New("unknown outcome")
	unknown := request("POST", "/api/downstream/native-key-control", true)
	require.Equal(t, http.StatusConflict, unknown.Code)
	require.NotContains(t, unknown.Body.String(), "RELAY_KEY_COMMAND_NOT_REGISTERED")
	require.Equal(t, 7, fixture.keyControlCalls)
	for _, permission := range []string{authz.PermBindingsManage, authz.PermChannelsCredentialsRead, authz.PermChannelsCredentialsWrite} {
		authorization.Permissions = []string{permission}
		require.Equal(t, 403, request("GET", keyPath, false).Code)
		require.Equal(t, 403, request("POST", "/api/downstream/native-key-control", true).Code)
	}
	authorization.Permissions = []string{authz.PermBindingsManage, authz.PermChannelsCredentialsRead, authz.PermChannelsCredentialsWrite}
	authorization.Scope = nativeauth.ChannelScope{NewAPIChannelIDs: []int{70}}
	require.Equal(t, 403, request("GET", keyPath, false).Code)
	require.Equal(t, 403, request("POST", "/api/downstream/native-key-recover", true).Code)
	authorization.Scope = nativeauth.ChannelScope{AllChannels: true}
	authorization.NewAPIChannelRead = false
	require.Equal(t, 403, request("GET", keyPath, false).Code)
	require.Equal(t, 7, fixture.keyControlCalls, "denied calls never reveal or replace credentials")
}

type nativeKeyImpactFixture struct {
	*nativeScopedDownstreamFixture
	checks, validations int
	failure             error
	foreign             bool
}

func (f *nativeKeyImpactFixture) NativeDataEnabled() bool { return !f.foreign }

func (f *nativeKeyImpactFixture) NativeAPIKeyImpact(context.Context, uint, int64) (*downstream.NativeKeyImpact, error) {
	f.checks++
	return &downstream.NativeKeyImpact{Native: true, Channels: []downstream.NativeKeyImpactChannel{}}, f.failure
}
func (f *nativeKeyImpactFixture) ValidateNativeAPIKeyImpact(context.Context, uint, int64, downstream.NativeKeyImpactConfirmation) error {
	f.validations++
	return f.failure
}

func TestNativeKeyImpactAuthorization(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	fixture := &nativeKeyImpactFixture{nativeScopedDownstreamFixture: &nativeScopedDownstreamFixture{}}
	provider := &apiKeyChannelServiceStub{updated: &connector.APIKey{ID: 9}}
	router := gin.New()
	Register(router, &Deps{DownstreamSvc: fixture, ChannelSvc: provider, NativeAuth: NativeAuthMiddleware(verifier)})
	authorization := nativeauth.Authorization{Permissions: []string{authz.PermChannelsCredentialsRead, authz.PermChannelsCredentialsWrite, authz.PermDownstreamRead}, Scope: nativeauth.ChannelScope{AllChannels: true}, NewAPIChannelRead: true}
	request := func(method, path, body string, verified bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		claims := nativeTestClaims(req, []byte(body))
		claims.Version, claims.Root, claims.Verified, claims.Authorization = 2, false, verified, &authorization
		var nonce [16]byte
		_, err := rand.Read(nonce[:])
		require.NoError(t, err)
		claims.Nonce = base64.RawURLEncoding.EncodeToString(nonce[:])
		req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, claims))
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		return out
	}
	path := "/api/channels/7/api-keys/9"
	checkMutationAllowed := func(want bool) {
		t.Helper()
		me := request("GET", "/api/auth/me", "", false)
		require.Equal(t, 200, me.Code, me.Body.String())
		require.Contains(t, me.Body.String(), `"native_key_mutation_allowed":`+strconv.FormatBool(want))
	}
	checkMutationAllowed(true)
	get := request("GET", path+"/native-impact", "", false)
	require.Equal(t, 200, get.Code, get.Body.String())
	require.Equal(t, "no-store", get.Header().Get("Cache-Control"))
	body := `{"name":"approved metadata","native_impact":{"expected_version":"` + strings.Repeat("a", 64) + `","expires_at":"2030-01-01T00:00:00Z"}}`
	require.Contains(t, request("PUT", path, body, false).Body.String(), "SECURITY_PROOF_REQUIRED")
	require.Equal(t, 409, request("PUT", path, `{"name":"no impact"}`, true).Code)
	require.Equal(t, 400, request("DELETE", path, "", true).Code)
	require.Zero(t, provider.updateCalls+provider.deleteCalls)
	require.Equal(t, 200, request("PUT", path, body, true).Code)
	require.NotNil(t, provider.lastUpdate.Name)
	require.Equal(t, "approved metadata", *provider.lastUpdate.Name)
	deleteBody := `{"native_impact":{"expected_version":"` + strings.Repeat("a", 64) + `","expires_at":"2030-01-01T00:00:00Z"}}`
	require.Equal(t, 200, request("DELETE", path, deleteBody, true).Code)
	fixture.failure = errors.New("stale impact")
	require.Equal(t, 409, request("PUT", path, body, true).Code)
	require.Equal(t, 409, request("DELETE", path, deleteBody, true).Code)
	fixture.failure = nil
	authorization.NewAPIChannelRead = false
	checkMutationAllowed(false)
	require.Equal(t, 403, request("GET", path+"/native-impact", "", false).Code)
	require.Equal(t, 403, request("DELETE", path, deleteBody, true).Code)
	authorization.NewAPIChannelRead = true
	authorization.Permissions = []string{authz.PermChannelsCredentialsRead, authz.PermChannelsCredentialsWrite}
	checkMutationAllowed(false)
	require.Equal(t, 403, request("PUT", path, body, true).Code)
	authorization.Permissions = []string{authz.PermChannelsCredentialsRead, authz.PermChannelsCredentialsWrite, authz.PermDownstreamRead}
	authorization.Scope = nativeauth.ChannelScope{UpstreamChannelIDs: []uint{7}}
	checkMutationAllowed(false)
	require.Equal(t, 403, request("GET", path+"/native-impact", "", false).Code)
	require.Equal(t, 403, request("DELETE", path, deleteBody, true).Code)
	authorization.Scope = nativeauth.ChannelScope{AllChannels: true}
	require.Equal(t, 400, request("GET", path+"/native-impact?force=1", "", false).Code)
	require.Equal(t, 1, provider.updateCalls)
	require.Equal(t, 1, provider.deleteCalls, "denied calls cannot reach the supplier")
	fixture.foreign = true
	authorization.NewAPIChannelRead = false
	authorization.Permissions = []string{authz.PermChannelsCredentialsRead, authz.PermChannelsCredentialsWrite}
	authorization.Scope = nativeauth.ChannelScope{UpstreamChannelIDs: []uint{7}}
	checkMutationAllowed(true)
	require.Contains(t, request("GET", path+"/native-impact", "", false).Body.String(), `"native":false`)
	require.Equal(t, 200, request("PUT", path, `{"name":"remote unchanged"}`, true).Code)
	require.Equal(t, 200, request("DELETE", path, "", true).Code, "foreign downstreams retain their original key workflow")
}

type nativeKeyMetadataFixture struct {
	channelService
	page connector.APIKeyPage
}

func (f *nativeKeyMetadataFixture) ListAPIKeys(context.Context, uint, connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	return &f.page, nil
}

func (f *nativeScopedDownstreamFixture) NativeDataEnabled() bool { return true }
func (f *nativeScopedDownstreamFixture) ListChannels(context.Context) ([]downstream.RemoteChannel, error) {
	return f.items, nil
}

func (f *nativeScopedDownstreamFixture) NativeChannelContext(_ context.Context, id int64) (*downstream.NativeChannelContext, error) {
	for _, item := range f.items {
		if item.ID == id {
			return &downstream.NativeChannelContext{DownstreamID: 1, Channel: item}, nil
		}
	}
	return nil, gorm.ErrRecordNotFound
}

func TestNativeScopedAuthorizationAndCollections(t *testing.T) {
	require.ElementsMatch(t, authz.AllPermissions(), nativeauth.Permissions)
	for _, dialect := range []string{"sqlite", "mysql"} {
		t.Run(dialect, func(t *testing.T) {
			db, identity := nativeIdentityStore(t, dialect)
			models := []any{&storage.Channel{}, &storage.MonitorLog{}, &storage.UpstreamAnnouncement{}, &storage.HealthTarget{}, &storage.HealthSnapshot{}, &storage.Downstream{}, &storage.RateSnapshot{}, &storage.RateChangeLog{}, &storage.EventRecord{}, &storage.EventSequenceCounter{}}
			if dialect == "mysql" {
				require.NoError(t, db.Migrator().DropTable(models...))
			}
			require.NoError(t, db.AutoMigrate(models...))
			for _, item := range []storage.Channel{{ID: 7, Name: "allowed-account", Type: storage.ChannelTypeNewAPI}, {ID: 8, Name: "hidden-account", Type: storage.ChannelTypeNewAPI}} {
				require.NoError(t, db.Create(&item).Error)
			}
			require.NoError(t, db.Create(&[]storage.UpstreamAnnouncement{{ChannelID: 7, SourceKey: "a", Content: "allowed-announcement", FirstSeenAt: time.Now()}, {ChannelID: 8, SourceKey: "b", Content: "hidden-announcement", FirstSeenAt: time.Now()}}).Error)
			require.NoError(t, db.Create(&[]storage.MonitorLog{{ChannelID: 7, Job: "balance", StartedAt: time.Now(), FinishedAt: time.Now(), ErrorMessage: "allowed-log"}, {ChannelID: 8, Job: "balance", StartedAt: time.Now(), FinishedAt: time.Now(), ErrorMessage: "hidden-log"}}).Error)
			public, private, err := ed25519.GenerateKey(nil)
			require.NoError(t, err)
			verifier, err := nativeauth.NewVerifier(public)
			require.NoError(t, err)
			runtime := runtimeconfig.New("", "", nil, nil, nil, nil, identity, nil, config.ProxyConfig{}, config.UpstreamConfig{}, nil)
			fixture := &nativeScopedDownstreamFixture{items: []downstream.RemoteChannel{
				{ID: 70, Name: "allowed-local", Binding: &storage.DownstreamKeyBinding{UpstreamChannelID: 8, UpstreamChannelName: "hidden-bound-owner"}, NativeAssociations: []storage.NativeKeyAssociation{{UpstreamChannelID: 7, UpstreamChannelName: "allowed-owner", Active: true, Reason: "matched"}, {UpstreamChannelID: 7, UpstreamChannelName: "allowed-owner", Active: true, Reason: "matched"}, {UpstreamChannelID: 8, UpstreamChannelName: "hidden-owner", Active: true, Reason: "matched"}}},
				{ID: 7, Name: "wrong-namespace-local"}, {ID: 80, Name: "hidden-local"},
			}}
			fixture.items[0].NativeKeyDiagnostics = []downstream.NativeKeyDiagnostic{
				{UpstreamChannelID: 7, UpstreamChannelName: "allowed-diagnostic", UpstreamKeyStatus: "disabled"},
				{UpstreamChannelID: 8, UpstreamChannelName: "hidden-diagnostic", UpstreamKeyStatus: "expired"},
			}

			router := gin.New()
			keys := &nativeKeyMetadataFixture{page: connector.APIKeyPage{Items: []connector.APIKey{{ID: 1, Key: "synthetic-full-key-never-respond", Name: "key-metadata"}}, Total: 1}}
			Register(router, &Deps{DB: db, Runtime: runtime, NativeAuth: NativeAuthMiddleware(verifier), Channels: storage.NewChannels(db), Rates: storage.NewRates(db), ChannelSvc: keys, Announcements: storage.NewUpstreamAnnouncements(db), MonLogs: storage.NewMonitorLogs(db), DownstreamSvc: fixture, Events: eventbus.New(storage.NewEvents(db), slog.New(slog.NewTextHandler(io.Discard, nil)))})
			authorization := nativeauth.Authorization{Permissions: []string{authz.PermChannelsRead, authz.PermChannelsManage, authz.PermLogsRead, authz.PermDownstreamRead, authz.PermEventsRead, authz.PermEventsSubscribe, authz.PermDashboardRead, authz.PermSettingsManage}, Scope: nativeauth.ChannelScope{UpstreamChannelIDs: []uint{7}, NewAPIChannelIDs: []int{70}}, NewAPIChannelRead: true}
			request := func(method, path string, verified bool) *httptest.ResponseRecorder {
				req := httptest.NewRequest(method, path, strings.NewReader(""))
				claims := nativeTestClaims(req, nil)
				var nonce [16]byte
				_, err := rand.Read(nonce[:])
				require.NoError(t, err)
				claims.Nonce = base64.RawURLEncoding.EncodeToString(nonce[:])
				claims.Version, claims.Root, claims.Authorization, claims.Verified = 2, false, &authorization, verified
				req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, claims))
				req.Header.Set("User-Agent", "synthetic-private-agent-never-audit")
				w := httptest.NewRecorder()
				router.ServeHTTP(w, req)
				return w
			}
			for _, path := range []string{"/api/channels", "/api/channels?page=1&page_size=1", "/api/channels?page=2&page_size=1", "/api/announcements?page=1&page_size=1", "/api/monitor-logs?limit=1", "/api/downstream/channels", "/api/downstream/channels/70/context"} {
				resp := request("GET", path, false)
				require.Equal(t, 200, resp.Code, resp.Body.String())
				require.NotContains(t, resp.Body.String(), "hidden")
				require.NotContains(t, resp.Body.String(), "wrong-namespace")
				if strings.Contains(path, "/downstream/channels") {
					require.Contains(t, resp.Body.String(), "allowed-diagnostic")
				}
				if strings.Contains(path, "page=") {
					require.Contains(t, resp.Body.String(), `"total":1`)
				}
			}
			at := time.Now().UTC().Truncate(time.Second)
			require.NoError(t, db.Model(&storage.Channel{}).Where("id = ?", 7).Updates(map[string]any{"last_balance": 12.3456, "last_balance_at": at}).Error)
			target := storage.HealthTarget{ID: 42, DownstreamID: 1, DownstreamChannelID: 70, UpstreamChannelID: 8, Name: "local health", LastSeenAt: at, LastCollectedAt: &at}
			require.NoError(t, db.Create(&target).Error)
			snapshot := storage.HealthSnapshot{TargetID: 42, State: storage.HealthStateDegraded, Reason: "synthetic-health-reason-never-respond", RequestCount: 3, WindowStart: at.Add(-time.Minute), WindowEnd: at, EvaluatedAt: at, StateSince: at}
			require.NoError(t, db.Create(&snapshot).Error)
			balanceReply := request("GET", "/api/downstream/channels/70/context", false)
			require.Contains(t, balanceReply.Body.String(), `"last_balance":12.3456`)
			require.Equal(t, 1, strings.Count(balanceReply.Body.String(), `"last_balance":`), "two matched keys sharing an account do not duplicate its balance")
			require.Contains(t, request("GET", "/api/downstream/channels/70/context", false).Body.String(), `"health":{"status":"forbidden"}`)
			authorization.Permissions = append(authorization.Permissions, authz.PermHealthRead)
			restrictedHealth := request("GET", "/api/downstream/channels/70/context", false)
			require.Contains(t, restrictedHealth.Body.String(), `"health":{"status":"restricted"}`)
			require.NotContains(t, restrictedHealth.Body.String(), `"snapshot"`)
			require.NoError(t, db.Model(&target).Update("upstream_channel_id", 7).Error)
			healthReply := request("GET", "/api/downstream/channels/70/context", false)
			require.Contains(t, healthReply.Body.String(), `"state":"degraded"`)
			require.NotContains(t, healthReply.Body.String(), "synthetic-health-reason")
			permissions := authorization.Permissions
			authorization.Permissions = []string{authz.PermDownstreamRead}
			noFields := request("GET", "/api/downstream/channels/70/context", false)
			require.Equal(t, 200, noFields.Code)
			require.NotContains(t, noFields.Body.String(), "12.3456")
			require.NotContains(t, noFields.Body.String(), `"snapshot"`)
			authorization.Permissions = permissions
			require.NoError(t, db.Migrator().DropTable(&storage.HealthSnapshot{}))
			unavailableHealth := request("GET", "/api/downstream/channels/70/context", false)
			require.Equal(t, 200, unavailableHealth.Code)
			require.Contains(t, unavailableHealth.Body.String(), `"health":{"status":"unavailable"}`)
			require.Contains(t, unavailableHealth.Body.String(), `"last_balance":12.3456`)
			require.NotContains(t, unavailableHealth.Body.String(), "SELECT")
			require.Len(t, fixture.items[0].NativeAssociations, 3, "scope filtering cannot mutate cached context")
			require.Len(t, fixture.items[0].NativeKeyDiagnostics, 2, "scope filtering cannot mutate diagnostic observations")
			require.NotNil(t, fixture.items[0].Binding, "scope filtering cannot remove a binding from shared metadata")
			for _, id := range []string{"7", "80"} {
				require.Equal(t, 404, request("GET", "/api/downstream/channels/"+id+"/context", false).Code)
			}
			require.Equal(t, 400, request("GET", "/api/downstream/channels/070/context", false).Code)
			require.Equal(t, 400, request("GET", "/api/downstream/channels/70/context?refresh=true", false).Code)
			require.Equal(t, 404, request("GET", "/api/channels/8", false).Code)
			require.Equal(t, 404, request("GET", "/api/channels/70", false).Code)
			authorization.Permissions = append(authorization.Permissions, authz.PermChannelsCredentialsRead)
			metadata := request("GET", "/api/channels/7/api-keys", false)
			require.Equal(t, 200, metadata.Code, metadata.Body.String())
			require.NotContains(t, metadata.Body.String(), "synthetic-full-key")
			require.Contains(t, metadata.Body.String(), "key-metadata")
			require.Equal(t, "synthetic-full-key-never-respond", keys.page.Items[0].Key, "response redaction must not mutate inventory/cache")
			require.Equal(t, 403, request("POST", "/api/channels/7/api-keys/1/reveal", true).Code)
			require.Equal(t, 403, request("PUT", "/api/channels/7", true).Code)
			require.Equal(t, 403, request("DELETE", "/api/channels/7", true).Code)
			for _, path := range []string{"/api/health/overview", "/api/settings/config"} {
				require.Equal(t, 403, request("GET", path, false).Code, path)
			}
			for _, path := range []string{"/api/dashboard/summary", "/api/events"} {
				require.Equal(t, 200, request("GET", path, false).Code, path)
			}
			authorization.NewAPIChannelRead = false
			require.Equal(t, 403, request("GET", "/api/downstream/channels", false).Code)
			require.Equal(t, 403, request("GET", "/api/downstream/channels/70/context", false).Code)
			authorization.NewAPIChannelRead = true
			authorization.Permissions = []string{authz.PermLogsRead}
			require.Equal(t, 403, request("GET", "/api/channels", false).Code)
			authorization.Scope = nativeauth.ChannelScope{AllChannels: true}
			require.Equal(t, 403, request("GET", "/api/channels", false).Code, "all-channel scope cannot add feature permissions")
			authorization.Permissions = []string{authz.PermChannelsRead, authz.PermSettingsManage}
			require.Contains(t, request("GET", "/api/channels", false).Body.String(), "hidden-account")
			require.Contains(t, request("PUT", "/api/settings/config", false).Body.String(), "SECURITY_PROOF_REQUIRED")
			authorization.Permissions = []string{"invented:root"}
			require.Equal(t, 401, request("GET", "/api/auth/me", false).Code)
			var audit storage.AuthAuditLog
			require.NoError(t, db.Where("action = ?", "native.request").Last(&audit).Error)
			require.Nil(t, audit.ActorUserID)
			require.Equal(t, "newapi:1", audit.ActorUsername)
			require.Equal(t, "denied_or_failed", audit.Result)
			require.NotContains(t, audit.DetailJSON, "synthetic-private-agent")
			require.Contains(t, audit.DetailJSON, `"actor_subject_id":1`)
			require.Contains(t, audit.DetailJSON, `"request_id":`)
		})
	}
}

func TestNativeWhoamiPreservesSourceBeforeLegacyAuthEnabled(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			var signer *auth.Signer
			if enabled {
				var err error
				signer, err = auth.NewSigner("this-is-a-long-enough-test-token-secret", time.Hour)
				require.NoError(t, err)
			}
			runtime := runtimeconfig.New("", "", nil, nil, nil, signer, nil, nil, config.ProxyConfig{}, config.UpstreamConfig{}, nil)
			resp := nativeAuthRequest(t, runtime, http.MethodGet, "/api/auth/me", "", false)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
			expected, err := json.Marshal(gin.H{"data": gin.H{
				"auth_provider": "newapi", "protocol_version": 1, "native_user_id": 1,
				"username": "newapi:1", "display_name": "fixture-root", "is_super_admin": true,
				"permissions": authz.AllPermissions(), "permissions_version": 0,
				"auth_disabled": false, "elevated_until": 0,
				"native_partial_scope":        false,
				"native_key_mutation_allowed": true,
			}})
			require.NoError(t, err)
			require.JSONEq(t, string(expected), resp.Body.String())
			require.Empty(t, resp.Result().Cookies())
			require.Equal(t, "no-store", resp.Header().Get("Cache-Control"))
		})
	}
}

func TestNativeSelfActionsRequireHostWithoutOpsSideEffects(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql"} {
		t.Run(dialect, func(t *testing.T) {
			db, svc := nativeIdentityStore(t, dialect)
			signer, err := auth.NewSigner("this-is-a-long-enough-test-token-secret", time.Hour)
			require.NoError(t, err)
			var before storage.User
			require.NoError(t, db.First(&before, 1).Error)
			var beforeAudit int64
			require.NoError(t, db.Model(&storage.AuthAuditLog{}).Count(&beforeAudit).Error)
			for _, enabled := range []bool{false, true} {
				currentSigner := signer
				if !enabled {
					currentSigner = nil
				}
				runtime := runtimeconfig.New("", "", nil, nil, nil, currentSigner, svc, nil, config.ProxyConfig{}, config.UpstreamConfig{}, nil)
				for _, route := range []struct{ path, body, action string }{
					{"/api/auth/login", `{"username":"admin","password":"` + testAdminPassword + `"}`, "login"},
					{"/api/auth/password", `{"old_password":"` + testAdminPassword + `","new_password":"brand-new-strong-password"}`, "security"},
					{"/api/auth/step-up", `{"password":"` + testAdminPassword + `"}`, "security"},
					{"/api/auth/logout", "", "logout"},
				} {
					t.Run(strconv.FormatBool(enabled)+route.path, func(t *testing.T) {
						for _, body := range []string{route.body, "invalid-json"} {
							resp := nativeAuthRequest(t, runtime, http.MethodPost, route.path, body, false)
							require.Equal(t, http.StatusConflict, resp.Code, "%s: %s", route.path, resp.Body.String())
							var response map[string]any
							require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &response))
							require.Equal(t, "host_auth_required", response["code"])
							require.Equal(t, route.action, response["action"])
							require.Empty(t, resp.Result().Cookies())
							require.NotContains(t, resp.Body.String(), "expires_at")
						}
					})
				}
			}
			var after storage.User
			require.NoError(t, db.First(&after, 1).Error)
			require.Equal(t, before, after)
			var afterAudit int64
			require.NoError(t, db.Model(&storage.AuthAuditLog{}).Where("action <> ?", "native.request").Count(&afterAudit).Error)
			require.Equal(t, beforeAudit, afterAudit)
		})
	}
}

func TestNativeAuditManagementPreservesPrincipalProvenance(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql"} {
		t.Run(dialect, func(t *testing.T) {
			db, svc := nativeIdentityStore(t, dialect)
			runtime := runtimeconfig.New("", "", nil, nil, nil, nil, svc, nil, config.ProxyConfig{}, config.UpstreamConfig{}, nil)
			resp := nativeAuthRequest(t, runtime, http.MethodPut, "/api/users/1", `{"display_name":"managed by native root"}`, true)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
			var audit storage.AuthAuditLog
			require.NoError(t, db.Where("action = ?", "user.updated").Last(&audit).Error)
			require.Nil(t, audit.ActorUserID)
			require.Equal(t, "newapi:1", audit.ActorUsername)
			require.Equal(t, "user", audit.TargetType)
			require.Equal(t, "1", audit.TargetID)
			require.Equal(t, "success", audit.Result)
			require.Equal(t, "native-auth-fixture", audit.UserAgent)
			require.JSONEq(t, `{"roles":null,"extra_permissions":null,"actor_provider":"newapi","actor_subject_id":1}`, audit.DetailJSON)
			actor := &authz.Principal{NativeProvider: "newapi", NativeUserID: 1, Username: "newapi:1", IsSuperAdmin: true}
			role, err := svc.CreateRole(actor, identity.UpsertRoleInput{Code: "native-fixture", Name: "Fixture"}, "", "")
			require.NoError(t, err)
			user, err := svc.CreateUser(actor, identity.CreateUserInput{Username: "native-created", Password: testAdminPassword, RoleIDs: []uint{role.ID}}, "", "")
			require.NoError(t, err)
			require.Nil(t, user.CreatedByID)
			var grant storage.UserRole
			require.NoError(t, db.Where("user_id = ?", user.ID).First(&grant).Error)
			require.Nil(t, grant.GrantedBy)
			require.NoError(t, svc.RevokeSessions(actor, 1, "", ""))
			for _, action := range []string{"role.created", "user.created", "user.sessions_revoked"} {
				audit = storage.AuthAuditLog{}
				require.NoError(t, db.Where("action = ?", action).Last(&audit).Error)
				require.Nil(t, audit.ActorUserID)
				require.Contains(t, audit.DetailJSON, `"actor_provider":"newapi"`)
			}
			require.ErrorIs(t, svc.DeleteUser(actor, 1, "", ""), identity.ErrLastSuperAdmin)
			require.ErrorIs(t, svc.SetStatus(actor, 1, storage.UserStatusDisabled, "", ""), identity.ErrLastSuperAdmin)
		})
	}
}

func TestNativeAuditPrincipalCopiesDetailAndKeepsLegacySource(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql"} {
		t.Run(dialect, func(t *testing.T) {
			db, svc := nativeIdentityStore(t, dialect)
			actor := &authz.Principal{UserID: 1, Username: "newapi:1", NativeProvider: "newapi", NativeUserID: 1}
			detail := map[string]any{"reason": "fixture", "actor_provider": "spoofed", "actor_subject_id": 999}
			svc.AuditPrincipal(actor, "fixture.native", "user", "1", "denied", "127.0.0.1", "fixture-agent", detail)
			require.Equal(t, map[string]any{"reason": "fixture", "actor_provider": "spoofed", "actor_subject_id": 999}, detail)
			var audit storage.AuthAuditLog
			require.NoError(t, db.Where("action = ?", "fixture.native").Last(&audit).Error)
			require.Nil(t, audit.ActorUserID)
			require.Equal(t, "denied", audit.Result)
			require.Equal(t, "127.0.0.1", audit.IP)
			require.JSONEq(t, `{"reason":"fixture","actor_provider":"newapi","actor_subject_id":1}`, audit.DetailJSON)
			for _, fixture := range []struct {
				action   string
				actor    *authz.Principal
				username string
			}{
				{"fixture.legacy", &authz.Principal{UserID: 1, Username: "admin"}, "admin"},
				{"fixture.system", nil, "system"},
			} {
				svc.AuditPrincipal(fixture.actor, fixture.action, "role", "2", "success", "", "", nil)
				audit = storage.AuthAuditLog{}
				require.NoError(t, db.Where("action = ?", fixture.action).Last(&audit).Error)
				require.Equal(t, fixture.username, audit.ActorUsername)
				if fixture.actor == nil {
					require.Nil(t, audit.ActorUserID)
				} else {
					require.Equal(t, uint(1), *audit.ActorUserID)
				}
				require.Equal(t, "{}", audit.DetailJSON)
			}
		})
	}
}

func TestNativeAuditUserReferencesRejectNativeLegacyID(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql"} {
		t.Run(dialect, func(t *testing.T) {
			db, svc := nativeIdentityStore(t, dialect)
			// Even an accidentally populated legacy ID must never become an Ops reference.
			actor := &authz.Principal{UserID: 1, NativeProvider: "newapi", NativeUserID: 1, Username: "newapi:1", IsSuperAdmin: true}
			role, err := svc.CreateRole(actor, identity.UpsertRoleInput{Code: "reference-fixture", Name: "Fixture"}, "", "")
			require.NoError(t, err)
			user, err := svc.CreateUser(actor, identity.CreateUserInput{Username: "reference-fixture", Password: testAdminPassword, RoleIDs: []uint{role.ID}}, "", "")
			require.NoError(t, err)
			require.Nil(t, user.CreatedByID)
			var grant storage.UserRole
			require.NoError(t, db.Where("user_id = ?", user.ID).First(&grant).Error)
			require.Nil(t, grant.GrantedBy)
		})
	}
}

func nativeTestClaims(req *http.Request, body []byte) nativeauth.Claims {
	now := time.Now().Unix()
	queryHash := sha256.Sum256([]byte(req.URL.RawQuery))
	bodyHash := sha256.Sum256(body)
	binding := sha256.Sum256([]byte(req.Method + "\n" + req.URL.EscapedPath() + "\n" +
		hex.EncodeToString(queryHash[:]) + "\n" + hex.EncodeToString(bodyHash[:])))
	return nativeauth.Claims{
		Version: 1, Issuer: "newapi", Audience: "upstreamops-admin", Provider: "newapi", Root: true,
		Actor: nativeauth.Actor{UserID: 1, Username: "fixture-root", SessionVersion: 1,
			UserAuthVersion: 1, SessionHash: strings.Repeat("a", 64)},
		Binding: hex.EncodeToString(binding[:]), IssuedAt: now, ExpiresAt: now + 30,
		Nonce: base64.RawURLEncoding.EncodeToString(make([]byte, 16)),
	}
}

func signNativeTestClaims(t *testing.T, private ed25519.PrivateKey, claims nativeauth.Claims) string {
	t.Helper()
	payload, err := json.Marshal(claims)
	require.NoError(t, err)
	encoded := "v" + strconv.Itoa(claims.Version) + "." + base64.RawURLEncoding.EncodeToString(payload)
	return encoded + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, []byte(encoded)))
}

func newNativeTestRouter(t *testing.T, verifier *nativeauth.Verifier) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	router := gin.New()
	group := router.Group("/api", NativeAuthMiddleware(verifier), authz.Guard(denyGuard))
	group.GET("/auth/me", func(c *gin.Context) {
		p := authz.FromContext(c)
		require.NotNil(t, p)
		require.Equal(t, int64(1), p.NativeUserID)
		require.Zero(t, p.UserID)
		require.Equal(t, "newapi", p.NativeProvider)
		require.Equal(t, "newapi:1", p.Username)
		require.Equal(t, "fixture-root", p.DisplayName)
		require.True(t, p.IsSuperAdmin)
		require.True(t, p.AllChannels)
		require.Equal(t, authz.AllPermissions(), p.Permissions)
		require.Equal(t, "newapi:1", c.GetString("authSubject"))
		body, err := io.ReadAll(c.Request.Body)
		require.NoError(t, err)
		c.Data(http.StatusOK, "application/octet-stream", body)
	})
	group.GET("/channels/:id", func(c *gin.Context) { c.Status(http.StatusOK) })
	group.PUT("/channels/:id", func(c *gin.Context) { c.Status(http.StatusOK) })
	group.POST("/channels/:id/enable", func(c *gin.Context) { c.Status(http.StatusOK) })
	group.POST("/auth/login", func(c *gin.Context) { c.Status(http.StatusOK) })
	group.POST("/users", func(c *gin.Context) { c.Status(http.StatusOK) })
	group.GET("/undeclared", func(c *gin.Context) { c.Status(http.StatusOK) })
	return router
}

func TestNativeAuthAcceptsOneRequestAndRejectsReplay(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	router := newNativeTestRouter(t, verifier)
	claims := nativeTestClaims(httptest.NewRequest(http.MethodGet, "/api/auth/me", nil), nil)
	token := signNativeTestClaims(t, private, claims)
	for _, want := range []int{http.StatusOK, http.StatusUnauthorized} {
		req := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
		req.Header.Set("X-NewAPI-UpstreamOps-Assertion", token)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		require.Equal(t, want, response.Code)
		require.False(t, strings.Contains(response.Body.String(), token), "assertion must not be reflected")
	}
}

func TestNativeAuthRejectsInvalidAssertions(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name                 string
		mutate               func(*nativeauth.Claims)
		token                func(string) string
		method, target, body string
		want                 int
	}{
		{name: "valid", want: http.StatusOK},
		{name: "missing", token: func(string) string { return "" }},
		{name: "tampered", token: func(raw string) string {
			parts := strings.Split(raw, ".")
			parts[1] = base64.RawURLEncoding.EncodeToString([]byte("{}"))
			return strings.Join(parts, ".")
		}},
		{name: "audience", mutate: func(c *nativeauth.Claims) { c.Audience = "other" }},
		{name: "provider", mutate: func(c *nativeauth.Claims) { c.Provider = "other" }},
		{name: "issuer", mutate: func(c *nativeauth.Claims) { c.Issuer = "other" }},
		{name: "non-root", mutate: func(c *nativeauth.Claims) { c.Root = false }},
		{name: "expired", mutate: func(c *nativeauth.Claims) { c.IssuedAt = 1_700_000_000; c.ExpiresAt = c.IssuedAt + 30 }},
		{name: "future", mutate: func(c *nativeauth.Claims) { c.IssuedAt = 4_000_000_000; c.ExpiresAt = c.IssuedAt + 30 }},
		{name: "ttl", mutate: func(c *nativeauth.Claims) { c.ExpiresAt++ }},
		{name: "method", method: http.MethodPut, target: "/api/channels/1"},
		{name: "object", target: "/api/channels/2"},
		{name: "query", target: "/api/auth/me?scope=2"},
		{name: "body", body: "changed"},
		{name: "version", mutate: func(c *nativeauth.Claims) { c.Version = 2 }},
		{name: "nonce", mutate: func(c *nativeauth.Claims) { c.Nonce = "short" }},
		{name: "user-id", mutate: func(c *nativeauth.Claims) { c.Actor.UserID = 0 }},
		{name: "session-version", mutate: func(c *nativeauth.Claims) { c.Actor.SessionVersion = 0 }},
		{name: "auth-version", mutate: func(c *nativeauth.Claims) { c.Actor.UserAuthVersion = 0 }},
		{name: "username-empty", mutate: func(c *nativeauth.Claims) { c.Actor.Username = "" }},
		{name: "username-long", mutate: func(c *nativeauth.Claims) { c.Actor.Username = strings.Repeat("a", 129) }},
		{name: "session-hash", mutate: func(c *nativeauth.Claims) { c.Actor.SessionHash = "short" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verifier, err := nativeauth.NewVerifier(public)
			require.NoError(t, err)
			router := newNativeTestRouter(t, verifier)
			signedTarget := "/api/auth/me"
			if tc.name == "object" || tc.name == "method" {
				signedTarget = "/api/channels/1"
			}
			claims := nativeTestClaims(httptest.NewRequest(http.MethodGet, signedTarget, nil), nil)
			if tc.mutate != nil {
				tc.mutate(&claims)
			}
			token := signNativeTestClaims(t, private, claims)
			if tc.token != nil {
				token = tc.token(token)
			}
			method, target := tc.method, tc.target
			if method == "" {
				method = http.MethodGet
			}
			if target == "" {
				target = signedTarget
			}
			req := httptest.NewRequest(method, target, strings.NewReader(tc.body))
			req.Header.Set("X-NewAPI-UpstreamOps-Assertion", token)
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			want := tc.want
			if want == 0 {
				want = http.StatusUnauthorized
			}
			require.Equal(t, want, response.Code)
			if token != "" {
				require.False(t, strings.Contains(response.Body.String(), token), "assertion must not be reflected")
			}
		})
	}
}

func TestNativeAuthReplayCapacityFailsClosed(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	router := newNativeTestRouter(t, verifier)
	claims := nativeTestClaims(httptest.NewRequest(http.MethodGet, "/api/auth/me", nil), nil)
	for i := range 4097 {
		nonce := make([]byte, 16)
		binary.BigEndian.PutUint64(nonce, uint64(i))
		claims.Nonce = base64.RawURLEncoding.EncodeToString(nonce)
		req := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
		req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, claims))
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		want := http.StatusOK
		if i == 4096 {
			want = http.StatusServiceUnavailable
		}
		require.Equal(t, want, response.Code, "request index %d", i)
	}
}

type nativeUnreadableBody struct{}

func (nativeUnreadableBody) Read([]byte) (int, error) { return 0, errors.New("fixture read failure") }
func (nativeUnreadableBody) Close() error             { return nil }

func TestNativeAuthBodyLimitsAndNilVerifier(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name        string
		body        io.ReadCloser
		nilVerifier bool
		want        int
	}{
		{name: "oversize", body: io.NopCloser(strings.NewReader(strings.Repeat("x", (16<<20)+1))), want: http.StatusRequestEntityTooLarge},
		{name: "read-error", body: nativeUnreadableBody{}, want: http.StatusBadRequest},
		{name: "nil-verifier", nilVerifier: true, want: http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verifier, err := nativeauth.NewVerifier(public)
			require.NoError(t, err)
			if tc.nilVerifier {
				verifier = nil
			}
			router := newNativeTestRouter(t, verifier)
			req := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
			claims := nativeTestClaims(req, nil)
			if tc.body != nil {
				req.Body = tc.body
			}
			req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, claims))
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			require.Equal(t, tc.want, response.Code)
		})
	}
}

func TestNativeAuthGuardRequiresBoundSecurityProof(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	for _, verified := range []bool{false, true} {
		t.Run(strconv.FormatBool(verified), func(t *testing.T) {
			verifier, err := nativeauth.NewVerifier(public)
			require.NoError(t, err)
			router := newNativeTestRouter(t, verifier)
			body := []byte(`{"name":"fixture"}`)
			req := httptest.NewRequest(http.MethodPost, "/api/users?scope=1", bytes.NewReader(body))
			claims := nativeTestClaims(req, body)
			claims.Verified = verified
			req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, claims))
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			if verified {
				require.Equal(t, http.StatusOK, response.Code)
			} else {
				require.Equal(t, http.StatusForbidden, response.Code)
				queryHash := sha256.Sum256([]byte(req.URL.RawQuery))
				bodyHash := sha256.Sum256(body)
				expected, err := json.Marshal(gin.H{
					"error": "该操作需要安全验证", "code": "SECURITY_PROOF_REQUIRED",
					"operation": gin.H{"method": http.MethodPost, "path": "/api/users",
						"query_hash": hex.EncodeToString(queryHash[:]), "body_hash": hex.EncodeToString(bodyHash[:])},
				})
				require.NoError(t, err)
				require.JSONEq(t, string(expected), response.Body.String())
			}
		})
	}
}

func TestNativeAuthPublicAndUndeclaredRoutesRemainGuarded(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	router := newNativeTestRouter(t, verifier)
	login := httptest.NewRequest(http.MethodPost, "/api/auth/login", nil)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, login)
	require.Equal(t, http.StatusUnauthorized, response.Code)
	req := httptest.NewRequest(http.MethodGet, "/api/undeclared", nil)
	req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, nativeTestClaims(req, nil)))
	response = httptest.NewRecorder()
	router.ServeHTTP(response, req)
	require.Equal(t, http.StatusForbidden, response.Code)
	require.Contains(t, response.Body.String(), "route_not_declared")
}

func TestNativeAuthRestoresRequestBody(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	router := newNativeTestRouter(t, verifier)
	body := []byte("request-body")
	req := httptest.NewRequest(http.MethodGet, "/api/auth/me", bytes.NewReader(body))
	req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, nativeTestClaims(req, body)))
	response := httptest.NewRecorder()
	router.ServeHTTP(response, req)
	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, body, response.Body.Bytes())
}

func TestNativeAuthGuardFailsClosedWithoutOperation(t *testing.T) {
	router := gin.New()
	router.Use(func(c *gin.Context) {
		authz.WithPrincipal(c, &authz.Principal{NativeProvider: "newapi", NativeUserID: 1,
			IsSuperAdmin: true, ElevatedUntil: time.Now().Add(time.Hour)})
	}, authz.Guard(denyGuard))
	router.POST("/api/users", func(c *gin.Context) { c.Status(http.StatusOK) })
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/api/users", nil))
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
}

func TestNativeAuthRegisterPrefersNativeMiddleware(t *testing.T) {
	public, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	runtime := runtimeconfig.New("", "", nil, nil, nil, nil, nil, nil, config.ProxyConfig{}, config.UpstreamConfig{}, nil)
	router := gin.New()
	Register(router, &Deps{Runtime: runtime, NativeAuth: NativeAuthMiddleware(verifier)})
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, "/api/auth/me"},
		{http.MethodPost, "/api/auth/login"},
	} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(route.method, route.path, nil))
		require.Equal(t, http.StatusUnauthorized, response.Code)
	}
}

func newAuthTestRig(t *testing.T) (*gin.Engine, *runtimeconfig.Manager, *identity.Service, func()) {
	t.Helper()
	gin.SetMode(gin.TestMode)

	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "auth-test.db")), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.AutoMigrate(&storage.User{}, &storage.Role{}, &storage.UserRole{},
		&storage.UserChannelGrant{}, &storage.AuthAuditLog{}); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	cleanup := func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	identitySvc := identity.NewService(db, log)
	if err := identitySvc.EnsureBootstrapAdmin(config.AuthConfig{
		Enabled:  true,
		Username: "admin",
		Password: testAdminPassword,
	}); err != nil {
		cleanup()
		t.Fatalf("bootstrap admin: %v", err)
	}
	signer, err := auth.NewSigner("this-is-a-long-enough-test-token-secret", time.Hour)
	if err != nil {
		cleanup()
		t.Fatalf("NewSigner: %v", err)
	}
	runtime := runtimeconfig.New(
		"", "", nil, nil, nil, signer, identitySvc, nil,
		config.ProxyConfig{}, config.UpstreamConfig{}, nil,
	)
	deps := &Deps{Runtime: runtime}
	router := gin.New()
	apiGroup := router.Group("/api")
	apiGroup.Use(runtime.AuthMiddleware())
	registerAuth(apiGroup, deps)
	return router, runtime, identitySvc, cleanup
}

func TestLoginSetsHTTPOnlyCookieAndLogoutClearsIt(t *testing.T) {
	router, runtime, _, cleanup := newAuthTestRig(t)
	defer cleanup()

	body, _ := json.Marshal(loginInput{Username: "admin", Password: testAdminPassword})
	request := httptest.NewRequest(http.MethodPost, "/api/auth/login", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("login status = %d, body = %s", response.Code, response.Body.String())
	}
	if strings.Contains(response.Body.String(), "token") {
		t.Fatalf("login response leaked token: %s", response.Body.String())
	}
	cookies := response.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != authCookieName || !cookies[0].HttpOnly {
		t.Fatalf("unexpected login cookies: %#v", cookies)
	}
	if cookies[0].SameSite != http.SameSiteLaxMode {
		t.Fatalf("SameSite = %v, want Lax", cookies[0].SameSite)
	}

	logoutRequest := httptest.NewRequest(http.MethodPost, "/api/auth/logout", nil)
	logoutRequest.AddCookie(cookies[0])
	logoutResponse := httptest.NewRecorder()
	router.ServeHTTP(logoutResponse, logoutRequest)
	if logoutResponse.Code != http.StatusOK {
		t.Fatalf("logout status = %d", logoutResponse.Code)
	}
	logoutCookies := logoutResponse.Result().Cookies()
	if len(logoutCookies) != 1 || logoutCookies[0].MaxAge >= 0 {
		t.Fatalf("logout did not clear cookie: %#v", logoutCookies)
	}
	_ = runtime
}

func TestLoginWrongPasswordRejected(t *testing.T) {
	router, _, _, cleanup := newAuthTestRig(t)
	defer cleanup()

	body, _ := json.Marshal(loginInput{Username: "admin", Password: "wrong-password-here"})
	request := httptest.NewRequest(http.MethodPost, "/api/auth/login", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("wrong password status = %d, body = %s", response.Code, response.Body.String())
	}
	if response.Result().Cookies() != nil && len(response.Result().Cookies()) > 0 {
		t.Fatalf("失败登录不应下发 cookie: %#v", response.Result().Cookies())
	}
}

func TestWhoamiReturnsPrincipalView(t *testing.T) {
	router, _, _, cleanup := newAuthTestRig(t)
	defer cleanup()

	// 登录拿 cookie。
	loginBody, _ := json.Marshal(loginInput{Username: "admin", Password: testAdminPassword})
	loginReq := httptest.NewRequest(http.MethodPost, "/api/auth/login", bytes.NewReader(loginBody))
	loginReq.Header.Set("Content-Type", "application/json")
	loginResp := httptest.NewRecorder()
	router.ServeHTTP(loginResp, loginReq)
	if loginResp.Code != http.StatusOK {
		t.Fatalf("login status = %d", loginResp.Code)
	}
	cookie := loginResp.Result().Cookies()[0]

	// 带 cookie 查询 /auth/me。
	meReq := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
	meReq.AddCookie(cookie)
	meResp := httptest.NewRecorder()
	router.ServeHTTP(meResp, meReq)
	if meResp.Code != http.StatusOK {
		t.Fatalf("whoami status = %d, body = %s", meResp.Code, meResp.Body.String())
	}
	var payload struct {
		Data struct {
			Username     string   `json:"username"`
			IsSuperAdmin bool     `json:"is_super_admin"`
			Permissions  []string `json:"permissions"`
		} `json:"data"`
	}
	if err := json.Unmarshal(meResp.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode whoami: %v", err)
	}
	if payload.Data.Username != "admin" || !payload.Data.IsSuperAdmin {
		t.Fatalf("whoami 返回错误: %+v", payload.Data)
	}
	if len(payload.Data.Permissions) == 0 {
		t.Fatal("whoami 应返回权限视图")
	}
}

func TestWhoamiRequiresAuth(t *testing.T) {
	router, _, _, cleanup := newAuthTestRig(t)
	defer cleanup()

	req := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)
	if resp.Code != http.StatusUnauthorized {
		t.Fatalf("无凭据 whoami status = %d, want 401", resp.Code)
	}
}

func TestStepUpGrantsElevatedWindow(t *testing.T) {
	router, runtime, identitySvc, cleanup := newAuthTestRig(t)
	defer cleanup()

	// 登录。
	loginBody, _ := json.Marshal(loginInput{Username: "admin", Password: testAdminPassword})
	loginReq := httptest.NewRequest(http.MethodPost, "/api/auth/login", bytes.NewReader(loginBody))
	loginReq.Header.Set("Content-Type", "application/json")
	loginResp := httptest.NewRecorder()
	router.ServeHTTP(loginResp, loginReq)
	cookie := loginResp.Result().Cookies()[0]

	// step-up：错口令 401。
	badBody, _ := json.Marshal(stepUpInput{Password: "wrong-password"})
	badReq := httptest.NewRequest(http.MethodPost, "/api/auth/step-up", bytes.NewReader(badBody))
	badReq.Header.Set("Content-Type", "application/json")
	badReq.AddCookie(cookie)
	badResp := httptest.NewRecorder()
	router.ServeHTTP(badResp, badReq)
	if badResp.Code != http.StatusUnauthorized {
		t.Fatalf("step-up 错口令 status = %d, body = %s", badResp.Code, badResp.Body.String())
	}

	// step-up：对口令成功并下发带 Elev 的 cookie。
	goodBody, _ := json.Marshal(stepUpInput{Password: testAdminPassword})
	goodReq := httptest.NewRequest(http.MethodPost, "/api/auth/step-up", bytes.NewReader(goodBody))
	goodReq.Header.Set("Content-Type", "application/json")
	goodReq.AddCookie(cookie)
	goodResp := httptest.NewRecorder()
	router.ServeHTTP(goodResp, goodReq)
	if goodResp.Code != http.StatusOK {
		t.Fatalf("step-up status = %d, body = %s", goodResp.Code, goodResp.Body.String())
	}
	elevatedCookie := goodResp.Result().Cookies()[0]

	// 用提权后的 cookie 请求 /auth/me，应看到 elevated_until > 0。
	meReq := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
	meReq.AddCookie(elevatedCookie)
	meResp := httptest.NewRecorder()
	router.ServeHTTP(meResp, meReq)
	var payload struct {
		Data struct {
			ElevatedUntil int64 `json:"elevated_until"`
		} `json:"data"`
	}
	if err := json.Unmarshal(meResp.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode whoami: %v", err)
	}
	if payload.Data.ElevatedUntil <= 0 {
		t.Fatalf("提权后 elevated_until 应为正, body = %s", meResp.Body.String())
	}

	_ = runtime
	_ = identitySvc
}

func TestChangeOwnPasswordResignsSession(t *testing.T) {
	router, _, _, cleanup := newAuthTestRig(t)
	defer cleanup()

	loginBody, _ := json.Marshal(loginInput{Username: "admin", Password: testAdminPassword})
	loginReq := httptest.NewRequest(http.MethodPost, "/api/auth/login", bytes.NewReader(loginBody))
	loginReq.Header.Set("Content-Type", "application/json")
	loginResp := httptest.NewRecorder()
	router.ServeHTTP(loginResp, loginReq)
	cookie := loginResp.Result().Cookies()[0]

	// 改密。
	newPassword := "brand-new-strong-password"
	body, _ := json.Marshal(changePasswordInput{OldPassword: testAdminPassword, NewPassword: newPassword})
	req := httptest.NewRequest(http.MethodPost, "/api/auth/password", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK {
		t.Fatalf("change password status = %d, body = %s", resp.Code, resp.Body.String())
	}

	// 新 cookie 应能直接用（服务端已重签）。
	newCookie := resp.Result().Cookies()[0]
	meReq := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
	meReq.AddCookie(newCookie)
	meResp := httptest.NewRecorder()
	router.ServeHTTP(meResp, meReq)
	if meResp.Code != http.StatusOK {
		t.Fatalf("改密后新会话 whoami status = %d, body = %s", meResp.Code, meResp.Body.String())
	}

	// 旧 cookie 必须失效。
	oldReq := httptest.NewRequest(http.MethodGet, "/api/auth/me", nil)
	oldReq.AddCookie(cookie)
	oldResp := httptest.NewRecorder()
	router.ServeHTTP(oldResp, oldReq)
	if oldResp.Code != http.StatusUnauthorized {
		t.Fatalf("改密后旧会话 status = %d, want 401", oldResp.Code)
	}

	// 新口令可登录、旧口令不可登录。
	loginOld, _ := json.Marshal(loginInput{Username: "admin", Password: testAdminPassword})
	r1 := httptest.NewRequest(http.MethodPost, "/api/auth/login", bytes.NewReader(loginOld))
	r1.Header.Set("Content-Type", "application/json")
	w1 := httptest.NewRecorder()
	router.ServeHTTP(w1, r1)
	if w1.Code != http.StatusUnauthorized {
		t.Fatalf("旧口令登录 status = %d, want 401", w1.Code)
	}
	loginNew, _ := json.Marshal(loginInput{Username: "admin", Password: newPassword})
	r2 := httptest.NewRequest(http.MethodPost, "/api/auth/login", bytes.NewReader(loginNew))
	r2.Header.Set("Content-Type", "application/json")
	w2 := httptest.NewRecorder()
	router.ServeHTTP(w2, r2)
	if w2.Code != http.StatusOK {
		t.Fatalf("新口令登录 status = %d", w2.Code)
	}
}

// Signed worker assertions and the host command grant are independent gates.
type nativeScopedStrategyFixture struct {
	strategyService
	body   string
	writes int
}

func (f *nativeScopedStrategyFixture) PrepareNativeExecution(context.Context, uint, uint, string) (*strategyservice.NativeStrategyCommand, error) {
	return &strategyservice.NativeStrategyCommand{Body: f.body}, nil
}
func (f *nativeScopedStrategyFixture) PrepareNativeOverride(context.Context, uint, uint, string) (*strategyservice.NativeStrategyCommand, error) {
	panic("partial scope must not reach override preparation")
}
func (f *nativeScopedStrategyFixture) ExecuteNative(context.Context, uint, uint, string, []byte, bool) (*strategyservice.ExecutionDetail, error) {
	f.writes++
	return &strategyservice.ExecutionDetail{StrategyExecutionRun: storage.StrategyExecutionRun{ID: 1, ErrorMessage: "hidden-diagnostic"}, Steps: []storage.StrategyExecutionStep{{ErrorMessage: "hidden-step", BeforeJSON: "hidden-before", AfterJSON: "hidden-after"}}}, nil
}
func (f *nativeScopedStrategyFixture) ExecuteNativeOverride(context.Context, uint, uint, string, []byte, bool) (*strategyservice.ExecutionDetail, error) {
	panic("partial scope must not reach override execution")
}

func TestNativeScopedManualStrategyCommand(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	fixture := &nativeScopedStrategyFixture{body: `{"command_id":"scope-strategy-command-0001","channels":[{"id":70,"expected_version":"` + strings.Repeat("a", 64) + `","priority":2}]}`}
	router := gin.New()
	Register(router, &Deps{NativeAuth: NativeAuthMiddleware(verifier), StrategySvc: fixture})
	authorization := nativeauth.Authorization{Permissions: []string{authz.PermStrategyRead, authz.PermStrategyExecute}, Scope: nativeauth.ChannelScope{NewAPIChannelIDs: []int{70}}, NewAPIChannelRead: true}
	request := func(method, path, body string, verified bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		claims := nativeTestClaims(req, []byte(body))
		claims.Version, claims.Root, claims.Verified, claims.Authorization = 2, false, verified, &authorization
		claims.Nonce = base64.RawURLEncoding.EncodeToString([]byte(eventbus.NewID())[:16])
		req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, claims))
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		return w
	}
	require.Equal(t, 200, request("GET", "/api/strategy/plans/1/native-command?action_id=1", "", false).Code)
	fixture.body = strings.Replace(fixture.body, `"id":70`, `"id":80`, 1)
	require.Equal(t, 403, request("GET", "/api/strategy/plans/1/native-command?action_id=1", "", false).Code)
	require.Equal(t, 403, request("POST", "/api/strategy/plans/1/native-execute?action_id=1", fixture.body, true).Code)
	fixture.body = strings.Replace(fixture.body, `"id":80`, `"id":70`, 1)
	require.Equal(t, 403, request("POST", "/api/strategy/plans/1/native-execute?action_id=1", fixture.body, false).Code)
	require.Zero(t, fixture.writes)
	for _, path := range []string{"/api/strategy/plans/1/native-override-execute?action_id=1", "/api/strategy/plans/1/native-pricing-execute?action_id=1", "/api/strategy/native-automation"} {
		require.Equal(t, 403, request("POST", path, fixture.body, true).Code)
	}
	result := request("POST", "/api/strategy/plans/1/native-execute?action_id=1", fixture.body, true)
	require.Equal(t, 200, result.Code, result.Body.String())
	require.NotContains(t, result.Body.String(), "hidden")
	require.Equal(t, 1, fixture.writes)
	authorization.Scope.NewAPIChannelIDs = []int{80}
	require.Equal(t, 403, request("POST", "/api/strategy/plans/1/native-recover?action_id=1", fixture.body, true).Code)
	require.Equal(t, 1, fixture.writes, "changed scope also gates recovery")
}

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/externalapi"
	healthservice "github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type probeSourceChannelFixture struct {
	channelService
	groups func(context.Context, uint) ([]connector.APIKeyGroup, error)
	keys   func(context.Context, uint, connector.APIKeyQuery) (*connector.APIKeyPage, error)
}

func (f probeSourceChannelFixture) ListAPIKeyGroups(ctx context.Context, id uint) ([]connector.APIKeyGroup, error) {
	return f.groups(ctx, id)
}

func (f probeSourceChannelFixture) ListAPIKeys(ctx context.Context, id uint, query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	return f.keys(ctx, id, query)
}

func TestHealthReadCannotContactProvidersOrSyncTargets(t *testing.T) {
	for _, tc := range []struct {
		name                              string
		native, external, partial, manage bool
	}{
		{name: "standalone reader"},
		{name: "standalone manager", manage: true},
		{name: "native reader", native: true},
		{name: "native manager", native: true, manage: true},
		{name: "partial native manager", native: true, manage: true, partial: true},
		{name: "external reader", external: true},
		{name: "external manager", external: true, manage: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := gin.New()
			prefix := "/api/health"
			if tc.external {
				prefix = "/v1/health"
				scopes := []string{externalapi.ScopeHealthRead}
				if tc.manage {
					scopes = append(scopes, externalapi.ScopeHealthManage)
				}
				r.Use(func(c *gin.Context) {
					c.Set(externalAuthorizedClientKey, &externalapi.AuthorizedClient{Permissions: externalapi.ClientPermissions{Scopes: scopes}})
				}, externalRouteGuard(nil))
			} else {
				p := &authz.Principal{Permissions: []string{authz.PermHealthRead}, AllChannels: !tc.partial}
				if tc.native {
					p.NativeProvider = "newapi"
				}
				if tc.manage {
					p.Permissions = append(p.Permissions, authz.PermHealthManage)
				}
				r.Use(func(c *gin.Context) { authz.WithPrincipal(c, p) }, authz.Guard(nil), nativeScopeGuard())
			}
			calls := 0
			for _, route := range []string{"/settings", "/targets", "/probe-sources"} {
				r.GET(prefix+route, func(c *gin.Context) { calls++; c.Status(http.StatusNoContent) })
			}
			check := func(path string, status int) {
				t.Helper()
				before := calls
				rec := httptest.NewRecorder()
				r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, prefix+path, nil))
				require.Equal(t, status, rec.Code, path)
				if status == http.StatusNoContent {
					before++
				}
				require.Equal(t, before, calls, path)
			}
			action := http.StatusForbidden
			if tc.manage && !tc.partial {
				action = http.StatusNoContent
			}
			check("/probe-sources", action)
			check("/probe-sources?channel_id=1&groups_only=true", action)
			syncStatus := action
			if tc.external {
				syncStatus = http.StatusBadRequest
			}
			for _, path := range []string{"/settings", "/targets"} {
				check(path, http.StatusNoContent)
				check(path+"?sync=false", http.StatusNoContent)
				check(path+"?sync=true", syncStatus)
			}
		})
	}
}

func TestHealthProbeSourcesFiltersRequestsAndKeepsCredentialsPrivate(t *testing.T) {
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	for _, name := range []string{"selected", "unrelated"} {
		require.NoError(t, channels.Create(&storage.Channel{Name: name, Type: storage.ChannelTypeSub2API, SiteURL: "https://example.test", Username: "u", PasswordCipher: "x"}))
	}
	for _, tc := range []struct {
		query                string
		status, groups, keys int
	}{
		{"?channel_id=1", 200, 1, 1},
		{"?channel_id=1&groups_only=true", 200, 1, 0},
		{"", 200, 2, 2},
		{"?channel_id=0", 400, 0, 0},
		{"?channel_id=", 400, 0, 0},
		{"?channel_id=bad", 400, 0, 0},
		{"?channel_id=1&channel_id=2", 400, 0, 0},
		{"?channel_id=99", 404, 0, 0},
		{"?channel_id=1&groups_only=", 400, 0, 0},
	} {
		t.Run(tc.query, func(t *testing.T) {
			groupCalls, keyCalls := make(chan uint, 4), make(chan uint, 4)
			page := &connector.APIKeyPage{Items: []connector.APIKey{{ID: 11, Key: "synthetic-secret", Name: "metadata"}}, Page: 1, Pages: 1}
			fixture := probeSourceChannelFixture{
				groups: func(_ context.Context, id uint) ([]connector.APIKeyGroup, error) {
					groupCalls <- id
					if id == 2 {
						return nil, errors.New("status 401: https://example.test/?token=synthetic-secret")
					}
					return []connector.APIKeyGroup{{Name: "current group"}}, nil
				},
				keys: func(_ context.Context, id uint, _ connector.APIKeyQuery) (*connector.APIKeyPage, error) {
					keyCalls <- id
					return page, nil
				},
			}
			router := gin.New()
			registerHealth(router.Group("/api"), &Deps{Channels: channels, ChannelSvc: fixture})
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/health/probe-sources"+tc.query, nil))
			require.Equal(t, tc.status, response.Code, response.Body.String())
			assert.Len(t, groupCalls, tc.groups)
			assert.Len(t, keyCalls, tc.keys)
			assert.NotContains(t, response.Body.String(), "synthetic-secret")
			assert.Equal(t, "synthetic-secret", page.Items[0].Key, "redaction must not mutate connector inventory")
			if tc.groups == 1 {
				assert.Equal(t, uint(1), <-groupCalls)
			}
			if tc.keys == 1 {
				assert.Equal(t, uint(1), <-keyCalls)
			}
			if tc.query == "" {
				assert.Contains(t, response.Body.String(), "HTTP 401")
			}
		})
	}
	// A channel filter is not a replacement for the existing native scope guard.
	router := gin.New()
	router.Use(func(c *gin.Context) { authz.WithPrincipal(c, &authz.Principal{NativeProvider: "newapi"}); c.Next() }, nativeScopeGuard())
	registerHealth(router.Group("/api"), &Deps{})
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/health/probe-sources?channel_id=1&groups_only=true", nil))
	assert.Equal(t, 403, response.Code)
}

func TestHealthProbeSourcesTimeoutKeepsOtherProvidersAvailable(t *testing.T) {
	previousChannel, previousTotal := healthProbeSourcesChannelTimeout, healthProbeSourcesTotalTimeout
	healthProbeSourcesChannelTimeout, healthProbeSourcesTotalTimeout = 10*time.Millisecond, 25*time.Millisecond
	t.Cleanup(func() {
		healthProbeSourcesChannelTimeout, healthProbeSourcesTotalTimeout = previousChannel, previousTotal
	})
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	for _, name := range []string{"slow", "fast"} {
		require.NoError(t, channels.Create(&storage.Channel{Name: name, Type: storage.ChannelTypeSub2API, SiteURL: "https://example.test", Username: "u", PasswordCipher: "x"}))
	}
	fixture := probeSourceChannelFixture{
		groups: func(ctx context.Context, id uint) ([]connector.APIKeyGroup, error) {
			if id == 1 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return []connector.APIKeyGroup{{Name: "available"}}, nil
		},
		keys: func(_ context.Context, _ uint, _ connector.APIKeyQuery) (*connector.APIKeyPage, error) {
			return nil, nil
		},
	}
	router := gin.New()
	registerHealth(router.Group("/api"), &Deps{Channels: channels, ChannelSvc: fixture})
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/health/probe-sources", nil))
	require.Equal(t, 200, response.Code)
	var body struct {
		Data []healthProbeSource `json:"data"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Len(t, body.Data, 2)
	assert.Contains(t, body.Data[0].Error, "timed out")
	assert.Empty(t, body.Data[1].Error)
	assert.Equal(t, "available", body.Data[1].Groups[0].Name)
}

type currentHealthSettingsFixture struct {
	healthService
	view           healthservice.SettingsView
	includeRetired bool
}

func (f *currentHealthSettingsFixture) Settings(includeRetired bool) (*healthservice.SettingsView, error) {
	f.includeRetired = includeRetired
	view := f.view
	view.Targets = append([]healthservice.SettingsTarget(nil), f.view.Targets...)
	return &view, nil
}

func TestHealthSettingsUsesCurrentInventoryWithoutDeletingHistory(t *testing.T) {
	retired := time.Now().UTC().Add(-time.Hour)
	targets := []healthservice.SettingsTarget{
		{HealthTarget: storage.HealthTarget{ID: 1, DownstreamID: 1, DownstreamChannelID: 10, Name: "Old name", Enabled: false}, DownstreamGroups: []string{"Removed"}},
		{HealthTarget: storage.HealthTarget{ID: 2, DownstreamID: 1, DownstreamChannelID: 20, Name: "Invalid-only"}, DownstreamGroups: []string{"Removed"}},
		{HealthTarget: storage.HealthTarget{ID: 3, DownstreamID: 1, DownstreamChannelID: 30, Name: "Deleted channel"}, DownstreamGroups: []string{"Valid"}},
		{HealthTarget: storage.HealthTarget{ID: 4, DownstreamID: 1, DownstreamChannelID: 40, Name: "Retired", RetiredAt: &retired}, DownstreamGroups: []string{"Valid"}},
		{HealthTarget: storage.HealthTarget{ID: 5, DownstreamID: 1, DownstreamChannelID: 50, Name: "Ungrouped"}},
		{HealthTarget: storage.HealthTarget{ID: 6, DownstreamID: 2, DownstreamChannelID: 20, Name: "Foreign downstream"}, DownstreamGroups: []string{"Foreign"}},
	}
	inventory := &downstream.NativeInventory{
		DownstreamID: 1,
		Channels: []nativedata.Channel{
			{ID: 10, Name: "Current name", Group: " Valid,Removed,Valid ", Status: 2},
			{ID: 20, Name: "Invalid-only", Group: "Removed"},
			{ID: 40, Name: "Retired", Group: "Valid"},
			{ID: 50, Name: "Ungrouped"},
		},
		// Removed groups can still be returned by the management pricing API
		// and remain on real channel rows after deletion from group settings.
		GroupRatios:      map[string]float64{"Valid": 0, "Removed": 1},
		MonitoringGroups: []string{"Valid"},
	}
	for _, tc := range []struct {
		name, query string
		inventory   *downstream.NativeInventory
		err         error
		history     bool
		status      int
	}{
		{name: "default current", inventory: inventory, status: 200},
		{name: "explicit current", query: "?include_retired=false", inventory: inventory, status: 200},
		{name: "explicit history", query: "?include_retired=true", inventory: inventory, history: true, status: 200},
		{name: "inventory failure", inventory: inventory, err: errors.New("inventory unavailable"), status: 503},
		{name: "missing group inventory", inventory: &downstream.NativeInventory{DownstreamID: 1, Channels: inventory.Channels}, status: 503},
		{name: "old gateway without monitoring groups", inventory: &downstream.NativeInventory{DownstreamID: 1, Channels: inventory.Channels, GroupRatios: inventory.GroupRatios}, status: 503},
		{name: "legacy deployment", status: 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &currentHealthSettingsFixture{view: healthservice.SettingsView{Targets: targets}}
			router := gin.New()
			registerHealth(router.Group("/api"), &Deps{HealthSvc: svc, DownstreamSvc: currentInventoryFixture{inventory: tc.inventory, err: tc.err}})
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/health/settings"+tc.query, nil))
			require.Equal(t, tc.status, response.Code, response.Body.String())
			assert.Equal(t, tc.history, svc.includeRetired)
			assert.Equal(t, targets, svc.view.Targets, "read projection must preserve stored history and operator settings")
			if tc.status != 200 {
				assert.NotContains(t, response.Body.String(), "targets")
				return
			}
			var body struct {
				Data healthservice.SettingsView `json:"data"`
			}
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
			if tc.history || tc.inventory == nil {
				assert.Equal(t, targets, body.Data.Targets)
				return
			}
			require.Len(t, body.Data.Targets, 3)
			assert.Equal(t, uint(1), body.Data.Targets[0].ID)
			assert.Equal(t, "Current name", body.Data.Targets[0].Name)
			assert.Equal(t, 2, body.Data.Targets[0].RemoteStatus)
			assert.False(t, body.Data.Targets[0].Enabled, "a read must preserve the operator's monitoring switch")
			assert.Equal(t, []string{"Valid"}, body.Data.Targets[0].DownstreamGroups)
			assert.Equal(t, uint(5), body.Data.Targets[1].ID)
			assert.NotNil(t, body.Data.Targets[1].DownstreamGroups, "ungrouped channels must return an array")
			assert.Empty(t, body.Data.Targets[1].DownstreamGroups)
			assert.Equal(t, targets[5], body.Data.Targets[2], "native metadata must not filter foreign downstreams")
		})
	}
}

type dedicatedProbeChannelServiceStub struct {
	channelService
	groups           []connector.APIKeyGroup
	created          *connector.APIKey
	createErr        error
	createCalls      int
	deleteErr        error
	createChannelID  uint
	createRequest    connector.APIKeyCreateRequest
	deletedChannelID uint
	deletedKeyID     int64
}

func (s *dedicatedProbeChannelServiceStub) ListAPIKeyGroups(
	context.Context,
	uint,
) ([]connector.APIKeyGroup, error) {
	return s.groups, nil
}

func (s *dedicatedProbeChannelServiceStub) CreateAPIKey(
	_ context.Context,
	channelID uint,
	request connector.APIKeyCreateRequest,
) (*connector.APIKey, error) {
	s.createCalls++
	s.createChannelID = channelID
	s.createRequest = request
	if s.createErr != nil {
		return nil, s.createErr
	}
	if s.created == nil {
		return nil, nil
	}
	copy := *s.created
	copy.Name = request.Name
	return &copy, nil
}

func (s *dedicatedProbeChannelServiceStub) ListAPIKeys(context.Context, uint, connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	if s.created == nil {
		return &connector.APIKeyPage{Pages: 1}, nil
	}
	copy := *s.created
	copy.Name = s.createRequest.Name
	return &connector.APIKeyPage{Items: []connector.APIKey{copy}, Total: 1, Pages: 1}, nil
}
func (s *dedicatedProbeChannelServiceStub) APIKeyQuotaUnit(context.Context, uint) (float64, error) {
	return 1, nil
}

func (s *dedicatedProbeChannelServiceStub) FindAPIKey(context.Context, uint, int64) (*connector.APIKey, error) {
	if s.created == nil {
		return nil, errors.New("missing key")
	}
	copy := *s.created
	copy.Name = s.createRequest.Name
	return &copy, nil
}
func (s *dedicatedProbeChannelServiceStub) DeleteAPIKey(
	_ context.Context,
	channelID uint,
	keyID int64,
) error {
	s.deletedChannelID = channelID
	s.deletedKeyID = keyID
	return s.deleteErr
}

type dedicatedProbeHealthServiceStub struct {
	healthService
	createdPlan storage.HealthProbePlan
	createErr   error
	result      *storage.HealthProbePlan
}

type passiveHealthCollectFixture struct {
	healthService
	liveCalls    int
	passiveCalls int
}

func (f *passiveHealthCollectFixture) CollectNow(context.Context) error {
	f.liveCalls++
	return nil
}

func (f *passiveHealthCollectFixture) BackfillPassiveRange(context.Context, time.Time, time.Time) (int64, bool, error) {
	f.passiveCalls++
	return 2, false, nil
}

func TestHealthPassiveBackfillRequest(t *testing.T) {
	f := &passiveHealthCollectFixture{}
	router := gin.New()
	registerHealth(router.Group("/api"), &Deps{HealthSvc: f})
	end := time.Now().UTC().Add(-time.Hour)
	valid := fmt.Sprintf(`{"passive_only":true,"start":%q,"end":%q}`, end.Add(-10*time.Minute).Format(time.RFC3339), end.Format(time.RFC3339))
	for _, body := range []string{`{}`, `null`, `{"passive_only":false}`, fmt.Sprintf(`{"passive_only":true,"start":%q,"end":%q}`, end.Add(-time.Hour).Format(time.RFC3339), end.Format(time.RFC3339))} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/health/collect", strings.NewReader(body)))
		require.Equal(t, http.StatusBadRequest, w.Code, body)
	}
	require.Zero(t, f.liveCalls)
	require.Zero(t, f.passiveCalls)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/health/collect", strings.NewReader(valid)))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"data":{"passive_only":true,"inserted":2,"complete":false}}`, w.Body.String())
	require.Equal(t, 1, f.passiveCalls)
	require.Zero(t, f.liveCalls, "passive backfill must never fall through to supplier probes")
	w = httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/health/collect", nil))
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, 1, f.liveCalls, "legacy explicit collection keeps its existing behavior")
}

func (s *dedicatedProbeHealthServiceStub) CreateProbePlan(
	plan storage.HealthProbePlan,
) (*storage.HealthProbePlan, error) {
	s.createdPlan = plan
	if s.createErr != nil {
		return nil, s.createErr
	}
	if s.result != nil {
		return s.result, nil
	}
	plan.ID = 1
	return &plan, nil
}

func dedicatedProbePlanRouter(
	t *testing.T,
	channelSvc channelService,
	healthSvc healthService,
) *gin.Engine {
	t.Helper()
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	if err := channels.Create(&storage.Channel{
		Name: "upstream", Type: storage.ChannelTypeSub2API, SiteURL: "https://example.com",
		Username: "u", PasswordCipher: "x", MonitorEnabled: true,
	}); err != nil {
		t.Fatalf("create upstream channel: %v", err)
	}
	router := gin.New()
	registerHealth(router.Group("/api"), &Deps{
		DB: db, Channels: channels, ChannelSvc: channelSvc, HealthSvc: healthSvc,
	})
	return router
}

func TestProbeGenerationValidationBeforeSupplierLookup(t *testing.T) {
	router := dedicatedProbePlanRouter(t, nil, nil)
	for _, invalid := range []string{
		`"max_output_tokens":0`, `"max_output_tokens":15`, `"max_output_tokens":16.5`,
		`"reasoning_effort":"none"`, `"reasoning_effort":"invalid"`,
	} {
		body := `{"model":"gpt-6.1-sol","api_format":"openai_responses","name":"probe","upstream_channel_id":1,"upstream_key_id":2,"channel_id":1,"group_key":"default","budget":1,"operation_id":"options-1",` + invalid + "}"
		for _, route := range []struct{ method, suffix string }{{"POST", ""}, {"POST", "/dedicated"}, {"PUT", "/1"}} {
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest(route.method, "/api/health/probe-plans"+route.suffix, strings.NewReader(body)))
			require.Equal(t, http.StatusBadRequest, w.Code, body)
		}
	}
}

func TestHealthProbePlanModelUpdateDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db, _ := nativeIdentityStore(t, dialect)
			models := []any{&storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.HealthProbeKeyAssignment{}, &storage.Channel{}, &storage.DownstreamKeyBinding{}, &storage.NativeKeyAssociation{}, &storage.ExternalAPIClient{}, &storage.ExternalAPIIdempotencyRecord{}}
			if dialect != "sqlite" {
				require.NoError(t, db.Migrator().DropTable(models...))
			}
			for range 2 {
				require.NoError(t, db.AutoMigrate(models...))
			}
			channels := storage.NewChannels(db)
			upstream := storage.Channel{Name: "supplier", Type: storage.ChannelTypeNewAPI, SiteURL: "https://supplier.invalid"}
			require.NoError(t, channels.Create(&upstream))
			repo := storage.NewHealth(db)
			plan, err := repo.CreateProbePlan(storage.HealthProbePlan{
				Name: "original", Enabled: true, ProbeOnly: true,
				UpstreamChannelID: upstream.ID, UpstreamChannelName: upstream.Name,
				UpstreamKeyID: 71, UpstreamKeyName: "existing-key",
				Model: "gpt-5.6-terra", APIFormat: connector.HealthProbeAPIFormatOpenAIResponses,
			})
			require.NoError(t, err)
			require.Equal(t, 64, plan.MaxOutputTokens)
			require.Equal(t, "auto", plan.ReasoningEffort)
			plan.MaxOutputTokens, plan.ReasoningEffort = 80, "low"
			plan, err = repo.UpdateProbePlan(*plan)
			require.NoError(t, err)
			legacy := *plan
			legacy.MaxOutputTokens, legacy.ReasoningEffort = 0, ""
			plan, err = repo.UpdateProbePlan(legacy)
			require.NoError(t, err)
			require.Equal(t, 80, plan.MaxOutputTokens)
			require.Equal(t, "low", plan.ReasoningEffort)
			var original storage.HealthProbePlan
			require.NoError(t, db.First(&original, plan.ID).Error)
			other, err := repo.CreateProbePlan(storage.HealthProbePlan{Name: "untouched", Model: "other-model"})
			require.NoError(t, err)
			svc := healthservice.NewService(repo, nil, nil, nil)
			deps := &Deps{DB: db, Channels: channels, HealthSvc: svc}
			router := gin.New()
			registerHealth(router.Group("/api"), deps)
			path := fmt.Sprintf("/api/health/probe-plans/%d", plan.ID)
			request := httptest.NewRequest(http.MethodPut, path, strings.NewReader(`{"model":" gpt-6.1-sol "}`))
			response := httptest.NewRecorder()
			// ChannelSvc is deliberately nil: model-only updates must not call suppliers.
			router.ServeHTTP(response, request)
			require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			var current storage.HealthProbePlan
			require.NoError(t, db.First(&current, plan.ID).Error)
			want := original
			want.Model, want.UpdatedAt = "gpt-6.1-sol", current.UpdatedAt
			require.Equal(t, want, current, "all fields except model/updated_at must survive")
			var untouched storage.HealthProbePlan
			require.NoError(t, db.First(&untouched, other.ID).Error)
			require.Equal(t, "other-model", untouched.Model)

			for _, body := range []string{`{"model":""}`, `{"model":"  "}`, `{"model":null}`, `{"model":7}`, `{}`, `null`, `[]`, `{"model":`, `{"model":"changed","enabled":false}`} {
				request := httptest.NewRequest(http.MethodPut, path, strings.NewReader(body))
				response := httptest.NewRecorder()
				router.ServeHTTP(response, request)
				require.Equal(t, http.StatusBadRequest, response.Code, "body=%s response=%s", body, response.Body.String())
			}
			for _, id := range []string{"0", "bad", "-1"} {
				response := httptest.NewRecorder()
				router.ServeHTTP(response, httptest.NewRequest(http.MethodPut, "/api/health/probe-plans/"+id, strings.NewReader(`{"model":"changed"}`)))
				require.Equal(t, http.StatusBadRequest, response.Code)
			}
			response = httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(http.MethodPut, "/api/health/probe-plans/999999", strings.NewReader(`{"model":"changed"}`)))
			require.Equal(t, http.StatusNotFound, response.Code)
			_, err = repo.UpdateProbePlanModel(0, "changed")
			require.ErrorIs(t, err, gorm.ErrRecordNotFound)
			_, err = repo.UpdateProbePlanModel(plan.ID, "  ")
			require.Error(t, err)
			current = storage.HealthProbePlan{}
			require.NoError(t, db.First(&current, plan.ID).Error)
			require.Equal(t, want, current, "invalid edits must leave the row unchanged")
			var count int64
			require.NoError(t, db.Model(&storage.HealthProbePlan{}).Count(&count).Error)
			require.EqualValues(t, 2, count, "missing IDs must not be upserted")

			// Legacy full-body edits still apply explicit false values and source metadata.
			deps.ChannelSvc = &apiKeyChannelServiceStub{found: &connector.APIKey{ID: 71, Name: "existing-key", Status: "active"}}
			fullBody := fmt.Sprintf(`{"name":"full edit","enabled":false,"probe_only":true,"upstream_channel_id":%d,"upstream_key_id":71,"model":"full-model","api_format":%q}`, upstream.ID, connector.HealthProbeAPIFormatOpenAIResponses)
			response = httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(http.MethodPut, path, strings.NewReader(fullBody)))
			require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			require.NoError(t, db.First(&current, plan.ID).Error)
			require.Equal(t, "full edit", current.Name)
			require.False(t, current.Enabled)
			require.True(t, current.ProbeOnly)
			require.Equal(t, "full-model", current.Model)
			deps.ChannelSvc = nil

			// Exercise the real external auth, scope, sanitization and replay middleware.
			auth := externalapi.NewAuthenticator(storage.NewExternalAPIClients(db), externalapi.DefaultCatalog())
			writer, err := auth.Create(externalapi.ClientInput{Name: "model-writer", Enabled: true, Scopes: []string{externalapi.ScopeHealthManage}})
			require.NoError(t, err)
			reader, err := auth.Create(externalapi.ClientInput{Name: "health-reader", Enabled: true, Scopes: []string{externalapi.ScopeHealthRead}})
			require.NoError(t, err)
			deps.ExternalAuth = auth
			external := gin.New()
			RegisterExternal(external, deps)
			externalPath := fmt.Sprintf("/v1/health/probe-plans/%d", plan.ID)
			for _, test := range []struct {
				name, credential, key, body string
				status                      int
			}{
				{"no authentication", "", "auth-check", `{"model":"gpt-6.1-sol"}`, http.StatusUnauthorized},
				{"read scope", reader.APIKey, "reader-check", `{"model":"gpt-6.1-sol"}`, http.StatusForbidden},
				{"missing idempotency", writer.APIKey, "", `{"model":"gpt-6.1-sol"}`, http.StatusBadRequest},
				{"write", writer.APIKey, "model-change", `{"model":"gpt-6.1-sol"}`, http.StatusOK},
				{"replay", writer.APIKey, "model-change", `{"model":"gpt-6.1-sol"}`, http.StatusOK},
				{"conflicting replay", writer.APIKey, "model-change", `{"model":"different"}`, http.StatusConflict},
			} {
				t.Run(test.name, func(t *testing.T) {
					if test.name == "replay" {
						require.NoError(t, db.Model(&storage.HealthProbePlan{}).Where("id = ?", plan.ID).Update("model", "operator-edit").Error)
					}
					request := httptest.NewRequest(http.MethodPut, externalPath, strings.NewReader(test.body))
					if test.credential != "" {
						request.Header.Set("Authorization", "Bearer "+test.credential)
					}
					request.Header.Set("Idempotency-Key", test.key)
					response := httptest.NewRecorder()
					external.ServeHTTP(response, request)
					require.Equal(t, test.status, response.Code, response.Body.String())
					if test.status == http.StatusOK {
						require.Contains(t, response.Body.String(), `"model":"gpt-6.1-sol"`)
						require.NotContains(t, response.Body.String(), "upstream_key")
						require.NotContains(t, response.Body.String(), "api_format")
					}
					if test.name == "replay" {
						require.Equal(t, "true", response.Header().Get("X-Idempotent-Replay"))
					}
					if test.name == "write" {
						require.NoError(t, db.First(&current, plan.ID).Error)
						require.Equal(t, "gpt-6.1-sol", current.Model)
						require.False(t, current.Enabled, "model-only edit must not enable a disabled plan")
						require.EqualValues(t, 71, current.UpstreamKeyID)
					}
				})
			}
			require.NoError(t, db.First(&current, plan.ID).Error)
			require.Equal(t, "operator-edit", current.Model, "replay/conflict must not overwrite a later edit")
		})
	}
}

func TestValidateHealthBackfill(t *testing.T) {
	target := storage.HealthTarget{UpstreamChannelID: 1, UpstreamKeyID: 2}
	valid := healthSettingsChannelInput{
		AutoBackfillEnabled: true,
		BackfillModel:       "probe-model",
		BackfillAPIFormat:   connector.HealthProbeAPIFormatOpenAIChat,
	}
	if err := validateHealthBackfill(target, valid); err != nil {
		t.Fatalf("valid config: %v", err)
	}
	if err := validateHealthBackfill(storage.HealthTarget{}, healthSettingsChannelInput{}); err != nil {
		t.Fatalf("disabled config should be accepted: %v", err)
	}

	missingBinding := valid
	if err := validateHealthBackfill(storage.HealthTarget{}, missingBinding); err == nil {
		t.Fatal("missing binding should fail")
	}
	missingModel := valid
	missingModel.BackfillModel = " "
	if err := validateHealthBackfill(target, missingModel); err == nil {
		t.Fatal("missing model should fail")
	}
	invalidFormat := valid
	invalidFormat.BackfillAPIFormat = "unknown"
	if err := validateHealthBackfill(target, invalidFormat); err == nil {
		t.Fatal("invalid format should fail")
	}
}

func TestBuildHealthProbePlanResolvesSourceSnapshots(t *testing.T) {
	targets := []storage.HealthTarget{{
		UpstreamChannelID: 7, UpstreamChannelName: "upstream",
		UpstreamKeyID: 70, UpstreamKeyName: "key",
	}}
	plan, err := buildHealthProbePlan(healthProbePlanInput{
		Name: " shared ", Enabled: true,
		UpstreamChannelID: 7, UpstreamKeyID: 70,
		Model: " probe-model ", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}, targets)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Name != "shared" || plan.Model != "probe-model" ||
		plan.UpstreamChannelName != "upstream" || plan.UpstreamKeyName != "key" {
		t.Fatalf("plan = %#v", plan)
	}
	if _, err := buildHealthProbePlan(healthProbePlanInput{
		Name: "missing", Enabled: true,
		UpstreamChannelID: 8, UpstreamKeyID: 80,
		Model: "probe-model", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}, targets); err == nil {
		t.Fatal("missing source should fail")
	}
}

func TestValidateHealthProbeKeyInputRequiresGroup(t *testing.T) {
	if err := validateHealthProbeKeyInput(healthProbeKeyInput{ChannelID: 1}); err == nil {
		t.Fatal("missing group should fail")
	}
	if err := validateHealthProbeKeyInput(healthProbeKeyInput{GroupKey: "code:default"}); err == nil {
		t.Fatal("missing channel should fail")
	}
	if err := validateHealthProbeKeyInput(healthProbeKeyInput{ChannelID: 1, GroupKey: "default", OperationID: "valid-operation", Budget: 1}); err != nil {
		t.Fatalf("valid input failed: %v", err)
	}
}

func TestValidateHealthDedicatedProbePlanInput(t *testing.T) {
	valid := healthDedicatedProbePlanInput{
		Name: "dedicated", ChannelID: 1, GroupKey: "id:17", OperationID: "valid-operation", Budget: 1,
		Model: "gpt-test", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}
	if err := validateHealthDedicatedProbePlanInput(valid); err != nil {
		t.Fatalf("valid input failed: %v", err)
	}
	tests := []struct {
		name  string
		patch func(*healthDedicatedProbePlanInput)
	}{
		{name: "name", patch: func(input *healthDedicatedProbePlanInput) { input.Name = " " }},
		{name: "channel", patch: func(input *healthDedicatedProbePlanInput) { input.ChannelID = 0 }},
		{name: "group", patch: func(input *healthDedicatedProbePlanInput) { input.GroupKey = "" }},
		{name: "model", patch: func(input *healthDedicatedProbePlanInput) { input.Model = "" }},
		{name: "format", patch: func(input *healthDedicatedProbePlanInput) { input.APIFormat = "invalid" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := valid
			test.patch(&input)
			if err := validateHealthDedicatedProbePlanInput(input); err == nil {
				t.Fatal("invalid input should fail")
			}
		})
	}
}

func TestCreateDedicatedHealthProbePlanCreatesKeyAndPlan(t *testing.T) {
	gin.SetMode(gin.TestMode)
	groupID := int64(17)
	channelSvc := &dedicatedProbeChannelServiceStub{
		groups: []connector.APIKeyGroup{{ID: &groupID, Name: "福利"}},
		created: &connector.APIKey{
			ID: 88, Name: "health-probe-upstream · 福利", Status: "active",
			GroupID: &groupID, GroupName: "福利",
		},
	}
	healthSvc := &dedicatedProbeHealthServiceStub{}
	router := dedicatedProbePlanRouter(t, channelSvc, healthSvc)
	request := httptest.NewRequest(
		http.MethodPost,
		"/api/health/probe-plans/dedicated",
		strings.NewReader(`{
			"name":" upstream · 福利 ",
			"channel_id":1,
			"group_key":"id:17", "operation_id":"dedicated-create-1", "budget":1,
			"model":" gpt-test ",
			"max_output_tokens":96, "reasoning_effort":"low",
			"api_format":"openai_chat"
		}`),
	)
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	if response.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if channelSvc.createChannelID != 1 ||
		!strings.HasPrefix(channelSvc.createRequest.Name, "健康探测 · upstream · 福利 · ") ||
		channelSvc.createRequest.GroupID == nil ||
		*channelSvc.createRequest.GroupID != groupID {
		t.Fatalf("create request channel=%d request=%#v", channelSvc.createChannelID, channelSvc.createRequest)
	}
	if healthSvc.createdPlan.Name != "upstream · 福利" ||
		!healthSvc.createdPlan.Enabled ||
		!healthSvc.createdPlan.ProbeOnly ||
		healthSvc.createdPlan.UpstreamChannelName != "upstream" ||
		healthSvc.createdPlan.UpstreamKeyID != 88 ||
		healthSvc.createdPlan.UpstreamKeyName != channelSvc.createRequest.Name ||
		healthSvc.createdPlan.MaxOutputTokens != 96 || healthSvc.createdPlan.ReasoningEffort != "low" ||
		healthSvc.createdPlan.Model != "gpt-test" ||
		healthSvc.createdPlan.APIFormat != connector.HealthProbeAPIFormatOpenAIChat {
		t.Fatalf("created plan=%#v", healthSvc.createdPlan)
	}
	var body struct {
		Data struct {
			Plan storage.HealthProbePlan `json:"plan"`
			Key  connector.APIKey        `json:"key"`
		} `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Data.Plan.ID == 0 || body.Data.Key.ID != 88 {
		t.Fatalf("response=%#v", body.Data)
	}
}

func TestCreateDedicatedHealthProbePlanRetainsKeyWhenPlanFails(t *testing.T) {
	gin.SetMode(gin.TestMode)
	channelSvc := &dedicatedProbeChannelServiceStub{
		groups:  []connector.APIKeyGroup{{Name: "福利"}},
		created: &connector.APIKey{ID: 88, Name: "dedicated", Status: "active", Group: "福利"},
	}
	healthSvc := &dedicatedProbeHealthServiceStub{createErr: errors.New("persist failed")}
	router := dedicatedProbePlanRouter(t, channelSvc, healthSvc)
	request := httptest.NewRequest(
		http.MethodPost,
		"/api/health/probe-plans/dedicated",
		strings.NewReader(`{
			"name":"dedicated",
			"channel_id":1,
			"group_key":"code:福利", "operation_id":"dedicated-create-2", "budget":1,
			"model":"gpt-test",
			"api_format":"openai_chat"
		}`),
	)
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if channelSvc.deletedChannelID != 0 || channelSvc.deletedKeyID != 0 {
		t.Fatalf("deleted channel=%d key=%d", channelSvc.deletedChannelID, channelSvc.deletedKeyID)
	}
}

func TestResolveHealthProbeGroupUsesUpstreamGroupMetadata(t *testing.T) {
	groupID := int64(17)
	tests := []struct {
		name      string
		group     connector.APIKeyGroup
		groupKey  string
		wantGroup string
		wantID    *int64
	}{
		{
			name: "newapi group code",
			group: connector.APIKeyGroup{
				Name: "福利分组",
			},
			groupKey:  "code:福利分组",
			wantGroup: "福利分组",
		},
		{
			name: "sub2api group id",
			group: connector.APIKeyGroup{
				ID:   &groupID,
				Name: "福利分组",
			},
			groupKey:  "id:17",
			wantID:    &groupID,
			wantGroup: "福利分组",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			group, id, err := resolveHealthProbeGroup(
				context.Background(),
				&Deps{ChannelSvc: &apiKeyChannelServiceStub{
					groups: []connector.APIKeyGroup{test.group},
				}},
				1,
				test.groupKey,
			)
			if err != nil {
				t.Fatal(err)
			}
			if group != test.wantGroup || !reflect.DeepEqual(id, test.wantID) {
				t.Fatalf("group=%q id=%v, want group=%q id=%v", group, id, test.wantGroup, test.wantID)
			}
		})
	}
}

func TestResolveHealthProbeGroupUsesKeyGroupNameFallback(t *testing.T) {
	group, id, err := resolveHealthProbeGroup(
		context.Background(),
		&Deps{ChannelSvc: &apiKeyChannelServiceStub{
			page: &connector.APIKeyPage{
				Items: []connector.APIKey{{
					ID: 8, Name: "existing", Status: "active", GroupName: "福利分组",
				}},
				Total: 1, Page: 1, PageSize: 100, Pages: 1,
			},
		}},
		1,
		"name:福利分组",
	)
	if err != nil {
		t.Fatal(err)
	}
	if group != "福利分组" || id != nil {
		t.Fatalf("group=%q id=%v", group, id)
	}
}

func TestResolveHealthProbeGroupRetainsDisplayNameAndSub2APIGroupID(t *testing.T) {
	groupID := int64(17)
	group, id, err := resolveHealthProbeGroup(
		context.Background(),
		&Deps{ChannelSvc: &apiKeyChannelServiceStub{
			groups: []connector.APIKeyGroup{{ID: &groupID, Name: "福利分组"}},
		}},
		1,
		"name:福利分组",
	)
	if err != nil {
		t.Fatal(err)
	}
	if group != "福利分组" || id == nil || *id != groupID {
		t.Fatalf("group=%q id=%v", group, id)
	}
}

func TestBuildHealthSettingsUpdatesValidatesManualProbeGroups(t *testing.T) {
	defaults := storage.HealthSettings{
		BackfillDelaySeconds: 90,
		PollIntervalSeconds:  30,
		Thresholds:           storage.DefaultHealthThresholdPolicy(),
	}
	targets := []storage.HealthTarget{
		{ID: 1, Name: "channel-a", UpstreamChannelID: 7, UpstreamKeyID: 70},
		{ID: 2, Name: "channel-b", UpstreamChannelID: 7, UpstreamKeyID: 70},
	}
	channel := func(id uint) healthSettingsChannelInput {
		return healthSettingsChannelInput{
			ID: id, AutoBackfillEnabled: true,
			BackfillModel: "probe-model", BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
			BackfillProbeGroup: "shared",
		}
	}
	input := healthSettingsInput{
		Defaults: defaults,
		Channels: []healthSettingsChannelInput{channel(1), channel(2)},
	}
	updates, err := buildHealthSettingsUpdates(&input, targets)
	if err != nil {
		t.Fatalf("matching manual group: %v", err)
	}
	if len(updates) != 2 || updates[0].BackfillProbeGroup != "shared" {
		t.Fatalf("updates = %#v", updates)
	}

	input.Channels[1].BackfillModel = "other-model"
	if _, err := buildHealthSettingsUpdates(&input, targets); err == nil {
		t.Fatal("mismatched manual group should fail")
	}

	input.Channels[1].BackfillProbeGroup = ""
	if _, err := buildHealthSettingsUpdates(&input, targets); err != nil {
		t.Fatalf("ungrouped channel should be independent: %v", err)
	}
}

func TestBuildHealthSettingsUpdatesMapsLegacyThresholdOverrides(t *testing.T) {
	defaults := storage.HealthSettings{
		BackfillDelaySeconds: 90,
		PollIntervalSeconds:  30,
		Thresholds:           storage.DefaultHealthThresholdPolicy(),
	}
	stale := 420
	degraded := 0.91
	open := 0.72
	ttft := int64(9500)
	targets := []storage.HealthTarget{{ID: 1, Name: "channel-1"}}

	legacyInput := healthSettingsInput{
		Defaults: defaults,
		Channels: []healthSettingsChannelInput{{
			ID:      1,
			Enabled: true,
			Overrides: storage.HealthTargetOverrides{
				StaleAfterSeconds:    &stale,
				AvailabilityDegraded: &degraded,
				AvailabilityOpen:     &open,
				TTFTDegradedMS:       &ttft,
			},
		}},
	}
	legacyUpdates, err := buildHealthSettingsUpdates(&legacyInput, targets)
	if err != nil {
		t.Fatal(err)
	}
	if legacyUpdates[0].ThresholdOverrides == nil {
		t.Fatal("legacy overrides should produce a structured threshold policy")
	}

	structuredInput := healthSettingsInput{
		Defaults: defaults,
		Channels: []healthSettingsChannelInput{{
			ID:                 1,
			Enabled:            true,
			ThresholdOverrides: legacyUpdates[0].ThresholdOverrides,
		}},
	}
	structuredUpdates, err := buildHealthSettingsUpdates(&structuredInput, targets)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(legacyUpdates[0].ThresholdOverrides, structuredUpdates[0].ThresholdOverrides) {
		t.Fatalf("legacy policy = %#v, structured policy = %#v",
			legacyUpdates[0].ThresholdOverrides, structuredUpdates[0].ThresholdOverrides)
	}
}

func TestBuildHealthSettingsUpdatesValidatesStrategyHealthyStates(t *testing.T) {
	input := healthSettingsInput{
		Defaults: storage.HealthSettings{
			BackfillDelaySeconds: 90,
			PollIntervalSeconds:  30,
			Thresholds:           storage.DefaultHealthThresholdPolicy(),
		},
		Channels: []healthSettingsChannelInput{{
			ID: 1,
			StrategyHealthyStates: []storage.HealthState{
				storage.HealthStateHalfOpen,
				storage.HealthStateUnknown,
				storage.HealthStateUnknown,
			},
		}},
	}
	targets := []storage.HealthTarget{{ID: 1, Name: "channel-1"}}
	updates, err := buildHealthSettingsUpdates(&input, targets)
	if err != nil {
		t.Fatal(err)
	}
	want := []storage.HealthState{storage.HealthStateUnknown, storage.HealthStateHalfOpen}
	if !reflect.DeepEqual(updates[0].StrategyHealthyStates, want) {
		t.Fatalf("strategy healthy states = %#v, want %#v", updates[0].StrategyHealthyStates, want)
	}

	input.Channels[0].StrategyHealthyStates = []storage.HealthState{storage.HealthStateHealthy}
	if _, err := buildHealthSettingsUpdates(&input, targets); err == nil || !strings.Contains(err.Error(), "策略健康豁免状态无效") {
		t.Fatalf("invalid strategy health state error = %v", err)
	}
}

func TestPrepareAndValidateHealthExecutionSettings(t *testing.T) {
	settings := storage.HealthSettings{
		BackfillDelaySeconds: 90,
		PollIntervalSeconds:  30,
		Thresholds:           storage.DefaultHealthThresholdPolicy(),
	}
	prepareHealthSettings(&settings)
	if settings.ProbeConcurrency != storage.DefaultHealthProbeConcurrency ||
		settings.ProbeTimeoutSeconds != storage.DefaultHealthProbeTimeout ||
		settings.CollectTimeoutSeconds != storage.DefaultHealthCollectTimeout ||
		settings.BackfillIntervalHealthySeconds != storage.DefaultBackfillHealthyInterval ||
		settings.BackfillIntervalDegradedSeconds != storage.DefaultBackfillDegradedInterval ||
		settings.BackfillIntervalOpenSeconds != storage.DefaultBackfillOpenInterval ||
		settings.BackfillIntervalHalfOpenSeconds != storage.DefaultBackfillHalfOpenInterval ||
		settings.BackfillIntervalUnknownSeconds != storage.DefaultBackfillUnknownInterval {
		t.Fatalf("execution defaults = %#v", settings)
	}
	if err := validateHealthSettings(settings, storage.HealthTargetOverrides{}); err != nil {
		t.Fatalf("default execution settings: %v", err)
	}

	settings.ProbeConcurrency = storage.HealthProbeConcurrencyMax + 1
	if err := validateHealthSettings(settings, storage.HealthTargetOverrides{}); err == nil {
		t.Fatal("out-of-range probe concurrency should fail")
	}
	settings.ProbeConcurrency = storage.DefaultHealthProbeConcurrency
	settings.ProbeTimeoutSeconds = storage.HealthProbeTimeoutSecondsMin - 1
	if err := validateHealthSettings(settings, storage.HealthTargetOverrides{}); err == nil {
		t.Fatal("out-of-range probe timeout should fail")
	}
	settings.ProbeTimeoutSeconds = storage.DefaultHealthProbeTimeout
	settings.CollectTimeoutSeconds = storage.HealthCollectTimeoutSecondsMax + 1
	if err := validateHealthSettings(settings, storage.HealthTargetOverrides{}); err == nil {
		t.Fatal("out-of-range collect timeout should fail")
	}
	settings.CollectTimeoutSeconds = storage.DefaultHealthCollectTimeout
	settings.BackfillIntervalHalfOpenSeconds = storage.HealthBackfillIntervalMin - 1
	if err := validateHealthSettings(settings, storage.HealthTargetOverrides{}); err == nil {
		t.Fatal("out-of-range state backfill interval should fail")
	}
}

func TestHealthOverviewCacheKeySeparatesWindowsAndExplicitRanges(t *testing.T) {
	gin.SetMode(gin.TestMode)
	start := time.Unix(100, 0)
	end := time.Unix(200, 0)

	windowContext, _ := gin.CreateTestContext(httptest.NewRecorder())
	windowContext.Request = httptest.NewRequest("GET", "/api/health/overview?window=6h", nil)
	if got := healthOverviewCacheKey(windowContext, start, end); got != "window:6h" {
		t.Fatalf("window cache key = %q", got)
	}

	rangeContext, _ := gin.CreateTestContext(httptest.NewRecorder())
	rangeContext.Request = httptest.NewRequest("GET", "/api/health/overview?start=100&end=200", nil)
	if got := healthOverviewCacheKey(rangeContext, start, end); got != "range:100:200" {
		t.Fatalf("range cache key = %q", got)
	}
}

func TestHealthProbeKeyLifecycleDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db, _ := nativeIdentityStore(t, dialect)
			models := []any{&storage.HealthProbeKeyAssignment{}, &storage.HealthProbeKey{}, &storage.HealthProbePlan{}, &storage.Channel{}, &storage.DownstreamKeyBinding{}, &storage.NativeKeyAssociation{}, &storage.ExternalAPIIdempotencyRecord{}, &storage.HealthTarget{}, &storage.HealthObservation{}, &storage.HealthProbeUsageRecord{}}
			require.NoError(t, db.Migrator().DropTable(models...))
			require.NoError(t, db.AutoMigrate(models...))
			account := storage.Channel{Name: "星河供应商", Type: storage.ChannelTypeSub2API, SiteURL: "https://supplier.invalid"}
			require.NoError(t, db.Create(&account).Error)
			repo := storage.NewHealth(db)
			channelSvc := &dedicatedProbeChannelServiceStub{
				groups:  []connector.APIKeyGroup{{Name: "优选分组"}},
				created: &connector.APIKey{ID: 88, Name: "provider-name", Key: "must-not-appear", Group: "优选分组", Status: "active"},
			}
			deps := &Deps{DB: db, Channels: storage.NewChannels(db), ChannelSvc: channelSvc, HealthSvc: healthservice.NewService(repo, nil, nil, nil)}
			router := gin.New()
			registerHealth(router.Group("/api"), deps)
			body := fmt.Sprintf(`{"name":"健康探测 · 星河 · 优选","channel_id":%d,"group_key":"code:优选分组","operation_id":"lifecycle-operation-1","budget":2,"model":"fixture","api_format":"openai_chat"}`, account.ID)
			var planID uint
			for range 2 {
				w := httptest.NewRecorder()
				router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/health/probe-plans/dedicated", strings.NewReader(body)))
				require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
				require.NotContains(t, w.Body.String(), "must-not-appear")
				var response struct {
					Data struct {
						Plan storage.HealthProbePlan `json:"plan"`
					} `json:"data"`
				}
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
				if planID == 0 {
					planID = response.Data.Plan.ID
				}
				require.Equal(t, planID, response.Data.Plan.ID)
			}
			require.Equal(t, 1, channelSvc.createCalls, "replayed operation must not create another provider key")
			require.Zero(t, channelSvc.deletedKeyID)
			require.NotNil(t, channelSvc.createRequest.Quota)
			require.Equal(t, float64(2), *channelSvc.createRequest.Quota)
			require.False(t, *channelSvc.createRequest.UnlimitedQuota)
			keys, err := repo.ListProbeKeys()
			require.NoError(t, err)
			require.Len(t, keys, 1)
			require.Equal(t, "system", keys[0].Source)
			require.Equal(t, "in_use", keys[0].State)
			require.True(t, strings.HasPrefix(keys[0].Name, "健康探测 · "))
			require.LessOrEqual(t, len([]rune(keys[0].Name)), 30)
			var assignment storage.HealthProbeKeyAssignment
			require.NoError(t, db.Where("probe_key_id = ?", keys[0].ID).First(&assignment).Error)
			usedAt := assignment.ValidFrom
			owner, err := repo.ProbeKeyPlanAt(keys[0].ID, usedAt)
			require.NoError(t, err)
			require.NotNil(t, owner)
			require.Equal(t, planID, *owner)
			// Repeated startup migration must preserve the same durable identity.
			for range 2 {
				require.NoError(t, db.AutoMigrate(models...))
				require.NoError(t, repo.BackfillProbeKeys())
			}
			require.NoError(t, repo.DeleteProbePlan(planID))
			keys, err = repo.ListProbeKeys()
			require.NoError(t, err)
			require.Len(t, keys, 1)
			require.Equal(t, "unused", keys[0].State)
			require.Nil(t, keys[0].ProbePlanID)
			reserved, err := repo.IsProbeKeyReserved(account.ID, 88)
			require.NoError(t, err)
			require.True(t, reserved, "plan deletion must not release a dedicated key to business binding")
			owner, err = repo.ProbeKeyPlanAt(keys[0].ID, usedAt)
			require.NoError(t, err)
			require.NotNil(t, owner, "historical ownership must remain after plan deletion")
			require.Equal(t, planID, *owner)
			require.Zero(t, channelSvc.deletedKeyID, "lifecycle never auto-deletes provider credentials")

			// Explicit full-plan revalidation can recover a disabled key; background reads cannot.
			recoveredPlan, err := repo.CreateProbePlan(storage.HealthProbePlan{Name: "恢复计划", Enabled: true, ProbeOnly: true, UpstreamChannelID: account.ID, UpstreamKeyID: 88, Model: "fixture", APIFormat: "openai_chat"})
			require.NoError(t, err)
			require.NoError(t, repo.MarkProbeKeyInvalid(account.ID, 88, "invalid"))
			usable, err := repo.ProbeKeyUsable(account.ID, 88)
			require.NoError(t, err)
			require.False(t, usable)
			channelSvc.created.Quota = 2
			restoreBody := fmt.Sprintf(`{"name":"恢复计划","enabled":true,"probe_only":true,"upstream_channel_id":%d,"upstream_key_id":88,"model":"fixture","api_format":"openai_chat"}`, account.ID)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/health/probe-plans/%d", recoveredPlan.ID), strings.NewReader(restoreBody)))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			usable, err = repo.ProbeKeyUsable(account.ID, 88)
			require.NoError(t, err)
			require.True(t, usable)
			// Normal automatic ciphertext refresh keeps identity stable, manual epoch changes do not.
			require.NoError(t, db.Model(&storage.Channel{}).Where("id = ?", account.ID).Update("password_cipher", "rotated-ciphertext").Error)
			usable, err = repo.ProbeKeyUsable(account.ID, 88)
			require.NoError(t, err)
			require.True(t, usable)
			require.NoError(t, db.Model(&storage.Channel{}).Where("id = ?", account.ID).Update("probe_identity_epoch", 1).Error)
			usable, err = repo.ProbeKeyUsable(account.ID, 88)
			require.NoError(t, err)
			require.False(t, usable)
			beforeCalls := channelSvc.createCalls
			w = httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/health/probe-plans/dedicated", strings.NewReader(body)))
			require.Equal(t, http.StatusBadRequest, w.Code)
			require.Equal(t, beforeCalls, channelSvc.createCalls)

			// A native business association is sufficient to reject probe-only use.
			require.NoError(t, db.Create(&storage.NativeKeyAssociation{DownstreamID: 1, ChannelID: 10, Epoch: "test", SourceVersion: "v1", UpstreamChannelID: account.ID, UpstreamKeyID: 99, Active: true, ValidFrom: time.Now()}).Error)
			_, err = repo.CreateProbePlan(storage.HealthProbePlan{Name: "unsafe", ProbeOnly: true, UpstreamChannelID: account.ID, UpstreamKeyID: 99, Model: "fixture", APIFormat: "openai_chat"})
			require.ErrorContains(t, err, "原生业务关联")
			// Existing shared legacy keys are retained as conflicts, never assigned by name order.
			for _, name := range []string{"旧甲", "旧乙"} {
				require.NoError(t, db.Create(&storage.HealthProbePlan{Name: name, ProbeOnly: true, UpstreamChannelID: account.ID, UpstreamKeyID: 123, Model: "fixture", APIFormat: "openai_chat"}).Error)
			}
			require.NoError(t, repo.BackfillProbeKeys())
			var conflict storage.HealthProbeKey
			require.NoError(t, db.Where("upstream_key_id = ?", 123).First(&conflict).Error)
			require.Equal(t, "conflict", conflict.State)
			owner, err = repo.ProbeKeyPlanAt(conflict.ID, time.Now())
			require.NoError(t, err)
			require.Nil(t, owner)
			// Concurrent cross-account replacements must retire every superseded lease.
			var replacements []storage.Channel
			for _, name := range []string{"替换上游甲", "替换上游乙"} {
				entry := storage.Channel{Name: name, Type: storage.ChannelTypeNewAPI, SiteURL: "https://replacement.invalid"}
				require.NoError(t, db.Create(&entry).Error)
				replacements = append(replacements, entry)
			}
			concurrentPlan, err := repo.CreateProbePlan(storage.HealthProbePlan{Name: "并发替换", Enabled: true, ProbeOnly: true, UpstreamChannelID: account.ID, UpstreamKeyID: 444, Model: "fixture", APIFormat: "openai_chat"})
			require.NoError(t, err)
			start := make(chan struct{})
			results := make(chan error, 2)
			var workers sync.WaitGroup
			for _, replacement := range replacements {
				workers.Add(1)
				go func() {
					defer workers.Done()
					<-start
					next := *concurrentPlan
					next.UpstreamChannelID = replacement.ID
					_, err := repo.UpdateProbePlan(next)
					results <- err
				}()
			}
			close(start)
			workers.Wait()
			close(results)
			for err := range results {
				require.NoError(t, err)
			}
			var current storage.HealthProbePlan
			require.NoError(t, db.First(&current, concurrentPlan.ID).Error)
			var open []storage.HealthProbeKeyAssignment
			require.NoError(t, db.Where("plan_id = ? AND valid_until IS NULL", concurrentPlan.ID).Find(&open).Error)
			require.Len(t, open, 1)
			var currentKey storage.HealthProbeKey
			require.NoError(t, db.First(&currentKey, open[0].ProbeKeyID).Error)
			require.Equal(t, current.UpstreamChannelID, currentKey.UpstreamChannelID)
		})
	}
}

func TestHealthProbeCreateUncertainOperationIsRecoveredWithoutCreatingAgain(t *testing.T) {
	gin.SetMode(gin.TestMode)
	channelSvc := &dedicatedProbeChannelServiceStub{groups: []connector.APIKeyGroup{{Name: "优选"}}, createErr: errors.New("provider response lost")}
	router := dedicatedProbePlanRouter(t, channelSvc, &dedicatedProbeHealthServiceStub{})
	body := `{"channel_id":1,"group_key":"code:优选","operation_id":"uncertain-operation-1","budget":1}`
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/health/probe-keys", strings.NewReader(body)))
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Equal(t, 1, channelSvc.createCalls)
	channelSvc.createErr = nil
	channelSvc.created = &connector.APIKey{ID: 88, Key: "must-not-appear", Group: "优选", Status: "active"}
	w = httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/health/probe-keys", strings.NewReader(body)))
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Equal(t, 1, channelSvc.createCalls)
	require.NotContains(t, w.Body.String(), "must-not-appear")
	require.Zero(t, channelSvc.deletedKeyID)
}

func TestHealthProbeKeyLegacySchemaUpgradeDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			var driver gorm.Dialector = sqlite.Open(filepath.Join(t.TempDir(), "probe-upgrade.db"))
			if dialect != "sqlite" {
				envName := "TEST_UPSTREAMOPS_MYSQL_DSN"
				if dialect == "postgres" {
					envName = "TEST_UPSTREAMOPS_POSTGRES_DSN"
				}
				dsn := os.Getenv(envName)
				if dsn == "" {
					t.Skip(envName + " is required for the isolated upgrade fixture")
				}
				if dialect == "mysql" {
					driver = mysql.Open(dsn)
				} else {
					driver = postgres.Open(dsn)
				}
			}
			db, err := gorm.Open(driver, &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			if dialect != "sqlite" {
				query := "SELECT DATABASE()"
				if dialect == "postgres" {
					query = "SELECT current_database()"
				}
				var databaseName string
				require.NoError(t, db.Raw(query).Scan(&databaseName).Error)
				require.Contains(t, []string{"ops_api_test", "health_probe_upgrade_test"}, databaseName, "migration fixture requires an explicitly disposable test database")
			}
			versionQuery := "SELECT VERSION()"
			if dialect == "sqlite" {
				versionQuery = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			t.Logf("Probe lifecycle schema upgrade: %s %s", dialect, version)

			// Reproduce the preceding schema without copying its model definitions:
			// the channel lacked this epoch column and both lifecycle tables did not exist.
			oldModels := []any{&storage.Channel{}, &storage.Downstream{}, &storage.DownstreamKeyBinding{}, &storage.HealthProbePlan{}, &storage.HealthTarget{}, &storage.HealthObservation{}, &storage.HealthProbeUsageRecord{}, &storage.HealthSnapshot{}, &storage.HealthStateTransition{}}
			require.NoError(t, db.Migrator().DropTable(&storage.HealthProbeKeyAssignment{}, &storage.HealthProbeKey{}))
			require.NoError(t, db.Migrator().DropTable(oldModels...))
			require.NoError(t, db.AutoMigrate(oldModels...))
			require.NoError(t, db.Migrator().DropColumn(&storage.HealthProbePlan{}, "MaxOutputTokens"))
			require.NoError(t, db.Migrator().DropColumn(&storage.HealthProbePlan{}, "ReasoningEffort"))
			require.NoError(t, db.Migrator().DropColumn(&storage.Channel{}, "ProbeIdentityEpoch"))
			require.False(t, db.Migrator().HasColumn(&storage.Channel{}, "probe_identity_epoch"))
			require.False(t, db.Migrator().HasTable(&storage.HealthProbeKey{}))
			require.False(t, db.Migrator().HasTable(&storage.HealthProbeKeyAssignment{}))

			at := time.Date(2026, 11, 28, 8, 30, 0, 0, time.UTC)
			account := storage.Channel{ID: 401, Name: "升级前供应商", Type: storage.ChannelTypeNewAPI, SiteURL: "https://supplier.invalid", Username: "legacy-user", CredentialMode: storage.CredentialModeToken, PasswordCipher: "synthetic-legacy-ciphertext", CreatedAt: at, UpdatedAt: at}
			require.NoError(t, db.Omit("ProbeIdentityEpoch").Create(&account).Error)
			downstream := storage.Downstream{ID: 402, Name: "升级前下游", Type: "newapi", SiteURL: "https://downstream.invalid", UserID: "1", AccessTokenCipher: "synthetic-downstream-ciphertext", Enabled: true}
			require.NoError(t, db.Create(&downstream).Error)
			binding := storage.DownstreamKeyBinding{DownstreamID: downstream.ID, DownstreamChannelID: 403, DownstreamChannelName: "升级前业务渠道", UpstreamChannelID: account.ID, UpstreamChannelName: account.Name, UpstreamKeyID: 804, UpstreamKeyName: "既有业务密钥", UpstreamKeyGroup: "业务组", UpstreamRatio: 1.2}
			require.NoError(t, db.Create(&binding).Error)
			plan := storage.HealthProbePlan{ID: 405, Name: "既有探测计划", Enabled: true, ProbeOnly: true, UpstreamChannelID: account.ID, UpstreamChannelName: account.Name, UpstreamKeyID: 805, UpstreamKeyName: "旧专用密钥", Model: "fixture", APIFormat: "openai_chat", CreatedAt: at, UpdatedAt: at}
			require.NoError(t, db.Omit("MaxOutputTokens", "ReasoningEffort").Create(&plan).Error)
			target := storage.HealthTarget{ID: 406, DownstreamID: downstream.ID, DownstreamChannelID: 403, Name: "既有监控目标", Enabled: true, RemoteStatus: 1, ProbePlanID: &plan.ID, UpstreamChannelID: account.ID, UpstreamKeyID: 804, LastSeenAt: at}
			require.NoError(t, db.Create(&target).Error)
			observation := storage.HealthObservation{TargetID: target.ID, Source: "upstream", SourceRecordID: "old-observation", ProbeRequestID: "old-probe-request", ProbePlanID: &plan.ID, DownstreamChannelID: target.DownstreamChannelID, UpstreamChannelID: account.ID, UpstreamKeyID: 805, ChannelName: target.Name, ModelName: plan.Model, Success: true, MatchConfidence: "active_probe", StartedAt: at.Add(time.Minute), CollectedAt: at.Add(time.Minute), CreatedAt: at, UpdatedAt: at}
			require.NoError(t, db.Create(&observation).Error)
			usage := storage.HealthProbeUsageRecord{UsageKey: "legacy-usage-1", ProbePlanID: &plan.ID, UpstreamChannelID: account.ID, UpstreamKeyID: 805, UpstreamRecordID: 806, Quota: 25, QuotaPerUnit: 100, ActualCost: .25, UsedAt: at.Add(time.Minute), CollectedAt: at.Add(2 * time.Minute)}
			require.NoError(t, db.Create(&usage).Error)
			// Compare persisted values so each engine's timestamp precision is respected.
			var originalPlan storage.HealthProbePlan
			var originalObservation storage.HealthObservation
			var originalUsage storage.HealthProbeUsageRecord
			var originalBinding storage.DownstreamKeyBinding
			// Select only legacy columns so pgx cannot reuse a pre-migration
			// SELECT * result descriptor after the columns are added.
			require.NoError(t, db.Omit("MaxOutputTokens", "ReasoningEffort").First(&originalPlan, plan.ID).Error)
			originalPlan.MaxOutputTokens, originalPlan.ReasoningEffort = 64, "auto"
			require.NoError(t, db.First(&originalObservation, observation.ID).Error)
			require.NoError(t, db.First(&originalUsage, usage.ID).Error)
			require.NoError(t, db.First(&originalBinding, binding.ID).Error)

			for range 2 {
				require.NoError(t, storage.AutoMigrate(db), "actual startup migration must upgrade and then remain idempotent")
				var migratedAccount storage.Channel
				require.NoError(t, db.First(&migratedAccount, account.ID).Error)
				require.Zero(t, migratedAccount.ProbeIdentityEpoch)
				require.Equal(t, account.PasswordCipher, migratedAccount.PasswordCipher)
				require.Equal(t, account.Username, migratedAccount.Username)
				require.Equal(t, account.CredentialMode, migratedAccount.CredentialMode)
				var migratedPlan storage.HealthProbePlan
				var migratedObservation storage.HealthObservation
				var migratedUsage storage.HealthProbeUsageRecord
				var migratedBinding storage.DownstreamKeyBinding
				require.NoError(t, db.First(&migratedPlan, plan.ID).Error)
				require.NoError(t, db.First(&migratedObservation, observation.ID).Error)
				require.NoError(t, db.First(&migratedUsage, usage.ID).Error)
				require.NoError(t, db.First(&migratedBinding, binding.ID).Error)
				require.Equal(t, originalPlan, migratedPlan)
				require.Equal(t, 64, migratedPlan.MaxOutputTokens)
				require.Equal(t, "auto", migratedPlan.ReasoningEffort)
				for _, field := range []string{"Enabled", "ProbeOnly", "UpstreamChannelID", "UpstreamKeyID"} {
					require.True(t, db.Migrator().HasIndex(&storage.HealthProbePlan{}, field), field)
				}
				require.Equal(t, originalObservation, migratedObservation)
				require.Equal(t, originalUsage, migratedUsage)
				require.Equal(t, originalBinding, migratedBinding)
				var migratedDownstream storage.Downstream
				require.NoError(t, db.First(&migratedDownstream, downstream.ID).Error)
				require.Equal(t, downstream.AccessTokenCipher, migratedDownstream.AccessTokenCipher)
				var keys []storage.HealthProbeKey
				require.NoError(t, db.Find(&keys).Error)
				require.Len(t, keys, 1)
				require.Equal(t, "legacy", keys[0].Source)
				require.Equal(t, "in_use", keys[0].State)
				require.Equal(t, storage.ProbeAccountVersion(&migratedAccount), keys[0].AccountVersion)
				require.Equal(t, plan.UpstreamKeyID, keys[0].UpstreamKeyID)
				require.Equal(t, &plan.ID, keys[0].ProbePlanID)
				var assignments []storage.HealthProbeKeyAssignment
				require.NoError(t, db.Find(&assignments).Error)
				require.Len(t, assignments, 1)
				require.Equal(t, keys[0].ID, assignments[0].ProbeKeyID)
				require.Equal(t, plan.ID, assignments[0].PlanID)
				require.Nil(t, assignments[0].ValidUntil)
				reserved, err := storage.NewHealth(db).IsProbeKeyReserved(account.ID, plan.UpstreamKeyID)
				require.NoError(t, err)
				require.True(t, reserved)
			}
			// Both old and new uniqueness guarantees survive startup migration.
			duplicateAccount := account
			duplicateAccount.ID = 0
			require.Error(t, db.Create(&duplicateAccount).Error)
			duplicateObservation := originalObservation
			duplicateObservation.ID = 0
			require.Error(t, db.Create(&duplicateObservation).Error)
			duplicateUsage := originalUsage
			duplicateUsage.ID = 0
			require.Error(t, db.Create(&duplicateUsage).Error)
			var key storage.HealthProbeKey
			require.NoError(t, db.First(&key).Error)
			key.ID = 0
			require.Error(t, db.Create(&key).Error, "backfilled key reference remains unique")
			// SQLite cannot use DEFAULT as a value in a mixed nullable batch.
			// Explicit NULL and an assigned plan must both survive insertion and replay.
			repo := storage.NewHealth(db)
			mixed := []storage.HealthProbeUsageRecord{
				{UsageKey: "upgrade-mixed-nil", UpstreamChannelID: account.ID, UpstreamKeyID: 805, UpstreamRecordID: 901, Quota: 25, QuotaPerUnit: 100, ActualCost: .25, UsedAt: at.Add(3 * time.Minute), CollectedAt: at.Add(4 * time.Minute)},
				{UsageKey: "upgrade-mixed-owned", ProbePlanID: &plan.ID, UpstreamChannelID: account.ID, UpstreamKeyID: 805, UpstreamRecordID: 902, Quota: 50, QuotaPerUnit: 100, ActualCost: .5, UsedAt: at.Add(3 * time.Minute), CollectedAt: at.Add(4 * time.Minute)},
			}
			require.NoError(t, repo.UpsertProbeUsageRecords(mixed))
			var inserted []storage.HealthProbeUsageRecord
			require.NoError(t, db.Where("usage_key IN ?", []string{"upgrade-mixed-nil", "upgrade-mixed-owned"}).Order("usage_key ASC").Find(&inserted).Error)
			require.Len(t, inserted, 2)
			require.Nil(t, inserted[0].ProbePlanID)
			require.Equal(t, &plan.ID, inserted[1].ProbePlanID)
			mixed[0].ID, mixed[1].ID = 0, 0
			mixed[0].ProbePlanID, mixed[1].ProbePlanID = &plan.ID, nil
			mixed[0].Quota, mixed[0].ActualCost = 75, .75
			require.NoError(t, repo.UpsertProbeUsageRecords(mixed))
			inserted = nil
			require.NoError(t, db.Where("usage_key IN ?", []string{"upgrade-mixed-nil", "upgrade-mixed-owned"}).Order("usage_key ASC").Find(&inserted).Error)
			require.Len(t, inserted, 2)
			require.Nil(t, inserted[0].ProbePlanID, "replay must not invent ownership for an unassigned record")
			require.Equal(t, &plan.ID, inserted[1].ProbePlanID, "replay must preserve an existing historical owner")
			require.Equal(t, .75, inserted[0].ActualCost, "non-attribution usage fields may still be updated")
		})
	}
}

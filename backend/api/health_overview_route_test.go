package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	healthservice "github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type managedHealthNamespaceStub struct{ downstreamService }

func (managedHealthNamespaceStub) NativeDownstreamID() uint { return 9 }
func (managedHealthNamespaceStub) NativeDataEnabled() bool  { return true }

type managedHealthProjectionStub struct {
	healthService
	calls int
	scope storage.NativeReadScope
}

func (s *managedHealthProjectionStub) OpsChannels(_ context.Context, scope storage.NativeReadScope, _, _ time.Time) (*healthservice.OpsChannelsOverview, error) {
	s.calls++
	s.scope = scope
	return &healthservice.OpsChannelsOverview{Channels: []healthservice.ChannelOverview{
		{Target: storage.HealthTarget{ID: 11, DownstreamID: 9, DownstreamChannelID: 10, UpstreamChannelID: 7, UpstreamKeyName: "private-key-name", UpstreamKeyID: 999, StaleAfterSeconds: 300}, State: storage.HealthStateHealthy},
		{Target: storage.HealthTarget{ID: 12, DownstreamID: 8, DownstreamChannelID: 10}, State: storage.HealthStateOpen},
		{Target: storage.HealthTarget{ID: 13, DownstreamID: 9, DownstreamChannelID: 20}, State: storage.HealthStateOpen},
	}}, nil
}

func TestManagedHealthOpsProjectionNamespaceAndPrivateContract(t *testing.T) {
	svc := &managedHealthProjectionStub{}
	deps := &Deps{HealthSvc: svc, DownstreamSvc: managedHealthNamespaceStub{}}
	path := "/v1/health/overview?projection=ops_channels_v1&channel_ids=10&upstream_ids=7&all_upstreams=false&start=1790000000&end=1790003600"
	response := httptest.NewRecorder()
	ManagedHealthHandler(deps).ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, response.Code)
	assert.Equal(t, 1, svc.calls)
	assert.Equal(t, storage.NativeReadScope{DownstreamID: 9, GatewayIDs: []int64{10}, UpstreamIDs: []uint{7}}, svc.scope)
	assert.Contains(t, response.Body.String(), `"schema_version":1`)
	assert.Contains(t, response.Body.String(), `"source":"managed_native"`)
	assert.Contains(t, response.Body.String(), `"state_available":false`)
	for _, secret := range []string{"private-key-name", "upstream_key", `"id":12`, `"id":13`, "groups", "summary", "trend"} {
		assert.NotContains(t, response.Body.String(), secret)
	}
	public := gin.New()
	registerHealth(public.Group("/v1"), deps)
	response = httptest.NewRecorder()
	public.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
	assert.Equal(t, http.StatusNotFound, response.Code)
	assert.Equal(t, 1, svc.calls)
	for _, query := range []string{"projection=ops_channels_v1&channel_ids=10,10", "projection=ops_channels_v1&channel_ids=10&upstream_ids=7,7", "projection=unknown&channel_ids=10"} {
		response := httptest.NewRecorder()
		ManagedHealthHandler(deps).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/health/overview?"+query, nil))
		assert.NotEqual(t, http.StatusOK, response.Code)
	}
	assert.Equal(t, 1, svc.calls)
}

type overviewContextServiceStub struct {
	healthService
	calls int
	seen  context.Context
}

func (s *overviewContextServiceStub) OverviewContext(ctx context.Context, start, end time.Time) (*healthservice.Overview, error) {
	s.calls++
	s.seen = ctx
	return &healthservice.Overview{Start: start, End: end}, nil
}

func TestHealthOverviewRoutePassesContextAndCaches(t *testing.T) {
	svc := &overviewContextServiceStub{}
	router := gin.New()
	registerHealth(router.Group("/api"), &Deps{HealthSvc: svc})
	type requestKey struct{}
	ctx := context.WithValue(context.Background(), requestKey{}, "request-value")
	request := httptest.NewRequest(http.MethodGet, "/api/health/overview?window=1h", nil).WithContext(ctx)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusOK || svc.calls != 1 || svc.seen != ctx {
		t.Fatalf("response=%d calls=%d context=%v", response.Code, svc.calls, svc.seen)
	}
	cached := httptest.NewRecorder()
	router.ServeHTTP(cached, httptest.NewRequest(http.MethodGet, "/api/health/overview?window=1h", nil))
	if cached.Code != http.StatusOK || svc.calls != 1 || cached.Body.String() != response.Body.String() {
		t.Fatalf("cache response=%d calls=%d body=%s", cached.Code, svc.calls, cached.Body.String())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	canceled := httptest.NewRecorder()
	router.ServeHTTP(canceled, request.WithContext(ctx))
	if canceled.Code != http.StatusInternalServerError || svc.calls != 1 {
		t.Fatalf("canceled response=%d calls=%d", canceled.Code, svc.calls)
	}
}

func TestManagedHealthOnlyAllowsPortalReads(t *testing.T) {
	svc := &overviewContextServiceStub{}
	handler := ManagedHealthHandler(&Deps{HealthSvc: svc})
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest("GET", "/v1/health/overview?window=1h", nil))
	require.Equal(t, 200, response.Code)
	require.Equal(t, 1, svc.calls)
	for _, request := range []struct{ method, path string }{
		{"POST", "/v1/health/overview"}, {"POST", "/v1/health/collect"},
		{"POST", "/v1/health/probe-usage/collect"}, {"PUT", "/v1/health/targets"},
		{"DELETE", "/v1/health/probe-plans/1"}, {"GET", "/v1/health/settings?sync=true"},
		{"GET", "/v1/health/targets?sync=true"}, {"GET", "/v1/channels"},
		{"GET", "/api/health/overview"}, {"GET", "/v1/health/probe-sources"},
	} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(request.method, request.path, nil))
		require.Equal(t, 404, response.Code, "%s %s", request.method, request.path)
	}
	require.Equal(t, 1, svc.calls, "blocked requests must never invoke business services")
	for _, path := range []string{"trend", "observations", "transitions"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest("GET", "/v1/health/channels/0/"+path, nil))
		require.Equal(t, 400, response.Code, "portal detail route must retain target-ID validation")
	}
}

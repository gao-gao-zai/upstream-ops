package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	healthservice "github.com/bejix/upstream-ops/backend/health"
	"github.com/gin-gonic/gin"
)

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

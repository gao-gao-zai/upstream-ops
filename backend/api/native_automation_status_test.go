package api

import (
	"context"
	"crypto/ed25519"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/nativeauth"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/strategy"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// Only the two read methods are implemented. Any attempt to read the full
// overview/policy or to write through strategyService fails the test.
type nativeAutomationStatusFixture struct {
	strategyService
	routing, pricing           *strategy.NativeAutomationView
	routingErr, pricingErr     error
	routingReads, pricingReads int
}

func (f *nativeAutomationStatusFixture) NativeAutomation(context.Context) (*strategy.NativeAutomationView, error) {
	f.routingReads++
	return f.routing, f.routingErr
}

func (f *nativeAutomationStatusFixture) NativePricingAutomation(context.Context) (*strategy.NativeAutomationView, error) {
	f.pricingReads++
	return f.pricing, f.pricingErr
}

func automationStatusView(available, configured, enabled bool) *strategy.NativeAutomationView {
	return &strategy.NativeAutomationView{
		Available: available,
		AutomationStatus: nativedata.AutomationStatus{
			Configured: configured, Actor: "private-actor",
			AutomationPolicy: nativedata.AutomationPolicy{Enabled: enabled, PolicyID: 17, PolicyHash: "private-policy", Limits: map[string]nativedata.PricingLimit{"private-group": {MaxRaisePct: 0.5}}},
		},
		EnableBody: "private-enable-body", DisableBody: "private-disable-body",
	}
}

func automationStatusPrincipal() *authz.Principal {
	return &authz.Principal{NativeProvider: "newapi", NativeUserID: 1, NewAPIChannelRead: true, AllChannels: true, Permissions: []string{authz.PermStrategyRead}}
}

func automationStatusRouter(p *authz.Principal, svc strategyService) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	g := r.Group("/api", func(c *gin.Context) {
		if p != nil {
			authz.WithPrincipal(c, p)
		}
	}, nativeScopeGuard(), authz.Guard(denyGuard))
	registerStrategy(g, &Deps{StrategySvc: svc})
	return r
}

func TestNativeAutomationStatusFlags(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		routing, pricing       *strategy.NativeAutomationView
		routingErr, pricingErr error
		want                   string
	}{
		{name: "enabled", routing: automationStatusView(true, true, true), pricing: automationStatusView(true, true, true), want: `{"data":{"routing_enabled":true,"pricing_enabled":true}}`},
		{name: "effective disabled", routing: automationStatusView(true, true, false), pricing: automationStatusView(true, true, true), want: `{"data":{"routing_enabled":false,"pricing_enabled":true}}`},
		{name: "unconfigured", routing: automationStatusView(true, false, false), pricing: automationStatusView(true, false, true), want: `{"data":{"routing_enabled":false,"pricing_enabled":false}}`},
		{name: "unavailable", routing: automationStatusView(false, true, true), pricing: automationStatusView(true, true, true), want: `{"data":{"routing_enabled":null,"pricing_enabled":true}}`},
		{name: "routing failure preserves pricing", routingErr: errors.New("private-routing-error"), pricing: automationStatusView(true, true, false), want: `{"data":{"routing_enabled":null,"pricing_enabled":false}}`},
		{name: "pricing failure preserves routing", routing: automationStatusView(true, true, true), pricingErr: errors.New("private-pricing-error"), want: `{"data":{"routing_enabled":true,"pricing_enabled":null}}`},
		{name: "error overrides value", routing: automationStatusView(true, true, true), routingErr: errors.New("private-error"), want: `{"data":{"routing_enabled":null,"pricing_enabled":null}}`},
		{name: "nil views", want: `{"data":{"routing_enabled":null,"pricing_enabled":null}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := &nativeAutomationStatusFixture{routing: tc.routing, pricing: tc.pricing, routingErr: tc.routingErr, pricingErr: tc.pricingErr}
			r := automationStatusRouter(automationStatusPrincipal(), fixture)
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/strategy/automation-status", nil))
			require.Equal(t, http.StatusOK, w.Code)
			require.JSONEq(t, tc.want, w.Body.String(), "response must contain only the two status flags")
			require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
			require.Equal(t, 1, fixture.routingReads)
			require.Equal(t, 1, fixture.pricingReads)
		})
	}
}

func TestNativeAutomationStatusAccess(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mutate    func(*authz.Principal)
		anonymous bool
		query     string
		want      int
	}{
		{name: "unauthenticated", anonymous: true, want: http.StatusUnauthorized},
		{name: "legacy super admin", mutate: func(p *authz.Principal) { p.NativeProvider = ""; p.IsSuperAdmin = true }, want: http.StatusForbidden},
		{name: "other native provider", mutate: func(p *authz.Principal) { p.NativeProvider = "other" }, want: http.StatusForbidden},
		{name: "missing native actor", mutate: func(p *authz.Principal) { p.NativeUserID = 0 }, want: http.StatusForbidden},
		{name: "missing strategy permission", mutate: func(p *authz.Principal) { p.Permissions = nil }, want: http.StatusForbidden},
		{name: "strategy reader without channel permission", mutate: func(p *authz.Principal) { p.NewAPIChannelRead = false }, want: http.StatusOK},
		{name: "partial channel scope", mutate: func(p *authz.Principal) { p.AllChannels = false; p.NewAPIChannelIDs = []int{7} }, want: http.StatusForbidden},
		{name: "unexpected query", query: "?actor=other", want: http.StatusBadRequest},
		{name: "full native reader without step up", want: http.StatusOK},
		{name: "native root", mutate: func(p *authz.Principal) { p.IsSuperAdmin = true; p.AllChannels = false; p.Permissions = nil }, want: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := automationStatusPrincipal()
			if tc.mutate != nil {
				tc.mutate(p)
			}
			if tc.anonymous {
				p = nil
			}
			fixture := &nativeAutomationStatusFixture{}
			r := automationStatusRouter(p, fixture)
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/strategy/automation-status"+tc.query, nil))
			require.Equal(t, tc.want, w.Code, w.Body.String())
			if tc.want == http.StatusOK {
				require.Equal(t, 1, fixture.routingReads)
				require.Equal(t, 1, fixture.pricingReads)
			} else {
				require.Zero(t, fixture.routingReads)
				require.Zero(t, fixture.pricingReads)
			}
			if tc.name == "partial channel scope" {
				require.Contains(t, w.Body.String(), "native_full_scope_required")
			}
		})
	}
}

func TestNativeAutomationStatusRequiresSignedBrowserIdentity(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	fixture := &nativeAutomationStatusFixture{}
	r := gin.New()
	Register(r, &Deps{NativeAuth: NativeAuthMiddleware(verifier), StrategySvc: fixture})
	for _, signed := range []bool{false, true} {
		req := httptest.NewRequest(http.MethodGet, "/api/strategy/automation-status", nil)
		if signed {
			claims := nativeTestClaims(req, nil)
			claims.Version, claims.Root = 2, false
			claims.Authorization = &nativeauth.Authorization{Permissions: []string{authz.PermStrategyRead}, Scope: nativeauth.ChannelScope{AllChannels: true}}
			req.Header.Set("X-NewAPI-UpstreamOps-Assertion", signNativeTestClaims(t, private, claims))
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if signed {
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		} else {
			require.Equal(t, http.StatusUnauthorized, w.Code)
		}
	}
	require.Equal(t, 1, fixture.routingReads)
	require.Equal(t, 1, fixture.pricingReads)
}

func TestNativeAutomationStatusNotExposedExternally(t *testing.T) {
	fixture := &nativeAutomationStatusFixture{}
	r := gin.New()
	RegisterExternal(r, &Deps{StrategySvc: fixture})
	for _, route := range r.Routes() {
		require.NotEqual(t, "/v1/strategy/automation-status", route.Path)
		require.NotEqual(t, "/api/strategy/automation-status", route.Path)
	}
	for _, route := range externalRouteRules {
		require.NotEqual(t, "/v1/strategy/automation-status", route.pattern)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/strategy/automation-status", nil))
	require.Equal(t, http.StatusNotFound, w.Code)
	require.Zero(t, fixture.routingReads)
	require.Zero(t, fixture.pricingReads)
}

func TestNativeAutomationStatusMissingReaders(t *testing.T) {
	r := automationStatusRouter(automationStatusPrincipal(), &nativeScopedStrategyFixture{})
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/strategy/automation-status", nil))
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `{"data":{"routing_enabled":null,"pricing_enabled":null}}`, w.Body.String())
}

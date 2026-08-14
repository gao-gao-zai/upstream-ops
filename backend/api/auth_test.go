package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/gin-gonic/gin"
)

func TestLoginSetsHTTPOnlyCookieAndLogoutClearsIt(t *testing.T) {
	gin.SetMode(gin.TestMode)
	authSvc, err := auth.New(
		"admin",
		"this-is-a-long-test-password",
		"this-is-a-long-enough-test-token-secret",
		time.Hour,
	)
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	runtime := runtimeconfig.New(
		"", "", nil, nil, nil, authSvc, nil,
		config.ProxyConfig{}, config.UpstreamConfig{}, nil,
	)
	deps := &Deps{Runtime: runtime}
	router := gin.New()
	apiGroup := router.Group("/api")
	apiGroup.Use(runtime.AuthMiddleware())
	registerAuth(apiGroup, deps)

	body, _ := json.Marshal(loginInput{Username: "admin", Password: "this-is-a-long-test-password"})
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
}

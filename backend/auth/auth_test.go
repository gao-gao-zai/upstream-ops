package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

const testPassword = "this-is-a-long-test-password"
const testSecret = "this-is-a-long-enough-test-token-secret"

func TestMiddlewareAcceptsCookieAndRejectsURLToken(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc, err := New("admin", testPassword, testSecret, time.Hour)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	token, _, err := svc.Login("admin", testPassword)
	if err != nil {
		t.Fatalf("Login: %v", err)
	}

	router := gin.New()
	api := router.Group("/api")
	api.Use(svc.Middleware())
	api.GET("/private", func(c *gin.Context) { c.Status(http.StatusNoContent) })

	withCookie := httptest.NewRequest(http.MethodGet, "/api/private", nil)
	withCookie.AddCookie(&http.Cookie{Name: "uh_token", Value: token})
	withCookieResponse := httptest.NewRecorder()
	router.ServeHTTP(withCookieResponse, withCookie)
	if withCookieResponse.Code != http.StatusNoContent {
		t.Fatalf("cookie request status = %d, want %d", withCookieResponse.Code, http.StatusNoContent)
	}

	withURLToken := httptest.NewRequest(http.MethodGet, "/api/private?token="+token, nil)
	withURLTokenResponse := httptest.NewRecorder()
	router.ServeHTTP(withURLTokenResponse, withURLToken)
	if withURLTokenResponse.Code != http.StatusUnauthorized {
		t.Fatalf("URL token request status = %d, want %d", withURLTokenResponse.Code, http.StatusUnauthorized)
	}
}

func TestLoginForRateLimitsFailures(t *testing.T) {
	svc, err := New("admin", testPassword, testSecret, time.Hour)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i := 0; i < maxLoginFailures-1; i++ {
		if _, _, err := svc.LoginFor("127.0.0.1", "admin", "bad-password"); err != ErrInvalidCredentials {
			t.Fatalf("failure %d error = %v, want invalid credentials", i+1, err)
		}
	}
	if _, _, err := svc.LoginFor("127.0.0.1", "admin", "bad-password"); err != ErrTooManyAttempts {
		t.Fatalf("last allowed failure error = %v, want rate limit", err)
	}
	if _, _, err := svc.LoginFor("127.0.0.1", "admin", testPassword); err != ErrTooManyAttempts {
		t.Fatalf("blocked login error = %v, want rate limit", err)
	}
}

func TestNewRejectsWeakCredentials(t *testing.T) {
	if _, err := New("admin", "short", testSecret, time.Hour); err == nil {
		t.Fatal("New accepted a short password")
	}
	if _, err := New("admin", testPassword, "short", time.Hour); err == nil {
		t.Fatal("New accepted a short token secret")
	}
}

package newapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bejix/upstream-ops/backend/connector"
)

func TestLoginUsesTurnstileBrowserContext(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/user/login" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		if got := r.URL.Query().Get("turnstile"); got != "token-123" {
			t.Fatalf("turnstile = %q", got)
		}
		if got := r.Header.Get("User-Agent"); got != "solver-agent" {
			t.Fatalf("user-agent = %q", got)
		}
		if got := r.Header.Get("Cookie"); got != "cf_clearance=clear" {
			t.Fatalf("cookie = %q", got)
		}
		http.SetCookie(w, &http.Cookie{Name: "session", Value: "ok"})
		_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"id":1}}`))
	}))
	defer server.Close()

	session, err := New().Login(context.Background(), &connector.Channel{
		SiteURL:            server.URL,
		Username:           "user",
		Password:           "pass",
		TurnstileToken:     "token-123",
		TurnstileUserAgent: "solver-agent",
		TurnstileCookie:    "cf_clearance=clear",
	})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	if session.Cookie != "cf_clearance=clear; session=ok" || session.UserAgent != "solver-agent" {
		t.Fatalf("session context = %#v", session)
	}
}

package sub2api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bejix/upstream-ops/backend/connector"
)

func TestLoginUsesTurnstileBrowserContext(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/auth/login" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		if got := r.Header.Get("User-Agent"); got != "solver-agent" {
			t.Fatalf("user-agent = %q", got)
		}
		if got := r.Header.Get("Cookie"); got != "cf_clearance=clear" {
			t.Fatalf("cookie = %q", got)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if body["turnstile_token"] != "token-123" {
			t.Fatalf("turnstile_token = %#v", body["turnstile_token"])
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"access_token":"access","refresh_token":"refresh","expires_in":3600}}`))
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
	if session.Cookie != "cf_clearance=clear" || session.UserAgent != "solver-agent" {
		t.Fatalf("session context = %#v", session)
	}
}

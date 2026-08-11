package captcha

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestFlareSolverrUsesCustomEndpointAndReturnsBrowserContext(t *testing.T) {
	var got flareSolverrRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1" {
			t.Fatalf("path = %q, want /v1", r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"status":"ok",
			"message":"Challenge solved!",
			"solution":{
				"turnstile_token":"token-123",
				"userAgent":"solver-agent",
				"cookies":[{"name":"cf_clearance","value":"clear"},{"name":"session","value":"abc"}]
			}
		}`))
	}))
	defer server.Close()

	provider := newFlareSolverr(Config{
		Endpoint: server.URL + "/",
		Extra:    `{"max_timeout_ms":25000,"tabs_till_verify":2,"turnstile_wait_seconds":12,"disable_media":true}`,
	})
	solution, err := provider.SolveTurnstileWithContext(context.Background(), SolveRequest{
		SiteKey:         "site-key",
		PageURL:         "https://target.example/login",
		BrowserProxyURL: "socks5://user:p%40ss@proxy.example:1080",
	})
	if err != nil {
		t.Fatalf("SolveTurnstileWithContext: %v", err)
	}
	if solution.Token != "token-123" || solution.UserAgent != "solver-agent" {
		t.Fatalf("solution = %#v", solution)
	}
	if solution.Cookie != "cf_clearance=clear; session=abc" {
		t.Fatalf("cookie = %q", solution.Cookie)
	}
	if got.Cmd != "request.get" || got.URL != "https://target.example/login" {
		t.Fatalf("request = %#v", got)
	}
	if got.MaxTimeout != 25000 || got.TabsTillVerify != 2 || got.TurnstileWait != 12 || !got.DisableMedia || !got.ReturnOnlyCookies {
		t.Fatalf("request options = %#v", got)
	}
	if got.Proxy == nil || got.Proxy.URL != "socks5://proxy.example:1080" || got.Proxy.Username != "user" || got.Proxy.Password != "p@ss" {
		t.Fatalf("proxy = %#v", got.Proxy)
	}
}

func TestFlareSolverrDefaultsTurnstileDetectionWait(t *testing.T) {
	var got flareSolverrRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		_, _ = w.Write([]byte(`{"status":"ok","message":"Challenge solved!","solution":{"turnstile_token":"token"}}`))
	}))
	defer server.Close()

	provider := newFlareSolverr(Config{Endpoint: server.URL})
	if _, err := provider.SolveTurnstile(context.Background(), "site-key", "https://target.example/login"); err != nil {
		t.Fatalf("SolveTurnstile: %v", err)
	}
	if got.TurnstileWait != 20 {
		t.Fatalf("turnstileWaitInSeconds = %d, want 20", got.TurnstileWait)
	}
}

func TestFlareSolverrRejectsMissingToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","message":"Challenge not detected!","solution":{"cookies":[]}}`))
	}))
	defer server.Close()

	provider := newFlareSolverr(Config{Endpoint: server.URL})
	_, err := provider.SolveTurnstile(context.Background(), "site-key", "https://target.example")
	if err == nil || !strings.Contains(err.Error(), "token not found") {
		t.Fatalf("error = %v", err)
	}
}

func TestFlareSolverrEndpointAcceptsBaseOrV1URL(t *testing.T) {
	tests := map[string]string{
		"http://flaresolverr:8191":       "http://flaresolverr:8191/v1",
		"http://flaresolverr:8191/":      "http://flaresolverr:8191/v1",
		"https://solver.example/api/v1":  "https://solver.example/api/v1",
		"https://solver.example/api/v1/": "https://solver.example/api/v1",
	}
	for input, want := range tests {
		if got := flareSolverrEndpoint(input); got != want {
			t.Errorf("flareSolverrEndpoint(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestFlareSolverrRejectsInvalidExtra(t *testing.T) {
	provider := newFlareSolverr(Config{Endpoint: "http://flaresolverr:8191", Extra: "{"})
	_, err := provider.SolveTurnstile(context.Background(), "site-key", "https://target.example")
	if err == nil || !strings.Contains(err.Error(), "valid JSON") {
		t.Fatalf("error = %v", err)
	}
}

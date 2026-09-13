package channel

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	_ "github.com/bejix/upstream-ops/backend/connector/newapi"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
)

// TestMain 放行内网出站：本包测试全部依赖 httptest 服务器（绑定 127.0.0.1）。
// 生产守卫的行为由 backend/egress 包自身的测试覆盖
// （AllowPrivate=false 下断言拦截、放行、重定向、代理场景）。
func TestMain(m *testing.M) {
	restore := AllowPrivateEgressForTest()
	code := m.Run()
	restore()
	os.Exit(code)
}

func TestRunHealthProbeSupportsConfiguredAPIFormats(t *testing.T) {
	tests := []struct {
		name             string
		format           string
		path             string
		authHeader       string
		anthropicAPIKey  string
		anthropicVersion string
		streamResponse   string
		promptTokens     int64
		completionTokens int64
	}{
		{
			name: "openai chat", format: connector.HealthProbeAPIFormatOpenAIChat,
			path: "/v1/chat/completions", authHeader: "Bearer test-key",
			streamResponse: "data: {\"choices\":[{\"delta\":{\"content\":\"OK\"}}]}\n\n" +
				"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}\n\n" +
				"data: [DONE]\n\n",
			promptTokens: 5, completionTokens: 2,
		},
		{
			name: "openai responses", format: connector.HealthProbeAPIFormatOpenAIResponses,
			path: "/v1/responses", authHeader: "Bearer test-key",
			streamResponse: "data: {\"type\":\"response.output_text.delta\",\"delta\":\"OK\"}\n\n" +
				"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":6,\"output_tokens\":2}}}\n\n",
			promptTokens: 6, completionTokens: 2,
		},
		{
			name: "anthropic messages", format: connector.HealthProbeAPIFormatAnthropicMessages,
			path: "/v1/messages", anthropicAPIKey: "test-key", anthropicVersion: "2023-06-01",
			streamResponse: "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":7,\"output_tokens\":0}}}\n\n" +
				"data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"OK\"}}\n\n" +
				"data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":2}}\n\n",
			promptTokens: 7, completionTokens: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != tt.path {
					t.Errorf("path = %q, want %q", r.URL.Path, tt.path)
				}
				if got := r.Header.Get("Authorization"); got != tt.authHeader {
					t.Errorf("Authorization = %q, want %q", got, tt.authHeader)
				}
				if got := r.Header.Get("x-api-key"); got != tt.anthropicAPIKey {
					t.Errorf("x-api-key = %q, want %q", got, tt.anthropicAPIKey)
				}
				if got := r.Header.Get("anthropic-version"); got != tt.anthropicVersion {
					t.Errorf("anthropic-version = %q, want %q", got, tt.anthropicVersion)
				}
				var payload map[string]any
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Errorf("decode request: %v", err)
				}
				if payload["model"] != "probe-model" || payload["stream"] != true {
					t.Errorf("payload = %#v", payload)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(tt.streamResponse))
			}))
			defer server.Close()

			result, err := runHealthProbe(context.Background(), server.URL, "", "test-key", connector.HealthProbeRequest{
				Model: "probe-model", APIFormat: tt.format,
			}, config.UpstreamConfig{TimeoutSeconds: 5, UserAgent: "health-probe-test"})
			if err != nil {
				t.Fatal(err)
			}
			if !result.Success || result.StatusCode != http.StatusOK || result.FirstTokenMS == nil {
				t.Fatalf("result = %#v", result)
			}
			if result.PromptTokens == nil || *result.PromptTokens != tt.promptTokens ||
				result.CompletionTokens == nil || *result.CompletionTokens != tt.completionTokens {
				t.Fatalf("usage = prompt %v completion %v", result.PromptTokens, result.CompletionTokens)
			}
		})
	}
}

func TestRunHealthProbeReturnsHTTPFailureAsObservation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
	}))
	defer server.Close()

	result, err := runHealthProbe(context.Background(), server.URL, "", "test-key", connector.HealthProbeRequest{
		Model: "probe-model", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}, config.UpstreamConfig{TimeoutSeconds: 5})
	if err != nil {
		t.Fatal(err)
	}
	if result.Success || result.StatusCode != http.StatusTooManyRequests || result.ErrorMessage != "rate limited" {
		t.Fatalf("result = %#v", result)
	}
}

func TestProbeAPIKeyCachesRevealedKey(t *testing.T) {
	svc, cipher := testService(t)
	var authCalls atomic.Int32
	var revealCalls atomic.Int32
	var probeCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/user/self":
			authCalls.Add(1)
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"id":7}}`))
		case "/api/token/9/key":
			revealCalls.Add(1)
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"key":"sk-cached"}}`))
		case "/v1/chat/completions":
			probeCalls.Add(1)
			if got := r.Header.Get("Authorization"); got != "Bearer sk-cached" {
				t.Errorf("Authorization = %q", got)
			}
			_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"OK"}}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	channel := createProbeTestChannel(t, svc, cipher, server.URL)

	for range 2 {
		result, err := svc.ProbeAPIKey(context.Background(), channel.ID, 9, testHealthProbeRequest())
		if err != nil {
			t.Fatal(err)
		}
		if !result.Success {
			t.Fatalf("result = %#v", result)
		}
	}
	if got := authCalls.Load(); got != 1 {
		t.Fatalf("auth calls = %d, want 1", got)
	}
	if got := revealCalls.Load(); got != 1 {
		t.Fatalf("reveal calls = %d, want 1", got)
	}
	if got := probeCalls.Load(); got != 2 {
		t.Fatalf("probe calls = %d, want 2", got)
	}
}

func TestProbeAPIKeyCoalescesConcurrentCacheMisses(t *testing.T) {
	svc, cipher := testService(t)
	var authCalls atomic.Int32
	var revealCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/user/self":
			authCalls.Add(1)
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"id":7}}`))
		case "/api/token/9/key":
			revealCalls.Add(1)
			time.Sleep(30 * time.Millisecond)
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"key":"sk-shared"}}`))
		case "/v1/chat/completions":
			_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"OK"}}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	channel := createProbeTestChannel(t, svc, cipher, server.URL)

	const callers = 6
	start := make(chan struct{})
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			<-start
			result, err := svc.ProbeAPIKey(context.Background(), channel.ID, 9, testHealthProbeRequest())
			if err == nil && !result.Success {
				err = errors.New("probe failed")
			}
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := authCalls.Load(); got != 1 {
		t.Fatalf("auth calls = %d, want 1", got)
	}
	if got := revealCalls.Load(); got != 1 {
		t.Fatalf("reveal calls = %d, want 1", got)
	}
}

func TestProbeAPIKeyRefreshesOnceAfterAuthFailure(t *testing.T) {
	svc, cipher := testService(t)
	var authCalls atomic.Int32
	var revealCalls atomic.Int32
	var probeCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/user/self":
			authCalls.Add(1)
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"id":7}}`))
		case "/api/token/9/key":
			call := revealCalls.Add(1)
			key := "sk-old"
			if call > 1 {
				key = "sk-new"
			}
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"key":"` + key + `"}}`))
		case "/v1/chat/completions":
			probeCalls.Add(1)
			if r.Header.Get("Authorization") == "Bearer sk-old" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":{"message":"invalid key"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"OK"}}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	channel := createProbeTestChannel(t, svc, cipher, server.URL)

	result, err := svc.ProbeAPIKey(context.Background(), channel.ID, 9, testHealthProbeRequest())
	if err != nil {
		t.Fatal(err)
	}
	if !result.Success {
		t.Fatalf("result = %#v", result)
	}
	if got := authCalls.Load(); got != 2 {
		t.Fatalf("auth calls = %d, want 2", got)
	}
	if got := revealCalls.Load(); got != 2 {
		t.Fatalf("reveal calls = %d, want 2", got)
	}
	if got := probeCalls.Load(); got != 2 {
		t.Fatalf("probe calls = %d, want 2", got)
	}

	result, err = svc.ProbeAPIKey(context.Background(), channel.ID, 9, testHealthProbeRequest())
	if err != nil || !result.Success {
		t.Fatalf("cached retry result = %#v err = %v", result, err)
	}
	if got := revealCalls.Load(); got != 2 {
		t.Fatalf("reveal calls after cached probe = %d, want 2", got)
	}
}

func TestProbeAPIKeyCoalescesConcurrentAuthRefresh(t *testing.T) {
	svc, cipher := testService(t)
	const callers = 6
	var authCalls atomic.Int32
	var revealCalls atomic.Int32
	var oldProbeCalls atomic.Int32
	var newProbeCalls atomic.Int32
	releaseOldProbes := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/user/self":
			authCalls.Add(1)
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"id":7}}`))
		case "/api/token/9/key":
			call := revealCalls.Add(1)
			key := "sk-old"
			if call > 1 {
				key = "sk-new"
			}
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"key":"` + key + `"}}`))
		case "/v1/chat/completions":
			if r.Header.Get("Authorization") == "Bearer sk-old" {
				if oldProbeCalls.Add(1) == callers {
					close(releaseOldProbes)
				}
				<-releaseOldProbes
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":{"message":"invalid key"}}`))
				return
			}
			newProbeCalls.Add(1)
			_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"OK"}}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	channel := createProbeTestChannel(t, svc, cipher, server.URL)
	resolved, err := svc.Resolve(context.Background(), channel)
	if err != nil {
		t.Fatal(err)
	}
	if key, _, err := svc.cachedAPIKey(context.Background(), channel, resolved, 9); err != nil || key != "sk-old" {
		t.Fatalf("prime cache key = %q err = %v", key, err)
	}

	start := make(chan struct{})
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			<-start
			result, err := svc.ProbeAPIKey(context.Background(), channel.ID, 9, testHealthProbeRequest())
			if err == nil && !result.Success {
				err = errors.New("probe failed")
			}
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := authCalls.Load(); got != 2 {
		t.Fatalf("auth calls = %d, want 2", got)
	}
	if got := revealCalls.Load(); got != 2 {
		t.Fatalf("reveal calls = %d, want 2", got)
	}
	if got := oldProbeCalls.Load(); got != callers {
		t.Fatalf("old-key probe calls = %d, want %d", got, callers)
	}
	if got := newProbeCalls.Load(); got != callers {
		t.Fatalf("new-key probe calls = %d, want %d", got, callers)
	}
}

func TestProbeAPIKeyDoesNotRefreshForNonAuthFailure(t *testing.T) {
	svc, cipher := testService(t)
	var revealCalls atomic.Int32
	var probeCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/user/self":
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"id":7}}`))
		case "/api/token/9/key":
			revealCalls.Add(1)
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"key":"sk-rate-limited"}}`))
		case "/v1/chat/completions":
			probeCalls.Add(1)
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	channel := createProbeTestChannel(t, svc, cipher, server.URL)

	result, err := svc.ProbeAPIKey(context.Background(), channel.ID, 9, testHealthProbeRequest())
	if err != nil {
		t.Fatal(err)
	}
	if result.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("result = %#v", result)
	}
	if got := revealCalls.Load(); got != 1 {
		t.Fatalf("reveal calls = %d, want 1", got)
	}
	if got := probeCalls.Load(); got != 1 {
		t.Fatalf("probe calls = %d, want 1", got)
	}
}

func TestInvalidateAPIKeyCacheForcesReveal(t *testing.T) {
	svc, cipher := testService(t)
	var revealCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/user/self":
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"id":7}}`))
		case "/api/token/9/key":
			revealCalls.Add(1)
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"key":"sk-current"}}`))
		case "/v1/chat/completions":
			_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"OK"}}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	channel := createProbeTestChannel(t, svc, cipher, server.URL)

	if _, err := svc.ProbeAPIKey(context.Background(), channel.ID, 9, testHealthProbeRequest()); err != nil {
		t.Fatal(err)
	}
	svc.InvalidateAPIKeyCache(channel.ID)
	if _, err := svc.ProbeAPIKey(context.Background(), channel.ID, 9, testHealthProbeRequest()); err != nil {
		t.Fatal(err)
	}
	if got := revealCalls.Load(); got != 2 {
		t.Fatalf("reveal calls = %d, want 2", got)
	}
}

func TestAPIKeyCacheActivelyDeletesExpiredPlaintext(t *testing.T) {
	svc, _ := testService(t)
	cacheID := apiKeyCacheID{ChannelID: 1, KeyID: 9}
	entry := apiKeyCacheEntry{
		Value:     "sk-expiring",
		ExpiresAt: time.Now().Add(20 * time.Millisecond),
		Version:   1,
	}
	svc.storeAPIKeyCache(cacheID, entry)

	deadline := time.Now().Add(time.Second)
	for {
		if _, ok := svc.apiKeyCache.Load(cacheID); !ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("expired API key plaintext remained in cache")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func createProbeTestChannel(t *testing.T, svc *Service, cipher *crypto.Cipher, siteURL string) *storage.Channel {
	t.Helper()
	credential, err := cipher.Encrypt(`{"cookie":"session=1","user_id":"7"}`)
	if err != nil {
		t.Fatal(err)
	}
	channel := &storage.Channel{
		Name:           "probe-cache",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        siteURL,
		PasswordCipher: credential,
		CredentialMode: storage.CredentialModeToken,
		MonitorEnabled: true,
	}
	if err := svc.Channels.Create(channel); err != nil {
		t.Fatal(err)
	}
	return channel
}

func testHealthProbeRequest() connector.HealthProbeRequest {
	return connector.HealthProbeRequest{
		Model:     "probe-model",
		APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}
}

package channel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
)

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

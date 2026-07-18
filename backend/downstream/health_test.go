package downstream

import (
	"encoding/json"
	"testing"
)

func TestHealthLogDurationParsing(t *testing.T) {
	if got := rawDurationMS(json.RawMessage(`1.25`), true); got == nil || *got != 1250 {
		t.Fatalf("seconds duration = %v, want 1250ms", got)
	}
	if got := rawDurationMS(json.RawMessage(`"850"`), false); got == nil || *got != 850 {
		t.Fatalf("millisecond duration = %v, want 850ms", got)
	}
	if got := rawSecondsDurationMS(json.RawMessage(`600`)); got == nil || *got != 600000 {
		t.Fatalf("explicit seconds duration = %v, want 600000ms", got)
	}
}

func TestHealthLogTotalLatencyPrefersUseTime(t *testing.T) {
	other := map[string]any{"latency_ms": float64(9000)}
	got := healthLogTotalLatencyMS(json.RawMessage(`68`), json.RawMessage(`70000`), other)
	if got == nil || *got != 68000 {
		t.Fatalf("total latency = %v, want 68000ms", got)
	}
}

func TestHealthLogOtherParsing(t *testing.T) {
	values := decodeLogOther(json.RawMessage(`{"request_id":"req-1","status_code":429,"first_token_time":0.8,"cached_tokens":"12"}`))
	if got := stringValue(values, "request_id"); got != "req-1" {
		t.Fatalf("request id = %q", got)
	}
	if got := int(numberValue(values, "status_code")); got != 429 {
		t.Fatalf("status code = %d", got)
	}
	if got := durationFromMap(values, "first_token_time"); got == nil || *got != 800 {
		t.Fatalf("first token = %v, want 800ms", got)
	}
	if got := int64(numberValue(values, "cached_tokens")); got != 12 {
		t.Fatalf("cached tokens = %d", got)
	}
}

func TestHealthLogOtherAcceptsJSONString(t *testing.T) {
	values := decodeLogOther(json.RawMessage(`"{\"request_id\":\"req-2\"}"`))
	if got := stringValue(values, "request_id"); got != "req-2" {
		t.Fatalf("request id = %q", got)
	}
}

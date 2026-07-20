package channel

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	xproxy "golang.org/x/net/proxy"
)

const healthProbeResponseLimit = 1 << 20

func (s *Service) ProbeAPIKey(ctx context.Context, channelID uint, keyID int64, request connector.HealthProbeRequest) (*connector.HealthProbeResult, error) {
	channel, err := s.Channels.FindByID(channelID)
	if err != nil {
		return nil, err
	}
	resolved, err := s.Resolve(ctx, channel)
	if err != nil {
		return nil, err
	}
	key, version, err := s.cachedAPIKey(ctx, channel, resolved, keyID)
	if err != nil {
		return nil, err
	}
	result, err := runHealthProbe(ctx, resolved.SiteURL, resolved.ProxyURL, key, request, s.upstreamConfig())
	if err != nil || result == nil || (result.StatusCode != http.StatusUnauthorized && result.StatusCode != http.StatusForbidden) {
		return result, err
	}

	refreshedKey, refreshErr := s.refreshAPIKeyAfterAuthFailure(ctx, channel, resolved, keyID, version)
	if refreshErr != nil {
		return result, fmt.Errorf("健康探测认证失败，刷新 API Key 失败: %w", refreshErr)
	}
	return runHealthProbe(ctx, resolved.SiteURL, resolved.ProxyURL, refreshedKey, request, s.upstreamConfig())
}

func runHealthProbe(
	ctx context.Context,
	baseURL string,
	proxyURL string,
	apiKey string,
	request connector.HealthProbeRequest,
	httpConfig config.UpstreamConfig,
) (*connector.HealthProbeResult, error) {
	request.Model = strings.TrimSpace(request.Model)
	request.APIFormat = strings.TrimSpace(request.APIFormat)
	if request.Model == "" {
		return nil, errors.New("健康探测模型不能为空")
	}
	if !connector.ValidHealthProbeAPIFormat(request.APIFormat) {
		return nil, errors.New("健康探测 API 格式无效")
	}
	if strings.TrimSpace(apiKey) == "" {
		return nil, errors.New("健康探测 API Key 为空")
	}

	endpoint, body, headers, err := healthProbePayload(baseURL, apiKey, request)
	if err != nil {
		return nil, err
	}
	client, err := healthProbeHTTPClient(proxyURL, httpConfig)
	if err != nil {
		return nil, err
	}

	startedAt := time.Now()
	result := &connector.HealthProbeResult{StartedAt: startedAt}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	if userAgent := strings.TrimSpace(httpConfig.WithDefaults().UserAgent); userAgent != "" {
		req.Header.Set("User-Agent", userAgent)
	}

	resp, err := client.Do(req)
	if err != nil {
		setProbeLatency(result, startedAt)
		result.ErrorMessage = err.Error()
		return result, nil
	}
	defer resp.Body.Close()
	result.StatusCode = resp.StatusCode

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, healthProbeResponseLimit))
		setProbeLatency(result, startedAt)
		if readErr != nil {
			result.ErrorMessage = readErr.Error()
		} else {
			result.ErrorMessage = healthProbeErrorMessage(data, resp.Status)
		}
		return result, nil
	}

	if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		err = consumeHealthProbeStream(resp.Body, request.APIFormat, startedAt, result)
	} else {
		var data []byte
		data, err = io.ReadAll(io.LimitReader(resp.Body, healthProbeResponseLimit))
		if err == nil {
			consumeHealthProbeEvent(data, request.APIFormat, startedAt, result)
		}
	}
	setProbeLatency(result, startedAt)
	if err != nil {
		result.ErrorMessage = err.Error()
		return result, nil
	}
	if result.ErrorMessage != "" {
		return result, nil
	}
	result.Success = true
	return result, nil
}

func healthProbePayload(baseURL, apiKey string, request connector.HealthProbeRequest) (string, []byte, map[string]string, error) {
	headers := map[string]string{}
	var path string
	var payload any
	switch request.APIFormat {
	case connector.HealthProbeAPIFormatOpenAIChat:
		path = "/v1/chat/completions"
		headers["Authorization"] = "Bearer " + strings.TrimSpace(apiKey)
		payload = map[string]any{
			"model": request.Model,
			"messages": []map[string]string{{
				"role": "user", "content": "Reply with exactly: OK",
			}},
			"max_tokens": 8,
			"stream":     true,
			"stream_options": map[string]bool{
				"include_usage": true,
			},
		}
	case connector.HealthProbeAPIFormatOpenAIResponses:
		path = "/v1/responses"
		headers["Authorization"] = "Bearer " + strings.TrimSpace(apiKey)
		payload = map[string]any{
			"model":             request.Model,
			"input":             "Reply with exactly: OK",
			"max_output_tokens": 8,
			"stream":            true,
		}
	case connector.HealthProbeAPIFormatAnthropicMessages:
		path = "/v1/messages"
		headers["x-api-key"] = strings.TrimSpace(apiKey)
		headers["anthropic-version"] = "2023-06-01"
		payload = map[string]any{
			"model": request.Model,
			"messages": []map[string]string{{
				"role": "user", "content": "Reply with exactly: OK",
			}},
			"max_tokens": 8,
			"stream":     true,
		}
	default:
		return "", nil, nil, errors.New("健康探测 API 格式无效")
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", nil, nil, err
	}
	return joinHealthProbeURL(baseURL, path), data, headers, nil
}

func joinHealthProbeURL(baseURL, path string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if strings.HasSuffix(strings.ToLower(base), "/v1") && strings.HasPrefix(path, "/v1/") {
		return base + strings.TrimPrefix(path, "/v1")
	}
	return base + path
}

func healthProbeHTTPClient(proxyURL string, upstream config.UpstreamConfig) (*http.Client, error) {
	upstream = upstream.WithDefaults()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if raw := strings.TrimSpace(proxyURL); raw != "" {
		parsed, err := url.Parse(raw)
		if err != nil {
			return nil, fmt.Errorf("解析健康探测代理: %w", err)
		}
		if strings.EqualFold(parsed.Scheme, "socks5") || strings.EqualFold(parsed.Scheme, "socks5h") {
			dialer, err := xproxy.FromURL(parsed, xproxy.Direct)
			if err != nil {
				return nil, fmt.Errorf("初始化健康探测代理: %w", err)
			}
			transport.Proxy = nil
			if contextDialer, ok := dialer.(xproxy.ContextDialer); ok {
				transport.DialContext = contextDialer.DialContext
			} else {
				transport.DialContext = func(_ context.Context, network, address string) (net.Conn, error) {
					return dialer.Dial(network, address)
				}
			}
		} else {
			transport.Proxy = http.ProxyURL(parsed)
		}
	}
	return &http.Client{
		Timeout:   time.Duration(upstream.TimeoutSeconds) * time.Second,
		Transport: transport,
	}, nil
}

func consumeHealthProbeStream(reader io.Reader, format string, startedAt time.Time, result *connector.HealthProbeResult) error {
	scanner := bufio.NewScanner(io.LimitReader(reader, healthProbeResponseLimit))
	scanner.Buffer(make([]byte, 4096), 256*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "" || data == "[DONE]" {
			continue
		}
		consumeHealthProbeEvent([]byte(data), format, startedAt, result)
	}
	return scanner.Err()
}

func consumeHealthProbeEvent(data []byte, format string, startedAt time.Time, result *connector.HealthProbeResult) {
	var event map[string]any
	if json.Unmarshal(data, &event) != nil {
		return
	}
	if message := nestedString(event, "error", "message"); message != "" {
		result.ErrorMessage = message
	}
	switch format {
	case connector.HealthProbeAPIFormatOpenAIChat:
		if text := nestedArrayString(event, "choices", "delta", "content"); text == "" {
			markProbeFirstToken(result, startedAt, nestedArrayString(event, "choices", "message", "content"))
		} else {
			markProbeFirstToken(result, startedAt, text)
		}
		assignProbeUsage(result, event["usage"], "prompt_tokens", "completion_tokens")
	case connector.HealthProbeAPIFormatOpenAIResponses:
		markProbeFirstToken(result, startedAt, stringValue(event["delta"]))
		markProbeFirstToken(result, startedAt, nestedString(event, "response", "output_text"))
		if response, ok := event["response"].(map[string]any); ok {
			assignProbeUsage(result, response["usage"], "input_tokens", "output_tokens")
		}
		assignProbeUsage(result, event["usage"], "input_tokens", "output_tokens")
	case connector.HealthProbeAPIFormatAnthropicMessages:
		markProbeFirstToken(result, startedAt, nestedString(event, "delta", "text"))
		markProbeFirstToken(result, startedAt, nestedArrayString(event, "content", "", "text"))
		if message, ok := event["message"].(map[string]any); ok {
			assignProbeUsage(result, message["usage"], "input_tokens", "output_tokens")
		}
		assignProbeUsage(result, event["usage"], "input_tokens", "output_tokens")
	}
}

func markProbeFirstToken(result *connector.HealthProbeResult, startedAt time.Time, text string) {
	if result.FirstTokenMS != nil || text == "" {
		return
	}
	value := time.Since(startedAt).Milliseconds()
	result.FirstTokenMS = &value
}

func setProbeLatency(result *connector.HealthProbeResult, startedAt time.Time) {
	total := time.Since(startedAt).Milliseconds()
	result.TotalLatencyMS = &total
	if result.FirstTokenMS != nil {
		duration := total - *result.FirstTokenMS
		if duration < 1 {
			duration = 1
		}
		result.OutputDurationMS = &duration
	}
}

func assignProbeUsage(result *connector.HealthProbeResult, raw any, promptKey, completionKey string) {
	usage, ok := raw.(map[string]any)
	if !ok {
		return
	}
	if value, ok := int64Value(usage[promptKey]); ok {
		result.PromptTokens = &value
	}
	if value, ok := int64Value(usage[completionKey]); ok {
		result.CompletionTokens = &value
	}
}

func int64Value(value any) (int64, bool) {
	number, ok := value.(float64)
	if !ok {
		return 0, false
	}
	return int64(number), true
}

func stringValue(value any) string {
	text, _ := value.(string)
	return text
}

func nestedString(value map[string]any, keys ...string) string {
	var current any = value
	for _, key := range keys {
		object, ok := current.(map[string]any)
		if !ok {
			return ""
		}
		current = object[key]
	}
	return stringValue(current)
}

func nestedArrayString(value map[string]any, arrayKey, objectKey, valueKey string) string {
	items, ok := value[arrayKey].([]any)
	if !ok {
		return ""
	}
	for _, item := range items {
		object, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if objectKey != "" {
			object, ok = object[objectKey].(map[string]any)
			if !ok {
				continue
			}
		}
		if text := stringValue(object[valueKey]); text != "" {
			return text
		}
	}
	return ""
}

func healthProbeErrorMessage(data []byte, fallback string) string {
	var payload map[string]any
	if json.Unmarshal(data, &payload) == nil {
		if message := nestedString(payload, "error", "message"); message != "" {
			return message
		}
		if message := stringValue(payload["message"]); message != "" {
			return message
		}
	}
	if text := strings.TrimSpace(string(data)); text != "" {
		return text
	}
	return fallback
}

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
	"github.com/bejix/upstream-ops/backend/egress"
	"github.com/bejix/upstream-ops/backend/storage"
	xproxy "golang.org/x/net/proxy"
)

const healthProbeResponseLimit = 1 << 20

// healthProbeGuardInstance 进程级出站守卫。
// 测试需要放行 httptest 服务器（127.0.0.1）时，通过 AllowPrivateEgress() 开启。
var (
	healthProbeGuardInstance = egress.NewGuard()
)

// healthProbeGuard 返回探测出站使用的守卫实例。
func healthProbeGuard() *egress.Guard { return healthProbeGuardInstance }

// AllowPrivateEgressForTest 测试辅助：放行内网出站（httptest 绑定 127.0.0.1）。
func AllowPrivateEgressForTest() func() {
	healthProbeGuardInstance.AllowPrivate = true
	return func() { healthProbeGuardInstance.AllowPrivate = false }
}

func (s *Service) ProbeAPIKey(ctx context.Context, channelID uint, keyID int64, request connector.HealthProbeRequest) (*connector.HealthProbeResult, error) {
	useLock := s.apiKeyUseLock(apiKeyCacheID{ChannelID: channelID, KeyID: keyID})
	useLock.RLock()
	defer useLock.RUnlock()
	lifecycle := s.Channels.ProbeKeyLifecycle().WithContext(ctx)
	var usable bool
	var lifecycleErr error
	var demandKey *storage.HealthProbeKey
	if request.SingleAttempt {
		demandKey, lifecycleErr = lifecycle.DemandProbeCredential(channelID, keyID, request, time.Now())
		usable = demandKey != nil
	} else {
		usable, lifecycleErr = lifecycle.ProbeKeyUsable(channelID, keyID)
	}
	if lifecycleErr != nil || !usable {
		return nil, fmt.Errorf("%w: 探测密钥尚未分配或需要人工核对", connector.ErrHealthProbeUnavailable)
	}
	channel, err := s.Channels.FindByID(channelID)
	if err != nil {
		return nil, fmt.Errorf("%w: 上游账号不可用", connector.ErrHealthProbeUnavailable)
	}
	if request.SingleAttempt {
		if !s.demandCredentialMatches(channel, demandKey) {
			return nil, fmt.Errorf("%w: 专用密钥状态、分组或额度缺少有效证明", connector.ErrHealthProbeUnavailable)
		}
	} else if metadata := s.NativeAPIKeyMetadata(channel, keyID); metadata != nil {
		if (metadata.ExpiredTime > 0 && metadata.ExpiredTime <= time.Now().Unix()) || (metadata.ExpiresAt != nil && !metadata.ExpiresAt.After(time.Now())) {
			return nil, fmt.Errorf("%w: 探测密钥已过期", connector.ErrHealthProbeUnavailable)
		}
		switch metadata.Status {
		case "disabled", "expired", "quota_exhausted":
			return nil, fmt.Errorf("%w: 探测密钥已停用、过期或额度耗尽", connector.ErrHealthProbeUnavailable)
		}
	}
	resolved, err := s.Resolve(ctx, channel)
	if err != nil {
		return nil, fmt.Errorf("%w: 上游账号配置不可用", connector.ErrHealthProbeUnavailable)
	}
	key, version, err := s.cachedAPIKey(ctx, channel, resolved, keyID)
	if err != nil {
		return nil, err
	}
	if request.SingleAttempt {
		// Revealing an uncached key may have waited on a supplier session.
		current, err := lifecycle.DemandProbeCredential(channelID, keyID, request, time.Now())
		if err != nil || current == nil || current.ID != demandKey.ID {
			return nil, connector.ErrHealthProbeUnavailable
		}
		fresh, err := s.Channels.FindByID(channelID)
		if err != nil || storage.NativeAccountVersion(fresh) != storage.NativeAccountVersion(channel) || !s.demandCredentialMatches(fresh, current) {
			return nil, connector.ErrHealthProbeUnavailable
		}
	}
	result, err := runHealthProbe(ctx, resolved.SiteURL, resolved.ProxyURL, key, request, s.upstreamConfig())
	if err != nil {
		return nil, fmt.Errorf("%w: 探测请求配置无效", connector.ErrHealthProbeUnavailable)
	}
	if result == nil || (result.StatusCode != http.StatusUnauthorized && result.StatusCode != http.StatusForbidden) {
		return result, err
	}
	result.FailureOrigin = "probe_key_invalid"
	if request.SingleAttempt {
		s.cooldownAPIKey(apiKeyCacheID{ChannelID: channelID, KeyID: keyID}, version)
		return result, nil
	}

	refreshedKey, refreshErr := s.refreshAPIKeyAfterAuthFailure(ctx, channel, resolved, keyID, version)
	if refreshErr != nil {
		return result, fmt.Errorf("%w: 探测密钥认证失败且暂时无法重新读取", connector.ErrHealthProbeUnavailable)
	}
	cacheID := apiKeyCacheID{ChannelID: channelID, KeyID: keyID}
	if refreshedKey == key {
		if entry, ok := s.loadAPIKeyCache(cacheID); ok {
			s.cooldownAPIKey(cacheID, entry.Version)
		}
		return result, nil
	}
	result, err = runHealthProbe(ctx, resolved.SiteURL, resolved.ProxyURL, refreshedKey, request, s.upstreamConfig())
	if err != nil {
		return nil, fmt.Errorf("%w: 探测请求配置无效", connector.ErrHealthProbeUnavailable)
	}
	if result != nil && (result.StatusCode == http.StatusUnauthorized || result.StatusCode == http.StatusForbidden) {
		result.FailureOrigin = "probe_key_invalid"
		if entry, ok := s.loadAPIKeyCache(cacheID); ok {
			s.cooldownAPIKey(cacheID, entry.Version)
		}
	}
	return result, nil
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
	defer func() {
		result.ErrorMessage = connector.SanitizeHealthProbeError(result.ErrorMessage, apiKey)
	}()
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

	if request.SingleAttempt {
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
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
			result.ErrorMessage = healthProbeErrorMessage(data, resp.Status, apiKey)
		}
		return result, nil
	}

	stream := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
	if request.SingleAttempt {
		err = consumeDemandProbe(resp.Body, stream, request.APIFormat, startedAt, result, apiKey)
	} else if stream {
		err = consumeHealthProbeStream(resp.Body, request.APIFormat, startedAt, result, apiKey)
	} else {
		var data []byte
		data, err = io.ReadAll(io.LimitReader(resp.Body, healthProbeResponseLimit))
		if err == nil {
			consumeHealthProbeEvent(data, request.APIFormat, startedAt, result, apiKey)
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
	var payload map[string]any
	tokens, effort, err := request.ResolveProbeOptions()
	if err != nil {
		return "", nil, nil, err
	}
	switch request.APIFormat {
	case connector.HealthProbeAPIFormatOpenAIChat:
		path = "/v1/chat/completions"
		headers["Authorization"] = "Bearer " + strings.TrimSpace(apiKey)
		payload = map[string]any{
			"model": request.Model,
			"messages": []map[string]string{{
				"role": "user", "content": "Reply with exactly: OK",
			}},
			"max_tokens": tokens,
			"stream":     true,
			"stream_options": map[string]bool{
				"include_usage": true,
			},
		}
		if effort != "" {
			payload["reasoning_effort"] = effort
		}
		switch strings.ToLower(request.Model) {
		case "gpt-6.1-sol", "gpt-6.1-terra":
			delete(payload, "max_tokens")
			payload["max_completion_tokens"] = tokens
		}
	case connector.HealthProbeAPIFormatOpenAIResponses:
		path = "/v1/responses"
		headers["Authorization"] = "Bearer " + strings.TrimSpace(apiKey)
		payload = map[string]any{
			"model":             request.Model,
			"input":             "Reply with exactly: OK",
			"max_output_tokens": tokens,
			"stream":            true,
		}
		if effort != "" {
			payload["reasoning"] = map[string]string{"effort": effort}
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
			"max_tokens": tokens,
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

// healthProbeHTTPClient 构造受 egress 守卫保护的探测客户端。
//
// 双层防护：
//   - Transport（RoundTripper 层）校验目标主机，覆盖重定向绕过与代理场景；
//   - DialContext 层 resolve-then-pin，防 DNS rebinding。
//
// SOCKS5 代理会替换 DialContext 为代理拨号器：此时用守卫包裹该拨号器，
// 目标校验仍由 Transport 层承担（socks5 场景下目标在代理侧解析，
// DialContext 只能看到代理地址，由 WrapTransport 豁免代理主机）。
func healthProbeHTTPClient(proxyURL string, upstream config.UpstreamConfig) (*http.Client, error) {
	upstream = upstream.WithDefaults()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	proxyHost := ""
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
			var socksDial xproxy.Dialer = dialer
			if contextDialer, ok := dialer.(xproxy.ContextDialer); ok {
				socksDial = &contextDialerShim{dialContext: contextDialer.DialContext, dial: dialer.Dial}
			} else {
				socksDial = &contextDialerShim{dial: dialer.Dial}
			}
			// 守卫包裹 socks 拨号器：豁免代理主机，其余目标照常校验
			transport.DialContext = wrapSocksDialer(healthProbeGuard(), socksDial)
			proxyHost = ""
		} else {
			transport.Proxy = http.ProxyURL(parsed)
			proxyHost = parsed.Hostname()
		}
	}
	guarded := healthProbeGuard().WrapTransport(transport, proxyHost)
	return &http.Client{
		Timeout:   time.Duration(upstream.TimeoutSeconds) * time.Second,
		Transport: guarded,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("健康探测重定向次数过多")
			}
			if len(via) > 0 && (!strings.EqualFold(req.URL.Scheme, via[0].URL.Scheme) || !strings.EqualFold(req.URL.Host, via[0].URL.Host)) {
				// x-api-key is not protected by net/http's Authorization redirect
				// rules. Never forward probe credentials to another origin.
				return http.ErrUseLastResponse
			}
			return nil
		},
	}, nil
}

// contextDialerShim 统一 x/net/proxy 拨号器的 Dial/DialContext 形态。
type contextDialerShim struct {
	dialContext func(ctx context.Context, network, address string) (net.Conn, error)
	dial        func(network, address string) (net.Conn, error)
}

func (c *contextDialerShim) Dial(network, address string) (net.Conn, error) {
	if c.dial != nil {
		return c.dial(network, address)
	}
	return c.dialContext(context.Background(), network, address)
}

func (c *contextDialerShim) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if c.dialContext != nil {
		return c.dialContext(ctx, network, address)
	}
	return c.dial(network, address)
}

// wrapSocksDialer 返回经守卫包裹的 DialContext：socks 代理场景下
// 目标由代理侧解析，本地仅放行豁免主机（代理自身）。
func wrapSocksDialer(g *egress.Guard, dialer xproxy.Dialer) func(ctx context.Context, network, address string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		if g.Allowed(host) {
			if cd, ok := dialer.(xproxy.ContextDialer); ok {
				return cd.DialContext(ctx, network, address)
			}
			return dialer.Dial(network, address)
		}
		return nil, fmt.Errorf("egress blocked at socks dial: %s", host)
	}
}

func consumeHealthProbeStream(reader io.Reader, format string, startedAt time.Time, result *connector.HealthProbeResult, secrets ...string) error {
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
		consumeHealthProbeEvent([]byte(data), format, startedAt, result, secrets...)
	}
	return scanner.Err()
}

func consumeHealthProbeEvent(data []byte, format string, startedAt time.Time, result *connector.HealthProbeResult, secrets ...string) {
	var event map[string]any
	if json.Unmarshal(data, &event) != nil {
		return
	}
	consumeHealthProbeObject(event, format, startedAt, result, secrets...)
}

func consumeHealthProbeObject(event map[string]any, format string, startedAt time.Time, result *connector.HealthProbeResult, secrets ...string) {
	if message := nestedString(event, "error", "message"); message != "" {
		result.ErrorMessage = connector.SanitizeHealthProbeError(message, secrets...)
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

// healthProbeErrorMessage 只提取上游返回的结构化错误信息。
//
// 安全约束：绝不把原始响应体（strings.TrimSpace(string(data))）回显出去。
// 探测目标来自渠道 site_url，属于可控出站地址；非 2xx 的响应体可能来自
// 内网服务的原文。该消息会落库到 HealthObservation.ErrorMessage，并经
// /v1/health/channels/:id/observations（只需默认 scope health:read）回显，
// 回显原始 body 即构成 SSRF 数据外带闭环。无结构化字段时只返回状态码摘要。
func healthProbeErrorMessage(data []byte, fallback string, secrets ...string) string {
	var payload map[string]any
	if json.Unmarshal(data, &payload) == nil {
		if message := nestedString(payload, "error", "message"); message != "" {
			return connector.SanitizeHealthProbeError(message, secrets...)
		}
		if message := stringValue(payload["message"]); message != "" {
			return connector.SanitizeHealthProbeError(message, secrets...)
		}
	}
	return fallback
}

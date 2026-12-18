package nativenotify

import (
	"regexp"
	"strconv"
	"strings"
)

// Error classes sent instead of error text. The text of an Ops error can carry
// upstream responses, addresses or account data, so it never leaves Ops.
const (
	ErrorTimeout = "timeout"
	ErrorAuth    = "auth"
	ErrorHTTP4xx = "http_4xx"
	ErrorHTTP5xx = "http_5xx"
	ErrorNetwork = "network"
	ErrorUnknown = "unknown"
)

// connector.HTTPStatusError formats upstream statuses as "status 502: ...".
var errorStatus = regexp.MustCompile(`status (\d{3})`)

var (
	timeoutMarkers = []string{"context deadline exceeded", "timeout", "timed out", "超时"}
	networkMarkers = []string{"connection refused", "connection reset", "no such host", "network is unreachable", "dial tcp", "tls:", "x509:", "broken pipe", "unexpected eof"}
	authMarkers    = []string{"unauthorized", "forbidden", "invalid credentials", "captcha", "验证码", "密码"}
)

// ClassifyError maps an Ops error text to a coarse class; the first matching
// rule wins.
func ClassifyError(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ErrorUnknown
	}
	lower := strings.ToLower(text)
	if match := errorStatus.FindStringSubmatch(lower); match != nil {
		code, _ := strconv.Atoi(match[1])
		switch {
		case code == 401 || code == 403:
			return ErrorAuth
		case code >= 400 && code < 500:
			return ErrorHTTP4xx
		case code >= 500 && code < 600:
			return ErrorHTTP5xx
		}
	}
	if containsAny(lower, timeoutMarkers) {
		return ErrorTimeout
	}
	if containsAny(lower, networkMarkers) || strings.HasSuffix(text, "EOF") {
		return ErrorNetwork
	}
	if containsAny(lower, authMarkers) {
		return ErrorAuth
	}
	return ErrorUnknown
}

func containsAny(text string, markers []string) bool {
	for _, marker := range markers {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

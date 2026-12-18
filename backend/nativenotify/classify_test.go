package nativenotify

import "testing"

func TestClassifyError(t *testing.T) {
	cases := []struct {
		text string
		want string
	}{
		{"", ErrorUnknown},
		{"   ", ErrorUnknown},
		{"status 401", ErrorAuth},
		{"status 403: forbidden by upstream", ErrorAuth},
		{"status 429: too many requests", ErrorHTTP4xx},
		{"status 404: not found", ErrorHTTP4xx},
		{"status 502: Bad Gateway", ErrorHTTP5xx},
		{"Status 503: upstream timeout", ErrorHTTP5xx},
		{"status 200 but read timed out", ErrorTimeout},
		{`Get "https://up.example/api": context deadline exceeded`, ErrorTimeout},
		{"i/o timeout", ErrorTimeout},
		{"请求超时", ErrorTimeout},
		{"dial tcp 10.0.0.1:443: connect: connection refused", ErrorNetwork},
		{"read tcp: connection reset by peer", ErrorNetwork},
		{"lookup up.example: no such host", ErrorNetwork},
		{"tls: handshake failure", ErrorNetwork},
		{"x509: certificate signed by unknown authority", ErrorNetwork},
		{"write: broken pipe", ErrorNetwork},
		{"unexpected EOF", ErrorNetwork},
		{`Post "https://up.example": EOF`, ErrorNetwork},
		{"Unauthorized", ErrorAuth},
		{"invalid credentials", ErrorAuth},
		{"captcha required", ErrorAuth},
		{"验证码错误", ErrorAuth},
		{"用户名或密码错误", ErrorAuth},
		{"余额解析失败", ErrorUnknown},
	}
	for _, item := range cases {
		if got := ClassifyError(item.text); got != item.want {
			t.Errorf("ClassifyError(%q) = %q, want %q", item.text, got, item.want)
		}
	}
}

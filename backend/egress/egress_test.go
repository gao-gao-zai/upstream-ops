package egress

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestClusterLeaseRevocationStopsOutboundRequests(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	guard := &Guard{AllowPrivate: true}
	client, err := guard.HTTPClient(time.Second, "")
	require.NoError(t, err)
	defer client.CloseIdleConnections()
	var leaseErr error
	SetClusterLeaseCheck(func(context.Context) error { return leaseErr })
	defer SetClusterLeaseCheck(nil)
	response, err := client.Get(server.URL)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, 1, calls)
	leaseErr = errors.New("synthetic revoked lease")
	_, err = client.Get(server.URL)
	require.ErrorIs(t, err, leaseErr, "lease checks also apply to reused connections")
	require.Equal(t, 1, calls)
}

func TestCheckTargetBlocksInternalAddresses(t *testing.T) {
	g := NewGuard()
	blocked := []string{
		"169.254.169.254", // 云元数据
		"127.0.0.1",
		"10.0.0.5",
		"192.168.1.1",
		"172.16.0.1",
		"172.31.255.255",
		"::1",
		"0.0.0.0",
		"100.64.0.1",           // CGNAT
		"::ffff:127.0.0.1",     // IPv4-mapped 绕过
		"::ffff:169.254.13.37", // IPv4-mapped 元数据
		"fc00::1",              // IPv6 ULA
		"fe80::1",              // IPv6 link-local
		"ff02::1",              // 组播
	}
	for _, h := range blocked {
		if err := g.CheckTarget(context.Background(), h); err == nil {
			t.Errorf("CheckTarget(%q) = nil, 期望被拦截", h)
		}
	}
}

func TestCheckTargetAllowsPublicAndExempted(t *testing.T) {
	g := NewGuard()
	if err := g.CheckTarget(context.Background(), "example.com"); err != nil {
		t.Errorf("公网域名应放行: %v", err)
	}
	if err := g.CheckTarget(context.Background(), "8.8.8.8"); err != nil {
		t.Errorf("公网 IP 应放行: %v", err)
	}
	// FlareSolverr 预置豁免
	if err := g.CheckTarget(context.Background(), "flaresolverr"); err != nil {
		t.Errorf("flaresolverr 应豁免: %v", err)
	}
}

func TestCheckTargetRejectsEmpty(t *testing.T) {
	g := NewGuard()
	if err := g.CheckTarget(context.Background(), ""); err == nil {
		t.Error("空主机应被拒绝")
	}
}

func TestCheckURLValidation(t *testing.T) {
	g := NewGuard()
	bad := []string{
		"file:///etc/passwd",
		"gopher://127.0.0.1:6379/_INFO",
		"http://user:pass@public.example.com/",
		"http://example.com/?q=1",
		"http://example.com/#frag",
		"http://127.0.0.1:8418/api/settings/config",
		"https://10.0.0.1/",
		"",
	}
	for _, u := range bad {
		if err := g.CheckURL(context.Background(), u); err == nil {
			t.Errorf("CheckURL(%q) = nil, 期望被拒绝", u)
		}
	}
	if err := g.CheckURL(context.Background(), "https://example.com/v1"); err != nil {
		t.Errorf("合法 https URL 应放行: %v", err)
	}
}

func TestAllowPrivateSwitchForTests(t *testing.T) {
	g := NewGuard()
	g.AllowPrivate = true
	for _, h := range []string{"127.0.0.1", "10.0.0.1", "169.254.169.254", "::1"} {
		if err := g.CheckTarget(context.Background(), h); err != nil {
			t.Errorf("AllowPrivate=true 时 %s 不应拦截: %v", h, err)
		}
	}
}

// 关键回归：重定向到内网必须被 RoundTripper 层拦下。
func TestRedirectToInternalBlocked(t *testing.T) {
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer redirector.Close()

	// 只放行重定向服务器自身（模拟一个合法可达的公网主机）
	u := redirector.URL
	host := hostOf(t, u)
	g := NewGuard()
	g.AllowHosts[host] = true

	client, err := g.HTTPClient(5*time.Second, "")
	if err != nil {
		t.Fatalf("HTTPClient: %v", err)
	}
	if _, err := client.Get(u + "/jump"); err == nil {
		t.Error("重定向到 169.254.169.254 应被拦截")
	}
}

// 关键回归：配置代理时目标校验仍生效；代理主机被自动豁免。
func TestProxyScenario(t *testing.T) {
	g := NewGuard()
	client, err := g.HTTPClient(5*time.Second, "http://127.0.0.1:1080")
	if err != nil {
		t.Fatalf("HTTPClient: %v", err)
	}
	// 目标为内网 —— 即使走代理，RoundTripper 层也应拦下
	if _, err := client.Get("http://169.254.169.254/"); err == nil {
		t.Error("配置代理后，内网目标仍应被拦截")
	}
	// 代理主机被自动加入豁免（否则合法的本地代理会被误伤）
	if !g.AllowHosts["127.0.0.1"] {
		t.Error("代理主机 127.0.0.1 应被自动豁免")
	}
}

// 关键回归：DNS 解析到内网的域名被拒绝（写时校验路径）。
func TestDNSResolvingToInternalBlocked(t *testing.T) {
	g := NewGuard()
	// localhost 在多数环境解析到 127.0.0.1 / ::1
	if err := g.CheckTarget(context.Background(), "localhost"); err == nil {
		t.Error("解析到环回的域名应被拒绝")
	}
}

func hostOf(t *testing.T, raw string) string {
	t.Helper()
	u := strings.TrimPrefix(strings.TrimPrefix(raw, "http://"), "https://")
	u = strings.Split(u, "/")[0]
	if h, _, err := splitHostPort(u); err == nil {
		return strings.ToLower(h)
	}
	return strings.ToLower(u)
}

func splitHostPort(hostport string) (string, string, error) {
	if i := strings.LastIndex(hostport, ":"); i >= 0 {
		return hostport[:i], hostport[i+1:], nil
	}
	return hostport, "", nil
}

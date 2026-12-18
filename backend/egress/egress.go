// Package egress 提供统一出站防护（SSRF guard），双层校验：
//
//  1. RoundTripper 层校验 req.URL.Host —— 能看到真实目标；覆盖代理场景
//     （配置代理后 DialContext 只能看到代理地址）；且对重定向后的每一跳
//     都会重新校验，天然覆盖重定向绕过。
//  2. DialContext 层 resolve-then-pin —— 在实际建立连接前解析并校验全部
//     IP，再把连接 pin 到已校验的 IP，消除 DNS rebinding 的 TOCTOU 窗口。
//
// 两层缺一不可：只有 DialContext 时代理场景失效且重定向可绕过；只有
// RoundTripper 时挡不住解析与连接之间的 DNS rebinding。
//
// 豁免机制（AllowHosts）：合法的内网目标是真实存在的——FlareSolverr 默认
// 端点是 Docker 内网主机名 flaresolverr:8191，全局代理常配置在
// 127.0.0.1（README 文档化用法）。被配置的代理主机在构建客户端时动态
// 加入豁免，而不是静态放行整个环回段。
package egress

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-resty/resty/v2"
)

// cg NATPrefix 运营商级 NAT（100.64.0.0/10）。IsPrivate 不覆盖该段，
// 但它绝不该是出站目标。
var cgNATPrefix = netip.MustParsePrefix("100.64.0.0/10")

var clusterLeaseCheck atomic.Pointer[func(context.Context) error]

// SetClusterLeaseCheck is installed before services start in a managed cluster.
// Standalone deployments retain their original transport behavior.
func SetClusterLeaseCheck(check func(context.Context) error) {
	if check == nil {
		clusterLeaseCheck.Store(nil)
		return
	}
	clusterLeaseCheck.Store(&check)
}

func CheckClusterLease(ctx context.Context) error {
	if check := clusterLeaseCheck.Load(); check != nil {
		return (*check)(ctx)
	}
	return nil
}

// blockedIP 判定是否为禁止出站的目标地址。
// 覆盖云元数据（169.254.169.254 属 link-local）、环回、RFC1918/ULA、
// CGNAT、组播、未指定地址，以及 IPv4-mapped IPv6 形式的等价段。
func blockedIP(ip netip.Addr) bool {
	if !ip.IsValid() {
		return true
	}
	ip = ip.Unmap() // 归一化 ::ffff:127.0.0.1 等映射形式，防绕过
	if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsInterfaceLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() ||
		ip.IsPrivate() {
		return true
	}
	return cgNATPrefix.Contains(ip)
}

// Guard 出站守卫。并发安全：构造后 AllowHosts 不应再被并发修改。
type Guard struct {
	// AllowHosts 显式豁免的主机名（小写、不含端口）。
	// FlareSolverr 端点与被配置的代理主机属于合法豁免。
	AllowHosts map[string]bool

	// AllowPrivate 为 true 时跳过全部拦截。仅供测试使用
	// （httptest.NewServer 绑定 127.0.0.1）。
	AllowPrivate bool
}

// NewGuard 创建守卫，预置已知合法内网目标。
func NewGuard() *Guard {
	return &Guard{
		AllowHosts: map[string]bool{
			// FlareSolverr 默认端点 http://flaresolverr:8191（captcha/flaresolverr.go）
			"flaresolverr": true,
		},
	}
}

func (g *Guard) allowed(host string) bool {
	if g == nil {
		return false
	}
	if g.AllowPrivate {
		return true
	}
	if g.AllowHosts == nil {
		return false
	}
	return g.AllowHosts[strings.ToLower(strings.TrimSpace(host))]
}

// Allowed 导出豁免判断，供包裹第三方拨号器时复用。
func (g *Guard) Allowed(host string) bool { return g.allowed(host) }

// CheckTarget 校验最终目标主机名（字面量 IP 或域名）。
// 域名会现场解析并校验全部返回的 IP——这是出站时刻的正确校验。
func (g *Guard) CheckTarget(ctx context.Context, host string) error {
	host = strings.TrimSpace(host)
	if host == "" {
		return errors.New("egress blocked: empty host")
	}
	if g.allowed(host) {
		return nil
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if blockedIP(addr) {
			return fmt.Errorf("egress blocked: %s is an internal address", host)
		}
		return nil
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return fmt.Errorf("egress dns lookup %s: %w", host, err)
	}
	if len(ips) == 0 {
		return fmt.Errorf("egress blocked: %s resolves to no address", host)
	}
	for _, ip := range ips {
		if blockedIP(ip) {
			return fmt.Errorf("egress blocked: %s resolves to internal %s", host, ip)
		}
	}
	return nil
}

// CheckTargetShallow 写入时校验用的浅校验：只拦字面量内网 IP，
// 不做 DNS 解析。
//
// 原因：写入校验不应依赖 DNS 可达性——保存配置时域名暂时不可解析
// 不代表非法（内网 DNS、节点未上线、离线编辑等），强查 DNS 会把合法
// 输入误拒。域名的最终校验由连接时的 Transport/DialContext 层承担
// （那也是防 DNS rebinding 的正确位置）。
func (g *Guard) CheckTargetShallow(host string) error {
	host = strings.TrimSpace(host)
	if host == "" {
		return errors.New("egress blocked: empty host")
	}
	if g.allowed(host) {
		return nil
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if blockedIP(addr) {
			return fmt.Errorf("egress blocked: %s is an internal address", host)
		}
	}
	return nil
}

// checkURLForm 校验 URL 形态：http/https、非空主机、无 userinfo、
// 无 query/fragment（query/fragment 常被用于向内网端点注入参数）。
func (g *Guard) checkURLForm(raw string) (*url.URL, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, errors.New("egress blocked: empty url")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("egress blocked: invalid url: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("egress blocked: scheme %q is not allowed", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("egress blocked: missing host")
	}
	if u.User != nil {
		return nil, errors.New("egress blocked: credentials in url are not allowed")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("egress blocked: query or fragment is not allowed")
	}
	return u, nil
}

// CheckURL 出站时刻的完整校验（形态 + DNS 解析全部 IP）。
func (g *Guard) CheckURL(ctx context.Context, raw string) error {
	u, err := g.checkURLForm(raw)
	if err != nil {
		return err
	}
	return g.CheckTarget(ctx, u.Hostname())
}

// CheckURLShallow 写入时校验（形态 + 字面量 IP 段，不做 DNS）。
func (g *Guard) CheckURLShallow(raw string) error {
	u, err := g.checkURLForm(raw)
	if err != nil {
		return err
	}
	return g.CheckTargetShallow(u.Hostname())
}

// Transport 在 RoundTripper 层校验目标主机。
type Transport struct {
	Base http.RoundTripper
	G    *Guard
}

func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := CheckClusterLease(req.Context()); err != nil {
		return nil, err
	}
	if t.G != nil {
		if err := t.G.CheckTarget(req.Context(), req.URL.Hostname()); err != nil {
			return nil, err
		}
	}
	return t.Base.RoundTrip(req)
}

// DialContext 返回 resolve-then-pin 的拨号函数。
// 地址中的主机若在豁免名单（例如被配置的代理主机）则直接放行，
// 否则解析全部 IP、逐个校验，并把连接 pin 到第一个已校验的 IP。
func (g *Guard) DialContext(base *net.Dialer) func(ctx context.Context, network, address string) (net.Conn, error) {
	if base == nil {
		base = &net.Dialer{Timeout: 10 * time.Second}
	}
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		if g.allowed(host) {
			return base.DialContext(ctx, network, address)
		}
		if addr, perr := netip.ParseAddr(host); perr == nil {
			if blockedIP(addr) {
				return nil, fmt.Errorf("egress blocked at dial: %s", host)
			}
			return base.DialContext(ctx, network, address)
		}
		ips, lerr := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if lerr != nil {
			return nil, lerr
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("egress blocked at dial: %s resolves to no address", host)
		}
		for _, ip := range ips {
			if blockedIP(ip) {
				return nil, fmt.Errorf("egress blocked at dial: %s -> %s", host, ip)
			}
		}
		// pin 到已校验 IP，避免连接阶段二次解析被 rebinding
		return base.DialContext(ctx, network, net.JoinHostPort(ips[0].String(), port))
	}
}

// HTTPClient 构造受守卫保护的 *http.Client。
// proxyURL 非空时其主机自动加入豁免（否则 DialContext 会因看到代理地址而拒绝）。
func (g *Guard) HTTPClient(timeout time.Duration, proxyURL string) (*http.Client, error) {
	tr, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("egress: default transport is not *http.Transport")
	}
	transport := tr.Clone()
	transport.DialContext = g.DialContext(nil)
	if raw := strings.TrimSpace(proxyURL); raw != "" {
		u, err := url.Parse(raw)
		if err != nil {
			return nil, fmt.Errorf("egress: parse proxy url: %w", err)
		}
		if u.Host == "" {
			return nil, errors.New("egress: proxy url missing host")
		}
		if host := strings.ToLower(u.Hostname()); host != "" && g.AllowHosts != nil {
			g.AllowHosts[host] = true
		}
		transport.Proxy = http.ProxyURL(u)
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: &Transport{Base: transport, G: g},
	}, nil
}

// WrapTransport 给已构造好的 *http.Transport 加装双层守卫。
// 保留原 Transport 类型（resty 的 SetProxy 依赖 *http.Transport 断言成功），
// 返回的 RoundTripper 做目标校验。proxyHost 非空时自动豁免该代理主机。
func (g *Guard) WrapTransport(transport *http.Transport, proxyHost string) *Transport {
	if transport == nil {
		base, _ := http.DefaultTransport.(*http.Transport)
		transport = base.Clone()
	}
	transport.DialContext = g.DialContext(nil)
	if host := strings.ToLower(strings.TrimSpace(proxyHost)); host != "" && g.AllowHosts != nil {
		g.AllowHosts[host] = true
	}
	return &Transport{Base: transport, G: g}
}

// restyTimeout 通知/验证码渠道出站的统一超时基线。
// 此前 webhook 等 provider 用裸 resty.New()（无超时），慢端点会无限挂起。
const restyTimeout = 30 * time.Second

// ApplyToResty 给 resty.Client 加装守卫与默认超时。
//
// resty 的 SetProxy 内部对 Transport 做 *http.Transport 类型断言，因此
// 守卫必须注入到 *http.Transport 的 DialContext，并把包装层放在
// RoundTripper 上——这样 SetProxy 依然可用（作用于同一个底层 transport），
// 而目标校验由包装层承担。
//
// 若之后调用 SetProxy，请先通过 ExemptProxyHost 把代理主机加入豁免，
// 否则 DialContext 层会因看到代理地址（而非目标）而拒绝连接。
func (g *Guard) ApplyToResty(c *resty.Client) *resty.Client {
	if c == nil {
		c = resty.New()
	}
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return c
	}
	transport := base.Clone()
	guarded := g.WrapTransport(transport, "")
	c.SetTransport(guarded)
	c.SetTimeout(restyTimeout)
	return c
}

// ExemptProxyHost 把代理主机加入豁免（SetProxy 之前调用）。
func (g *Guard) ExemptProxyHost(proxyURL string) {
	raw := strings.TrimSpace(proxyURL)
	if raw == "" || g.AllowHosts == nil {
		return
	}
	if u, err := url.Parse(raw); err == nil {
		if host := strings.ToLower(u.Hostname()); host != "" {
			g.AllowHosts[host] = true
		}
	}
}

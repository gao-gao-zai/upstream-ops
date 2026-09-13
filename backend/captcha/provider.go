// Package captcha 提供 Cloudflare Turnstile 打码统一接口与远程打码平台、FlareSolverr 浏览器实现。
//
// 后续若要拆为子包，仅需把每种实现迁出，通过 init() 调用 Register 即可。
package captcha

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/bejix/upstream-ops/backend/storage"
)

// Provider 打码平台抽象。所有实现都返回可作为 Turnstile token 的字符串。
//
// 字段含义与 CLAUDE.md 中给出的接口一致：
//
//	SolveTurnstile(siteKey, pageURL) (token, error)
type Provider interface {
	SolveTurnstile(ctx context.Context, siteKey, pageURL string) (string, error)
}

// SolveRequest describes the page and captcha context used to solve a challenge.
// BrowserProxyURL is the proxy that the target login request should share with
// the solver browser. Providers that call a remote paid solver may ignore it.
type SolveRequest struct {
	Type            string
	SiteKey         string // Turnstile site key or GeeTest v3 gt value.
	CaptchaID       string // GeeTest v4 captchaId.
	Challenge       string // GeeTest v3 challenge.
	APIServer       string // GeeTest v3 API server/subdomain, when required.
	PageURL         string
	BrowserProxyURL string
}

const (
	CaptchaTurnstile = "turnstile"
	CaptchaGeeTestV3 = "geetest_v3"
	CaptchaGeeTestV4 = "geetest_v4"
)

// Solution is an optional richer result for providers that create a browser
// context (for example FlareSolverr). Token is used by Turnstile. Params holds
// the fields that must be sent back to a GeeTest-protected login endpoint.
type Solution struct {
	Token     string
	UserAgent string
	Cookie    string
	Params    map[string]string
}

// ChallengeProvider is implemented by remote providers that support more than
// the legacy Turnstile-only method.
type ChallengeProvider interface {
	SolveCaptcha(ctx context.Context, req SolveRequest) (*Solution, error)
}

// ContextProvider can return the browser context associated with a token. The
// legacy Provider interface remains in place for existing solver integrations.
type ContextProvider interface {
	SolveTurnstileWithContext(ctx context.Context, req SolveRequest) (*Solution, error)
}

type ProxySetter interface {
	SetProxy(proxyURL string)
}

// Config 构造 Provider 所需的配置参数。APIKey 来自 storage.CaptchaConfig 解密后填入。
type Config struct {
	APIKey   string
	Endpoint string
	Extra    string // JSON
	ProxyURL string
}

// Factory 用 Config 构造一个 Provider。
type Factory func(Config) Provider

var (
	mu       sync.RWMutex
	registry = map[storage.CaptchaProviderType]Factory{}
)

// Register 在 init() 中注册具体的打码 provider。
func Register(t storage.CaptchaProviderType, f Factory) {
	mu.Lock()
	defer mu.Unlock()
	registry[t] = f
}

// Build 根据 CaptchaConfig + 已解密的 APIKey 构造 Provider。
func Build(cfg *storage.CaptchaConfig, apiKey string) (Provider, error) {
	return BuildWithProxy(cfg, apiKey, "")
}

func BuildWithProxy(cfg *storage.CaptchaConfig, apiKey string, proxyURL string) (Provider, error) {
	if cfg == nil {
		return nil, errors.New("captcha config is nil")
	}
	mu.RLock()
	defer mu.RUnlock()
	f, ok := registry[cfg.Type]
	if !ok {
		return nil, fmt.Errorf("unknown captcha provider: %s", cfg.Type)
	}
	p := f(Config{APIKey: apiKey, Endpoint: cfg.Endpoint, Extra: cfg.Extra, ProxyURL: proxyURL})
	if proxyURL != "" {
		// 先豁免代理主机再 SetProxy：配置代理后 DialContext 只能看到代理地址
		egressGuard.ExemptProxyHost(proxyURL)
		if setter, ok := p.(ProxySetter); ok {
			setter.SetProxy(proxyURL)
		}
	}
	return p, nil
}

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

// SolveRequest describes the page and browser context used to solve Turnstile.
// BrowserProxyURL is the proxy that the target login request should share with
// the solver browser. Providers that call a remote paid solver may ignore it.
type SolveRequest struct {
	SiteKey         string
	PageURL         string
	BrowserProxyURL string
}

// Solution is an optional richer result for providers that create a browser
// context (for example FlareSolverr). Cookie is formatted for an HTTP Cookie
// header and should be used together with UserAgent for the following request.
type Solution struct {
	Token     string
	UserAgent string
	Cookie    string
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
		if setter, ok := p.(ProxySetter); ok {
			setter.SetProxy(proxyURL)
		}
	}
	return p, nil
}

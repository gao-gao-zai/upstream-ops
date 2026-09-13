package captcha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/go-resty/resty/v2"
)

func init() {
	Register(storage.CaptchaFlareSolver, func(c Config) Provider { return newFlareSolverr(c) })
}

// flareSolverr is a browser-backed Turnstile provider. Unlike remote solver
// APIs, its endpoint is a local HTTP service and its browser context must be
// carried into the subsequent upstream login request.
type flareSolverr struct {
	http     *resty.Client
	base     string
	extra    flareSolverrExtra
	extraErr error
}

type flareSolverrExtra struct {
	MaxTimeoutMS         int  `json:"max_timeout_ms"`
	TabsTillVerify       int  `json:"tabs_till_verify"`
	TurnstileWaitSeconds int  `json:"turnstile_wait_seconds"`
	DisableMedia         bool `json:"disable_media"`
	WaitInSeconds        int  `json:"wait_in_seconds"`
}

type flareSolverrRequest struct {
	Cmd               string             `json:"cmd"`
	URL               string             `json:"url"`
	MaxTimeout        int                `json:"maxTimeout"`
	ReturnOnlyCookies bool               `json:"returnOnlyCookies"`
	TabsTillVerify    int                `json:"tabs_till_verify,omitempty"`
	TurnstileWait     int                `json:"turnstileWaitInSeconds,omitempty"`
	DisableMedia      bool               `json:"disableMedia,omitempty"`
	WaitInSeconds     int                `json:"waitInSeconds,omitempty"`
	Proxy             *flareSolverrProxy `json:"proxy,omitempty"`
}

type flareSolverrProxy struct {
	URL      string `json:"url"`
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`
}

type flareSolverrResponse struct {
	Status   string                `json:"status"`
	Message  string                `json:"message"`
	Solution *flareSolverrSolution `json:"solution"`
}

type flareSolverrSolution struct {
	TurnstileToken string               `json:"turnstile_token"`
	UserAgent      string               `json:"userAgent"`
	Cookies        []flareSolverrCookie `json:"cookies"`
}

type flareSolverrCookie struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

func newFlareSolverr(c Config) *flareSolverr {
	base := strings.TrimRight(strings.TrimSpace(c.Endpoint), "/")
	if base == "" {
		base = "http://flaresolverr:8191"
	}
	extra := flareSolverrExtra{
		MaxTimeoutMS:         120000,
		TabsTillVerify:       1,
		TurnstileWaitSeconds: 20,
	}
	var extraErr error
	if strings.TrimSpace(c.Extra) != "" {
		extraErr = json.Unmarshal([]byte(c.Extra), &extra)
	}
	if extra.MaxTimeoutMS <= 0 {
		extra.MaxTimeoutMS = 120000
	}
	if extra.TabsTillVerify <= 0 {
		extra.TabsTillVerify = 1
	}
	if extra.TurnstileWaitSeconds <= 0 {
		extra.TurnstileWaitSeconds = 20
	}
	if extra.TurnstileWaitSeconds > 60 {
		extra.TurnstileWaitSeconds = 60
	}
	if extra.MaxTimeoutMS > 300000 {
		extra.MaxTimeoutMS = 300000
	}
	return &flareSolverr{
		// 守卫接入（FlareSolverr 端点主机已在 NewGuard 预置豁免）；
		// ApplyToResty 默认 30s 超时，这里按业务需要覆盖为 MaxTimeoutMS+15s
		http: egressGuard.ApplyToResty(resty.New().SetTimeout(time.Duration(extra.MaxTimeoutMS+15000) * time.Millisecond)),
		base:     base,
		extra:    extra,
		extraErr: extraErr,
	}
}

// SetProxy intentionally does not configure the HTTP client. The provider
// endpoint is normally a Docker-internal FlareSolverr service; the browser
// egress proxy is passed per request via SolveRequest.BrowserProxyURL.
func (p *flareSolverr) SetProxy(string) {}

func (p *flareSolverr) SolveTurnstile(ctx context.Context, siteKey, pageURL string) (string, error) {
	solution, err := p.SolveTurnstileWithContext(ctx, SolveRequest{SiteKey: siteKey, PageURL: pageURL})
	if err != nil {
		return "", err
	}
	return solution.Token, nil
}

func (p *flareSolverr) SolveTurnstileWithContext(ctx context.Context, req SolveRequest) (*Solution, error) {
	if req.PageURL == "" {
		return nil, errors.New("flaresolverr: page URL is empty")
	}
	if p.extraErr != nil {
		return nil, fmt.Errorf("flaresolverr: extra must be valid JSON: %w", p.extraErr)
	}

	body := flareSolverrRequest{
		Cmd:               "request.get",
		URL:               req.PageURL,
		MaxTimeout:        p.extra.MaxTimeoutMS,
		ReturnOnlyCookies: true,
		TabsTillVerify:    p.extra.TabsTillVerify,
		TurnstileWait:     p.extra.TurnstileWaitSeconds,
		DisableMedia:      p.extra.DisableMedia,
		WaitInSeconds:     p.extra.WaitInSeconds,
	}
	if req.BrowserProxyURL != "" {
		proxy, err := parseFlareSolverrProxy(req.BrowserProxyURL)
		if err != nil {
			return nil, fmt.Errorf("flaresolverr proxy: %w", err)
		}
		body.Proxy = proxy
	}

	resp, err := p.http.R().
		SetContext(ctx).
		SetHeader("Content-Type", "application/json").
		SetBody(body).
		Post(flareSolverrEndpoint(p.base))
	if err != nil {
		return nil, fmt.Errorf("flaresolverr request http: %w", err)
	}
	var result flareSolverrResponse
	if err := json.Unmarshal(resp.Body(), &result); err != nil {
		return nil, fmt.Errorf("flaresolverr response decode: %w", err)
	}
	if resp.IsError() || result.Status != "ok" {
		message := strings.TrimSpace(result.Message)
		if message == "" {
			message = strings.TrimSpace(string(resp.Body()))
		}
		return nil, fmt.Errorf("flaresolverr request failed (%d): %s", resp.StatusCode(), message)
	}
	if result.Solution == nil || strings.TrimSpace(result.Solution.TurnstileToken) == "" {
		return nil, fmt.Errorf("flaresolverr: Turnstile token not found (%s)", result.Message)
	}

	return &Solution{
		Token:     result.Solution.TurnstileToken,
		UserAgent: result.Solution.UserAgent,
		Cookie:    formatFlareSolverrCookies(result.Solution.Cookies),
	}, nil
}

func flareSolverrEndpoint(base string) string {
	base = strings.TrimRight(base, "/")
	if strings.HasSuffix(base, "/v1") {
		return base
	}
	return base + "/v1"
}

func parseFlareSolverrProxy(raw string) (*flareSolverrProxy, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, errors.New("proxy URL must include scheme and host")
	}
	proxy := &flareSolverrProxy{URL: (&url.URL{Scheme: u.Scheme, Host: u.Host}).String()}
	if u.User != nil {
		proxy.Username = u.User.Username()
		proxy.Password, _ = u.User.Password()
	}
	return proxy, nil
}

func formatFlareSolverrCookies(cookies []flareSolverrCookie) string {
	parts := make([]string, 0, len(cookies))
	for _, cookie := range cookies {
		if strings.TrimSpace(cookie.Name) == "" {
			continue
		}
		parts = append(parts, cookie.Name+"="+cookie.Value)
	}
	return strings.Join(parts, "; ")
}

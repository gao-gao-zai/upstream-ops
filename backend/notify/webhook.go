package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/go-resty/resty/v2"
)

func init() {
	Register(storage.NotifyWebhook, func(raw string) (Notifier, error) { return newWebhook(raw) })
}

// webhookAllowedMethods 限制 webhook 只能用无副作用的幂等方法 + 标准 POST。
// 允许任意方法（如 DELETE/PUT）会把通知渠道变成任意内网端点的操作代理。
var webhookAllowedMethods = map[string]bool{
	"POST":  true,
	"GET":   true,
	"HEAD":  true,
	"PATCH": false, // 显式列出便于审阅；仅 POST/GET/HEAD 被允许
}

// validateWebhookConfig 在构造时校验 URL 形态：
// 仅 http/https、必须有主机、不允许 userinfo（凭据走私）。
// 内网地址由 egress 守卫在发送时拦截（构造时不解析 DNS，避免存储时
// 与发送时解析结果不一致的问题）。
func validateWebhookConfig(cfg *webhookConfig) error {
	if strings.TrimSpace(cfg.URL) == "" {
		return errors.New("webhook url is required")
	}
	u, err := url.Parse(strings.TrimSpace(cfg.URL))
	if err != nil {
		return fmt.Errorf("webhook url 无效: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("webhook url 仅支持 http/https，当前为 %q", u.Scheme)
	}
	if u.Host == "" {
		return errors.New("webhook url 缺少主机")
	}
	if u.User != nil {
		return errors.New("webhook url 不允许携带凭据")
	}
	return nil
}

type webhookConfig struct {
	URL     string            `json:"url"`
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

type webhook struct {
	cfg  webhookConfig
	http *resty.Client
}

func newWebhook(raw string) (*webhook, error) {
	var cfg webhookConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return nil, err
	}
	if err := validateWebhookConfig(&cfg); err != nil {
		return nil, err
	}
	if cfg.Method == "" {
		cfg.Method = "POST"
	}
	method := strings.ToUpper(strings.TrimSpace(cfg.Method))
	if !webhookAllowedMethods[method] {
		return nil, fmt.Errorf("webhook method %q 不被允许", method)
	}
	cfg.Method = method
	return &webhook{cfg: cfg, http: egressGuard.ApplyToResty(nil)}, nil
}

func (w *webhook) Type() storage.NotificationChannelType { return storage.NotifyWebhook }

func (w *webhook) SetProxy(proxyURL string) {
	if proxyURL != "" {
		w.http.SetProxy(proxyURL)
	}
}

func (w *webhook) Send(ctx context.Context, msg Message) error {
	req := w.http.R().
		SetContext(ctx).
		SetHeader("Content-Type", "application/json").
		SetBody(map[string]any{
			"event":   msg.Event,
			"subject": msg.Subject,
			"body":    msg.Body,
			"extra":   msg.Extra,
		})
	for k, v := range w.cfg.Headers {
		req.SetHeader(k, v)
	}
	resp, err := req.Execute(w.cfg.Method, w.cfg.URL)
	if err != nil {
		return err
	}
	if resp.IsError() {
		return errors.New("webhook returned " + resp.Status())
	}
	return nil
}

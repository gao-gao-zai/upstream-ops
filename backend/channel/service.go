// Package channel 提供渠道领域服务：把存储层的加密字段解开成 connector.Channel，
// 处理登录会话的复用与刷新、手动测试登录、手动刷新余额 / 倍率等。
package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bejix/upstream-ops/backend/captcha"
	"github.com/bejix/upstream-ops/backend/catfk"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/progress"
	"github.com/bejix/upstream-ops/backend/storage"
)

// SessionRefreshThreshold 距离过期还有多久就提前刷新登录。
const SessionRefreshThreshold = 5 * time.Minute

// tokenSessionTTL token 模式下给用户提供的 access_token 一个兜底有效期。
// 真正失效检测靠 connector.CheckAuth；若凭据里有 refresh_token，会优先尝试刷新并回写。
const tokenSessionTTL = 365 * 24 * time.Hour

// Service 渠道领域服务。
type Service struct {
	Channels     *storage.Channels
	AuthSessions *storage.AuthSessions
	Captchas     *storage.Captchas
	Rates        *storage.Rates
	MonitorLogs  *storage.MonitorLogs
	Cipher       *crypto.Cipher
	Events       eventbus.Publisher
	NativeKeys   *storage.NativeKeys
	catfkClient  *catfk.Client

	mu                sync.RWMutex
	proxyConfig       config.ProxyConfig
	upstream          config.UpstreamConfig
	sessionLocks      sync.Map
	apiKeyCache       sync.Map
	apiKeyLocks       sync.Map
	apiKeyUseLocks    sync.Map
	apiKeyEpochs      sync.Map
	apiKeySerial      atomic.Uint64
	nativeKeyMu       sync.Mutex
	nativeKeyMetadata sync.Map
}

func NewService(
	channels *storage.Channels,
	authSessions *storage.AuthSessions,
	captchas *storage.Captchas,
	rates *storage.Rates,
	monitorLogs *storage.MonitorLogs,
	cipher *crypto.Cipher,
) *Service {
	return &Service{
		Channels:     channels,
		AuthSessions: authSessions,
		Captchas:     captchas,
		Rates:        rates,
		MonitorLogs:  monitorLogs,
		Cipher:       cipher,
		catfkClient:  catfk.New(),
	}
}

func (s *Service) SetEventPublisher(p eventbus.Publisher) {
	if p == nil {
		s.Events = eventbus.NopPublisher{}
		return
	}
	s.Events = p
}

func (s *Service) publish(ctx context.Context, event eventbus.Event) {
	if s.Events == nil {
		return
	}
	_ = s.Events.Publish(ctx, event)
}

func (s *Service) UpdateProxyConfig(cfg config.ProxyConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.proxyConfig = cfg
}

func (s *Service) UpdateUpstreamConfig(cfg config.UpstreamConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.upstream = cfg.WithDefaults()
}

func (s *Service) proxyURL() (string, error) {
	s.mu.RLock()
	cfg := s.proxyConfig
	s.mu.RUnlock()
	return cfg.ActiveURL()
}

func (s *Service) upstreamConfig() config.UpstreamConfig {
	s.mu.RLock()
	cfg := s.upstream
	s.mu.RUnlock()
	return cfg.WithDefaults()
}

func applyProxy(conn connector.Connector, resolved *connector.Channel) {
	if resolved == nil || strings.TrimSpace(resolved.ProxyURL) == "" {
		return
	}
	if setter, ok := conn.(connector.ProxySetter); ok {
		setter.SetProxy(resolved.ProxyURL)
	}
}

func (s *Service) ApplyProxy(conn connector.Connector, resolved *connector.Channel) {
	applyProxy(conn, resolved)
}

func applyHTTPConfig(conn any, cfg config.UpstreamConfig) {
	if setter, ok := conn.(connector.HTTPConfigSetter); ok {
		cfg = cfg.WithDefaults()
		setter.SetHTTPConfig(connector.HTTPConfig{
			Timeout:   time.Duration(cfg.TimeoutSeconds) * time.Second,
			UserAgent: cfg.UserAgent,
		})
	}
}

func (s *Service) applyHTTPConfig(conn any) {
	applyHTTPConfig(conn, s.upstreamConfig())
}

func (s *Service) ApplyHTTPConfig(conn any) {
	s.applyHTTPConfig(conn)
}

// NewAPITokenCredential token 模式下 NewAPI 的凭据 JSON 结构。
//
// 两种鉴权方式二选一：
//   - Cookie：浏览器 DevTools 里拷出来的整条 Cookie 头（典型形如 session=xxxxx; ...）
//   - AccessToken：NewAPI「个人设置 / 生成的系统访问令牌」即 user.access_token（32 位字符串）
//     发给上游时走 Authorization 头而不是 Cookie 头，session 续期无关。
//
// UserID：上游账号 ID（NewAPI 个人设置页可见，作为 New-Api-User 请求头必填）
type NewAPITokenCredential struct {
	Cookie      string `json:"cookie,omitempty"`
	AccessToken string `json:"access_token,omitempty"`
	UserID      string `json:"user_id"`
}

// Sub2APITokenCredential token 模式下 Sub2API 的凭据。
type Sub2APITokenCredential struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token,omitempty"`
}

// CreateInput 新建渠道使用的明文输入。
//
// CredentialMode 决定字段语义：
//   - password: Password 必填；Username 为登录账号
//   - token:    TokenCredential 必填（已序列化为 JSON 字符串）；Username 仅作展示备注
type CreateInput struct {
	Name                   string
	Type                   storage.ChannelType
	SiteURL                string
	RelayURLs              []string
	Username               string
	SortOrder              int
	Password               string
	CredentialMode         storage.CredentialMode
	TokenCredential        string // JSON：password 模式时为空
	LoginExtraParams       string
	CaptchaType            string
	TurnstileEnabled       bool
	IgnoreAnnouncements    bool
	SubscriptionEnabled    bool
	CatfkURL               string
	CatfkContact           string
	ProxyEnabled           bool
	CaptchaConfigID        *uint
	BalanceThreshold       float64
	RechargeMultiplier     *float64
	RechargeMultiplierMode string
	MonitorEnabled         bool
}

// validateSiteURL 写入时校验渠道地址。
//
// 这是防 SSRF 的关键一环：site_url 会被用于登录、余额/费率同步、健康探测，
// 以及作为 PageURL 交给 FlareSolverr 的浏览器访问（该路径 Go 侧网络守卫
// 完全覆盖不到，写入校验是唯一防线）。要求 http/https、有主机、无凭据、
// 无 query/fragment，且不指向字面量内网/环回/元数据地址。
// 不做 DNS 解析（域名暂不可解析不代表非法，连接时守卫会做最终校验）。
func validateSiteURL(raw string) error {
	return healthProbeGuard().CheckURLShallow(raw)
}

func normalizeRelayURLs(raw []string) ([]string, error) {
	if len(raw) > 8 {
		return nil, errors.New("最多配置 8 个转发地址")
	}
	endpoints := []string{}
	for _, value := range raw {
		value = strings.TrimSpace(value)
		endpoint := nativedata.RelayEndpoint(value)
		if len(value) > 2048 || endpoint == "" || validateSiteURL(value) != nil {
			return nil, errors.New("转发地址必须是有效的公开 HTTP/HTTPS 地址，且不含凭据、查询参数或片段")
		}
		if !slices.Contains(endpoints, endpoint) {
			endpoints = append(endpoints, endpoint)
		}
	}
	slices.Sort(endpoints)
	return endpoints, nil
}

func (s *Service) Create(in CreateInput) (*storage.Channel, error) {
	if err := validateCatfkBinding(in.CatfkURL, in.CatfkContact); err != nil {
		return nil, err
	}
	mode := in.CredentialMode
	if mode == "" {
		mode = storage.CredentialModePassword
	}
	if err := validateSiteURL(in.SiteURL); err != nil {
		return nil, fmt.Errorf("渠道地址无效: %w", err)
	}
	relayURLs, err := normalizeRelayURLs(in.RelayURLs)
	if err != nil {
		return nil, err
	}
	rawCred, err := selectRawCredential(mode, in.Password, in.TokenCredential)
	if err != nil {
		return nil, err
	}
	if err := validateCredential(in.Type, mode, rawCred); err != nil {
		return nil, err
	}
	loginExtraParams, err := normalizeLoginExtraParams(in.LoginExtraParams)
	if err != nil {
		return nil, err
	}

	enc, err := s.Cipher.Encrypt(rawCred)
	if err != nil {
		return nil, fmt.Errorf("encrypt credential: %w", err)
	}
	c := &storage.Channel{
		Name:                   in.Name,
		Type:                   in.Type,
		SiteURL:                in.SiteURL,
		RelayURLs:              relayURLs,
		Username:               in.Username,
		SortOrder:              normalizeSortOrder(in.SortOrder),
		PasswordCipher:         enc,
		CredentialMode:         mode,
		LoginExtraParams:       loginExtraParams,
		CaptchaType:            normalizeCaptchaType(in.CaptchaType),
		TurnstileEnabled:       in.TurnstileEnabled && mode == storage.CredentialModePassword,
		IgnoreAnnouncements:    in.IgnoreAnnouncements,
		SubscriptionEnabled:    in.SubscriptionEnabled,
		CatfkURL:               strings.TrimSpace(in.CatfkURL),
		CatfkContact:           strings.TrimSpace(in.CatfkContact),
		ProxyEnabled:           in.ProxyEnabled,
		CaptchaConfigID:        in.CaptchaConfigID,
		BalanceThreshold:       in.BalanceThreshold,
		RechargeMultiplier:     normalizeRechargeMultiplier(in.RechargeMultiplier),
		RechargeMultiplierMode: connector.NormalizeRechargeMultiplierMode(in.RechargeMultiplierMode),
		MonitorEnabled:         in.MonitorEnabled,
	}
	if mode == storage.CredentialModeToken {
		// token 模式不依赖打码 provider
		c.CaptchaConfigID = nil
	}
	if err := s.Channels.Create(c); err != nil {
		return nil, err
	}
	s.publish(context.Background(), eventbus.Event{
		Type:          "channel.created",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Summary:       "创建上游渠道",
		Data: map[string]any{
			"channel_id": c.ID,
			"name":       c.Name,
			"type":       c.Type,
			"site_url":   c.SiteURL,
		},
	})
	return c, nil
}

// UpdateInput 编辑渠道的可选字段。Password / TokenCredential 为空表示不修改凭据。
type UpdateInput struct {
	Name                   *string
	SiteURL                *string
	RelayURLs              *[]string
	Username               *string
	SortOrder              *int
	Password               *string
	CredentialMode         *storage.CredentialMode
	TokenCredential        *string // JSON
	LoginExtraParams       *string
	CaptchaType            *string
	TurnstileEnabled       *bool
	IgnoreAnnouncements    *bool
	SubscriptionEnabled    *bool
	CatfkURL               *string
	CatfkContact           *string
	ProxyEnabled           *bool
	CaptchaConfigID        *uint
	BalanceThreshold       *float64
	RechargeMultiplier     *float64
	RechargeMultiplierMode *string
	MonitorEnabled         *bool
}

func (s *Service) Update(id uint, in UpdateInput) (*storage.Channel, error) {
	unlock := storage.LockProbeKeyAccount(id)
	defer unlock()
	sessionLock := s.sessionLock(id)
	sessionLock.Lock()
	defer sessionLock.Unlock()
	c, err := s.Channels.FindByID(id)
	if err != nil {
		return nil, err
	}
	previousProbeIdentity := storage.ProbeAccountVersion(c)
	previousSite, previousUsername := strings.TrimRight(c.SiteURL, "/"), c.Username
	manualCredentialChanged := false
	previousRechargeMultiplier := cloneFloat64(c.RechargeMultiplier)
	if in.CatfkURL != nil {
		c.CatfkURL = strings.TrimSpace(*in.CatfkURL)
	}
	if in.CatfkContact != nil {
		c.CatfkContact = strings.TrimSpace(*in.CatfkContact)
	}
	if err := validateCatfkBinding(c.CatfkURL, c.CatfkContact); err != nil {
		return nil, err
	}
	previousRechargeMode := connector.NormalizeRechargeMultiplierMode(c.RechargeMultiplierMode)
	if in.Name != nil {
		c.Name = *in.Name
	}
	if in.SiteURL != nil {
		if err := validateSiteURL(*in.SiteURL); err != nil {
			return nil, fmt.Errorf("渠道地址无效: %w", err)
		}
		c.SiteURL = *in.SiteURL
	}
	if in.RelayURLs != nil {
		c.RelayURLs, err = normalizeRelayURLs(*in.RelayURLs)
		if err != nil {
			return nil, err
		}
	}
	if in.Username != nil {
		c.Username = *in.Username
	}
	if in.SortOrder != nil {
		c.SortOrder = normalizeSortOrder(*in.SortOrder)
	}

	// 决定本次更新后的最终凭据模式。
	finalMode := c.CredentialMode
	if in.CredentialMode != nil && *in.CredentialMode != "" {
		finalMode = *in.CredentialMode
	}
	if finalMode == "" {
		finalMode = storage.CredentialModePassword
	}

	// 是否切换了模式 → 强制重写凭据并清空 session
	modeChanged := finalMode != c.CredentialMode

	var rawCred string
	switch finalMode {
	case storage.CredentialModePassword:
		if in.Password != nil && *in.Password != "" {
			rawCred = *in.Password
		} else if modeChanged {
			return nil, errors.New("切换到账号密码模式时必须填写密码")
		}
	case storage.CredentialModeToken:
		if in.TokenCredential != nil && *in.TokenCredential != "" {
			rawCred = *in.TokenCredential
		} else if modeChanged {
			return nil, errors.New("切换到 token 模式时必须填写凭据")
		}
	default:
		return nil, fmt.Errorf("unknown credential mode: %s", finalMode)
	}

	if rawCred != "" {
		if err := validateCredential(c.Type, finalMode, rawCred); err != nil {
			return nil, err
		}
		previousRaw, decryptErr := s.Cipher.Decrypt(c.PasswordCipher)
		manualCredentialChanged = modeChanged || decryptErr != nil || previousRaw != rawCred
		if !modeChanged && decryptErr == nil && finalMode == storage.CredentialModeToken {
			switch c.Type {
			case storage.ChannelTypeNewAPI:
				var previousCredential, nextCredential NewAPITokenCredential
				if json.Unmarshal([]byte(previousRaw), &previousCredential) == nil && json.Unmarshal([]byte(rawCred), &nextCredential) == nil {
					manualCredentialChanged = previousCredential != nextCredential
				}
			case storage.ChannelTypeSub2API:
				var previousCredential, nextCredential Sub2APITokenCredential
				if json.Unmarshal([]byte(previousRaw), &previousCredential) == nil && json.Unmarshal([]byte(rawCred), &nextCredential) == nil {
					manualCredentialChanged = previousCredential != nextCredential
				}
			}
		}
		enc, err := s.Cipher.Encrypt(rawCred)
		if err != nil {
			return nil, fmt.Errorf("encrypt credential: %w", err)
		}
		c.PasswordCipher = enc
		c.CredentialMode = finalMode
	} else if modeChanged {
		// 理论上面已挡住，这里兜底
		return nil, errors.New("凭据模式变更必须同时提供新凭据")
	}
	if in.LoginExtraParams != nil {
		loginExtraParams, err := normalizeLoginExtraParams(*in.LoginExtraParams)
		if err != nil {
			return nil, err
		}
		if loginExtraParams != c.LoginExtraParams {
			// 附加表单可覆盖上游登录字段。仅 JSON 排版变化时保留原身份。
			if finalMode == storage.CredentialModePassword && !manualCredentialChanged {
				before, beforeErr := parseLoginExtraParams(c.LoginExtraParams)
				after, afterErr := parseLoginExtraParams(loginExtraParams)
				if afterErr != nil {
					return nil, afterErr
				}
				manualCredentialChanged = beforeErr != nil || !maps.EqualFunc(before, after, reflect.DeepEqual)
			}
			c.LoginExtraParams = loginExtraParams
		}
	}

	if in.CaptchaType != nil {
		c.CaptchaType = normalizeCaptchaType(*in.CaptchaType)
	}
	if in.TurnstileEnabled != nil {
		c.TurnstileEnabled = *in.TurnstileEnabled && finalMode == storage.CredentialModePassword
	}
	if in.IgnoreAnnouncements != nil {
		c.IgnoreAnnouncements = *in.IgnoreAnnouncements
	}
	if in.SubscriptionEnabled != nil {
		c.SubscriptionEnabled = *in.SubscriptionEnabled
	}
	if in.ProxyEnabled != nil {
		c.ProxyEnabled = *in.ProxyEnabled
	}
	if in.CaptchaConfigID != nil {
		if finalMode == storage.CredentialModePassword {
			c.CaptchaConfigID = in.CaptchaConfigID
		} else {
			c.CaptchaConfigID = nil
		}
	} else if finalMode == storage.CredentialModeToken {
		// token 模式强制清空打码绑定
		c.CaptchaConfigID = nil
	}
	if in.BalanceThreshold != nil {
		c.BalanceThreshold = *in.BalanceThreshold
	}
	if in.RechargeMultiplier != nil {
		c.RechargeMultiplier = normalizeRechargeMultiplier(in.RechargeMultiplier)
	}
	if in.RechargeMultiplierMode != nil {
		c.RechargeMultiplierMode = connector.NormalizeRechargeMultiplierMode(*in.RechargeMultiplierMode)
	}
	if in.MonitorEnabled != nil {
		c.MonitorEnabled = *in.MonitorEnabled
	}
	if manualCredentialChanged || storage.ProbeAccountVersion(c) != previousProbeIdentity {
		c.ProbeIdentityEpoch++
	}
	// 会话只按渠道 ID 缓存，切换管理站点或账号时必须先清除旧会话。
	if manualCredentialChanged || previousUsername != c.Username || previousSite != strings.TrimRight(c.SiteURL, "/") {
		if err := s.AuthSessions.Delete(c.ID); err != nil {
			return nil, err
		}
	}
	if err := s.Channels.Update(c); err != nil {
		return nil, err
	}
	s.InvalidateAPIKeyCache(c.ID)
	s.publish(context.Background(), eventbus.Event{
		Type:          "channel.updated",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Summary:       "更新上游渠道",
		Data: map[string]any{
			"channel_id": c.ID,
			"name":       c.Name,
			"type":       c.Type,
		},
	})
	if !equalOptionalFloat64(previousRechargeMultiplier, c.RechargeMultiplier) ||
		previousRechargeMode != connector.NormalizeRechargeMultiplierMode(c.RechargeMultiplierMode) {
		s.publish(context.Background(), eventbus.Event{
			Type:          "channel.recharge_multiplier_changed",
			Source:        "channel",
			AggregateType: "channel",
			AggregateID:   fmt.Sprint(c.ID),
			Summary:       "上游渠道充值倍率已更新",
			Data: map[string]any{
				"channel_id":          c.ID,
				"recharge_multiplier": c.RechargeMultiplier,
				"mode":                connector.NormalizeRechargeMultiplierMode(c.RechargeMultiplierMode),
			},
		})
	}
	return c, nil
}

func cloneFloat64(value *float64) *float64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func equalOptionalFloat64(left, right *float64) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func normalizeRechargeMultiplier(v *float64) *float64 {
	if v == nil || *v <= 0 {
		return nil
	}
	return v
}

func normalizeSortOrder(v int) int {
	if v == 0 {
		return 1
	}
	return v
}

func normalizeCaptchaType(value string) string {
	switch strings.TrimSpace(strings.ToLower(value)) {
	case captcha.CaptchaGeeTestV3:
		return captcha.CaptchaGeeTestV3
	case captcha.CaptchaGeeTestV4:
		return captcha.CaptchaGeeTestV4
	default:
		return captcha.CaptchaTurnstile
	}
}

func normalizeLoginExtraParams(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return "", fmt.Errorf("解析附加表单参数 JSON 失败：%w", err)
	}
	if obj == nil {
		return "", errors.New("附加表单参数必须是 JSON 对象")
	}
	return raw, nil
}

func parseLoginExtraParams(raw string) (map[string]any, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return nil, fmt.Errorf("解析附加表单参数 JSON 失败：%w", err)
	}
	if obj == nil {
		return nil, errors.New("附加表单参数必须是 JSON 对象")
	}
	return obj, nil
}

// selectRawCredential 在 Create 时根据 mode 决定要落库的明文凭据字符串。
func selectRawCredential(mode storage.CredentialMode, password, tokenCredential string) (string, error) {
	switch mode {
	case storage.CredentialModePassword:
		if password == "" {
			return "", errors.New("账号密码模式下密码不能为空")
		}
		return password, nil
	case storage.CredentialModeToken:
		if tokenCredential == "" {
			return "", errors.New("token 模式下必须提供凭据")
		}
		return tokenCredential, nil
	default:
		return "", fmt.Errorf("unknown credential mode: %s", mode)
	}
}

// validateCredential 在保存前对凭据做语法 / 必填字段校验，能尽早把无效输入挡在 connector 外。
//
// 注意：这里只做语法层校验，不做"凭据是否真的有效"的网络验证——
// 那个交给后续 TestLogin / 第一次同步去发现。
func validateCredential(channelType storage.ChannelType, mode storage.CredentialMode, raw string) error {
	if mode != storage.CredentialModeToken {
		return nil
	}
	switch channelType {
	case storage.ChannelTypeNewAPI:
		var cred NewAPITokenCredential
		if err := json.Unmarshal([]byte(raw), &cred); err != nil {
			return fmt.Errorf("解析 NewAPI 凭据 JSON 失败：%w", err)
		}
		cookie := strings.TrimSpace(cred.Cookie)
		accessToken := strings.TrimSpace(cred.AccessToken)
		if cookie == "" && accessToken == "" {
			return errors.New("NewAPI token 模式需要 Cookie 或系统访问令牌（二选一）")
		}
		if cookie != "" && accessToken != "" {
			return errors.New("NewAPI token 模式 Cookie 与系统访问令牌只能二选一")
		}
		if strings.TrimSpace(cred.UserID) == "" {
			return errors.New("NewAPI token 模式需要 User ID（在 NewAPI 个人设置页查看）")
		}
	case storage.ChannelTypeSub2API:
		var cred Sub2APITokenCredential
		if err := json.Unmarshal([]byte(raw), &cred); err != nil {
			return fmt.Errorf("解析 Sub2API 凭据 JSON 失败：%w", err)
		}
		if strings.TrimSpace(cred.AccessToken) == "" {
			return errors.New("Sub2API token 模式需要 access_token")
		}
	default:
		return fmt.Errorf("unknown channel type: %s", channelType)
	}
	return nil
}

func (s *Service) Delete(id uint) error {
	_ = s.AuthSessions.Delete(id)
	if err := s.Channels.Delete(id); err != nil {
		return err
	}
	s.InvalidateAPIKeyCache(id)
	s.publish(context.Background(), eventbus.Event{
		Type:          "channel.deleted",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(id),
		Summary:       "删除上游渠道",
		Data:          map[string]any{"channel_id": id},
	})
	return nil
}

// ClearLoginInfo 清空渠道当前保存的登录信息。
//
// password 模式：只删除登录后缓存的 AuthSession（access_token / refresh_token / cookie / csrf）。
// token 模式：同时清空用户直接保存的 token/cookie JSON，避免继续复用旧凭据。
func (s *Service) ClearLoginInfo(id uint) (*storage.Channel, error) {
	unlock := storage.LockProbeKeyAccount(id)
	defer unlock()
	sessionLock := s.sessionLock(id)
	sessionLock.Lock()
	defer sessionLock.Unlock()
	c, err := s.Channels.FindByID(id)
	if err != nil {
		return nil, err
	}
	if err := s.AuthSessions.Delete(c.ID); err != nil {
		return nil, err
	}
	c.ProbeIdentityEpoch++
	if c.CredentialMode == storage.CredentialModeToken {
		c.PasswordCipher = ""
		c.LastError = ""
		if err := s.Channels.Update(c); err != nil {
			return nil, err
		}
		s.InvalidateAPIKeyCache(c.ID)
		s.publish(context.Background(), eventbus.Event{
			Type:          "channel.login_info.cleared",
			Source:        "channel",
			AggregateType: "channel",
			AggregateID:   fmt.Sprint(c.ID),
			Summary:       "清空渠道登录信息",
			Data:          map[string]any{"channel_id": c.ID, "credential_mode": c.CredentialMode},
		})
		return c, nil
	}
	c.LastError = ""
	if err := s.Channels.Update(c); err != nil {
		return nil, err
	}
	s.InvalidateAPIKeyCache(c.ID)
	s.publish(context.Background(), eventbus.Event{
		Type:          "channel.login_info.cleared",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Summary:       "清空渠道登录信息",
		Data:          map[string]any{"channel_id": c.ID, "credential_mode": c.CredentialMode},
	})
	return c, nil
}

// Resolve 把存储层的加密渠道解密成 connector 可用的 Channel。
//
// 注意：这一步**不**求解 Turnstile —— 打码只在真正要登录时做（见 prepareTurnstile），
// 复用现有 session 的路径无需任何打码消耗。
//
// token 模式下 connector.Channel.Password 留空——connector 永远不会读到它。
func (s *Service) Resolve(ctx context.Context, c *storage.Channel) (*connector.Channel, error) {
	_ = ctx
	raw, err := s.Cipher.Decrypt(c.PasswordCipher)
	if err != nil {
		return nil, fmt.Errorf("decrypt credential: %w", err)
	}
	resolved := &connector.Channel{
		ID:                     c.ID,
		Name:                   c.Name,
		Type:                   connector.ChannelType(c.Type),
		SiteURL:                c.SiteURL,
		Username:               c.Username,
		LoginExtraParams:       nil,
		CaptchaType:            normalizeCaptchaType(c.CaptchaType),
		TurnstileEnabled:       c.TurnstileEnabled,
		RechargeMultiplier:     c.RechargeMultiplier,
		RechargeMultiplierMode: connector.NormalizeRechargeMultiplierMode(c.RechargeMultiplierMode),
	}
	loginExtraParams, err := parseLoginExtraParams(c.LoginExtraParams)
	if err != nil {
		return nil, err
	}
	resolved.LoginExtraParams = loginExtraParams
	if c.ProxyEnabled {
		proxyURL, err := s.proxyURL()
		if err != nil {
			return nil, err
		}
		resolved.ProxyURL = proxyURL
	}
	if c.CredentialMode == storage.CredentialModeToken {
		// token 模式：raw 是 JSON，Password 留空避免被 connector 误用
		resolved.Password = ""
	} else {
		resolved.Password = raw
	}
	return resolved, nil
}

// buildSessionFromToken 在 token 模式下，把用户提供的凭据 JSON 解析成 AuthSession。
// 不发任何 HTTP 请求——失效检测留给 connector.CheckAuth + 后续 GetBalance / GetRates。
func (s *Service) buildSessionFromToken(c *storage.Channel) (*connector.AuthSession, error) {
	raw, err := s.Cipher.Decrypt(c.PasswordCipher)
	if err != nil {
		return nil, fmt.Errorf("decrypt credential: %w", err)
	}
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New("登录信息已清空，请重新编辑渠道填写凭据")
	}
	switch c.Type {
	case storage.ChannelTypeNewAPI:
		var cred NewAPITokenCredential
		if err := json.Unmarshal([]byte(raw), &cred); err != nil {
			return nil, fmt.Errorf("parse newapi token credential: %w", err)
		}
		return &connector.AuthSession{
			UserID:      cred.UserID,
			Cookie:      cred.Cookie,
			AccessToken: cred.AccessToken,
			ExpiresAt:   time.Now().Add(tokenSessionTTL),
		}, nil
	case storage.ChannelTypeSub2API:
		var cred Sub2APITokenCredential
		if err := json.Unmarshal([]byte(raw), &cred); err != nil {
			return nil, fmt.Errorf("parse sub2api token credential: %w", err)
		}
		return &connector.AuthSession{
			AccessToken:  strings.TrimSpace(cred.AccessToken),
			RefreshToken: strings.TrimSpace(cred.RefreshToken),
			ExpiresAt:    time.Now().Add(tokenSessionTTL),
		}, nil
	default:
		return nil, fmt.Errorf("unknown channel type: %s", c.Type)
	}
}

// prepareTurnstile solves the configured login captcha. The legacy method name
// remains for callers and progress labels that still say Turnstile.
func (s *Service) prepareTurnstile(
	ctx context.Context,
	c *storage.Channel,
	resolved *connector.Channel,
	conn connector.Connector,
) error {
	if !c.TurnstileEnabled || c.CaptchaConfigID == nil {
		return nil
	}
	progress.Start(ctx, progress.StageCaptcha, "求解验证码…")
	challenge := (*connector.CaptchaChallenge)(nil)
	if provider, ok := conn.(connector.CaptchaChallengeProvider); ok {
		var err error
		challenge, err = provider.GetCaptchaChallenge(ctx, resolved)
		if err != nil {
			progress.Fail(ctx, progress.StageCaptcha, err.Error())
			return fmt.Errorf("fetch captcha challenge: %w", err)
		}
	} else {
		siteKey, err := conn.GetTurnstileSiteKey(ctx, resolved)
		if err != nil {
			progress.Fail(ctx, progress.StageCaptcha, err.Error())
			return fmt.Errorf("fetch turnstile site key: %w", err)
		}
		if siteKey != "" {
			challenge = &connector.CaptchaChallenge{Type: connector.CaptchaTypeTurnstile, SiteKey: siteKey}
		}
	}
	if challenge == nil || challenge.Type == "" {
		progress.OK(ctx, progress.StageCaptcha, "上游未开启验证码，跳过")
		return nil
	}
	request := captcha.SolveRequest{
		Type:            challenge.Type,
		SiteKey:         challenge.SiteKey,
		CaptchaID:       challenge.CaptchaID,
		Challenge:       challenge.Challenge,
		APIServer:       challenge.APIServer,
		PageURL:         turnstilePageURL(c),
		BrowserProxyURL: resolved.ProxyURL,
	}
	solution, err := s.solveCaptchaRequest(ctx, *c.CaptchaConfigID, request)
	if err != nil {
		progress.Fail(ctx, progress.StageCaptcha, err.Error())
		return fmt.Errorf("solve captcha: %w", err)
	}
	if solution == nil || (challenge.Type == connector.CaptchaTypeTurnstile && solution.Token == "") ||
		(strings.HasPrefix(challenge.Type, "geetest") && len(solution.Params) == 0) {
		err := errors.New("captcha provider returned an empty solution")
		progress.Fail(ctx, progress.StageCaptcha, err.Error())
		return fmt.Errorf("solve captcha: %w", err)
	}
	resolved.TurnstileToken = solution.Token
	resolved.TurnstileUserAgent = solution.UserAgent
	resolved.TurnstileCookie = solution.Cookie
	resolved.CaptchaParams = solution.Params
	progress.OK(ctx, progress.StageCaptcha, "打码完成")
	return nil
}

func turnstilePageURL(c *storage.Channel) string {
	base := strings.TrimRight(c.SiteURL, "/")
	switch c.Type {
	case storage.ChannelTypeSub2API:
		return base + "/auth/login"
	case storage.ChannelTypeNewAPI:
		return base + "/login"
	default:
		return c.SiteURL
	}
}

func (s *Service) solveCaptchaRequest(ctx context.Context, captchaID uint, request captcha.SolveRequest) (*captcha.Solution, error) {
	cfg, err := s.Captchas.FindByID(captchaID)
	if err != nil {
		return nil, err
	}
	if !cfg.Enabled {
		return nil, errors.New("captcha config disabled")
	}
	apiKey, err := s.Cipher.Decrypt(cfg.APIKeyCipher)
	if err != nil {
		return nil, err
	}
	proxyURL := ""
	if cfg.ProxyEnabled {
		proxyURL, err = s.proxyURL()
		if err != nil {
			return nil, err
		}
	}
	provider, err := captcha.BuildWithProxy(cfg, apiKey, proxyURL)
	if err != nil {
		return nil, err
	}
	if challengeProvider, ok := provider.(captcha.ChallengeProvider); ok {
		return challengeProvider.SolveCaptcha(ctx, request)
	}
	if request.Type != captcha.CaptchaTurnstile {
		return nil, fmt.Errorf("captcha provider %s does not support %s", cfg.Type, request.Type)
	}
	if contextual, ok := provider.(captcha.ContextProvider); ok {
		return contextual.SolveTurnstileWithContext(ctx, request)
	}
	token, err := provider.SolveTurnstile(ctx, request.SiteKey, request.PageURL)
	if err != nil {
		return nil, err
	}
	return &captcha.Solution{Token: token}, nil
}

func (s *Service) solveCaptcha(ctx context.Context, captchaID uint, siteKey, pageURL, browserProxyURL string) (*captcha.Solution, error) {
	return s.solveCaptchaRequest(ctx, captchaID, captcha.SolveRequest{
		Type:            captcha.CaptchaTurnstile,
		SiteKey:         siteKey,
		PageURL:         pageURL,
		BrowserProxyURL: browserProxyURL,
	})
}

var errSessionAccountChanged = errors.New("上游账号已变更，请重新获取会话")

// EnsureSession 优先复用未过期的 session，否则重新登录并加密回写。
//
// token 模式：
//   - 跳过 AuthSessions 表与 Login 调用
//   - 每次构造一个临时 AuthSession（基于用户提供的凭据）返回
//   - CheckAuth 用来发现 token 是否还有效；失效会在 last_error 显示
func (s *Service) EnsureSession(
	ctx context.Context,
	c *storage.Channel,
	resolved *connector.Channel,
	conn connector.Connector,
) (*connector.AuthSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lock := s.sessionLock(c.ID)
	lock.Lock()
	defer lock.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Resolve 发生在锁外。若排队时更换了身份，旧请求不能读取新会话或写回旧登录结果。
	current, err := s.Channels.FindByID(c.ID)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if storage.ProbeAccountVersion(current) != storage.ProbeAccountVersion(c) {
		return nil, errSessionAccountChanged
	}
	// 同一身份的自动刷新不会推进版本，等待者使用最新凭据。
	if c.CredentialMode == storage.CredentialModeToken && c.PasswordCipher != current.PasswordCipher {
		c.PasswordCipher = current.PasswordCipher
	}
	return s.ensureSession(ctx, c, resolved, conn)
}

func (s *Service) ensureSession(
	ctx context.Context,
	c *storage.Channel,
	resolved *connector.Channel,
	conn connector.Connector,
) (*connector.AuthSession, error) {
	if c.CredentialMode == storage.CredentialModeToken {
		progress.Start(ctx, progress.StageSession, "使用用户提供的 token…")
		session, err := s.buildSessionFromToken(c)
		if err != nil {
			progress.Fail(ctx, progress.StageSession, err.Error())
			_ = s.Channels.SetLastError(c.ID, err.Error())
			return nil, err
		}
		// 走一次 CheckAuth 确认 token 仍有效。失败时如果有 refresh_token，先尝试刷新并回写。
		if err := conn.CheckAuth(ctx, resolved, session); err != nil {
			if contextErr := callerContextError(ctx, err); contextErr != nil {
				return nil, contextErr
			}
			if refreshed, ok, refreshErr := s.refreshProvidedTokenSession(ctx, c, resolved, conn, session); refreshErr != nil {
				if contextErr := callerContextError(ctx, refreshErr); contextErr != nil {
					return nil, contextErr
				}
				progress.Fail(ctx, progress.StageSession, refreshErr.Error())
				_ = s.Channels.SetLastError(c.ID, refreshErr.Error())
				return nil, refreshErr
			} else if ok {
				return refreshed, nil
			}
			msg := "token 已失效，请重新粘贴凭据：" + err.Error()
			progress.Fail(ctx, progress.StageSession, msg)
			_ = s.Channels.SetLastError(c.ID, msg)
			return nil, errors.New(msg)
		}
		_ = s.Channels.SetLastError(c.ID, "")
		progress.OK(ctx, progress.StageSession, "token 有效，跳过登录")
		return session, nil
	}

	saved, err := s.AuthSessions.FindByChannel(c.ID)
	if err != nil {
		return nil, err
	}
	if saved != nil {
		session, err := s.decryptSession(saved)
		if err != nil {
			return nil, err
		}
		if saved.ExpiresAt != nil && time.Until(*saved.ExpiresAt) > SessionRefreshThreshold {
			// 轻量校验现有 session，不通过则继续尝试 refresh_token / 重新登录。
			progress.Start(ctx, progress.StageSession, "校验已有会话…")
			if err := conn.CheckAuth(ctx, resolved, session); err == nil {
				progress.OK(ctx, progress.StageSession, "复用现有会话")
				return session, nil
			} else if contextErr := callerContextError(ctx, err); contextErr != nil {
				return nil, contextErr
			}
			progress.OK(ctx, progress.StageSession, "会话校验失败，尝试刷新")
		}
		if refreshed, ok, err := s.refreshStoredSession(ctx, c, resolved, conn, session); err != nil {
			return nil, err
		} else if ok {
			return refreshed, nil
		}
	}
	return s.login(ctx, c, resolved, conn)
}

func (s *Service) sessionLock(channelID uint) *sync.Mutex {
	value, _ := s.sessionLocks.LoadOrStore(channelID, &sync.Mutex{})
	return value.(*sync.Mutex)
}

func callerContextError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return nil
}

func (s *Service) refreshStoredSession(
	ctx context.Context,
	c *storage.Channel,
	resolved *connector.Channel,
	conn connector.Connector,
	session *connector.AuthSession,
) (*connector.AuthSession, bool, error) {
	if strings.TrimSpace(session.RefreshToken) == "" {
		return nil, false, nil
	}
	progress.Start(ctx, progress.StageSession, "使用 refresh_token 刷新会话…")
	refreshed, err := refreshSession(ctx, resolved, conn, session)
	if err != nil {
		if contextErr := callerContextError(ctx, err); contextErr != nil {
			return nil, false, contextErr
		}
		progress.OK(ctx, progress.StageSession, "刷新失败，重新登录")
		return nil, false, nil
	}
	if err := s.persistSession(c.ID, refreshed); err != nil {
		progress.Fail(ctx, progress.StageSession, err.Error())
		return nil, false, err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	progress.OK(ctx, progress.StageSession, "会话刷新成功")
	s.publish(ctx, eventbus.Event{
		Type:          "channel.session.refreshed",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Summary:       "渠道会话刷新成功",
		Data:          map[string]any{"channel_id": c.ID, "user_id": refreshed.UserID},
	})
	return refreshed, true, nil
}

func (s *Service) refreshProvidedTokenSession(
	ctx context.Context,
	c *storage.Channel,
	resolved *connector.Channel,
	conn connector.Connector,
	session *connector.AuthSession,
) (*connector.AuthSession, bool, error) {
	if strings.TrimSpace(session.RefreshToken) == "" {
		return nil, false, nil
	}
	progress.Start(ctx, progress.StageSession, "使用 refresh_token 刷新 token…")
	refreshed, err := refreshSession(ctx, resolved, conn, session)
	if err != nil {
		if contextErr := callerContextError(ctx, err); contextErr != nil {
			return nil, false, contextErr
		}
		return nil, false, err
	}
	if err := conn.CheckAuth(ctx, resolved, refreshed); err != nil {
		if contextErr := callerContextError(ctx, err); contextErr != nil {
			return nil, false, contextErr
		}
		return nil, false, fmt.Errorf("刷新后的 token 校验失败：%w", err)
	}
	if err := s.persistTokenCredential(c, refreshed); err != nil {
		return nil, false, err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	progress.OK(ctx, progress.StageSession, "token 刷新成功")
	return refreshed, true, nil
}

func refreshSession(
	ctx context.Context,
	resolved *connector.Channel,
	conn connector.Connector,
	session *connector.AuthSession,
) (*connector.AuthSession, error) {
	refresher, ok := conn.(connector.SessionRefresher)
	if !ok {
		return nil, errors.New("connector does not support refresh_token")
	}
	refreshed, err := refresher.RefreshSession(ctx, resolved, session)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(refreshed.AccessToken) == "" {
		return nil, errors.New("refresh token returned empty access_token")
	}
	if strings.TrimSpace(refreshed.RefreshToken) == "" {
		refreshed.RefreshToken = session.RefreshToken
	}
	return refreshed, nil
}

func (s *Service) persistTokenCredential(c *storage.Channel, session *connector.AuthSession) error {
	switch c.Type {
	case storage.ChannelTypeSub2API:
		cred := Sub2APITokenCredential{
			AccessToken:  strings.TrimSpace(session.AccessToken),
			RefreshToken: strings.TrimSpace(session.RefreshToken),
		}
		if cred.AccessToken == "" {
			return errors.New("Sub2API token 模式需要 access_token")
		}
		raw, err := json.Marshal(cred)
		if err != nil {
			return fmt.Errorf("marshal sub2api token credential: %w", err)
		}
		enc, err := s.Cipher.Encrypt(string(raw))
		if err != nil {
			return fmt.Errorf("encrypt token credential: %w", err)
		}
		if err := s.Channels.UpdateRefreshedCredential(c, enc); err != nil {
			return err
		}
		c.PasswordCipher = enc
		return nil
	default:
		return fmt.Errorf("%s token 模式不支持 refresh_token", c.Type)
	}
}

func (s *Service) login(
	ctx context.Context,
	c *storage.Channel,
	resolved *connector.Channel,
	conn connector.Connector,
) (*connector.AuthSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.prepareTurnstile(ctx, c, resolved, conn); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	progress.Start(ctx, progress.StageLogin, "登录上游…")
	started := time.Now()
	session, err := conn.Login(ctx, resolved)
	finished := time.Now()
	if contextErr := callerContextError(ctx, err); contextErr != nil {
		progress.Fail(ctx, progress.StageLogin, contextErr.Error())
		return nil, contextErr
	}
	_ = s.MonitorLogs.Append(&storage.MonitorLog{
		ChannelID:    c.ID,
		Job:          storage.MonitorJobLogin,
		Success:      err == nil,
		ErrorMessage: errString(err),
		StartedAt:    started,
		FinishedAt:   finished,
	})
	if err != nil {
		progress.Fail(ctx, progress.StageLogin, err.Error())
		_ = s.Channels.SetLastError(c.ID, err.Error())
		s.publish(ctx, eventbus.Event{
			Type:          "channel.login.failed",
			Source:        "channel",
			AggregateType: "channel",
			AggregateID:   fmt.Sprint(c.ID),
			Severity:      eventbus.SeverityWarning,
			Summary:       "渠道登录失败",
			Data:          map[string]any{"channel_id": c.ID, "error": err.Error()},
		})
		return nil, err
	}
	if err := s.persistSession(c.ID, session); err != nil {
		progress.Fail(ctx, progress.StageLogin, err.Error())
		return nil, err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	progress.OK(ctx, progress.StageLogin, "登录成功")
	s.publish(ctx, eventbus.Event{
		Type:          "channel.login.succeeded",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Summary:       "渠道登录成功",
		Data:          map[string]any{"channel_id": c.ID, "user_id": session.UserID},
	})
	return session, nil
}

func (s *Service) persistSession(channelID uint, session *connector.AuthSession) error {
	acc, err := s.Cipher.Encrypt(session.AccessToken)
	if err != nil {
		return fmt.Errorf("encrypt access token: %w", err)
	}
	refresh, err := s.Cipher.Encrypt(session.RefreshToken)
	if err != nil {
		return fmt.Errorf("encrypt refresh token: %w", err)
	}
	cookie, err := s.Cipher.Encrypt(session.Cookie)
	if err != nil {
		return fmt.Errorf("encrypt cookie: %w", err)
	}
	csrf, err := s.Cipher.Encrypt(session.CSRFToken)
	if err != nil {
		return fmt.Errorf("encrypt csrf: %w", err)
	}
	now := time.Now()
	expires := session.ExpiresAt
	return s.AuthSessions.Upsert(&storage.AuthSession{
		ChannelID:          channelID,
		UserID:             session.UserID,
		AccessTokenCipher:  acc,
		RefreshTokenCipher: refresh,
		CookieCipher:       cookie,
		CSRFTokenCipher:    csrf,
		UserAgent:          session.UserAgent,
		ExpiresAt:          &expires,
		LastLoginAt:        &now,
	})
}

func (s *Service) decryptSession(saved *storage.AuthSession) (*connector.AuthSession, error) {
	acc, err := s.Cipher.Decrypt(saved.AccessTokenCipher)
	if err != nil {
		return nil, fmt.Errorf("decrypt access token: %w", err)
	}
	refresh, err := s.Cipher.Decrypt(saved.RefreshTokenCipher)
	if err != nil {
		return nil, fmt.Errorf("decrypt refresh token: %w", err)
	}
	cookie, err := s.Cipher.Decrypt(saved.CookieCipher)
	if err != nil {
		return nil, fmt.Errorf("decrypt cookie: %w", err)
	}
	csrf, err := s.Cipher.Decrypt(saved.CSRFTokenCipher)
	if err != nil {
		return nil, fmt.Errorf("decrypt csrf: %w", err)
	}
	expires := time.Time{}
	if saved.ExpiresAt != nil {
		expires = *saved.ExpiresAt
	}
	return &connector.AuthSession{
		UserID:       saved.UserID,
		AccessToken:  acc,
		RefreshToken: refresh,
		Cookie:       cookie,
		CSRFToken:    csrf,
		UserAgent:    saved.UserAgent,
		ExpiresAt:    expires,
	}, nil
}

// TestLogin 手动测试登录：
//   - password 模式：复用 login() 的完整流程（打码 → 登录 → 持久化）
//   - token 模式：调用锁内的 ensureSession，等同于检查 CheckAuth 是否通过
func (s *Service) TestLogin(ctx context.Context, channelID uint) error {
	lock := s.sessionLock(channelID)
	lock.Lock()
	defer lock.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	c, err := s.Channels.FindByID(channelID)
	if err != nil {
		return err
	}
	resolved, err := s.Resolve(ctx, c)
	if err != nil {
		return err
	}
	conn, err := connector.For(connector.ChannelType(c.Type))
	if err != nil {
		return err
	}
	s.applyHTTPConfig(conn)
	applyProxy(conn, resolved)
	if c.CredentialMode == storage.CredentialModeToken {
		_, err = s.ensureSession(ctx, c, resolved, conn)
		return err
	}
	_, err = s.login(ctx, c, resolved, conn)
	return err
}

func (s *Service) RedeemCode(ctx context.Context, channelID uint, code string) (*connector.RedeemResult, error) {
	code = strings.TrimSpace(code)
	if code == "" {
		return nil, errors.New("兑换码不能为空")
	}

	c, err := s.Channels.FindByID(channelID)
	if err != nil {
		return nil, err
	}
	resolved, err := s.Resolve(ctx, c)
	if err != nil {
		return nil, err
	}
	conn, err := connector.For(connector.ChannelType(c.Type))
	if err != nil {
		return nil, err
	}
	s.applyHTTPConfig(conn)
	applyProxy(conn, resolved)
	session, err := s.EnsureSession(ctx, c, resolved, conn)
	if err != nil {
		return nil, err
	}

	result, err := conn.RedeemCode(ctx, resolved, session, code)
	if err != nil {
		return nil, err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	redeemData := map[string]any{"channel_id": c.ID}
	if result != nil {
		redeemData["type"] = result.Type
		redeemData["value"] = result.Value
	}
	s.publish(ctx, eventbus.Event{
		Type:          "channel.redeem.succeeded",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Summary:       "渠道兑换码使用成功",
		Data:          redeemData,
	})

	if result != nil && result.NewBalance != nil {
		sampledAt := time.Now()
		_ = s.Channels.UpdateBalance(c.ID, *result.NewBalance, &sampledAt, "")
		if s.Rates != nil {
			_ = s.Rates.AppendBalance(&storage.BalanceSnapshot{
				ChannelID: c.ID,
				Balance:   *result.NewBalance,
				SampledAt: sampledAt,
			})
		}
		return result, nil
	}

	if result != nil && result.Type == "balance" && s.Rates != nil {
		bal, balErr := conn.GetBalance(ctx, resolved, session)
		if balErr == nil && bal != nil {
			sampledAt := bal.SampledAt
			if sampledAt.IsZero() {
				sampledAt = time.Now()
			}
			_ = s.Channels.UpdateBalance(c.ID, bal.Balance, &sampledAt, "")
			if s.Rates != nil {
				_ = s.Rates.AppendBalance(&storage.BalanceSnapshot{
					ChannelID: c.ID,
					Balance:   bal.Balance,
					SampledAt: sampledAt,
				})
			}
			result.NewBalance = &bal.Balance
		}
	}

	return result, nil
}

func (s *Service) GetRechargeInfo(ctx context.Context, channelID uint) (*connector.RechargeInfo, error) {
	c, err := s.Channels.FindByID(channelID)
	if err != nil {
		return nil, err
	}
	resolved, err := s.Resolve(ctx, c)
	if err != nil {
		return nil, err
	}
	conn, err := connector.For(connector.ChannelType(c.Type))
	if err != nil {
		return nil, err
	}
	s.applyHTTPConfig(conn)
	applyProxy(conn, resolved)
	session, err := s.EnsureSession(ctx, c, resolved, conn)
	if err != nil {
		return nil, err
	}
	info, err := conn.GetRechargeInfo(ctx, resolved, session)
	if err != nil {
		return nil, err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	return info, nil
}

func (s *Service) CreateRecharge(ctx context.Context, channelID uint, req connector.RechargeRequest) (*connector.RechargeLaunch, error) {
	c, err := s.Channels.FindByID(channelID)
	if err != nil {
		return nil, err
	}
	resolved, err := s.Resolve(ctx, c)
	if err != nil {
		return nil, err
	}
	conn, err := connector.For(connector.ChannelType(c.Type))
	if err != nil {
		return nil, err
	}
	s.applyHTTPConfig(conn)
	applyProxy(conn, resolved)
	session, err := s.EnsureSession(ctx, c, resolved, conn)
	if err != nil {
		return nil, err
	}
	launch, err := conn.CreateRecharge(ctx, resolved, session, req)
	if err != nil {
		return nil, err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	rechargeData := map[string]any{
		"channel_id":     c.ID,
		"amount":         req.Amount,
		"payment_method": req.PaymentMethod,
	}
	if launch != nil {
		rechargeData["mode"] = launch.Mode
		rechargeData["expires_at"] = launch.ExpiresAt
	}
	s.publish(ctx, eventbus.Event{
		Type:          "channel.recharge.requested",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Summary:       "渠道充值已发起",
		Data:          rechargeData,
	})
	return launch, nil
}

func (s *Service) GetSubscriptionInfo(ctx context.Context, channelID uint) (*connector.SubscriptionInfo, error) {
	c, resolved, conn, session, err := s.prepareConnectorCall(ctx, channelID)
	if err != nil {
		return nil, err
	}
	if c.Type != storage.ChannelTypeSub2API {
		return nil, errors.New("仅 Sub2API 支持订阅购买")
	}
	info, err := conn.GetSubscriptionInfo(ctx, resolved, session)
	if err != nil {
		return nil, err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	return info, nil
}

func (s *Service) CreateSubscription(ctx context.Context, channelID uint, req connector.SubscriptionRequest) (*connector.SubscriptionLaunch, error) {
	req.PlanID = strings.TrimSpace(req.PlanID)
	req.PaymentMethod = strings.TrimSpace(req.PaymentMethod)
	if req.PlanID == "" {
		return nil, errors.New("请选择订阅套餐")
	}
	if req.PaymentMethod == "" {
		return nil, errors.New("请选择支付方式")
	}
	c, resolved, conn, session, err := s.prepareConnectorCall(ctx, channelID)
	if err != nil {
		return nil, err
	}
	if c.Type != storage.ChannelTypeSub2API {
		return nil, errors.New("仅 Sub2API 支持订阅购买")
	}
	launch, err := conn.CreateSubscription(ctx, resolved, session, req)
	if err != nil {
		return nil, err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	subscriptionData := map[string]any{
		"channel_id":     c.ID,
		"plan_id":        req.PlanID,
		"payment_method": req.PaymentMethod,
	}
	if launch != nil {
		subscriptionData["mode"] = launch.Mode
		subscriptionData["expires_at"] = launch.ExpiresAt
	}
	s.publish(ctx, eventbus.Event{
		Type:          "channel.subscription.requested",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Summary:       "渠道订阅购买已发起",
		Data:          subscriptionData,
	})
	return launch, nil
}

func (s *Service) GetSubscriptionUsage(ctx context.Context, channelID uint) (*connector.SubscriptionUsageInfo, error) {
	c, resolved, conn, session, err := s.prepareConnectorCall(ctx, channelID)
	if err != nil {
		return nil, err
	}
	if c.Type != storage.ChannelTypeSub2API {
		return nil, errors.New("仅 Sub2API 支持订阅用量")
	}
	info, err := conn.GetSubscriptionUsage(ctx, resolved, session)
	if err != nil {
		return nil, err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	return info, nil
}

func (s *Service) ListAPIKeys(ctx context.Context, channelID uint, query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	c, resolved, conn, session, err := s.prepareConnectorCall(ctx, channelID)
	if err != nil {
		return nil, err
	}
	page, err := conn.ListAPIKeys(ctx, resolved, session, query)
	if err != nil {
		return nil, err
	}
	if page != nil {
		for i := range page.Items {
			s.observeNativeKey(ctx, c, &page.Items[i], page.Items[i].Key, "list")
		}
	}
	_ = s.Channels.SetLastError(c.ID, "")
	return page, nil
}

func (s *Service) FindAPIKey(ctx context.Context, channelID uint, keyID int64) (*connector.APIKey, error) {
	if keyID <= 0 {
		return nil, errors.New("密钥 ID 无效")
	}
	const pageSize = 100
	for page := 1; ; page++ {
		result, err := s.ListAPIKeys(ctx, channelID, connector.APIKeyQuery{Page: page, PageSize: pageSize})
		if err != nil {
			return nil, err
		}
		for i := range result.Items {
			if result.Items[i].ID == keyID {
				return &result.Items[i], nil
			}
		}
		if len(result.Items) == 0 || page >= result.Pages || int64(page*pageSize) >= result.Total {
			break
		}
	}
	return nil, errors.New("上游 Key 不存在")
}

func (s *Service) ListAPIKeyGroups(ctx context.Context, channelID uint) ([]connector.APIKeyGroup, error) {
	c, resolved, conn, session, err := s.prepareConnectorCall(ctx, channelID)
	if err != nil {
		return nil, err
	}
	groups, err := conn.ListAPIKeyGroups(ctx, resolved, session)
	if err != nil {
		return nil, err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	return groups, nil
}

func (s *Service) CreateAPIKey(ctx context.Context, channelID uint, req connector.APIKeyCreateRequest) (*connector.APIKey, error) {
	c, resolved, conn, session, err := s.prepareConnectorCall(ctx, channelID)
	if err != nil {
		return nil, err
	}
	key, err := conn.CreateAPIKey(ctx, resolved, session, req)
	if err != nil {
		return nil, err
	}
	if key != nil {
		s.observeNativeKey(ctx, c, key, key.Key, "create")
	}
	_ = s.Channels.SetLastError(c.ID, "")
	s.publish(ctx, eventbus.Event{
		Type:          "channel.api_key.created",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Visibility:    eventbus.VisibilityAdmin,
		Summary:       "渠道 API Key 已创建",
		Data:          apiKeyEventData(c.ID, key),
	})
	return key, nil
}

func (s *Service) UpdateAPIKey(ctx context.Context, channelID uint, keyID int64, req connector.APIKeyUpdateRequest) (*connector.APIKey, error) {
	unlock := storage.LockProbeKeyAccount(channelID)
	defer unlock()
	useLock := s.apiKeyUseLock(apiKeyCacheID{ChannelID: channelID, KeyID: keyID})
	useLock.Lock()
	defer useLock.Unlock()
	c, resolved, conn, session, err := s.prepareConnectorCall(ctx, channelID)
	if err != nil {
		return nil, err
	}
	previous := s.NativeAPIKeyMetadata(c, keyID)
	if previous == nil && (req.Group != nil || req.GroupID != nil) {
		previous, err = s.FindAPIKey(ctx, channelID, keyID)
		if err != nil {
			return nil, errors.New("无法核对密钥原分组，尚未更新上游")
		}
	}
	key, err := conn.UpdateAPIKey(ctx, resolved, session, keyID, req)
	if err != nil {
		return nil, err
	}
	s.InvalidateAPIKey(c.ID, keyID)
	changesIdentity := (req.Group != nil && (previous == nil || previous.Group != *req.Group)) || (req.GroupID != nil && (previous == nil || previous.GroupID == nil || *previous.GroupID != *req.GroupID)) || (req.Status != nil && *req.Status != "active" && *req.Status != "enabled" && *req.Status != "1")
	if req.ExpiredTime != nil && *req.ExpiredTime > 0 && *req.ExpiredTime <= time.Now().Unix() {
		changesIdentity = true
	}
	if req.ExpiresAt != nil {
		if expires, parseErr := time.Parse(time.RFC3339, *req.ExpiresAt); parseErr == nil && !expires.After(time.Now()) {
			changesIdentity = true
		}
	}
	if changesIdentity {
		if lifecycleErr := s.Channels.ProbeKeyLifecycle().MarkProbeKeyInvalid(c.ID, keyID, "invalid"); lifecycleErr != nil {
			return key, errors.New("上游密钥已更新，探测计划状态保存失败，请核对后再操作")
		}
	}
	_ = s.Channels.SetLastError(c.ID, "")
	s.publish(ctx, eventbus.Event{
		Type:          "channel.api_key.updated",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Visibility:    eventbus.VisibilityAdmin,
		Summary:       "渠道 API Key 已更新",
		Data:          apiKeyEventData(c.ID, key),
	})
	return key, nil
}

func (s *Service) DeleteAPIKey(ctx context.Context, channelID uint, keyID int64) error {
	unlock := storage.LockProbeKeyAccount(channelID)
	defer unlock()
	useLock := s.apiKeyUseLock(apiKeyCacheID{ChannelID: channelID, KeyID: keyID})
	useLock.Lock()
	defer useLock.Unlock()
	inUse, err := s.Channels.ProbeKeyLifecycle().HasProbePlanReferences(channelID, keyID)
	if err != nil {
		return err
	}
	if inUse {
		return errors.New("该密钥仍被探测计划引用，请先解除计划引用")
	}
	c, resolved, conn, session, err := s.prepareConnectorCall(ctx, channelID)
	if err != nil {
		return err
	}
	if err := conn.DeleteAPIKey(ctx, resolved, session, keyID); err != nil {
		return err
	}
	s.InvalidateAPIKey(c.ID, keyID)
	if lifecycleErr := s.Channels.ProbeKeyLifecycle().MarkProbeKeyInvalid(c.ID, keyID, "deleted"); lifecycleErr != nil {
		return errors.New("上游密钥已删除，探测密钥状态保存失败，请核对后再操作")
	}
	_ = s.Channels.SetLastError(c.ID, "")
	s.publish(ctx, eventbus.Event{
		Type:          "channel.api_key.deleted",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Visibility:    eventbus.VisibilityAdmin,
		Summary:       "渠道 API Key 已删除",
		Data:          map[string]any{"channel_id": c.ID, "key_id": keyID},
	})
	return nil
}

func (s *Service) RevealAPIKey(ctx context.Context, channelID uint, keyID int64) (string, error) {
	c, resolved, conn, session, err := s.prepareConnectorCall(ctx, channelID)
	if err != nil {
		return "", err
	}
	cacheID := apiKeyCacheID{ChannelID: channelID, KeyID: keyID}
	lock := s.apiKeyLock(cacheID)
	lock.Lock()
	defer lock.Unlock()
	key, _, err := s.revealAndCacheAPIKey(ctx, c, resolved, conn, session, cacheID)
	if err != nil {
		return "", err
	}
	_ = s.Channels.SetLastError(c.ID, "")
	s.publish(ctx, eventbus.Event{
		Type:          "channel.api_key.revealed",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   fmt.Sprint(c.ID),
		Severity:      eventbus.SeverityWarning,
		Visibility:    eventbus.VisibilityAdmin,
		Summary:       "渠道 API Key 明文已查看",
		Data:          map[string]any{"channel_id": c.ID, "key_id": keyID},
	})
	return key, nil
}

func apiKeyEventData(channelID uint, key *connector.APIKey) map[string]any {
	data := map[string]any{"channel_id": channelID}
	if key == nil {
		return data
	}
	data["key_id"] = key.ID
	data["name"] = key.Name
	data["status"] = key.Status
	data["group_id"] = key.GroupID
	data["group_name"] = key.GroupName
	if data["group_name"] == "" {
		data["group_name"] = key.Group
	}
	return data
}

func (s *Service) GetMarginUsage(ctx context.Context, channelID uint, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
	_, resolved, conn, session, err := s.prepareConnectorCall(ctx, channelID)
	if err != nil {
		return nil, err
	}
	provider, ok := conn.(connector.MarginUsageProvider)
	if !ok {
		return nil, errors.New("当前上游不支持毛利用量采集")
	}
	return provider.GetMarginUsage(ctx, resolved, session, query)
}

func (s *Service) prepareConnectorCall(ctx context.Context, channelID uint) (*storage.Channel, *connector.Channel, connector.Connector, *connector.AuthSession, error) {
	c, err := s.Channels.FindByID(channelID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	conn, err := connector.For(connector.ChannelType(c.Type))
	if err != nil {
		return nil, nil, nil, nil, err
	}
	resolved, session, err := s.openConnectorSession(ctx, c, conn)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return c, resolved, conn, session, nil
}

func (s *Service) openConnectorSession(ctx context.Context, c *storage.Channel, conn connector.Connector) (*connector.Channel, *connector.AuthSession, error) {
	resolved, err := s.Resolve(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	s.applyHTTPConfig(conn)
	applyProxy(conn, resolved)
	session, err := s.EnsureSession(ctx, c, resolved, conn)
	return resolved, session, err
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

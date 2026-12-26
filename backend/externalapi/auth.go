package externalapi

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

const (
	tokenPrefix = "uoe_"

	ScopeEventsSubscribe          = "events:subscribe"
	ScopeChannelsRead             = "channels:read"
	ScopeChannelsManage           = "channels:manage"
	ScopeChannelsOperate          = "channels:operate"
	ScopeChannelsCredentialsRead  = "channels:credentials:read"
	ScopeChannelsCredentialsWrite = "channels:credentials:write"
	ScopeChannelsKeysManage       = "channels:keys:manage"
	ScopeDownstreamRead           = "downstream:read"
	ScopeDownstreamManage         = "downstream:manage"
	ScopeBindingsManage           = "bindings:manage"
	ScopeRatesRead                = "rates:read"
	ScopeHealthRead               = "health:read"
	ScopeHealthManage             = "health:manage"
	ScopeHealthOperate            = "health:operate"
	ScopeStrategyRead             = "strategy:read"
	ScopeStrategyManage           = "strategy:manage"
	ScopeStrategyExecute          = "strategy:execute"
	ScopeNotificationsRead        = "notifications:read"
	ScopeNotificationsManage      = "notifications:manage"
	ScopeCaptchaManage            = "captcha:manage"
	ScopeMarginsRead              = "margins:read"
	ScopeMarginsOperate           = "margins:operate"
	ScopeDashboardRead            = "dashboard:read"
	ScopeLogsRead                 = "logs:read"
	ScopeSettingsRead             = "settings:read"
	ScopeSettingsManage           = "settings:manage"
)

type ScopeDefinition struct {
	Scope       string `json:"scope"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

var supportedScopes = []ScopeDefinition{
	{Scope: ScopeEventsSubscribe, Name: "事件订阅", Description: "通过 WebSocket 订阅事件"},
	{Scope: ScopeChannelsRead, Name: "渠道只读", Description: "读取渠道配置和运行状态"},
	{Scope: ScopeChannelsManage, Name: "渠道管理", Description: "创建、修改、删除和启停渠道"},
	{Scope: ScopeChannelsOperate, Name: "渠道操作", Description: "执行登录测试、同步、刷新、兑换、充值和订阅"},
	{Scope: ScopeChannelsCredentialsRead, Name: "渠道凭据只读", Description: "读取渠道 API Key 元数据"},
	{Scope: ScopeChannelsCredentialsWrite, Name: "渠道凭据明文", Description: "配合密钥管理权限一次性揭示明文"},
	{Scope: ScopeChannelsKeysManage, Name: "上游密钥管理", Description: "预览及确认创建、修改、轮换和删除所有上游账号的密钥，不含明文返回"},
	{Scope: ScopeDownstreamRead, Name: "下游只读", Description: "读取下游实例和渠道绑定信息"},
	{Scope: ScopeDownstreamManage, Name: "下游管理", Description: "修改或删除下游配置"},
	{Scope: ScopeBindingsManage, Name: "绑定管理", Description: "创建、修改和删除上下游渠道绑定"},
	{Scope: ScopeRatesRead, Name: "倍率只读", Description: "读取倍率分组和倍率变化历史"},
	{Scope: ScopeHealthRead, Name: "健康只读", Description: "读取渠道健康概览、趋势和探测消费"},
	{Scope: ScopeHealthManage, Name: "健康管理", Description: "查询上游探测来源，管理健康监控目标、设置和探测计划"},
	{Scope: ScopeHealthOperate, Name: "健康操作", Description: "立即执行健康采集和探测用量采集"},
	{Scope: ScopeStrategyRead, Name: "策略只读", Description: "读取策略、计划和执行记录"},
	{Scope: ScopeStrategyManage, Name: "策略管理", Description: "修改策略并审批或拒绝计划"},
	{Scope: ScopeStrategyExecute, Name: "策略执行", Description: "执行策略计划或单个动作"},
	{Scope: ScopeNotificationsRead, Name: "通知只读", Description: "读取通知日志和渠道元数据"},
	{Scope: ScopeNotificationsManage, Name: "通知管理", Description: "管理通知渠道并执行测试"},
	{Scope: ScopeCaptchaManage, Name: "验证码管理", Description: "管理验证码服务配置和余额刷新"},
	{Scope: ScopeMarginsRead, Name: "毛利只读", Description: "读取毛利汇总、趋势和明细"},
	{Scope: ScopeMarginsOperate, Name: "毛利操作", Description: "刷新或清算毛利数据"},
	{Scope: ScopeDashboardRead, Name: "仪表盘只读", Description: "读取仪表盘汇总和趋势"},
	{Scope: ScopeLogsRead, Name: "日志只读", Description: "读取监控日志"},
	{Scope: ScopeSettingsRead, Name: "设置只读", Description: "读取脱敏后的运行设置"},
	{Scope: ScopeSettingsManage, Name: "设置管理", Description: "修改允许外部管理的运行设置"},
}

// DefaultScopes 是新建凭据在未明确指定权限时获得的最小权限集合。
// 写权限必须由调用方显式选择，避免新增 scope 后旧的创建流程意外提权。
var defaultScopes = []string{ScopeEventsSubscribe, ScopeChannelsRead, ScopeDownstreamRead, ScopeRatesRead, ScopeHealthRead, ScopeStrategyRead, ScopeMarginsRead, ScopeDashboardRead, ScopeLogsRead, ScopeNotificationsRead, ScopeSettingsRead}

func ScopeDefinitions() []ScopeDefinition {
	return append([]ScopeDefinition(nil), supportedScopes...)
}

func SupportedScopes() []string {
	out := make([]string, 0, len(supportedScopes))
	for _, item := range supportedScopes {
		out = append(out, item.Scope)
	}
	return out
}

func DefaultScopes() []string {
	return append([]string(nil), defaultScopes...)
}

func isSupportedScope(scope string) bool {
	for _, item := range supportedScopes {
		if item.Scope == scope {
			return true
		}
	}
	return false
}

var ErrUnauthorized = errors.New("invalid external API credential")

type ClientPermissions struct {
	Scopes []string
}

func HasScope(permissions ClientPermissions, scope string) bool {
	for _, value := range permissions.Scopes {
		if value == scope {
			return true
		}
	}
	return false
}

type AuthorizedClient struct {
	Client      *storage.ExternalAPIClient
	Permissions ClientPermissions
}

type ClientCredential struct {
	Client storage.ExternalAPIClient
	APIKey string
}

type ClientInput struct {
	Name    string
	Enabled bool
	Scopes  []string
	// Deprecated: retained for source compatibility; client-level filters are ignored.
	EventTypes []string
	// Deprecated: retained for source compatibility; client-level filters are ignored.
	Sources []string
	// Deprecated: retained for source compatibility; client-level filters are ignored.
	Severities     []string
	MaxConnections int
	ExpiresAt      *time.Time
}

type Authenticator struct {
	repo    *storage.ExternalAPIClients
	catalog *Catalog
}

func NewAuthenticator(repo *storage.ExternalAPIClients, catalog *Catalog) *Authenticator {
	if catalog == nil {
		catalog = DefaultCatalog()
	}
	return &Authenticator{repo: repo, catalog: catalog}
}

func (a *Authenticator) Create(input ClientInput) (*ClientCredential, error) {
	if a.repo == nil {
		return nil, errors.New("external API client store is disabled")
	}
	input = normalizeClientInput(input)
	if err := a.validateInput(input); err != nil {
		return nil, err
	}
	keyID, secret, err := generateCredentialParts()
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256([]byte(secret))
	item := storage.ExternalAPIClient{
		Name:           strings.TrimSpace(input.Name),
		KeyID:          keyID,
		SecretHash:     hex.EncodeToString(hash[:]),
		Enabled:        input.Enabled,
		ScopesJSON:     encodeStrings(input.Scopes),
		MaxConnections: input.MaxConnections,
		ExpiresAt:      input.ExpiresAt,
	}
	if err := a.repo.Create(&item); err != nil {
		return nil, err
	}
	return &ClientCredential{Client: item, APIKey: formatToken(keyID, secret)}, nil
}

func (a *Authenticator) Update(item *storage.ExternalAPIClient, input ClientInput) error {
	input = normalizeClientInput(input)
	if err := a.validateInput(input); err != nil {
		return err
	}
	item.Name = strings.TrimSpace(input.Name)
	item.Enabled = input.Enabled
	item.ScopesJSON = encodeStrings(input.Scopes)
	item.MaxConnections = input.MaxConnections
	item.ExpiresAt = input.ExpiresAt
	if input.Enabled {
		item.RevokedAt = nil
	}
	return a.repo.Save(item)
}

func (a *Authenticator) Rotate(item *storage.ExternalAPIClient) (string, error) {
	_, secret, err := generateCredentialParts()
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256([]byte(secret))
	item.SecretHash = hex.EncodeToString(hash[:])
	item.Enabled = true
	item.RevokedAt = nil
	if err := a.repo.Save(item); err != nil {
		return "", err
	}
	return formatToken(item.KeyID, secret), nil
}

func (a *Authenticator) Authenticate(authorization string) (*AuthorizedClient, error) {
	keyID, secret, err := parseAuthorization(authorization)
	if err != nil || a.repo == nil {
		return nil, ErrUnauthorized
	}
	item, err := a.repo.FindByKeyID(keyID)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrUnauthorized
		}
		return nil, err
	}
	if !item.Enabled || item.RevokedAt != nil || (item.ExpiresAt != nil && !item.ExpiresAt.After(time.Now())) {
		return nil, ErrUnauthorized
	}
	expected, err := hex.DecodeString(item.SecretHash)
	if err != nil {
		return nil, ErrUnauthorized
	}
	actual := sha256.Sum256([]byte(secret))
	if len(expected) != len(actual) || subtle.ConstantTimeCompare(expected, actual[:]) != 1 {
		return nil, ErrUnauthorized
	}
	permissions, err := PermissionsFromRecord(item)
	if err != nil {
		return nil, ErrUnauthorized
	}
	now := time.Now()
	_ = a.repo.UpdateLastUsed(item.ID, now)
	item.LastUsedAt = &now
	return &AuthorizedClient{Client: item, Permissions: permissions}, nil
}

func (a *Authenticator) ClientActive(id uint) bool {
	if a.repo == nil {
		return false
	}
	item, err := a.repo.Find(id)
	if err != nil || !item.Enabled || item.RevokedAt != nil {
		return false
	}
	return item.ExpiresAt == nil || item.ExpiresAt.After(time.Now())
}

func (a *Authenticator) validateInput(input ClientInput) error {
	if strings.TrimSpace(input.Name) == "" {
		return errors.New("name is required")
	}
	if input.MaxConnections < 1 || input.MaxConnections > 100 {
		return errors.New("max_connections 必须在 1 到 100 之间")
	}
	for _, scope := range input.Scopes {
		if !isSupportedScope(scope) {
			return fmt.Errorf("不支持的 scope: %s", scope)
		}
	}
	return nil
}

func normalizeClientInput(input ClientInput) ClientInput {
	input.Name = strings.TrimSpace(input.Name)
	input.Scopes = uniqueStrings(input.Scopes)
	if len(input.Scopes) == 0 {
		input.Scopes = DefaultScopes()
	}
	if input.MaxConnections <= 0 {
		input.MaxConnections = 1
	}
	return input
}

func PermissionsFromRecord(item *storage.ExternalAPIClient) (ClientPermissions, error) {
	var permissions ClientPermissions
	var err error
	if permissions.Scopes, err = decodeStrings(item.ScopesJSON); err != nil {
		return permissions, err
	}
	return permissions, nil
}

func generateCredentialParts() (string, string, error) {
	var keyBytes [8]byte
	var secretBytes [32]byte
	if _, err := rand.Read(keyBytes[:]); err != nil {
		return "", "", err
	}
	if _, err := rand.Read(secretBytes[:]); err != nil {
		return "", "", err
	}
	return hex.EncodeToString(keyBytes[:]),
		base64.RawURLEncoding.EncodeToString(secretBytes[:]),
		nil
}

func formatToken(keyID, secret string) string {
	return tokenPrefix + keyID + "_" + secret
}

func parseAuthorization(value string) (string, string, error) {
	fields := strings.Fields(value)
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return "", "", ErrUnauthorized
	}
	token := fields[1]
	if !strings.HasPrefix(token, tokenPrefix) {
		return "", "", ErrUnauthorized
	}
	parts := strings.SplitN(strings.TrimPrefix(token, tokenPrefix), "_", 2)
	if len(parts) != 2 || len(parts[0]) != 16 || parts[1] == "" {
		return "", "", ErrUnauthorized
	}
	return parts[0], parts[1], nil
}

func encodeStrings(values []string) string {
	body, _ := json.Marshal(uniqueStrings(values))
	return string(body)
}

func decodeStrings(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return []string{}, nil
	}
	var values []string
	if err := json.Unmarshal([]byte(raw), &values); err != nil {
		return nil, err
	}
	return uniqueStrings(values), nil
}

func uniqueStrings(values []string) []string {
	result := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

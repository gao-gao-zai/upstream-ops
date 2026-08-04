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

	ScopeEventsSubscribe = "events:subscribe"
	ScopeDownstreamRead  = "downstream:read"
	ScopeRatesRead       = "rates:read"
	ScopeHealthRead      = "health:read"
)

type ScopeDefinition struct {
	Scope       string `json:"scope"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

var supportedScopes = []ScopeDefinition{
	{Scope: ScopeEventsSubscribe, Name: "事件订阅", Description: "通过 WebSocket 订阅事件"},
	{Scope: ScopeDownstreamRead, Name: "下游只读", Description: "读取下游实例和渠道绑定信息"},
	{Scope: ScopeRatesRead, Name: "倍率只读", Description: "读取倍率分组和倍率变化历史"},
	{Scope: ScopeHealthRead, Name: "健康只读", Description: "读取渠道健康概览、趋势和探测消费"},
}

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
		input.Scopes = SupportedScopes()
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

package channel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/egress"
	"github.com/bejix/upstream-ops/backend/storage"
)

// AgentBalanceState hashes configuration and existing credential state without
// logging, refreshing, checking authentication or contacting the supplier.
func (s *Service) AgentBalanceState(ctx context.Context, c *storage.Channel) (string, string, error) {
	proxy := ""
	if c.ProxyEnabled {
		var err error
		proxy, err = s.proxyURL()
		if err != nil {
			return "", "", err
		}
	}
	session, err := s.AuthSessions.FindByChannel(c.ID)
	if err != nil {
		return "", "", err
	}
	if _, err := s.agentExistingBalanceSession(c, session); err != nil {
		return "", "", err
	}
	accountVersion, credentialVersion := storage.AgentBalanceVersions(c, session)
	raw, _ := json.Marshal([]string{accountVersion, proxy})
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), credentialVersion, nil
}

// AgentReadBalance is deliberately separate from monitor.RefreshBalance and
// generic connectors: only the fixed GET paths below can run. No redirect,
// transport replay, login, token refresh, cost collection or notification exists.
func (s *Service) AgentReadBalance(ctx context.Context, c *storage.Channel) (*connector.BalanceResult, error) {
	if c.Type != storage.ChannelTypeNewAPI && c.Type != storage.ChannelTypeSub2API {
		return nil, errors.New("unsupported_provider")
	}
	saved, err := s.AuthSessions.FindByChannel(c.ID)
	if err != nil {
		return nil, errors.New("existing_credentials_unavailable")
	}
	session, err := s.agentExistingBalanceSession(c, saved)
	if err != nil {
		return nil, err
	}
	endpoint, err := url.Parse(c.SiteURL)
	if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || endpoint.Scheme != "https" && endpoint.Scheme != "http" {
		return nil, errors.New("invalid_supplier_endpoint")
	}
	transport := &http.Transport{DisableKeepAlives: true, ResponseHeaderTimeout: 20 * time.Second, TLSHandshakeTimeout: 5 * time.Second}
	defer transport.CloseIdleConnections()
	proxyHost := ""
	if c.ProxyEnabled {
		proxy, proxyErr := s.proxyURL()
		if proxyErr != nil {
			return nil, errors.New("invalid_proxy")
		}
		parsed, parseErr := url.Parse(proxy)
		if parseErr != nil {
			return nil, errors.New("invalid_proxy")
		}
		transport.Proxy = http.ProxyURL(parsed)
		proxyHost = parsed.Hostname()
	}
	client := &http.Client{Transport: healthProbeGuard().WrapTransport(transport, proxyHost), Timeout: 30 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	site := strings.TrimRight(c.SiteURL, "/")
	get := func(path string, authenticated bool) (json.RawMessage, error) {
		if err := egress.CheckClusterLease(ctx); err != nil {
			return nil, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, site+path, nil)
		if err != nil {
			return nil, err
		}
		request.Header.Set("Accept", "application/json")
		request.Header.Set("User-Agent", "upstream-ops/agent-balance")
		if authenticated {
			if session.AccessToken != "" {
				request.Header.Set("Authorization", "Bearer "+session.AccessToken)
			}
			if session.Cookie != "" {
				request.Header.Set("Cookie", session.Cookie)
			}
			if c.Type == storage.ChannelTypeNewAPI {
				request.Header.Set("New-Api-User", session.UserID)
			}
		}
		response, err := client.Do(request)
		if err != nil {
			return nil, errors.New("supplier_request_failed")
		}
		defer response.Body.Close()
		if response.StatusCode < 200 || response.StatusCode >= 300 {
			return nil, errors.New("supplier_response_rejected")
		}
		body, err := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
		if err != nil || len(body) > 1<<20 {
			return nil, errors.New("supplier_response_invalid")
		}
		var envelope struct {
			Success *bool           `json:"success"`
			Code    *int            `json:"code"`
			Data    json.RawMessage `json:"data"`
		}
		if json.Unmarshal(body, &envelope) != nil || c.Type == storage.ChannelTypeNewAPI && (envelope.Success == nil || !*envelope.Success) || c.Type == storage.ChannelTypeSub2API && (envelope.Code == nil || *envelope.Code != 0) {
			return nil, errors.New("supplier_response_invalid")
		}
		return envelope.Data, nil
	}
	var value float64
	multiplier := c.RechargeMultiplier
	if c.Type == storage.ChannelTypeNewAPI {
		status, err := get("/api/status", false)
		if err != nil {
			return nil, err
		}
		var metadata struct {
			QuotaPerUnit *float64 `json:"quota_per_unit"`
		}
		if json.Unmarshal(status, &metadata) != nil || metadata.QuotaPerUnit == nil || *metadata.QuotaPerUnit <= 0 || math.IsNaN(*metadata.QuotaPerUnit) || math.IsInf(*metadata.QuotaPerUnit, 0) {
			return nil, errors.New("supplier_unit_unknown")
		}
		body, err := get("/api/user/self", true)
		if err != nil {
			return nil, err
		}
		var account struct {
			Quota *float64 `json:"quota"`
		}
		if json.Unmarshal(body, &account) != nil || account.Quota == nil {
			return nil, errors.New("supplier_response_invalid")
		}
		value = math.Round(*account.Quota / *metadata.QuotaPerUnit * 10000) / 10000
	} else {
		body, err := get("/api/v1/auth/me", true)
		if err != nil {
			return nil, err
		}
		var account struct {
			Balance *float64 `json:"balance"`
		}
		if json.Unmarshal(body, &account) != nil || account.Balance == nil {
			return nil, errors.New("supplier_response_invalid")
		}
		value = *account.Balance
		if multiplier == nil || *multiplier <= 0 {
			metadata, err := get("/api/v1/payment/checkout-info", true)
			if err != nil {
				return nil, err
			}
			var checkout struct {
				Multiplier *float64 `json:"balance_recharge_multiplier"`
			}
			if json.Unmarshal(metadata, &checkout) != nil || checkout.Multiplier == nil || *checkout.Multiplier <= 0 || math.IsNaN(*checkout.Multiplier) || math.IsInf(*checkout.Multiplier, 0) {
				return nil, errors.New("supplier_unit_unknown")
			}
			multiplier = checkout.Multiplier
		}
	}
	value = connector.ApplyRechargeMultiplier(value, multiplier, c.RechargeMultiplierMode)
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil, errors.New("supplier_response_invalid")
	}
	return &connector.BalanceResult{Balance: value, SampledAt: time.Now().UTC()}, nil
}

func (s *Service) agentExistingBalanceSession(c *storage.Channel, saved *storage.AuthSession) (*connector.AuthSession, error) {
	var session *connector.AuthSession
	var err error
	switch c.CredentialMode {
	case storage.CredentialModeToken:
		session, err = s.buildSessionFromToken(c)
	case storage.CredentialModePassword:
		if saved == nil || saved.ExpiresAt == nil || !saved.ExpiresAt.After(time.Now()) {
			return nil, errors.New("existing_credentials_expired")
		}
		session, err = s.decryptSession(saved)
	default:
		return nil, errors.New("existing_credentials_unavailable")
	}
	if err != nil || session == nil || session.AccessToken == "" && session.Cookie == "" || c.Type == storage.ChannelTypeNewAPI && session.UserID == "" {
		return nil, errors.New("existing_credentials_unavailable")
	}
	session.RefreshToken = ""
	return session, nil
}

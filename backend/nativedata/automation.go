package nativedata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

type PricingLimit struct {
	MaxRaisePct float64 `json:"max_raise_pct"`
	MaxLowerPct float64 `json:"max_lower_pct"`
}
type AutomationPolicy struct {
	Enabled       bool                    `json:"enabled"`
	PolicyID      uint                    `json:"policy_id"`
	PolicyVersion int                     `json:"policy_version"`
	PolicyHash    string                  `json:"policy_hash"`
	NeverExpires  bool                    `json:"never_expires,omitempty"`
	Limits        map[string]PricingLimit `json:"limits,omitempty"`
}
type AutomationStatus struct {
	AutomationPolicy
	Configured           bool   `json:"configured"`
	Actor                string `json:"actor"`
	ExpiresAt            int64  `json:"expires_at"`
	SupportsNeverExpires bool   `json:"supports_never_expires"`
}
type AutomationController interface {
	AutomationStatus(context.Context) (*AutomationStatus, error)
	ConfigureAutomation(context.Context, []byte) (*AutomationStatus, error)
	ApplyAutomation(context.Context, AutomationPolicy, string, []byte, bool) (*ControlResult, error)
}
type PricingAutomationController interface {
	PricingAutomationStatus(context.Context) (*AutomationStatus, error)
	ConfigurePricingAutomation(context.Context, []byte) (*AutomationStatus, error)
}
type automationCommandContext struct {
	Pricing  bool
	Policy   AutomationPolicy
	Actor    string
	Recovery bool
}
type automationContextKey struct{}

func WithAutomation(ctx context.Context, policy AutomationPolicy, actor string, recovery bool) context.Context {
	return context.WithValue(ctx, automationContextKey{}, automationCommandContext{Policy: policy, Actor: actor, Recovery: recovery})
}

func WithPricingAutomation(ctx context.Context, policy AutomationPolicy, actor string, recovery bool) context.Context {
	return context.WithValue(ctx, automationContextKey{}, automationCommandContext{Policy: policy, Actor: actor, Recovery: recovery, Pricing: true})
}
func IsPricingAutomation(ctx context.Context) bool {
	value, _ := ctx.Value(automationContextKey{}).(automationCommandContext)
	return value.Pricing
}
func (c *Client) PricingAutomationStatus(ctx context.Context) (*AutomationStatus, error) {
	var value AutomationStatus
	err := c.read(ctx, "pricing-automation", nil, &value)
	return &value, err
}
func (c *Client) AutomationStatus(ctx context.Context) (*AutomationStatus, error) {
	var value AutomationStatus
	err := c.read(ctx, "automation", nil, &value)
	return &value, err
}
func (c *Client) ConfigurePricingAutomation(ctx context.Context, body []byte) (*AutomationStatus, error) {
	return c.configureAutomation(ctx, body, "pricing-automation")
}
func (c *Client) ConfigureAutomation(ctx context.Context, body []byte) (*AutomationStatus, error) {
	return c.configureAutomation(ctx, body, "automation")
}
func (c *Client) configureAutomation(ctx context.Context, body []byte, path string) (*AutomationStatus, error) {
	grant, _ := ctx.Value(controlGrantKey{}).(string)
	if len(grant) != 43 || len(body) == 0 || len(body) > 32768 {
		return nil, errors.New("自动策略授权需要本次安全验证")
	}
	var value AutomationStatus
	err := c.automationRequest(ctx, http.MethodPatch, path, body, c.capability, grant, &value)
	return &value, err
}
func (c *Client) ApplyAutomation(ctx context.Context, policy AutomationPolicy, actor string, body []byte, recovery bool) (*ControlResult, error) {
	return c.applyAutomation(ctx, policy, actor, body, recovery, "automation/control")
}
func (c *Client) applyAutomation(ctx context.Context, policy AutomationPolicy, actor string, body []byte, recovery bool, path string) (*ControlResult, error) {
	if len(c.automationCapability) != 43 {
		return nil, errors.New("宿主机尚未开放自动策略授权")
	}
	input := struct {
		PolicyID      uint   `json:"policy_id"`
		PolicyVersion int    `json:"policy_version"`
		PolicyHash    string `json:"policy_hash"`
		Actor         string `json:"actor"`
		Body          string `json:"body"`
		Recovery      bool   `json:"recovery"`
	}{policy.PolicyID, policy.PolicyVersion, policy.PolicyHash, actor, string(body), recovery}
	encoded, err := json.Marshal(input)
	if err != nil || len(encoded) > 65536 {
		return nil, errors.New("自动策略命令过大")
	}
	var value ControlResult
	err = c.automationRequest(ctx, http.MethodPost, path, encoded, c.automationCapability, "", &value)
	return &value, err
}
func (c *Client) automationRequest(ctx context.Context, method, path string, body []byte, capability, grant string, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, "http://native"+Prefix+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+capability)
	if grant != "" {
		req.Header.Set(ControlHeader, grant)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return errors.New("自动策略结果尚未确认")
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, MaxResponseBytes+1))
	if res.StatusCode == 403 {
		return errors.New("自动策略授权已撤销、过期或策略已修改，请重新确认授权")
	}
	if res.StatusCode != 200 || err != nil || len(data) > MaxResponseBytes || json.Unmarshal(data, out) != nil {
		return errors.New("自动策略结果尚未确认，请核对执行记录")
	}
	return nil
}

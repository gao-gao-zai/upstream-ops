package nativedata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

const ControlHeader = "X-NewAPI-UpstreamOps-Control"

type controlGrantKey struct{}

func WithControlGrant(ctx context.Context, grant string) context.Context {
	return context.WithValue(ctx, controlGrantKey{}, grant)
}

type ControlChannel struct {
	ID                   int64   `json:"id"`
	Status               int     `json:"status"`
	Priority             *int64  `json:"priority"`
	Weight               *uint64 `json:"weight"`
	Version              string  `json:"version"`
	ConfigurationVersion string  `json:"configuration_version"`
}
type ControlPatch struct {
	ID              int64   `json:"id"`
	ExpectedVersion string  `json:"expected_version"`
	Priority        *int64  `json:"priority,omitempty"`
	Weight          *uint64 `json:"weight,omitempty"`
}
type ControlCommand struct {
	CommandID   string           `json:"command_id"`
	Channels    []ControlPatch   `json:"channels"`
	GroupRatios *GroupRatioPatch `json:"group_ratios,omitempty"`
}

type StrategyOverrideCommand struct {
	Command json.RawMessage `json:"command"`
	Reason  string          `json:"reason"`
}
type ControlResult struct {
	CommandID     string           `json:"command_id"`
	Committed     bool             `json:"committed"`
	CacheSynced   bool             `json:"cache_synced"`
	Verified      bool             `json:"verified"`
	Current       []ControlChannel `json:"current"`
	CurrentRatios *GroupRatioState `json:"current_ratios,omitempty"`
	Result        struct {
		Revision int64            `json:"revision"`
		Channels []ControlChannel `json:"channels"`
		Replayed bool             `json:"replayed"`
	} `json:"result"`
}
type ChannelController interface {
	ChannelControls(context.Context) ([]ControlChannel, error)
	ApplyChannelControls(context.Context, []byte) (*ControlResult, error)
}

type StrategyPricingController interface {
	ApplyStrategyPricingControls(context.Context, []byte) (*ControlResult, error)
}

func (c *Client) ApplyStrategyPricingControls(ctx context.Context, body []byte) (*ControlResult, error) {
	if automatic, ok := ctx.Value(automationContextKey{}).(automationCommandContext); ok {
		if !automatic.Pricing {
			return nil, errors.New("自动路由授权不包含调价")
		}
		return c.applyAutomation(ctx, automatic.Policy, automatic.Actor, body, automatic.Recovery, "pricing-automation/control")
	}
	grant, _ := ctx.Value(controlGrantKey{}).(string)
	if len(grant) != 43 || len(body) == 0 || len(body) > 65536 {
		return nil, errors.New("策略调价缺少本次安全验证授权")
	}
	var result ControlResult
	if err := c.automationRequest(ctx, http.MethodPatch, "control/strategy-pricing", body, c.capability, grant, &result); err != nil {
		return nil, errors.New("策略调价被拒绝或回执尚未确认，请恢复原命令")
	}
	if result.CommandID == "" {
		return nil, errors.New("策略调价回执无效")
	}
	return &result, nil
}

func (c *Client) ChannelControls(ctx context.Context) ([]ControlChannel, error) {
	var out []ControlChannel
	err := c.read(ctx, "control/state", nil, &out)
	return out, err
}
func (c *Client) ApplyChannelControls(ctx context.Context, body []byte) (*ControlResult, error) {
	if automatic, ok := ctx.Value(automationContextKey{}).(automationCommandContext); ok {
		return c.ApplyAutomation(ctx, automatic.Policy, automatic.Actor, body, automatic.Recovery)
	}
	grant, _ := ctx.Value(controlGrantKey{}).(string)
	if len(grant) != 43 || len(body) == 0 || len(body) > 65536 {
		return nil, errors.New("本地控制缺少本次安全验证授权")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, "http://native"+Prefix+"control/state", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.capability)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(ControlHeader, grant)
	res, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("本地控制结果尚未确认，请使用相同命令重新安全验证并读回")
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, MaxResponseBytes+1))
	if err != nil || len(data) > MaxResponseBytes {
		return nil, errors.New("本地控制结果尚未确认")
	}
	switch res.StatusCode {
	case 412:
		return nil, errors.New("渠道已变更或停用，请刷新控制状态后重新确认")
	case 409:
		return nil, errors.New("命令 ID 已用于不同变更")
	case 403:
		return nil, errors.New("本地控制授权已过期、撤销或已使用，请重新安全验证")
	case 200:
	default:
		return nil, errors.New("本地控制不可用或变更被拒绝")
	}
	var out ControlResult
	if json.Unmarshal(data, &out) != nil || out.CommandID == "" {
		return nil, errors.New("本地控制返回无效")
	}
	return &out, nil
}

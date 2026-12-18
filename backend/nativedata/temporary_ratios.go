package nativedata

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

type TemporaryRatioLease struct {
	GroupName       string     `json:"group"`
	OriginalRatio   float64    `json:"original_ratio"`
	TemporaryRatio  float64    `json:"temporary_ratio"`
	MarginThreshold *float64   `json:"margin_threshold"`
	ExpiresAt       *time.Time `json:"expires_at"`
	Status          string     `json:"status"`
	EndReason       string     `json:"end_reason"`
	AppliedAt       time.Time  `json:"applied_at"`
	LastCheckedAt   *time.Time `json:"last_checked_at"`
	LastMarginRate  *float64   `json:"last_margin_rate"`
	EndedAt         *time.Time `json:"ended_at"`
	LeaseID         string     `json:"lease_id"`
	AuthorizedUntil time.Time  `json:"authorized_until"`
}
type TemporaryRatioResult struct {
	CommandID   string `json:"command_id"`
	Committed   bool   `json:"committed"`
	CacheSynced bool   `json:"cache_synced"`
	Verified    bool   `json:"verified"`
	Result      struct {
		Lease    *TemporaryRatioLease `json:"lease"`
		Replayed bool                 `json:"replayed"`
	} `json:"result"`
}
type TemporaryRatioController interface {
	TemporaryRatios(context.Context) ([]TemporaryRatioLease, error)
	ApplyTemporaryRatio(context.Context, []byte) (*TemporaryRatioResult, error)
	EvaluateTemporaryRatio(context.Context, string, string, *float64) (*TemporaryRatioResult, error)
}

func (c *Client) TemporaryRatios(ctx context.Context) ([]TemporaryRatioLease, error) {
	var values []TemporaryRatioLease
	err := c.read(ctx, "control/temporary-ratios", nil, &values)
	return values, err
}
func (c *Client) ApplyTemporaryRatio(ctx context.Context, body []byte) (*TemporaryRatioResult, error) {
	grant, _ := ctx.Value(controlGrantKey{}).(string)
	if len(grant) != 43 || len(body) == 0 || len(body) > 65536 {
		return nil, errors.New("临时倍率需要本次安全验证")
	}
	var value TemporaryRatioResult
	if err := c.automationRequest(ctx, http.MethodPatch, "control/temporary-ratios", body, c.capability, grant, &value); err != nil {
		return nil, errors.New("临时倍率结果尚未确认，请恢复同一命令")
	}
	return &value, nil
}
func (c *Client) EvaluateTemporaryRatio(ctx context.Context, group, leaseID string, margin *float64) (*TemporaryRatioResult, error) {
	if len(c.automationCapability) != 43 {
		return nil, errors.New("宿主机尚未开放临时倍率恢复")
	}
	body, err := json.Marshal(struct {
		Group      string   `json:"group"`
		LeaseID    string   `json:"lease_id"`
		MarginRate *float64 `json:"margin_rate,omitempty"`
	}{group, leaseID, margin})
	if err != nil {
		return nil, err
	}
	var value TemporaryRatioResult
	if err := c.automationRequest(ctx, http.MethodPost, "temporary-ratios/evaluate", body, c.automationCapability, "", &value); err != nil {
		return nil, errors.New("临时倍率恢复未确认，检查授权及宿主机记录")
	}
	return &value, nil
}

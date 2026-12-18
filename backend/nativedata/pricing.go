package nativedata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

type GroupRatioState struct {
	GroupRatios map[string]float64 `json:"group_ratios"`
	Version     string             `json:"version"`
}
type GroupRatioPatch struct {
	ExpectedVersion string             `json:"expected_version"`
	Values          map[string]float64 `json:"values"`
}
type GroupRatioCommand struct {
	CommandID   string          `json:"command_id"`
	GroupRatios GroupRatioPatch `json:"group_ratios"`
}
type GroupRatioResult struct {
	CommandID   string           `json:"command_id"`
	Committed   bool             `json:"committed"`
	CacheSynced bool             `json:"cache_synced"`
	Verified    bool             `json:"verified"`
	Current     *GroupRatioState `json:"current"`
	Result      struct {
		Replayed bool `json:"replayed"`
	} `json:"result"`
}
type GroupRatioController interface {
	GroupRatioControls(context.Context) (*GroupRatioState, error)
	ApplyGroupRatioControls(context.Context, []byte) (*GroupRatioResult, error)
}

func (c *Client) GroupRatioControls(ctx context.Context) (*GroupRatioState, error) {
	var value GroupRatioState
	err := c.read(ctx, "control/group-ratios", nil, &value)
	return &value, err
}

func (c *Client) ApplyGroupRatioControls(ctx context.Context, body []byte) (*GroupRatioResult, error) {
	grant, _ := ctx.Value(controlGrantKey{}).(string)
	if len(grant) != 43 || len(body) == 0 || len(body) > 65536 {
		return nil, errors.New("分组倍率调整缺少本次安全验证授权")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, "http://native"+Prefix+"control/group-ratios", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.capability)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(ControlHeader, grant)
	res, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("倍率结果尚未确认，请恢复同一条命令")
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, MaxResponseBytes+1))
	if err != nil || len(data) > MaxResponseBytes {
		return nil, errors.New("倍率结果尚未确认")
	}
	switch res.StatusCode {
	case 200:
	case 412:
		return nil, errors.New("分组倍率已变更，请重新读取后确认")
	case 409:
		return nil, errors.New("命令 ID 已用于不同的倍率调整")
	case 403:
		return nil, errors.New("倍率调整授权已失效，请重新安全验证")
	default:
		return nil, errors.New("倍率调整被拒绝或结果尚未确认")
	}
	var result GroupRatioResult
	if json.Unmarshal(data, &result) != nil || result.CommandID == "" {
		return nil, errors.New("倍率控制返回无效")
	}
	return &result, nil
}

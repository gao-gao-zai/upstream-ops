package downstream

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

type MarginLog struct {
	NativeCostAccountVersion string                        `json:"-"` // Required for cost-only supplier reads.
	NativeBinding            *storage.DownstreamKeyBinding `json:"-"`
	NativeCostIsolated       bool                          `json:"-"`
	NativeIdentityMissing    bool                          `json:"-"`
	NativeBillingBasis       string                        `json:"-"`
	NativeGroupRatio         *float64                      `json:"-"`
	NativeCoverageComplete   bool                          `json:"-"`
	NativeAuditBasis         string                        `json:"-"`
	NativeRechargeMultiplier *float64                      `json:"-"`
	NativeRechargeMode       string                        `json:"-"`
	ID                       int64
	UserID                   string
	CreatedAt                time.Time
	ChannelID                int64
	GroupName                string
	ModelName                string
	Quota                    float64
	PromptTokens             int64
	CompletionTokens         int64
	CacheTokens              int64
}

type MarginPricing struct {
	QuotaPerUnit float64
	GroupRatios  map[string]float64
}

func (s *Service) MarginPricing(ctx context.Context) (*MarginPricing, error) {
	if s.native != nil {
		if _, err := s.nativeItem(true); err != nil {
			return nil, err
		}
		pricing, err := s.native.Pricing(ctx)
		if err != nil {
			return nil, err
		}
		return &MarginPricing{QuotaPerUnit: pricing.QuotaPerUnit, GroupRatios: pricing.GroupRatios}, nil
	}
	item, token, err := s.credentials()
	if err != nil {
		return nil, err
	}
	statusBody, err := s.get(ctx, item.SiteURL+"/api/status", "", "")
	if err != nil {
		return nil, fmt.Errorf("读取下游毛利计费单位失败: %w", err)
	}
	var status struct {
		Data struct {
			QuotaPerUnit float64 `json:"quota_per_unit"`
		} `json:"data"`
	}
	if err := json.Unmarshal(statusBody, &status); err != nil {
		return nil, fmt.Errorf("解析下游毛利计费单位失败: %w", err)
	}
	if status.Data.QuotaPerUnit <= 0 {
		status.Data.QuotaPerUnit = 500000
	}
	pricingBody, err := s.get(ctx, item.SiteURL+"/api/pricing", item.UserID, token)
	if err != nil {
		return &MarginPricing{QuotaPerUnit: status.Data.QuotaPerUnit, GroupRatios: map[string]float64{}}, nil
	}
	var pricing struct {
		GroupRatio map[string]float64 `json:"group_ratio"`
	}
	_ = json.Unmarshal(pricingBody, &pricing)
	if pricing.GroupRatio == nil {
		pricing.GroupRatio = map[string]float64{}
	}
	return &MarginPricing{QuotaPerUnit: status.Data.QuotaPerUnit, GroupRatios: pricing.GroupRatio}, nil
}

func (s *Service) MarginLogs(ctx context.Context, start, end time.Time) ([]MarginLog, error) {
	if s.native != nil {
		return s.nativeMarginLogs(ctx, start, end)
	}
	// NewAPI includes both timestamp bounds. Freeze the last completed
	// second before paging so current-second writes cannot shift offsets.
	from, until := start.Unix(), end.Unix()-1
	if start.Nanosecond() != 0 {
		from++
	}
	if until < from {
		return nil, fmt.Errorf("清算窗口尚无完整秒，请稍后重试，保留原结算结果")
	}
	item, token, err := s.credentials()
	if err != nil {
		return nil, err
	}
	excluded := map[string]struct{}{}
	if item.ExcludeMargin {
		excluded = excludedUserIDSet(DecodeExcludedUserIDs(item.ExcludedUserIDs))
	}
	const pageSize = 100
	logs := make([]MarginLog, 0)
	// Count before exclusions. A short page may reflect the host's own cap,
	// and a partial response must not replace a complete settlement window.
	received, expected := 0, -1
	seen := make(map[int64]struct{})
	query := url.Values{}
	query.Set("page_size", strconv.Itoa(pageSize))
	query.Set("type", "2")
	query.Set("start_timestamp", strconv.FormatInt(from, 10))
	query.Set("end_timestamp", strconv.FormatInt(until, 10))
	for page := 1; ; page++ {
		query.Set("p", strconv.Itoa(page))
		endpoint := item.SiteURL + "/api/log/?" + query.Encode()
		body, err := s.marginLogPage(ctx, endpoint, item.UserID, token)
		if err != nil {
			return nil, fmt.Errorf("读取下游毛利日志失败: %w", err)
		}
		var response struct {
			Data struct {
				Items []struct {
					ID               int64           `json:"id"`
					UserID           json.RawMessage `json:"user_id"`
					CreatedAt        int64           `json:"created_at"`
					ChannelID        int64           `json:"channel"`
					Group            string          `json:"group"`
					ModelName        string          `json:"model_name"`
					Quota            float64         `json:"quota"`
					PromptTokens     int64           `json:"prompt_tokens"`
					CompletionTokens int64           `json:"completion_tokens"`
					Other            string          `json:"other"`
				} `json:"items"`
				Total *int `json:"total"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return nil, fmt.Errorf("解析下游毛利日志失败: %w", err)
		}
		count := len(response.Data.Items)
		if page == 1 && response.Data.Total != nil {
			expected = *response.Data.Total
		}
		if response.Data.Items == nil || response.Data.Total == nil || expected < 0 ||
			*response.Data.Total != expected || count > expected-received || (count == 0 && received < expected) {
			return nil, fmt.Errorf("下游毛利日志分页不完整，保留原结算结果")
		}
		received += count
		for _, raw := range response.Data.Items {
			if _, exists := seen[raw.ID]; exists {
				return nil, fmt.Errorf("下游毛利日志分页重复，保留原结算结果")
			}
			seen[raw.ID] = struct{}{}
			userID := normalizeRemoteUserID(raw.UserID)
			if _, skip := excluded[userID]; skip {
				continue
			}
			var other struct {
				CacheTokens int64 `json:"cache_tokens"`
			}
			_ = json.Unmarshal([]byte(raw.Other), &other)
			logs = append(logs, MarginLog{
				ID: raw.ID, UserID: userID, CreatedAt: time.Unix(raw.CreatedAt, 0), ChannelID: raw.ChannelID,
				GroupName: raw.Group, ModelName: raw.ModelName, Quota: raw.Quota,
				PromptTokens: raw.PromptTokens, CompletionTokens: raw.CompletionTokens, CacheTokens: other.CacheTokens,
			})
		}
		if received == expected {
			break
		}
		if err := waitMarginLogPage(ctx, time.Second); err != nil {
			return nil, err
		}
	}
	return logs, nil
}

func (s *Service) marginLogPage(ctx context.Context, endpoint, userID, token string) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		body, err := s.get(ctx, endpoint, userID, token)
		if err == nil {
			return body, nil
		}
		lastErr = err
		if !strings.Contains(err.Error(), "HTTP 429") || attempt == 4 {
			break
		}
		if err := waitMarginLogPage(ctx, time.Duration(1<<(attempt+1))*time.Second); err != nil {
			return nil, err
		}
	}
	return nil, lastErr
}

func waitMarginLogPage(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

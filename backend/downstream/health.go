package downstream

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type HealthLog struct {
	ID               int64
	Type             int
	UserID           string
	CreatedAt        time.Time
	ChannelID        int64
	GroupName        string
	ModelName        string
	Content          string
	RequestID        string
	StatusCode       int
	ErrorClass       string
	PromptTokens     int64
	CompletionTokens int64
	CacheTokens      int64
	FirstTokenMS     *int64
	TotalLatencyMS   *int64
	HealthOutcome    string
	GenerationMS     *int64
	TextMetrics      bool
}

var statusCodePattern = regexp.MustCompile(`(?i)(?:status_code|status|http)[=: ]+(\d{3})`)

const healthLogPageTimeout = 20 * time.Second

// HealthLogs returns request success and failure logs from the downstream NewAPI.
// NewAPI installations differ in the fields stored in "other", so duration and
// request identifiers are decoded defensively and remain nullable when absent.
func (s *Service) HealthLogs(ctx context.Context, start, end time.Time) ([]HealthLog, error) {
	logs, _, err := s.HealthLogsPartial(ctx, start, end)
	if err != nil {
		return nil, err
	}
	return logs, nil
}

// HealthLogsPartial returns all pages fetched before an error together with
// whether both log types were completely paginated. Callers can persist the
// returned prefix and retry the remaining pages on the next collection run.
func (s *Service) HealthLogsPartial(ctx context.Context, start, end time.Time) ([]HealthLog, bool, error) {
	if s.native != nil {
		return s.nativeHealthLogs(ctx, start, end)
	}
	item, token, err := s.credentials()
	if err != nil {
		return nil, false, err
	}
	logs := make([]HealthLog, 0)
	for _, logType := range []int{2, 5} {
		items, err := s.healthLogsByType(ctx, item.SiteURL, item.UserID, token, logType, start, end)
		if err != nil {
			return append(logs, items...), false, err
		}
		logs = append(logs, items...)
	}
	return logs, true, nil
}

func (s *Service) healthLogsByType(ctx context.Context, siteURL, userID, token string, logType int, start, end time.Time) ([]HealthLog, error) {
	const pageSize = 100
	logs := make([]HealthLog, 0)
	for page := 1; ; page++ {
		query := url.Values{}
		query.Set("p", strconv.Itoa(page))
		query.Set("page_size", strconv.Itoa(pageSize))
		query.Set("type", strconv.Itoa(logType))
		query.Set("start_timestamp", strconv.FormatInt(start.Unix(), 10))
		query.Set("end_timestamp", strconv.FormatInt(end.Unix(), 10))
		pageCtx, cancel := context.WithTimeout(ctx, healthLogPageTimeout)
		body, err := s.marginLogPage(pageCtx, siteURL+"/api/log/?"+query.Encode(), userID, token)
		cancel()
		if err != nil {
			return logs, fmt.Errorf("读取下游健康日志失败: %w", err)
		}
		var response struct {
			Data struct {
				Items []struct {
					ID               int64           `json:"id"`
					Type             int             `json:"type"`
					UserID           json.RawMessage `json:"user_id"`
					CreatedAt        int64           `json:"created_at"`
					ChannelID        int64           `json:"channel"`
					Group            string          `json:"group"`
					ModelName        string          `json:"model_name"`
					Content          string          `json:"content"`
					PromptTokens     int64           `json:"prompt_tokens"`
					CompletionTokens int64           `json:"completion_tokens"`
					UseTime          json.RawMessage `json:"use_time"`
					ElapsedTime      json.RawMessage `json:"elapsed_time"`
					Other            json.RawMessage `json:"other"`
				} `json:"items"`
				Total int `json:"total"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return logs, fmt.Errorf("解析下游健康日志失败: %w", err)
		}
		for _, raw := range response.Data.Items {
			other := decodeLogOther(raw.Other)
			statusCode := int(numberValue(other, "status_code", "status"))
			if statusCode == 0 {
				if matches := statusCodePattern.FindStringSubmatch(raw.Content); len(matches) == 2 {
					statusCode, _ = strconv.Atoi(matches[1])
				}
			}
			totalLatency := healthLogTotalLatencyMS(raw.UseTime, raw.ElapsedTime, other)
			firstToken := durationFromMap(other, "first_token_ms", "first_response_time_ms", "frt", "first_token_time", "first_response_time")
			cacheTokens := int64(numberValue(other, "cache_tokens", "cached_tokens"))
			requestID := stringValue(other, "request_id", "trace_id", "x_request_id")
			itemType := raw.Type
			if itemType == 0 {
				itemType = logType
			}
			logs = append(logs, HealthLog{
				ID: raw.ID, Type: itemType, UserID: normalizeRemoteUserID(raw.UserID),
				CreatedAt: time.Unix(raw.CreatedAt, 0), ChannelID: raw.ChannelID,
				GroupName: raw.Group, ModelName: raw.ModelName, Content: raw.Content,
				RequestID: requestID, StatusCode: statusCode, PromptTokens: raw.PromptTokens,
				CompletionTokens: raw.CompletionTokens, CacheTokens: cacheTokens,
				FirstTokenMS: firstToken, TotalLatencyMS: totalLatency,
			})
		}
		if len(response.Data.Items) == 0 || len(response.Data.Items) < pageSize ||
			(response.Data.Total > 0 && page*pageSize >= response.Data.Total) {
			break
		}
		if err := waitMarginLogPage(ctx, time.Second); err != nil {
			return logs, err
		}
	}
	return logs, nil
}

func decodeLogOther(raw json.RawMessage) map[string]any {
	out := map[string]any{}
	if len(raw) == 0 || string(raw) == "null" {
		return out
	}
	var encoded string
	if json.Unmarshal(raw, &encoded) == nil {
		raw = json.RawMessage(encoded)
	}
	_ = json.Unmarshal(raw, &out)
	return out
}

func stringValue(values map[string]any, keys ...string) string {
	for _, key := range keys {
		value, ok := values[key]
		if !ok || value == nil {
			continue
		}
		if text := strings.TrimSpace(fmt.Sprint(value)); text != "" {
			return text
		}
	}
	return ""
}

func numberValue(values map[string]any, keys ...string) float64 {
	for _, key := range keys {
		value, ok := values[key]
		if !ok || value == nil {
			continue
		}
		switch typed := value.(type) {
		case float64:
			return typed
		case json.Number:
			number, _ := typed.Float64()
			return number
		case string:
			number, _ := strconv.ParseFloat(strings.TrimSpace(typed), 64)
			return number
		}
	}
	return 0
}

func durationFromMap(values map[string]any, keys ...string) *int64 {
	for _, key := range keys {
		value, ok := values[key]
		if !ok {
			continue
		}
		data, _ := json.Marshal(value)
		secondsLike := !strings.HasSuffix(key, "_ms")
		if parsed := rawDurationMS(data, secondsLike); parsed != nil {
			return parsed
		}
	}
	return nil
}

func healthLogTotalLatencyMS(useTime, elapsedTime json.RawMessage, other map[string]any) *int64 {
	// NewAPI stores and displays use_time in seconds. Keep the older duration
	// fields as fallbacks for compatible downstream implementations.
	if parsed := rawSecondsDurationMS(useTime); parsed != nil {
		return parsed
	}
	if parsed := rawDurationMS(elapsedTime, false); parsed != nil {
		return parsed
	}
	return durationFromMap(other, "elapsed_time_ms", "latency_ms", "use_time", "elapsed_time", "latency")
}

func rawSecondsDurationMS(raw json.RawMessage) *int64 {
	value := rawPositiveNumber(raw)
	if value == nil {
		return nil
	}
	result := int64(*value*1000 + 0.5)
	return &result
}

func rawDurationMS(raw json.RawMessage, secondsLike bool) *int64 {
	parsed := rawPositiveNumber(raw)
	if parsed == nil {
		return nil
	}
	value := *parsed
	if secondsLike && value <= 300 {
		value *= 1000
	}
	result := int64(value + 0.5)
	return &result
}

func rawPositiveNumber(raw json.RawMessage) *float64 {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var value float64
	if err := json.Unmarshal(raw, &value); err != nil {
		var text string
		if json.Unmarshal(raw, &text) != nil {
			return nil
		}
		parsed, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
		if err != nil {
			return nil
		}
		value = parsed
	}
	if value <= 0 {
		return nil
	}
	return &value
}

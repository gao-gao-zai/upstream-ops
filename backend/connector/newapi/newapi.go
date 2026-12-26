// Package newapi 实现对 NewAPI 风格上游站点的 connector，参考 docs/USER_BALANCE_GROUP_RATE_AUTH_API_CN-newapi.md。
package newapi

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/connector/internal/apikeylist"
	"github.com/bejix/upstream-ops/backend/egress"
	"github.com/go-resty/resty/v2"
)

func init() {
	connector.Register(connector.TypeNewAPI, func() connector.Connector { return New() })
}

// Client NewAPI connector 实现。
type Client struct {
	http *resty.Client
	now  func() time.Time
}

func New() *Client {
	c := resty.New().
		SetTimeout(30*time.Second).
		SetHeader("User-Agent", "upstream-ops/0.1").
		SetHeader("Accept", "application/json")
	c.OnBeforeRequest(func(_ *resty.Client, r *resty.Request) error { return egress.CheckClusterLease(r.Context()) })
	return &Client{http: c, now: time.Now}
}

func (c *Client) SetProxy(proxyURL string) {
	if strings.TrimSpace(proxyURL) == "" {
		return
	}
	c.http.SetProxy(proxyURL)
}

func (c *Client) SetHTTPConfig(cfg connector.HTTPConfig) {
	if cfg.Timeout > 0 {
		c.http.SetTimeout(cfg.Timeout)
	}
	if strings.TrimSpace(cfg.UserAgent) != "" {
		c.http.SetHeader("User-Agent", cfg.UserAgent)
	}
}

// newapiResp NewAPI 统一响应外壳：{ success, message, data }。
type newapiResp struct {
	Success bool            `json:"success"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

func (c *Client) GetCaptchaChallenge(ctx context.Context, ch *connector.Channel) (*connector.CaptchaChallenge, error) {
	body, err := c.getJSON(ctx, strings.TrimRight(ch.SiteURL, "/")+"/api/status", nil)
	if err != nil {
		return nil, fmt.Errorf("newapi status: %w", err)
	}
	var status struct {
		TurnstileCheck   bool   `json:"turnstile_check"`
		TurnstileSiteKey string `json:"turnstile_site_key"`
		GeeTestEnabled   bool   `json:"geetest_enabled"`
		GeeTestType      string `json:"geetest_type"`
		GeeTestGT        string `json:"geetest_gt"`
		GeeTestCaptchaID string `json:"geetest_captcha_id"`
		GeeTestChallenge string `json:"geetest_challenge"`
		GeeTestAPIServer string `json:"geetest_api_server"`
	}
	if err := json.Unmarshal(body, &status); err != nil {
		return nil, fmt.Errorf("newapi status decode: %w", err)
	}
	if ch.CaptchaType != connector.CaptchaTypeGeeTestV3 && ch.CaptchaType != connector.CaptchaTypeGeeTestV4 &&
		status.TurnstileCheck && status.TurnstileSiteKey != "" {
		return &connector.CaptchaChallenge{Type: connector.CaptchaTypeTurnstile, SiteKey: status.TurnstileSiteKey}, nil
	}
	if status.GeeTestEnabled || status.GeeTestGT != "" || status.GeeTestCaptchaID != "" {
		typ := connector.CaptchaTypeGeeTestV3
		if strings.Contains(strings.ToLower(status.GeeTestType), "4") || status.GeeTestCaptchaID != "" {
			typ = connector.CaptchaTypeGeeTestV4
		}
		return &connector.CaptchaChallenge{Type: typ, SiteKey: status.GeeTestGT, CaptchaID: status.GeeTestCaptchaID, Challenge: status.GeeTestChallenge, APIServer: status.GeeTestAPIServer}, nil
	}
	return nil, nil
}

func (c *Client) GetTurnstileSiteKey(ctx context.Context, ch *connector.Channel) (string, error) {
	challenge, err := c.GetCaptchaChallenge(ctx, ch)
	if err != nil || challenge == nil || challenge.Type != connector.CaptchaTypeTurnstile {
		return "", err
	}
	return challenge.SiteKey, nil
}

func (c *Client) Login(ctx context.Context, ch *connector.Channel) (*connector.AuthSession, error) {
	site := strings.TrimRight(ch.SiteURL, "/")
	body := map[string]any{
		"username": ch.Username,
		"password": ch.Password,
	}
	for k, v := range ch.LoginExtraParams {
		body[k] = v
	}
	for k, v := range ch.CaptchaParams {
		body[k] = v
	}
	if value := ch.CaptchaParams["challenge"]; value != "" {
		body["geetest_challenge"] = value
	}
	if value := ch.CaptchaParams["validate"]; value != "" {
		body["geetest_validate"] = value
	}
	if value := ch.CaptchaParams["seccode"]; value != "" {
		body["geetest_seccode"] = value
	}
	req := c.http.R().
		SetContext(ctx).
		SetHeader("Content-Type", "application/json").
		SetBody(body)
	if ch.TurnstileUserAgent != "" {
		req.SetHeader("User-Agent", ch.TurnstileUserAgent)
	}
	if ch.TurnstileCookie != "" {
		req.SetHeader("Cookie", ch.TurnstileCookie)
	}
	if ch.TurnstileToken != "" {
		req.SetQueryParam("turnstile", ch.TurnstileToken)
	}

	resp, err := req.Post(site + "/api/user/login")
	if err != nil {
		return nil, fmt.Errorf("newapi login http: %w", err)
	}
	if resp.IsError() {
		return nil, fmt.Errorf("newapi login: %w", connector.HTTPStatusError(resp.StatusCode(), resp.Body()))
	}
	var wrapped newapiResp
	if err := json.Unmarshal(resp.Body(), &wrapped); err != nil {
		return nil, fmt.Errorf("newapi login decode: %w", err)
	}
	if !wrapped.Success {
		return nil, fmt.Errorf("newapi login: %s", wrapped.Message)
	}

	var data struct {
		Require2FA bool  `json:"require_2fa"`
		ID         int64 `json:"id"`
	}
	_ = json.Unmarshal(wrapped.Data, &data)
	if data.Require2FA {
		return nil, errors.New("newapi account requires 2FA; please disable it for monitoring accounts")
	}

	cookie := connector.MergeCookieHeaders(ch.TurnstileCookie, joinCookies(resp.Cookies()))
	if cookie == "" {
		return nil, errors.New("newapi login: no session cookie returned")
	}
	if data.ID == 0 {
		// 用户 id 是后续 New-Api-User 头的必需值；缺失说明响应格式不对。
		return nil, errors.New("newapi login: missing user id in response")
	}
	// NewAPI session 默认有效期较长，保守按 7 天估算；CheckAuth 会兜底失效检测。
	return &connector.AuthSession{
		UserID:    strconv.FormatInt(data.ID, 10),
		Cookie:    cookie,
		UserAgent: ch.TurnstileUserAgent,
		ExpiresAt: time.Now().Add(7 * 24 * time.Hour),
	}, nil
}

func (c *Client) CheckAuth(ctx context.Context, ch *connector.Channel, session *connector.AuthSession) error {
	if session == nil || !newAPIHasAuth(session) {
		return errors.New("missing newapi credential: 需要提供 Cookie 或系统访问令牌")
	}
	_, err := c.getJSON(ctx, strings.TrimRight(ch.SiteURL, "/")+"/api/user/self", session)
	return err
}

// newAPIHasAuth 判断 session 是否带有 NewAPI 通过鉴权所必需的凭据。
// NewAPI 支持两种鉴权：
//   - 浏览器 session：Cookie 头（典型值 session=xxxxx; ...）
//   - 系统访问令牌：Authorization 头（user.access_token，32 位字符串）
//
// 两者都需要搭配 New-Api-User 头，见 applyNewAPIAuth。
func newAPIHasAuth(session *connector.AuthSession) bool {
	if session == nil {
		return false
	}
	return strings.TrimSpace(session.Cookie) != "" || strings.TrimSpace(session.AccessToken) != ""
}

// applyNewAPIAuth 把当前 session 的鉴权头挂到 resty 请求上。
//   - 优先 Cookie（浏览器 session）；
//   - 没填 Cookie 但填了 AccessToken 时改走 Authorization: <token>，对应 NewAPI 的系统访问令牌；
//   - New-Api-User 始终带上（NewAPI 即便用 session 也要求这个头）。
func applyNewAPIAuth(req *resty.Request, session *connector.AuthSession) {
	if session == nil {
		return
	}
	if strings.TrimSpace(session.Cookie) != "" {
		req.SetHeader("Cookie", session.Cookie)
	} else if token := strings.TrimSpace(session.AccessToken); token != "" {
		// NewAPI middleware 会自动去掉 "Bearer " 前缀，这里直接给裸 token，行为最贴近 dashboard。
		req.SetHeader("Authorization", token)
	}
	if strings.TrimSpace(session.UserID) != "" {
		req.SetHeader("New-Api-User", session.UserID)
	}
	if strings.TrimSpace(session.UserAgent) != "" {
		req.SetHeader("User-Agent", session.UserAgent)
	}
}

func (c *Client) GetBalance(ctx context.Context, ch *connector.Channel, session *connector.AuthSession) (*connector.BalanceResult, error) {
	site := strings.TrimRight(ch.SiteURL, "/")
	statusBody, err := c.getJSON(ctx, site+"/api/status", nil)
	if err != nil {
		return nil, fmt.Errorf("newapi status: %w", err)
	}
	var status struct {
		QuotaPerUnit float64 `json:"quota_per_unit"`
	}
	if err := json.Unmarshal(statusBody, &status); err != nil {
		return nil, fmt.Errorf("newapi status decode: %w", err)
	}
	if status.QuotaPerUnit <= 0 {
		status.QuotaPerUnit = 500000
	}

	selfBody, err := c.getJSON(ctx, site+"/api/user/self", session)
	if err != nil {
		return nil, fmt.Errorf("newapi self: %w", err)
	}
	var self struct {
		Quota float64 `json:"quota"`
	}
	if err := json.Unmarshal(selfBody, &self); err != nil {
		return nil, fmt.Errorf("newapi self decode: %w", err)
	}
	balance := c.quotaToUSD(self.Quota, status.QuotaPerUnit)
	return &connector.BalanceResult{
		Balance:   connector.ApplyRechargeMultiplier(balance, ch.RechargeMultiplier, ch.RechargeMultiplierMode),
		SampledAt: time.Now(),
	}, nil
}

func (c *Client) GetCosts(ctx context.Context, ch *connector.Channel, session *connector.AuthSession) (*connector.CostResult, error) {
	site := strings.TrimRight(ch.SiteURL, "/")
	statusBody, err := c.getJSON(ctx, site+"/api/status", nil)
	if err != nil {
		return nil, fmt.Errorf("newapi status: %w", err)
	}
	var status struct {
		QuotaPerUnit float64 `json:"quota_per_unit"`
	}
	if err := json.Unmarshal(statusBody, &status); err != nil {
		return nil, fmt.Errorf("newapi status decode: %w", err)
	}
	if status.QuotaPerUnit <= 0 {
		status.QuotaPerUnit = 500000
	}

	now := connector.CostReportingTime(c.now())
	start := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location()).Unix()
	end := now.Unix()
	logBody, err := c.getJSON(ctx, site+"/api/log/self/stat?type=0&token_name=&model_name=&start_timestamp="+strconv.FormatInt(start, 10)+"&end_timestamp="+strconv.FormatInt(end, 10)+"&group=", session)
	if err != nil {
		return nil, fmt.Errorf("newapi self stat: %w", err)
	}
	var todayStat struct {
		Quota float64 `json:"quota"`
	}
	if err := json.Unmarshal(logBody, &todayStat); err != nil {
		return nil, fmt.Errorf("newapi self stat decode: %w", err)
	}

	usageBody, err := c.getJSON(ctx, site+"/api/user/self", session)
	if err != nil {
		return nil, fmt.Errorf("newapi self total: %w", err)
	}
	var usage struct {
		UsedQuota float64 `json:"used_quota"`
	}
	if err := json.Unmarshal(usageBody, &usage); err != nil {
		return nil, fmt.Errorf("newapi self total decode: %w", err)
	}

	todayCost := c.quotaToUSD(todayStat.Quota, status.QuotaPerUnit)
	totalCost := c.quotaToUSD(usage.UsedQuota, status.QuotaPerUnit)
	return &connector.CostResult{
		TodayCost: connector.ApplyRechargeMultiplier(todayCost, ch.RechargeMultiplier, ch.RechargeMultiplierMode),
		TotalCost: connector.ApplyRechargeMultiplier(totalCost, ch.RechargeMultiplier, ch.RechargeMultiplierMode),
		SampledAt: now,
	}, nil
}

var _ connector.ProbeUsageBatchProvider = (*Client)(nil)

func (c *Client) GetMarginUsage(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
	result := &connector.MarginUsageResult{Records: []connector.MarginUsageRecord{}}
	var evidence marginRead
	unit, err := c.readMarginUsage(ctx, ch, session, query.Start, query.End, &evidence, func(id int64) *connector.MarginUsageResult {
		if query.KeyID > 0 && id != query.KeyID {
			return nil
		}
		return result
	})
	if err != nil {
		return nil, err
	}
	result.QuotaPerUnit = unit
	result.AuditReady = evidence.ready && query.KeyID > 0
	result.UnstableRecords = evidence.unstable
	return result, nil
}

func (c *Client) GetMarginUsageByKey(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, start, end time.Time, ids []int64) (map[int64]*connector.MarginUsageResult, error) {
	results := make(map[int64]*connector.MarginUsageResult, len(ids))
	for _, id := range ids {
		if id > 0 {
			results[id] = &connector.MarginUsageResult{}
		}
	}
	if len(results) == 0 || !end.After(start) {
		return nil, errors.New("invalid margin usage batch")
	}
	// The scheduled native reader uses whole, completed seconds. Unlike a
	// live read it must exclude the moving boundary before pagination.
	evidence := marginRead{batch: true}
	unit, err := c.readMarginUsage(ctx, ch, session, start, end, &evidence, func(id int64) *connector.MarginUsageResult {
		return results[id]
	})
	if err != nil {
		return nil, err
	}
	for _, result := range results {
		result.QuotaPerUnit = unit
		result.UnstableRecords = result.UnstableRecords || evidence.unstable
		result.AuditReady = evidence.ready && !result.UnstableRecords
	}
	return results, nil
}

func (c *Client) GetProbeUsageByKey(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, query connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	results := make(map[int64]*connector.MarginUsageResult, len(query.KeyIDs))
	for _, id := range query.KeyIDs {
		if id > 0 && results[id] == nil {
			results[id] = &connector.MarginUsageResult{Records: []connector.MarginUsageRecord{}, DisplayOnlyIDs: true}
		}
	}
	if len(results) == 0 {
		return results, nil
	}
	unit, err := c.readMarginUsage(ctx, ch, session, query.Start, query.End, nil, func(id int64) *connector.MarginUsageResult {
		return results[id]
	})
	if err != nil {
		return nil, err
	}
	for _, result := range results {
		result.QuotaPerUnit = unit
	}
	return results, nil
}

type marginLog struct {
	RequestID        string   `json:"request_id"`
	ID               int64    `json:"id"`
	CreatedAt        int64    `json:"created_at"`
	ModelName        string   `json:"model_name"`
	Group            string   `json:"group"`
	Quota            *float64 `json:"quota"`
	PromptTokens     int64    `json:"prompt_tokens"`
	CompletionTokens int64    `json:"completion_tokens"`
	TokenID          int64    `json:"token_id"`
	Other            string   `json:"other"`
}

type marginRead struct {
	batch, ready, unstable bool
}

// readMarginUsage 分页读取同一账号的消费日志。只为调用方选中的 Key 保留记录。
func (c *Client) readMarginUsage(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, start, end time.Time, evidence *marginRead, resultFor func(int64) *connector.MarginUsageResult) (float64, error) {
	probeBatch := evidence == nil
	site := strings.TrimRight(ch.SiteURL, "/")
	statusBody, err := c.getJSON(ctx, site+"/api/status", nil)
	if err != nil {
		return 0, fmt.Errorf("newapi margin status: %w", err)
	}
	var status struct {
		QuotaPerUnit float64 `json:"quota_per_unit"`
	}
	if err := json.Unmarshal(statusBody, &status); err != nil {
		return 0, fmt.Errorf("newapi margin status decode: %w", err)
	}
	complete := status.QuotaPerUnit > 0
	if !complete {
		// The legacy display fallback is not evidence of the supplier's
		// billing unit. A native batch cannot price even one row safely.
		if evidence != nil {
			if evidence.batch {
				return 0, errors.New("newapi margin status: missing or invalid quota_per_unit")
			}
			evidence.unstable = true
		}
		status.QuotaPerUnit = 500000
	}

	const pageSize = 100
	params := url.Values{}
	params.Set("page_size", strconv.Itoa(pageSize))
	params.Set("type", "2")
	params.Set("start_timestamp", strconv.FormatInt(start.Unix(), 10))
	// NewAPI includes the end second. Probe charges use only completed
	// seconds to keep the current second from moving page boundaries.
	until := end.Unix()
	if (probeBatch || evidence.batch && end.Nanosecond() == 0) && until > 0 {
		until--
	}
	params.Set("end_timestamp", strconv.FormatInt(until, 10))
	total, rows := 0, 0
	unidentified := false
	// A supplier may renumber an overlapping page even if the count has not
	// changed yet. Request IDs, when present, let us reject these snapshots.
	type requestKey struct {
		token   int64
		request [sha256.Size]byte
	}
	requestPages := make(map[requestKey]int)
	seen := make(map[[sha256.Size]byte]struct{})
	for page := 1; ; page++ {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		params.Set("p", strconv.Itoa(page))
		body, err := c.getJSON(ctx, site+"/api/log/self?"+params.Encode(), session)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		if err != nil {
			return 0, fmt.Errorf("newapi margin logs: %w", err)
		}
		var response struct {
			Items    json.RawMessage `json:"items"`
			Total    *int            `json:"total"`
			Page     int             `json:"page"`
			PageSize int             `json:"page_size"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return 0, fmt.Errorf("newapi margin logs decode: %w", err)
		}
		if response.Page > 0 && response.Page != page {
			return 0, fmt.Errorf("newapi margin logs: requested page %d, got %d", page, response.Page)
		}
		var items []marginLog
		if err := json.Unmarshal(response.Items, &items); err != nil {
			return 0, fmt.Errorf("newapi margin logs items decode: %w", err)
		}
		// A live reader may still use a growing window. Never treat that
		// partial snapshot as evidence of a billing discrepancy.
		if response.Total == nil || *response.Total < 0 || page > 1 && *response.Total != total {
			complete = false
			if !probeBatch {
				evidence.unstable = true
			}
		}
		if response.Total != nil {
			if !probeBatch && *response.Total == 0 && len(items) > 0 {
				evidence.unstable = true
			}
			if probeBatch && total > 0 && *response.Total != total {
				return 0, fmt.Errorf("newapi margin logs: total changed from %d to %d", total, *response.Total)
			}
			total = *response.Total
		}
		if len(items) == 0 {
			if probeBatch && rows < total {
				return 0, fmt.Errorf("newapi margin logs: empty page %d after %d of %d rows", page, rows, total)
			}
			break
		}
		// 上游可能忽略 p，也可能重写展示 ID。只比较整页内容，不按 ID 丢弃记录。
		digest := sha256.Sum256(response.Items)
		if _, duplicate := seen[digest]; duplicate {
			return 0, fmt.Errorf("newapi margin logs: repeated page at %d", page)
		}
		seen[digest] = struct{}{}
		for _, item := range items {
			if item.TokenID <= 0 || item.CreatedAt <= 0 {
				complete = false
			}
			result := resultFor(item.TokenID)
			if result == nil && probeBatch {
				continue
			}
			// Totals and page boundaries are account-wide. An overlap
			// on a different key may displace a bill on this key.
			requestID := item.RequestID
			if !probeBatch {
				requestID = strings.TrimSpace(requestID)
				complete = complete && requestID != ""
				unidentified = unidentified || requestID == "" || item.TokenID <= 0 || item.CreatedAt <= 0
			}
			if requestID != "" {
				key := requestKey{item.TokenID, sha256.Sum256([]byte(requestID))}
				if prior := requestPages[key]; prior != 0 {
					if probeBatch && prior != page {
						return 0, fmt.Errorf("newapi margin logs: overlapping pages %d and %d", prior, page)
					}
					if !probeBatch {
						evidence.unstable = true
					}
					complete = false
				}
				requestPages[key] = page
			}
			if result == nil {
				continue
			}
			var quota float64
			if item.Quota != nil {
				quota = *item.Quota
			} else if !probeBatch {
				// NewAPI can include the end second. An out-of-window row
				// cannot invalidate a margin window or supply its cost.
				at := time.Unix(item.CreatedAt, 0)
				if item.CreatedAt != 0 && (at.Before(start) || !end.IsZero() && !at.Before(end)) {
					continue
				}
				if evidence.batch {
					result.UnstableRecords = true
					continue
				}
				return 0, errors.New("newapi margin logs missing quota")
			}
			var other struct {
				CacheTokens int64 `json:"cache_tokens"`
			}
			_ = json.Unmarshal([]byte(item.Other), &other)
			result.Records = append(result.Records, connector.MarginUsageRecord{
				RemoteID: item.ID, CreatedAt: time.Unix(item.CreatedAt, 0), ModelName: item.ModelName,
				GroupName: item.Group, Quota: quota, PromptTokens: item.PromptTokens,
				CompletionTokens: item.CompletionTokens, CacheTokens: other.CacheTokens,
			})
		}
		// 上游可能限制每页条数。total 包含所有 Key，必须按过滤前的实际行数累计。
		rows += len(items)
		if !probeBatch && page > 1 && unidentified {
			evidence.unstable = true
		}
		if !probeBatch && evidence.batch && evidence.unstable {
			// No later page repairs an already invalid account snapshot.
			break
		}
		if total > 0 {
			if probeBatch && rows > total {
				return 0, fmt.Errorf("newapi margin logs: received %d rows, expected %d", rows, total)
			}
			if rows >= total {
				break
			}
		} else if len(items) < cmp.Or(response.PageSize, pageSize) {
			break
		}
	}
	if evidence != nil {
		evidence.unstable = evidence.unstable || total > 0 && rows != total
		evidence.ready = complete && rows == total && !evidence.unstable
	}
	return status.QuotaPerUnit, ctx.Err()
}

func (c *Client) GetRates(ctx context.Context, ch *connector.Channel, session *connector.AuthSession) ([]connector.RateResult, error) {
	body, err := c.getJSON(ctx, strings.TrimRight(ch.SiteURL, "/")+"/api/user/self/groups", session)
	if err != nil {
		return nil, fmt.Errorf("newapi groups: %w", err)
	}
	// data: { "default": { "ratio": 1, "desc": "..." }, "auto": { "ratio": "自动", ... } }
	raw := map[string]struct {
		Ratio json.RawMessage `json:"ratio"`
		Desc  string          `json:"desc"`
	}{}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("newapi groups decode: %w", err)
	}
	out := make([]connector.RateResult, 0, len(raw))
	for name, v := range raw {
		var ratio float64
		if err := json.Unmarshal(v.Ratio, &ratio); err != nil {
			// "auto" 组的 ratio 是字符串 "自动"，跳过。
			continue
		}
		out = append(out, connector.RateResult{
			ModelName:   name,
			Description: v.Desc,
			Ratio:       ratio,
		})
	}
	return out, nil
}

func (c *Client) GetAnnouncements(ctx context.Context, ch *connector.Channel, session *connector.AuthSession) ([]connector.AnnouncementResult, error) {
	site := strings.TrimRight(ch.SiteURL, "/")
	var items []connector.AnnouncementResult

	if body, err := c.getJSON(ctx, site+"/api/status", nil); err == nil {
		var status struct {
			Announcements []struct {
				ID              any             `json:"id"`
				Title           string          `json:"title"`
				Content         string          `json:"content"`
				Type            string          `json:"type"`
				Link            string          `json:"link"`
				PublishDate     string          `json:"publishDate"`
				PublishedAt     string          `json:"published_at"`
				CreatedAt       string          `json:"created_at"`
				UpdatedAt       string          `json:"updated_at"`
				SourceUpdatedAt string          `json:"source_updated_at"`
				Extra           json.RawMessage `json:"extra"`
			} `json:"announcements"`
		}
		if err := json.Unmarshal(body, &status); err == nil {
			for _, a := range status.Announcements {
				publishedAt := parseAnnouncementTime(a.PublishDate, a.PublishedAt, a.CreatedAt)
				updatedAt := parseAnnouncementTime(a.SourceUpdatedAt, a.UpdatedAt)
				items = append(items, connector.AnnouncementResult{
					SourceKey:       newAPIAnnouncementSourceKey(a.ID, a.Title, a.Content, a.Type, a.PublishDate, a.PublishedAt, a.CreatedAt, a.UpdatedAt),
					Title:           strings.TrimSpace(a.Title),
					Content:         strings.TrimSpace(a.Content),
					Type:            strings.TrimSpace(a.Type),
					Link:            strings.TrimSpace(a.Link),
					PublishedAt:     publishedAt,
					SourceUpdatedAt: updatedAt,
				})
			}
		}
	}

	if body, err := c.getRaw(ctx, site+"/api/notice", nil); err == nil {
		var wrapped newapiResp
		if err := json.Unmarshal(body, &wrapped); err == nil && wrapped.Success {
			text := strings.TrimSpace(newAPIStringFromRaw(wrapped.Data))
			if text != "" {
				items = append(items, connector.AnnouncementResult{
					SourceKey: hashAnnouncementKey("notice", text),
					Title:     "公告",
					Content:   text,
					Type:      "notice",
				})
			}
		}
	}

	return dedupeAnnouncements(items), nil
}

func (c *Client) RedeemCode(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, code string) (*connector.RedeemResult, error) {
	site := strings.TrimRight(ch.SiteURL, "/")
	statusBody, err := c.getJSON(ctx, site+"/api/status", nil)
	if err != nil {
		return nil, fmt.Errorf("newapi status: %w", err)
	}
	var status struct {
		QuotaPerUnit float64 `json:"quota_per_unit"`
	}
	if err := json.Unmarshal(statusBody, &status); err != nil {
		return nil, fmt.Errorf("newapi status decode: %w", err)
	}
	if status.QuotaPerUnit <= 0 {
		status.QuotaPerUnit = 500000
	}

	req := c.http.R().
		SetContext(ctx).
		SetHeader("Content-Type", "application/json").
		SetBody(map[string]string{"key": code})
	applyNewAPIAuth(req, session)
	resp, err := req.Post(site + "/api/user/topup")
	if err != nil {
		return nil, fmt.Errorf("newapi redeem http: %w", err)
	}
	if resp.IsError() {
		return nil, fmt.Errorf("newapi redeem: %w", connector.HTTPStatusError(resp.StatusCode(), resp.Body()))
	}
	var wrapped newapiResp
	if err := json.Unmarshal(resp.Body(), &wrapped); err != nil {
		return nil, fmt.Errorf("newapi redeem decode: %w", err)
	}
	if !wrapped.Success {
		return nil, fmt.Errorf("newapi redeem: %s", wrapped.Message)
	}

	var quota float64
	if err := json.Unmarshal(wrapped.Data, &quota); err != nil {
		return nil, fmt.Errorf("newapi redeem data: %w", err)
	}
	value := quota / status.QuotaPerUnit
	return &connector.RedeemResult{
		Message: "兑换成功",
		Type:    "balance",
		Value:   connector.ApplyRechargeMultiplier(value, ch.RechargeMultiplier, ch.RechargeMultiplierMode),
	}, nil
}

func (c *Client) GetRechargeInfo(ctx context.Context, ch *connector.Channel, session *connector.AuthSession) (*connector.RechargeInfo, error) {
	body, err := c.getJSON(ctx, strings.TrimRight(ch.SiteURL, "/")+"/api/user/topup/info", session)
	if err != nil {
		return nil, fmt.Errorf("newapi topup info: %w", err)
	}
	var raw struct {
		PayMethods    json.RawMessage `json:"pay_methods"`
		MinTopup      float64         `json:"min_topup"`
		AmountOptions json.RawMessage `json:"amount_options"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("newapi topup info decode: %w", err)
	}
	payMethods, err := parseNewAPIPayMethods(raw.PayMethods)
	if err != nil {
		return nil, fmt.Errorf("newapi topup methods decode: %w", err)
	}
	amountOptions, err := parseNewAPIAmountOptions(raw.AmountOptions)
	if err != nil {
		return nil, fmt.Errorf("newapi amount options decode: %w", err)
	}
	methods := make([]connector.RechargeMethod, 0, len(payMethods))
	for _, m := range payMethods {
		t := strings.TrimSpace(m.Type)
		if t != "alipay" && t != "wxpay" {
			continue
		}
		minAmount := raw.MinTopup
		if parsed, err := strconv.ParseFloat(strings.TrimSpace(m.MinTopup), 64); err == nil && parsed > 0 {
			minAmount = parsed
		}
		methods = append(methods, connector.RechargeMethod{
			Type:      t,
			Name:      strings.TrimSpace(m.Name),
			MinAmount: minAmount,
		})
	}
	if len(methods) == 0 {
		return nil, errors.New("上游未配置可用的支付宝/微信支付方式")
	}
	if raw.MinTopup <= 0 {
		raw.MinTopup = methods[0].MinAmount
	}
	if raw.MinTopup <= 0 {
		raw.MinTopup = 1
	}
	if len(amountOptions) == 0 && raw.MinTopup > 0 {
		amountOptions = []float64{raw.MinTopup}
	}
	return &connector.RechargeInfo{
		AmountLabel:   "充值数量",
		AmountStep:    1,
		MinAmount:     raw.MinTopup,
		PresetAmounts: amountOptions,
		Methods:       methods,
	}, nil
}

func (c *Client) CreateRecharge(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, req connector.RechargeRequest) (*connector.RechargeLaunch, error) {
	if req.PaymentMethod != "alipay" && req.PaymentMethod != "wxpay" {
		return nil, errors.New("newapi 仅支持 alipay 或 wxpay")
	}
	if req.Amount <= 0 || math.Trunc(req.Amount) != req.Amount {
		return nil, errors.New("newapi 充值数量必须是正整数")
	}
	r := c.http.R().
		SetContext(ctx).
		SetHeader("Content-Type", "application/json").
		SetBody(map[string]any{
			"amount":         int64(req.Amount),
			"payment_method": req.PaymentMethod,
		})
	applyNewAPIAuth(r, session)
	resp, err := r.Post(strings.TrimRight(ch.SiteURL, "/") + "/api/user/pay")
	if err != nil {
		return nil, fmt.Errorf("newapi create recharge http: %w", err)
	}
	if resp.IsError() {
		return nil, fmt.Errorf("newapi create recharge: %w", connector.HTTPStatusError(resp.StatusCode(), resp.Body()))
	}
	var wrapped struct {
		Success bool            `json:"success"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
		URL     string          `json:"url"`
	}
	if err := json.Unmarshal(resp.Body(), &wrapped); err != nil {
		return nil, fmt.Errorf("newapi create recharge decode: %w", err)
	}
	if !wrapped.Success && !strings.EqualFold(strings.TrimSpace(wrapped.Message), "success") {
		msg := newAPIStringFromRaw(wrapped.Data)
		if msg == "" || strings.EqualFold(msg, "null") {
			msg = strings.TrimSpace(wrapped.Message)
		}
		if msg == "" {
			msg = "newapi 发起支付失败"
		}
		return nil, errors.New(msg)
	}
	fields := map[string]string{}
	if len(wrapped.Data) > 0 && string(wrapped.Data) != "null" {
		var rawFields map[string]any
		if err := json.Unmarshal(wrapped.Data, &rawFields); err != nil {
			return nil, fmt.Errorf("newapi create recharge data: %w", err)
		}
		for k, v := range rawFields {
			fields[k] = fmt.Sprint(v)
		}
	}
	action := strings.TrimSpace(wrapped.URL)
	if action == "" || len(fields) == 0 {
		return nil, errors.New("newapi 返回的支付表单信息不完整")
	}
	return &connector.RechargeLaunch{
		Mode:       "form",
		FormAction: action,
		FormFields: fields,
	}, nil
}

func (c *Client) GetSubscriptionInfo(ctx context.Context, ch *connector.Channel, session *connector.AuthSession) (*connector.SubscriptionInfo, error) {
	return nil, errors.New("newapi 不支持订阅购买")
}

func (c *Client) CreateSubscription(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, req connector.SubscriptionRequest) (*connector.SubscriptionLaunch, error) {
	return nil, errors.New("newapi 不支持订阅购买")
}

func (c *Client) GetSubscriptionUsage(ctx context.Context, ch *connector.Channel, session *connector.AuthSession) (*connector.SubscriptionUsageInfo, error) {
	return nil, errors.New("newapi 不支持订阅用量")
}

func (c *Client) ListAPIKeys(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	return c.listAPIKeys(ctx, ch, session, query, false)
}

func (c *Client) listAPIKeys(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, query connector.APIKeyQuery, byName bool) (*connector.APIKeyPage, error) {
	query = apikeylist.NormalizeQuery(query)
	site := strings.TrimRight(ch.SiteURL, "/")
	params := url.Values{}
	params.Set("p", strconv.Itoa(query.Page))
	params.Set("page_size", strconv.Itoa(query.PageSize))
	path := "/api/token/"
	if query.Search != "" {
		path = "/api/token/search"
		params.Set("keyword", query.Search)
		// NewAPI ANDs the token and name filters. A creation receipt has only a name.
		if !byName {
			params.Set("token", query.Search)
		}
	}
	body, err := c.getJSON(ctx, site+path+"?"+params.Encode(), session)
	if err != nil {
		return nil, fmt.Errorf("newapi api keys: %w", err)
	}
	var raw apikeylist.Page[newAPIToken]
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("newapi api keys decode: %w", err)
	}
	groups, _ := c.newAPIGroupMap(ctx, ch, session)
	return apikeylist.Result(raw, query, func(item newAPIToken) connector.APIKey {
		key := item.toConnector()
		if g, ok := groups[key.Group]; ok {
			apikeylist.SetGroup(&key, g)
		}
		return key
	}), nil
}

func (c *Client) ListAPIKeyGroups(ctx context.Context, ch *connector.Channel, session *connector.AuthSession) ([]connector.APIKeyGroup, error) {
	groups, err := c.newAPIGroupMap(ctx, ch, session)
	if err != nil {
		return nil, err
	}
	out := make([]connector.APIKeyGroup, 0, len(groups))
	for _, g := range groups {
		out = append(out, g)
	}
	return out, nil
}

func (c *Client) CreateAPIKey(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, req connector.APIKeyCreateRequest) (*connector.APIKey, error) {
	if strings.TrimSpace(req.Name) == "" {
		return nil, errors.New("密钥名称不能为空")
	}
	body := buildNewAPICreateToken(req)
	restyReq := c.http.R().
		SetContext(ctx).
		SetHeader("Content-Type", "application/json").
		SetBody(body)
	applyNewAPIAuth(restyReq, session)
	resp, err := restyReq.Post(strings.TrimRight(ch.SiteURL, "/") + "/api/token/")
	if err != nil {
		return nil, fmt.Errorf("%w: 创建请求未得到确定响应", connector.ErrAPIKeyCreateUncertain)
	}
	if resp.IsError() {
		if resp.StatusCode() >= http.StatusInternalServerError {
			return nil, fmt.Errorf("%w: HTTP %d", connector.ErrAPIKeyCreateUncertain, resp.StatusCode())
		}
		return nil, fmt.Errorf("newapi create api key: HTTP %d", resp.StatusCode())
	}
	var wrapped newapiResp
	if json.Unmarshal(resp.Body(), &wrapped) != nil {
		return nil, fmt.Errorf("%w: 创建响应格式不可识别", connector.ErrAPIKeyCreateUncertain)
	}
	if !wrapped.Success {
		return nil, errors.New("newapi 创建密钥未成功")
	}
	var created newAPIToken
	if json.Unmarshal(wrapped.Data, &created) == nil && created.ID > 0 {
		key := created.toConnector()
		key.Key = ""
		if key.Name == "" {
			key.Name = strings.TrimSpace(req.Name)
		}
		if created.Status == 0 {
			key.Status = "active"
		}
		if key.Group == "" {
			key.Group = req.Group
		}
		return &key, nil
	}
	// Some NewAPI versions acknowledge creation without returning the token ID.
	// Recover only a unique exact name from a complete result, never create again.
	var found *connector.APIKey
	const pageSize = 100
	for page := 1; page <= 100; page++ {
		keys, listErr := c.listAPIKeys(ctx, ch, session, connector.APIKeyQuery{Page: page, PageSize: pageSize, Search: strings.TrimSpace(req.Name)}, true)
		if listErr != nil || keys == nil {
			return nil, fmt.Errorf("%w: 无法读取创建后的密钥身份", connector.ErrAPIKeyCreateUncertain)
		}
		for _, item := range keys.Items {
			if item.ID <= 0 || strings.TrimSpace(item.Name) != strings.TrimSpace(req.Name) {
				continue
			}
			if found != nil && found.ID != item.ID {
				return nil, fmt.Errorf("%w: 同名密钥不唯一", connector.ErrAPIKeyCreateUncertain)
			}
			item.Key = ""
			copy := item
			found = &copy
		}
		if len(keys.Items) == 0 || (keys.Pages > 0 && page >= keys.Pages) || (keys.Total > 0 && int64(page*pageSize) >= keys.Total) {
			if found == nil {
				return nil, fmt.Errorf("%w: 尚未找到创建后的密钥", connector.ErrAPIKeyCreateUncertain)
			}
			return found, nil
		}
	}
	return nil, fmt.Errorf("%w: 密钥查询超过分页上限", connector.ErrAPIKeyCreateUncertain)
}

// APIKeyQuotaUnit reads only the public unit metadata. Creation must not silently
// guess a quota scale or expose management credentials in this request.
func (c *Client) APIKeyQuotaUnit(ctx context.Context, ch *connector.Channel) (float64, error) {
	resp, err := c.http.R().SetContext(ctx).Get(strings.TrimRight(ch.SiteURL, "/") + "/api/status")
	if err != nil || resp.IsError() {
		return 0, errors.New("无法读取上游额度单位")
	}
	var wrapped struct {
		Success bool `json:"success"`
		Data    struct {
			QuotaPerUnit float64 `json:"quota_per_unit"`
		} `json:"data"`
	}
	if json.Unmarshal(resp.Body(), &wrapped) != nil || !wrapped.Success || wrapped.Data.QuotaPerUnit <= 0 || math.IsNaN(wrapped.Data.QuotaPerUnit) || math.IsInf(wrapped.Data.QuotaPerUnit, 0) {
		return 0, errors.New("上游额度单位缺失或无效")
	}
	return wrapped.Data.QuotaPerUnit, nil
}

func (c *Client) UpdateAPIKey(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, id int64, req connector.APIKeyUpdateRequest) (*connector.APIKey, error) {
	if id <= 0 {
		return nil, errors.New("密钥 ID 无效")
	}
	body := buildNewAPIUpdateToken(id, req)
	path := "/api/token/"
	if req.Status != nil && len(body) == 2 {
		// The ordinary PUT replaces the configuration and ignores status.
		path += "?status_only=true"
	}
	restyReq := c.http.R().
		SetContext(ctx).
		SetHeader("Content-Type", "application/json").
		SetBody(body)
	applyNewAPIAuth(restyReq, session)
	resp, err := restyReq.Put(strings.TrimRight(ch.SiteURL, "/") + path)
	if err != nil {
		return nil, fmt.Errorf("newapi update api key http: %w", err)
	}
	if resp.IsError() {
		return nil, fmt.Errorf("newapi update api key: %w", connector.HTTPStatusError(resp.StatusCode(), resp.Body()))
	}
	data, err := decodeNewAPIWriteData(resp.Body(), "newapi update api key")
	if err != nil {
		return nil, err
	}
	var token newAPIToken
	if len(data) > 0 && string(data) != "null" {
		_ = json.Unmarshal(data, &token)
	}
	if token.ID == 0 {
		token.ID = int(id)
		if v, ok := body["name"].(string); ok {
			token.Name = v
		}
		if v, ok := body["status"].(int); ok {
			token.Status = v
		}
	}
	out := token.toConnector()
	return &out, nil
}

func (c *Client) DeleteAPIKey(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, id int64) error {
	if id <= 0 {
		return errors.New("密钥 ID 无效")
	}
	delReq := c.http.R().SetContext(ctx)
	applyNewAPIAuth(delReq, session)
	resp, err := delReq.Delete(strings.TrimRight(ch.SiteURL, "/") + "/api/token/" + strconv.FormatInt(id, 10))
	if err != nil {
		return fmt.Errorf("newapi delete api key http: %w", err)
	}
	if resp.IsError() {
		return fmt.Errorf("newapi delete api key: %w", connector.HTTPStatusError(resp.StatusCode(), resp.Body()))
	}
	return decodeNewAPIWrite(resp.Body(), "newapi delete api key")
}

func (c *Client) RevealAPIKey(ctx context.Context, ch *connector.Channel, session *connector.AuthSession, id int64) (string, error) {
	if id <= 0 {
		return "", errors.New("密钥 ID 无效")
	}
	revealReq := c.http.R().SetContext(ctx)
	applyNewAPIAuth(revealReq, session)
	resp, err := revealReq.Post(strings.TrimRight(ch.SiteURL, "/") + "/api/token/" + strconv.FormatInt(id, 10) + "/key")
	if err != nil {
		return "", fmt.Errorf("newapi reveal api key http: %w", err)
	}
	if resp.IsError() {
		return "", fmt.Errorf("newapi reveal api key: %w", connector.HTTPStatusError(resp.StatusCode(), resp.Body()))
	}
	data, err := decodeNewAPIWriteData(resp.Body(), "newapi reveal api key")
	if err != nil {
		return "", err
	}
	var raw struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return "", fmt.Errorf("newapi reveal api key data: %w", err)
	}
	if strings.TrimSpace(raw.Key) == "" {
		return "", errors.New("newapi 未返回完整密钥")
	}
	return raw.Key, nil
}

type newAPIPayMethod struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	MinTopup string `json:"min_topup"`
}

func parseNewAPIPayMethods(raw json.RawMessage) ([]newAPIPayMethod, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var methods []newAPIPayMethod
	if err := json.Unmarshal(raw, &methods); err == nil {
		return methods, nil
	}
	var encoded string
	if err := json.Unmarshal(raw, &encoded); err != nil {
		return nil, err
	}
	if strings.TrimSpace(encoded) == "" {
		return nil, nil
	}
	if err := json.Unmarshal([]byte(encoded), &methods); err != nil {
		return nil, err
	}
	return methods, nil
}

func parseNewAPIAmountOptions(raw json.RawMessage) ([]float64, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var options []float64
	if err := json.Unmarshal(raw, &options); err == nil {
		return options, nil
	}
	var encoded string
	if err := json.Unmarshal(raw, &encoded); err != nil {
		return nil, err
	}
	if strings.TrimSpace(encoded) == "" {
		return nil, nil
	}
	if err := json.Unmarshal([]byte(encoded), &options); err != nil {
		return nil, err
	}
	return options, nil
}

func newAPIStringFromRaw(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return strings.TrimSpace(s)
	}
	return strings.TrimSpace(string(raw))
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]bool, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		out = append(out, value)
	}
	return out
}

func rawObjectToStringMap(raw json.RawMessage) (map[string]string, error) {
	fields := map[string]string{}
	if len(raw) == 0 || string(raw) == "null" {
		return fields, nil
	}
	var rawFields map[string]any
	if err := json.Unmarshal(raw, &rawFields); err != nil {
		return nil, err
	}
	for k, v := range rawFields {
		fields[k] = fmt.Sprint(v)
	}
	return fields, nil
}

func stringFieldFromRaw(raw json.RawMessage, field string) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var data map[string]any
	if err := json.Unmarshal(raw, &data); err != nil {
		return ""
	}
	value, ok := data[field]
	if !ok || value == nil {
		return ""
	}
	return strings.TrimSpace(fmt.Sprint(value))
}

func decodeNewAPIPaymentResponse(body []byte, prefix string) (json.RawMessage, string, string, error) {
	var wrapped struct {
		Success bool            `json:"success"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
		URL     string          `json:"url"`
	}
	if err := json.Unmarshal(body, &wrapped); err != nil {
		return nil, "", "", fmt.Errorf("%s decode: %w", prefix, err)
	}
	if !wrapped.Success && !strings.EqualFold(strings.TrimSpace(wrapped.Message), "success") {
		msg := strings.TrimSpace(wrapped.Message)
		if msg == "" {
			msg = newAPIStringFromRaw(wrapped.Data)
		}
		if msg == "" || strings.EqualFold(msg, "null") {
			msg = prefix + " failed"
		}
		return nil, "", "", errors.New(msg)
	}
	return wrapped.Data, strings.TrimSpace(wrapped.URL), strings.TrimSpace(wrapped.Message), nil
}

func (c *Client) getJSON(ctx context.Context, url string, session *connector.AuthSession) ([]byte, error) {
	body, err := c.getRaw(ctx, url, session)
	if err != nil {
		return nil, err
	}
	var wrapped newapiResp
	if err := json.Unmarshal(body, &wrapped); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	if !wrapped.Success {
		return nil, errors.New(wrapped.Message)
	}
	return wrapped.Data, nil
}

func (c *Client) postJSON(ctx context.Context, url string, session *connector.AuthSession, body any) ([]byte, error) {
	req := c.http.R().
		SetContext(ctx).
		SetHeader("Content-Type", "application/json").
		SetBody(body)
	applyNewAPIAuth(req, session)
	resp, err := req.Post(url)
	if err != nil {
		return nil, err
	}
	if resp.IsError() {
		return nil, connector.HTTPStatusError(resp.StatusCode(), resp.Body())
	}
	return resp.Body(), nil
}

func (c *Client) getRaw(ctx context.Context, url string, session *connector.AuthSession) ([]byte, error) {
	req := c.http.R().SetContext(ctx)
	applyNewAPIAuth(req, session)
	// NewAPI 即便用 session 鉴权也要求带 New-Api-User 头（"unauthorized, New-Api-User header not provided"）。
	resp, err := req.Get(url)
	if err != nil {
		return nil, err
	}
	if resp.IsError() {
		return nil, connector.HTTPStatusError(resp.StatusCode(), resp.Body())
	}
	return resp.Body(), nil
}

func (c *Client) quotaToUSD(quota float64, quotaPerUnit float64) float64 {
	return round4(quota / quotaPerUnit)
}

func round4(v float64) float64 {
	return math.Round(v*10000) / 10000
}

func joinCookies(cookies []*http.Cookie) string {
	if len(cookies) == 0 {
		return ""
	}
	parts := make([]string, 0, len(cookies))
	for _, c := range cookies {
		parts = append(parts, c.Name+"="+c.Value)
	}
	return strings.Join(parts, "; ")
}

func parseAnnouncementTime(values ...string) *time.Time {
	for _, raw := range values {
		raw = strings.TrimSpace(raw)
		if raw == "" || raw == "0" {
			continue
		}
		if t, ok := parseFlexibleTime(raw); ok {
			return &t
		}
	}
	return nil
}

func parseFlexibleTime(raw string) (time.Time, bool) {
	if raw == "" {
		return time.Time{}, false
	}
	layouts := []string{
		time.RFC3339,
		time.RFC3339Nano,
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, raw); err == nil {
			return t, true
		}
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		switch {
		case n > 1e12:
			return time.UnixMilli(n), true
		case n > 1e9:
			return time.Unix(n, 0), true
		}
	}
	return time.Time{}, false
}

func newAPIAnnouncementSourceKey(id any, parts ...string) string {
	if id != nil {
		switch v := id.(type) {
		case string:
			if s := strings.TrimSpace(v); s != "" {
				return "id:" + s
			}
		case float64:
			if v != 0 {
				return "id:" + strconv.FormatInt(int64(v), 10)
			}
		default:
			s := strings.TrimSpace(fmt.Sprint(v))
			if s != "" && s != "<nil>" && s != "0" {
				return "id:" + s
			}
		}
	}
	return hashAnnouncementKey(parts...)
}

func hashAnnouncementKey(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(strings.TrimSpace(p)))
		h.Write([]byte{0})
	}
	return "hash:" + hex.EncodeToString(h.Sum(nil))
}

func dedupeAnnouncements(items []connector.AnnouncementResult) []connector.AnnouncementResult {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]connector.AnnouncementResult, 0, len(items))
	for _, item := range items {
		key := strings.TrimSpace(item.SourceKey)
		if key == "" {
			key = hashAnnouncementKey(item.Title, item.Content, item.Type, item.Link)
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		item.SourceKey = key
		out = append(out, item)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].PublishedAt == nil || out[j].PublishedAt == nil {
			return i < j
		}
		return out[i].PublishedAt.After(*out[j].PublishedAt)
	})
	return out
}

func (c *Client) newAPIGroupMap(ctx context.Context, ch *connector.Channel, session *connector.AuthSession) (map[string]connector.APIKeyGroup, error) {
	body, err := c.getJSON(ctx, strings.TrimRight(ch.SiteURL, "/")+"/api/user/self/groups", session)
	if err != nil {
		return nil, fmt.Errorf("newapi api key groups: %w", err)
	}
	raw := map[string]struct {
		Ratio json.RawMessage `json:"ratio"`
		Desc  string          `json:"desc"`
	}{}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("newapi api key groups decode: %w", err)
	}
	out := make(map[string]connector.APIKeyGroup, len(raw))
	for name, v := range raw {
		var ratio float64
		if err := json.Unmarshal(v.Ratio, &ratio); err != nil {
			continue
		}
		out[name] = connector.APIKeyGroup{
			Name:        name,
			Description: v.Desc,
			Ratio:       ratio,
		}
	}
	return out, nil
}

type newAPIToken struct {
	ID                 int     `json:"id"`
	Key                string  `json:"key"`
	Status             int     `json:"status"`
	Name               string  `json:"name"`
	CreatedTime        int64   `json:"created_time"`
	AccessedTime       int64   `json:"accessed_time"`
	ExpiredTime        int64   `json:"expired_time"`
	RemainQuota        int     `json:"remain_quota"`
	UsedQuota          int     `json:"used_quota"`
	UnlimitedQuota     bool    `json:"unlimited_quota"`
	ModelLimitsEnabled bool    `json:"model_limits_enabled"`
	ModelLimits        string  `json:"model_limits"`
	AllowIPs           *string `json:"allow_ips"`
	Group              string  `json:"group"`
	CrossGroupRetry    bool    `json:"cross_group_retry"`
}

func (t newAPIToken) toConnector() connector.APIKey {
	var createdAt *time.Time
	if t.CreatedTime > 0 {
		v := time.Unix(t.CreatedTime, 0)
		createdAt = &v
	}
	var lastUsedAt *time.Time
	if t.AccessedTime > 0 {
		v := time.Unix(t.AccessedTime, 0)
		lastUsedAt = &v
	}
	allowIPs := ""
	if t.AllowIPs != nil {
		allowIPs = *t.AllowIPs
	}
	return connector.APIKey{
		ID:                 int64(t.ID),
		Key:                t.Key,
		Name:               t.Name,
		Status:             newAPITokenStatusToString(t.Status),
		Group:              t.Group,
		Quota:              float64(t.RemainQuota),
		QuotaUsed:          float64(t.UsedQuota),
		UnlimitedQuota:     t.UnlimitedQuota,
		ExpiredTime:        t.ExpiredTime,
		CreatedAt:          createdAt,
		LastUsedAt:         lastUsedAt,
		AllowIPs:           allowIPs,
		ModelLimitsEnabled: t.ModelLimitsEnabled,
		ModelLimits:        t.ModelLimits,
		CrossGroupRetry:    t.CrossGroupRetry,
	}
}

func buildNewAPICreateToken(req connector.APIKeyCreateRequest) map[string]any {
	body := map[string]any{
		"name":                 strings.TrimSpace(req.Name),
		"expired_time":         valueOr(req.ExpiredTime, int64(-1)),
		"remain_quota":         valueOr(req.RemainQuota, 0),
		"unlimited_quota":      valueOr(req.UnlimitedQuota, false),
		"model_limits_enabled": valueOr(req.ModelLimitsEnabled, false),
		"model_limits":         req.ModelLimits,
		"allow_ips":            req.AllowIPs,
		"group":                req.Group,
		"cross_group_retry":    valueOr(req.CrossGroupRetry, false),
	}
	if strings.TrimSpace(req.CustomKey) != "" {
		body["custom_key"] = strings.TrimSpace(req.CustomKey)
	}
	return body
}

func buildNewAPIUpdateToken(id int64, req connector.APIKeyUpdateRequest) map[string]any {
	body := map[string]any{"id": int(id)}
	if req.Name != nil {
		body["name"] = strings.TrimSpace(*req.Name)
	}
	if req.Status != nil {
		body["status"] = newAPITokenStatusFromString(*req.Status)
	}
	if req.Group != nil {
		body["group"] = strings.TrimSpace(*req.Group)
	}
	if req.RemainQuota != nil {
		body["remain_quota"] = *req.RemainQuota
	}
	if req.UnlimitedQuota != nil {
		body["unlimited_quota"] = *req.UnlimitedQuota
	}
	if req.ExpiredTime != nil {
		body["expired_time"] = *req.ExpiredTime
	}
	if req.ModelLimitsEnabled != nil {
		body["model_limits_enabled"] = *req.ModelLimitsEnabled
	}
	if req.ModelLimits != nil {
		body["model_limits"] = *req.ModelLimits
	}
	if req.AllowIPs != nil {
		body["allow_ips"] = *req.AllowIPs
	}
	if req.CrossGroupRetry != nil {
		body["cross_group_retry"] = *req.CrossGroupRetry
	}
	return body
}

func decodeNewAPIWrite(body []byte, prefix string) error {
	_, err := decodeNewAPIWriteData(body, prefix)
	return err
}

func decodeNewAPIWriteData(body []byte, prefix string) (json.RawMessage, error) {
	var wrapped newapiResp
	if err := json.Unmarshal(body, &wrapped); err != nil {
		return nil, fmt.Errorf("%s decode: %w", prefix, err)
	}
	if !wrapped.Success {
		msg := strings.TrimSpace(wrapped.Message)
		if msg == "" {
			msg = newAPIStringFromRaw(wrapped.Data)
		}
		if msg == "" {
			msg = prefix + " failed"
		}
		return nil, errors.New(msg)
	}
	return wrapped.Data, nil
}

func newAPITokenStatusToString(status int) string {
	switch status {
	case 1:
		return "active"
	case 2:
		return "disabled"
	case 3:
		return "expired"
	case 4:
		return "quota_exhausted"
	default:
		return "unknown"
	}
}

func newAPITokenStatusFromString(status string) int {
	switch strings.TrimSpace(status) {
	case "active":
		return 1
	case "disabled":
		return 2
	case "expired":
		return 3
	case "quota_exhausted":
		return 4
	default:
		return 0
	}
}

func valueOr[T any](ptr *T, fallback T) T {
	if ptr == nil {
		return fallback
	}
	return *ptr
}

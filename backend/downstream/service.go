package downstream

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

const downstreamSummaryCacheTTL = 15 * time.Second

type summaryCacheEntry struct {
	value     *Summary
	expiresAt time.Time
}

type Service struct {
	items                   *storage.Downstreams
	cipher                  *crypto.Cipher
	http                    *http.Client
	events                  eventbus.Publisher
	margins                 *storage.Margins
	temporaryRatioMu        sync.Mutex
	summaryMu               sync.Mutex
	summaryCache            map[int]summaryCacheEntry
	native                  nativedata.Reader
	nativeAutomation        bool
	nativePricingAutomation bool
	nativeTemporaryPricing  bool
	nativePricing           bool
	nativeStrategyPricing   bool
	nativeControls          bool
	nativeRelayKeys         bool
	nativeRelayKeySlots     bool
	nativeID                uint
	nativeKeys              *storage.NativeKeys
	nativeKeyMetadata       nativeKeyMetadataReader
	nativeMatchMu           sync.Mutex
	nativeLogsRepo          *storage.NativeLogs
}

func (s *Service) SetEventPublisher(p eventbus.Publisher) {
	if p == nil {
		s.events = eventbus.NopPublisher{}
		return
	}
	s.events = p
}

func (s *Service) publish(ctx context.Context, event eventbus.Event) {
	if s.events != nil {
		_ = s.events.Publish(ctx, event)
	}
}

type SaveInput struct {
	Name                  string
	SiteURL               string
	UserID                string
	AccessToken           string
	Enabled               bool
	ExcludedUserIDs       []string
	ExcludedUserIDsSet    bool
	ExcludePeriodConsumed bool
	ExcludeTotalBalance   bool
	ExcludeTotalConsumed  bool
	ExcludeMargin         bool
}

// DecodeExcludedUserIDs returns the configured downstream user exclusion list.
// Empty or invalid legacy values mean no users are excluded.
func DecodeExcludedUserIDs(raw string) []string {
	value := strings.TrimSpace(raw)
	if value == "" {
		return nil
	}
	var ids []string
	if err := json.Unmarshal([]byte(value), &ids); err != nil {
		ids = strings.FieldsFunc(value, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' || r == '\t' || r == ' ' })
	}
	return normalizeExcludedUserIDs(ids, nil)
}

func normalizeExcludedUserIDs(ids []string, fallback []string) []string {
	out := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	if len(out) == 0 && fallback != nil {
		return normalizeExcludedUserIDs(fallback, nil)
	}
	return out
}

func encodeExcludedUserIDs(ids []string) string {
	data, _ := json.Marshal(normalizeExcludedUserIDs(ids, nil))
	return string(data)
}

type ProbeResult struct {
	Version string `json:"version,omitempty"`
	Role    int    `json:"role,omitempty"`
}

type KeyBindingConflictError struct {
	Binding storage.DownstreamKeyBinding
}

func (e *KeyBindingConflictError) Error() string {
	return fmt.Sprintf("该上游 Key 已绑定下游渠道 %s", e.Binding.DownstreamChannelName)
}

type Summary struct {
	UserCount           int       `json:"user_count"`
	ActiveUserCount     int       `json:"active_user_count"`
	TotalBalance        float64   `json:"total_balance"`
	TotalConsumed       float64   `json:"total_consumed"`
	PeriodConsumed      float64   `json:"period_consumed"`
	ChannelCount        int       `json:"channel_count"`
	EnabledChannelCount int       `json:"enabled_channel_count"`
	PeriodDays          int       `json:"period_days"`
	PeriodStart         time.Time `json:"period_start"`
	PeriodEnd           time.Time `json:"period_end"`
	RefreshedAt         time.Time `json:"refreshed_at"`
}

type RemoteChannel struct {
	ID                         int64                          `json:"id"`
	Name                       string                         `json:"name"`
	Type                       int                            `json:"type"`
	Status                     int                            `json:"status"`
	Models                     string                         `json:"models"`
	Priority                   int                            `json:"priority"`
	Weight                     int                            `json:"weight"`
	Group                      string                         `json:"group,omitempty"`
	Groups                     []string                       `json:"groups,omitempty"`
	DownstreamGroupRatios      map[string]float64             `json:"downstream_group_ratios,omitempty"`
	InvalidGroups              []string                       `json:"invalid_groups,omitempty"`
	BaseURL                    *string                        `json:"base_url,omitempty"`
	Balance                    float64                        `json:"balance"`
	Binding                    *storage.DownstreamKeyBinding  `json:"binding,omitempty"`
	NativeAssociationStatus    string                         `json:"native_association_status,omitempty"`
	NativeBinding              bool                           `json:"native_binding,omitempty"`
	NativeKeyDiagnostics       []NativeKeyDiagnostic          `json:"native_key_diagnostics,omitempty"`
	NativeAssociations         []storage.NativeKeyAssociation `json:"native_associations,omitempty"`
	NativeCostAssociations     []storage.NativeKeyAssociation `json:"-"` // Verified observations hidden by legacy UI bindings.
	NativeConfigurationVersion string                         `json:"-"`
}

type ControlState struct {
	Channels    []RemoteChannel    `json:"channels"`
	GroupRatios map[string]float64 `json:"group_ratios"`
	Hash        string             `json:"hash"`
	ObservedAt  time.Time          `json:"observed_at"`
}

type ChannelControlChange struct {
	ID       int64 `json:"id"`
	Priority *int  `json:"priority,omitempty"`
	Weight   *int  `json:"weight,omitempty"`
}

type remoteChannelRaw struct {
	ID       int64           `json:"id"`
	Name     string          `json:"name"`
	Type     int             `json:"type"`
	Status   int             `json:"status"`
	Models   string          `json:"models"`
	Priority int             `json:"priority"`
	Weight   int             `json:"weight"`
	Group    string          `json:"group"`
	Groups   json.RawMessage `json:"groups"`
	BaseURL  *string         `json:"base_url,omitempty"`
	Balance  float64         `json:"balance"`
}

func (raw remoteChannelRaw) toRemoteChannel() RemoteChannel {
	groups := parseRemoteGroups(raw.Groups, raw.Group)
	group := strings.TrimSpace(raw.Group)
	if group == "" && len(groups) > 0 {
		group = groups[0]
	}
	return RemoteChannel{
		ID:       raw.ID,
		Name:     raw.Name,
		Type:     raw.Type,
		Status:   raw.Status,
		Models:   raw.Models,
		Priority: raw.Priority,
		Weight:   raw.Weight,
		Group:    group,
		Groups:   groups,
		BaseURL:  raw.BaseURL,
		Balance:  raw.Balance,
	}
}

func parseRemoteGroups(raw json.RawMessage, legacy string) []string {
	out := make([]string, 0, 2)
	seen := make(map[string]struct{})
	add := func(value string) {
		value = strings.TrimSpace(value)
		if value == "" {
			return
		}
		if _, ok := seen[value]; ok {
			return
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	parseString := func(value string) {
		value = strings.TrimSpace(value)
		if value == "" {
			return
		}
		if strings.HasPrefix(value, "[") {
			var values []string
			if err := json.Unmarshal([]byte(value), &values); err == nil {
				for _, item := range values {
					add(item)
				}
				return
			}
		}
		for _, item := range strings.Split(value, ",") {
			add(item)
		}
	}

	if len(raw) > 0 && strings.TrimSpace(string(raw)) != "null" {
		var values []string
		if err := json.Unmarshal(raw, &values); err == nil {
			for _, item := range values {
				add(item)
			}
		} else {
			var value string
			if err := json.Unmarshal(raw, &value); err == nil {
				parseString(value)
			}
		}
	}
	if len(out) == 0 {
		parseString(legacy)
	}
	return out
}

func NewService(items *storage.Downstreams, cipher *crypto.Cipher) *Service {
	// 出站守卫：下游地址已有 normalizeSiteURL 做形态校验，这里补连接层防护，
	// 拦截重定向到内网与 DNS rebinding。
	guarded, err := egressGuard.HTTPClient(30*time.Second, "")
	if err != nil {
		// 守卫构造失败（DefaultTransport 断言失败）时退回普通 client；
		// 该分支在标准库不变的情况下不可达。
		guarded = &http.Client{Timeout: 30 * time.Second}
	}
	return &Service{
		items:        items,
		cipher:       cipher,
		http:         guarded,
		summaryCache: make(map[int]summaryCacheEntry),
	}
}

func (s *Service) SetMarginRepository(margins *storage.Margins) { s.margins = margins }

func (s *Service) invalidateSummaryCache() {
	s.summaryMu.Lock()
	s.summaryCache = make(map[int]summaryCacheEntry)
	s.summaryMu.Unlock()
}

func (s *Service) Get() (*storage.Downstream, error) { return s.items.Get() }

func (s *Service) Save(input SaveInput) (*storage.Downstream, error) {
	if s.native != nil {
		item, err := s.nativeItem(false)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(input.AccessToken) != "" || !sameNativeSite(input.SiteURL, item.SiteURL) || input.UserID != item.UserID {
			return nil, errors.New("本地下游由 NewAPI 自动提供，不能修改地址或凭据")
		}
		if input.ExcludedUserIDsSet {
			if len(input.ExcludedUserIDs) > 500 {
				return nil, errors.New("本地统计最多排除 500 个用户")
			}
			for _, raw := range input.ExcludedUserIDs {
				id, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
				if err != nil || id < 1 {
					return nil, errors.New("排除用户必须使用有效的 NewAPI 用户 ID")
				}
			}
		}
	}
	name := strings.TrimSpace(input.Name)
	if name == "" {
		return nil, errors.New("下游名称不能为空")
	}
	siteURL, err := normalizeSiteURL(input.SiteURL)
	if err != nil {
		return nil, err
	}
	userID := strings.TrimSpace(input.UserID)
	if userID == "" {
		return nil, errors.New("NewAPI User ID 不能为空")
	}

	item, err := s.items.Get()
	if errors.Is(err, gorm.ErrRecordNotFound) {
		token := strings.TrimSpace(input.AccessToken)
		if token == "" {
			return nil, errors.New("NewAPI 系统访问令牌不能为空")
		}
		ciphertext, err := s.cipher.Encrypt(token)
		if err != nil {
			return nil, fmt.Errorf("encrypt downstream token: %w", err)
		}
		excludedUserIDs := []string{}
		if input.ExcludedUserIDsSet {
			excludedUserIDs = normalizeExcludedUserIDs(input.ExcludedUserIDs, nil)
		}
		item = &storage.Downstream{
			Name: name, Type: "newapi", SiteURL: siteURL, UserID: userID,
			AccessTokenCipher: ciphertext, Enabled: input.Enabled,
			ExcludedUserIDs:       encodeExcludedUserIDs(excludedUserIDs),
			ExcludePeriodConsumed: input.ExcludePeriodConsumed,
			ExcludeTotalBalance:   input.ExcludeTotalBalance,
			ExcludeTotalConsumed:  input.ExcludeTotalConsumed,
			ExcludeMargin:         input.ExcludeMargin,
		}
		if err := s.items.Create(item); err != nil {
			return nil, err
		}
		s.invalidateSummaryCache()
		s.publish(context.Background(), eventbus.Event{
			Type: "downstream.config.updated", Source: "downstream", AggregateType: "downstream", AggregateID: fmt.Sprint(item.ID),
			Summary: "下游配置已创建", Data: map[string]any{"downstream_id": item.ID, "name": item.Name, "site_url": item.SiteURL, "enabled": item.Enabled},
		})
		return item, nil
	}
	if err != nil {
		return nil, err
	}
	if s.native == nil && item.AccessTokenCipher == "" && strings.TrimSpace(input.AccessToken) == "" {
		return nil, errors.New("配置远程下游需要 NewAPI 系统访问令牌")
	}
	item.Name = name
	item.SiteURL = siteURL
	item.UserID = userID
	if s.native == nil {
		item.Type = "newapi"
	}
	item.Enabled = input.Enabled
	if input.ExcludedUserIDsSet {
		item.ExcludedUserIDs = encodeExcludedUserIDs(input.ExcludedUserIDs)
	} else if strings.TrimSpace(item.ExcludedUserIDs) == "" {
		item.ExcludedUserIDs = encodeExcludedUserIDs(nil)
	}
	item.ExcludePeriodConsumed = input.ExcludePeriodConsumed
	item.ExcludeTotalBalance = input.ExcludeTotalBalance
	item.ExcludeTotalConsumed = input.ExcludeTotalConsumed
	item.ExcludeMargin = input.ExcludeMargin
	if token := strings.TrimSpace(input.AccessToken); token != "" {
		ciphertext, err := s.cipher.Encrypt(token)
		if err != nil {
			return nil, fmt.Errorf("encrypt downstream token: %w", err)
		}
		item.AccessTokenCipher = ciphertext
	}
	if err := s.items.Update(item); err != nil {
		return nil, err
	}
	s.invalidateSummaryCache()
	s.publish(context.Background(), eventbus.Event{
		Type: "downstream.config.updated", Source: "downstream", AggregateType: "downstream", AggregateID: fmt.Sprint(item.ID),
		Summary: "下游配置已更新", Data: map[string]any{"downstream_id": item.ID, "name": item.Name, "site_url": item.SiteURL, "enabled": item.Enabled},
	})
	return item, nil
}

func (s *Service) Delete() error {
	if s.native != nil {
		return errors.New("不能删除自动接入的本地下游，可在配置中停用")
	}
	s.invalidateSummaryCache()
	return s.items.Delete()
}

func (s *Service) Test(ctx context.Context) (*ProbeResult, error) {
	if s.native != nil {
		if _, err := s.nativeItem(false); err != nil {
			return nil, err
		}
		capability, err := s.native.Capabilities(ctx)
		if err != nil {
			return nil, err
		}
		return &ProbeResult{Version: capability.Version}, nil
	}
	item, err := s.items.Get()
	if err != nil {
		return nil, err
	}
	token, err := s.cipher.Decrypt(item.AccessTokenCipher)
	if err != nil {
		return nil, fmt.Errorf("decrypt downstream token: %w", err)
	}
	result, probeErr := s.probe(ctx, item.SiteURL, item.UserID, token)
	now := time.Now()
	item.LastTestAt = &now
	if probeErr != nil {
		item.LastError = probeErr.Error()
	} else {
		item.LastError = ""
		item.RemoteVersion = result.Version
		item.RemoteRole = result.Role
	}
	if err := s.items.Update(item); err != nil {
		return nil, err
	}
	event := eventbus.Event{
		Type: "downstream.connection.succeeded", Source: "downstream", AggregateType: "downstream", AggregateID: fmt.Sprint(item.ID),
		Summary: "下游连接测试成功", Data: map[string]any{"downstream_id": item.ID, "version": item.RemoteVersion, "role": item.RemoteRole},
	}
	if probeErr != nil {
		event.Type = "downstream.connection.failed"
		event.Severity = eventbus.SeverityError
		event.Summary = "下游连接测试失败"
		event.Data = map[string]any{"downstream_id": item.ID, "error": probeErr.Error()}
	}
	s.publish(ctx, event)
	return result, probeErr
}

func (s *Service) Summary(ctx context.Context, days int) (*Summary, error) {
	if days < 1 || days > 365 {
		return nil, errors.New("统计周期必须在 1 到 365 天之间")
	}
	now := time.Now()
	s.summaryMu.Lock()
	if cached, ok := s.summaryCache[days]; ok && now.Before(cached.expiresAt) {
		value := *cached.value
		s.summaryMu.Unlock()
		return &value, nil
	}
	// Keep the lock during a cache miss so concurrent page widgets share one
	// expensive remote aggregation instead of multiplying the downstream load.
	defer s.summaryMu.Unlock()
	if s.native != nil {
		item, err := s.nativeItem(true)
		if err != nil {
			return nil, err
		}
		result, err := s.nativeSummary(ctx, days, item)
		if err != nil {
			return nil, err
		}
		s.summaryCache[days] = summaryCacheEntry{value: result, expiresAt: time.Now().Add(downstreamSummaryCacheTTL)}
		return result, nil
	}
	item, err := s.items.Get()
	if err != nil {
		return nil, err
	}
	if !item.Enabled {
		return nil, errors.New("下游实例已停用")
	}
	token, err := s.cipher.Decrypt(item.AccessTokenCipher)
	if err != nil {
		return nil, fmt.Errorf("decrypt downstream token: %w", err)
	}

	statusBody, err := s.get(ctx, item.SiteURL+"/api/status", "", "")
	if err != nil {
		return nil, fmt.Errorf("读取下游计费配置失败: %w", err)
	}
	var status struct {
		Data struct {
			QuotaPerUnit float64 `json:"quota_per_unit"`
		} `json:"data"`
	}
	if err := json.Unmarshal(statusBody, &status); err != nil || status.Data.QuotaPerUnit <= 0 {
		return nil, errors.New("下游返回了无效的 quota_per_unit")
	}

	excludedUserIDs := excludedUserIDSet(DecodeExcludedUserIDs(item.ExcludedUserIDs))
	userCount, activeUserCount, balanceQuota, consumedQuota, err := s.aggregateUsers(ctx, item.SiteURL, item.UserID, token, excludedUserIDs, item.ExcludeTotalBalance, item.ExcludeTotalConsumed)
	if err != nil {
		return nil, err
	}

	now = time.Now()
	periodStart := startOfPeriod(now, days)
	periodQuota, err := s.periodConsumption(ctx, item.SiteURL, item.UserID, token, periodStart, now, excludedUserIDs, item.ExcludePeriodConsumed)
	if err != nil {
		return nil, err
	}
	channelCount, err := s.channelCount(ctx, item.SiteURL, item.UserID, token, "")
	if err != nil {
		return nil, err
	}
	enabledChannelCount, err := s.channelCount(ctx, item.SiteURL, item.UserID, token, "enabled")
	if err != nil {
		return nil, err
	}

	result := &Summary{
		UserCount:           userCount,
		ActiveUserCount:     activeUserCount,
		TotalBalance:        round4(balanceQuota / status.Data.QuotaPerUnit),
		TotalConsumed:       round4(consumedQuota / status.Data.QuotaPerUnit),
		PeriodConsumed:      round4(periodQuota / status.Data.QuotaPerUnit),
		ChannelCount:        channelCount,
		EnabledChannelCount: enabledChannelCount,
		PeriodDays:          days,
		PeriodStart:         periodStart,
		PeriodEnd:           now,
		RefreshedAt:         now,
	}
	s.summaryCache[days] = summaryCacheEntry{value: result, expiresAt: time.Now().Add(downstreamSummaryCacheTTL)}
	return result, nil
}

func (s *Service) ListChannels(ctx context.Context) ([]RemoteChannel, error) {
	if s.native != nil {
		state, err := s.nativeState(ctx, true)
		if err != nil {
			return nil, err
		}
		return state.Channels, nil
	}
	item, token, err := s.credentials()
	if err != nil {
		return nil, err
	}
	if !item.Enabled {
		return nil, errors.New("下游实例已停用")
	}
	channels, err := s.listChannels(ctx, item, token)
	if err != nil {
		return nil, err
	}
	groupRatios, err := s.readGroupRatios(ctx, item.SiteURL, item.UserID, token)
	if err != nil {
		return nil, err
	}
	attachDownstreamGroupRatios(channels, groupRatios)
	return channels, nil
}

func (s *Service) listChannels(ctx context.Context, item *storage.Downstream, token string) ([]RemoteChannel, error) {
	const pageSize = 100
	channels := make([]RemoteChannel, 0)
	for page := 1; ; page++ {
		endpoint := item.SiteURL + "/api/channel/?p=" + strconv.Itoa(page) + "&page_size=" + strconv.Itoa(pageSize)
		body, err := s.get(ctx, endpoint, item.UserID, token)
		if err != nil {
			return nil, fmt.Errorf("读取下游渠道失败: %w", err)
		}
		var response struct {
			Data struct {
				Items []remoteChannelRaw `json:"items"`
				Total int                `json:"total"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return nil, fmt.Errorf("解析下游渠道失败: %w", err)
		}
		for _, raw := range response.Data.Items {
			channels = append(channels, raw.toRemoteChannel())
		}
		if len(response.Data.Items) == 0 || len(channels) >= response.Data.Total {
			break
		}
	}

	bindings, err := s.items.ListKeyBindings(item.ID)
	if err != nil {
		return nil, err
	}
	byChannel := make(map[int64]storage.DownstreamKeyBinding, len(bindings))
	for _, binding := range bindings {
		byChannel[binding.DownstreamChannelID] = binding
	}
	for i := range channels {
		if binding, ok := byChannel[channels[i].ID]; ok {
			copy := binding
			channels[i].Binding = &copy
		}
	}
	return channels, nil
}

// ReadControlState reads the complete NewAPI state used by the strategy planner.
// The hash is used as an optimistic concurrency token before execution.
func (s *Service) ReadControlState(ctx context.Context) (*ControlState, error) {
	return s.readControlState(ctx, true)
}

func (s *Service) readControlState(ctx context.Context, requireEnabled bool) (*ControlState, error) {
	if s.native != nil {
		return s.nativeState(ctx, requireEnabled)
	}
	item, token, err := s.credentials()
	if err != nil {
		return nil, err
	}
	if requireEnabled && !item.Enabled {
		return nil, errors.New("下游实例已停用")
	}
	channels, err := s.listChannels(ctx, item, token)
	if err != nil {
		return nil, err
	}
	groupRatios, err := s.readGroupRatios(ctx, item.SiteURL, item.UserID, token)
	if err != nil {
		return nil, err
	}
	attachDownstreamGroupRatios(channels, groupRatios)
	state := &ControlState{Channels: channels, GroupRatios: groupRatios, ObservedAt: time.Now()}
	state.Hash = controlStateHash(state.Channels, state.GroupRatios)
	return state, nil
}

func attachDownstreamGroupRatios(channels []RemoteChannel, groupRatios map[string]float64) {
	for i := range channels {
		channels[i].InvalidGroups = nil
		if len(channels[i].Groups) == 0 {
			continue
		}
		channels[i].DownstreamGroupRatios = make(map[string]float64, len(channels[i].Groups))
		for _, group := range channels[i].Groups {
			ratio, configured := groupRatios[group]
			if !configured {
				channels[i].InvalidGroups = append(channels[i].InvalidGroups, group)
				continue
			}
			channels[i].DownstreamGroupRatios[group] = ratio
		}
	}
}

func (s *Service) UpdateChannelControl(ctx context.Context, change ChannelControlChange) error {
	if change.ID <= 0 || (change.Priority == nil && change.Weight == nil) {
		return errors.New("下游渠道控制变更无效")
	}
	item, token, err := s.credentials()
	if err != nil {
		return err
	}
	payload, err := json.Marshal(change)
	if err != nil {
		return err
	}
	if _, err := s.request(ctx, http.MethodPut, item.SiteURL+"/api/channel/", item.UserID, token, payload); err != nil {
		return fmt.Errorf("更新下游渠道路由失败: %w", err)
	}
	s.publish(ctx, eventbus.Event{
		Type: "downstream.control.updated", Source: "downstream", AggregateType: "downstream_channel", AggregateID: fmt.Sprint(change.ID),
		Summary: "下游渠道控制已更新", Data: map[string]any{"downstream_channel_id": change.ID, "priority": change.Priority, "weight": change.Weight},
	})
	return nil
}

func (s *Service) UpdateGroupRatio(ctx context.Context, group string, ratio float64, expectedHash string) error {
	return s.updateGroupRatio(ctx, group, ratio, expectedHash, true)
}

func (s *Service) updateGroupRatio(ctx context.Context, group string, ratio float64, expectedHash string, requireEnabled bool) error {
	group = strings.TrimSpace(group)
	if group == "" || ratio < 0 || !validFinite(ratio) {
		return errors.New("分组或倍率无效")
	}
	state, err := s.readControlState(ctx, requireEnabled)
	if err != nil {
		return err
	}
	if expectedHash != "" && state.Hash != expectedHash {
		return errors.New("下游配置已被修改，请重新生成建议")
	}
	if !controlStateHasGroup(state, group) {
		return errors.New("下游分组未配置收费倍率")
	}
	previousRatio := controlStateGroupRatio(state, group)
	state.GroupRatios[group] = ratio
	value, err := json.Marshal(state.GroupRatios)
	if err != nil {
		return err
	}
	item, token, err := s.credentials()
	if err != nil {
		return err
	}
	payload, err := json.Marshal(map[string]string{"key": "GroupRatio", "value": string(value)})
	if err != nil {
		return err
	}
	if _, err := s.request(ctx, http.MethodPut, item.SiteURL+"/api/option/", item.UserID, token, payload); err != nil {
		return fmt.Errorf("更新下游分组倍率失败: %w", err)
	}
	s.publish(ctx, eventbus.Event{
		Type: "downstream.group_ratio.updated", Source: "downstream", AggregateType: "downstream_group", AggregateID: group,
		Summary: "下游分组倍率已更新", Data: map[string]any{"group": group, "ratio": ratio, "previous_ratio": previousRatio},
	})
	return nil
}

func (s *Service) readGroupRatios(ctx context.Context, siteURL, userID, token string) (map[string]float64, error) {
	body, err := s.get(ctx, siteURL+"/api/option/", userID, token)
	if err != nil {
		return nil, fmt.Errorf("读取下游分组倍率失败: %w", err)
	}
	var response struct {
		Data []struct {
			Key   string          `json:"key"`
			Value json.RawMessage `json:"value"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, fmt.Errorf("解析下游分组倍率失败: %w", err)
	}
	ratios := map[string]float64{}
	for _, option := range response.Data {
		if option.Key != "GroupRatio" {
			continue
		}
		var raw string
		if err := json.Unmarshal(option.Value, &raw); err == nil {
			_ = json.Unmarshal([]byte(raw), &ratios)
		} else {
			_ = json.Unmarshal(option.Value, &ratios)
		}
		break
	}
	if ratios == nil {
		ratios = map[string]float64{}
	}
	return ratios, nil
}

func controlStateHash(channels []RemoteChannel, ratios map[string]float64) string {
	type hashChannel struct {
		ID                   int64    `json:"id"`
		Status               int      `json:"status"`
		Priority             int      `json:"priority"`
		Weight               int      `json:"weight"`
		Groups               []string `json:"groups"`
		Models               string   `json:"models"`
		ConfigurationVersion string   `json:"configuration_version,omitempty"`
	}
	items := make([]hashChannel, 0, len(channels))
	for _, channel := range channels {
		items = append(items, hashChannel{ID: channel.ID, Status: channel.Status, Priority: channel.Priority, Weight: channel.Weight, Groups: channel.Groups, Models: channel.Models, ConfigurationVersion: channel.NativeConfigurationVersion})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	data, _ := json.Marshal(struct {
		Channels []hashChannel      `json:"channels"`
		Ratios   map[string]float64 `json:"ratios"`
	}{items, ratios})
	sum := sha256.Sum256(data)
	return fmt.Sprintf("%x", sum[:])
}

func (s *Service) BindChannel(ctx context.Context, downstreamChannelID int64, downstreamChannelName string, upstream storage.Channel, key connector.APIKey, plaintext string) (*storage.DownstreamKeyBinding, error) {
	if downstreamChannelID <= 0 || upstream.ID == 0 || key.ID <= 0 {
		return nil, errors.New("渠道或 Key ID 无效")
	}
	plaintext = strings.TrimSpace(plaintext)
	if plaintext == "" {
		return nil, errors.New("上游未返回完整 Key")
	}
	item, token, err := s.credentials()
	if err != nil {
		return nil, err
	}
	if conflict, conflictErr := s.items.FindKeyBindingConflict(item.ID, downstreamChannelID, upstream.ID, key.ID); conflictErr == nil {
		return nil, &KeyBindingConflictError{Binding: *conflict}
	} else if !errors.Is(conflictErr, gorm.ErrRecordNotFound) {
		return nil, conflictErr
	}
	downstreamChannelName = strings.TrimSpace(downstreamChannelName)
	if downstreamChannelName == "" {
		downstreamChannelName = "#" + strconv.FormatInt(downstreamChannelID, 10)
	}

	payload, err := json.Marshal(map[string]any{"id": downstreamChannelID, "key": plaintext})
	if err != nil {
		return nil, err
	}
	group := key.GroupName
	if strings.TrimSpace(group) == "" {
		group = key.Group
	}
	key.Name = strings.TrimSpace(key.Name)
	if key.Name == "" {
		key.Name = "#" + strconv.FormatInt(key.ID, 10)
	}
	key.Status = strings.TrimSpace(key.Status)
	if key.Status == "" {
		key.Status = "unknown"
	}
	binding := &storage.DownstreamKeyBinding{
		DownstreamID: item.ID, DownstreamChannelID: downstreamChannelID, DownstreamChannelName: downstreamChannelName,
		UpstreamChannelID: upstream.ID, UpstreamChannelName: upstream.Name,
		UpstreamKeyID: key.ID, UpstreamKeyName: key.Name, UpstreamKeyStatus: key.Status,
		UpstreamGroupID: key.GroupID, UpstreamKeyGroup: group,
		UpstreamGroupDescription: key.GroupDescription, UpstreamRatio: key.GroupRatio,
	}
	unlock := storage.LockProbeKeyAccount(upstream.ID)
	defer unlock()
	if err := s.items.BindAvailableKey(ctx, binding, func() error {
		if _, err := s.request(ctx, http.MethodPut, item.SiteURL+"/api/channel/", item.UserID, token, payload); err != nil {
			return fmt.Errorf("更新下游渠道 Key 失败: %w", err)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("保存绑定关系失败，请核对下游当前 Key: %w", err)
	}
	s.publish(ctx, eventbus.Event{
		Type: "downstream.channel.bound", Source: "downstream", AggregateType: "downstream_channel", AggregateID: fmt.Sprint(downstreamChannelID),
		Summary: "上下游渠道已绑定", Data: map[string]any{
			"downstream_channel_id": downstreamChannelID, "downstream_channel_name": downstreamChannelName,
			"upstream_channel_id": upstream.ID, "upstream_channel_name": upstream.Name, "upstream_key_id": key.ID,
		},
	})
	return binding, nil
}

func (s *Service) SetBindingRatioOverride(downstreamChannelID int64, ratio *float64, mode string, currentRatio float64) (*storage.DownstreamKeyBinding, error) {
	if downstreamChannelID <= 0 {
		return nil, errors.New("下游渠道 ID 无效")
	}
	item, _, err := s.credentials()
	if err != nil {
		return nil, err
	}
	var binding *storage.DownstreamKeyBinding
	if ratio == nil {
		binding, err = s.items.SetKeyBindingRatioOverride(item.ID, downstreamChannelID, nil, "", nil)
	} else {
		if *ratio <= 0 || currentRatio <= 0 {
			return nil, errors.New("覆写倍率和当前上游倍率必须大于 0")
		}
		if mode != "until_change" && mode != "always" {
			return nil, errors.New("覆写模式无效")
		}
		base := currentRatio
		binding, err = s.items.SetKeyBindingRatioOverride(item.ID, downstreamChannelID, ratio, mode, &base)
	}
	if err != nil {
		return nil, err
	}
	var ratioValue any
	if binding.UpstreamRatioOverride != nil {
		ratioValue = *binding.UpstreamRatioOverride
	}
	s.publish(context.Background(), eventbus.Event{
		Type:          "downstream.binding.ratio_override_changed",
		Source:        "downstream",
		AggregateType: "downstream_channel",
		AggregateID:   fmt.Sprint(downstreamChannelID),
		Summary:       "绑定上游倍率覆写已更新",
		Data: map[string]any{
			"downstream_id":         item.ID,
			"downstream_channel_id": downstreamChannelID,
			"upstream_channel_id":   binding.UpstreamChannelID,
			"ratio":                 ratioValue,
			"mode":                  binding.UpstreamRatioOverrideMode,
		},
	})
	return binding, nil
}

func (s *Service) UnbindChannel(ctx context.Context, downstreamChannelID int64) error {
	_, err := s.UnbindChannelWithVersion(ctx, downstreamChannelID, "", "system")
	return err
}

func (s *Service) credentials() (*storage.Downstream, string, error) {
	if s.native != nil {
		return nil, "", ErrNativeWriteNotReady
	}
	item, err := s.items.Get()
	if err != nil {
		return nil, "", err
	}
	token, err := s.cipher.Decrypt(item.AccessTokenCipher)
	if err != nil {
		return nil, "", fmt.Errorf("decrypt downstream token: %w", err)
	}
	return item, token, nil
}

func excludedUserIDSet(ids []string) map[string]struct{} {
	out := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id != "" {
			out[id] = struct{}{}
		}
	}
	return out
}

func isExcludedUser(raw json.RawMessage, excluded map[string]struct{}) bool {
	if len(excluded) == 0 || len(raw) == 0 {
		return false
	}
	id := normalizeRemoteUserID(raw)
	if id == "" {
		return false
	}
	_, ok := excluded[id]
	return ok
}

func normalizeRemoteUserID(raw json.RawMessage) string {
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return strings.TrimSpace(text)
	}
	var integer int64
	if err := json.Unmarshal(raw, &integer); err == nil {
		return strconv.FormatInt(integer, 10)
	}
	var number float64
	if err := json.Unmarshal(raw, &number); err == nil {
		if number == float64(int64(number)) {
			return strconv.FormatInt(int64(number), 10)
		}
		return strconv.FormatFloat(number, 'f', -1, 64)
	}
	return ""
}

func (s *Service) aggregateUsers(ctx context.Context, siteURL, userID, token string, excluded map[string]struct{}, excludeBalance, excludeConsumed bool) (int, int, float64, float64, error) {
	const pageSize = 100
	var total, active int
	var balanceQuota, consumedQuota float64
	for page := 1; ; page++ {
		body, err := s.get(ctx, siteURL+"/api/user/?p="+strconv.Itoa(page)+"&page_size="+strconv.Itoa(pageSize), userID, token)
		if err != nil {
			return 0, 0, 0, 0, fmt.Errorf("读取下游用户失败: %w", err)
		}
		var response struct {
			Data struct {
				Items []struct {
					ID        json.RawMessage `json:"id"`
					Quota     float64         `json:"quota"`
					UsedQuota float64         `json:"used_quota"`
					Status    int             `json:"status"`
				} `json:"items"`
				Total int `json:"total"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return 0, 0, 0, 0, fmt.Errorf("解析下游用户失败: %w", err)
		}
		if page == 1 {
			total = response.Data.Total
		}
		for _, user := range response.Data.Items {
			excludedUser := isExcludedUser(user.ID, excluded)
			if !excludeBalance || !excludedUser {
				balanceQuota += user.Quota
			}
			if !excludeConsumed || !excludedUser {
				consumedQuota += user.UsedQuota
			}
			if user.Status == 1 {
				active++
			}
		}
		if len(response.Data.Items) == 0 || page*pageSize >= total {
			break
		}
	}
	return total, active, balanceQuota, consumedQuota, nil
}

func (s *Service) periodConsumption(ctx context.Context, siteURL, userID, token string, start, end time.Time, excluded map[string]struct{}, excludeUsers bool) (float64, error) {
	if excludeUsers && len(excluded) > 0 {
		return s.periodConsumptionFromLogs(ctx, siteURL, userID, token, start, end, excluded)
	}
	query := url.Values{}
	query.Set("type", "0")
	query.Set("start_timestamp", strconv.FormatInt(start.Unix(), 10))
	query.Set("end_timestamp", strconv.FormatInt(end.Unix(), 10))
	body, err := s.get(ctx, siteURL+"/api/log/stat?"+query.Encode(), userID, token)
	if err != nil {
		return 0, fmt.Errorf("读取下游周期消费失败: %w", err)
	}
	var response struct {
		Data struct {
			Quota float64 `json:"quota"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return 0, fmt.Errorf("解析下游周期消费失败: %w", err)
	}
	return response.Data.Quota, nil
}

func (s *Service) periodConsumptionFromLogs(ctx context.Context, siteURL, userID, token string, start, end time.Time, excluded map[string]struct{}) (float64, error) {
	const pageSize = 100
	var totalQuota float64
	for page := 1; ; page++ {
		query := url.Values{}
		query.Set("p", strconv.Itoa(page))
		query.Set("page_size", strconv.Itoa(pageSize))
		query.Set("type", "0")
		query.Set("start_timestamp", strconv.FormatInt(start.Unix(), 10))
		query.Set("end_timestamp", strconv.FormatInt(end.Unix(), 10))
		body, err := s.get(ctx, siteURL+"/api/log/?"+query.Encode(), userID, token)
		if err != nil {
			return 0, fmt.Errorf("读取下游周期消费日志失败: %w", err)
		}
		var response struct {
			Data struct {
				Items []struct {
					UserID json.RawMessage `json:"user_id"`
					Quota  float64         `json:"quota"`
				} `json:"items"`
				Total int `json:"total"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return 0, fmt.Errorf("解析下游周期消费日志失败: %w", err)
		}
		for _, item := range response.Data.Items {
			if !isExcludedUser(item.UserID, excluded) {
				totalQuota += item.Quota
			}
		}
		if len(response.Data.Items) == 0 || len(response.Data.Items) < pageSize || (response.Data.Total > 0 && page*pageSize >= response.Data.Total) {
			break
		}
	}
	return totalQuota, nil
}

func (s *Service) channelCount(ctx context.Context, siteURL, userID, token, status string) (int, error) {
	query := url.Values{}
	query.Set("p", "1")
	query.Set("page_size", "1")
	if status != "" {
		query.Set("status", status)
	}
	body, err := s.get(ctx, siteURL+"/api/channel/?"+query.Encode(), userID, token)
	if err != nil {
		return 0, fmt.Errorf("读取下游渠道失败: %w", err)
	}
	var response struct {
		Data struct {
			Total int `json:"total"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return 0, fmt.Errorf("解析下游渠道失败: %w", err)
	}
	return response.Data.Total, nil
}

func startOfPeriod(now time.Time, days int) time.Time {
	local := now.In(time.Local)
	start := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, local.Location())
	return start.AddDate(0, 0, -(days - 1))
}

func round4(value float64) float64 {
	return float64(int64(value*10000+0.5)) / 10000
}

func (s *Service) probe(ctx context.Context, siteURL, userID, token string) (*ProbeResult, error) {
	statusBody, err := s.get(ctx, siteURL+"/api/status", "", "")
	if err != nil {
		return nil, fmt.Errorf("读取下游状态失败: %w", err)
	}
	var status struct {
		Data struct {
			Version string `json:"version"`
		} `json:"data"`
	}
	_ = json.Unmarshal(statusBody, &status)

	selfBody, err := s.get(ctx, siteURL+"/api/user/self", userID, token)
	if err != nil {
		return nil, fmt.Errorf("验证下游凭据失败: %w", err)
	}
	var self struct {
		Data struct {
			Role int `json:"role"`
		} `json:"data"`
	}
	if err := json.Unmarshal(selfBody, &self); err != nil {
		return nil, fmt.Errorf("解析下游用户信息失败: %w", err)
	}
	if _, err := s.get(ctx, siteURL+"/api/channel/?p=1&page_size=1", userID, token); err != nil {
		return nil, fmt.Errorf("当前凭据没有渠道读取权限: %w", err)
	}
	if _, err := s.get(ctx, siteURL+"/api/option/", userID, token); err != nil {
		return nil, fmt.Errorf("当前凭据没有 Root 配置读取权限: %w", err)
	}
	return &ProbeResult{Version: status.Data.Version, Role: self.Data.Role}, nil
}

func (s *Service) get(ctx context.Context, endpoint, userID, token string) ([]byte, error) {
	return s.request(ctx, http.MethodGet, endpoint, userID, token, nil)
}

func (s *Service) request(ctx context.Context, method, endpoint, userID, token string, payload []byte) ([]byte, error) {
	if s.native != nil {
		return nil, ErrNativeWriteNotReady
	}
	var bodyReader io.Reader
	if payload != nil {
		bodyReader = strings.NewReader(string(payload))
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "upstream-ops/0.1")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", token)
		req.Header.Set("New-Api-User", userID)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var envelope struct {
		Success *bool  `json:"success"`
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &envelope) == nil && envelope.Success != nil && !*envelope.Success {
		if strings.TrimSpace(envelope.Message) == "" {
			envelope.Message = "NewAPI 请求失败"
		}
		return nil, errors.New(envelope.Message)
	}
	return body, nil
}

func normalizeSiteURL(value string) (string, error) {
	raw := strings.TrimSpace(value)
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", errors.New("下游地址必须是有效的 HTTP 或 HTTPS URL")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("下游地址不能包含凭据、查询参数或片段")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	return strings.TrimRight(parsed.String(), "/"), nil
}

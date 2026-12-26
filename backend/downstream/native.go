package downstream

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

var ErrNativeWriteNotReady = errors.New("本地下游写入能力尚未就绪")

// AttachNative runs before background jobs start. Existing foreign downstreams
// remain remote; an existing self row is adopted without changing its identity,
// encrypted token, exclusions, bindings, or history. No provider request occurs.
func (s *Service) AttachNative(ctx context.Context, reader nativedata.Reader) (bool, error) {
	capability, err := reader.Capabilities(ctx)
	if err != nil {
		return false, err
	}
	if capability.ProtocolVersion != 1 || !capability.LocalReads {
		return false, errors.New("native data protocol unsupported")
	}
	site, err := normalizeSiteURL(capability.SiteURL)
	if err != nil {
		return false, errors.New("native site identity unavailable")
	}
	item, err := s.items.Get()
	if errors.Is(err, gorm.ErrRecordNotFound) {
		item = &storage.Downstream{Name: "当前 NewAPI", Type: "newapi-native", SiteURL: site, UserID: "native", Enabled: true, ExcludedUserIDs: "[]"}
		if err := s.items.Create(item); err != nil {
			return false, err
		}
	} else if err != nil {
		return false, err
	} else if item.Type != "newapi-native" && !sameNativeSite(item.SiteURL, site) {
		return false, nil
	}
	s.native = reader
	s.nativeAutomation = capability.RoutingAutomation
	s.nativePricingAutomation = capability.PricingAutomation
	s.nativePricing = capability.GroupRatioControls
	s.nativeStrategyPricing = capability.StrategyPricingControls
	s.nativeTemporaryPricing = capability.TemporaryGroupRatioControls
	s.nativeControls = capability.ChannelControls && capability.ChannelConfigurationVersions
	s.nativeRelayKeys = capability.RelayKeyControls && capability.ChannelConfigurationVersions
	s.nativeRelayKeySlots = capability.RelayKeySlotControls && s.nativeRelayKeys
	s.nativeID = item.ID
	return true, nil
}

func sameNativeSite(left, right string) bool {
	a, err := url.Parse(left)
	if err != nil {
		return false
	}
	b, err := url.Parse(right)
	if err != nil {
		return false
	}
	return a.User == nil && b.User == nil && a.RawQuery == "" && b.RawQuery == "" && a.Fragment == "" && b.Fragment == "" &&
		strings.EqualFold(a.Scheme, b.Scheme) && strings.EqualFold(a.Host, b.Host) && strings.TrimRight(a.EscapedPath(), "/") == strings.TrimRight(b.EscapedPath(), "/")
}
func (s *Service) NativeDataEnabled() bool { return s.native != nil }

// NativeDownstreamID is the identity verified by AttachNative, including adopted rows.
func (s *Service) NativeDownstreamID() uint { return s.nativeID }

type NativeInventory struct {
	DownstreamID     uint
	Channels         []nativedata.Channel
	GroupRatios      map[string]float64
	MonitoringGroups []string
}

// NativeInventory reads gateway metadata without key reconciliation or provider
// requests. A failed page never becomes an empty/deleted inventory.
func (s *Service) NativeInventory(ctx context.Context) (*NativeInventory, error) {
	if s.native == nil {
		return nil, nil
	}
	if _, err := s.nativeItem(false); err != nil {
		return nil, err
	}
	result := &NativeInventory{DownstreamID: s.nativeID}
	firstPage := true
	for after := int64(0); ; {
		page, err := s.native.Snapshot(ctx, url.Values{"after_id": {strconv.FormatInt(after, 10)}, "limit": {"500"}})
		if err != nil {
			return nil, err
		}
		if page == nil || page.GroupRatios == nil || (result.GroupRatios != nil && !maps.Equal(result.GroupRatios, page.GroupRatios)) {
			return nil, errors.New("native group inventory unavailable or changed during pagination")
		}
		result.GroupRatios = page.GroupRatios
		if firstPage {
			result.MonitoringGroups = page.MonitoringGroups
			firstPage = false
		} else if (result.MonitoringGroups == nil) != (page.MonitoringGroups == nil) || !slices.Equal(result.MonitoringGroups, page.MonitoringGroups) {
			return nil, errors.New("native monitoring groups changed during pagination")
		}
		last := after
		for _, channel := range page.Channels {
			if channel.ID <= last {
				return nil, errors.New("invalid native inventory channel order")
			}
			last = channel.ID
			result.Channels = append(result.Channels, channel)
		}
		if page.NextAfterID == 0 {
			return result, nil
		}
		if page.NextAfterID != last || last <= after {
			return nil, errors.New("invalid native inventory cursor")
		}
		after = last
	}
}

func (s *Service) nativeItem(requireEnabled bool) (*storage.Downstream, error) {
	item, err := s.items.Get()
	if err != nil {
		return nil, err
	}
	if item.ID != s.nativeID {
		return nil, errors.New("native downstream identity changed")
	}
	if requireEnabled && !item.Enabled {
		return nil, errors.New("下游实例已停用")
	}
	return item, nil
}
func (s *Service) nativeState(ctx context.Context, requireEnabled bool) (*ControlState, error) {
	item, err := s.nativeItem(requireEnabled)
	if err != nil {
		return nil, err
	}
	state := &ControlState{Channels: []RemoteChannel{}, ObservedAt: time.Now()}
	for after := int64(0); ; {
		page, err := s.native.Snapshot(ctx, url.Values{"after_id": {strconv.FormatInt(after, 10)}, "limit": {"500"}})
		if err != nil {
			return nil, err
		}
		for _, raw := range page.Channels {
			if s.nativeControls && !nativeConfigurationVersionValid(raw.ConfigurationVersion) {
				return nil, errors.New("本地渠道配置版本不可用")
			}
			state.Channels = append(state.Channels, RemoteChannel{ID: raw.ID, Name: raw.Name, Type: raw.Type, Status: raw.Status, Models: raw.Models, Priority: raw.Priority, Weight: raw.Weight, Group: raw.Group, Groups: parseRemoteGroups(nil, raw.Group), Balance: raw.Balance, NativeConfigurationVersion: raw.ConfigurationVersion})
		}
		state.GroupRatios = page.GroupRatios
		if page.NextAfterID == 0 {
			break
		}
		if page.NextAfterID <= after {
			return nil, errors.New("invalid native channel cursor")
		}
		after = page.NextAfterID
	}
	bindings, err := s.items.ListKeyBindings(item.ID)
	if err != nil {
		return nil, err
	}
	byChannel := map[int64]storage.DownstreamKeyBinding{}
	for _, binding := range bindings {
		byChannel[binding.DownstreamChannelID] = binding
	}
	for i := range state.Channels {
		if binding, ok := byChannel[state.Channels[i].ID]; ok {
			copy := binding
			state.Channels[i].Binding = &copy
		}
	}
	attachDownstreamGroupRatios(state.Channels, state.GroupRatios)
	if err := s.reconcileNativeKeys(ctx, state.Channels); err != nil {
		// Association failure does not disable the established health/log source.
		// Never reuse stale native relations after an unavailable comparison.
		for i := range state.Channels {
			if state.Channels[i].NativeBinding {
				state.Channels[i].Binding, state.Channels[i].NativeBinding = nil, false
			}
			state.Channels[i].NativeAssociations = nil
			state.Channels[i].NativeCostAssociations = nil
			state.Channels[i].NativeKeyDiagnostics = nil
			state.Channels[i].NativeAssociationStatus = "unavailable"
		}
	}
	state.Hash = controlStateHash(state.Channels, state.GroupRatios)
	return state, nil
}

func (s *Service) nativeSummary(ctx context.Context, days int, item *storage.Downstream) (*Summary, error) {
	now := time.Now()
	start := startOfPeriod(now, days)
	query := url.Values{"start": {fmt.Sprint(start.Unix())}, "end": {fmt.Sprint(now.Unix() + 1)}, "exclude": {strings.Join(DecodeExcludedUserIDs(item.ExcludedUserIDs), ",")}}
	for key, value := range map[string]bool{"exclude_balance": item.ExcludeTotalBalance, "exclude_consumed": item.ExcludeTotalConsumed, "exclude_period": item.ExcludePeriodConsumed} {
		if value {
			query.Set(key, "1")
		}
	}
	data, err := s.native.Analytics(ctx, query)
	if err != nil {
		return nil, err
	}
	return &Summary{UserCount: int(data.Users.Total), ActiveUserCount: int(data.Users.Active), TotalBalance: round4(float64(data.Users.BalanceQuota) / data.QuotaPerUnit), TotalConsumed: round4(float64(data.Users.UsedQuota) / data.QuotaPerUnit), PeriodConsumed: round4(float64(data.PeriodConsumedQuota) / data.QuotaPerUnit), ChannelCount: int(data.Channels.Total), EnabledChannelCount: int(data.Channels.Enabled), PeriodDays: days, PeriodStart: start, PeriodEnd: now, RefreshedAt: now}, nil
}

// A cursor is used only within one bounded read. Subsequent scheduled reads keep
// their existing overlap/dedup semantics; this is not a durable commit cursor.
func (s *Service) nativeLogs(ctx context.Context, start, end time.Time, types []int) ([]nativedata.Log, bool, error) {
	if _, err := s.nativeItem(true); err != nil {
		return nil, false, err
	}
	if end.Before(start) || start.Unix() < 0 {
		return nil, false, errors.New("invalid native log interval")
	}
	capability, err := s.native.Capabilities(ctx)
	if err != nil {
		return nil, false, err
	}
	if !capability.LogIdentity || !capability.ConsumeLogsEnabled {
		return nil, false, errors.New("本地请求日志不可用或已关闭")
	}
	if s.nativeLogsRepo != nil {
		rows, complete, handled, err := s.nativeLogsRepo.Read(ctx, s.nativeID, start.Unix(), end.Unix(), types)
		if handled {
			return rows, complete, err
		}
	}
	logs := []nativedata.Log{}
	for from, until := start.Unix(), end.Unix()+1; from < until; {
		to := min(from+86400, until)
		for _, kind := range types {
			for after := int64(0); ; {
				query := url.Values{"start": {fmt.Sprint(from)}, "end": {fmt.Sprint(to)}, "after_id": {fmt.Sprint(after)}, "type": {fmt.Sprint(kind)}, "limit": {"1000"}}
				page, err := s.native.Logs(ctx, query)
				if err != nil {
					return logs, false, err
				}
				if s.nativeLogsRepo != nil {
					if err := s.nativeLogsRepo.AttachRequestEvidence(ctx, s.nativeID, page.Items); err != nil {
						return logs, false, err
					}
				}
				logs = append(logs, page.Items...)
				if page.NextAfterID == 0 {
					break
				}
				if page.NextAfterID <= after {
					return logs, false, errors.New("invalid native log cursor")
				}
				after = page.NextAfterID
			}
		}
		from = to
	}
	return logs, true, nil
}

func (s *Service) nativeHealthLogs(ctx context.Context, start, end time.Time) ([]HealthLog, bool, error) {
	rows, complete, err := s.nativeLogs(ctx, start, end, []int{2, 5})
	logs := make([]HealthLog, 0, len(rows))
	for _, row := range rows {
		logs = append(logs, nativeHealthLog(row))
	}
	return logs, complete, err
}
func (s *Service) nativeMarginLogs(ctx context.Context, start, end time.Time) ([]MarginLog, error) {
	item, err := s.nativeItem(true)
	if err != nil {
		return nil, err
	}
	excluded := map[string]struct{}{}
	if item.ExcludeMargin {
		excluded = excludedUserIDSet(DecodeExcludedUserIDs(item.ExcludedUserIDs))
	}
	rows, complete, err := s.nativeLogs(ctx, start, end, []int{2})
	if err != nil {
		return nil, err
	}
	if !complete {
		return nil, errors.New("原生请求日志覆盖不完整，不能结算")
	}
	// The log feed includes the end second. Only the half-open settlement
	// range may contribute to either revenue or the isolation proof.
	rows = slices.DeleteFunc(rows, func(row nativedata.Log) bool {
		at := time.Unix(row.CreatedAt, 0)
		return at.Before(start) || !at.Before(end)
	})
	// Both ownership and negative evidence are keyed by host log ID.
	// Never let an unidentifiable duplicate borrow a different row's proof.
	seen := make(map[int64]struct{}, len(rows))
	for _, row := range rows {
		if _, exists := seen[row.ID]; row.ID <= 0 || exists {
			return nil, errors.New("原生毛利日志 ID 无效或重复，保留原结算结果")
		}
		seen[row.ID] = struct{}{}
	}
	associations := map[int64]storage.NativeKeyAssociation{}
	var isolated map[int64]bool
	if s.nativeKeys != nil {
		associations, err = s.nativeKeys.RequestAssociations(ctx, s.nativeID, rows)
		if err != nil {
			return nil, err
		}
		isolated, err = s.nativeKeys.IsolatedRequestCosts(ctx, s.nativeID, rows, associations)
		if err != nil {
			return nil, err
		}
	}
	// Even excluded users can contribute to the supplier's bill. A long
	// request can be charged in any hour between selection and completion.
	// An identified request must not suppress checks on unrelated keys.
	type billHour struct {
		hour    int64
		account uint
		key     int64
	}
	uncertain := make(map[billHour]bool)
	for _, row := range rows {
		hour := row.CreatedAt / 3600
		selected := hour
		id := row.RelayKeyIdentity
		if id == nil {
			id = row.CostIdentity
		}
		if id == nil {
			id = row.ExclusionIdentity
		}
		if id != nil && !id.SelectedAt.IsZero() {
			selected = id.SelectedAt.Unix() / 3600
		}
		if selected == hour {
			if len(excluded) == 0 {
				continue
			}
			if _, skip := excluded[fmt.Sprint(row.UserID)]; !skip {
				continue
			}
		}
		owner := associations[row.ID]
		first, last := max(start.Unix()/3600, min(selected, hour)), min(end.Unix()/3600, max(selected, hour))
		for h := first; h <= last; h++ {
			uncertain[billHour{h, owner.UpstreamChannelID, owner.UpstreamKeyID}] = true
		}
	}
	logs := make([]MarginLog, 0, len(rows))
	bases := make(map[uint]string)
	for _, row := range rows {
		userID := fmt.Sprint(row.UserID)
		if _, skip := excluded[userID]; skip {
			continue
		}
		log := MarginLog{ID: row.ID, UserID: userID, CreatedAt: time.Unix(row.CreatedAt, 0), ChannelID: row.ChannelID, GroupName: row.Group, ModelName: row.ModelName, Quota: float64(row.Quota), PromptTokens: row.PromptTokens, CompletionTokens: row.CompletionTokens, CacheTokens: row.CacheTokens, NativeGroupRatio: row.BilledGroupRatio, NativeCoverageComplete: complete}
		log.NativeBillingBasis = row.BillingBasis
		log.NativeIdentityMissing = row.RelayKeyIdentity == nil && row.ExclusionIdentity == nil && row.CostIdentity == nil
		if association, ok := associations[row.ID]; ok {
			hour := row.CreatedAt / 3600
			if (row.RelayKeyIdentity != nil || row.CostIdentity != nil) && !uncertain[billHour{hour: hour}] &&
				!uncertain[billHour{hour, association.UpstreamChannelID, association.UpstreamKeyID}] && association.ID != 0 {
				basis, cached := bases[association.ID]
				if !cached {
					basis = association.AuditBasis()
					bases[association.ID] = basis
				}
				log.NativeAuditBasis = basis
			}
			log.NativeCostIsolated = isolated[row.ID]
			if association.Reason == nativedata.CostOnly {
				log.NativeCostAccountVersion = association.SourceVersion
			}
			log.NativeRechargeMultiplier = association.RechargeMultiplier
			log.NativeRechargeMode = association.RechargeMode
			log.NativeBinding = &storage.DownstreamKeyBinding{DownstreamID: s.nativeID, DownstreamChannelID: row.ChannelID, UpstreamChannelID: association.UpstreamChannelID, UpstreamChannelName: association.UpstreamChannelName, UpstreamKeyID: association.UpstreamKeyID, UpstreamKeyName: association.UpstreamKeyName, UpstreamKeyGroup: association.GroupName, UpstreamRatio: association.Ratio}
		}
		logs = append(logs, log)
	}
	return logs, nil
}

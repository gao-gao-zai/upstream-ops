package margin

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

func (s *Service) nativeEnabled() bool {
	source, ok := s.downstream.(interface{ NativeDataEnabled() bool })
	return ok && source.NativeDataEnabled()
}

type nativeFactKey struct {
	factKey
	usageKey
}
type nativeCostBucket struct {
	usageKey
	unix int64
}

// Ephemeral bindings adapt observations to the original usage collector. They
// never enter the legacy binding table or select a key from an array position.
func nativeCollectionBindings(id uint, channels []downstream.RemoteChannel) []storage.DownstreamKeyBinding {
	out := []storage.DownstreamKeyBinding{}
	seen := map[usageKey]bool{}
	now := time.Now()
	for _, channel := range channels {
		items := []storage.DownstreamKeyBinding{}
		if channel.Binding != nil && !channel.NativeBinding && channel.Binding.UpstreamKeyID > 0 {
			items = append(items, *channel.Binding)
		}
		associations := channel.NativeCostAssociations
		if associations == nil {
			associations = channel.NativeAssociations
		}
		for _, row := range associations {
			if !row.Active || row.UpstreamChannelID == 0 || row.UpstreamKeyID <= 0 || row.Reason != "matched" || row.ValidUntil == nil || !row.ValidUntil.After(now) {
				continue
			}
			items = append(items, storage.DownstreamKeyBinding{DownstreamID: id, DownstreamChannelID: channel.ID, DownstreamChannelName: channel.Name, UpstreamChannelID: row.UpstreamChannelID, UpstreamChannelName: row.UpstreamChannelName, UpstreamKeyID: row.UpstreamKeyID, UpstreamKeyName: row.UpstreamKeyName, UpstreamKeyGroup: row.GroupName, UpstreamRatio: row.Ratio})
		}
		for _, item := range items {
			key := usageKey{item.UpstreamChannelID, item.UpstreamKeyID}
			if key.account == 0 || key.key <= 0 || seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, item)
		}
	}
	return out
}

func nativeFinite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0
}

const nativeCalculationVersion = 2

func (s *Service) settleNative(ctx context.Context, item *storage.Downstream, pricing *downstream.MarginPricing, logs []downstream.MarginLog, start, end time.Time, backfill bool) error {
	requests, err := nativeRevenue(item.ID, pricing, logs, start, end)
	if err != nil {
		return err
	}
	usageByKey := make(map[usageKey]bindingUsage, len(requests.keyChannels))
	for key, channels := range requests.keyChannels {
		if len(channels) > 1 {
			usageByKey[key] = bindingUsage{quality: storage.MarginQualityUnavailable}
			continue
		}
		usage, err := s.nativeUsage(ctx, key, start, end, backfill)
		if err != nil {
			return err
		}
		usageByKey[key] = usage
	}
	out, err := requests.allocateCosts(usageByKey, nativeRecharges(logs), backfill)
	if err != nil {
		return err
	}
	return s.repo.ReplaceFacts(item.ID, start, end, out)
}

type nativeRequests struct {
	facts        map[nativeFactKey]*storage.MarginFact
	keyChannels  map[usageKey]map[int64]bool
	unknownHours map[int64]bool
}

func nativeRevenue(downstreamID uint, pricing *downstream.MarginPricing, logs []downstream.MarginLog, start, end time.Time) (*nativeRequests, error) {
	if pricing == nil || !nativeFinite(pricing.QuotaPerUnit) || pricing.QuotaPerUnit <= 0 {
		return nil, errors.New("原生毛利计费单位不可用")
	}
	requests := &nativeRequests{
		facts:        map[nativeFactKey]*storage.MarginFact{},
		keyChannels:  map[usageKey]map[int64]bool{},
		unknownHours: map[int64]bool{},
	}
	partial := false
	for _, entry := range logs {
		if entry.CreatedAt.Before(start) || !entry.CreatedAt.Before(end) {
			continue
		}
		if !nativeFinite(entry.Quota) {
			return nil, errors.New("原生毛利日志配额无效")
		}
		partial = partial || !entry.NativeCoverageComplete
		key := nativeFactKey{factKey: logFactKey(entry)}
		binding := entry.NativeBinding
		// Only request-time bindings can establish historical usage.
		if binding != nil && binding.DownstreamID == downstreamID && binding.DownstreamChannelID == entry.ChannelID && binding.UpstreamChannelID != 0 && binding.UpstreamKeyID > 0 {
			key.usageKey = usageKey{binding.UpstreamChannelID, binding.UpstreamKeyID}
			if requests.keyChannels[key.usageKey] == nil {
				requests.keyChannels[key.usageKey] = map[int64]bool{}
			}
			requests.keyChannels[key.usageKey][entry.ChannelID] = true
		} else {
			binding = nil
			requests.unknownHours[key.bucket.Unix()] = true
		}
		fact := requests.facts[key]
		if fact == nil {
			fact = key.newFact(downstreamID, end, nativeCalculationVersion, binding)
			requests.facts[key] = fact
		}
		revenue := addRevenue(fact, entry, pricing.QuotaPerUnit)
		if binding != nil && nativeFinite(binding.UpstreamRatio) && entry.NativeGroupRatio != nil && nativeFinite(*entry.NativeGroupRatio) && *entry.NativeGroupRatio > 0 {
			cost := connector.ApplyRechargeMultiplier(revenue*binding.UpstreamRatio / *entry.NativeGroupRatio, entry.NativeRechargeMultiplier, entry.NativeRechargeMode)
			if nativeFinite(cost) {
				fact.ExpectedRevenue += revenue
				fact.ExpectedCost += cost
			}
		}
	}
	// A gap cannot safely replace a previously settled window with partial data.
	if partial {
		return nil, errors.New("原生请求日志覆盖不完整，保留原结算结果")
	}
	return requests, nil
}

func (s *Service) nativeUsage(ctx context.Context, key usageKey, start, end time.Time, backfill bool) (bindingUsage, error) {
	incomplete := bindingUsage{quality: storage.MarginQualityIncomplete}
	// Deleted accounts leave revenue visible without calling the provider.
	if _, err := s.channels.FindByID(key.account); err != nil {
		return incomplete, nil
	}
	result, err := s.upstream.GetMarginUsage(ctx, key.account, connector.MarginUsageQuery{Start: start, End: end, KeyID: key.key})
	if err != nil || result == nil {
		return incomplete, nil
	}
	if result.CumulativeUsage == nil {
		return nativeRecords(result, start, end), nil
	}
	left, right, err := s.repo.KeyUsageAround(key.account, key.key, start, end)
	if err != nil {
		return bindingUsage{}, err
	}
	if (left != nil && !nativeFinite(left.CumulativeUsage)) || (right != nil && !nativeFinite(right.CumulativeUsage)) {
		left, right = nil, nil
	}
	return cumulativeUsage(left, right, end, backfill), nil
}

func nativeRecords(result *connector.MarginUsageResult, start, end time.Time) bindingUsage {
	if !nativeFinite(result.QuotaPerUnit) || result.QuotaPerUnit <= 0 {
		return bindingUsage{quality: storage.MarginQualityIncomplete}
	}
	usage := bindingUsage{byBucket: make(map[time.Time]hourlyCharge), quality: storage.MarginQualityExact}
	for _, record := range result.Records {
		if record.CreatedAt.Before(start) || !record.CreatedAt.Before(end) {
			continue
		}
		if !nativeFinite(record.Quota) {
			usage.quality = storage.MarginQualityIncomplete
			continue
		}
		usage.addRecord(record.CreatedAt, record.Quota/result.QuotaPerUnit, record.Quota)
	}
	return usage
}

type nativeRecharge struct {
	multiplier *float64
	mode       string
	conflict   bool
}

// Different settings inside the same supplier bucket preclude exact allocation.
func nativeRecharges(logs []downstream.MarginLog) map[nativeCostBucket]nativeRecharge {
	recharges := map[nativeCostBucket]nativeRecharge{}
	for _, entry := range logs {
		binding := entry.NativeBinding
		if binding == nil {
			continue
		}
		key := nativeCostBucket{usageKey{binding.UpstreamChannelID, binding.UpstreamKeyID}, entry.CreatedAt.In(shanghai).Truncate(time.Hour).Unix()}
		old, exists := recharges[key]
		same := old.multiplier == nil && entry.NativeRechargeMultiplier == nil || old.multiplier != nil && entry.NativeRechargeMultiplier != nil && *old.multiplier == *entry.NativeRechargeMultiplier
		recharges[key] = nativeRecharge{entry.NativeRechargeMultiplier, entry.NativeRechargeMode, old.conflict || exists && (!same || old.mode != entry.NativeRechargeMode)}
	}
	return recharges
}

func (requests *nativeRequests) allocateCosts(usageByKey map[usageKey]bindingUsage, recharges map[nativeCostBucket]nativeRecharge, backfill bool) ([]storage.MarginFact, error) {
	byBucket := map[nativeCostBucket][]*storage.MarginFact{}
	for key, fact := range requests.facts {
		if key.account != 0 {
			bucket := nativeCostBucket{key.usageKey, key.bucket.Unix()}
			byBucket[bucket] = append(byBucket[bucket], fact)
		}
	}
	for key, rows := range byBucket {
		allocateNativeCost(rows, usageByKey[key.usageKey], recharges[key], requests.unknownHours[key.unix], backfill)
	}

	out := make([]storage.MarginFact, 0, len(requests.facts))
	for _, fact := range requests.facts {
		if !nativeFinite(fact.Revenue) || !nativeFinite(fact.ExpectedCost) || !nativeFinite(fact.Cost) {
			return nil, errors.New("原生毛利数值超出范围")
		}
		out = append(out, *fact)
	}
	storage.SortMarginFactsForStableOutput(out)
	return out, nil
}

func allocateNativeCost(rows []*storage.MarginFact, usage bindingUsage, recharge nativeRecharge, unknownHour, backfill bool) {
	if usage.quality == storage.MarginQualityUnavailable {
		for _, fact := range rows {
			fact.Quality = usage.quality
		}
		return
	}
	charge, observed := usage.byBucket[rows[0].BucketStart]
	cost := charge.cost
	if usage.quality == storage.MarginQualityExact {
		// Native records are rounded once per key and hour.
		cost = connector.ApplyRechargeMultiplier(cost, recharge.multiplier, recharge.mode)
	}
	total := bucketRevenue(rows)
	if unknownHour || recharge.conflict || !nativeFinite(cost) || total <= 0 {
		return
	}
	for _, fact := range rows {
		if observed && usage.quality != storage.MarginQualityIncomplete {
			fact.Cost, fact.UpstreamQuota = cost*fact.Revenue/total, charge.quota*fact.Revenue/total
			fact.Quality = usage.quality
		} else if usage.allowsEstimate() && fact.ExpectedRevenue == fact.Revenue {
			fact.Cost, fact.Quality = fact.ExpectedCost, usage.quality
		}
		applyBackfillQuality(fact, backfill)
	}
}

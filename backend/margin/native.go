package margin

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

func (s *Service) nativeEnabled() bool {
	source, ok := s.downstream.(interface{ NativeDataEnabled() bool })
	return ok && source.NativeDataEnabled()
}

type nativeUsageKey struct {
	account uint
	key     int64
}
type nativeFactKey struct {
	factKey
	nativeUsageKey
}
type nativeCostBucket struct {
	nativeUsageKey
	unix int64
}

// Ephemeral bindings adapt observations to the original usage collector. They
// never enter the legacy binding table or select a key from an array position.
func nativeCollectionBindings(id uint, channels []downstream.RemoteChannel) []storage.DownstreamKeyBinding {
	out := []storage.DownstreamKeyBinding{}
	seen := map[nativeUsageKey]bool{}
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
			key := nativeUsageKey{item.UpstreamChannelID, item.UpstreamKeyID}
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

func (s *Service) settleNative(ctx context.Context, item *storage.Downstream, pricing *downstream.MarginPricing, logs []downstream.MarginLog, start, end time.Time, backfill bool) error {
	if pricing == nil || !nativeFinite(pricing.QuotaPerUnit) || pricing.QuotaPerUnit <= 0 {
		return errors.New("原生毛利计费单位不可用")
	}
	facts := map[nativeFactKey]*storage.MarginFact{}
	keyChannels := map[nativeUsageKey]map[int64]bool{}
	unknownHours := map[int64]bool{}
	partial := false
	// Only private, request-time resolved bindings are admissible here. Current
	// legacy bindings and current group prices cannot establish historical usage.
	for _, entry := range logs {
		if entry.CreatedAt.Before(start) || !entry.CreatedAt.Before(end) {
			continue
		}
		if !nativeFinite(entry.Quota) {
			return errors.New("原生毛利日志配额无效")
		}
		bucket := entry.CreatedAt.In(shanghai).Truncate(time.Hour)
		key := nativeFactKey{factKey: factKey{bucket: bucket, channelID: entry.ChannelID, group: strings.TrimSpace(entry.GroupName), model: strings.TrimSpace(entry.ModelName)}}
		binding := entry.NativeBinding
		if binding != nil && binding.DownstreamID == item.ID && binding.DownstreamChannelID == entry.ChannelID && binding.UpstreamChannelID != 0 && binding.UpstreamKeyID > 0 {
			key.nativeUsageKey = nativeUsageKey{binding.UpstreamChannelID, binding.UpstreamKeyID}
			if keyChannels[key.nativeUsageKey] == nil {
				keyChannels[key.nativeUsageKey] = map[int64]bool{}
			}
			keyChannels[key.nativeUsageKey][entry.ChannelID] = true
		} else {
			binding = nil
			unknownHours[bucket.Unix()] = true
		}
		partial = partial || !entry.NativeCoverageComplete
		fact := facts[key]
		if fact == nil {
			fact = &storage.MarginFact{BucketStart: bucket, BucketEnd: bucket.Add(time.Hour), DownstreamID: item.ID, DownstreamChannelID: entry.ChannelID, DownstreamGroup: key.group, ModelName: key.model, Quality: storage.MarginQualityIncomplete, SettlementStatus: settlementStatus(bucket.Add(time.Hour), end), CalculationVersion: 2}
			if binding != nil {
				fact.DownstreamChannelName, fact.UpstreamChannelID, fact.UpstreamChannelName = binding.DownstreamChannelName, binding.UpstreamChannelID, binding.UpstreamChannelName
				fact.UpstreamKeyID, fact.UpstreamKeyName = binding.UpstreamKeyID, binding.UpstreamKeyName
			}
			facts[key] = fact
		}
		revenue := entry.Quota / pricing.QuotaPerUnit
		fact.Revenue += revenue
		fact.DownstreamQuota += entry.Quota
		fact.PromptTokens += entry.PromptTokens
		fact.CompletionTokens += entry.CompletionTokens
		fact.CacheTokens += entry.CacheTokens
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
		return errors.New("原生请求日志覆盖不完整，保留原结算结果")
	}
	usageByKey := map[nativeUsageKey]bindingUsage{}
	for key, channels := range keyChannels {
		usage := bindingUsage{costByBucket: map[time.Time]float64{}, quotaByBucket: map[time.Time]float64{}, quality: storage.MarginQualityIncomplete}
		if len(channels) > 1 {
			usage.quality = storage.MarginQualityUnavailable
			usageByKey[key] = usage
			continue
		}
		// Deleted accounts leave revenue visible, without provider calls or a
		// fabricated exact cost. The collector still uses its original connector.
		if _, err := s.channels.FindByID(key.account); err != nil {
			usageByKey[key] = usage
			continue
		}
		result, err := s.upstream.GetMarginUsage(ctx, key.account, connector.MarginUsageQuery{Start: start, End: end, KeyID: key.key})
		if err == nil && result != nil && result.CumulativeUsage == nil && nativeFinite(result.QuotaPerUnit) && result.QuotaPerUnit > 0 {
			usage.quality = storage.MarginQualityExact
			for _, record := range result.Records {
				if record.CreatedAt.Before(start) || !record.CreatedAt.Before(end) {
					continue
				}
				if !nativeFinite(record.Quota) {
					usage.quality = storage.MarginQualityIncomplete
					continue
				}
				bucket := record.CreatedAt.In(shanghai).Truncate(time.Hour)
				usage.costByBucket[bucket] += record.Quota / result.QuotaPerUnit
				usage.quotaByBucket[bucket] += record.Quota
			}
		} else if err == nil && result != nil && result.CumulativeUsage != nil {
			left, right, err := s.repo.KeyUsageAround(key.account, key.key, start, end)
			if err != nil {
				return err
			}
			if left != nil && right != nil && nativeFinite(left.CumulativeUsage) && nativeFinite(right.CumulativeUsage) && right.CumulativeUsage >= left.CumulativeUsage {
				usage.costByBucket[end.In(shanghai).Add(-time.Nanosecond).Truncate(time.Hour)] = right.CumulativeUsage - left.CumulativeUsage
				// Snapshots already include the original recharge multiplier.
				usage.quality = storage.MarginQualityEstimated
			} else if backfill {
				usage.quality = storage.MarginQualityBackfilledEstimate
			}
		}
		usageByKey[key] = usage
	}
	byBucket := map[nativeCostBucket][]*storage.MarginFact{}
	for key, fact := range facts {
		if key.account != 0 {
			byBucket[nativeCostBucket{key.nativeUsageKey, key.bucket.Unix()}] = append(byBucket[nativeCostBucket{key.nativeUsageKey, key.bucket.Unix()}], fact)
		}
	}
	// Capture recharge settings for each key/hour. Different settings inside
	// the same supplier bucket cannot be allocated as an exact dollar amount.
	type recharge struct {
		multiplier *float64
		mode       string
		conflict   bool
	}
	recharges := map[nativeCostBucket]recharge{}
	for _, entry := range logs {
		if entry.NativeBinding == nil {
			continue
		}
		binding := entry.NativeBinding
		key := nativeCostBucket{nativeUsageKey{binding.UpstreamChannelID, binding.UpstreamKeyID}, entry.CreatedAt.In(shanghai).Truncate(time.Hour).Unix()}
		old, exists := recharges[key]
		same := old.multiplier == nil && entry.NativeRechargeMultiplier == nil || old.multiplier != nil && entry.NativeRechargeMultiplier != nil && *old.multiplier == *entry.NativeRechargeMultiplier
		recharges[key] = recharge{entry.NativeRechargeMultiplier, entry.NativeRechargeMode, old.conflict || exists && (!same || old.mode != entry.NativeRechargeMode)}
	}
	for key, bucketFacts := range byBucket {
		usage := usageByKey[key.nativeUsageKey]
		bucket := time.Unix(key.unix, 0).In(shanghai)
		cost, observed := usage.costByBucket[bucket]
		total := 0.0
		for _, fact := range bucketFacts {
			total += fact.Revenue
		}
		recharge := recharges[key]
		if usage.quality == storage.MarginQualityExact {
			cost = connector.ApplyRechargeMultiplier(cost, recharge.multiplier, recharge.mode)
		}
		for _, fact := range bucketFacts {
			if usage.quality == storage.MarginQualityUnavailable {
				fact.Quality = usage.quality
				continue
			}
			if unknownHours[key.unix] || recharge.conflict || !nativeFinite(cost) || total <= 0 {
				continue
			}
			if observed && usage.quality != storage.MarginQualityIncomplete {
				fact.Cost, fact.UpstreamQuota = cost*fact.Revenue/total, usage.quotaByBucket[bucket]*fact.Revenue/total
				fact.Quality = usage.quality
			} else if (usage.quality == storage.MarginQualityEstimated || usage.quality == storage.MarginQualityBackfilledEstimate) && fact.ExpectedRevenue == fact.Revenue {
				fact.Cost, fact.Quality = fact.ExpectedCost, usage.quality
			}
			if backfill && (fact.Quality == storage.MarginQualityExact || fact.Quality == storage.MarginQualityEstimated) {
				fact.Quality = storage.MarginQualityBackfilledEstimate
			}
		}
	}
	out := make([]storage.MarginFact, 0, len(facts))
	for _, fact := range facts {
		if !nativeFinite(fact.Revenue) || !nativeFinite(fact.ExpectedCost) || !nativeFinite(fact.Cost) {
			return errors.New("原生毛利数值超出范围")
		}
		out = append(out, *fact)
	}
	storage.SortMarginFactsForStableOutput(out)
	return s.repo.ReplaceFacts(item.ID, start, end, out)
}

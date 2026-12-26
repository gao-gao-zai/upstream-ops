package margin

import (
	"math"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

type factKey struct {
	bucket    time.Time
	channelID int64
	group     string
	model     string
}

func logFactKey(entry downstream.MarginLog) factKey {
	return factKey{
		bucket: entry.CreatedAt.In(shanghai).Truncate(time.Hour), channelID: entry.ChannelID,
		group: strings.TrimSpace(entry.GroupName), model: strings.TrimSpace(entry.ModelName),
	}
}

func (key factKey) newFact(downstreamID uint, end time.Time, version int, binding *storage.DownstreamKeyBinding) *storage.MarginFact {
	bucketEnd := key.bucket.Add(time.Hour)
	fact := &storage.MarginFact{
		BucketStart: key.bucket, BucketEnd: bucketEnd, DownstreamID: downstreamID,
		DownstreamChannelID: key.channelID, DownstreamGroup: key.group, ModelName: key.model,
		Quality: storage.MarginQualityIncomplete, SettlementStatus: settlementStatus(bucketEnd, end),
		CalculationVersion: version,
	}
	if binding != nil {
		fact.DownstreamChannelName = binding.DownstreamChannelName
		fact.UpstreamChannelID = binding.UpstreamChannelID
		fact.UpstreamChannelName = binding.UpstreamChannelName
		fact.UpstreamKeyID = binding.UpstreamKeyID
		fact.UpstreamKeyName = binding.UpstreamKeyName
	}
	return fact
}

func addRevenue(fact *storage.MarginFact, entry downstream.MarginLog, quotaPerUnit float64) float64 {
	revenue := entry.Quota / quotaPerUnit
	fact.Revenue += revenue
	fact.DownstreamQuota += entry.Quota
	fact.PromptTokens += entry.PromptTokens
	fact.CompletionTokens += entry.CompletionTokens
	fact.CacheTokens += entry.CacheTokens
	return revenue
}

func bucketRevenue(facts []*storage.MarginFact) float64 {
	total := 0.0
	for _, fact := range facts {
		total += fact.Revenue
	}
	return total
}

type usageKey struct {
	account uint
	key     int64
}

type hourlyCharge struct {
	cost  float64
	quota float64
}

type bindingUsage struct {
	costAccount string
	auditCounts map[time.Time]int
	// Presence distinguishes observed zero from missing evidence.
	byBucket map[time.Time]hourlyCharge
	quality  storage.MarginQuality
}

func (usage bindingUsage) addRecord(at time.Time, cost, quota float64) {
	bucket := at.In(shanghai).Truncate(time.Hour)
	charge := usage.byBucket[bucket]
	charge.cost += cost
	charge.quota += quota
	usage.byBucket[bucket] = charge
}

func finiteNonNegative(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0
}

// Snapshots already include the recharge multiplier. Walk the ordered samples
// once, keeping the interval across an hour boundary for the following hour.
func cumulativeUsage(samples []storage.MarginKeyUsageSnapshot, start, end time.Time) bindingUsage {
	usage := bindingUsage{byBucket: make(map[time.Time]hourlyCharge), quality: storage.MarginQualityEstimated}
	for from := start.In(shanghai); from.Before(end) && len(samples) >= 2; {
		bucket := from.Truncate(time.Hour)
		until := bucket.Add(time.Hour)
		if end.Before(until) {
			until = end
		}
		for len(samples) >= 2 && !samples[1].SampledAt.After(from) {
			samples = samples[1:]
		}
		if cost, ok := counterCost(samples, from, until); ok {
			usage.byBucket[bucket] = hourlyCharge{cost: cost}
		}
		from = until
	}
	return usage
}

// A bucket needs continuous evidence for its entire requested portion. Prorate
// each delta over the actual sample interval, including any time outside the
// request. Adjacent windows thus claim disjoint shares of the same interval.
func counterCost(samples []storage.MarginKeyUsageSnapshot, from, until time.Time) (float64, bool) {
	if len(samples) < 2 || samples[0].SampledAt.After(from) {
		return 0, false
	}
	cost := 0.0
	for i := 1; i < len(samples); i++ {
		left, right := samples[i-1], samples[i]
		if !finiteNonNegative(left.CumulativeUsage) || !finiteNonNegative(right.CumulativeUsage) ||
			right.CumulativeUsage < left.CumulativeUsage || !right.SampledAt.After(from) {
			return 0, false
		}
		to := right.SampledAt
		if to.After(until) {
			to = until
		}
		share := float64(to.Sub(from)) / float64(right.SampledAt.Sub(left.SampledAt))
		cost += (right.CumulativeUsage - left.CumulativeUsage) * share
		if to.Equal(until) {
			return cost, finiteNonNegative(cost)
		}
		from = to
	}
	return 0, false
}

func (usage bindingUsage) forBucket(bucket time.Time, backfill bool) bindingUsage {
	if _, observed := usage.byBucket[bucket]; !observed {
		switch usage.quality {
		case storage.MarginQualityExact:
			usage.quality = storage.MarginQualityIncomplete
		case storage.MarginQualityEstimated:
			usage.quality = storage.MarginQualityIncomplete
			if backfill {
				usage.quality = storage.MarginQualityBackfilledEstimate
			}
		}
	}
	return usage
}

func (usage bindingUsage) allowsEstimate() bool {
	return usage.quality == storage.MarginQualityEstimated || usage.quality == storage.MarginQualityBackfilledEstimate
}

func applyBackfillQuality(fact *storage.MarginFact, backfill bool) {
	if backfill && (fact.Quality == storage.MarginQualityExact || fact.Quality == storage.MarginQualityEstimated) {
		fact.Quality = storage.MarginQualityBackfilledEstimate
	}
}

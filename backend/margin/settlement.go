package margin

import (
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

// Snapshots already include the recharge multiplier. Only the final hour
// receives the observed delta. Earlier hours may use expected costs.
func cumulativeUsage(left, right *storage.MarginKeyUsageSnapshot, end time.Time, backfill bool) bindingUsage {
	if left != nil && right != nil && right.CumulativeUsage >= left.CumulativeUsage {
		bucket := end.In(shanghai).Add(-time.Nanosecond).Truncate(time.Hour)
		return bindingUsage{
			byBucket: map[time.Time]hourlyCharge{bucket: {cost: right.CumulativeUsage - left.CumulativeUsage}},
			quality:  storage.MarginQualityEstimated,
		}
	}
	if backfill {
		return bindingUsage{quality: storage.MarginQualityBackfilledEstimate}
	}
	return bindingUsage{quality: storage.MarginQualityIncomplete}
}

func (usage bindingUsage) allowsEstimate() bool {
	return usage.quality == storage.MarginQualityEstimated || usage.quality == storage.MarginQualityBackfilledEstimate
}

func applyBackfillQuality(fact *storage.MarginFact, backfill bool) {
	if backfill && (fact.Quality == storage.MarginQualityExact || fact.Quality == storage.MarginQualityEstimated) {
		fact.Quality = storage.MarginQualityBackfilledEstimate
	}
}

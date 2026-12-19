package margin

import (
	"context"
	"math"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

const standaloneCalculationVersion = 1

func (s *Service) settleStandalone(ctx context.Context, downstreamID uint, pricing *downstream.MarginPricing, logs []downstream.MarginLog, start, end time.Time, backfill bool) error {
	bindings, err := s.downRepo.ListKeyBindings(downstreamID)
	if err != nil {
		return err
	}
	byChannel, usageByChannel := s.standaloneBindings(ctx, bindings, start, end)
	facts := standaloneRevenue(downstreamID, pricing, logs, byChannel, start, end)
	type channelHour struct {
		channelID int64
		bucket    time.Time
	}
	buckets := make(map[channelHour][]*storage.MarginFact)
	for _, fact := range facts {
		key := channelHour{fact.DownstreamChannelID, fact.BucketStart}
		buckets[key] = append(buckets[key], fact)
	}
	for key, rows := range buckets {
		binding := byChannel[key.channelID]
		if binding == nil {
			continue
		}
		usage := usageByChannel[key.channelID]
		total := bucketRevenue(rows)
		for _, fact := range rows {
			s.setStandaloneExpectation(fact, *binding, pricing.GroupRatios[fact.DownstreamGroup])
			allocateStandaloneCost(fact, total, usage, backfill)
		}
	}

	out := make([]storage.MarginFact, 0, len(facts))
	for _, fact := range facts {
		out = append(out, *fact)
	}
	storage.SortMarginFactsForStableOutput(out)
	return s.repo.ReplaceStandaloneFacts(downstreamID, start, end, out)
}

func (s *Service) standaloneBindings(ctx context.Context, bindings []storage.DownstreamKeyBinding, start, end time.Time) (map[int64]*storage.DownstreamKeyBinding, map[int64]bindingUsage) {
	byChannel := make(map[int64]*storage.DownstreamKeyBinding, len(bindings))
	keyCounts := make(map[usageKey]int)
	for i := range bindings {
		binding := &bindings[i]
		byChannel[binding.DownstreamChannelID] = binding
		keyCounts[usageKey{binding.UpstreamChannelID, binding.UpstreamKeyID}]++
	}

	usageByChannel := make(map[int64]bindingUsage, len(bindings))
	for _, binding := range bindings {
		channel, err := s.channels.FindByID(binding.UpstreamChannelID)
		if err != nil {
			continue
		}
		query := connector.MarginUsageQuery{Start: start, End: end, KeyID: binding.UpstreamKeyID}
		usage := s.standaloneUsage(ctx, channel, query)
		if keyCounts[usageKey{binding.UpstreamChannelID, binding.UpstreamKeyID}] > 1 {
			usage.quality = storage.MarginQualityUnavailable
		}
		usageByChannel[binding.DownstreamChannelID] = usage
	}
	return byChannel, usageByChannel
}

func (s *Service) standaloneUsage(ctx context.Context, channel *storage.Channel, query connector.MarginUsageQuery) bindingUsage {
	result, err := s.upstream.GetMarginUsage(ctx, channel.ID, query)
	if err != nil || result == nil {
		return bindingUsage{quality: storage.MarginQualityIncomplete}
	}
	if result.CumulativeUsage != nil {
		// Standalone settlement treats an unreadable snapshot as missing.
		samples, err := s.repo.KeyUsageWindow(channel.ID, query.KeyID, query.Start, query.End)
		if err != nil {
			samples = nil
		}
		return cumulativeUsage(samples, query.Start, query.End)
	}
	return standaloneRecords(result, channel, query.Start, query.End)
}

// Standalone usage rounds each individual charge before grouping.
func standaloneRecords(result *connector.MarginUsageResult, channel *storage.Channel, start, end time.Time) bindingUsage {
	if len(result.Records) == 0 {
		return bindingUsage{quality: storage.MarginQualityIncomplete}
	}
	usage := bindingUsage{byBucket: make(map[time.Time]hourlyCharge), quality: storage.MarginQualityExact}
	for _, record := range result.Records {
		if record.CreatedAt.Before(start) || !record.CreatedAt.Before(end) {
			continue
		}
		cost := record.Quota / math.Max(result.QuotaPerUnit, 1)
		cost = connector.ApplyRechargeMultiplier(cost, channel.RechargeMultiplier, channel.RechargeMultiplierMode)
		usage.addRecord(record.CreatedAt, cost, record.Quota)
	}
	return usage
}

func standaloneRevenue(downstreamID uint, pricing *downstream.MarginPricing, logs []downstream.MarginLog, bindings map[int64]*storage.DownstreamKeyBinding, start, end time.Time) map[factKey]*storage.MarginFact {
	facts := make(map[factKey]*storage.MarginFact)
	for _, entry := range logs {
		// A downstream log API can include the exact end timestamp.
		if entry.CreatedAt.Before(start) || !entry.CreatedAt.Before(end) {
			continue
		}
		key := logFactKey(entry)
		fact := facts[key]
		if fact == nil {
			fact = key.newFact(downstreamID, end, standaloneCalculationVersion, bindings[entry.ChannelID])
			facts[key] = fact
		}
		addRevenue(fact, entry, math.Max(pricing.QuotaPerUnit, 1))
	}
	return facts
}

func (s *Service) setStandaloneExpectation(fact *storage.MarginFact, binding storage.DownstreamKeyBinding, downRatio float64) {
	if !finiteNonNegative(downRatio) || downRatio == 0 {
		return
	}
	if upRatio := s.upstreamGroupRatio(binding); upRatio > 0 {
		fact.ExpectedRevenue = fact.Revenue
		fact.ExpectedCost = fact.Revenue * upRatio / downRatio
		if channel, err := s.channels.FindByID(binding.UpstreamChannelID); err == nil {
			fact.ExpectedCost = connector.ApplyRechargeMultiplier(fact.ExpectedCost, channel.RechargeMultiplier, channel.RechargeMultiplierMode)
		}
	}
}

func allocateStandaloneCost(fact *storage.MarginFact, total float64, usage bindingUsage, backfill bool) {
	usage = usage.forBucket(fact.BucketStart, backfill)
	charge, observed := usage.byBucket[fact.BucketStart]
	if observed {
		share := 0.0
		if total > 0 {
			share = fact.Revenue / total
		} else if usage.quality != storage.MarginQualityUnavailable && (charge.cost > 0 || charge.quota > 0) {
			// A positive charge cannot be allocated by revenue in a free hour.
			fact.Quality = storage.MarginQualityIncomplete
			return
		}
		fact.Cost = charge.cost * share
		fact.UpstreamQuota = charge.quota * share
	} else if usage.allowsEstimate() {
		if fact.ExpectedRevenue <= 0 || fact.ExpectedRevenue != fact.Revenue {
			fact.Quality = storage.MarginQualityIncomplete
			return
		}
		fact.Cost = fact.ExpectedCost
	}
	fact.Quality = usage.quality
	applyBackfillQuality(fact, backfill)
}

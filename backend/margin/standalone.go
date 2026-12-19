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
	facts := standaloneRevenue(downstreamID, pricing, logs, byChannel, end)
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
		left, right, err := s.repo.KeyUsageAround(channel.ID, query.KeyID, query.Start, query.End)
		if err != nil {
			left, right = nil, nil
		}
		return cumulativeUsage(left, right, query.End, backfill)
	}
	return standaloneRecords(result, channel)
}

// Standalone usage rounds each individual charge before grouping.
func standaloneRecords(result *connector.MarginUsageResult, channel *storage.Channel) bindingUsage {
	if len(result.Records) == 0 {
		return bindingUsage{quality: storage.MarginQualityIncomplete}
	}
	usage := bindingUsage{byBucket: make(map[time.Time]hourlyCharge), quality: storage.MarginQualityExact}
	for _, record := range result.Records {
		cost := record.Quota / math.Max(result.QuotaPerUnit, 1)
		cost = connector.ApplyRechargeMultiplier(cost, channel.RechargeMultiplier, channel.RechargeMultiplierMode)
		usage.addRecord(record.CreatedAt, cost, record.Quota)
	}
	return usage
}

func standaloneRevenue(downstreamID uint, pricing *downstream.MarginPricing, logs []downstream.MarginLog, bindings map[int64]*storage.DownstreamKeyBinding, end time.Time) map[factKey]*storage.MarginFact {
	facts := make(map[factKey]*storage.MarginFact)
	for _, entry := range logs {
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
	if downRatio <= 0 {
		downRatio = 1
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
		}
		fact.Cost = charge.cost * share
		fact.UpstreamQuota = charge.quota * share
	} else if usage.allowsEstimate() {
		if fact.ExpectedRevenue != fact.Revenue {
			fact.Quality = storage.MarginQualityIncomplete
			return
		}
		fact.Cost = fact.ExpectedCost
	}
	fact.Quality = usage.quality
	applyBackfillQuality(fact, backfill)
}

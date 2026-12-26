package strategy

import (
	"math"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

// Require a known contract for every current primary, including unbound
// channels. Omitting an expensive or unknown primary would overstate margin.
func (s *Service) contractGroupMargin(group string, ratio float64, channels []downstream.RemoteChannel, facts []storage.MarginFact, now time.Time) (*float64, string) {
	return contractLookup(s.currentChannelCostBase).contractGroupMargin(group, ratio, channels, facts, now)
}

func (s contractLookup) contractGroupMargin(group string, ratio float64, channels []downstream.RemoteChannel, facts []storage.MarginFact, now time.Time) (*float64, string) {
	primary, found := 0, false
	for _, channel := range channels {
		if channel.Status == 1 && contains(channel.Groups, group) && (!found || channel.Priority > primary) {
			primary, found = channel.Priority, true
		}
	}
	total, cost := 0.0, 0.0
	confidence := "high"
	for _, channel := range channels {
		if channel.Status != 1 || !contains(channel.Groups, group) || channel.Priority != primary {
			continue
		}
		rows := []storage.MarginFact{}
		for _, fact := range facts {
			if fact.DownstreamChannelID == channel.ID {
				rows = append(rows, fact)
			}
		}
		basis, ok := s.channelCostBasisAt(channel, ratio, rows, now)
		if !ok || basis.Contract <= 0 || basis.Value <= 0 || math.IsNaN(basis.Value) || math.IsInf(basis.Value, 0) {
			return nil, "low"
		}
		if confidenceRank(basis.Confidence) < confidenceRank(confidence) {
			confidence = basis.Confidence
		}
		weight := float64(channel.Weight) + 10
		if weight <= 0 || math.IsInf(weight, 0) {
			return nil, "low"
		}
		total += weight
		cost += weight * basis.Value
	}
	if total <= 0 || ratio <= 0 || math.IsNaN(cost) || math.IsInf(cost, 0) {
		return nil, "low"
	}
	margin := 1 - cost/total/ratio
	if math.IsNaN(margin) || math.IsInf(margin, 0) {
		return nil, "low"
	}
	return &margin, confidence
}

func preferredAggregateMargin(aggregate storage.MarginAggregate) *float64 {
	if aggregate.GrossMarginRate != nil {
		return aggregate.GrossMarginRate
	}
	return aggregate.ExpectedMarginRate
}

func marginFactsWithin(facts []storage.MarginFact, now time.Time, minutes int) []storage.MarginFact {
	if minutes <= 0 {
		return nil
	}
	cutoff := now.Add(-time.Duration(minutes) * time.Minute)
	result := make([]storage.MarginFact, 0, len(facts))
	for _, fact := range facts {
		observedAt := fact.BucketEnd
		if observedAt.IsZero() {
			observedAt = fact.UpdatedAt
		}
		if observedAt.IsZero() || !observedAt.Before(cutoff) {
			result = append(result, fact)
		}
	}
	return result
}

func groupFacts(facts []storage.MarginFact) map[string][]storage.MarginFact {
	out := map[string][]storage.MarginFact{}
	for _, fact := range facts {
		group := strings.TrimSpace(fact.DownstreamGroup)
		if group != "" {
			out[group] = append(out[group], fact)
		}
	}
	return out
}

func pointerDelta(left, right *float64) any {
	if left == nil || right == nil {
		return nil
	}
	return *left - *right
}

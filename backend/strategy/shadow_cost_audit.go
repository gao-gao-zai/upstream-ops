package strategy

import (
	"math"
	"sort"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

// Key IDs and join material stay private. Report the two tails separately:
// a discount on one hour cannot erase an excess charge on another.
type costAudits map[int64]*costAudit

type costAudit struct {
	Checked        int     `json:"checked_hours"`
	Unknown        int     `json:"unknown_hours"`
	Pending        int     `json:"pending_hours"`
	CountMismatch  int     `json:"count_mismatch_hours,omitempty"`
	ExtraCharges   int     `json:"extra_charge_rows,omitempty"`
	MissingCharges int     `json:"missing_charge_rows,omitempty"`
	Revenue        float64 `json:"checked_revenue,omitempty"`
	Expected       float64 `json:"expected_cost,omitempty"`
	Actual         float64 `json:"billed_cost,omitempty"`
	Excess         float64 `json:"excess,omitempty"`
	Shortfall      float64 `json:"shortfall,omitempty"`
	Review         string  `json:"current_review,omitempty"`
	Factor         float64 `json:"stress_factor,omitempty"`
	contract       float64
	currentChecked int
	streak         []auditSample
}

type auditSample struct{ actual, expected, revenue float64 }

type auditKey struct {
	downstream, account uint
	key, hour           int64
}

// Compare only a single current key with unchanged observed terms. Inventory
// renewal is fine; a new price, credential, epoch or override is not.
func auditBinding(ch downstream.RemoteChannel, now time.Time) (string, float64) {
	b := ch.Binding
	if !ch.NativeBinding || b == nil || b.UpstreamRatioOverride != nil || len(ch.NativeAssociations) != 1 {
		return "", 0
	}
	a := ch.NativeAssociations[0]
	if a.ChannelID != ch.ID || a.DownstreamID != b.DownstreamID || a.UpstreamChannelID != b.UpstreamChannelID ||
		a.UpstreamKeyID != b.UpstreamKeyID || a.GroupName != b.UpstreamKeyGroup || a.Ratio != b.UpstreamRatio ||
		a.ValidFrom.IsZero() || a.ValidFrom.After(now) || a.ValidUntil == nil || !a.ValidUntil.After(now) || a.RetiredAt != nil {
		return "", 0
	}
	return a.AuditBasis(), connector.ApplyRechargeMultiplier(a.Ratio, a.RechargeMultiplier, a.RechargeMode)
}

// Build before splitting the planner input by group. Only a complete set
// of distinct allocations can reconstruct the one supplier bill.
func auditCosts(facts []storage.MarginFact, channels map[int64]downstream.RemoteChannel, now time.Time) costAudits {
	buckets := map[auditKey][]*storage.MarginFact{}
	var keys []auditKey
	for i := range facts {
		f := &facts[i]
		if f.CalculationVersion < storage.NativeRatioCalculation || f.BucketStart.Before(now.Add(-24*time.Hour)) || !f.BucketStart.Before(now) {
			continue
		}
		k := auditKey{f.DownstreamID, f.UpstreamChannelID, f.UpstreamKeyID, f.BucketStart.Unix()}
		if buckets[k] == nil {
			keys = append(keys, k)
		}
		buckets[k] = append(buckets[k], f)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.hour != b.hour {
			return a.hour < b.hour
		}
		if a.account != b.account {
			return a.account < b.account
		}
		if a.key != b.key {
			return a.key < b.key
		}
		return a.downstream < b.downstream
	})
	out := costAudits{}
	for _, k := range keys {
		rows := buckets[k]
		ids := map[int64]bool{}
		for _, f := range rows {
			ids[f.DownstreamChannelID] = true
		}
		sample, ok := checkedSample(rows, now)
		for id := range ids {
			if id <= 0 {
				continue
			}
			if out[id] == nil {
				out[id] = &costAudit{}
			}
			a := out[id]
			if time.Unix(k.hour, 0).Add(time.Hour + costBasisSettleLag).After(now) {
				a.Pending++
				continue
			}
			ch := channels[id]
			b := ch.Binding
			sameKey := b != nil && b.DownstreamID == k.downstream && b.UpstreamChannelID == k.account && b.UpstreamKeyID == k.key
			if len(ids) != 1 || !ok {
				a.Unknown++
				if sameKey {
					a.streak = nil
				}
				continue
			}
			q := rows[0].AuditQuote
			basis, contract := auditBinding(ch, now)
			current := sameKey && basis == q.Basis && contract > 0 && !math.IsInf(contract, 0)
			// A -> B -> A on the same key must not resurrect A's old
			// restriction after B has been observed in the ledger.
			if sameKey && !current {
				a.contract, a.Review, a.streak, a.Factor = 0, "", nil, 0
			}
			if q.Requests != q.Charges {
				a.CountMismatch++
				a.ExtraCharges += max(0, q.Charges-q.Requests)
				a.MissingCharges += max(0, q.Requests-q.Charges)
				if current {
					a.contract, a.Review, a.streak, a.Factor = contract, "request_count_mismatch", nil, 0
				}
				continue
			}
			a.Checked++
			a.Actual += sample.actual
			a.Expected += sample.expected
			a.Revenue += sample.revenue
			delta := sample.actual - sample.expected
			a.Excess += max(delta, 0)
			a.Shortfall += max(-delta, 0)
			if current {
				a.currentChecked++
				a.contract = contract
				a.observe(sample)
			}
		}
	}
	return out
}

func checkedSample(rows []*storage.MarginFact, now time.Time) (auditSample, bool) {
	q := rows[0].AuditQuote
	if q == nil || q.Basis == "" || q.Dimensions != len(rows) || q.Requests < len(rows) || q.Charges <= 0 ||
		!(q.Expected > 0) || math.IsInf(q.Expected, 0) {
		return auditSample{}, false
	}
	seen := map[[2]string]bool{}
	s := auditSample{expected: q.Expected}
	for _, f := range rows {
		dimension := [2]string{f.DownstreamGroup, f.ModelName}
		if seen[dimension] || f.DownstreamID == 0 || f.UpstreamChannelID == 0 || f.UpstreamKeyID <= 0 ||
			f.AuditQuote == nil || *f.AuditQuote != *q || f.CalculationVersion != storage.NativeRatioCalculation ||
			f.Quality != storage.MarginQualityExact || f.SettlementStatus != "settled" ||
			!f.BucketStart.Equal(f.BucketStart.Truncate(time.Hour)) || !f.BucketEnd.Equal(f.BucketStart.Add(time.Hour)) ||
			f.UpdatedAt.After(now) || f.UpdatedAt.Before(f.BucketEnd.Add(costBasisSettleLag)) ||
			!(f.Revenue > 0) || f.ExpectedRevenue != f.Revenue || !(f.Cost > 0) {
			return auditSample{}, false
		}
		seen[dimension] = true
		s.actual += f.Cost
		s.revenue += f.Revenue
	}
	return s, !math.IsInf(s.actual, 0) && !math.IsInf(s.revenue, 0) && !math.IsInf(s.actual/s.expected, 0)
}

// A material observation stops promotion. Only persistent evidence sizes
// a stress case. A later normal bill clears it; missing data never lowers cost.
func (a *costAudit) observe(s auditSample) {
	a.Factor = 0
	if s.actual-s.expected <= .01+1e-12 || s.actual/s.expected < 1+amendMinEffect-1e-12 {
		a.Review, a.streak = "", nil
		return
	}
	a.Review = "excess"
	a.streak = append(a.streak, s)
	if len(a.streak) < amendRaiseMinSamples {
		return
	}
	a.streak = a.streak[len(a.streak)-amendRaiseMinSamples:]
	var actual, expected, revenue float64
	for _, p := range a.streak {
		actual += p.actual
		expected += p.expected
		revenue += p.revenue
	}
	factor := actual / expected
	var variance float64
	for _, p := range a.streak {
		d := p.actual/p.expected/factor - 1
		variance += (p.expected / expected) * d * d
	}
	if revenue >= amendRaiseMinRevenue && math.Sqrt(variance) <= amendRaiseMaxDispersion {
		a.Review, a.Factor = "repeated_excess", factor
	}
}

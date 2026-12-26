package strategy

import (
	"math"
	"sort"

	"github.com/bejix/upstream-ops/backend/simulator"
)

// All models share one pair of integer weights. Never expose account IDs,
// supplier credentials or a payload that could be mistaken for an action.
type pairRoute struct {
	contractOnly bool
	restrict     bool
	id           int64
	account      uint
	mean, peak   float64
	costs        []float64
}

type pairChoice struct {
	Channels        [2]int64   `json:"channels"`
	Weights         [2]int     `json:"weights"`
	Share           [2]float64 `json:"first_share_range"`
	Ratio           float64    `json:"conditional_ratio"`
	Normal          float64    `json:"normal_cost_upper"`
	Worst           float64    `json:"worst_cost"`
	TargetShortfall float64    `json:"target_shortfall_pp"`
	TargetLowerMet  bool       `json:"target_lower_met"`
	Added           int        `json:"added_channels"`
	normalLow       float64
	weightChanges   int
	movement        float64
}

func (s routeComparison) route(c candidateInfo, models []string, demand map[string]float64, total float64) (pairRoute, bool) {
	valid := func(v float64) bool { return v > 0 && !math.IsInf(v, 0) }
	trusted := func(conf string) bool {
		return costConfidenceMeets(conf, "medium") && costConfidenceMeets(conf, s.policy.AutoMinCostConfidence)
	}
	ch := c.channel
	if ch.ID <= 0 || ch.Status != 1 || ch.Binding == nil || ch.Binding.UpstreamChannelID == 0 ||
		len(ch.Groups) != 1 || ch.Groups[0] != s.group || c.nonRatioBilling || !s.fresh(ch.ID) ||
		!valid(c.costBasis.Contract) || !valid(c.costBase) {
		return pairRoute{}, false
	}
	r := pairRoute{id: ch.ID, account: ch.Binding.UpstreamChannelID}
	// Native candidate and model amendments use the same underlying
	// contract. Start anew here: never compound an old amendment or
	// infer reduced cost from a late bill. Standalone keeps its own basis.
	base := c.costBase
	// A current, unambiguous native contract is enough to simulate.
	// The live planner still requires the configured confidence level.
	basis, contract := auditBinding(ch, s.now)
	confirmed := basis != "" && contract == c.costBasis.Contract
	r.contractOnly = !trusted(c.confidence)
	if r.contractOnly && !confirmed {
		return pairRoute{}, false
	}
	if ch.NativeBinding && !s.live {
		base = c.costBasis.Contract
		if audit := s.audits[ch.ID]; confirmed && audit != nil && audit.contract == base && audit.Review != "" {
			r.restrict = true
			base *= max(1, audit.Factor)
			if !valid(base) {
				return pairRoute{}, false
			}
		}
	}
	if len(models) == 0 {
		r.mean, r.peak, r.costs = base, base, []float64{base}
		return r, true
	}
	for _, model := range models {
		cost := c.modelCostBases[model]
		if _, ok := c.supportedModels[model]; !ok || !valid(cost) {
			return pairRoute{}, false
		}
		if !trusted(c.modelConfidences[model]) {
			if !confirmed {
				return pairRoute{}, false
			}
			r.contractOnly = true
		}
		if ch.NativeBinding && !s.live {
			cost = base
		}
		r.mean += cost * (demand[model] / total)
		r.peak = max(r.peak, cost)
		r.costs = append(r.costs, cost)
	}
	return r, valid(r.mean)
}

// NewAPI cache draws [0,sum) and tests <0. The database path sorts weight
// descending, adds 10 per route, then tests <=0. Its first row owns one
// additional draw. Equal weights have no stable database tie order.
func pairShares(a, b int) (low, high float64) {
	if a < 0 || b < 0 || a > 1000000 || b > 1000000 {
		return 0, 1
	}
	cache := .5
	if a+b > 0 {
		cache = float64(a) / float64(a+b)
	}
	low, high = cache, cache
	if a <= b {
		low = min(low, float64(a+9)/float64(a+b+20))
		high = max(high, float64(a+9)/float64(a+b+20))
	}
	if a >= b {
		low = min(low, float64(a+11)/float64(a+b+20))
		high = max(high, float64(a+11)/float64(a+b+20))
	}
	return
}

func (j *jointPreview) comparePair(in shadowPriceInput, a, b pairRoute, primary map[int64]int, cap float64) {
	j.enumeratePair(in, a, b, primary, cap, nil)
}

func (j *jointPreview) enumeratePair(in shadowPriceInput, a, b pairRoute, primary map[int64]int, cap float64, visitChoice func(pairChoice)) {
	if j.Reason == "no_distinct_pair" {
		j.Reason = "share_limit"
	}
	wa, keepA := primary[a.id]
	wb, keepB := primary[b.id]
	added := 0
	if !keepA {
		added++
	}
	if !keepB {
		added++
	}
	currentLow, currentHigh := pairShares(wa, wb)
	// A flagged route cannot gain share at either end of the range,
	// even if its old partner is replaced. The constraints are monotone.
	minLow, minHigh, maxLow, maxHigh := 1-cap, 1-cap, cap, cap
	if len(primary) == 2 {
		for id, weight := range primary {
			if a.restrict && id != a.id {
				lo, hi := pairShares(wa, weight)
				maxLow, maxHigh = min(maxLow, lo), min(maxHigh, hi)
			}
			if b.restrict && id != b.id {
				lo, hi := pairShares(weight, wb)
				minLow, minHigh = max(minLow, lo), max(minHigh, hi)
			}
		}
	}
	in.Incident = true
	in.TakeoverCost = max(a.peak, b.peak)
	// Costs increasing with A's share attain their worst value at high;
	// decreasing costs at low. The takeover bound also covers concentration.
	evaluate := func(x, y int) (pairChoice, bool) {
		low, high := pairShares(x, y)
		if high >= 1 || high > maxHigh+1e-12 || low > maxLow+1e-12 {
			return pairChoice{}, true
		}
		if low <= 0 || low < minLow-1e-12 || high < minHigh-1e-12 {
			return pairChoice{}, false
		}
		up, down := 0.0, 0.0
		for k, c := range a.costs {
			d := b.costs[k]
			if c > d {
				up = max(up, high*c+(1-high)*d)
			} else {
				down = max(down, low*c+(1-low)*d)
			}
		}
		in.NormalCost = max(low*a.mean+(1-low)*b.mean, high*a.mean+(1-high)*b.mean)
		in.StressCost = max(up, down, in.NormalCost) * simulator.ShockCostMultiplier
		quote := (&shadowWindow{}).quote(in)
		if keepA && keepB && x == wa && y == wb && (a.restrict || b.restrict) {
			j.CurrentStress = &quote
		}
		if quote.Ratio <= 0 {
			if j.Choice == nil {
				j.Reason = quote.Reason
			}
			return pairChoice{}, up >= down
		}
		choice := pairChoice{
			Channels: [2]int64{a.id, b.id}, Weights: [2]int{x, y}, Share: [2]float64{low, high}, Added: added,
			Ratio: quote.Ratio, Normal: in.NormalCost, Worst: max(in.StressCost, in.TakeoverCost),
			TargetShortfall: 100 * max(0, in.Target-(1-in.NormalCost/quote.Ratio)),
		}
		choice.normalLow = min(low*a.mean+(1-low)*b.mean, high*a.mean+(1-high)*b.mean)
		choice.TargetLowerMet = choice.meets(in.Tolerance)
		if keepA && x != wa {
			choice.weightChanges++
		}
		if keepB && y != wb {
			choice.weightChanges++
		}
		if keepA && keepB {
			choice.movement = max(math.Abs(currentLow-low), math.Abs(currentHigh-high))
		}
		return choice, up >= down
	}
	record := func(c pairChoice) {
		if c.Ratio <= 0 {
			return
		}
		if visitChoice != nil {
			visitChoice(c)
		}
		if c.better(j.Choice, in.Tolerance, false) {
			j.Choice = &c
		}
		if c.better(j.incidentChoice, in.Tolerance, true) {
			j.incidentChoice = &c
		}
		j.Reason = "verify_capacity_and_routing"
	}
	if keepA && keepB {
		current, _ := evaluate(wa, wb)
		record(current)
	}
	// For a fixed total, both gateways' A shares increase with x. The
	// smallest worst shock is at the crossing of the two monotone envelopes
	// or its predecessor. A coarse grid would miss narrow feasible intervals.
	const total = 10000
	at := func(x int) pairChoice { c, _ := evaluate(x, total-x); return c }
	cross := 1 + sort.Search(total-1, func(i int) bool {
		_, rising := evaluate(i+1, total-i-1)
		return rising
	})
	best := pairChoice{}
	for _, x := range []int{cross - 1, cross} {
		if x <= 0 || x >= total {
			continue
		}
		if c := at(x); c.Ratio > 0 && (best.Ratio == 0 || c.Ratio < best.Ratio) {
			best = c
		}
	}
	if best.Ratio == 0 {
		return
	}
	// At that price each model imposes an interval. Find the intersection,
	// then test its ends and the nearest weights preserving current traffic.
	pivot := best.Weights[0]
	feasible := func(x int) bool { return at(x).Ratio == best.Ratio }
	lo := 1 + sort.Search(pivot-1, func(i int) bool { return feasible(i + 1) })
	hi := pivot + sort.Search(total-1-pivot, func(i int) bool { return !feasible(pivot + 1 + i) })
	record(at(lo))
	record(at(hi))
	if keepA {
		record(at(max(lo, min(hi, wa))))
	}
	if keepB {
		record(at(max(lo, min(hi, total-wb))))
	}
	if !keepA || !keepB {
		return
	}
	// The worse of the two endpoint movements is minimized where their
	// signed errors balance. The target adds only one more linear boundary.
	near := lo + sort.Search(hi-lo+1, func(i int) bool {
		l, h := pairShares(lo+i, total-lo-i)
		return l+h >= currentLow+currentHigh
	})
	boundary := lo + sort.Search(hi-lo+1, func(i int) bool {
		reaches := at(lo + i).meets(in.Tolerance)
		return reaches == (a.mean <= b.mean)
	})
	for _, x := range []int{near - 1, near, boundary - 1, boundary} {
		if x >= lo && x <= hi {
			record(at(x))
		}
	}
}

func (c pairChoice) meets(tolerance float64) bool {
	return c.TargetShortfall <= 100*tolerance+1e-10
}

// Hard safety first. Never raise merely to hit the target here. The normal
// quote remains separately visible. During an incident, avoid an extra move
// to chase the target. Final ties keep the deterministic search order.
func (c pairChoice) better(best *pairChoice, tolerance float64, incident bool) bool {
	if best == nil || c.Ratio != best.Ratio {
		return best == nil || c.Ratio < best.Ratio
	}
	if !incident {
		if c.meets(tolerance) != best.meets(tolerance) {
			return c.meets(tolerance)
		}
	}
	if c.Added != best.Added {
		return c.Added < best.Added
	}
	if c.weightChanges != best.weightChanges {
		return c.weightChanges < best.weightChanges
	}
	if math.Abs(c.movement-best.movement) > 1e-12 {
		return c.movement < best.movement
	}
	return c.Normal < best.Normal-1e-12
}

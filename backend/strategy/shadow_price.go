package strategy

import (
	"math"

	"github.com/bejix/upstream-ops/backend/optimizer"
	"github.com/bejix/upstream-ops/backend/simulator"
)

// Numerical comparisons only. This type has no execution or authorization
// fields and is never converted into a pendingAction.
type shadowPriceInput struct {
	Current      float64 `json:"current"`
	NormalCost   float64 `json:"normal_cost"`
	StressCost   float64 `json:"stress_cost"`
	TakeoverCost float64 `json:"takeover_cost"`
	Target       float64 `json:"target"`
	Tolerance    float64 `json:"tolerance"`
	Floor        float64 `json:"floor"`
	MaxRaise     float64 `json:"max_raise"`
	MaxLower     float64 `json:"max_lower"`
	Precision    int     `json:"precision"`
	Incident     bool    `json:"incident"`
}

type shadowQuote struct {
	Ratio   float64 `json:"ratio,omitempty"`
	Minimum float64 `json:"minimum,omitempty"`
	Reason  string  `json:"reason"`
}

// One direction stays locked after the first clipped move. A replay owns
// one window per group; only the caller can start a fresh authorization window.
type shadowWindow struct {
	low, high float64
}

func (w *shadowWindow) quote(in shadowPriceInput) shadowQuote {
	for _, value := range []float64{in.Current, in.NormalCost, in.StressCost, in.TakeoverCost,
		in.Target, in.Floor, in.Tolerance, in.MaxRaise, in.MaxLower} {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return shadowQuote{Reason: "invalid_input"}
		}
	}
	if in.Current <= 0 || in.NormalCost <= 0 || in.StressCost <= 0 || in.TakeoverCost <= 0 ||
		in.Floor < 0 || in.Floor > in.Target || in.Target >= 1 || in.Tolerance < 0 || in.Tolerance >= 1 ||
		in.MaxLower < 0 || in.MaxLower > 1 || in.MaxRaise < 0 ||
		in.Precision != optimizer.NormalizeRatioPrecision(in.Precision) {
		return shadowQuote{Reason: "invalid_input"}
	}
	scale := math.Pow10(in.Precision)
	worst := max(in.NormalCost, in.StressCost, in.TakeoverCost)
	target := in.NormalCost / (1 - in.Target)
	minimum := ceilToPrecision(worst/(1-in.Floor), in.Precision)
	upper := in.Current * (1 + in.MaxRaise)
	// Avoid promising distinct ticks beyond the reliable precision of float64.
	if max(target, minimum, upper)*scale > 1e13 || minimum <= 0 {
		return shadowQuote{Reason: "invalid_input"}
	}
	low := max(minimum, w.low, ceilToPrecision(in.Current*(1-in.MaxLower), in.Precision))
	if w.high > 0 {
		upper = min(upper, w.high)
	}
	high := upperTick(in, upper)
	if in.MaxLower == 0 && low < in.Current {
		low = math.Ceil(in.Current*scale) / scale
	}
	margin := func(p float64) float64 { return 1 - in.NormalCost/p }
	safe := func(p float64) bool {
		return p > 0 && 1-worst/p+1e-12 >= in.Floor &&
			(in.MaxRaise > 0 || p <= in.Current) && (in.MaxLower > 0 || p >= in.Current) &&
			(p >= w.low || matchesFloorRatio(p, w.low)) && (w.high == 0 || p <= w.high || matchesFloorRatio(p, w.high))
	}
	currentOK := safe(in.Current)
	if currentOK && (in.Incident || math.Abs(margin(in.Current)-in.Target) <= in.Tolerance+1e-12) {
		return shadowQuote{in.Current, minimum, "hold"}
	}
	if low > high {
		if currentOK {
			return shadowQuote{in.Current, minimum, "hold"}
		}
		return shadowQuote{Minimum: minimum, Reason: "no_safe_tick"}
	}
	if in.Incident {
		if low < in.Current || !safe(low) {
			return shadowQuote{Minimum: minimum, Reason: "no_safe_tick"}
		}
		return shadowQuote{low, minimum, "restore"}
	}
	// Pick the most accurate safe tick before applying movement limits. A
	// continuous target just outside the allowed interval can already round
	// to its edge. Such a quote did not exhaust a directional allowance.
	best := max(minimum, math.Floor(target*scale)/scale)
	errorAt := func(p float64) float64 { return math.Abs(margin(p) - in.Target) }
	choose := func(p float64) {
		delta := errorAt(p) - errorAt(best)
		if delta < -1e-12 || math.Abs(delta) <= 1e-12 && math.Abs(p-in.Current) < math.Abs(best-in.Current) {
			best = p
		}
	}
	choose(max(minimum, math.Ceil(target*scale)/scale))
	if currentOK {
		choose(in.Current)
	}
	requested := best
	if best != in.Current {
		best = min(high, max(low, best))
		if currentOK {
			// A previously configured price may have more decimal places
			// than today's grid. Rounding a clipped move must not reverse it.
			choose(in.Current)
		}
	}
	if !safe(best) {
		return shadowQuote{Minimum: minimum, Reason: "no_safe_tick"}
	}
	reason := "target"
	switch {
	case best == in.Current:
		reason = "hold"
	case best > requested:
		reason, w.low = "lower_limit", low
	case best < requested:
		reason, w.high = "raise_limit", high
	case best == minimum && minimum > target:
		reason = "floor"
	}
	return shadowQuote{best, minimum, reason}
}

func upperTick(in shadowPriceInput, upper float64) float64 {
	scale := math.Pow10(in.Precision)
	high := math.Floor(upper*scale) / scale
	if nearest := math.Round(upper*scale) / scale; matchesFloorRatio(nearest, upper) {
		high = nearest
	}
	if in.MaxRaise == 0 && high > in.Current {
		high = math.Floor(in.Current*scale) / scale
	}
	return high
}

// Use the exact nominal route that v19 evaluated, keeping the aggregate and
// per-model stress constraints. Require the most expensive remaining path
// to cover the floor even if it takes every request. No capacity is inferred.
func shadowCosts(routes []simulator.Route, byModel map[string][]simulator.Route, cap float64) (normal, stress, takeover float64) {
	normal, stress = routeWeightedCost(routes), simulator.WorstCaseCost(routes, cap)
	for _, route := range routes {
		takeover = max(takeover, route.CostBase)
	}
	for _, group := range byModel {
		stress = max(stress, simulator.WorstCaseCost(group, cap))
		for _, route := range group {
			takeover = max(takeover, route.CostBase)
		}
	}
	return
}

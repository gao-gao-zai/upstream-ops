package strategy

import (
	"math"
	"sort"

	"github.com/bejix/upstream-ops/backend/storage"
)

// The search is conditional on the quoted contract and equal nominal weights.
// A pair of distinct supplier accounts does not prove independent capacity.
// Never return an executable action, a key ID, or an inferred recovery.
type shadowFallback struct {
	Maximum  float64 `json:"maximum"`
	Gap      float64 `json:"gap"`
	Next     string  `json:"next"`
	Checked  int     `json:"pairs_checked"`
	Complete bool    `json:"search_complete"`
	Channels []int64 `json:"proposed_channels,omitempty"`
	Ratio    float64 `json:"conditional_ratio,omitempty"`
}

const shadowPairBudget = 32

func (g *shadowGroup) checkFallback(selected, candidates []candidateInfo, models map[string]struct{}, signals map[int64]channelHealth, policy storage.StrategyPolicy, nonRatio bool) {
	if nonRatio {
		g.Input, g.Preview = nil, shadowQuote{Reason: "unverified_billing_basis"}
		return
	}
	if g.Input == nil {
		return
	}
	for _, c := range selected {
		if signal := signals[c.channel.ID]; !signal.fresh || signal.rawState != storage.HealthStateHealthy {
			g.Input, g.Preview = nil, shadowQuote{Reason: "unverified_health"}
			return
		}
	}
	// The existence of a safe grid point is independent of the target and
	// of a later failover proposal. Check it before discarding the pool.
	in := *g.Input
	in.Incident = true
	q := (&shadowWindow{}).quote(in)
	if q.Reason != "no_safe_tick" {
		return
	}
	maximum := upperTick(in, in.Current*(1+in.MaxRaise))
	scale := math.Pow10(in.Precision)
	f := &shadowFallback{Maximum: maximum, Gap: math.Round((q.Minimum-maximum)*scale) / scale, Next: "manual_review"}
	g.Fallback = f
	if len(selected) != 2 || policy.MinPrimaryChannels > 2 || policy.MaxPrimaryShare > 0 && policy.MaxPrimaryShare < .5 {
		f.Next = "preserve_redundancy"
		return
	}
	pool := make([]candidateInfo, 0, len(candidates))
	for _, c := range candidates {
		s := signals[c.channel.ID]
		if c.nonRatioBilling || !s.fresh || c.channel.Status != 1 || c.channel.Binding == nil || c.channel.Binding.UpstreamChannelID == 0 ||
			s.state != storage.HealthStateHealthy || s.rawState != storage.HealthStateHealthy ||
			c.costBasis.Contract <= 0 || c.costBase <= 0 || !costConfidenceMeets(c.confidence, "medium") ||
			!costConfidenceMeets(c.confidence, policy.AutoMinCostConfidence) || len(missingModelCoverage([]candidateInfo{c}, models)) != 0 ||
			modelCostConfidenceBlock([]candidateInfo{c}, models, policy.AutoMinCostConfidence) != "" ||
			modelCostConfidenceBlock([]candidateInfo{c}, models, "medium") != "" {
			continue
		}
		pool = append(pool, c)
	}
	sort.Slice(pool, func(i, j int) bool { return pool[i].channel.ID < pool[j].channel.ID })
	for i, a := range pool {
		for _, b := range pool[i+1:] {
			if f.Checked == shadowPairBudget {
				return
			}
			f.Checked++
			if a.channel.ID == b.channel.ID || a.channel.Binding.UpstreamChannelID == b.channel.Binding.UpstreamChannelID ||
				(a.channel.ID == selected[0].channel.ID && b.channel.ID == selected[1].channel.ID) ||
				(a.channel.ID == selected[1].channel.ID && b.channel.ID == selected[0].channel.ID) {
				continue
			}
			// Both support every required model. Equal model demand here is
			// sufficient: each model's stress and takeover must pass on its own.
			routes, _, byModel := modelAwareRoutes([]candidateInfo{a, b}, nil, nil, models)
			in.NormalCost, in.StressCost, in.TakeoverCost = shadowCosts(routes, byModel, policy.MaxPrimaryShare)
			quote := (&shadowWindow{}).quote(in)
			if quote.Ratio > 0 && (f.Ratio == 0 || quote.Ratio < f.Ratio) {
				f.Channels, f.Ratio = []int64{a.channel.ID, b.channel.ID}, quote.Ratio
				f.Next = "verify_pair_capacity_and_routing"
			}
		}
	}
	f.Complete = true
}

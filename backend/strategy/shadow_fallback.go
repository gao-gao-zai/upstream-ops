package strategy

import (
	"math"
	"sort"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

// Retain the old rejection and gap independently of any conditional alternative.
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

type routeComparison struct {
	live                                        bool
	now                                         time.Time
	audits                                      costAudits
	group                                       string
	channels                                    []downstream.RemoteChannel
	candidates, selected                        []candidateInfo
	models                                      map[string]struct{}
	facts                                       []storage.MarginFact
	signals                                     map[int64]channelHealth
	policy                                      storage.StrategyPolicy
	groupBillingUnknown, originalBillingUnknown bool
}

type jointPreview struct {
	CurrentStress  *shadowQuote `json:"current_pair_stress,omitempty"`
	ContractOnly   int          `json:"contract_only_channels,omitempty"`
	Restricted     int          `json:"cost_restricted_channels,omitempty"`
	Reason         string       `json:"reason"`
	Eligible       int          `json:"eligible_channels"`
	Checked        int          `json:"pairs_checked"`
	Complete       bool         `json:"search_complete"`
	GroupOnly      bool         `json:"group_only,omitempty"`
	Incident       bool         `json:"incident,omitempty"`
	Choice         *pairChoice  `json:"choice,omitempty"`
	incidentChoice *pairChoice
}

func (j *jointPreview) useIncidentChoice() {
	j.Incident = true
	j.Choice = j.incidentChoice
}

func (g *shadowGroup) compareRoutes(in shadowPriceInput, scope routeComparison) {
	// Keep the original planner's quote for comparison. A dubious original
	// pair cannot vouch for an alternative, nor invalidate two independent
	// healthy channels. Group-wide billing uncertainty blocks both.
	if scope.originalBillingUnknown || scope.groupBillingUnknown {
		g.Input, g.Preview = nil, shadowQuote{Reason: "unverified_billing_basis"}
	}
	if g.Input != nil {
		for _, c := range scope.selected {
			if !scope.fresh(c.channel.ID) {
				g.Input, g.Preview = nil, shadowQuote{Reason: "unverified_health"}
				break
			}
		}
	}
	if g.Input != nil {
		q := (&shadowWindow{}).quote(*g.Input)
		if q.Reason == "no_safe_tick" {
			maximum := upperTick(in, in.Current*(1+in.MaxRaise))
			scale := math.Pow10(in.Precision)
			g.Fallback = &shadowFallback{Maximum: maximum, Gap: math.Round((q.Minimum-maximum)*scale) / scale, Next: "manual_review"}
		}
	}
	g.Joint = scope.search(in)
	g.syncFallback()
}

func (g *shadowGroup) syncFallback() {
	f, j := g.Fallback, g.Joint
	if f == nil || j == nil {
		return
	}
	f.Checked, f.Complete = j.Checked, j.Complete
	if j.Reason == "preserve_redundancy" {
		f.Next = j.Reason
	}
	if c := j.Choice; c != nil {
		f.Channels, f.Ratio = c.Channels[:], c.Ratio
		f.Next = "verify_pair_capacity_and_routing"
	}
}

func (s routeComparison) fresh(id int64) bool {
	h := s.signals[id]
	return h.fresh && h.rawState == storage.HealthStateHealthy && h.state == storage.HealthStateHealthy
}

// Inspect all enabled channels, including unbound ones omitted by the
// optimizer. A shared primary cannot safely be demoted in a local search.
func (s routeComparison) primaries() (map[int64]int, string) {
	var top []downstream.RemoteChannel
	for _, ch := range s.channels {
		if ch.Status != 1 || !contains(ch.Groups, s.group) {
			continue
		}
		if len(top) > 0 && ch.Priority < top[0].Priority {
			continue
		}
		if len(top) > 0 && ch.Priority > top[0].Priority {
			top = top[:0]
		}
		top = append(top, ch)
	}
	if len(top) > 2 {
		return nil, "preserve_redundancy"
	}
	primary := map[int64]int{}
	for _, ch := range top {
		if len(ch.Groups) != 1 {
			return nil, "shared_primary"
		}
		if ch.Binding == nil || ch.ID <= 0 {
			return nil, "unmanaged_primary"
		}
		primary[ch.ID] = ch.Weight
	}
	if len(primary) == 0 || len(primary) != len(top) {
		return nil, "unknown_primary"
	}
	return primary, ""
}

func (s routeComparison) search(in shadowPriceInput) *jointPreview {
	return s.searchPairs(in, nil)
}

// The execution planner supplies its own screened candidate pool and ranks
// the feasible points independently. Never parse shadow JSON as authority.
func (s routeComparison) searchPairs(in shadowPriceInput, visitChoice func(pairChoice)) *jointPreview {
	j := &jointPreview{GroupOnly: len(s.models) == 0 || s.policy.IgnoreChannelModels}
	cap := s.policy.MaxPrimaryShare
	switch {
	case s.groupBillingUnknown:
		j.Reason = "unverified_billing_basis"
		return j
	case s.policy.MinPrimaryChannels > 2 || cap < .5 || cap > 1 || math.IsNaN(cap):
		j.Reason = "preserve_redundancy"
		return j
	}
	primary, reason := s.primaries()
	if reason != "" {
		j.Reason = reason
		return j
	}
	var models []string
	if !j.GroupOnly {
		models = sortedModelKeys(s.models)
	}
	var demand map[string]float64
	var total float64
	if len(models) != 0 {
		demand, _ = modelDemand(s.facts, s.models)
		// Add in key order so a rounding tie cannot depend on map order.
		for _, model := range models {
			total += demand[model]
		}
	}
	pool := make([]pairRoute, 0, len(s.candidates))
	for _, c := range s.candidates {
		if route, ok := s.route(c, models, demand, total); ok {
			if route.restrict {
				j.Restricted++
				if _, active := primary[route.id]; !active {
					continue
				}
			}
			if route.contractOnly {
				j.ContractOnly++
			}
			pool = append(pool, route)
		}
	}
	j.Eligible = len(pool)
	// The most expensive model on either surviving channel is a lower
	// bound on any feasible pair. Prefer that bound over arbitrary ID order.
	sort.Slice(pool, func(i, k int) bool {
		a, b := pool[i], pool[k]
		if a.peak != b.peak {
			return a.peak < b.peak
		}
		if a.mean != b.mean {
			return a.mean < b.mean
		}
		return a.id < b.id
	})
	j.Reason = "no_distinct_pair"
	if j.Restricted > 0 && len(pool) < 2 {
		j.Reason = "billing_review"
	}
	seen := map[[2]int64]bool{}
	visit := func(a, b pairRoute) bool {
		if a.id > b.id {
			a, b = b, a
		}
		key := [2]int64{a.id, b.id}
		if seen[key] || a.id == b.id || a.account == b.account {
			return true
		}
		if j.Checked >= shadowPairBudget {
			return false
		}
		seen[key] = true
		j.Checked++
		j.enumeratePair(in, a, b, primary, cap, visitChoice)
		return true
	}
	// Reserve the actual and legacy pairs, then the cheapest pair with
	// distinct accounts, even when a large account has many bindings.
	var current, legacy []pairRoute
	for _, r := range pool {
		if _, ok := primary[r.id]; ok {
			current = append(current, r)
		}
		if len(s.selected) == 2 && (r.id == s.selected[0].channel.ID || r.id == s.selected[1].channel.ID) {
			legacy = append(legacy, r)
		}
	}
	for _, pair := range [][]pairRoute{current, legacy} {
		if len(pair) == 2 {
			visit(pair[0], pair[1])
		}
	}
	firstOther := len(pool)
	for i := 1; i < len(pool); i++ {
		if pool[i].account != pool[0].account {
			firstOther = i
			visit(pool[0], pool[i])
			break
		}
	}
	// Protect at least one single-channel replacement per remaining
	// primary. A large pool must not force a two-channel change by default.
	for _, a := range current {
		for _, b := range pool {
			if _, alreadyPrimary := primary[b.id]; !alreadyPrimary && a.account != b.account {
				visit(a, b)
				break
			}
		}
	}
	// Advance the more expensive survivor first. This orders the remaining
	// pairs by their takeover bound instead of exhausting the first row.
	for i, b := range pool {
		// Skip the leading same-account run in O(1). Such pairs cannot
		// provide redundancy and must not exhaust the evaluation budget.
		start := 0
		if b.account == pool[0].account {
			start = firstOther
		}
		for k := start; k < i; k++ {
			a := pool[k]
			if !visit(a, b) {
				if j.Choice == nil {
					j.Reason = "search_incomplete"
				}
				return j
			}
		}
	}
	j.Complete = true
	return j
}

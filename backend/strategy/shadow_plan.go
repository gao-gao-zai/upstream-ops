package strategy

import (
	"encoding/json"
	"maps"
	"math"
	"slices"
	"sort"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
)

// Internal plan summaries already identify groups and selected channels. Use
// only numeric channel IDs here, with no names, URLs, key IDs or raw errors.
// QuoteRevision is a fingerprint of the observed numeric inputs. It is not a
// supplier's effective price version or authority to reset a limit.
type shadowCandidate struct {
	ID         int64               `json:"id"`
	Status     int                 `json:"status"`
	Priority   int                 `json:"priority"`
	Weight     int                 `json:"weight"`
	Health     storage.HealthState `json:"health"`
	Stage      string              `json:"stage"`
	Contract   float64             `json:"contract,omitempty"`
	Cost       float64             `json:"cost,omitempty"`
	Source     string              `json:"source,omitempty"`
	Confidence string              `json:"confidence,omitempty"`
}

type shadowGroup struct {
	Candidates    []shadowCandidate `json:"candidates"`
	QuoteRevision string            `json:"quote_revision"`
	Input         *shadowPriceInput `json:"input,omitempty"`
	Preview       shadowQuote       `json:"preview"`
	Fallback      *shadowFallback   `json:"fallback,omitempty"`
	Joint         *jointPreview     `json:"joint,omitempty"`
}

func (g *shadowGroup) add(channel downstream.RemoteChannel, health storage.HealthState, stage string, basis CostBasis) {
	switch health {
	case storage.HealthStateHealthy, storage.HealthStateDegraded, storage.HealthStateOpen, storage.HealthStateHalfOpen, storage.HealthStateManualOff:
	default:
		health = storage.HealthStateUnknown
	}
	row := shadowCandidate{ID: channel.ID, Status: channel.Status, Priority: channel.Priority,
		Weight: channel.Weight, Health: health, Stage: stage}
	if basis.Value > 0 && !math.IsInf(basis.Value, 0) && basis.Contract >= 0 && !math.IsInf(basis.Contract, 0) {
		row.Contract, row.Cost, row.Source, row.Confidence = basis.Contract, basis.Value, basis.Source, basis.Confidence
	}
	g.Candidates = append(g.Candidates, row)
}

// Pricing stopped before legacy candidate selection. Describe membership
// without doing any additional cost lookups or inventing a price.
func skippedShadow(group, reason string, channels []downstream.RemoteChannel, signals map[int64]channelHealth) *shadowGroup {
	g := &shadowGroup{Preview: shadowQuote{Reason: reason}}
	for _, channel := range channels {
		if !contains(channel.Groups, group) {
			continue
		}
		stage := "not_evaluated"
		if channel.Status != 1 {
			stage = "disabled"
		} else if channel.Binding == nil {
			stage = "unbound"
		}
		g.add(channel, signals[channel.ID].state, stage, CostBasis{})
	}
	g.finalize(nil)
	return g
}

func (g *shadowGroup) finalize(eligible []candidateInfo) {
	ids := make(map[int64]bool, len(eligible))
	for _, candidate := range eligible {
		ids[candidate.channel.ID] = true
	}
	sort.Slice(g.Candidates, func(i, j int) bool { return g.Candidates[i].ID < g.Candidates[j].ID })
	prices := make([][3]any, 0, len(g.Candidates))
	for i := range g.Candidates {
		row := &g.Candidates[i]
		if row.Stage == "candidate" && !ids[row.ID] {
			row.Stage = "health_filtered"
		}
		prices = append(prices, [3]any{row.ID, row.Contract, row.Cost})
	}
	g.QuoteRevision = digest(prices)
}

// Preview v2 only on the comparable contract routes. Status and action
// generation remain exclusively under the legacy planner's control.
func (g *shadowGroup) price(input shadowPriceInput, selected []candidateInfo, routes []simulator.Route, byModel map[string][]simulator.Route, cap float64, contract, healthy bool) {
	ids := make(map[int64]bool, len(selected))
	for _, c := range selected {
		ids[c.channel.ID] = true
	}
	for i := range g.Candidates {
		if ids[g.Candidates[i].ID] {
			g.Candidates[i].Stage = "selected"
		}
	}
	switch {
	case !contract:
		g.Preview.Reason = "no_contract"
	case !healthy:
		g.Preview.Reason = "uncertain_health_or_cost"
	case len(ids) < 2:
		g.Preview.Reason = "no_takeover"
	default:
		for _, modelRoutes := range byModel {
			if len(modelRoutes) < 2 {
				g.Preview.Reason = "no_takeover"
				return
			}
		}
		for _, c := range selected {
			if c.healthState != storage.HealthStateHealthy || !costConfidenceMeets(c.confidence, "medium") {
				g.Preview.Reason = "uncertain_health_or_cost"
				return
			}
		}
		input.NormalCost, input.StressCost, input.TakeoverCost = shadowCosts(routes, byModel, cap)
		g.Input = &input
	}
}

// MySQL summary_json is TEXT. Bound the additional data in both modes and
// discard it as a whole if it will not fit. Never truncate the original plan.
func appendShadow(base string, summary map[string]any, groups map[string]*shadowGroup, routing []pendingAction, budget int, audits ...costAudits) string {
	summaries, _ := summary["groups"].([]map[string]any)
	if len(groups) == 0 || budget <= 0 {
		return base
	}
	for _, action := range routing {
		if action.reason == "health_failover" {
			for _, name := range action.affectedGroups {
				if g := groups[name]; g != nil {
					if g.Input != nil {
						g.Input.Incident = true
					}
					if g.Joint != nil {
						g.Joint.useIncidentChoice()
						g.syncFallback()
					}
				}
			}
		}
	}
	// Reference the existing summary by index. No extra group names or
	// identifier-bearing action payloads enter this diagnostic object.
	items := make(map[int]*shadowGroup, len(groups))
	referenced := make(map[string]bool, len(summaries))
	for i, summary := range summaries {
		name, _ := summary["group"].(string)
		g := groups[name]
		if g == nil {
			continue
		}
		if g.Input != nil {
			// A single snapshot has no prior v2 execution authority. Each
			// quote is independent; only sequential replays carry a window.
			g.Preview = (&shadowWindow{}).quote(*g.Input)
		}
		items[i] = g
		referenced[name] = true
	}
	// Groups absent from the legacy summary have neither a contract price
	// nor sales. Keep their membership anonymous and out of executable groups.
	unpriced := []*shadowGroup{}
	for _, name := range slices.Sorted(maps.Keys(groups)) {
		if !referenced[name] {
			unpriced = append(unpriced, groups[name])
		}
	}
	payload := map[string]any{"schema": 1, "gateway_routing": "unknown",
		"assumed_routing": "nominal_weight_plus_10", "scope": "price_preview_only",
		"joint_routing":        "cache_and_database_if_both_pass_request_filters",
		"joint_weight_scope":   "current_or_positive_pair_total_10000",
		"takeover_feasibility": "unknown", "groups": items, "unpriced": unpriced}
	if len(audits) > 0 && len(audits[0]) > 0 {
		payload["cost_audit"] = audits[0]
		payload["preview_basis"] = "legacy_before_cost_audit"
	}
	raw, err := json.Marshal(payload)
	if _, ok := payload["cost_audit"]; ok && (err != nil || len(raw)+len(`,"shadow_v2":`) > budget) {
		delete(payload, "cost_audit")
		delete(payload, "preview_basis")
		payload["cost_audit_omitted"] = true
		raw, err = json.Marshal(payload)
		if len(raw)+len(`,"shadow_v2":`) > budget {
			delete(payload, "cost_audit_omitted")
			raw, err = json.Marshal(payload)
		}
	}
	if err != nil {
		return base
	}
	if len(raw)+len(`,"shadow_v2":`) > budget {
		// On large sites retain the pricing comparison before spending
		// space on excluded channels. Do not present a partial candidate set.
		compact := make(map[int]*shadowGroup)
		for i, g := range items {
			if g.Input != nil || g.Joint != nil {
				compact[i] = &shadowGroup{Input: g.Input, Preview: g.Preview, QuoteRevision: g.QuoteRevision, Fallback: g.Fallback, Joint: g.Joint}
			}
		}
		delete(payload, "unpriced")
		payload["groups"], payload["omitted"] = compact, "candidates_and_skipped_groups"
		raw, err = json.Marshal(payload)
		if err != nil {
			return base
		}
		if len(raw)+len(`,"shadow_v2":`) > budget {
			// Do not push previously available quotes out of the summary
			// on large sites just because the joint comparison was added.
			for i, g := range compact {
				if g.Input == nil {
					delete(compact, i)
					continue
				}
				g.Joint = nil
				if g.Fallback != nil {
					// A conditional pair without its verified weights would
					// be ambiguous. Keep only the original gap in this view.
					f := *g.Fallback
					f.Channels, f.Ratio, f.Next = nil, 0, "manual_review"
					g.Fallback = &f
				}
			}
			delete(payload, "joint_routing")
			delete(payload, "joint_weight_scope")
			payload["omitted"] = "candidates_skipped_groups_and_joint"
			raw, err = json.Marshal(payload)
			if err != nil {
				return base
			}
		}
	}
	if len(raw)+len(`,"shadow_v2":`) > budget {
		raw = []byte(`{"schema":1,"omitted":"size_limit"}`)
	}
	if len(raw)+len(`,"shadow_v2":`) > budget {
		return base
	}
	withPreview := maps.Clone(summary)
	withPreview["shadow_v2"] = json.RawMessage(raw)
	result, err := jsonString(withPreview)
	if err != nil || len(result)-len(base) > budget {
		return base
	}
	return result
}

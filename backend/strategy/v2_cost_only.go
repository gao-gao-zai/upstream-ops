package strategy

import (
	"maps"
	"math"
	"slices"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
)

// Only solve calls this, with its own channel slice. Do not pass these
// comparison inputs to the planner, health targets, control state or grants.
func (in *adviceInputs) prepareCostOnlyAdvice(channels []downstream.RemoteChannel, result *V2Advice) {
	now := result.ObservedAt
	candidates := map[int64]downstream.RemoteChannel{}
	bases := map[int64]string{}
	for i := range channels {
		ch := channels[i]
		if ch.NativeAssociationStatus != nativedata.CostOnly {
			continue
		}
		// An existing legacy binding must not bypass the bill gate.
		channels[i].Binding, channels[i].NativeBinding, channels[i].NativeAssociations = nil, false, nil
		if ch.Status != 1 || (ch.Type != 17 && ch.Type != 24) || len(ch.Groups) != 1 || len(ch.NativeCostAssociations) != 1 {
			continue
		}
		a := ch.NativeCostAssociations[0]
		if a.Reason != nativedata.CostOnly || a.DownstreamID != result.DownstreamID || a.ChannelID != ch.ID ||
			a.ValidFrom.IsZero() || a.ValidFrom.After(now) || a.ValidUntil == nil || !a.ValidUntil.After(now) || a.RetiredAt != nil || a.AuditBasis() == "" {
			continue
		}
		if ch.Binding == nil {
			ch.Binding = &storage.DownstreamKeyBinding{
				DownstreamID: a.DownstreamID, DownstreamChannelID: a.ChannelID, UpstreamChannelID: a.UpstreamChannelID,
				UpstreamKeyID: a.UpstreamKeyID, UpstreamKeyGroup: a.GroupName, UpstreamRatio: a.Ratio,
			}
		}
		ch.NativeBinding, ch.NativeAssociations = true, []storage.NativeKeyAssociation{a}
		if basis, cost := auditBinding(ch, now); basis != "" && cost > 0 && !math.IsInf(cost, 0) && ch.Binding.DownstreamChannelID == ch.ID {
			candidates[ch.ID] = ch
			bases[ch.ID] = basis
		}
	}
	if len(candidates) == 0 {
		return
	}
	// Restore only the privately audited hourly comparison. Keep line-level
	// expected costs empty: an hourly charge cannot establish a model price.
	in.facts = slices.Clone(in.facts)
	for i := range in.facts {
		f := &in.facts[i]
		ch, ok := candidates[f.DownstreamChannelID]
		if !ok {
			continue
		}
		if f.Quality != storage.MarginQualityCostOnly || f.CalculationVersion != storage.NativeRatioCalculation ||
			f.AuditQuote == nil || f.AuditQuote.Basis != bases[ch.ID] ||
			f.DownstreamGroup != ch.Groups[0] || f.ExpectedRevenue != 0 || f.ExpectedCost != 0 {
			f.AuditQuote = nil
			continue
		}
		f.Quality, f.ExpectedRevenue = storage.MarginQualityExact, f.Revenue
	}
	// Include every allocation, across groups. A receipt from a retired
	// account or a partial, shared, mixed or mismatched hour cannot qualify.
	audits := auditCosts(in.facts, candidates, now)
	in.contracts = maps.Clone(in.contracts)
	if in.contracts == nil {
		in.contracts = observedContracts{}
	}
	for i := range channels {
		ch, ok := candidates[channels[i].ID]
		if !ok {
			continue
		}
		audit := audits[ch.ID]
		// Checked includes historical terms. Only a verified sample for
		// today's binding sets contract, and intervening terms clear it.
		if audit == nil || audit.Checked == 0 || !(audit.contract > 0) || audit.Unknown > 0 || audit.CountMismatch > 0 || audit.Review != "" {
			continue
		}
		cost := audit.contract
		if existing, recorded := in.contracts[ch.ID]; recorded && existing != cost && (existing != 0 || in.channels[i].Binding != nil) {
			continue
		}
		channels[i], in.contracts[ch.ID] = ch, cost
		until := *ch.NativeAssociations[0].ValidUntil
		if result.ValidUntil.After(until) {
			result.ValidUntil = until
		}
	}
}

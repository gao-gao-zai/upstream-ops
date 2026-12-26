package strategy

import (
	"slices"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
)

// A legacy binding hides the native owner in the UI, even if the live key
// changed. Use the observed slots for validation, never as a replacement for
// the binding the operator approved. Keep legacy groups and the source intact.
func (s *Service) v2EvidenceChannels(policy storage.StrategyPolicy, channels []downstream.RemoteChannel, downstreamID uint) []downstream.RemoteChannel {
	if !hasV2Groups(policy) {
		return channels
	}
	control, ok := s.control.(interface{ NativeDataEnabled() bool })
	native := ok && control.NativeDataEnabled()
	return evidenceChannelsFor(channels, downstreamID, native, func(group string) bool {
		return policy.GroupPriceControls[group].DecisionV2
	})
}

func evidenceChannelsFor(channels []downstream.RemoteChannel, downstreamID uint, native bool, include func(string) bool) []downstream.RemoteChannel {
	out := slices.Clone(channels)
	for i := range out {
		ch := &out[i]
		if len(ch.Groups) != 1 || !include(ch.Groups[0]) || ch.Binding == nil {
			continue
		}
		if !native && !ch.NativeBinding && ch.NativeConfigurationVersion == "" && ch.NativeAssociationStatus == "" && len(ch.NativeCostAssociations) == 0 {
			continue
		}
		if !ch.NativeBinding || ch.NativeCostAssociations != nil {
			ch.NativeAssociations = ch.NativeCostAssociations
		}
		ch.NativeBinding = true // require auditBinding even when matching failed
		if ch.NativeAssociationStatus == "unavailable" || ch.NativeAssociationStatus == nativedata.CostOnly ||
			slices.ContainsFunc(ch.NativeAssociations, func(a storage.NativeKeyAssociation) bool { return a.Reason == nativedata.CostOnly }) ||
			ch.Binding.DownstreamChannelID != ch.ID ||
			(downstreamID != 0 && ch.Binding.DownstreamID != downstreamID) {
			ch.NativeAssociations = nil
		}
	}
	return out
}

// Demand follows the downstream group. Cost confidence and amendments follow
// the current supplier key and, in native mode, its exact pricing terms.
func v2CostFacts(rows []storage.MarginFact, channels map[int64]downstream.RemoteChannel, now time.Time) []storage.MarginFact {
	out := make([]storage.MarginFact, 0, len(rows))
	bases := map[int64]string{}
	for _, f := range rows {
		ch := channels[f.DownstreamChannelID]
		b := ch.Binding
		if b == nil || b.DownstreamID == 0 || f.DownstreamID != b.DownstreamID || b.DownstreamChannelID != ch.ID ||
			b.UpstreamChannelID == 0 || f.UpstreamChannelID != b.UpstreamChannelID || b.UpstreamKeyID <= 0 || f.UpstreamKeyID != b.UpstreamKeyID {
			continue
		}
		if ch.NativeBinding {
			basis, ok := bases[ch.ID]
			if !ok {
				basis, _ = auditBinding(ch, now)
				bases[ch.ID] = basis
			}
			if basis == "" || f.CalculationVersion != storage.NativeRatioCalculation || f.AuditQuote == nil || f.AuditQuote.Basis != basis {
				continue
			}
		} else if f.CalculationVersion >= storage.NativeRatioCalculation {
			continue
		}
		out = append(out, f)
	}
	return out
}

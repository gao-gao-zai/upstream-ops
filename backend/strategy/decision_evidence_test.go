package strategy

import (
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestDecisionV2ManualBindingNeedsLiveOwner(t *testing.T) {
	for _, change := range []string{"account", "key", "price", "missing", "ambiguous", "unavailable", "failed_primary"} {
		t.Run(change, func(t *testing.T) {
			now := time.Now()
			p, state, h := v2Fixture(now, .12, .15, .14)
			v2NativeBindings(state, 1, now)
			ch := &state.Channels[1]
			slot := &ch.NativeCostAssociations[0]
			switch change {
			case "account":
				slot.UpstreamChannelID = 1
			case "key":
				slot.UpstreamKeyID++
			case "price":
				slot.Ratio += .01
			case "missing":
				ch.NativeCostAssociations = nil
			case "ambiguous":
				ch.NativeCostAssociations = append(ch.NativeCostAssociations, *slot)
			case "unavailable":
				ch.NativeAssociationStatus = "unavailable"
			case "failed_primary":
				h[2] = channelHealth{state: storage.HealthStateOpen, rawState: storage.HealthStateOpen, fresh: true}
				slot.UpstreamChannelID = 1
			}
			g, actions, _ := v2Build(t, p, state, h)
			require.Equal(t, "unverified_contract", g["reason_code"])
			require.False(t, hasAutomaticExecution(actions))
			require.False(t, ch.NativeBinding)
			require.Empty(t, ch.NativeAssociations)
		})
	}
}

func TestDecisionV2EvidenceLeavesLegacyGroupsAlone(t *testing.T) {
	now := time.Now()
	p, state, h := v2Fixture(now, .12, .15)
	v2NativeBindings(state, 1, now)
	for i := range state.Channels {
		ch := &state.Channels[i]
		ch.NativeCostAssociations = nil
		ch.Groups = []string{"legacy"}
	}
	state.GroupRatios["legacy"] = .20
	state.Channels[0].Weight = 10000
	svc := &Service{}
	_, mixed, _, err := svc.buildPlan(p, state, nil, nil, h, healthSummary{used: true}, "test", now)
	require.NoError(t, err)
	p.GroupPriceControls = nil
	_, legacy, _, err := svc.buildPlan(p, state, nil, nil, h, healthSummary{used: true}, "test", now)
	require.NoError(t, err)
	require.NotEmpty(t, legacy)
	require.Equal(t, legacy, mixed)
}

func TestDecisionV2CostEvidenceFollowsCurrentKey(t *testing.T) {
	for _, native := range []bool{false, true} {
		now := time.Now()
		p, state, h := v2Fixture(now, .12, .15)
		p.AutoMinCostConfidence = "high"
		if native {
			v2NativeBindings(state, 1, now)
		}
		var facts []storage.MarginFact
		start := now.Truncate(time.Hour).Add(-4 * time.Hour)
		for _, ch := range state.Channels {
			f := storage.MarginFact{DownstreamID: 1, DownstreamChannelID: ch.ID, DownstreamGroup: "g", ModelName: "model",
				UpstreamChannelID: ch.Binding.UpstreamChannelID, UpstreamKeyID: ch.Binding.UpstreamKeyID,
				BucketStart: start, BucketEnd: start.Add(time.Hour), UpdatedAt: now.Add(-time.Minute),
				Cost: 1, ExpectedCost: 1, Revenue: 2, ExpectedRevenue: 2, SettlementStatus: "settled", Quality: storage.MarginQualityExact}
			if native {
				f.CalculationVersion = storage.NativeRatioCalculation
				f.AuditQuote = &storage.MarginAuditQuote{Basis: ch.NativeCostAssociations[0].AuditBasis(), Dimensions: 1, Requests: 1, Charges: 1, Expected: 1}
			}
			facts = append(facts, f)
		}
		g, actions, _ := v2Build(t, p, state, h, facts...)
		require.Equal(t, "high", g["confidence"])
		require.True(t, hasAutomaticExecution(actions))
		changes := []func(*storage.MarginFact){
			func(f *storage.MarginFact) { f.DownstreamID++ },
			func(f *storage.MarginFact) { f.UpstreamChannelID++ },
			func(f *storage.MarginFact) { f.UpstreamKeyID++ },
		}
		if native {
			changes = append(changes, func(f *storage.MarginFact) { f.AuditQuote = nil },
				func(f *storage.MarginFact) { f.AuditQuote = &storage.MarginAuditQuote{Basis: "previous-quote"} })
		}
		for _, change := range changes {
			old := facts[0]
			change(&old)
			g, actions, _ = v2Build(t, p, state, h, old, facts[1])
			require.Equal(t, "uncertain_cost", g["reason_code"])
			require.False(t, hasAutomaticExecution(actions))
		}

		p.AutoMinCostConfidence = "medium"
		without, _, _ := v2Build(t, p, state, h)
		var stale []storage.MarginFact
		for i := 0; i < 6; i++ {
			f := facts[0]
			f.BucketStart = start.Add(-time.Duration(i) * time.Hour)
			f.BucketEnd = f.BucketStart.Add(time.Hour)
			f.Cost = 1.5
			if native {
				f.AuditQuote = &storage.MarginAuditQuote{Basis: "previous-quote", Dimensions: 1, Requests: 1, Charges: 1, Expected: 1}
			} else {
				f.UpstreamKeyID++
			}
			stale = append(stale, f)
		}
		g, _, _ = v2Build(t, p, state, h, stale...)
		require.Equal(t, without["decision_revision"], g["decision_revision"])
		require.Equal(t, without["current_margin"], g["current_margin"])
		stale[0].ModelName = "still-required"
		g, _, _ = v2Build(t, p, state, h, stale...)
		require.Equal(t, "uncertain_model_cost", g["reason_code"], "historical demand must survive cost filtering")
	}
}

package strategy

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

// Check the observable invariants against the original planning entry point
// and compare advice to a separate, explicitly V2 opt-in run on the same data.
func TestV2AdviceLeavesAutomaticPlanAndGrantsIntact(t *testing.T) {
	for _, tc := range []struct {
		name  string
		costs []float64
	}{
		{"rebalance", []float64{.12, .15}},
		{"linked_price", []float64{.12, .20}},
		{"hold", []float64{.12, .1201}},
		{"failover", []float64{.10, .15, .14}},
		{"single", []float64{.12}},
		{"shared_account", []float64{.12, .15}},
		{"stale", []float64{.12, .15}},
		{"wrong_owner", []float64{.12, .15}},
		{"no_safe_tick", []float64{.12, .25}},
		{"non_ratio", []float64{.12, .15}},
		{"free", []float64{.12, .15}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			p, state, signals := v2Fixture(now, tc.costs...)
			p.ID, p.Version = 1, 37
			p.AutoRaisePrice, p.AutoLowerPrice = true, true
			yes := true
			p.GroupPriceControls["g"] = storage.StrategyGroupPriceControl{AutoRaisePrice: &yes, AutoLowerPrice: &yes}
			var facts []storage.MarginFact
			switch tc.name {
			case "failover":
				signals[1] = channelHealth{state: storage.HealthStateOpen, rawState: storage.HealthStateOpen, fresh: true}
			case "shared_account":
				state.Channels[1].Binding.UpstreamChannelID = 1
			case "wrong_owner":
				v2NativeBindings(state, 1, now)
				state.Channels[0].NativeCostAssociations[0].UpstreamKeyID++
			case "stale":
				signals[1] = channelHealth{state: storage.HealthStateHealthy, rawState: storage.HealthStateHealthy}
			case "free":
				state.GroupRatios["g"] = 0
			case "non_ratio":
				facts = []storage.MarginFact{{DownstreamChannelID: 1, DownstreamGroup: "g", ModelName: "model", CalculationVersion: storage.NativeNonRatioCalculation}}
			}
			svc := &Service{}
			health := healthSummary{used: true, downstreamID: 1}
			grant, err := nativeAutomationPolicy(&p)
			require.NoError(t, err)
			before, actions, scenarios, err := svc.buildPlan(p, state, facts, nil, signals, health, "scheduler", now)
			require.NoError(t, err)
			input := adviceInputs{contracts: observedContracts{}, policy: p, facts: facts, signals: signals}
			plan, recorded, checks, err := svc.buildPlanWithCosts(input.contracts.record(svc.currentChannelCostBase), p, state, facts, nil, signals, health, "scheduler", now)
			require.NoError(t, err)
			input.capture(state, nil)
			result := V2Advice{ObservedAt: now, DownstreamID: 1}
			input.solve(&result)
			require.Equal(t, before, plan)
			require.Equal(t, plannerVersion, plan.PlannerVersion)
			require.Equal(t, actions, recorded)
			require.Equal(t, scenarios, checks)
			after, err := nativeAutomationPolicy(&p)
			require.NoError(t, err)
			require.Equal(t, grant, after)
			require.False(t, hasV2Groups(p))
			if tc.name == "single" || tc.name == "free" {
				require.Empty(t, result.Groups)
				require.Len(t, result.Excluded, 1)
				require.Zero(t, result.Scope.Multi)
				reason := map[string]string{"single": "single_channel", "free": "free_group_pricing_disabled"}
				require.Equal(t, reason[tc.name], result.Excluded[0].Reason)
				return
			}
			require.Len(t, result.Groups, 1)
			require.Equal(t, 1, result.Scope.Multi)
			row := result.Groups[0]
			require.False(t, row.LiveV2)
			live := p.GroupPriceControls["g"]
			live.DecisionV2 = true
			p.GroupPriceControls["g"] = live
			view, _, _ := v2Build(t, p, state, signals, facts...)
			require.Equal(t, view["decision_kind"], row.Kind)
			if row.Kind == "blocked" {
				require.Nil(t, row.Proposal)
				require.Equal(t, view["reason_code"], row.Reason)
				require.NotEmpty(t, row.Explanation)
				return
			}
			require.NotNil(t, row.Proposal)
			require.Equal(t, view["proposed_ratio"], row.Proposal.Ratio)
			require.Equal(t, view["worst_margin"], row.Proposal.Worst)
			require.Equal(t, view["search_complete"], row.Proposal.Complete)
			for i, ch := range view["channels"].([]any) {
				require.Equal(t, float64(row.Proposal.Channels[i]), ch.(map[string]any)["id"])
				require.Equal(t, float64(row.Proposal.Weights[i]), ch.(map[string]any)["weight"])
			}
		})
	}
}

func TestV2CostOnlyRequiresCurrentAuditedBillAndNeverAuthorizes(t *testing.T) {
	for _, scenario := range []string{"verified", "no_bill", "other_terms", "mismatch", "shared", "media", "same_account", "expired", "overcharge", "partial", "wrong_provider", "legacy_override", "old_worker"} {
		t.Run(scenario, func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			p, state, signals := v2Fixture(now, .12, .15)
			v2NativeBindings(state, 1, now)
			ch := &state.Channels[0]
			ch.NativeAssociationStatus, ch.Type, ch.Binding = nativedata.CostOnly, 17, nil
			a := &ch.NativeCostAssociations[0]
			a.Epoch, a.SourceVersion, a.CredentialVersion, a.Reason = digest("epoch"), digest("account"), digest("gateway"), nativedata.CostOnly
			expiry := now.Add(time.Minute)
			a.ValidUntil = &expiry
			if scenario == "same_account" {
				a.UpstreamChannelID = 2
			}
			start := now.Truncate(time.Hour).Add(-4 * time.Hour)
			f := storage.MarginFact{
				DownstreamID: 1, DownstreamChannelID: ch.ID, UpstreamChannelID: a.UpstreamChannelID, UpstreamKeyID: a.UpstreamKeyID,
				DownstreamGroup: "g", ModelName: "model", CalculationVersion: storage.NativeRatioCalculation,
				Quality: storage.MarginQualityCostOnly, BucketStart: start, BucketEnd: start.Add(time.Hour),
				UpdatedAt: now.Add(-time.Minute), SettlementStatus: "settled", Revenue: 1, Cost: .6,
				AuditQuote: &storage.MarginAuditQuote{Basis: a.AuditBasis(), Dimensions: 1, Requests: 1, Charges: 1, Expected: .6},
			}
			require.NotEmpty(t, f.AuditQuote.Basis)
			switch scenario {
			case "no_bill":
				f.AuditQuote = nil
			case "other_terms":
				a.SourceVersion = digest("changed")
			case "mismatch":
				f.AuditQuote.Charges++
			case "shared":
				ch.Groups = []string{"g", "other"}
			case "media":
				f.CalculationVersion = storage.NativeNonRatioCalculation
			case "expired":
				a.ValidUntil = &now
			case "overcharge":
				f.Cost = 2
			case "partial":
				f.AuditQuote.Dimensions++
			case "wrong_provider":
				ch.Type = 1
			case "legacy_override":
				override := .12
				ch.Binding = &storage.DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: ch.ID, UpstreamKeyID: a.UpstreamKeyID,
					UpstreamChannelID: a.UpstreamChannelID, UpstreamKeyGroup: a.GroupName, UpstreamRatio: a.Ratio, UpstreamRatioOverride: &override}
			case "old_worker":
				ch.NativeAssociationStatus = "unsupported_provider"
			}
			svc := &Service{}
			input := adviceInputs{policy: p, signals: signals, contracts: observedContracts{2: .15}, native: true, facts: []storage.MarginFact{f}}
			input.capture(state, nil)
			health := healthSummary{downstreamID: 1, used: true}
			before, actions, scenarios, err := svc.buildPlan(p, state, input.facts, nil, signals, health, "scheduler", now)
			require.NoError(t, err)
			result := V2Advice{ObservedAt: now, DownstreamID: 1, ValidUntil: now.Add(5 * time.Minute)}
			input.solve(&result)
			after, next, checks, err := svc.buildPlan(p, state, input.facts, nil, signals, health, "scheduler", now)
			require.NoError(t, err)
			require.Equal(t, before, after)
			require.Equal(t, actions, next)
			require.Equal(t, scenarios, checks)
			require.Equal(t, storage.MarginQualityCostOnly, input.facts[0].Quality)
			require.Equal(t, observedContracts{2: .15}, input.contracts)
			require.False(t, ch.NativeBinding)
			if scenario != "legacy_override" {
				require.Nil(t, ch.Binding)
			}
			require.Len(t, result.Groups, 1)
			row := result.Groups[0]
			if scenario == "verified" {
				require.NotNil(t, row.Proposal, row.Explanation)
				require.Equal(t, []int64{1}, row.CostOnlyChannels)
				require.Equal(t, expiry, result.ValidUntil)
				for _, action := range next {
					require.Equal(t, "notify_only", action.ActionType)
				}
			} else {
				require.Nil(t, row.Proposal)
				require.Equal(t, "blocked", row.Kind)
			}
		})
	}
}

func TestV2AdviceOverviewUsesLastEvaluationOnly(t *testing.T) {
	repo, margins, downstreams, _, _, health := openStrategyTestDB(t)
	now := time.Now()
	p, state, _ := v2Fixture(now, .12, .15)
	p.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{}
	p.Mode, p.Version = "recommend", 37
	require.NoError(t, repo.SavePolicy(&p))
	item := &storage.Downstream{Enabled: true}
	require.NoError(t, downstreams.Create(item))
	control := &fakeControl{state: *state}
	svc := &Service{repo: repo, margins: margins, downstreams: downstreams, health: health, control: control}
	initial, err := svc.Overview()
	require.NoError(t, err)
	require.Nil(t, initial.V2Advice)
	evaluate := func() *Overview {
		detail, err := svc.Evaluate(context.Background(), "scheduler")
		require.NoError(t, err)
		require.NotContains(t, detail.SummaryJSON, "v2_advice")
		require.Eventually(t, func() bool { return !svc.advice.busy.Load() }, 2*time.Second, time.Millisecond)
		overview, err := svc.Overview()
		require.NoError(t, err)
		require.NotNil(t, overview.V2Advice)
		require.Equal(t, "ready", overview.V2Advice.Status)
		require.Equal(t, detail.ID, overview.V2Advice.PlanID)
		require.Len(t, overview.V2Advice.Groups, 1)
		return overview
	}
	first := evaluate()
	require.Equal(t, "blocked", first.V2Advice.Groups[0].Kind, "missing health cannot authorize a pair")
	require.Equal(t, "expired", svc.adviceForOverview(first, first.V2Advice.ValidUntil).Status)
	second := evaluate()
	require.Equal(t, first.LatestPlan.ID, second.LatestPlan.ID)
	require.True(t, second.V2Advice.ObservedAt.After(first.V2Advice.ObservedAt))
	second.LatestPlan.Status = "executing"
	require.True(t, svc.adviceForOverview(second, time.Now()).AfterExecution)
	second.LatestPlan.BaseStateHash += "new"
	require.Empty(t, svc.adviceForOverview(second, time.Now()).Groups)
	first.Policy.HardFloor += .01
	require.Equal(t, "changed", svc.adviceForOverview(first, time.Now()).Status)
	// ListPlans still puts B first after A is reused by digest. Validate
	// the advice against A without changing the host plan ordering.
	control.state.GroupRatios["g"] = .21
	b := evaluate()
	require.NotEqual(t, first.LatestPlan.ID, b.LatestPlan.ID)
	control.state.GroupRatios["g"] = .20
	reused := evaluate()
	require.Equal(t, b.LatestPlan.ID, reused.LatestPlan.ID)
	require.Equal(t, first.LatestPlan.ID, reused.V2Advice.PlanID)
	require.Equal(t, .20, *reused.V2Advice.Groups[0].CurrentRatio)
	require.Equal(t, "expired", svc.adviceForOverview(reused, reused.V2Advice.ValidUntil).Status)
	reused.LatestPlan.ObservationAt = reused.V2Advice.ObservedAt.Add(time.Second)
	require.Equal(t, "changed", svc.adviceForOverview(reused, time.Now()).Status)
	require.NoError(t, repo.UpdatePlanStatus(reused.V2Advice.PlanID, "conflicted", ""))
	conflicted, err := svc.Overview()
	require.NoError(t, err)
	require.Equal(t, "changed", conflicted.V2Advice.Status)
	require.Empty(t, conflicted.V2Advice.Groups)
	require.NoError(t, repo.UpdatePlanStatus(reused.V2Advice.PlanID, first.LatestPlan.Status, ""))
	item.Enabled = false
	require.NoError(t, downstreams.Update(item))
	view, err := svc.Overview()
	require.NoError(t, err)
	require.Equal(t, "changed", view.V2Advice.Status)
	require.Empty(t, view.V2Advice.Groups)
	_, err = svc.Evaluate(context.Background(), "scheduler")
	require.Error(t, err)
	require.Nil(t, svc.advice.latest.Load(), "a failed new evaluation must retire the prior result")
}

func TestV2AdviceBoundedProjectionAndSnapshot(t *testing.T) {
	now := time.Now()
	p, state, signals := v2Fixture(now, .12, .15)
	v2NativeBindings(state, 1, now)
	input := adviceInputs{policy: p, signals: signals, contracts: observedContracts{1: .12, 2: .15}}
	state.Channels[0].Name = "private-channel"
	state.Channels[0].Binding.UpstreamKeyName = "private-owner"
	input.capture(state, nil)
	state.Channels[0].NativeCostAssociations[0].UpstreamKeyID++
	state.Channels[0].Binding.UpstreamRatio++
	state.GroupRatios["g"] = .42
	result := V2Advice{ObservedAt: now, DownstreamID: 1}
	input.solve(&result)
	require.Len(t, result.Groups, 1)
	require.NotNil(t, result.Groups[0].Proposal)
	require.True(t, result.Groups[0].LiveV2)
	require.Equal(t, .20, *result.Groups[0].CurrentRatio)
	raw, err := json.Marshal(result)
	require.NoError(t, err)
	for _, hidden := range []string{"private-", "fingerprint", "upstream_key", "action_type", "auto_eligible", "execution_group", "decision_revision"} {
		require.NotContains(t, string(raw), hidden)
	}
	input.channels = nil
	for i := 1; i <= maxAdviceGroups+12; i++ {
		input.channels = append(input.channels, downstream.RemoteChannel{ID: int64(i), Groups: []string{fmt.Sprintf("%03d", i) + strings.Repeat("x", 850)}})
	}
	result = V2Advice{ObservedAt: now, DownstreamID: 1}
	input.solve(&result)
	require.Positive(t, result.Omitted)
	require.Empty(t, result.Groups)
	require.Len(t, result.Excluded, len(input.channels)-result.Omitted)
	require.Equal(t, len(input.channels), result.Scope.Unpriced)
	raw, err = json.Marshal(result)
	require.NoError(t, err)
	require.LessOrEqual(t, len(raw), maxAdviceBytes)
}

func TestV2AdviceScopeSeparatesMembershipFromSwitchability(t *testing.T) {
	now := time.Now()
	p, state, signals := v2Fixture(now, .12, .15)
	// A missing price must not turn a shared primary into a dedicated one.
	state.Channels[0].Groups = []string{"g", "default"}
	input := adviceInputs{
		policy: p, signals: signals, contracts: observedContracts{1: .12, 2: .15},
		ratios: map[string]float64{"g": .20, "solo": .25, "off": 1, "free": 0, "bad": math.Inf(1), "unused": .1},
		channels: append(state.Channels,
			downstream.RemoteChannel{ID: 3, Status: 1, Groups: []string{"bad", "solo", "free", "solo"}},
			downstream.RemoteChannel{ID: 4, Status: 2, Groups: []string{"solo", "off", "old"}},
		),
		facts: []storage.MarginFact{
			{DownstreamGroup: "default", DownstreamQuota: 10},
			{DownstreamGroup: "free", CompletionTokens: 12},
			{DownstreamGroup: "off"},
		},
	}
	result := V2Advice{ObservedAt: now, DownstreamID: 1}
	input.solve(&result)
	require.Equal(t, &V2AdviceScope{Multi: 1, Single: 1, Inactive: 1, Unpriced: 2, Free: 1, Invalid: 1}, result.Scope)
	require.Len(t, result.Groups, 1)
	require.Equal(t, "shared_primary", result.Groups[0].Reason)
	require.Nil(t, result.Groups[0].Proposal)
	require.Zero(t, result.Omitted)
	require.Len(t, result.Excluded, 6)
	items := map[string]V2Exclusion{}
	for _, row := range result.Excluded {
		items[row.Group] = row
	}
	require.Equal(t, V2Exclusion{Group: "default", Reason: "missing_group_ratio", Enabled: 1, Shared: 1, HasUsage: true}, items["default"])
	require.Equal(t, "invalid_group_ratio", items["bad"].Reason)
	require.Equal(t, "single_channel", items["solo"].Reason)
	require.Equal(t, "no_enabled_candidate", items["off"].Reason)
	require.Equal(t, "missing_group_ratio", items["old"].Reason)
	require.Equal(t, "free_group_pricing_disabled", items["free"].Reason)
	require.True(t, items["free"].HasUsage)
	require.False(t, items["off"].HasUsage)
	require.NotContains(t, items, "unused")
	svc := &Service{}
	result.ValidUntil = now
	svc.advice.latest.Store(&adviceSnapshot{view: result})
	stale := svc.adviceForOverview(&Overview{Policy: &storage.StrategyPolicy{Enabled: true}}, now)
	require.Equal(t, "expired", stale.Status)
	require.Nil(t, stale.Scope)
	require.Empty(t, stale.Excluded)
	require.Empty(t, stale.Groups)
}

func TestV2AdviceReservesBudgetForMultiChannelGroups(t *testing.T) {
	now := time.Now()
	p, state, signals := v2Fixture(now, .12, .15)
	input := adviceInputs{policy: p, signals: signals, contracts: observedContracts{1: .12, 2: .15}}
	input.capture(state, nil)
	for i := range maxAdviceGroups + 2 {
		input.channels = append(input.channels, downstream.RemoteChannel{ID: int64(i + 3), Status: 1, Groups: []string{fmt.Sprintf("a%03d", i)}})
	}
	input.facts = []storage.MarginFact{{DownstreamGroup: "z-active", PromptTokens: 1}}
	input.channels = append(input.channels,
		downstream.RemoteChannel{ID: maxAdviceGroups + 5, Status: 1, Groups: []string{"z-active"}},
		downstream.RemoteChannel{ID: maxAdviceGroups + 6, Status: 1, Groups: []string{"z-shared-1", "z-shared-2"}},
	)
	result := V2Advice{ObservedAt: now, DownstreamID: 1}
	input.solve(&result)
	require.Equal(t, 1, result.Scope.Multi)
	require.Equal(t, maxAdviceGroups+5, result.Scope.Unpriced)
	require.Len(t, result.Groups, 1)
	require.NotNil(t, result.Groups[0].Proposal)
	require.Len(t, result.Excluded, maxAdviceGroups-1)
	require.Equal(t, "z-active", result.Excluded[0].Group)
	require.True(t, result.Excluded[0].HasUsage)
	require.Equal(t, "z-shared-1", result.Excluded[1].Group)
	require.Equal(t, 1, result.Excluded[1].Shared)
	require.Equal(t, "z-shared-2", result.Excluded[2].Group)
	require.Equal(t, 6, result.Omitted)
}

func TestV2AdviceShowsUnboundGatewayPrimary(t *testing.T) {
	now := time.Now()
	p, state, signals := v2Fixture(now, .12, .15)
	p.GroupPriceControls = nil
	unbound := coverageChannel(3, "model")
	unbound.Binding, unbound.Priority = nil, 100
	disabled := coverageChannel(4, "model")
	disabled.Status, disabled.Priority = 2, 200
	state.Channels = append(state.Channels, unbound, disabled)
	require.Equal(t, 10, maxPriorityForGroup(state.Channels, "g"))
	input := adviceInputs{policy: p, signals: signals, contracts: observedContracts{1: .12, 2: .15}}
	input.capture(state, nil)
	result := V2Advice{ObservedAt: now, DownstreamID: 1}
	input.solve(&result)
	require.Len(t, result.Groups, 1)
	row := result.Groups[0]
	require.Equal(t, []int64{3}, row.CurrentPrimary)
	require.Equal(t, "blocked", row.Kind)
	require.Equal(t, "no_primary_contract", row.Reason)
	require.Nil(t, row.Proposal)
}

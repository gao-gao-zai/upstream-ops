package strategy

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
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
			require.Len(t, result.Groups, 1)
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
	require.Len(t, result.Groups, len(input.channels)-result.Omitted)
	raw, err = json.Marshal(result)
	require.NoError(t, err)
	require.LessOrEqual(t, len(raw), maxAdviceBytes)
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

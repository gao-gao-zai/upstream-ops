package strategy

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func floorRepairFixture(current float64) (storage.StrategyPolicy, downstream.ControlState) {
	p := storage.DefaultStrategyPolicy()
	p.ID, p.Mode, p.RatioPrecision = 1, "execute", 2
	p.TargetMargin, p.BandLow, p.BandHigh, p.HardFloor = 0.35, 0.30, 0.40, 0.10
	p.MaxPrimaryShare, p.MinPrimaryChannels = 1, 1
	p.PriceGain, p.MaxRaisePct, p.DailyMaxRaisePct = 1, 0.02, 0
	p.AutoMinCostConfidence, p.AutoRaisePrice = "medium", true
	allow := true
	p.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{"Plus": {AutoRaisePrice: &allow}}
	state := downstream.ControlState{
		GroupRatios: map[string]float64{"Plus": current},
		Channels: []downstream.RemoteChannel{{
			ID: 1, Name: "fixture", Status: 1, Models: "a", Groups: []string{"Plus"}, Priority: 10, Weight: 90,
			NativeConfigurationVersion: strings.Repeat("a", 64),
			Binding:                    &storage.DownstreamKeyBinding{DownstreamChannelID: 1, UpstreamChannelID: 7, UpstreamKeyID: 8, UpstreamKeyGroup: "plus", UpstreamRatio: 0.12},
		}},
	}
	state.Hash = downstream.NativeRoutingStateHash(&state, nil)
	return p, state
}

func TestBuildPlanCostFloorGrid(t *testing.T) {
	require.Equal(t, 0.15, ceilToPrecision(0.14+1e-12, 2), "a real shortfall must round up")
	require.Equal(t, 0.14, ceilToPrecision(math.Nextafter(0.14, 1), 2))
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	svc := &Service{repo: repo}
	health := map[int64]channelHealth{1: {state: storage.HealthStateHealthy}}
	now := time.Now()
	for _, tc := range []struct {
		name      string
		current   float64
		precision int
		repair    bool
	}{
		{"one tick", 0.13, 2, true},
		{"half tick", 0.135, 2, true},
		{"subtick", 0.139, 2, true},
		{"four decimals", 0.13999, 4, true},
		{"just below shock floor", 0.14 - 5e-10, 2, true},
		{"roundoff", math.Nextafter(0.14, 0), 2, false},
		{"at floor", 0.14, 2, false},
		{"ordinary subtick raise", 0.149, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, state := floorRepairFixture(tc.current)
			p.RatioPrecision, p.MinRatioChangePct = tc.precision, 0
			plan, actions, scenarios, err := svc.buildPlan(p, &state, nil, nil, health, healthSummary{used: true}, "test", now)
			require.NoError(t, err)
			group := decodeMap(plan.SummaryJSON)["groups"].([]any)[0].(map[string]any)
			want := tc.current
			if tc.repair {
				want = 0.14
			}
			require.Equal(t, want, group["proposed_ratio"])
			require.InDelta(t, 1-0.12/want, group["proposed_margin"], 1e-12)
			require.NotEmpty(t, scenarios)
			require.NotNil(t, scenarios[0].Margin)
			require.InDelta(t, 1-0.12/want, *scenarios[0].Margin, 1e-12)
			if !tc.repair {
				require.Empty(t, actions)
				require.Equal(t, "no_change", plan.Status)
				if tc.current == 0.149 {
					require.Equal(t, true, group["ratio_quantization_blocked"])
				}
				return
			}
			require.Equal(t, true, group["passed"])
			require.Equal(t, false, group["ratio_quantization_blocked"])
			require.Len(t, actions, 1)
			a := actions[0]
			require.Equal(t, "set_group_ratio", a.ActionType)
			require.Equal(t, "cost_floor_breach", a.ReasonCode)
			if tc.current <= 0.135 {
				require.False(t, a.AutoEligible, a.ImpactJSON)
				require.Empty(t, a.BlockedReason)
				require.Equal(t, "approval_required", plan.Status)
				require.Contains(t, a.ImpactJSON, "单次自动涨幅上限")
				require.ErrorContains(t, svc.validateAutomaticRatioActions(actions, p, now), "单次自动涨幅上限")
			} else {
				require.True(t, a.AutoEligible, a.ImpactJSON)
			}
			require.Equal(t, tc.current, decodeMap(a.BeforeJSON)["ratio"])
			require.Equal(t, want, decodeMap(a.AfterJSON)["ratio"])
			impact := decodeMap(a.ImpactJSON)
			require.Equal(t, true, impact["cost_floor_breach"])
			require.Equal(t, want, impact["cost_floor_ratio"])
			require.Equal(t, false, impact["ratio_quantization_blocked"])
			require.Error(t, verifyAction(a, &state), "unchanged price must fail readback")
			state.GroupRatios["Plus"] = want
			require.NoError(t, verifyAction(a, &state))
			require.Error(t, verifyActionValues(a, &state, decodeMap(a.BeforeJSON)), "a missed rollback must fail readback")
		})
	}
}

func TestCostFloorAutoRaiseAuthorization(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	p, state := floorRepairFixture(0.139)
	p.MaxRaisePct = 0.005
	p.EmergencyRaiseEnabled, p.EmergencyMaxRaisePct = true, 0.1
	control := &nativeStrategyFixture{fakeControl: fakeControl{state: state}, commands: map[string]bool{}, pricing: true}
	svc := &Service{repo: repo, control: control}
	now := time.Now()
	health := map[int64]channelHealth{1: {state: storage.HealthStateHealthy}}
	plan, actions, scenarios, err := svc.buildPlan(p, &state, nil, nil, health, healthSummary{used: true}, "test", now)
	require.NoError(t, err)
	require.Len(t, actions, 1)
	require.False(t, actions[0].AutoEligible, "an unused emergency allowance must not expand ordinary raises")
	require.Empty(t, actions[0].BlockedReason)
	require.Equal(t, "approval_required", plan.Status)
	_, err = selectExecutionActions(actions, 0, false, true)
	require.Error(t, err)
	require.ErrorContains(t, svc.validateAutomaticRatioActions(actions, p, now), "单次自动涨幅上限")
	restricted := p
	restricted.DailyMaxRaisePct = 0.001
	guardedPlan, guarded, _, err := svc.buildPlan(restricted, &state, nil, nil, health, healthSummary{used: true}, "test", now)
	require.NoError(t, err)
	require.Equal(t, "blocked", guardedPlan.Status)
	require.Len(t, guarded, 1)
	require.NotEmpty(t, guarded[0].BlockedReason)
	require.NoError(t, repo.SavePolicy(&p))
	require.NoError(t, repo.CreatePlan(plan, actions, scenarios))
	ctx := t.Context()
	prepared, err := svc.PrepareNativeExecution(ctx, plan.ID, actions[0].ID, "newapi:1")
	require.NoError(t, err)
	require.True(t, prepared.Pricing)
	require.False(t, prepared.Override)
	require.Zero(t, control.writes)

	p.MaxRaisePct = (0.14 - 0.139) / 0.139
	require.NoError(t, svc.validateAutomaticRatioActions(actions, p, now), "the exact limit is allowed")
	p.MaxRaisePct = 0
	require.ErrorContains(t, svc.validateAutomaticRatioActions(actions, p, now), "单次自动涨幅上限")
	require.False(t, withinRaiseLimit(5e-10, 0))
}

func TestCostFloorModelOnlyFailureBlocksRouting(t *testing.T) {
	p, state := floorRepairFixture(0.139)
	p.MinRatioChangePct, p.MinPrimaryChannels = 0, 2
	p.AutoWeight, p.AutoPriority = true, true
	state.Channels = append(state.Channels, downstream.RemoteChannel{
		ID: 2, Name: "cheaper", Status: 1, Models: "b", Groups: []string{"Plus"}, Priority: 10, Weight: 90,
		Binding: &storage.DownstreamKeyBinding{DownstreamChannelID: 2, UpstreamChannelID: 9, UpstreamKeyID: 10, UpstreamKeyGroup: "plus", UpstreamRatio: 0.10},
	})
	state.Hash = downstream.NativeRoutingStateHash(&state, nil)
	health := map[int64]channelHealth{1: {state: storage.HealthStateHealthy}, 2: {state: storage.HealthStateHealthy}}
	plan, actions, scenarios, err := (&Service{}).buildPlan(p, &state, nil, nil, health, healthSummary{used: true}, "test", time.Now())
	require.NoError(t, err)
	require.NotEmpty(t, scenarios)
	for _, row := range scenarios {
		require.True(t, row.Passed, "the aggregate price already covers both routes")
	}
	model := []simulator.Route{{ChannelID: 1, Share: 1, CostBase: 0.12}}
	require.False(t, scenarioResultsPassed(simulator.Evaluate(model, 0.139, p.HardFloor, 1)))
	require.True(t, scenarioResultsPassed(simulator.Evaluate(model, 0.14, p.HardFloor, 1)))
	group := decodeMap(plan.SummaryJSON)["groups"].([]any)[0].(map[string]any)
	require.Equal(t, 0.139, group["proposed_ratio"])
	require.Equal(t, true, group["ratio_quantization_blocked"])
	require.Equal(t, false, group["passed"])
	require.Equal(t, true, group["blocked"])
	require.NotEmpty(t, actions)
	for _, a := range actions {
		require.Equal(t, "set_group_routing", a.ActionType)
		require.Equal(t, "scenario_failed", a.ReasonCode)
		require.False(t, a.AutoEligible)
	}
}

func TestCostFloorSubtickNativeExecution(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	p, state := floorRepairFixture(0.139)
	p.MinRatioChangePct, p.RaiseCooldownMinutes = 0.05, 30
	control := &nativeStrategyFixture{fakeControl: fakeControl{state: state}, commands: map[string]bool{}, pricing: true}
	svc := &Service{repo: repo, control: control}
	now := time.Now()
	health := map[int64]channelHealth{1: {state: storage.HealthStateHealthy}}
	plan, actions, scenarios, err := svc.buildPlan(p, &state, nil, nil, health, healthSummary{used: true}, "test", now)
	require.NoError(t, err)
	require.Len(t, actions, 1)
	require.True(t, actions[0].AutoEligible)
	require.NoError(t, svc.validateAutomaticRatioActions(actions, p, now))
	for _, gate := range []string{"direction", "daily limit"} {
		blocked := p
		if gate == "direction" {
			blocked.GroupPriceControls = nil
		} else {
			blocked.DailyMaxRaisePct = 0.001
		}
		_, guarded, _, err := svc.buildPlan(blocked, &state, nil, nil, health, healthSummary{used: true}, "test", now)
		require.NoError(t, err)
		require.Len(t, guarded, 1)
		require.False(t, guarded[0].AutoEligible, gate)
		require.NotEmpty(t, guarded[0].BlockedReason, gate)
		require.Error(t, svc.validateAutomaticRatioActions(actions, blocked, now), gate)
	}
	require.NoError(t, repo.SavePolicy(&p))
	require.NoError(t, repo.CreatePlan(plan, actions, scenarios))
	ctx := t.Context()
	prepared, err := svc.PrepareNativeExecution(ctx, plan.ID, actions[0].ID, "newapi:1")
	require.NoError(t, err)
	require.Zero(t, control.writes)
	var cmd nativedata.ControlCommand
	require.NoError(t, json.Unmarshal([]byte(prepared.Body), &cmd))
	require.NotNil(t, cmd.GroupRatios)
	require.Equal(t, map[string]float64{"Plus": 0.14}, cmd.GroupRatios.Values)
	run, err := svc.ExecuteNative(ctx, plan.ID, actions[0].ID, "newapi:1", []byte(prepared.Body), false)
	require.NoError(t, err)
	require.Equal(t, "applied", run.Status)
	require.Equal(t, 1, control.writes)
	require.Equal(t, 0.14, control.state.GroupRatios["Plus"])
	require.ErrorContains(t, svc.validateAutomaticRatioActions(actions, p, now.Add(time.Minute)), "涨价冷却")
}

func TestCostFloorTinyRepairCountsForCooldown(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	at := now.Add(-time.Minute)
	change := storage.RatioActionHistory{
		BeforeJSON: `{"ratio":0.1399999999995}`, AfterJSON: `{"ratio":0.14}`, ExecutedAt: &at,
	}
	summary := summarizeRatioExecutions([]storage.RatioActionHistory{change}, "raise", 0.14, now, 60)
	require.Equal(t, 1, summary.consecutiveDirectionCount)
	require.Positive(t, summary.dailyDirectionPct)
	control := storage.EffectiveStrategyPriceControl{RaiseCooldownMinutes: 5}
	require.Contains(t, summary.limitReasons("raise", 0.01, control, now), "涨价冷却尚未结束")

	change.BeforeJSON = change.AfterJSON
	_, ok := decodeRatioChange(change)
	require.False(t, ok)
}

func TestCostFloorTinyRecommendationCannotConfirmLower(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	recommendation := storage.RatioActionHistory{
		BeforeJSON: `{"ratio":0.14}`, AfterJSON: `{"ratio":0.1399999999995}`, ObservationAt: now,
	}
	control := storage.EffectiveStrategyPriceControl{LowerStableWindowMinutes: 5, LowerConfirmations: 2}
	result := ratioAutomationAssessment{confirmationCount: 1}
	result.checkLowerConfirmations([]storage.RatioActionHistory{recommendation}, control, now)
	require.Equal(t, 1, result.confirmationCount)
	require.Contains(t, result.reasons, "降价连续确认 1/2")
}

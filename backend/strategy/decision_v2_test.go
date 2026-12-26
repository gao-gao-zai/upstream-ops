package strategy

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func v2Fixture(at time.Time, costs ...float64) (storage.StrategyPolicy, *downstream.ControlState, map[int64]channelHealth) {
	p := storage.DefaultStrategyPolicy()
	p.Mode, p.AutoMinCostConfidence = "execute", "medium"
	p.TargetMargin, p.BandLow, p.BandHigh = .35, .30, .4
	p.RatioPrecision, p.MaxRaisePct, p.MaxLowerPct = 2, .2, .2
	p.AutoPriority, p.AutoHealthFailover = true, true
	p.GroupPriceControls["g"] = storage.StrategyGroupPriceControl{DecisionV2: true}
	state := &downstream.ControlState{Hash: "snapshot", GroupRatios: map[string]float64{"g": .20}}
	signals := map[int64]channelHealth{}
	for i, cost := range costs {
		id := int64(i + 1)
		ch := coverageChannel(id, "model")
		ch.Weight = 50
		ch.Binding.UpstreamRatio, ch.Binding.UpstreamChannelID = cost, uint(id)
		ch.Binding.DownstreamID, ch.Binding.UpstreamKeyID = 1, id
		if i >= 2 {
			ch.Priority--
		}
		state.Channels = append(state.Channels, ch)
		signals[id] = channelHealth{state: storage.HealthStateHealthy, rawState: storage.HealthStateHealthy, fresh: true, stateSince: at.Add(-time.Hour)}
	}
	return p, state, signals
}

func v2NativeBindings(state *downstream.ControlState, downstreamID uint, now time.Time) {
	until := now.Add(time.Hour)
	for i := range state.Channels {
		ch := &state.Channels[i]
		ch.NativeConfigurationVersion = strings.Repeat("a", 64)
		ch.NativeAssociationStatus = "manual_binding"
		b := ch.Binding
		b.DownstreamID = downstreamID
		ch.NativeCostAssociations = []storage.NativeKeyAssociation{{
			DownstreamID: downstreamID, ChannelID: ch.ID, UpstreamChannelID: b.UpstreamChannelID,
			UpstreamKeyID: b.UpstreamKeyID, GroupName: b.UpstreamKeyGroup, Ratio: b.UpstreamRatio,
			Active: true, Reason: "matched", Epoch: "epoch", Fingerprint: digest(ch.ID), CredentialVersion: "v1",
			ValidFrom: now.Add(-time.Hour), ValidUntil: &until,
		}}
	}
}

func v2Build(t *testing.T, p storage.StrategyPolicy, state *downstream.ControlState, signals map[int64]channelHealth, facts ...storage.MarginFact) (map[string]any, []storage.RecommendationAction, []storage.StrategyScenarioResult) {
	t.Helper()
	plan, actions, scenarios, err := (&Service{}).buildPlan(p, state, facts, nil, signals, healthSummary{used: true}, "test", time.Now())
	require.NoError(t, err)
	require.Equal(t, plannerV2Version, plan.PlannerVersion)
	for _, row := range decodeMap(plan.SummaryJSON)["groups"].([]any) {
		g := row.(map[string]any)
		if g["group"] == "g" {
			require.Equal(t, true, g["decision_v2"])
			return g, actions, scenarios
		}
	}
	t.Fatal("missing decision")
	return nil, nil, nil
}

func TestDecisionV2RebalanceAndHold(t *testing.T) {
	p, state, h := v2Fixture(time.Now(), .12, .15)
	g, actions, scenarios := v2Build(t, p, state, h)
	require.Equal(t, "rebalance", g["decision_kind"])
	require.Equal(t, .2, g["proposed_ratio"])
	require.Len(t, actions, 1)
	require.True(t, actions[0].AutoEligible)
	require.Equal(t, "route_weight_optimization", actions[0].ReasonCode)
	require.Equal(t, "v2_takeover_and_gateway", scenarios[len(scenarios)-1].ScenarioCode)
	shares := g["first_share_range"].([]any)
	require.Greater(t, shares[0].(float64), .69)
	require.LessOrEqual(t, shares[1].(float64), .7)
	state.Channels[1].Binding.UpstreamRatio = .1201
	for _, weight := range []int{0, 50} {
		state.Channels[0].Weight, state.Channels[1].Weight = weight, weight
		g, actions, _ = v2Build(t, p, state, h)
		require.Equal(t, "hold", g["decision_kind"])
		require.Empty(t, actions)
	}
	state.Channels[0].Weight, state.Channels[1].Weight = 60, 20
	g, actions, _ = v2Build(t, p, state, h)
	require.Equal(t, "rebalance", g["decision_kind"], "75%% cache share must not be hidden by smoothing")
	require.Len(t, actions, 1)
}

func TestDecisionV2FailoverAndRecovery(t *testing.T) {
	now := time.Now()
	p, state, h := v2Fixture(now, .10, .15, .14)
	healthy := h[1]
	h[1] = channelHealth{state: storage.HealthStateOpen, rawState: storage.HealthStateOpen, fresh: true}
	g, actions, _ := v2Build(t, p, state, h)
	require.Equal(t, "failover", g["decision_kind"])
	require.Equal(t, .20, g["proposed_ratio"])
	require.Len(t, actions, 1)
	require.Equal(t, "health_failover", actions[0].ReasonCode)
	require.True(t, actions[0].AutoEligible)
	p.AutoHealthFailover = false
	_, actions, _ = v2Build(t, p, state, h)
	require.False(t, actions[0].AutoEligible)

	state.Channels[0].Priority, state.Channels[2].Priority = 9, 10
	h[1] = healthy
	g, actions, _ = v2Build(t, p, state, h)
	require.Equal(t, "recovery", g["decision_kind"])
	require.Equal(t, "route_cost_optimization", actions[0].ReasonCode)
	healthy.stateSince = now
	h[1] = healthy
	g, _, _ = v2Build(t, p, state, h)
	require.NotEqual(t, "recovery", g["decision_kind"])
}

func TestDecisionV2BlockUnsafeInputs(t *testing.T) {
	for _, tc := range []struct{ name, code string }{
		{"shared", "shared_primary"}, {"unbound", "no_primary_contract"}, {"stale", "unverified_primary"},
		{"exempt", "unverified_primary"}, {"untrusted", "uncertain_cost"}, {"same_account", "no_safe_pair"},
		{"model", "uncertain_model_cost"}, {"unit", "unverified_billing_basis"}, {"floor", "no_safe_tick"},
		{"free", "free_group_pricing_disabled"}, {"bad_native", "unverified_contract"}, {"unknown", "unconfirmed_incident"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, state, h := v2Fixture(time.Now(), .12, .15)
			var facts []storage.MarginFact
			switch tc.name {
			case "shared":
				state.Channels[0].Groups = []string{"g", "free"}
				state.GroupRatios["free"] = 0
			case "unbound":
				state.Channels[0].Binding = nil
			case "stale":
				h[1] = channelHealth{state: storage.HealthStateHealthy, rawState: storage.HealthStateHealthy}
			case "exempt":
				h[1] = channelHealth{state: storage.HealthStateHealthy, rawState: storage.HealthStateOpen, fresh: true}
			case "unknown":
				h[1] = channelHealth{state: storage.HealthStateUnknown, rawState: storage.HealthStateUnknown, fresh: true}
			case "untrusted":
				p.AutoMinCostConfidence = "high"
			case "same_account":
				state.Channels[1].Binding.UpstreamChannelID = 1
			case "model":
				state.Channels[1].Models = "other"
			case "unit":
				facts = []storage.MarginFact{{DownstreamChannelID: 1, DownstreamGroup: "g", ModelName: "model", CalculationVersion: storage.NativeNonRatioCalculation}}
			case "floor":
				state.Channels[1].Binding.UpstreamRatio = .25
			case "free":
				state.GroupRatios["g"] = 0
			case "bad_native":
				state.Channels[0].NativeBinding = true
			}
			g, actions, _ := v2Build(t, p, state, h, facts...)
			require.Equal(t, tc.code, g["reason_code"])
			require.Equal(t, "blocked", g["decision_kind"])
			for _, a := range actions {
				require.Equal(t, "notify_only", a.ActionType)
			}
		})
	}
}

func TestDecisionV2PriceAndRoutingStayLinked(t *testing.T) {
	p, state, h := v2Fixture(time.Now(), .12, .20)
	g, actions, scenarios := v2Build(t, p, state, h)
	require.Equal(t, .23, g["proposed_ratio"])
	require.Len(t, actions, 2)
	require.Equal(t, actions[0].ExecutionGroup, actions[1].ExecutionGroup)
	require.False(t, hasAutomaticExecution(actions), "missing price grants must block the linked route")
	require.GreaterOrEqual(t, *scenarios[len(scenarios)-1].Margin, p.HardFloor)
	yes := true
	p.GroupPriceControls["g"] = storage.StrategyGroupPriceControl{DecisionV2: true, AutoRaisePrice: &yes, AutoLowerPrice: &yes}
	p.AutoRaisePrice = true
	_, actions, _ = v2Build(t, p, state, h)
	require.True(t, hasAutomaticExecution(actions))
	require.NoError(t, compareLiveBundles(actions, actions, true))
	require.Error(t, compareLiveBundles(actions, actions[:1], true))
	state.GroupRatios["g"] = .4
	_, actions, _ = v2Build(t, p, state, h)
	require.False(t, hasAutomaticExecution(actions))
	p.AutoLowerPrice = true
	_, actions, _ = v2Build(t, p, state, h)
	require.False(t, hasAutomaticExecution(actions), "existing confirmation gate is still required")
	p.LowerConfirmations = 1
	_, actions, _ = v2Build(t, p, state, h)
	require.True(t, hasAutomaticExecution(actions))
}

func TestDecisionV2NativeAtomicExecution(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	repo, margins, downstreams, _, _, health := openStrategyTestDB(t)
	p, state, _ := v2Fixture(now, .12, .20)
	yes := true
	p.AutoRaisePrice = true
	p.GroupPriceControls["g"] = storage.StrategyGroupPriceControl{DecisionV2: true, AutoRaisePrice: &yes}
	require.NoError(t, repo.SavePolicy(&p))
	instance := &storage.Downstream{Enabled: true}
	require.NoError(t, downstreams.Create(instance))
	v2NativeBindings(state, instance.ID, now)
	require.NoError(t, health.SyncTargets(instance.ID, []storage.HealthTarget{
		{DownstreamChannelID: 1, Name: "a", RemoteStatus: 1, Enabled: true},
		{DownstreamChannelID: 2, Name: "b", RemoteStatus: 1, Enabled: true},
	}, now))
	targets, err := health.ListTargets(false)
	require.NoError(t, err)
	require.Len(t, targets, 2)
	save := func(id uint, status storage.HealthState) {
		_, err := health.SaveSnapshot(&storage.HealthSnapshot{TargetID: id, State: status, StateSince: now.Add(-time.Hour),
			ObservedAt: &now, EvaluatedAt: now, WindowStart: now.Add(-time.Hour), WindowEnd: now})
		require.NoError(t, err)
	}
	for _, target := range targets {
		save(target.ID, storage.HealthStateHealthy)
	}
	control := &nativeStrategyFixture{fakeControl: fakeControl{state: *state}, commands: map[string]bool{}, pricing: true, automation: &nativedata.AutomationStatus{}}
	svc := &Service{repo: repo, control: control, health: health, margins: margins, downstreams: downstreams}
	view, err := svc.NativePricingAutomation(ctx)
	require.NoError(t, err)
	_, err = control.ConfigureNativePricingAutomation(ctx, []byte(view.EnableBody))
	require.NoError(t, err)
	plan, err := svc.Evaluate(ctx, "test")
	require.NoError(t, err)
	require.Len(t, plan.Actions, 2)
	require.Equal(t, float64(instance.ID), plan.Summary["downstream_id"])
	require.Zero(t, control.writes, "price grant cannot authorize a linked V2 route")
	saved, err := repo.Policy()
	require.NoError(t, err)
	require.True(t, saved.GroupPriceControls["g"].DecisionV2)
	routing, err := svc.NativeAutomation(ctx)
	require.NoError(t, err)
	_, err = control.ConfigureNativeAutomation(ctx, []byte(routing.EnableBody))
	require.NoError(t, err)
	owner := &control.state.Channels[1].NativeCostAssociations[0]
	owner.UpstreamChannelID = 1
	require.Error(t, svc.executeNativeAutomatically(ctx, *saved, plan.ID))
	require.Zero(t, control.writes, "legacy binding no longer matches the live supplier")
	owner.UpstreamChannelID = 2
	owner.CredentialVersion = "v2"
	require.Error(t, svc.executeNativeAutomatically(ctx, *saved, plan.ID))
	require.Zero(t, control.writes, "credential generation changed after planning")
	owner.CredentialVersion = "v1"
	save(targets[0].ID, storage.HealthStateOpen)
	require.Error(t, svc.executeNativeAutomatically(ctx, *saved, plan.ID))
	require.Zero(t, control.writes, "health changed after planning")
	save(targets[0].ID, storage.HealthStateHealthy)
	require.NoError(t, svc.executeNativeAutomatically(ctx, *saved, plan.ID))
	require.Equal(t, 1, control.writes)
	require.Equal(t, .23, control.state.GroupRatios["g"])
	require.NotEqual(t, 50, control.state.Channels[0].Weight)
	require.Error(t, svc.executeNativeAutomatically(ctx, *saved, plan.ID))
	require.Equal(t, 1, control.writes)
}

func TestDecisionV2ResourceCooldownAndSwitch(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	svc := &Service{repo: repo}
	now := time.Now().Truncate(time.Second)
	p, _, _ := v2Fixture(now, .12, .15)
	require.NoError(t, repo.SavePolicy(&p))
	prior := &storage.RecommendationPlan{Status: "applied", PlanDigest: "prior", ObservationAt: now, ValidUntil: now.Add(time.Hour)}
	at := now.Add(-time.Minute)
	require.NoError(t, repo.CreatePlan(prior, []storage.RecommendationAction{{
		ActionType: "set_group_routing", Status: "applied", ExecutedAt: &at, ScopeType: "group", ScopeID: "g", ReasonCode: "route_weight_optimization",
		ImpactJSON: "{}", AfterJSON: "{\"channels\":[{\"id\":1}]}",
	}}, nil))
	pending := []pendingAction{}
	for _, test := range []struct {
		group, reason string
		id            int64
	}{
		{"g", "route_cost_optimization", 2}, {"g", "health_failover", 2}, {"other", "route_cost_optimization", 2}, {"other", "route_cost_optimization", 1},
	} {
		pending = append(pending, pendingAction{autoEligible: true, actionType: "set_group_routing", reason: test.reason,
			affectedGroups: []string{test.group}, affectedChannels: []int64{test.id}, impact: map[string]any{"decision_v2": true}})
	}
	svc.applyV2Cooldowns(p, pending, now)
	require.False(t, pending[0].autoEligible)
	require.Contains(t, pending[0].impact, "retry_after")
	require.True(t, pending[1].autoEligible, "new fault is not ordinary optimization")
	require.True(t, pending[2].autoEligible, "independent group")
	require.False(t, pending[3].autoEligible, "shared channel")
	require.Error(t, svc.recheckV2(prior, nil, nil, false), "old plans cannot enter a live V2 scope")
	p.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{}
	p.Version++
	require.NoError(t, repo.SavePolicy(&p))
	require.Error(t, svc.recheckV2(&storage.RecommendationPlan{PolicyID: p.ID, PlannerVersion: plannerV2Version}, nil, nil, false))
	require.NoError(t, svc.recheckV2(prior, nil, nil, false))
}

func TestDecisionV2BlocksLegacySharedStandbyChange(t *testing.T) {
	p, state, h := v2Fixture(time.Now(), .12, .12, .11)
	// A third, shared channel is standby in g but the only primary in x.
	// Its legacy weight change must not slip past a V2 decision to hold.
	state.Channels[2].Groups = []string{"g", "x"}
	state.GroupRatios["x"] = .17
	g, actions, _ := v2Build(t, p, state, h)
	require.Equal(t, "hold", g["decision_kind"])
	require.NotEmpty(t, actions)
	require.False(t, hasAutomaticExecution(actions))
	for _, a := range actions {
		if a.ActionType == "set_group_routing" {
			require.Equal(t, "shared_channel", a.ReasonCode)
			require.Contains(t, recommendationActionGroups(a), "g")
			require.False(t, a.ManualOverrideAllowed)
			return
		}
	}
	t.Fatal("missing blocked shared routing action")
}

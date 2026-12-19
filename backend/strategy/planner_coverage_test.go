package strategy

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
)

func coverageChannel(id int64, models string) downstream.RemoteChannel {
	return downstream.RemoteChannel{
		ID: id, Models: models, Groups: []string{"g"}, Status: 1, Priority: 10,
		Binding: &storage.DownstreamKeyBinding{DownstreamChannelID: id, UpstreamKeyGroup: "up", UpstreamRatio: 1},
	}
}

func coverageIDs(candidates []candidateInfo) []int64 {
	ids := make([]int64, 0, len(candidates))
	for _, candidate := range candidates {
		ids = append(ids, candidate.channel.ID)
	}
	return ids
}

func TestPlannerCoverageGapsAndSharedChannels(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	channels := []downstream.RemoteChannel{
		coverageChannel(8, "a,c"), coverageChannel(5, " a, b, x, extra "), coverageChannel(2, "a"),
		coverageChannel(7, "h"), coverageChannel(6, "f"), coverageChannel(9, "d"),
		coverageChannel(3, "z"), coverageChannel(4, "z"), coverageChannel(1, "x"),
	}
	channels[1].Groups = []string{"g", "other"}
	channels[5].Binding = &storage.DownstreamKeyBinding{}
	channels[6].Binding = nil
	channels[7].Status = 2
	channels[8].Groups = []string{"other"}
	signals := map[int64]channelHealth{
		5: {state: storage.HealthStateDegraded},
		7: {state: storage.HealthStateHalfOpen},
		6: {state: storage.HealthStateOpen},
	}
	policy := channelModelPolicy{exclusions: strategyModelExclusionSets(map[string][]string{
		" 5 ": {" x ", "x", ""}, "invalid": {"a"}, "0": {"a"},
	})}
	required := parseModels("z,x,h,f,d,c,b,a")
	svc := &Service{}
	result := svc.candidateResultForGroup("g", 2, 10, required, channels, nil, signals, policy, now)
	require.Equal(t, 7, result.enabledChannels)
	require.Equal(t, 6, result.boundChannels)
	require.Equal(t, 5, result.costedChannels)
	require.Equal(t, 1, result.healthExcluded)
	require.Equal(t, []string{"x", "z"}, result.capabilityMissingModels)
	require.Equal(t, []string{"d", "x", "z"}, result.staticMissingModels)
	require.Equal(t, []string{"d", "f", "x", "z"}, result.eligibleMissingModels)
	require.Equal(t, []int64{8, 5, 7}, coverageIDs(result.candidates))
	require.Equal(t, "存在健康状态未知渠道，策略需要人工确认", result.candidates[0].healthBlocked)
	require.Equal(t, parseModels("a,b"), result.candidates[1].supportedModels)
	require.NotContains(t, result.candidates[1].modelCostBases, "x")
	require.NotContains(t, result.candidates[1].modelConfidences, "x")
	require.Equal(t, 0.35, result.candidates[1].healthMaxShare)
	require.Equal(t, 0.20, result.candidates[2].healthMaxShare)

	// 渠道 5 跨组共享。排除 x 不应妨碍另一组中渠道 1 提供 x。
	other := svc.candidateResultForGroup("other", 2, 10, required, channels, nil, signals, policy, now)
	require.Equal(t, []int64{5, 1}, coverageIDs(other.candidates))
	require.Equal(t, []string{"c", "d", "f", "h", "z"}, other.eligibleMissingModels)
	policy.ignoreAll = true
	ignored := svc.candidateResultForGroup("other", 2, 10, required, channels, nil, signals, policy, now)
	require.Equal(t, []int64{5}, coverageIDs(ignored.candidates))
	require.Equal(t, []string{"a", "b", "c", "d", "f", "h", "x", "z"}, ignored.eligibleMissingModels)
}

func TestPlannerCoverageHealthFallback(t *testing.T) {
	svc := &Service{}
	channel := coverageChannel(1, "a")
	for _, tc := range []struct {
		state          storage.HealthState
		excluded       int
		reason, detail string
	}{
		{storage.HealthStateHalfOpen, 0, "no_cost_candidate", "没有可用于规划的渠道"},
		{storage.HealthStateManualOff, 1, "no_healthy_candidate", "健康状态不允许任何渠道参与自动策略"},
		{"unsupported", 1, "no_healthy_candidate", "健康状态不允许任何渠道参与自动策略"},
	} {
		signals := map[int64]channelHealth{1: {state: tc.state}}
		result := svc.candidateResultForGroup("g", 1, 10, parseModels("a"), []downstream.RemoteChannel{channel}, nil, signals, channelModelPolicy{}, time.Unix(0, 0))
		require.Empty(t, result.candidates)
		require.Equal(t, tc.excluded, result.healthExcluded)
		require.Equal(t, []string{}, result.staticMissingModels)
		require.Equal(t, []string{"a"}, result.eligibleMissingModels)
		reason, detail := candidateBlockedReason(result)
		require.Equal(t, tc.reason, reason)
		require.Equal(t, tc.detail, detail)
	}
}

func TestPlannerCoverageModelCostFallback(t *testing.T) {
	ch := coverageChannel(1, "a,b")
	ch.Binding = &storage.DownstreamKeyBinding{}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 1, ModelName: " a ", SettlementStatus: "settled", ExpectedRevenue: 4, ExpectedCost: 1},
		{DownstreamChannelID: 1, ModelName: " ", SettlementStatus: "settled", ExpectedRevenue: 4, ExpectedCost: 3},
		{DownstreamChannelID: 2, ModelName: "a", SettlementStatus: "settled", ExpectedRevenue: 4, ExpectedCost: 4},
		{DownstreamChannelID: 1, ModelName: "a", SettlementStatus: "pending", ExpectedRevenue: 4, ExpectedCost: 40},
	}
	candidates, excluded := (&Service{}).candidatesForGroup("g", 2, 10, parseModels("a,b"), []downstream.RemoteChannel{ch}, facts, nil, channelModelPolicy{}, time.Unix(0, 0))
	require.Zero(t, excluded)
	require.Len(t, candidates, 1)
	candidate := candidates[0]
	require.True(t, candidate.currentPrimary)
	require.True(t, candidate.healthAuto)
	require.Equal(t, 0.5, candidate.costRate)
	require.Equal(t, 1.0, candidate.costBase)
	require.Equal(t, map[string]float64{"a": 0.5, "b": 1}, candidate.modelCostBases)
	require.Equal(t, map[string]string{"a": "medium", "b": "medium"}, candidate.modelConfidences)
}

func TestPlannerCoverageSelectionOrder(t *testing.T) {
	candidate := func(id int64, rank int, rate float64, primary bool, models string) candidateInfo {
		return candidateInfo{
			channel: coverageChannel(id, models), healthRank: rank, costRate: rate,
			currentPrimary: primary, supportedModels: parseModels(models),
		}
	}
	candidates := []candidateInfo{
		candidate(9, 2, 0.1, true, "a,b,c"),
		candidate(8, 3, 0.8, false, "a,b"),
		candidate(7, 3, 0.5, true, "a"),
		candidate(3, 3, 0.5, false, "a"),
		candidate(5, 3, 0.5+5e-10, true, "b"),
		candidate(1, 3, 0.25, false, "a"),
	}
	required := parseModels("missing,c,a,b")
	for _, tc := range []struct {
		enforce bool
		minimum int
		want    []int64
	}{
		{true, 1, []int64{8, 9}},
		{true, 4, []int64{8, 9, 1, 5}},
		{false, 8, []int64{1, 5, 7, 3, 8, 9}},
		{false, 0, []int64{}},
	} {
		got := selectCoveringCandidates(candidates, required, tc.minimum, tc.enforce)
		require.Equal(t, tc.want, coverageIDs(got))
	}
	require.Equal(t, []int64{9, 8, 7, 3, 5, 1}, coverageIDs(candidates))
	require.Equal(t, parseModels("a,b,c,missing"), required)
}

func TestPlannerCoverageModelRoutes(t *testing.T) {
	selected := []candidateInfo{
		{channel: coverageChannel(8, "a,b"), supportedModels: parseModels("a,b"), costBase: 2, confidence: "medium",
			modelCostBases: map[string]float64{"a": 1}, modelConfidences: map[string]string{"a": "high"}},
		{channel: coverageChannel(3, "a"), supportedModels: parseModels("a"), costBase: 4, confidence: "low"},
	}
	facts := []storage.MarginFact{
		{ModelName: " a ", Revenue: 2, ExpectedRevenue: 100},
		{ModelName: "b", Revenue: 1},
		{ModelName: "c", Revenue: -1, ExpectedRevenue: 1},
		{ModelName: "other", Revenue: 100},
	}
	weights := map[int64]int{8: 20, 3: 0}
	routes, views, byModel := modelAwareRoutes(selected, weights, facts, parseModels("c,b,a"))
	route := func(id int64, share, cost float64) simulator.Route {
		return simulator.Route{ChannelID: id, Share: share, CostBase: cost}
	}
	require.Equal(t, map[string][]simulator.Route{
		"a": {route(8, .75, 1), route(3, .25, 4)},
		"b": {route(8, 1, 2)},
		"c": {route(8, .75, 2), route(3, .25, 4)},
	}, byModel)
	require.Equal(t, []simulator.Route{
		route(8, .375, 1), route(3, .125, 4), route(8, .25, 2),
		route(8, .1875, 2), route(3, .0625, 4),
	}, routes)
	view := func(id int64, share, cost float64, confidence string) map[string]any {
		return map[string]any{"id": id, "name": "", "share": share, "cost_base": cost, "confidence": confidence}
	}
	require.Equal(t, []map[string]any{
		{"model": "a", "demand_share": .5, "managed_by_newapi": false, "channels": []map[string]any{view(8, .75, 1, "high"), view(3, .25, 4, "low")}},
		{"model": "b", "demand_share": .25, "managed_by_newapi": false, "channels": []map[string]any{view(8, 1, 2, "medium")}},
		{"model": "c", "demand_share": .25, "managed_by_newapi": true, "channels": []map[string]any{view(8, .75, 2, "medium"), view(3, .25, 4, "low")}},
	}, views)

	routes, _, _ = modelAwareRoutes(selected, weights, nil, parseModels("a,b"))
	require.Equal(t, []simulator.Route{route(8, .375, 1), route(3, .125, 4), route(8, .5, 2)}, routes)
	routes, views, byModel = modelAwareRoutes(selected, weights, facts, nil)
	require.Equal(t, []simulator.Route{route(8, .75, 2), route(3, .25, 4)}, routes)
	require.Equal(t, []map[string]any{}, views)
	require.Equal(t, map[string][]simulator.Route{}, byModel)
	routes, _, _ = modelAwareRoutes(selected, map[int64]int{8: -10, 3: -10}, nil, parseModels("c"))
	require.Equal(t, []simulator.Route{route(8, 0, 2), route(3, 0, 4)}, routes)
}

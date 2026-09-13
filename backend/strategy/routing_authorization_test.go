package strategy

import (
	"testing"

	"github.com/bejix/upstream-ops/backend/storage"
)

func TestAuthorizeRoutingTransition(t *testing.T) {
	healthy := storage.HealthStateHealthy
	degraded := storage.HealthStateDegraded
	unknown := storage.HealthStateUnknown
	halfOpen := storage.HealthStateHalfOpen
	priority9, priority10 := 9, 10

	tests := []struct {
		name          string
		policy        storage.StrategyPolicy
		current       []routingEndpoint
		proposed      []routingEndpoint
		wantAuto      bool
		wantRisk      int
		wantReason    string
		wantBlocked   bool
		wantManual    bool
		scenariosPass bool
		dataWarning   string
	}{
		{
			name:     "health failover enabled",
			policy:   storage.StrategyPolicy{AutoHealthFailover: true},
			current:  []routingEndpoint{{ID: 1, Name: "degraded-source", HealthState: degraded}},
			proposed: []routingEndpoint{{ID: 2, Name: "healthy-target", HealthState: healthy}},
			wantAuto: true, wantRisk: 2, wantReason: "health_failover", scenariosPass: true,
		},
		{
			name:     "health failover disabled",
			policy:   storage.StrategyPolicy{},
			current:  []routingEndpoint{{ID: 1, Name: "degraded-source", HealthState: degraded}},
			proposed: []routingEndpoint{{ID: 2, Name: "healthy-target", HealthState: healthy}},
			wantRisk: 2, wantReason: "health_failover", scenariosPass: true,
		},
		{
			name:     "unknown source requires confirmation",
			policy:   storage.StrategyPolicy{AutoHealthFailover: true},
			current:  []routingEndpoint{{ID: 1, Name: "unknown-source", HealthState: unknown}},
			proposed: []routingEndpoint{{ID: 2, Name: "healthy-target", HealthState: healthy}},
			wantRisk: 3, wantReason: "uncertain_health_transition", wantBlocked: true, wantManual: true, scenariosPass: true,
		},
		{
			name:     "half open source stays manual",
			policy:   storage.StrategyPolicy{AutoHealthFailover: true},
			current:  []routingEndpoint{{ID: 1, Name: "half-open-source", HealthState: halfOpen}},
			proposed: []routingEndpoint{{ID: 2, Name: "healthy-target", HealthState: healthy}},
			wantRisk: 3, wantReason: "uncertain_health_transition", scenariosPass: true,
		},
		{
			name:     "unhealthy target is not automatic",
			policy:   storage.StrategyPolicy{AutoHealthFailover: true},
			current:  []routingEndpoint{{ID: 1, Name: "healthy-source", HealthState: healthy}},
			proposed: []routingEndpoint{{ID: 2, Name: "degraded-target", HealthState: degraded}},
			wantRisk: 3, wantReason: "unsafe_health_transition", scenariosPass: true,
		},
		{
			name:   "unchanged unhealthy primary prevents automatic failover",
			policy: storage.StrategyPolicy{AutoHealthFailover: true},
			current: []routingEndpoint{
				{ID: 1, Name: "degraded-primary", HealthState: degraded},
				{ID: 2, Name: "healthy-primary", HealthState: healthy},
			},
			proposed: []routingEndpoint{
				{ID: 1, Name: "degraded-primary", HealthState: degraded},
				{ID: 3, Name: "healthy-target", HealthState: healthy},
			},
			wantRisk: 3, wantReason: "unsafe_health_transition", scenariosPass: true,
		},
		{
			name:     "healthy cost optimization uses priority permission",
			policy:   storage.StrategyPolicy{AutoPriority: true},
			current:  []routingEndpoint{{ID: 1, Name: "healthy-source", HealthState: healthy}},
			proposed: []routingEndpoint{{ID: 2, Name: "healthy-target", HealthState: healthy}},
			wantAuto: true, wantRisk: 2, wantReason: "route_cost_optimization", scenariosPass: true,
		},
		{
			// 场景未通过时自动执行必须停止，但人工必须能介入：渠道已经
			// degraded、需要切换，而“暂时接受低毛利”与“留在坏渠道”之间
			// 的取舍只能由人来做。此前该分支未设置 manualOverrideAllowed，
			// 导致系统说不行、人也不能说行，把可恢复的运营事故变成不可
			// 恢复的。
			name:     "failed scenarios block transition but stay manually overridable",
			policy:   storage.StrategyPolicy{AutoHealthFailover: true},
			current:  []routingEndpoint{{ID: 1, Name: "degraded-source", HealthState: degraded}},
			proposed: []routingEndpoint{{ID: 2, Name: "healthy-target", HealthState: healthy}},
			wantRisk: 3, wantReason: "scenario_failed", wantBlocked: true, wantManual: true,
		},
		{
			name:          "estimated model cost requires approval",
			policy:        storage.StrategyPolicy{AutoPriority: true},
			current:       []routingEndpoint{{ID: 1, Name: "healthy-source", HealthState: healthy}},
			proposed:      []routingEndpoint{{ID: 2, Name: "healthy-target", HealthState: healthy}},
			wantRisk:      3,
			wantReason:    "uncertain_model_cost",
			scenariosPass: true,
			dataWarning:   "部分模型成本由渠道均价估算",
		},
		{
			name:     "half open source can be enabled",
			policy:   storage.StrategyPolicy{AutoHealthFailover: true, AutoAllowHalfOpenSource: true},
			current:  []routingEndpoint{{ID: 1, Name: "half-open-source", HealthState: halfOpen}},
			proposed: []routingEndpoint{{ID: 2, Name: "healthy-target", HealthState: healthy}},
			wantAuto: true, wantRisk: 2, wantReason: "health_failover", scenariosPass: true,
		},
		{
			name:     "degraded target can be enabled",
			policy:   storage.StrategyPolicy{AutoPriority: true, AutoAllowDegradedTarget: true},
			current:  []routingEndpoint{{ID: 1, Name: "healthy-source", HealthState: healthy}},
			proposed: []routingEndpoint{{ID: 2, Name: "degraded-target", HealthState: degraded}},
			wantAuto: true, wantRisk: 2, wantReason: "route_cost_optimization", scenariosPass: true,
		},
		{
			name:          "unknown source remains confirmation unless explicitly enabled",
			policy:        storage.StrategyPolicy{AutoHealthFailover: true, AutoAllowUnknownSource: true},
			current:       []routingEndpoint{{ID: 1, Name: "unknown-source", HealthState: unknown}},
			proposed:      []routingEndpoint{{ID: 2, Name: "healthy-target", HealthState: healthy}},
			wantAuto:      true,
			wantRisk:      2,
			wantReason:    "health_failover",
			scenariosPass: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := authorizeRoutingTransition(test.policy, routingTransition{
				Groups: []routingGroupTransition{{
					Group: "default", CurrentPrimary: test.current,
					ProposedPrimary: test.proposed, ScenariosPassed: test.scenariosPass,
					DataBlockedReason: test.dataWarning,
				}},
				Channels: []routingTransitionChannel{
					{PriorityBefore: &priority9, PriorityAfter: &priority10},
					{PriorityBefore: &priority10, PriorityAfter: &priority9},
				},
			})
			if got.autoEligible != test.wantAuto || got.risk != test.wantRisk || got.reason != test.wantReason {
				t.Fatalf("authorization = %#v", got)
			}
			if (got.blockedReason != "") != test.wantBlocked {
				t.Fatalf("blocked reason = %q", got.blockedReason)
			}
			if got.manualOverrideAllowed != test.wantManual {
				t.Fatalf("manual override allowed = %v, want %v", got.manualOverrideAllowed, test.wantManual)
			}
		})
	}
}

func TestCostConfidenceMeets(t *testing.T) {
	if !costConfidenceMeets("medium", "low") || !costConfidenceMeets("high", "medium") {
		t.Fatal("expected higher confidence to satisfy lower threshold")
	}
	if costConfidenceMeets("low", "medium") || costConfidenceMeets("", "high") {
		t.Fatal("expected insufficient confidence to fail threshold")
	}
}

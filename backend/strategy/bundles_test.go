package strategy

import (
	"testing"

	"github.com/bejix/upstream-ops/backend/storage"
)

func TestBlockedActionPropagatesWithinAtomicGroup(t *testing.T) {
	actions := assignPendingExecutionGroups([]pendingAction{
		{
			actionType:     "set_group_ratio",
			scopeType:      "group",
			scopeID:        "Plus",
			affectedGroups: []string{"Plus"},
			autoEligible:   true,
			impact:         map[string]any{},
		},
		{
			actionType:            "set_group_routing",
			scopeType:             "group",
			scopeID:               "Plus",
			affectedGroups:        []string{"Plus"},
			affectedChannels:      []int64{18, 58},
			blockedReason:         "压力场景未通过",
			manualOverrideAllowed: false,
			impact:                map[string]any{},
		},
		{
			actionType:       "set_group_routing",
			scopeType:        "group",
			scopeID:          "Pro",
			affectedGroups:   []string{"Pro"},
			affectedChannels: []int64{19, 24},
			autoEligible:     true,
			impact:           map[string]any{},
		},
	})

	if actions[0].executionGroup != actions[1].executionGroup {
		t.Fatal("same group actions were split across execution groups")
	}
	if actions[0].blockedReason == "" || actions[0].autoEligible {
		t.Fatalf("blocked dependency was not propagated: %#v", actions[0])
	}
	if actions[2].executionGroup == actions[0].executionGroup || actions[2].blockedReason != "" || !actions[2].autoEligible {
		t.Fatalf("independent group was affected by another block: %#v", actions[2])
	}
}

func TestAutomaticSelectionExecutesOnlyCompleteIndependentGroups(t *testing.T) {
	actions := []storage.RecommendationAction{
		{
			ID: 1, Sequence: 1, ActionType: "set_group_ratio", ScopeType: "group", ScopeID: "Plus",
			Status: "pending", AutoEligible: true, ImpactJSON: `{"affected_groups":["Plus"]}`,
		},
		{
			ID: 2, Sequence: 2, ActionType: "set_group_routing", ScopeType: "group", ScopeID: "Plus",
			Status: "blocked", AutoEligible: false, BlockedReason: "压力场景未通过",
			AfterJSON: `{"channels":[{"id":18},{"id":58}]}`, ImpactJSON: `{"affected_groups":["Plus"]}`,
		},
		{
			ID: 3, Sequence: 3, ActionType: "set_group_routing", ScopeType: "group", ScopeID: "Pro",
			Status: "pending", AutoEligible: true,
			AfterJSON: `{"channels":[{"id":19},{"id":24}]}`, ImpactJSON: `{"affected_groups":["Pro"]}`,
		},
	}

	selection, err := selectExecutionActions(actions, 0, false, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(selection.actions) != 1 || selection.actions[0].ID != 3 {
		t.Fatalf("automatic selection = %#v", selection.actions)
	}
}

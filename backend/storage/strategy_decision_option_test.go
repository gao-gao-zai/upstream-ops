package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecisionV2GroupOptionRoundTrip(t *testing.T) {
	db := openTestDB(t)
	repo := NewStrategies(db)
	policy, err := repo.EnsureDefaultPolicy()
	require.NoError(t, err)
	// An installation upgraded from before the opt-in already has price
	// controls. Merely reading/saving those settings cannot opt it in.
	require.NoError(t, db.Model(&StrategyPolicy{}).Where("id = ?", policy.ID).
		Update("group_price_controls_json", `{"g":{"auto_raise_price":false,"min_revenue":4},"other":{}}`).Error)
	policy, err = repo.Policy()
	require.NoError(t, err)
	require.False(t, policy.GroupPriceControls["g"].DecisionV2)
	for _, enable := range []bool{true, false} {
		control := policy.GroupPriceControls["g"]
		control.DecisionV2 = enable
		policy.GroupPriceControls["g"] = control
		require.NoError(t, repo.SavePolicy(policy))
		policy, err = repo.Policy()
		require.NoError(t, err)
		require.False(t, policy.GroupPriceControls["other"].DecisionV2)
		got := policy.GroupPriceControls["g"]
		require.Equal(t, enable, got.DecisionV2)
		require.NotNil(t, got.AutoRaisePrice)
		require.False(t, *got.AutoRaisePrice)
		require.NotNil(t, got.MinRevenue)
		require.Equal(t, 4., *got.MinRevenue)
	}
	require.NotContains(t, policy.GroupPriceControlsJSON, "decision_v2")
}

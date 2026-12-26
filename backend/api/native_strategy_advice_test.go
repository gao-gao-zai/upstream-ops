package api

import (
	"encoding/json"
	"testing"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/bejix/upstream-ops/backend/strategy"
	"github.com/stretchr/testify/require"
)

type strategyAdviceFixture struct{ strategyService }

func (strategyAdviceFixture) Policy() (*storage.StrategyPolicy, error) {
	p := storage.DefaultStrategyPolicy()
	return &p, nil
}

func (strategyAdviceFixture) Overview() (*strategy.Overview, error) {
	return &strategy.Overview{V2Advice: &strategy.V2Advice{
		Scope:    &strategy.V2AdviceScope{Multi: 1, Unpriced: 1},
		Groups:   []strategy.V2GroupAdvice{{Group: "hidden-group"}},
		Excluded: []strategy.V2Exclusion{{Group: "hidden-legacy", HasUsage: true}},
	}}, nil
}

func TestV2AdviceOmittedForPartialNativeScope(t *testing.T) {
	reader := &nativeStrategyReader{strategyService: strategyAdviceFixture{}, db: openTestDB(t),
		scope: storage.NativeReadScope{DownstreamID: 1, GatewayIDs: []int64{1}}}
	result, err := reader.Overview()
	require.NoError(t, err)
	require.Nil(t, result.V2Advice)
	raw, err := json.Marshal(result)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "v2_advice")
	require.NotContains(t, string(raw), "hidden-group")
	require.NotContains(t, string(raw), "hidden-legacy")
}

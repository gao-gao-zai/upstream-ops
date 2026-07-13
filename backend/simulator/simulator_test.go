package simulator

import "testing"

func TestEvaluateReturnsStaticScenarios(t *testing.T) {
	results := Evaluate([]Route{{ChannelID: 1, Share: 0.7, CostBase: 0.7}, {ChannelID: 2, Share: 0.3, CostBase: 0.8}}, 1, 0.10, 0.7)
	if len(results) != 3 {
		t.Fatalf("scenario count = %d", len(results))
	}
	if results[0].Margin == nil || *results[0].Margin <= 0 {
		t.Fatalf("normal margin = %#v", results[0].Margin)
	}
}

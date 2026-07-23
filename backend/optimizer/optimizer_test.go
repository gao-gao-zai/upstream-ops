package optimizer

import (
	"math"
	"testing"
)

func TestAllocateUsesNewAPIWeightSemantics(t *testing.T) {
	allocation := Allocate([]Candidate{{ID: 1, CostRate: 0.7}, {ID: 2, CostRate: 0.9}}, 0.7)
	total := 0
	for _, weight := range allocation.Weights {
		total += weight + 10
	}
	for id, target := range allocation.Shares {
		actual := float64(allocation.Weights[id]+10) / float64(total)
		if math.Abs(actual-target) > 0.01 {
			t.Fatalf("channel %d actual=%f target=%f", id, actual, target)
		}
	}
}

func TestAllocateHonorsCandidateHealthCap(t *testing.T) {
	allocation := Allocate([]Candidate{
		{ID: 1, CostRate: 0.9},
		{ID: 2, CostRate: 0.5, ScoreWeight: 0.35, MaxShare: 0.35},
	}, 0.7)
	if allocation.Shares[2] > 0.350001 {
		t.Fatalf("degraded share = %f, want <= 0.35", allocation.Shares[2])
	}
	if allocation.Shares[1] < 0.649999 {
		t.Fatalf("healthy share = %f, want >= 0.65", allocation.Shares[1])
	}
}

func TestProposeRatioHonorsAsymmetricLimits(t *testing.T) {
	raised := ProposeRatio(PriceInput{CurrentRatio: 1, CurrentMargin: 0.05, WeightedCost: 0.95, TargetMargin: 0.15, BandLow: 0.13, BandHigh: 0.17, Gain: 1, MaxRaisePct: 0.05, MaxLowerPct: 0.02})
	if raised != 1.05 {
		t.Fatalf("raised ratio = %f", raised)
	}
	lowered := ProposeRatio(PriceInput{CurrentRatio: 1, CurrentMargin: 0.30, WeightedCost: 0.60, TargetMargin: 0.15, BandLow: 0.13, BandHigh: 0.17, Gain: 1, MaxRaisePct: 0.05, MaxLowerPct: 0.02, AllowLower: true})
	if lowered != 0.98 {
		t.Fatalf("lowered ratio = %f", lowered)
	}
}

func TestProposeRatioUsesConfiguredPrecision(t *testing.T) {
	ratio := ProposeRatio(PriceInput{
		CurrentRatio: 0.06, CurrentMargin: 0.10, WeightedCost: 0.053295,
		TargetMargin: 0.15, BandLow: 0.13, BandHigh: 0.17, Gain: 1,
		MaxRaisePct: 0.10, MaxLowerPct: 0.02, RatioPrecision: 3,
	})
	if ratio != 0.063 {
		t.Fatalf("ratio = %f, want 0.063", ratio)
	}
}

func TestRatioGridCandidatesRespectBoundsAndDirection(t *testing.T) {
	values := RatioGridCandidates(1.049, 1, 0.98, 1.05, 2)
	if len(values) != 2 || values[0] != 1.05 || values[1] != 1.04 {
		t.Fatalf("raise candidates = %#v", values)
	}
	values = RatioGridCandidates(0.972, 1, 0.98, 1.05, 2)
	if len(values) != 1 || values[0] != 0.98 {
		t.Fatalf("lower candidates = %#v", values)
	}
}

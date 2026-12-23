package strategy

import (
	"math"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

func previewInput() shadowPriceInput {
	return shadowPriceInput{
		Current: .32, NormalCost: .109, StressCost: .161, TakeoverCost: .20,
		Target: .50, Tolerance: .01, Floor: .10, MaxRaise: .50, MaxLower: .50, Precision: 2,
	}
}

func TestShadowWindowKeepsTheFloorAndDoesNotRatchet(t *testing.T) {
	in := previewInput()
	w := shadowWindow{}
	require.Equal(t, shadowQuote{.23, .23, "floor"}, w.quote(in))
	in.Current = .48
	require.Equal(t, shadowQuote{.24, .23, "lower_limit"}, w.quote(in))
	in.Current = .24
	require.Equal(t, shadowQuote{.24, .23, "hold"}, w.quote(in))
	require.Equal(t, .23, (&shadowWindow{}).quote(in).Ratio)

	in.Current, in.NormalCost, in.StressCost, in.TakeoverCost = .23, .24, .27, .30
	in.Incident = true
	require.Equal(t, shadowQuote{.34, .34, "restore"}, w.quote(in))
	in.Current = .34
	require.Equal(t, shadowQuote{.34, .34, "hold"}, w.quote(in))
	in.Current, in.Incident = .31, false
	require.Equal(t, shadowQuote{.46, .34, "raise_limit"}, w.quote(in))
	in.Current = .46
	require.Equal(t, shadowQuote{.46, .34, "hold"}, w.quote(in))
	in.TakeoverCost = .42
	require.Equal(t, shadowQuote{0, .47, "no_safe_tick"}, w.quote(in))
}

func TestShadowLimitsAndInputs(t *testing.T) {
	in := previewInput()
	q := func() shadowQuote { return (&shadowWindow{}).quote(in) }
	in.MaxLower = 0
	require.Equal(t, shadowQuote{.32, .23, "hold"}, q())
	in.Current = .315
	require.Equal(t, shadowQuote{.315, .23, "hold"}, q())
	in.Current, in.MaxRaise = .22, 0
	require.Equal(t, shadowQuote{0, .23, "no_safe_tick"}, q())
	in = previewInput()
	in.NormalCost, in.Current = .159, .32
	require.Equal(t, "hold", q().Reason)
	in.Precision, in.Current, in.NormalCost, in.StressCost, in.TakeoverCost = 6, .000004, .000001, .0000015, .000002
	require.Equal(t, shadowQuote{.000003, .000003, "floor"}, q())
	in = previewInput()
	in.Current, in.NormalCost, in.StressCost, in.TakeoverCost = .30, .2251, .24, .25
	w := shadowWindow{}
	require.Equal(t, shadowQuote{.45, .28, "target"}, w.quote(in))
	require.Zero(t, w.high, "rounding to the boundary did not clip a requested move")
	for _, change := range []func(*shadowPriceInput){
		func(i *shadowPriceInput) { i.Precision = 1 },
		func(i *shadowPriceInput) { i.TakeoverCost = math.NaN() },
		func(i *shadowPriceInput) { i.StressCost = math.Inf(1) },
		func(i *shadowPriceInput) { i.Current = 0 },
		func(i *shadowPriceInput) { i.Target = 1 },
		func(i *shadowPriceInput) { i.Floor = i.Target + .01 },
		func(i *shadowPriceInput) { i.MaxLower = 1.1 },
		func(i *shadowPriceInput) { i.NormalCost = 1e20 },
	} {
		in = previewInput()
		change(&in)
		require.Equal(t, shadowQuote{Reason: "invalid_input"}, q())
	}
}

// Compare the constant-size solver with independent integer arithmetic.
// Costs use thousandths, prices hundredths and margins whole percentage points.
func TestShadowQuoteMatchesExhaustiveGrid(t *testing.T) {
	rng := rand.New(rand.NewSource(5297))
	for n := range 2000 {
		current, normal := rng.Intn(100)+1, rng.Intn(500)+1
		stress, takeover := normal+rng.Intn(80), normal+rng.Intn(180)
		target, floor, tolerance := rng.Intn(60)+20, rng.Intn(20), rng.Intn(5)
		raise, lower, incident := rng.Intn(101), rng.Intn(101), n%5 == 0
		in := shadowPriceInput{
			Current: float64(current) / 100, NormalCost: float64(normal) / 1000,
			StressCost: float64(stress) / 1000, TakeoverCost: float64(takeover) / 1000,
			Target: float64(target) / 100, Floor: float64(floor) / 100, Tolerance: float64(tolerance) / 100,
			MaxRaise: float64(raise) / 100, MaxLower: float64(lower) / 100, Precision: 2, Incident: incident,
		}
		abs := func(x int) int { return max(x, -x) }
		errNumerator := func(p int) int { return abs((100-target)*p - 10*normal) }
		best := 0
		for p := 1; p <= 200; p++ {
			if 100*p < current*(100-lower) || 100*p > current*(100+raise) ||
				p*(100-floor) < 10*max(stress, takeover) || incident && p < current {
				continue
			}
			if p == current && errNumerator(p) <= p*tolerance {
				best = p
				break
			}
			if best == 0 || errNumerator(p)*best < errNumerator(best)*p ||
				errNumerator(p)*best == errNumerator(best)*p && abs(p-current) < abs(best-current) {
				best = p
			}
			if incident {
				break
			}
		}
		got := (&shadowWindow{}).quote(in)
		require.Equalf(t, float64(best)/100, got.Ratio, "trial %d, input %+v, got %+v", n, in, got)
		if best == 0 {
			require.Equal(t, "no_safe_tick", got.Reason)
		}
	}
}

package optimizer

import (
	"math"
	"sort"
)

type Candidate struct {
	ID             int64
	CostRate       float64
	CurrentPrimary bool
	HealthRank     int
	ScoreWeight    float64
	MaxShare       float64
}

type Allocation struct {
	Shares  map[int64]float64
	Weights map[int64]int
	Error   float64
}

// Allocate favors lower cost while keeping real traffic on every selected
// channel and respecting the configured concentration cap.
func Allocate(candidates []Candidate, maxShare float64) Allocation {
	if len(candidates) == 0 {
		return Allocation{Shares: map[int64]float64{}, Weights: map[int64]int{}}
	}
	if maxShare <= 0 || maxShare > 1 {
		maxShare = 1
	}
	if float64(len(candidates))*maxShare < 1 {
		maxShare = 1 / float64(len(candidates))
	}

	scores := make(map[int64]float64, len(candidates))
	total := 0.0
	for _, candidate := range candidates {
		cost := math.Max(candidate.CostRate, 0.000001)
		score := 1 / cost
		if candidate.ScoreWeight > 0 {
			score *= candidate.ScoreWeight
		}
		if candidate.CurrentPrimary {
			score *= 1.02 // small stability preference
		}
		scores[candidate.ID] = score
		total += score
	}
	shares := make(map[int64]float64, len(candidates))
	for _, candidate := range candidates {
		shares[candidate.ID] = scores[candidate.ID] / total
	}
	capShares(shares, candidateShareLimits(candidates, maxShare))
	weights, err := integerWeights(shares)
	return Allocation{Shares: shares, Weights: weights, Error: err}
}

func candidateShareLimits(candidates []Candidate, maxShare float64) map[int64]float64 {
	if maxShare <= 0 || maxShare > 1 {
		maxShare = 1
	}
	if float64(len(candidates))*maxShare < 1 {
		maxShare = 1 / float64(len(candidates))
	}
	limits := make(map[int64]float64, len(candidates))
	total := 0.0
	for _, candidate := range candidates {
		limit := maxShare
		if candidate.MaxShare > 0 && candidate.MaxShare < limit {
			limit = candidate.MaxShare
		}
		limits[candidate.ID] = limit
		total += limit
	}
	for total < 1-1e-12 {
		headroom := 0.0
		for _, limit := range limits {
			headroom += maxShare - limit
		}
		if headroom <= 1e-12 {
			break
		}
		deficit := 1 - total
		total = 0
		for id, limit := range limits {
			limit += deficit * (maxShare - limit) / headroom
			if limit > maxShare {
				limit = maxShare
			}
			limits[id] = limit
			total += limit
		}
	}
	return limits
}

func capShares(shares map[int64]float64, limits map[int64]float64) {
	for iteration := 0; iteration < len(shares)+2; iteration++ {
		excess := 0.0
		freeCapacity := 0.0
		for id, share := range shares {
			limit := limits[id]
			if share > limit {
				excess += share - limit
				shares[id] = limit
			} else if limit > share {
				freeCapacity += limit - share
			}
		}
		if excess < 1e-12 || freeCapacity <= 0 {
			break
		}
		for id, share := range shares {
			room := limits[id] - share
			if room > 0 {
				shares[id] += excess * room / freeCapacity
			}
		}
	}
	normalize(shares)
}

func normalize(shares map[int64]float64) {
	total := 0.0
	for _, share := range shares {
		total += share
	}
	if total <= 0 {
		return
	}
	for id := range shares {
		shares[id] /= total
	}
}

// integerWeights searches several scales, then verifies using NewAPI's real
// probability formula: (weight + 10) / sum(weight + 10).
func integerWeights(shares map[int64]float64) (map[int64]int, float64) {
	scales := []float64{100, 500, 1000, 5000, 10000}
	best := map[int64]int{}
	bestError := math.MaxFloat64
	for _, scale := range scales {
		weights := make(map[int64]int, len(shares))
		total := 0.0
		for id, share := range shares {
			weight := int(math.Round(scale*share - 10))
			if weight < 0 {
				weight = 0
			}
			weights[id] = weight
			total += float64(weight + 10)
		}
		errorValue := 0.0
		for id, target := range shares {
			actual := float64(weights[id]+10) / total
			delta := actual - target
			errorValue += delta * delta
		}
		if errorValue < bestError {
			bestError, best = errorValue, weights
		}
	}
	return best, bestError
}

type PriceInput struct {
	CurrentRatio   float64
	CurrentMargin  float64
	WeightedCost   float64 // cost per unit before applying the downstream ratio
	TargetMargin   float64
	BandLow        float64
	BandHigh       float64
	Gain           float64
	MaxRaisePct    float64
	MaxLowerPct    float64
	AllowLower     bool
	RatioPrecision int
}

func ProposeRatio(input PriceInput) float64 {
	return RoundRatio(ProposeRatioRaw(input), input.RatioPrecision)
}

func ProposeRatioRaw(input PriceInput) float64 {
	if input.CurrentRatio <= 0 || input.WeightedCost <= 0 || input.TargetMargin >= 1 {
		return input.CurrentRatio
	}
	if input.Gain <= 0 || input.Gain > 1 {
		input.Gain = 0.4
	}
	needsRaise := input.CurrentMargin < input.BandLow
	needsLower := input.CurrentMargin > input.BandHigh && input.AllowLower
	if !needsRaise && !needsLower {
		return input.CurrentRatio
	}
	target := input.WeightedCost / (1 - input.TargetMargin)
	proposed := input.CurrentRatio + input.Gain*(target-input.CurrentRatio)
	minimum := input.CurrentRatio * (1 - input.MaxLowerPct)
	maximum := input.CurrentRatio * (1 + input.MaxRaisePct)
	if proposed < minimum {
		proposed = minimum
	}
	if proposed > maximum {
		proposed = maximum
	}
	if needsRaise && proposed < input.CurrentRatio {
		return input.CurrentRatio
	}
	if needsLower && proposed > input.CurrentRatio {
		return input.CurrentRatio
	}
	return proposed
}

const (
	DefaultRatioPrecision = 4
	MinRatioPrecision     = 2
	MaxRatioPrecision     = 6
)

func NormalizeRatioPrecision(precision int) int {
	if precision < MinRatioPrecision || precision > MaxRatioPrecision {
		return DefaultRatioPrecision
	}
	return precision
}

func RoundRatio(value float64, precision int) float64 {
	precision = NormalizeRatioPrecision(precision)
	scale := math.Pow10(precision)
	return math.Round(value*scale) / scale
}

// RatioGridCandidates returns the representable values immediately around a
// raw proposal while respecting the configured one-step change interval.
func RatioGridCandidates(raw, current, minimum, maximum float64, precision int) []float64 {
	if raw <= 0 || current <= 0 || minimum > maximum {
		return nil
	}
	precision = NormalizeRatioPrecision(precision)
	scale := math.Pow10(precision)
	lowerGrid := math.Ceil((minimum*scale)-1e-9) / scale
	upperGrid := math.Floor((maximum*scale)+1e-9) / scale
	if lowerGrid > upperGrid {
		return nil
	}

	values := make([]float64, 0, 2)
	add := func(value float64) {
		if value < lowerGrid-1e-9 || value > upperGrid+1e-9 {
			return
		}
		if raw > current && value <= current+1e-9 {
			return
		}
		if raw < current && value >= current-1e-9 {
			return
		}
		for _, existing := range values {
			if math.Abs(existing-value) < 1e-9 {
				return
			}
		}
		values = append(values, value)
	}
	add(math.Floor(raw*scale+1e-9) / scale)
	add(math.Ceil(raw*scale-1e-9) / scale)
	sort.Slice(values, func(i, j int) bool {
		left := math.Abs(values[i] - raw)
		right := math.Abs(values[j] - raw)
		if math.Abs(left-right) < 1e-12 {
			return values[i] > values[j]
		}
		return left < right
	})
	if len(values) == 0 {
		// A raw move smaller than one precision step can round back to the
		// current ratio. Probe the next representable value in the requested
		// direction so a useful discrete move is still possible.
		if raw > current {
			add((math.Floor(current*scale+1e-9) + 1) / scale)
		} else if raw < current {
			add((math.Ceil(current*scale-1e-9) - 1) / scale)
		}
	}
	return values
}

func Cheapest(candidates []Candidate, limit int) []Candidate {
	out := append([]Candidate(nil), candidates...)
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].HealthRank != out[j].HealthRank {
			return out[i].HealthRank > out[j].HealthRank
		}
		left := out[i].CostRate
		right := out[j].CostRate
		if math.Abs(left-right) < 1e-9 && out[i].CurrentPrimary != out[j].CurrentPrimary {
			return out[i].CurrentPrimary
		}
		if math.Abs(left-right) < 1e-9 {
			return out[i].ID < out[j].ID
		}
		return left < right
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

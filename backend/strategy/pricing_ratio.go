package strategy

import (
	"math"

	"github.com/bejix/upstream-ops/backend/optimizer"
	"github.com/bejix/upstream-ops/backend/simulator"
)

type ratioEvaluator func(float64) ([]simulator.Result, bool)

func selectRatioCandidate(raw, current, minimum, maximum float64, precision int, routes []simulator.Route, hardFloor, maxPrimaryShare float64, targetMargins ...float64) (float64, []simulator.Result) {
	evaluate := modelSafeRatioEvaluator(routes, nil, hardFloor, maxPrimaryShare)
	return selectRatioCandidateWithEvaluator(raw, current, minimum, maximum, precision, evaluate, targetMargins...)
}

func selectModelSafeRatioCandidate(raw, current, minimum, maximum float64, precision int, routes []simulator.Route, routesByModel map[string][]simulator.Route, hardFloor, maxPrimaryShare, targetMargin float64) (float64, []simulator.Result) {
	evaluate := modelSafeRatioEvaluator(routes, routesByModel, hardFloor, maxPrimaryShare)
	return selectRatioCandidateWithEvaluator(raw, current, minimum, maximum, precision, evaluate, targetMargin)
}

// Normal pricing and floor repairs require all scenarios for both the
// aggregate routes and each model. Only aggregate results go into the plan here.
func modelSafeRatioEvaluator(routes []simulator.Route, routesByModel map[string][]simulator.Route, hardFloor, maxPrimaryShare float64) ratioEvaluator {
	return func(ratio float64) ([]simulator.Result, bool) {
		results := simulator.Evaluate(routes, ratio, hardFloor, maxPrimaryShare)
		if !scenarioResultsPassed(results) {
			return results, false
		}
		for _, modelRoutes := range routesByModel {
			if !scenarioResultsPassed(simulator.Evaluate(modelRoutes, ratio, hardFloor, maxPrimaryShare)) {
				return results, false
			}
		}
		return results, true
	}
}

func selectRatioCandidateWithEvaluator(raw, current, minimum, maximum float64, precision int, evaluate func(float64) ([]simulator.Result, bool), targetMargins ...float64) (float64, []simulator.Result) {
	targeted := len(targetMargins) > 0 && !math.IsNaN(targetMargins[0]) && !math.IsInf(targetMargins[0], 0)
	if math.Abs(raw-current) < 1e-9 || (!targeted && ratioEqualAtPrecision(raw, current, precision)) {
		results, _ := evaluate(current)
		return current, results
	}
	candidates := optimizer.RatioGridCandidates(raw, current, minimum, maximum, precision)
	if targeted {
		if ratioEqualAtPrecision(raw, current, precision) {
			candidates = append([]float64{current}, candidates...)
		}
		if best, ok := selectTargetRatio(candidates, raw, current, targetMargins[0], evaluate); ok {
			return best.ratio, best.results
		}
	} else {
		for _, candidate := range candidates {
			results, passed := evaluate(candidate)
			if passed {
				return candidate, results
			}
		}
	}
	return searchPassingRatio(raw, current, minimum, maximum, precision, evaluate)
}

type scoredRatio struct {
	ratio    float64
	results  []simulator.Result
	distance float64
}

// If every viable margin is above target, chasing the closest margin can
// repeatedly select the deepest cut. Prefer the smallest move in that case.
func selectTargetRatio(candidates []float64, raw, current, target float64, evaluate ratioEvaluator) (scoredRatio, bool) {
	pool := make([]scoredRatio, 0, len(candidates))
	achievable := false
	for _, candidate := range candidates {
		results, passed := evaluate(candidate)
		if !passed || len(results) == 0 || results[0].Margin == nil {
			continue
		}
		margin := *results[0].Margin
		if margin <= target+1e-12 {
			achievable = true
		}
		pool = append(pool, scoredRatio{ratio: candidate, results: results, distance: math.Abs(margin - target)})
	}
	if len(pool) == 0 {
		return scoredRatio{}, false
	}
	best := pool[0]
	for _, item := range pool[1:] {
		if !achievable {
			if math.Abs(item.ratio-current) < math.Abs(best.ratio-current)-1e-12 {
				best = item
			}
			continue
		}
		if item.distance < best.distance-1e-12 ||
			(math.Abs(item.distance-best.distance) <= 1e-12 && math.Abs(item.ratio-raw) < math.Abs(best.ratio-raw)-1e-12) {
			best = item
		}
	}
	return best, true
}

// If both adjacent grid points fail, find the lowest passing price at or
// above raw, remaining strictly on the requested side of current.
func searchPassingRatio(raw, current, minimum, maximum float64, precision int, evaluate ratioEvaluator) (float64, []simulator.Result) {
	precision = optimizer.NormalizeRatioPrecision(precision)
	scale := math.Pow10(precision)
	low := int64(math.Ceil(raw*scale - 1e-9))
	minimumGrid := int64(math.Ceil(minimum*scale - 1e-9))
	maximumGrid := int64(math.Floor(maximum*scale + 1e-9))
	if low < minimumGrid {
		low = minimumGrid
	}
	if raw > current {
		firstRaise := int64(math.Floor(current*scale+1e-9)) + 1
		if low < firstRaise {
			low = firstRaise
		}
	} else {
		lastLower := int64(math.Ceil(current*scale-1e-9)) - 1
		if maximumGrid > lastLower {
			maximumGrid = lastLower
		}
	}

	high := maximumGrid
	var selectedResults []simulator.Result
	for low <= high {
		middle := low + (high-low)/2
		candidate := float64(middle) / scale
		results, passed := evaluate(candidate)
		if passed {
			selectedResults = results
			high = middle - 1
		} else {
			low = middle + 1
		}
	}
	if selectedResults != nil {
		return float64(low) / scale, selectedResults
	}
	results, _ := evaluate(current)
	return current, results
}

func scenarioResultsPassed(results []simulator.Result) bool {
	for _, result := range results {
		if !result.Passed {
			return false
		}
	}
	return true
}

// A fixed absolute tolerance can hide a failing shock scenario at low prices.
// Allow only floating-point roundoff relative to the target, well below the
// simulator's margin tolerance. Apply this to both repairs and rollbacks.
func matchesFloorRatio(actual, target float64) bool {
	return math.Abs(actual-target) <= 1e-14*math.Abs(target)
}

func ratioEqualAtPrecision(left, right float64, precision int) bool {
	precision = optimizer.NormalizeRatioPrecision(precision)
	return math.Abs(left-right) < 0.5/math.Pow10(precision)
}

// ceilToPrecision 把下界向上取整到可表示的倍率精度。必须向上取整：
// 向下取整会让价格落在成本底线之下，正是要避免的方向。
func ceilToPrecision(value float64, precision int) float64 {
	if value <= 0 {
		return 0
	}
	precision = optimizer.NormalizeRatioPrecision(precision)
	scale := math.Pow10(precision)
	nearest := math.Round(value*scale) / scale
	if matchesFloorRatio(value, nearest) {
		return nearest
	}
	return math.Ceil(value*scale) / scale
}

// costFloorRaise 在“当前价格低于成本底线”时，求把价格拉回底线的最小
// 可表示值，并同时满足模型级场景门禁。
//
// 优先取差值最小（即涨价最保守）的候选；只有在底层场景允许时才会采用
// 更高的价格。这样既恢复了不变量，又不会借机过度涨价。
func costFloorRaise(routes []simulator.Route, routesByModel map[string][]simulator.Route, floorRatio float64, precision int, hardFloor, maxPrimaryShare float64) (float64, []simulator.Result) {
	scale := math.Pow10(optimizer.NormalizeRatioPrecision(precision))
	passes := modelSafeRatioEvaluator(routes, routesByModel, hardFloor, maxPrimaryShare)
	// 从底线起向上逐格搜索，找到第一个通过全部场景的价格。网格有界，
	// 因此不会无限扩张。
	start := int64(math.Round(ceilToPrecision(floorRatio, precision) * scale))
	for step := int64(0); step <= 64; step++ {
		candidate := float64(start+step) / scale
		if results, ok := passes(candidate); ok {
			return candidate, results
		}
	}
	// 所有邻近网格都无法通过场景门禁时，仍然返回底线价格：此时保持
	// 低于成本是更坏的选择，并交由上层门禁标记为需人工确认。
	results := simulator.Evaluate(routes, float64(start)/scale, hardFloor, maxPrimaryShare)
	return float64(start) / scale, results
}

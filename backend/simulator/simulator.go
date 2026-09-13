package simulator

import "math"

type Route struct {
	ChannelID int64
	Share     float64
	CostBase  float64
}

type Result struct {
	Code    string         `json:"code"`
	Revenue float64        `json:"revenue"`
	Cost    float64        `json:"cost"`
	Margin  *float64       `json:"margin,omitempty"`
	Passed  bool           `json:"passed"`
	Detail  map[string]any `json:"detail"`
}

func Evaluate(routes []Route, ratio, floor, maxPrimaryShare float64) []Result {
	normal := calculate("normal", routes, ratio, 1, floor, map[string]any{"price_ratio": ratio})
	shock := calculate("upstream_rate_shock", routes, ratio, ShockCostMultiplier, floor, map[string]any{"cost_multiplier": ShockCostMultiplier})
	concentrationRoutes := concentrated(routes, maxPrimaryShare)
	concentration := calculate("channel_concentration", concentrationRoutes, ratio, 1, floor, map[string]any{"max_share": maxPrimaryShare})
	return []Result{normal, shock, concentration}
}

// ShockCostMultiplier 是“上游倍率冲击”场景的成本倍数。定价下界与场景
// 评估共用同一个常量，避免两处漂移。
const ShockCostMultiplier = 1.05

func routeCost(routes []Route, costMultiplier float64) float64 {
	cost := 0.0
	for _, route := range routes {
		cost += route.Share * route.CostBase * costMultiplier
	}
	return cost
}

// WorstCaseCost 返回所有压力场景中最高的路线成本。定价下界必须按最坏
// 场景计算，否则一次上游涨价就会把价格击穿硬底线。
func WorstCaseCost(routes []Route, maxPrimaryShare float64) float64 {
	worst := routeCost(routes, 1)
	if shock := routeCost(routes, ShockCostMultiplier); shock > worst {
		worst = shock
	}
	if concentration := routeCost(concentrated(routes, maxPrimaryShare), 1); concentration > worst {
		worst = concentration
	}
	return worst
}

// RatioFloor 返回“最坏场景下利润率仍不低于 floor”的最低价格倍率。
// 它把“售价不得低于成本”这一不变量表达成算术后界，而不是一个可以被
// 跳过的校验：低于该值的候选解在搜索域里根本不存在。
//
// 注意它使用的是加权成本基准，因此当成本基准被低估时该下界同样会被
// 低估——所以调用方必须配合成本基准门禁（见 strategy 包的 CostBasis）。
func RatioFloor(routes []Route, floor, maxPrimaryShare float64) float64 {
	if floor >= 1 {
		// floor 取 1 时下界发散；钳制到“几乎不留利润”，避免产生 +Inf 价格。
		floor = 1 - 1e-6
	}
	if floor < 0 {
		floor = 0
	}
	worst := WorstCaseCost(routes, maxPrimaryShare)
	if worst <= 0 {
		return 0
	}
	return worst / (1 - floor)
}

func calculate(code string, routes []Route, ratio, costMultiplier, floor float64, detail map[string]any) Result {
	revenue := ratio
	cost := routeCost(routes, costMultiplier)
	result := Result{Code: code, Revenue: revenue, Cost: cost, Passed: false, Detail: detail}
	if revenue > 0 {
		margin := (revenue - cost) / revenue
		result.Margin = &margin
		result.Passed = margin+1e-12 >= floor
	}
	return result
}

func concentrated(routes []Route, maxShare float64) []Route {
	if len(routes) < 2 || maxShare <= 0 || maxShare >= 1 {
		return append([]Route(nil), routes...)
	}
	worst := 0
	for i := range routes {
		if routes[i].CostBase > routes[worst].CostBase {
			worst = i
		}
	}
	out := append([]Route(nil), routes...)
	remaining := 1 - maxShare
	otherTotal := 0.0
	for i, route := range routes {
		if i != worst {
			otherTotal += route.Share
		}
	}
	for i := range out {
		if i == worst {
			out[i].Share = maxShare
		} else if otherTotal > 0 {
			out[i].Share = remaining * routes[i].Share / otherTotal
		}
	}
	return out
}

func WorstMargin(results []Result) *float64 {
	var worst *float64
	for _, result := range results {
		if result.Margin == nil {
			continue
		}
		if worst == nil || *result.Margin < *worst {
			value := *result.Margin
			worst = &value
		}
	}
	return worst
}

func AlmostEqual(left, right float64) bool { return math.Abs(left-right) < 1e-9 }

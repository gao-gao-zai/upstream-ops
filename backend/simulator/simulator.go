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
	shock := calculate("upstream_rate_shock", routes, ratio, 1.05, floor, map[string]any{"cost_multiplier": 1.05})
	concentrationRoutes := concentrated(routes, maxPrimaryShare)
	concentration := calculate("channel_concentration", concentrationRoutes, ratio, 1, floor, map[string]any{"max_share": maxPrimaryShare})
	return []Result{normal, shock, concentration}
}

func calculate(code string, routes []Route, ratio, costMultiplier, floor float64, detail map[string]any) Result {
	revenue := ratio
	cost := 0.0
	for _, route := range routes {
		cost += route.Share * route.CostBase * costMultiplier
	}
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

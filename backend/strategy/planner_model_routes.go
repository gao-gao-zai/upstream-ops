package strategy

import (
	"strings"

	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
)

func modelAwareRoutes(selected []candidateInfo, weights map[int64]int, facts []storage.MarginFact, required map[string]struct{}) ([]simulator.Route, []map[string]any, map[string][]simulator.Route) {
	if len(required) == 0 {
		return weightedChannelRoutes(selected, weights), []map[string]any{}, map[string][]simulator.Route{}
	}
	demand, totalDemand := modelDemand(facts, required)
	routes := []simulator.Route{}
	views := make([]map[string]any, 0, len(required))
	routesByModel := make(map[string][]simulator.Route, len(required))
	for _, model := range sortedModelKeys(required) {
		supporters, managedByNewAPI := modelSupporters(selected, model)
		totalWeight := routeWeightTotal(supporters, weights)
		demandShare := demand[model] / totalDemand
		channelViews := make([]map[string]any, 0, len(supporters))
		for _, candidate := range supporters {
			conditionalShare := routeShare(weights[candidate.channel.ID], totalWeight)
			costBase := candidate.modelCostBases[model]
			if costBase <= 0 {
				costBase = candidate.costBase
			}
			modelConfidence := candidate.modelConfidences[model]
			if modelConfidence == "" {
				modelConfidence = candidate.confidence
			}
			modelRoute := simulator.Route{ChannelID: candidate.channel.ID, Share: conditionalShare, CostBase: costBase}
			routesByModel[model] = append(routesByModel[model], modelRoute)
			routes = append(routes, simulator.Route{ChannelID: candidate.channel.ID, Share: demandShare * conditionalShare, CostBase: costBase})
			channelViews = append(channelViews, map[string]any{
				"id": candidate.channel.ID, "name": candidate.channel.Name,
				"share": conditionalShare, "cost_base": costBase, "confidence": modelConfidence,
			})
		}
		views = append(views, map[string]any{
			"model": model, "demand_share": demandShare,
			"managed_by_newapi": managedByNewAPI, "channels": channelViews,
		})
	}
	return routes, views, routesByModel
}

func modelDemand(facts []storage.MarginFact, required map[string]struct{}) (map[string]float64, float64) {
	demand := map[string]float64{}
	for _, fact := range facts {
		model := strings.TrimSpace(fact.ModelName)
		if _, ok := required[model]; !ok {
			continue
		}
		value := fact.Revenue
		if value <= 0 {
			value = fact.ExpectedRevenue
		}
		if value > 0 {
			demand[model] += value
		}
	}
	totalDemand := 0.0
	for model := range required {
		totalDemand += demand[model]
	}
	if totalDemand <= 0 {
		for model := range required {
			demand[model] = 1
		}
		totalDemand = float64(len(required))
	}
	return demand, totalDemand
}

// 未声明支持该模型时由 NewAPI 托管，模拟时仍按全部入选渠道的权重分配。
func modelSupporters(selected []candidateInfo, model string) ([]candidateInfo, bool) {
	var supporters []candidateInfo
	for _, candidate := range selected {
		if _, ok := candidate.supportedModels[model]; ok {
			supporters = append(supporters, candidate)
		}
	}
	if len(supporters) == 0 {
		return selected, true
	}
	return supporters, false
}

func weightedChannelRoutes(selected []candidateInfo, weights map[int64]int) []simulator.Route {
	total := routeWeightTotal(selected, weights)
	routes := make([]simulator.Route, 0, len(selected))
	for _, candidate := range selected {
		share := routeShare(weights[candidate.channel.ID], total)
		routes = append(routes, simulator.Route{ChannelID: candidate.channel.ID, Share: share, CostBase: candidate.costBase})
	}
	return routes
}

func routeWeightTotal(candidates []candidateInfo, weights map[int64]int) float64 {
	total := 0.0
	for _, candidate := range candidates {
		total += float64(weights[candidate.channel.ID] + 10)
	}
	return total
}

func routeShare(weight int, total float64) float64 {
	if total > 0 {
		return float64(weight+10) / total
	}
	return 0
}

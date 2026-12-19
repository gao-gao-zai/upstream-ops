package strategy

import (
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/bejix/upstream-ops/backend/downstream"
)

// 被忽略或排除的模型不参与成本置信度门禁、覆盖选择和权重计算。
func (models channelModelPolicy) supportedModels(channel downstream.RemoteChannel, required map[string]struct{}) map[string]struct{} {
	if models.ignoreAll {
		return map[string]struct{}{}
	}
	supported := supportedRequiredModels(channel, required)
	for model := range models.exclusions[channel.ID] {
		delete(supported, model)
	}
	return supported
}

func supportedRequiredModels(channel downstream.RemoteChannel, required map[string]struct{}) map[string]struct{} {
	supported := map[string]struct{}{}
	models := parseModels(channel.Models)
	for model := range required {
		if _, ok := models[model]; ok {
			supported[model] = struct{}{}
		}
	}
	return supported
}

// strategyModelExclusionSets 把策略配置的渠道模型排除表转换为
// 渠道 ID → 被排除模型集合 的索引。键为渠道 ID 的字符串形式。
func strategyModelExclusionSets(values map[string][]string) map[int64]map[string]struct{} {
	if len(values) == 0 {
		return nil
	}
	sets := make(map[int64]map[string]struct{}, len(values))
	for rawChannel, models := range values {
		channelID, err := strconv.ParseInt(strings.TrimSpace(rawChannel), 10, 64)
		if err != nil || channelID <= 0 {
			continue
		}
		for _, model := range models {
			model = strings.TrimSpace(model)
			if model == "" {
				continue
			}
			if sets[channelID] == nil {
				sets[channelID] = map[string]struct{}{}
			}
			sets[channelID][model] = struct{}{}
		}
	}
	return sets
}

func cloneModelSet(models map[string]struct{}) map[string]struct{} {
	out := make(map[string]struct{}, len(models))
	for model := range models {
		out[model] = struct{}{}
	}
	return out
}

func removeCoveredModels(missing, supported map[string]struct{}) {
	for model := range supported {
		delete(missing, model)
	}
}

func missingModelCoverage(candidates []candidateInfo, required map[string]struct{}) []string {
	missing := cloneModelSet(required)
	for _, candidate := range candidates {
		removeCoveredModels(missing, candidate.supportedModels)
	}
	return sortedModelKeys(missing)
}

func sortedModelKeys(models map[string]struct{}) []string {
	out := make([]string, 0, len(models))
	for model := range models {
		out = append(out, model)
	}
	sort.Strings(out)
	return out
}

func selectCoveringCandidates(candidates []candidateInfo, required map[string]struct{}, minimumCount int, enforceCoverage bool) []candidateInfo {
	selected := make([]candidateInfo, 0, len(candidates))
	selectedIDs := map[int64]struct{}{}
	uncovered := cloneModelSet(required)
	// 优先覆盖需求模型，即使这会选出多于 minimumCount 的渠道。
	for enforceCoverage && len(uncovered) > 0 {
		best := bestCoverageIndex(candidates, selectedIDs, uncovered)
		if best < 0 {
			break
		}
		candidate := candidates[best]
		selected = append(selected, candidate)
		selectedIDs[candidate.channel.ID] = struct{}{}
		removeCoveredModels(uncovered, candidate.supportedModels)
	}

	// 不强制覆盖或仍有缺口时，同样按原排序规则补足最少渠道数。
	remaining := append([]candidateInfo(nil), candidates...)
	sort.SliceStable(remaining, func(i, j int) bool {
		return betterCoverageCandidate(remaining[i], remaining[j], 0, 0)
	})
	for _, candidate := range remaining {
		if len(selected) >= minimumCount {
			break
		}
		if _, ok := selectedIDs[candidate.channel.ID]; ok {
			continue
		}
		selected = append(selected, candidate)
		selectedIDs[candidate.channel.ID] = struct{}{}
	}
	return selected
}

func bestCoverageIndex(candidates []candidateInfo, selectedIDs map[int64]struct{}, uncovered map[string]struct{}) int {
	best := -1
	bestCoverage := 0
	for index, candidate := range candidates {
		if _, ok := selectedIDs[candidate.channel.ID]; ok {
			continue
		}
		coverage := 0
		for model := range candidate.supportedModels {
			if _, ok := uncovered[model]; ok {
				coverage++
			}
		}
		if coverage == 0 {
			continue
		}
		if best < 0 || betterCoverageCandidate(candidate, candidates[best], coverage, bestCoverage) {
			best, bestCoverage = index, coverage
		}
	}
	return best
}

func betterCoverageCandidate(left, right candidateInfo, leftCoverage, rightCoverage int) bool {
	if left.healthRank != right.healthRank {
		return left.healthRank > right.healthRank
	}
	if leftCoverage != rightCoverage {
		return leftCoverage > rightCoverage
	}
	if math.Abs(left.costRate-right.costRate) >= 1e-9 {
		return left.costRate < right.costRate
	}
	if left.currentPrimary != right.currentPrimary {
		return left.currentPrimary
	}
	return left.channel.ID < right.channel.ID
}

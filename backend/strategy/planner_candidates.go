package strategy

import (
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

func (s *Service) candidatesForGroup(group string, currentRatio float64, maxPriority int, requiredModels map[string]struct{}, channels []downstream.RemoteChannel, facts []storage.MarginFact, healthSignals map[int64]channelHealth, models channelModelPolicy, now time.Time) ([]candidateInfo, int) {
	result := s.candidateResultForGroup(group, currentRatio, maxPriority, requiredModels, channels, facts, healthSignals, models, now)
	return result.candidates, result.healthExcluded
}

func (s *Service) candidateResultForGroup(group string, currentRatio float64, maxPriority int, requiredModels map[string]struct{}, channels []downstream.RemoteChannel, facts []storage.MarginFact, healthSignals map[int64]channelHealth, models channelModelPolicy, now time.Time) groupCandidateResult {
	return contractLookup(s.currentChannelCostBase).candidateResultForGroup(group, currentRatio, maxPriority, requiredModels, channels, facts, healthSignals, models, now)
}

func (s contractLookup) candidateResultForGroup(group string, currentRatio float64, maxPriority int, requiredModels map[string]struct{}, channels []downstream.RemoteChannel, facts []storage.MarginFact, healthSignals map[int64]channelHealth, models channelModelPolicy, now time.Time) groupCandidateResult {
	indexed := indexCandidateFacts(facts)
	result := groupCandidateResult{}
	// 分别在绑定、成本和健康筛选后记录缺口，以便区分模型未声明和渠道不可用。
	capabilityMissing := cloneModelSet(requiredModels)
	staticMissing := cloneModelSet(requiredModels)
	base := []candidateInfo{}
	for _, channel := range channels {
		if !contains(channel.Groups, group) {
			continue
		}
		signal := channelHealthSignal(healthSignals, channel.ID)
		observed := signal.state
		if healthSignals == nil {
			observed = storage.HealthStateUnknown
		}
		if channel.Status != 1 {
			result.shadow.add(channel, observed, "disabled", CostBasis{})
			continue
		}
		result.enabledChannels++
		if channel.Binding == nil {
			result.shadow.add(channel, observed, "unbound", CostBasis{})
			continue
		}
		result.boundChannels++
		supported := models.supportedModels(channel, requiredModels)
		removeCoveredModels(capabilityMissing, supported)

		candidate, ok := s.costedCandidate(channel, currentRatio, maxPriority, supported, indexed, now)
		if !ok {
			result.shadow.add(channel, observed, "missing_cost", CostBasis{})
			continue
		}
		result.costedChannels++
		removeCoveredModels(staticMissing, supported)
		if !candidate.applyHealth(signal) {
			result.shadow.add(channel, observed, "health_excluded", candidate.costBasis)
			result.healthExcluded++
			continue
		}
		result.shadow.add(channel, observed, "candidate", candidate.costBasis)
		base = append(base, candidate)
	}
	result.candidates = eligibleCandidates(base)
	result.shadow.finalize(result.candidates)
	result.capabilityMissingModels = sortedModelKeys(capabilityMissing)
	result.staticMissingModels = sortedModelKeys(staticMissing)
	result.eligibleMissingModels = missingModelCoverage(result.candidates, requiredModels)
	return result
}

type candidateFacts struct {
	byChannel      map[int64][]storage.MarginFact
	byChannelModel map[int64]map[string][]storage.MarginFact
}

func indexCandidateFacts(facts []storage.MarginFact) candidateFacts {
	indexed := candidateFacts{
		byChannel:      map[int64][]storage.MarginFact{},
		byChannelModel: map[int64]map[string][]storage.MarginFact{},
	}
	for _, fact := range facts {
		id := fact.DownstreamChannelID
		indexed.byChannel[id] = append(indexed.byChannel[id], fact)
		model := strings.TrimSpace(fact.ModelName)
		if model == "" {
			continue
		}
		if indexed.byChannelModel[id] == nil {
			indexed.byChannelModel[id] = map[string][]storage.MarginFact{}
		}
		indexed.byChannelModel[id][model] = append(indexed.byChannelModel[id][model], fact)
	}
	return indexed
}

func (s contractLookup) costedCandidate(channel downstream.RemoteChannel, currentRatio float64, maxPriority int, supported map[string]struct{}, facts candidateFacts, now time.Time) (candidateInfo, bool) {
	basis, ok := s.channelCostBasisAt(channel, currentRatio, facts.byChannel[channel.ID], now)
	if !ok || basis.Value <= 0 {
		return candidateInfo{}, false
	}
	candidate := candidateInfo{
		channel: channel, costRate: basis.Value / currentRatio, costBase: basis.Value, costBasis: basis,
		supportedModels: supported, modelCostBases: map[string]float64{}, modelConfidences: map[string]string{},
		confidence: basis.Confidence, currentPrimary: channel.Priority == maxPriority,
	}
	for model := range supported {
		modelBasis, ok := s.channelCostBasisAt(channel, currentRatio, facts.byChannelModel[channel.ID][model], now)
		if !ok || modelBasis.Value <= 0 {
			modelBasis = basis
		}
		candidate.modelCostBases[model] = modelBasis.Value
		candidate.modelConfidences[model] = modelBasis.Confidence
	}
	return candidate, true
}

// applyHealth 只判定单个渠道。未知和半开状态还需结合组内其他渠道判断。
func (candidate *candidateInfo) applyHealth(signal channelHealth) bool {
	candidate.healthState, candidate.healthReason = signal.state, signal.reason
	switch signal.state {
	case storage.HealthStateHealthy:
		candidate.healthRank, candidate.healthWeight, candidate.healthRisk, candidate.healthAuto = 3, 1, 1, true
	case storage.HealthStateDegraded:
		candidate.healthRank, candidate.healthWeight, candidate.healthRisk, candidate.healthAuto = 2, 0.35, 3, false
		candidate.healthMaxShare = 0.35
	case storage.HealthStateHalfOpen:
		candidate.healthRank, candidate.healthWeight, candidate.healthRisk, candidate.healthAuto = 1, 0.15, 3, false
		candidate.healthMaxShare = 0.20
	case storage.HealthStateUnknown:
		candidate.healthRank, candidate.healthWeight, candidate.healthRisk, candidate.healthAuto = 0, 0.05, 3, false
		candidate.healthMaxShare = 0.10
		candidate.healthBlocked = "存在健康状态未知渠道，策略需要人工确认"
	default:
		return false
	}
	return true
}

func eligibleCandidates(base []candidateInfo) []candidateInfo {
	var eligible []candidateInfo
	hasStable := false
	hasHalfOpen := false
	stableModels := map[string]struct{}{}
	for _, candidate := range base {
		switch candidate.healthState {
		case storage.HealthStateHealthy, storage.HealthStateDegraded:
			hasStable = true
			for model := range candidate.supportedModels {
				stableModels[model] = struct{}{}
			}
		case storage.HealthStateHalfOpen:
			hasHalfOpen = true
		}
	}
	for _, candidate := range base {
		if candidate.healthState == storage.HealthStateUnknown && hasStable && !coversModelOutside(candidate, stableModels) {
			continue
		}
		if candidate.healthState == storage.HealthStateHalfOpen && !hasStable {
			continue
		}
		eligible = append(eligible, candidate)
	}
	if len(eligible) == 0 && !hasStable && !hasHalfOpen {
		eligible = base
	}
	return eligible
}

func coversModelOutside(candidate candidateInfo, covered map[string]struct{}) bool {
	for model := range candidate.supportedModels {
		if _, ok := covered[model]; !ok {
			return true
		}
	}
	return false
}

func candidateBlockedReason(result groupCandidateResult) (string, string) {
	switch {
	case result.enabledChannels == 0:
		return "no_enabled_candidate", "分组内没有启用渠道"
	case result.boundChannels == 0:
		return "no_bound_candidate", "启用渠道均未绑定有效上游 Key"
	case result.costedChannels == 0:
		return "no_cost_candidate", "启用且已绑定的渠道均缺少可用成本数据"
	case result.healthExcluded > 0:
		return "no_healthy_candidate", "健康状态不允许任何渠道参与自动策略"
	default:
		return "no_cost_candidate", "没有可用于规划的渠道"
	}
}

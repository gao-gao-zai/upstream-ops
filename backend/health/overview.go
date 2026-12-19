package health

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

func (w *overviewWindow) overview(ctx context.Context, start, end time.Time, consumption ProbeConsumptionOverview) (*Overview, error) {
	result := &Overview{Start: start, End: end, ProbeConsumption: consumption}
	groups := make(overviewGroups)
	overall := make([]storage.HealthObservation, 0, w.rowCount)
	actualRequests := make([]storage.HealthObservation, 0, w.rowCount)
	for _, target := range w.targets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		channel, downstream := w.channel(target)
		channel.DownstreamGroups = healthGroupNames(target)
		channel.Reason = w.snapshots[target.ID].Reason
		policy := target.EffectiveThresholds
		storage.NormalizeHealthThresholdPolicy(&policy)
		rows := w.byTarget[target.ID]
		preferred := preferredWithDownstream(rows, downstream, policy)
		relevant, ignored, clientErrors := partitionHealthObservations(preferred, policy)
		channel.Metrics = summarizeRelevant(relevant)
		channel.Metrics.IgnoredErrorCount = ignored
		channel.Metrics.ClientErrorCount = clientErrors
		for _, row := range downstream {
			if !row.Success && row.UpstreamRecordID > 0 {
				channel.DownstreamFailureMatched++
			}
		}
		result.Channels = append(result.Channels, channel)
		if target.RetiredAt != nil {
			continue
		}
		// Business traffic remains visible with monitoring manually disabled.
		actualRequests = append(actualRequests, downstream...)
		groups.addChannel(&channel, downstream, rows, policy)
		if target.Enabled {
			overall = append(overall, relevant...)
			switch channel.State {
			case storage.HealthStateHealthy:
				result.Summary.Healthy++
			case storage.HealthStateDegraded:
				result.Summary.Degraded++
			case storage.HealthStateOpen:
				result.Summary.Open++
			case storage.HealthStateHalfOpen:
				result.Summary.HalfOpen++
			case storage.HealthStateManualOff:
				result.Summary.ManualOff++
			default:
				result.Summary.Unknown++
			}
		}
	}
	for _, group := range groups {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// A historical request group may have no current channel.
		if group.ChannelCount > 0 {
			result.Groups = append(result.Groups, group.finish(start, end, w.settings.Thresholds))
		}
	}
	sort.Slice(result.Groups, func(i, j int) bool {
		return result.Groups[i].Name < result.Groups[j].Name
	})
	actual := summarizeRelevant(actualRequests)
	result.Summary.RequestCount = actual.RequestCount
	result.Summary.UnknownCount = actual.UnknownCount
	result.Summary.IgnoredCount = actual.IgnoredErrorCount
	result.Summary.Availability = actual.Availability
	result.Trend = buildTrend(overall, start, end)
	result.TotalAvailabilityTrend = buildTrend(actualRequests, start, end)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

type overviewGroup struct {
	GroupOverview
	requests     []storage.HealthObservation
	observations []storage.HealthObservation
	ignored      int
	clientErrors int
}

type overviewGroups map[string]*overviewGroup

func (groups overviewGroups) get(name string) *overviewGroup {
	if group := groups[name]; group != nil {
		return group
	}
	group := &overviewGroup{GroupOverview: GroupOverview{Key: healthGroupKey(name), Name: name, State: storage.HealthStateUnknown}}
	groups[name] = group
	return group
}

// Older observations lack the actual request group. Preserve their attribution
// to every configured group on the channel.
func requestGroupNames(row *storage.HealthObservation, fallback []string) []string {
	if name := strings.TrimSpace(row.DownstreamGroup); name != "" {
		return []string{name}
	}
	return fallback
}

func (groups overviewGroups) addChannel(channel *ChannelOverview, downstream, rows []storage.HealthObservation, policy storage.HealthThresholdPolicy) {
	target := &channel.Target
	for _, name := range channel.DownstreamGroups {
		group := groups.get(name)
		if group.ChannelCount == 0 {
			group.PollIntervalMinSeconds = target.PollIntervalSeconds
			group.PollIntervalMaxSeconds = target.PollIntervalSeconds
		}
		group.ChannelCount++
		if target.PollIntervalSeconds > 0 {
			if group.PollIntervalMinSeconds == 0 || target.PollIntervalSeconds < group.PollIntervalMinSeconds {
				group.PollIntervalMinSeconds = target.PollIntervalSeconds
			}
			if target.PollIntervalSeconds > group.PollIntervalMaxSeconds {
				group.PollIntervalMaxSeconds = target.PollIntervalSeconds
			}
		}
		switch channel.State {
		case storage.HealthStateHealthy:
			group.Healthy++
		case storage.HealthStateDegraded:
			group.Degraded++
		case storage.HealthStateOpen:
			group.Open++
		case storage.HealthStateHalfOpen:
			group.HalfOpen++
		case storage.HealthStateManualOff:
			group.ManualOff++
		default:
			group.Unknown++
		}
		if target.Enabled {
			group.EnabledChannelCount++
		}
	}
	for _, row := range downstream {
		for _, name := range requestGroupNames(&row, channel.DownstreamGroups) {
			group := groups.get(name)
			group.requests = append(group.requests, row)
		}
	}
	if !target.Enabled {
		return
	}
	// Keep the original evidence order for equal timestamps in state evaluation.
	for _, row := range rows {
		if row.Source != "downstream" {
			continue
		}
		relevant := healthRelevantObservation(row, policy)
		for _, name := range requestGroupNames(&row, channel.DownstreamGroups) {
			group := groups.get(name)
			if relevant {
				group.observations = append(group.observations, row)
			} else {
				group.ignored++
				if observationFailureOrigin(row) == "downstream_client" {
					group.clientErrors++
				}
			}
		}
	}
}

func (group *overviewGroup) finish(start, end time.Time, policy storage.HealthThresholdPolicy) GroupOverview {
	group.Metrics = summarizeRelevant(group.observations)
	group.RequestMetrics = summarizeRelevant(group.requests)
	group.Metrics.IgnoredErrorCount = group.ignored
	group.Metrics.ClientErrorCount = group.clientErrors
	group.Trend = buildTrend(group.requests, start, end)
	for _, row := range group.observations {
		if group.ObservedAt == nil || group.ObservedAt.Before(row.StartedAt) {
			observedAt := row.StartedAt
			group.ObservedAt = &observedAt
		}
	}
	group.State, group.Reason = aggregateGroupState(&group.GroupOverview, group.observations, end, policy)
	return group.GroupOverview
}

func healthGroupKey(name string) string {
	return "downstream:" + name
}

func healthGroupNames(target storage.HealthTarget) []string {
	groups := storage.HealthTargetGroups(target)
	if len(groups) > 0 {
		return groups
	}
	return []string{"未分组"}
}

func aggregateGroupState(
	group *GroupOverview,
	rows []storage.HealthObservation,
	evaluatedAt time.Time,
	policy storage.HealthThresholdPolicy,
) (storage.HealthState, string) {
	if group.EnabledChannelCount == 0 {
		return storage.HealthStateManualOff, "组内没有启用监控的渠道"
	}
	storage.NormalizeHealthThresholdPolicy(&policy)
	sorted := append([]storage.HealthObservation(nil), rows...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].StartedAt.Before(sorted[j].StartedAt) })
	evalStart := evaluatedAt.Add(-time.Duration(policy.EvaluationWindowSeconds) * time.Second)
	evalRows := observationsSince(sorted, evalStart)
	metrics := summarizeRelevant(evalRows)
	var observedAt *time.Time
	if len(evalRows) > 0 {
		latest := evalRows[len(evalRows)-1].StartedAt
		observedAt = &latest
	}
	decision := rawHealthDecision(evalRows, metrics, observedAt, evaluatedAt, policy)
	if decision.state == storage.HealthStateUnknown && len(evalRows) > 0 && metrics.FailureCount > 0 && metrics.SuccessCount == 0 &&
		group.Healthy+group.Degraded+group.Open+group.HalfOpen > 0 {
		return storage.HealthStateDegraded, "出现失败样本，等待分组故障阈值确认"
	}
	return decision.state, groupStateReason(decision.reason)
}

func groupStateReason(reason string) string {
	switch reason {
	case "暂无下游请求或主动探测数据", "仅有未验证上游数据，缺少主动探测":
		return "暂无该分组的实际请求数据"
	case "仅有失败样本，尚不足以判定渠道健康":
		return "仅有失败样本，尚不足以判定分组健康"
	case "近期请求表现正常":
		return "该分组近期实际请求表现正常"
	default:
		return reason
	}
}

package health

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

type Metrics struct {
	RequestCount             int      `json:"request_count"`
	SuccessCount             int      `json:"success_count"`
	FailureCount             int      `json:"failure_count"`
	UnknownCount             int      `json:"unknown_count"`
	ClientErrorCount         int      `json:"client_error_count"`
	IgnoredErrorCount        int      `json:"ignored_error_count"`
	Availability             *float64 `json:"availability,omitempty"`
	ConservativeAvailability *float64 `json:"conservative_availability,omitempty"`
	TTFTP50MS                *int64   `json:"ttft_p50_ms,omitempty"`
	TTFTP95MS                *int64   `json:"ttft_p95_ms,omitempty"`
	LatencyP50MS             *int64   `json:"latency_p50_ms,omitempty"`
	LatencyP95MS             *int64   `json:"latency_p95_ms,omitempty"`
	OutputTPSP50             *float64 `json:"output_tps_p50,omitempty"`
	OutputTPSP95             *float64 `json:"output_tps_p95,omitempty"`
	PromptTokens             int64    `json:"prompt_tokens"`
	CompletionTokens         int64    `json:"completion_tokens"`
	CacheTokens              int64    `json:"cache_tokens"`
	DownstreamCount          int      `json:"downstream_count"`
	UpstreamCount            int      `json:"upstream_count"`
}

func summarize(observations []storage.HealthObservation) Metrics {
	return summarizeWithPolicy(observations, storage.DefaultHealthThresholdPolicy())
}

func summarizeWithPolicy(observations []storage.HealthObservation, policy storage.HealthThresholdPolicy) Metrics {
	relevant, ignored, clientErrors := partitionHealthObservations(observations, policy)
	metrics := summarizeRelevant(relevant)
	metrics.IgnoredErrorCount = ignored
	metrics.ClientErrorCount = clientErrors
	return metrics
}

func summarizeRelevant(observations []storage.HealthObservation) Metrics {
	metrics := Metrics{}
	ttft := make([]int64, 0, len(observations))
	latency := make([]int64, 0, len(observations))
	outputTPS := make([]float64, 0, len(observations))
	for _, observation := range observations {
		metrics.RequestCount++
		switch {
		case observation.FailureOrigin == "unknown_outcome":
			metrics.UnknownCount++
		case observation.FailureOrigin == "ignored_outcome":
			metrics.IgnoredErrorCount++
		case observation.Success:
			metrics.SuccessCount++
		default:
			metrics.FailureCount++
		}
		if observation.Source == "downstream" {
			metrics.DownstreamCount++
		} else if observation.Source == "upstream" {
			metrics.UpstreamCount++
		}
		if observation.FirstTokenMS != nil {
			ttft = append(ttft, *observation.FirstTokenMS)
		}
		if observation.TotalLatencyMS != nil {
			latency = append(latency, *observation.TotalLatencyMS)
		}
		if observation.OutputTPS != nil {
			outputTPS = append(outputTPS, *observation.OutputTPS)
		}
		if observation.PromptTokens != nil {
			metrics.PromptTokens += *observation.PromptTokens
		}
		if observation.CompletionTokens != nil {
			metrics.CompletionTokens += *observation.CompletionTokens
		}
		if observation.CacheTokens != nil {
			metrics.CacheTokens += *observation.CacheTokens
		}
	}
	known := metrics.SuccessCount + metrics.FailureCount
	if known > 0 {
		value := float64(metrics.SuccessCount) / float64(known)
		metrics.Availability = &value
		metrics.ConservativeAvailability = wilsonLower(metrics.SuccessCount, known)
	}
	metrics.TTFTP50MS = percentileInt64(ttft, 0.50)
	metrics.TTFTP95MS = percentileInt64(ttft, 0.95)
	metrics.LatencyP50MS = percentileInt64(latency, 0.50)
	metrics.LatencyP95MS = percentileInt64(latency, 0.95)
	metrics.OutputTPSP50 = percentileFloat64(outputTPS, 0.50)
	metrics.OutputTPSP95 = percentileFloat64(outputTPS, 0.95)
	return metrics
}

func partitionHealthObservations(
	observations []storage.HealthObservation,
	policy storage.HealthThresholdPolicy,
) ([]storage.HealthObservation, int, int) {
	storage.NormalizeHealthThresholdPolicy(&policy)
	relevant := make([]storage.HealthObservation, 0, len(observations))
	ignored := 0
	clientErrors := 0
	for _, observation := range observations {
		if healthRelevantObservation(observation, policy) {
			relevant = append(relevant, observation)
			continue
		}
		ignored++
		if observation.Source == "downstream" && !observation.Success &&
			observationFailureOrigin(observation) == "downstream_client" {
			clientErrors++
		}
	}
	return relevant, ignored, clientErrors
}

func applyMetrics(snapshot *storage.HealthSnapshot, metrics Metrics) {
	snapshot.Availability = metrics.Availability
	snapshot.ConservativeAvailability = metrics.ConservativeAvailability
	snapshot.RequestCount = metrics.RequestCount
	snapshot.SuccessCount = metrics.SuccessCount
	snapshot.FailureCount = metrics.FailureCount
	snapshot.TTFTP50MS = metrics.TTFTP50MS
	snapshot.TTFTP95MS = metrics.TTFTP95MS
	snapshot.LatencyP50MS = metrics.LatencyP50MS
	snapshot.LatencyP95MS = metrics.LatencyP95MS
	snapshot.OutputTPSP50 = metrics.OutputTPSP50
	snapshot.OutputTPSP95 = metrics.OutputTPSP95
	snapshot.DownstreamCount = metrics.DownstreamCount
	snapshot.UpstreamCount = metrics.UpstreamCount
}

func wilsonLower(successes, total int) *float64 {
	if total == 0 {
		return nil
	}
	const z = 1.96
	n := float64(total)
	p := float64(successes) / n
	denominator := 1 + z*z/n
	center := p + z*z/(2*n)
	margin := z * math.Sqrt((p*(1-p)+z*z/(4*n))/n)
	value := math.Max(0, (center-margin)/denominator)
	return &value
}

func percentileInt64(values []int64, percentile float64) *int64 {
	if len(values) == 0 {
		return nil
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	index := int(math.Ceil(percentile*float64(len(values)))) - 1
	if index < 0 {
		index = 0
	}
	value := values[index]
	return &value
}

func percentileFloat64(values []float64, percentile float64) *float64 {
	if len(values) == 0 {
		return nil
	}
	sort.Float64s(values)
	index := int(math.Ceil(percentile*float64(len(values)))) - 1
	if index < 0 {
		index = 0
	}
	value := values[index]
	return &value
}

type TrendPoint struct {
	Time         time.Time `json:"time"`
	Availability *float64  `json:"availability,omitempty"`
	TTFTP95MS    *int64    `json:"ttft_p95_ms,omitempty"`
	OutputTPSP50 *float64  `json:"output_tps_p50,omitempty"`
	RequestCount int       `json:"request_count"`
}

type ChannelOverview struct {
	MissingFromInventory     bool                 `json:"missing_from_inventory,omitempty"`
	Target                   storage.HealthTarget `json:"target"`
	DownstreamGroups         []string             `json:"downstream_groups"`
	State                    storage.HealthState  `json:"state"`
	Reason                   string               `json:"reason,omitempty"`
	ObservedAt               *time.Time           `json:"observed_at,omitempty"`
	Metrics                  Metrics              `json:"metrics"`
	RequestMetrics           Metrics              `json:"request_metrics"`
	DownstreamFailureMatched int                  `json:"downstream_failure_matched"`
}

type GroupOverview struct {
	MissingConfiguration   bool                `json:"missing_configuration,omitempty"`
	Key                    string              `json:"key"`
	Name                   string              `json:"name"`
	State                  storage.HealthState `json:"state"`
	Reason                 string              `json:"reason,omitempty"`
	ObservedAt             *time.Time          `json:"observed_at,omitempty"`
	ChannelCount           int                 `json:"channel_count"`
	EnabledChannelCount    int                 `json:"enabled_channel_count"`
	Healthy                int                 `json:"healthy"`
	Degraded               int                 `json:"degraded"`
	Open                   int                 `json:"open"`
	HalfOpen               int                 `json:"half_open"`
	Unknown                int                 `json:"unknown"`
	ManualOff              int                 `json:"manual_off"`
	PollIntervalMinSeconds int                 `json:"poll_interval_min_seconds"`
	PollIntervalMaxSeconds int                 `json:"poll_interval_max_seconds"`
	Metrics                Metrics             `json:"metrics"`
	RequestMetrics         Metrics             `json:"request_metrics"`
	Trend                  []TrendPoint        `json:"trend"`
}

type SettingsView struct {
	Defaults   storage.HealthSettings    `json:"defaults"`
	Targets    []SettingsTarget          `json:"targets"`
	ProbePlans []storage.HealthProbePlan `json:"probe_plans"`
	ProbeKeys  []storage.HealthProbeKey  `json:"probe_keys"`
}

type SettingsTarget struct {
	storage.HealthTarget
	DownstreamGroups []string `json:"downstream_groups"`
}

type ThresholdPreviewItem struct {
	TargetID     uint                `json:"target_id"`
	ChannelID    int64               `json:"channel_id"`
	Name         string              `json:"name"`
	BeforeState  storage.HealthState `json:"before_state"`
	AfterState   storage.HealthState `json:"after_state"`
	PendingState storage.HealthState `json:"pending_state,omitempty"`
	Reason       string              `json:"reason"`
}

type ThresholdPreview struct {
	Changed   int                    `json:"changed"`
	Pending   int                    `json:"pending"`
	Healthy   int                    `json:"healthy"`
	Degraded  int                    `json:"degraded"`
	Open      int                    `json:"open"`
	HalfOpen  int                    `json:"half_open"`
	Unknown   int                    `json:"unknown"`
	ManualOff int                    `json:"manual_off"`
	Items     []ThresholdPreviewItem `json:"items"`
}

type OverviewSummary struct {
	Healthy      int      `json:"healthy"`
	Degraded     int      `json:"degraded"`
	Open         int      `json:"open"`
	HalfOpen     int      `json:"half_open"`
	Unknown      int      `json:"unknown"`
	ManualOff    int      `json:"manual_off"`
	RequestCount int      `json:"request_count"`
	UnknownCount int      `json:"unknown_count"`
	IgnoredCount int      `json:"ignored_count"`
	Availability *float64 `json:"availability,omitempty"`
}

type Overview struct {
	InvalidGroups          []GroupOverview          `json:"invalid_groups,omitempty"`
	Start                  time.Time                `json:"start"`
	End                    time.Time                `json:"end"`
	Summary                OverviewSummary          `json:"summary"`
	Groups                 []GroupOverview          `json:"groups"`
	Channels               []ChannelOverview        `json:"channels"`
	Trend                  []TrendPoint             `json:"trend"`
	TotalAvailabilityTrend []TrendPoint             `json:"total_availability_trend"`
	ProbeConsumption       ProbeConsumptionOverview `json:"probe_consumption"`
}

type ProbeConsumption struct {
	RequestCount     int     `json:"request_count"`
	SuccessCount     int     `json:"success_count"`
	UsageRecordCount int     `json:"usage_record_count"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CacheTokens      int64   `json:"cache_tokens"`
	TotalTokens      int64   `json:"total_tokens"`
	ActualCost       float64 `json:"actual_cost"`
}

type ProbePlanConsumption struct {
	ProbePlanID *uint  `json:"probe_plan_id,omitempty"`
	Name        string `json:"name"`
	ProbeConsumption
}

type ProbeConsumptionOverview struct {
	Total                  ProbeConsumption       `json:"total"`
	Plans                  []ProbePlanConsumption `json:"plans"`
	LegacyObservationCount int                    `json:"legacy_observation_count"`
}

func (s *Service) Overview(start, end time.Time) (*Overview, error) {
	return s.OverviewContext(context.Background(), start, end)
}

// ReadScoped creates a request-only reader. Collection/scheduling continues to
// use the original service and repository, with no mutable scope on either.
func (s *Service) ReadScoped(scope storage.NativeReadScope) *Service {
	return &Service{repo: s.repo.WithNativeReadScope(scope), log: s.log}
}

type OpsChannelsOverview struct {
	Channels   []ChannelOverview
	ScanCapped bool
}

// OpsChannels reads only the requested native namespace. It performs no
// collection, association reconciliation, settings writes or global aggregation.
func (s *Service) OpsChannels(ctx context.Context, scope storage.NativeReadScope, start, end time.Time) (*OpsChannelsOverview, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	repo := s.repo.WithContext(ctx).WithNativeReadScope(scope).ReadOnly()
	const targetLimit = 2000
	targets, err := repo.ListTargetsBounded(true, targetLimit+1)
	if err != nil {
		return nil, err
	}
	if len(targets) > targetLimit {
		return &OpsChannelsOverview{Channels: []ChannelOverview{}, ScanCapped: true}, nil
	}
	const observationLimit = 10000
	observations, err := repo.OverviewObservationsBounded(storage.SortedTargetIDs(targets), start, end, observationLimit+1)
	if err != nil {
		return nil, err
	}
	scanCapped := len(observations) > observationLimit
	if scanCapped {
		observations = nil
	}
	snapshots, err := repo.ListSnapshots()
	if err != nil {
		return nil, err
	}
	snapshotByTarget := make(map[uint]storage.HealthSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		snapshotByTarget[snapshot.TargetID] = snapshot
	}
	byTarget := make(map[uint][]storage.HealthObservation, len(targets))
	for _, observation := range observations {
		byTarget[observation.TargetID] = append(byTarget[observation.TargetID], observation)
	}
	channels := make([]ChannelOverview, 0, len(targets))
	for _, target := range targets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rows := byTarget[target.ID]
		// This private projection uses Metrics only for the window's raw source
		// counts, never policy-filtered health availability. RequestMetrics keeps
		// the same unfiltered downstream request semantics as OverviewContext.
		channel := ChannelOverview{
			Target: target, State: storage.HealthStateUnknown,
			Metrics: summarizeRelevant(rows), RequestMetrics: summarizeRelevant(filterSource(rows, "downstream")),
		}
		// Persisted health snapshots do not retain the complete account ownership
		// history of their evidence. Only unrestricted account scope can read them.
		if snapshot, ok := snapshotByTarget[target.ID]; ok && scope.AllUpstreams {
			channel.State, channel.ObservedAt = snapshot.State, snapshot.ObservedAt
		}
		channels = append(channels, channel)
	}
	return &OpsChannelsOverview{Channels: channels, ScanCapped: scanCapped}, nil
}

func (s *Service) OverviewContext(ctx context.Context, start, end time.Time) (*Overview, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	repo := s.repo.WithContext(ctx)
	targets, err := repo.ListTargets(true)
	if err != nil {
		return nil, err
	}
	ids := storage.SortedTargetIDs(targets)
	observations, err := repo.OverviewObservations(ids, start, end)
	if err != nil {
		return nil, err
	}
	probeRows, err := repo.ProbeConsumptionObservations(start, end)
	if err != nil {
		return nil, err
	}
	probeUsageRows, err := repo.ProbeUsageAggregates(start, end)
	if err != nil {
		return nil, err
	}
	plans, err := repo.ListProbePlans()
	if err != nil {
		return nil, err
	}
	settings, err := repo.Settings()
	if err != nil {
		return nil, err
	}
	snapshots, err := repo.ListSnapshots()
	if err != nil {
		return nil, err
	}
	snapshotByTarget := make(map[uint]storage.HealthSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		snapshotByTarget[snapshot.TargetID] = snapshot
	}
	byTarget := make(map[uint][]storage.HealthObservation)
	for index, observation := range observations {
		if index%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		byTarget[observation.TargetID] = append(byTarget[observation.TargetID], observation)
	}
	result := &Overview{
		Start:            start,
		End:              end,
		ProbeConsumption: aggregateProbeConsumptionAggregates(probeRows, probeUsageRows, plans),
	}
	groupRows := make(map[string]*GroupOverview)
	groupObservations := make(map[string][]storage.HealthObservation)
	groupRequests := make(map[string][]storage.HealthObservation)
	groupIgnoredErrors := make(map[string]int)
	groupClientErrors := make(map[string]int)
	overall := make([]storage.HealthObservation, 0, len(observations))
	actualRequests := make([]storage.HealthObservation, 0, len(observations))
	for _, target := range targets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		policy := target.EffectiveThresholds
		storage.NormalizeHealthThresholdPolicy(&policy)
		rows := preferredObservations(byTarget[target.ID], policy)
		relevantRows, ignored, clientErrors := partitionHealthObservations(rows, policy)
		metrics := summarizeRelevant(relevantRows)
		metrics.IgnoredErrorCount = ignored
		metrics.ClientErrorCount = clientErrors
		channel := ChannelOverview{
			Target: target, DownstreamGroups: healthGroupNames(target),
			Metrics: metrics, State: storage.HealthStateUnknown,
			RequestMetrics: summarizeRelevant(filterSource(byTarget[target.ID], "downstream")),
		}
		if snapshot, ok := snapshotByTarget[target.ID]; ok {
			channel.State = snapshot.State
			channel.Reason = snapshot.Reason
			channel.ObservedAt = snapshot.ObservedAt
		}
		for _, row := range byTarget[target.ID] {
			if row.Source == "downstream" && !row.Success && row.UpstreamRecordID > 0 {
				channel.DownstreamFailureMatched++
			}
		}
		result.Channels = append(result.Channels, channel)
		// Business traffic remains visible when monitoring/probes are manually
		// off. Health participation and filtered health metrics are unchanged.
		if target.RetiredAt == nil {
			downstreamRows := filterSource(byTarget[target.ID], "downstream")
			actualRequests = append(actualRequests, downstreamRows...)
			for _, row := range downstreamRows {
				names := []string{strings.TrimSpace(row.DownstreamGroup)}
				if names[0] == "" {
					names = healthGroupNames(target)
				}
				for _, name := range names {
					key := healthGroupKey(name)
					groupRequests[key] = append(groupRequests[key], row)
				}
			}
		}
		if target.RetiredAt == nil {
			for _, groupName := range channel.DownstreamGroups {
				key := healthGroupKey(groupName)
				group := groupRows[key]
				if group == nil {
					group = &GroupOverview{
						Key: key, Name: groupName,
						State:                  storage.HealthStateUnknown,
						PollIntervalMinSeconds: target.PollIntervalSeconds,
						PollIntervalMaxSeconds: target.PollIntervalSeconds,
					}
					groupRows[key] = group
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
		}
		if target.RetiredAt == nil && target.Enabled {
			for _, row := range byTarget[target.ID] {
				groupName := strings.TrimSpace(row.DownstreamGroup)
				if row.Source != "downstream" {
					continue
				}
				groupNames := []string{groupName}
				if groupName == "" {
					// Rows collected before downstream_group was added cannot be
					// attributed more precisely. Preserve legacy aggregation.
					groupNames = healthGroupNames(target)
				}
				for _, name := range groupNames {
					key := healthGroupKey(name)
					if healthRelevantObservation(row, policy) {
						groupObservations[key] = append(groupObservations[key], row)
					} else {
						groupIgnoredErrors[key]++
						if observationFailureOrigin(row) == "downstream_client" {
							groupClientErrors[key]++
						}
					}
				}
			}
			overall = append(overall, relevantRows...)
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
	for key, group := range groupRows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rows := groupObservations[key]
		group.Metrics = summarizeRelevant(rows)
		group.RequestMetrics = summarizeRelevant(groupRequests[key])
		group.Metrics.IgnoredErrorCount = groupIgnoredErrors[key]
		group.Metrics.ClientErrorCount = groupClientErrors[key]
		group.Trend = buildTrend(groupRequests[key], start, end)
		for _, row := range rows {
			if group.ObservedAt == nil || group.ObservedAt.Before(row.StartedAt) {
				observedAt := row.StartedAt
				group.ObservedAt = &observedAt
			}
		}
		group.State, group.Reason = aggregateGroupState(group, rows, end, settings.Thresholds)
		result.Groups = append(result.Groups, *group)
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

func aggregateProbeConsumption(
	rows []storage.HealthObservation,
	usageRows []storage.HealthProbeUsageRecord,
	plans []storage.HealthProbePlan,
) ProbeConsumptionOverview {
	planNames := make(map[uint]string, len(plans))
	for _, plan := range plans {
		planNames[plan.ID] = plan.Name
	}
	planStats := make(map[string]*ProbePlanConsumption)
	seen := make(map[string]struct{}, len(rows))
	result := ProbeConsumptionOverview{}
	for _, row := range rows {
		requestID := strings.TrimSpace(row.ProbeRequestID)
		if requestID == "" {
			result.LegacyObservationCount++
			continue
		}
		if _, ok := seen[requestID]; ok {
			continue
		}
		seen[requestID] = struct{}{}

		key := "unassigned"
		name := "未归属计划"
		if row.ProbePlanID != nil {
			key = strconv.FormatUint(uint64(*row.ProbePlanID), 10)
			name = strings.TrimSpace(planNames[*row.ProbePlanID])
			if name == "" {
				name = fmt.Sprintf("已删除计划 #%d", *row.ProbePlanID)
			}
		}
		if planStats[key] == nil {
			planStats[key] = &ProbePlanConsumption{
				ProbePlanID: row.ProbePlanID,
				Name:        name,
			}
		}
		stats := &planStats[key].ProbeConsumption
		for _, target := range []*ProbeConsumption{&result.Total, stats} {
			target.RequestCount++
			if row.Success {
				target.SuccessCount++
			}
			if row.PromptTokens != nil {
				target.PromptTokens += *row.PromptTokens
			}
			if row.CompletionTokens != nil {
				target.CompletionTokens += *row.CompletionTokens
			}
			if row.CacheTokens != nil {
				target.CacheTokens += *row.CacheTokens
			}
			target.TotalTokens = target.PromptTokens + target.CompletionTokens + target.CacheTokens
		}
	}
	for _, row := range usageRows {
		key := "unassigned"
		name := "未归属计划"
		if row.ProbePlanID != nil {
			key = strconv.FormatUint(uint64(*row.ProbePlanID), 10)
			name = strings.TrimSpace(planNames[*row.ProbePlanID])
			if name == "" {
				name = fmt.Sprintf("已删除计划 #%d", *row.ProbePlanID)
			}
		}
		if planStats[key] == nil {
			planStats[key] = &ProbePlanConsumption{
				ProbePlanID: row.ProbePlanID,
				Name:        name,
			}
		}
		for _, target := range []*ProbeConsumption{&result.Total, &planStats[key].ProbeConsumption} {
			target.UsageRecordCount++
			target.ActualCost += row.ActualCost
		}
	}
	result.Plans = make([]ProbePlanConsumption, 0, len(planStats))
	for _, item := range planStats {
		result.Plans = append(result.Plans, *item)
	}
	sort.Slice(result.Plans, func(i, j int) bool {
		if result.Plans[i].Name == result.Plans[j].Name {
			return probePlanConsumptionKey(result.Plans[i]) < probePlanConsumptionKey(result.Plans[j])
		}
		return result.Plans[i].Name < result.Plans[j].Name
	})
	return result
}

func aggregateProbeConsumptionAggregates(
	rows []storage.ProbeConsumptionObservation,
	usageRows []storage.ProbeUsageAggregateRow,
	plans []storage.HealthProbePlan,
) ProbeConsumptionOverview {
	planNames := make(map[uint]string, len(plans))
	for _, plan := range plans {
		planNames[plan.ID] = plan.Name
	}
	planStats := make(map[string]*ProbePlanConsumption)
	seen := make(map[string]struct{}, len(rows))
	result := ProbeConsumptionOverview{}
	for _, row := range rows {
		requestID := strings.TrimSpace(row.ProbeRequestID)
		if requestID == "" {
			result.LegacyObservationCount++
			continue
		}
		if _, ok := seen[requestID]; ok {
			continue
		}
		seen[requestID] = struct{}{}
		key := "unassigned"
		name := "未归属计划"
		if row.ProbePlanID != nil {
			key = strconv.FormatUint(uint64(*row.ProbePlanID), 10)
			name = strings.TrimSpace(planNames[*row.ProbePlanID])
			if name == "" {
				name = fmt.Sprintf("已删除计划 #%d", *row.ProbePlanID)
			}
		}
		if planStats[key] == nil {
			planStats[key] = &ProbePlanConsumption{ProbePlanID: row.ProbePlanID, Name: name}
		}
		stats := &planStats[key].ProbeConsumption
		for _, target := range []*ProbeConsumption{&result.Total, stats} {
			target.RequestCount++
			if row.Success {
				target.SuccessCount++
			}
			if row.PromptTokens != nil {
				target.PromptTokens += *row.PromptTokens
			}
			if row.CompletionTokens != nil {
				target.CompletionTokens += *row.CompletionTokens
			}
			if row.CacheTokens != nil {
				target.CacheTokens += *row.CacheTokens
			}
			target.TotalTokens = target.PromptTokens + target.CompletionTokens + target.CacheTokens
		}
	}
	for _, row := range usageRows {
		key := "unassigned"
		name := "未归属计划"
		if row.ProbePlanID != nil {
			key = strconv.FormatUint(uint64(*row.ProbePlanID), 10)
			name = strings.TrimSpace(planNames[*row.ProbePlanID])
			if name == "" {
				name = fmt.Sprintf("已删除计划 #%d", *row.ProbePlanID)
			}
		}
		if planStats[key] == nil {
			planStats[key] = &ProbePlanConsumption{ProbePlanID: row.ProbePlanID, Name: name}
		}
		for _, target := range []*ProbeConsumption{&result.Total, &planStats[key].ProbeConsumption} {
			target.UsageRecordCount += row.UsageRecordCount
			target.ActualCost += row.ActualCost
		}
	}
	result.Plans = make([]ProbePlanConsumption, 0, len(planStats))
	for _, item := range planStats {
		result.Plans = append(result.Plans, *item)
	}
	sort.Slice(result.Plans, func(i, j int) bool {
		if result.Plans[i].Name == result.Plans[j].Name {
			return probePlanConsumptionKey(result.Plans[i]) < probePlanConsumptionKey(result.Plans[j])
		}
		return result.Plans[i].Name < result.Plans[j].Name
	})
	return result
}
func probePlanConsumptionKey(item ProbePlanConsumption) uint {
	if item.ProbePlanID == nil {
		return 0
	}
	return *item.ProbePlanID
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

func preferredObservations(
	rows []storage.HealthObservation,
	policy storage.HealthThresholdPolicy,
) []storage.HealthObservation {
	downstreamRows := filterSource(rows, "downstream")
	for _, row := range downstreamRows {
		if healthRelevantObservation(row, policy) {
			return downstreamRows
		}
	}
	upstreamRows := filterSource(rows, "upstream")
	if len(upstreamRows) > 0 {
		return append(downstreamRows, upstreamRows...)
	}
	if len(downstreamRows) > 0 {
		return downstreamRows
	}
	return nil
}

func buildTrend(rows []storage.HealthObservation, start, end time.Time) []TrendPoint {
	interval := 5 * time.Minute
	duration := end.Sub(start)
	switch {
	case duration > 7*24*time.Hour:
		interval = 6 * time.Hour
	case duration > 24*time.Hour:
		interval = time.Hour
	case duration > 6*time.Hour:
		interval = 30 * time.Minute
	case duration > time.Hour:
		interval = 15 * time.Minute
	}
	type trendBucket struct {
		requestCount int
		knownCount   int
		successCount int
		ttft         []int64
		outputTPS    []float64
	}
	buckets := make(map[time.Time]*trendBucket)
	for i := range rows {
		row := &rows[i]
		key := row.StartedAt.Truncate(interval)
		bucket := buckets[key]
		if bucket == nil {
			bucket = &trendBucket{}
			buckets[key] = bucket
		}
		bucket.requestCount++
		if row.FailureOrigin != "unknown_outcome" && row.FailureOrigin != "ignored_outcome" {
			bucket.knownCount++
		}
		if row.Success {
			bucket.successCount++
		}
		if row.FirstTokenMS != nil {
			bucket.ttft = append(bucket.ttft, *row.FirstTokenMS)
		}
		if row.OutputTPS != nil {
			bucket.outputTPS = append(bucket.outputTPS, *row.OutputTPS)
		}
	}
	keys := make([]time.Time, 0, len(buckets))
	for key := range buckets {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Before(keys[j]) })
	out := make([]TrendPoint, 0, len(keys))
	for _, key := range keys {
		bucket := buckets[key]
		var availability *float64
		if bucket.knownCount > 0 {
			value := float64(bucket.successCount) / float64(bucket.knownCount)
			availability = &value
		}
		out = append(out, TrendPoint{
			Time: key, Availability: availability, TTFTP95MS: percentileInt64(bucket.ttft, 0.95),
			OutputTPSP50: percentileFloat64(bucket.outputTPS, 0.50), RequestCount: bucket.requestCount,
		})
	}
	return out
}

func (s *Service) TargetTrend(targetID uint, start, end time.Time) ([]TrendPoint, error) {
	target, err := s.repo.FindTarget(targetID)
	if err != nil {
		return nil, err
	}
	rows, err := s.repo.MetricObservations([]uint{targetID}, start, end)
	if err != nil {
		return nil, err
	}
	preferred := preferredObservations(rows, target.EffectiveThresholds)
	relevant, _, _ := partitionHealthObservations(preferred, target.EffectiveThresholds)
	return buildTrend(relevant, start, end), nil
}

func (s *Service) Targets(includeRetired bool) ([]storage.HealthTarget, error) {
	return s.repo.ListTargets(includeRetired)
}

func (s *Service) Settings(includeRetired bool) (*SettingsView, error) {
	defaults, err := s.repo.Settings()
	if err != nil {
		return nil, err
	}
	targets, err := s.repo.ListTargets(includeRetired)
	if err != nil {
		return nil, err
	}
	plans, err := s.repo.ListProbePlans()
	if err != nil {
		return nil, err
	}
	keys, err := s.repo.ListProbeKeys()
	if err != nil {
		return nil, err
	}
	items := make([]SettingsTarget, 0, len(targets))
	for _, target := range targets {
		items = append(items, SettingsTarget{
			HealthTarget:     target,
			DownstreamGroups: healthGroupNames(target),
		})
	}
	return &SettingsView{Defaults: *defaults, Targets: items, ProbePlans: plans, ProbeKeys: keys}, nil
}

func (s *Service) UpdateSettings(settings storage.HealthSettings, updates []storage.HealthTargetSettingsUpdate) error {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	if err := s.repo.UpdateSettings(settings, updates); err != nil {
		return err
	}
	for _, update := range updates {
		if gap, ok := s.missingProbes[update.ID]; ok && (!update.Enabled || update.ProbePlanID == nil || gap.planID != *update.ProbePlanID) {
			s.cancelProbeGap(update.ID, gap)
		}
	}
	return nil
}

func (s *Service) CreateProbePlan(plan storage.HealthProbePlan) (*storage.HealthProbePlan, error) {
	return s.repo.CreateProbePlan(plan)
}

func (s *Service) UpdateProbePlan(plan storage.HealthProbePlan) (*storage.HealthProbePlan, error) {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	updated, err := s.repo.UpdateProbePlan(plan)
	if err == nil && !updated.Enabled {
		s.cancelPlanGaps(plan.ID)
	}
	return updated, err
}

func (s *Service) UpdateProbePlanModel(id uint, model string) (*storage.HealthProbePlan, error) {
	return s.repo.UpdateProbePlanModel(id, model)
}

func (s *Service) DeleteProbePlan(id uint) error {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	if err := s.repo.DeleteProbePlan(id); err != nil {
		return err
	}
	s.cancelPlanGaps(id)
	return nil
}

func (s *Service) PreviewSettings(settings storage.HealthSettings, updates []storage.HealthTargetSettingsUpdate) (*ThresholdPreview, error) {
	if settings.Thresholds.EvaluationWindowSeconds <= 0 {
		settings.Thresholds = storage.HealthThresholdPolicyFromLegacy(settings)
	}
	storage.NormalizeHealthThresholdPolicy(&settings.Thresholds)
	targets, err := s.repo.ListTargets(true)
	if err != nil {
		return nil, err
	}
	updatesByID := make(map[uint]storage.HealthTargetSettingsUpdate, len(updates))
	for _, update := range updates {
		updatesByID[update.ID] = update
	}
	maxWindow := max(int(healthEvidenceWindow(settings.Thresholds)/time.Second), passiveGraceSeconds)
	for _, target := range targets {
		policy := settings.Thresholds
		if update, ok := updatesByID[target.ID]; ok {
			if update.ThresholdOverrides != nil {
				policy = *update.ThresholdOverrides
			}
		} else if target.ThresholdOverrides != nil {
			policy = *target.ThresholdOverrides
		}
		window := int(healthEvidenceWindow(policy) / time.Second)
		if window > maxWindow {
			maxWindow = window
		}
	}
	now := time.Now()
	queryStart := now.Add(-time.Duration(maxWindow) * time.Second)
	snapshotList, err := s.repo.ListSnapshots()
	if err != nil {
		return nil, err
	}
	previousByTarget := make(map[uint]*storage.HealthSnapshot, len(snapshotList))
	for index := range snapshotList {
		previousByTarget[snapshotList[index].TargetID] = &snapshotList[index]
	}
	rows, err := s.repo.MetricObservations(storage.SortedTargetIDs(targets), queryStart, now.Add(time.Second))
	if err != nil {
		return nil, err
	}
	byTarget := make(map[uint][]storage.HealthObservation)
	for _, row := range rows {
		byTarget[row.TargetID] = append(byTarget[row.TargetID], row)
	}
	if err := s.supplementRecoveryHistory(targets, previousByTarget, byTarget, queryStart); err != nil {
		return nil, err
	}
	enabledPlans, err := s.enabledProbePlans()
	if err != nil {
		return nil, err
	}
	result := &ThresholdPreview{}
	for _, current := range targets {
		proposed := current
		policy := settings.Thresholds
		if update, ok := updatesByID[current.ID]; ok {
			proposed.Enabled = update.Enabled
			proposed.ProbePlanID, proposed.AutoBackfillEnabled = update.ProbePlanID, update.AutoBackfillEnabled
			proposed.ThresholdOverrides = update.ThresholdOverrides
			proposed.StaleAfterSecondsOverride = update.Overrides.StaleAfterSeconds
			if update.ThresholdOverrides != nil {
				policy = *update.ThresholdOverrides
			}
		} else if current.ThresholdOverrides != nil {
			policy = *current.ThresholdOverrides
		}
		storage.NormalizeHealthThresholdPolicy(&policy)
		proposed.EffectiveThresholds = policy
		start := now.Add(-time.Duration(policy.EvaluationWindowSeconds) * time.Second)
		previous := previousByTarget[current.ID]
		before := storage.HealthStateUnknown
		if previous != nil {
			before = previous.State
			copy := *previous
			if copy.PendingReason != staleRecoveryReason {
				copy.PendingState = ""
				copy.PendingSince = nil
				copy.PendingReason = ""
			}
			previous = &copy
		}
		after, _ := evaluateTargetWithEvidence(proposed, byTarget[current.ID], previous, start, now, policy, enabledPlans.active(proposed))
		if after.State != before {
			result.Changed++
		}
		if after.PendingState != "" {
			result.Pending++
		}
		switch after.State {
		case storage.HealthStateHealthy:
			result.Healthy++
		case storage.HealthStateDegraded:
			result.Degraded++
		case storage.HealthStateOpen:
			result.Open++
		case storage.HealthStateHalfOpen:
			result.HalfOpen++
		case storage.HealthStateManualOff:
			result.ManualOff++
		default:
			result.Unknown++
		}
		result.Items = append(result.Items, ThresholdPreviewItem{
			TargetID: current.ID, ChannelID: current.DownstreamChannelID, Name: current.Name,
			BeforeState: before, AfterState: after.State, PendingState: after.PendingState, Reason: after.Reason,
		})
	}
	return result, nil
}

func (s *Service) UpdateTargets(updates []storage.HealthTargetUpdate) error {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	if err := s.repo.UpdateTargets(updates); err != nil {
		return err
	}
	for _, update := range updates {
		if gap, ok := s.missingProbes[update.ID]; ok && !update.Enabled {
			s.cancelProbeGap(update.ID, gap)
		}
	}
	return nil
}

func (s *Service) Observations(targetID uint, start, end time.Time, page, pageSize int) ([]storage.HealthObservation, int64, error) {
	items, total, err := s.repo.ObservationsPage(targetID, start, end, page, pageSize)
	if err != nil {
		return nil, total, err
	}
	for i := range items {
		items[i].ErrorMessage = connector.SanitizeHealthProbeError(items[i].ErrorMessage)
	}
	return items, total, nil
}

func (s *Service) Transitions(targetID uint, limit int) ([]storage.HealthStateTransition, error) {
	return s.repo.Transitions(targetID, limit)
}

func (s *Service) DeleteObservationsBefore(cutoff time.Time) (int64, error) {
	return s.repo.DeleteObservationsBefore(cutoff)
}

func (s *Service) DeleteProbeUsageBefore(cutoff time.Time) (int64, error) {
	return s.repo.DeleteProbeUsageBefore(cutoff)
}

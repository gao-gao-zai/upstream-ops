package health

import (
	"math"
	"sort"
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
	DemandProbeAvailable bool                      `json:"demand_probe_available,omitempty"`
	Defaults             storage.HealthSettings    `json:"defaults"`
	Targets              []SettingsTarget          `json:"targets"`
	ProbePlans           []storage.HealthProbePlan `json:"probe_plans"`
	ProbeKeys            []storage.HealthProbeKey  `json:"probe_keys"`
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

func preferredObservations(
	rows []storage.HealthObservation,
	policy storage.HealthThresholdPolicy,
) []storage.HealthObservation {
	return preferredWithDownstream(rows, filterSource(rows, "downstream"), policy)
}

func preferredWithDownstream(rows, downstreamRows []storage.HealthObservation, policy storage.HealthThresholdPolicy) []storage.HealthObservation {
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
	targets, defaults, err := s.repo.ReadOnly().LoadHealthTargets(includeRetired, -1, nil)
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
	return &SettingsView{Defaults: *defaults, Targets: items, ProbePlans: plans, ProbeKeys: keys, DemandProbeAvailable: s.nativeDataEnabled()}, nil
}

func (s *Service) UpdateSettings(settings storage.HealthSettings, updates []storage.HealthTargetSettingsUpdate) error {
	if err := s.validateDemandMode(updates); err != nil {
		return err
	}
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
	if err := s.validateDemandMode(updates); err != nil {
		return nil, err
	}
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
	// Resolve proposed policies before any bounded history reads. The failure
	// limit, streak length and ignored outcomes all affect which rows survive.
	maxWindow := healthEvidenceWindow(settings.Thresholds)
	for i := range targets {
		target := &targets[i]
		if update, ok := updatesByID[target.ID]; ok {
			target.Enabled = update.Enabled
			target.ProbePlanID, target.AutoBackfillEnabled = update.ProbePlanID, update.AutoBackfillEnabled
			if update.DemandProbeGroup != nil {
				target.DemandProbePlanID, target.DemandProbeGroup = update.DemandProbePlanID, *update.DemandProbeGroup
			}
			target.ThresholdOverrides = update.ThresholdOverrides
			target.StaleAfterSecondsOverride = update.Overrides.StaleAfterSeconds
			if target.ThresholdOverrides == nil {
				target.ThresholdOverrides = storage.HealthThresholdPolicyOverrideFromLegacy(storage.HealthTarget{
					StaleAfterSecondsOverride:    update.Overrides.StaleAfterSeconds,
					AvailabilityDegradedOverride: update.Overrides.AvailabilityDegraded,
					AvailabilityOpenOverride:     update.Overrides.AvailabilityOpen,
					TTFTDegradedMSOverride:       update.Overrides.TTFTDegradedMS,
				}, settings.Thresholds)
			}
		}
		target.EffectiveThresholds = settings.Thresholds
		if target.ThresholdOverrides != nil {
			target.EffectiveThresholds = *target.ThresholdOverrides
		}
		storage.NormalizeHealthThresholdPolicy(&target.EffectiveThresholds)
		window := healthEvidenceWindow(target.EffectiveThresholds)
		if target.ProbePlanID == nil && !target.AutoBackfillEnabled && target.EffectiveThresholds.Unknown.StaleAfterSeconds == 300 {
			window = max(window, passiveGraceSeconds*time.Second)
		}
		maxWindow = max(maxWindow, window)
	}
	now := s.now()
	queryStart := now.Add(-maxWindow - s.activeProbeTimeout(settings))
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
	for _, proposed := range targets {
		policy := proposed.EffectiveThresholds
		start := now.Add(-time.Duration(policy.EvaluationWindowSeconds) * time.Second)
		previous := previousByTarget[proposed.ID]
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
		after, _ := evaluateTargetWithEvidence(proposed, byTarget[proposed.ID], previous, start, now, policy, enabledPlans.active(proposed))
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
			TargetID: proposed.ID, ChannelID: proposed.DownstreamChannelID, Name: proposed.Name,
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

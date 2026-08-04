package health

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

func int64Ptr(value int64) *int64        { return &value }
func float64Ptr(value float64) *float64  { return &value }
func timePtr(value time.Time) *time.Time { return &value }

func TestSummarizeCalculatesPercentilesAndWilsonBound(t *testing.T) {
	rows := []storage.HealthObservation{
		{Source: "downstream", Success: true, FirstTokenMS: int64Ptr(100), OutputTPS: float64Ptr(10)},
		{Source: "downstream", Success: true, FirstTokenMS: int64Ptr(200), OutputTPS: float64Ptr(20)},
		{Source: "downstream", Success: true, FirstTokenMS: int64Ptr(300), OutputTPS: float64Ptr(30)},
		{Source: "downstream", Success: false, FirstTokenMS: int64Ptr(400), OutputTPS: float64Ptr(40)},
	}

	got := summarize(rows)
	if got.RequestCount != 4 || got.SuccessCount != 3 || got.FailureCount != 1 {
		t.Fatalf("counts = %#v", got)
	}
	if got.Availability == nil || math.Abs(*got.Availability-0.75) > 0.0001 {
		t.Fatalf("availability = %v, want 0.75", got.Availability)
	}
	if got.ConservativeAvailability == nil || *got.ConservativeAvailability >= *got.Availability {
		t.Fatalf("wilson lower bound = %v, availability = %v", got.ConservativeAvailability, got.Availability)
	}
	if got.TTFTP50MS == nil || *got.TTFTP50MS != 200 {
		t.Fatalf("TTFT P50 = %v, want 200", got.TTFTP50MS)
	}
	if got.TTFTP95MS == nil || *got.TTFTP95MS != 400 {
		t.Fatalf("TTFT P95 = %v, want 400", got.TTFTP95MS)
	}
	if got.OutputTPSP50 == nil || *got.OutputTPSP50 != 20 {
		t.Fatalf("TPS P50 = %v, want 20", got.OutputTPSP50)
	}
}

func TestDueTargetsHonorsGlobalAndChannelPollingIntervals(t *testing.T) {
	now := time.Now()
	channelOverride := 60
	targets := []storage.HealthTarget{
		{ID: 1, PollIntervalSeconds: 30, LastCollectedAt: timePtr(now.Add(-31 * time.Second))},
		{ID: 2, PollIntervalSeconds: 30, LastCollectedAt: timePtr(now.Add(-10 * time.Second))},
		{ID: 3, PollIntervalSeconds: 20, PollIntervalSecondsOverride: &channelOverride, LastCollectedAt: timePtr(now.Add(-45 * time.Second))},
		{ID: 4, PollIntervalSeconds: 0},
	}

	got := selectDueTargets(targets, storage.HealthSettings{PollIntervalSeconds: 20}, now)
	if len(got) != 3 || got[0].ID != 1 || got[1].ID != 3 || got[2].ID != 4 {
		t.Fatalf("due targets = %#v", got)
	}
}

func TestResolveCollectionStartCapsStaleTargets(t *testing.T) {
	now := time.Date(2026, time.July, 22, 22, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	stale := now.Add(-72 * time.Hour)

	got := resolveCollectionStart(now.Add(-5*time.Minute), []storage.HealthTarget{
		{ID: 1, LastCollectedAt: &stale},
	}, now, false)

	want := now.Add(-maxCollectLookback)
	if !got.Equal(want) {
		t.Fatalf("collection start = %v, want %v", got, want)
	}
}

func TestResolveCollectionStartForceIgnoresStaleTargets(t *testing.T) {
	now := time.Date(2026, time.July, 22, 22, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	stale := now.Add(-72 * time.Hour)

	got := resolveCollectionStart(now.Add(-5*time.Minute), []storage.HealthTarget{
		{ID: 1, LastCollectedAt: &stale},
	}, now, true)

	want := now.Add(-initialLookback)
	if !got.Equal(want) {
		t.Fatalf("forced collection start = %v, want %v", got, want)
	}
}

func TestResolveCollectionStartUsesInitialLookbackForNewTarget(t *testing.T) {
	now := time.Date(2026, time.July, 22, 22, 0, 0, 0, time.FixedZone("CST", 8*60*60))

	got := resolveCollectionStart(now.Add(-5*time.Minute), []storage.HealthTarget{
		{ID: 1},
	}, now, false)

	want := now.Add(-initialLookback)
	if !got.Equal(want) {
		t.Fatalf("new target collection start = %v, want %v", got, want)
	}
}

func TestOverviewAggregatesGroupsFromActualRequestGroup(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Second)
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{
			DownstreamChannelID: 10, Name: "multi-group", RemoteStatus: 1, Enabled: true,
			DownstreamGroups: storage.EncodeHealthTargetGroups([]string{"Plus", "Other"}),
		},
		{
			DownstreamChannelID: 20, Name: "plus-only", RemoteStatus: 1, Enabled: true,
			DownstreamGroups: storage.EncodeHealthTargetGroups([]string{"Plus"}),
		},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	targetByChannel := make(map[int64]storage.HealthTarget, len(targets))
	for _, target := range targets {
		targetByChannel[target.DownstreamChannelID] = target
	}
	rows := []storage.HealthObservation{
		{
			TargetID: targetByChannel[10].ID, Source: "downstream", SourceRecordID: "plus-success",
			DownstreamChannelID: 10, DownstreamGroup: "Plus", Success: true,
			StartedAt: now.Add(-3 * time.Minute), CollectedAt: now,
		},
		{
			TargetID: targetByChannel[10].ID, Source: "downstream", SourceRecordID: "other-success",
			DownstreamChannelID: 10, DownstreamGroup: "Other", Success: true,
			StartedAt: now.Add(-2 * time.Minute), CollectedAt: now,
		},
		{
			TargetID: targetByChannel[20].ID, Source: "downstream", SourceRecordID: "plus-failure",
			DownstreamChannelID: 20, DownstreamGroup: "Plus", Success: false,
			StartedAt: now.Add(-time.Minute), CollectedAt: now,
		},
		{
			TargetID: targetByChannel[20].ID, Source: "upstream", SourceRecordID: "probe-success",
			DownstreamChannelID: 20, Success: true, MatchConfidence: "active_probe",
			StartedAt: now.Add(-30 * time.Second), CollectedAt: now,
		},
	}
	for index := range rows {
		if err := repo.SaveObservation(&rows[index]); err != nil {
			t.Fatal(err)
		}
	}

	overview, err := NewService(repo, nil, nil, nil).Overview(now.Add(-time.Hour), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	groupByName := make(map[string]GroupOverview, len(overview.Groups))
	for _, group := range overview.Groups {
		groupByName[group.Name] = group
	}
	plus := groupByName["Plus"]
	if plus.Metrics.RequestCount != 2 || plus.Metrics.SuccessCount != 1 || plus.Metrics.FailureCount != 1 ||
		plus.Metrics.Availability == nil || math.Abs(*plus.Metrics.Availability-0.5) > 0.0001 {
		t.Fatalf("Plus metrics = %#v", plus.Metrics)
	}
	other := groupByName["Other"]
	if other.Metrics.RequestCount != 1 || other.Metrics.SuccessCount != 1 ||
		other.Metrics.Availability == nil || *other.Metrics.Availability != 1 {
		t.Fatalf("Other metrics = %#v", other.Metrics)
	}
}

func TestOverviewCalculatesTotalAvailabilityFromActualRequests(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(5 * time.Minute).Add(4 * time.Minute)
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{DownstreamChannelID: 10, Name: "busy", RemoteStatus: 1, Enabled: true},
		{DownstreamChannelID: 20, Name: "quiet", RemoteStatus: 1, Enabled: true},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	targetByChannel := make(map[int64]storage.HealthTarget, len(targets))
	for _, target := range targets {
		targetByChannel[target.DownstreamChannelID] = target
	}
	for index := 0; index < 9; index++ {
		if err := repo.SaveObservation(&storage.HealthObservation{
			TargetID: targetByChannel[10].ID, Source: "downstream",
			SourceRecordID:      "success-" + time.Duration(index).String(),
			DownstreamChannelID: 10, Success: true,
			StartedAt: now.Add(-time.Duration(20-index) * time.Second), CollectedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	rows := []storage.HealthObservation{
		{
			TargetID: targetByChannel[20].ID, Source: "downstream", SourceRecordID: "failure",
			DownstreamChannelID: 20, Success: false,
			StartedAt: now.Add(-10 * time.Second), CollectedAt: now,
		},
		{
			TargetID: targetByChannel[20].ID, Source: "upstream", SourceRecordID: "probe",
			DownstreamChannelID: 20, Success: true, MatchConfidence: "active_probe",
			StartedAt: now.Add(-5 * time.Second), CollectedAt: now,
		},
	}
	for index := range rows {
		if err := repo.SaveObservation(&rows[index]); err != nil {
			t.Fatal(err)
		}
	}

	overview, err := NewService(repo, nil, nil, nil).Overview(now.Add(-time.Hour), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if overview.Summary.RequestCount != 10 || overview.Summary.Availability == nil ||
		math.Abs(*overview.Summary.Availability-0.9) > 0.0001 {
		t.Fatalf("summary = %#v, want 9 successful actual requests out of 10", overview.Summary)
	}
	if len(overview.TotalAvailabilityTrend) != 1 {
		t.Fatalf("total availability trend = %#v, want one bucket", overview.TotalAvailabilityTrend)
	}
	point := overview.TotalAvailabilityTrend[0]
	if point.RequestCount != 10 || point.Availability == nil ||
		math.Abs(*point.Availability-0.9) > 0.0001 {
		t.Fatalf("total availability point = %#v, want 0.9 from actual requests", point)
	}
}

func TestAggregateProbeConsumptionDeduplicatesFanOutAndCountsRetries(t *testing.T) {
	planAID, planBID := uint(11), uint(22)
	rows := []storage.HealthObservation{
		{
			ProbeRequestID: "request-a-1", ProbePlanID: &planAID, Success: true,
			PromptTokens: int64Ptr(10), CompletionTokens: int64Ptr(5),
		},
		{
			ProbeRequestID: "request-a-1", ProbePlanID: &planAID, Success: true,
			PromptTokens: int64Ptr(10), CompletionTokens: int64Ptr(5),
		},
		{
			ProbeRequestID: "request-a-2", ProbePlanID: &planAID, Success: false,
			PromptTokens: int64Ptr(3),
		},
		{
			ProbeRequestID: "request-b-1", ProbePlanID: &planBID, Success: true,
			PromptTokens: int64Ptr(7), CompletionTokens: int64Ptr(2), CacheTokens: int64Ptr(1),
		},
		{Success: true},
	}
	got := aggregateProbeConsumption(rows, []storage.HealthProbeUsageRecord{
		{ProbePlanID: &planAID, ActualCost: 0.0125},
		{ProbePlanID: &planBID, ActualCost: 0.004},
	}, []storage.HealthProbePlan{
		{ID: planAID, Name: "计划 A"},
		{ID: planBID, Name: "计划 B"},
	})

	if got.Total.RequestCount != 3 || got.Total.SuccessCount != 2 ||
		got.Total.PromptTokens != 20 || got.Total.CompletionTokens != 7 ||
		got.Total.CacheTokens != 1 || got.Total.TotalTokens != 28 ||
		got.Total.UsageRecordCount != 2 || math.Abs(got.Total.ActualCost-0.0165) > 0.000001 {
		t.Fatalf("total probe consumption = %#v", got.Total)
	}
	if got.LegacyObservationCount != 1 || len(got.Plans) != 2 {
		t.Fatalf("probe consumption overview = %#v", got)
	}
	if got.Plans[0].Name != "计划 A" || got.Plans[0].RequestCount != 2 ||
		got.Plans[0].SuccessCount != 1 || got.Plans[0].TotalTokens != 18 ||
		got.Plans[0].UsageRecordCount != 1 || math.Abs(got.Plans[0].ActualCost-0.0125) > 0.000001 {
		t.Fatalf("plan A consumption = %#v", got.Plans[0])
	}
	if got.Plans[1].Name != "计划 B" || got.Plans[1].RequestCount != 1 ||
		got.Plans[1].SuccessCount != 1 || got.Plans[1].TotalTokens != 10 {
		t.Fatalf("plan B consumption = %#v", got.Plans[1])
	}
}

func TestOverviewPreservesLegacyObservationsWithoutRequestGroup(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Second)
	if err := repo.SyncTargets(1, []storage.HealthTarget{{
		DownstreamChannelID: 10, Name: "legacy", RemoteStatus: 1, Enabled: true,
		DownstreamGroups: storage.EncodeHealthTargetGroups([]string{"Plus", "Other"}),
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.SaveObservation(&storage.HealthObservation{
		TargetID: targets[0].ID, Source: "downstream", SourceRecordID: "legacy-no-group",
		DownstreamChannelID: 10, Success: true,
		StartedAt: now.Add(-time.Minute), CollectedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	overview, err := NewService(repo, nil, nil, nil).Overview(now.Add(-time.Hour), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(overview.Groups) != 2 {
		t.Fatalf("groups = %#v, want two configured groups", overview.Groups)
	}
	for _, group := range overview.Groups {
		if group.Metrics.RequestCount != 1 || group.Metrics.SuccessCount != 1 {
			t.Fatalf("%s metrics = %#v", group.Name, group.Metrics)
		}
	}
}

func TestOverviewAppliesPerTargetIgnoredStatusCodesBeforeGroupAggregation(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Second)
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{
			DownstreamChannelID: 10, Name: "default-filter", RemoteStatus: 1, Enabled: true,
			DownstreamGroups: storage.EncodeHealthTargetGroups([]string{"Plus"}),
		},
		{
			DownstreamChannelID: 20, Name: "count-400", RemoteStatus: 1, Enabled: true,
			DownstreamGroups: storage.EncodeHealthTargetGroups([]string{"Plus"}),
		},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	targetByChannel := make(map[int64]storage.HealthTarget, len(targets))
	for _, target := range targets {
		targetByChannel[target.DownstreamChannelID] = target
	}
	settings, err := repo.Settings()
	if err != nil {
		t.Fatal(err)
	}
	override := settings.Thresholds
	overrideFilter := *override.ObservationFilter
	overrideFilter.IgnoredStatusCodes = []int{}
	override.ObservationFilter = &overrideFilter
	if err := repo.UpdateSettings(*settings, []storage.HealthTargetSettingsUpdate{{
		ID: targetByChannel[20].ID, Enabled: true, ThresholdOverrides: &override,
	}}); err != nil {
		t.Fatal(err)
	}
	rows := []storage.HealthObservation{
		{
			TargetID: targetByChannel[10].ID, Source: "downstream", SourceRecordID: "ignored-400",
			DownstreamChannelID: 10, DownstreamGroup: "Plus", Success: false, StatusCode: 400,
			StartedAt: now.Add(-2 * time.Minute), CollectedAt: now,
		},
		{
			TargetID: targetByChannel[20].ID, Source: "downstream", SourceRecordID: "counted-400",
			DownstreamChannelID: 20, DownstreamGroup: "Plus", Success: false, StatusCode: 400,
			StartedAt: now.Add(-time.Minute), CollectedAt: now,
		},
	}
	for index := range rows {
		if err := repo.SaveObservation(&rows[index]); err != nil {
			t.Fatal(err)
		}
	}

	overview, err := NewService(repo, nil, nil, nil).Overview(now.Add(-time.Hour), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(overview.Groups) != 1 {
		t.Fatalf("groups = %#v, want one group", overview.Groups)
	}
	metrics := overview.Groups[0].Metrics
	if metrics.RequestCount != 1 || metrics.FailureCount != 1 || metrics.IgnoredErrorCount != 1 {
		t.Fatalf("group metrics = %#v, want one counted failure and one ignored error", metrics)
	}
}

func TestEvaluateTargetUsesSuccessfulActiveProbe(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{
		ID: 1, Enabled: true, RemoteStatus: 1, StaleAfterSeconds: 300,
		AvailabilityDegraded: 0.95, AvailabilityOpen: 0.80, TTFTDegradedMS: 8000,
	}
	rows := []storage.HealthObservation{{
		TargetID: 1, Source: "upstream", Success: true, StartedAt: now.Add(-time.Minute),
		MatchConfidence: "active_probe",
	}}

	got := evaluateTarget(target, rows, nil, now.Add(-5*time.Minute), now)
	if got.State != storage.HealthStateHealthy {
		t.Fatalf("state = %s, want healthy", got.State)
	}
	if got.Reason != "主动探测表现正常" {
		t.Fatalf("reason = %q", got.Reason)
	}
}

func TestEvaluateTargetKeepsPreviousStateUntilProbeBecomesStale(t *testing.T) {
	now := time.Now()
	policy := storage.DefaultHealthThresholdPolicy()
	policy.EvaluationWindowSeconds = 200
	policy.Unknown.StaleAfterSeconds = 300
	target := storage.HealthTarget{
		ID: 1, Enabled: true, RemoteStatus: 1, EffectiveThresholds: policy,
	}
	probeAt := now.Add(-250 * time.Second)
	rows := []storage.HealthObservation{{
		TargetID: 1, Source: "upstream", Success: true, StartedAt: probeAt,
		MatchConfidence: "active_probe",
	}}
	previous := &storage.HealthSnapshot{
		TargetID: 1, State: storage.HealthStateHealthy, Reason: "主动探测表现正常",
		StateSince: now.Add(-time.Hour),
	}

	got := evaluateTargetWithPolicy(target, rows, previous, now.Add(-200*time.Second), now, policy)
	if got.State != storage.HealthStateHealthy {
		t.Fatalf("state = %s, want healthy", got.State)
	}
	if got.RequestCount != 0 {
		t.Fatalf("request count = %d, want evaluation-window metrics only", got.RequestCount)
	}
	if got.ObservedAt == nil || !got.ObservedAt.Equal(probeAt) {
		t.Fatalf("observed at = %v, want %s", got.ObservedAt, probeAt)
	}
}

func TestHealthEvidenceWindowIncludesUnknownStaleGrace(t *testing.T) {
	policy := storage.DefaultHealthThresholdPolicy()
	policy.EvaluationWindowSeconds = 200
	policy.Unknown.StaleAfterSeconds = 300

	if got := healthEvidenceWindow(policy); got != 300*time.Second {
		t.Fatalf("evidence window = %s, want 300s", got)
	}
}

func TestEvaluateTargetIgnoresUnverifiedUpstreamObservation(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{
		ID: 1, Enabled: true, RemoteStatus: 1, StaleAfterSeconds: 300,
		AvailabilityDegraded: 0.95, AvailabilityOpen: 0.80, TTFTDegradedMS: 8000,
	}
	rows := []storage.HealthObservation{{
		TargetID: 1, Source: "upstream", Success: true, StartedAt: now.Add(-time.Minute),
		MatchConfidence: "probable",
	}}

	got := evaluateTarget(target, rows, nil, now.Add(-5*time.Minute), now)
	if got.State != storage.HealthStateUnknown {
		t.Fatalf("state = %s, want unknown", got.State)
	}
	if got.Reason != "仅有未验证上游数据，缺少主动探测" {
		t.Fatalf("reason = %q", got.Reason)
	}
}

func TestEvaluateTargetOpensAfterConsecutiveFailures(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{
		ID: 1, Enabled: true, RemoteStatus: 1, StaleAfterSeconds: 300,
		AvailabilityDegraded: 0.95, AvailabilityOpen: 0.80, TTFTDegradedMS: 8000,
	}
	rows := []storage.HealthObservation{
		{TargetID: 1, Source: "downstream", Success: false, StartedAt: now.Add(-3 * time.Minute)},
		{TargetID: 1, Source: "downstream", Success: false, StartedAt: now.Add(-2 * time.Minute)},
		{TargetID: 1, Source: "downstream", Success: false, StartedAt: now.Add(-time.Minute)},
	}

	got := evaluateTarget(target, rows, nil, now.Add(-5*time.Minute), now)
	if got.State != storage.HealthStateOpen {
		t.Fatalf("state = %s, want open", got.State)
	}
}

func TestEvaluateTargetDoesNotCallOneFailureHealthy(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{
		ID: 1, Enabled: true, RemoteStatus: 1, StaleAfterSeconds: 300,
		AvailabilityDegraded: 0.95, AvailabilityOpen: 0.80, TTFTDegradedMS: 8000,
	}
	got := evaluateTarget(target, []storage.HealthObservation{{
		TargetID: 1, Source: "downstream", Success: false, StartedAt: now.Add(-time.Minute),
	}}, nil, now.Add(-5*time.Minute), now)
	if got.State != storage.HealthStateUnknown {
		t.Fatalf("state = %s, want unknown", got.State)
	}
	if got.Reason != "仅有失败样本，尚不足以判定渠道健康" {
		t.Fatalf("reason = %q", got.Reason)
	}
}

func TestEvaluateTargetIgnoresDownstreamClientErrors(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{
		ID: 1, Enabled: true, RemoteStatus: 1, StaleAfterSeconds: 300,
		AvailabilityDegraded: 0.95, AvailabilityOpen: 0.80, TTFTDegradedMS: 8000,
	}
	got := evaluateTarget(target, []storage.HealthObservation{{
		TargetID: 1, Source: "downstream", Success: false, StatusCode: 400,
		FailureOrigin: "downstream_client", StartedAt: now.Add(-time.Minute),
	}}, nil, now.Add(-5*time.Minute), now)
	if got.State != storage.HealthStateUnknown {
		t.Fatalf("state = %s, want unknown", got.State)
	}
}

func TestSummarizeClassifiesLegacyDownstreamClientErrors(t *testing.T) {
	got := summarize([]storage.HealthObservation{{
		Source: "downstream", Success: false, StatusCode: 400,
		ErrorClass: "unknown",
	}})
	if got.RequestCount != 0 || got.ClientErrorCount != 1 {
		t.Fatalf("metrics = %#v, want no health sample and one client error", got)
	}
}

func TestSummarizeUsesConfiguredIgnoredStatusCodes(t *testing.T) {
	policy := storage.DefaultHealthThresholdPolicy()
	policy.ObservationFilter = &storage.HealthObservationFilter{
		IgnoredStatusCodes:    []int{500},
		IgnoreClientCancelled: false,
	}
	got := summarizeWithPolicy([]storage.HealthObservation{
		{Source: "downstream", Success: false, StatusCode: 500},
		{Source: "downstream", Success: false, StatusCode: 400},
	}, policy)

	if got.RequestCount != 1 || got.FailureCount != 1 || got.IgnoredErrorCount != 1 {
		t.Fatalf("metrics = %#v, want one failure and one ignored error", got)
	}
}

func TestSummarizeDoesNotIgnoreActiveProbeStatusCodes(t *testing.T) {
	policy := storage.DefaultHealthThresholdPolicy()
	policy.ObservationFilter = &storage.HealthObservationFilter{
		IgnoredStatusCodes:    []int{500},
		IgnoreClientCancelled: true,
	}
	got := summarizeWithPolicy([]storage.HealthObservation{{
		Source: "upstream", Success: false, StatusCode: 500, MatchConfidence: "active_probe",
	}}, policy)

	if got.RequestCount != 1 || got.FailureCount != 1 || got.IgnoredErrorCount != 0 {
		t.Fatalf("metrics = %#v, active probe must remain health relevant", got)
	}
}

func TestEvaluateTargetDoesNotOpenOnFiveSuccessfulSamples(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{
		ID: 1, Enabled: true, RemoteStatus: 1, StaleAfterSeconds: 300,
		AvailabilityDegraded: 0.95, AvailabilityOpen: 0.80, TTFTDegradedMS: 8000,
	}
	rows := make([]storage.HealthObservation, 5)
	for i := range rows {
		rows[i] = storage.HealthObservation{
			TargetID: 1, Source: "downstream", Success: true,
			StartedAt: now.Add(-time.Duration(5-i) * time.Second),
		}
	}

	got := evaluateTarget(target, rows, nil, now.Add(-5*time.Minute), now)
	if got.State != storage.HealthStateHealthy {
		t.Fatalf("state = %s, want healthy", got.State)
	}
}

func TestEvaluateTargetUsesConfigurableFailureThreshold(t *testing.T) {
	now := time.Now()
	policy := storage.DefaultHealthThresholdPolicy()
	policy.Open.ConsecutiveFailures = 2
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1, EffectiveThresholds: policy}
	rows := []storage.HealthObservation{
		{TargetID: 1, Source: "downstream", Success: false, StartedAt: now.Add(-2 * time.Minute)},
		{TargetID: 1, Source: "downstream", Success: false, StartedAt: now.Add(-time.Minute)},
	}

	got := evaluateTargetWithPolicy(target, rows, nil, now.Add(-5*time.Minute), now, policy)
	if got.State != storage.HealthStateOpen {
		t.Fatalf("state = %s, want open", got.State)
	}
}

func TestEvaluateTargetHoldsDegradedTransition(t *testing.T) {
	now := time.Now()
	policy := storage.DefaultHealthThresholdPolicy()
	policy.Degraded.MinimumSamples = 2
	policy.Degraded.MinimumFailures = 1
	policy.Degraded.EnterForSeconds = 60
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1, EffectiveThresholds: policy}
	rows := []storage.HealthObservation{
		{TargetID: 1, Source: "downstream", Success: true, StartedAt: now.Add(-2 * time.Minute)},
		{TargetID: 1, Source: "downstream", Success: false, StartedAt: now.Add(-time.Minute)},
	}
	previous := &storage.HealthSnapshot{
		TargetID: 1, State: storage.HealthStateHealthy, StateSince: now.Add(-time.Hour),
		EvaluatedAt: now.Add(-time.Minute),
	}

	first := evaluateTargetWithPolicy(target, rows, previous, now.Add(-5*time.Minute), now, policy)
	if first.State != storage.HealthStateHealthy || first.PendingState != storage.HealthStateDegraded || first.PendingSince == nil {
		t.Fatalf("first evaluation = %#v", first)
	}
	later := now.Add(61 * time.Second)
	second := evaluateTargetWithPolicy(target, rows, &first, later.Add(-5*time.Minute), later, policy)
	if second.State != storage.HealthStateDegraded || second.PendingState != "" {
		t.Fatalf("second evaluation = %#v", second)
	}
}

func TestEvaluateTargetRequiresStableHealthyRecovery(t *testing.T) {
	now := time.Now()
	policy := storage.DefaultHealthThresholdPolicy()
	policy.Healthy.ConsecutiveSuccesses = 2
	policy.Healthy.RecoverForSeconds = 60
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1, EffectiveThresholds: policy}
	rows := []storage.HealthObservation{
		{TargetID: 1, Source: "downstream", Success: true, StartedAt: now.Add(-2 * time.Minute)},
		{TargetID: 1, Source: "downstream", Success: true, StartedAt: now.Add(-time.Minute)},
	}
	previous := &storage.HealthSnapshot{
		TargetID: 1, State: storage.HealthStateDegraded, StateSince: now.Add(-time.Hour),
	}

	first := evaluateTargetWithPolicy(target, rows, previous, now.Add(-5*time.Minute), now, policy)
	if first.State != storage.HealthStateDegraded || first.PendingState != storage.HealthStateHealthy {
		t.Fatalf("first evaluation = %#v", first)
	}
	later := now.Add(61 * time.Second)
	second := evaluateTargetWithPolicy(target, rows, &first, later.Add(-5*time.Minute), later, policy)
	if second.State != storage.HealthStateHealthy {
		t.Fatalf("second state = %s, want healthy", second.State)
	}
}

func TestEvaluateTargetRecoversThroughHalfOpenUsingProbes(t *testing.T) {
	now := time.Now()
	policy := storage.DefaultHealthThresholdPolicy()
	policy.HalfOpen.OpenCooldownSeconds = 120
	policy.HalfOpen.ConsecutiveProbeSuccesses = 3
	policy.HalfOpen.ObservationSeconds = 600
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1, EffectiveThresholds: policy}
	probes := []storage.HealthObservation{
		{TargetID: 1, Source: "upstream", MatchConfidence: "active_probe", Success: true, StartedAt: now.Add(-90 * time.Second)},
		{TargetID: 1, Source: "upstream", MatchConfidence: "active_probe", Success: true, StartedAt: now.Add(-60 * time.Second)},
		{TargetID: 1, Source: "upstream", MatchConfidence: "active_probe", Success: true, StartedAt: now.Add(-30 * time.Second)},
	}
	open := &storage.HealthSnapshot{
		TargetID: 1, State: storage.HealthStateOpen, StateSince: now.Add(-3 * time.Minute),
	}

	halfOpen := evaluateTargetWithPolicy(target, probes, open, now.Add(-5*time.Minute), now, policy)
	if halfOpen.State != storage.HealthStateHalfOpen {
		t.Fatalf("state = %s, want half_open", halfOpen.State)
	}
	if !halfOpen.StateSince.Equal(now) {
		t.Fatalf("half-open state since = %s, want %s", halfOpen.StateSince, now)
	}
	halfOpen.StateSince = now.Add(-11 * time.Minute)
	recovered := evaluateTargetWithPolicy(target, probes, &halfOpen, now.Add(-15*time.Minute), now, policy)
	if recovered.State != storage.HealthStateHealthy {
		t.Fatalf("state = %s, want healthy", recovered.State)
	}
}

func TestEvaluateTargetReopensAtMaximumHalfOpenFailures(t *testing.T) {
	now := time.Now()
	policy := storage.DefaultHealthThresholdPolicy()
	policy.HalfOpen.MaximumFailures = 5
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1, EffectiveThresholds: policy}
	probes := make([]storage.HealthObservation, 0, policy.HalfOpen.MaximumFailures+1)
	for index := 0; index < policy.HalfOpen.MaximumFailures; index++ {
		probes = append(probes, storage.HealthObservation{
			TargetID: 1, Source: "upstream", MatchConfidence: "active_probe",
			Success: false, StartedAt: now.Add(-time.Duration(5-index) * time.Second),
		})
	}
	probes = append(probes, storage.HealthObservation{
		TargetID: 1, Source: "upstream", MatchConfidence: "active_probe",
		Success: true, StartedAt: now.Add(-time.Second),
	})
	previous := &storage.HealthSnapshot{
		TargetID: 1, State: storage.HealthStateHalfOpen, StateSince: now.Add(-time.Minute),
	}

	got := evaluateTargetWithPolicy(target, probes, previous, now.Add(-5*time.Minute), now, policy)
	if got.State != storage.HealthStateOpen {
		t.Fatalf("state = %s, want open", got.State)
	}
	if got.Reason != "恢复观察期间再次失败" {
		t.Fatalf("reason = %q", got.Reason)
	}
}

func TestRefreshSnapshotsLoadsRecoveryHistorySinceStateChange(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now()
	if err := repo.SyncTargets(1, []storage.HealthTarget{{
		DownstreamChannelID: 10, Name: "recovering", RemoteStatus: 1, Enabled: true,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	target := targets[0]

	settings, err := repo.Settings()
	if err != nil {
		t.Fatal(err)
	}
	settings.Thresholds.EvaluationWindowSeconds = 200
	settings.Thresholds.Unknown.StaleAfterSeconds = 300
	settings.Thresholds.HalfOpen.ObservationSeconds = 300
	settings.Thresholds.HalfOpen.MaximumFailures = 5
	if err := repo.UpdateSettings(*settings, []storage.HealthTargetSettingsUpdate{{
		ID: target.ID, Enabled: true,
	}}); err != nil {
		t.Fatal(err)
	}

	stateSince := now.Add(-10 * time.Minute)
	if _, err := repo.SaveSnapshot(&storage.HealthSnapshot{
		TargetID: target.ID, State: storage.HealthStateHalfOpen,
		Reason: "恢复观察中", StateSince: stateSince, EvaluatedAt: stateSince,
	}); err != nil {
		t.Fatal(err)
	}
	for index := 0; index < settings.Thresholds.HalfOpen.MaximumFailures; index++ {
		if err := repo.SaveObservation(&storage.HealthObservation{
			TargetID: target.ID, Source: "upstream",
			SourceRecordID:  "old-failure-" + time.Duration(index).String(),
			MatchConfidence: "active_probe", Success: false,
			StartedAt: stateSince.Add(time.Duration(index+1) * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.SaveObservation(&storage.HealthObservation{
		TargetID: target.ID, Source: "upstream", SourceRecordID: "recent-success",
		MatchConfidence: "active_probe", Success: true, StartedAt: now.Add(-time.Minute),
	}); err != nil {
		t.Fatal(err)
	}

	if err := NewService(repo, nil, nil, nil).refreshSnapshots(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	got, err := repo.Snapshot(target.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != storage.HealthStateOpen {
		t.Fatalf("state = %s, want open", got.State)
	}
	if got.Reason != "恢复观察期间再次失败" {
		t.Fatalf("reason = %q", got.Reason)
	}
}

func TestPreviewSettingsCountsChangedPendingAndManualOff(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now()
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{DownstreamChannelID: 10, Name: "manual-off", RemoteStatus: 1, Enabled: true},
		{DownstreamChannelID: 20, Name: "pending", RemoteStatus: 1, Enabled: true},
		{DownstreamChannelID: 30, Name: "open", RemoteStatus: 1, Enabled: true},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		if _, err := repo.SaveSnapshot(&storage.HealthSnapshot{
			TargetID: target.ID, State: storage.HealthStateHealthy,
			StateSince: now.Add(-time.Hour), EvaluatedAt: now.Add(-time.Minute),
		}); err != nil {
			t.Fatal(err)
		}
	}
	for index, target := range targets[1:] {
		failures := index*2 + 1
		for sample := 0; sample < failures; sample++ {
			if err := repo.SaveObservation(&storage.HealthObservation{
				TargetID: target.ID, Source: "downstream",
				SourceRecordID: target.Name + "-" + time.Duration(sample).String(),
				Success:        false, StartedAt: now.Add(-time.Duration(sample+1) * time.Second),
			}); err != nil {
				t.Fatal(err)
			}
		}
	}

	policy := storage.DefaultHealthThresholdPolicy()
	policy.Degraded.MinimumSamples = 1
	policy.Degraded.MinimumFailures = 1
	policy.Degraded.EnterForSeconds = 60
	settings := storage.HealthSettings{
		BackfillDelaySeconds: 90,
		PollIntervalSeconds:  30,
		Thresholds:           policy,
	}
	updates := []storage.HealthTargetSettingsUpdate{
		{ID: targets[0].ID, Enabled: false},
		{ID: targets[1].ID, Enabled: true},
		{ID: targets[2].ID, Enabled: true},
	}

	preview, err := NewService(repo, nil, nil, nil).PreviewSettings(settings, updates)
	if err != nil {
		t.Fatal(err)
	}
	if preview.Changed != 2 || preview.Pending != 1 || preview.ManualOff != 1 ||
		preview.Open != 1 || preview.Healthy != 1 {
		t.Fatalf("preview = %#v", preview)
	}
}

func TestSharedKeyCountsMarksAmbiguousBindings(t *testing.T) {
	service := &Service{}
	counts, err := service.sharedKeyCounts([]storage.HealthTarget{
		{UpstreamChannelID: 7, UpstreamKeyID: 9},
		{UpstreamChannelID: 7, UpstreamKeyID: 9},
		{UpstreamChannelID: 7, UpstreamKeyID: 10},
	})
	if err != nil {
		t.Fatal(err)
	}
	if counts[[2]int64{7, 9}] != 2 || counts[[2]int64{7, 10}] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
}

func TestCalculateOutputSpeedMatchesDownstreamUseTime(t *testing.T) {
	observation := storage.HealthObservation{
		CompletionTokens: int64Ptr(80),
		FirstTokenMS:     int64Ptr(1000),
		TotalLatencyMS:   int64Ptr(5000),
	}
	calculateOutputSpeed(&observation)
	if observation.OutputDurationMS == nil || *observation.OutputDurationMS != 5000 {
		t.Fatalf("output duration = %v, want 5000", observation.OutputDurationMS)
	}
	if observation.OutputTPS == nil || math.Abs(*observation.OutputTPS-16) > 0.0001 {
		t.Fatalf("output TPS = %v, want 16", observation.OutputTPS)
	}
	if !observation.OutputTPSEstimated {
		t.Fatal("output TPS should be marked estimated")
	}
}

func TestMergeUpstreamRecordPreservesDownstreamFailure(t *testing.T) {
	now := time.Now()
	observation := storage.HealthObservation{
		Source: "downstream", Success: false, ReconcileStatus: "pending",
		TotalLatencyMS: int64Ptr(3000), FirstTokenMS: int64Ptr(1000),
	}
	mergeUpstreamRecord(&observation, connectorUsageRecord(10, 20), now)

	if observation.Success {
		t.Fatal("upstream match must not turn downstream failure into success")
	}
	if observation.UpstreamRecordID == 0 || observation.ReconcileStatus != "matched" {
		t.Fatalf("reconciliation = %#v", observation)
	}
	if observation.OutputTPS == nil || math.Abs(*observation.OutputTPS-(20.0/3.0)) > 0.0001 {
		t.Fatalf("output TPS = %v, want %v", observation.OutputTPS, 20.0/3.0)
	}
}

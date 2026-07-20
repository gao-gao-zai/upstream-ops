package health

import (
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

func TestEvaluateTargetDoesNotOpenOnOneFailure(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{
		ID: 1, Enabled: true, RemoteStatus: 1, StaleAfterSeconds: 300,
		AvailabilityDegraded: 0.95, AvailabilityOpen: 0.80, TTFTDegradedMS: 8000,
	}
	got := evaluateTarget(target, []storage.HealthObservation{{
		TargetID: 1, Source: "downstream", Success: false, StartedAt: now.Add(-time.Minute),
	}}, nil, now.Add(-5*time.Minute), now)
	if got.State != storage.HealthStateHealthy {
		t.Fatalf("state = %s, want healthy", got.State)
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

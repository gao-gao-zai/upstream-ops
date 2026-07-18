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

func TestEvaluateTargetUsesDownstreamOnly(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{
		ID: 1, Enabled: true, RemoteStatus: 1, StaleAfterSeconds: 300,
		AvailabilityDegraded: 0.95, AvailabilityOpen: 0.80, TTFTDegradedMS: 8000,
	}
	rows := []storage.HealthObservation{{
		TargetID: 1, Source: "upstream", Success: true, StartedAt: now.Add(-time.Minute),
	}}

	got := evaluateTarget(target, rows, nil, now.Add(-5*time.Minute), now)
	if got.State != storage.HealthStateUnknown {
		t.Fatalf("state = %s, want unknown", got.State)
	}
	if got.Reason != "仅有上游补全数据，无法确认下游链路" {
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

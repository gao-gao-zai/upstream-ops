package health

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

type fakeHealthUpstream struct {
	mu           sync.Mutex
	usageCalls   int
	probeCalls   int
	result       *connector.HealthProbeResult
	probeResults []*connector.HealthProbeResult
	probeErr     error
}

func (f *fakeHealthUpstream) GetMarginUsage(context.Context, uint, connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.usageCalls++
	return &connector.MarginUsageResult{}, nil
}

func (f *fakeHealthUpstream) ProbeAPIKey(context.Context, uint, int64, connector.HealthProbeRequest) (*connector.HealthProbeResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.probeCalls++
	if len(f.probeResults) > 0 {
		result := f.probeResults[0]
		f.probeResults = f.probeResults[1:]
		return result, nil
	}
	return f.result, f.probeErr
}

func (f *fakeHealthUpstream) counts() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.usageCalls, f.probeCalls
}

type blockingHealthUpstream struct {
	mu        sync.Mutex
	active    int
	maxActive int
	calls     int
}

func (f *blockingHealthUpstream) GetMarginUsage(context.Context, uint, connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
	return &connector.MarginUsageResult{}, nil
}

func (f *blockingHealthUpstream) ProbeAPIKey(ctx context.Context, _ uint, _ int64, _ connector.HealthProbeRequest) (*connector.HealthProbeResult, error) {
	f.mu.Lock()
	f.calls++
	f.active++
	if f.active > f.maxActive {
		f.maxActive = f.active
	}
	f.mu.Unlock()

	<-ctx.Done()

	f.mu.Lock()
	f.active--
	f.mu.Unlock()
	return nil, ctx.Err()
}

func (f *blockingHealthUpstream) stats() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, f.maxActive
}

func openBackfillTestRepo(t *testing.T) *storage.Health {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "health-backfill.db"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return storage.NewHealth(db)
}

func TestObservationFromDownstreamPreservesActualRequestGroup(t *testing.T) {
	now := time.Now()
	observation := observationFromDownstream(storage.HealthTarget{
		ID: 7, DownstreamChannelID: 11, Name: "channel",
	}, downstream.HealthLog{
		ID: 19, Type: 2, ChannelID: 11, GroupName: " Plus ",
		CreatedAt: now, PromptTokens: 1, CompletionTokens: 1,
	}, now)

	if observation.DownstreamGroup != "Plus" {
		t.Fatalf("downstream group = %q, want Plus", observation.DownstreamGroup)
	}
}

func TestBackfillStaleTargetsRequiresExplicitEnableAndHonorsInterval(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{
			DownstreamChannelID: 10, Name: "disabled", RemoteStatus: 1,
			UpstreamChannelID: 1, UpstreamKeyID: 11, PollIntervalSeconds: 30,
		},
		{
			DownstreamChannelID: 20, Name: "enabled", RemoteStatus: 1,
			UpstreamChannelID: 2, UpstreamKeyID: 22, PollIntervalSeconds: 30,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
		},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	prompt, completion := int64(4), int64(2)
	firstToken, latency, outputDuration := int64(100), int64(500), int64(400)
	upstream := &fakeHealthUpstream{result: &connector.HealthProbeResult{
		StartedAt: now, StatusCode: 200, Success: true,
		FirstTokenMS: &firstToken, TotalLatencyMS: &latency, OutputDurationMS: &outputDuration,
		PromptTokens: &prompt, CompletionTokens: &completion,
	}}
	service := &Service{repo: repo, upstream: upstream}

	if err := service.backfillStaleTargets(context.Background(), targets, now, storage.HealthSettings{}); err != nil {
		t.Fatal(err)
	}
	_, probeCalls := upstream.counts()
	if probeCalls != 1 {
		t.Fatalf("probe calls = %d, want 1", probeCalls)
	}

	var enabled storage.HealthTarget
	for _, target := range targets {
		if target.AutoBackfillEnabled {
			enabled = target
		}
	}
	rows, err := repo.Observations([]uint{enabled.ID}, now.Add(-time.Second), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].MatchConfidence != "active_probe" ||
		rows[0].OutputTPS == nil || *rows[0].OutputTPS != 5 {
		t.Fatalf("observations = %#v", rows)
	}

	if err := service.backfillStaleTargets(context.Background(), targets, now.Add(10*time.Second), storage.HealthSettings{}); err != nil {
		t.Fatal(err)
	}
	_, probeCalls = upstream.counts()
	if probeCalls != 1 {
		t.Fatalf("probe calls after interval guard = %d, want 1", probeCalls)
	}
}

func TestDueBackfillTargetsUsesHealthStateIntervals(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{
			DownstreamChannelID: 10, Name: "healthy", RemoteStatus: 1,
			UpstreamChannelID: 1, UpstreamKeyID: 11,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
		},
		{
			DownstreamChannelID: 20, Name: "half-open", RemoteStatus: 1,
			UpstreamChannelID: 2, UpstreamKeyID: 22,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
		},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		state := storage.HealthStateHealthy
		if target.Name == "half-open" {
			state = storage.HealthStateHalfOpen
		}
		if _, err := repo.SaveSnapshot(&storage.HealthSnapshot{
			TargetID: target.ID, State: state, Reason: "test",
			StateSince: now.Add(-time.Minute), WindowStart: now.Add(-time.Minute),
			WindowEnd: now, EvaluatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		if err := repo.SaveObservation(&storage.HealthObservation{
			TargetID: target.ID, Source: "upstream", SourceRecordID: "previous",
			DownstreamChannelID: target.DownstreamChannelID, ChannelName: target.Name,
			Success: true, StartedAt: now.Add(-30 * time.Second),
			ReconcileStatus: "complete", CollectedAt: now.Add(-30 * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
	}

	service := &Service{repo: repo}
	due, err := service.dueBackfillTargets(context.Background(), targets, now, storage.HealthSettings{
		BackfillIntervalHealthySeconds:  120,
		BackfillIntervalHalfOpenSeconds: 15,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(due) != 1 || due[0].Name != "half-open" {
		t.Fatalf("due targets = %#v, want half-open only", due)
	}
}

func TestReconcilePendingSkipsChannelsWithoutAutoBackfill(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Second)
	if err := repo.SyncTargets(1, []storage.HealthTarget{{
		DownstreamChannelID: 10, Name: "disabled", RemoteStatus: 1,
		UpstreamChannelID: 1, UpstreamKeyID: 11, BackfillDelaySeconds: 10,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.SaveObservation(&storage.HealthObservation{
		TargetID: targets[0].ID, Source: "downstream", SourceRecordID: "pending-1",
		DownstreamChannelID: 10, ChannelName: "disabled", Success: true,
		StartedAt: now.Add(-time.Minute), ReconcileStatus: "pending", CollectedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	upstream := &fakeHealthUpstream{}
	service := &Service{repo: repo, upstream: upstream}
	if err := service.reconcilePending(context.Background(), targets, now); err != nil {
		t.Fatal(err)
	}
	usageCalls, _ := upstream.counts()
	if usageCalls != 0 {
		t.Fatalf("usage calls = %d, want 0", usageCalls)
	}
}

func TestProbeWithRetryPreservesTransientFailureBeforeSuccess(t *testing.T) {
	first := &connector.HealthProbeResult{StatusCode: 503, Success: false, ErrorMessage: "temporary unavailable"}
	second := &connector.HealthProbeResult{StatusCode: 200, Success: true}
	upstream := &fakeHealthUpstream{probeResults: []*connector.HealthProbeResult{first, second}}
	service := &Service{upstream: upstream}

	attempts, err := service.probeWithRetry(context.Background(), storage.HealthTarget{
		UpstreamChannelID: 1, UpstreamKeyID: 2,
	}, connector.HealthProbeRequest{Model: "probe", APIFormat: connector.HealthProbeAPIFormatOpenAIChat})
	if err != nil {
		t.Fatal(err)
	}
	_, probeCalls := upstream.counts()
	if len(attempts) != 2 || attempts[0] != first || attempts[1] != second || probeCalls != 2 {
		t.Fatalf("attempts = %#v, probe calls = %d", attempts, probeCalls)
	}
}

func TestProbeWithRetryStopsAfterThreeTransientFailures(t *testing.T) {
	upstream := &fakeHealthUpstream{probeResults: []*connector.HealthProbeResult{
		{StatusCode: 503, Success: false},
		{StatusCode: 502, Success: false},
		{StatusCode: 504, Success: false},
	}}
	service := &Service{upstream: upstream}

	attempts, err := service.probeWithRetry(context.Background(), storage.HealthTarget{
		UpstreamChannelID: 1, UpstreamKeyID: 2,
	}, connector.HealthProbeRequest{Model: "probe", APIFormat: connector.HealthProbeAPIFormatOpenAIChat})
	if err != nil {
		t.Fatal(err)
	}
	_, probeCalls := upstream.counts()
	if len(attempts) != 3 || attempts[2] == nil || attempts[2].StatusCode != 504 || probeCalls != 3 {
		t.Fatalf("attempts = %#v, probe calls = %d", attempts, probeCalls)
	}
}

func TestProbeWithRetryPreservesTransportErrorAttempt(t *testing.T) {
	upstream := &fakeHealthUpstream{probeErr: context.DeadlineExceeded}
	service := &Service{upstream: upstream}

	attempts, err := service.probeWithRetry(context.Background(), storage.HealthTarget{
		UpstreamChannelID: 1, UpstreamKeyID: 2,
	}, connector.HealthProbeRequest{Model: "probe", APIFormat: connector.HealthProbeAPIFormatOpenAIChat})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context deadline exceeded", err)
	}
	if len(attempts) != 1 || attempts[0].Success ||
		attempts[0].ErrorMessage != context.DeadlineExceeded.Error() ||
		attempts[0].StartedAt.IsZero() {
		t.Fatalf("attempts = %#v, want one persisted transport failure", attempts)
	}
}

func TestBackfillStaleTargetsPersistsEveryProbeAttempt(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	if err := repo.SyncTargets(1, []storage.HealthTarget{{
		DownstreamChannelID: 20, Name: "retry-counted", RemoteStatus: 1,
		UpstreamChannelID: 2, UpstreamKeyID: 22, PollIntervalSeconds: 30,
		AutoBackfillEnabled: true, BackfillModel: "probe-model",
		BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	upstream := &fakeHealthUpstream{probeResults: []*connector.HealthProbeResult{
		{StartedAt: now, StatusCode: 503, Success: false},
		{StartedAt: now.Add(time.Millisecond), StatusCode: 502, Success: false},
		{StartedAt: now.Add(2 * time.Millisecond), StatusCode: 200, Success: true},
	}}
	service := &Service{repo: repo, upstream: upstream}

	if err := service.backfillStaleTargets(context.Background(), targets, now, storage.HealthSettings{}); err != nil {
		t.Fatal(err)
	}
	rows, err := repo.Observations([]uint{targets[0].ID}, now.Add(-time.Second), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("observations = %d, want 3", len(rows))
	}
	metrics := summarize(rows)
	if metrics.RequestCount != 3 || metrics.SuccessCount != 1 || metrics.FailureCount != 2 {
		t.Fatalf("metrics = %#v, want 3 requests with 2 failures and 1 success", metrics)
	}
}

func TestClassifyErrorRecognizesContextDeadline(t *testing.T) {
	if got := classifyError(200, context.DeadlineExceeded.Error()); got != "timeout" {
		t.Fatalf("error class = %q, want timeout", got)
	}
}

func TestBackfillStaleTargetsPersistsProbeTransportFailure(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	if err := repo.SyncTargets(1, []storage.HealthTarget{{
		DownstreamChannelID: 20, Name: "timeout", RemoteStatus: 1,
		UpstreamChannelID: 2, UpstreamKeyID: 22, PollIntervalSeconds: 30,
		AutoBackfillEnabled: true, BackfillModel: "probe-model",
		BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	service := &Service{
		repo: repo,
		upstream: &fakeHealthUpstream{
			probeErr: context.DeadlineExceeded,
		},
	}

	if err := service.backfillStaleTargets(context.Background(), targets, now, storage.HealthSettings{}); err == nil {
		t.Fatal("expected probe error")
	}
	rows, err := repo.Observations([]uint{targets[0].ID}, now.Add(-time.Second), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Success || rows[0].MatchConfidence != "active_probe" ||
		rows[0].FailureOrigin != "upstream_probe" {
		t.Fatalf("observations = %#v", rows)
	}
}

func TestBackfillStaleTargetsStopsWhenParentContextIsCanceled(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	if err := repo.SyncTargets(1, []storage.HealthTarget{{
		DownstreamChannelID: 20, Name: "canceled", RemoteStatus: 1,
		UpstreamChannelID: 2, UpstreamKeyID: 22, PollIntervalSeconds: 30,
		AutoBackfillEnabled: true, BackfillModel: "probe-model",
		BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	upstream := &fakeHealthUpstream{}
	service := &Service{repo: repo, upstream: upstream}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := service.backfillStaleTargets(ctx, targets, now, storage.HealthSettings{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("backfill error = %v, want context canceled", err)
	}
	_, probeCalls := upstream.counts()
	if probeCalls != 0 {
		t.Fatalf("probe calls = %d, want 0", probeCalls)
	}
	rows, err := repo.Observations([]uint{targets[0].ID}, now.Add(-time.Second), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("observations = %#v, want none", rows)
	}
}

func TestBackfillStaleTargetsUsesBoundedConcurrencyAndPerTargetTimeout(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	targetsToSync := make([]storage.HealthTarget, 0, 4)
	for i := 0; i < 4; i++ {
		targetsToSync = append(targetsToSync, storage.HealthTarget{
			DownstreamChannelID: int64(20 + i), Name: "timeout", RemoteStatus: 1,
			UpstreamChannelID: 2, UpstreamKeyID: int64(22 + i), PollIntervalSeconds: 30,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
		})
	}
	if err := repo.SyncTargets(1, targetsToSync, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	upstream := &blockingHealthUpstream{}
	service := &Service{
		repo: repo, upstream: upstream,
		probeTimeout: 20 * time.Millisecond,
	}

	if err := service.backfillStaleTargets(context.Background(), targets, now, storage.HealthSettings{
		ProbeConcurrency: 2,
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("backfill error = %v, want deadline exceeded", err)
	}
	calls, maxActive := upstream.stats()
	if calls != 4 {
		t.Fatalf("probe calls = %d, want 4", calls)
	}
	if maxActive != 2 {
		t.Fatalf("max active probes = %d, want 2", maxActive)
	}
	rows, err := repo.Observations(storage.SortedTargetIDs(targets), now.Add(-time.Second), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 4 {
		t.Fatalf("observations = %d, want 4", len(rows))
	}
}

func TestHealthCollectionExecutionSettingsAreUsed(t *testing.T) {
	service := &Service{}
	settings := storage.HealthSettings{
		ProbeConcurrency:      7,
		ProbeTimeoutSeconds:   45,
		CollectTimeoutSeconds: 480,
	}
	if got := service.activeProbeConcurrency(settings); got != 7 {
		t.Fatalf("probe concurrency = %d, want 7", got)
	}
	if got := service.activeProbeTimeout(settings); got != 45*time.Second {
		t.Fatalf("probe timeout = %s, want 45s", got)
	}
	if got := service.activeCollectTimeout(settings); got != 8*time.Minute {
		t.Fatalf("collect timeout = %s, want 8m", got)
	}
}

func TestSettingsIncludesDownstreamGroups(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now()
	if err := repo.SyncTargets(1, []storage.HealthTarget{{
		DownstreamChannelID: 10, Name: "grouped", RemoteStatus: 1,
		DownstreamGroups: storage.EncodeHealthTargetGroups([]string{"vip", "beta"}),
	}}, now); err != nil {
		t.Fatal(err)
	}
	service := &Service{repo: repo}
	settings, err := service.Settings(false)
	if err != nil {
		t.Fatal(err)
	}
	if len(settings.Targets) != 1 || len(settings.Targets[0].DownstreamGroups) != 2 ||
		settings.Targets[0].DownstreamGroups[0] != "beta" ||
		settings.Targets[0].DownstreamGroups[1] != "vip" {
		t.Fatalf("settings targets = %#v", settings.Targets)
	}
}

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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type fakeHealthUpstream struct {
	lastRequest  connector.HealthProbeRequest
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

func (f *fakeHealthUpstream) ProbeAPIKey(_ context.Context, _ uint, _ int64, request connector.HealthProbeRequest) (*connector.HealthProbeResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.probeCalls++
	f.lastRequest = request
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
	repo, _ := openBackfillTestRepoWithDB(t)
	return repo
}

func openBackfillTestRepoWithDB(t *testing.T) (*storage.Health, *gorm.DB) {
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
	require.NoError(t, db.Create(&[]storage.Channel{
		{ID: 7, Name: "fixture-upstream-7", Type: storage.ChannelTypeNewAPI, SiteURL: "https://fixture-seven.invalid"},
		{ID: 8, Name: "fixture-upstream-8", Type: storage.ChannelTypeNewAPI, SiteURL: "https://fixture-eight.invalid"},
	}).Error)
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return storage.NewHealth(db), db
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

func TestBackfillStaleTargetsDeduplicatesIdenticalProbeConfiguration(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{
			DownstreamChannelID: 10, Name: "channel-a", RemoteStatus: 1,
			UpstreamChannelID: 7, UpstreamKeyID: 70,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat:  connector.HealthProbeAPIFormatOpenAIChat,
			BackfillProbeGroup: "shared",
		},
		{
			DownstreamChannelID: 20, Name: "channel-b", RemoteStatus: 1,
			UpstreamChannelID: 7, UpstreamKeyID: 70,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat:  connector.HealthProbeAPIFormatOpenAIChat,
			BackfillProbeGroup: "shared",
		},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	upstream := &fakeHealthUpstream{result: &connector.HealthProbeResult{
		StartedAt: now, StatusCode: 200, Success: true,
	}}
	service := &Service{repo: repo, upstream: upstream}

	if err := service.backfillStaleTargets(context.Background(), targets, now, storage.HealthSettings{}); err != nil {
		t.Fatal(err)
	}
	_, probeCalls := upstream.counts()
	if probeCalls != 1 {
		t.Fatalf("probe calls = %d, want 1", probeCalls)
	}
	rows, err := repo.Observations(storage.SortedTargetIDs(targets), now.Add(-time.Second), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("observations = %d, want 2", len(rows))
	}
	observedTargets := make(map[uint]int, len(targets))
	for _, row := range rows {
		if row.Source != "upstream" || row.MatchConfidence != "active_probe" || !row.Success {
			t.Fatalf("observation = %#v", row)
		}
		observedTargets[row.TargetID]++
	}
	for _, target := range targets {
		if observedTargets[target.ID] != 1 {
			t.Fatalf("target %d observations = %d, want 1", target.ID, observedTargets[target.ID])
		}
	}
}

func TestBackfillStaleTargetsUsesProbePlanAndKeepsMemberFreshnessIndependent(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{DownstreamChannelID: 10, Name: "hot", RemoteStatus: 1},
		{DownstreamChannelID: 20, Name: "quiet", RemoteStatus: 1},
		{DownstreamChannelID: 30, Name: "unassigned", RemoteStatus: 1},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := repo.CreateProbePlan(storage.HealthProbePlan{
		Name: "shared", Enabled: true,
		UpstreamChannelID: 7, UpstreamKeyID: 70,
		MaxOutputTokens: 85, ReasoningEffort: "low",
		Model: "probe-model", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	})
	if err != nil {
		t.Fatal(err)
	}
	settings, err := repo.Settings()
	if err != nil {
		t.Fatal(err)
	}
	updates := make([]storage.HealthTargetSettingsUpdate, 0, 3)
	for _, target := range targets {
		update := storage.HealthTargetSettingsUpdate{ID: target.ID, Enabled: true}
		if target.Name != "unassigned" {
			update.ProbePlanID = &plan.ID
		}
		updates = append(updates, update)
	}
	if err := repo.UpdateSettings(*settings, updates); err != nil {
		t.Fatal(err)
	}
	targets, err = repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	var hot, quiet, unassigned storage.HealthTarget
	for _, target := range targets {
		switch target.Name {
		case "hot":
			hot = target
		case "quiet":
			quiet = target
		case "unassigned":
			unassigned = target
		}
	}
	if err := repo.SaveObservation(&storage.HealthObservation{
		TargetID: hot.ID, Source: "downstream", SourceRecordID: "recent-hot",
		DownstreamChannelID: hot.DownstreamChannelID, ChannelName: hot.Name,
		Success: true, StartedAt: now.Add(-time.Second), CollectedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	upstream := &fakeHealthUpstream{result: &connector.HealthProbeResult{
		StartedAt: now, StatusCode: 200, Success: true,
	}}
	service := &Service{repo: repo, upstream: upstream}
	if err := service.backfillStaleTargets(context.Background(), targets, now, *settings); err != nil {
		t.Fatal(err)
	}
	_, probeCalls := upstream.counts()
	if probeCalls != 1 {
		t.Fatalf("probe calls = %d, want one physical probe for the quiet due member", probeCalls)
	}
	require.Equal(t, 85, upstream.lastRequest.MaxOutputTokens)
	require.Equal(t, "low", upstream.lastRequest.ReasoningEffort)
	rows, err := repo.Observations(storage.SortedTargetIDs(targets), now.Add(-time.Minute), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	upstreamByTarget := make(map[uint]int)
	for _, row := range rows {
		if row.Source == "upstream" {
			upstreamByTarget[row.TargetID]++
			if row.ProbeRequestID == "" || row.ProbePlanID == nil || *row.ProbePlanID != plan.ID {
				t.Fatalf("probe attribution = %#v, want physical request ID and plan %d", row, plan.ID)
			}
		}
	}
	if upstreamByTarget[hot.ID] != 0 || upstreamByTarget[quiet.ID] != 1 || upstreamByTarget[unassigned.ID] != 0 {
		t.Fatalf("upstream observations by target = %#v", upstreamByTarget)
	}
}

func TestRunBackfillProbesRequiresManualGroupAndExactConfiguration(t *testing.T) {
	base := storage.HealthTarget{
		ID: 1, UpstreamChannelID: 7, UpstreamKeyID: 70,
		BackfillModel:      "probe-model",
		BackfillAPIFormat:  connector.HealthProbeAPIFormatOpenAIChat,
		BackfillProbeGroup: "shared",
	}
	same := base
	same.ID = 2
	same.BackfillModel = " probe-model "
	same.BackfillAPIFormat = " " + connector.HealthProbeAPIFormatOpenAIChat + " "
	differentChannel := base
	differentChannel.ID = 3
	differentChannel.UpstreamChannelID = 8
	differentKey := base
	differentKey.ID = 4
	differentKey.UpstreamKeyID = 71
	differentModel := base
	differentModel.ID = 5
	differentModel.BackfillModel = "other-model"
	differentFormat := base
	differentFormat.ID = 6
	differentFormat.BackfillAPIFormat = connector.HealthProbeAPIFormatOpenAIResponses
	ungroupedA := base
	ungroupedA.ID = 7
	ungroupedA.BackfillProbeGroup = ""
	ungroupedB := ungroupedA
	ungroupedB.ID = 8

	upstream := &fakeHealthUpstream{result: &connector.HealthProbeResult{
		StartedAt: time.Now(), StatusCode: 200, Success: true,
	}}
	service := &Service{upstream: upstream}
	outcomes := 0
	for range service.runBackfillProbes(context.Background(), []storage.HealthTarget{
		base, same, differentChannel, differentKey, differentModel, differentFormat, ungroupedA, ungroupedB,
	}, storage.HealthSettings{}) {
		outcomes++
	}

	_, probeCalls := upstream.counts()
	if probeCalls != 7 {
		t.Fatalf("probe calls = %d, want 7", probeCalls)
	}
	if outcomes != 7 {
		t.Fatalf("outcomes = %d, want 7 physical probe groups", outcomes)
	}
}

func TestBackfillStaleTargetsHotChannelDoesNotSuppressQuietChannel(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{
			DownstreamChannelID: 10, Name: "hot", RemoteStatus: 1,
			UpstreamChannelID: 7, UpstreamKeyID: 70,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat:  connector.HealthProbeAPIFormatOpenAIChat,
			BackfillProbeGroup: "shared",
		},
		{
			DownstreamChannelID: 20, Name: "quiet", RemoteStatus: 1,
			UpstreamChannelID: 7, UpstreamKeyID: 70,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat:  connector.HealthProbeAPIFormatOpenAIChat,
			BackfillProbeGroup: "shared",
		},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	var hot storage.HealthTarget
	for _, target := range targets {
		if target.Name == "hot" {
			hot = target
		}
	}
	if err := repo.SaveObservation(&storage.HealthObservation{
		TargetID: hot.ID, Source: "downstream", SourceRecordID: "recent-request",
		DownstreamChannelID: hot.DownstreamChannelID, ChannelName: hot.Name,
		Success: true, StartedAt: now, ReconcileStatus: "complete", CollectedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	upstream := &fakeHealthUpstream{result: &connector.HealthProbeResult{
		StartedAt: now, StatusCode: 200, Success: true,
	}}
	service := &Service{repo: repo, upstream: upstream}

	if err := service.backfillStaleTargets(context.Background(), targets, now, storage.HealthSettings{}); err != nil {
		t.Fatal(err)
	}
	_, probeCalls := upstream.counts()
	if probeCalls != 1 {
		t.Fatalf("probe calls = %d, want 1 for quiet channel", probeCalls)
	}
	rows, err := repo.Observations(storage.SortedTargetIDs(targets), now.Add(-time.Second), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	upstreamByTarget := make(map[uint]int)
	for _, row := range rows {
		if row.Source == "upstream" {
			upstreamByTarget[row.TargetID]++
		}
	}
	for _, target := range targets {
		want := 1
		if target.Name == "hot" {
			want = 0
		}
		if upstreamByTarget[target.ID] != want {
			t.Fatalf("target %q upstream observations = %d, want %d", target.Name, upstreamByTarget[target.ID], want)
		}
	}
}

func TestDueBackfillTargetsCancelsFreshnessQuery(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var queryCtx context.Context
	require.NoError(t, db.Callback().Row().Before("gorm:row").Register("test:cancel-freshness", func(tx *gorm.DB) {
		queryCtx = tx.Statement.Context
		cancel()
	}))
	target := storage.HealthTarget{
		ID: 1, AutoBackfillEnabled: true, UpstreamChannelID: 7, UpstreamKeyID: 8,
		BackfillModel: "fixture", BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}
	service := &Service{repo: repo}
	due, err := service.dueBackfillTargets(ctx, []storage.HealthTarget{target}, time.Now(), storage.HealthSettings{})
	require.NotNil(t, queryCtx)
	require.ErrorIs(t, queryCtx.Err(), context.Canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, due)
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
			MatchConfidence:     "active_probe",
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
	if len(attempts) != 2 || attempts[0].result != first || attempts[1].result != second ||
		attempts[0].requestID == "" || attempts[0].requestID == attempts[1].requestID || probeCalls != 2 {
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
	if len(attempts) != 3 || attempts[2].result == nil || attempts[2].result.StatusCode != 504 || probeCalls != 3 {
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
	if len(attempts) != 1 || attempts[0].result == nil || attempts[0].result.Success ||
		attempts[0].result.ErrorMessage != context.DeadlineExceeded.Error() ||
		attempts[0].result.StartedAt.IsZero() || attempts[0].requestID == "" {
		t.Fatalf("attempts = %#v, want one persisted transport failure", attempts)
	}
}

func TestBackfillRetainsKeyDiagnosticsWithoutChangingAvailability(t *testing.T) {
	for _, origin := range []string{"probe_unavailable", "probe_key_invalid"} {
		t.Run(origin, func(t *testing.T) {
			repo := openBackfillTestRepo(t)
			now := time.Now().Truncate(time.Millisecond)
			require.NoError(t, repo.SyncTargets(1, []storage.HealthTarget{{
				DownstreamChannelID: 20, Name: "key-diagnostic", RemoteStatus: 1,
				UpstreamChannelID: 2, UpstreamKeyID: 22, PollIntervalSeconds: 30,
				AutoBackfillEnabled: true, BackfillModel: "probe-model",
				BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
			}}, now))
			targets, err := repo.ListTargets(false)
			require.NoError(t, err)
			upstream := &fakeHealthUpstream{}
			if origin == "probe_unavailable" {
				upstream.probeErr = errors.Join(connector.ErrHealthProbeUnavailable, errors.New("token=diagnostic-secret"))
			} else {
				upstream.probeResults = []*connector.HealthProbeResult{{StartedAt: now, StatusCode: 401, FailureOrigin: origin, ErrorMessage: "invalid sk-diagnostic-secret"}}
			}
			service := &Service{repo: repo, upstream: upstream}
			err = service.backfillStaleTargets(context.Background(), targets, now, storage.HealthSettings{})
			if origin == "probe_unavailable" {
				require.ErrorIs(t, err, connector.ErrHealthProbeUnavailable)
			} else {
				require.NoError(t, err)
			}
			rows, err := repo.Observations([]uint{targets[0].ID}, now.Add(-time.Second), now.Add(time.Second))
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.Equal(t, origin, rows[0].FailureOrigin)
			assert.NotContains(t, rows[0].ErrorMessage, "diagnostic-secret")
			assert.Empty(t, filterHealthRelevant(rows, storage.DefaultHealthThresholdPolicy()))
			_, calls := upstream.counts()
			assert.Equal(t, 1, calls)
			// Historical provider failures keep their prior semantics.
			assert.True(t, healthRelevantObservation(storage.HealthObservation{Source: "upstream", FailureOrigin: "upstream_probe", StatusCode: 401}, storage.DefaultHealthThresholdPolicy()))
		})
	}
}

func TestProbeRetriesOneHealthVerdict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		success bool
		code    int
	}{
		{"eventual success", true, 200},
		{"exhausted retries", false, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := openBackfillTestRepo(t)
			now := time.Now().Truncate(time.Millisecond)
			start, end := now.Add(-time.Second), now.Add(time.Minute)
			require.NoError(t, repo.SyncTargets(1, []storage.HealthTarget{{
				DownstreamChannelID: 20, Name: "retry-counted", RemoteStatus: 1,
				UpstreamChannelID: 2, UpstreamKeyID: 22, PollIntervalSeconds: 30,
				AutoBackfillEnabled: true, BackfillModel: "probe-model",
				BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
			}}, now))
			targets, err := repo.ListTargets(false)
			require.NoError(t, err)
			require.Len(t, targets, 1)
			id := targets[0].ID
			ids := []uint{id}
			tokens := int64(7)
			upstream := &fakeHealthUpstream{probeResults: []*connector.HealthProbeResult{
				{StartedAt: now, StatusCode: 503, PromptTokens: &tokens},
				{StartedAt: now.Add(time.Millisecond), StatusCode: 502, PromptTokens: &tokens},
				{StartedAt: now.Add(2 * time.Millisecond), StatusCode: tc.code, Success: tc.success, PromptTokens: &tokens},
			}}
			service := &Service{repo: repo, upstream: upstream}
			require.NoError(t, service.backfillStaleTargets(context.Background(), targets, now, storage.HealthSettings{}))
			_, calls := upstream.counts()
			require.Equal(t, 3, calls)

			rows, err := repo.MetricObservations(ids, start, end)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			metrics := summarize(rows)
			assert.Equal(t, 1, metrics.RequestCount)
			assert.Equal(t, tc.success, rows[0].Success)
			assert.Equal(t, tc.code, rows[0].StatusCode)
			if tc.success {
				assert.Equal(t, 0, metrics.FailureCount)
				assert.Equal(t, 1, metrics.SuccessCount)
			} else {
				assert.Equal(t, 1, metrics.FailureCount)
				assert.Equal(t, 0, metrics.SuccessCount)
			}
			overview, err := repo.OverviewObservationsBounded(ids, start, end, 2)
			require.NoError(t, err)
			require.Len(t, overview, 1)
			page, total, err := repo.ObservationsPage(id, start, end, 1, 1)
			require.NoError(t, err)
			require.Len(t, page, 1)
			assert.Equal(t, int64(1), total)
			assert.Equal(t, tc.success, page[0].Success)
			recovery, err := repo.RecoveryObservations(id, start, end, storage.DefaultHealthThresholdPolicy())
			require.NoError(t, err)
			require.Len(t, recovery, 1)
			assert.Equal(t, tc.success, recovery[0].Success)
			assert.False(t, halfOpenFailureLimitReached(recovery, 2), "one probe cannot exhaust a two-failure recovery budget")
			assert.Equal(t, metrics.FailureCount, consecutiveFailures(recovery))
			target := targets[0]
			target.Enabled = true
			snapshot := evaluateTargetWithPolicy(target, rows, nil, start, now.Add(5*time.Second), storage.DefaultHealthThresholdPolicy())
			assert.Equal(t, 1, snapshot.RequestCount)
			assert.Equal(t, 1, snapshot.UpstreamCount)
			assert.Equal(t, metrics.FailureCount, snapshot.FailureCount)

			physical, err := repo.ProbeConsumptionObservations(start, end)
			require.NoError(t, err)
			require.Len(t, physical, 3)
			cost := aggregateProbeConsumptionAggregates(physical, nil, nil)
			assert.Equal(t, 3, cost.Total.RequestCount)
			assert.Equal(t, int64(21), cost.Total.TotalTokens)

			// A separate invocation with the same timestamp is a new probe.
			upstream.result = &connector.HealthProbeResult{StartedAt: rows[0].StartedAt, Success: true, StatusCode: 200}
			require.NoError(t, service.backfillStaleTargets(context.Background(), targets, now.Add(5*time.Minute), storage.HealthSettings{}))
			rows, err = repo.MetricObservations(ids, start, end)
			require.NoError(t, err)
			require.Len(t, rows, 2)
		})
	}
}

func TestSharedProbeRetriesOneVerdictPerTarget(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{
			DownstreamChannelID: 10, Name: "channel-a", RemoteStatus: 1,
			UpstreamChannelID: 7, UpstreamKeyID: 70,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat:  connector.HealthProbeAPIFormatOpenAIChat,
			BackfillProbeGroup: "shared",
		},
		{
			DownstreamChannelID: 20, Name: "channel-b", RemoteStatus: 1,
			UpstreamChannelID: 7, UpstreamKeyID: 70,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat:  connector.HealthProbeAPIFormatOpenAIChat,
			BackfillProbeGroup: "shared",
		},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	upstream := &fakeHealthUpstream{probeResults: []*connector.HealthProbeResult{
		{StartedAt: now, StatusCode: 503, Success: false},
		{StartedAt: now.Add(time.Millisecond), StatusCode: 200, Success: true},
	}}
	service := &Service{repo: repo, upstream: upstream}

	if err := service.backfillStaleTargets(context.Background(), targets, now, storage.HealthSettings{}); err != nil {
		t.Fatal(err)
	}
	_, probeCalls := upstream.counts()
	if probeCalls != 2 {
		t.Fatalf("probe calls = %d, want 2 retry attempts for one physical group", probeCalls)
	}
	rows, err := repo.Observations(storage.SortedTargetIDs(targets), now.Add(-time.Second), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	require.Len(t, rows, 2)
	assert.NotEqual(t, rows[0].TargetID, rows[1].TargetID)
	assert.True(t, rows[0].Success && rows[1].Success)
	assert.NotEmpty(t, rows[0].ProbeRequestID)
	assert.Equal(t, rows[0].ProbeRequestID, rows[1].ProbeRequestID)

	physical, err := repo.ProbeConsumptionObservations(now.Add(-time.Second), now.Add(time.Second))
	require.NoError(t, err)
	require.Len(t, physical, 4)
	total := aggregateProbeConsumptionAggregates(physical, nil, nil).Total
	assert.Equal(t, 2, total.RequestCount)
	assert.Equal(t, 1, total.SuccessCount)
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

func TestBackfillStaleTargetsUsesBoundedConcurrencyPerPhysicalProbeGroup(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Millisecond)
	targetsToSync := make([]storage.HealthTarget, 0, 4)
	for i := 0; i < 4; i++ {
		keyID := int64(22 + i)
		probeGroup := ""
		if i == 1 {
			keyID = 22
		}
		if i < 2 {
			probeGroup = "shared"
		}
		targetsToSync = append(targetsToSync, storage.HealthTarget{
			DownstreamChannelID: int64(20 + i), Name: "timeout", RemoteStatus: 1,
			UpstreamChannelID: 2, UpstreamKeyID: keyID, PollIntervalSeconds: 30,
			AutoBackfillEnabled: true, BackfillModel: "probe-model",
			BackfillAPIFormat:  connector.HealthProbeAPIFormatOpenAIChat,
			BackfillProbeGroup: probeGroup,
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
	if calls != 3 {
		t.Fatalf("probe calls = %d, want 3 physical groups", calls)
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

package health

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

type fakeHealthUpstream struct {
	usageCalls   int
	probeCalls   int
	result       *connector.HealthProbeResult
	probeResults []*connector.HealthProbeResult
}

func (f *fakeHealthUpstream) GetMarginUsage(context.Context, uint, connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
	f.usageCalls++
	return &connector.MarginUsageResult{}, nil
}

func (f *fakeHealthUpstream) ProbeAPIKey(context.Context, uint, int64, connector.HealthProbeRequest) (*connector.HealthProbeResult, error) {
	f.probeCalls++
	if len(f.probeResults) > 0 {
		result := f.probeResults[0]
		f.probeResults = f.probeResults[1:]
		return result, nil
	}
	return f.result, nil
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

	if err := service.backfillStaleTargets(context.Background(), targets, now); err != nil {
		t.Fatal(err)
	}
	if upstream.probeCalls != 1 {
		t.Fatalf("probe calls = %d, want 1", upstream.probeCalls)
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

	if err := service.backfillStaleTargets(context.Background(), targets, now.Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if upstream.probeCalls != 1 {
		t.Fatalf("probe calls after interval guard = %d, want 1", upstream.probeCalls)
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
	if upstream.usageCalls != 0 {
		t.Fatalf("usage calls = %d, want 0", upstream.usageCalls)
	}
}

func TestProbeWithRetryIgnoresOneTransientFailure(t *testing.T) {
	first := &connector.HealthProbeResult{StatusCode: 503, Success: false, ErrorMessage: "temporary unavailable"}
	second := &connector.HealthProbeResult{StatusCode: 200, Success: true}
	upstream := &fakeHealthUpstream{probeResults: []*connector.HealthProbeResult{first, second}}
	service := &Service{upstream: upstream}

	result, err := service.probeWithRetry(context.Background(), storage.HealthTarget{
		UpstreamChannelID: 1, UpstreamKeyID: 2,
	}, connector.HealthProbeRequest{Model: "probe", APIFormat: connector.HealthProbeAPIFormatOpenAIChat})
	if err != nil {
		t.Fatal(err)
	}
	if result != second || upstream.probeCalls != 2 {
		t.Fatalf("result = %#v, probe calls = %d", result, upstream.probeCalls)
	}
}

func TestProbeWithRetryStopsAfterThreeTransientFailures(t *testing.T) {
	upstream := &fakeHealthUpstream{probeResults: []*connector.HealthProbeResult{
		{StatusCode: 503, Success: false},
		{StatusCode: 502, Success: false},
		{StatusCode: 504, Success: false},
	}}
	service := &Service{upstream: upstream}

	result, err := service.probeWithRetry(context.Background(), storage.HealthTarget{
		UpstreamChannelID: 1, UpstreamKeyID: 2,
	}, connector.HealthProbeRequest{Model: "probe", APIFormat: connector.HealthProbeAPIFormatOpenAIChat})
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || result.StatusCode != 504 || upstream.probeCalls != 3 {
		t.Fatalf("result = %#v, probe calls = %d", result, upstream.probeCalls)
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

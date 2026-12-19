package health

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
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

type nativePassiveHealthSource struct{ channels []downstream.RemoteChannel }

func (nativePassiveHealthSource) NativeDataEnabled() bool { return true }

func (nativePassiveHealthSource) Get() (*storage.Downstream, error) {
	return &storage.Downstream{ID: 1, Enabled: true}, nil
}
func (f nativePassiveHealthSource) ListChannels(context.Context) ([]downstream.RemoteChannel, error) {
	if f.channels != nil {
		return f.channels, nil
	}
	return []downstream.RemoteChannel{{ID: 10, Name: "native", Status: 1, Binding: &storage.DownstreamKeyBinding{UpstreamChannelID: 7, UpstreamKeyID: 8}}}, nil
}
func (nativePassiveHealthSource) HealthLogs(context.Context, time.Time, time.Time) ([]downstream.HealthLog, error) {
	return nil, assert.AnError
}
func TestNativePassiveHealthReplayAndTextMetrics(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "passive.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, storage.AutoMigrate(db))
	upstream := &fakeHealthUpstream{}
	svc := NewService(storage.NewHealth(db), nativePassiveHealthSource{channels: []downstream.RemoteChannel{{ID: 10, Name: "unassociated native", Status: 1}, {ID: 11, Name: "disabled native", Status: 2}, {ID: 12, Name: "multi key native", Status: 1, Binding: &storage.DownstreamKeyBinding{UpstreamChannelID: 7, UpstreamKeyID: 0}}}}, upstream, nil)
	require.NoError(t, svc.SyncTargets(t.Context()))
	var targets []storage.HealthTarget
	require.NoError(t, db.Order("downstream_channel_id ASC").Find(&targets).Error)
	require.Len(t, targets, 3)
	assert.True(t, targets[0].Enabled, "native passive health needs no supplier binding")
	assert.False(t, targets[1].Enabled)
	assert.True(t, targets[2].Enabled)
	assert.Zero(t, targets[2].UpstreamKeyID, "multiple keys cannot select an arbitrary supplier key")
	now := time.Now()
	gen, total := int64(1000), int64(2000)
	logs := []downstream.HealthLog{
		{ID: 1, Type: 2, ChannelID: 10, CreatedAt: now, HealthOutcome: "success", CompletionTokens: 20, PromptTokens: 10, GenerationMS: &gen, TotalLatencyMS: &total, TextMetrics: true},
		{ID: 2, Type: 2, ChannelID: 10, CreatedAt: now, HealthOutcome: "failure", StatusCode: 500, ErrorClass: "upstream_5xx"},
		{ID: 3, Type: 5, ChannelID: 10, CreatedAt: now, HealthOutcome: "ignored", StatusCode: 403},
		{ID: 4, Type: 2, ChannelID: 10, CreatedAt: now, HealthOutcome: "unknown"},
		{ID: 5, Type: 2, ChannelID: 10, CreatedAt: now, HealthOutcome: "success", CompletionTokens: 20, PromptTokens: 10, TotalLatencyMS: &total, TextMetrics: false},
	}
	require.NoError(t, svc.IngestNativeLogs(context.Background(), logs))
	require.NoError(t, svc.IngestNativeLogs(context.Background(), logs))
	var rows []storage.HealthObservation
	require.NoError(t, db.Order("source_record_id ASC").Find(&rows).Error)
	require.Len(t, rows, 5)
	assert.True(t, rows[0].Success)
	require.NotNil(t, rows[0].OutputTPS)
	assert.EqualValues(t, 20, *rows[0].OutputTPS)
	assert.False(t, rows[0].OutputTPSEstimated)
	assert.False(t, rows[1].Success, "a billed stream may fail")
	assert.Equal(t, "health_ignored_failure", rows[2].FailureOrigin)
	assert.Equal(t, "unknown_outcome", rows[3].FailureOrigin)
	assert.Nil(t, rows[4].OutputTPS, "media must not use text TPS")
	usage, probes := upstream.counts()
	assert.Zero(t, usage)
	assert.Zero(t, probes, "event arrival must not trigger supplier calls")
}

type passiveCollectionSource struct {
	nativePassiveHealthSource
	logs []downstream.HealthLog
}

func (f passiveCollectionSource) HealthLogs(context.Context, time.Time, time.Time) ([]downstream.HealthLog, error) {
	return f.logs, nil
}

type completingHealthProbe struct {
	fakeHealthUpstream
	now *time.Time
}

type gatedHealthProbe struct {
	fakeHealthUpstream
	started chan struct{}
	release chan struct{}
}

func (f *gatedHealthProbe) ProbeAPIKey(ctx context.Context, _ uint, _ int64, _ connector.HealthProbeRequest) (*connector.HealthProbeResult, error) {
	close(f.started)
	select {
	case <-f.release:
		return &connector.HealthProbeResult{Success: true, StartedAt: time.Now()}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestPassiveIngestionContinuesDuringProbe(t *testing.T) {
	repo := openBackfillTestRepo(t)
	source := passiveCollectionSource{nativePassiveHealthSource: nativePassiveHealthSource{channels: []downstream.RemoteChannel{{ID: 10, Name: "business", Status: 1}}}}
	probe := &gatedHealthProbe{started: make(chan struct{}), release: make(chan struct{})}
	svc := NewService(repo, source, probe, nil)
	require.NoError(t, svc.SyncTargets(t.Context()))
	targets, err := repo.ListTargets(false)
	require.NoError(t, err)
	settings, err := repo.Settings()
	require.NoError(t, err)
	plan := storage.HealthProbePlan{Enabled: true, Name: "explicit", UpstreamChannelID: 7, UpstreamKeyID: 8, Model: "fixture", APIFormat: connector.HealthProbeAPIFormatOpenAIChat}
	createdPlan, err := repo.CreateProbePlan(plan)
	require.NoError(t, err)
	plan = *createdPlan
	require.NoError(t, repo.UpdateSettings(*settings, []storage.HealthTargetSettingsUpdate{{ID: targets[0].ID, Enabled: true, ProbePlanID: &plan.ID}}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	collected := make(chan error, 1)
	go func() { collected <- svc.CollectNow(ctx) }()
	select {
	case <-probe.started:
	case <-ctx.Done():
		t.Fatal("probe did not start")
	}
	ingested := make(chan error, 1)
	go func() {
		ingested <- svc.IngestNativeLogs(ctx, []downstream.HealthLog{{ID: 1, Type: 2, ChannelID: 10, CreatedAt: time.Now(), HealthOutcome: "success"}})
	}()
	select {
	case err := <-ingested:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("supplier probe blocked passive traffic ingestion")
	}
	close(probe.release)
	require.NoError(t, <-collected)
	rows, err := repo.Observations([]uint{targets[0].ID}, time.Now().Add(-time.Minute), time.Now().Add(time.Minute))
	require.NoError(t, err)
	require.Len(t, filterSource(rows, "downstream"), 1)
}

func (f *completingHealthProbe) ProbeAPIKey(context.Context, uint, int64, connector.HealthProbeRequest) (*connector.HealthProbeResult, error) {
	// Simulate queuing and a long probe without sleeping or calling a supplier.
	started := f.now.Add(2 * time.Second)
	*f.now = f.now.Add(32 * time.Second)
	return &connector.HealthProbeResult{StartedAt: started, Success: true, StatusCode: 200}, nil
}

type healthEventRecorder struct{ events []eventbus.Event }

func (r *healthEventRecorder) Publish(_ context.Context, e eventbus.Event) error {
	r.events = append(r.events, e)
	return nil
}

func TestPassiveHealthDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			var db *gorm.DB
			var err error
			if dialect == "sqlite" {
				db, err = storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "health.db")})
			} else {
				dsn := os.Getenv("TEST_HEALTH_" + strings.ToUpper(dialect) + "_DSN")
				if dsn == "" {
					t.Skip("isolated health test database not configured")
				}
				driver := mysql.Open(dsn)
				if dialect == "postgres" {
					driver = postgres.Open(dsn)
				}
				db, err = gorm.Open(driver, &gorm.Config{})
			}
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			versionQuery := "SELECT version()"
			if dialect == "sqlite" {
				versionQuery = "SELECT sqlite_version()"
			} else {
				nameQuery := "SELECT DATABASE()"
				if dialect == "postgres" {
					nameQuery = "SELECT current_database()"
				}
				var name string
				require.NoError(t, db.Raw(nameQuery).Scan(&name).Error)
				require.Equal(t, "health_ops_test", name, "only disposable databases are permitted")
			}
			var version string
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			t.Logf("health storage: %s %s", dialect, version)
			tables := []any{&storage.EventRecord{}, &storage.EventSequenceCounter{}, &storage.HealthSettings{}, &storage.HealthTarget{}, &storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.HealthProbeKeyAssignment{}, &storage.Channel{}, &storage.HealthObservation{}, &storage.HealthSnapshot{}, &storage.HealthStateTransition{}, &storage.HealthProbeUsageRecord{}, &storage.DownstreamKeyBinding{}, &storage.NativeKeyAssociation{}, &storage.ExternalAPIIdempotencyRecord{}}
			for _, table := range tables {
				require.False(t, db.Migrator().HasTable(table), "use a fresh isolated test database")
			}
			t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(tables...)) })
			for range 2 {
				require.NoError(t, db.AutoMigrate(tables...))
			}
			repo := storage.NewHealth(db)
			now := time.Date(2026, 10, 20, 8, 30, 30, 0, time.UTC)
			upstream := &fakeHealthUpstream{}
			source := passiveCollectionSource{nativePassiveHealthSource: nativePassiveHealthSource{channels: []downstream.RemoteChannel{{ID: 10, Name: "unbound legacy", Status: 1, Groups: []string{"free", "retired"}}}}}
			svc := NewService(repo, source, upstream, nil)
			svc.clock = func() time.Time { return now }
			require.NoError(t, svc.SyncTargets(t.Context()))
			targets, err := repo.ListTargets(false)
			require.NoError(t, err)
			require.Len(t, targets, 1)
			target := targets[0]
			// Preserve the operator's switch, even after another inventory sync.
			require.NoError(t, repo.UpdateTargets([]storage.HealthTargetUpdate{{ID: target.ID, Enabled: false}}))
			require.NoError(t, svc.SyncTargets(t.Context()))
			logs := []downstream.HealthLog{
				{ID: 1, Type: 2, ChannelID: 10, GroupName: "free", CreatedAt: now.Add(-3 * time.Second), HealthOutcome: "success", TotalLatencyMS: int64Ptr(1200)},
				{ID: 2, Type: 2, ChannelID: 10, GroupName: "free", CreatedAt: now.Add(-3 * time.Second), HealthOutcome: "failure", StatusCode: 500},
				{ID: 3, Type: 2, ChannelID: 10, GroupName: "free", CreatedAt: now.Add(-time.Second), HealthOutcome: "unknown"},
				{ID: 4, Type: 5, ChannelID: 10, GroupName: "free", CreatedAt: now.Add(-time.Second), HealthOutcome: "ignored", StatusCode: 403},
				{ID: 6, Type: 2, ChannelID: 10, GroupName: "free", CreatedAt: now.Add(-time.Second), HealthOutcome: "ignored"},
			}
			for range 2 {
				require.NoError(t, svc.IngestNativeLogs(t.Context(), logs))
			}
			source.logs = logs
			svc.downstream = source
			require.NoError(t, svc.CollectNow(t.Context()), "scheduled log polling must also include disabled targets")
			overview, err := svc.Overview(now.Add(-time.Hour), now)
			require.NoError(t, err)
			require.Len(t, overview.Channels, 1)
			channel := overview.Channels[0]
			assert.False(t, channel.Target.Enabled)
			assert.Equal(t, storage.HealthStateManualOff, channel.State)
			assert.Zero(t, channel.Target.UpstreamChannelID, "real statistics need no upstream account")
			assert.Equal(t, 5, channel.RequestMetrics.RequestCount, "event replay and polling do not duplicate traffic")
			assert.Equal(t, 1, channel.RequestMetrics.SuccessCount)
			assert.Equal(t, 2, channel.RequestMetrics.FailureCount, "health filtering must not erase a known business/client failure")
			assert.Equal(t, 1, channel.RequestMetrics.UnknownCount)
			assert.Equal(t, 1, channel.RequestMetrics.IgnoredErrorCount)
			require.NotNil(t, channel.RequestMetrics.Availability)
			assert.Equal(t, 1.0/3, *channel.RequestMetrics.Availability)
			require.NotNil(t, channel.RequestMetrics.LatencyP50MS)
			assert.EqualValues(t, 1200, *channel.RequestMetrics.LatencyP50MS)
			assert.Equal(t, 5, overview.Summary.RequestCount)
			assert.Equal(t, 1, overview.Summary.UnknownCount)
			assert.Equal(t, 5, overview.Groups[0].RequestMetrics.RequestCount)
			require.Len(t, overview.TotalAvailabilityTrend, 1)
			assert.Equal(t, 1.0/3, *overview.TotalAvailabilityTrend[0].Availability)
			usage, probes := upstream.counts()
			assert.Zero(t, usage)
			assert.Zero(t, probes, "passive traffic never re-enables probes")
			latest, err := repo.LatestObservationTimes([]uint{target.ID})
			require.NoError(t, err)
			require.NotNil(t, latest[target.ID].Downstream)
			assert.WithinDuration(t, now.Add(-3*time.Second), *latest[target.ID].Downstream, time.Millisecond, "unknown/ignored arrivals must not keep health evidence fresh")

			// Bounded historical replay leaves the live cursor and manual switch intact.
			before, err := repo.FindTarget(target.ID)
			require.NoError(t, err)
			old := now.Add(-72 * time.Hour)
			require.NoError(t, repo.SaveObservation(&storage.HealthObservation{TargetID: target.ID, Source: "downstream", SourceRecordID: "5", DownstreamChannelID: 10, StartedAt: old, CollectedAt: old, Success: true, ReconcileStatus: "complete", OutputTPS: float64Ptr(80)}))
			source.logs = []downstream.HealthLog{{ID: 5, Type: 2, ChannelID: 10, GroupName: "free", CreatedAt: old, HealthOutcome: "unknown"}}
			svc.downstream = source
			for range 2 {
				_, complete, err := svc.BackfillPassiveRange(t.Context(), old.Add(-time.Minute), old.Add(time.Minute))
				require.NoError(t, err)
				require.True(t, complete)
			}
			after, err := repo.FindTarget(target.ID)
			require.NoError(t, err)
			assert.Equal(t, before.LastCollectedAt, after.LastCollectedAt)
			assert.False(t, after.Enabled)
			oldOverview, err := svc.Overview(old.Add(-time.Minute), old.Add(time.Minute))
			require.NoError(t, err)
			assert.Equal(t, 1, oldOverview.Summary.RequestCount)
			assert.Equal(t, 1, oldOverview.Summary.UnknownCount)
			assert.Nil(t, oldOverview.Summary.Availability, "unknown history cannot become a fabricated success")
			assert.Nil(t, oldOverview.Channels[0].RequestMetrics.OutputTPSP50, "discard throughput derived from an unverified historical success")

			// A queued probe must enter this round's snapshot using its completion.
			plan := storage.HealthProbePlan{Enabled: true, Name: "preserved", UpstreamChannelID: 7, UpstreamKeyID: 8, Model: "fixture", APIFormat: connector.HealthProbeAPIFormatOpenAIChat}
			require.NoError(t, db.Create(&plan).Error)
			settings, err := repo.Settings()
			require.NoError(t, err)
			require.NoError(t, repo.UpdateSettings(*settings, []storage.HealthTargetSettingsUpdate{{ID: target.ID, Enabled: true, ProbePlanID: &plan.ID}}))
			now = now.Add(600 * time.Second)
			source.logs = nil
			svc.downstream = source
			svc.upstream = &completingHealthProbe{now: &now}
			require.NoError(t, svc.CollectNow(t.Context()))
			snapshots, err := repo.ListSnapshots()
			require.NoError(t, err)
			require.Len(t, snapshots, 1)
			assert.Equal(t, storage.HealthStateHealthy, snapshots[0].State)
			require.NotNil(t, snapshots[0].ObservedAt)
			assert.WithinDuration(t, now, *snapshots[0].ObservedAt, time.Millisecond)
			assert.WithinDuration(t, now, snapshots[0].EvaluatedAt, time.Millisecond)
			plans, err := repo.ListProbePlans()
			require.NoError(t, err)
			require.Len(t, plans, 1)
			assert.Equal(t, "preserved", plans[0].Name)
			assert.True(t, plans[0].Enabled)

			// The normal interval may reach the expiry deadline, but the actual
			// dispatch must reserve polling + queue/timeout budget and use EDF.
			targets, err = repo.ListTargets(false)
			require.NoError(t, err)
			targets, err = svc.applyProbePlans(targets)
			require.NoError(t, err)
			settings.BackfillIntervalHealthySeconds = 300
			due, err := svc.dueBackfillTargets(t.Context(), targets, now.Add(209*time.Second), *settings)
			require.NoError(t, err)
			assert.Empty(t, due)
			due, err = svc.dueBackfillTargets(t.Context(), targets, now.Add(210*time.Second), *settings)
			require.NoError(t, err)
			require.Len(t, due, 1, "refresh before 300-second expiry, including 30-second polling and timeout")
			urgent := storage.HealthTarget{DownstreamID: 1, DownstreamChannelID: 20, Name: "earlier deadline", RemoteStatus: 1, Enabled: true, LastSeenAt: now, UpstreamChannelID: 7, UpstreamKeyID: 9, AutoBackfillEnabled: true, BackfillModel: "fixture", BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat}
			require.NoError(t, db.Create(&urgent).Error)
			_, err = repo.UpsertObservations([]storage.HealthObservation{{TargetID: urgent.ID, Source: "upstream", SourceRecordID: "prior", Success: true, StartedAt: now.Add(-290 * time.Second), CollectedAt: now.Add(-290 * time.Second), MatchConfidence: "active_probe"}})
			require.NoError(t, err)
			targets, err = repo.ListTargets(false)
			require.NoError(t, err)
			targets, err = svc.applyProbePlans(targets)
			require.NoError(t, err)
			due, err = svc.dueBackfillTargets(t.Context(), targets, now.Add(215*time.Second), *settings)
			require.NoError(t, err)
			require.Len(t, due, 2)
			assert.Equal(t, urgent.ID, due[0].ID, "deadline priority takes precedence over target ID")
			assert.Equal(t, target.ID, due[1].ID)

			// Persist expiry/recovery across readers without a schema change.
			faultAt := now.Add(time.Second)
			_, err = repo.SaveSnapshot(&storage.HealthSnapshot{TargetID: target.ID, State: storage.HealthStateOpen, StateSince: faultAt, EvaluatedAt: faultAt, WindowStart: faultAt.Add(-300 * time.Second), WindowEnd: faultAt, Reason: "confirmed fault"})
			require.NoError(t, err)
			recorder := &healthEventRecorder{}
			svc.SetEventPublisher(recorder)
			now = now.Add(400 * time.Second)
			require.NoError(t, svc.refreshSnapshots(t.Context(), now, target.ID))
			require.Len(t, recorder.events, 1)
			assert.Equal(t, "health.channel.state_changed", recorder.events[0].Type)
			// Keep the snapshot unknown throughout. The worker must check the
			// actual plan, not the plan cached at the original transition.
			now = now.Add(599 * time.Second)
			require.NoError(t, svc.refreshSnapshots(t.Context(), now, target.ID))
			require.Len(t, recorder.events, 1)
			require.NoError(t, db.Model(&plan).Update("enabled", false).Error)
			now = now.Add(time.Second)
			require.NoError(t, svc.refreshSnapshots(t.Context(), now, target.ID))
			require.Len(t, recorder.events, 1)
			require.NoError(t, db.Model(&plan).Update("enabled", true).Error)
			require.NoError(t, svc.refreshSnapshots(t.Context(), now, target.ID))
			// Unbinding and rebinding the same plan between worker rounds
			// must not inherit an expired or nearly expired timer.
			now = now.Add(599 * time.Second)
			require.NoError(t, svc.UpdateSettings(*settings, []storage.HealthTargetSettingsUpdate{{ID: target.ID, Enabled: true}}))
			require.NoError(t, svc.UpdateSettings(*settings, []storage.HealthTargetSettingsUpdate{{ID: target.ID, Enabled: true, ProbePlanID: &plan.ID}}))
			require.NoError(t, svc.refreshSnapshots(t.Context(), now, target.ID))
			now = now.Add(599 * time.Second)
			require.NoError(t, svc.refreshSnapshots(t.Context(), now, target.ID))
			require.Len(t, recorder.events, 1)
			now = now.Add(time.Second)
			for range 2 {
				require.NoError(t, svc.refreshSnapshots(t.Context(), now, target.ID))
			}
			require.Len(t, recorder.events, 2)
			require.Equal(t, "health.channel.probe_missing", recorder.events[1].Type)
			require.NoError(t, db.Model(&plan).Update("enabled", false).Error)
			require.NoError(t, svc.refreshSnapshots(t.Context(), now, target.ID))
			require.Len(t, recorder.events, 3)
			assert.Equal(t, "health.channel.probe_resumed", recorder.events[2].Type)
			require.NoError(t, db.Model(&plan).Update("enabled", true).Error)
			snapshots, err = repo.ListSnapshots()
			require.NoError(t, err)
			var expired storage.HealthSnapshot
			for _, snapshot := range snapshots {
				if snapshot.TargetID == target.ID {
					expired = snapshot
				}
			}
			assert.Equal(t, storage.HealthStateUnknown, expired.State)
			assert.Equal(t, storage.HealthStateOpen, RecoveryBaseline(&expired).State)
			_, err = repo.UpsertObservations([]storage.HealthObservation{{TargetID: target.ID, Source: "upstream", SourceRecordID: "after-expiry", Success: true, StartedAt: now.Add(-time.Second), CollectedAt: now, MatchConfidence: "active_probe"}})
			require.NoError(t, err)
			require.NoError(t, svc.refreshSnapshots(t.Context(), now, target.ID))
			snapshots, err = repo.ListSnapshots()
			require.NoError(t, err)
			for _, snapshot := range snapshots {
				if snapshot.TargetID == target.ID {
					assert.Equal(t, storage.HealthStateOpen, snapshot.State, "one success must not bypass the retained recovery threshold")
				}
			}
			require.Equal(t, "等待连续成功探测", recorder.events[len(recorder.events)-1].Data["reason"])
			beforeFault := len(recorder.events)
			for i := range 6 {
				now = now.Add(time.Second)
				require.NoError(t, repo.SaveObservation(&storage.HealthObservation{TargetID: target.ID, Source: "downstream", SourceRecordID: fmt.Sprintf("fault-%d", i), StartedAt: now, CollectedAt: now, StatusCode: 503, FailureOrigin: "upstream"}))
			}
			for range 2 {
				require.NoError(t, svc.refreshSnapshots(t.Context(), now, target.ID))
			}
			require.Len(t, recorder.events, beforeFault+1)
			assert.Equal(t, "health.channel.fault_confirmed", recorder.events[beforeFault].Type)
			assert.Equal(t, "连续请求失败达到故障阈值", recorder.events[beforeFault].Data["reason"])
			now = now.Add(5 * time.Second)
			// A1 reads are isolated by both gateway namespace and historical
			// account ownership, and must not normalize settings by writing.
			foreign := storage.HealthTarget{DownstreamID: 2, DownstreamChannelID: 10, Name: "foreign same number", LastSeenAt: now}
			require.NoError(t, db.Create(&foreign).Error)
			_, err = repo.UpsertObservations([]storage.HealthObservation{
				{TargetID: target.ID, Source: "downstream", SourceRecordID: "ops-local", DownstreamChannelID: 10, UpstreamChannelID: 0, Success: true, StartedAt: now, CollectedAt: now},
				{TargetID: target.ID, Source: "downstream", SourceRecordID: "ops-hidden-account", DownstreamChannelID: 10, UpstreamChannelID: 8, Success: false, StartedAt: now, CollectedAt: now},
				{TargetID: foreign.ID, Source: "downstream", SourceRecordID: "ops-foreign", DownstreamChannelID: 10, Success: false, StartedAt: now, CollectedAt: now},
			})
			require.NoError(t, err)
			require.NoError(t, db.Model(&storage.HealthTarget{}).Where("id = ?", target.ID).Update("upstream_channel_id", 0).Error)
			require.NoError(t, db.Model(&storage.HealthSettings{}).Where("id = ?", 1).Update("thresholds_json", "").Error)
			var beforeRead storage.HealthSettings
			require.NoError(t, db.First(&beforeRead, 1).Error)
			for range 2 {
				read, err := svc.OpsChannels(t.Context(), storage.NativeReadScope{DownstreamID: 1, GatewayIDs: []int64{10}, UpstreamIDs: []uint{7}}, now.Add(-time.Second), now.Add(time.Second))
				require.NoError(t, err)
				require.Len(t, read.Channels, 1)
				assert.False(t, read.ScanCapped)
				assert.Equal(t, storage.HealthStateUnknown, read.Channels[0].State, "persisted snapshot lacks account history")
				assert.Equal(t, 1, read.Channels[0].RequestMetrics.RequestCount)
				assert.Equal(t, 1, read.Channels[0].RequestMetrics.SuccessCount)
			}
			var afterRead storage.HealthSettings
			require.NoError(t, db.First(&afterRead, 1).Error)
			assert.Equal(t, beforeRead, afterRead, "read normalization must not persist")
			read, err := svc.OpsChannels(t.Context(), storage.NativeReadScope{DownstreamID: 1, GatewayIDs: []int64{10}, AllUpstreams: true}, now.Add(-time.Second), now.Add(time.Second))
			require.NoError(t, err)
			require.Len(t, read.Channels, 1)
			assert.Equal(t, 2, read.Channels[0].RequestMetrics.RequestCount)
			assert.Equal(t, storage.HealthStateOpen, read.Channels[0].State)
			require.NoError(t, db.Delete(&storage.HealthSettings{}, 1).Error)
			_, err = svc.OpsChannels(t.Context(), storage.NativeReadScope{DownstreamID: 1, GatewayIDs: []int64{10}, AllUpstreams: true}, now.Add(-time.Second), now.Add(time.Second))
			require.NoError(t, err)
			var settingsRows int64
			require.NoError(t, db.Model(&storage.HealthSettings{}).Count(&settingsRows).Error)
			assert.Zero(t, settingsRows, "read must not initialize missing settings")
			t.Run("atomic snapshot events", func(t *testing.T) { checkAtomicSnapshotEvents(t, repo, db) })
			t.Run("batch snapshot equivalence", func(t *testing.T) { checkSnapshotBatchDialect(t, repo, db) })
			t.Run("rolling probe charges", func(t *testing.T) {
				require.NoError(t, db.Create(&storage.Channel{ID: 7, Name: "charge fixture", Type: storage.ChannelTypeNewAPI, SiteURL: "https://fixture.invalid"}).Error)
				checkDisplayCharges(t, repo, db)
			})
			t.Run("bounded recovery evidence", func(t *testing.T) { checkRecoveryDialect(t, repo) })
		})
	}
}

func TestLatencyNeedsEnoughSlowSamplesAndContinuousEvidence(t *testing.T) {
	now := time.Unix(1800000000, 0)
	policy := storage.DefaultHealthThresholdPolicy()
	policy.EvaluationWindowSeconds = 600
	policy.Degraded.TTFTEnterMS = 20000
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1}
	prior := storage.HealthSnapshot{State: storage.HealthStateHealthy, StateSince: now.Add(-time.Hour)}
	var rows []storage.HealthObservation
	// A single outlier among successful probes must not downgrade the target.
	for _, ms := range []int64{6730, 5987, 7374, 26575, 6723} {
		rows = append(rows, storage.HealthObservation{Source: "upstream", MatchConfidence: "active_probe", StartedAt: now, CollectedAt: now, Success: true, FirstTokenMS: int64Ptr(ms)})
	}
	eval := func(prev *storage.HealthSnapshot, seconds int) storage.HealthSnapshot {
		at := now.Add(time.Duration(seconds) * time.Second)
		return evaluateTargetWithPolicy(target, rows, prev, at.Add(-10*time.Minute), at, policy)
	}
	got := eval(&prior, 0)
	assert.Empty(t, got.PendingState)
	assert.Equal(t, storage.HealthStateHealthy, got.State)
	rows[0].FirstTokenMS = int64Ptr(20000)
	rows[1].FirstTokenMS = nil
	assert.Empty(t, eval(&prior, 0).PendingState)
	rows[1].FirstTokenMS = int64Ptr(200)
	assert.Equal(t, storage.HealthStateUnknown, eval(nil, 0).State)
	pending := eval(&prior, 0)
	require.Equal(t, storage.HealthStateDegraded, pending.PendingState)
	assert.Equal(t, storage.HealthStateHealthy, eval(&pending, 119).State)
	degraded := eval(&pending, 120)
	assert.Equal(t, storage.HealthStateDegraded, degraded.State)
	assert.Equal(t, "首字延迟 P95 达到降级阈值", degraded.Reason)
	rows[0].FirstTokenMS = int64Ptr(500)
	cleared := eval(&pending, 60)
	assert.Empty(t, cleared.PendingState)
	rows[0].FirstTokenMS = int64Ptr(21000)
	assert.Equal(t, storage.HealthStateHealthy, eval(&cleared, 121).State)
	policy.Degraded.EnterForSeconds = 180
	assert.Equal(t, storage.HealthStateHealthy, eval(&pending, 120).State)
}

func TestSparseSlowProbeSeries(t *testing.T) {
	now := time.Unix(1800000000, 0)
	policy := storage.DefaultHealthThresholdPolicy()
	policy.EvaluationWindowSeconds = 600
	policy.Degraded.TTFTEnterMS = 20000
	plan := uint(7)
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1, ProbePlanID: &plan}
	prior := storage.HealthSnapshot{State: storage.HealthStateHealthy, StateSince: now.Add(-time.Hour)}
	var rows []storage.HealthObservation
	for i := range 3 {
		at := now.Add(time.Duration(i-2) * 180 * time.Second)
		rows = append(rows, storage.HealthObservation{Source: "upstream", Success: true, MatchConfidence: "active_probe", ProbePlanID: &plan, StartedAt: at, CollectedAt: at, FirstTokenMS: int64Ptr(25000)})
	}
	for _, mixed := range []bool{false, true} {
		if mixed {
			rows = append(rows, storage.HealthObservation{Source: "downstream", StartedAt: now, Success: true})
		}
		eval := func(previous *storage.HealthSnapshot, sec int) storage.HealthSnapshot {
			at := now.Add(time.Duration(sec) * time.Second)
			return evaluateTargetWithPolicy(target, rows, previous, at.Add(-10*time.Minute), at, policy)
		}
		pending := eval(&prior, 0)
		require.Equal(t, storage.HealthStateDegraded, pending.PendingState)
		assert.Equal(t, storage.HealthStateHealthy, eval(&pending, 119).State)
		got := eval(&pending, 120)
		assert.Equal(t, storage.HealthStateDegraded, got.State)
		assert.Equal(t, "主动探测连续首字延迟过高", got.Reason)
		disabled, _ := evaluateTargetWithEvidence(target, rows, &pending, now.Add(-8*time.Minute), now.Add(120*time.Second), policy, false)
		assert.Empty(t, disabled.PendingState)
		assert.Equal(t, storage.HealthStateHealthy, disabled.State)
		target.ProbePlanID = nil
		assert.Empty(t, eval(&prior, 0).PendingState)
		target.ProbePlanID = &plan
		other := uint(8)
		rows[0].ProbePlanID = &other
		assert.Empty(t, eval(&prior, 0).PendingState)
		rows[0].ProbePlanID = &plan
		rows[1].Success = false
		assert.False(t, slowProbeSeries(rows[:3], &plan, now.Add(-300*time.Second), 20000))
		rows[1].Success = true
		rows[1].CollectedAt = now
		assert.False(t, slowProbeSeries(rows[:3], &plan, now.Add(-300*time.Second), 20000))
		rows[1].CollectedAt = rows[1].StartedAt
		rows[1].FirstTokenMS = int64Ptr(1000)
		assert.Empty(t, eval(&pending, 120).PendingState)
		rows[1].FirstTokenMS = int64Ptr(25000)
	}
}

func TestPassiveExpiryAndFailureReplay(t *testing.T) {
	now := time.Unix(1800000000, 0)
	policy := storage.DefaultHealthThresholdPolicy()
	policy.EvaluationWindowSeconds = 600
	require.Equal(t, 300, policy.Unknown.StaleAfterSeconds)
	policy.Degraded.EnterForSeconds = 120
	policy.ObservationFilter.IgnoredStatusCodes = []int{400, 401, 403}
	policy.Open.ConsecutiveFailures = 6
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1}
	prior := storage.HealthSnapshot{State: storage.HealthStateHealthy, StateSince: now.Add(-time.Hour)}
	// A five-minute passive request takes ten seconds to reach the monitor.
	rows := []storage.HealthObservation{{Source: "downstream", StartedAt: now.Add(-310 * time.Second), Success: true}}
	got := evaluateTargetWithPolicy(target, rows, &prior, now.Add(-10*time.Minute), now, policy)
	assert.Equal(t, storage.HealthStateHealthy, got.State)
	require.NotNil(t, got.ObservedAt)
	assert.Equal(t, rows[0].StartedAt, *got.ObservedAt)
	target.StaleAfterSecondsOverride = &policy.Unknown.StaleAfterSeconds
	assert.Equal(t, storage.HealthStateUnknown, evaluateTargetWithPolicy(target, rows, &prior, now.Add(-10*time.Minute), now, policy).State)
	target.StaleAfterSecondsOverride = nil
	rows[0].StartedAt = now.Add(-601 * time.Second)
	assert.Equal(t, storage.HealthStateUnknown, evaluateTargetWithPolicy(target, rows, &prior, now.Add(-10*time.Minute), now, policy).State)
	// Four requests, two failed attempts each. No first-token measurements.
	rows = nil
	for i, status := range []int{429, 503, 429, 503, 429, 503, 429, 503} {
		rows = append(rows, storage.HealthObservation{Source: "downstream", StartedAt: now.Add(time.Duration(i/2-63) * time.Second), StatusCode: status, FailureOrigin: "upstream"})
	}
	prior.State = storage.HealthStateUnknown
	got = evaluateTargetWithPolicy(target, rows, &prior, now.Add(-10*time.Minute), now, policy)
	assert.Equal(t, storage.HealthStateOpen, got.State)
	assert.Equal(t, 8, got.FailureCount)
	assert.Equal(t, "连续请求失败达到故障阈值", got.Reason)
}

func TestHealthFailureConfirmationAndExpiry(t *testing.T) {
	now := time.Now().UTC()
	policy := storage.DefaultHealthThresholdPolicy()
	policy.Open.EnterForSeconds = 20
	policy.Degraded.EnterForSeconds = 10
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1}
	previous := &storage.HealthSnapshot{State: storage.HealthStateHealthy, StateSince: now.Add(-time.Hour)}
	rows := []storage.HealthObservation{{Source: "upstream", MatchConfidence: "active_probe", StatusCode: 500, StartedAt: now.Add(-time.Second), CollectedAt: now, Success: false}}
	got := evaluateTargetWithPolicy(target, rows, previous, now.Add(-300*time.Second), now, policy)
	assert.Equal(t, storage.HealthStateHealthy, got.State)
	assert.Equal(t, storage.HealthStateDegraded, got.PendingState)
	got = evaluateTargetWithPolicy(target, rows, &got, now.Add(-289*time.Second), now.Add(11*time.Second), policy)
	assert.Equal(t, storage.HealthStateDegraded, got.State)
	for _, state := range []storage.HealthState{storage.HealthStateHealthy, storage.HealthStateDegraded, storage.HealthStateOpen, storage.HealthStateHalfOpen} {
		prior := &storage.HealthSnapshot{State: state, StateSince: now.Add(-time.Hour)}
		expired := evaluateTargetWithPolicy(target, rows, prior, now.Add(time.Second), now.Add(301*time.Second), policy)
		assert.Equal(t, storage.HealthStateUnknown, expired.State, "stale evidence must expire from %s", state)
	}
	groupState, _ := aggregateGroupState(&GroupOverview{EnabledChannelCount: 1, Healthy: 1}, rows, now, policy)
	assert.Equal(t, storage.HealthStateDegraded, groupState, "a small failure count must not erase known group health")
	// Retries are real evidence, but reaching the failure threshold must not be
	// hidden behind a higher generic minimum-sample setting.
	policy.Unknown.MinimumSamples = 20
	policy.Open.EnterForSeconds = 0
	rows = append(rows, rows[0], rows[0])
	got = evaluateTargetWithPolicy(target, rows, previous, now.Add(-300*time.Second), now, policy)
	assert.Equal(t, storage.HealthStateOpen, got.State)
	rows = append(rows, storage.HealthObservation{Source: "upstream", MatchConfidence: "active_probe", Success: true, StartedAt: now, CollectedAt: now})
	policy.Unknown.MinimumSamples = 1
	got = evaluateTargetWithPolicy(target, rows, previous, now.Add(-300*time.Second), now, policy)
	assert.Equal(t, storage.HealthStateHealthy, got.State, "successful retry must not create unknown")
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
	if plus.State != storage.HealthStateHealthy || plus.Reason != "该分组近期实际请求表现正常" {
		t.Fatalf("Plus state = %s (%s), want healthy from mixed actual requests", plus.State, plus.Reason)
	}
	if other.State != storage.HealthStateHealthy {
		t.Fatalf("Other state = %s, want healthy", other.State)
	}
}

func TestOverviewGroupStateUsesActualRequestsNotChannelHealth(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Second)
	if err := repo.SyncTargets(1, []storage.HealthTarget{
		{
			DownstreamChannelID: 10, Name: "shared-open", RemoteStatus: 1, Enabled: true,
			DownstreamGroups: storage.EncodeHealthTargetGroups([]string{"Plus", "Other"}),
		},
		{
			DownstreamChannelID: 20, Name: "plus-healthy", RemoteStatus: 1, Enabled: true,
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
	if _, err := repo.SaveSnapshot(&storage.HealthSnapshot{
		TargetID: targetByChannel[10].ID, State: storage.HealthStateOpen,
		Reason: "渠道探测失败", StateSince: now.Add(-time.Hour), EvaluatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.SaveSnapshot(&storage.HealthSnapshot{
		TargetID: targetByChannel[20].ID, State: storage.HealthStateHealthy,
		Reason: "渠道健康", StateSince: now.Add(-time.Hour), EvaluatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	rows := []storage.HealthObservation{
		{
			TargetID: targetByChannel[10].ID, Source: "downstream", SourceRecordID: "plus-success-1",
			DownstreamChannelID: 10, DownstreamGroup: "Plus", Success: true,
			StartedAt: now.Add(-2 * time.Minute), CollectedAt: now,
		},
		{
			TargetID: targetByChannel[20].ID, Source: "downstream", SourceRecordID: "plus-success-2",
			DownstreamChannelID: 20, DownstreamGroup: "Plus", Success: true,
			StartedAt: now.Add(-time.Minute), CollectedAt: now,
		},
		{
			TargetID: targetByChannel[10].ID, Source: "downstream", SourceRecordID: "other-fail-1",
			DownstreamChannelID: 10, DownstreamGroup: "Other", Success: false,
			StartedAt: now.Add(-90 * time.Second), CollectedAt: now,
		},
		{
			TargetID: targetByChannel[10].ID, Source: "downstream", SourceRecordID: "other-fail-2",
			DownstreamChannelID: 10, DownstreamGroup: "Other", Success: false,
			StartedAt: now.Add(-60 * time.Second), CollectedAt: now,
		},
		{
			TargetID: targetByChannel[10].ID, Source: "downstream", SourceRecordID: "other-fail-3",
			DownstreamChannelID: 10, DownstreamGroup: "Other", Success: false,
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
	if plus.Open != 1 || plus.Healthy != 1 {
		t.Fatalf("Plus channel counts = %#v, want mixed channel health", plus)
	}
	if plus.State != storage.HealthStateHealthy || plus.Reason != "该分组近期实际请求表现正常" {
		t.Fatalf("Plus state = %s (%s), want healthy from actual Plus requests", plus.State, plus.Reason)
	}
	other := groupByName["Other"]
	if other.Open != 1 || other.Healthy != 0 {
		t.Fatalf("Other channel counts = %#v, want the open channel only", other)
	}
	if other.State != storage.HealthStateOpen || other.Reason != "连续请求失败达到故障阈值" {
		t.Fatalf("Other state = %s (%s), want open from actual Other requests", other.State, other.Reason)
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

func TestObservationsRedactsHistoricalDiagnosticsWithoutRewritingHistory(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now()
	require.NoError(t, repo.SyncTargets(1, []storage.HealthTarget{{DownstreamChannelID: 44, Name: "historical target"}}, now))
	targets, err := repo.ListTargets(true)
	require.NoError(t, err)
	require.Len(t, targets, 1)
	original := "invalid sk-testhistoricalsecret; token=historical-access-token"
	_, err = repo.UpsertObservations([]storage.HealthObservation{{TargetID: targets[0].ID, Source: "upstream", SourceRecordID: "historical-error", StartedAt: now, CollectedAt: now, ErrorMessage: original}})
	require.NoError(t, err)
	svc := NewService(repo, nil, nil, nil)
	items, total, err := svc.Observations(targets[0].ID, now.Add(-time.Second), now.Add(time.Second), 1, 50)
	require.NoError(t, err)
	require.EqualValues(t, 1, total)
	require.Len(t, items, 1)
	assert.NotContains(t, items[0].ErrorMessage, "sk-testhistoricalsecret")
	assert.NotContains(t, items[0].ErrorMessage, "historical-access-token")
	stored, _, err := repo.ObservationsPage(targets[0].ID, now.Add(-time.Second), now.Add(time.Second), 1, 50)
	require.NoError(t, err)
	require.Len(t, stored, 1)
	assert.Equal(t, original, stored[0].ErrorMessage)
}

package health

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type overviewTrace struct {
	logger.Interface
	statements []string
}

func (trace *overviewTrace) Trace(_ context.Context, _ time.Time, sql func() (string, int64), _ error) {
	statement, _ := sql()
	trace.statements = append(trace.statements, strings.ToLower(strings.TrimSpace(statement)))
}

func (trace *overviewTrace) check(t *testing.T, count, settings, snapshots int) {
	t.Helper()
	require.Len(t, trace.statements, count)
	var settingsReads, snapshotReads int
	for _, statement := range trace.statements {
		require.True(t, strings.HasPrefix(statement, "select "), "unexpected write: %s", statement)
		if strings.Contains(statement, "health_settings") {
			settingsReads++
		}
		if strings.Contains(statement, "health_snapshots") {
			snapshotReads++
		}
	}
	require.Equal(t, settings, settingsReads)
	require.Equal(t, snapshots, snapshotReads)
	trace.statements = nil
}

func TestOverviewReadModelUsesOneSettingsReadAndRespectsScope(t *testing.T) {
	_, db := openBackfillTestRepoWithDB(t)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	require.NoError(t, db.Delete(&storage.HealthSettings{}, 1).Error)
	require.NoError(t, db.Create(&[]storage.HealthTarget{
		{ID: 1, DownstreamID: 1, DownstreamChannelID: 10, UpstreamChannelID: 7, Name: "visible", Enabled: true, LastSeenAt: start},
		{ID: 2, DownstreamID: 2, DownstreamChannelID: 10, UpstreamChannelID: 7, Name: "foreign", LastSeenAt: start},
		{ID: 3, DownstreamID: 1, DownstreamChannelID: 11, UpstreamChannelID: 8, Name: "other", LastSeenAt: start},
	}).Error)
	require.NoError(t, db.Create(&[]storage.HealthObservation{
		{TargetID: 1, Source: "downstream", SourceRecordID: "visible", UpstreamChannelID: 7, StartedAt: start, CollectedAt: start, Success: true},
		{TargetID: 1, Source: "downstream", SourceRecordID: "old-owner", UpstreamChannelID: 8, StartedAt: start, CollectedAt: start},
		{TargetID: 1, Source: "upstream", SourceRecordID: "retry", UpstreamChannelID: 7, StartedAt: start, CollectedAt: start, MatchConfidence: storage.ProbeRetryAttempt, ProbeRequestID: "retry"},
		{TargetID: 1, Source: "upstream", SourceRecordID: "probe", UpstreamChannelID: 7, StartedAt: start, CollectedAt: start, MatchConfidence: "active_probe", ProbeRequestID: "final"},
	}).Error)
	require.NoError(t, db.Create(&storage.HealthSnapshot{
		TargetID: 1, State: storage.HealthStateOpen, Reason: "private", ObservedAt: &start,
		StateSince: start, WindowStart: start, WindowEnd: end, EvaluatedAt: end,
	}).Error)
	trace := &overviewTrace{Interface: logger.Discard}
	repo := storage.NewHealth(db.Session(&gorm.Session{Logger: trace}))
	svc := NewService(repo, nil, nil, nil)
	scope := storage.NativeReadScope{DownstreamID: 1, GatewayIDs: []int64{10}, UpstreamIDs: []uint{7}}
	full, err := svc.ReadScoped(scope).OverviewContext(t.Context(), start, end)
	require.NoError(t, err)
	// A missing settings row requires a second read to rule out migration.
	trace.check(t, 8, 2, 1)
	require.Len(t, full.Channels, 1)
	channel := full.Channels[0]
	require.Equal(t, uint(1), channel.Target.ID)
	require.Equal(t, storage.HealthStateOpen, channel.State)
	require.Empty(t, channel.Reason)
	require.NotNil(t, channel.ObservedAt)
	require.Equal(t, 1, channel.Metrics.RequestCount)
	require.Equal(t, 0, channel.Metrics.UpstreamCount)
	require.Equal(t, 2, full.ProbeConsumption.Total.RequestCount)

	restricted, err := svc.OpsChannels(t.Context(), scope, start, end)
	require.NoError(t, err)
	trace.check(t, 4, 2, 0)
	require.Len(t, restricted.Channels, 1)
	require.Equal(t, storage.HealthStateUnknown, restricted.Channels[0].State)
	require.Nil(t, restricted.Channels[0].ObservedAt)
	require.Equal(t, channel.RequestMetrics, restricted.Channels[0].RequestMetrics)
	require.Equal(t, 1, restricted.Channels[0].Metrics.UpstreamCount)

	scope.AllUpstreams = true
	all, err := svc.OpsChannels(t.Context(), scope, start, end)
	require.NoError(t, err)
	trace.check(t, 5, 2, 1)
	require.Len(t, all.Channels, 1)
	require.Equal(t, storage.HealthStateOpen, all.Channels[0].State)
	require.Empty(t, all.Channels[0].Reason)
	require.Equal(t, 2, all.Channels[0].RequestMetrics.RequestCount)

	// Read normalization must not initialize missing settings or migrate legacy values.
	var count int64
	require.NoError(t, db.Model(&storage.HealthSettings{}).Count(&count).Error)
	require.Zero(t, count)
	require.NoError(t, db.Create(&storage.HealthSettings{ID: 1}).Error)
	unscoped, err := svc.Overview(start, end)
	require.NoError(t, err)
	trace.check(t, 7, 1, 1)
	require.Len(t, unscoped.Channels, 3)
	require.Equal(t, "private", unscoped.Channels[2].Reason)
	settings, err := svc.Settings(true)
	require.NoError(t, err)
	trace.check(t, 4, 1, 0)
	require.Len(t, settings.Targets, 3)
	require.Equal(t, settings.Defaults.Thresholds, settings.Targets[0].EffectiveThresholds)
}

func TestOverviewConsumptionIncludesUntargetedRetriesAndIndependentCharges(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	plan := addProbeUsagePlan(t, repo, 7, 501)
	deletedID := uint(9999)
	tokens := int64(13)
	require.NoError(t, db.Create(&[]storage.HealthObservation{
		{Source: "upstream", SourceRecordID: "retry", ProbeRequestID: "retry", ProbePlanID: &plan.ID, UpstreamChannelID: 7, StartedAt: start, MatchConfidence: storage.ProbeRetryAttempt, PromptTokens: &tokens},
		{TargetID: 1, Source: "upstream", SourceRecordID: "a", ProbeRequestID: "final", ProbePlanID: &plan.ID, UpstreamChannelID: 7, StartedAt: start, MatchConfidence: "active_probe", Success: true, CompletionTokens: &tokens},
		{TargetID: 2, Source: "upstream", SourceRecordID: "b", ProbeRequestID: "final", ProbePlanID: &plan.ID, UpstreamChannelID: 7, StartedAt: start, MatchConfidence: "active_probe", Success: true, CompletionTokens: &tokens},
	}).Error)
	// SQLite cannot mix DEFAULT and explicit probe_plan_id values in one insert.
	require.NoError(t, db.Create(&[]storage.HealthObservation{
		{Source: "upstream", SourceRecordID: "legacy", UpstreamChannelID: 7, StartedAt: start, MatchConfidence: "active_probe"},
		{Source: "upstream", SourceRecordID: "hidden", ProbeRequestID: "hidden", UpstreamChannelID: 8, StartedAt: start, MatchConfidence: "active_probe"},
		{Source: "upstream", SourceRecordID: "next", ProbeRequestID: "next", UpstreamChannelID: 7, StartedAt: end, MatchConfidence: "active_probe"},
	}).Error)
	require.NoError(t, db.Create(&[]storage.HealthProbeUsageRecord{
		{UsageKey: "a", UpstreamChannelID: 7, ProbePlanID: &plan.ID, UsedAt: start, ActualCost: 0.25},
		{UsageKey: "b", UpstreamChannelID: 7, ProbePlanID: &plan.ID, UsedAt: start, ActualCost: 0.5},
		{UsageKey: "deleted", UpstreamChannelID: 7, ProbePlanID: &deletedID, UsedAt: start, ActualCost: 1},
		{UsageKey: "unassigned", UpstreamChannelID: 7, UsedAt: start, ActualCost: 2},
		{UsageKey: "hidden", UpstreamChannelID: 8, UsedAt: start, ActualCost: 4},
		{UsageKey: "next", UpstreamChannelID: 7, UsedAt: end, ActualCost: 8},
	}).Error)
	// No visible gateway targets. Account-level consumption must still be complete.
	svc := NewService(repo, nil, nil, nil).ReadScoped(storage.NativeReadScope{UpstreamIDs: []uint{7}})
	overview, err := svc.OverviewContext(t.Context(), start, end)
	require.NoError(t, err)
	require.Empty(t, overview.Channels)
	consumption := overview.ProbeConsumption
	require.Equal(t, 1, consumption.LegacyObservationCount)
	require.Equal(t, ProbeConsumption{RequestCount: 2, SuccessCount: 1, PromptTokens: 13, CompletionTokens: 13, TotalTokens: 26, UsageRecordCount: 4, ActualCost: 3.75}, consumption.Total)
	require.Len(t, consumption.Plans, 3)
	require.Equal(t, plan.Name, consumption.Plans[0].Name)
	require.Equal(t, 2, consumption.Plans[0].UsageRecordCount)
	require.Equal(t, 0.75, consumption.Plans[0].ActualCost)
	require.Equal(t, "已删除计划 #9999", consumption.Plans[1].Name)
	require.Equal(t, "未归属计划", consumption.Plans[2].Name)
}

func TestOverviewWindowScanLimitsDiscardPartialData(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	require.NoError(t, db.Create(&[]storage.HealthTarget{
		{ID: 1, DownstreamID: 1, DownstreamChannelID: 10, Name: "z", LastSeenAt: start},
		{ID: 2, DownstreamID: 1, DownstreamChannelID: 11, Name: "a", LastSeenAt: start},
	}).Error)
	require.NoError(t, db.Create(&[]storage.HealthObservation{
		{TargetID: 1, Source: "downstream", SourceRecordID: "one", StartedAt: start},
		{TargetID: 2, Source: "downstream", SourceRecordID: "two", StartedAt: start},
	}).Error)
	opts := overviewReadOptions{maxTargets: 2, maxObservations: 2}
	window, err := loadOverviewWindow(t.Context(), repo.ReadOnly(), start, end, opts)
	require.NoError(t, err)
	require.False(t, window.scanCapped)
	require.Len(t, window.byTarget, 2)
	require.Equal(t, uint(2), window.targets[0].ID)

	opts.maxObservations = 1
	window, err = loadOverviewWindow(t.Context(), repo.ReadOnly(), start, end, opts)
	require.NoError(t, err)
	require.True(t, window.scanCapped)
	require.Len(t, window.targets, 2)
	require.Empty(t, window.byTarget)

	opts.maxTargets = 1
	window, err = loadOverviewWindow(t.Context(), repo.ReadOnly(), start, end, opts)
	require.NoError(t, err)
	require.True(t, window.scanCapped)
	require.Empty(t, window.targets)
	require.Empty(t, window.byTarget)
}

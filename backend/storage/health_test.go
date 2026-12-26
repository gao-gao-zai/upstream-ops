package storage

import (
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func openHealthTestDB(t *testing.T) *Health {
	t.Helper()
	db, err := Open(DBConfig{
		Driver: DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "health.db"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return NewHealth(db)
}

func TestHealthSyncCannotRestoreARevokedDemandPlan(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now().UTC().Truncate(time.Second)
	planID := uint(123)
	row := HealthTarget{
		DownstreamID: 1, DownstreamChannelID: 10, Name: "old", RemoteStatus: 1, Enabled: true,
		DemandProbePlanID: &planID, DemandProbeGroup: "g", UpstreamChannelID: 8, UpstreamKeyID: 11,
		UpstreamGroup: "old", LastSeenAt: now, RetiredAt: &now,
	}
	require.NoError(t, repo.db.Create(&row).Error)
	// Deterministically interleave a settings write after the inventory
	// read. Use the same transaction so this also works with SQLite.
	changed := false
	const hook = "test:withdraw_demand_after_inventory_read"
	require.NoError(t, repo.db.Callback().Query().After("gorm:query").Register(hook, func(tx *gorm.DB) {
		if _, ok := tx.Statement.Dest.(*[]HealthTarget); !ok || changed {
			return
		}
		changed = true
		err := tx.Session(&gorm.Session{NewDB: true}).Model(&HealthTarget{}).Where("id = ?", row.ID).
			UpdateColumns(map[string]any{
				"enabled": false, "demand_probe_plan_id": nil, "demand_probe_group": "",
				"poll_interval_seconds": 121, "last_collected_at": now,
			}).Error
		if err != nil {
			tx.AddError(err)
		}
	}))
	defer repo.db.Callback().Query().Remove(hook)
	require.NoError(t, repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10, Name: "new", DownstreamGroups: EncodeHealthTargetGroups([]string{"new"}),
	}}, now.Add(time.Minute)))
	require.True(t, changed)
	var got HealthTarget
	require.NoError(t, repo.db.First(&got, row.ID).Error)
	require.False(t, got.Enabled)
	require.Nil(t, got.DemandProbePlanID)
	require.Empty(t, got.DemandProbeGroup)
	require.Equal(t, 121, got.PollIntervalSeconds)
	require.NotNil(t, got.LastCollectedAt)
	require.True(t, got.LastCollectedAt.Equal(now))
	require.Equal(t, "new", got.Name)
	require.Equal(t, []string{"new"}, HealthTargetGroups(got))
	require.Zero(t, got.UpstreamChannelID)
	require.Zero(t, got.UpstreamKeyID)
	require.Empty(t, got.UpstreamGroup)
	require.Zero(t, got.RemoteStatus)
	require.Nil(t, got.RetiredAt)
}

func TestHealthAutoMigrateCreatesDetailQueryIndexes(t *testing.T) {
	repo := openHealthTestDB(t)
	for _, index := range []string{
		"idx_health_observation_target_started",
		"idx_health_observation_target_source_started",
		"idx_health_observation_pending",
		"idx_health_observation_pending_v2",
		"idx_health_observation_recovery_failure",
		"idx_health_observation_recovery_probe",
		"idx_health_observation_probe_started",
		"idx_health_observation_source_started",
		"idx_health_observation_probe_request",
		"idx_health_observation_probe_plan",
	} {
		if !repo.db.Migrator().HasIndex(&HealthObservation{}, index) {
			t.Fatalf("missing health observation index %s", index)
		}
	}
	if !repo.db.Migrator().HasIndex(&HealthStateTransition{}, "idx_health_transition_target_changed") {
		t.Fatal("missing health transition detail index")
	}
}

func TestProbeConsumptionObservationsReturnsPhysicalProbeFields(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now().Truncate(time.Second)
	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10, Name: "probe-target", RemoteStatus: 1,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	planID := uint(17)
	prompt, completion := int64(12), int64(4)
	rows := []HealthObservation{
		{
			TargetID: targets[0].ID, Source: "upstream", SourceRecordID: "active",
			ProbeRequestID: "physical-1", ProbePlanID: &planID,
			MatchConfidence: "active_probe", Success: true,
			PromptTokens: &prompt, CompletionTokens: &completion,
			StartedAt: now.Add(-time.Minute), CollectedAt: now,
		},
		{
			TargetID: targets[0].ID, Source: "downstream", SourceRecordID: "actual",
			Success: true, StartedAt: now.Add(-30 * time.Second), CollectedAt: now,
		},
	}
	for index := range rows {
		if err := repo.SaveObservation(&rows[index]); err != nil {
			t.Fatal(err)
		}
	}

	got, err := repo.ProbeConsumptionObservations(now.Add(-time.Hour), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ProbeRequestID != "physical-1" ||
		got[0].ProbePlanID == nil || *got[0].ProbePlanID != planID ||
		got[0].PromptTokens == nil || *got[0].PromptTokens != prompt ||
		got[0].CompletionTokens == nil || *got[0].CompletionTokens != completion {
		t.Fatalf("probe consumption rows = %#v", got)
	}
}

func TestProbeUsageRecordsUpsertAndQuery(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now().Truncate(time.Second)
	planID := uint(7)
	record := HealthProbeUsageRecord{
		UsageKey:          "1:2:3",
		ProbePlanID:       &planID,
		UpstreamChannelID: 1,
		UpstreamKeyID:     2,
		UpstreamRecordID:  3,
		ModelName:         "probe-model",
		Quota:             50,
		QuotaPerUnit:      100,
		ActualCost:        0.5,
		PromptTokens:      10,
		CompletionTokens:  2,
		UsedAt:            now,
		CollectedAt:       now,
	}
	if err := repo.UpsertProbeUsageRecords([]HealthProbeUsageRecord{record}); err != nil {
		t.Fatal(err)
	}
	record.ActualCost = 0.75
	record.CompletionTokens = 4
	if err := repo.UpsertProbeUsageRecords([]HealthProbeUsageRecord{record}); err != nil {
		t.Fatal(err)
	}
	rows, err := repo.ProbeUsageRecords(now.Add(-time.Minute), now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || math.Abs(rows[0].ActualCost-0.75) > 0.000001 ||
		rows[0].CompletionTokens != 4 || rows[0].ProbePlanID == nil || *rows[0].ProbePlanID != planID {
		t.Fatalf("probe usage rows = %#v", rows)
	}
}

func TestMigrateHealthProbePlansCreatesSharedAndPrivatePlansIdempotently(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now()
	targets := []HealthTarget{
		{
			DownstreamID: 1, DownstreamChannelID: 10, Name: "channel-a", RemoteStatus: 1,
			AutoBackfillEnabled: true, BackfillProbeGroup: "shared",
			UpstreamChannelID: 7, UpstreamChannelName: "upstream",
			UpstreamKeyID: 70, UpstreamKeyName: "key",
			BackfillModel: "probe-model", BackfillAPIFormat: "openai_chat", LastSeenAt: now,
		},
		{
			DownstreamID: 1, DownstreamChannelID: 20, Name: "channel-b", RemoteStatus: 1,
			AutoBackfillEnabled: true, BackfillProbeGroup: "shared",
			UpstreamChannelID: 7, UpstreamChannelName: "upstream",
			UpstreamKeyID: 70, UpstreamKeyName: "key",
			BackfillModel: "probe-model", BackfillAPIFormat: "openai_chat", LastSeenAt: now,
		},
		{
			DownstreamID: 1, DownstreamChannelID: 30, Name: "channel-c", RemoteStatus: 1,
			AutoBackfillEnabled: true,
			UpstreamChannelID:   7, UpstreamChannelName: "upstream",
			UpstreamKeyID: 70, UpstreamKeyName: "key",
			BackfillModel: "probe-model", BackfillAPIFormat: "openai_chat", LastSeenAt: now,
		},
		{
			DownstreamID: 1, DownstreamChannelID: 40, Name: "retired", RemoteStatus: 1,
			AutoBackfillEnabled: true,
			UpstreamChannelID:   7, UpstreamKeyID: 70,
			BackfillModel: "probe-model", BackfillAPIFormat: "openai_chat",
			LastSeenAt: now, RetiredAt: &now,
		},
	}
	if err := repo.db.Create(&targets).Error; err != nil {
		t.Fatal(err)
	}

	if err := migrateHealthProbePlans(repo.db); err != nil {
		t.Fatal(err)
	}
	plans, err := repo.ListProbePlans()
	if err != nil {
		t.Fatal(err)
	}
	if len(plans) != 2 {
		t.Fatalf("plans = %#v, want one shared and one private plan", plans)
	}
	got, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	if got[0].ProbePlanID == nil || got[1].ProbePlanID == nil || got[2].ProbePlanID == nil {
		t.Fatalf("migrated targets = %#v", got)
	}
	if *got[0].ProbePlanID != *got[1].ProbePlanID || *got[0].ProbePlanID == *got[2].ProbePlanID {
		t.Fatalf("probe plan assignments = %v, %v, %v", got[0].ProbePlanID, got[1].ProbePlanID, got[2].ProbePlanID)
	}
	var retired HealthTarget
	if err := repo.db.Where("downstream_channel_id = ?", 40).First(&retired).Error; err != nil {
		t.Fatal(err)
	}
	if retired.ProbePlanID != nil {
		t.Fatalf("retired target should not be migrated: %#v", retired)
	}

	if err := migrateHealthProbePlans(repo.db); err != nil {
		t.Fatal(err)
	}
	plans, err = repo.ListProbePlans()
	if err != nil {
		t.Fatal(err)
	}
	if len(plans) != 2 {
		t.Fatalf("idempotent migration created %d plans, want 2", len(plans))
	}
}

func TestHealthProbePlanDeleteUnassignsTargetsAndDisablesLegacyFallback(t *testing.T) {
	repo := openHealthTestDB(t)
	if err := repo.db.Create(&Channel{ID: 7, Name: "supplier", Type: ChannelTypeNewAPI, SiteURL: "https://supplier.invalid"}).Error; err != nil {
		t.Fatal(err)
	}
	plan, err := repo.CreateProbePlan(HealthProbePlan{
		Name: "shared", Enabled: true,
		UpstreamChannelID: 7, UpstreamKeyID: 70,
		Model: "probe-model", APIFormat: "openai_chat",
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10, Name: "channel", RemoteStatus: 1,
		AutoBackfillEnabled: true, LastSeenAt: now,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	settings, err := repo.Settings()
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateSettings(*settings, []HealthTargetSettingsUpdate{{
		ID: targets[0].ID, Enabled: true, ProbePlanID: &plan.ID,
		AutoBackfillEnabled: true,
	}}); err != nil {
		t.Fatal(err)
	}

	plan.Name = "renamed"
	updated, err := repo.UpdateProbePlan(*plan)
	if err != nil {
		t.Fatal(err)
	}
	if updated.Name != "renamed" {
		t.Fatalf("updated plan = %#v", updated)
	}
	if err := repo.DeleteProbePlan(plan.ID); err != nil {
		t.Fatal(err)
	}
	target, err := repo.FindTarget(targets[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if target.ProbePlanID != nil || target.AutoBackfillEnabled {
		t.Fatalf("target after plan deletion = %#v", target)
	}
}

func TestHealthProbePlanCanBeCreatedDisabled(t *testing.T) {
	repo := openHealthTestDB(t)
	if err := repo.db.Create(&Channel{ID: 7, Name: "supplier", Type: ChannelTypeNewAPI, SiteURL: "https://supplier.invalid"}).Error; err != nil {
		t.Fatal(err)
	}
	plan, err := repo.CreateProbePlan(HealthProbePlan{
		Name: "paused", Enabled: false,
		UpstreamChannelID: 7, UpstreamKeyID: 70,
		Model: "probe-model", APIFormat: "openai_chat",
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Enabled {
		t.Fatalf("created plan = %#v, want disabled", plan)
	}
	var stored HealthProbePlan
	if err := repo.db.First(&stored, plan.ID).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Enabled {
		t.Fatalf("stored plan = %#v, want disabled", stored)
	}
}

func TestHealthSettingsReadDoesNotRewriteNormalizedRow(t *testing.T) {
	repo := openHealthTestDB(t)
	if _, err := repo.Settings(); err != nil {
		t.Fatal(err)
	}

	updateCount := 0
	callbackName := "test:count_health_settings_updates"
	if err := repo.db.Callback().Update().Before("gorm:update").Register(callbackName, func(tx *gorm.DB) {
		if tx.Statement.Table == "health_settings" {
			updateCount++
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = repo.db.Callback().Update().Remove(callbackName)
	})

	if _, err := repo.Settings(); err != nil {
		t.Fatal(err)
	}
	if updateCount != 0 {
		t.Fatalf("normalized settings read issued %d updates, want 0", updateCount)
	}
}

func TestHealthCollectionStartUsesFallbackWhenEmpty(t *testing.T) {
	repo := openHealthTestDB(t)
	fallback := time.Now().Add(-time.Hour).Truncate(time.Second)

	got, err := repo.CollectionStart(1, fallback)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(fallback) {
		t.Fatalf("collection start = %s, want %s", got, fallback)
	}
}

func TestHealthTargetGroupsAreNormalizedAndPersisted(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now()
	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10,
		Name:                "grouped",
		DownstreamGroups:    EncodeHealthTargetGroups([]string{" vip ", "beta", "vip"}),
		RemoteStatus:        1,
	}}, now); err != nil {
		t.Fatal(err)
	}

	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 {
		t.Fatalf("targets = %#v", targets)
	}
	got := HealthTargetGroups(targets[0])
	want := []string{"beta", "vip"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("groups = %#v, want %#v", got, want)
	}
}

func TestStrategyHealthyStatesAreNormalizedPersistedAndPreservedBySync(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now()
	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10, Name: "exempted", RemoteStatus: 1, Enabled: true,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	settings, err := repo.Settings()
	if err != nil {
		t.Fatal(err)
	}
	want := []HealthState{HealthStateUnknown, HealthStateDegraded, HealthStateHalfOpen}
	if err := repo.UpdateSettings(*settings, []HealthTargetSettingsUpdate{{
		ID: targets[0].ID, Enabled: true,
		StrategyHealthyStates: []HealthState{
			HealthStateHalfOpen, HealthStateUnknown, HealthStateDegraded, HealthStateUnknown,
		},
	}}); err != nil {
		t.Fatal(err)
	}

	got, err := repo.FindTarget(targets[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.StrategyHealthyStates, want) {
		t.Fatalf("strategy healthy states = %#v, want %#v", got.StrategyHealthyStates, want)
	}

	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10, Name: "renamed", RemoteStatus: 1, Enabled: true,
	}}, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	got, err = repo.FindTarget(targets[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.StrategyHealthyStates, want) {
		t.Fatalf("strategy healthy states after sync = %#v, want %#v", got.StrategyHealthyStates, want)
	}
	if err := repo.UpdateSettings(*settings, []HealthTargetSettingsUpdate{{
		ID: got.ID, Enabled: true, StrategyHealthyStates: []HealthState{HealthStateHealthy},
	}}); err == nil {
		t.Fatal("healthy must be rejected as a redundant strategy exemption")
	}
}

func TestHealthCollectionStartUsesLatestDownstreamObservation(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now().Truncate(time.Second)
	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10,
		Name:                "monitored",
		RemoteStatus:        1,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	for i, startedAt := range []time.Time{now.Add(-10 * time.Minute), now.Add(-3 * time.Minute)} {
		if err := repo.SaveObservation(&HealthObservation{
			TargetID:       targets[0].ID,
			Source:         "downstream",
			SourceRecordID: string(rune('1' + i)),
			ChannelName:    targets[0].Name,
			Success:        true,
			StartedAt:      startedAt,
			CollectedAt:    now,
		}); err != nil {
			t.Fatal(err)
		}
	}

	got, err := repo.CollectionStart(1, now.Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	want := now.Add(-5 * time.Minute)
	if !got.Equal(want) {
		t.Fatalf("collection start = %s, want %s", got, want)
	}
}

func TestHealthUpsertObservationsBackfillsMissingOutputTPS(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now().Truncate(time.Second)
	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10,
		Name:                "monitored",
		RemoteStatus:        1,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	base := HealthObservation{
		TargetID: targets[0].ID, Source: "downstream", SourceRecordID: "remote-1",
		DownstreamChannelID: 10, ChannelName: "monitored", Success: true,
		StartedAt: now.Add(-time.Minute), CollectedAt: now,
	}
	if _, err := repo.UpsertObservations([]HealthObservation{base}); err != nil {
		t.Fatal(err)
	}

	totalLatency, outputDuration := int64(68000), int64(68000)
	outputTPS := 51.0
	backfilled := base
	backfilled.DownstreamGroup = "Plus"
	backfilled.TotalLatencyMS = &totalLatency
	backfilled.OutputDurationMS = &outputDuration
	backfilled.OutputTPS = &outputTPS
	backfilled.OutputTPSEstimated = true
	if _, err := repo.UpsertObservations([]HealthObservation{backfilled}); err != nil {
		t.Fatal(err)
	}

	observations, err := repo.Observations([]uint{targets[0].ID}, now.Add(-time.Hour), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(observations) != 1 || observations[0].OutputTPS == nil || *observations[0].OutputTPS != outputTPS ||
		observations[0].DownstreamGroup != "Plus" {
		t.Fatalf("observations = %#v", observations)
	}

	if _, err := repo.UpsertObservations([]HealthObservation{base}); err != nil {
		t.Fatal(err)
	}
	observations, err = repo.Observations([]uint{targets[0].ID}, now.Add(-time.Hour), now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if observations[0].OutputTPS == nil || *observations[0].OutputTPS != outputTPS {
		t.Fatalf("output TPS was overwritten: %#v", observations[0])
	}
	if observations[0].DownstreamGroup != "Plus" {
		t.Fatalf("downstream group was overwritten: %#v", observations[0])
	}
}

func TestHealthSyncKeepsDisabledTargetDisabled(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now()
	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamID: 1, DownstreamChannelID: 10, Name: "disabled",
		RemoteStatus: 2, Enabled: false, LastSeenAt: now,
	}}, now); err != nil {
		t.Fatal(err)
	}

	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 || targets[0].Enabled {
		t.Fatalf("targets = %#v", targets)
	}
	enabled, err := repo.EnabledTargets()
	if err != nil {
		t.Fatal(err)
	}
	if len(enabled) != 0 {
		t.Fatalf("enabled targets = %#v", enabled)
	}
}

func TestHealthAutoBackfillDefaultsDisabledAndSurvivesSync(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now()
	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10, Name: "backfill", RemoteStatus: 1,
		UpstreamChannelID: 2, UpstreamKeyID: 20,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	if targets[0].AutoBackfillEnabled {
		t.Fatal("new target auto backfill should default to disabled")
	}
	if err := repo.UpdateSettings(HealthSettings{}, []HealthTargetSettingsUpdate{{
		ID: targets[0].ID, Enabled: true, AutoBackfillEnabled: true,
		BackfillModel: " probe-model ", BackfillAPIFormat: "openai_chat",
		BackfillProbeGroup: " shared ",
	}}); err != nil {
		t.Fatal(err)
	}
	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10, Name: "backfill renamed", RemoteStatus: 1,
		UpstreamChannelID: 2, UpstreamKeyID: 20,
	}}, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	got, err := repo.FindTarget(targets[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if !got.AutoBackfillEnabled || got.BackfillModel != "probe-model" ||
		got.BackfillAPIFormat != "openai_chat" || got.BackfillProbeGroup != "shared" {
		t.Fatalf("auto backfill config = %#v", got)
	}
}

func TestHealthSettingsApplyDefaultsAndChannelOverrides(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now()
	if err := repo.SyncTargets(1, []HealthTarget{{
		DownstreamChannelID: 10, Name: "overridable", RemoteStatus: 1, Enabled: true,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := repo.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	overrideDelay := 15
	overrideTTFT := int64(12000)
	overridePoll := 60
	if err := repo.UpdateSettings(HealthSettings{
		BackfillDelaySeconds: 90, StaleAfterSeconds: 600,
		AvailabilityDegraded: 0.90, AvailabilityOpen: 0.70, TTFTDegradedMS: 8000,
		ProbeConcurrency: 6, ProbeTimeoutSeconds: 45, CollectTimeoutSeconds: 480,
	}, []HealthTargetSettingsUpdate{{
		ID:      targets[0].ID,
		Enabled: true,
		Overrides: HealthTargetOverrides{
			BackfillDelaySeconds: &overrideDelay,
			TTFTDegradedMS:       &overrideTTFT,
			PollIntervalSeconds:  &overridePoll,
		},
	}}); err != nil {
		t.Fatal(err)
	}

	got, err := repo.FindTarget(targets[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.BackfillDelaySeconds != overrideDelay || got.StaleAfterSeconds != 600 ||
		got.AvailabilityDegraded != 0.90 || got.AvailabilityOpen != 0.70 ||
		got.TTFTDegradedMS != overrideTTFT || got.PollIntervalSeconds != overridePoll {
		t.Fatalf("effective target = %#v", got)
	}
	if got.BackfillDelaySecondsOverride == nil || *got.BackfillDelaySecondsOverride != overrideDelay ||
		got.TTFTDegradedMSOverride == nil || *got.TTFTDegradedMSOverride != overrideTTFT ||
		got.PollIntervalSecondsOverride == nil || *got.PollIntervalSecondsOverride != overridePoll {
		t.Fatalf("target overrides = %#v", got)
	}
	settings, err := repo.Settings()
	if err != nil {
		t.Fatal(err)
	}
	if settings.ProbeConcurrency != 6 || settings.ProbeTimeoutSeconds != 45 ||
		settings.CollectTimeoutSeconds != 480 {
		t.Fatalf("execution settings = %#v", settings)
	}

	if err := repo.UpdateSettings(HealthSettings{
		BackfillDelaySeconds: 30, StaleAfterSeconds: 120,
		AvailabilityDegraded: 0.95, AvailabilityOpen: 0.80, TTFTDegradedMS: 9000,
	}, []HealthTargetSettingsUpdate{{
		ID: targets[0].ID, Enabled: true, Overrides: HealthTargetOverrides{},
	}}); err != nil {
		t.Fatal(err)
	}
	got, err = repo.FindTarget(targets[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.BackfillDelaySeconds != 30 || got.StaleAfterSeconds != 120 ||
		got.TTFTDegradedMS != 9000 || got.PollIntervalSeconds != 30 ||
		got.BackfillDelaySecondsOverride != nil || got.PollIntervalSecondsOverride != nil ||
		got.StaleAfterSecondsOverride != nil || got.AvailabilityDegradedOverride != nil ||
		got.AvailabilityOpenOverride != nil || got.TTFTDegradedMSOverride != nil ||
		got.ThresholdOverrides != nil || got.ThresholdOverridesJSON != "" {
		t.Fatalf("reset target = %#v", got)
	}
}

func TestHealthSettingsPersistStructuredThresholdsAndVersionOnlyChangesForPolicy(t *testing.T) {
	repo := openHealthTestDB(t)
	initial, err := repo.Settings()
	if err != nil {
		t.Fatal(err)
	}

	executionOnly := *initial
	executionOnly.ProbeConcurrency++
	if err := repo.UpdateSettings(executionOnly, nil); err != nil {
		t.Fatal(err)
	}
	afterExecution, err := repo.Settings()
	if err != nil {
		t.Fatal(err)
	}
	if afterExecution.PolicyVersion != initial.PolicyVersion {
		t.Fatalf("execution-only policy version = %d, want %d", afterExecution.PolicyVersion, initial.PolicyVersion)
	}

	thresholdUpdate := *afterExecution
	thresholdUpdate.ThresholdsJSON = ""
	thresholdUpdate.Thresholds.Open.ConsecutiveFailures++
	if err := repo.UpdateSettings(thresholdUpdate, nil); err != nil {
		t.Fatal(err)
	}
	afterThreshold, err := repo.Settings()
	if err != nil {
		t.Fatal(err)
	}
	if afterThreshold.PolicyVersion != initial.PolicyVersion+1 {
		t.Fatalf("threshold policy version = %d, want %d", afterThreshold.PolicyVersion, initial.PolicyVersion+1)
	}
	if afterThreshold.Thresholds.Open.ConsecutiveFailures != thresholdUpdate.Thresholds.Open.ConsecutiveFailures {
		t.Fatalf("consecutive failures = %d, want %d",
			afterThreshold.Thresholds.Open.ConsecutiveFailures,
			thresholdUpdate.Thresholds.Open.ConsecutiveFailures,
		)
	}
}

func TestProbeKeyNamesRespectUTF8ByteLimitAndKeepStableSuffix(t *testing.T) {
	for _, test := range []struct {
		name    string
		account string
		group   string
		priorID uint
	}{
		{name: "long ASCII", account: strings.Repeat("Supplier", 10), group: strings.Repeat("Premium", 10)},
		{name: "long Chinese", account: strings.Repeat("星河供应商", 10), group: strings.Repeat("优选分组", 10)},
		{name: "large sequence", account: strings.Repeat("星河供应商", 10), group: strings.Repeat("优选分组", 10), priorID: 999999999},
		{name: "compact large sequence", account: strings.Repeat("星河供应商", 10), group: strings.Repeat("优选分组", 10), priorID: 999999999999999999},
	} {
		t.Run(test.name, func(t *testing.T) {
			repo := openHealthTestDB(t)
			account := Channel{Name: test.account, Type: ChannelTypeNewAPI, SiteURL: "https://supplier.invalid"}
			require.NoError(t, repo.db.Create(&account).Error)
			if test.priorID > 0 {
				op := "very-large-sequence"
				prior := HealthProbeKey{ID: test.priorID, OperationID: &op, Name: "existing", Source: "system", State: "unused", UpstreamChannelID: account.ID}
				require.NoError(t, repo.db.Create(&prior).Error)
			}
			operationID := "name-byte-boundary"
			record, created, err := repo.BeginProbeKeyCreate(HealthProbeKey{OperationID: &operationID, RequestVersion: "v1", AccountVersion: ProbeAccountVersion(&account), UpstreamChannelID: account.ID, GroupName: test.group}, account.Name)
			require.NoError(t, err)
			require.True(t, created)
			require.LessOrEqual(t, len(record.Name), 50)
			require.LessOrEqual(t, len([]rune(record.Name)), 30)
			require.True(t, utf8.ValidString(record.Name))
			require.True(t, strings.HasPrefix(record.Name, "健康探测"))
			labels := strings.Split(record.Name, "·")
			require.Len(t, labels, 4)
			require.NotEmpty(t, strings.TrimSpace(labels[1]))
			require.NotEmpty(t, strings.TrimSpace(labels[2]))
			require.Equal(t, fmt.Sprintf("%03d", record.ID), strings.TrimSpace(labels[3]))
			replayed, created, err := repo.BeginProbeKeyCreate(HealthProbeKey{OperationID: &operationID, RequestVersion: "v1", AccountVersion: ProbeAccountVersion(&account), UpstreamChannelID: account.ID}, "changed display name")
			require.NoError(t, err)
			require.False(t, created)
			require.Equal(t, record.ID, replayed.ID)
			require.Equal(t, record.Name, replayed.Name)
		})
	}
}
func TestConcurrentProbePlanReplacementRetainsExactlyOneCurrentAssignment(t *testing.T) {
	repo := openHealthTestDB(t)
	for _, id := range []uint{1, 2, 3} {
		require.NoError(t, repo.db.Create(&Channel{ID: id, Name: fmt.Sprintf("supplier-%d", id), Type: ChannelTypeNewAPI, SiteURL: "https://supplier.invalid"}).Error)
	}
	plan, err := repo.CreateProbePlan(HealthProbePlan{Name: "shared", ProbeOnly: true, Enabled: true, UpstreamChannelID: 1, UpstreamKeyID: 100, Model: "fixture", APIFormat: "openai_chat"})
	require.NoError(t, err)
	start := make(chan struct{})
	errors := make(chan error, 2)
	var wg sync.WaitGroup
	for _, accountID := range []uint{2, 3} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			changed := *plan
			changed.UpstreamChannelID = accountID
			_, err := repo.UpdateProbePlan(changed)
			errors <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errors)
	for err := range errors {
		require.NoError(t, err)
	}
	var current HealthProbePlan
	require.NoError(t, repo.db.First(&current, plan.ID).Error)
	var assignments []HealthProbeKeyAssignment
	require.NoError(t, repo.db.Where("plan_id = ? AND valid_until IS NULL", plan.ID).Find(&assignments).Error)
	require.Len(t, assignments, 1)
	var owner HealthProbeKey
	require.NoError(t, repo.db.First(&owner, assignments[0].ProbeKeyID).Error)
	require.Equal(t, current.UpstreamChannelID, owner.UpstreamChannelID)
	require.Equal(t, "in_use", owner.State)
	var active int64
	require.NoError(t, repo.db.Model(&HealthProbeKey{}).Where("state = ?", "in_use").Count(&active).Error)
	require.EqualValues(t, 1, active)
}

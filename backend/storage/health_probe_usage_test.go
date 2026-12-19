package storage

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestProbeKeyPlansAtMatchesSingleQueries(t *testing.T) {
	repo := openHealthTestDB(t)
	start := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
	end := func(ms int) *time.Time { v := at(ms); return &v }
	rows := []HealthProbeKeyAssignment{
		{ProbeKeyID: 7, PlanID: 1, ValidFrom: at(200), ValidUntil: end(800)},
		{ProbeKeyID: 7, PlanID: 1, ValidFrom: at(0), ValidUntil: end(400)},
		{ProbeKeyID: 7, PlanID: 1, ValidFrom: at(950), ValidUntil: end(1000)},
		{ProbeKeyID: 7, PlanID: 2, ValidFrom: at(1000), ValidUntil: end(1200)},
		{ProbeKeyID: 7, PlanID: 3, ValidFrom: at(1200), ValidUntil: end(2000)},
		{ProbeKeyID: 7, PlanID: 4, ValidFrom: at(1500), ValidUntil: end(1700)},
		{ProbeKeyID: 7, PlanID: 5, ValidFrom: at(1500), ValidUntil: end(1600)},
		{ProbeKeyID: 7, PlanID: 6, ValidFrom: at(1800)},
		{ProbeKeyID: 7, PlanID: 6, ValidFrom: at(1900)},
		{ProbeKeyID: 8, PlanID: 9, ValidFrom: at(-10000)},
	}
	require.NoError(t, repo.db.Create(&rows).Error)
	times := []time.Time{
		at(1200), at(-1000), at(0), at(200), at(400), at(799), at(800), at(950), at(1000),
		at(1000).Add(time.Nanosecond), at(1199), at(1499), at(1500), at(1600), at(1700),
		at(1800), at(1900), at(2000), at(1200), start.AddDate(8, 0, 0),
	}
	want := make([]*uint, len(times))
	for i, at := range times {
		var err error
		want[i], err = repo.ProbeKeyPlanAt(7, at)
		require.NoError(t, err)
	}
	queries := 0
	require.NoError(t, repo.db.Callback().Query().Before("gorm:query").Register("test:usage-reads", func(*gorm.DB) { queries++ }))
	got, err := repo.ProbeKeyPlansAt(7, nil)
	require.NoError(t, err)
	require.Empty(t, got)
	require.Zero(t, queries)
	got, err = repo.ProbeKeyPlansAt(7, times)
	require.NoError(t, err)
	require.Equal(t, 1, queries)
	require.Equal(t, want, got)
	require.Nil(t, got[8], "whole second spans more than one plan")
	require.NotNil(t, got[9])
	require.EqualValues(t, 2, *got[9], "subsecond record remains a point")
	require.NotNil(t, got[2])
	require.EqualValues(t, 1, *got[2], "multiple intervals of the same plan")
	got, err = repo.ProbeKeyPlansAt(99, times)
	require.NoError(t, err)
	require.Equal(t, make([]*uint, len(times)), got)
	require.Equal(t, 2, queries)
}

func TestProbeKeyPlansAtHandlesOffsetsAndScope(t *testing.T) {
	repo := openHealthTestDB(t)
	start := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	key := HealthProbeKey{UpstreamChannelID: 4}
	require.NoError(t, repo.db.Create(&key).Error)
	from := start.Add(900 * time.Millisecond).In(time.FixedZone("CST", 8*3600))
	require.NoError(t, repo.db.Create(&[]HealthProbeKeyAssignment{
		{ProbeKeyID: key.ID, PlanID: 3, ValidFrom: start, ValidUntil: &from},
		{ProbeKeyID: key.ID, PlanID: 4, ValidFrom: from},
	}).Error)
	times := []time.Time{start.In(time.FixedZone("MST", -7*3600)), start.Add(time.Millisecond)}
	got, err := repo.WithNativeReadScope(NativeReadScope{UpstreamIDs: []uint{4}}).ProbeKeyPlansAt(key.ID, times)
	require.NoError(t, err)
	require.Nil(t, got[0])
	require.NotNil(t, got[1])
	require.EqualValues(t, 3, *got[1])
	got, err = repo.WithNativeReadScope(NativeReadScope{}).ProbeKeyPlansAt(key.ID, times)
	require.NoError(t, err)
	require.Equal(t, []*uint{nil, nil}, got)
}

func TestProbeUsageBatchRollbackAndHistoricalOwner(t *testing.T) {
	repo := openHealthTestDB(t)
	old, changed := uint(11), uint(12)
	require.NoError(t, repo.UpsertProbeUsageRecords([]HealthProbeUsageRecord{{UsageKey: "0", ProbePlanID: &old, ActualCost: 1}}))
	records := make([]HealthProbeUsageRecord, 2*probeUsageBatchSize+1)
	for i := range records {
		records[i] = HealthProbeUsageRecord{UsageKey: fmt.Sprint(i), ProbePlanID: &changed, ActualCost: 2}
	}
	injected := errors.New("last batch failed")
	writes := 0
	require.NoError(t, repo.db.Callback().Create().Before("gorm:create").Register("test:fail-last-usage-batch", func(tx *gorm.DB) {
		writes++
		if writes == 3 {
			tx.AddError(injected)
		}
	}))
	require.ErrorIs(t, repo.UpsertProbeUsageRecords(records), injected)
	var saved []HealthProbeUsageRecord
	require.NoError(t, repo.db.Find(&saved).Error)
	require.Len(t, saved, 1)
	require.Equal(t, 1.0, saved[0].ActualCost)
	// GORM can populate IDs even for a rolled back transaction.
	for i := range records {
		records[i].ID = 0
	}
	require.NoError(t, repo.UpsertProbeUsageRecords(records))
	require.NoError(t, repo.db.Order("id ASC").Find(&saved).Error)
	require.Len(t, saved, len(records))
	require.Equal(t, 2.0, saved[0].ActualCost)
	require.Equal(t, &old, saved[0].ProbePlanID)
}

func TestProbeAccountVersionsBatchedAndScoped(t *testing.T) {
	repo := openHealthTestDB(t)
	account := Channel{
		Name: "fixture", Type: ChannelTypeNewAPI, SiteURL: "https://fixture.invalid/", Username: "test",
		RelayURLs: []string{"https://relay.invalid"}, CredentialMode: CredentialModeToken, ProbeIdentityEpoch: 5,
	}
	require.NoError(t, repo.db.Create(&account).Error)
	version := ProbeAccountVersion(&account)
	plans := make([]HealthProbePlan, 10)
	for i := range plans {
		plans[i] = HealthProbePlan{ProbeOnly: true, UpstreamChannelID: account.ID, UpstreamKeyID: int64(i + 1)}
	}
	require.NoError(t, repo.db.Create(&plans).Error)
	reads, writes := 0, 0
	require.NoError(t, repo.db.Callback().Query().Before("gorm:query").Register("test:account-reads", func(*gorm.DB) { reads++ }))
	require.NoError(t, repo.db.Callback().Create().Before("gorm:create").Register("test:backfill-writes", func(*gorm.DB) { writes++ }))
	require.NoError(t, repo.BackfillProbeKeys())
	require.Equal(t, 3, reads, "plans, existing keys, account versions")
	reads, writes = 0, 0
	require.NoError(t, repo.BackfillProbeKeys())
	require.Equal(t, 2, reads)
	require.Zero(t, writes)
	require.NoError(t, repo.db.Create(&[]HealthProbeKey{
		{UpstreamChannelID: account.ID, AccountVersion: "previous", State: "in_use"},
		{UpstreamChannelID: account.ID + 1, AccountVersion: version, State: "in_use"},
	}).Error)
	reads = 0
	keys, err := repo.ListProbeKeys()
	require.NoError(t, err)
	require.Equal(t, 2, reads)
	require.Len(t, keys, len(plans)+2)
	for _, key := range keys[:len(plans)] {
		require.Equal(t, version, key.AccountVersion)
		require.Equal(t, "in_use", key.State)
	}
	require.Equal(t, "review", keys[len(plans)].State)
	require.Equal(t, "review", keys[len(plans)+1].State)
	got, err := repo.ProbeKeysForUsage(account.ID, version)
	require.NoError(t, err)
	require.Equal(t, keys[:len(plans)], got)
	got, err = repo.WithNativeReadScope(NativeReadScope{}).ProbeKeysForUsage(account.ID, version)
	require.NoError(t, err)
	require.Empty(t, got)
}

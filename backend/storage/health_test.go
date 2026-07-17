package storage

import (
	"path/filepath"
	"testing"
	"time"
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

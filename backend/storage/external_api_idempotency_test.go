package storage

import (
	"path/filepath"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestExternalAPIIdempotencyExpiresAndUpdates(t *testing.T) {
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(t.TempDir(), "idempotency.db")})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	now := time.Now()
	record := &ExternalAPIIdempotencyRecord{
		ClientID: 1, Key: "retry-1", Method: "POST", Path: "/v1/test", BodyHash: "hash",
		ExpiresAt: now.Add(time.Hour), Status: 0,
	}
	if err := SaveExternalAPIIdempotency(db, record); err != nil {
		t.Fatalf("save: %v", err)
	}
	found, err := FindExternalAPIIdempotency(db, 1, "retry-1", now)
	if err != nil || found == nil {
		t.Fatalf("find: record=%#v err=%v", found, err)
	}
	found.Status = 200
	found.ResponseBody = `{"data":{"ok":true}}`
	if err := UpdateExternalAPIIdempotency(db, found); err != nil {
		t.Fatalf("update: %v", err)
	}
	found, err = FindExternalAPIIdempotency(db, 1, "retry-1", now)
	if err != nil || found.Status != 200 || found.ResponseBody == "" || found.KeyHash == nil || *found.KeyHash == "" {
		t.Fatalf("updated record=%#v err=%v", found, err)
	}

	staleInProgress := &ExternalAPIIdempotencyRecord{
		ClientID: 1, Key: "stale-in-progress", Method: "POST", Path: "/v1/test", BodyHash: "hash",
		ExpiresAt: now.Add(time.Hour), Status: 0,
	}
	if err := SaveExternalAPIIdempotency(db, staleInProgress); err != nil {
		t.Fatalf("save stale in-progress: %v", err)
	}
	if err := db.Model(staleInProgress).Update("created_at", now.Add(-11*time.Minute)).Error; err != nil {
		t.Fatalf("age stale in-progress: %v", err)
	}
	found, err = FindExternalAPIIdempotency(db, 1, "stale-in-progress", now)
	if err != nil || found == nil || found.Status != 0 {
		t.Fatalf("stale in-progress record=%#v err=%v", found, err)
	}

	expired := &ExternalAPIIdempotencyRecord{
		ClientID: 1, Key: "expired", Method: "POST", Path: "/v1/test", BodyHash: "hash",
		ExpiresAt: now.Add(-time.Hour), Status: 200,
	}
	if err := SaveExternalAPIIdempotency(db, expired); err != nil {
		t.Fatalf("save expired: %v", err)
	}
	if _, err := FindExternalAPIIdempotency(db, 1, "expired", now); err != gorm.ErrRecordNotFound {
		t.Fatalf("expired lookup err=%v", err)
	}
	if err := SaveExternalAPIIdempotency(db, &ExternalAPIIdempotencyRecord{
		ClientID: 1, Key: "expired", Method: "POST", Path: "/v1/test", BodyHash: "new-hash",
		ExpiresAt: now.Add(time.Hour), Status: 0,
	}); err != nil {
		t.Fatalf("expired key was not reusable: %v", err)
	}

	indexes, err := db.Migrator().GetIndexes(&ExternalAPIIdempotencyRecord{})
	if err != nil {
		t.Fatalf("get idempotency indexes: %v", err)
	}
	foundIndex := false
	for _, index := range indexes {
		if index.Name() != "idx_external_idempotency_key" {
			continue
		}
		unique, ok := index.Unique()
		if !ok || !unique {
			t.Fatalf("idempotency index is not unique: %#v", index)
		}
		foundIndex = true
	}
	if !foundIndex {
		t.Fatal("missing idempotency key index")
	}
}

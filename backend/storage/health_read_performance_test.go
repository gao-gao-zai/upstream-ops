package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"
	"unsafe"

	"gorm.io/gorm"
)

var probeReadColumns = []string{"probe_request_id", "probe_plan_id", "success", "prompt_tokens", "completion_tokens", "cache_tokens", "started_at", "match_confidence"}

func TestCompactProbeReadMatchesLegacyQuery(t *testing.T) {
	repo := openHealthTestDB(t)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	planID, tokens := uint(7), int64(123)
	rows := []HealthObservation{
		{Source: "upstream", SourceRecordID: "a", MatchConfidence: "active_probe", ProbeRequestID: "request", ProbePlanID: &planID, Success: true, PromptTokens: &tokens, StartedAt: start},
		{Source: "upstream", SourceRecordID: "b", MatchConfidence: "active_probe", ProbeRequestID: " request ", StartedAt: start.Add(time.Minute)},
		{Source: "upstream", SourceRecordID: "c", MatchConfidence: "active_probe", StartedAt: start.Add(2 * time.Minute)},
		{Source: "downstream", SourceRecordID: "d", MatchConfidence: "active_probe", StartedAt: start},
		{Source: "upstream", SourceRecordID: "e", StartedAt: start},
		{Source: "upstream", SourceRecordID: "f", MatchConfidence: "active_probe", StartedAt: end},
		{Source: "upstream", SourceRecordID: "g", MatchConfidence: "active_probe", StartedAt: start.Add(-time.Second)},
	}
	for i := range rows {
		if err := repo.db.Create(&rows[i]).Error; err != nil {
			t.Fatal(err)
		}
	}
	var legacy []HealthObservation
	if err := repo.db.Select(probeReadColumns).Where("source = ? AND match_confidence = ? AND started_at >= ? AND started_at < ?", "upstream", "active_probe", start, end).Order("started_at ASC").Find(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	want := make([]ProbeConsumptionObservation, len(legacy))
	for i, row := range legacy {
		want[i] = ProbeConsumptionObservation{ProbeRequestID: row.ProbeRequestID, ProbePlanID: row.ProbePlanID, Success: row.Success, PromptTokens: row.PromptTokens, CompletionTokens: row.CompletionTokens, CacheTokens: row.CacheTokens, StartedAt: row.StartedAt, MatchConfidence: row.MatchConfidence}
	}
	got, err := repo.ProbeConsumptionObservations(start, end)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || !reflect.DeepEqual(got, want) {
		t.Fatalf("compact result differs: got %#v want %#v", got, want)
	}
	if unsafe.Sizeof(ProbeConsumptionObservation{}) >= unsafe.Sizeof(HealthObservation{}) {
		t.Fatal("compact row is not smaller")
	}
	t.Logf("struct bytes: legacy=%d compact=%d", unsafe.Sizeof(HealthObservation{}), unsafe.Sizeof(ProbeConsumptionObservation{}))
}

func TestHealthRepositoryContextIsRequestScoped(t *testing.T) {
	repo := openHealthTestDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start, end := time.Now().Add(-time.Hour), time.Now()
	_, err := repo.WithContext(ctx).ProbeConsumptionObservations(start, end)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read returned %v", err)
	}
	if _, err := repo.ProbeConsumptionObservations(start, end); err != nil {
		t.Fatalf("shared repository was changed: %v", err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	if err := repo.db.Callback().Query().Before("gorm:query").Register("test:cancel-probe-read", func(tx *gorm.DB) { cancel() }); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repo.db.Callback().Query().Remove("test:cancel-probe-read") })
	_, err = repo.WithContext(ctx).ProbeConsumptionObservations(start, end)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation at query returned %v", err)
	}
}

func BenchmarkProbeConsumptionRead10K(b *testing.B) {
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(b.TempDir(), "probe.db")})
	if err != nil {
		b.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = sqlDB.Close() })
	if err := db.AutoMigrate(&HealthObservation{}); err != nil {
		b.Fatal(err)
	}
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	rows := make([]HealthObservation, 10000)
	for i := range rows {
		rows[i] = HealthObservation{Source: "upstream", SourceRecordID: fmt.Sprint(i), MatchConfidence: "active_probe", ProbeRequestID: fmt.Sprint(i), StartedAt: start.Add(time.Duration(i) * time.Millisecond), Success: true}
	}
	if err := db.CreateInBatches(rows, 100).Error; err != nil {
		b.Fatal(err)
	}
	for _, compact := range []bool{false, true} {
		b.Run(fmt.Sprintf("compact=%t", compact), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if compact {
					got, err := NewHealth(db).ProbeConsumptionObservations(start, end)
					if err != nil {
						b.Fatal(err)
					}
					if len(got) != len(rows) {
						b.Fatal("missing compact rows")
					}
				} else {
					var got []HealthObservation
					err := db.Select(probeReadColumns).Where("source = ? AND match_confidence = ? AND started_at >= ? AND started_at < ?", "upstream", "active_probe", start, end).Order("started_at ASC").Find(&got).Error
					if err != nil {
						b.Fatal(err)
					}
					if len(got) != len(rows) {
						b.Fatal("missing legacy rows")
					}
				}
			}
		})
	}
}

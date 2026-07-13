package storage

import (
	"path/filepath"
	"testing"
	"time"
)

func TestAggregateMarginsWeightsByRevenue(t *testing.T) {
	now := time.Now()
	got := AggregateMargins([]MarginFact{
		{Revenue: 100, Cost: 40, ExpectedRevenue: 100, ExpectedCost: 50, Quality: MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{Revenue: 10, Cost: 9, ExpectedRevenue: 10, ExpectedCost: 5, Quality: MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	})
	if got.GrossMarginRate == nil || *got.GrossMarginRate != (61.0/110.0) {
		t.Fatalf("gross margin = %v, want %v", got.GrossMarginRate, 61.0/110.0)
	}
	if got.ExpectedMarginRate == nil || *got.ExpectedMarginRate != 55.0/110.0 {
		t.Fatalf("expected margin = %v, want %v", got.ExpectedMarginRate, 55.0/110.0)
	}
	if got.CoverageRate != 1 {
		t.Fatalf("coverage = %v, want 1", got.CoverageRate)
	}
	if got.Cost == nil || *got.Cost != 49 {
		t.Fatalf("cost = %v, want 49", got.Cost)
	}
	if got.GrossProfit == nil || *got.GrossProfit != 61 {
		t.Fatalf("gross profit = %v, want 61", got.GrossProfit)
	}
}

func TestAggregateMarginsDoesNotTreatIncompleteCostAsZero(t *testing.T) {
	now := time.Now()
	got := AggregateMargins([]MarginFact{
		{Revenue: 100, Cost: 0, ExpectedRevenue: 100, ExpectedCost: 60, Quality: MarginQualityIncomplete, SettlementStatus: "pending", UpdatedAt: now},
	})
	if got.Cost != nil || got.GrossProfit != nil || got.GrossMarginRate != nil || got.VariancePP != nil {
		t.Fatalf("incomplete facts should not produce actual margin fields: %#v", got)
	}
	if got.CoverageRate != 0 {
		t.Fatalf("coverage = %v, want 0", got.CoverageRate)
	}
	if got.ExpectedMarginRate == nil || *got.ExpectedMarginRate != 0.4 {
		t.Fatalf("expected margin = %v, want 0.4", got.ExpectedMarginRate)
	}
}

func TestAggregateMarginsUsesOnlyCoveredRowsForActualMargin(t *testing.T) {
	now := time.Now()
	got := AggregateMargins([]MarginFact{
		{Revenue: 100, Cost: 40, ExpectedRevenue: 100, ExpectedCost: 50, Quality: MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{Revenue: 900, Cost: 0, ExpectedRevenue: 900, ExpectedCost: 450, Quality: MarginQualityIncomplete, SettlementStatus: "pending", UpdatedAt: now},
	})
	if got.Cost == nil || *got.Cost != 40 {
		t.Fatalf("cost = %v, want 40", got.Cost)
	}
	if got.GrossProfit == nil || *got.GrossProfit != 60 {
		t.Fatalf("gross profit = %v, want 60", got.GrossProfit)
	}
	if got.GrossMarginRate == nil || *got.GrossMarginRate != 0.6 {
		t.Fatalf("gross margin = %v, want 0.6", got.GrossMarginRate)
	}
	if got.CoverageRate != 0.1 {
		t.Fatalf("coverage = %v, want 0.1", got.CoverageRate)
	}
}

func TestAggregateMarginsReturnsNullForZeroRevenue(t *testing.T) {
	got := AggregateMargins([]MarginFact{{Cost: 4, Quality: MarginQualityUnavailable, SettlementStatus: "pending"}})
	if got.GrossMarginRate != nil || got.ExpectedMarginRate != nil || got.VariancePP != nil {
		t.Fatalf("zero revenue should not produce ratios: %#v", got)
	}
	if got.Quality != MarginQualityUnavailable || got.SettlementStatus != "pending" {
		t.Fatalf("unexpected zero revenue state: %#v", got)
	}
}

func TestAggregateMarginsEmptyFacts(t *testing.T) {
	got := AggregateMargins(nil)
	if got.Quality != MarginQualityUnavailable || got.GrossMarginRate != nil || got.Cost != nil {
		t.Fatalf("unexpected empty aggregate: %#v", got)
	}
}

func TestMarginsUpsertFactsIsIdempotent(t *testing.T) {
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(t.TempDir(), "margin.db")})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	repo := NewMargins(db)
	fact := MarginFact{BucketStart: time.Unix(100, 0), BucketEnd: time.Unix(4600, 0), DownstreamID: 1, DownstreamChannelID: 2, DownstreamGroup: "default", ModelName: "gpt", UpstreamChannelID: 3, UpstreamKeyID: 4, Revenue: 10, Cost: 5, ExpectedRevenue: 10, ExpectedCost: 4, Quality: MarginQualityExact, SettlementStatus: "settled", CalculationVersion: 1}
	if err := repo.UpsertFacts([]MarginFact{fact}); err != nil {
		t.Fatal(err)
	}
	fact.Cost = 6
	if err := repo.UpsertFacts([]MarginFact{fact}); err != nil {
		t.Fatal(err)
	}
	list, err := repo.ListFacts(1, time.Unix(0, 0), time.Unix(5000, 0))
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Cost != 6 {
		t.Fatalf("facts = %#v", list)
	}
}

func TestDownstreamKeyBindingConflictExcludesCurrentChannel(t *testing.T) {
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(t.TempDir(), "binding.db")})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	repo := NewDownstreams(db)
	if err := db.Create(&DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: 10, DownstreamChannelName: "A", UpstreamChannelID: 2, UpstreamKeyID: 3}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := repo.FindKeyBindingConflict(1, 10, 2, 3); err == nil {
		t.Fatal("current downstream channel must not conflict with itself")
	}
	conflict, err := repo.FindKeyBindingConflict(1, 11, 2, 3)
	if err != nil || conflict.DownstreamChannelName != "A" {
		t.Fatalf("conflict = %#v, err = %v", conflict, err)
	}
}

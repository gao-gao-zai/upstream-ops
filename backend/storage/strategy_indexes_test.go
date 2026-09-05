package storage

import (
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

func openStrategyIndexDB(t testing.TB) *gorm.DB {
	t.Helper()
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(t.TempDir(), "strategy.db")})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := db.AutoMigrate(&RecommendationPlan{}, &StrategyExecutionRun{}); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestStrategyOrderingIndexesMigrateExistingRows(t *testing.T) {
	db := openStrategyIndexDB(t)
	for _, item := range []struct {
		model any
		name  string
	}{
		{&RecommendationPlan{}, "idx_plan_created_id"},
		{&StrategyExecutionRun{}, "idx_run_status_finished_id"},
	} {
		if err := db.Migrator().DropIndex(item.model, item.name); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for i := 1; i <= 4; i++ {
		at := now.Add(time.Duration(i/2) * time.Hour)
		plan := RecommendationPlan{PlanDigest: fmt.Sprint(i), CreatedAt: at}
		if err := db.Create(&plan).Error; err != nil {
			t.Fatal(err)
		}
		status := "applied"
		if i == 4 {
			status = "failed"
		}
		run := StrategyExecutionRun{Status: status, StartedAt: at, FinishedAt: &at}
		if err := db.Create(&run).Error; err != nil {
			t.Fatal(err)
		}
	}
	repo := NewStrategies(db)
	before, err := repo.ListPlans(50)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&RecommendationPlan{}, &StrategyExecutionRun{}); err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&RecommendationPlan{}, &StrategyExecutionRun{}); err != nil {
		t.Fatal(err)
	}
	after, err := repo.ListPlans(50)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatal("migration changed plan rows or ordering")
	}
	var ids []uint
	for _, plan := range after {
		ids = append(ids, plan.ID)
	}
	if !reflect.DeepEqual(ids, []uint{4, 3, 2, 1}) {
		t.Fatalf("plan order = %v", ids)
	}
	var run StrategyExecutionRun
	if err := db.Where("status = ?", "applied").Order("finished_at DESC, id DESC").First(&run).Error; err != nil {
		t.Fatal(err)
	}
	if run.ID != 3 {
		t.Fatalf("latest applied run = %d", run.ID)
	}
	for _, query := range []struct{ sql, index string }{
		{"SELECT * FROM recommendation_plans ORDER BY created_at DESC, id DESC LIMIT 50", "idx_plan_created_id"},
		{"SELECT * FROM strategy_execution_runs WHERE status = 'applied' ORDER BY finished_at DESC, id DESC LIMIT 1", "idx_run_status_finished_id"},
	} {
		var plan []struct{ Detail string }
		if err := db.Raw("EXPLAIN QUERY PLAN " + query.sql).Scan(&plan).Error; err != nil {
			t.Fatal(err)
		}
		var details []string
		for _, step := range plan {
			details = append(details, step.Detail)
		}
		text := strings.Join(details, "\n")
		if !strings.Contains(text, query.index) || strings.Contains(text, "TEMP B-TREE") {
			t.Fatalf("unexpected query plan: %s", text)
		}
	}
}

func BenchmarkStrategyListPlansIndex(b *testing.B) {
	for _, indexed := range []bool{false, true} {
		b.Run(fmt.Sprintf("indexed=%t", indexed), func(b *testing.B) {
			db := openStrategyIndexDB(b)
			if !indexed {
				if err := db.Migrator().DropIndex(&RecommendationPlan{}, "idx_plan_created_id"); err != nil {
					b.Fatal(err)
				}
			}
			rows := make([]RecommendationPlan, 10000)
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			for i := range rows {
				rows[i] = RecommendationPlan{PlanDigest: fmt.Sprint(i), CreatedAt: start.Add(time.Duration(i/3) * time.Minute), SummaryJSON: strings.Repeat("x", 256)}
			}
			if err := db.CreateInBatches(rows, 100).Error; err != nil {
				b.Fatal(err)
			}
			repo := NewStrategies(db)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				plans, err := repo.ListPlans(50)
				if err != nil {
					b.Fatal(err)
				}
				if len(plans) != 50 {
					b.Fatal("missing plans")
				}
			}
		})
	}
}

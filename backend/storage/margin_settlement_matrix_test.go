package storage

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// External engines use an empty, disposable margin_ops_test database.
func TestMarginSettlementDatabaseMatrix(t *testing.T) {
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			db := marginMatrixDB(t, engine)
			repo := NewMargins(db)
			start := time.Date(2026, 3, 4, 12, 0, 0, 0, time.UTC)
			end := start.Add(2 * time.Hour)

			t.Run("cost_only_reports_without_price_authority", func(t *testing.T) {
				f := MarginFact{DownstreamID: 77, DownstreamChannelID: 19, BucketStart: start, BucketEnd: start.Add(time.Hour),
					UpstreamChannelID: 9, UpstreamKeyID: 10, DownstreamGroup: "cost", SettlementStatus: "settled",
					CalculationVersion: NativeRatioCalculation, Revenue: 10, Cost: 3, Quality: MarginQualityCostOnly}
				require.NoError(t, repo.UpsertFacts([]MarginFact{f}))
				report, err := repo.AggregateFacts(77, start, end)
				require.NoError(t, err)
				require.Equal(t, 3.0, report.CoveredCost)
				require.Equal(t, 10.0, report.CoveredRevenue)
				require.Zero(t, report.ExpectedCost)
				rows, err := repo.ListFacts(77, start, end)
				require.NoError(t, err)
				require.Len(t, rows, 1)
				require.Nil(t, AggregateMargins(rows).GrossMarginRate)
				require.False(t, rows[0].CanCalibrateRate())
			})

			t.Run("contradicted_quote_cannot_survive_hour_retention", func(t *testing.T) {
				hour := time.Now().UTC().Truncate(time.Hour).Add(-6 * time.Hour)
				until := hour.Add(time.Hour)
				f := MarginFact{DownstreamID: 78, DownstreamChannelID: 19, BucketStart: hour, BucketEnd: until,
					UpstreamChannelID: 9, UpstreamKeyID: 10, SettlementStatus: "settled", Revenue: 10, Cost: 3,
					CalculationVersion: NativeRatioCalculation, Quality: MarginQualityCostOnly,
					AuditQuote: &MarginAuditQuote{Basis: "cost", Dimensions: 1, Requests: 1, Charges: 1, Expected: 3}}
				other := f
				other.UpstreamKeyID, other.Quality, other.AuditQuote = 11, MarginQualityExact, nil
				require.NoError(t, repo.UpsertFacts([]MarginFact{f, other}))
				// The absent ordinary key protects the old revenue dimensions.
				f.Cost, f.Quality, f.AuditQuote = 0, MarginQualityIncomplete, nil
				f.CostReviewRequests, f.CostEvidenceContradicted = 1, true
				require.NoError(t, repo.ReplaceNativeFacts(78, hour, until, until.Add(MarginAuditLag), []MarginFact{f}))
				rows, err := repo.ListFacts(78, hour, until)
				require.NoError(t, err)
				require.Len(t, rows, 2)
				for _, row := range rows {
					require.Equal(t, 10.0, row.Revenue)
					require.Nil(t, row.AuditQuote)
					require.Zero(t, row.CostReviewRequests)
					require.False(t, row.CostEvidenceContradicted)
					if row.UpstreamKeyID == 10 {
						require.Equal(t, MarginQualityIncomplete, row.Quality)
						require.Zero(t, row.Cost)
					} else {
						require.Equal(t, MarginQualityExact, row.Quality)
						require.Equal(t, 3.0, row.Cost)
					}
				}
			})

			t.Run("private_audit_can_be_cleared", func(t *testing.T) {
				f := MarginFact{DownstreamID: 5, DownstreamChannelID: 42, BucketStart: start, BucketEnd: start.Add(time.Hour),
					CalculationVersion: NativeRatioCalculation, AuditQuote: &MarginAuditQuote{Basis: "sample", Dimensions: 1, Requests: 3, Charges: 4, Expected: .03}}
				require.NoError(t, repo.UpsertFacts([]MarginFact{f}))
				got, err := repo.ListFacts(5, start, end)
				require.NoError(t, err)
				require.Len(t, got, 1)
				require.Equal(t, f.AuditQuote, got[0].AuditQuote)
				f.AuditQuote = nil
				require.NoError(t, repo.UpsertFacts([]MarginFact{f}))
				got, err = repo.ListFacts(5, start, end)
				require.NoError(t, err)
				require.Len(t, got, 1)
				require.Nil(t, got[0].AuditQuote)
			})

			t.Run("nearest_samples_per_account_and_key", func(t *testing.T) {
				for _, minutes := range []int{180, -90, 60, -15, 135} {
					sample := MarginKeyUsageSnapshot{
						UpstreamChannelID: 7, UpstreamKeyID: 11,
						SampledAt: start.Add(time.Duration(minutes) * time.Minute), CumulativeUsage: float64(minutes + 100),
					}
					require.NoError(t, repo.AppendKeyUsage(&sample))
				}
				for _, other := range []MarginKeyUsageSnapshot{
					{UpstreamChannelID: 8, UpstreamKeyID: 11, SampledAt: start},
					{UpstreamChannelID: 7, UpstreamKeyID: 12, SampledAt: end},
				} {
					require.NoError(t, repo.AppendKeyUsage(&other))
				}
				check := func(from, until time.Time) {
					t.Helper()
					samples, err := repo.KeyUsageWindow(7, 11, from, until)
					require.NoError(t, err)
					require.Len(t, samples, 3)
					for i, minutes := range []int{-15, 60, 135} {
						require.Equal(t, float64(100+minutes), samples[i].CumulativeUsage)
						require.True(t, samples[i].SampledAt.Equal(start.Add(time.Duration(minutes)*time.Minute)))
					}
				}
				check(start, end)
				local := time.FixedZone("UTC+8", 8*60*60)
				check(start.In(local), end.In(local))
				check(start.Add(-15*time.Minute), end.Add(15*time.Minute))
			})

			t.Run("rollback_after_insert_and_replace_settled_v1", func(t *testing.T) {
				first := MarginFact{
					DownstreamID: 1, DownstreamChannelID: 7, BucketStart: start, BucketEnd: start.Add(time.Hour),
					SettlementStatus: "settled", CalculationVersion: 1, Revenue: 8, Quality: MarginQualityExact,
				}
				second := first
				second.BucketStart, second.BucketEnd, second.Revenue = first.BucketEnd, end, 3
				outside := first
				outside.BucketStart, outside.BucketEnd = end, end.Add(time.Hour)
				require.NoError(t, repo.UpsertFacts([]MarginFact{first, second, outside}))
				replacement := first
				replacement.Revenue = 17

				failure := errors.New("synthetic failure after insert")
				inject := true
				require.NoError(t, db.Callback().Create().After("gorm:create").Register("test:margin_after_insert", func(tx *gorm.DB) {
					if inject && tx.Statement.Table == first.TableName() && tx.RowsAffected > 0 {
						tx.AddError(failure)
					}
				}))
				require.ErrorIs(t, repo.ReplaceStandaloneFacts(1, start, end, []MarginFact{replacement}), failure)
				inject = false
				check := func(want ...float64) {
					t.Helper()
					rows, err := repo.ListFacts(1, start, outside.BucketEnd)
					require.NoError(t, err)
					require.Len(t, rows, len(want))
					for i, revenue := range want {
						require.Equal(t, revenue, rows[i].Revenue)
					}
				}
				check(8, 3, 8)
				foreign := replacement
				foreign.DownstreamID = 2
				for _, invalid := range []MarginFact{outside, foreign} {
					require.Error(t, repo.ReplaceStandaloneFacts(1, start, end, []MarginFact{replacement, invalid}))
					check(8, 3, 8)
				}
				require.NoError(t, repo.ReplaceStandaloneFacts(1, start, end, []MarginFact{replacement}))
				check(17, 8)
				require.NoError(t, repo.ReplaceStandaloneFacts(1, start, end, nil))
				check(8)
			})
		})
	}
}

func marginMatrixDB(t *testing.T, engine string) *gorm.DB {
	t.Helper()
	if engine == "sqlite" {
		return openTestDB(t)
	}
	dsn := os.Getenv("MARGIN_TEST_" + strings.ToUpper(engine) + "_DSN")
	if dsn == "" {
		t.Skip("dedicated margin test DSN not configured")
	}
	var driver gorm.Dialector = mysql.Open(dsn)
	query := "SELECT DATABASE()"
	if engine == "postgres" {
		driver, query = postgres.Open(dsn), "SELECT current_database()"
	}
	db, err := gorm.Open(driver, &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	var name string
	require.NoError(t, db.Raw(query).Scan(&name).Error)
	require.Equal(t, "margin_ops_test", name)
	tables := []any{&MarginFact{}, &MarginKeyUsageSnapshot{}}
	for _, table := range tables {
		require.False(t, db.Migrator().HasTable(table), "use an empty margin test database")
	}
	require.NoError(t, db.AutoMigrate(tables...))
	t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(tables...)) })
	return db
}

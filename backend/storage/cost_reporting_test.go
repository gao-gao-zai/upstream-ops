package storage

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// External DSNs must name a dedicated disposable database: cost_reporting_test.
func TestRecordCostsReportingDayAndRollback(t *testing.T) {
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			var db *gorm.DB
			if engine == "sqlite" {
				db = openTestDB(t)
			} else {
				dsn := os.Getenv("COST_REPORTING_TEST_" + strings.ToUpper(engine) + "_DSN")
				if dsn == "" {
					t.Skip("dedicated test database DSN not configured")
				}
				var dialect gorm.Dialector = mysql.Open(dsn)
				if engine == "postgres" {
					dialect = postgres.Open(dsn)
				}
				var err error
				db, err = gorm.Open(dialect, &gorm.Config{})
				require.NoError(t, err)
				sqlDB, err := db.DB()
				require.NoError(t, err)
				t.Cleanup(func() { _ = sqlDB.Close() })
				query := "SELECT DATABASE()"
				if engine == "postgres" {
					query = "SELECT current_database()"
				}
				var database string
				require.NoError(t, db.Raw(query).Scan(&database).Error)
				require.Equal(t, "cost_reporting_test", database, "refuse to reset non-test tables")
				require.NoError(t, db.Migrator().DropTable(&CostSnapshot{}, &Channel{}))
				require.NoError(t, db.AutoMigrate(&Channel{}, &CostSnapshot{}))
			}
			versionQuery := "SELECT VERSION()"
			if engine == "sqlite" {
				versionQuery = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			t.Logf("%s: %s", engine, version)

			previousNow := trendNow
			trendNow = func() time.Time { return time.Date(2026, 10, 9, 17, 0, 0, 0, time.UTC) }
			t.Cleanup(func() { trendNow = previousNow })
			channels, rates := NewChannels(db), NewRates(db)
			ch := &Channel{Name: "cost-reporting", Type: ChannelTypeSub2API, SiteURL: "https://example.invalid", Username: "test"}
			require.NoError(t, channels.Create(ch))
			ctx := context.Background()
			// In UTC these samples share a date. In Beijing they span midnight.
			before := time.Date(2026, 10, 9, 15, 59, 59, 0, time.UTC)
			require.NoError(t, channels.RecordCosts(ctx, ch.ID, 600, 900, before))
			require.NoError(t, channels.RecordCosts(ctx, ch.ID, 0, 900, before.Add(time.Second)))
			require.NoError(t, channels.RecordCosts(ctx, ch.ID, 25, 925, before.Add(time.Minute)))
			trend, err := rates.AggregateCostTrend(2)
			require.NoError(t, err)
			require.Len(t, trend, 2)
			assert.Equal(t, "2026-10-09", trend[0].Day.Format("2006-01-02"))
			assert.Equal(t, 600.0, trend[0].Cost)
			assert.Equal(t, "2026-10-10", trend[1].Day.Format("2006-01-02"))
			assert.Equal(t, 25.0, trend[1].Cost)
			today, err := rates.AggregateCostTrend(1)
			require.NoError(t, err)
			require.Len(t, today, 1)
			assert.Equal(t, 25.0, today[0].Cost)
			stored, err := channels.FindByID(ch.ID)
			require.NoError(t, err)
			require.NotNil(t, stored.TodayCost)
			assert.Equal(t, today[0].Cost, *stored.TodayCost)

			require.ErrorIs(t, channels.RecordCosts(ctx, ch.ID+1000, 1, 1, before), gorm.ErrRecordNotFound)
			require.Error(t, channels.RecordCosts(ctx, ch.ID, 1, 1, time.Time{}))
			var count int64
			require.NoError(t, db.Model(&CostSnapshot{}).Count(&count).Error)
			assert.EqualValues(t, 3, count)
			// A real failed INSERT must roll back the preceding account update.
			require.NoError(t, db.Migrator().DropTable(&CostSnapshot{}))
			require.Error(t, channels.RecordCosts(ctx, ch.ID, 999, 999, before))
			stored, err = channels.FindByID(ch.ID)
			require.NoError(t, err)
			require.NotNil(t, stored.TodayCost)
			require.NotNil(t, stored.TotalCost)
			assert.Equal(t, 25.0, *stored.TodayCost)
			assert.Equal(t, 925.0, *stored.TotalCost)
		})
	}
}

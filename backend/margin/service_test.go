package margin

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type fakeDownstream struct {
	item     *storage.Downstream
	pricing  *downstream.MarginPricing
	logs     []downstream.MarginLog
	channels []downstream.RemoteChannel
	native   bool
}

func (f *fakeDownstream) NativeDataEnabled() bool { return f.native }

func (f *fakeDownstream) Get() (*storage.Downstream, error) { return f.item, nil }
func (f *fakeDownstream) MarginPricing(context.Context) (*downstream.MarginPricing, error) {
	return f.pricing, nil
}
func (f *fakeDownstream) MarginLogs(context.Context, time.Time, time.Time) ([]downstream.MarginLog, error) {
	return f.logs, nil
}
func (f *fakeDownstream) ListChannels(context.Context) ([]downstream.RemoteChannel, error) {
	return f.channels, nil
}

type fakeUpstream struct {
	result *connector.MarginUsageResult
	byKey  map[int64]*connector.MarginUsageResult
	calls  []int64
}

func (f *fakeUpstream) GetMarginUsage(_ context.Context, _ uint, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
	f.calls = append(f.calls, query.KeyID)
	if f.byKey != nil {
		return f.byKey[query.KeyID], nil
	}
	return f.result, nil
}

func TestSettleBuildsWeightedActualAndExpectedMargins(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "margin-service.db")})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 7, 1, 10, 0, 0, 0, shanghai)
	down := &storage.Downstream{ID: 1, Name: "down", SiteURL: "https://example.com", UserID: "1", AccessTokenCipher: "x", Enabled: true}
	if err := db.Create(down).Error; err != nil {
		t.Fatal(err)
	}
	upstreamChannel := &storage.Channel{ID: 2, Name: "up", Type: storage.ChannelTypeNewAPI, SiteURL: "https://up.example.com", Username: "u", PasswordCipher: "x", MonitorEnabled: true}
	if err := db.Create(upstreamChannel).Error; err != nil {
		t.Fatal(err)
	}
	binding := &storage.DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: 10, DownstreamChannelName: "channel-a", UpstreamChannelID: 2, UpstreamChannelName: "up", UpstreamKeyID: 20, UpstreamKeyName: "key-a", UpstreamKeyGroup: "cheap"}
	if err := db.Create(binding).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&storage.RateSnapshot{ChannelID: 2, ModelName: "cheap", Ratio: 0.5, FirstSeenAt: start, LastSeenAt: start}).Error; err != nil {
		t.Fatal(err)
	}
	fakeDown := &fakeDownstream{
		item:     down,
		pricing:  &downstream.MarginPricing{QuotaPerUnit: 100, GroupRatios: map[string]float64{"default": 1}},
		logs:     []downstream.MarginLog{{CreatedAt: start.Add(10 * time.Minute), ChannelID: 10, GroupName: "default", ModelName: "gpt", Quota: 100, PromptTokens: 80, CompletionTokens: 20}},
		channels: []downstream.RemoteChannel{{ID: 10, Name: "channel-a", Status: 1, Priority: 1, Weight: 1, Groups: []string{"default"}}},
	}
	fakeUp := &fakeUpstream{result: &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{{CreatedAt: start.Add(12 * time.Minute), Quota: 40}}}}
	svc := NewService(storage.NewMargins(db), storage.NewDownstreams(db), fakeDown, storage.NewChannels(db), storage.NewRates(db), fakeUp, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := svc.Collect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := svc.Settle(context.Background(), start, start.Add(time.Hour), false); err != nil {
		t.Fatal(err)
	}
	summary, err := svc.Summary(context.Background(), start, start.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if summary.Revenue != 1 || summary.Cost == nil || *summary.Cost != 0.4 || summary.GrossMarginRate == nil || *summary.GrossMarginRate != 0.6 {
		t.Fatalf("actual summary = %#v", summary)
	}
	if summary.ExpectedMarginRate == nil || *summary.ExpectedMarginRate != 0.5 {
		t.Fatalf("expected summary = %#v", summary)
	}
	groupBreakdown, err := svc.Breakdown("group", start, start.Add(time.Hour), 1, 20, "margin_asc")
	if err != nil {
		t.Fatal(err)
	}
	if len(groupBreakdown.Items) != 1 || groupBreakdown.Items[0].EstimatedExpectedMarginRate == nil || *groupBreakdown.Items[0].EstimatedExpectedMarginRate != 0.5 {
		t.Fatalf("estimated expected group breakdown = %#v", groupBreakdown)
	}
	channelBreakdown, err := svc.Breakdown("channel", start, start.Add(time.Hour), 1, 20, "margin_asc")
	if err != nil {
		t.Fatal(err)
	}
	if len(channelBreakdown.Items) != 1 || channelBreakdown.Items[0].EstimatedExpectedMarginRate == nil || *channelBreakdown.Items[0].EstimatedExpectedMarginRate != 0.5 {
		t.Fatalf("estimated expected channel breakdown = %#v", channelBreakdown)
	}
}

func TestSettlePreservesObservedZeroCost(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "margin-zero-cost.db")})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 7, 14, 0, 0, 0, 0, shanghai)
	down := &storage.Downstream{ID: 1, Name: "down", SiteURL: "https://example.com", UserID: "1", AccessTokenCipher: "x", Enabled: true}
	if err := db.Create(down).Error; err != nil {
		t.Fatal(err)
	}
	upstreamChannel := &storage.Channel{ID: 2, Name: "up", Type: storage.ChannelTypeSub2API, SiteURL: "https://up.example.com", Username: "u", PasswordCipher: "x", MonitorEnabled: true}
	if err := db.Create(upstreamChannel).Error; err != nil {
		t.Fatal(err)
	}
	binding := &storage.DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: 10, DownstreamChannelName: "channel-a", UpstreamChannelID: 2, UpstreamChannelName: "up", UpstreamKeyID: 20, UpstreamKeyName: "key-a", UpstreamKeyGroup: "free"}
	if err := db.Create(binding).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&storage.RateSnapshot{ChannelID: 2, ModelName: "free", Ratio: 0.5, FirstSeenAt: start, LastSeenAt: start}).Error; err != nil {
		t.Fatal(err)
	}
	fakeDown := &fakeDownstream{
		item:    down,
		pricing: &downstream.MarginPricing{QuotaPerUnit: 100, GroupRatios: map[string]float64{"default": 1}},
		logs:    []downstream.MarginLog{{CreatedAt: start.Add(10 * time.Minute), ChannelID: 10, GroupName: "default", ModelName: "gpt-image", Quota: 100}},
	}
	fakeUp := &fakeUpstream{result: &connector.MarginUsageResult{QuotaPerUnit: 1, Records: []connector.MarginUsageRecord{{CreatedAt: start.Add(12 * time.Minute), Quota: 0}}}}
	svc := NewService(storage.NewMargins(db), storage.NewDownstreams(db), fakeDown, storage.NewChannels(db), storage.NewRates(db), fakeUp, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := svc.Settle(context.Background(), start, start.Add(time.Hour), false); err != nil {
		t.Fatal(err)
	}
	summary, err := svc.Summary(context.Background(), start, start.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if summary.Cost == nil || *summary.Cost != 0 || summary.GrossProfit == nil || *summary.GrossProfit != 1 || summary.GrossMarginRate == nil || *summary.GrossMarginRate != 1 {
		t.Fatalf("summary = %#v", summary)
	}
	if summary.Quality != storage.MarginQualityExact {
		t.Fatalf("quality = %q, want exact", summary.Quality)
	}
}

func TestNativeSettlementUsesRequestEvidenceAndPreservesCoverage(t *testing.T) {
	for _, scenario := range []string{"multiple_keys", "unknown", "empty_cost", "zero_cost", "missing_group_ratio", "partial", "shared_key", "nonfinite", "recharge_conflict", "legacy_hours", "archived_hours", "rollback"} {
		t.Run(scenario, func(t *testing.T) {
			db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "native-margin.db")})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { _ = sqlDB.Close() })
			require.NoError(t, storage.AutoMigrate(db))
			start := time.Now().In(shanghai).Add(-48 * time.Hour).Truncate(time.Hour)
			if scenario == "archived_hours" {
				start = start.Add(-14 * 24 * time.Hour)
			}
			down := &storage.Downstream{ID: 1, Enabled: true}
			require.NoError(t, db.Create(down).Error)
			currentRecharge := 99.0
			require.NoError(t, db.Create(&storage.Channel{ID: 2, Name: "account", Type: storage.ChannelTypeNewAPI, SiteURL: "https://example.test", RechargeMultiplier: &currentRecharge}).Error)
			// Current legacy ownership and prices deliberately disagree with
			// request-time evidence. Neither can assign historical charges.
			require.NoError(t, db.Create(&storage.DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: 10, UpstreamChannelID: 2, UpstreamKeyID: 99}).Error)
			ratio, recharge := 2.0, 2.0
			binding := storage.DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: 10, UpstreamChannelID: 2, UpstreamKeyID: 20, UpstreamRatio: 0.5, UpstreamKeyName: "historical"}
			entry := downstream.MarginLog{ID: 1, CreatedAt: start.Add(time.Minute), ChannelID: 10, ModelName: "model", GroupName: "default", Quota: 100, NativeBinding: &binding, NativeBillingBasis: "token", NativeGroupRatio: &ratio, NativeCoverageComplete: true, NativeRechargeMultiplier: &recharge, NativeRechargeMode: "divide"}
			second := entry
			binding2 := binding
			binding2.UpstreamKeyID = 21
			binding2.UpstreamRatio = 1
			second.ID, second.Quota, second.NativeBinding = 2, 200, &binding2
			fakeDown := &fakeDownstream{native: true, item: down, pricing: &downstream.MarginPricing{QuotaPerUnit: 100, GroupRatios: map[string]float64{"default": 99}}, logs: []downstream.MarginLog{entry, second}}
			fakeUp := &fakeUpstream{byKey: map[int64]*connector.MarginUsageResult{
				20: {QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{{CreatedAt: start.Add(2 * time.Minute), Quota: 40}}},
				21: {QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{{CreatedAt: start.Add(2 * time.Minute), Quota: 80}}},
			}}
			repo := storage.NewMargins(db)
			svc := NewService(repo, storage.NewDownstreams(db), fakeDown, storage.NewChannels(db), storage.NewRates(db), fakeUp, slog.New(slog.NewTextHandler(io.Discard, nil)))
			old := storage.MarginFact{DownstreamID: 1, DownstreamChannelID: 10, BucketStart: start, BucketEnd: start.Add(time.Hour), Revenue: 7, Cost: 3, Quality: storage.MarginQualityExact, CalculationVersion: 2, SettlementStatus: "settled"}
			switch scenario {
			case "unknown":
				fakeDown.logs[1].NativeBinding = nil
			case "empty_cost":
				fakeUp.byKey[20].Records = nil
			case "zero_cost":
				fakeUp.byKey[20].Records[0].Quota = 0
			case "missing_group_ratio":
				fakeDown.logs[0].NativeGroupRatio = nil
			case "partial":
				fakeDown.logs[1].NativeCoverageComplete = false
				require.NoError(t, repo.UpsertFacts([]storage.MarginFact{old}))
			case "shared_key":
				binding2.UpstreamKeyID = 20
				binding2.DownstreamChannelID = 11
				fakeDown.logs[1].ChannelID = 11
			case "nonfinite":
				fakeDown.logs[0].Quota = math.NaN()
				require.NoError(t, repo.UpsertFacts([]storage.MarginFact{old}))
			case "recharge_conflict":
				binding2.UpstreamKeyID = 20
				other := 3.0
				fakeDown.logs[1].NativeRechargeMultiplier = &other
			case "legacy_hours":
				old.CalculationVersion = 1
				require.NoError(t, repo.UpsertFacts([]storage.MarginFact{old}))
			case "archived_hours":
				require.NoError(t, repo.UpsertFacts([]storage.MarginFact{old}))
				fakeDown.logs[0].NativeBinding = nil
				fakeDown.logs[1].NativeBinding = nil
			case "rollback":
				require.NoError(t, repo.UpsertFacts([]storage.MarginFact{old}))
				require.NoError(t, db.Callback().Create().Before("gorm:create").Register("native_margin_failure", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && tx.Statement.Schema.Table == "margin_facts" {
						tx.AddError(errors.New("synthetic insert failure"))
					}
				}))
				t.Cleanup(func() { _ = db.Callback().Create().Remove("native_margin_failure") })
			}
			err = svc.Settle(context.Background(), start.Add(30*time.Second), start.Add(59*time.Minute), false)
			rows, readErr := repo.ListFacts(1, start, start.Add(time.Hour))
			require.NoError(t, readErr)
			if scenario == "partial" || scenario == "nonfinite" || scenario == "rollback" {
				require.Error(t, err)
				require.Len(t, rows, 1)
				assert.Equal(t, 7.0, rows[0].Revenue)
				assert.Equal(t, 3.0, rows[0].Cost)
				return
			}
			require.NoError(t, err)
			if scenario == "legacy_hours" || scenario == "archived_hours" {
				require.Len(t, rows, 1)
				assert.Equal(t, 7.0, rows[0].Revenue)
				assert.Equal(t, old.CalculationVersion, rows[0].CalculationVersion)
				return
			}
			summary, err := svc.Summary(context.Background(), start, start.Add(time.Hour))
			require.NoError(t, err)
			assert.Equal(t, 3.0, summary.Revenue)
			if scenario == "unknown" || scenario == "shared_key" || scenario == "recharge_conflict" {
				assert.Nil(t, summary.Cost)
				assert.Equal(t, 0.0, summary.CoverageRate)
				return
			}
			byKey := map[int64]storage.MarginFact{}
			for _, row := range rows {
				byKey[row.UpstreamKeyID] = row
				assert.Equal(t, 2, row.CalculationVersion)
			}
			assert.NotContains(t, byKey, int64(99))
			if scenario == "empty_cost" {
				assert.Equal(t, storage.MarginQualityIncomplete, byKey[20].Quality)
				assert.InDelta(t, 2.0/3, summary.CoverageRate, 1e-9)
				return
			}
			if scenario == "zero_cost" {
				assert.Equal(t, storage.MarginQualityExact, byKey[20].Quality)
				assert.Equal(t, 0.0, byKey[20].Cost)
				return
			}
			assert.InDelta(t, 0.2, byKey[20].Cost, 1e-9)
			assert.InDelta(t, 0.4, byKey[21].Cost, 1e-9)
			if scenario == "missing_group_ratio" {
				assert.Equal(t, 0.0, byKey[20].ExpectedRevenue)
			} else {
				assert.InDelta(t, 0.125, byKey[20].ExpectedCost, 1e-9)
			}
			assert.InDelta(t, 0.5, byKey[21].ExpectedCost, 1e-9)
			raw, err := json.Marshal(fakeDown.logs)
			require.NoError(t, err)
			assert.NotContains(t, string(raw), "historical")
			assert.NotContains(t, string(raw), "NativeBinding")
			require.NoError(t, svc.Settle(context.Background(), start, start.Add(time.Hour), false))
			repeated, err := repo.ListFacts(1, start, start.Add(time.Hour))
			require.NoError(t, err)
			assert.Len(t, repeated, len(rows))
		})
	}
}

func TestNativeCollectorUsesEveryObservedKeyWithoutCreatingBindings(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "native-collect.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, storage.AutoMigrate(db))
	down := &storage.Downstream{ID: 1, Enabled: true}
	require.NoError(t, db.Create(down).Error)
	require.NoError(t, db.Create(&storage.Channel{ID: 2, Name: "account", Type: storage.ChannelTypeNewAPI}).Error)
	until := time.Now().Add(time.Minute)
	rows := []storage.NativeKeyAssociation{{Active: true, Reason: "matched", UpstreamChannelID: 2, UpstreamKeyID: 20, ValidUntil: &until}, {Active: true, Reason: "matched", UpstreamChannelID: 2, UpstreamKeyID: 21, ValidUntil: &until}}
	fakeDown := &fakeDownstream{native: true, item: down, pricing: &downstream.MarginPricing{QuotaPerUnit: 100}, channels: []downstream.RemoteChannel{{ID: 10, Status: 1, NativeBinding: true, Binding: &storage.DownstreamKeyBinding{UpstreamChannelID: 2}, NativeAssociations: rows}, {ID: 11, NativeAssociations: rows}}}
	expired := time.Now().Add(-time.Minute)
	fakeDown.channels = append(fakeDown.channels, downstream.RemoteChannel{ID: 12, Status: 1,
		Binding: &storage.DownstreamKeyBinding{UpstreamChannelID: 2, UpstreamKeyID: 0},
		NativeCostAssociations: []storage.NativeKeyAssociation{
			{Active: true, Reason: "matched", UpstreamChannelID: 2, UpstreamKeyID: 22, ValidUntil: &until},
			{Active: true, Reason: "matched", UpstreamChannelID: 2, UpstreamKeyID: 23, ValidUntil: &expired},
			{Active: true, Reason: "inventory_missing", UpstreamChannelID: 2, UpstreamKeyID: 24, ValidUntil: &until},
		},
	})
	cumulative := 4.0
	fakeUp := &fakeUpstream{result: &connector.MarginUsageResult{QuotaPerUnit: 100, CumulativeUsage: &cumulative}}
	svc := NewService(storage.NewMargins(db), storage.NewDownstreams(db), fakeDown, storage.NewChannels(db), storage.NewRates(db), fakeUp, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, svc.Collect(context.Background()))
	assert.ElementsMatch(t, []int64{20, 21, 22}, fakeUp.calls)
	bindings, err := storage.NewDownstreams(db).ListKeyBindings(1)
	require.NoError(t, err)
	assert.Empty(t, bindings)
	var snapshots []storage.MarginKeyUsageSnapshot
	require.NoError(t, db.Find(&snapshots).Error)
	require.Len(t, snapshots, 3)
}

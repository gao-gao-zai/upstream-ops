package margin

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

type fakeDownstream struct {
	item     *storage.Downstream
	pricing  *downstream.MarginPricing
	logs     []downstream.MarginLog
	channels []downstream.RemoteChannel
}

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

type fakeUpstream struct{ result *connector.MarginUsageResult }

func (f *fakeUpstream) GetMarginUsage(context.Context, uint, connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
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

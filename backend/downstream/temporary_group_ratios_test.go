package downstream

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func temporaryRatioService(t *testing.T) (*Service, *storage.Downstreams, *storage.Margins, map[string]float64, func()) {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "test.db")})
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	cipher, err := crypto.NewCipher("temporary-ratio-test-secret")
	if err != nil {
		t.Fatal(err)
	}
	ratios := map[string]float64{"vip": 1}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/channel/":
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{
				"items": []any{map[string]any{"id": 10, "name": "vip-channel", "type": 1, "status": 1, "groups": []string{"vip"}}}, "total": 1,
			}})
		case "/api/option/":
			if r.Method == http.MethodPut {
				var payload struct {
					Value string `json:"value"`
				}
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if err := json.Unmarshal([]byte(payload.Value), &ratios); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
			}
			encoded, _ := json.Marshal(ratios)
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": []any{map[string]any{"key": "GroupRatio", "value": string(encoded)}}})
		default:
			http.NotFound(w, r)
		}
	}))
	repo := storage.NewDownstreams(db)
	margins := storage.NewMargins(db)
	svc := NewService(repo, cipher)
	svc.SetMarginRepository(margins)
	if _, err := svc.Save(SaveInput{Name: "temporary", SiteURL: server.URL, UserID: "1", AccessToken: "root-token", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	cleanup := func() {
		server.Close()
		sqlDB, _ := db.DB()
		_ = sqlDB.Close()
	}
	return svc, repo, margins, ratios, cleanup
}

func TestTemporaryGroupRatioExternalChangeEndsWithoutRestore(t *testing.T) {
	svc, repo, _, ratios, cleanup := temporaryRatioService(t)
	defer cleanup()

	override, err := svc.ApplyTemporaryGroupRatio(context.Background(), "vip", TemporaryGroupRatioInput{Ratio: 2})
	if err != nil {
		t.Fatal(err)
	}
	if ratios["vip"] != 2 || override.OriginalRatio != 1 {
		t.Fatalf("applied ratio=%v override=%#v", ratios["vip"], override)
	}
	threshold := 0.1
	reconfigured, err := svc.ApplyTemporaryGroupRatio(context.Background(), "vip", TemporaryGroupRatioInput{Ratio: 2, MarginThreshold: &threshold})
	if err != nil {
		t.Fatal(err)
	}
	if reconfigured.OriginalRatio != 1 || reconfigured.MarginThreshold == nil || reconfigured.AppliedAt.Sub(override.AppliedAt) > time.Second || override.AppliedAt.Sub(reconfigured.AppliedAt) > time.Second {
		t.Fatalf("reconfigured override=%#v", reconfigured)
	}
	ratios["vip"] = 1.5
	if err := svc.EvaluateTemporaryGroupRatios(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err := repo.TemporaryGroupRatio(override.DownstreamID, "vip")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != TemporaryGroupRatioStatusExternallyChanged || ratios["vip"] != 1.5 {
		t.Fatalf("external change status=%q ratio=%v", got.Status, ratios["vip"])
	}
}

func TestTemporaryGroupRatioTimerRestoresOriginal(t *testing.T) {
	svc, repo, _, ratios, cleanup := temporaryRatioService(t)
	defer cleanup()
	item, err := repo.Get()
	if err != nil {
		t.Fatal(err)
	}
	ratios["vip"] = 2
	started := time.Now().Add(-2 * time.Hour)
	expires := time.Now().Add(-time.Minute)
	override := &storage.TemporaryGroupRatio{
		DownstreamID: item.ID, GroupName: "vip", OriginalRatio: 1, TemporaryRatio: 2,
		ExpiresAt: &expires, Status: TemporaryGroupRatioStatusActive, AppliedAt: started,
	}
	if err := repo.SaveTemporaryGroupRatio(override); err != nil {
		t.Fatal(err)
	}
	item.Enabled = false
	if err := repo.Update(item); err != nil {
		t.Fatal(err)
	}
	if err := svc.EvaluateTemporaryGroupRatios(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err := repo.TemporaryGroupRatio(item.ID, "vip")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != TemporaryGroupRatioStatusExpired || ratios["vip"] != 1 {
		t.Fatalf("timer status=%q ratio=%v", got.Status, ratios["vip"])
	}
}

func TestTemporaryGroupRatioMarginThresholdRestoresOriginal(t *testing.T) {
	svc, repo, margins, ratios, cleanup := temporaryRatioService(t)
	defer cleanup()
	item, err := repo.Get()
	if err != nil {
		t.Fatal(err)
	}
	ratios["vip"] = 2
	bucket := time.Now().Truncate(time.Hour).Add(-time.Hour)
	if err := margins.UpsertFacts([]storage.MarginFact{{
		BucketStart: bucket, BucketEnd: bucket.Add(time.Hour), DownstreamID: item.ID,
		DownstreamChannelID: 10, DownstreamGroup: "vip", ModelName: "gpt-test",
		UpstreamChannelID: 20, UpstreamKeyID: 30, Revenue: 100, Cost: 120,
		Quality: storage.MarginQualityExact, SettlementStatus: "settled",
	}}); err != nil {
		t.Fatal(err)
	}
	threshold := 0.0
	override := &storage.TemporaryGroupRatio{
		DownstreamID: item.ID, GroupName: "vip", OriginalRatio: 1, TemporaryRatio: 2,
		MarginThreshold: &threshold, Status: TemporaryGroupRatioStatusActive, AppliedAt: bucket.Add(-time.Hour),
	}
	if err := repo.SaveTemporaryGroupRatio(override); err != nil {
		t.Fatal(err)
	}
	if err := svc.EvaluateTemporaryGroupRatios(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err := repo.TemporaryGroupRatio(item.ID, "vip")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != TemporaryGroupRatioStatusMarginTriggered || got.LastMarginRate == nil || *got.LastMarginRate >= 0 || ratios["vip"] != 1 {
		t.Fatalf("margin status=%q last=%v ratio=%v", got.Status, got.LastMarginRate, ratios["vip"])
	}
}

func TestTemporaryGroupRatioWithoutMarginDataStaysActive(t *testing.T) {
	svc, repo, _, ratios, cleanup := temporaryRatioService(t)
	defer cleanup()
	item, err := repo.Get()
	if err != nil {
		t.Fatal(err)
	}
	ratios["vip"] = 2
	threshold := 0.25
	override := &storage.TemporaryGroupRatio{
		DownstreamID: item.ID, GroupName: "vip", OriginalRatio: 1, TemporaryRatio: 2,
		MarginThreshold: &threshold, Status: TemporaryGroupRatioStatusActive, AppliedAt: time.Now().Add(-2 * time.Hour),
	}
	if err := repo.SaveTemporaryGroupRatio(override); err != nil {
		t.Fatal(err)
	}
	if err := svc.EvaluateTemporaryGroupRatios(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err := repo.TemporaryGroupRatio(item.ID, "vip")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != TemporaryGroupRatioStatusActive || ratios["vip"] != 2 {
		t.Fatalf("empty margin status=%q ratio=%v", got.Status, ratios["vip"])
	}
}

type nativeTemporaryFixture struct {
	nativeReaderFixture
	leases  []nativedata.TemporaryRatioLease
	groups  []string
	margins []*float64
}

func (f *nativeTemporaryFixture) Capabilities(ctx context.Context) (*nativedata.Capabilities, error) {
	value, err := f.nativeReaderFixture.Capabilities(ctx)
	value.TemporaryGroupRatioControls = true
	return value, err
}
func (f *nativeTemporaryFixture) TemporaryRatios(context.Context) ([]nativedata.TemporaryRatioLease, error) {
	return f.leases, nil
}
func (f *nativeTemporaryFixture) ApplyTemporaryRatio(context.Context, []byte) (*nativedata.TemporaryRatioResult, error) {
	return &nativedata.TemporaryRatioResult{}, nil
}
func (f *nativeTemporaryFixture) EvaluateTemporaryRatio(_ context.Context, group, leaseID string, margin *float64) (*nativedata.TemporaryRatioResult, error) {
	f.groups = append(f.groups, group)
	f.margins = append(f.margins, margin)
	return &nativedata.TemporaryRatioResult{}, nil
}

func TestNativeTemporaryRatioUsesCompleteMarginBucketsAndPreservesLegacy(t *testing.T) {
	svc, repo, margins, _, cleanup := temporaryRatioService(t)
	t.Cleanup(cleanup)
	item, err := repo.Get()
	require.NoError(t, err)
	bucket := time.Now().Truncate(time.Hour).Add(-time.Hour)
	threshold := 0.0
	legacy := &storage.TemporaryGroupRatio{DownstreamID: item.ID, GroupName: "migrated", OriginalRatio: 1, TemporaryRatio: 2, Status: TemporaryGroupRatioStatusActive, AppliedAt: bucket}
	require.NoError(t, repo.SaveTemporaryGroupRatio(legacy))
	native := &nativeTemporaryFixture{nativeReaderFixture: nativeReaderFixture{site: item.SiteURL}, leases: []nativedata.TemporaryRatioLease{
		{GroupName: "vip", LeaseID: "native-approved-lease", OriginalRatio: 1, TemporaryRatio: 2, MarginThreshold: &threshold, Status: "active", AppliedAt: bucket.Add(-time.Hour)},
		{GroupName: "fresh", LeaseID: "fresh-approved-lease", OriginalRatio: 1, TemporaryRatio: 2, MarginThreshold: &threshold, Status: "active", AppliedAt: bucket.Add(time.Minute)},
		{GroupName: "ended", LeaseID: "ended-approved-lease", OriginalRatio: 1, TemporaryRatio: 2, Status: "expired", AppliedAt: bucket},
	}}
	attached, err := svc.AttachNative(context.Background(), native)
	require.NoError(t, err)
	require.True(t, attached)
	svc.http = &http.Client{Transport: deniedNativeHTTP{t: t}}
	require.True(t, svc.TemporaryRatioControlsReady())
	require.NoError(t, margins.UpsertFacts([]storage.MarginFact{
		{BucketStart: bucket, BucketEnd: bucket.Add(time.Hour), DownstreamID: item.ID, DownstreamChannelID: 10, DownstreamGroup: "vip", ModelName: "synthetic", UpstreamChannelID: 20, UpstreamKeyID: 30, Revenue: 100, Cost: 120, Quality: storage.MarginQualityExact, SettlementStatus: "settled"},
		{BucketStart: bucket.Add(time.Hour), BucketEnd: bucket.Add(2 * time.Hour), DownstreamID: item.ID, DownstreamChannelID: 10, DownstreamGroup: "vip", ModelName: "synthetic", UpstreamChannelID: 20, UpstreamKeyID: 30, Revenue: 10000, Cost: 0, Quality: storage.MarginQualityExact, SettlementStatus: "settled"},
	}))
	require.NoError(t, svc.EvaluateTemporaryGroupRatios(context.Background()))
	require.Equal(t, []string{"vip", "fresh"}, native.groups, "old migrated and terminal leases cannot acquire restoration authority")
	require.InDelta(t, -0.2, *native.margins[0], 0.000001)
	require.Nil(t, native.margins[1], "exclude incomplete first and current hourly buckets")
	values, err := svc.ListTemporaryGroupRatios()
	require.NoError(t, err)
	require.Len(t, values, 3)
	for _, value := range values {
		if value.GroupName == "migrated" {
			require.Empty(t, value.NativeLeaseID)
		} else {
			require.NotEmpty(t, value.NativeLeaseID)
		}
	}
	stored, err := repo.TemporaryGroupRatio(item.ID, "migrated")
	require.NoError(t, err)
	require.Equal(t, 1.0, stored.OriginalRatio)
	require.Equal(t, "active", stored.Status)
	native.leases = append(native.leases, nativedata.TemporaryRatioLease{GroupName: "migrated", LeaseID: "explicit-new-approval", OriginalRatio: 1, TemporaryRatio: 2, Status: "expired"})
	values, err = svc.ListTemporaryGroupRatios()
	require.NoError(t, err)
	require.Len(t, values, 2, "host terminal lease suppresses old active display without changing migrated record")
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "schema.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	for range 2 {
		require.NoError(t, db.AutoMigrate(&storage.TemporaryGroupRatio{}))
	}
	types, err := db.Migrator().ColumnTypes(&storage.TemporaryGroupRatio{})
	require.NoError(t, err)
	var columns []string
	for _, field := range types {
		columns = append(columns, field.Name())
	}
	require.NotContains(t, columns, "native_lease_id")
	require.NotContains(t, columns, "native_authorized_until")
}

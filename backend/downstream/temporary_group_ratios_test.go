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
	"github.com/bejix/upstream-ops/backend/storage"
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

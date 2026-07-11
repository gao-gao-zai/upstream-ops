package downstream

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
)

func TestSaveAndProbeSingletonDownstream(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "test.db")})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("get sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	cipher, err := crypto.NewCipher("test-secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/status":
			_, _ = w.Write([]byte(`{"success":true,"data":{"version":"v0.9.0","quota_per_unit":500000}}`))
		case "/api/user/self":
			if r.Header.Get("Authorization") != "root-token" || r.Header.Get("New-Api-User") != "1" {
				t.Fatalf("unexpected auth headers")
			}
			_, _ = w.Write([]byte(`{"success":true,"data":{"role":100}}`))
		case "/api/user/":
			page, _ := strconv.Atoi(r.URL.Query().Get("p"))
			items := make([]map[string]any, 0, 100)
			if page == 1 {
				for range 100 {
					items = append(items, map[string]any{"quota": 500000, "used_quota": 250000, "status": 1})
				}
			} else if page == 2 {
				items = append(items, map[string]any{"quota": 1000000, "used_quota": 1500000, "status": 0})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"data":    map[string]any{"items": items, "total": 101, "page": page, "page_size": 100},
			})
		case "/api/channel/":
			total := 4
			if r.URL.Query().Get("status") == "enabled" {
				total = 3
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"data":    map[string]any{"items": []any{}, "total": total, "page": 1, "page_size": 1},
			})
		case "/api/log/stat":
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota":2500000,"rpm":0,"tpm":0}}`))
		case "/api/option/":
			_, _ = w.Write([]byte(`{"success":true,"data":[{"key":"GroupRatio","value":"{\"default\":1}"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	svc := NewService(storage.NewDownstreams(db), cipher)
	item, err := svc.Save(SaveInput{
		Name: "downstream", SiteURL: server.URL + "/", UserID: "1", AccessToken: "root-token", Enabled: true,
	})
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	if item.SiteURL != server.URL || item.AccessTokenCipher == "root-token" {
		t.Fatalf("saved item = %#v", item)
	}
	result, err := svc.Test(context.Background())
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	if result.Version != "v0.9.0" || result.Role != 100 {
		t.Fatalf("probe result = %#v", result)
	}
	summary, err := svc.Summary(context.Background(), 7)
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	if summary.UserCount != 101 || summary.ActiveUserCount != 100 {
		t.Fatalf("summary users = %#v", summary)
	}
	if summary.TotalBalance != 102 || summary.TotalConsumed != 53 || summary.PeriodConsumed != 5 {
		t.Fatalf("summary money = %#v", summary)
	}
	if summary.ChannelCount != 4 || summary.EnabledChannelCount != 3 || summary.PeriodDays != 7 {
		t.Fatalf("summary channels = %#v", summary)
	}

	updated, err := svc.Save(SaveInput{Name: "renamed", SiteURL: server.URL, UserID: "1", Enabled: true})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	plain, err := cipher.Decrypt(updated.AccessTokenCipher)
	if err != nil || plain != "root-token" {
		t.Fatalf("token was not preserved: plain=%q err=%v", plain, err)
	}
}

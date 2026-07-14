package downstream

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
)

func TestMarginLogsOnlyExcludeConfiguredUsersWhenEnabled(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "margin-exclusion.db")})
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
	cipher, err := crypto.NewCipher("test-secret")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/log/" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"success":true,"data":{"items":[{"id":1,"user_id":1,"created_at":1783987200,"channel":10,"group":"Plus","model_name":"gpt","quota":100},{"id":2,"user_id":2,"created_at":1783987201,"channel":10,"group":"Plus","model_name":"gpt","quota":200}],"total":2}}`))
	}))
	defer server.Close()

	svc := NewService(storage.NewDownstreams(db), cipher)
	base := SaveInput{Name: "down", SiteURL: server.URL, UserID: "1", AccessToken: "token", Enabled: true, ExcludedUserIDs: []string{"1"}, ExcludedUserIDsSet: true}
	if _, err := svc.Save(base); err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1783987100, 0)
	logs, err := svc.MarginLogs(context.Background(), start, start.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 2 {
		t.Fatalf("margin logs without exclusion = %d, want 2", len(logs))
	}

	base.AccessToken = ""
	base.ExcludeMargin = true
	if _, err := svc.Save(base); err != nil {
		t.Fatal(err)
	}
	logs, err = svc.MarginLogs(context.Background(), start, start.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 1 || logs[0].UserID != "2" {
		t.Fatalf("margin logs with exclusion = %#v", logs)
	}
}

func TestExcludedUsersDefaultToEmpty(t *testing.T) {
	if got := DecodeExcludedUserIDs(""); len(got) != 0 {
		t.Fatalf("empty exclusion config = %v, want none", got)
	}
	if got := DecodeExcludedUserIDs("[]"); len(got) != 0 {
		t.Fatalf("empty exclusion list = %v, want none", got)
	}
}

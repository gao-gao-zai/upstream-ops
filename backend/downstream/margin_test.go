package downstream

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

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

func TestMarginLogsRejectIncompleteWindows(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "margin-pages.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, storage.AutoMigrate(db))
	cipher, err := crypto.NewCipher("margin-page-fixture")
	require.NoError(t, err)
	for _, tc := range []struct {
		name, first, second string
		want                int
	}{
		{"missing items", `{"total":0}`, "", -1},
		{"null items", `{"items":null,"total":0}`, "", -1},
		{"empty", `{"items":[],"total":0}`, "", 0},
		{"missing page", `{"items":[],"total":2}`, "", -1},
		{"capped page", `{"items":[{"id":1}],"total":2}`, `{"items":[{"id":2}],"total":2}`, 2},
		{"changed total", `{"items":[{"id":1}],"total":2}`, `{"items":[{"id":2}],"total":3}`, -1},
		{"duplicate page", `{"items":[{"id":1}],"total":2}`, `{"items":[{"id":1}],"total":2}`, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
			end := start.Add(time.Hour)
			if tc.second != "" {
				// Refreshes can end partway through a second. Every page must
				// exclude that second just as it excludes a historical end hour.
				end = start.Add(10*time.Minute + 750*time.Millisecond)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				query := r.URL.Query()
				if query.Get("start_timestamp") != strconv.FormatInt(start.Unix(), 10) ||
					query.Get("end_timestamp") != strconv.FormatInt(end.Unix()-1, 10) {
					t.Errorf("unexpected log window %v", query)
				}
				data := tc.first
				if query.Get("p") != "1" {
					data = tc.second
				}
				_, _ = w.Write([]byte(`{"success":true,"data":` + data + `}`))
			}))
			defer server.Close()
			svc := NewService(storage.NewDownstreams(db), cipher)
			_, err := svc.Save(SaveInput{Name: "down", SiteURL: server.URL, UserID: "1", AccessToken: "fixture", Enabled: true})
			require.NoError(t, err)
			logs, err := svc.MarginLogs(t.Context(), start, end)
			if tc.want < 0 {
				require.Error(t, err)
				require.Nil(t, logs)
				return
			}
			require.NoError(t, err)
			require.Len(t, logs, tc.want)
		})
	}
}

func TestMarginLogsRequireCompletedSecond(t *testing.T) {
	start := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	logs, err := (&Service{}).MarginLogs(t.Context(), start, start.Add(999*time.Millisecond))
	require.ErrorContains(t, err, "尚无完整秒")
	require.Nil(t, logs)
}

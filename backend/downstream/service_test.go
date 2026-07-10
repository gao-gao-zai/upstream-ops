package downstream

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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
			_, _ = w.Write([]byte(`{"success":true,"data":{"version":"v0.9.0"}}`))
		case "/api/user/self":
			if r.Header.Get("Authorization") != "root-token" || r.Header.Get("New-Api-User") != "1" {
				t.Fatalf("unexpected auth headers")
			}
			_, _ = w.Write([]byte(`{"success":true,"data":{"role":100}}`))
		case "/api/channel/":
			_, _ = w.Write([]byte(`{"success":true,"data":[],"total":0}`))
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

	updated, err := svc.Save(SaveInput{Name: "renamed", SiteURL: server.URL, UserID: "1", Enabled: true})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	plain, err := cipher.Decrypt(updated.AccessTokenCipher)
	if err != nil || plain != "root-token" {
		t.Fatalf("token was not preserved: plain=%q err=%v", plain, err)
	}
}

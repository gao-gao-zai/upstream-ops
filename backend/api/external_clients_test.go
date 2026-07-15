package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/externalapi"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestExternalClientManagementAPIOnlyReturnsSecretOnCreate(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "clients.db")})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	clients := storage.NewExternalAPIClients(db)
	catalog := externalapi.DefaultCatalog()
	authenticator := externalapi.NewAuthenticator(clients, catalog)
	bus := eventbus.New(storage.NewEvents(db), log)
	router := gin.New()
	group := router.Group("/api")
	registerExternalClients(group, &Deps{
		ExternalClients: clients,
		ExternalAuth:    authenticator,
		Events:          bus,
	})

	body := []byte(`{"name":"automation","max_connections":2}`)
	request := httptest.NewRequest(http.MethodPost, "/api/external-clients", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", response.Code, response.Body.String())
	}
	var created struct {
		Data struct {
			APIKey string `json:"api_key"`
		} `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create: %v", err)
	}
	if !strings.HasPrefix(created.Data.APIKey, "uoe_") {
		t.Fatalf("api_key = %q", created.Data.APIKey)
	}

	request = httptest.NewRequest(http.MethodGet, "/api/external-clients", nil)
	response = httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("list status=%d body=%s", response.Code, response.Body.String())
	}
	if strings.Contains(response.Body.String(), created.Data.APIKey) || strings.Contains(response.Body.String(), "secret_hash") {
		t.Fatalf("list leaked credential: %s", response.Body.String())
	}
}

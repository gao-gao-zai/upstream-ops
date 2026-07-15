package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestEventsListAndDetail(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "events-api.db")})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })

	bus := eventbus.New(storage.NewEvents(db), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := bus.Publish(context.Background(), eventbus.Event{
		Type: "strategy.execution.failed", Source: "strategy", Severity: eventbus.SeverityError,
		Summary: "failed", Data: map[string]any{"plan_id": 7},
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	router := gin.New()
	group := router.Group("/api")
	group.Use(eventContextMiddleware())
	registerEvents(group, &Deps{Events: bus})

	request := httptest.NewRequest(http.MethodGet, "/api/events?source=strategy&severity=error", nil)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("list status=%d body=%s", response.Code, response.Body.String())
	}
	var page struct {
		Data struct {
			Items []eventbus.Event `json:"items"`
			Total int              `json:"total"`
		} `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if page.Data.Total != 1 || len(page.Data.Items) != 1 {
		t.Fatalf("page=%#v", page.Data)
	}

	request = httptest.NewRequest(http.MethodGet, "/api/events/"+page.Data.Items[0].ID, nil)
	response = httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("detail status=%d body=%s", response.Code, response.Body.String())
	}
}

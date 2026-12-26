package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestGroupAlertChannelConfigRoundTrip(t *testing.T) {
	db := openTestDB(t)
	require.True(t, db.Migrator().HasTable(&storage.GroupIncident{}))
	require.True(t, db.Migrator().HasTable(&storage.GroupDelivery{}))
	require.True(t, db.Migrator().HasTable(&storage.NativeGroupDelivery{}))
	cipher, err := crypto.NewCipher("synthetic-notify-test")
	require.NoError(t, err)
	r := gin.New()
	repo := storage.NewNotifications(db)
	registerNotifications(r.Group("/api"), &Deps{DB: db, Notifies: repo, Cipher: cipher})
	input := map[string]any{"name": "test", "type": "webhook", "config": "{}", "enabled": true,
		"group_alerts": `{"enabled":true,"only":true,"groups":["red"]}`}
	write := func(method, path string, status int) {
		body, err := json.Marshal(input)
		require.NoError(t, err)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(method, "/api/notifications/channels"+path, bytes.NewReader(body)))
		require.Equal(t, status, rec.Code, rec.Body.String())
		require.NotContains(t, rec.Body.String(), "config_cipher")
	}
	write(http.MethodPost, "", 200)
	first, err := repo.FindChannel(1)
	require.NoError(t, err)
	require.Contains(t, first.GroupAlerts, "red")
	delete(input, "config")
	delete(input, "group_alerts")
	write(http.MethodPut, "/1", 200)
	input["group_alerts"] = `{"enabled":true}`
	write(http.MethodPut, "/1", 400)
	now, err := repo.FindChannel(1)
	require.NoError(t, err)
	require.Equal(t, first.GroupAlerts, now.GroupAlerts)
	require.Equal(t, first.ConfigCipher, now.ConfigCipher)
	input["group_alerts"] = ""
	write(http.MethodPut, "/1", 200)
	now, err = repo.FindChannel(1)
	require.NoError(t, err)
	require.Empty(t, now.GroupAlerts)
}

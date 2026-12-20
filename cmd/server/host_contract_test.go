package main

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/bejix/upstream-ops/backend/nativeauth"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func hostChallenge(private ed25519.PrivateKey) (string, string) {
	nonce := base64.RawURLEncoding.EncodeToString([]byte("fixture-nonce-16"))
	signature := ed25519.Sign(private, []byte("newapi-upstreamops.cap.v1:"+nonce))
	return nonce, nonce + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func TestWorkerCapabilityContract(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	deps := nativeDependencies{verifier: verifier}
	nonce, challenge := hostChallenge(private)
	for _, tc := range []struct {
		mode   startupMode
		header string
		status int
	}{
		{startupManagedUnix, "", http.StatusUnauthorized},
		{startupManagedUnix, challenge, http.StatusOK},
		{startupNetwork, "", http.StatusUnauthorized},
		{startupNetwork, challenge, http.StatusServiceUnavailable},
	} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/native-capabilities", nil)
		c.Request.Header.Set("X-NewAPI-UpstreamOps-Capabilities", tc.header)
		deps.capabilityHandler(tc.mode)(c)
		require.Equal(t, tc.status, w.Code)
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		if tc.status == http.StatusOK {
			require.JSONEq(t, `{"version":1,"authorization_version":2,"native_auth":true,"nonce":"`+nonce+`"}`, w.Body.String())
		} else {
			require.Empty(t, w.Body.String())
		}
	}
}

func TestWorkerLeaseFencesDatabaseAfterHandoff(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "guard.db")})
	require.NoError(t, err)
	conn, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	type entry struct {
		ID int
	}
	require.NoError(t, db.AutoMigrate(&entry{}))
	revoked := errors.New("lease revoked")
	active := true
	require.NoError(t, registerLeaseChecks(db, func(ctx context.Context) error {
		if !active {
			return revoked
		}
		return ctx.Err()
	}))
	require.NoError(t, db.Create(&entry{ID: 1}).Error)
	active = false
	require.ErrorIs(t, db.Create(&entry{ID: 2}).Error, revoked)
	require.ErrorIs(t, db.Model(&entry{ID: 1}).Update("id", 3).Error, revoked)
	require.ErrorIs(t, db.Delete(&entry{ID: 1}).Error, revoked)
	require.ErrorIs(t, db.Find(&[]entry{}).Error, revoked)
	_, err = db.Raw("SELECT * FROM entries").Rows()
	require.ErrorIs(t, err, revoked)
	require.ErrorIs(t, db.Exec("DELETE FROM entries").Error, revoked)
	active = true
	var rows []entry
	require.NoError(t, db.Find(&rows).Error)
	require.Equal(t, []entry{{ID: 1}}, rows)
}

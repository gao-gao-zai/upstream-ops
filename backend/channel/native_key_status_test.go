package channel

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNativeAPIKeyStatusFreshnessAndIdentity(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "status.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(&storage.NativeKeyInventory{}, &storage.NativeKeyAssociation{}))
	cipher, err := crypto.NewCipher("synthetic-status-cache-master")
	require.NoError(t, err)
	svc := &Service{Cipher: cipher, NativeKeys: storage.NewNativeKeys(db)}
	account := &storage.Channel{ID: 7, Type: storage.ChannelTypeNewAPI, SiteURL: "https://provider.example", Username: "account"}
	past := time.Now().Add(-time.Minute)
	for _, tc := range []struct {
		name     string
		metadata connector.APIKey
		want     string
	}{
		{"active", connector.APIKey{Status: "active"}, "active"},
		{"enabled alias", connector.APIKey{Status: "enabled"}, "active"},
		{"numeric alias", connector.APIKey{Status: "1"}, "active"},
		{"disabled", connector.APIKey{Status: "disabled"}, "disabled"},
		{"expired", connector.APIKey{Status: "expired"}, "expired"},
		{"quota exhausted", connector.APIKey{Status: "quota_exhausted"}, "quota_exhausted"},
		{"expiry timestamp", connector.APIKey{Status: "active", ExpiredTime: past.Unix()}, "expired"},
		{"expiry date", connector.APIKey{Status: "active", ExpiresAt: &past}, "expired"},
		{"missing status", connector.APIKey{}, "unknown"},
		{"unsupported status", connector.APIKey{Status: "provider-specific"}, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.metadata.ID = 8
			// A masked upstream list is enough to display metadata, but must
			// never manufacture a matchable key inventory entry.
			assert.False(t, svc.observeNativeKey(t.Context(), account, &tc.metadata, "***", "list"))
			assert.Equal(t, tc.want, svc.NativeAPIKeyStatus(account, 8))
		})
	}
	key := connector.APIKey{ID: 8, Status: "active", Key: "synthetic-complete-key-0001", Group: "default", GroupRatio: 1}
	require.True(t, svc.observeNativeKey(t.Context(), account, &key, key.Key, "native_sync"))
	assert.Equal(t, "active", svc.NativeAPIKeyStatus(account, 8))
	raw, _ := svc.nativeKeyMetadata.Load(apiKeyCacheID{ChannelID: 7, KeyID: 8})
	entry := *raw.(*nativeKeyMetadata)
	assert.Empty(t, entry.Metadata.Key, "status cache must not retain the credential")
	require.Len(t, svc.NativeKeyDiagnostics(), 1)
	entry.FingerprintUntil = past
	svc.nativeKeyMetadata.Store(apiKeyCacheID{ChannelID: 7, KeyID: 8}, &entry)
	assert.Empty(t, svc.NativeKeyDiagnostics(), "masked metadata must not extend fingerprint freshness")
	changed := *account
	changed.Username = "different account"
	assert.Equal(t, "unknown", svc.NativeAPIKeyStatus(&changed, 8))
	assert.Equal(t, "unknown", svc.NativeAPIKeyStatus(account, 9))
	assert.Equal(t, "unknown", svc.NativeAPIKeyStatus(nil, 8))
	entry.ExpiresAt = past
	svc.nativeKeyMetadata.Store(apiKeyCacheID{ChannelID: 7, KeyID: 8}, &entry)
	assert.Equal(t, "unknown", svc.NativeAPIKeyStatus(account, 8))
	assert.Empty(t, svc.NativeKeyDiagnostics())
	require.True(t, svc.observeNativeKey(t.Context(), account, &key, key.Key, "create"))
	assert.Equal(t, "active", svc.NativeAPIKeyStatus(account, 8))
	require.NoError(t, svc.InvalidateAPIKey(7, 8))
	assert.Equal(t, "unknown", svc.NativeAPIKeyStatus(account, 8))
	assert.Empty(t, svc.NativeKeyDiagnostics())
}

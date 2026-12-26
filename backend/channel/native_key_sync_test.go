package channel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestNativeKeySync(t *testing.T) {
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			var db *gorm.DB
			var err error
			if engine == "sqlite" {
				db, err = storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "sync.db")})
			} else {
				dsn := os.Getenv("TEST_NATIVE_SYNC_" + strings.ToUpper(engine) + "_DSN")
				if dsn == "" {
					t.Skip("native sync matrix DSN not configured")
				}
				driver := mysql.Open(dsn)
				if engine == "postgres" {
					driver = postgres.Open(dsn)
				}
				db, err = gorm.Open(driver, &gorm.Config{})
			}
			require.NoError(t, err)
			versionQuery := "SELECT VERSION()"
			if engine == "sqlite" {
				versionQuery = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			t.Logf("%s version: %s", engine, version)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			if engine != "sqlite" {
				query := "SELECT DATABASE()"
				if engine == "postgres" {
					query = "SELECT current_database()"
				}
				var name string
				require.NoError(t, db.Raw(query).Scan(&name).Error)
				require.Equal(t, "native_sync_test", name)
			}
			for _, model := range []any{&storage.Channel{}, &storage.AuthSession{}, &storage.NativeKeyInventory{}, &storage.NativeKeyAssociation{}} {
				require.False(t, db.Migrator().HasTable(model))
				require.NoError(t, db.AutoMigrate(model))
				if engine != "sqlite" {
					t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(model)) })
				}
			}
			for _, model := range []any{&storage.HealthTarget{}, &storage.HealthProbeKey{}} {
				require.False(t, db.Migrator().HasTable(model))
				require.NoError(t, db.AutoMigrate(model))
				if engine != "sqlite" {
					t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(model)) })
				}
			}
			_, cipher := testService(t)
			svc := NewService(storage.NewChannels(db), storage.NewAuthSessions(db), nil, nil, nil, cipher)
			svc.NativeKeys = storage.NewNativeKeys(db)
			ctx := context.Background()
			material := cipher.NativeFingerprintKey()
			wantedKey := "synthetic-sync-relay-key-0001"
			unusedKey := "synthetic-unrelated-key-0002"
			var listCalls, revealCalls, wrongEndpointCalls atomic.Int64
			var ratio atomic.Int64
			ratio.Store(2)
			var failList atomic.Bool
			var deleted, paginated atomic.Bool
			mux := http.NewServeMux()
			mux.HandleFunc("/api/v1/auth/me", func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"code":0,"data":{"id":1}}`))
			})
			mux.HandleFunc("/api/v1/groups/available", func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"code":0,"data":[{"id":3,"name":"CCMAX","rate_multiplier":1}]}`))
			})
			mux.HandleFunc("/api/v1/groups/rates", func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]int64{"3": ratio.Load()}})
			})
			mux.HandleFunc("/api/v1/keys", func(w http.ResponseWriter, r *http.Request) {
				listCalls.Add(1)
				if failList.Load() {
					http.Error(w, "synthetic upstream failure", 503)
					return
				}
				items := []any{
					map[string]any{"id": 230, "key": wantedKey, "name": "actual key", "status": "active", "group_id": 3},
					map[string]any{"id": 504, "key": unusedKey, "name": "other key", "status": "active", "group_id": 3, "quota": 1},
				}
				pageSize, pages, total := 100, 1, 2
				if deleted.Load() {
					items, total = items[1:], 1
				} else if paginated.Load() {
					pageSize, pages = 1, 2
					if r.URL.Query().Get("page") == "1" {
						items = items[1:]
					} else {
						items = items[:1]
					}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"items": items, "total": total, "pages": pages, "page_size": pageSize}})
			})
			mux.HandleFunc("/api/v1/keys/230", func(w http.ResponseWriter, r *http.Request) {
				revealCalls.Add(1)
				http.Error(w, "unnecessary reveal", 500)
			})
			mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
				wrongEndpointCalls.Add(1)
				http.Error(w, "wrong endpoint", 500)
			})
			mux.HandleFunc("/api/user/self", func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"success":true,"data":{"id":1}}`))
			})
			mux.HandleFunc("/api/user/self/groups", func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"success":true,"data":{"default":{"ratio":4}}}`))
			})
			mux.HandleFunc("/api/token/", func(w http.ResponseWriter, r *http.Request) {
				listCalls.Add(1)
				_, _ = w.Write([]byte(`{"success":true,"data":{"items":[{"id":230,"key":"sk-********","name":"masked key","status":1,"group":"default","expired_time":-1}],"total":1,"pages":1}}`))
			})
			mux.HandleFunc("/api/token/230/key", func(w http.ResponseWriter, r *http.Request) {
				revealCalls.Add(1)
				require.Equal(t, http.MethodPost, r.Method)
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]string{"key": wantedKey}})
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			credential, err := cipher.Encrypt(`{"access_token":"synthetic-account-token"}`)
			require.NoError(t, err)
			account := storage.Channel{Name: "ai886", Type: storage.ChannelTypeSub2API, SiteURL: server.URL + "/", Username: "fixture", CredentialMode: storage.CredentialModeToken, PasswordCipher: credential}
			require.NoError(t, svc.Channels.Create(&account))
			planID := uint(2)
			demandKey := storage.HealthProbeKey{State: "in_use", Source: "system", UpstreamChannelID: account.ID, UpstreamKeyID: 504,
				AccountVersion: storage.ProbeAccountVersion(&account), GroupName: "CCMAX", GroupKey: "id:3", ProbePlanID: &planID, Budget: 1, QuotaPerUnit: 1}
			require.NoError(t, db.Create(&demandKey).Error)
			require.NoError(t, db.Create(&storage.HealthTarget{DownstreamID: 1, DownstreamChannelID: 1,
				UpstreamChannelID: account.ID, DemandProbePlanID: &planID, Enabled: true, LastSeenAt: time.Now().UTC()}).Error)
			other := account
			other.ID, other.Name, other.SiteURL = 0, "different deployment", server.URL+"/v1"
			require.NoError(t, svc.Channels.Create(&other))
			targets := map[string]map[string]bool{server.URL: {nativedata.Fingerprint(material, wantedKey): true}}
			report, err := svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			assert.Equal(t, 1, report.Accounts)
			assert.Equal(t, 1, report.Observed)
			assert.Zero(t, report.Failures)
			assert.Zero(t, revealCalls.Load(), "full Sub2API lists need no extra reveal")
			require.True(t, svc.demandCredentialMatches(&account, &demandKey))
			require.Nil(t, svc.NativeAPIKeyMetadata(&account, 504), "demand metadata does not authorize business ownership")
			assert.Zero(t, wrongEndpointCalls.Load(), "deployment paths must remain distinct")
			rows, err := svc.NativeKeys.Candidates(ctx, nativedata.FingerprintEpoch(material))
			require.NoError(t, err)
			require.Len(t, rows, 1, "unused account keys must not enter the automatic inventory")
			assert.EqualValues(t, 230, rows[0].KeyID)
			assert.Equal(t, "CCMAX", rows[0].GroupName)
			assert.Equal(t, 2.0, rows[0].Ratio)
			ratio.Store(3)
			report, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			assert.Equal(t, 1, report.Observed)
			updated, err := svc.NativeKeys.Find(ctx, account.ID, 230, nativedata.FingerprintEpoch(material))
			require.NoError(t, err)
			assert.Equal(t, rows[0].ID, updated.ID)
			assert.Equal(t, 3.0, updated.Ratio)
			metadata := []connector.APIKey{{ID: 230, Name: "actual key", Key: "***", Status: "active", GroupName: "CCMAX", GroupRatio: 4}}
			require.NoError(t, svc.RefreshNativeKeyMetadata(ctx, &account, metadata))
			require.False(t, svc.demandCredentialMatches(&account, &demandKey), "a completed list omitted the dedicated key")
			refreshed, err := svc.NativeKeys.Find(ctx, account.ID, 230, nativedata.FingerprintEpoch(material))
			require.NoError(t, err)
			assert.Equal(t, updated.Fingerprint, refreshed.Fingerprint)
			assert.True(t, updated.ValidUntil.Equal(refreshed.ValidUntil), "metadata cannot extend a masked identity's lifetime")
			assert.Equal(t, 4.0, refreshed.Ratio)
			metadata[0].Status = "disabled"
			require.NoError(t, svc.RefreshNativeKeyMetadata(ctx, &account, metadata))
			metadata[0].Status = "active"
			require.NoError(t, svc.RefreshNativeKeyMetadata(ctx, &account, metadata))
			rows, err = svc.NativeKeys.Candidates(ctx, nativedata.FingerprintEpoch(material))
			require.NoError(t, err)
			assert.Empty(t, rows, "metadata refresh cannot resurrect a revoked identity")
			_, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			metadata[0].Key = "synthetic-rotated-relay-key-0009"
			require.NoError(t, svc.RefreshNativeKeyMetadata(ctx, &account, metadata))
			rows, err = svc.NativeKeys.Candidates(ctx, nativedata.FingerprintEpoch(material))
			require.NoError(t, err)
			assert.Empty(t, rows, "a changed credential must revoke the old fingerprint")
			_, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			paginated.Store(true)
			callsBefore := listCalls.Load()
			report, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			assert.Equal(t, 1, report.Observed, "a smaller upstream page size must still find keys on page two")
			assert.Equal(t, callsBefore+2, listCalls.Load())
			paginated.Store(false)
			deleted.Store(true)
			_, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			rows, err = svc.NativeKeys.Candidates(ctx, nativedata.FingerprintEpoch(material))
			require.NoError(t, err)
			assert.Empty(t, rows, "a completed list must revoke deleted keys")
			deleted.Store(false)
			_, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			ratio.Store(0)
			report, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			assert.Zero(t, report.Observed)
			rows, err = svc.NativeKeys.Candidates(ctx, nativedata.FingerprintEpoch(material))
			require.NoError(t, err)
			assert.Empty(t, rows, "unusable metadata must revoke the previous eligible observation")
			ratio.Store(3)
			_, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			failList.Store(true)
			report, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			assert.Equal(t, 1, report.Failures)
			assert.Zero(t, report.Observed)
			before := listCalls.Load()
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			_, err = svc.SyncNativeKeyInventory(cancelled, targets)
			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, before, listCalls.Load())
			account.MonitorEnabled = false
			require.NoError(t, svc.Channels.Update(&account))
			credential, err = cipher.Encrypt(`{"access_token":"synthetic-account-token","user_id":"1"}`)
			require.NoError(t, err)
			newAPIAccount := storage.Channel{Name: "newapi account", Type: storage.ChannelTypeNewAPI, SiteURL: server.URL, Username: "fixture", CredentialMode: storage.CredentialModeToken, PasswordCipher: credential}
			require.NoError(t, svc.Channels.Create(&newAPIAccount))
			prefixed := "sk-" + wantedKey
			targets = map[string]map[string]bool{server.URL: {nativedata.Fingerprint(material, prefixed): true}}
			report, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			assert.Equal(t, 1, report.Accounts, "disabled upstream monitoring must be respected")
			assert.Equal(t, 1, report.Observed)
			assert.Zero(t, report.Failures)
			assert.EqualValues(t, 1, revealCalls.Load())
			updated, err = svc.NativeKeys.Find(ctx, newAPIAccount.ID, 230, nativedata.FingerprintEpoch(material))
			require.NoError(t, err)
			assert.True(t, updated.MetadataReady)
			assert.Equal(t, "default", updated.GroupName)
			assert.Equal(t, 4.0, updated.Ratio)
			assert.Equal(t, nativedata.Fingerprint(material, prefixed), updated.Fingerprint)
			_, err = svc.ListAPIKeys(ctx, newAPIAccount.ID, connector.APIKeyQuery{Page: 1, PageSize: 100})
			require.NoError(t, err)
			_, err = svc.RevealAPIKey(ctx, newAPIAccount.ID, 230)
			require.NoError(t, err)
			updated, err = svc.NativeKeys.Find(ctx, newAPIAccount.ID, 230, nativedata.FingerprintEpoch(material))
			require.NoError(t, err)
			assert.True(t, updated.MetadataReady)
			assert.Equal(t, nativedata.Fingerprint(material, prefixed), updated.Fingerprint, "later provider reads must preserve the gateway's optional prefix representation")
			// Management and relay origins can differ only for a specifically
			// bound account/key; no extra accounts or unrelated keys are read.
			targets = map[string]map[string]bool{"https://pool.example.test": {nativedata.Fingerprint(material, prefixed): true}}
			callsBefore = listCalls.Load()
			report, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			assert.Zero(t, report.Accounts)
			assert.Equal(t, callsBefore, listCalls.Load())
			bound := NativeBoundKeyTarget{AccountID: newAPIAccount.ID, KeyID: 230, Fingerprints: targets["https://pool.example.test"]}
			report, err = svc.SyncNativeKeyInventory(ctx, targets, bound)
			require.NoError(t, err)
			assert.Equal(t, 1, report.Accounts)
			assert.Equal(t, 1, report.Observed)
			assert.Zero(t, report.Failures)
			bound.KeyID = 999
			revealsBefore := revealCalls.Load()
			report, err = svc.SyncNativeKeyInventory(ctx, targets, bound)
			require.NoError(t, err)
			assert.Zero(t, report.Observed)
			assert.Equal(t, revealsBefore, revealCalls.Load(), "the binding must not authorize revealing a different key")
			bound.KeyID = 230
			bound.Fingerprints = map[string]bool{nativedata.Fingerprint(material, "synthetic-different-key-0000"): true}
			report, err = svc.SyncNativeKeyInventory(ctx, targets, bound)
			require.NoError(t, err)
			assert.Zero(t, report.Observed, "bound key IDs never replace actual fingerprint equality")
			// Explicit relay mappings permit account discovery without a legacy
			// binding, while all supplier I/O stays on the management origin.
			aliases := []string{"https://pool.example.test/", "https://POOL.example.test"}
			updatedAccount, err := svc.Update(newAPIAccount.ID, UpdateInput{RelayURLs: &aliases})
			require.NoError(t, err)
			assert.Equal(t, []string{"https://pool.example.test"}, updatedAccount.RelayURLs)
			assert.Equal(t, server.URL, updatedAccount.SiteURL)
			storedAccount, err := svc.Channels.FindByID(newAPIAccount.ID)
			require.NoError(t, err)
			assert.Equal(t, updatedAccount.RelayURLs, storedAccount.RelayURLs)
			report, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			assert.Equal(t, 1, report.Accounts)
			assert.Equal(t, 1, report.Observed)
			updated, err = svc.NativeKeys.Find(ctx, newAPIAccount.ID, 230, nativedata.FingerprintEpoch(material))
			require.NoError(t, err)
			assert.Equal(t, storage.NativeAccountVersion(storedAccount), updated.AccountVersion)
			targets["https://pool.example.test"] = map[string]bool{nativedata.Fingerprint(material, "synthetic-different-key-0000"): true}
			report, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			assert.Zero(t, report.Observed, "a mapped URL never substitutes for the actual key fingerprint")
			aliases = []string{}
			_, err = svc.Update(newAPIAccount.ID, UpdateInput{RelayURLs: &aliases})
			require.NoError(t, err)
			callsBefore = listCalls.Load()
			report, err = svc.SyncNativeKeyInventory(ctx, targets)
			require.NoError(t, err)
			assert.Zero(t, report.Accounts)
			assert.Equal(t, callsBefore, listCalls.Load())
		})
	}
}

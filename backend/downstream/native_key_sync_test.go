package downstream

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/connector"
	_ "github.com/bejix/upstream-ops/backend/connector/sub2api"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type nativeInventoryMatcher struct {
	nativeReaderFixture
	endpoint    string
	fingerprint string
}

func (f *nativeInventoryMatcher) MatchKeys(_ context.Context, input nativedata.KeyMatchRequest) (*nativedata.KeyMatchPage, error) {
	key := nativedata.KeyMatch{Fingerprint: f.fingerprint, Active: true, Reason: "inventory_missing"}
	for _, candidate := range input.Candidates {
		account := &storage.Channel{SiteURL: candidate.Endpoint, RelayURLs: candidate.RelayEndpoints}
		if storage.NativeRelayEndpointAllowed(account, f.endpoint) && candidate.Fingerprint == key.Fingerprint {
			key.CandidateID, key.Reason = candidate.ID, "matched"
		}
	}
	return &nativedata.KeyMatchPage{Channels: []nativedata.ChannelKeyMatches{{ChannelID: 10, Endpoint: f.endpoint, SourceVersion: strings.Repeat("a", 64), SingleKey: true, Keys: []nativedata.KeyMatch{key}}}}, nil
}

func TestNativeInventoryAutomaticallyAssociatesAndPreservesLegacyBinding(t *testing.T) {
	restore := channel.AllowPrivateEgressForTest()
	defer restore()
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "automatic.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(&storage.Channel{}, &storage.Downstream{}, &storage.DownstreamKeyBinding{}, &storage.NativeKeyInventory{}, &storage.NativeKeyAssociation{}))
	cipher, err := crypto.NewCipher("synthetic-automatic-inventory-master")
	require.NoError(t, err)
	key := "synthetic-ai886-relay-key"
	var requests atomic.Int64
	var upstreamStatus atomic.Value
	upstreamStatus.Store("active")
	var masked, deleted atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		switch r.URL.Path {
		case "/api/v1/auth/me":
			_, _ = w.Write([]byte(`{"code":0,"data":{"id":1}}`))
		case "/api/v1/groups/available":
			_, _ = w.Write([]byte(`{"code":0,"data":[{"id":3,"name":"CCMAX","rate_multiplier":2,"description":"supplier group description"}]}`))
		case "/api/v1/groups/rates":
			_, _ = w.Write([]byte(`{"code":0,"data":{"3":2}}`))
		case "/api/v1/keys":
			if deleted.Load() {
				_, _ = w.Write([]byte(`{"code":0,"data":{"items":[],"total":0,"pages":1}}`))
				return
			}
			visibleKey := key
			if masked.Load() {
				visibleKey = "***"
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"items":[{"id":230,"key":"` + visibleKey + `","name":"actual key","status":"` + upstreamStatus.Load().(string) + `","group_id":3}],"total":1,"pages":1}}`))
		default:
			t.Errorf("unexpected upstream request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	password, err := cipher.Encrypt(`{"access_token":"synthetic-account-token"}`)
	require.NoError(t, err)
	account := storage.Channel{Name: "ai886", Type: storage.ChannelTypeSub2API, SiteURL: server.URL, Username: "fixture", CredentialMode: storage.CredentialModeToken, PasswordCipher: password}
	accounts := storage.NewChannels(db)
	require.NoError(t, accounts.Create(&account))
	upstream := channel.NewService(accounts, storage.NewAuthSessions(db), nil, nil, nil, cipher)
	repo := storage.NewNativeKeys(db)
	upstream.NativeKeys = repo
	items := storage.NewDownstreams(db)
	svc := NewService(items, cipher)
	svc.SetNativeKeyRepository(repo)
	svc.SetNativeKeyMetadataReader(upstream)
	reader := &nativeInventoryMatcher{nativeReaderFixture: nativeReaderFixture{site: "https://gateway.example.test"}, endpoint: "https://relay.example.test", fingerprint: nativedata.Fingerprint(cipher.NativeFingerprintKey(), key)}
	attached, err := svc.AttachNative(t.Context(), reader)
	require.NoError(t, err)
	require.True(t, attached)
	state, err := svc.nativeState(t.Context(), true)
	require.NoError(t, err)
	require.Equal(t, "pending", state.Channels[0].NativeAssociationStatus)
	assert.Equal(t, "inventory_missing", state.Channels[0].NativeAssociations[0].Reason)
	assert.Zero(t, requests.Load(), "ordinary page reads must remain local")
	report, err := svc.RefreshNativeKeyInventory(t.Context(), upstream)
	require.NoError(t, err)
	require.Zero(t, report.Accounts, "an undeclared relay must not authorize supplier access")
	assert.Zero(t, requests.Load())
	account.RelayURLs = []string{reader.endpoint}
	require.NoError(t, accounts.Update(&account))
	report, err = svc.RefreshNativeKeyInventory(t.Context(), upstream)
	require.NoError(t, err)
	require.Equal(t, 1, report.Observed)
	rows, err := repo.Current(t.Context(), svc.nativeID, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, "matched", rows[0].Reason)
	assert.Equal(t, account.ID, rows[0].UpstreamChannelID)
	assert.EqualValues(t, 230, rows[0].UpstreamKeyID)
	assert.Equal(t, "CCMAX", rows[0].GroupName)
	assert.Equal(t, 2.0, rows[0].Ratio)
	choices, err := svc.NativeAssociationChoices(t.Context(), 10)
	require.NoError(t, err)
	require.Len(t, choices.Entries, 1)
	require.Len(t, choices.Entries[0].Choices, 1)
	assert.Equal(t, account.ID, choices.Entries[0].Choices[0].UpstreamChannelID)
	before := requests.Load()
	state, err = svc.nativeState(t.Context(), true)
	require.NoError(t, err)
	assert.Equal(t, before, requests.Load())
	assert.True(t, state.Channels[0].NativeBinding)
	require.NotNil(t, state.Channels[0].Binding)
	assert.Equal(t, "active", state.Channels[0].Binding.UpstreamKeyStatus)

	require.NotNil(t, state.Channels[0].Binding.UpstreamGroupID)
	assert.EqualValues(t, 3, *state.Channels[0].Binding.UpstreamGroupID)
	assert.Equal(t, "supplier group description", state.Channels[0].Binding.UpstreamGroupDescription)
	for _, status := range []string{"disabled", "expired", "quota_exhausted"} {
		for _, mask := range []bool{false, true} {
			masked.Store(mask)
			upstreamStatus.Store(status)
			report, err = svc.RefreshNativeKeyInventory(t.Context(), upstream)
			require.NoError(t, err)
			assert.Zero(t, report.Observed)
			before = requests.Load()
			for range 2 {
				state, err = svc.nativeState(t.Context(), true)
				require.NoError(t, err)
				require.Nil(t, state.Channels[0].Binding)
				require.Len(t, state.Channels[0].NativeKeyDiagnostics, 1)
				diagnostic := state.Channels[0].NativeKeyDiagnostics[0]
				assert.Equal(t, status, diagnostic.UpstreamKeyStatus)
				assert.Equal(t, "actual key", diagnostic.UpstreamKeyName)
				assert.Equal(t, "supplier group description", diagnostic.GroupDescription)
			}
			assert.Equal(t, before, requests.Load(), "diagnostic page reads remain local")
			candidates, err := repo.Candidates(t.Context(), nativedata.FingerprintEpoch(cipher.NativeFingerprintKey()))
			require.NoError(t, err)
			assert.Empty(t, candidates, "unusable keys must not become eligible candidates")
			rows, err := repo.Current(t.Context(), svc.nativeID, 10)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.Equal(t, "inventory_missing", rows[0].Reason)
			assert.Zero(t, rows[0].UpstreamKeyID, "diagnostics must not create billing evidence")
			savedFingerprint := reader.fingerprint
			reader.fingerprint = strings.Repeat("d", 64)
			state, err = svc.nativeState(t.Context(), true)
			require.NoError(t, err)
			assert.Empty(t, state.Channels[0].NativeKeyDiagnostics, "a changed gateway key must not inherit old status")
			reader.fingerprint = savedFingerprint
			savedEndpoint := reader.endpoint
			reader.endpoint = "https://different-provider.example"
			state, err = svc.nativeState(t.Context(), true)
			require.NoError(t, err)
			assert.Empty(t, state.Channels[0].NativeKeyDiagnostics, "a different gateway endpoint must not inherit status")
			reader.endpoint = savedEndpoint
			deleted.Store(true)
			_, err = svc.RefreshNativeKeyInventory(t.Context(), upstream)
			require.NoError(t, err)
			state, err = svc.nativeState(t.Context(), true)
			require.NoError(t, err)
			assert.Empty(t, state.Channels[0].NativeKeyDiagnostics, "deleted keys must lose diagnostic metadata")
			deleted.Store(false)
			masked.Store(false)
			upstreamStatus.Store("active")
			_, err = svc.RefreshNativeKeyInventory(t.Context(), upstream)
			require.NoError(t, err)
		}
	}
	before = requests.Load()
	// Persisted association evidence alone does not prove the current status
	// after a restart; it must await a fresh upstream metadata observation.
	restartedUpstream := channel.NewService(accounts, storage.NewAuthSessions(db), nil, nil, nil, cipher)
	svc.SetNativeKeyMetadataReader(restartedUpstream)
	state, err = svc.nativeState(t.Context(), true)
	require.NoError(t, err)
	require.NotNil(t, state.Channels[0].Binding)
	assert.Equal(t, "unknown", state.Channels[0].Binding.UpstreamKeyStatus)
	assert.Equal(t, before, requests.Load(), "displaying status must not trigger upstream calls")
	svc.SetNativeKeyMetadataReader(upstream)
	account.RelayURLs = nil
	require.NoError(t, accounts.Update(&account))
	state, err = svc.nativeState(t.Context(), true)
	require.NoError(t, err)
	assert.Equal(t, "pending", state.Channels[0].NativeAssociationStatus, "removing the mapping revokes the old association")
	before = requests.Load()
	_, err = svc.RefreshNativeKeyInventory(t.Context(), upstream)
	require.NoError(t, err)
	assert.Equal(t, before, requests.Load(), "a removed mapping must not authorize another supplier request")
	account.RelayURLs = []string{reader.endpoint}
	require.NoError(t, accounts.Update(&account))
	_, err = svc.RefreshNativeKeyInventory(t.Context(), upstream)
	require.NoError(t, err)
	legacy := storage.DownstreamKeyBinding{DownstreamID: svc.nativeID, DownstreamChannelID: 10, UpstreamChannelID: account.ID, UpstreamKeyID: 504, UpstreamRatio: 9, UpstreamKeyStatus: "disabled"}
	require.NoError(t, db.Create(&legacy).Error)
	_, err = svc.RefreshNativeKeyInventory(t.Context(), upstream)
	require.NoError(t, err)
	state, err = svc.nativeState(t.Context(), true)
	require.NoError(t, err)
	assert.False(t, state.Channels[0].NativeBinding)
	assert.EqualValues(t, 504, state.Channels[0].Binding.UpstreamKeyID)
	assert.Equal(t, 9.0, state.Channels[0].Binding.UpstreamRatio)
	assert.Equal(t, "disabled", state.Channels[0].Binding.UpstreamKeyStatus)
	assert.Empty(t, state.Channels[0].NativeAssociations, "legacy presentation remains unchanged")
	require.Len(t, state.Channels[0].NativeCostAssociations, 1, "cost observations survive legacy presentation")
	assert.EqualValues(t, 230, state.Channels[0].NativeCostAssociations[0].UpstreamKeyID)
	require.NoError(t, db.Model(&storage.Downstream{}).Where("id = ?", svc.nativeID).Update("enabled", false).Error)
	before = requests.Load()
	_, err = svc.RefreshNativeKeyInventory(t.Context(), upstream)
	require.Error(t, err)
	assert.Equal(t, before, requests.Load(), "disabled downstream must not query upstreams")
}

func TestNativeBindingKeyStatusAggregation(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "statuses.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(&storage.Channel{}, &storage.Downstream{}, &storage.NativeKeyInventory{}, &storage.NativeKeyAssociation{}))
	cipher, err := crypto.NewCipher("synthetic-status-aggregation-master")
	require.NoError(t, err)
	account := storage.Channel{ID: 7, Name: "provider", Type: storage.ChannelTypeNewAPI, SiteURL: "https://provider.example"}
	require.NoError(t, db.Create(&account).Error)
	require.NoError(t, db.Create(&storage.Downstream{ID: 1, Enabled: true}).Error)
	repo := storage.NewNativeKeys(db)
	match := nativedata.ChannelKeyMatches{ChannelID: 10, SourceVersion: strings.Repeat("a", 64)}
	for i := range 2 {
		item := storage.NativeKeyInventory{ChannelID: 7, KeyID: int64(i + 1), Epoch: nativedata.FingerprintEpoch(cipher.NativeFingerprintKey()), Fingerprint: strings.Repeat(string(rune('b'+i)), 64), AccountVersion: storage.NativeAccountVersion(&account), GroupName: "default", Ratio: 1, MetadataReady: true, ValidUntil: time.Now().Add(time.Hour)}
		require.NoError(t, repo.Observe(t.Context(), &item))
		match.Keys = append(match.Keys, nativedata.KeyMatch{Fingerprint: item.Fingerprint, CandidateID: item.ID, Active: true, Reason: "matched"})
	}
	svc := NewService(storage.NewDownstreams(db), cipher)
	svc.SetNativeKeyRepository(repo)
	svc.nativeID = 1
	svc.native = &nativeMatcherFixture{page: nativedata.KeyMatchPage{Channels: []nativedata.ChannelKeyMatches{match}}}
	for _, tc := range []struct {
		name, first, second, want string
	}{
		{"both active", "active", "active", "active"},
		{"both disabled", "disabled", "disabled", "disabled"},
		{"both expired", "expired", "expired", "expired"},
		{"both exhausted", "quota_exhausted", "quota_exhausted", "quota_exhausted"},
		{"mixed statuses", "active", "disabled", "unknown"},
		{"missing second observation", "active", "unknown", "unknown"},
		{"missing first observation", "unknown", "active", "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc.SetNativeKeyMetadataReader(nativeMetadataFixture{statuses: map[int64]string{1: tc.first, 2: tc.second}})
			channels := []RemoteChannel{{ID: 10}}
			require.NoError(t, svc.reconcileNativeKeys(t.Context(), channels))
			require.True(t, channels[0].NativeBinding)
			require.NotNil(t, channels[0].Binding)
			assert.Zero(t, channels[0].Binding.UpstreamKeyID, "multiple keys must not expose an arbitrary key ID")
			assert.Equal(t, tc.want, channels[0].Binding.UpstreamKeyStatus)
		})
	}
}

// Metadata fixture intentionally does not alter matchability.
type nativeMetadataFixture struct{ statuses map[int64]string }

func (f nativeMetadataFixture) NativeAPIKeyMetadata(_ *storage.Channel, keyID int64) *connector.APIKey {
	return &connector.APIKey{ID: keyID, Status: f.statuses[keyID]}
}
func (nativeMetadataFixture) NativeKeyDiagnostics() []channel.NativeKeyDiagnostic { return nil }

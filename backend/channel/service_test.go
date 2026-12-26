package channel

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/connector/sub2api"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingEventPublisher struct {
	events []eventbus.Event
}

func TestChannelRelayURLsValidationAndPartialUpdate(t *testing.T) {
	allowPrivate := healthProbeGuard().AllowPrivate
	healthProbeGuard().AllowPrivate = false
	t.Cleanup(func() { healthProbeGuard().AllowPrivate = allowPrivate })
	svc, _ := testService(t)
	input := CreateInput{Name: "mapped supplier", Type: storage.ChannelTypeSub2API, SiteURL: "https://management.example.test", Username: "fixture", Password: "synthetic-password", MonitorEnabled: true, RelayURLs: []string{"https://RELAY.example.test/", "https://relay.example.test"}}
	account, err := svc.Create(input)
	require.NoError(t, err)
	assert.Equal(t, []string{"https://relay.example.test"}, account.RelayURLs)
	name := "renamed supplier"
	account, err = svc.Update(account.ID, UpdateInput{Name: &name})
	require.NoError(t, err)
	assert.Equal(t, []string{"https://relay.example.test"}, account.RelayURLs, "omitting mappings must preserve them")
	for _, raw := range []string{"https://user:secret@example.test", "https://example.test?key=secret", "https://example.test#fragment", "http://127.0.0.1", "file:///tmp/test", "https://example.test/a/../b"} {
		t.Run(raw, func(t *testing.T) {
			aliases := []string{raw}
			_, err := svc.Update(account.ID, UpdateInput{RelayURLs: &aliases})
			require.Error(t, err)
			stored, err := svc.Channels.FindByID(account.ID)
			require.NoError(t, err)
			assert.Equal(t, account.RelayURLs, stored.RelayURLs)
		})
	}
	tooMany := make([]string, 9)
	_, err = svc.Update(account.ID, UpdateInput{RelayURLs: &tooMany})
	require.Error(t, err)
	empty := []string{}
	account, err = svc.Update(account.ID, UpdateInput{RelayURLs: &empty})
	require.NoError(t, err)
	stored, err := svc.Channels.FindByID(account.ID)
	require.NoError(t, err)
	assert.Empty(t, stored.RelayURLs, "an empty list explicitly removes mappings")
}

func TestManualChannelIdentityEpochChangesOnlyWithIdentity(t *testing.T) {
	svc, _ := testService(t)
	account, err := svc.Create(CreateInput{
		Name: "身份测试", Type: storage.ChannelTypeNewAPI, SiteURL: "https://identity.example.test/",
		Username: "original-account", Password: "original-password", CredentialMode: storage.CredentialModePassword,
		RelayURLs: []string{"https://relay.example.test"}, MonitorEnabled: true,
	})
	require.NoError(t, err)
	version := storage.ProbeAccountVersion(account)
	name, password := "显示名称", "original-password"
	proxy, monitor := true, false
	threshold, multiplier := 10.0, 1.5
	sortOrder := 5
	account, err = svc.Update(account.ID, UpdateInput{
		Name: &name, Password: &password, ProxyEnabled: &proxy, MonitorEnabled: &monitor,
		BalanceThreshold: &threshold, RechargeMultiplier: &multiplier, SortOrder: &sortOrder,
	})
	require.NoError(t, err)
	assert.Zero(t, account.ProbeIdentityEpoch)
	assert.Equal(t, version, storage.ProbeAccountVersion(account), "ordinary edits and resubmitting the same password do not change identity")
	site := "https://identity.example.test"
	sameRelays := []string{"https://relay.example.test/"}
	account, err = svc.Update(account.ID, UpdateInput{SiteURL: &site, RelayURLs: &sameRelays})
	require.NoError(t, err)
	assert.Zero(t, account.ProbeIdentityEpoch, "equivalent normalized endpoints keep identity")
	username := "other-account"
	account, err = svc.Update(account.ID, UpdateInput{Username: &username})
	require.NoError(t, err)
	assert.EqualValues(t, 1, account.ProbeIdentityEpoch)
	assert.NotEqual(t, version, storage.ProbeAccountVersion(account))
	password = "replacement-password"
	account, err = svc.Update(account.ID, UpdateInput{Password: &password})
	require.NoError(t, err)
	assert.EqualValues(t, 2, account.ProbeIdentityEpoch)
	site = "https://other-management.example.test"
	relays := []string{"https://other-relay.example.test"}
	account, err = svc.Update(account.ID, UpdateInput{SiteURL: &site, RelayURLs: &relays})
	require.NoError(t, err)
	assert.EqualValues(t, 3, account.ProbeIdentityEpoch, "one manual save advances one identity generation")
	mode := storage.CredentialModeToken
	credential := `{"cookie":"session=first-account","user_id":"7"}`
	account, err = svc.Update(account.ID, UpdateInput{CredentialMode: &mode, TokenCredential: &credential})
	require.NoError(t, err)
	assert.EqualValues(t, 4, account.ProbeIdentityEpoch)
	credential = `{ "user_id": "7", "cookie": "session=first-account" }`
	account, err = svc.Update(account.ID, UpdateInput{TokenCredential: &credential})
	require.NoError(t, err)
	assert.EqualValues(t, 4, account.ProbeIdentityEpoch, "equivalent token JSON keeps identity")
	credential = `{"cookie":"session=second-account","user_id":"8"}`
	account, err = svc.Update(account.ID, UpdateInput{TokenCredential: &credential})
	require.NoError(t, err)
	assert.EqualValues(t, 5, account.ProbeIdentityEpoch, "new credentials invalidate identity even at the same endpoint and username")
	stored, err := svc.Channels.FindByID(account.ID)
	require.NoError(t, err)
	assert.Equal(t, account.ProbeIdentityEpoch, stored.ProbeIdentityEpoch)
}

func TestNativeInventoryObservesOnlyAuthorizedCompleteKeys(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "inventory.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(&storage.NativeKeyInventory{}, &storage.NativeKeyAssociation{}))
	cipher, err := crypto.NewCipher("synthetic-inventory-master")
	require.NoError(t, err)
	svc := &Service{Cipher: cipher, NativeKeys: storage.NewNativeKeys(db)}
	account := &storage.Channel{ID: 7, Type: storage.ChannelTypeNewAPI, SiteURL: "https://relay.example.com", Username: "known account"}
	key := &connector.APIKey{ID: 8, Name: "key", Group: "default", GroupRatio: 2, Status: "active"}
	ctx := context.Background()
	epoch := nativedata.FingerprintEpoch(cipher.NativeFingerprintKey())
	svc.observeNativeKey(ctx, account, key, "***", "list")
	_, err = svc.NativeKeys.Find(ctx, 7, 8, epoch)
	require.Error(t, err, "masked inventory must not be manufactured")
	svc.observeNativeKey(ctx, account, key, "synthetic-complete-key-0001", "create")
	item, err := svc.NativeKeys.Find(ctx, 7, 8, epoch)
	require.NoError(t, err)
	require.True(t, item.MetadataReady)
	originalUntil := item.ValidUntil
	svc.observeNativeKey(ctx, account, key, "***", "list")
	item, err = svc.NativeKeys.Find(ctx, 7, 8, epoch)
	require.NoError(t, err)
	assert.Equal(t, originalUntil, item.ValidUntil, "masked lists do not extend full-read authorization freshness")
	svc.storeAPIKeyCache(apiKeyCacheID{ChannelID: 7, KeyID: 8}, apiKeyCacheEntry{Value: "synthetic-complete-key-0001", ExpiresAt: time.Now().Add(time.Minute), ChannelEpoch: svc.apiKeyEpoch(7).Load()})
	svc.observeNativeKey(ctx, account, &connector.APIKey{ID: 8}, "synthetic-complete-key-0001", "reveal")
	item, err = svc.NativeKeys.Find(ctx, 7, 8, epoch)
	require.NoError(t, err)
	assert.True(t, item.MetadataReady)
	assert.Equal(t, 2.0, item.Ratio)
	svc.InvalidateAPIKey(7, 8)
	candidates, err := svc.NativeKeys.Candidates(ctx, epoch)
	require.NoError(t, err)
	assert.Empty(t, candidates)
	account.Username = "different account"
	svc.observeNativeKey(ctx, account, key, "***", "list")
	candidates, err = svc.NativeKeys.Candidates(ctx, epoch)
	require.NoError(t, err)
	assert.Empty(t, candidates)

	t.Run("masked list then first reveal keeps metadata", func(t *testing.T) {
		key.ID = 9
		svc.observeNativeKey(ctx, account, key, "***", "list")
		_, err := svc.NativeKeys.Find(ctx, 7, 9, epoch)
		require.Error(t, err)
		svc.storeAPIKeyCache(apiKeyCacheID{ChannelID: 7, KeyID: 9}, apiKeyCacheEntry{Value: "synthetic-complete-key-0002", ExpiresAt: time.Now().Add(time.Minute), ChannelEpoch: svc.apiKeyEpoch(7).Load()})
		svc.observeNativeKey(ctx, account, &connector.APIKey{ID: 9}, "synthetic-complete-key-0002", "reveal")
		item, err := svc.NativeKeys.Find(ctx, 7, 9, epoch)
		require.NoError(t, err)
		assert.True(t, item.MetadataReady)
		assert.Equal(t, "default", item.GroupName)
		assert.Equal(t, 2.0, item.Ratio)
		svc.InvalidateAPIKey(7, 9)
		_, present := svc.nativeKeyMetadata.Load(apiKeyCacheID{ChannelID: 7, KeyID: 9})
		assert.False(t, present)
	})
}

func (p *recordingEventPublisher) Publish(_ context.Context, event eventbus.Event) error {
	p.events = append(p.events, event)
	return nil
}

type fakeHTTPConfigConnector struct {
	cfg connector.HTTPConfig
}

func (f *fakeHTTPConfigConnector) SetHTTPConfig(cfg connector.HTTPConfig) {
	f.cfg = cfg
}

func testService(t *testing.T) (*Service, *crypto.Cipher) {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "test.db"),
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("auto migrate: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("get sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	cipher, err := crypto.NewCipher("12345678901234567890123456789012")
	if err != nil {
		t.Fatalf("new cipher: %v", err)
	}
	svc := NewService(
		storage.NewChannels(db),
		storage.NewAuthSessions(db),
		storage.NewCaptchas(db),
		storage.NewRates(db),
		storage.NewMonitorLogs(db),
		cipher,
	)
	return svc, cipher
}

func TestResolveAppliesProxyOnlyWhenEnabled(t *testing.T) {
	svc, cipher := testService(t)
	svc.UpdateProxyConfig(config.ProxyConfig{
		Enabled:  true,
		Protocol: "socks5",
		Host:     "127.0.0.1",
		Port:     1080,
		Username: "u",
		Password: "p",
	})

	enc, err := cipher.Encrypt("secret")
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	withProxy := &storage.Channel{
		ID:             1,
		Name:           "with-proxy",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        "https://example.com",
		Username:       "u",
		PasswordCipher: enc,
		ProxyEnabled:   true,
	}
	resolved, err := svc.Resolve(context.Background(), withProxy)
	if err != nil {
		t.Fatalf("resolve with proxy: %v", err)
	}
	if resolved.ProxyURL != "socks5://u:p@127.0.0.1:1080" {
		t.Fatalf("proxy url = %q", resolved.ProxyURL)
	}

	withoutProxy := *withProxy
	withoutProxy.ProxyEnabled = false
	resolved, err = svc.Resolve(context.Background(), &withoutProxy)
	if err != nil {
		t.Fatalf("resolve without proxy: %v", err)
	}
	if resolved.ProxyURL != "" {
		t.Fatalf("proxy url = %q, want empty", resolved.ProxyURL)
	}
}

func TestTurnstilePageURLUsesRenderedLoginPage(t *testing.T) {
	tests := []struct {
		channel *storage.Channel
		want    string
	}{
		{channel: &storage.Channel{Type: storage.ChannelTypeSub2API, SiteURL: "https://sub.example/"}, want: "https://sub.example/auth/login"},
		{channel: &storage.Channel{Type: storage.ChannelTypeNewAPI, SiteURL: "https://new.example/"}, want: "https://new.example/login"},
	}
	for _, tt := range tests {
		if got := turnstilePageURL(tt.channel); got != tt.want {
			t.Errorf("turnstilePageURL(%q) = %q, want %q", tt.channel.Type, got, tt.want)
		}
	}
}

func TestResolveSkipsProxyWhenGlobalProxyDisabled(t *testing.T) {
	svc, cipher := testService(t)
	svc.UpdateProxyConfig(config.ProxyConfig{
		Protocol: "socks5",
		Host:     "127.0.0.1",
		Port:     1080,
	})
	enc, err := cipher.Encrypt("secret")
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	resolved, err := svc.Resolve(context.Background(), &storage.Channel{
		ID:             1,
		Name:           "with-proxy",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        "https://example.com",
		Username:       "u",
		PasswordCipher: enc,
		ProxyEnabled:   true,
	})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if resolved.ProxyURL != "" {
		t.Fatalf("proxy url = %q, want empty", resolved.ProxyURL)
	}
}

func TestApplyHTTPConfigUsesUpstreamConfig(t *testing.T) {
	svc, _ := testService(t)
	svc.UpdateUpstreamConfig(config.UpstreamConfig{
		TimeoutSeconds: 45,
		UserAgent:      "custom-agent",
	})

	conn := &fakeHTTPConfigConnector{}
	svc.ApplyHTTPConfig(conn)

	if conn.cfg.Timeout != 45*time.Second {
		t.Fatalf("timeout = %s", conn.cfg.Timeout)
	}
	if conn.cfg.UserAgent != "custom-agent" {
		t.Fatalf("user agent = %q", conn.cfg.UserAgent)
	}
}

func TestApplyHTTPConfigUsesDefaults(t *testing.T) {
	svc, _ := testService(t)
	conn := &fakeHTTPConfigConnector{}
	svc.ApplyHTTPConfig(conn)

	if conn.cfg.Timeout != time.Duration(config.DefaultUpstreamTimeoutSeconds)*time.Second {
		t.Fatalf("timeout = %s", conn.cfg.Timeout)
	}
	if conn.cfg.UserAgent != config.DefaultUpstreamUserAgent {
		t.Fatalf("user agent = %q", conn.cfg.UserAgent)
	}
}

func TestUpdatePublishesRechargeMultiplierChangeOnlyWhenEffectiveValueChanges(t *testing.T) {
	svc, cipher := testService(t)
	encrypted, err := cipher.Encrypt("secret")
	if err != nil {
		t.Fatal(err)
	}
	channel := &storage.Channel{
		Name: "upstream", Type: storage.ChannelTypeNewAPI, SiteURL: "https://example.com",
		Username: "user", PasswordCipher: encrypted, CredentialMode: storage.CredentialModePassword,
		MonitorEnabled: true, RechargeMultiplierMode: connector.RechargeMultiplierModeDivide,
	}
	if err := svc.Channels.Create(channel); err != nil {
		t.Fatal(err)
	}
	publisher := &recordingEventPublisher{}
	svc.SetEventPublisher(publisher)

	multiplier := 0.8
	mode := connector.RechargeMultiplierModeMultiply
	if _, err := svc.Update(channel.ID, UpdateInput{
		RechargeMultiplier: &multiplier, RechargeMultiplierMode: &mode,
	}); err != nil {
		t.Fatal(err)
	}
	if len(publisher.events) != 2 || publisher.events[0].Type != "channel.updated" ||
		publisher.events[1].Type != "channel.recharge_multiplier_changed" {
		t.Fatalf("events = %#v", publisher.events)
	}
	if publisher.events[1].Data["channel_id"] != channel.ID ||
		publisher.events[1].Data["mode"] != connector.RechargeMultiplierModeMultiply {
		t.Fatalf("recharge event = %#v", publisher.events[1])
	}

	publisher.events = nil
	name := "renamed"
	if _, err := svc.Update(channel.ID, UpdateInput{Name: &name}); err != nil {
		t.Fatal(err)
	}
	if len(publisher.events) != 1 || publisher.events[0].Type != "channel.updated" {
		t.Fatalf("unchanged recharge events = %#v", publisher.events)
	}
}

func TestBuildSessionFromSub2APITokenCredentialIncludesRefreshToken(t *testing.T) {
	svc, cipher := testService(t)
	enc, err := cipher.Encrypt(`{"access_token":"access","refresh_token":"refresh"}`)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}

	session, err := svc.buildSessionFromToken(&storage.Channel{
		Type:           storage.ChannelTypeSub2API,
		PasswordCipher: enc,
	})
	if err != nil {
		t.Fatalf("buildSessionFromToken: %v", err)
	}
	if session.AccessToken != "access" {
		t.Fatalf("access token = %q, want access", session.AccessToken)
	}
	if session.RefreshToken != "refresh" {
		t.Fatalf("refresh token = %q, want refresh", session.RefreshToken)
	}
}

func TestPersistSessionStoresRefreshToken(t *testing.T) {
	svc, _ := testService(t)
	session := &connector.AuthSession{
		AccessToken:  "access",
		RefreshToken: "refresh",
		UserAgent:    "solver-agent",
		ExpiresAt:    time.Now().Add(time.Hour),
	}
	if err := svc.persistSession(7, session); err != nil {
		t.Fatalf("persistSession: %v", err)
	}

	saved, err := svc.AuthSessions.FindByChannel(7)
	if err != nil {
		t.Fatalf("FindByChannel: %v", err)
	}
	if saved == nil {
		t.Fatal("saved session is nil")
	}
	if saved.RefreshTokenCipher == "" {
		t.Fatal("refresh token cipher is empty")
	}

	decrypted, err := svc.decryptSession(saved)
	if err != nil {
		t.Fatalf("decryptSession: %v", err)
	}
	if decrypted.RefreshToken != "refresh" {
		t.Fatalf("refresh token = %q, want refresh", decrypted.RefreshToken)
	}
	if decrypted.UserAgent != "solver-agent" {
		t.Fatalf("user agent = %q, want solver-agent", decrypted.UserAgent)
	}
}

func TestPersistTokenCredentialStoresSub2APIRefreshToken(t *testing.T) {
	svc, cipher := testService(t)
	oldCred, err := cipher.Encrypt(`{"access_token":"old","refresh_token":"old-refresh"}`)
	if err != nil {
		t.Fatalf("encrypt old credential: %v", err)
	}
	ch := &storage.Channel{
		Name:               "sub",
		Type:               storage.ChannelTypeSub2API,
		SiteURL:            "https://example.com",
		Username:           "u",
		PasswordCipher:     oldCred,
		CredentialMode:     storage.CredentialModeToken,
		MonitorEnabled:     true,
		ProbeIdentityEpoch: 6,
	}
	if err := svc.Channels.Create(ch); err != nil {
		t.Fatalf("create channel: %v", err)
	}
	probeIdentity := storage.ProbeAccountVersion(ch)

	err = svc.persistTokenCredential(ch, &connector.AuthSession{
		AccessToken:  "new",
		RefreshToken: "new-refresh",
	})
	if err != nil {
		t.Fatalf("persistTokenCredential: %v", err)
	}

	updated, err := svc.Channels.FindByID(ch.ID)
	if err != nil {
		t.Fatalf("FindByID: %v", err)
	}
	assert.EqualValues(t, 6, updated.ProbeIdentityEpoch)
	assert.Equal(t, probeIdentity, storage.ProbeAccountVersion(updated), "automatic token refresh keeps the supplier identity")
	raw, err := cipher.Decrypt(updated.PasswordCipher)
	if err != nil {
		t.Fatalf("decrypt credential: %v", err)
	}
	var cred Sub2APITokenCredential
	if err := json.Unmarshal([]byte(raw), &cred); err != nil {
		t.Fatalf("unmarshal credential: %v", err)
	}
	if cred.AccessToken != "new" {
		t.Fatalf("access token = %q, want new", cred.AccessToken)
	}
	if cred.RefreshToken != "new-refresh" {
		t.Fatalf("refresh token = %q, want new-refresh", cred.RefreshToken)
	}
}

func TestStaleTokenRefreshCannotUndoManualIdentityChange(t *testing.T) {
	for _, action := range []string{"replace", "clear"} {
		t.Run(action, func(t *testing.T) {
			svc, _ := testService(t)
			account, err := svc.Create(CreateInput{
				Name: "refresh-account", Type: storage.ChannelTypeSub2API, SiteURL: "https://refresh.example.test",
				Username: "same-account", CredentialMode: storage.CredentialModeToken,
				TokenCredential: `{"access_token":"original","refresh_token":"original-refresh"}`,
			})
			require.NoError(t, err)
			staleRefreshIdentity := *account
			if action == "replace" {
				credential := `{"access_token":"manual-replacement","refresh_token":"manual-refresh"}`
				account, err = svc.Update(account.ID, UpdateInput{TokenCredential: &credential})
			} else {
				account, err = svc.ClearLoginInfo(account.ID)
			}
			require.NoError(t, err)
			assert.EqualValues(t, 1, account.ProbeIdentityEpoch)
			cipherAfterManualEdit := account.PasswordCipher
			err = svc.persistTokenCredential(&staleRefreshIdentity, &connector.AuthSession{AccessToken: "stale-refreshed", RefreshToken: "stale-refresh"})
			require.Error(t, err)
			stored, err := svc.Channels.FindByID(account.ID)
			require.NoError(t, err)
			assert.Equal(t, cipherAfterManualEdit, stored.PasswordCipher)
			assert.Equal(t, account.ProbeIdentityEpoch, stored.ProbeIdentityEpoch)
			assert.Equal(t, storage.ProbeAccountVersion(account), storage.ProbeAccountVersion(stored))
		})
	}
}

func TestClearLoginInfoClearsTokenCredentialAndSession(t *testing.T) {
	svc, cipher := testService(t)
	enc, err := cipher.Encrypt(`{"cookie":"session=abc","user_id":"1"}`)
	if err != nil {
		t.Fatalf("encrypt credential: %v", err)
	}
	ch := &storage.Channel{
		Name:           "newapi-token",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        "https://example.com",
		Username:       "memo",
		PasswordCipher: enc,
		CredentialMode: storage.CredentialModeToken,
		MonitorEnabled: true,
		LastError:      "old error",
	}
	if err := svc.Channels.Create(ch); err != nil {
		t.Fatalf("create channel: %v", err)
	}
	if err := svc.persistSession(ch.ID, &connector.AuthSession{
		AccessToken:  "access",
		RefreshToken: "refresh",
		Cookie:       "session=abc",
		ExpiresAt:    time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("persistSession: %v", err)
	}

	updated, err := svc.ClearLoginInfo(ch.ID)
	if err != nil {
		t.Fatalf("ClearLoginInfo: %v", err)
	}
	assert.Equal(t, ch.ProbeIdentityEpoch+1, updated.ProbeIdentityEpoch)
	if updated.PasswordCipher != "" {
		t.Fatalf("password cipher = %q, want empty", updated.PasswordCipher)
	}
	if updated.LastError != "" {
		t.Fatalf("last error = %q, want empty", updated.LastError)
	}
	saved, err := svc.AuthSessions.FindByChannel(ch.ID)
	if err != nil {
		t.Fatalf("FindByChannel: %v", err)
	}
	if saved != nil {
		t.Fatalf("auth session = %#v, want nil", saved)
	}
	if _, err := svc.buildSessionFromToken(updated); err == nil {
		t.Fatal("buildSessionFromToken after clear succeeded, want error")
	}
}

func TestClearLoginInfoKeepsPasswordCredential(t *testing.T) {
	svc, cipher := testService(t)
	enc, err := cipher.Encrypt("password")
	if err != nil {
		t.Fatalf("encrypt password: %v", err)
	}
	ch := &storage.Channel{
		Name:           "password-channel",
		Type:           storage.ChannelTypeSub2API,
		SiteURL:        "https://example.com",
		Username:       "u",
		PasswordCipher: enc,
		CredentialMode: storage.CredentialModePassword,
		MonitorEnabled: true,
		LastError:      "old error",
	}
	if err := svc.Channels.Create(ch); err != nil {
		t.Fatalf("create channel: %v", err)
	}
	if err := svc.persistSession(ch.ID, &connector.AuthSession{
		AccessToken:  "access",
		RefreshToken: "refresh",
		ExpiresAt:    time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("persistSession: %v", err)
	}

	updated, err := svc.ClearLoginInfo(ch.ID)
	if err != nil {
		t.Fatalf("ClearLoginInfo: %v", err)
	}
	assert.Equal(t, ch.ProbeIdentityEpoch+1, updated.ProbeIdentityEpoch)
	if updated.PasswordCipher != enc {
		t.Fatal("password credential was cleared in password mode")
	}
	saved, err := svc.AuthSessions.FindByChannel(ch.ID)
	if err != nil {
		t.Fatalf("FindByChannel: %v", err)
	}
	if saved != nil {
		t.Fatalf("auth session = %#v, want nil", saved)
	}
}

func TestEnsureSessionDoesNotReloginAfterCallerTimeout(t *testing.T) {
	svc, cipher := testService(t)
	var loginCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/auth/me":
			<-r.Context().Done()
		case "/api/v1/auth/login":
			loginCalls.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	enc, err := cipher.Encrypt("password")
	if err != nil {
		t.Fatal(err)
	}
	ch := &storage.Channel{
		Name: "timeout", Type: storage.ChannelTypeSub2API, SiteURL: server.URL,
		Username: "user", PasswordCipher: enc, CredentialMode: storage.CredentialModePassword,
		MonitorEnabled: true, LastError: "existing error",
	}
	if err := svc.Channels.Create(ch); err != nil {
		t.Fatal(err)
	}
	if err := svc.persistSession(ch.ID, &connector.AuthSession{
		AccessToken: "access", ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	resolved, err := svc.Resolve(context.Background(), ch)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err = svc.EnsureSession(ctx, ch, resolved, sub2api.New())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("EnsureSession error = %v, want deadline exceeded", err)
	}
	if loginCalls.Load() != 0 {
		t.Fatalf("login calls = %d, want 0", loginCalls.Load())
	}
	logs, err := svc.MonitorLogs.List(ch.ID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 0 {
		t.Fatalf("monitor logs = %#v, want none", logs)
	}
	updated, err := svc.Channels.FindByID(ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.LastError != "existing error" {
		t.Fatalf("last error = %q, want unchanged", updated.LastError)
	}
}

func TestEnsureSessionCoalescesConcurrentLogin(t *testing.T) {
	svc, cipher := testService(t)
	var loginCalls atomic.Int32
	var checkCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/auth/login":
			loginCalls.Add(1)
			time.Sleep(30 * time.Millisecond)
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"access","expires_in":3600}}`))
		case "/api/v1/auth/me":
			checkCalls.Add(1)
			_, _ = w.Write([]byte(`{"code":0,"data":{}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	enc, err := cipher.Encrypt("password")
	if err != nil {
		t.Fatal(err)
	}
	ch := &storage.Channel{
		Name: "concurrent", Type: storage.ChannelTypeSub2API, SiteURL: server.URL,
		Username: "user", PasswordCipher: enc, CredentialMode: storage.CredentialModePassword,
		MonitorEnabled: true,
	}
	if err := svc.Channels.Create(ch); err != nil {
		t.Fatal(err)
	}
	resolved, err := svc.Resolve(context.Background(), ch)
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	errs := make(chan error, 2)
	var callers sync.WaitGroup
	callers.Add(2)
	for i := 0; i < 2; i++ {
		go func() {
			defer callers.Done()
			<-start
			_, err := svc.EnsureSession(context.Background(), ch, resolved, sub2api.New())
			errs <- err
		}()
	}
	close(start)
	callers.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("EnsureSession error: %v", err)
		}
	}
	if loginCalls.Load() != 1 {
		t.Fatalf("login calls = %d, want 1", loginCalls.Load())
	}
	if checkCalls.Load() != 1 {
		t.Fatalf("check calls = %d, want 1", checkCalls.Load())
	}
	logs, err := svc.MonitorLogs.List(ch.ID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 1 || !logs[0].Success || logs[0].Job != storage.MonitorJobLogin {
		t.Fatalf("monitor logs = %#v", logs)
	}
}

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/externalapi"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

const syntheticKey = "synthetic-supplier-value-for-tests"

func TestExternalKeyGrantRequiresGlobalAuthority(t *testing.T) {
	scopes := []string{" " + externalapi.ScopeChannelsKeysManage + " "}
	for _, test := range []struct {
		principal authz.Principal
		allowed   bool
	}{
		{authz.Principal{IsSuperAdmin: true}, true},
		{authz.Principal{AllChannels: true, Permissions: []string{authz.PermExternalClientsManage, authz.PermChannelsCredentialsWrite}}, true},
		{authz.Principal{AllChannels: true, Permissions: []string{authz.PermExternalClientsManage}}, false},
		{authz.Principal{ChannelIDs: []uint{7}, Permissions: []string{authz.PermExternalClientsManage, authz.PermChannelsCredentialsWrite}}, false},
	} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		authz.WithPrincipal(c, &test.principal)
		require.Equal(t, test.allowed, authorizeExternalKeyGrant(c, scopes))
	}
}

type externalKeySupplier struct {
	channelService
	items                            map[int64]connector.APIKey
	creates, deletes, reveals, reads int
	uncertain                        bool
	updates                          int
}

func (s *externalKeySupplier) ListAPIKeys(context.Context, uint, connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	s.reads++
	page := &connector.APIKeyPage{Page: 1, PageSize: 100, Pages: 1, Total: int64(len(s.items))}
	for _, item := range s.items {
		page.Items = append(page.Items, item)
	}
	return page, nil
}
func (s *externalKeySupplier) CreateAPIKey(_ context.Context, _ uint, req connector.APIKeyCreateRequest) (*connector.APIKey, error) {
	s.creates++
	if s.uncertain {
		return nil, errors.New("provider returned " + syntheticKey)
	}
	key := connector.APIKey{ID: int64(20 + s.creates), Name: req.Name, Status: "active", Key: syntheticKey}
	s.items[key.ID] = key
	return &key, nil
}
func (s *externalKeySupplier) UpdateAPIKey(_ context.Context, _ uint, id int64, req connector.APIKeyUpdateRequest) (*connector.APIKey, error) {
	s.updates++
	item := s.items[id]
	item.Status = *req.Status
	if !s.uncertain {
		s.items[id] = item
	}
	return &item, nil
}
func (s *externalKeySupplier) DeleteAPIKey(_ context.Context, _ uint, keyID int64) error {
	s.deletes++
	delete(s.items, keyID)
	return nil
}
func (s *externalKeySupplier) RevealAPIKey(context.Context, uint, int64) (string, error) {
	s.reveals++
	return syntheticKey, nil
}

func TestExternalKeyOperations(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openTestDB(t)
	require.True(t, db.Migrator().HasTable(&storage.ExternalKeyOperation{}))
	auth := externalapi.NewAuthenticator(storage.NewExternalAPIClients(db), externalapi.DefaultCatalog())
	mint := func(name string, scopes ...string) string {
		cred, err := auth.Create(externalapi.ClientInput{Name: name, Enabled: true, Scopes: scopes})
		require.NoError(t, err)
		return cred.APIKey
	}
	require.NotContains(t, externalapi.DefaultScopes(), externalapi.ScopeChannelsKeysManage)
	old := mint("legacy", externalapi.ScopeChannelsCredentialsRead, externalapi.ScopeChannelsCredentialsWrite)
	manager := mint("manager", externalapi.ScopeChannelsKeysManage)
	other := mint("other", externalapi.ScopeChannelsKeysManage)
	privileged := mint("privileged", externalapi.ScopeChannelsKeysManage, externalapi.ScopeChannelsCredentialsWrite)
	cipher, err := crypto.NewCipher("synthetic-external-key-test")
	require.NoError(t, err)
	require.NoError(t, db.Create(&storage.Channel{ID: 7, Name: "test", Type: storage.ChannelTypeNewAPI, SiteURL: "https://test.invalid"}).Error)
	supplier := &externalKeySupplier{items: map[int64]connector.APIKey{9: {ID: 9, Name: "old", Status: "active", Key: syntheticKey}}}
	router := gin.New()
	RegisterExternal(router, &Deps{DB: db, ChannelSvc: supplier, Cipher: cipher, ExternalAuth: auth})
	call := func(credential, method, path, body, idem string, want int) string {
		t.Helper()
		req := httptest.NewRequest(method, "/v1/channels/7/api-keys"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+credential)
		req.Header.Set("Idempotency-Key", idem)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		require.Equal(t, want, rec.Code, rec.Body.String())
		require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
		if path != "/9/reveal" || want != 200 {
			require.NotContains(t, rec.Body.String(), syntheticKey)
		}
		return rec.Body.String()
	}
	prepare := func(credential, body, idem string) (string, string) {
		t.Helper()
		reply := call(credential, "POST", "/prepare", body, idem, 200)
		var envelope struct {
			Data struct {
				ID string `json:"operation_id"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal([]byte(reply), &envelope))
		require.Len(t, envelope.Data.ID, 36)
		return envelope.Data.ID, strings.TrimSuffix(body, "}") + `,"operation_id":"` + envelope.Data.ID + `","confirm":true}`
	}
	const rotate = `{"action":"rotate","key_id":9,"create":{"name":"replacement","remain_quota":5}}`
	const remove = `{"action":"delete","key_id":9}`
	const reveal = `{"action":"reveal","key_id":9}`
	call(old, "POST", "/prepare", rotate, "legacy", 403)
	call(old, "POST", "", `{"name":"no-bypass"}`, "legacy-create", 403)
	call(old, "DELETE", "/9", "", "legacy-delete", 403)
	call(old, "PUT", "/9", "{}", "legacy-update", 403)
	call(old, "POST", "/9/reveal", "{}", "legacy-reveal", 403)
	call(manager, "POST", "/prepare", reveal, "not-allowed", 403)
	call(manager, "POST", "/prepare", rotate, "", 400)
	call(manager, "POST", "/9/rotate", rotate, "no-confirm", 400)
	call(manager, "POST", "/prepare", `{"action":"create","create":{"name":"x","quota":1}}`, "wrong-provider", 400)
	call(manager, "POST", "/prepare", `{"action":"create","create":{"name":"x","remain_quota":1,"custom_key":"forbidden"}}`, "custom", 400)
	require.Zero(t, supplier.reads)
	call(old, "GET", "", "", "", 200)
	op, body := prepare(manager, rotate, "prepare-rotate")
	call(other, "GET", "/operations/"+op, "", "", 404)
	call(other, "POST", "/9/rotate", body, "other", 404)
	call(manager, "POST", "/9/rotate", strings.Replace(body, "replacement", "changed", 1), "changed", 409)
	call(manager, "POST", "/8/rotate", body, "wrong-id", 409)
	require.Zero(t, supplier.creates)
	first := call(manager, "POST", "/9/rotate", body, "rotate", 200)
	require.Contains(t, first, "replacement_created")
	require.Contains(t, first, `"result_key_id":21`)
	require.Equal(t, first, call(manager, "POST", "/9/rotate", body, "rotate", 200))
	call(manager, "POST", "/9/rotate", body, "rotate-again", 409)
	require.Equal(t, 1, supplier.creates)
	require.Zero(t, supplier.deletes)
	require.Contains(t, supplier.items, int64(9))
	require.Contains(t, call(manager, "GET", "/operations/"+op, "", "", 200), "replacement_created")
	call(manager, "POST", "/prepare", rotate, "duplicate-name", 409)
	_, show := prepare(privileged, reveal, "prepare-reveal")
	require.Contains(t, call(privileged, "POST", "/9/reveal", show, "show", 200), syntheticKey)
	require.Contains(t, call(privileged, "POST", "/9/reveal", show, "show", 409), "key_already_revealed")
	require.Equal(t, 1, supplier.reveals)
	call(manager, "POST", "/prepare", `{"action":"update","key_id":9,"update":{"name":"partial"}}`, "partial-update", 400)
	call(manager, "POST", "/prepare", `{"action":"update","key_id":9,"update":{"name":"mixed","status":"disabled"}}`, "mixed-update", 400)
	const disable = `{"action":"update","key_id":9,"update":{"status":"disabled"}}`
	supplier.uncertain = true
	lostID, ignored := prepare(manager, disable, "prepare-ignored")
	call(manager, "PUT", "/9", ignored, "ignored", 502)
	call(manager, "PUT", "/9", ignored, "ignored", 502)
	require.Equal(t, 1, supplier.updates)
	require.Contains(t, call(manager, "GET", "/operations/"+lostID, "", "", 200), `"state":"unknown"`)
	supplier.uncertain = false
	_, checked := prepare(manager, disable, "prepare-disable")
	call(manager, "PUT", "/9", checked, "disabled", 200)
	require.Equal(t, "disabled", supplier.items[9].Status)
	require.Equal(t, 2, supplier.updates)
	_, removeBody := prepare(manager, remove, "prepare-delete")
	binding := storage.DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: 3, UpstreamChannelID: 7, UpstreamKeyID: 9}
	require.NoError(t, db.Create(&binding).Error)
	require.Contains(t, call(manager, "DELETE", "/9", removeBody, "bound", 409), "key_in_use")
	require.NoError(t, db.Delete(&binding).Error)
	plan := storage.HealthProbePlan{UpstreamChannelID: 7, UpstreamKeyID: 9}
	require.NoError(t, db.Create(&plan).Error)
	require.Contains(t, call(manager, "DELETE", "/9", removeBody, "probe", 409), "key_in_use")
	require.NoError(t, db.Delete(&plan).Error)
	key := supplier.items[9]
	key.Quota = 20
	supplier.items[9] = key
	call(manager, "DELETE", "/9", removeBody, "changed-quota", 409)
	key.Quota = 0
	key.Key = "synthetic-changed-identity"
	supplier.items[9] = key
	call(manager, "DELETE", "/9", removeBody, "changed-key", 409)
	require.Zero(t, supplier.deletes)
	expired, expiredBody := prepare(manager, remove, "prepare-expired")
	require.NoError(t, db.Model(&storage.ExternalKeyOperation{}).Where("id = ?", expired).Update("expires_at", time.Now().Add(-time.Minute)).Error)
	call(manager, "DELETE", "/9", expiredBody, "expired", 409)
	_, removeBody = prepare(manager, remove, "prepare-retire")
	call(manager, "DELETE", "/9", removeBody, "retire", 200)
	call(manager, "DELETE", "/9", removeBody, "retire", 200)
	require.Equal(t, 1, supplier.deletes)
	const create = `{"action":"create","create":{"name":"new","remain_quota":100}}`
	_, createBody := prepare(manager, create, "prepare-create")
	call(manager, "POST", "", createBody, "create", 200)
	supplier.uncertain = true
	unknown, uncertainBody := prepare(manager, strings.Replace(create, "new", "uncertain", 1), "prepare-uncertain")
	call(manager, "POST", "", uncertainBody, "uncertain", 502)
	call(manager, "POST", "", uncertainBody, "uncertain", 502)
	call(manager, "POST", "", uncertainBody, "uncertain-new-idem", 409)
	require.Equal(t, 3, supplier.creates)
	require.Contains(t, call(manager, "GET", "/operations/"+unknown, "", "", 200), `"state":"unknown"`)
	var rows []storage.ExternalAPIIdempotencyRecord
	require.NoError(t, db.Find(&rows).Error)
	for _, row := range rows {
		require.NotContains(t, row.ResponseBody, syntheticKey)
	}
	// A pre-upgrade record must be non-replayable even before the next startup scrub.
	require.NoError(t, db.Model(&storage.ExternalAPIIdempotencyRecord{}).Where("path = ?", "/v1/channels/7/api-keys/9/reveal").Update("response_body", `{"data":{"key":"`+syntheticKey+`"}}`).Error)
	require.Contains(t, call(privileged, "POST", "/9/reveal", show, "show", 409), "key_response_unavailable")
	require.NoError(t, storage.RedactLegacyExternalKeyResponses(db))
	require.NoError(t, storage.RedactLegacyExternalKeyResponses(db))
	require.Contains(t, call(privileged, "POST", "/9/reveal", show, "show", 409), "legacy_key_response_removed")
	require.Equal(t, first, call(manager, "POST", "/9/rotate", body, "rotate", 200))
	require.Equal(t, 1, supplier.reveals)
}

func TestExternalKeyEditVerifiesSettings(t *testing.T) {
	var cmd externalKeyCommand
	require.NoError(t, json.Unmarshal([]byte(`{"action":"update","key_id":9,"update":{"name":"renamed","group":"paid","remain_quota":7,"unlimited_quota":false,"expired_time":-1,"model_limits_enabled":true,"model_limits":"text","allow_ips":"127.0.0.1","cross_group_retry":false}}`), &cmd))
	require.True(t, validExternalKeyCommand(cmd, storage.ChannelTypeNewAPI))
	original := connector.APIKey{ID: 9, Name: "old"}
	got := connector.APIKey{ID: 9, Name: "renamed", Group: "paid", Quota: 7, ExpiredTime: -1, ModelLimitsEnabled: true, ModelLimits: "text", AllowIPs: "127.0.0.1"}
	require.True(t, matchesKeyEdit(cmd.Update, &original, &got))
	got.AllowIPs = ""
	require.False(t, matchesKeyEdit(cmd.Update, &original, &got))
	cmd.Update = &connector.APIKeyUpdateRequest{IPWhitelist: []string{}, IPBlacklist: []string{}}
	require.True(t, validExternalKeyCommand(cmd, storage.ChannelTypeSub2API))
	preview, err := json.Marshal(cmd)
	require.NoError(t, err)
	require.Contains(t, string(preview), `"ip_whitelist":[]`)
	require.Contains(t, string(preview), `"ip_blacklist":[]`)
	got.IPWhitelist = []string{"127.0.0.1"}
	require.False(t, matchesKeyEdit(cmd.Update, &original, &got))
}

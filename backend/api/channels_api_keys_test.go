package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type apiKeyChannelServiceStub struct {
	*channel.Service
	list        func(context.Context, uint, connector.APIKeyQuery) (*connector.APIKeyPage, error)
	page        *connector.APIKeyPage
	groups      []connector.APIKeyGroup
	created     *connector.APIKey
	updated     *connector.APIKey
	found       *connector.APIKey
	revealed    string
	lastQuery   connector.APIKeyQuery
	updateCalls int
	deleteCalls int
	lastUpdate  connector.APIKeyUpdateRequest
}

func (s *apiKeyChannelServiceStub) GetRechargeInfo(ctx context.Context, channelID uint) (*connector.RechargeInfo, error) {
	return nil, nil
}

func (s *apiKeyChannelServiceStub) CreateRecharge(ctx context.Context, channelID uint, req connector.RechargeRequest) (*connector.RechargeLaunch, error) {
	return nil, nil
}

func (s *apiKeyChannelServiceStub) GetSubscriptionInfo(ctx context.Context, channelID uint) (*connector.SubscriptionInfo, error) {
	return nil, nil
}

func (s *apiKeyChannelServiceStub) CreateSubscription(ctx context.Context, channelID uint, req connector.SubscriptionRequest) (*connector.SubscriptionLaunch, error) {
	return nil, nil
}

func (s *apiKeyChannelServiceStub) GetSubscriptionUsage(ctx context.Context, channelID uint) (*connector.SubscriptionUsageInfo, error) {
	return nil, nil
}

func (s *apiKeyChannelServiceStub) ListAPIKeys(ctx context.Context, channelID uint, query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	s.lastQuery = query
	if s.list != nil {
		return s.list(ctx, channelID, query)
	}
	return s.page, nil
}

func (s *apiKeyChannelServiceStub) FindAPIKey(ctx context.Context, channelID uint, keyID int64) (*connector.APIKey, error) {
	return s.found, nil
}

func (s *apiKeyChannelServiceStub) ListAPIKeyGroups(ctx context.Context, channelID uint) ([]connector.APIKeyGroup, error) {
	return s.groups, nil
}

func (s *apiKeyChannelServiceStub) CreateAPIKey(ctx context.Context, channelID uint, req connector.APIKeyCreateRequest) (*connector.APIKey, error) {
	return s.created, nil
}

func (s *apiKeyChannelServiceStub) UpdateAPIKey(ctx context.Context, channelID uint, keyID int64, req connector.APIKeyUpdateRequest) (*connector.APIKey, error) {
	s.updateCalls++
	s.lastUpdate = req
	return s.updated, nil
}

func (s *apiKeyChannelServiceStub) DeleteAPIKey(ctx context.Context, channelID uint, keyID int64) error {
	s.deleteCalls++
	return nil
}

func (s *apiKeyChannelServiceStub) RevealAPIKey(ctx context.Context, channelID uint, keyID int64) (string, error) {
	return s.revealed, nil
}

type bindingDownstreamServiceStub struct {
	downstreamService
	key connector.APIKey
}

type orphanBindingDownstreamStub struct {
	downstreamService
	listCalls   int
	deleteCalls int
	version     string
	deleteErr   error
}

func (s *orphanBindingDownstreamStub) NativeDataEnabled() bool { return true }
func (s *orphanBindingDownstreamStub) ListChannels(context.Context) ([]downstream.RemoteChannel, error) {
	return []downstream.RemoteChannel{{ID: 10}}, nil
}
func (s *orphanBindingDownstreamStub) ListOrphanBindings(context.Context) ([]downstream.OrphanBinding, error) {
	s.listCalls++
	return []downstream.OrphanBinding{{DownstreamKeyBinding: storage.DownstreamKeyBinding{DownstreamChannelID: 20}, CleanupVersion: "reviewed-version"}}, nil
}
func (s *orphanBindingDownstreamStub) UnbindChannelWithVersion(_ context.Context, _ int64, version, _ string) (*downstream.BindingCleanupResult, error) {
	s.deleteCalls++
	s.version = version
	return &downstream.BindingCleanupResult{Deleted: true, OrphanCleanup: true}, s.deleteErr
}

func TestOrphanBindingRoutesRequireFullScopeAndReviewedVersion(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, scenario := range []struct {
		name        string
		method      string
		path        string
		body        string
		full        bool
		manage      bool
		read        bool
		verified    bool
		conflict    bool
		status      int
		listCalls   int
		deleteCalls int
	}{
		{name: "full inventory", method: http.MethodGet, path: "/api/downstream/channels?include_orphans=true", full: true, manage: true, read: true, status: 200, listCalls: 1},
		{name: "partial inventory hides orphans", method: http.MethodGet, path: "/api/downstream/channels?include_orphans=true", manage: true, read: true, status: 200},
		{name: "no binding permission hides orphans", method: http.MethodGet, path: "/api/downstream/channels?include_orphans=true", full: true, read: true, status: 200},
		{name: "no channel read", method: http.MethodGet, path: "/api/downstream/channels?include_orphans=true", full: true, manage: true, status: 403},
		{name: "default retains array", method: http.MethodGet, path: "/api/downstream/channels", full: true, manage: true, read: true, status: 200},
		{name: "cleanup", method: http.MethodDelete, path: "/api/downstream/channels/20/binding", body: `{"expected_version":"reviewed-version"}`, full: true, manage: true, read: true, verified: true, status: 200, deleteCalls: 1},
		{name: "partial cleanup denied", method: http.MethodDelete, path: "/api/downstream/channels/20/binding", body: `{"expected_version":"reviewed-version"}`, manage: true, read: true, verified: true, status: 403},
		{name: "unverified cleanup denied", method: http.MethodDelete, path: "/api/downstream/channels/20/binding", body: `{"expected_version":"reviewed-version"}`, full: true, manage: true, read: true, status: 403},
		{name: "unknown payload denied", method: http.MethodDelete, path: "/api/downstream/channels/20/binding", body: `{"expected_version":"reviewed-version","delete_supplier_key":true}`, full: true, manage: true, read: true, verified: true, status: 400},
		{name: "changed binding conflicts", method: http.MethodDelete, path: "/api/downstream/channels/20/binding", body: `{"expected_version":"reviewed-version"}`, full: true, manage: true, read: true, verified: true, conflict: true, status: 409, deleteCalls: 1},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			stub := &orphanBindingDownstreamStub{}
			if scenario.conflict {
				stub.deleteErr = storage.ErrKeyBindingChanged
			}
			p := &authz.Principal{NativeProvider: "newapi", AllChannels: scenario.full, NewAPIChannelRead: scenario.read, NativeVerified: scenario.verified, NewAPIChannelIDs: []int{10}}
			if scenario.manage {
				p.Permissions = []string{authz.PermBindingsManage}
			}
			router := gin.New()
			router.Use(func(c *gin.Context) { authz.WithPrincipal(c, p); c.Next() }, nativeScopeGuard())
			registerDownstream(router.Group("/api"), &Deps{DownstreamSvc: stub})
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(scenario.method, scenario.path, strings.NewReader(scenario.body))
			req.Header.Set("Content-Type", "application/json")
			router.ServeHTTP(rec, req)
			require.Equal(t, scenario.status, rec.Code, rec.Body.String())
			require.Equal(t, scenario.listCalls, stub.listCalls)
			require.Equal(t, scenario.deleteCalls, stub.deleteCalls)
			if scenario.deleteCalls > 0 {
				require.Equal(t, "reviewed-version", stub.version)
			}
			if scenario.method == http.MethodGet && scenario.status == 200 {
				if scenario.listCalls == 1 {
					require.Contains(t, rec.Body.String(), `"orphan_bindings"`)
				} else {
					require.NotContains(t, rec.Body.String(), `"orphan_bindings"`)
				}
				if !strings.Contains(scenario.path, "?") {
					require.Contains(t, rec.Body.String(), `"data":[`)
				}
			}
		})
	}
}

func (s *bindingDownstreamServiceStub) BindChannel(_ context.Context, downstreamChannelID int64, downstreamChannelName string, upstream storage.Channel, key connector.APIKey, plaintext string) (*storage.DownstreamKeyBinding, error) {
	s.key = key
	return &storage.DownstreamKeyBinding{
		DownstreamChannelID: downstreamChannelID, DownstreamChannelName: downstreamChannelName,
		UpstreamChannelID: upstream.ID, UpstreamKeyID: key.ID, UpstreamKeyName: key.Name,
		UpstreamKeyStatus: key.Status, UpstreamGroupID: key.GroupID, UpstreamKeyGroup: key.GroupName,
		UpstreamRatio: key.GroupRatio,
	}, nil
}

func TestDownstreamBindingUsesAuthoritativeKeyMetadata(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	if err := channels.Create(&storage.Channel{
		Name: "upstream", Type: storage.ChannelTypeSub2API, SiteURL: "https://example.com",
		Username: "u", PasswordCipher: "x", MonitorEnabled: true,
	}); err != nil {
		t.Fatalf("create channel: %v", err)
	}
	groupID := int64(9)
	channelStub := &apiKeyChannelServiceStub{
		found:    &connector.APIKey{ID: 77, Name: "authoritative", Status: "active", GroupID: &groupID, GroupName: "current", GroupRatio: 0.3},
		revealed: "sk-real",
	}
	downstreamStub := &bindingDownstreamServiceStub{}
	router := gin.New()
	registerDownstream(router.Group("/api"), &Deps{DB: db, Channels: channels, ChannelSvc: channelStub, DownstreamSvc: downstreamStub})
	req := httptest.NewRequest(http.MethodPut, "/api/downstream/channels/12/binding", strings.NewReader(`{
		"downstream_channel_name":"downstream","upstream_channel_id":1,"upstream_key_id":77,
		"upstream_key_name":"spoofed","upstream_key_group":"stale","upstream_ratio":99
	}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if downstreamStub.key.Name != "authoritative" || downstreamStub.key.GroupName != "current" ||
		downstreamStub.key.GroupID == nil || *downstreamStub.key.GroupID != groupID || downstreamStub.key.GroupRatio != 0.3 {
		t.Fatalf("bound key=%#v", downstreamStub.key)
	}
}

func TestDownstreamKeyOptionsReturnsPartialResultsAfterChannelTimeout(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	for _, item := range []storage.Channel{
		{Name: "slow", Type: storage.ChannelTypeNewAPI, SiteURL: "https://slow.example.com", Username: "u", PasswordCipher: "x"},
		{Name: "fast", Type: storage.ChannelTypeNewAPI, SiteURL: "https://fast.example.com", Username: "u", PasswordCipher: "x"},
	} {
		if err := channels.Create(&item); err != nil {
			t.Fatalf("create channel %s: %v", item.Name, err)
		}
	}

	previousTimeout := downstreamKeyOptionsChannelTimeout
	downstreamKeyOptionsChannelTimeout = 20 * time.Millisecond
	t.Cleanup(func() { downstreamKeyOptionsChannelTimeout = previousTimeout })

	stub := &apiKeyChannelServiceStub{
		list: func(ctx context.Context, channelID uint, _ connector.APIKeyQuery) (*connector.APIKeyPage, error) {
			if channelID == 1 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &connector.APIKeyPage{
				Items: []connector.APIKey{{ID: 22, Name: "available", Key: "secret", Status: "active"}},
				Total: 1, Page: 1, PageSize: 100, Pages: 1,
			}, nil
		},
	}
	router := gin.New()
	registerDownstream(router.Group("/api"), &Deps{DB: db, Channels: channels, ChannelSvc: stub})

	req := httptest.NewRequest(http.MethodGet, "/api/downstream/key-options", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var response struct {
		Data struct {
			Items  []downstreamKeyOption `json:"items"`
			Errors map[string]string     `json:"errors"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(response.Data.Items) != 1 || response.Data.Items[0].UpstreamChannelName != "fast" ||
		response.Data.Items[0].Key.Key != "" {
		t.Fatalf("items=%#v", response.Data.Items)
	}
	if !strings.Contains(response.Data.Errors["slow"], context.DeadlineExceeded.Error()) {
		t.Fatalf("errors=%#v", response.Data.Errors)
	}
}

func TestDownstreamKeyOptionsExcludeProbeOnlyKeys(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	for _, item := range []storage.Channel{
		{Name: "one", Type: storage.ChannelTypeNewAPI, SiteURL: "https://one.example.com", Username: "u", PasswordCipher: "x"},
		{Name: "two", Type: storage.ChannelTypeNewAPI, SiteURL: "https://two.example.com", Username: "u", PasswordCipher: "x"},
	} {
		if err := channels.Create(&item); err != nil {
			t.Fatalf("create channel %s: %v", item.Name, err)
		}
	}
	if err := db.Create(&storage.HealthProbePlan{
		Name: "dedicated", ProbeOnly: true, UpstreamChannelID: 1, UpstreamKeyID: 11,
		Model: "gpt-test", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}).Error; err != nil {
		t.Fatalf("create probe plan: %v", err)
	}
	if err := db.Create(&storage.HealthProbePlan{
		Name: "shared", ProbeOnly: false, UpstreamChannelID: 1, UpstreamKeyID: 12,
		Model: "gpt-test", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}).Error; err != nil {
		t.Fatalf("create shared plan: %v", err)
	}

	stub := &apiKeyChannelServiceStub{
		list: func(_ context.Context, channelID uint, _ connector.APIKeyQuery) (*connector.APIKeyPage, error) {
			items := []connector.APIKey{{ID: 11, Name: "same-id-business", Key: "secret", Status: "active"}}
			if channelID == 1 {
				items = []connector.APIKey{
					{ID: 11, Name: "dedicated", Key: "secret", Status: "active"},
					{ID: 12, Name: "shared", Key: "secret", Status: "active"},
				}
			}
			return &connector.APIKeyPage{
				Items: items, Total: int64(len(items)), Page: 1, PageSize: 100, Pages: 1,
			}, nil
		},
	}
	router := gin.New()
	registerDownstream(router.Group("/api"), &Deps{DB: db, Channels: channels, ChannelSvc: stub})

	req := httptest.NewRequest(http.MethodGet, "/api/downstream/key-options", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var response struct {
		Data struct {
			Items []downstreamKeyOption `json:"items"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(response.Data.Items) != 2 {
		t.Fatalf("items=%#v", response.Data.Items)
	}
	got := map[[2]int64]string{}
	for _, option := range response.Data.Items {
		if option.Key.Key != "" {
			t.Fatalf("plaintext key leaked: %#v", option)
		}
		got[[2]int64{int64(option.UpstreamChannelID), option.Key.ID}] = option.Key.Name
	}
	if _, exists := got[[2]int64{1, 11}]; exists {
		t.Fatalf("probe-only key was returned: %#v", got)
	}
	if got[[2]int64{1, 12}] != "shared" || got[[2]int64{2, 11}] != "same-id-business" {
		t.Fatalf("unexpected options: %#v", got)
	}
}

func TestChannelAPIKeyEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)

	db := openTestDB(t)
	channels := storage.NewChannels(db)
	if err := channels.Create(&storage.Channel{
		Name:           "a",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        "https://a.example.com",
		Username:       "u1",
		PasswordCipher: "x",
		MonitorEnabled: true,
	}); err != nil {
		t.Fatalf("create channel: %v", err)
	}

	stub := &apiKeyChannelServiceStub{
		page: &connector.APIKeyPage{
			Items:    []connector.APIKey{{ID: 11, Name: "key1", Key: "fixture-value", Status: "active", GroupName: "default", GroupDescription: "desc", GroupRatio: 1}},
			Total:    1,
			Page:     1,
			PageSize: 20,
			Pages:    1,
		},
		groups:   []connector.APIKeyGroup{{Name: "default", Description: "desc", Ratio: 1}},
		created:  &connector.APIKey{ID: 12, Name: "created", Status: "active"},
		updated:  &connector.APIKey{ID: 11, Name: "updated", Status: "disabled"},
		revealed: "sk-full",
	}
	r := gin.New()
	apiGroup := r.Group("/api")
	registerChannels(apiGroup, &Deps{Channels: channels, ChannelSvc: stub})

	req := httptest.NewRequest(http.MethodGet, "/api/channels/1/api-keys?page=1&page_size=20&search=abc", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d body = %s", rec.Code, rec.Body.String())
	}
	if stub.lastQuery.Page != 1 || stub.lastQuery.PageSize != 20 || stub.lastQuery.Search != "abc" {
		t.Fatalf("query = %#v", stub.lastQuery)
	}
	var listResp struct {
		Data connector.APIKeyPage `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(listResp.Data.Items) != 1 || listResp.Data.Items[0].ID != 11 {
		t.Fatalf("list response = %#v", listResp.Data)
	}

	if listResp.Data.Items[0].Key != "" || listResp.Data.Items[0].Name != "key1" || stub.page.Items[0].Key != "fixture-value" {
		t.Fatal("list must omit plaintext without mutating connector results")
	}

	groupsReq := httptest.NewRequest(http.MethodGet, "/api/channels/1/api-keys/groups", nil)
	groupsRec := httptest.NewRecorder()
	r.ServeHTTP(groupsRec, groupsReq)
	if groupsRec.Code != http.StatusOK {
		t.Fatalf("groups status = %d body = %s", groupsRec.Code, groupsRec.Body.String())
	}

	createReq := httptest.NewRequest(http.MethodPost, "/api/channels/1/api-keys", strings.NewReader(`{"name":"created"}`))
	createReq.Header.Set("Content-Type", "application/json")
	createRec := httptest.NewRecorder()
	r.ServeHTTP(createRec, createReq)
	if createRec.Code != http.StatusOK {
		t.Fatalf("create status = %d body = %s", createRec.Code, createRec.Body.String())
	}

	updateReq := httptest.NewRequest(http.MethodPut, "/api/channels/1/api-keys/11", strings.NewReader(`{"status":"disabled"}`))
	updateReq.Header.Set("Content-Type", "application/json")
	updateRec := httptest.NewRecorder()
	r.ServeHTTP(updateRec, updateReq)
	if updateRec.Code != http.StatusOK {
		t.Fatalf("update status = %d body = %s", updateRec.Code, updateRec.Body.String())
	}

	revealReq := httptest.NewRequest(http.MethodPost, "/api/channels/1/api-keys/11/reveal", nil)
	revealRec := httptest.NewRecorder()
	r.ServeHTTP(revealRec, revealReq)
	if revealRec.Code != http.StatusOK {
		t.Fatalf("reveal status = %d body = %s", revealRec.Code, revealRec.Body.String())
	}
	var revealResp struct {
		Data struct {
			Key string `json:"key"`
		} `json:"data"`
	}
	if err := json.Unmarshal(revealRec.Body.Bytes(), &revealResp); err != nil {
		t.Fatalf("decode reveal: %v", err)
	}
	if revealResp.Data.Key != "sk-full" {
		t.Fatalf("revealed key = %q", revealResp.Data.Key)
	}

	deleteReq := httptest.NewRequest(http.MethodDelete, "/api/channels/1/api-keys/11", nil)
	deleteRec := httptest.NewRecorder()
	r.ServeHTTP(deleteRec, deleteReq)
	if deleteRec.Code != http.StatusOK {
		t.Fatalf("delete status = %d body = %s", deleteRec.Code, deleteRec.Body.String())
	}
}

func TestChannelAPIKeyValidation(t *testing.T) {
	gin.SetMode(gin.TestMode)

	r := gin.New()
	apiGroup := r.Group("/api")
	registerChannels(apiGroup, &Deps{ChannelSvc: &apiKeyChannelServiceStub{}})

	req := httptest.NewRequest(http.MethodGet, "/api/channels/1/api-keys?page=0", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("list invalid status = %d body = %s", rec.Code, rec.Body.String())
	}

	createReq := httptest.NewRequest(http.MethodPost, "/api/channels/1/api-keys", strings.NewReader(`{"name":" "}`))
	createReq.Header.Set("Content-Type", "application/json")
	createRec := httptest.NewRecorder()
	r.ServeHTTP(createRec, createReq)
	if createRec.Code != http.StatusBadRequest {
		t.Fatalf("create invalid status = %d body = %s", createRec.Code, createRec.Body.String())
	}

	deleteReq := httptest.NewRequest(http.MethodDelete, "/api/channels/1/api-keys/0", nil)
	deleteRec := httptest.NewRecorder()
	r.ServeHTTP(deleteRec, deleteReq)
	if deleteRec.Code != http.StatusBadRequest {
		t.Fatalf("delete invalid status = %d body = %s", deleteRec.Code, deleteRec.Body.String())
	}
}

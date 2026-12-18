package downstream

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestRemoteOrphanBindingCleanupRequiresCompleteInventory(t *testing.T) {
	for _, scenario := range []string{"deleted", "existing", "unauthorized", "truncated", "malformed", "nil-data", "changed-total"} {
		t.Run(scenario, func(t *testing.T) {
			db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "cleanup.db")})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			require.NoError(t, db.AutoMigrate(&storage.Downstream{}, &storage.DownstreamKeyBinding{}, &storage.AuthAuditLog{}))
			cipher, err := crypto.NewCipher("synthetic-cleanup-master")
			require.NoError(t, err)
			writes := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.Equal(t, "/api/channel/", r.URL.Path)
				if r.Method == http.MethodPut {
					writes++
					require.Equal(t, "existing", scenario)
					_, _ = w.Write([]byte(`{"success":true}`))
					return
				}
				require.Equal(t, http.MethodGet, r.Method)
				switch scenario {
				case "unauthorized":
					w.WriteHeader(http.StatusForbidden)
				case "truncated":
					_, _ = w.Write([]byte(`{"success":true,"data":{"items":[],"total":1}}`))
				case "malformed":
					_, _ = w.Write([]byte(`{"success":true`))
				case "nil-data":
					_, _ = w.Write([]byte(`{"success":true,"data":null}`))
				case "changed-total":
					if r.URL.Query().Get("p") == "1" {
						_, _ = w.Write([]byte(`{"data":{"items":[{"id":10}],"total":2}}`))
					} else {
						_, _ = w.Write([]byte(`{"data":{"items":[],"total":1}}`))
					}
				case "existing":
					_, _ = w.Write([]byte(`{"success":true,"data":{"items":[{"id":20}],"total":1}}`))
				default:
					_, _ = w.Write([]byte(`{"success":true,"data":{"items":[],"total":0}}`))
				}
			}))
			defer server.Close()
			token, err := cipher.Encrypt("synthetic-management-token")
			require.NoError(t, err)
			repo := storage.NewDownstreams(db)
			item := storage.Downstream{Name: "remote", SiteURL: server.URL, UserID: "1", AccessTokenCipher: token, Enabled: true}
			require.NoError(t, repo.Create(&item))
			binding := storage.DownstreamKeyBinding{DownstreamID: item.ID, DownstreamChannelID: 20, DownstreamChannelName: "previous channel", UpstreamChannelID: 7, UpstreamKeyID: 9}
			require.NoError(t, repo.UpsertKeyBinding(&binding))
			service := NewService(repo, cipher)
			result, err := service.UnbindChannelWithVersion(t.Context(), 20, storage.NativeRelayBindingVersion(binding), "operator")
			if scenario != "deleted" && scenario != "existing" {
				require.Error(t, err)
				require.Zero(t, writes)
				_, err = repo.KeyBinding(t.Context(), item.ID, 20)
				require.NoError(t, err)
				return
			}
			require.NoError(t, err)
			require.True(t, result.Deleted)
			require.Equal(t, scenario == "deleted", result.OrphanCleanup)
			expectedWrites := 0
			if scenario == "existing" {
				expectedWrites = 1
			}
			require.Equal(t, expectedWrites, writes)
			var audit storage.AuthAuditLog
			require.NoError(t, db.Where("action = ?", "downstream.binding.unbound").First(&audit).Error)
			require.Contains(t, audit.DetailJSON, fmt.Sprintf(`"orphan_cleanup":%t`, scenario == "deleted"))
			require.Contains(t, audit.DetailJSON, `"supplier_key_deleted":false`)
		})
	}
}

type recordingEventPublisher struct {
	events []eventbus.Event
}

func (p *recordingEventPublisher) Publish(_ context.Context, event eventbus.Event) error {
	p.events = append(p.events, event)
	return nil
}

func TestSaveAndProbeSingletonDownstream(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "test.db")})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("get sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	cipher, err := crypto.NewCipher("test-secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/status":
			_, _ = w.Write([]byte(`{"success":true,"data":{"version":"v0.9.0","quota_per_unit":500000}}`))
		case "/api/user/self":
			if r.Header.Get("Authorization") != "root-token" || r.Header.Get("New-Api-User") != "1" {
				t.Fatalf("unexpected auth headers")
			}
			_, _ = w.Write([]byte(`{"success":true,"data":{"role":100}}`))
		case "/api/user/":
			page, _ := strconv.Atoi(r.URL.Query().Get("p"))
			items := make([]map[string]any, 0, 100)
			if page == 1 {
				for range 100 {
					items = append(items, map[string]any{"quota": 500000, "used_quota": 250000, "status": 1})
				}
			} else if page == 2 {
				items = append(items, map[string]any{"quota": 1000000, "used_quota": 1500000, "status": 0})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"data":    map[string]any{"items": items, "total": 101, "page": page, "page_size": 100},
			})
		case "/api/channel/":
			total := 4
			if r.URL.Query().Get("status") == "enabled" {
				total = 3
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"data":    map[string]any{"items": []any{}, "total": total, "page": 1, "page_size": 1},
			})
		case "/api/log/stat":
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota":2500000,"rpm":0,"tpm":0}}`))
		case "/api/option/":
			_, _ = w.Write([]byte(`{"success":true,"data":[{"key":"GroupRatio","value":"{\"default\":1}"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	svc := NewService(storage.NewDownstreams(db), cipher)
	item, err := svc.Save(SaveInput{
		Name: "downstream", SiteURL: server.URL + "/", UserID: "1", AccessToken: "root-token", Enabled: true,
	})
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	if item.SiteURL != server.URL || item.AccessTokenCipher == "root-token" {
		t.Fatalf("saved item = %#v", item)
	}
	result, err := svc.Test(context.Background())
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	if result.Version != "v0.9.0" || result.Role != 100 {
		t.Fatalf("probe result = %#v", result)
	}
	summary, err := svc.Summary(context.Background(), 7)
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	if summary.UserCount != 101 || summary.ActiveUserCount != 100 {
		t.Fatalf("summary users = %#v", summary)
	}
	if summary.TotalBalance != 102 || summary.TotalConsumed != 53 || summary.PeriodConsumed != 5 {
		t.Fatalf("summary money = %#v", summary)
	}
	if summary.ChannelCount != 4 || summary.EnabledChannelCount != 3 || summary.PeriodDays != 7 {
		t.Fatalf("summary channels = %#v", summary)
	}

	updated, err := svc.Save(SaveInput{Name: "renamed", SiteURL: server.URL, UserID: "1", Enabled: true})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	plain, err := cipher.Decrypt(updated.AccessTokenCipher)
	if err != nil || plain != "root-token" {
		t.Fatalf("token was not preserved: plain=%q err=%v", plain, err)
	}
}

func TestSetBindingRatioOverridePublishesCostChangeEvent(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "test.db"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	cipher, err := crypto.NewCipher("test-secret")
	if err != nil {
		t.Fatal(err)
	}
	repo := storage.NewDownstreams(db)
	svc := NewService(repo, cipher)
	item, err := svc.Save(SaveInput{
		Name: "downstream", SiteURL: "https://example.com", UserID: "1",
		AccessToken: "token", Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.UpsertKeyBinding(&storage.DownstreamKeyBinding{
		DownstreamID: item.ID, DownstreamChannelID: 11, DownstreamChannelName: "downstream-channel",
		UpstreamChannelID: 9, UpstreamChannelName: "upstream", UpstreamKeyID: 7,
		UpstreamKeyName: "key", UpstreamKeyStatus: "active", UpstreamRatio: 1,
	}); err != nil {
		t.Fatal(err)
	}
	publisher := &recordingEventPublisher{}
	svc.SetEventPublisher(publisher)

	override := 0.75
	if _, err := svc.SetBindingRatioOverride(11, &override, "always", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.SetBindingRatioOverride(11, nil, "", 0); err != nil {
		t.Fatal(err)
	}
	if len(publisher.events) != 2 {
		t.Fatalf("events = %#v", publisher.events)
	}
	for _, event := range publisher.events {
		if event.Type != "downstream.binding.ratio_override_changed" ||
			event.Data["upstream_channel_id"] != uint(9) {
			t.Fatalf("event = %#v", event)
		}
	}
	if publisher.events[0].Data["ratio"] == nil || publisher.events[1].Data["ratio"] != nil {
		t.Fatalf("override event values = %#v", publisher.events)
	}
}

func TestSummaryExcludesConfiguredUsers(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "test.db")})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("get sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	cipher, err := crypto.NewCipher("test-secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/status":
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota_per_unit":500000}}`))
		case "/api/user/":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"data": map[string]any{
					"items": []any{
						map[string]any{"id": 1, "quota": 500000, "used_quota": 250000, "status": 1},
						map[string]any{"id": 2, "quota": 1000000, "used_quota": 1500000, "status": 1},
					},
					"total": 2,
				},
			})
		case "/api/log/":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"data": map[string]any{
					"items": []any{
						map[string]any{"user_id": 1, "quota": 1000000},
						map[string]any{"user_id": 2, "quota": 1500000},
					},
					"total": 2,
				},
			})
		case "/api/channel/":
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{"items": []any{}, "total": 0}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	svc := NewService(storage.NewDownstreams(db), cipher)
	if _, err := svc.Save(SaveInput{
		Name: "downstream", SiteURL: server.URL, UserID: "1", AccessToken: "root-token", Enabled: true,
		ExcludedUserIDs: []string{"1"}, ExcludedUserIDsSet: true,
		ExcludePeriodConsumed: true, ExcludeTotalBalance: true, ExcludeTotalConsumed: true,
	}); err != nil {
		t.Fatalf("save: %v", err)
	}

	summary, err := svc.Summary(context.Background(), 1)
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	if summary.TotalBalance != 2 || summary.TotalConsumed != 3 || summary.PeriodConsumed != 3 {
		t.Fatalf("summary money = %#v", summary)
	}
	if summary.UserCount != 2 || summary.ActiveUserCount != 2 {
		t.Fatalf("summary users = %#v", summary)
	}

	item, err := svc.Get()
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !reflect.DeepEqual(DecodeExcludedUserIDs(item.ExcludedUserIDs), []string{"1"}) {
		t.Fatalf("excluded user ids = %q", item.ExcludedUserIDs)
	}
}

func TestListChannelsParsesRemoteGroups(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "test.db")})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("get sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	cipher, err := crypto.NewCipher("test-secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/option/" {
			_, _ = w.Write([]byte(`{"success":true,"data":[{"key":"GroupRatio","value":"{\"vip\":1.25,\"beta\":0.8,\"gold\":1.5,\"free\":1,\"trial\":0.5}"}]}`))
			return
		}
		if r.URL.Path != "/api/channel/" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"data": map[string]any{
				"items": []any{
					map[string]any{"id": 1, "name": "array", "type": 1, "status": 1, "priority": 7, "weight": 3, "groups": []string{"vip", "beta"}},
					map[string]any{"id": 2, "name": "encoded", "type": 1, "status": 1, "groups": `["gold"]`},
					map[string]any{"id": 3, "name": "string", "type": 1, "status": 1, "groups": "free, trial"},
					map[string]any{"id": 4, "name": "legacy", "type": 1, "status": 1, "group": "default"},
				},
				"total": 4,
			},
		})
	}))
	defer server.Close()

	svc := NewService(storage.NewDownstreams(db), cipher)
	if _, err := svc.Save(SaveInput{
		Name: "downstream", SiteURL: server.URL, UserID: "1", AccessToken: "root-token", Enabled: true,
	}); err != nil {
		t.Fatalf("save: %v", err)
	}

	channels, err := svc.ListChannels(context.Background())
	if err != nil {
		t.Fatalf("list channels: %v", err)
	}
	if len(channels) != 4 {
		t.Fatalf("channels len = %d, want 4", len(channels))
	}
	assertGroups := func(index int, want []string) {
		t.Helper()
		if !reflect.DeepEqual(channels[index].Groups, want) {
			t.Fatalf("channel %d groups = %#v, want %#v", index, channels[index].Groups, want)
		}
		if channels[index].Group != want[0] {
			t.Fatalf("channel %d group = %q, want %q", index, channels[index].Group, want[0])
		}
	}
	assertGroups(0, []string{"vip", "beta"})
	if !reflect.DeepEqual(channels[0].DownstreamGroupRatios, map[string]float64{"vip": 1.25, "beta": 0.8}) {
		t.Fatalf("channel 0 downstream ratios = %#v", channels[0].DownstreamGroupRatios)
	}
	if channels[0].Priority != 7 || channels[0].Weight != 3 {
		t.Fatalf("priority/weight = %d/%d, want 7/3", channels[0].Priority, channels[0].Weight)
	}
	assertGroups(1, []string{"gold"})
	assertGroups(2, []string{"free", "trial"})
	// A configured zero must survive the response projection unchanged.
	attachDownstreamGroupRatios(channels, map[string]float64{"free": 0})
	require.Contains(t, channels[2].DownstreamGroupRatios, "free")
	require.Zero(t, channels[2].DownstreamGroupRatios["free"])
	require.False(t, controlStateHasGroup(&ControlState{Channels: channels, GroupRatios: map[string]float64{"free": 0}}, "default"))
	require.Zero(t, controlStateGroupRatio(&ControlState{GroupRatios: map[string]float64{"free": 0}}, "free"))
	assertGroups(3, []string{"default"})
	require.NotContains(t, channels[3].DownstreamGroupRatios, "default")
	require.Equal(t, []string{"default"}, channels[3].InvalidGroups)
}

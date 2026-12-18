package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	healthservice "github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNativeRateBindingsDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db, _ := nativeIdentityStore(t, dialect)
			models := []any{&storage.Channel{}, &storage.DownstreamKeyBinding{}, &storage.DownstreamChannelBinding{}, &storage.NativeKeyAssociation{}, &storage.HealthTarget{}, &storage.RateSnapshot{}, &storage.RateChangeLog{}}
			if dialect != "sqlite" {
				require.NoError(t, db.Migrator().DropTable(models...))
			}
			require.NoError(t, db.AutoMigrate(models...))
			now := time.Now().UTC()
			past, future := now.Add(-time.Hour), now.Add(time.Hour)
			require.NoError(t, db.Create(&storage.Channel{ID: 7, Name: "allowed"}).Error)
			require.NoError(t, db.Create(&storage.Channel{ID: 8, Name: "outside-scope"}).Error)
			cases := []struct {
				name           string
				change         func(*storage.NativeKeyAssociation)
				global, scoped bool
			}{
				{"automatic", nil, true, true},
				{"confirmed", func(a *storage.NativeKeyAssociation) { a.Reason = "manual_matched" }, true, true},
				{"expired", func(a *storage.NativeKeyAssociation) { a.ValidUntil = &past }, false, false},
				{"retired", func(a *storage.NativeKeyAssociation) { a.RetiredAt = &past }, false, false},
				{"ambiguous", func(a *storage.NativeKeyAssociation) { a.Reason = "candidate_conflict" }, false, false},
				{"inactive", func(a *storage.NativeKeyAssociation) { a.Active = false }, false, false},
				{"not-yet-valid", func(a *storage.NativeKeyAssociation) { a.ValidFrom = future }, false, false},
				{"no-expiry", func(a *storage.NativeKeyAssociation) { a.ValidUntil = nil }, false, false},
				{"no-key", func(a *storage.NativeKeyAssociation) { a.UpstreamKeyID = 0 }, false, false},
				{"foreign", func(a *storage.NativeKeyAssociation) { a.DownstreamID = 2 }, true, false},
				{"outside-account", func(a *storage.NativeKeyAssociation) { a.UpstreamChannelID = 8 }, true, false},
				{"outside-gateway", func(a *storage.NativeKeyAssociation) { a.ChannelID = 999 }, true, false},
			}
			var globalNames, scopedNames []string
			var gatewayIDs []int64
			for i, tc := range cases {
				id := int64(70 + i)
				gatewayIDs = append(gatewayIDs, id)
				a := storage.NativeKeyAssociation{DownstreamID: 1, ChannelID: id, Epoch: "test", SourceVersion: "v1", UpstreamChannelID: 7, UpstreamKeyID: 9, GroupName: tc.name, Active: true, Reason: "matched", ValidFrom: past, ValidUntil: &future}
				if tc.change != nil {
					tc.change(&a)
				}
				require.NoError(t, db.Create(&a).Error)
				groupID := int64(i + 100)
				require.NoError(t, db.Create(&storage.RateSnapshot{ChannelID: a.UpstreamChannelID, GroupID: &groupID, ModelName: tc.name, Ratio: 2, FirstSeenAt: now, LastSeenAt: now}).Error)
				require.NoError(t, db.Create(&storage.RateChangeLog{ChannelID: a.UpstreamChannelID, GroupID: &groupID, ModelName: tc.name, ChangedAt: now}).Error)
				if tc.global {
					globalNames = append(globalNames, tc.name)
				}
				if tc.scoped {
					scopedNames = append(scopedNames, tc.name)
				}
			}
			require.NoError(t, db.Create(&storage.HealthTarget{DownstreamID: 1, DownstreamChannelID: 70, Name: "gateway-auto", LastSeenAt: now, DownstreamGroups: `["default"]`}).Error)
			rates := storage.NewRates(db)
			check := func(reader *storage.Rates, want []string) {
				t.Helper()
				groups, err := reader.ListRateGroups(storage.RateScopeBound)
				require.NoError(t, err)
				var names []string
				for _, group := range groups {
					names = append(names, group.ModelName)
					require.Len(t, group.Bindings, 1)
					if group.ModelName == "automatic" {
						require.Equal(t, "gateway-auto", group.Bindings[0].ChannelName)
						require.Equal(t, []string{"default"}, group.Bindings[0].Groups)
					}
				}
				require.ElementsMatch(t, want, names)
				changes, total, err := reader.ListChangeViewsPage(0, storage.RateScopeBound, 1, 1)
				require.NoError(t, err)
				require.EqualValues(t, len(want), total)
				if len(want) > 0 {
					require.Len(t, changes, 1)
				} else {
					require.Empty(t, changes)
				}
			}
			check(rates, globalNames)
			scope := storage.NativeReadScope{DownstreamID: 1, GatewayIDs: gatewayIDs, UpstreamIDs: []uint{7}}
			check(rates.WithNativeReadScope(scope), scopedNames)
			check(rates.WithNativeReadScope(storage.NativeReadScope{UpstreamIDs: []uint{7}}), nil)
			// A manual legacy binding suppresses an otherwise valid automatic
			// match without affecting another gateway's native association.
			require.NoError(t, db.Create(&storage.DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: 70, UpstreamChannelID: 7, UpstreamKeyGroup: "manual-override", DownstreamChannelName: "manual-gateway"}).Error)
			require.NoError(t, db.Create(&storage.RateSnapshot{ChannelID: 7, ModelName: "manual-override", FirstSeenAt: now, LastSeenAt: now}).Error)
			require.NoError(t, db.Create(&storage.RateChangeLog{ChannelID: 7, ModelName: "manual-override", ChangedAt: now}).Error)
			check(rates.WithNativeReadScope(scope), []string{"manual-override", "confirmed"})
			// Deleted manual, legacy and automatic references must be filtered
			// before the bound scope's count/pagination, while all history stays.
			for _, name := range []string{"deleted-manual", "deleted-legacy"} {
				require.NoError(t, db.Create(&storage.RateSnapshot{ChannelID: 7, ModelName: name, FirstSeenAt: now, LastSeenAt: now}).Error)
				require.NoError(t, db.Create(&storage.RateChangeLog{ChannelID: 7, ModelName: name, ChangedAt: now}).Error)
			}
			require.NoError(t, db.Create(&storage.DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: 201, UpstreamChannelID: 7, UpstreamKeyGroup: "deleted-manual"}).Error)
			require.NoError(t, db.Create(&storage.DownstreamChannelBinding{DownstreamID: 1, DownstreamChannelID: 202, ChannelID: 7, GroupName: "deleted-legacy", Active: true}).Error)
			current := rates.WithCurrentChannels(1, []int64{70})
			check(current, []string{"manual-override", "foreign"})
			check(current.WithNativeReadScope(scope), []string{"manual-override"})
			check(rates.WithNativeReadScope(scope).WithCurrentChannels(1, []int64{70}), []string{"manual-override"})
			check(rates.WithCurrentChannels(1, nil), []string{"foreign"})
			all, err := current.ListRateGroups(storage.RateScopeAll)
			require.NoError(t, err)
			require.Len(t, all, len(cases)+3)
			for _, group := range all {
				if group.ModelName != "manual-override" && group.ModelName != "foreign" {
					assert.Empty(t, group.Bindings)
				}
			}
			_, total, err := current.ListChangeViewsPage(0, storage.RateScopeAll, 1, 1)
			require.NoError(t, err)
			assert.EqualValues(t, len(cases)+3, total)
			var saved int64
			require.NoError(t, db.Model(&storage.DownstreamKeyBinding{}).Count(&saved).Error)
			assert.EqualValues(t, 2, saved, "filtering must not delete stored bindings")
		})
	}
}

type currentInventoryFixture struct {
	downstreamService
	inventory *downstream.NativeInventory
	err       error
}

func (f currentInventoryFixture) NativeInventory(context.Context) (*downstream.NativeInventory, error) {
	return f.inventory, f.err
}

type inventoryHealthFixture struct {
	healthService
	result *healthservice.Overview
}

func (f inventoryHealthFixture) OverviewContext(context.Context, time.Time, time.Time) (*healthservice.Overview, error) {
	if f.result != nil {
		return f.result, nil
	}
	return &healthservice.Overview{Groups: []healthservice.GroupOverview{{Name: "free"}, {Name: "removed"}}}, nil
}

func TestCurrentInventoryAPI(t *testing.T) {
	db, _ := nativeIdentityStore(t, "sqlite")
	require.NoError(t, db.AutoMigrate(&storage.Channel{}, &storage.RateSnapshot{}, &storage.RateChangeLog{}, &storage.DownstreamKeyBinding{}, &storage.DownstreamChannelBinding{}, &storage.NativeKeyAssociation{}, &storage.HealthTarget{}))
	require.NoError(t, db.Create(&storage.Channel{ID: 7, Name: "account"}).Error)
	require.NoError(t, db.Create(&storage.RateSnapshot{ChannelID: 7, ModelName: "group"}).Error)
	require.NoError(t, db.Create(&storage.DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: 20, UpstreamChannelID: 7, UpstreamKeyGroup: "group"}).Error)
	for _, unavailable := range []bool{false, true} {
		source := currentInventoryFixture{inventory: &downstream.NativeInventory{DownstreamID: 1, Channels: []nativedata.Channel{{ID: 10, Group: "free"}}, GroupRatios: map[string]float64{"free": 0}, MonitoringGroups: []string{"free"}}}
		if unavailable {
			source.err = errors.New("inventory unavailable")
		}
		d := &Deps{DownstreamSvc: source, Rates: storage.NewRates(db), HealthSvc: inventoryHealthFixture{}}
		router := gin.New()
		g := router.Group("/api")
		registerRates(g, d)
		registerHealth(g, d)
		for _, path := range []string{"/api/rate-groups?scope=bound", "/api/health/overview"} {
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
			if unavailable {
				assert.GreaterOrEqual(t, w.Code, 500)
				continue
			}
			require.Equal(t, 200, w.Code, w.Body.String())
			if path == "/api/rate-groups?scope=bound" {
				assert.JSONEq(t, `{"data":[]}`, w.Body.String())
			} else {
				var body struct {
					Data healthservice.Overview `json:"data"`
				}
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
				require.Len(t, body.Data.Groups, 1)
				assert.Equal(t, "free", body.Data.Groups[0].Name, "zero-priced groups still exist")
				require.Len(t, body.Data.InvalidGroups, 1)
				assert.True(t, body.Data.InvalidGroups[0].MissingConfiguration)
			}
		}
	}
}

func TestHealthOverviewUsesCurrentInventoryWithoutDeletingHistory(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(map[bool]string{false: "administrative", true: "managed"}[managed], func(t *testing.T) {
			retiredAt := time.Now().UTC().Add(-time.Hour)
			summary := healthservice.OverviewSummary{RequestCount: 17, Healthy: 2}
			result := &healthservice.Overview{
				Summary: summary,
				Groups: []healthservice.GroupOverview{
					{Name: "free"}, {Name: "removed"}, {Name: "no-current-members"},
				},
				Channels: []healthservice.ChannelOverview{
					{Target: storage.HealthTarget{ID: 1, DownstreamID: 1, DownstreamChannelID: 10}},
					{Target: storage.HealthTarget{ID: 2, DownstreamID: 1, DownstreamChannelID: 20}},
					{Target: storage.HealthTarget{ID: 3, DownstreamID: 1, DownstreamChannelID: 30, RetiredAt: &retiredAt}},
					{Target: storage.HealthTarget{ID: 4, DownstreamID: 2, DownstreamChannelID: 20}},
				},
			}
			source := currentInventoryFixture{inventory: &downstream.NativeInventory{
				DownstreamID: 1, Channels: []nativedata.Channel{{ID: 10, Group: " free, removed "}},
				GroupRatios:      map[string]float64{"free": 0, "removed": 1, "no-current-members": 1},
				MonitoringGroups: []string{"free", "no-current-members"},
			}}
			d := &Deps{DownstreamSvc: source, HealthSvc: inventoryHealthFixture{result: result}}
			router := gin.New()
			registerHealth(router.Group("/api"), d)
			handler := router.Handler()
			path := "/api/health/overview"
			if managed {
				handler = ManagedHealthHandler(d)
				path = "/v1/health/overview"
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest("GET", path, nil))
			require.Equal(t, 200, response.Code, response.Body.String())
			var body struct {
				Data healthservice.Overview `json:"data"`
			}
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
			require.Len(t, body.Data.Groups, 1)
			require.Equal(t, "free", body.Data.Groups[0].Name)
			require.Len(t, body.Data.InvalidGroups, 1)
			require.Equal(t, "removed", body.Data.InvalidGroups[0].Name)
			require.True(t, body.Data.InvalidGroups[0].MissingConfiguration)
			require.Len(t, body.Data.Channels, 4, "all history remains available")
			require.False(t, body.Data.Channels[0].MissingFromInventory)
			require.True(t, body.Data.Channels[1].MissingFromInventory)
			require.Nil(t, body.Data.Channels[1].Target.RetiredAt, "reads must not invent a retirement timestamp")
			require.True(t, body.Data.Channels[2].MissingFromInventory)
			require.True(t, body.Data.Channels[2].Target.RetiredAt.Equal(retiredAt))
			require.False(t, body.Data.Channels[3].MissingFromInventory, "channel IDs from another downstream are not comparable")
			require.Equal(t, summary, body.Data.Summary, "display filtering must not rewrite metrics")
		})
	}
}

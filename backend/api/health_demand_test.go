package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type demandTestSource struct {
	*downstream.Service
	native bool
}

func (s *demandTestSource) NativeDataEnabled() bool { return s.native }

func TestDemandProbeSettingsDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db, _ := nativeIdentityStore(t, dialect)
			if dialect == "sqlite" {
				sqlDB, err := db.DB()
				require.NoError(t, err)
				sqlDB.SetMaxOpenConns(1)
			}
			models := []any{&storage.HealthSettings{}, &storage.HealthTarget{}, &storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.Channel{}}
			if dialect != "sqlite" {
				require.NoError(t, db.Migrator().DropTable(models...))
			}
			for range 2 {
				require.NoError(t, db.AutoMigrate(models...))
			}
			r := storage.NewHealth(db)
			account := storage.Channel{Name: "fixture", SiteURL: "https://example.invalid", Type: storage.ChannelTypeNewAPI}
			require.NoError(t, db.Create(&account).Error)
			plan := storage.HealthProbePlan{Name: "fixture", Enabled: true, ProbeOnly: true, Model: "model", APIFormat: "openai_chat", UpstreamChannelID: account.ID, UpstreamKeyID: 7}
			require.NoError(t, db.Create(&plan).Error)
			key := storage.HealthProbeKey{State: "in_use", Source: "system", GroupName: "provider", ProbePlanID: &plan.ID, Budget: 1, QuotaPerUnit: 100,
				AccountVersion: storage.ProbeAccountVersion(&account), UpstreamChannelID: account.ID, UpstreamKeyID: 7}
			require.NoError(t, db.Create(&key).Error)
			now := time.Now().UTC().Truncate(time.Second)
			require.NoError(t, r.SyncTargets(1, []storage.HealthTarget{{
				DownstreamChannelID: 9, DownstreamGroups: storage.EncodeHealthTargetGroups([]string{"group"}), Enabled: true, RemoteStatus: 1,
				UpstreamChannelID: account.ID, UpstreamGroup: "provider", UpstreamKeyID: 8, Name: "target",
			}}, now))
			source := &demandTestSource{}
			svc := health.NewService(r, source, nil, nil)
			view, err := svc.Settings(false)
			require.NoError(t, err)
			require.Len(t, view.Targets, 1)
			target := view.Targets[0].HealthTarget
			router := gin.New()
			registerHealth(router.Group("/api"), &Deps{DB: db, HealthSvc: svc})
			path := "/api/health/settings"
			group := "group"
			channel := healthSettingsChannelInput{ID: target.ID, Enabled: true, DemandProbeGroup: &group, DemandProbePlanID: &plan.ID}
			put := func(code int) {
				payload, err := json.Marshal(healthSettingsInput{Defaults: view.Defaults, Channels: []healthSettingsChannelInput{channel}})
				require.NoError(t, err)
				res := httptest.NewRecorder()
				router.ServeHTTP(res, httptest.NewRequest(http.MethodPut, path, strings.NewReader(string(payload))))
				require.Equal(t, code, res.Code, res.Body.String())
			}
			channel.ProbePlanID = &plan.ID
			put(http.StatusBadRequest)
			channel.ProbePlanID = nil
			group = "Group"
			put(http.StatusBadRequest)
			group = "group"
			put(http.StatusBadRequest)
			source.native = true
			put(http.StatusOK)
			res := httptest.NewRecorder()
			router.ServeHTTP(res, httptest.NewRequest(http.MethodGet, path+"?include_retired=true", nil))
			require.Equal(t, http.StatusOK, res.Code, res.Body.String())
			require.Contains(t, res.Body.String(), `"demand_probe_group":"group"`)
			require.Contains(t, res.Body.String(), `"demand_probe_available":true`)
			require.NotContains(t, res.Body.String(), "last_demand_at")

			target.DemandProbeGroup, target.DemandProbePlanID = group, &plan.ID
			target.BackfillModel, target.BackfillAPIFormat = plan.Model, plan.APIFormat
			target.ProbeMaxOutputTokens, target.ProbeReasoningEffort = plan.MaxOutputTokens, plan.ReasoningEffort
			signal := now.Add(-time.Second)
			ok, err := r.ReadOnly().ClaimDemandProbe(key, target, signal, now, time.Minute)
			require.NoError(t, err)
			require.False(t, ok)
			// Independent workers contending for a single physical key.
			var won atomic.Int32
			var wg sync.WaitGroup
			for range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					ok, err := r.ClaimDemandProbe(key, target, signal, now, time.Minute)
					if err != nil {
						t.Error(err)
					}
					if ok {
						won.Add(1)
					}
				}()
			}
			wg.Wait()
			require.EqualValues(t, 1, won.Load())
			ok, err = r.ClaimDemandProbe(key, target, signal, now.Add(2*time.Minute), time.Minute)
			require.NoError(t, err)
			require.False(t, ok, "expired cooldown cannot replay an old signal")
			req := connector.HealthProbeRequest{SingleAttempt: true, DemandTargetID: target.ID, DemandPlanID: plan.ID, DemandGroup: group,
				Model: plan.Model, APIFormat: plan.APIFormat, ReasoningEffort: plan.ReasoningEffort, MaxOutputTokens: plan.MaxOutputTokens}
			usable := func(want bool) {
				ok, err := r.DemandProbeUsable(account.ID, 7, req, now)
				require.NoError(t, err)
				require.Equal(t, want, ok)
			}
			usable(true)
			require.NoError(t, db.Model(&key).Update("budget", 0).Error)
			usable(false)
			require.NoError(t, db.Model(&key).Update("budget", 1).Error)
			usable(true)
			channel.DemandProbePlanID = nil
			group = ""
			source.native = false
			put(http.StatusOK)
			usable(false)
		})
	}
}

package strategy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type fakeControl struct{ state downstream.ControlState }

type nativeStrategyFixture struct {
	fakeControl
	commands              map[string]bool
	recovery              bool
	drop                  bool
	writes                int
	entered               chan struct{}
	release               chan struct{}
	pricingAutomation     *nativedata.AutomationStatus
	automation            *nativedata.AutomationStatus
	pricing               bool
	configurationReadRace bool
}

func (*nativeStrategyFixture) NativeDataEnabled() bool    { return true }
func (*nativeStrategyFixture) ChannelControlsReady() bool { return true }
func (f *nativeStrategyFixture) ReadControlState(context.Context) (*downstream.ControlState, error) {
	state := f.state
	state.Hash = downstream.NativeRoutingStateHash(&state, nil)
	return &state, nil
}
func (f *nativeStrategyFixture) ReadNativeChannelControls(context.Context) ([]nativedata.ControlChannel, error) {
	out := make([]nativedata.ControlChannel, 0, len(f.state.Channels))
	for _, item := range f.state.Channels {
		priority, weight := int64(item.Priority), uint64(item.Weight)
		encoded, _ := json.Marshal(item)
		configurationVersion := item.NativeConfigurationVersion
		if f.configurationReadRace {
			configurationVersion = strings.Repeat("c", 64)
		}
		out = append(out, nativedata.ControlChannel{ID: item.ID, Status: item.Status, Priority: &priority, Weight: &weight, Version: digest(string(encoded)), ConfigurationVersion: configurationVersion})
	}
	return out, nil
}
func (f *nativeStrategyFixture) ApplyNativeChannelControls(ctx context.Context, body []byte) (*nativedata.ControlResult, error) {
	if f.entered != nil {
		close(f.entered)
		<-f.release
	}
	var command nativedata.ControlCommand
	if err := json.Unmarshal(body, &command); err != nil {
		return nil, err
	}
	committed, found := f.commands[command.CommandID]
	if !found {
		if f.recovery {
			f.commands[command.CommandID] = false
		} else {
			controls, _ := f.ReadNativeChannelControls(ctx)
			for _, patch := range command.Channels {
				valid := false
				for _, channel := range controls {
					if channel.ID == patch.ID && channel.Status == 1 && channel.Version == patch.ExpectedVersion {
						valid = true
					}
				}
				if !valid {
					return nil, errors.New("version conflict")
				}
			}
			for _, patch := range command.Channels {
				change := downstream.ChannelControlChange{ID: patch.ID}
				if patch.Priority != nil {
					value := int(*patch.Priority)
					change.Priority = &value
				}
				if patch.Weight != nil {
					value := int(*patch.Weight)
					change.Weight = &value
				}
				_ = f.fakeControl.UpdateChannelControl(ctx, change)
			}
			f.writes++
			committed = true
			f.commands[command.CommandID] = true
		}
	}
	if f.drop {
		f.drop = false
		return nil, errors.New("lost receipt")
	}
	current, _ := f.ReadNativeChannelControls(ctx)
	result := &nativedata.ControlResult{CommandID: command.CommandID, Committed: committed, CacheSynced: true, Verified: committed, Current: current}
	for _, patch := range command.Channels {
		for _, channel := range current {
			if channel.ID == patch.ID && (channel.Status != 1 || (patch.Priority != nil && *patch.Priority != *channel.Priority) || (patch.Weight != nil && *patch.Weight != *channel.Weight)) {
				result.Verified = false
			}
		}
	}
	return result, nil
}

func (f *nativeStrategyFixture) StrategyPricingControlsReady() bool { return f.pricing }
func (f *nativeStrategyFixture) ReadNativeGroupRatioControls(context.Context) (*nativedata.GroupRatioState, error) {
	data, _ := json.Marshal(f.state.GroupRatios)
	return &nativedata.GroupRatioState{GroupRatios: f.state.GroupRatios, Version: digest(string(data))}, nil
}
func (f *nativeStrategyFixture) ApplyNativeStrategyPricingControls(ctx context.Context, body []byte) (*nativedata.ControlResult, error) {
	var command nativedata.ControlCommand
	if err := json.Unmarshal(body, &command); err != nil {
		return nil, err
	}
	_, found := f.commands[command.CommandID]
	if !found && !f.recovery {
		current, _ := f.ReadNativeGroupRatioControls(ctx)
		if command.GroupRatios == nil || command.GroupRatios.ExpectedVersion != current.Version {
			return nil, errors.New("ratio conflict")
		}
	}
	// Host fixture validates both baselines before applying either part.
	drop := f.drop
	f.drop = false
	result, err := f.ApplyNativeChannelControls(ctx, body)
	if err != nil {
		return nil, err
	}
	if !found && result.Committed {
		for group, ratio := range command.GroupRatios.Values {
			f.state.GroupRatios[group] = ratio
		}
	}
	for group, ratio := range command.GroupRatios.Values {
		if f.state.GroupRatios[group] != ratio {
			result.Verified = false
		}
	}
	if drop {
		return nil, errors.New("lost pricing receipt")
	}
	return result, nil
}

func (f *nativeStrategyFixture) NativeAutomationStatus(context.Context) (*nativedata.AutomationStatus, error) {
	if f.automation == nil {
		return nil, downstream.ErrNativeWriteNotReady
	}
	return f.automation, nil
}
func (f *nativeStrategyFixture) ConfigureNativeAutomation(_ context.Context, body []byte) (*nativedata.AutomationStatus, error) {
	var policy nativedata.AutomationPolicy
	if err := json.Unmarshal(body, &policy); err != nil {
		return nil, err
	}
	f.automation = &nativedata.AutomationStatus{AutomationPolicy: policy, Configured: policy.Enabled, Actor: "newapi-auto:1", ExpiresAt: time.Now().Add(time.Hour).Unix()}
	f.automation.SupportsNeverExpires = true
	if policy.NeverExpires {
		f.automation.ExpiresAt = 0
	}
	return f.automation, nil
}

func (f *nativeStrategyFixture) NativePricingAutomationStatus(context.Context) (*nativedata.AutomationStatus, error) {
	if !f.pricing {
		return nil, downstream.ErrNativeWriteNotReady
	}
	if f.pricingAutomation == nil {
		return &nativedata.AutomationStatus{}, nil
	}
	return f.pricingAutomation, nil
}
func (f *nativeStrategyFixture) ConfigureNativePricingAutomation(_ context.Context, body []byte) (*nativedata.AutomationStatus, error) {
	var policy nativedata.AutomationPolicy
	if err := json.Unmarshal(body, &policy); err != nil {
		return nil, err
	}
	f.pricingAutomation = &nativedata.AutomationStatus{AutomationPolicy: policy, Configured: policy.Enabled, Actor: "newapi-auto-pricing:1:1", ExpiresAt: time.Now().Add(time.Hour).Unix()}
	f.pricingAutomation.SupportsNeverExpires = true
	if policy.NeverExpires {
		f.pricingAutomation.ExpiresAt = 0
	}
	return f.pricingAutomation, nil
}

func TestNativeStrategyExecutionDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			var db *gorm.DB
			var err error
			switch dialect {
			case "sqlite":
				db, err = storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "native.db")})
			case "mysql":
				dsn := os.Getenv("TEST_NATIVE_OPS_MYSQL_DSN")
				if dsn == "" {
					t.Skip("TEST_NATIVE_OPS_MYSQL_DSN missing")
				}
				db, err = gorm.Open(mysql.Open(dsn), &gorm.Config{})
			case "postgres":
				dsn := os.Getenv("TEST_NATIVE_OPS_POSTGRES_DSN")
				if dsn == "" {
					t.Skip("TEST_NATIVE_OPS_POSTGRES_DSN missing")
				}
				db, err = gorm.Open(postgres.Open(dsn), &gorm.Config{})
			}
			if err != nil {
				t.Fatal(err)
			}
			sqlDB, _ := db.DB()
			t.Cleanup(func() { _ = sqlDB.Close() })
			versionQuery := "SELECT version()"
			if dialect == "sqlite" {
				versionQuery = "SELECT sqlite_version()"
			}
			var databaseVersion string
			require.NoError(t, db.Raw(versionQuery).Scan(&databaseVersion).Error)
			t.Logf("Native strategy storage: %s %s", dialect, databaseVersion)
			for range 2 {
				if err := db.AutoMigrate(&storage.StrategyPolicy{}, &storage.RecommendationPlan{}, &storage.RecommendationAction{}, &storage.StrategyScenarioResult{}, &storage.StrategyExecutionRun{}, &storage.StrategyExecutionStep{}, &storage.ExternalAPIIdempotencyRecord{}); err != nil {
					t.Fatal(err)
				}
			}
			for _, scenario := range []string{"override_success", "override_pricing", "override_lost_receipt", "override_human", "override_hard", "override_stale", "override_expired", "override_pressure", "override_tampered", "override_reason", "override_audit_failure", "success", "lost_receipt", "audit_failure", "manual_pause", "manual_config", "manual_credential", "configuration_before_prepare", "configuration_after_prepare", "configuration_read_race", "uncommitted", "competing_worker", "tampered", "blocked", "unsupported", "fractional", "expired", "auto_success", "auto_unapproved", "auto_lost_receipt", "auto_uncommitted", "auto_blocked", "auto_ineligible", "auto_cooldown", "auto_policy_changed", "auto_ratio_linked", "auto_ratio_separate", "pricing_success", "pricing_only", "pricing_lost_receipt", "pricing_human", "pricing_stale", "pricing_tampered", "auto_pricing_success", "auto_pricing_linked", "auto_pricing_both", "auto_pricing_unapproved", "auto_pricing_lost_receipt", "auto_pricing_human", "auto_pricing_uncommitted", "auto_pricing_policy_changed", "auto_pricing_groups_changed", "auto_pricing_budget", "auto_pricing_lower_evidence", "auto_pricing_direction", "auto_pricing_blocked", "auto_pricing_revoke_after_policy_off"} {
				t.Run(scenario, func(t *testing.T) {
					repo := storage.NewStrategies(db)
					control := &nativeStrategyFixture{fakeControl: fakeControl{state: downstream.ControlState{Channels: []downstream.RemoteChannel{{ID: 11, Status: 1, Priority: 10, Weight: 50, Groups: []string{"default"}}, {ID: 12, Status: 1, Priority: 10, Weight: 50, Groups: []string{"default"}}}, GroupRatios: map[string]float64{"default": 1}}}, commands: map[string]bool{}}
					for i := range control.state.Channels {
						control.state.Channels[i].NativeConfigurationVersion = strings.Repeat("a", 64)
					}
					state, _ := control.ReadControlState(context.Background())
					plan := &storage.RecommendationPlan{PolicyID: 1, Status: "ready", Trigger: "test", ObservationAt: time.Now(), ValidUntil: time.Now().Add(time.Hour), BaseStateHash: state.Hash, InputDigest: "native", PlanDigest: digest(fmt.Sprintf("%s-%s-%d", dialect, scenario, time.Now().UnixNano())), Confidence: "high", SummaryJSON: "{}"}
					if scenario == "expired" {
						plan.ValidUntil = time.Now().Add(-time.Hour)
					}
					actions := []storage.RecommendationAction{{Sequence: 1, ExecutionGroup: "linked", ActionType: "set_group_routing", Status: "pending", ScopeType: "group", ScopeID: "default", BeforeJSON: `{"channels":[{"id":11,"priority":10},{"id":12,"weight":50}]}`, AfterJSON: `{"channels":[{"id":11,"priority":0},{"id":12,"weight":0}]}`, ImpactJSON: "{}"}}
					if scenario == "blocked" {
						actions[0].BlockedReason = "manual lock"
					}
					if scenario == "unsupported" {
						actions[0].ActionType = "set_group_ratio"
						actions[0].AfterJSON = `{"ratio":2}`
					}
					if scenario == "fractional" {
						actions[0].AfterJSON = `{"channels":[{"id":11,"weight":0.5}]}`
					}
					if strings.HasPrefix(scenario, "pricing_") {
						control.pricing = true
						actions = append(actions, storage.RecommendationAction{Sequence: 2, ExecutionGroup: "linked", ActionType: "set_group_ratio", Status: "pending", ScopeType: "group", ScopeID: "default", BeforeJSON: `{"ratio":1}`, AfterJSON: `{"ratio":1.25}`, ImpactJSON: "{}"})
						if scenario == "pricing_only" {
							actions = actions[1:]
						}
					}
					if err := repo.CreatePlan(plan, actions, nil); err != nil {
						t.Fatal(err)
					}
					service := &Service{repo: repo, control: control}
					ctx := context.Background()
					if strings.HasPrefix(scenario, "auto_pricing_") {
						control.pricing = true
						policy, err := repo.EnsureDefaultPolicy()
						require.NoError(t, err)
						policy.Enabled, policy.Mode, policy.AutoRaisePrice, policy.AutoLowerPrice, policy.CooldownMinutes = true, "execute", true, true, 0
						allow := true
						policy.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{"default": {AutoRaisePrice: &allow, AutoLowerPrice: &allow}}
						policy.AutoWeight, policy.AutoPriority = true, true
						policy.MaxRaisePct, policy.MaxLowerPct, policy.DailyMaxRaisePct, policy.MinRevenue = .5, .5, 0, 0
						policy.RaiseCooldownMinutes, policy.LowerCooldownMinutes = 0, 0
						if scenario == "auto_pricing_budget" {
							policy.DailyMaxRaisePct = .2
						}
						if scenario == "auto_pricing_lower_evidence" {
							policy.MinRevenue = 100
						}
						if scenario == "auto_pricing_direction" {
							policy.AutoLowerPrice = false
						}
						policy.Version++
						require.NoError(t, repo.SavePolicy(policy))
						policy, err = repo.Policy()
						require.NoError(t, err)
						require.NoError(t, db.Model(plan).Updates(map[string]any{"policy_id": policy.ID, "summary_json": fmt.Sprintf(`{"policy_version":%d}`, policy.Version)}).Error)
						require.NoError(t, db.Model(&storage.RecommendationAction{}).Where("plan_id = ?", plan.ID).Update("auto_eligible", true).Error)
						group := "price"
						if scenario == "auto_pricing_linked" {
							group = "linked"
						}
						target := `{"ratio":1.25}`
						if scenario == "auto_pricing_lower_evidence" || scenario == "auto_pricing_direction" {
							target = `{"ratio":0.95}`
						}
						priceAction := storage.RecommendationAction{PlanID: plan.ID, Sequence: 2, ExecutionGroup: group, ActionType: "set_group_ratio", ScopeType: "group", ScopeID: "default", Status: "pending", AutoEligible: true, BeforeJSON: `{"ratio":1}`, AfterJSON: target, ImpactJSON: `{"raise_coverage":1,"lower_coverage":1}`}
						if scenario == "auto_pricing_blocked" {
							priceAction.BlockedReason = "health gate"
						}
						require.NoError(t, db.Create(&priceAction).Error)
						view, err := service.NativePricingAutomation(ctx)
						require.NoError(t, err)
						require.True(t, view.CanEnable)
						// The reviewed bytes are regenerated, never accepted after policy changes.
						require.NoError(t, func() error {
							_, err := service.ConfigureNativePricingAutomation(ctx, []byte(view.EnableBody))
							return err
						}())
						binding, err := nativeAutomationPolicy(policy)
						require.NoError(t, err)
						if scenario == "auto_pricing_both" {
							control.automation = &nativedata.AutomationStatus{AutomationPolicy: binding, Configured: true, Actor: "newapi-auto:1"}
						}
						if scenario == "auto_pricing_unapproved" {
							control.pricingAutomation.Enabled = false
						}
						if scenario == "auto_pricing_policy_changed" {
							policy.Version++
							require.NoError(t, repo.SavePolicy(policy))
						}
						if scenario == "auto_pricing_groups_changed" {
							delete(control.state.GroupRatios, "default")
						}
						if scenario == "auto_pricing_revoke_after_policy_off" {
							policy.AutoRaisePrice, policy.AutoLowerPrice = false, false
							require.NoError(t, repo.SavePolicy(policy))
							updated, err := service.NativePricingAutomation(ctx)
							require.NoError(t, err)
							require.False(t, updated.CanEnable)
							require.Contains(t, updated.DisableBody, `"limits":{}`)
							_, err = service.ConfigureNativePricingAutomation(ctx, []byte(updated.DisableBody))
							require.NoError(t, err)
							require.False(t, control.pricingAutomation.Enabled)
							require.Zero(t, control.writes)
							return
						}
						priceCtx := nativedata.WithPricingAutomation(ctx, binding, "newapi-auto-pricing:1:1", false)
						if scenario == "auto_pricing_uncommitted" {
							p, original, selected, command, initial, err := service.nativeExecutionProposal(priceCtx, control, plan.ID, 0, "strategy-"+uuid.NewString(), nativeExecutionOptions{Automatic: true})
							require.NoError(t, err)
							body, err := json.Marshal(command)
							require.NoError(t, err)
							_, err = repo.ReserveNativeStrategy(ctx, *p, original, selected, "newapi-auto-pricing:1:1", command.CommandID, string(body), initial, downstream.NativeRoutingStateHash(state, command.Channels, command.GroupRatios), 0)
							require.NoError(t, err)
							control.recovery = true
							control.pricingAutomation.Enabled = false
							require.NoError(t, service.recoverNativeAutomation(ctx))
							require.Zero(t, control.writes)
							saved, err := repo.Plan(plan.ID)
							require.NoError(t, err)
							require.Equal(t, "conflicted", saved.Status)
							return
						}
						control.drop = scenario == "auto_pricing_lost_receipt" || scenario == "auto_pricing_human"
						err = service.executeNativeAutomatically(ctx, *policy, plan.ID)
						successful := scenario == "auto_pricing_success" || scenario == "auto_pricing_linked" || scenario == "auto_pricing_both" || scenario == "auto_pricing_lost_receipt" || scenario == "auto_pricing_human"
						if !successful {
							require.Error(t, err)
							require.Zero(t, control.writes)
							return
						}
						if scenario == "auto_pricing_lost_receipt" || scenario == "auto_pricing_human" {
							require.Error(t, err)
							require.Equal(t, 1, control.writes)
							control.recovery = true
							control.pricingAutomation.Enabled = false
							if scenario == "auto_pricing_human" {
								control.state.GroupRatios["default"] = 1.5
							}
							service = &Service{repo: repo, control: control}
							require.NoError(t, service.recoverNativeAutomation(ctx))
							require.NoError(t, service.recoverNativeAutomation(ctx))
						} else {
							require.NoError(t, err)
						}
						require.Equal(t, 1, control.writes)
						expectedRatio := 1.25
						if scenario == "auto_pricing_human" {
							expectedRatio = 1.5
						}
						require.Equal(t, expectedRatio, control.state.GroupRatios["default"])
						if scenario == "auto_pricing_linked" || scenario == "auto_pricing_both" {
							require.Equal(t, 0, control.state.Channels[0].Priority)
						} else {
							require.Equal(t, 10, control.state.Channels[0].Priority, "price approval cannot enable independent routing")
						}
						journal, err := repo.CompletedNativeStrategy(ctx, plan.ID, 0, "newapi-auto-pricing:1:1")
						require.NoError(t, err)
						require.NotNil(t, journal)
						require.Equal(t, "newapi-auto-pricing:1:1", journal.Journal.Actor)
						if scenario == "auto_pricing_human" {
							run, err := repo.NativeStrategyRun(ctx, journal.Journal.RunID)
							require.NoError(t, err)
							require.Equal(t, "verification_failed", run.Status)
						}
						return
					}
					if strings.HasPrefix(scenario, "auto_") {
						policy, err := repo.EnsureDefaultPolicy()
						require.NoError(t, err)
						policy.Enabled, policy.Mode, policy.AutoWeight, policy.AutoPriority, policy.CooldownMinutes = true, "execute", true, true, 0
						policy.Version++
						require.NoError(t, repo.SavePolicy(policy))
						policy, err = repo.Policy()
						require.NoError(t, err)
						require.NoError(t, db.Model(plan).Updates(map[string]any{"policy_id": policy.ID, "summary_json": fmt.Sprintf(`{"policy_version":%d}`, policy.Version)}).Error)
						require.NoError(t, db.Model(&storage.RecommendationAction{}).Where("plan_id = ?", plan.ID).Update("auto_eligible", true).Error)
						binding, err := nativeAutomationPolicy(policy)
						require.NoError(t, err)
						control.automation = &nativedata.AutomationStatus{AutomationPolicy: binding, Configured: true, Actor: "newapi-auto:1", ExpiresAt: time.Now().Add(time.Hour).Unix()}
						if scenario == "auto_unapproved" {
							control.automation.Enabled = false
							control.automation.Configured = false
						}
						if scenario == "auto_policy_changed" {
							policy.Version++
							require.NoError(t, repo.SavePolicy(policy))
						}
						if scenario == "auto_blocked" {
							require.NoError(t, db.Model(&storage.RecommendationAction{}).Where("plan_id = ?", plan.ID).Updates(map[string]any{"blocked_reason": "health gate", "confirmed_at": time.Now()}).Error)
						}
						if scenario == "auto_ineligible" {
							require.NoError(t, db.Model(&storage.RecommendationAction{}).Where("plan_id = ?", plan.ID).Update("auto_eligible", false).Error)
						}
						if scenario == "auto_cooldown" {
							policy.CooldownMinutes = 30
							require.NoError(t, repo.SavePolicy(policy))
							policy, err = repo.Policy()
							require.NoError(t, err)
							binding, err = nativeAutomationPolicy(policy)
							require.NoError(t, err)
							control.automation.AutomationPolicy = binding
							finished := time.Now()
							require.NoError(t, db.Create(&storage.StrategyExecutionRun{PlanID: plan.ID, Status: "applied", StartedAt: finished, FinishedAt: &finished}).Error)
						}
						if scenario == "auto_ratio_linked" || scenario == "auto_ratio_separate" {
							group := "linked"
							if scenario == "auto_ratio_separate" {
								group = "price"
							}
							require.NoError(t, db.Create(&storage.RecommendationAction{PlanID: plan.ID, Sequence: 2, ExecutionGroup: group, ActionType: "set_group_ratio", ScopeType: "group", ScopeID: func() string {
								if scenario == "auto_ratio_separate" {
									return "other"
								}
								return "default"
							}(), Status: "pending", AutoEligible: true, BeforeJSON: `{"ratio":1}`, AfterJSON: `{"ratio":2}`, ImpactJSON: "{}"}).Error)
						}
						control.drop = scenario == "auto_lost_receipt"
						if scenario == "auto_uncommitted" {
							p, original, selected, command, initial, err := service.nativeExecutionProposal(ctx, control, plan.ID, 0, "strategy-"+uuid.NewString(), nativeExecutionOptions{Automatic: true})
							require.NoError(t, err)
							body, err := json.Marshal(command)
							require.NoError(t, err)
							_, err = repo.ReserveNativeStrategy(ctx, *p, original, selected, "newapi-auto:1", command.CommandID, string(body), initial, downstream.NativeRoutingStateHash(state, command.Channels), 0)
							require.NoError(t, err)
							control.recovery = true
							require.NoError(t, service.recoverNativeAutomation(ctx))
							require.NoError(t, service.recoverNativeAutomation(ctx))
							require.Zero(t, control.writes)
							saved, err := repo.Plan(plan.ID)
							require.NoError(t, err)
							require.Equal(t, "conflicted", saved.Status)
							return
						}
						if scenario == "auto_success" {
							detail, err := service.Plan(plan.ID)
							require.NoError(t, err)
							completed := service.maybeExecuteAutomatically(ctx, *policy, detail, time.Now())
							require.Equal(t, "applied", completed.Status, "scheduler must dispatch through native automatic execution")
							err = nil
						} else {
							err = service.executeNativeAutomatically(ctx, *policy, plan.ID)
						}
						if scenario == "auto_lost_receipt" {
							require.Error(t, err)
							require.Equal(t, 1, control.writes)
							control.recovery = true
							control.automation.Enabled = false // disabling still permits receipt-only recovery
							service = &Service{repo: repo, control: control}
							require.NoError(t, service.recoverNativeAutomation(ctx))
							require.NoError(t, service.recoverNativeAutomation(ctx))
						} else if scenario == "auto_success" || scenario == "auto_ratio_separate" {
							require.NoError(t, err)
						} else {
							require.Error(t, err)
							require.Zero(t, control.writes)
							return
						}
						require.Equal(t, 1, control.writes)
						saved, err := repo.Plan(plan.ID)
						require.NoError(t, err)
						expected := "applied"
						if scenario == "auto_ratio_separate" {
							expected = "partially_applied"
						}
						require.Equal(t, expected, saved.Status)
						runs, err := repo.ListRuns(100)
						require.NoError(t, err)
						for _, run := range runs {
							if run.PlanID == plan.ID {
								journal, err := repo.CompletedNativeStrategy(ctx, plan.ID, 0, "newapi-auto:1")
								require.NoError(t, err)
								require.NotNil(t, journal)
								require.Equal(t, "newapi-auto:1", journal.Journal.Actor)
								require.Equal(t, "applied", run.Status)
							}
						}
						require.Equal(t, 1.0, control.state.GroupRatios["default"], "automatic routing must not adjust prices")
						return
					}

					if strings.HasPrefix(scenario, "override_") {
						stored, err := repo.Actions(plan.ID)
						require.NoError(t, err)
						target := stored[0].ID
						require.NoError(t, db.Model(&storage.RecommendationAction{}).Where("id = ?", target).Updates(map[string]any{"blocked_reason": "health evidence missing", "manual_override_allowed": scenario != "override_hard"}).Error)
						linked := storage.RecommendationAction{PlanID: plan.ID, Sequence: 2, ExecutionGroup: "linked", ActionType: "set_weight", Status: "pending", ScopeType: "channel", ScopeID: "12", BeforeJSON: `{"weight":50}`, AfterJSON: `{"weight":0}`, ImpactJSON: "{}"}
						if scenario == "override_pricing" {
							control.pricing = true
							linked.ActionType, linked.ScopeType, linked.ScopeID = "set_group_ratio", "group", "default"
							linked.BeforeJSON, linked.AfterJSON = `{"ratio":1}`, `{"ratio":1.25}`
						}
						require.NoError(t, db.Create(&linked).Error)
						independent := storage.RecommendationAction{PlanID: plan.ID, Sequence: 3, ActionType: "notify_only", Status: "pending", ScopeType: "group", ScopeID: "other", BeforeJSON: "{}", AfterJSON: "{}", ImpactJSON: "{}"}
						require.NoError(t, db.Create(&independent).Error)
						if scenario == "override_expired" {
							require.NoError(t, db.Model(plan).Update("valid_until", time.Now().Add(-time.Hour)).Error)
						}
						if scenario == "override_pressure" {
							require.NoError(t, db.Create(&storage.StrategyScenarioResult{PlanID: plan.ID, ScopeID: "default", ScenarioCode: "floor", Passed: false}).Error)
						}
						_, err = service.PrepareNativeExecution(ctx, plan.ID, target, "newapi:1")
						require.Error(t, err, "ordinary execution cannot bypass blocked group")
						prepared, err := service.PrepareNativeOverride(ctx, plan.ID, target, "newapi:1")
						rejected := scenario == "override_hard" || scenario == "override_expired" || scenario == "override_pressure"
						if rejected {
							require.Error(t, err)
							require.Zero(t, control.writes)
							saved, err := repo.Action(plan.ID, target)
							require.NoError(t, err)
							require.Nil(t, saved.ConfirmedAt)
							return
						}
						require.NoError(t, err)
						require.True(t, prepared.Override)
						require.Equal(t, scenario == "override_pricing", prepared.Pricing)
						envelope := nativedata.StrategyOverrideCommand{Command: json.RawMessage(prepared.Body), Reason: "manual evidence reviewed"}
						if scenario == "override_tampered" {
							envelope.Command = json.RawMessage(strings.Replace(prepared.Body, `"priority":0`, `"priority":1`, 1))
						}
						if scenario == "override_reason" {
							envelope.Reason = " "
						}
						body, err := json.Marshal(envelope)
						require.NoError(t, err)
						if scenario == "override_stale" {
							control.state.Channels[0].NativeConfigurationVersion = strings.Repeat("b", 64)
						}
						if scenario == "override_audit_failure" {
							callback := fmt.Sprintf("override-fail-%d", plan.ID)
							require.NoError(t, db.Callback().Create().Before("gorm:create").Register(callback, func(tx *gorm.DB) {
								if tx.Statement.Schema != nil && tx.Statement.Schema.Name == "ExternalAPIIdempotencyRecord" {
									tx.AddError(errors.New("journal unavailable"))
								}
							}))
							defer db.Callback().Create().Remove(callback)
						}
						control.drop = scenario == "override_lost_receipt" || scenario == "override_human"
						execution, err := service.ExecuteNativeOverride(ctx, plan.ID, target, "newapi:1", body, false)
						if scenario == "override_stale" || scenario == "override_tampered" || scenario == "override_reason" || scenario == "override_audit_failure" {
							require.Error(t, err)
							require.Zero(t, control.writes)
							saved, readErr := repo.Action(plan.ID, target)
							require.NoError(t, readErr)
							require.Nil(t, saved.ConfirmedAt, "rejected validation or failed reservation must not record confirmation")
							require.Empty(t, saved.ConfirmedBy)
							return
						}
						if scenario == "override_lost_receipt" || scenario == "override_human" {
							require.Error(t, err)
							require.Equal(t, 1, control.writes)
							if scenario == "override_human" {
								control.state.Channels[0].Priority = 99
							}
							service = &Service{repo: storage.NewStrategies(db), control: control}
							recovery, readErr := service.PrepareNativeExecution(ctx, plan.ID, 0, "newapi:1")
							require.NoError(t, readErr)
							require.True(t, recovery.Recovery)
							require.True(t, recovery.Override)
							require.Equal(t, string(body), recovery.Body)
							tampered := strings.Replace(string(body), "manual evidence reviewed", "changed explanation", 1)
							_, readErr = service.ExecuteNativeOverride(ctx, plan.ID, target, "newapi:1", []byte(tampered), true)
							require.Error(t, readErr)
							control.recovery = true
							execution, err = service.ExecuteNativeOverride(ctx, plan.ID, target, "newapi:1", body, true)
						}
						require.NoError(t, err)
						expected := "applied"
						if scenario == "override_human" {
							expected = "verification_failed"
							require.Equal(t, 99, control.state.Channels[0].Priority)
						}
						require.Equal(t, expected, execution.Status)
						saved, err := repo.Action(plan.ID, target)
						require.NoError(t, err)
						require.NotNil(t, saved.ConfirmedAt)
						require.Equal(t, "newapi:1", saved.ConfirmedBy)
						require.Equal(t, envelope.Reason, saved.ConfirmationReason)
						require.Equal(t, "health evidence missing", saved.BlockedReason)
						sibling, err := repo.Action(plan.ID, linked.ID)
						require.NoError(t, err)
						require.NotNil(t, sibling.ConfirmedAt, "linked group confirmation is atomic")
						other, err := repo.Action(plan.ID, independent.ID)
						require.NoError(t, err)
						require.Nil(t, other.ConfirmedAt)
						require.Equal(t, "pending", other.Status)
						replay, err := service.ExecuteNativeOverride(ctx, plan.ID, target, "newapi:1", body, true)
						require.NoError(t, err)
						require.Equal(t, execution.ID, replay.ID)
						require.Equal(t, 1, control.writes)
						return
					}
					if scenario == "configuration_before_prepare" {
						control.state.Channels[0].NativeConfigurationVersion = strings.Repeat("b", 64)
					}
					control.configurationReadRace = scenario == "configuration_read_race"
					prepared, err := service.PrepareNativeExecution(ctx, plan.ID, 0, "newapi:1")
					if scenario == "configuration_before_prepare" || scenario == "configuration_read_race" {
						require.Error(t, err)
						require.Zero(t, control.writes)
						return
					}
					if scenario == "blocked" || scenario == "unsupported" || scenario == "fractional" || scenario == "expired" {
						if err == nil || control.writes != 0 {
							t.Fatalf("unsafe preparation: %v", err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					if strings.HasPrefix(scenario, "pricing_") {
						require.True(t, prepared.Pricing)
						var command nativedata.ControlCommand
						require.NoError(t, json.Unmarshal([]byte(prepared.Body), &command))
						require.Equal(t, 1.25, command.GroupRatios.Values["default"])
						if scenario == "pricing_stale" {
							control.state.GroupRatios["default"] = 1.5
						}
						body := prepared.Body
						if scenario == "pricing_tampered" {
							body = strings.Replace(body, "1.25", "1.75", 1)
						}
						control.drop = scenario == "pricing_lost_receipt" || scenario == "pricing_human"
						execution, err := service.ExecuteNative(ctx, plan.ID, 0, "newapi:1", []byte(body), false)
						if scenario == "pricing_stale" || scenario == "pricing_tampered" {
							require.Error(t, err)
							require.Zero(t, control.writes)
							return
						}
						if control.writes == 1 && err != nil {
							if scenario == "pricing_human" {
								control.state.GroupRatios["default"] = 1.75
							}
							service = &Service{repo: storage.NewStrategies(db), control: control}
							recovery, readErr := service.PrepareNativeExecution(ctx, plan.ID, 0, "newapi:1")
							require.NoError(t, readErr)
							require.True(t, recovery.Recovery)
							require.True(t, recovery.Pricing)
							require.Equal(t, body, recovery.Body)
							control.recovery = true
							execution, err = service.ExecuteNative(ctx, plan.ID, 0, "newapi:1", []byte(recovery.Body), true)
						}
						require.NoError(t, err)
						require.Equal(t, 1, control.writes)
						expected := "applied"
						if scenario == "pricing_human" {
							expected = "verification_failed"
							require.Equal(t, 1.75, control.state.GroupRatios["default"])
						} else {
							require.Equal(t, 1.25, control.state.GroupRatios["default"])
						}
						require.Equal(t, expected, execution.Status)
						if scenario == "pricing_only" {
							require.Equal(t, 10, control.state.Channels[0].Priority)
						} else {
							require.Zero(t, control.state.Channels[0].Priority)
						}
						return
					}
					if scenario == "configuration_after_prepare" {
						control.state.Channels[0].NativeConfigurationVersion = strings.Repeat("b", 64)
						_, err := service.ExecuteNative(ctx, plan.ID, 0, "newapi:1", []byte(prepared.Body), false)
						require.Error(t, err)
						require.Zero(t, control.writes)
						return
					}
					if scenario == "tampered" {
						_, err := service.ExecuteNative(ctx, plan.ID, 0, "newapi:1", []byte(strings.Replace(prepared.Body, `"weight":0`, `"weight":9`, 1)), false)
						if err == nil || control.writes != 0 {
							t.Fatal("tampered plan wrote channels")
						}
						return
					}
					if scenario == "competing_worker" {
						other := &Service{repo: storage.NewStrategies(db), control: control}
						otherCommand, err := other.PrepareNativeExecution(ctx, plan.ID, 0, "newapi:1")
						if err != nil {
							t.Fatal(err)
						}
						control.entered, control.release = make(chan struct{}), make(chan struct{})
						finished := make(chan error, 1)
						go func() {
							_, err := service.ExecuteNative(ctx, plan.ID, 0, "newapi:1", []byte(prepared.Body), false)
							finished <- err
						}()
						select {
						case <-control.entered:
						case err := <-finished:
							close(control.release)
							t.Fatalf("command failed before reservation: %v", err)
						case <-time.After(30 * time.Second):
							close(control.release)
							t.Fatal("command did not reach the host")
						}
						_, competingErr := other.ExecuteNative(ctx, plan.ID, 0, "newapi:1", []byte(otherCommand.Body), false)
						close(control.release)
						if err := <-finished; err != nil {
							t.Fatal(err)
						}
						if competingErr == nil || control.writes != 1 {
							t.Fatal("different worker duplicated a reserved command")
						}
						return
					}
					if scenario == "audit_failure" {
						failed := false
						if err := db.Callback().Update().Before("gorm:update").Register("native_strategy_audit_failure", func(tx *gorm.DB) {
							if !failed && tx.Statement.Schema != nil && tx.Statement.Schema.Name == "StrategyExecutionRun" {
								failed = true
								tx.AddError(errors.New("fixture audit unavailable"))
							}
						}); err != nil {
							t.Fatal(err)
						}
						defer db.Callback().Update().Remove("native_strategy_audit_failure")
					}
					if scenario == "uncommitted" {
						control.state.Channels[0].Status = 2
					}
					control.drop = scenario == "lost_receipt" || scenario == "manual_pause" || scenario == "manual_config" || scenario == "manual_credential"
					var execution *ExecutionDetail
					if scenario == "uncommitted" {
						// Crash after journal reservation but before the host request.
						control.state.Channels[0].Status = 1
						var command nativedata.ControlCommand
						_ = json.Unmarshal([]byte(prepared.Body), &command)
						p, original, selected, _, initial, proposalErr := service.nativeExecutionProposal(ctx, control, plan.ID, 0, command.CommandID)
						if proposalErr != nil {
							t.Fatal(proposalErr)
						}
						if _, err := repo.ReserveNativeStrategy(ctx, *p, original, selected, "newapi:1", command.CommandID, prepared.Body, initial, downstream.NativeRoutingStateHash(state, command.Channels), 0); err != nil {
							t.Fatal(err)
						}
					} else {
						execution, err = service.ExecuteNative(ctx, plan.ID, 0, "newapi:1", []byte(prepared.Body), false)
					}
					if scenario == "success" {
						if err != nil || execution.Status != "applied" || len(execution.Steps) != 1 {
							t.Fatalf("execution=%#v err=%v", execution, err)
						}
					} else {
						if scenario != "uncommitted" && err == nil {
							t.Fatal("expected uncertain result")
						}
						if scenario == "manual_pause" {
							control.state.Channels[0].Status = 2
							control.state.Channels[0].Priority = 99
						}
						if scenario == "manual_config" {
							control.state.GroupRatios["default"] = 2
						}
						if scenario == "manual_credential" {
							control.state.Channels[0].NativeConfigurationVersion = strings.Repeat("b", 64)
						}
						// A fresh service represents a restarted worker. Recovery may
						// finish an expired plan, but never applies an uncommitted one.
						if err := db.Model(plan).Update("valid_until", time.Now().Add(-time.Minute)).Error; err != nil {
							t.Fatal(err)
						}
						service = &Service{repo: storage.NewStrategies(db), control: control}
						if _, err := service.PrepareNativeExecution(ctx, plan.ID, 0, "newapi:2"); err == nil {
							t.Fatal("different actor recovered command")
						}
						recovered, err := service.PrepareNativeExecution(ctx, plan.ID, 0, "newapi:1")
						if err != nil || !recovered.Recovery || recovered.Body != prepared.Body {
							t.Fatalf("lost original command: %#v %v", recovered, err)
						}
						control.recovery = true
						execution, err = service.ExecuteNative(ctx, plan.ID, 0, "newapi:1", []byte(recovered.Body), true)
						if err != nil {
							t.Fatal(err)
						}
					}
					expectedStatus, expectedWrites := "applied", 1
					if scenario == "manual_pause" {
						expectedStatus = "verification_failed"
						if control.state.Channels[0].Status != 2 || control.state.Channels[0].Priority != 99 {
							t.Fatal("manual change overwritten")
						}
					}
					if scenario == "manual_config" {
						expectedStatus = "verification_failed"
						if control.state.GroupRatios["default"] != 2 {
							t.Fatal("manual configuration overwritten")
						}
					}
					if scenario == "manual_credential" {
						expectedStatus = "verification_failed"
						require.Equal(t, strings.Repeat("b", 64), control.state.Channels[0].NativeConfigurationVersion)
					}
					if scenario == "uncommitted" {
						expectedStatus, expectedWrites = "cancelled", 0
					}
					if execution.Status != expectedStatus || control.writes != expectedWrites {
						t.Fatalf("status=%s writes=%d", execution.Status, control.writes)
					}
					again, err := service.ExecuteNative(ctx, plan.ID, 0, "newapi:1", []byte(prepared.Body), true)
					if err != nil || again.ID != execution.ID || control.writes != expectedWrites {
						t.Fatalf("replay duplicated run: %#v %v", again, err)
					}
					var count int64
					if err := db.Model(&storage.StrategyExecutionRun{}).Where("plan_id = ?", plan.ID).Count(&count).Error; err != nil || count != 1 {
						t.Fatalf("run count=%d err=%v", count, err)
					}
				})
			}
		})
	}
}

func (f *fakeControl) ReadControlState(context.Context) (*downstream.ControlState, error) {
	copy := f.state
	copy.Hash = fakeStateHash(copy)
	return &copy, nil
}

func (f *fakeControl) UpdateChannelControl(_ context.Context, change downstream.ChannelControlChange) error {
	for i := range f.state.Channels {
		if f.state.Channels[i].ID == change.ID {
			if change.Priority != nil {
				f.state.Channels[i].Priority = *change.Priority
			}
			if change.Weight != nil {
				f.state.Channels[i].Weight = *change.Weight
			}
		}
	}
	return nil
}

func (f *fakeControl) UpdateGroupRatio(_ context.Context, group string, ratio float64, _ string) error {
	f.state.GroupRatios[group] = ratio
	return nil
}

func fakeStateHash(state downstream.ControlState) string {
	data, _ := json.Marshal(struct {
		Channels []downstream.RemoteChannel
		Ratios   map[string]float64
	}{state.Channels, state.GroupRatios})
	return digest(string(data))
}

func openStrategyTestDB(t *testing.T) (*storage.Strategies, *storage.Margins, *storage.Downstreams, *storage.Rates, *storage.Channels, *storage.Health) {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "strategy.db")})
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })
	return storage.NewStrategies(db), storage.NewMargins(db), storage.NewDownstreams(db), storage.NewRates(db), storage.NewChannels(db), storage.NewHealth(db)
}

func TestPlanReturnsEmptyCollectionsInsteadOfNull(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	plan := &storage.RecommendationPlan{
		PolicyID:       1,
		Status:         "no_change",
		Trigger:        "test",
		PlannerVersion: 1,
		ObservationAt:  time.Now(),
		ValidUntil:     time.Now().Add(30 * time.Minute),
		BaseStateHash:  "state",
		InputDigest:    "input",
		PlanDigest:     "plan",
		Confidence:     "high",
		SummaryJSON:    `{"groups":[]}`,
	}
	if err := repo.CreatePlan(plan, nil, nil); err != nil {
		t.Fatal(err)
	}

	detail, err := (&Service{repo: repo}).Plan(plan.ID)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(detail)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatal(err)
	}
	if string(payload["actions"]) != "[]" {
		t.Fatalf("actions must serialize as an empty array, got %s", payload["actions"])
	}
	if string(payload["scenarios"]) != "[]" {
		t.Fatalf("scenarios must serialize as an empty array, got %s", payload["scenarios"])
	}
}

func defaultPolicyUpdate(policy storage.StrategyPolicy) PolicyUpdate {
	return PolicyUpdate{
		Enabled: policy.Enabled, Mode: policy.Mode,
		TargetMargin: policy.TargetMargin, BandLow: policy.BandLow,
		BandHigh: policy.BandHigh, HardFloor: policy.HardFloor,
		PriceControlMode: policy.PriceControlMode, TargetDeadband: policy.TargetDeadband,
		RaiseWindowMinutes: policy.RaiseWindowMinutes, LowerWindowMinutes: policy.LowerWindowMinutes,
		LowerStableWindowMinutes: policy.LowerStableWindowMinutes, LowerConfirmations: policy.LowerConfirmations,
		MinRatioChangePct:    policy.MinRatioChangePct,
		RaiseCooldownMinutes: policy.RaiseCooldownMinutes, LowerCooldownMinutes: policy.LowerCooldownMinutes,
		RaiseMinCoverage: policy.RaiseMinCoverage, LowerMinCoverage: policy.LowerMinCoverage, MinRevenue: policy.MinRevenue,
		DailyMaxRaisePct: policy.DailyMaxRaisePct, DailyMaxLowerPct: policy.DailyMaxLowerPct,
		MaxConsecutiveRaises: policy.MaxConsecutiveRaises, MaxConsecutiveLowers: policy.MaxConsecutiveLowers,
		RaiseToLowerLockMinutes: policy.RaiseToLowerLockMinutes, LowerToRaiseLockMinutes: policy.LowerToRaiseLockMinutes,
		EmergencyRaiseEnabled: policy.EmergencyRaiseEnabled, EmergencyMargin: policy.EmergencyMargin,
		EmergencyMaxRaisePct: policy.EmergencyMaxRaisePct,
		MaxPrimaryShare:      policy.MaxPrimaryShare, MinPrimaryChannels: policy.MinPrimaryChannels,
		MaxRaisePct: policy.MaxRaisePct, MaxLowerPct: policy.MaxLowerPct,
		PriceGain: policy.PriceGain, RatioPrecision: policy.RatioPrecision,
		AutoWeight: policy.AutoWeight, AutoPriority: policy.AutoPriority,
		EnforceModelCoverage: policy.EnforceModelCoverage,
		AutoHealthFailover:   policy.AutoHealthFailover,
		AutoRaisePrice:       policy.AutoRaisePrice, AutoLowerPrice: policy.AutoLowerPrice,
		CooldownMinutes: policy.CooldownMinutes,
		EventTriggers:   policy.EventTriggers, EventDebounceSecs: policy.EventDebounceSecs,
		GroupTargetMargins: policy.GroupTargetMargins,
		GroupBandLows:      policy.GroupBandLows, GroupBandHighs: policy.GroupBandHighs,
		GroupPriceControls: policy.GroupPriceControls,
	}
}

func TestSelectCoveringCandidatesCanSkipModelCoverage(t *testing.T) {
	required := map[string]struct{}{"model-a": {}, "model-b": {}}
	full := candidateInfo{
		channel:         downstream.RemoteChannel{ID: 1, Name: "full"},
		costRate:        0.90,
		supportedModels: map[string]struct{}{"model-a": {}, "model-b": {}},
		healthRank:      3,
	}
	cheapPartial := candidateInfo{
		channel:         downstream.RemoteChannel{ID: 2, Name: "cheap-partial"},
		costRate:        0.10,
		supportedModels: map[string]struct{}{"model-a": {}},
		healthRank:      3,
	}
	candidates := []candidateInfo{full, cheapPartial}

	selected := selectCoveringCandidates(candidates, required, 1, true)
	if len(selected) != 1 || selected[0].channel.ID != full.channel.ID {
		t.Fatalf("coverage-enforced selection = %#v, want full candidate", selected)
	}
	selected = selectCoveringCandidates(candidates, required, 1, false)
	if len(selected) != 1 || selected[0].channel.ID != cheapPartial.channel.ID {
		t.Fatalf("coverage-skipped selection = %#v, want cheap partial candidate", selected)
	}
}

func TestUpdatePolicyValidatesAndPersistsGroupTargetMargins(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	policy, err := repo.EnsureDefaultPolicy()
	if err != nil {
		t.Fatal(err)
	}
	input := defaultPolicyUpdate(*policy)
	input.GroupTargetMargins = map[string]float64{" vip ": 0.25}
	input.GroupBandLows = map[string]float64{" vip ": 0.20}
	input.GroupBandHighs = map[string]float64{" vip ": 0.30}
	input.EnforceModelCoverage = false
	input.PriceControlMode = "target"
	input.TargetDeadband = 0.02
	input.RaiseWindowMinutes = 120
	input.LowerStableWindowMinutes = 720
	input.LowerConfirmations = 3
	input.MinRatioChangePct = 0.015
	input.RaiseCooldownMinutes = 20
	input.LowerCooldownMinutes = 90
	input.RaiseMinCoverage = 0.60
	input.LowerMinCoverage = 0.95
	input.MinRevenue = 12.5
	input.DailyMaxRaisePct = 0.12
	input.DailyMaxLowerPct = 0.04
	input.MaxConsecutiveRaises = 4
	input.MaxConsecutiveLowers = 2
	input.RaiseToLowerLockMinutes = 180
	input.LowerToRaiseLockMinutes = 75
	input.EmergencyRaiseEnabled = true
	input.EmergencyMargin = 0.08
	input.EmergencyMaxRaisePct = 0.10
	groupWindow, groupAutoLower := 240, true
	input.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{
		" vip ": {LowerWindowMinutes: &groupWindow, AutoLowerPrice: &groupAutoLower},
	}
	updated, err := (&Service{repo: repo}).UpdatePolicy(input)
	if err != nil {
		t.Fatal(err)
	}
	if len(updated.GroupTargetMargins) != 1 || updated.GroupTargetMargins["vip"] != 0.25 {
		t.Fatalf("group target margins = %#v", updated.GroupTargetMargins)
	}
	if updated.GroupBandLows["vip"] != 0.20 || updated.GroupBandHighs["vip"] != 0.30 {
		t.Fatalf("group margin band = %#v / %#v", updated.GroupBandLows, updated.GroupBandHighs)
	}
	if updated.EnforceModelCoverage {
		t.Fatal("enforce_model_coverage should persist as false")
	}
	if updated.PriceControlMode != "target" || updated.TargetDeadband != 0.02 {
		t.Fatalf("price control = %s / %f", updated.PriceControlMode, updated.TargetDeadband)
	}
	if updated.RaiseWindowMinutes != 120 || updated.LowerStableWindowMinutes != 720 || updated.LowerConfirmations != 3 || updated.MinRatioChangePct != 0.015 {
		t.Fatalf("price timing controls were not persisted: %#v", updated)
	}
	if updated.RaiseMinCoverage != 0.60 || updated.LowerMinCoverage != 0.95 || updated.MinRevenue != 12.5 || updated.DailyMaxRaisePct != 0.12 {
		t.Fatalf("price data controls were not persisted: %#v", updated)
	}
	if updated.GroupPriceControls["vip"].LowerWindowMinutes == nil || *updated.GroupPriceControls["vip"].LowerWindowMinutes != 240 {
		t.Fatalf("group price controls = %#v", updated.GroupPriceControls)
	}

	input = defaultPolicyUpdate(*updated)
	input.TargetDeadband = math.NaN()
	if _, err := (&Service{repo: repo}).UpdatePolicy(input); err == nil || !strings.Contains(err.Error(), "有限数") {
		t.Fatalf("non-finite policy error = %v", err)
	}

	input = defaultPolicyUpdate(*updated)
	invalidRevenue := math.Inf(1)
	input.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{"vip": {MinRevenue: &invalidRevenue}}
	if _, err := (&Service{repo: repo}).UpdatePolicy(input); err == nil || !strings.Contains(err.Error(), "有限数") {
		t.Fatalf("non-finite group policy error = %v", err)
	}

	input = defaultPolicyUpdate(*updated)
	input.GroupBandLows = map[string]float64{"vip": 0.26}
	if _, err := (&Service{repo: repo}).UpdatePolicy(input); err == nil || !strings.Contains(err.Error(), "硬底线") {
		t.Fatalf("invalid group margin band error = %v", err)
	}
}

func TestPreparePlanDigestSkipsFinalizedAndExpiredPlans(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	service := &Service{repo: repo}
	now := time.Now()

	rejected := &storage.RecommendationPlan{
		PolicyID:       1,
		Status:         "rejected",
		Trigger:        "test",
		PlannerVersion: 1,
		ObservationAt:  now.Add(-time.Minute),
		ValidUntil:     now.Add(time.Hour),
		BaseStateHash:  "state",
		InputDigest:    "input",
		PlanDigest:     "content",
		Confidence:     "high",
		SummaryJSON:    `{"groups":[]}`,
	}
	if err := repo.CreatePlan(rejected, nil, nil); err != nil {
		t.Fatal(err)
	}

	replacement := *rejected
	replacement.ID = 0
	replacement.Status = "ready"
	replacement.ObservationAt = now
	replacement.ValidUntil = now.Add(time.Hour)
	replacement.CreatedAt = time.Time{}
	replacement.UpdatedAt = time.Time{}
	existing, err := service.preparePlanDigest(&replacement, now)
	if err != nil {
		t.Fatal(err)
	}
	if existing != nil {
		t.Fatalf("finalized plan was reused: %#v", existing)
	}
	if replacement.PlanDigest == rejected.PlanDigest {
		t.Fatal("replacement plan did not receive a derived digest")
	}
	if err := repo.CreatePlan(&replacement, nil, nil); err != nil {
		t.Fatal(err)
	}

	sameEvaluation := *rejected
	sameEvaluation.ID = 0
	sameEvaluation.Status = "ready"
	sameEvaluation.ObservationAt = now.Add(time.Minute)
	sameEvaluation.ValidUntil = now.Add(time.Hour)
	sameEvaluation.CreatedAt = time.Time{}
	sameEvaluation.UpdatedAt = time.Time{}
	existing, err = service.preparePlanDigest(&sameEvaluation, now)
	if err != nil {
		t.Fatal(err)
	}
	if existing == nil || existing.ID != replacement.ID {
		t.Fatalf("active replacement was not reused: %#v", existing)
	}

	expired := &storage.RecommendationPlan{
		PolicyID:       1,
		Status:         "ready",
		Trigger:        "test",
		PlannerVersion: 1,
		ObservationAt:  now.Add(-time.Hour),
		ValidUntil:     now.Add(-time.Minute),
		BaseStateHash:  "other-state",
		InputDigest:    "other-input",
		PlanDigest:     "expired-content",
		Confidence:     "high",
		SummaryJSON:    `{"groups":[]}`,
	}
	if err := repo.CreatePlan(expired, nil, nil); err != nil {
		t.Fatal(err)
	}
	afterExpiry := *expired
	afterExpiry.ID = 0
	afterExpiry.ObservationAt = now
	afterExpiry.ValidUntil = now.Add(time.Hour)
	afterExpiry.CreatedAt = time.Time{}
	afterExpiry.UpdatedAt = time.Time{}
	existing, err = service.preparePlanDigest(&afterExpiry, now)
	if err != nil {
		t.Fatal(err)
	}
	if existing != nil || afterExpiry.PlanDigest == expired.PlanDigest {
		t.Fatalf("expired plan was reused: existing=%#v digest=%q", existing, afterExpiry.PlanDigest)
	}
}

func newBlockedExecutionFixture(t *testing.T, validUntil time.Time, baseHash string, manualOverrideAllowed bool) (*Service, *storage.Strategies, *fakeControl, uint, uint, uint) {
	t.Helper()
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	control := &fakeControl{state: downstream.ControlState{
		GroupRatios: map[string]float64{"default": 1},
		Channels: []downstream.RemoteChannel{
			{ID: 11, Name: "unknown-primary", Status: 1, Priority: 10, Weight: 50, Groups: []string{"default"}},
			{ID: 12, Name: "healthy-secondary", Status: 1, Priority: 11, Weight: 50, Groups: []string{"default"}},
		},
	}}
	state, err := control.ReadControlState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if baseHash == "" {
		baseHash = state.Hash
	}
	plan := &storage.RecommendationPlan{
		PolicyID:       1,
		Status:         "approval_required",
		Trigger:        "test",
		PlannerVersion: 1,
		ObservationAt:  time.Now(),
		ValidUntil:     validUntil,
		BaseStateHash:  baseHash,
		InputDigest:    fmt.Sprintf("input-%d", time.Now().UnixNano()),
		PlanDigest:     fmt.Sprintf("plan-%d", time.Now().UnixNano()),
		Confidence:     "medium",
		SummaryJSON:    "{}",
	}
	actions := []storage.RecommendationAction{
		{
			Sequence:              1,
			ActionType:            "set_weight",
			Status:                "pending",
			RiskLevel:             2,
			ScopeType:             "downstream_channel",
			ScopeID:               "11",
			ReasonCode:            "health_unknown",
			BeforeJSON:            `{"weight":50}`,
			AfterJSON:             `{"weight":80}`,
			ImpactJSON:            `{}`,
			BlockedReason:         "当前主渠道健康状态未知，切换需要人工确认",
			ManualOverrideAllowed: manualOverrideAllowed,
		},
		{
			Sequence:     2,
			ActionType:   "set_priority",
			Status:       "pending",
			RiskLevel:    2,
			ScopeType:    "downstream_channel",
			ScopeID:      "12",
			ReasonCode:   "test",
			BeforeJSON:   `{"priority":11}`,
			AfterJSON:    `{"priority":12}`,
			ImpactJSON:   `{}`,
			AutoEligible: true,
		},
	}
	if err := repo.CreatePlan(plan, actions, nil); err != nil {
		t.Fatal(err)
	}
	storedActions, err := repo.Actions(plan.ID)
	if err != nil || len(storedActions) != 2 {
		t.Fatalf("stored actions = %#v, err = %v", storedActions, err)
	}
	service := &Service{repo: repo, control: control}
	return service, repo, control, plan.ID, storedActions[0].ID, storedActions[1].ID
}

func TestConfirmAndExecuteActionRequiresExplicitConfirmation(t *testing.T) {
	service, repo, control, planID, blockedActionID, otherActionID := newBlockedExecutionFixture(t, time.Now().Add(time.Hour), "", true)

	if _, err := service.ExecuteAction(context.Background(), planID, blockedActionID, "operator"); err == nil {
		t.Fatal("expected blocked action to require manual confirmation")
	}
	if control.state.Channels[0].Weight != 50 {
		t.Fatal("blocked action changed downstream state before confirmation")
	}

	run, err := service.ConfirmAndExecuteAction(context.Background(), planID, blockedActionID, "auditor", "已人工核验状态，同意调整")
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "applied" || len(run.Steps) != 1 {
		t.Fatalf("execution = %#v", run)
	}
	if control.state.Channels[0].Weight != 80 || control.state.Channels[1].Priority != 11 {
		t.Fatalf("downstream state after confirmation = %#v", control.state)
	}

	action, err := repo.Action(planID, blockedActionID)
	if err != nil {
		t.Fatal(err)
	}
	if action.Status != "applied" || action.ExecutedBy != "auditor" || action.ConfirmedBy != "auditor" || action.ConfirmedAt == nil {
		t.Fatalf("confirmation audit = %#v", action)
	}
	if action.ConfirmationReason != "已人工核验状态，同意调整" || action.BlockedReason == "" {
		t.Fatalf("confirmation details = %#v", action)
	}
	other, err := repo.Action(planID, otherActionID)
	if err != nil {
		t.Fatal(err)
	}
	if other.Status == "applied" {
		t.Fatal("manual confirmation executed another action")
	}
}

func TestConfirmAndExecuteActionRejectsNonOverridableGate(t *testing.T) {
	service, repo, control, planID, actionID, _ := newBlockedExecutionFixture(t, time.Now().Add(time.Hour), "", false)

	if _, err := service.ConfirmAndExecuteAction(context.Background(), planID, actionID, "auditor", "接受风险"); err == nil {
		t.Fatal("expected non-overridable strategy gate to reject confirmation")
	}
	if control.state.Channels[0].Weight != 50 {
		t.Fatal("non-overridable action changed downstream state")
	}
	action, err := repo.Action(planID, actionID)
	if err != nil {
		t.Fatal(err)
	}
	if action.ConfirmedAt != nil || action.Status == "applied" {
		t.Fatalf("non-overridable action was confirmed: %#v", action)
	}
}

func TestConfirmAndExecuteActionRejectsExpiredOrConflictedPlan(t *testing.T) {
	t.Run("expired", func(t *testing.T) {
		service, repo, _, planID, actionID, _ := newBlockedExecutionFixture(t, time.Now().Add(-time.Minute), "", true)
		if _, err := service.ConfirmAndExecuteAction(context.Background(), planID, actionID, "auditor", "已核验"); err == nil {
			t.Fatal("expected expired plan to be rejected")
		}
		action, err := repo.Action(planID, actionID)
		if err != nil {
			t.Fatal(err)
		}
		if action.ConfirmedAt != nil {
			t.Fatal("expired plan recorded a confirmation")
		}
	})

	t.Run("conflicted", func(t *testing.T) {
		service, repo, _, planID, actionID, _ := newBlockedExecutionFixture(t, time.Now().Add(time.Hour), "stale-hash", true)
		if _, err := service.ConfirmAndExecuteAction(context.Background(), planID, actionID, "auditor", "已核验"); err == nil {
			t.Fatal("expected stale downstream state to be rejected")
		}
		action, err := repo.Action(planID, actionID)
		if err != nil {
			t.Fatal(err)
		}
		if action.ConfirmedAt != nil {
			t.Fatal("conflicted plan recorded a confirmation")
		}
		plan, err := repo.Plan(planID)
		if err != nil || plan.Status != "conflicted" {
			t.Fatalf("conflicted plan = %#v, err = %v", plan, err)
		}
	})
}

func TestEvaluateCreatesStaticProfitPlan(t *testing.T) {
	repo, margins, downstreams, rates, channels, health := openStrategyTestDB(t)
	item := &storage.Downstream{Name: "test", Type: "newapi", SiteURL: "https://example.com", UserID: "1", AccessTokenCipher: "x", Enabled: true}
	if err := downstreams.Create(item); err != nil {
		t.Fatal(err)
	}
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamID: item.ID, DownstreamChannelID: 11, DownstreamChannelName: "cheap", UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up", UpstreamKeyStatus: "active"},
		{DownstreamID: item.ID, DownstreamChannelID: 12, DownstreamChannelName: "expensive", UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up", UpstreamKeyStatus: "active"},
	}
	control := &fakeControl{state: downstream.ControlState{GroupRatios: map[string]float64{"default": 1}, Channels: []downstream.RemoteChannel{
		{ID: 11, Name: "cheap", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[0]},
		{ID: 12, Name: "expensive", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[1]},
	}}}
	now := time.Now()
	if err := health.SyncTargets(item.ID, []storage.HealthTarget{
		{DownstreamChannelID: 11, Name: "cheap", RemoteStatus: 1, Enabled: true},
		{DownstreamChannelID: 12, Name: "expensive", RemoteStatus: 1, Enabled: true},
	}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := health.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		if _, err := health.SaveSnapshot(&storage.HealthSnapshot{
			TargetID: target.ID, State: storage.HealthStateHealthy, Reason: "test",
			StateSince: now, WindowStart: now.Add(-time.Hour), WindowEnd: now, EvaluatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// 构造 8 个连续小时分桶的稳定历史。本用例验证的是“同组路由+价格动作
	// 必须原子执行”，而不是定价门槛，因此这里刻意让每个分桶的利润率与
	// 过去一致（variance 恒为 1.0、分散度 0），从而把“证据是否充分”这个
	// 变量从用例中排除掉：只有真实可信的历史才允许自动执行。
	// 早期版本只有 2 行、同属 1 个小时分桶——那正是线上 0.17→0.11 事故的
	// 数据形态，新门槛会（正确地）拒绝自动执行它。
	facts := make([]storage.MarginFact, 0, 16)
	for offset := 0; offset < 8; offset++ {
		end := now.Add(-time.Duration(offset) * time.Hour)
		start := end.Add(-time.Hour)
		facts = append(facts,
			storage.MarginFact{BucketStart: start, BucketEnd: end, DownstreamID: item.ID, DownstreamChannelID: 11, DownstreamChannelName: "cheap", DownstreamGroup: "default", ModelName: "gpt-4o", UpstreamChannelID: 1, UpstreamKeyID: 1, Revenue: 100, Cost: 70, ExpectedRevenue: 100, ExpectedCost: 70, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: end},
			storage.MarginFact{BucketStart: start, BucketEnd: end, DownstreamID: item.ID, DownstreamChannelID: 12, DownstreamChannelName: "expensive", DownstreamGroup: "default", ModelName: "gpt-4o", UpstreamChannelID: 2, UpstreamKeyID: 2, Revenue: 100, Cost: 90, ExpectedRevenue: 100, ExpectedCost: 90, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: end},
		)
	}
	if err := margins.UpsertFacts(facts); err != nil {
		t.Fatal(err)
	}
	service, err := NewService(repo, margins, downstreams, rates, channels, health, control, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := service.Evaluate(context.Background(), "test")
	if err != nil {
		t.Fatal(err)
	}
	if plan.Summary["health_signals_used"] != true {
		t.Fatalf("health signals were not used: %#v", plan.Summary)
	}
	if len(plan.Actions) == 0 {
		t.Fatal("expected recommendation actions")
	}
	var routingAction *ActionView
	for index := range plan.Actions {
		action := &plan.Actions[index]
		if action.ActionType == "set_priority" || action.ActionType == "set_weight" {
			t.Fatalf("routing field was not grouped: %#v", action)
		}
		if action.ActionType == "set_group_routing" {
			if routingAction != nil {
				t.Fatal("same group produced more than one routing action")
			}
			routingAction = action
		}
	}
	if routingAction == nil {
		t.Fatal("expected grouped routing action")
	}
	if values, ok := routingAction.After["channels"].([]any); !ok || len(values) != 2 {
		t.Fatalf("grouped routing channels = %#v", routingAction.After["channels"])
	}
	if len(plan.Scenarios) != 3 {
		t.Fatalf("scenario count = %d", len(plan.Scenarios))
	}
	state, err := control.ReadControlState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	policy, err := repo.Policy()
	if err != nil {
		t.Fatal(err)
	}
	withoutHour, _, _, err := service.buildPlan(*policy, state, facts, nil, nil, healthSummary{used: false}, "test", now)
	if err != nil {
		t.Fatal(err)
	}
	var summary struct {
		Groups []struct {
			HourMargin *float64 `json:"hour_margin"`
		} `json:"groups"`
	}
	if err := json.Unmarshal([]byte(withoutHour.SummaryJSON), &summary); err != nil {
		t.Fatalf("summary with empty hour window is invalid JSON: %q: %v", withoutHour.SummaryJSON, err)
	}
	if len(summary.Groups) != 1 || summary.Groups[0].HourMargin != nil {
		t.Fatalf("summary hour margin = %#v", summary.Groups)
	}
	run, err := service.ExecuteAction(context.Background(), plan.ID, routingAction.ID, "test")
	if err != nil {
		t.Fatal(err)
	}
	bundleActionCount := 0
	for _, action := range plan.Actions {
		if action.ExecutionGroup == routingAction.ExecutionGroup && action.ActionType != "notify_only" {
			bundleActionCount++
		}
	}
	if run.Status != "applied" || len(run.Steps) != bundleActionCount {
		t.Fatalf("execution = %#v", run)
	}
	completed, err := service.Plan(plan.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != "applied" {
		t.Fatalf("plan status after atomic execution = %s", completed.Status)
	}
	for _, action := range completed.Actions {
		if action.ExecutionGroup == routingAction.ExecutionGroup && action.ActionType != "notify_only" {
			if action.Status != "applied" || action.ExecutedBy != "test" || action.ExecutionRunID == nil {
				t.Fatalf("atomic action execution audit was not persisted: %#v", action)
			}
		}
	}
}

func TestExecuteSkipsBlockedIndependentBundle(t *testing.T) {
	service, repo, control, planID, blockedActionID, otherActionID := newBlockedExecutionFixture(t, time.Now().Add(time.Hour), "", true)

	run, err := service.Execute(context.Background(), planID, "scheduler")
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "applied" || len(run.Steps) != 1 {
		t.Fatalf("execution = %#v", run)
	}
	if control.state.Channels[0].Weight != 50 || control.state.Channels[1].Priority != 12 {
		t.Fatalf("independent bundle execution changed unexpected state: %#v", control.state)
	}
	blockedAction, err := repo.Action(planID, blockedActionID)
	if err != nil {
		t.Fatal(err)
	}
	otherAction, err := repo.Action(planID, otherActionID)
	if err != nil {
		t.Fatal(err)
	}
	if blockedAction.Status == "applied" || otherAction.Status != "applied" {
		t.Fatalf("action states = blocked %#v, other %#v", blockedAction, otherAction)
	}
	plan, err := repo.Plan(planID)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Status != "applied_with_blocks" {
		t.Fatalf("plan status = %s, want applied_with_blocks", plan.Status)
	}
}

func TestAutomaticExecutionRetriesReusedPlanAfterCooldown(t *testing.T) {
	service, repo, control, planID, _, _ := newBlockedExecutionFixture(t, time.Now().Add(time.Hour), "", true)
	policy := storage.DefaultStrategyPolicy()
	policy.Mode = "execute"
	policy.CooldownMinutes = 30
	now := time.Now()
	finishedAt := now
	previous := &storage.StrategyExecutionRun{
		PlanID:           planID + 1000,
		Status:           "applied",
		StartedAt:        now.Add(-time.Minute),
		FinishedAt:       &finishedAt,
		InitialStateHash: "previous",
	}
	if err := repo.CreateRun(previous); err != nil {
		t.Fatal(err)
	}

	detail, err := service.Plan(planID)
	if err != nil {
		t.Fatal(err)
	}
	deferred := service.maybeExecuteAutomatically(context.Background(), policy, detail, now)
	if deferred.Status != "approval_required" || control.state.Channels[1].Priority != 11 {
		t.Fatalf("cooldown did not defer automatic execution: plan=%#v state=%#v", deferred, control.state)
	}
	if !strings.Contains(deferred.BlockedReason, "1 个动作被门禁阻止") || !strings.Contains(deferred.BlockedReason, "自动执行冷却至") {
		t.Fatalf("cooldown reason did not preserve strategy block: %q", deferred.BlockedReason)
	}

	finishedAt = now.Add(-31 * time.Minute)
	previous.FinishedAt = &finishedAt
	if err := repo.SaveRun(previous); err != nil {
		t.Fatal(err)
	}
	reused, err := service.Plan(planID)
	if err != nil {
		t.Fatal(err)
	}
	applied := service.maybeExecuteAutomatically(context.Background(), policy, reused, now)
	if applied.Status != "applied_with_blocks" || control.state.Channels[1].Priority != 12 {
		t.Fatalf("reused plan was not executed after cooldown: plan=%#v state=%#v", applied, control.state)
	}
	if applied.BlockedReason != "1 个动作被门禁阻止" {
		t.Fatalf("stale cooldown reason remained after execution: %q", applied.BlockedReason)
	}
}

func TestCandidatesRespectHealthStates(t *testing.T) {
	service := &Service{}
	now := time.Now()
	channels := []downstream.RemoteChannel{
		{ID: 11, Name: "healthy", Status: 1, Models: "gpt-4o", Priority: 10, Groups: []string{"default"}},
		{ID: 12, Name: "degraded", Status: 1, Models: "gpt-4o", Priority: 10, Groups: []string{"default"}},
		{ID: 13, Name: "open", Status: 1, Models: "gpt-4o", Priority: 10, Groups: []string{"default"}},
		{ID: 14, Name: "manual-off", Status: 1, Models: "gpt-4o", Priority: 10, Groups: []string{"default"}},
	}
	bindings := make([]storage.DownstreamKeyBinding, len(channels))
	facts := make([]storage.MarginFact, 0, len(channels))
	for index, channel := range channels {
		bindings[index] = storage.DownstreamKeyBinding{DownstreamChannelID: channel.ID, UpstreamChannelID: uint(index + 1), UpstreamKeyID: int64(index + 1), UpstreamKeyGroup: "up"}
		channels[index].Binding = &bindings[index]
		facts = append(facts, storage.MarginFact{
			DownstreamChannelID: channel.ID, DownstreamGroup: "default", ModelName: "gpt-4o",
			Revenue: 100, Cost: float64(60 + index*5), ExpectedRevenue: 100, ExpectedCost: float64(60 + index*5),
			Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now,
		})
	}
	signals := map[int64]channelHealth{
		11: {state: storage.HealthStateHealthy, reason: "正常"},
		12: {state: storage.HealthStateDegraded, reason: "错误率偏高"},
		13: {state: storage.HealthStateOpen, reason: "不可用"},
		14: {state: storage.HealthStateManualOff, reason: "手动停用"},
	}
	candidates, excluded := service.candidatesForGroup("default", 1, 10, map[string]struct{}{"gpt-4o": {}}, channels, facts, signals, channelModelPolicy{}, now)
	if excluded != 2 {
		t.Fatalf("health excluded = %d, want 2", excluded)
	}
	if len(candidates) != 2 {
		t.Fatalf("candidate count = %d, want 2", len(candidates))
	}
	if candidates[0].channel.ID != 11 || candidates[1].channel.ID != 12 {
		t.Fatalf("candidates = %#v", candidates)
	}
	if candidates[1].healthAuto {
		t.Fatal("degraded candidate must not be auto eligible")
	}
}

func TestUnknownHealthBlocksWhenNoStableCandidateExists(t *testing.T) {
	now := time.Now()
	binding := storage.DownstreamKeyBinding{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up"}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"default": 1},
		Channels: []downstream.RemoteChannel{{
			ID: 11, Name: "unknown", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100,
			Groups: []string{"default"}, Binding: &binding,
		}},
		Hash: "state",
	}
	facts := []storage.MarginFact{{
		DownstreamChannelID: 11, DownstreamGroup: "default", ModelName: "gpt-4o",
		Revenue: 100, Cost: 70, ExpectedRevenue: 100, ExpectedCost: 70,
		Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now,
	}}
	policy := storage.DefaultStrategyPolicy()
	service := &Service{}
	plan, actions, _, err := service.buildPlan(policy, state, facts, nil, map[int64]channelHealth{
		11: {state: storage.HealthStateUnknown, reason: "暂无快照"},
	}, healthSummary{used: true, configured: 1, unknown: 1}, "test", now)
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != 1 || actions[0].ActionType != "set_group_routing" {
		t.Fatalf("actions = %#v", actions)
	}
	if actions[0].AutoEligible || actions[0].BlockedReason == "" || !actions[0].ManualOverrideAllowed {
		t.Fatalf("health block action = %#v", actions[0])
	}
	if plan.SummaryJSON == "" {
		t.Fatal("expected summary JSON")
	}
}

func TestMissingHealthSignalBlocksAutomaticPrimaryDemotion(t *testing.T) {
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up"},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up"},
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"default": 1},
		Channels: []downstream.RemoteChannel{
			{ID: 11, Name: "unmonitored-primary", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[0]},
			{ID: 12, Name: "healthy-alternative", Status: 1, Models: "gpt-4o", Priority: 9, Weight: 100, Groups: []string{"default"}, Binding: &bindings[1]},
		},
		Hash: "state",
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "default", ModelName: "gpt-4o", Revenue: 100, Cost: 70, ExpectedRevenue: 100, ExpectedCost: 70, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "default", ModelName: "gpt-4o", Revenue: 100, Cost: 75, ExpectedRevenue: 100, ExpectedCost: 75, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}

	_, actions, _, err := (&Service{}).buildPlan(
		storage.DefaultStrategyPolicy(),
		state,
		facts,
		nil,
		map[int64]channelHealth{
			12: {state: storage.HealthStateHealthy, reason: "正常"},
		},
		healthSummary{used: true, configured: 1, healthy: 1, unknown: 1},
		"test",
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range actions {
		if action.ActionType != "set_group_routing" {
			continue
		}
		if action.AutoEligible || action.BlockedReason == "" || !action.ManualOverrideAllowed {
			t.Fatalf("missing-signal primary demotion must require approval: %#v", action)
		}
		return
	}
	t.Fatalf("expected routing action, got %#v", actions)
}

func TestDegradedPrimaryCanAutomaticallyFailOverToHealthyChannel(t *testing.T) {
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up"},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up"},
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"default": 1},
		Channels: []downstream.RemoteChannel{
			{ID: 11, Name: "degraded-primary", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[0]},
			{ID: 12, Name: "healthy-secondary", Status: 1, Models: "gpt-4o", Priority: 9, Weight: 100, Groups: []string{"default"}, Binding: &bindings[1]},
		},
		Hash: "state",
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "default", ModelName: "gpt-4o", Revenue: 100, Cost: 70, ExpectedRevenue: 100, ExpectedCost: 70, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "default", ModelName: "gpt-4o", Revenue: 100, Cost: 75, ExpectedRevenue: 100, ExpectedCost: 75, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}
	policy := storage.DefaultStrategyPolicy()
	policy.Mode = "execute"
	policy.MinPrimaryChannels = 1
	policy.MaxPrimaryShare = 1
	policy.AutoHealthFailover = true

	plan, actions, _, err := (&Service{}).buildPlan(policy, state, facts, nil, map[int64]channelHealth{
		11: {state: storage.HealthStateDegraded, reason: "错误率偏高"},
		12: {state: storage.HealthStateHealthy, reason: "正常"},
	}, healthSummary{used: true, configured: 2, healthy: 1, degraded: 1}, "test", now)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Status != "ready" {
		t.Fatalf("health failover plan status = %s", plan.Status)
	}
	for _, action := range actions {
		if action.ActionType != "set_group_routing" {
			continue
		}
		if !action.AutoEligible || action.RiskLevel != 2 || action.ReasonCode != "health_failover" || action.BlockedReason != "" {
			t.Fatalf("health failover action = %#v", action)
		}
		return
	}
	t.Fatalf("expected health failover action, got %#v", actions)
}

func TestDegradedCandidateRequiresApproval(t *testing.T) {
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up"},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up"},
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"default": 1},
		Channels: []downstream.RemoteChannel{
			{ID: 11, Name: "healthy", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[0]},
			{ID: 12, Name: "degraded", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[1]},
		},
		Hash: "state",
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "default", ModelName: "gpt-4o", Revenue: 100, Cost: 70, ExpectedRevenue: 100, ExpectedCost: 70, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "default", ModelName: "gpt-4o", Revenue: 100, Cost: 80, ExpectedRevenue: 100, ExpectedCost: 80, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}
	policy := storage.DefaultStrategyPolicy()
	_, actions, _, err := (&Service{}).buildPlan(policy, state, facts, nil, map[int64]channelHealth{
		11: {state: storage.HealthStateHealthy, reason: "正常"},
		12: {state: storage.HealthStateDegraded, reason: "错误率偏高"},
	}, healthSummary{used: true, configured: 2, healthy: 1, degraded: 1}, "test", now)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, action := range actions {
		if action.ActionType == "set_group_routing" && action.BlockedReason == "" && action.AutoEligible {
			t.Fatalf("degraded routing action must require approval: %#v", action)
		}
		if action.ActionType == "set_group_routing" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected routing action, got %#v", actions)
	}
}

func TestAllOpenChannelsProduceHealthNotice(t *testing.T) {
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up"},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up"},
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"default": 1},
		Channels: []downstream.RemoteChannel{
			{ID: 11, Name: "open-a", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[0]},
			{ID: 12, Name: "open-b", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[1]},
		},
		Hash: "state",
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "default", ModelName: "gpt-4o", Revenue: 100, Cost: 70, ExpectedRevenue: 100, ExpectedCost: 70, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "default", ModelName: "gpt-4o", Revenue: 100, Cost: 75, ExpectedRevenue: 100, ExpectedCost: 75, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}
	_, actions, _, err := (&Service{}).buildPlan(storage.DefaultStrategyPolicy(), state, facts, nil, map[int64]channelHealth{
		11: {state: storage.HealthStateOpen, reason: "不可用"},
		12: {state: storage.HealthStateOpen, reason: "不可用"},
	}, healthSummary{used: true, configured: 2, open: 2}, "test", now)
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != 1 || actions[0].ActionType != "notify_only" || actions[0].ReasonCode != "no_healthy_candidate" {
		t.Fatalf("actions = %#v", actions)
	}
}

func TestHistoricalOnlyGroupIsSkipped(t *testing.T) {
	now := time.Now()
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"current": 1, "retired": 1},
		Channels: []downstream.RemoteChannel{{
			ID: 11, Name: "current", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100,
			Groups: []string{"current"},
		}},
		Hash: "state",
	}
	facts := []storage.MarginFact{{
		DownstreamChannelID: 99, DownstreamGroup: "retired", ModelName: "gpt-4o",
		Revenue: 100, Cost: 70, ExpectedRevenue: 100, ExpectedCost: 70,
		Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now,
	}}

	plan, actions, _, err := (&Service{}).buildPlan(
		storage.DefaultStrategyPolicy(),
		state,
		facts,
		nil,
		nil,
		healthSummary{},
		"test",
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != 0 {
		t.Fatalf("historical-only group produced actions = %#v", actions)
	}
	if plan.Status != "no_change" {
		t.Fatalf("historical-only group plan status = %s", plan.Status)
	}
}

func TestCurrentGroupWithoutCandidateStillProducesNotice(t *testing.T) {
	now := time.Now()
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"current": 1},
		Channels: []downstream.RemoteChannel{{
			ID: 11, Name: "unbound", Status: 1, Models: "gpt-4o", Priority: 10, Weight: 100,
			Groups: []string{"current"},
		}},
		Hash: "state",
	}
	facts := []storage.MarginFact{{
		DownstreamChannelID: 11, DownstreamGroup: "current", ModelName: "gpt-4o",
		Revenue: 100, Cost: 70, ExpectedRevenue: 100, ExpectedCost: 70,
		Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now,
	}}

	_, actions, _, err := (&Service{}).buildPlan(
		storage.DefaultStrategyPolicy(),
		state,
		facts,
		nil,
		nil,
		healthSummary{},
		"test",
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != 1 || actions[0].ActionType != "notify_only" || actions[0].ReasonCode != "no_bound_candidate" {
		t.Fatalf("current group notice = %#v", actions)
	}
}

func TestMissingCostDataBlocksPlanAndRetainsRevenue(t *testing.T) {
	now := time.Now()
	state := &downstream.ControlState{GroupRatios: map[string]float64{"Plus": 0.17}, Channels: []downstream.RemoteChannel{{ID: 75, Status: 1, Groups: []string{"Plus"}}}, Hash: "state"}
	for _, quality := range []storage.MarginQuality{storage.MarginQualityIncomplete, storage.MarginQualityUnavailable} {
		t.Run(string(quality), func(t *testing.T) {
			facts := []storage.MarginFact{{DownstreamChannelID: 75, DownstreamGroup: "Plus", Revenue: 2.85, Quality: quality, SettlementStatus: "settled", UpdatedAt: now}}
			plan, actions, scenarios, err := (&Service{}).buildPlan(storage.DefaultStrategyPolicy(), state, facts, nil, nil, healthSummary{}, "test", now)
			require.NoError(t, err)
			require.Equal(t, "blocked", plan.Status)
			require.Equal(t, "low", plan.Confidence)
			require.Nil(t, plan.ExpectedMargin)
			require.Nil(t, plan.WorstMargin)
			require.Empty(t, scenarios)
			require.Len(t, actions, 1)
			require.Equal(t, "notify_only", actions[0].ActionType)
			require.Equal(t, "insufficient_cost_data", actions[0].ReasonCode)
			require.Equal(t, "Plus", actions[0].ScopeID)
			require.False(t, actions[0].AutoEligible)
			var summary struct {
				TotalRevenue    float64 `json:"total_revenue"`
				ModeledCoverage float64 `json:"modeled_revenue_coverage"`
				Complete        bool    `json:"scenario_coverage_complete"`
				Groups          []struct {
					Group   string `json:"group"`
					Blocked bool   `json:"blocked"`
				} `json:"groups"`
			}
			require.NoError(t, json.Unmarshal([]byte(plan.SummaryJSON), &summary))
			require.InDelta(t, 2.85, summary.TotalRevenue, 1e-9)
			require.Zero(t, summary.ModeledCoverage)
			require.False(t, summary.Complete)
			require.Len(t, summary.Groups, 1)
			require.Equal(t, "Plus", summary.Groups[0].Group)
			require.True(t, summary.Groups[0].Blocked)
		})
	}
}

func TestContractPricingWithoutUsage(t *testing.T) {
	for _, scenario := range []string{"lower", "raise", "incomplete", "high-confidence-required", "unknown-primary", "nan", "unhealthy", "confirmation", "daily-limit", "thin-calibration", "stable-calibration", "missing-group", "case-mismatch", "free-group", "unpriced-channel-group", "unselected-lower", "unselected-raise"} {
		t.Run(scenario, func(t *testing.T) {
			repo, _, _, _, _, _ := openStrategyTestDB(t)
			svc := &Service{repo: repo}
			now := time.Now()
			policy := storage.DefaultStrategyPolicy()
			policy.ID, policy.Mode = 1, "execute"
			policy.TargetMargin, policy.BandLow, policy.BandHigh = 0.35, 0.30, 0.40
			policy.AutoMinCostConfidence = "medium"
			policy.AutoLowerPrice, policy.AutoRaisePrice = true, true
			allow := true
			policy.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{"Plus": {AutoRaisePrice: &allow, AutoLowerPrice: &allow}}
			policy.LowerConfirmations = 1
			policy.MaxLowerPct, policy.MaxRaisePct, policy.PriceGain = 0.5, 0.5, 1
			policy.DailyMaxLowerPct = 0
			policy.MaxPrimaryShare, policy.MinPrimaryChannels = 1, 1
			binding := &storage.DownstreamKeyBinding{DownstreamChannelID: 1, UpstreamChannelID: 7, UpstreamKeyID: 8, UpstreamKeyGroup: "plus", UpstreamRatio: 0.05}
			state := &downstream.ControlState{Hash: "state", GroupRatios: map[string]float64{"Plus": 0.17}, Channels: []downstream.RemoteChannel{{ID: 1, Name: "known", Status: 1, Models: "fixture", Groups: []string{"Plus"}, Priority: 10, Weight: 90, Binding: binding}}}
			health := map[int64]channelHealth{1: {state: storage.HealthStateHealthy}}
			var facts []storage.MarginFact
			switch scenario {
			case "unselected-lower", "unselected-raise":
				policy.GroupPriceControls = nil
				if scenario == "unselected-raise" {
					binding.UpstreamRatio = 0.13
				}
			case "unpriced-channel-group":
				state.Channels[0].Groups = append(state.Channels[0].Groups, "ProPlus")
				state.Channels[0].NativeConfigurationVersion = strings.Repeat("a", 64)
			case "missing-group":
				delete(state.GroupRatios, "Plus")
			case "case-mismatch":
				state.GroupRatios = map[string]float64{"plus": 0.17}
			case "free-group":
				state.GroupRatios["Plus"] = 0
			case "raise":
				binding.UpstreamRatio = 0.13
			case "incomplete":
				facts = []storage.MarginFact{{DownstreamChannelID: 1, DownstreamGroup: "Plus", ModelName: "fixture", Revenue: 10, Quality: storage.MarginQualityIncomplete}}
			case "high-confidence-required":
				policy.AutoMinCostConfidence = "high"
			case "unknown-primary":
				state.Channels = append(state.Channels, downstream.RemoteChannel{ID: 2, Status: 1, Groups: []string{"Plus"}, Priority: 11})
			case "nan":
				binding.UpstreamRatio = math.NaN()
			case "unhealthy":
				health[1] = channelHealth{state: storage.HealthStateUnknown}
			case "confirmation":
				policy.LowerConfirmations = 3
			case "daily-limit":
				policy.DailyMaxLowerPct = 0.01
			case "thin-calibration", "stable-calibration":
				hours := 1
				if scenario == "stable-calibration" {
					hours = 16
				}
				for hour := range hours {
					end := now.Add(-time.Duration(hour+2) * time.Hour)
					facts = append(facts, storage.MarginFact{DownstreamChannelID: 1, DownstreamGroup: "Plus", ModelName: "fixture", BucketStart: end.Add(-time.Hour), BucketEnd: end, Revenue: 10, Cost: 0.7, ExpectedRevenue: 10, ExpectedCost: 1, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now})
				}
			}
			state.Hash = fakeStateHash(*state)
			if scenario == "unpriced-channel-group" {
				state.Hash = downstream.NativeRoutingStateHash(state, nil)
			}
			plan, actions, scenarios, err := svc.buildPlan(policy, state, facts, nil, health, healthSummary{used: true}, "test", now)
			require.NoError(t, err)
			if scenario == "missing-group" || scenario == "case-mismatch" || scenario == "free-group" {
				require.Empty(t, actions, "diagnostics must not become executable or blocking actions")
				groups := decodeMap(plan.SummaryJSON)["groups"].([]any)
				require.Len(t, groups, 1)
				group := groups[0].(map[string]any)
				require.Equal(t, "Plus", group["group"])
				require.Equal(t, true, group["blocked"])
				require.NotEmpty(t, group["blocked_reason"])
				if scenario == "free-group" {
					require.Equal(t, "free_group_pricing_disabled", group["reason_code"])
					require.Equal(t, true, group["group_ratio_configured"], "zero is configured free access, not a deleted group")
				} else {
					require.Equal(t, "missing_group_ratio", group["reason_code"])
					require.Equal(t, false, group["group_ratio_configured"])
				}
				require.Empty(t, scenarios)
				require.Equal(t, "no_change", plan.Status)
				return
			}
			if scenario == "unknown-primary" || scenario == "nan" {
				for _, action := range actions {
					require.NotEqual(t, "set_group_ratio", action.ActionType)
				}
				return
			}
			var price *storage.RecommendationAction
			for i := range actions {
				if actions[i].ActionType == "set_group_ratio" {
					price = &actions[i]
				}
			}
			require.NotNil(t, price)
			if scenario == "unpriced-channel-group" {
				require.Equal(t, "Plus", price.ScopeID)
				require.NoError(t, repo.SavePolicy(&policy))
				require.NoError(t, repo.CreatePlan(plan, actions, scenarios))
				control := &nativeStrategyFixture{fakeControl: fakeControl{state: *state}, commands: map[string]bool{}, pricing: true}
				svc.control = control
				command, err := svc.PrepareNativeExecution(t.Context(), plan.ID, price.ID, "newapi:1")
				require.NoError(t, err, "an unpriced membership must not poison an independent valid pricing action")
				var mutation nativedata.ControlCommand
				require.NoError(t, json.Unmarshal([]byte(command.Body), &mutation))
				require.NotNil(t, mutation.GroupRatios)
				require.Len(t, mutation.GroupRatios.Values, 1)
				require.Contains(t, mutation.GroupRatios.Values, "Plus")
				require.Zero(t, control.writes, "prepare stays read-only")
				oldPlan := *plan
				oldPlan.ID, oldPlan.Status, oldPlan.PlanDigest = 0, "ready", digest("old-unpriced-plan")
				oldAction := *price
				oldAction.ID, oldAction.PlanID, oldAction.ScopeID, oldAction.ExecutionGroup = 0, 0, "ProPlus", ""
				oldActions := []storage.RecommendationAction{oldAction}
				require.NoError(t, repo.CreatePlan(&oldPlan, oldActions, nil))
				_, err = svc.PrepareNativeExecution(t.Context(), oldPlan.ID, oldActions[0].ID, "newapi:1")
				require.ErrorContains(t, err, `"ProPlus"`)
				require.ErrorContains(t, err, "重新评估")
				require.Zero(t, control.writes, "old plans must still reject unconfigured pricing groups")
			}
			before := decodeMap(price.BeforeJSON)["ratio"].(float64)
			after := decodeMap(price.AfterJSON)["ratio"].(float64)
			if scenario == "raise" || scenario == "unselected-raise" {
				require.Greater(t, after, before)
			} else {
				require.Less(t, after, before)
				require.GreaterOrEqual(t, after, before*(1-policy.MaxLowerPct))
			}
			blocked := scenario == "high-confidence-required" || scenario == "unhealthy" || scenario == "confirmation" || scenario == "daily-limit" || strings.HasPrefix(scenario, "unselected-")
			require.Equal(t, !blocked, price.AutoEligible, price.ImpactJSON)
			impact := decodeMap(price.ImpactJSON)
			if !blocked {
				require.Equal(t, "contract", impact["pricing_evidence_source"])
				require.NoError(t, svc.validateAutomaticRatioActions([]storage.RecommendationAction{*price}, policy, now), "execution must accept the same contract evidence as planning")
				withoutSource := *price
				delete(impact, "pricing_evidence_source")
				withoutSource.ImpactJSON, err = jsonString(impact)
				require.NoError(t, err)
				require.Error(t, svc.validateAutomaticRatioActions([]storage.RecommendationAction{withoutSource}, policy, now), "usage-based actions still require real coverage")
			}
			if scenario == "lower" || scenario == "raise" {
				require.Equal(t, "medium", plan.Confidence)
				require.Zero(t, impact["lower_revenue"])
				require.Zero(t, impact["lower_coverage"])
				require.Equal(t, "medium", impact["cost_basis"].(map[string]any)["worst_confidence"])
			}
			if scenario == "lower" {
				require.NoError(t, repo.SavePolicy(&policy))
				require.NoError(t, repo.CreatePlan(plan, actions, scenarios))
				control := &fakeControl{state: *state}
				svc.control = control
				run, err := svc.execute(t.Context(), plan.ID, 0, "auto", false, "", true)
				require.NoError(t, err)
				require.Equal(t, "applied", run.Status)
				require.InDelta(t, after, control.state.GroupRatios["Plus"], 1e-9)
				require.Error(t, svc.validateAutomaticRatioActions([]storage.RecommendationAction{*price}, policy, now.Add(time.Minute)), "contract pricing must still enforce execution-history cooldowns")
			}
			basis := impact["cost_basis"].(map[string]any)
			if scenario == "thin-calibration" {
				require.Equal(t, "contract", basis["source"])
				require.InDelta(t, 0.05, basis["value"], 1e-9)
			}
			if scenario == "stable-calibration" {
				require.Equal(t, "observed_amended", basis["source"])
				require.InDelta(t, 0.045, basis["value"], 1e-9, "observations calibrate rather than replace the declared cost")
			}
		})
	}
}

func TestUnpricedMembershipDoesNotChangeConfiguredGroupPlan(t *testing.T) {
	for _, placement := range []string{"shared-channel", "separate-channel", "configured-free-group"} {
		t.Run(placement, func(t *testing.T) {
			repo, _, _, _, _, _ := openStrategyTestDB(t)
			svc := &Service{repo: repo}
			now := time.Now()
			policy := storage.DefaultStrategyPolicy()
			policy.ID, policy.Mode, policy.AutoMinCostConfidence = 1, "execute", "medium"
			policy.TargetMargin, policy.BandLow, policy.BandHigh = 0.35, 0.30, 0.40
			policy.MaxPrimaryShare, policy.MinPrimaryChannels = 1, 1
			policy.AutoLowerPrice, policy.AutoRaisePrice, policy.AutoPriority, policy.AutoWeight = true, true, true, true
			allow := true
			policy.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{"Plus": {AutoRaisePrice: &allow, AutoLowerPrice: &allow}}
			policy.LowerConfirmations, policy.MaxLowerPct, policy.DailyMaxLowerPct = 1, 0.1, 0
			state := &downstream.ControlState{GroupRatios: map[string]float64{"Plus": 0.17}}
			for i, cost := range []float64{0.05, 0.12} {
				state.Channels = append(state.Channels, downstream.RemoteChannel{
					ID: int64(i + 1), Name: fmt.Sprintf("provider-%d", i), Status: 1, Models: "fixture", Groups: []string{"Plus"}, Priority: 10, Weight: 50,
					NativeConfigurationVersion: strings.Repeat("a", 64),
					Binding:                    &storage.DownstreamKeyBinding{UpstreamChannelID: uint(i + 1), UpstreamKeyID: int64(i + 1), UpstreamKeyGroup: "paid", UpstreamRatio: cost},
				})
			}
			health := map[int64]channelHealth{1: {state: storage.HealthStateHealthy}, 2: {state: storage.HealthStateHealthy}}
			state.Hash = downstream.NativeRoutingStateHash(state, nil)
			baseline, expected, _, err := svc.buildPlan(policy, state, nil, nil, health, healthSummary{used: true}, "test", now)
			require.NoError(t, err)
			hasRouting := false
			for _, action := range expected {
				hasRouting = hasRouting || action.ActionType == "set_group_routing"
			}
			require.True(t, hasRouting, "exercise linked routing and pricing, not just a standalone price")
			require.True(t, allAutoEligible(expected))
			group := "ProPlus"
			if placement == "configured-free-group" {
				group = "Free"
				state.GroupRatios[group] = 0
			}
			if placement == "separate-channel" {
				state.Channels = append(state.Channels, downstream.RemoteChannel{ID: 3, Status: 1, Groups: []string{group}, NativeConfigurationVersion: strings.Repeat("a", 64)})
			} else {
				state.Channels[0].Groups = append(state.Channels[0].Groups, group)
			}
			state.Hash = downstream.NativeRoutingStateHash(state, nil)
			original, err := json.Marshal(state)
			require.NoError(t, err)
			plan, actions, scenarios, err := svc.buildPlan(policy, state, nil, nil, health, healthSummary{used: true}, "test", now)
			require.NoError(t, err)
			require.Equal(t, expected, actions, "unmanaged memberships must not change configured-group commands or eligibility")
			require.Equal(t, baseline.Status, plan.Status)
			require.Equal(t, baseline.Confidence, plan.Confidence)
			require.Equal(t, baseline.WorstMargin, plan.WorstMargin)
			require.Equal(t, baseline.ExpectedMargin, plan.ExpectedMargin)
			require.NoError(t, repo.SavePolicy(&policy))
			require.NoError(t, repo.CreatePlan(plan, actions, scenarios))
			control := &nativeStrategyFixture{fakeControl: fakeControl{state: *state}, commands: map[string]bool{}, pricing: true}
			svc.control = control
			prepared, err := svc.PrepareNativeExecution(t.Context(), plan.ID, 0, "newapi:1")
			require.NoError(t, err)
			var command nativedata.ControlCommand
			require.NoError(t, json.Unmarshal([]byte(prepared.Body), &command))
			require.NotEmpty(t, command.Channels)
			require.NotNil(t, command.GroupRatios)
			require.Len(t, command.GroupRatios.Values, 1)
			require.Contains(t, command.GroupRatios.Values, "Plus")
			for _, patch := range command.Channels {
				require.Contains(t, []int64{1, 2}, patch.ID)
			}
			require.Zero(t, control.writes)
			if placement == "configured-free-group" {
				oldPlan := *plan
				oldPlan.ID, oldPlan.Status, oldPlan.PlanDigest = 0, "ready", digest("old-free-group-plan")
				oldActions := []storage.RecommendationAction{{ActionType: "set_group_ratio", Status: "pending", ScopeType: "group", ScopeID: "Free", BeforeJSON: `{"ratio":1}`, AfterJSON: `{"ratio":0.5}`, ImpactJSON: "{}"}}
				require.NoError(t, repo.CreatePlan(&oldPlan, oldActions, nil))
				_, err = svc.PrepareNativeExecution(t.Context(), oldPlan.ID, 0, "newapi:1")
				require.ErrorContains(t, err, `"Free"`)
				require.ErrorContains(t, err, "重新评估")
				require.Zero(t, control.writes, "legacy fallback-to-one plans must not turn free access into paid access")
			}
			after, err := json.Marshal(state)
			require.NoError(t, err)
			require.JSONEq(t, string(original), string(after), "raw memberships, pricing and version hashes stay intact")
		})
	}
}

func TestEvaluateContractWithoutUsage(t *testing.T) {
	repo, margins, downstreams, _, _, health := openStrategyTestDB(t)
	item := &storage.Downstream{Name: "test", Type: "newapi", SiteURL: "https://gateway.example.test", Enabled: true}
	require.NoError(t, downstreams.Create(item))
	policy := storage.DefaultStrategyPolicy()
	policy.Mode, policy.AutoMinCostConfidence = "execute", "medium"
	policy.TargetMargin, policy.BandLow, policy.BandHigh = 0.35, 0.30, 0.40
	policy.MaxPrimaryShare, policy.MinPrimaryChannels = 1, 1
	policy.AutoLowerPrice, policy.AutoRaisePrice = true, true
	allow := true
	policy.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{"Plus": {AutoRaisePrice: &allow, AutoLowerPrice: &allow}}
	policy.LowerConfirmations = 1
	policy.MaxLowerPct, policy.DailyMaxLowerPct, policy.RatioPrecision = 0.1, 0.2, 2
	require.NoError(t, repo.SavePolicy(&policy))
	control := &fakeControl{state: downstream.ControlState{GroupRatios: map[string]float64{"Plus": 0.17}, Channels: []downstream.RemoteChannel{{ID: 1, Name: "known", Status: 1, Models: "fixture", Groups: []string{"Plus"}, Priority: 10, Weight: 90, Binding: &storage.DownstreamKeyBinding{UpstreamChannelID: 7, UpstreamKeyID: 8, UpstreamKeyGroup: "plus", UpstreamRatio: 0.05}}}}}
	control.state.Channels[0].Groups = append(control.state.Channels[0].Groups, "ProPlus")
	now := time.Now()
	require.NoError(t, health.SyncTargets(item.ID, []storage.HealthTarget{{DownstreamChannelID: 1, Name: "known", RemoteStatus: 1, Enabled: true}}, now))
	targets, err := health.ListTargets(false)
	require.NoError(t, err)
	require.Len(t, targets, 1)
	_, err = health.SaveSnapshot(&storage.HealthSnapshot{TargetID: targets[0].ID, State: storage.HealthStateHealthy, StateSince: now, WindowStart: now.Add(-time.Hour), WindowEnd: now, EvaluatedAt: now})
	require.NoError(t, err)
	svc := &Service{repo: repo, margins: margins, downstreams: downstreams, health: health, control: control}
	plan, err := svc.Evaluate(t.Context(), "scheduler")
	require.NoError(t, err, "zero usage must not block the scheduled evaluation")
	require.Less(t, control.state.GroupRatios["Plus"], 0.17, "%+v", plan.Actions)
	require.Equal(t, "applied", plan.Status)
	require.NotContains(t, control.state.GroupRatios, "ProPlus", "automatic execution must not recreate an orphan group")
	require.Equal(t, []string{"Plus", "ProPlus"}, control.state.Channels[0].Groups, "the Ops patch does not clean gateway memberships")
}

func TestPlusCostProtectionCanRecoverAfterCostEvidenceReturns(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	svc := &Service{repo: repo}
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	policy := storage.DefaultStrategyPolicy()
	policy.ID, policy.RatioPrecision = 1, 2
	policy.TargetMargin, policy.BandLow, policy.BandHigh = 0.35, 0.30, 0.40
	policy.MaxPrimaryShare, policy.MinPrimaryChannels = 1, 1
	policy.MaxLowerPct, policy.AutoRaisePrice, policy.AutoLowerPrice = 0.10, true, true
	allow := true
	policy.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{"Plus": {AutoRaisePrice: &allow, AutoLowerPrice: &allow}}
	policy.AutoMinCostConfidence = "medium"
	binding := &storage.DownstreamKeyBinding{DownstreamChannelID: 75, UpstreamChannelID: 8, UpstreamKeyID: 230, UpstreamKeyGroup: "plus", UpstreamRatio: 0.14}
	state := &downstream.ControlState{GroupRatios: map[string]float64{"Plus": 0.14}, Hash: "state", Channels: []downstream.RemoteChannel{{ID: 75, Status: 1, Models: "fixture", Groups: []string{"Plus"}, Priority: 100, Weight: 100, Binding: binding}}}
	health := map[int64]channelHealth{75: {state: storage.HealthStateHealthy}}
	flags := healthSummary{used: true, configured: 1, healthy: 1}
	facts := []storage.MarginFact{{DownstreamChannelID: 75, DownstreamGroup: "Plus", ModelName: "fixture", Revenue: 10, ExpectedRevenue: 10, ExpectedCost: 10, Quality: storage.MarginQualityIncomplete, SettlementStatus: "settled", UpdatedAt: now}}
	_, actions, _, err := svc.buildPlan(policy, state, facts, facts, health, flags, "test", now)
	require.NoError(t, err)
	var protected bool
	for _, action := range actions {
		if action.ActionType == "set_group_ratio" {
			var after map[string]float64
			require.NoError(t, json.Unmarshal([]byte(action.AfterJSON), &after))
			require.Equal(t, "cost_floor_breach", action.ReasonCode)
			require.InDelta(t, 0.17, after["ratio"], 1e-9)
			protected = true
		}
	}
	require.True(t, protected, "cost protection must still raise a genuinely underpriced route")
	state.GroupRatios["Plus"], binding.UpstreamRatio = 0.17, 0.04
	facts[0].ExpectedRevenue, facts[0].ExpectedCost = 0, 0
	plan, actions, _, err := svc.buildPlan(policy, state, facts, facts, health, flags, "test", now)
	require.NoError(t, err)
	require.NotEqual(t, "blocked", plan.Status, "valid contract costs do not require historical usage")
	var contractLower bool
	for _, action := range actions {
		if action.ActionType == "set_group_ratio" {
			contractLower = true
			require.Equal(t, "contract", decodeMap(action.ImpactJSON)["pricing_evidence_source"])
		}
	}
	require.True(t, contractLower)
	facts = nil
	for hour := range 8 {
		bucket := now.Add(-time.Duration(hour+1) * time.Hour)
		facts = append(facts, storage.MarginFact{DownstreamChannelID: 75, DownstreamGroup: "Plus", ModelName: "fixture", BucketStart: bucket, BucketEnd: bucket.Add(time.Hour), Revenue: 10, Cost: 10 * 0.04 / 0.17, ExpectedRevenue: 10, ExpectedCost: 10 * 0.04 / 0.17, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now})
	}
	for confirmationIndex := range policy.LowerConfirmations {
		confirmation := confirmationIndex + 1
		observedAt := now.Add(time.Duration(confirmation) * time.Minute)
		for index := range facts {
			facts[index].UpdatedAt = observedAt
		}
		plan, actions, scenarios, err := svc.buildPlan(policy, state, facts, facts[:1], health, flags, "test", observedAt)
		require.NoError(t, err)
		var lower *storage.RecommendationAction
		for index := range actions {
			if actions[index].ActionType == "set_group_ratio" {
				lower = &actions[index]
			}
		}
		require.NotNil(t, lower, "restored cost evidence must produce a lower-price recommendation")
		var after map[string]float64
		require.NoError(t, json.Unmarshal([]byte(lower.AfterJSON), &after))
		require.Less(t, after["ratio"], 0.17)
		require.GreaterOrEqual(t, after["ratio"], 0.17*(1-policy.DailyMaxLowerPct))
		require.GreaterOrEqual(t, after["ratio"], 0.04*simulator.ShockCostMultiplier/(1-policy.HardFloor))
		require.Equal(t, confirmation == policy.LowerConfirmations, lower.AutoEligible, "consecutive confirmation gate remains enforced")
		require.NoError(t, repo.CreatePlan(plan, actions, scenarios))
	}
}

func TestRatioAutomationHistoryGates(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	now := time.Now().UTC()
	plan := &storage.RecommendationPlan{
		PolicyID: 1, Status: "applied", Trigger: "test", PlannerVersion: plannerVersion,
		ObservationAt: now.Add(-11 * time.Minute), ValidUntil: now.Add(time.Hour), BaseStateHash: "state",
		InputDigest: "history-input", PlanDigest: "history-plan", Confidence: "high", SummaryJSON: "{}",
	}
	actions := []storage.RecommendationAction{{
		Sequence: 1, ActionType: "set_group_ratio", Status: "pending", ScopeType: "group", ScopeID: "Plus",
		ReasonCode: "test", BeforeJSON: `{"ratio":1}`, AfterJSON: `{"ratio":1.05}`, ImpactJSON: "{}",
	}}
	if err := repo.CreatePlan(plan, actions, nil); err != nil {
		t.Fatal(err)
	}
	finishedAt := now.Add(-10 * time.Minute)
	run := &storage.StrategyExecutionRun{PlanID: plan.ID, Status: "applied", StartedAt: finishedAt.Add(-time.Minute), FinishedAt: &finishedAt}
	if err := repo.CreateRun(run); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateActionExecution(actions[0].ID, "applied", "test", &run.ID, &finishedAt); err != nil {
		t.Fatal(err)
	}

	control := storage.EffectiveStrategyPriceControlForGroup(storage.DefaultStrategyPolicy(), "Plus")
	control.RaiseCooldownMinutes = 60
	control.DailyMaxRaisePct = 0.08
	assessment := (&Service{repo: repo}).assessRatioAutomation(
		"Plus", "raise", 1.05, 1.1025,
		storage.MarginAggregate{Revenue: 100, CoverageRate: 1}, control, false, now,
	)
	joined := strings.Join(assessment.reasons, "；")
	if assessment.eligible || !strings.Contains(joined, "冷却") || !strings.Contains(joined, "累计涨幅") {
		t.Fatalf("history assessment = %#v", assessment)
	}
}

func TestLowerRecommendationConfirmationHistory(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	now := time.Now()
	plan := &storage.RecommendationPlan{
		PolicyID: 1, Status: "approval_required", Trigger: "test", PlannerVersion: plannerVersion,
		ObservationAt: now.Add(-10 * time.Minute), ValidUntil: now.Add(time.Hour), BaseStateHash: "state",
		InputDigest: "confirm-input", PlanDigest: "confirm-plan", Confidence: "high", SummaryJSON: "{}",
	}
	actions := []storage.RecommendationAction{
		{
			Sequence: 1, ActionType: "set_group_ratio", Status: "pending", ScopeType: "group", ScopeID: "Plus",
			ReasonCode: "test", BeforeJSON: `{"ratio":1}`, AfterJSON: `{"ratio":0.98}`, ImpactJSON: "{}",
		},
		{
			Sequence: 2, ActionType: "set_group_ratio", Status: "pending", ScopeType: "group", ScopeID: "Plus",
			ReasonCode: "test", BeforeJSON: `{"ratio":1}`, AfterJSON: `{"ratio":0.97}`, ImpactJSON: "{}",
			BlockedReason: "压力场景未通过",
		},
	}
	if err := repo.CreatePlan(plan, actions, nil); err != nil {
		t.Fatal(err)
	}
	control := storage.EffectiveStrategyPriceControlForGroup(storage.DefaultStrategyPolicy(), "Plus")
	control.LowerConfirmations = 2
	control.LowerStableWindowMinutes = 60
	assessment := (&Service{repo: repo}).assessRatioAutomation(
		"Plus", "lower", 1, 0.98,
		storage.MarginAggregate{Revenue: 100, CoverageRate: 1}, control, false, now,
	)
	if !assessment.eligible || assessment.confirmationCount != 2 {
		t.Fatalf("confirmation assessment = %#v", assessment)
	}
}

// TestRatioAutomationDataGates 锁定“收入门槛只管降价、覆盖率门槛两个方向都管”
// 这一方向性契约。
//
// 原实现让 min_revenue 同时约束涨价，实盘代价很大：收入是分组尺度量而非证据
// 强度量，Pro 组正常小时流水约 0.36、GrokHeavy 约 0.84，而 12169 事故的降价
// 证据流水是 0.64——能挡住事故的阈值（≥1.0）必然把这两个最需要涨价的分组一起
// 冻死。涨价方向有冷却、单日幅度、连续次数、最大涨幅与成本底线不变量多重约束，
// 且判错会在下一轮被自动纠正，不需要再用收入卡一遍。
func TestRatioAutomationDataGates(t *testing.T) {
	control := storage.EffectiveStrategyPriceControlForGroup(storage.DefaultStrategyPolicy(), "Plus")
	control.MinRevenue = 10
	control.RaiseMinCoverage = 0.8
	control.LowerMinCoverage = 0.8

	// 降价：收入与覆盖率两道门槛都必须生效。
	lower := (&Service{}).assessRatioAutomation(
		"Plus", "lower", 1, 0.95,
		storage.MarginAggregate{Revenue: 5, CoverageRate: 0.4},
		control, false, time.Now(),
	)
	if lower.eligible {
		t.Fatalf("薄收入的降价必须被拒绝：%#v", lower)
	}
	lowerReasons := strings.Join(lower.reasons, "；")
	if !strings.Contains(lowerReasons, "收入") || !strings.Contains(lowerReasons, "覆盖率") {
		t.Fatalf("降价方向的理由应同时包含收入与覆盖率，得到 %#v", lower.reasons)
	}

	// 涨价：收入门槛不适用，但覆盖率门槛仍然生效。
	raise := (&Service{}).assessRatioAutomation(
		"Plus", "raise", 1, 1.05,
		storage.MarginAggregate{Revenue: 5, CoverageRate: 0.4},
		control, false, time.Now(),
	)
	if raise.eligible {
		t.Fatalf("薄覆盖率的涨价必须被拒绝：%#v", raise)
	}
	raiseReasons := strings.Join(raise.reasons, "；")
	if strings.Contains(raiseReasons, "收入") {
		t.Fatalf("收入门槛不应约束涨价方向，得到 %#v", raise.reasons)
	}
	if !strings.Contains(raiseReasons, "覆盖率") {
		t.Fatalf("覆盖率门槛必须约束涨价方向，得到 %#v", raise.reasons)
	}

	// 薄收入但覆盖率达标：涨价必须放行（这正是 Pro / GrokHeavy 的实盘形状）。
	ok := (&Service{}).assessRatioAutomation(
		"Plus", "raise", 1, 1.05,
		storage.MarginAggregate{Revenue: 0.36, CoverageRate: 1},
		control, false, time.Now(),
	)
	if !ok.eligible {
		t.Fatalf("收入低但覆盖率达标时涨价不应被拒绝：%#v", ok)
	}
}

func TestTargetControlMovesMarginInsideConfiguredBand(t *testing.T) {
	now := time.Now()
	binding := storage.DownstreamKeyBinding{
		DownstreamChannelID: 23,
		UpstreamChannelID:   1,
		UpstreamKeyID:       3886,
		UpstreamKeyGroup:    "plus",
		UpstreamRatio:       0.8,
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"Plus": 1},
		Channels: []downstream.RemoteChannel{{
			ID: 23, Name: "plus", Status: 1, Models: "gpt-test",
			Priority: 100, Weight: 100, Groups: []string{"Plus"}, Binding: &binding,
		}},
		Hash: "state",
	}
	facts := []storage.MarginFact{{
		DownstreamChannelID: 23, DownstreamGroup: "Plus", ModelName: "gpt-test",
		Revenue: 100, Cost: 80, ExpectedRevenue: 100, ExpectedCost: 80,
		Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now,
	}}
	policy := storage.DefaultStrategyPolicy()
	policy.TargetMargin = 0.15
	policy.BandLow = 0.10
	policy.BandHigh = 0.25
	policy.HardFloor = 0.05
	policy.TargetDeadband = 0.01
	policy.MaxPrimaryShare = 1
	policy.MinPrimaryChannels = 1
	policy.MaxLowerPct = 0.05
	policy.RatioPrecision = 3

	_, bandActions, _, err := (&Service{}).buildPlan(policy, state, facts, facts, nil, healthSummary{}, "test", now)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range bandActions {
		if action.ActionType == "set_group_ratio" {
			t.Fatalf("band mode changed ratio inside configured band: %#v", action)
		}
	}

	policy.PriceControlMode = "target"
	_, targetActions, _, err := (&Service{}).buildPlan(policy, state, facts, facts, nil, healthSummary{}, "test", now)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range targetActions {
		if action.ActionType != "set_group_ratio" {
			continue
		}
		if action.ReasonCode != "margin_target_control" {
			t.Fatalf("reason code = %s", action.ReasonCode)
		}
		var after map[string]float64
		if err := json.Unmarshal([]byte(action.AfterJSON), &after); err != nil {
			t.Fatal(err)
		}
		if after["ratio"] >= 1 {
			t.Fatalf("target control ratio = %f, want lower than current", after["ratio"])
		}
		return
	}
	t.Fatal("target control did not produce a ratio action")
}

func TestRatioPrecisionSelectsPassingGridCandidate(t *testing.T) {
	routes := []simulator.Route{{ChannelID: 1, Share: 1, CostBase: 0.04}}
	ratio, results := selectRatioCandidate(0.0627, 0.06, 0.057, 0.063, 3, routes, 0.33, 1)
	if ratio != 0.063 {
		t.Fatalf("selected ratio = %f, want 0.063", ratio)
	}
	for _, result := range results {
		if !result.Passed {
			t.Fatalf("selected result did not pass: %#v", results)
		}
	}
}

func TestRatioPrecisionKeepsCurrentWhenNoSafeGridValueExists(t *testing.T) {
	routes := []simulator.Route{{ChannelID: 1, Share: 1, CostBase: 0.04}}
	ratio, _ := selectRatioCandidate(0.0627, 0.06, 0.057, 0.063, 2, routes, 0.10, 1)
	if ratio != 0.06 {
		t.Fatalf("selected ratio = %f, want current 0.06", ratio)
	}
}

func TestRatioPrecisionFindsNextSafeGridValue(t *testing.T) {
	routes := []simulator.Route{{ChannelID: 1, Share: 1, CostBase: 0.04}}
	ratio, results := selectRatioCandidate(0.061, 0.06, 0.057, 0.066, 3, routes, 0.34, 1)
	if ratio != 0.064 {
		t.Fatalf("selected ratio = %f, want 0.064", ratio)
	}
	if !scenarioResultsPassed(results) {
		t.Fatalf("selected results did not pass: %#v", results)
	}
}

func TestRatioPrecisionSelectsSafeGridCandidateClosestToTarget(t *testing.T) {
	routes := []simulator.Route{{ChannelID: 1, Share: 1, CostBase: 0.04}}
	ratio, results := selectRatioCandidate(0.0624, 0.06, 0.057, 0.063, 3, routes, 0.10, 1, 0.36)
	if ratio != 0.063 {
		t.Fatalf("selected ratio = %f, want 0.063", ratio)
	}
	if !scenarioResultsPassed(results) {
		t.Fatalf("selected results did not pass: %#v", results)
	}
}

func TestRatioPrecisionUsesNextGridWhenProposalRoundsToCurrent(t *testing.T) {
	routes := []simulator.Route{{ChannelID: 1, Share: 1, CostBase: 0.8}}
	ratio, results := selectRatioCandidate(1.001, 1, 0.9, 1.1, 2, routes, 0.10, 1, 0.25)
	if ratio != 1.01 {
		t.Fatalf("selected ratio = %f, want 1.01", ratio)
	}
	if !scenarioResultsPassed(results) {
		t.Fatalf("selected results did not pass: %#v", results)
	}
}

func TestRatioPrecisionKeepsCurrentWhenNextGridOvershootsTarget(t *testing.T) {
	routes := []simulator.Route{{ChannelID: 1, Share: 1, CostBase: 0.9}}
	ratio, _ := selectRatioCandidate(1.001, 1, 0.9, 1.1, 2, routes, 0, 1, 0.101)
	if ratio != 1 {
		t.Fatalf("selected ratio = %f, want current 1", ratio)
	}
}

func TestChannelCostRateNormalizesHistoricalRatioChanges(t *testing.T) {
	binding := storage.DownstreamKeyBinding{
		DownstreamChannelID: 23,
		UpstreamChannelID:   1,
		UpstreamKeyID:       3886,
		UpstreamKeyGroup:    "plus",
		UpstreamRatio:       0.04,
	}
	channel := downstream.RemoteChannel{ID: 23, Binding: &binding}
	// 单条、单一小时的观测不足以修正合同成本：Δ=10.4% 的偏差在统计上
	// 不可区分于噪声，而用它乘合同成本正是历史上把价格压到上游申报
	// 倍率之下的机制。此时期望保留合同成本 0.04。
	single := []storage.MarginFact{{
		Revenue:          100,
		Cost:             73.6,
		ExpectedRevenue:  100,
		ExpectedCost:     66.6666666667,
		Quality:          storage.MarginQualityExact,
		SettlementStatus: "settled",
	}}
	rate, _, ok := (&Service{}).channelCostRate(channel, 0.14, single)
	if !ok {
		t.Fatal("expected normalized cost rate")
	}
	if math.Abs(rate*0.14-0.04) > 1e-9 {
		t.Fatalf("insufficient sample should keep contract cost basis 0.04, got %f", rate*0.14)
	}

	// 样本量、跨度、收入与稳定性都达标、且偏差超过最小效应量时，观测才被
	// 允许有限度地修正合同成本，且单次幅度不超过 amendMaxStepPct。
	now := time.Now()
	withStableHistory := []storage.MarginFact{}
	for hour := 0; hour < 10; hour++ {
		bucket := now.Add(-time.Duration(hour) * time.Hour).Truncate(time.Hour)
		withStableHistory = append(withStableHistory, storage.MarginFact{
			BucketStart: bucket, BucketEnd: bucket.Add(time.Hour),
			Revenue: 10, Cost: 10, ExpectedRevenue: 10, ExpectedCost: 6.0,
			Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: bucket,
		})
	}
	rate, confidence, ok := (&Service{}).channelCostRateAt(channel, 0.14, withStableHistory, now)
	if !ok {
		t.Fatal("expected normalized cost rate")
	}
	// variance = 1.667（观测成本明显高于合同），合同成本 0.04 → 受 +10%
	// 单次幅度上限约束，实际取 0.044。
	costBase := rate * 0.14
	if costBase <= 0.04 {
		t.Fatalf("stable observation should amend contract cost upward, got %f", costBase)
	}
	if costBase > 0.04*(1+amendMaxStepPct)+1e-9 {
		t.Fatalf("amendment exceeded step limit: %f", costBase)
	}
	if confidence == "high" {
		// 修正基准来自观测而非合同声明，永远不应达到 high；否则会顺带
		// 放宽成本置信度门禁，让更多自动降价变得可用。
		t.Fatalf("observation-derived amendment must never claim high confidence")
	}
	if confidence != "low" && confidence != "medium" {
		t.Fatalf("confidence = %s, want low or medium", confidence)
	}
}

func TestHistoricalLowMarginDoesNotRaiseWhenCurrentRouteIsHealthy(t *testing.T) {
	now := time.Now()
	binding := storage.DownstreamKeyBinding{
		DownstreamChannelID: 23,
		UpstreamChannelID:   1,
		UpstreamKeyID:       3886,
		UpstreamKeyGroup:    "plus",
		UpstreamRatio:       0.04,
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"Plus": 0.14},
		Channels: []downstream.RemoteChannel{{
			ID: 23, Name: "XIXI-PLUS", Status: 1, Models: "gpt-5.4-mini",
			Priority: 1200, Weight: 100, Groups: []string{"Plus"}, Binding: &binding,
		}},
		Hash: "state",
	}
	facts := []storage.MarginFact{{
		DownstreamChannelID: 23, DownstreamGroup: "Plus", ModelName: "gpt-5.4-mini",
		Revenue: 100, Cost: 73.6, ExpectedRevenue: 100, ExpectedCost: 66.6666666667,
		Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now,
	}}
	policy := storage.DefaultStrategyPolicy()
	policy.TargetMargin = 0.40
	policy.BandLow = 0.30
	policy.BandHigh = 0.50
	policy.HardFloor = 0.10
	policy.MaxPrimaryShare = 1
	policy.MinPrimaryChannels = 1
	policy.MaxRaisePct = 0.50
	policy.MaxLowerPct = 0.50
	policy.RatioPrecision = 2

	plan, actions, _, err := (&Service{}).buildPlan(
		policy,
		state,
		facts,
		nil,
		map[int64]channelHealth{23: {state: storage.HealthStateHealthy, reason: "正常"}},
		healthSummary{used: true, configured: 1, healthy: 1},
		"test",
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range actions {
		if action.ActionType == "set_group_ratio" {
			require.Less(t, decodeMap(action.AfterJSON)["ratio"], decodeMap(action.BeforeJSON)["ratio"], "historical low margin must not force a raise against the current contract")
		}
	}
	var summary map[string]any
	if err := json.Unmarshal([]byte(plan.SummaryJSON), &summary); err != nil {
		t.Fatal(err)
	}
	groups, ok := summary["groups"].([]any)
	if !ok || len(groups) != 1 {
		t.Fatalf("groups = %#v", summary["groups"])
	}
	group, ok := groups[0].(map[string]any)
	if !ok {
		t.Fatalf("group summary = %#v", groups[0])
	}
	routeMargin, _ := group["current_route_margin"].(float64)
	if routeMargin <= policy.BandHigh {
		t.Fatalf("current route margin = %f, want above %f", routeMargin, policy.BandHigh)
	}
	require.Less(t, group["proposed_ratio"], 0.14, "the current contract can justify a lower-price recommendation")
}

func TestGroupTargetMarginChangesPlannerPricingBand(t *testing.T) {
	now := time.Now()
	binding := storage.DownstreamKeyBinding{
		DownstreamChannelID: 23,
		UpstreamChannelID:   1,
		UpstreamKeyID:       3886,
		UpstreamKeyGroup:    "plus",
		UpstreamRatio:       0.04,
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"Plus": 0.14},
		Channels: []downstream.RemoteChannel{{
			ID: 23, Name: "XIXI-PLUS", Status: 1, Models: "gpt-5.4-mini",
			Priority: 1200, Weight: 100, Groups: []string{"Plus"}, Binding: &binding,
		}},
		Hash: "state",
	}
	facts := []storage.MarginFact{{
		DownstreamChannelID: 23, DownstreamGroup: "Plus", ModelName: "gpt-5.4-mini",
		Revenue: 100, Cost: 73.6, ExpectedRevenue: 100, ExpectedCost: 66.6666666667,
		Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now,
	}}
	policy := storage.DefaultStrategyPolicy()
	policy.TargetMargin = 0.40
	policy.BandLow = 0.30
	policy.BandHigh = 0.50
	policy.HardFloor = 0.10
	policy.GroupTargetMargins = map[string]float64{"Plus": 0.80}
	policy.GroupBandLows = map[string]float64{"Plus": 0.72}
	policy.GroupBandHighs = map[string]float64{"Plus": 0.95}
	policy.MaxPrimaryShare = 1
	policy.MinPrimaryChannels = 1
	policy.MaxRaisePct = 0.50
	policy.MaxLowerPct = 0.50
	policy.RatioPrecision = 2

	plan, _, _, err := (&Service{}).buildPlan(
		policy,
		state,
		facts,
		nil,
		map[int64]channelHealth{23: {state: storage.HealthStateHealthy, reason: "正常"}},
		healthSummary{used: true, configured: 1, healthy: 1},
		"test",
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	summary := decodeMap(plan.SummaryJSON)
	groups, ok := summary["groups"].([]any)
	if !ok || len(groups) != 1 {
		t.Fatalf("groups = %#v", summary["groups"])
	}
	group, ok := groups[0].(map[string]any)
	if !ok {
		t.Fatalf("group summary = %#v", groups[0])
	}
	if math.Abs(group["target_margin"].(float64)-0.8) > 1e-9 ||
		math.Abs(group["band_low"].(float64)-0.72) > 1e-9 ||
		math.Abs(group["band_high"].(float64)-0.95) > 1e-9 {
		t.Fatalf("effective group margin band = %#v", group)
	}
	if proposed, _ := group["proposed_ratio"].(float64); proposed <= 0.14 {
		t.Fatalf("group target did not raise proposed ratio: %v", proposed)
	}
}

func TestModelCoverageCanBeSatisfiedAcrossChannels(t *testing.T) {
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up"},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up"},
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"mixed": 1},
		Channels: []downstream.RemoteChannel{
			{ID: 11, Name: "model-a", Status: 1, Models: "model-a", Priority: 10, Weight: 100, Groups: []string{"mixed"}, Binding: &bindings[0]},
			{ID: 12, Name: "model-b", Status: 1, Models: "model-b", Priority: 10, Weight: 100, Groups: []string{"mixed"}, Binding: &bindings[1]},
		},
		Hash: "state",
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "mixed", ModelName: "model-a", Revenue: 90, Cost: 54, ExpectedRevenue: 90, ExpectedCost: 54, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "mixed", ModelName: "model-b", Revenue: 10, Cost: 7, ExpectedRevenue: 10, ExpectedCost: 7, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}
	policy := storage.DefaultStrategyPolicy()
	policy.MinPrimaryChannels = 1
	policy.MaxPrimaryShare = 1

	plan, actions, scenarios, err := (&Service{}).buildPlan(
		policy,
		state,
		facts,
		nil,
		map[int64]channelHealth{
			11: {state: storage.HealthStateHealthy, reason: "正常"},
			12: {state: storage.HealthStateHealthy, reason: "正常"},
		},
		healthSummary{used: true, configured: 2, healthy: 2},
		"test",
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range actions {
		if action.ReasonCode == "no_model_coverage" || action.ReasonCode == "no_cost_candidate" {
			t.Fatalf("heterogeneous channel pool was blocked: %#v", action)
		}
	}
	if len(scenarios) != 3 {
		t.Fatalf("scenarios = %d, want 3", len(scenarios))
	}
	summary := decodeMap(plan.SummaryJSON)
	groups, ok := summary["groups"].([]any)
	if !ok || len(groups) != 1 {
		t.Fatalf("groups = %#v", summary["groups"])
	}
	group, ok := groups[0].(map[string]any)
	if !ok {
		t.Fatalf("group = %#v", groups[0])
	}
	channels, ok := group["channels"].([]any)
	if !ok || len(channels) != 2 {
		t.Fatalf("selected channels = %#v, want both model providers", group["channels"])
	}
	modelRoutes, ok := group["model_routes"].([]any)
	if !ok || len(modelRoutes) != 2 {
		t.Fatalf("model routes = %#v", group["model_routes"])
	}
}

func TestMissingModelDeclarationIsManagedByNewAPI(t *testing.T) {
	now := time.Now()
	binding := storage.DownstreamKeyBinding{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up"}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"mixed": 1},
		Channels: []downstream.RemoteChannel{{
			ID: 11, Name: "model-a-only", Status: 1, Models: "model-a", Priority: 10, Weight: 100,
			Groups: []string{"mixed"}, Binding: &binding,
		}},
		Hash: "state",
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "mixed", ModelName: "model-a", Revenue: 90, Cost: 54, ExpectedRevenue: 90, ExpectedCost: 54, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 99, DownstreamGroup: "mixed", ModelName: "model-b", Revenue: 10, Cost: 7, ExpectedRevenue: 10, ExpectedCost: 7, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}

	plan, actions, scenarios, err := (&Service{}).buildPlan(
		storage.DefaultStrategyPolicy(), state, facts, nil,
		map[int64]channelHealth{11: {state: storage.HealthStateHealthy, reason: "正常"}},
		healthSummary{used: true, configured: 1, healthy: 1}, "test", now,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range actions {
		if action.ReasonCode == "no_model_coverage" || action.ReasonCode == "no_model_cost" {
			t.Fatalf("missing model declaration blocked planning: %#v", action)
		}
	}
	if plan.WorstMargin == nil {
		t.Fatal("NewAPI-managed model should still have scenario coverage")
	}
	if len(scenarios) != 3 {
		t.Fatalf("scenarios = %d, want 3", len(scenarios))
	}
	summary := decodeMap(plan.SummaryJSON)
	groups, ok := summary["groups"].([]any)
	if !ok || len(groups) != 1 {
		t.Fatalf("groups = %#v", summary["groups"])
	}
	group, ok := groups[0].(map[string]any)
	if !ok {
		t.Fatalf("group = %#v", groups[0])
	}
	managed, ok := group["newapi_managed_models"].([]any)
	if !ok || len(managed) != 1 || managed[0] != "model-b" {
		t.Fatalf("NewAPI-managed models = %#v", group["newapi_managed_models"])
	}
	modelRoutes, ok := group["model_routes"].([]any)
	if !ok || len(modelRoutes) != 2 {
		t.Fatalf("model routes = %#v", group["model_routes"])
	}
	modelB, ok := modelRoutes[1].(map[string]any)
	if !ok || modelB["model"] != "model-b" || modelB["managed_by_newapi"] != true {
		t.Fatalf("model-b route = %#v", modelRoutes[1])
	}
	channels, ok := modelB["channels"].([]any)
	if !ok || len(channels) != 1 {
		t.Fatalf("model-b fallback channels = %#v", modelB["channels"])
	}
}

func TestModelExclusionRemovesDeclaredModelFromCandidates(t *testing.T) {
	service := &Service{}
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up", UpstreamRatio: 1},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up", UpstreamRatio: 1},
	}
	channels := []downstream.RemoteChannel{
		{ID: 11, Name: "phantom-b", Status: 1, Models: "model-a,model-b", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[0]},
		{ID: 12, Name: "model-a-only", Status: 1, Models: "model-a", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[1]},
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "default", ModelName: "model-a", Revenue: 100, Cost: 60, ExpectedRevenue: 100, ExpectedCost: 60, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "default", ModelName: "model-a", Revenue: 20, Cost: 12, ExpectedRevenue: 20, ExpectedCost: 12, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}
	signals := map[int64]channelHealth{
		11: {state: storage.HealthStateHealthy, reason: "正常"},
		12: {state: storage.HealthStateHealthy, reason: "正常"},
	}
	required := map[string]struct{}{"model-a": {}, "model-b": {}}

	plain := service.candidateResultForGroup("default", 1, 10, required, channels, facts, signals, channelModelPolicy{}, now)
	if block := modelCostConfidenceBlock(plain.candidates, required, "high"); block == "" {
		t.Fatal("渠道声明了模型但没有该模型成本数据时，应当触发成本置信度门禁")
	}

	exclusions := channelModelPolicy{exclusions: strategyModelExclusionSets(map[string][]string{"11": {"model-b"}})}
	excluded := service.candidateResultForGroup("default", 1, 10, required, channels, facts, signals, exclusions, now)
	if block := modelCostConfidenceBlock(excluded.candidates, required, "high"); block != "" {
		t.Fatalf("排除后的模型仍然触发了门禁：%q", block)
	}
	for _, candidate := range excluded.candidates {
		if candidate.channel.ID == 11 {
			if _, ok := candidate.supportedModels["model-b"]; ok {
				t.Fatal("被排除的模型不应再算作渠道支持的模型")
			}
		}
	}
	coveredByOther := false
	for _, model := range excluded.capabilityMissingModels {
		if model == "model-b" {
			coveredByOther = true
		}
	}
	if !coveredByOther {
		t.Fatalf("排除后 model-b 应回退为 NewAPI 托管模型，got %#v", excluded.capabilityMissingModels)
	}
}

func TestIgnoreChannelModelsSkipsAllDeclarations(t *testing.T) {
	service := &Service{}
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up", UpstreamRatio: 1},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up", UpstreamRatio: 1},
	}
	channels := []downstream.RemoteChannel{
		{ID: 11, Name: "phantom-b", Status: 1, Models: "model-a,model-b", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[0]},
		{ID: 12, Name: "model-a-only", Status: 1, Models: "model-a", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[1]},
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "default", ModelName: "model-a", Revenue: 100, Cost: 60, ExpectedRevenue: 100, ExpectedCost: 60, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "default", ModelName: "model-a", Revenue: 20, Cost: 12, ExpectedRevenue: 20, ExpectedCost: 12, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}
	signals := map[int64]channelHealth{
		11: {state: storage.HealthStateHealthy, reason: "正常"},
		12: {state: storage.HealthStateHealthy, reason: "正常"},
	}
	required := map[string]struct{}{"model-a": {}, "model-b": {}}

	// ignoreAll 开启：即使配置了渠道级排除表也不需要，声明全部被忽略。
	policy := channelModelPolicy{ignoreAll: true, exclusions: strategyModelExclusionSets(map[string][]string{"99": {"unused"}})}
	result := service.candidateResultForGroup("default", 1, 10, required, channels, facts, signals, policy, now)
	for _, candidate := range result.candidates {
		if len(candidate.supportedModels) != 0 {
			t.Fatalf("ignoreAll 时候选不应保留任何声明模型：%#v", candidate.supportedModels)
		}
	}
	if block := modelCostConfidenceBlock(result.candidates, required, "high"); block != "" {
		t.Fatalf("ignoreAll 时不应有成本置信度阻断：%q", block)
	}
	missing := map[string]struct{}{}
	for _, model := range result.capabilityMissingModels {
		missing[model] = struct{}{}
	}
	if len(missing) != 2 {
		t.Fatalf("全部需求模型应回退为 NewAPI 托管，got %#v", result.capabilityMissingModels)
	}
}

func TestIgnoreChannelModelsPlanHasNoModelGateBlocks(t *testing.T) {
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up", UpstreamRatio: 1},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up", UpstreamRatio: 1},
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"default": 1},
		Channels: []downstream.RemoteChannel{
			{ID: 11, Name: "phantom-b", Status: 1, Models: "model-a,model-b", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[0]},
			{ID: 12, Name: "model-a-only", Status: 1, Models: "model-a", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[1]},
		},
		Hash: "state",
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "default", ModelName: "model-a", Revenue: 90, Cost: 54, ExpectedRevenue: 90, ExpectedCost: 54, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "default", ModelName: "model-a", Revenue: 10, Cost: 6, ExpectedRevenue: 10, ExpectedCost: 6, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 99, DownstreamGroup: "default", ModelName: "model-b", Revenue: 10, Cost: 7, ExpectedRevenue: 10, ExpectedCost: 7, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}
	policy := storage.DefaultStrategyPolicy()
	policy.MinPrimaryChannels = 1
	policy.MaxPrimaryShare = 1
	policy.IgnoreChannelModels = true

	plan, actions, _, err := (&Service{}).buildPlan(
		policy, state, facts, nil,
		map[int64]channelHealth{
			11: {state: storage.HealthStateHealthy, reason: "正常"},
			12: {state: storage.HealthStateHealthy, reason: "正常"},
		},
		healthSummary{used: true, configured: 2, healthy: 2}, "test", now,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range actions {
		if action.ReasonCode == "uncertain_model_cost" {
			t.Fatalf("ignoreAll 时不应有 uncertain_model_cost 阻断：%#v", action)
		}
	}
	summary := decodeMap(plan.SummaryJSON)
	groups, ok := summary["groups"].([]any)
	if !ok || len(groups) != 1 {
		t.Fatalf("groups = %#v", summary["groups"])
	}
	group, ok := groups[0].(map[string]any)
	if !ok {
		t.Fatalf("group = %#v", groups[0])
	}
	if group["ignore_channel_models"] != true {
		t.Fatalf("summary 应标记 ignore_channel_models = true，got %#v", group["ignore_channel_models"])
	}
	if views, ok := group["model_exclusions"].([]any); ok && len(views) > 0 {
		t.Fatalf("ignoreAll 时不应展示渠道级排除视图：%#v", views)
	}
	managed, ok := group["newapi_managed_models"].([]any)
	if !ok || len(managed) != 2 {
		t.Fatalf("全部模型应回退为 NewAPI 托管，got %#v", group["newapi_managed_models"])
	}
}

func TestModelExclusionSurfacesInPlanSummary(t *testing.T) {
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up", UpstreamRatio: 1},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up", UpstreamRatio: 1},
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"default": 1},
		Channels: []downstream.RemoteChannel{
			{ID: 11, Name: "phantom-b", Status: 1, Models: "model-a,model-b", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[0]},
			{ID: 12, Name: "model-a-only", Status: 1, Models: "model-a", Priority: 10, Weight: 100, Groups: []string{"default"}, Binding: &bindings[1]},
		},
		Hash: "state",
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "default", ModelName: "model-a", Revenue: 90, Cost: 54, ExpectedRevenue: 90, ExpectedCost: 54, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "default", ModelName: "model-a", Revenue: 10, Cost: 6, ExpectedRevenue: 10, ExpectedCost: 6, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 99, DownstreamGroup: "default", ModelName: "model-b", Revenue: 10, Cost: 7, ExpectedRevenue: 10, ExpectedCost: 7, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}
	policy := storage.DefaultStrategyPolicy()
	policy.MinPrimaryChannels = 1
	policy.MaxPrimaryShare = 1
	policy.ModelExclusions = map[string][]string{"11": {"model-b"}}

	plan, actions, _, err := (&Service{}).buildPlan(
		policy, state, facts, nil,
		map[int64]channelHealth{
			11: {state: storage.HealthStateHealthy, reason: "正常"},
			12: {state: storage.HealthStateHealthy, reason: "正常"},
		},
		healthSummary{used: true, configured: 2, healthy: 2}, "test", now,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range actions {
		if action.ReasonCode == "uncertain_model_cost" {
			t.Fatalf("排除后的模型仍然阻断了动作：%#v", action)
		}
	}
	summary := decodeMap(plan.SummaryJSON)
	groups, ok := summary["groups"].([]any)
	if !ok || len(groups) != 1 {
		t.Fatalf("groups = %#v", summary["groups"])
	}
	group, ok := groups[0].(map[string]any)
	if !ok {
		t.Fatalf("group = %#v", groups[0])
	}
	exclusionViews, ok := group["model_exclusions"].([]any)
	if !ok || len(exclusionViews) != 1 {
		t.Fatalf("model exclusions = %#v", group["model_exclusions"])
	}
	entry, ok := exclusionViews[0].(map[string]any)
	if !ok || entry["id"] != float64(11) || entry["name"] != "phantom-b" {
		t.Fatalf("exclusion entry = %#v", exclusionViews[0])
	}
	if models, ok := entry["models"].([]any); !ok || len(models) != 1 || models[0] != "model-b" {
		t.Fatalf("excluded models = %#v", entry["models"])
	}
	managed, ok := group["newapi_managed_models"].([]any)
	if !ok || len(managed) != 1 || managed[0] != "model-b" {
		t.Fatalf("NewAPI-managed models = %#v", group["newapi_managed_models"])
	}
}

func TestDisabledHealthMonitoringIsUnknownForStrategy(t *testing.T) {
	_, _, _, _, _, health := openStrategyTestDB(t)
	now := time.Now()
	if err := health.SyncTargets(1, []storage.HealthTarget{{
		DownstreamChannelID: 11, Name: "unmonitored", RemoteStatus: 1, Enabled: false,
	}}, now); err != nil {
		t.Fatal(err)
	}
	signals, _, err := (&Service{health: health}).healthSignals(1)
	if err != nil {
		t.Fatal(err)
	}
	if signals[11].state != storage.HealthStateUnknown || signals[11].reason != "渠道健康监控未启用" {
		t.Fatalf("signal = %#v", signals[11])
	}
}

func TestHealthSignalExemptionOnlyChangesStrategyInterpretation(t *testing.T) {
	_, _, _, _, _, health := openStrategyTestDB(t)
	now := time.Now()
	if err := health.SyncTargets(1, []storage.HealthTarget{{
		DownstreamChannelID: 11, Name: "recovering", RemoteStatus: 1, Enabled: true,
	}}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := health.ListTargets(false)
	if err != nil {
		t.Fatal(err)
	}
	settings, err := health.Settings()
	if err != nil {
		t.Fatal(err)
	}
	if err := health.UpdateSettings(*settings, []storage.HealthTargetSettingsUpdate{{
		ID: targets[0].ID, Enabled: true,
		StrategyHealthyStates: []storage.HealthState{storage.HealthStateHalfOpen},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := health.SaveSnapshot(&storage.HealthSnapshot{
		TargetID: targets[0].ID, State: storage.HealthStateHalfOpen, Reason: "恢复观察中",
		StateSince: now, WindowStart: now.Add(-time.Hour), WindowEnd: now, EvaluatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	signals, summary, err := (&Service{health: health}).healthSignals(1)
	if err != nil {
		t.Fatal(err)
	}
	signal := signals[11]
	if signal.state != storage.HealthStateHealthy || signal.rawState != storage.HealthStateHalfOpen ||
		!strings.Contains(signal.reason, "已按渠道豁免视为健康") {
		t.Fatalf("strategy signal = %#v", signal)
	}
	summary = summarizeChannelHealth([]downstream.RemoteChannel{{ID: 11, Status: 1}}, signals, summary)
	if summary.healthy != 0 || summary.halfOpen != 1 {
		t.Fatalf("raw health summary = %#v", summary)
	}
	snapshots, err := health.ListSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 1 || snapshots[0].State != storage.HealthStateHalfOpen {
		t.Fatalf("snapshot changed by exemption = %#v", snapshots)
	}
	// Expired fault evidence may display unknown, but must not become an
	// ordinary unknown candidate eligible for automatic routing.
	expired := snapshots[0]
	expired.State, expired.PendingState = storage.HealthStateUnknown, storage.HealthStateOpen
	expired.PendingSince, expired.PendingReason = &now, "stale_fault_recovery_v1"
	_, err = health.SaveSnapshot(&expired)
	require.NoError(t, err)
	signals, _, err = (&Service{health: health}).healthSignals(1)
	require.NoError(t, err)
	require.Equal(t, storage.HealthStateOpen, signals[11].state)
	require.Equal(t, storage.HealthStateUnknown, signals[11].rawState)
}

func TestModelAwareRoutesUsePerModelDemand(t *testing.T) {
	selected := []candidateInfo{
		{channel: downstream.RemoteChannel{ID: 11, Name: "model-a"}, costBase: 0.4, supportedModels: map[string]struct{}{"model-a": {}}, modelCostBases: map[string]float64{"model-a": 0.4}},
		{channel: downstream.RemoteChannel{ID: 12, Name: "model-b"}, costBase: 0.6, supportedModels: map[string]struct{}{"model-b": {}}, modelCostBases: map[string]float64{"model-b": 0.6}},
	}
	facts := []storage.MarginFact{
		{ModelName: "model-a", Revenue: 90},
		{ModelName: "model-b", Revenue: 10},
	}
	routes, _, _ := modelAwareRoutes(selected, map[int64]int{11: 90, 12: 90}, facts, map[string]struct{}{"model-a": {}, "model-b": {}})
	if len(routes) != 2 || math.Abs(routes[0].Share-0.9) > 1e-9 || math.Abs(routes[1].Share-0.1) > 1e-9 {
		t.Fatalf("routes = %#v", routes)
	}
	if got := routeWeightedCost(routes); math.Abs(got-0.42) > 1e-9 {
		t.Fatalf("weighted cost = %f, want 0.42", got)
	}
}

func TestModelScenarioPreventsAggregateMarginFromHidingLoss(t *testing.T) {
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up"},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up"},
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"mixed": 1},
		Channels: []downstream.RemoteChannel{
			{ID: 11, Name: "profitable", Status: 1, Models: "model-a", Priority: 10, Weight: 100, Groups: []string{"mixed"}, Binding: &bindings[0]},
			{ID: 12, Name: "loss-making", Status: 1, Models: "model-b", Priority: 10, Weight: 100, Groups: []string{"mixed"}, Binding: &bindings[1]},
		},
		Hash: "state",
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "mixed", ModelName: "model-a", Revenue: 99, Cost: 49.5, ExpectedRevenue: 99, ExpectedCost: 49.5, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "mixed", ModelName: "model-b", Revenue: 1, Cost: 0.95, ExpectedRevenue: 1, ExpectedCost: 0.95, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}
	policy := storage.DefaultStrategyPolicy()
	policy.MinPrimaryChannels = 1
	policy.MaxPrimaryShare = 1

	_, actions, _, err := (&Service{}).buildPlan(
		policy, state, facts, nil,
		map[int64]channelHealth{
			11: {state: storage.HealthStateHealthy, reason: "正常"},
			12: {state: storage.HealthStateHealthy, reason: "正常"},
		},
		healthSummary{used: true, configured: 2, healthy: 2}, "test", now,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range actions {
		if action.ActionType == "set_group_routing" {
			if action.ReasonCode != "scenario_failed" || action.BlockedReason == "" {
				t.Fatalf("model loss was not blocked: %#v", action)
			}
			return
		}
	}
	t.Fatalf("expected a blocked routing action, got %#v", actions)
}

func TestUnknownCandidateCanCoverModelMissingFromHealthyPool(t *testing.T) {
	now := time.Now()
	bindings := []storage.DownstreamKeyBinding{
		{DownstreamChannelID: 11, UpstreamChannelID: 1, UpstreamKeyID: 1, UpstreamKeyGroup: "up"},
		{DownstreamChannelID: 12, UpstreamChannelID: 2, UpstreamKeyID: 2, UpstreamKeyGroup: "up"},
	}
	state := &downstream.ControlState{
		GroupRatios: map[string]float64{"mixed": 1},
		Channels: []downstream.RemoteChannel{
			{ID: 11, Name: "healthy-a", Status: 1, Models: "model-a", Priority: 10, Weight: 100, Groups: []string{"mixed"}, Binding: &bindings[0]},
			{ID: 12, Name: "unknown-b", Status: 1, Models: "model-b", Priority: 9, Weight: 100, Groups: []string{"mixed"}, Binding: &bindings[1]},
		},
		Hash: "state",
	}
	facts := []storage.MarginFact{
		{DownstreamChannelID: 11, DownstreamGroup: "mixed", ModelName: "model-a", Revenue: 90, Cost: 54, ExpectedRevenue: 90, ExpectedCost: 54, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{DownstreamChannelID: 12, DownstreamGroup: "mixed", ModelName: "model-b", Revenue: 10, Cost: 7, ExpectedRevenue: 10, ExpectedCost: 7, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
	}
	policy := storage.DefaultStrategyPolicy()
	policy.MinPrimaryChannels = 1
	policy.MaxPrimaryShare = 1

	_, actions, _, err := (&Service{}).buildPlan(
		policy, state, facts, nil,
		map[int64]channelHealth{
			11: {state: storage.HealthStateHealthy, reason: "正常"},
			12: {state: storage.HealthStateUnknown, reason: "未监控"},
		},
		healthSummary{used: true, configured: 2, healthy: 1, unknown: 1}, "test", now,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range actions {
		if action.ReasonCode == "no_healthy_candidate" {
			t.Fatalf("unknown unique model provider was discarded: %#v", action)
		}
		if action.ActionType == "set_group_routing" {
			if action.BlockedReason == "" || !action.ManualOverrideAllowed || action.AutoEligible {
				t.Fatalf("unknown target must require manual confirmation: %#v", action)
			}
			return
		}
	}
	t.Fatalf("expected a manual routing action, got %#v", actions)
}

func TestNativeAutomationRejectsInvalidPolicyDigest(t *testing.T) {
	policy := storage.DefaultStrategyPolicy()
	policy.TargetMargin = math.NaN()
	binding, err := nativeAutomationPolicy(&policy)
	require.Error(t, err)
	require.Empty(t, binding.PolicyHash, "invalid policy content must not share a usable authorization digest")
}

func TestNativeAutomationLifetimeChoice(t *testing.T) {
	for _, pricing := range []bool{false, true} {
		for _, permanent := range []bool{false, true} {
			t.Run(fmt.Sprintf("pricing=%t/permanent=%t", pricing, permanent), func(t *testing.T) {
				repo, _, _, _, _, _ := openStrategyTestDB(t)
				policy := storage.DefaultStrategyPolicy()
				policy.Mode, policy.AutoWeight, policy.AutoRaisePrice = "execute", true, true
				selected := true
				policy.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{"default": {AutoRaisePrice: &selected}}
				require.NoError(t, repo.SavePolicy(&policy))
				status := &nativedata.AutomationStatus{SupportsNeverExpires: true}
				control := &nativeStrategyFixture{pricing: true, automation: status, pricingAutomation: status, fakeControl: fakeControl{state: downstream.ControlState{GroupRatios: map[string]float64{"default": 1}}}}
				svc := &Service{repo: repo, control: control}
				read := svc.NativeAutomation
				configure := svc.ConfigureNativeAutomation
				if pricing {
					read, configure = svc.NativePricingAutomation, svc.ConfigureNativePricingAutomation
				}
				view, err := read(t.Context())
				require.NoError(t, err)
				require.True(t, view.CanEnable)
				body := view.EnableBody
				if permanent {
					body = view.PermanentEnableBody
				}
				var grant nativedata.AutomationPolicy
				require.NoError(t, json.Unmarshal([]byte(body), &grant))
				require.Equal(t, permanent, grant.NeverExpires)
				_, err = configure(t.Context(), []byte(strings.TrimSuffix(body, "}")+`,"expires_at":0}`))
				require.Error(t, err, "only the exact proof-bound choice may be forwarded")
				view, err = configure(t.Context(), []byte(body))
				require.NoError(t, err)
				require.True(t, view.Enabled)
				require.Equal(t, permanent, view.NeverExpires)
				require.Equal(t, permanent, view.ExpiresAt == 0)
				policy.TargetMargin += .01
				require.NoError(t, repo.SavePolicy(&policy))
				view, err = read(t.Context())
				require.NoError(t, err)
				require.False(t, view.Enabled, "even an indefinite grant must bind the current policy")
				_, err = configure(t.Context(), []byte(body))
				require.Error(t, err, "an older approval cannot authorize an edited policy")
				view, err = configure(t.Context(), []byte(view.DisableBody))
				require.NoError(t, err)
				require.False(t, view.Configured)
				if pricing {
					control.pricingAutomation.SupportsNeverExpires = false
				} else {
					control.automation.SupportsNeverExpires = false
				}
				view, err = read(t.Context())
				require.NoError(t, err)
				require.Empty(t, view.PermanentEnableBody, "an older host must not offer indefinite grants")
				_, err = configure(t.Context(), nil)
				require.Error(t, err)
			})
		}
	}
}

func TestPricingRequiresExplicitGroupDirections(t *testing.T) {
	selected, denied := true, false
	window := 240
	for _, tc := range []struct {
		name     string
		controls map[string]storage.StrategyGroupPriceControl
		master   bool
		raise    bool
		lower    bool
	}{
		{name: "global switches do not select groups", master: true},
		{name: "numeric override does not select directions", master: true, controls: map[string]storage.StrategyGroupPriceControl{"default": {LowerWindowMinutes: &window}}},
		{name: "only explicitly selected lower is allowed", master: true, lower: true, controls: map[string]storage.StrategyGroupPriceControl{"default": {AutoLowerPrice: &selected}}},
		{name: "only explicitly selected raise is allowed", master: true, raise: true, controls: map[string]storage.StrategyGroupPriceControl{"default": {AutoRaisePrice: &selected, AutoLowerPrice: &denied}}},
		{name: "master switch can pause selected groups", controls: map[string]storage.StrategyGroupPriceControl{"default": {AutoRaisePrice: &selected, AutoLowerPrice: &selected}}},
		{name: "names are case sensitive", master: true, controls: map[string]storage.StrategyGroupPriceControl{"Default": {AutoRaisePrice: &selected, AutoLowerPrice: &selected}}},
		{name: "free and removed groups are never authorized", master: true, controls: map[string]storage.StrategyGroupPriceControl{"free": {AutoRaisePrice: &selected}, "removed": {AutoLowerPrice: &selected}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, _, _, _, _, _ := openStrategyTestDB(t)
			policy := storage.DefaultStrategyPolicy()
			policy.Mode, policy.AutoRaisePrice, policy.AutoLowerPrice = "execute", tc.master, tc.master
			policy.GroupPriceControls = tc.controls
			policy.MaxRaisePct, policy.MaxLowerPct = 0.5, 0.5
			policy.MinRevenue, policy.DailyMaxRaisePct, policy.DailyMaxLowerPct = 0, 0, 0
			policy.RaiseCooldownMinutes, policy.LowerCooldownMinutes = 0, 0
			require.NoError(t, repo.SavePolicy(&policy))
			control := &nativeStrategyFixture{pricing: true, fakeControl: fakeControl{state: downstream.ControlState{GroupRatios: map[string]float64{"default": 1, "new-group": 1, "free": 0}}}}
			svc := &Service{repo: repo, control: control}
			view, err := svc.NativePricingAutomation(t.Context())
			require.NoError(t, err)
			var binding nativedata.AutomationPolicy
			require.NoError(t, json.Unmarshal([]byte(view.EnableBody), &binding))
			assert.Equal(t, tc.raise || tc.lower, view.CanEnable)
			assert.NotContains(t, binding.Limits, "new-group")
			assert.NotContains(t, binding.Limits, "free")
			assert.NotContains(t, binding.Limits, "removed")
			limit := binding.Limits["default"]
			assert.Equal(t, tc.raise, limit.MaxRaisePct > 0)
			assert.Equal(t, tc.lower, limit.MaxLowerPct > 0)
			if view.CanEnable {
				_, err := svc.ConfigureNativePricingAutomation(t.Context(), []byte(view.EnableBody))
				require.NoError(t, err)
				control.state.GroupRatios["later-group"] = 2
				updated, err := svc.NativePricingAutomation(t.Context())
				require.NoError(t, err)
				assert.True(t, updated.Enabled, "adding an unselected group must not broaden the existing authorization")
				assert.Equal(t, view.EnableBody, updated.EnableBody)
			}
			for _, direction := range []struct {
				after   string
				allowed bool
			}{{`{"ratio":1.1}`, tc.raise}, {`{"ratio":0.9}`, tc.lower}} {
				// Even a previously persisted auto-eligible plan must recheck selection.
				action := storage.RecommendationAction{ID: 1, ActionType: "set_group_ratio", ScopeID: "default", AutoEligible: true, BeforeJSON: `{"ratio":1}`, AfterJSON: direction.after, ImpactJSON: `{"pricing_evidence_source":"contract"}`}
				err := svc.validateAutomaticRatioActions([]storage.RecommendationAction{action}, policy, time.Now())
				if direction.allowed {
					assert.NoError(t, err)
				} else {
					assert.Error(t, err, "a stale action must not inherit permission from the global switch")
				}
			}
		})
	}
}

package strategy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
)

type fakeControl struct{ state downstream.ControlState }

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
			t.Fatalf("historical low margin produced ratio action: %#v", action)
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
	if proposed, _ := group["proposed_ratio"].(float64); math.Abs(proposed-0.14) > 1e-9 {
		t.Fatalf("proposed ratio = %f, want 0.14", proposed)
	}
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



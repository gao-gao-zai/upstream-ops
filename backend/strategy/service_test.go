package strategy

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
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
	facts := []storage.MarginFact{
		{BucketStart: now.Add(-30 * time.Minute), BucketEnd: now, DownstreamID: item.ID, DownstreamChannelID: 11, DownstreamChannelName: "cheap", DownstreamGroup: "default", ModelName: "gpt-4o", UpstreamChannelID: 1, UpstreamKeyID: 1, Revenue: 100, Cost: 70, ExpectedRevenue: 100, ExpectedCost: 70, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
		{BucketStart: now.Add(-30 * time.Minute), BucketEnd: now, DownstreamID: item.ID, DownstreamChannelID: 12, DownstreamChannelName: "expensive", DownstreamGroup: "default", ModelName: "gpt-4o", UpstreamChannelID: 2, UpstreamKeyID: 2, Revenue: 100, Cost: 90, ExpectedRevenue: 100, ExpectedCost: 90, Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now},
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
	if run.Status != "applied" || len(run.Steps) == 0 {
		t.Fatalf("execution = %#v", run)
	}
	partial, err := service.Plan(plan.ID)
	if err != nil {
		t.Fatal(err)
	}
	if partial.Status != "partially_applied" {
		t.Fatalf("plan status after one action = %s", partial.Status)
	}
	routingApplied := false
	for _, action := range partial.Actions {
		if action.ID == routingAction.ID {
			routingApplied = action.Status == "applied" && action.ExecutedBy == "test" && action.ExecutionRunID != nil
		}
	}
	if !routingApplied {
		t.Fatal("action execution audit was not persisted")
	}
	oldWeight := control.state.Channels[0].Weight
	control.state.Channels[0].Weight++
	if _, err := service.Execute(context.Background(), plan.ID, "test"); err == nil {
		t.Fatal("expected state conflict between individual actions")
	}
	conflicted, err := service.Plan(plan.ID)
	if err != nil || conflicted.Status != "conflicted" {
		t.Fatalf("conflicted plan = %#v, err = %v", conflicted, err)
	}
	control.state.Channels[0].Weight = oldWeight
	if err := repo.UpdatePlanStatus(plan.ID, "partially_applied", ""); err != nil {
		t.Fatal(err)
	}
	remaining, err := service.Execute(context.Background(), plan.ID, "test")
	if err != nil {
		t.Fatal(err)
	}
	if remaining.Status != "applied" {
		t.Fatalf("remaining execution = %#v", remaining)
	}
	completed, err := service.Plan(plan.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != "applied" {
		t.Fatalf("completed plan status = %s", completed.Status)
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
	candidates, excluded := service.candidatesForGroup("default", 1, 10, map[string]struct{}{"gpt-4o": {}}, channels, facts, signals)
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
	if actions[0].AutoEligible || actions[0].BlockedReason == "" {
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
		if action.AutoEligible || action.BlockedReason == "" {
			t.Fatalf("missing-signal primary demotion must require approval: %#v", action)
		}
		return
	}
	t.Fatalf("expected routing action, got %#v", actions)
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

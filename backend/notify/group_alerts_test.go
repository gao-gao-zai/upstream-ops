package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func groupAlertDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "group.db")})
	require.NoError(t, err)
	conn, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, db.AutoMigrate(&storage.GroupIncident{}, &storage.GroupDelivery{}, &storage.NotificationChannel{},
		&storage.NativeGroupDelivery{}, &storage.NativeNotifyState{},
		&storage.HealthTarget{}, &storage.HealthSettings{}, &storage.HealthSnapshot{}, &storage.HealthObservation{},
		&storage.StrategyPolicy{}, &storage.EventRecord{}, &storage.RecommendationPlan{}, &storage.RecommendationAction{}))
	return db
}

func TestGroupAlertSubscriptionsAreOptIn(t *testing.T) {
	for _, raw := range []string{"", "[]", "{", `{"only":true}`} {
		require.False(t, groupSubscription(raw).matches("a"))
	}
	for _, raw := range []string{`{"enabled":true}`, `{"enabled":true,"all":true,"groups":["a"]}`, `{"enabled":true,"groups":[" "]}`, `{"enabled":true,"all":true,"typo":true}`} {
		_, err := NormalizeGroupAlerts(raw)
		require.Error(t, err)
	}
	raw, err := NormalizeGroupAlerts(`{"enabled":true,"only":true,"groups":["A"," a ","a"]}`)
	require.NoError(t, err)
	require.Equal(t, []string{"A", "a"}, groupSubscription(raw).Groups)
	require.True(t, groupSubscription(raw).Only)
	require.False(t, groupSubscription(raw).matches("aa"))
	repo := routingRepository(t)
	for i, groups := range []string{"", raw, `{"enabled":true,"all":true}`} {
		require.NoError(t, repo.CreateChannel(&storage.NotificationChannel{Name: fmt.Sprint(i), GroupAlerts: groups, Enabled: true}))
	}
	count := 0
	d := NewDispatcher(repo, nil, nil, Policy{})
	require.NoError(t, d.fanout(t.Context(), func(_ []Subscription, _ func(Message)) { count++ }))
	require.Equal(t, 2, count, "group-only destinations should skip upstream events")
	require.NoError(t, d.Dispatch(t.Context(), Message{Event: storage.EventGroupFault}))
}

func TestGroupAlertUsesDurableHealthActionAndPostSwitchEvidence(t *testing.T) {
	db := groupAlertDB(t)
	now := time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)
	target := storage.HealthTarget{ID: 1, DownstreamID: 7, DownstreamChannelID: 9, DownstreamGroups: `["red","blue"]`, Enabled: true, RemoteStatus: 1, LastSeenAt: now}
	require.NoError(t, db.Create(&target).Error)
	require.NoError(t, db.Create(&storage.HealthSnapshot{TargetID: 1, State: storage.HealthStateOpen, ObservedAt: &now}).Error)
	policy := storage.DefaultStrategyPolicy()
	policy.Mode = "execute"
	policy.AutoHealthFailover = true
	policy.EventTriggers = []string{"channel_health_changed"}
	require.NoError(t, storage.NewStrategies(db).SavePolicy(&policy))
	for i, raw := range []string{"", `{"enabled":true,"groups":["blue"]}`, `{"enabled":true,"only":true,"groups":["red"]}`, `{"enabled":true,"all":true}`} {
		require.NoError(t, db.Create(&storage.NotificationChannel{Name: fmt.Sprint(i), GroupAlerts: raw, Enabled: true, Type: storage.NotifyWebhook}).Error)
	}
	add := func(start int, group string, count int, success bool) {
		for i := range count {
			row := storage.HealthObservation{TargetID: 1, Source: "downstream", SourceRecordID: fmt.Sprintf("%s-%d", group, start+i), DownstreamGroup: group, StartedAt: now.Add(time.Duration(start+i) * time.Second), Success: success}
			require.NoError(t, db.Create(&row).Error)
		}
	}
	scan := func(offset int, want int) {
		require.NoError(t, scanGroupAlerts(db, now.Add(time.Duration(offset)*time.Second), 7))
		var out []storage.GroupDelivery
		require.NoError(t, db.Find(&out).Error)
		require.Len(t, out, want)
		for _, row := range out {
			require.Equal(t, storage.EventGroupRecovered, row.Event)
			require.GreaterOrEqual(t, row.ChannelID, uint(3))
			require.Contains(t, row.Body, "路由调整后")
		}
	}
	add(-3, "red", 3, false)
	scan(0, 0)
	plan := storage.RecommendationPlan{ObservationAt: now, Status: "executing", SummaryJSON: `{"downstream_id":7,"groups":[{"group":"red","decision_kind":"failover","decision_v2":true}]}`}
	require.NoError(t, db.Create(&plan).Error)
	action := storage.RecommendationAction{PlanID: plan.ID, Status: "pending", ActionType: "set_group_routing", ReasonCode: "health_failover", AutoEligible: true, ImpactJSON: `{"affected_groups":["red"]}`}
	require.NoError(t, db.Create(&action).Error)
	scan(1, 0)
	applied := now.Add(2 * time.Second)
	require.NoError(t, db.Model(&action).Updates(map[string]any{"status": "applied", "executed_at": applied}).Error)
	require.NoError(t, db.Model(&plan).Update("status", "applied").Error)
	add(3, "blue", 5, true)
	scan(9, 0)
	add(10, "red", 5, true)
	scan(16, 2)
	scan(17, 2)
	var native []storage.NativeGroupDelivery
	require.NoError(t, db.Find(&native).Error)
	require.Len(t, native, 1)
	require.Equal(t, storage.EventGroupRecovered, native[0].Event)
	require.Equal(t, "switched_healthy", native[0].Reason)
	attempts := map[uint]int{}
	send := func(_ context.Context, ch *storage.NotificationChannel, _ Message) error {
		attempts[ch.ID]++
		if ch.ID == 4 && attempts[ch.ID] == 1 {
			return errors.New("offline")
		}
		return nil
	}
	require.NoError(t, flushGroupAlerts(t.Context(), db, now.Add(time.Minute), send))
	require.NoError(t, flushGroupAlerts(t.Context(), db, now.Add(90*time.Second).In(time.FixedZone("test", 8*3600)), send))
	require.Equal(t, map[uint]int{3: 1, 4: 1}, attempts)
	require.NoError(t, flushGroupAlerts(t.Context(), db, now.Add(3*time.Minute), send))
	scan(20, 0)
	require.Equal(t, map[uint]int{3: 1, 4: 2}, attempts)
	// A new incident after the recovery watermark is eligible for one alert.
	add(21, "red", 3, false)
	require.NoError(t, db.Model(&policy).Update("enabled", false).Error)
	require.NoError(t, scanGroupAlerts(db, now.Add(25*time.Second), 7))
	require.NoError(t, scanGroupAlerts(db, now.Add(26*time.Second), 7))
	var out []storage.GroupDelivery
	require.NoError(t, db.Find(&out).Error)
	require.Len(t, out, 2)
	require.Equal(t, storage.EventGroupFault, out[0].Event)
	require.NoError(t, db.Model(&storage.NotificationChannel{}).Where("id = ?", 4).Update("enabled", false).Error)
	require.NoError(t, flushGroupAlerts(t.Context(), db, now.Add(time.Minute), send))
	require.Equal(t, map[uint]int{3: 2, 4: 2}, attempts)
}

type groupHost func(context.Context, []byte) (int, error)

func (f groupHost) PushNotifyEvents(ctx context.Context, body []byte) (int, error) {
	return f(ctx, body)
}

func TestGroupAlertNativeWithNoOpsDestinations(t *testing.T) {
	db := groupAlertDB(t)
	now := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
	add := func(id uint, start, count int, success bool) {
		for i := range count {
			when := now.Add(time.Duration(start+i) * time.Second)
			row := storage.HealthObservation{
				TargetID: id, Source: "downstream", DownstreamGroup: "Red", SourceRecordID: fmt.Sprintf("%d-%d", id, start+i),
				ModelName: fmt.Sprintf("private-model-%d", i), ErrorMessage: "private-error", StartedAt: when, CollectedAt: when, Success: success,
			}
			require.NoError(t, db.Create(&row).Error)
		}
	}
	for _, id := range []uint{7, 8} {
		target := storage.HealthTarget{ID: id, DownstreamID: id, DownstreamChannelID: 9, DownstreamGroups: `["Red"]`, RemoteStatus: 1, LastSeenAt: now}
		require.NoError(t, db.Create(&target).Error)
		add(id, -3, 3, false)
	}
	require.NoError(t, scanGroupAlerts(db, now, 0))
	var count int64
	require.NoError(t, db.Model(&storage.GroupIncident{}).Count(&count).Error)
	require.Zero(t, count)
	require.NoError(t, scanGroupAlerts(db, now, 7))
	require.NoError(t, scanGroupAlerts(db, now, 7))
	require.NoError(t, db.Model(&storage.GroupIncident{}).Count(&count).Error)
	require.EqualValues(t, 1, count)
	var attempts [][]byte
	host := groupHost(func(_ context.Context, body []byte) (int, error) {
		attempts = append(attempts, body)
		switch len(attempts) {
		case 1:
			return 400, nil // old host
		case 2:
			return 0, errors.New("response lost")
		case 3:
			// A verified recovery races the old ACK. The newer delivery must survive.
			add(7, 19, 5, true)
			require.NoError(t, scanGroupAlerts(db, now.Add(24*time.Second), 7))
		}
		return 200, nil
	})
	flush := func(offset int) error {
		// Only the DB is carried across worker restarts.
		bridge := GroupBridge{DownstreamID: 7, Client: host}
		return bridge.flush(t.Context(), db, now.Add(time.Duration(offset)*time.Second))
	}
	require.Error(t, flush(0))
	require.NoError(t, flush(1))
	require.Error(t, flush(7))
	require.NoError(t, flush(20))
	require.NoError(t, flush(25))
	require.NoError(t, flush(90))
	require.Len(t, attempts, 4)
	require.Equal(t, attempts[0], attempts[1])
	require.Equal(t, attempts[0], attempts[2])
	var source string
	for i, body := range [][]byte{attempts[0], attempts[3]} {
		var batch struct {
			Version int
			Source  string
			Events  []struct {
				ID       string
				Sequence int
				Type     string
				Data     map[string]any
			}
		}
		require.NoError(t, json.Unmarshal(body, &batch))
		require.Equal(t, 2, batch.Version)
		require.Len(t, batch.Events, 1)
		event := batch.Events[0]
		require.Regexp(t, "^[a-z0-9-]{1,36}$", event.ID)
		require.Equal(t, i+1, event.Sequence)
		require.Equal(t, []string{"downstream.group.fault", "downstream.group.recovered"}[i], event.Type)
		require.Equal(t, map[string]any{"downstream_id": float64(7), "downstream_group": "Red", "group_reason": []string{"disabled", "healthy"}[i]}, event.Data)
		require.NotContains(t, string(body), "private-")
		if i == 0 {
			source = batch.Source
			require.Len(t, source, 64)
		} else {
			require.Equal(t, source, batch.Source)
		}
	}
}

func TestGroupAlertCannotHandleFailureAndTimeout(t *testing.T) {
	now := time.Now()
	g := &health.GroupEvidence{Policy: storage.DefaultHealthThresholdPolicy(), CanTrigger: true}
	config := &storage.StrategyPolicy{Mode: "execute", Enabled: true, AutoHealthFailover: true, EventTriggers: []string{"channel_health_changed"}}
	blocked := groupPlan{plan: storage.RecommendationPlan{ID: 8, ObservationAt: now}, Groups: []groupDecision{{Group: "red", Blocked: true}}}
	failed := groupPlan{plan: blocked.plan, Groups: []groupDecision{{Group: "red", Kind: "failover"}}, actions: []storage.RecommendationAction{{ActionType: "set_group_routing", ImpactJSON: `{"groups":["red"]}`, Status: "compensated"}}}
	for _, s := range []groupStrategy{{}, {policy: config, plans: []groupPlan{blocked}}, {policy: config, plans: []groupPlan{failed}}, {policy: config, failedAt: now}} {
		state := storage.GroupIncident{GroupName: "red", OpenedAt: &now}
		require.Equal(t, storage.EventGroupFault, advanceGroup(&state, g, &s, now).Event)
		require.Empty(t, advanceGroup(&state, g, nil, now.Add(time.Hour)).Event)
	}
	state := storage.GroupIncident{GroupName: "red", OpenedAt: &now}
	require.Empty(t, advanceGroup(&state, g, &groupStrategy{policy: config}, now).Event)
	require.Equal(t, storage.EventGroupFault, advanceGroup(&state, g, &groupStrategy{policy: config}, now.Add(3*time.Minute)).Event)
	applied := now.Add(time.Second)
	deadline := applied.Add(2 * time.Minute)
	state = storage.GroupIncident{GroupName: "red", OpenedAt: &now, AppliedAt: &applied, Deadline: &deadline}
	require.Equal(t, storage.EventGroupFault, advanceGroup(&state, g, nil, deadline).Event)
	state.Alerted = false
	for i := range 3 {
		g.Requests = append(g.Requests, storage.HealthObservation{Source: "downstream", StartedAt: applied.Add(time.Duration(i+1) * time.Second)})
	}
	require.Contains(t, advanceGroup(&state, g, nil, applied.Add(time.Minute)).Body, "仍达到故障阈值")
}

func TestGroupAlertUnmonitoredBusinessFaultAndRecovery(t *testing.T) {
	db := groupAlertDB(t)
	now := time.Now().UTC().Truncate(time.Second)
	target := storage.HealthTarget{ID: 1, DownstreamID: 7, DownstreamChannelID: 9, DownstreamGroups: `["red"]`, RemoteStatus: 1, LastSeenAt: now}
	require.NoError(t, db.Create(&target).Error)
	// A prior snapshot from when monitoring was enabled cannot trigger a plan.
	require.NoError(t, db.Create(&storage.HealthSnapshot{TargetID: 1, State: storage.HealthStateOpen, ObservedAt: &now}).Error)
	policy := storage.DefaultStrategyPolicy()
	policy.Mode, policy.AutoHealthFailover = "execute", true
	policy.EventTriggers = []string{"channel_health_changed"}
	require.NoError(t, storage.NewStrategies(db).SavePolicy(&policy))
	require.NoError(t, db.Create(&storage.NotificationChannel{Name: "red", GroupAlerts: `{"enabled":true,"groups":["red"]}`, Enabled: true, Type: storage.NotifyWebhook}).Error)
	check := func(offset, count int, success bool, want storage.NotificationEvent) {
		for i := range count {
			id := fmt.Sprint(offset + i)
			at := now.Add(time.Duration(offset+i) * time.Second)
			row := storage.HealthObservation{TargetID: 1, Source: "downstream", SourceRecordID: id, RequestID: id, DownstreamGroup: "red", StartedAt: at, CollectedAt: at, Success: success}
			require.NoError(t, db.Create(&row).Error)
		}
		scanAt := now.Add(time.Duration(offset+count) * time.Second)
		require.NoError(t, scanGroupAlerts(db, scanAt, 0))
		var out []storage.GroupDelivery
		require.NoError(t, db.Find(&out).Error)
		require.Len(t, out, 1)
		require.Equal(t, want, out[0].Event)
		require.Equal(t, "red", out[0].GroupName)
	}
	check(0, 3, false, storage.EventGroupFault)
	check(4, 5, true, storage.EventGroupRecovered)
}

func TestGroupAlertEligiblePlanNeedsAutomationOrReceipt(t *testing.T) {
	now := time.Now()
	g := &health.GroupEvidence{Policy: storage.DefaultHealthThresholdPolicy(), CanTrigger: true}
	policy := storage.DefaultStrategyPolicy()
	policy.Mode, policy.AutoHealthFailover = "observe", true
	policy.EventTriggers = []string{"channel_health_changed"}
	plan := groupPlan{
		plan:    storage.RecommendationPlan{ID: 8, ObservationAt: now, Status: "observed"},
		Groups:  []groupDecision{{Group: "red", Kind: "failover"}},
		actions: []storage.RecommendationAction{{ActionType: "set_group_routing", Status: "pending", AutoEligible: true, ImpactJSON: `{"groups":["red"]}`}},
	}
	s := groupStrategy{policy: &policy, plans: []groupPlan{plan}}
	initial := storage.GroupIncident{GroupName: "red", OpenedAt: &now}
	state := initial
	require.Equal(t, storage.EventGroupFault, advanceGroup(&state, g, &s, now).Event)
	policy.Mode = "execute"
	s.failedAt = now
	state = initial
	require.Contains(t, advanceGroup(&state, g, &s, now).Body, "评估失败")
	// The policy may have changed since a confirmed routing write.
	policy.Mode = "observe"
	s.failedAt = time.Time{}
	applied := now.Add(time.Second)
	s.plans[0].plan.Status = "applied"
	s.plans[0].actions[0].Status = "applied"
	s.plans[0].actions[0].ExecutedAt = &applied
	state = initial
	require.Empty(t, advanceGroup(&state, g, &s, applied).Event)
	require.Equal(t, &applied, state.AppliedAt)
	require.Equal(t, storage.EventGroupFault, advanceGroup(&state, g, nil, applied.Add(2*time.Minute)).Event)
}

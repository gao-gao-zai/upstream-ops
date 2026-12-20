package nativenotify

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

type fakeChannels map[uint]string

func (c fakeChannels) FindByID(id uint) (*storage.Channel, error) {
	name, ok := c[id]
	if !ok {
		return nil, errors.New("not found")
	}
	return &storage.Channel{ID: id, Name: name, SiteURL: "https://up.example", Username: "ops-user"}, nil
}

const secretError = `status 502: Get "https://up.example/api?key=sk-secret-123" user 77 from 203.0.113.9`

func testEvent(sequence uint64, eventType string, data map[string]any) eventbus.Event {
	return eventbus.Event{
		Sequence: sequence, ID: eventbus.NewID(), Type: eventType, Source: "test", AggregateID: "12",
		OccurredAt: time.Unix(1764400000, 0), Summary: "secret summary up.example", Data: data,
		Actor: &eventbus.Actor{Type: "user", ID: "ops-user", IP: "203.0.113.9"},
	}
}

// replayed returns the event as the durable log returns it: JSON-decoded data.
func replayed(t *testing.T, event eventbus.Event) eventbus.Event {
	raw, err := json.Marshal(event.Data)
	require.NoError(t, err)
	event.Data = map[string]any{}
	require.NoError(t, json.Unmarshal(raw, &event.Data))
	return event
}

func projectJSON(t *testing.T, p *projector, event eventbus.Event) (string, bool) {
	wire, ok := p.project(event)
	if !ok {
		return "", false
	}
	raw, err := json.Marshal(wire.Data)
	require.NoError(t, err)
	return string(raw), true
}

func newTestProjector() *projector {
	return newProjector(fakeChannels{3: "  acme-main  ", 4: strings.Repeat("名", 80)}, func() uint { return 2 })
}

func TestProjectorWhitelistsLiveAndReplayedEvents(t *testing.T) {
	previous := 99.5
	cases := []struct {
		name  string
		event eventbus.Event
		want  string
	}{
		{"slow health", testEvent(1, "health.channel.state_changed", map[string]any{"target_id": uint(7), "from": "healthy", "to": "degraded", "reason": "首字延迟 P95 达到降级阈值", "ttft_samples": 5, "slow_samples": 2, "ttft_p95_ms": 26575, "ttft_limit_ms": 20000, "hold_sec": 120, "window_sec": 600, "request_count": 6, "failure_count": 1, "raw": "private"}),
			`{"target_id":7,"from":"healthy","to":"degraded","health_cause":"ttft","ttft_samples":5,"slow_samples":2,"ttft_p95_ms":26575,"ttft_limit_ms":20000,"hold_sec":120,"window_sec":600,"request_count":6,"failure_count":1}`},
		{"missing health", testEvent(1, "health.channel.state_changed", map[string]any{"target_id": uint(7), "from": "healthy", "to": "unknown", "probe_expected": true, "reason": "健康数据已过期"}),
			`{"target_id":7,"from":"healthy","to":"unknown","health_cause":"stale"}`},
		{"confirmed circuit", testEvent(1, "health.channel.fault_confirmed", map[string]any{"target_id": uint(7), "to": "open", "reason": "连续请求失败达到故障阈值", "failure_count": 6}), `{"target_id":7,"to":"open","health_cause":"failures","failure_count":6}`},
		{"confirmed gap", testEvent(1, "health.channel.probe_missing", map[string]any{"target_id": uint(7), "to": "unknown"}), `{"target_id":7,"to":"unknown"}`},
		{"cancelled gap", testEvent(1, "health.channel.probe_resumed", map[string]any{"target_id": uint(7), "to": "unknown"}), `{"target_id":7,"to":"unknown"}`},
		{"health native", testEvent(1, "health.channel.state_changed", map[string]any{"target_id": uint(7), "downstream_id": uint(2), "upstream_channel_id": uint(3), "from": storage.HealthStateDegraded, "to": storage.HealthStateOpen, "reason": "原因 up.example"}),
			`{"target_id":7,"upstream_channel_id":3,"newapi_channel_id":12,"upstream_channel_name":"acme-main","from":"degraded","to":"open"}`},
		{"health foreign", testEvent(2, "health.channel.state_changed", map[string]any{"target_id": uint(8), "downstream_id": uint(5), "upstream_channel_id": uint(0), "from": storage.HealthStateOpen, "to": storage.HealthStateHealthy, "reason": "x"}),
			`{"target_id":8,"from":"open","to":"healthy"}`},
		{"balance low", testEvent(3, "monitor.balance.threshold_crossed", map[string]any{"channel_id": uint(3), "balance": 12.6, "threshold": 50.4, "previous_balance": &previous}),
			`{"upstream_channel_id":3,"balance":13,"threshold":50,"upstream_channel_name":"acme-main"}`},
		{"balance recovered", testEvent(4, "monitor.balance.recovered", map[string]any{"channel_id": uint(3), "balance": 0.2, "threshold": 0.4, "previous_balance": &previous}),
			`{"upstream_channel_id":3,"balance":0,"threshold":0,"upstream_channel_name":"acme-main"}`},
		{"login failed", testEvent(5, "channel.login.failed", map[string]any{"channel_id": uint(3), "error": secretError}),
			`{"upstream_channel_id":3,"upstream_channel_name":"acme-main","error_class":"http_5xx"}`},
		{"login succeeded", testEvent(6, "channel.login.succeeded", map[string]any{"channel_id": uint(3), "user_id": int64(77)}),
			`{"upstream_channel_id":3,"upstream_channel_name":"acme-main"}`},
		{"monitor failed", testEvent(7, "monitor.channel.failed", map[string]any{"channel_id": uint(3), "notification_event": storage.EventMonitorFailed, "job": "rates", "error": "dial tcp 203.0.113.9:443: connection refused"}),
			`{"upstream_channel_id":3,"upstream_channel_name":"acme-main","notification_event":"monitor_failed","job":"rates","error_class":"network"}`},
		{"monitor succeeded", testEvent(8, "monitor.channel.succeeded", map[string]any{"channel_id": uint(3), "job": "rates"}),
			`{"upstream_channel_id":3,"upstream_channel_name":"acme-main","job":"rates"}`},
		{"scan failed", testEvent(9, "monitor.scan.failed", map[string]any{"job": "balance", "error": "database is locked"}),
			`{"job":"balance","error_class":"unknown"}`},
		{"downstream failed", testEvent(10, "downstream.connection.failed", map[string]any{"downstream_id": uint(2), "error": "status 401: " + secretError}),
			`{"downstream_id":2,"error_class":"auth"}`},
		{"downstream succeeded", testEvent(11, "downstream.connection.succeeded", map[string]any{"downstream_id": uint(2), "version": "v1", "role": "root"}),
			`{"downstream_id":2}`},
		{"execution failed", testEvent(12, "strategy.execution.failed", map[string]any{"run_id": uint(5), "plan_id": uint(6), "error": secretError, "status": "compensated"}),
			`{"run_id":5,"plan_id":6,"error_class":"http_5xx","status":"compensated"}`},
		{"action failed", testEvent(13, "strategy.action.failed", map[string]any{"run_id": uint(5), "plan_id": uint(6), "action_id": uint(9), "error": "timeout"}),
			`{"run_id":5,"plan_id":6,"action_id":9,"error_class":"timeout"}`},
		{"native completed", testEvent(14, "strategy.execution.completed", map[string]any{"run_id": uint(5), "plan_id": uint(6), "command_id": "cmd", "status": "verification_failed", "actor": "ops-user"}),
			`{"run_id":5,"plan_id":6,"status":"verification_failed"}`},
		{"completed unknown status", testEvent(15, "strategy.execution.completed", map[string]any{"run_id": uint(5), "plan_id": uint(6), "status": "partially_applied"}),
			`{"run_id":5,"plan_id":6,"status":"other"}`},
		{"evaluation failed", testEvent(16, "strategy.evaluation.failed", map[string]any{"trigger": "event:channel_health", "cause_types": []string{"x"}, "error": secretError}),
			`{"error_class":"http_5xx","trigger":"event:channel_health"}`},
		{"evaluation unknown trigger", testEvent(17, "strategy.evaluation.failed", map[string]any{"trigger": "manual", "error": "x"}),
			`{"error_class":"unknown","trigger":"other"}`},
		{"margin failed", testEvent(18, "margin.sync.failed", map[string]any{"job": "collect", "error": secretError, "duration_ms": int64(5)}),
			`{"job":"margin_collect","error_class":"http_5xx"}`},
		{"scheduler failed", testEvent(19, "scheduler.job.failed", map[string]any{"job": "temporary_group_ratios", "error": "context deadline exceeded"}),
			`{"job":"temporary_group_ratios","error_class":"timeout"}`},
		{"long channel name", testEvent(20, "channel.login.failed", map[string]any{"channel_id": uint(4)}),
			`{"upstream_channel_id":4,"upstream_channel_name":"` + strings.Repeat("名", 64) + `","error_class":"unknown"}`},
	}
	live, replay := newTestProjector(), newTestProjector()
	for _, item := range cases {
		t.Run(item.name, func(t *testing.T) {
			got, ok := projectJSON(t, live, item.event)
			require.True(t, ok)
			require.JSONEq(t, item.want, got)
			fromLog, ok := projectJSON(t, replay, replayed(t, item.event))
			require.True(t, ok)
			require.JSONEq(t, item.want, fromLog)
			for _, forbidden := range []string{"error\"", "sk-secret", "up.example", "203.0.113", "user_id", "ops-user", "summary", "actor", "previous", "原因", "command_id", "cmd", "root", "cause_types", "duration"} {
				require.NotContains(t, got, forbidden)
			}
		})
	}
}

func TestProjectorEnvelope(t *testing.T) {
	p := newTestProjector()
	event := testEvent(42, "downstream.connection.failed", map[string]any{"downstream_id": uint(2), "error": "x"})
	wire, ok := p.project(event)
	require.True(t, ok)
	raw, err := json.Marshal(wire)
	require.NoError(t, err)
	require.JSONEq(t, `{"id":"`+event.ID+`","sequence":42,"type":"downstream.connection.failed","occurred_at":1764400000,"data":{"downstream_id":2,"error_class":"unknown"}}`, string(raw))
	for _, forbidden := range []string{"summary", "actor", "source", "aggregate", "severity"} {
		require.NotContains(t, string(raw), forbidden)
	}
}

func TestProjectorSkipsUnlistedEvents(t *testing.T) {
	p := newTestProjector()
	skipped := []eventbus.Event{
		testEvent(1, "monitor.balance.changed", map[string]any{"channel_id": uint(3), "balance": 1.0}),
		testEvent(2, "channel.redeem.succeeded", map[string]any{"channel_id": uint(3)}),
		testEvent(3, "monitor.announcement.detected", map[string]any{"channel_id": uint(3), "title": "x"}),
		testEvent(4, "security.login.failed", map[string]any{"username": "admin"}),
		testEvent(5, "strategy.execution.completed", map[string]any{"run_id": uint(5), "status": "applied"}),
		testEvent(6, "strategy.execution.completed", map[string]any{"run_id": uint(5)}),
		testEvent(7, "scheduler.job.completed", map[string]any{"job": "balance"}),
		testEvent(8, "scheduler.job.failed", map[string]any{"job": "retention", "error": "x"}),
		testEvent(9, "margin.sync.failed", map[string]any{"job": "margin_collect"}),
		testEvent(10, "monitor.scan.failed", map[string]any{"job": "subscription"}),
		testEvent(11, "monitor.channel.failed", map[string]any{"channel_id": uint(3), "notification_event": "balance_low"}),
		testEvent(12, "health.channel.state_changed", map[string]any{"target_id": uint(7), "to": "broken"}),
		testEvent(13, "health.channel.state_changed", map[string]any{"to": "open"}),
		testEvent(14, "monitor.balance.threshold_crossed", map[string]any{"balance": 1.0}),
		testEvent(15, "downstream.connection.failed", map[string]any{"downstream_id": int64(1) << 40}),
		testEvent(16, "strategy.action.failed", map[string]any{"plan_id": uint(1)}),
		testEvent(17, "notify.event_gap", map[string]any{}),
	}
	for _, event := range skipped {
		_, ok := p.project(event)
		require.False(t, ok, event.Type)
	}
	bad := testEvent(18, "downstream.connection.failed", map[string]any{"downstream_id": uint(2)})
	bad.ID = "bad id!"
	_, ok := p.project(bad)
	require.False(t, ok)
	bad.ID, bad.Sequence = eventbus.NewID(), 0
	_, ok = p.project(bad)
	require.False(t, ok)
}

func TestProjectorSuccessFilter(t *testing.T) {
	p := newTestProjector()
	forwarded := func(eventType string, data map[string]any) bool {
		_, ok := p.project(testEvent(1, eventType, data))
		return ok
	}
	login := map[string]any{"channel_id": uint(3)}
	require.True(t, forwarded("channel.login.succeeded", login), "first success clears an older condition")
	require.False(t, forwarded("channel.session.refreshed", login), "repeated success stays local")
	require.True(t, forwarded("channel.login.failed", login))
	require.True(t, forwarded("channel.login.succeeded", login), "success after a failure")
	require.False(t, forwarded("channel.login.succeeded", login))

	balance := map[string]any{"channel_id": uint(3), "job": "balance"}
	require.True(t, forwarded("monitor.channel.succeeded", balance))
	require.False(t, forwarded("monitor.channel.succeeded", balance))
	require.True(t, forwarded("monitor.channel.succeeded", map[string]any{"channel_id": uint(3), "job": "rates"}), "keys are per job")
	require.True(t, forwarded("monitor.channel.failed", map[string]any{"channel_id": uint(3), "notification_event": storage.EventLoginFailed, "job": "balance"}))
	require.True(t, forwarded("monitor.channel.succeeded", balance), "the login failure needs recovery")
	require.False(t, forwarded("channel.login.succeeded", login), "monitor success also recovered the login")
	require.True(t, forwarded("monitor.channel.failed", map[string]any{"channel_id": uint(3), "notification_event": storage.EventLoginFailed, "job": "balance"}))
	require.True(t, forwarded("channel.login.succeeded", login))
	require.False(t, forwarded("monitor.channel.succeeded", balance), "a login-only failure did not reopen the job")
	require.True(t, forwarded("monitor.channel.failed", map[string]any{"channel_id": uint(3), "notification_event": storage.EventMonitorFailed, "job": "balance"}))
	require.False(t, forwarded("channel.login.succeeded", login), "a job failure did not reopen the login")
	require.True(t, forwarded("monitor.channel.succeeded", balance))
	require.True(t, forwarded("channel.login.failed", login))
	require.False(t, forwarded("monitor.channel.succeeded", map[string]any{"channel_id": uint(3), "job": "unknown"}))
	require.True(t, forwarded("monitor.channel.succeeded", balance), "a standalone login failure needs recovery even when the job is healthy")
	require.False(t, forwarded("monitor.channel.succeeded", balance))
	require.False(t, forwarded("channel.session.refreshed", login))

	require.True(t, forwarded("monitor.scan.completed", map[string]any{"job": "rates"}))
	require.False(t, forwarded("monitor.scan.completed", map[string]any{"job": "rates"}))
	require.True(t, forwarded("monitor.scan.failed", map[string]any{"job": "rates"}))
	require.True(t, forwarded("monitor.scan.completed", map[string]any{"job": "rates"}))

	require.True(t, forwarded("scheduler.job.completed", map[string]any{"job": "margin_collect"}))
	require.False(t, forwarded("margin.sync.completed", map[string]any{"job": "collect"}), "margin and scheduler share the key")
	require.True(t, forwarded("margin.sync.failed", map[string]any{"job": "collect"}))
	require.True(t, forwarded("scheduler.job.completed", map[string]any{"job": "margin_collect"}))
}

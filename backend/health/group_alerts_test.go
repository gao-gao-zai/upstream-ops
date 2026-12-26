package health

import (
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestGroupAlertsExactEvidence(t *testing.T) {
	now := time.Now()
	p := storage.DefaultHealthThresholdPolicy()
	target := storage.HealthTarget{ID: 1, DownstreamID: 7, Enabled: true, RemoteStatus: 1, DownstreamGroups: `["red","blue"]`}
	var rows []storage.HealthObservation
	for i, model := range []string{"m1", "m2", "m3"} {
		rows = append(rows, storage.HealthObservation{TargetID: 1, Source: "downstream", DownstreamGroup: "red", ModelName: model, StartedAt: now.Add(time.Duration(i-10) * time.Second)})
	}
	for _, group := range []string{"", "blue", "red"} {
		rows = append(rows, storage.HealthObservation{TargetID: 1, Source: "downstream", DownstreamGroup: group, StatusCode: 400, StartedAt: now.Add(-time.Second)})
	}
	groups := groupEvidence([]storage.HealthTarget{target}, nil, rows, p, now)
	red := groups[GroupKey{7, "red"}]
	require.Len(t, red.Requests, 3)
	require.Empty(t, groups[GroupKey{7, "blue"}].Requests)
	fault, _, _, _ := red.Verdict(time.Time{}, now)
	require.True(t, fault)
	fault, _, _, _ = red.Verdict(now.Add(-9*time.Second), now)
	require.False(t, fault, "pre-execution failures do not count")
	fault, _, _, _ = red.Verdict(time.Time{}, now.Add(time.Hour))
	require.False(t, fault)
}

func TestGroupAlertsProbeFallbackRequiresAllRoutes(t *testing.T) {
	now := time.Now()
	p := storage.DefaultHealthThresholdPolicy()
	target := storage.HealthTarget{ID: 1, DownstreamID: 7, RemoteStatus: 1, Enabled: true, DownstreamGroups: `["red"]`}
	other := target
	other.ID = 2
	snapshot := storage.HealthSnapshot{TargetID: 1, State: storage.HealthStateOpen, ObservedAt: &now}
	probe := storage.HealthObservation{TargetID: 1, Source: "upstream", MatchConfidence: "active_probe", StartedAt: now.Add(-time.Second), CollectedAt: now}
	check := func(targets []storage.HealthTarget, want bool) {
		g := groupEvidence(targets, []storage.HealthSnapshot{snapshot}, []storage.HealthObservation{probe}, p, now)[GroupKey{7, "red"}]
		fault, recovered, probeOnly, _ := g.Verdict(time.Time{}, now)
		require.Equal(t, want, fault)
		require.Equal(t, want, probeOnly)
		require.False(t, recovered)
	}
	check([]storage.HealthTarget{target, other}, false)
	other.Enabled = false
	check([]storage.HealthTarget{target, other}, false)
	check([]storage.HealthTarget{target}, true)
	probe.MatchConfidence = storage.ProbeRetryAttempt
	check([]storage.HealthTarget{target}, false)
	probe.MatchConfidence = "active_probe"
	probe.FailureOrigin = "probe_key_invalid"
	check([]storage.HealthTarget{target}, false)
}

func TestGroupAlertsCountOneOutcomePerRequest(t *testing.T) {
	rows := []storage.HealthObservation{
		{RequestID: "a"}, {RequestID: "b"}, {RequestID: "b"}, {RequestID: "b"},
		{RequestID: "a", Success: true}, {RequestID: "a"}, {Success: true},
	}
	got := uniqueGroupRequests(rows)
	require.Len(t, got, 3)
	require.False(t, got[0].Success)
	require.True(t, got[1].Success)
	require.True(t, got[2].Success)
}

func TestGroupAlertsMergePassiveRetriesOnlyWithinGroup(t *testing.T) {
	now := time.Now()
	targets := []storage.HealthTarget{
		{ID: 1, DownstreamID: 7, RemoteStatus: 1, Enabled: true, DownstreamGroups: `["red","blue"]`},
		{ID: 2, DownstreamID: 7, RemoteStatus: 1, DownstreamGroups: `["red"]`},
		{ID: 3, DownstreamID: 8, RemoteStatus: 1, DownstreamGroups: `["red"]`},
	}
	var rows []storage.HealthObservation
	for i, id := range []string{"a", "b", "c"} {
		at := now.Add(time.Duration(i-4) * time.Second)
		rows = append(rows,
			storage.HealthObservation{TargetID: 1, Source: "downstream", RequestID: id, StartedAt: at, DownstreamGroup: "red"},
			storage.HealthObservation{TargetID: 1, Source: "downstream", RequestID: id, StartedAt: at, DownstreamGroup: "blue"},
			storage.HealthObservation{TargetID: 3, Source: "downstream", RequestID: id, StartedAt: at, DownstreamGroup: "red"},
			// A missing group is attributable only on the single-group route.
			storage.HealthObservation{TargetID: 2, Source: "downstream", RequestID: id, StartedAt: at, Success: true},
			storage.HealthObservation{TargetID: 1, Source: "downstream", RequestID: id, StartedAt: at, Success: true},
		)
	}
	groups := groupEvidence(targets, nil, rows, storage.DefaultHealthThresholdPolicy(), now)
	for _, key := range []GroupKey{{7, "red"}, {7, "blue"}, {8, "red"}} {
		g := groups[key]
		require.Len(t, g.Requests, 3)
		fault, _, probeOnly, _ := g.Verdict(time.Time{}, now)
		require.Equal(t, key != (GroupKey{7, "red"}), fault, "key=%v", key)
		require.False(t, probeOnly)
	}
}

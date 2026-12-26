package health

import (
	"fmt"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func demandChannel(id int64, account uint, now time.Time) downstream.RemoteChannel {
	until := now.Add(time.Hour)
	return downstream.RemoteChannel{
		ID: id, Name: fmt.Sprint(id), Status: 1, Models: "model-other, model", Groups: []string{"group"},
		DownstreamGroupRatios: map[string]float64{"group": 1},
		Binding: &storage.DownstreamKeyBinding{
			DownstreamID: 1, DownstreamChannelID: id, UpstreamChannelID: account, UpstreamKeyID: id,
			UpstreamKeyGroup: "provider", UpstreamKeyStatus: "active", UpstreamRatio: 1,
		},
		NativeAssociationStatus: "manual_binding",
		NativeCostAssociations: []storage.NativeKeyAssociation{{
			DownstreamID: 1, ChannelID: id, Epoch: "epoch", Fingerprint: fmt.Sprint(id), Active: true, Reason: "matched",
			ValidFrom: now.Add(-time.Hour), ValidUntil: &until, UpstreamChannelID: account, UpstreamKeyID: id,
			GroupName: "provider", Ratio: 1,
		}},
	}
}

func TestDemandRouteRequiresIndependentCurrentProof(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{ID: 11, Enabled: true, RemoteStatus: 1, DownstreamID: 1, DownstreamChannelID: 11, UpstreamChannelID: 7, UpstreamKeyID: 11, UpstreamGroup: "provider"}
	channel := demandChannel(11, 7, now)
	require.NotEmpty(t, demandRoute(target, channel, "group", "model", now))
	channel.NativeBinding, channel.NativeAssociationStatus = true, "matched"
	channel.NativeAssociations, channel.NativeCostAssociations = channel.NativeCostAssociations, nil
	require.NotEmpty(t, demandRoute(target, channel, "group", "model", now))
	for name, change := range map[string]func(*downstream.RemoteChannel){
		"missing proof":                     func(c *downstream.RemoteChannel) { c.NativeCostAssociations = nil },
		"cost only":                         func(c *downstream.RemoteChannel) { c.NativeAssociationStatus = "cost_only_v1" },
		"cost row hidden by manual binding": func(c *downstream.RemoteChannel) { c.NativeCostAssociations[0].Reason = "cost_only_v1" },
		"disabled":                          func(c *downstream.RemoteChannel) { c.Status = 2 },
		"shared":                            func(c *downstream.RemoteChannel) { c.Groups = append(c.Groups, "other") },
		"unpriced":                          func(c *downstream.RemoteChannel) { c.DownstreamGroupRatios = nil },
		"alias":                             func(c *downstream.RemoteChannel) { c.Models = "model-123" },
		"key inactive":                      func(c *downstream.RemoteChannel) { c.Binding.UpstreamKeyStatus = "disabled" },
		"multiple": func(c *downstream.RemoteChannel) {
			c.NativeCostAssociations = append(c.NativeCostAssociations, c.NativeCostAssociations[0])
		},
		"expired":     func(c *downstream.RemoteChannel) { c.NativeCostAssociations[0].ValidUntil = &now },
		"retired":     func(c *downstream.RemoteChannel) { c.NativeCostAssociations[0].RetiredAt = &now },
		"unsupported": func(c *downstream.RemoteChannel) { c.NativeCostAssociations[0].Reason = "unsupported_provider" },
		"wrong owner": func(c *downstream.RemoteChannel) { c.NativeCostAssociations[0].UpstreamChannelID++ },
		"wrong key":   func(c *downstream.RemoteChannel) { c.NativeCostAssociations[0].UpstreamKeyID++ },
		"wrong group": func(c *downstream.RemoteChannel) { c.NativeCostAssociations[0].GroupName = "wrong" },
		"wrong price": func(c *downstream.RemoteChannel) { c.NativeCostAssociations[0].Ratio++ },
		"override":    func(c *downstream.RemoteChannel) { c.Binding.UpstreamRatioOverride = &c.Binding.UpstreamRatio },
	} {
		t.Run(name, func(t *testing.T) {
			c := demandChannel(11, 7, now)
			change(&c)
			require.Empty(t, demandRoute(target, c, "group", "model", now))
		})
	}
}

func TestDemandProbeScheduledOnly(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	now := time.Now().UTC().Truncate(time.Second)
	source := &interruptedPoll{nativePassiveHealthSource: nativePassiveHealthSource{channels: []downstream.RemoteChannel{
		demandChannel(11, 7, now), demandChannel(12, 8, now),
	}}}
	up := &fakeHealthUpstream{result: &connector.HealthProbeResult{Success: true, StatusCode: 200}}
	service := NewService(repo, source, up, nil)
	service.clock = func() time.Time { return now }
	ctx := t.Context()
	require.NoError(t, service.SyncTargets(ctx))
	settings, err := service.Settings(false)
	require.NoError(t, err)
	target := settings.Targets[0]
	require.EqualValues(t, 11, target.DownstreamChannelID)
	plan, err := service.CreateProbePlan(storage.HealthProbePlan{
		Name: "plan", Enabled: true, ProbeOnly: true, Model: "model", APIFormat: "openai_chat", UpstreamChannelID: 7, UpstreamKeyID: 99,
	})
	require.NoError(t, err)
	group := "group"
	update := storage.HealthTargetSettingsUpdate{ID: target.ID, Enabled: true, DemandProbePlanID: &plan.ID, DemandProbeGroup: &group}
	require.ErrorIs(t, service.UpdateSettings(settings.Defaults, []storage.HealthTargetSettingsUpdate{update}), storage.ErrDemandAssignment)
	require.NoError(t, db.Model(&storage.HealthProbeKey{}).Where("probe_plan_id = ?", plan.ID).
		Updates(map[string]any{"source": "system", "budget": 2, "quota_per_unit": 100, "group_name": "provider"}).Error)
	require.NoError(t, service.UpdateSettings(settings.Defaults, []storage.HealthTargetSettingsUpdate{update}))
	require.ErrorIs(t, service.UpdateSettings(settings.Defaults, []storage.HealthTargetSettingsUpdate{
		{ID: settings.Targets[1].ID, Enabled: true, ProbePlanID: &plan.ID},
	}), storage.ErrDemandAssignment)
	// A legacy save and another sync preserve the gate. No idle probes.
	require.NoError(t, service.UpdateSettings(settings.Defaults, []storage.HealthTargetSettingsUpdate{{ID: target.ID, Enabled: true}}))
	require.NoError(t, service.Collect(ctx))
	saved, err := repo.FindTarget(target.ID)
	require.NoError(t, err)
	require.Nil(t, saved.ProbePlanID)
	require.Equal(t, &plan.ID, saved.DemandProbePlanID)
	require.Equal(t, group, saved.DemandProbeGroup)
	log := downstream.HealthLog{ID: 20, Type: 2, ChannelID: 12, GroupName: "group", ModelName: "model", HealthOutcome: "success", CreatedAt: now.Add(-time.Second)}
	source.rows = []downstream.HealthLog{log}
	require.NoError(t, service.IngestNativeLogs(ctx, source.rows))
	require.NoError(t, service.CollectNow(ctx))
	_, err = service.Settings(false)
	require.NoError(t, err)
	require.Zero(t, up.probeCalls)
	require.NoError(t, service.Collect(ctx))
	require.Equal(t, 1, up.probeCalls)
	require.True(t, up.lastRequest.SingleAttempt)
	require.Equal(t, "model", up.lastRequest.Model)
	require.Zero(t, up.usageCalls)
	rows, err := repo.Observations([]uint{target.ID}, now.Add(-time.Minute), now.Add(time.Second))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, &plan.ID, rows[0].ProbePlanID)
	require.Equal(t, "active_probe", rows[0].MatchConfidence)
	require.EqualValues(t, 99, rows[0].UpstreamKeyID)
	require.NotEmpty(t, rows[0].ProbeRequestID)
	first := now
	now = first.Add(4 * time.Minute)
	// Restart, duplicate pages and an existing probe cannot regenerate demand.
	service = NewService(repo, source, up, nil)
	service.clock = func() time.Time { return now }
	require.NoError(t, service.Collect(ctx))
	require.Equal(t, 1, up.probeCalls)
	log.ID++
	log.CreatedAt = now.Add(-time.Second)
	require.NoError(t, service.IngestNativeLogs(ctx, []downstream.HealthLog{log}))
	require.NoError(t, service.Collect(ctx))
	require.Equal(t, 2, up.probeCalls)
	now = first.Add(5*time.Minute + time.Second)
	require.NoError(t, service.Collect(ctx))
	snapshots, err := repo.ListSnapshots()
	require.NoError(t, err)
	checked := false
	for _, snapshot := range snapshots {
		if snapshot.TargetID == target.ID {
			require.Equal(t, storage.HealthStateHealthy, snapshot.State)
			require.True(t, first.Equal(snapshot.StateSince))
			checked = true
		}
	}
	require.True(t, checked)
	now = first.Add(10 * time.Minute)
	require.NoError(t, service.Collect(ctx))
	require.Equal(t, 2, up.probeCalls)
	// A new signal with retryable failure consumes exactly one attempt.
	log.ID++
	log.CreatedAt = now.Add(-time.Second)
	up.result = &connector.HealthProbeResult{StatusCode: 503}
	require.NoError(t, service.IngestNativeLogs(ctx, []downstream.HealthLog{log}))
	require.NoError(t, service.Collect(ctx))
	require.NoError(t, service.Collect(ctx))
	require.Equal(t, 3, up.probeCalls)
	require.NoError(t, service.DeleteProbePlan(plan.ID))
	saved, err = repo.FindTarget(target.ID)
	require.NoError(t, err)
	require.Nil(t, saved.DemandProbePlanID)
	require.Empty(t, saved.DemandProbeGroup)
}

func TestDemandProbeRowsFailClosedOnTruncation(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now()
	_, err := repo.UpsertObservations([]storage.HealthObservation{
		{TargetID: 1, Source: "downstream", SourceRecordID: "failure", StartedAt: now.Add(-2 * time.Second), StatusCode: 503},
		{TargetID: 2, Source: "downstream", SourceRecordID: "peer", StartedAt: now.Add(-time.Second), Success: true},
	})
	require.NoError(t, err)
	rows, err := repo.DemandProbeRows([]uint{1, 2}, now.Add(-time.Minute), now, 1)
	require.NoError(t, err)
	require.Empty(t, rows)
	rows, err = repo.DemandProbeRows([]uint{1, 2}, now.Add(-time.Minute), now, 2)
	require.NoError(t, err)
	require.Len(t, rows, 2)
}

func TestDemandSignalRejectsUnrelatedOrFreshEvidence(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{ID: 1, DemandProbeGroup: "g"}
	peer := storage.HealthTarget{ID: 2, UpstreamChannelID: 7, UpstreamKeyID: 11}
	plan := storage.HealthProbePlan{Model: "model"}
	row := storage.HealthObservation{Source: "downstream", TargetID: 2, DownstreamGroup: "g", ModelName: "model",
		Success: true, StartedAt: now.Add(-time.Second), UpstreamChannelID: 7, UpstreamKeyID: 11}
	signal := func(rows ...storage.HealthObservation) time.Time {
		return demandSignal(target, []storage.HealthTarget{peer}, plan, storage.HealthProbeKey{}, rows, now, demandWindow)
	}
	require.Equal(t, row.StartedAt, signal(row))
	for _, change := range []func(*storage.HealthObservation){
		func(r *storage.HealthObservation) { r.DownstreamGroup = "G" },
		func(r *storage.HealthObservation) { r.DownstreamGroup = "" },
		func(r *storage.HealthObservation) { r.ModelName += "-alias" },
		func(r *storage.HealthObservation) { r.StartedAt = now.Add(-demandWindow) },
		func(r *storage.HealthObservation) { r.StartedAt = now.Add(time.Second) },
		func(r *storage.HealthObservation) { r.Source = "upstream" },
		func(r *storage.HealthObservation) { r.Success = false },
		func(r *storage.HealthObservation) { r.FailureOrigin = "ignored_outcome" },
		func(r *storage.HealthObservation) { r.UpstreamKeyID++ },
	} {
		changed := row
		change(&changed)
		require.True(t, signal(changed).IsZero())
	}
	actual := row
	actual.TargetID = 1
	require.True(t, signal(row, actual).IsZero())
	actual.Success = false
	actual.StatusCode = 503
	require.True(t, signal(row, actual).IsZero())
}

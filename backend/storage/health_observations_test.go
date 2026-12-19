package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHealthVerdictsFilterBeforePaginationAndProjection(t *testing.T) {
	repo := openHealthTestDB(t)
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	targets := []HealthTarget{
		{DownstreamID: 1, DownstreamChannelID: 10, UpstreamChannelID: 7, Name: "visible"},
		{DownstreamID: 1, DownstreamChannelID: 20, UpstreamChannelID: 7, Name: "hidden"},
	}
	require.NoError(t, repo.db.Create(&targets).Error)
	visibleID, hiddenID := targets[0].ID, targets[1].ID
	legacyAt, finalAt := start.Add(2*time.Minute), start.Add(3*time.Minute)
	rows := []HealthObservation{
		{TargetID: visibleID, Source: "upstream", SourceRecordID: "old-owner", UpstreamChannelID: 8, MatchConfidence: finalProbeAttempt, StartedAt: start},
		{TargetID: visibleID, Source: "downstream", SourceRecordID: "legacy", Success: true, StartedAt: legacyAt},
		{TargetID: visibleID, Source: "upstream", SourceRecordID: "final", UpstreamChannelID: 7, MatchConfidence: finalProbeAttempt, Success: true, StartedAt: finalAt},
		{TargetID: visibleID, Source: "upstream", SourceRecordID: "retry", UpstreamChannelID: 7, MatchConfidence: ProbeRetryAttempt, StartedAt: start.Add(4 * time.Minute)},
		{TargetID: hiddenID, Source: "upstream", SourceRecordID: "other-channel", UpstreamChannelID: 7, MatchConfidence: finalProbeAttempt, StartedAt: start.Add(5 * time.Minute)},
		{TargetID: visibleID, Source: "upstream", SourceRecordID: "outside-window", UpstreamChannelID: 7, MatchConfidence: finalProbeAttempt, StartedAt: end},
	}
	require.NoError(t, repo.db.Create(&rows).Error)
	require.NoError(t, repo.db.Model(&rows[1]).Update("match_confidence", nil).Error)

	scoped := repo.WithNativeReadScope(NativeReadScope{DownstreamID: 1, GatewayIDs: []int64{10}, UpstreamIDs: []uint{7}})
	page, total, err := scoped.ObservationsPage(visibleID, start, end, 1, 1)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, int64(2), total)
	require.Equal(t, "final", page[0].SourceRecordID)

	page, total, err = scoped.ObservationsPage(visibleID, start, end, 2, 1)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, int64(2), total)
	require.Equal(t, "legacy", page[0].SourceRecordID)

	page, total, err = scoped.ObservationsPage(hiddenID, start, end, 1, 1)
	require.NoError(t, err)
	require.Empty(t, page)
	require.Zero(t, total)

	overview, err := scoped.OverviewObservationsBounded([]uint{visibleID, hiddenID}, start, end, 2)
	require.NoError(t, err)
	require.Len(t, overview, 2)
	require.ElementsMatch(t, []int64{legacyAt.Unix(), finalAt.Unix()}, []int64{overview[0].StartedAt.Unix(), overview[1].StartedAt.Unix()})
}

func TestRecoveryAndFreshnessRequireFinalProbeVerdict(t *testing.T) {
	repo := openHealthTestDB(t)
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	downstream := HealthObservation{TargetID: 1, Source: "downstream", SourceRecordID: "sample", Success: true, StartedAt: start}
	retry := HealthObservation{TargetID: 1, Source: "upstream", SourceRecordID: "retry", MatchConfidence: ProbeRetryAttempt, StartedAt: start.Add(3 * time.Minute)}
	require.NoError(t, repo.SaveObservation(&downstream))
	require.NoError(t, repo.SaveObservation(&retry))
	require.NoError(t, repo.db.Model(&downstream).Updates(map[string]any{"match_confidence": nil, "failure_origin": nil}).Error)

	policy := DefaultHealthThresholdPolicy()
	recovery, err := repo.RecoveryObservations(1, start, end, policy)
	require.NoError(t, err)
	require.Len(t, recovery, 1)
	require.Equal(t, downstream.ID, recovery[0].ID)
	times, err := repo.LatestObservationTimes([]uint{1})
	require.NoError(t, err)
	require.NotNil(t, times[1].Downstream)
	require.True(t, start.Equal(*times[1].Downstream))
	require.Nil(t, times[1].Upstream)

	final := HealthObservation{TargetID: 1, Source: "upstream", SourceRecordID: "final", MatchConfidence: finalProbeAttempt, Success: true, StartedAt: start.Add(2 * time.Minute)}
	require.NoError(t, repo.SaveObservation(&final))
	recovery, err = repo.RecoveryObservations(1, start, end, policy)
	require.NoError(t, err)
	require.Len(t, recovery, 1)
	require.Equal(t, final.ID, recovery[0].ID)
	times, err = repo.LatestObservationTimes([]uint{1})
	require.NoError(t, err)
	require.NotNil(t, times[1].Upstream)
	require.True(t, final.StartedAt.Equal(*times[1].Upstream))
}

func TestProbeConsumptionScopeRetainsSharedAndUntargetedAttempts(t *testing.T) {
	repo := openHealthTestDB(t)
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	rows := []HealthObservation{
		{Source: "upstream", SourceRecordID: "untargeted", ProbeRequestID: "dedicated", UpstreamChannelID: 7, MatchConfidence: finalProbeAttempt, StartedAt: start},
		{TargetID: 1, Source: "upstream", SourceRecordID: "first", ProbeRequestID: "retry", UpstreamChannelID: 7, MatchConfidence: ProbeRetryAttempt, StartedAt: start.Add(time.Minute)},
		{TargetID: 1, Source: "upstream", SourceRecordID: "shared", ProbeRequestID: "final", UpstreamChannelID: 7, MatchConfidence: finalProbeAttempt, StartedAt: start.Add(2 * time.Minute)},
		{TargetID: 2, Source: "upstream", SourceRecordID: "shared", ProbeRequestID: "final", UpstreamChannelID: 7, MatchConfidence: finalProbeAttempt, StartedAt: start.Add(2 * time.Minute)},
		{Source: "upstream", SourceRecordID: "hidden", ProbeRequestID: "hidden", UpstreamChannelID: 8, MatchConfidence: finalProbeAttempt, StartedAt: start},
	}
	require.NoError(t, repo.db.Create(&rows).Error)

	scoped := repo.WithNativeReadScope(NativeReadScope{DownstreamID: 1, GatewayIDs: []int64{10}, UpstreamIDs: []uint{7}})
	attempts, err := scoped.ProbeConsumptionObservations(start, end)
	require.NoError(t, err)
	var requestIDs []string
	for _, attempt := range attempts {
		requestIDs = append(requestIDs, attempt.ProbeRequestID)
	}
	require.Equal(t, []string{"dedicated", "retry", "final", "final"}, requestIDs)
}

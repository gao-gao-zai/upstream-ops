package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRecoveryObservationsFilterBeforeBothLimits(t *testing.T) {
	repo := openHealthTestDB(t)
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	save := func(row HealthObservation) {
		t.Helper()
		row.TargetID = 1
		if row.Source == "" {
			row.Source = "downstream"
		}
		require.NoError(t, repo.SaveObservation(&row))
	}
	save(HealthObservation{SourceRecordID: "legacy", StartedAt: start})
	require.NoError(t, repo.db.Model(&HealthObservation{}).Where("source_record_id = ?", "legacy").
		Updates(map[string]any{"match_confidence": nil, "failure_origin": nil, "error_class": nil}).Error)
	at := start.Add(time.Minute)
	save(HealthObservation{SourceRecordID: "older-success", StartedAt: at, Success: true})
	save(HealthObservation{SourceRecordID: "success", StartedAt: at, Success: true, StatusCode: 400, ErrorClass: "client_cancelled"})
	save(HealthObservation{SourceRecordID: "recent-failure", StartedAt: at})
	save(HealthObservation{SourceRecordID: "ignored-code", StartedAt: at, StatusCode: 429})
	save(HealthObservation{SourceRecordID: "cancelled", StartedAt: at, ErrorClass: "client_cancelled"})
	for _, origin := range []string{"unknown_outcome", "ignored_outcome", "health_ignored_failure", "probe_unavailable", "probe_key_invalid"} {
		save(HealthObservation{SourceRecordID: origin, StartedAt: at, FailureOrigin: origin})
		save(HealthObservation{Source: "upstream", SourceRecordID: origin, StartedAt: at, FailureOrigin: origin, MatchConfidence: finalProbeAttempt})
	}
	policy := DefaultHealthThresholdPolicy()
	policy.HalfOpen.ConsecutiveProbeSuccesses = 1
	policy.HalfOpen.MaximumFailures = 2
	got, err := repo.RecoveryObservations(1, start, end, policy)
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Equal(t, "legacy", got[0].SourceRecordID)
	require.Equal(t, "success", got[1].SourceRecordID)
	require.Equal(t, "recent-failure", got[2].SourceRecordID)
}

func TestRecoveryObservationsProbeCompletionAndCutoff(t *testing.T) {
	repo := openHealthTestDB(t)
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	at := func(sec int) time.Time { return start.Add(time.Duration(sec) * time.Second) }
	probe := func(id string, started, collected int, success bool, origin string) {
		t.Helper()
		require.NoError(t, repo.SaveObservation(&HealthObservation{
			TargetID: 1, Source: "upstream", SourceRecordID: id, MatchConfidence: finalProbeAttempt,
			StartedAt: at(started), CollectedAt: at(collected), Success: success, FailureOrigin: origin,
			StatusCode: 429, ErrorClass: "client_cancelled",
		}))
	}
	probe("before-state", -2, -1, false, "")
	probe("at-state", -1, 0, false, "")
	probe("late-completion", 1, 10, true, "")
	probe("early-completion", 2, 3, true, "")
	probe("latest-start", 4, 5, true, "")
	probe("ignored-failure", 6, 7, false, "probe_key_invalid")
	probe("ignored-success", 7, 8, true, "unknown_outcome")
	probe("in-metric-query", 9, 11, false, "")
	policy := DefaultHealthThresholdPolicy()
	policy.HalfOpen.ConsecutiveProbeSuccesses = 1
	got, err := repo.RecoveryObservations(1, start, at(9), policy)
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Equal(t, "at-state", got[0].SourceRecordID)
	require.Equal(t, "latest-start", got[1].SourceRecordID)
	require.Equal(t, "late-completion", got[2].SourceRecordID)
}

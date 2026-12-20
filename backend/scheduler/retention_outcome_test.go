package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/stretchr/testify/require"
)

type retentionHealth struct {
	healthService
	observations func(time.Time) (int64, error)
	probes       func(time.Time) (int64, error)
}

func (h retentionHealth) DeleteObservationsBefore(cutoff time.Time) (int64, error) {
	return h.observations(cutoff)
}

func (h retentionHealth) DeleteProbeUsageBefore(cutoff time.Time) (int64, error) {
	return h.probes(cutoff)
}

func TestRetentionLogsOneOutcomeWithoutPublishing(t *testing.T) {
	for _, outcome := range []string{"completed", "failed", "interrupted"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				cutoff := time.Now().AddDate(0, 0, -2)
				probes := 0
				health := retentionHealth{
					observations: func(before time.Time) (int64, error) {
						require.Equal(t, cutoff, before)
						time.Sleep(45 * time.Millisecond)
						switch outcome {
						case "failed":
							return 0, errors.New("storage unavailable")
						case "interrupted":
							cancel()
						}
						return 1, nil
					},
					probes: func(before time.Time) (int64, error) {
						require.Equal(t, cutoff, before)
						probes++
						return 1, nil
					},
				}
				s := newSchedulerForTest(config.SchedulerConfig{Retention: config.RetentionConfig{HealthObservationsDays: 2}}, health)
				defer s.Stop()
				var logs bytes.Buffer
				s.log = slog.New(slog.NewJSONHandler(&logs, nil))
				p := &recordingPublisher{}
				s.SetEventPublisher(p)
				s.runRetention(ctx)
				require.Empty(t, p.events)
				if outcome == "interrupted" {
					require.Zero(t, probes)
				} else {
					require.Equal(t, 1, probes)
				}
				var rows []map[string]any
				for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
					var row map[string]any
					require.NoError(t, json.Unmarshal(line, &row))
					rows = append(rows, row)
				}
				failed := 0
				if outcome == "failed" {
					failed = 1
					require.Equal(t, "retention health observations failed", rows[0]["msg"])
					require.Equal(t, "WARN", rows[0]["level"])
				}
				require.Len(t, rows, failed+1)
				last := rows[failed]
				require.Equal(t, "retention", last["job"])
				require.Equal(t, "INFO", last["level"])
				require.Equal(t, outcome, last["outcome"])
				require.EqualValues(t, failed, last["failed_tables"])
				require.EqualValues(t, 45, last["duration_ms"])
			})
		})
	}
}

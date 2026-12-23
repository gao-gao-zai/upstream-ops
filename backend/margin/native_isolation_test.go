package margin

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestIsolatedChargesKeepUnattributedRevenueIncomplete(t *testing.T) {
	for _, scenario := range []string{"independent", "unproven", "no_charge", "actual_zero", "missing_proof_on_second_request", "backfill_no_samples"} {
		t.Run(scenario, func(t *testing.T) {
			f := newSettlementSnapshot(t, true)
			var report bytes.Buffer
			f.svc.log = slog.New(slog.NewJSONHandler(&report, nil))
			entry := f.down.logs[0]
			entry.NativeCostIsolated = scenario != "unproven"
			unknown := entry
			unknown.ID, unknown.ChannelID, unknown.NativeBinding, unknown.NativeCostIsolated = 2, 11, nil, false
			unknown.NativeIdentityMissing = scenario == "unproven"
			f.down.logs = append(f.down.logs[:1], unknown)
			f.down.logs[0] = entry
			if scenario == "missing_proof_on_second_request" {
				other := entry
				other.ID, other.NativeCostIsolated = 3, false
				f.down.logs = append(f.down.logs, other)
			}
			record := connector.MarginUsageRecord{CreatedAt: f.start, Quota: 60}
			if scenario == "actual_zero" {
				record.Quota = 0
			}
			f.up.result = &connector.MarginUsageResult{Records: []connector.MarginUsageRecord{record}, QuotaPerUnit: 100}
			if scenario == "no_charge" {
				f.up.result.Records = nil
			}
			if scenario == "backfill_no_samples" {
				total := 10.0
				f.up.result = &connector.MarginUsageResult{CumulativeUsage: &total}
			}
			end := f.start.Add(time.Hour)
			require.NoError(t, f.svc.Settle(t.Context(), f.start, end, scenario == "backfill_no_samples"))
			outcome := "ownership_not_excluded"
			switch scenario {
			case "no_charge", "backfill_no_samples":
				outcome = "missing_usage"
			case "independent", "actual_zero":
				outcome = string(storage.MarginQualityExact)
			}
			require.Contains(t, report.String(), `"unattributed_hours":1`)
			require.Contains(t, report.String(), `"unattributed_requests":1`)
			if scenario == "unproven" {
				require.Contains(t, report.String(), `"missing_identity_requests":1`)
			}
			if scenario == "backfill_no_samples" {
				require.Contains(t, report.String(), `"key_sources":{"cumulative":1}`)
			}
			require.Contains(t, report.String(), `"key_hours":{"`+outcome+`":1}`)
			require.NotContains(t, report.String(), "fingerprint")
			summary, err := f.svc.Summary(t.Context(), f.start, end)
			require.NoError(t, err)
			missing, err := f.svc.Detail("channel", "11", f.start, end)
			require.NoError(t, err)
			require.Len(t, missing, 1)
			require.Equal(t, storage.MarginQualityIncomplete, missing[0].Quality)
			require.Equal(t, 1.0, missing[0].Revenue)
			require.Zero(t, missing[0].Cost)
			raw, err := json.Marshal(entry)
			require.NoError(t, err)
			require.NotContains(t, string(raw), "NativeCostIsolated")
			if scenario == "independent" || scenario == "actual_zero" {
				require.Equal(t, 0.5, summary.CoverageRate)
				require.NotNil(t, summary.Cost)
				require.InDelta(t, record.Quota/100/3, *summary.Cost, 1e-9)
			} else {
				require.Nil(t, summary.Cost)
				require.Zero(t, summary.CoverageRate)
			}
		})
	}
}

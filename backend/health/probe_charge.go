package health

import (
	"crypto/sha256"
	"fmt"

	"github.com/bejix/upstream-ops/backend/storage"
)

// NewAPI numbers /api/log/self rows by their current position. Inserting a
// newer log can renumber every older row in a rolling window. Represent equal
// charges as a multiset, so even identical probes in one second all count.
func probeChargeFingerprint(row storage.HealthProbeUsageRecord) [sha256.Size]byte {
	return sha256.Sum256([]byte(fmt.Sprintf("%d:%d:%d:%q:%q:%g:%d:%d:%d",
		row.UpstreamChannelID, row.UpstreamKeyID, row.UsedAt.Unix(), row.ModelName, row.GroupName,
		row.Quota, row.PromptTokens, row.CompletionTokens, row.CacheTokens)))
}

type probeChargeCounts map[[sha256.Size]byte]int

func legacyChargeCounts(rows []storage.HealthProbeUsageRecord) probeChargeCounts {
	counts := make(probeChargeCounts)
	for _, row := range rows {
		counts[probeChargeFingerprint(row)]++
	}
	return counts
}

// Use the local key lifecycle ID. Revalidating a key can advance the account
// version without changing the supplier charge or this lifecycle.
// Keep previously recorded charges intact. Existing display IDs cannot be
// reused for new rows, even if the same display position is now available.
func stableProbeCharges(rows []storage.HealthProbeUsageRecord, keyRecordID uint, legacy probeChargeCounts) []storage.HealthProbeUsageRecord {
	counts := make(probeChargeCounts)
	out := rows[:0]
	for _, row := range rows {
		key := probeChargeFingerprint(row)
		counts[key]++
		if counts[key] <= legacy[key] {
			continue
		}
		row.UsageKey = fmt.Sprintf("n:%d:%x:%d", keyRecordID, key, counts[key])
		out = append(out, row)
	}
	return out
}

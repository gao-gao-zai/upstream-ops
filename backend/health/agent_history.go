package health

import (
	"slices"
	"time"

	"github.com/bejix/upstream-ops/backend/agentwire"
	"github.com/bejix/upstream-ops/backend/storage"
)

// AgentTrend uses the same health outcome classification as the console. Its
// input is already bounded and filtered for historical account ownership.
func AgentTrend(rows []storage.HealthObservation, start, end time.Time, policy storage.HealthThresholdPolicy) []agentwire.AgentHealthRow {
	output := make([]agentwire.AgentHealthRow, 0)
	preferred := preferredObservations(rows, policy)
	relevant, _, _ := partitionHealthObservations(preferred, policy)
	for _, point := range buildTrend(relevant, start, end) {
		output = append(output, agentwire.AgentHealthRow{At: point.Time, Kind: "trend", RequestCount: &point.RequestCount, Availability: point.Availability, FirstTokenMS: point.TTFTP95MS})
	}
	slices.Reverse(output)
	return output
}

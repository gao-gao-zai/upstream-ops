package connector

import (
	"context"
	"errors"
	"time"
)

// ProbeUsageQuery identifies one account snapshot and a bounded set of dedicated keys.
// The channel service checks AccountVersion before handing the query to the provider.
type ProbeUsageQuery struct {
	Start, End     time.Time
	KeyIDs         []int64
	AccountVersion string
}

// ErrProbeUsageBatchUnsupported permits a per-key fallback only before a batch starts.
var ErrProbeUsageBatchUnsupported = errors.New("probe usage batching unsupported")

// ProbeUsageBatchProvider reads an account window once. Results must be partitioned
// by the requested supplier key IDs. A failed page invalidates the whole result.
type ProbeUsageBatchProvider interface {
	GetProbeUsageByKey(ctx context.Context, channel *Channel, session *AuthSession, query ProbeUsageQuery) (map[int64]*MarginUsageResult, error)
}

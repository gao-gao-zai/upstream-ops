package nativenotify

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/bejix/upstream-ops/backend/storage"
)

// EncodeGroupDelivery isolates the per-incident sequence from v1 log batches.
// Old hosts reject v2 before recording a receipt, so an upgrade can retry.
func EncodeGroupDelivery(source string, row storage.NativeGroupDelivery) ([]byte, error) {
	var kind string
	switch row.Event {
	case storage.EventGroupFault:
		kind = "downstream.group.fault"
	case storage.EventGroupRecovered:
		kind = "downstream.group.recovered"
	default:
		return nil, errors.New("invalid native group event")
	}
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s/%s/%d", source, row.Incident, row.Version)))
	event := wireEvent{
		ID: fmt.Sprintf("g-%x", digest[:16]), Type: kind, Sequence: int64(row.Version), OccurredAt: row.OccurredAt.Unix(),
		Data: wireData{DownstreamID: int64(row.DownstreamID), DownstreamGroup: row.GroupName, GroupReason: row.Reason, ProbeOnly: row.ProbeOnly},
	}
	return json.Marshal(struct {
		Version int         `json:"version"`
		Source  string      `json:"source"`
		Events  []wireEvent `json:"events"`
	}{2, source, []wireEvent{event}})
}

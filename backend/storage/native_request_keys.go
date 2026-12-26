package storage

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
)

type nativeRequestKey struct {
	channelID                   int64
	epoch, fingerprint, version string
}

func nativeRequestKeyEvidence(log nativedata.Log) *nativedata.RelayKeyIdentity {
	identity := log.RelayKeyIdentity
	if log.CostIdentity != nil {
		if identity != nil || log.ExclusionIdentity != nil || log.CostIdentity.Scope != nativedata.CostOnly || log.Type != 2 {
			return nil
		}
		identity = log.CostIdentity
	} else if log.ExclusionIdentity != nil {
		if identity != nil || log.ExclusionIdentity.Scope != "exclude_only" {
			return nil
		}
		identity = log.ExclusionIdentity
	} else if identity != nil && identity.Scope != "" {
		return nil
	}
	if identity == nil || log.ID <= 0 || log.ChannelID <= 0 || identity.ChannelID != log.ChannelID || identity.SelectedAt.IsZero() || identity.SelectedAt.Unix() <= 0 || identity.SelectedAt.Unix() > log.CreatedAt {
		return nil
	}
	for _, value := range []string{identity.Epoch, identity.Fingerprint, identity.CredentialVersion} {
		decoded, err := hex.DecodeString(value)
		if err != nil || len(decoded) != 32 || hex.EncodeToString(decoded) != value {
			return nil
		}
	}
	return identity
}

type nativeRequestEvidence struct {
	logID      int64
	key        nativeRequestKey
	selectedAt time.Time
	costOnly   bool
}

type nativeRequestBatch struct {
	requests   []nativeRequestEvidence
	channels   []int64
	start, end time.Time
}

// Only validated requests contribute to the query window and channel list.
func prepareNativeRequests(logs []nativedata.Log) nativeRequestBatch {
	var batch nativeRequestBatch
	seen := map[int64]bool{}
	for _, log := range logs {
		identity := nativeRequestKeyEvidence(log)
		if identity == nil || identity.Scope == "exclude_only" {
			continue
		}
		batch.requests = append(batch.requests, nativeRequestEvidence{
			logID:      log.ID,
			key:        nativeRequestKey{log.ChannelID, identity.Epoch, identity.Fingerprint, identity.CredentialVersion},
			selectedAt: identity.SelectedAt,
			costOnly:   identity.Scope == nativedata.CostOnly,
		})
		if !seen[log.ChannelID] {
			seen[log.ChannelID] = true
			batch.channels = append(batch.channels, log.ChannelID)
		}
		if batch.start.IsZero() || identity.SelectedAt.Before(batch.start) {
			batch.start = identity.SelectedAt
		}
		if batch.end.IsZero() || identity.SelectedAt.After(batch.end) {
			batch.end = identity.SelectedAt
		}
	}
	return batch
}

type nativeRequestIntervals map[nativeRequestKey][]*NativeKeyAssociation

func (r *NativeKeys) loadRequestIntervals(ctx context.Context, downstreamID uint, batch nativeRequestBatch) (nativeRequestIntervals, error) {
	const channelBatchSize = 100
	const maxIntervals = 10000

	intervals := nativeRequestIntervals{}
	remaining := maxIntervals
	for channels := range slices.Chunk(batch.channels, channelBatchSize) {
		var rows []NativeKeyAssociation
		// Read one extra row across the whole window to detect truncation.
		err := r.db.WithContext(ctx).
			Where("downstream_id = ? AND channel_id IN ?", downstreamID, channels).
			Where("valid_from <= ? AND (retired_at IS NULL OR retired_at > ?)", batch.end.UTC(), batch.start.UTC()).
			Limit(remaining + 1).Find(&rows).Error
		if err != nil {
			return nil, err
		}
		if len(rows) > remaining {
			return nil, errors.New("原生归属区间过多，请缩短结算窗口")
		}
		remaining -= len(rows)
		for i := range rows {
			row := &rows[i]
			key := nativeRequestKey{row.ChannelID, row.Epoch, row.Fingerprint, row.CredentialVersion}
			intervals[key] = append(intervals[key], row)
		}
	}
	return intervals, nil
}

func (row *NativeKeyAssociation) usableAt(at time.Time) bool {
	return row.Active && row.UpstreamChannelID != 0 && row.UpstreamKeyID > 0 &&
		(row.Reason == "matched" || row.Reason == "manual_matched" || row.Reason == nativedata.CostOnly) &&
		!row.ValidFrom.After(at) && row.ValidUntil != nil && row.ValidUntil.After(at) &&
		(row.RetiredAt == nil || row.RetiredAt.After(at))
}

func (intervals nativeRequestIntervals) uniqueMatch(request nativeRequestEvidence) *NativeKeyAssociation {
	var chosen *NativeKeyAssociation
	for _, row := range intervals[request.key] {
		if !row.usableAt(request.selectedAt) {
			continue
		}
		if chosen != nil || request.costOnly != (row.Reason == nativedata.CostOnly) ||
			request.costOnly && !validAlias(row.SourceVersion) {
			return nil // Overlapping observations cannot establish a unique owner.
		}
		chosen = row
	}
	return chosen
}

// RequestAssociations resolves only request-time evidence against an observed,
// unambiguous interval. Current configuration cannot establish historical cost.
func (r *NativeKeys) RequestAssociations(ctx context.Context, downstreamID uint, logs []nativedata.Log) (map[int64]NativeKeyAssociation, error) {
	batch := prepareNativeRequests(logs)
	intervals, err := r.loadRequestIntervals(ctx, downstreamID, batch)
	if err != nil {
		return nil, err
	}
	resolved := map[int64]NativeKeyAssociation{}
	for _, request := range batch.requests {
		if row := intervals.uniqueMatch(request); row != nil {
			resolved[request.logID] = *row
		}
	}
	return resolved, nil
}

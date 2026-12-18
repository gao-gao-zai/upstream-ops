package storage

import (
	"context"
	"encoding/hex"
	"errors"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
)

type nativeRequestKey struct {
	channelID                   int64
	epoch, fingerprint, version string
}

func nativeRequestKeyEvidence(log nativedata.Log) *nativedata.RelayKeyIdentity {
	identity := log.RelayKeyIdentity
	if identity == nil || log.ID <= 0 || identity.ChannelID != log.ChannelID || identity.SelectedAt.IsZero() || identity.SelectedAt.Unix() <= 0 || identity.SelectedAt.Unix() > log.CreatedAt {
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

// Resolve only request-time evidence against an observed, unambiguous interval.
// Array positions and current configuration cannot establish historical cost.
func (r *NativeKeys) RequestAssociations(ctx context.Context, downstreamID uint, logs []nativedata.Log) (map[int64]NativeKeyAssociation, error) {
	resolved := map[int64]NativeKeyAssociation{}
	channels := []int64{}
	seen := map[int64]bool{}
	var start, end time.Time
	for _, log := range logs {
		identity := nativeRequestKeyEvidence(log)
		if identity == nil {
			continue
		}
		if !seen[log.ChannelID] {
			seen[log.ChannelID] = true
			channels = append(channels, log.ChannelID)
		}
		if start.IsZero() || identity.SelectedAt.Before(start) {
			start = identity.SelectedAt
		}
		if end.IsZero() || identity.SelectedAt.After(end) {
			end = identity.SelectedAt
		}
	}
	if len(channels) == 0 {
		return resolved, nil
	}
	intervals := map[nativeRequestKey][]NativeKeyAssociation{}
	count := 0
	for offset := 0; offset < len(channels); offset += 100 {
		var rows []NativeKeyAssociation
		err := r.db.WithContext(ctx).Where("downstream_id = ? AND channel_id IN ? AND valid_from <= ? AND (retired_at IS NULL OR retired_at > ?)", downstreamID, channels[offset:min(offset+100, len(channels))], end, start).Limit(10001 - count).Find(&rows).Error
		if err != nil {
			return nil, err
		}
		count += len(rows)
		if count > 10000 {
			return nil, errors.New("原生归属区间过多，请缩短结算窗口")
		}
		for _, row := range rows {
			key := nativeRequestKey{row.ChannelID, row.Epoch, row.Fingerprint, row.CredentialVersion}
			intervals[key] = append(intervals[key], row)
		}
	}
	for _, log := range logs {
		identity := nativeRequestKeyEvidence(log)
		if identity == nil {
			continue
		}
		key := nativeRequestKey{log.ChannelID, identity.Epoch, identity.Fingerprint, identity.CredentialVersion}
		matches := 0
		var chosen NativeKeyAssociation
		for _, row := range intervals[key] {
			if !row.Active || row.UpstreamChannelID == 0 || row.UpstreamKeyID <= 0 || (row.Reason != "matched" && row.Reason != "manual_matched") || row.ValidFrom.After(identity.SelectedAt) || row.ValidUntil == nil || !row.ValidUntil.After(identity.SelectedAt) || (row.RetiredAt != nil && !row.RetiredAt.After(identity.SelectedAt)) {
				continue
			}
			chosen, matches = row, matches+1
		}
		if matches == 1 {
			resolved[log.ID] = chosen
		}
	}
	return resolved, nil
}

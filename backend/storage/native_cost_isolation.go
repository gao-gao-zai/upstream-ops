package storage

import (
	"context"
	"encoding/hex"
	"sort"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
)

type billingKey struct {
	account uint
	key     int64
}

// Unknown requests never acquire an owner. They can only rule out an owner
// whose observed credential was demonstrably different at selection time.
type unknownSelections struct {
	unverifiable bool
	epoch        string
	fingerprints map[string]bool
	aliases      map[string]bool
	first, last  time.Time
}

func (u *unknownSelections) add(log nativedata.Log) {
	id := nativeRequestKeyEvidence(log)
	if id == nil || !validAlias(id.AliasFingerprint) || u.epoch != "" && u.epoch != id.Epoch {
		u.unverifiable = true
		return
	}
	if u.fingerprints == nil {
		u.fingerprints = map[string]bool{}
		u.aliases = map[string]bool{}
		u.epoch = id.Epoch
	}
	u.fingerprints[id.Fingerprint] = true
	u.aliases[id.AliasFingerprint] = true
	if u.first.IsZero() || id.SelectedAt.Before(u.first) {
		u.first = id.SelectedAt
	}
	if id.SelectedAt.After(u.last) {
		u.last = id.SelectedAt
	}
}

func validAlias(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == 32 && hex.EncodeToString(decoded) == value
}

// rows is ordered by ValidFrom and includes other downstream channels using
// this same supplier/key. Demand continuous coverage of the entire selection
// range, including in-flight selections before the settlement hour. Any gap,
// epoch change, ambiguous rotation or matching fingerprint blocks allocation.
func (u *unknownSelections) excludes(rows []NativeKeyAssociation, known *nativedata.RelayKeyIdentity) bool {
	if u == nil || u.unverifiable || u.first.IsZero() || known == nil || known.Epoch != u.epoch ||
		!validAlias(known.AliasFingerprint) || u.aliases[known.AliasFingerprint] {
		return false
	}
	covered := u.first
	var fingerprint string
	for i := range rows {
		r := &rows[i]
		if r.ValidFrom.After(u.last) {
			break
		}
		at := r.ValidFrom
		if u.first.After(at) {
			at = u.first
		}
		if !r.usableAt(at) {
			continue
		}
		if at.After(covered) || r.Epoch != u.epoch || r.Fingerprint != known.Fingerprint || u.fingerprints[r.Fingerprint] ||
			fingerprint != "" && fingerprint != r.Fingerprint {
			return false
		}
		fp, err := hex.DecodeString(r.Fingerprint)
		if err != nil || len(fp) != 32 || hex.EncodeToString(fp) != r.Fingerprint {
			return false
		}
		fingerprint = r.Fingerprint
		end := *r.ValidUntil
		if r.RetiredAt != nil && r.RetiredAt.Before(end) {
			end = *r.RetiredAt
		}
		if end.After(covered) {
			covered = end
		}
	}
	return covered.After(u.last)
}

// IsolatedRequestCosts returns only log IDs, never key material or fingerprints.
// A missing result preserves the original whole-hour embargo. This lookup must
// include every channel, not just those with a matching request in this batch.
func (r *NativeKeys) IsolatedRequestCosts(ctx context.Context, downstreamID uint, logs []nativedata.Log, owners map[int64]NativeKeyAssociation) (map[int64]bool, error) {
	hours := map[int64]*unknownSelections{}
	known := map[int64]map[billingKey][]int64{}
	// Join the observed interval to a positively attributed request from
	// this hour. Never infer historical aliases from today's inventory.
	evidence := map[int64]*nativedata.RelayKeyIdentity{}
	for _, log := range logs {
		hour := time.Unix(log.CreatedAt, 0).Truncate(time.Hour).Unix()
		if owner, ok := owners[log.ID]; ok {
			evidence[log.ID] = nativeRequestKeyEvidence(log)
			if known[hour] == nil {
				known[hour] = map[billingKey][]int64{}
			}
			k := billingKey{owner.UpstreamChannelID, owner.UpstreamKeyID}
			known[hour][k] = append(known[hour][k], log.ID)
			continue
		}
		if hours[hour] == nil {
			hours[hour] = &unknownSelections{}
		}
		hours[hour].add(log)
	}
	var first, last time.Time
	for hour, u := range hours {
		if u.unverifiable || len(known[hour]) == 0 {
			continue
		}
		if first.IsZero() || u.first.Before(first) {
			first = u.first
		}
		if u.last.After(last) {
			last = u.last
		}
	}
	if first.IsZero() {
		return nil, nil
	}
	const maxIntervals = 10000
	var rows []NativeKeyAssociation
	err := r.db.WithContext(ctx).
		Select("upstream_channel_id", "upstream_key_id", "epoch", "fingerprint", "active", "reason", "valid_from", "valid_until", "retired_at").
		Where("downstream_id = ? AND active = ? AND valid_from <= ? AND valid_until > ? AND (retired_at IS NULL OR retired_at > ?)", downstreamID, true, last.UTC(), first.UTC(), first.UTC()).
		Limit(maxIntervals + 1).Find(&rows).Error
	if err != nil || len(rows) > maxIntervals {
		return nil, err
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].ValidFrom.Before(rows[j].ValidFrom) })
	index := map[billingKey][]NativeKeyAssociation{}
	for _, row := range rows {
		k := billingKey{row.UpstreamChannelID, row.UpstreamKeyID}
		index[k] = append(index[k], row)
	}
	isolated := map[int64]bool{}
	for hour, u := range hours {
		for key, ids := range known[hour] {
			id := evidence[ids[0]]
			consistent := id != nil
			for _, logID := range ids[1:] {
				other := evidence[logID]
				if !consistent || other == nil || id.Epoch != other.Epoch || id.Fingerprint != other.Fingerprint || id.AliasFingerprint != other.AliasFingerprint {
					consistent = false
					break
				}
			}
			if consistent && u.excludes(index[key], id) {
				for _, id := range ids {
					isolated[id] = true
				}
			}
		}
	}
	return isolated, nil
}

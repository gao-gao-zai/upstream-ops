package health

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

const (
	demandWindow   = 5 * time.Minute
	demandCooldown = 4 * time.Minute
	demandMaxCalls = 2
)

func (s *Service) validateDemandMode(updates []storage.HealthTargetSettingsUpdate) error {
	if !s.nativeDataEnabled() && slices.ContainsFunc(updates, func(u storage.HealthTargetSettingsUpdate) bool { return u.DemandProbePlanID != nil }) {
		return fmt.Errorf("%w，按需补测仅适用于原生下游，可以解除已有按需关联", storage.ErrDemandAssignment)
	}
	return nil
}

// Keep this path downstream of normal collection. No independent timers,
// supplier reads, model inference, or fallback to a persisted manual binding.
func (s *Service) backfillDemand(ctx context.Context, targets []storage.HealthTarget, inventory []downstream.RemoteChannel, settings storage.HealthSettings) error {
	limit := min(demandMaxCalls, s.activeProbeConcurrency(settings)-int(s.probesInFlight.Load()))
	if limit <= 0 || !slices.ContainsFunc(targets, func(t storage.HealthTarget) bool { return t.DemandProbePlanID != nil }) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	repo := s.repo.WithContext(ctx)
	plans, err := repo.ListProbePlans()
	if err != nil {
		return err
	}
	keys, err := repo.ListProbeKeys()
	if err != nil {
		return err
	}
	channels := make(map[int64]downstream.RemoteChannel, len(inventory))
	for _, c := range inventory {
		channels[c.ID] = c
	}
	byID := make(map[uint]storage.HealthProbePlan)
	for _, p := range plans {
		byID[p.ID] = p
	}
	due := make([]storage.HealthTarget, 0, limit)
	for _, target := range targets {
		if target.DemandProbePlanID == nil || target.ProbePlanID != nil || target.AutoBackfillEnabled {
			continue
		}
		p := byID[*target.DemandProbePlanID]
		k, ok := storage.DemandProbeKey(target, p, keys)
		now := s.now()
		if !ok || (k.LastDemandAt != nil && now.Sub(*k.LastDemandAt) < demandCooldown) {
			continue
		}
		peers := demandPeers(target, p, targets, channels, now)
		if len(peers) == 0 {
			continue
		}
		ids := append(storage.SortedTargetIDs(peers), target.ID)
		stale := time.Duration(target.EffectiveThresholds.Unknown.StaleAfterSeconds) * time.Second
		start := now.Add(-max(demandWindow, stale) - s.activeProbeTimeout(settings))
		rows, err := repo.DemandProbeRows(ids, start, now, 512)
		if err != nil {
			return err
		}
		signal := demandSignal(target, peers, p, k, rows, now, stale)
		if signal.IsZero() {
			continue
		}
		target.ProbePlanID = target.DemandProbePlanID // observation attribution only
		target.UpstreamKeyID, target.UpstreamKeyName = p.UpstreamKeyID, p.UpstreamKeyName
		target.BackfillModel, target.BackfillAPIFormat = p.Model, p.APIFormat
		target.ProbeMaxOutputTokens, target.ProbeReasoningEffort = p.MaxOutputTokens, p.ReasoningEffort
		claimed, err := repo.ClaimDemandProbe(k, target, signal, now, demandCooldown)
		if err != nil {
			return err
		}
		if claimed {
			due = append(due, target)
			if len(due) == limit {
				break
			}
		}
	}
	if len(due) == 0 {
		return nil
	}
	return s.dispatchProbes(ctx, due, settings)
}

func demandPeers(t storage.HealthTarget, p storage.HealthProbePlan, targets []storage.HealthTarget, channels map[int64]downstream.RemoteChannel, now time.Time) []storage.HealthTarget {
	identity := demandRoute(t, channels[t.DownstreamChannelID], t.DemandProbeGroup, p.Model, now)
	if identity == "" || p.Model == "" || !connector.ValidHealthProbeAPIFormat(p.APIFormat) {
		return nil
	}
	var peers []storage.HealthTarget
	for _, other := range targets {
		if other.DownstreamID != t.DownstreamID || other.ID == t.ID || other.UpstreamChannelID == t.UpstreamChannelID {
			continue
		}
		peer := demandRoute(other, channels[other.DownstreamChannelID], t.DemandProbeGroup, p.Model, now)
		if peer != "" && peer != identity {
			peers = append(peers, other)
		}
	}
	return peers
}

// Only dedicated downstream routes are eligible: a target-level verdict on
// a shared channel would otherwise also affect unrelated groups. Reject
// ambiguous keys, expired evidence, aliases and unsupported providers.
func demandRoute(t storage.HealthTarget, c downstream.RemoteChannel, group, model string, now time.Time) string {
	b := c.Binding
	ratio := c.DownstreamGroupRatios[group]
	if !t.Enabled || t.RemoteStatus != 1 || t.RetiredAt != nil || c.Status != 1 || group == "" ||
		!slices.Equal(c.Groups, []string{group}) || !(ratio > 0) || math.IsInf(ratio, 0) ||
		c.ID != t.DownstreamChannelID || b == nil || b.DownstreamID != t.DownstreamID || b.DownstreamChannelID != t.DownstreamChannelID ||
		b.UpstreamChannelID == 0 || b.UpstreamChannelID != t.UpstreamChannelID || b.UpstreamKeyID <= 0 || b.UpstreamKeyID != t.UpstreamKeyID ||
		b.UpstreamKeyGroup == "" || b.UpstreamKeyGroup != t.UpstreamGroup || b.UpstreamKeyStatus != "active" ||
		b.UpstreamRatioOverride != nil || b.UpstreamRatioOverrideBase != nil || b.UpstreamRatioOverrideMode != "" ||
		!slices.ContainsFunc(strings.Split(c.Models, ","), func(m string) bool { return strings.TrimSpace(m) == model }) {
		return ""
	}
	// A manual binding supplies the explicit account choice, never its own
	// proof. Independently verify the host's current key and unchanged terms.
	var rows []storage.NativeKeyAssociation
	switch {
	case c.NativeBinding && c.NativeAssociationStatus == "matched":
		rows = c.NativeAssociations
	case !c.NativeBinding && c.NativeAssociationStatus == "manual_binding":
		rows = c.NativeCostAssociations
	}
	if len(rows) != 1 {
		return ""
	}
	a := rows[0]
	if !a.Active || (a.Reason != "matched" && a.Reason != "manual_matched") ||
		a.DownstreamID != t.DownstreamID || a.ChannelID != t.DownstreamChannelID || a.UpstreamChannelID != t.UpstreamChannelID ||
		a.UpstreamKeyID != t.UpstreamKeyID || a.GroupName != t.UpstreamGroup || a.Ratio != b.UpstreamRatio || math.IsInf(a.Ratio, 0) ||
		a.RetiredAt != nil || a.ValidUntil == nil || !a.ValidUntil.After(now) || a.ValidFrom.IsZero() || a.ValidFrom.After(now) ||
		a.Epoch == "" || a.Fingerprint == "" || !(a.Ratio > 0) {
		return ""
	}
	return a.Fingerprint
}

// Require independent business success on a peer. Do not replace a fresh
// failure, or spend on an already observed target. Only a prior successful
// demand probe may renew in its last minute, and only with newer traffic.
func demandSignal(t storage.HealthTarget, peers []storage.HealthTarget, p storage.HealthProbePlan, k storage.HealthProbeKey, rows []storage.HealthObservation, now time.Time, stale time.Duration) time.Time {
	var signal, renewAfter time.Time
	for _, r := range rows {
		if r.TargetID == t.ID {
			at := healthEvidenceTime(r)
			if !healthRelevantObservation(r, t.EffectiveThresholds) || at.Before(now.Add(-stale)) {
				continue
			}
			if r.Source != "upstream" || !r.Success || r.ProbePlanID == nil || *r.ProbePlanID != p.ID ||
				r.UpstreamChannelID != p.UpstreamChannelID || r.UpstreamKeyID != p.UpstreamKeyID || r.ModelName != p.Model ||
				k.LastDemandAt == nil || r.StartedAt.Before(*k.LastDemandAt) || at.Add(stale).After(now.Add(time.Minute)) {
				return time.Time{}
			}
			if at.After(renewAfter) {
				renewAfter = at
			}
			continue
		}
		if r.Source != "downstream" || !r.Success || r.DownstreamGroup != t.DemandProbeGroup || r.ModelName != p.Model ||
			!r.StartedAt.After(now.Add(-demandWindow)) || r.StartedAt.After(now) || !r.StartedAt.After(signal) {
			continue
		}
		for _, peer := range peers {
			if peer.ID == r.TargetID && r.UpstreamChannelID == peer.UpstreamChannelID && r.UpstreamKeyID == peer.UpstreamKeyID &&
				healthRelevantObservation(r, peer.EffectiveThresholds) {
				signal = r.StartedAt
				break
			}
		}
	}
	if !signal.After(renewAfter) || (k.LastDemandAt != nil && !signal.After(*k.LastDemandAt)) {
		return time.Time{}
	}
	return signal
}

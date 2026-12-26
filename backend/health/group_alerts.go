package health

import (
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/bejix/upstream-ops/backend/storage"
)

type GroupKey struct {
	DownstreamID uint
	Name         string
}

// GroupEvidence is intentionally independent of models. A group's request
// outcome is not the union of its member channels' health transitions.
type GroupEvidence struct {
	Requests          []storage.HealthObservation
	Policy            storage.HealthThresholdPolicy
	AllProbesFailedAt time.Time
	CanTrigger        bool
	AwaitingSnapshot  bool
	firstProbeAt      time.Time
	members, failed   int
}

// GroupAlertEvidence reads existing observations only. Unattributed traffic on
// shared channels must never decide another group's failure or recovery.
func GroupAlertEvidence(repo *storage.Health, now time.Time) (map[GroupKey]*GroupEvidence, error) {
	targets, settings, err := repo.ReadOnly().LoadHealthTargets(false, -1, nil)
	if err != nil || len(targets) == 0 {
		return nil, err
	}
	snapshots, err := repo.ListSnapshots()
	if err != nil {
		return nil, err
	}
	policy := settings.Thresholds
	storage.NormalizeHealthThresholdPolicy(&policy)
	rows, err := repo.GroupAlertRows(now.Add(-time.Duration(policy.EvaluationWindowSeconds)*time.Second), now, 20000)
	if err != nil {
		return nil, err
	}
	slices.Reverse(rows)
	return groupEvidence(targets, snapshots, rows, policy, now), nil
}

func groupEvidence(targets []storage.HealthTarget, snapshots []storage.HealthSnapshot, rows []storage.HealthObservation, policy storage.HealthThresholdPolicy, now time.Time) map[GroupKey]*GroupEvidence {
	byID := make(map[uint]storage.HealthTarget)
	states := make(map[uint]storage.HealthSnapshot)
	for _, s := range snapshots {
		states[s.TargetID] = s
	}
	probes := make(map[uint]storage.HealthObservation)
	groups := make(map[GroupKey]*GroupEvidence)
	names := make(map[uint][]string)
	for _, t := range targets {
		if t.RemoteStatus != 1 || t.RetiredAt != nil {
			continue
		}
		storage.NormalizeHealthThresholdPolicy(&t.EffectiveThresholds)
		names[t.ID] = storage.HealthTargetGroups(t)
		for _, name := range names[t.ID] {
			if utf8.RuneCountInString(name) > 256 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
				continue
			}
			key := GroupKey{t.DownstreamID, name}
			if groups[key] == nil {
				groups[key] = &GroupEvidence{Policy: policy}
			}
			// Disabled monitoring cannot establish that all routes are broken.
			groups[key].members++
		}
		// Passive logs include every live route. A successful retry on an
		// unmonitored route still completes the same business request.
		byID[t.ID] = t
	}
	for _, row := range rows {
		t, ok := byID[row.TargetID]
		if !ok || !healthRelevantObservation(row, t.EffectiveThresholds) {
			continue
		}
		if t.Enabled && row.Source == "upstream" && row.MatchConfidence == "active_probe" {
			planID := t.ProbePlanID
			if planID == nil {
				planID = t.DemandProbePlanID
			}
			if planID != nil && (row.ProbePlanID == nil || *row.ProbePlanID != *planID) {
				continue
			}
			if healthEvidenceTime(row).After(healthEvidenceTime(probes[t.ID])) {
				probes[t.ID] = row
			}
			continue
		}
		if row.Source != "downstream" {
			continue
		}
		name := strings.TrimSpace(row.DownstreamGroup)
		if name == "" && len(names[t.ID]) == 1 {
			name = names[t.ID][0]
		}
		if !slices.Contains(names[t.ID], name) {
			continue
		}
		g := groups[GroupKey{t.DownstreamID, name}]
		if g == nil {
			continue
		}
		// Passive ingestion commits observations immediately before snapshots.
		// Give the snapshot writer a tick to publish a possible health trigger.
		if t.Enabled && states[t.ID].EvaluatedAt.Before(row.CollectedAt) && now.Sub(row.CollectedAt) < 10*time.Second {
			g.AwaitingSnapshot = true
		}
		g.Requests = append(g.Requests, row)
	}
	for _, t := range byID {
		if !t.Enabled {
			continue
		}
		s := states[t.ID]
		fresh := now.Add(-time.Duration(t.EffectiveThresholds.Unknown.StaleAfterSeconds) * time.Second)
		if s.ObservedAt == nil || s.ObservedAt.Before(fresh) || s.ObservedAt.After(now) || s.PendingState != "" {
			continue
		}
		if s.State != storage.HealthStateOpen && s.State != storage.HealthStateDegraded {
			continue
		}
		probe, found := probes[t.ID]
		at := healthEvidenceTime(probe)
		for _, name := range names[t.ID] {
			g := groups[GroupKey{t.DownstreamID, name}]
			if g == nil {
				continue
			}
			g.CanTrigger = g.CanTrigger || !storage.StrategyHealthStateExempt(t, s.State)
			if s.State == storage.HealthStateOpen && found && !probe.Success && !at.Before(fresh) && !at.After(now) && !at.Before(*s.ObservedAt) {
				g.failed++
				if g.firstProbeAt.IsZero() || at.Before(g.firstProbeAt) {
					g.firstProbeAt = at
				}
				if at.After(g.AllProbesFailedAt) {
					g.AllProbesFailedAt = at
				}
			}
		}
	}
	for _, g := range groups {
		g.Requests = uniqueGroupRequests(g.Requests)
		if g.failed != g.members {
			g.AllProbesFailedAt = time.Time{}
		}
	}
	return groups
}

// Retries may visit several channels. A request with a successful completion
// is one success, and three failing attempts for the same request are one failure.
func uniqueGroupRequests(rows []storage.HealthObservation) []storage.HealthObservation {
	last := make(map[string]int)
	for i, row := range rows {
		if row.RequestID == "" {
			continue
		}
		if prev, ok := last[row.RequestID]; !ok || row.Success || !rows[prev].Success {
			last[row.RequestID] = i
		}
	}
	out := rows[:0]
	for i, row := range rows {
		if row.RequestID == "" || last[row.RequestID] == i {
			row.RequestID = ""
			out = append(out, row)
		}
	}
	return out
}

// Verdict evaluates only evidence strictly after the last closure or actual
// routing write. Pre-switch failures cannot disprove a successful switch.
func (g *GroupEvidence) Verdict(after, now time.Time) (fault, recovered, probeOnly bool, observed time.Time) {
	if g == nil {
		return
	}
	rows := g.Requests
	for len(rows) > 0 && !rows[0].StartedAt.After(after) {
		rows = rows[1:]
	}
	fresh := now.Add(-time.Duration(g.Policy.Unknown.StaleAfterSeconds) * time.Second)
	if len(rows) == 0 || rows[len(rows)-1].StartedAt.Before(fresh) {
		if g.firstProbeAt.After(after) && !g.AllProbesFailedAt.Before(fresh) {
			return true, false, true, g.AllProbesFailedAt
		}
		return
	}
	observed = rows[len(rows)-1].StartedAt
	metrics := summarizeRelevant(rows)
	decision := rawHealthDecision(rows, metrics, &observed, now, g.Policy)
	fault = decision.state == storage.HealthStateOpen && !rows[len(rows)-1].Success
	recovered = decision.state == storage.HealthStateHealthy && healthyRecoverySatisfied(rows, metrics, g.Policy)
	return
}

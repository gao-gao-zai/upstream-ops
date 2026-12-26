package health

import (
	"context"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

// Sharing depends on the full request, including reasoning effort and token limit.
type backfillProbeKey struct {
	probePlanID       uint
	upstreamChannelID uint
	upstreamKeyID     int64
	request           connector.HealthProbeRequest
	manualGroup       string
	isolatedTargetID  uint
}

func probeKey(target storage.HealthTarget) backfillProbeKey {
	key := backfillProbeKey{
		upstreamChannelID: target.UpstreamChannelID,
		upstreamKeyID:     target.UpstreamKeyID,
		request: connector.HealthProbeRequest{
			SingleAttempt:   target.DemandProbePlanID != nil,
			Model:           strings.TrimSpace(target.BackfillModel),
			APIFormat:       strings.TrimSpace(target.BackfillAPIFormat),
			MaxOutputTokens: target.ProbeMaxOutputTokens,
			ReasoningEffort: target.ProbeReasoningEffort,
		},
	}
	if target.ProbePlanID != nil {
		key.probePlanID = *target.ProbePlanID
		if target.DemandProbePlanID != nil {
			key.request.DemandTargetID = target.ID
			key.request.DemandPlanID = *target.DemandProbePlanID
			key.request.DemandGroup = target.DemandProbeGroup
		}
	} else if group := strings.TrimSpace(target.BackfillProbeGroup); group != "" {
		key.manualGroup = group
	} else {
		key.isolatedTargetID = target.ID
	}
	return key
}

// Include all eligible groups when planning ahead, but only dispatch due
// members. Each slot covers a whole group including any retry backoff.
func (s *Service) probeRoundDuration(eligible []storage.HealthTarget, settings storage.HealthSettings) time.Duration {
	groups := make(map[backfillProbeKey]struct{}, len(eligible))
	for _, target := range eligible {
		groups[probeKey(target)] = struct{}{}
	}
	// Previous rounds may still occupy slots for the entire planning horizon.
	workers := s.activeProbeConcurrency(settings) - int(s.probesInFlight.Load())
	if workers <= 0 {
		return 0 // No work can start in this round.
	}
	waves := (len(groups) + workers - 1) / workers
	return time.Duration(waves) * s.activeProbeTimeout(settings)
}

type backfillProbeGroup struct {
	key     backfillProbeKey
	targets []storage.HealthTarget
}

// Keep groups in earliest deadline order.
func groupBackfillProbeTargets(targets []storage.HealthTarget) []backfillProbeGroup {
	groups := make([]backfillProbeGroup, 0, len(targets))
	groupIndex := make(map[backfillProbeKey]int, len(targets))
	for _, target := range targets {
		key := probeKey(target)
		index, ok := groupIndex[key]
		if !ok {
			index = len(groups)
			groupIndex[key] = index
			groups = append(groups, backfillProbeGroup{key: key})
		}
		groups[index].targets = append(groups[index].targets, target)
	}
	return groups
}

// One worker publishes immutable snapshots. The dispatcher consumes each run
// exactly once, either on completion or while cancelling the whole round.
type probeRun struct {
	group  backfillProbeGroup
	latest atomic.Pointer[backfillProbeOutcome]
}

// Return nil on admission, otherwise subscribe to the next release from
// any round. Checking capacity and subscribing together prevents lost wakeups.
func (s *Service) reserveProbeSlot(capacity int) <-chan struct{} {
	s.probeSlotMu.Lock()
	defer s.probeSlotMu.Unlock()
	if s.probesInFlight.Load() < int64(capacity) {
		s.probesInFlight.Add(1)
		return nil
	}
	if s.probeSlotFreed == nil {
		s.probeSlotFreed = make(chan struct{})
	}
	return s.probeSlotFreed
}

func (s *Service) releaseProbeSlot() {
	s.probeSlotMu.Lock()
	defer s.probeSlotMu.Unlock()
	s.probesInFlight.Add(-1)
	if s.probeSlotFreed != nil {
		close(s.probeSlotFreed)
		s.probeSlotFreed = nil
	}
}

func (s *Service) runBackfillProbes(ctx context.Context, targets []storage.HealthTarget, settings storage.HealthSettings) <-chan backfillProbeOutcome {
	groups := groupBackfillProbeTargets(targets)
	results := make(chan backfillProbeOutcome, len(groups))
	capacity := s.activeProbeConcurrency(settings)
	limit := min(len(groups), capacity)
	timeout := s.activeProbeTimeout(settings)
	// Reserve a completion slot even when a supplier outlives cancellation.
	finished := make(chan *probeRun, limit)
	go func() {
		defer close(results)
		active := make(map[*probeRun]struct{}, limit)
		for len(groups) > 0 || len(active) > 0 {
			var slotFreed <-chan struct{}
			for len(active) < limit && len(groups) > 0 && ctx.Err() == nil {
				if slotFreed = s.reserveProbeSlot(capacity); slotFreed != nil {
					break
				}
				run := &probeRun{group: groups[0]}
				groups = groups[1:]
				active[run] = struct{}{}
				go func() {
					s.runProbeGroup(ctx, run, timeout)
					s.releaseProbeSlot()
					finished <- run
				}()
			}
			// Never wait for a call owned by a cancelled round. The
			// unstarted groups stay due for the next collection.
			if len(active) == 0 {
				if ctx.Err() == nil && s.log != nil {
					s.log.Debug("health probes deferred while previous calls are in flight", "groups", len(groups), "limit", capacity)
				}
				return
			}
			select {
			case <-slotFreed:
				continue // Recheck capacity even if our own calls are still busy.
			case run := <-finished:
				delete(active, run)
				results <- *run.latest.Load()
			case <-ctx.Done():
				// Do not wait for or persist any further supplier responses.
				for run := range active {
					if outcome := run.latest.Load(); outcome != nil {
						results <- *outcome
					}
				}
				return
			}
		}
	}()
	return results
}

func (s *Service) runProbeGroup(ctx context.Context, run *probeRun, timeout time.Duration) {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	group := run.group
	probes, err := s.probeAttempts(probeCtx, group.targets[0], group.key.request, func(completed []backfillProbeAttempt) {
		// The retry loop only appends. Publish a read-only prefix before
		// entering backoff or starting another potentially blocking request.
		run.latest.Store(&backfillProbeOutcome{targets: group.targets, probes: completed[:len(completed):len(completed)], interrupted: true})
	})
	interrupted := ctx.Err() != nil && (len(probes) == 0 || !probes[len(probes)-1].result.Success)
	run.latest.Store(&backfillProbeOutcome{targets: group.targets, probes: probes, err: err, interrupted: interrupted})
}

func (s *Service) activeProbeConcurrency(settings storage.HealthSettings) int {
	if s.probeConcurrency > 0 {
		return s.probeConcurrency
	}
	if settings.ProbeConcurrency > 0 {
		return settings.ProbeConcurrency
	}
	return storage.DefaultHealthProbeConcurrency
}

func (s *Service) activeProbeTimeout(settings storage.HealthSettings) time.Duration {
	if s.probeTimeout > 0 {
		return s.probeTimeout
	}
	if settings.ProbeTimeoutSeconds > 0 {
		return time.Duration(settings.ProbeTimeoutSeconds) * time.Second
	}
	return time.Duration(storage.DefaultHealthProbeTimeout) * time.Second
}

func (s *Service) activeCollectTimeout(settings storage.HealthSettings) time.Duration {
	if s.collectTimeout > 0 {
		return s.collectTimeout
	}
	if settings.CollectTimeoutSeconds > 0 {
		return time.Duration(settings.CollectTimeoutSeconds) * time.Second
	}
	return time.Duration(storage.DefaultHealthCollectTimeout) * time.Second
}

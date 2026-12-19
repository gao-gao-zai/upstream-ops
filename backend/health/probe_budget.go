package health

import (
	"context"
	"strings"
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
			Model:           strings.TrimSpace(target.BackfillModel),
			APIFormat:       strings.TrimSpace(target.BackfillAPIFormat),
			MaxOutputTokens: target.ProbeMaxOutputTokens,
			ReasoningEffort: target.ProbeReasoningEffort,
		},
	}
	if target.ProbePlanID != nil {
		key.probePlanID = *target.ProbePlanID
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
	workers := s.activeProbeConcurrency(settings)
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

func (s *Service) runBackfillProbes(ctx context.Context, targets []storage.HealthTarget, settings storage.HealthSettings) <-chan backfillProbeOutcome {
	groups := groupBackfillProbeTargets(targets)
	results := make(chan backfillProbeOutcome, len(groups))
	limit := min(len(groups), s.activeProbeConcurrency(settings))
	timeout := s.activeProbeTimeout(settings)
	// Each in-flight call owns a completion slot, even if its connector
	// ignores cancellation. Only the caller persists results.
	finished := make(chan backfillProbeOutcome, limit)
	go func() {
		defer close(results)
		active := 0
		for len(groups) > 0 || active > 0 {
			for active < limit && len(groups) > 0 && ctx.Err() == nil {
				group := groups[0]
				groups = groups[1:]
				active++
				go func() {
					finished <- s.runProbeGroup(ctx, group, timeout)
				}()
			}
			select {
			case result := <-finished:
				results <- result
				active--
			case <-ctx.Done():
				// Keep delivered results without waiting for late suppliers.
				for len(finished) > 0 {
					results <- <-finished
				}
				return
			}
		}
	}()
	return results
}

func (s *Service) runProbeGroup(ctx context.Context, group backfillProbeGroup, timeout time.Duration) backfillProbeOutcome {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	probes, err := s.probeWithRetry(probeCtx, group.targets[0], group.key.request)
	interrupted := ctx.Err() != nil && (len(probes) == 0 || !probes[len(probes)-1].result.Success)
	return backfillProbeOutcome{targets: group.targets, probes: probes, err: err, interrupted: interrupted}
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

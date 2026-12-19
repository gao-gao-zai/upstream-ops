package health

import (
	"sort"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

const slowProbeStreak = 3

type evaluationEvidence struct {
	window            []storage.HealthObservation
	fresh             []storage.HealthObservation
	windowProbes      []storage.HealthObservation
	downstreamHistory []storage.HealthObservation
	probeHistory      []storage.HealthObservation
	observedAt        *time.Time
	downstreamCount   int
	upstreamCount     int
	probeOnly         bool
}

// Keep the evaluation window, freshness and recovery history distinct.
// A probe outside the evaluation window can still inform recovery.
func selectEvaluationEvidence(observations []storage.HealthObservation, start, freshAfter time.Time, policy storage.HealthThresholdPolicy) evaluationEvidence {
	allDownstream := filterSource(observations, "downstream")
	allUpstream := filterSource(observations, "upstream")
	evidence := evaluationEvidence{
		downstreamCount:   len(observationsSince(allDownstream, start)),
		upstreamCount:     len(observationsSince(allUpstream, start)),
		downstreamHistory: filterHealthRelevant(allDownstream, policy),
		probeHistory:      filterHealthRelevant(filterActiveProbes(allUpstream), policy),
	}
	evidence.windowProbes = observationsSince(evidence.probeHistory, start)
	evidence.window, evidence.probeOnly = preferredHealthEvidence(
		observationsSince(evidence.downstreamHistory, start),
		evidence.windowProbes,
		freshAfter,
	)
	evidence.fresh, _ = preferredHealthEvidence(
		observationsSince(evidence.downstreamHistory, freshAfter),
		observationsSince(evidence.probeHistory, freshAfter),
		freshAfter,
	)

	switch {
	case len(evidence.window) > 0:
		latest := healthEvidenceTime(evidence.window[len(evidence.window)-1])
		evidence.observedAt = &latest
	case len(evidence.fresh) > 0:
		latest := healthEvidenceTime(evidence.fresh[len(evidence.fresh)-1])
		evidence.observedAt = &latest
	case len(allUpstream) > 0:
		latest := allUpstream[len(allUpstream)-1].StartedAt
		evidence.observedAt = &latest
	}
	return evidence
}

func classifyFailureOrigin(status int, errorClass string) string {
	switch {
	case errorClass == "client_cancelled":
		return "downstream_client"
	case status == 400 || status == 404 || status == 422:
		return "downstream_client"
	case status == 401 || status == 403:
		return "downstream_auth"
	case status == 429 || errorClass == "rate_limited":
		return "rate_limit_ambiguous"
	default:
		return "upstream_or_network"
	}
}

func healthRelevantObservation(observation storage.HealthObservation, policy storage.HealthThresholdPolicy) bool {
	if observation.FailureOrigin == "unknown_outcome" || observation.FailureOrigin == "ignored_outcome" || observation.FailureOrigin == "health_ignored_failure" || observation.FailureOrigin == "probe_unavailable" || observation.FailureOrigin == "probe_key_invalid" {
		return false
	}
	if observation.Success || observation.Source != "downstream" {
		return true
	}
	filter := policy.ObservationFilter
	if filter == nil {
		filter = storage.DefaultHealthThresholdPolicy().ObservationFilter
	}
	for _, code := range filter.IgnoredStatusCodes {
		if observation.StatusCode == code {
			return false
		}
	}
	return !filter.IgnoreClientCancelled || observation.ErrorClass != "client_cancelled"
}

func observationFailureOrigin(observation storage.HealthObservation) string {
	if strings.TrimSpace(observation.FailureOrigin) != "" {
		return observation.FailureOrigin
	}
	if observation.Source == "downstream" && !observation.Success {
		return classifyFailureOrigin(observation.StatusCode, observation.ErrorClass)
	}
	return ""
}

func observationsSince(observations []storage.HealthObservation, start time.Time) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if !healthEvidenceTime(observation).Before(start) {
			out = append(out, observation)
		}
	}
	return out
}

func healthEvidenceWindow(policy storage.HealthThresholdPolicy) time.Duration {
	storage.NormalizeHealthThresholdPolicy(&policy)
	seconds := policy.EvaluationWindowSeconds
	if policy.Unknown.StaleAfterSeconds > seconds {
		seconds = policy.Unknown.StaleAfterSeconds
	}
	return time.Duration(seconds) * time.Second
}

func healthEvidenceTime(observation storage.HealthObservation) time.Time {
	if observation.Source == "upstream" && observation.MatchConfidence == "active_probe" && observation.CollectedAt.After(observation.StartedAt) {
		return observation.CollectedAt
	}
	return observation.StartedAt
}

func filterSource(observations []storage.HealthObservation, source string) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if observation.Source == source {
			out = append(out, observation)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return healthEvidenceTime(out[i]).Before(healthEvidenceTime(out[j])) })
	return out
}

func filterActiveProbes(observations []storage.HealthObservation) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if observation.Source == "upstream" &&
			strings.EqualFold(strings.TrimSpace(observation.MatchConfidence), "active_probe") {
			out = append(out, observation)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return healthEvidenceTime(out[i]).Before(healthEvidenceTime(out[j])) })
	return out
}

func preferredHealthEvidence(downstream, probes []storage.HealthObservation, freshAfter time.Time) ([]storage.HealthObservation, bool) {
	if len(downstream) > 0 && !healthEvidenceTime(downstream[len(downstream)-1]).Before(freshAfter) {
		return downstream, false
	}
	if len(probes) > 0 {
		return probes, true
	}
	return downstream, false
}

func filterHealthRelevant(
	observations []storage.HealthObservation,
	policy storage.HealthThresholdPolicy,
) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if healthRelevantObservation(observation, policy) {
			out = append(out, observation)
		}
	}
	return out
}

func (evidence evaluationEvidence) recoveryObservations() []storage.HealthObservation {
	if len(evidence.probeHistory) > 0 {
		return evidence.probeHistory
	}
	return evidence.downstreamHistory
}

// Only the latest consecutive successful probes from the current plan count.
// A failure, missing TTFT, simultaneous retry or fast probe breaks the series.
func slowProbeSeries(probes []storage.HealthObservation, planID *uint, freshAfter time.Time, limit int64) bool {
	if planID == nil || len(probes) < slowProbeStreak || healthEvidenceTime(probes[len(probes)-1]).Before(freshAfter) {
		return false
	}
	var last time.Time
	for _, probe := range probes[len(probes)-slowProbeStreak:] {
		if !probe.Success || probe.FirstTokenMS == nil || *probe.FirstTokenMS < limit || !healthEvidenceTime(probe).After(last) {
			return false
		}
		if probe.ProbePlanID == nil || *planID != *probe.ProbePlanID {
			return false
		}
		last = healthEvidenceTime(probe)
	}
	return true
}

// Count only measured first tokens, from the same evidence as the P95.
func ttftCounts(rows []storage.HealthObservation, threshold int64) (samples, slow int) {
	for _, row := range rows {
		if row.FirstTokenMS == nil || *row.FirstTokenMS < 0 {
			continue
		}
		samples++
		if *row.FirstTokenMS >= threshold {
			slow++
		}
	}
	return samples, slow
}

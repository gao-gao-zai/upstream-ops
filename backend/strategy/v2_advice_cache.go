package strategy

import (
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

// A single bounded background calculation per service. Publication uses a
// per-evaluation token, never a plan ID (plans can be reused). An older worker
// cannot republish after a newer evaluation starts, even if that one fails.
type adviceCache struct {
	latest atomic.Pointer[adviceSnapshot]
	busy   atomic.Bool
}

type adviceSnapshot struct {
	view              V2Advice
	policyDigest      string
	downstreamUpdated time.Time
	baseHash          string
}

func (c *adviceCache) submit(input adviceInputs, snapshot adviceSnapshot) {
	if input.contracts == nil {
		snapshot.view.Status = "capacity_limit"
		c.latest.Store(&snapshot)
		return
	}
	if !c.busy.CompareAndSwap(false, true) {
		snapshot.view.Status = "busy"
		c.latest.Store(&snapshot)
		return
	}
	snapshot.view.Status = "computing"
	c.latest.Store(&snapshot)
	go func() {
		defer c.busy.Store(false)
		result := snapshot
		defer func() {
			// An optional diagnostic must never take down the worker.
			if recover() != nil {
				result = snapshot
				result.view.Status = "unavailable"
			}
			c.latest.CompareAndSwap(&snapshot, &result)
		}()
		result.policyDigest = digest(input.policy)
		input.solve(&result.view)
	}()
}

// The storage reads in Evaluate own policy, facts and signals. The control
// client may reuse its channel slice and ratios during the subsequent write,
// so isolate its pre-execution values before maybeExecuteAutomatically.
func (in *adviceInputs) capture(state *downstream.ControlState, control controlClient) {
	if in.contracts == nil {
		return
	}
	if native, ok := control.(interface{ NativeDataEnabled() bool }); ok {
		in.native = native.NativeDataEnabled()
	}
	in.ratios = maps.Clone(state.GroupRatios)
	in.channels = make([]downstream.RemoteChannel, len(state.Channels))
	memberships := 0
	for i, ch := range state.Channels {
		memberships += len(ch.Groups)
		if memberships > 16384 {
			in.contracts = nil
			return
		}
		ch.Groups = slices.Clone(ch.Groups)
		ch.BaseURL, ch.DownstreamGroupRatios, ch.NativeKeyDiagnostics = nil, nil, nil
		if ch.Binding != nil {
			binding := *ch.Binding
			ch.Binding = &binding
		}
		// auditBinding accepts exactly one slot. Retain at most two to
		// preserve the distinction between missing and ambiguous evidence.
		ch.NativeAssociations = slices.Clone(ch.NativeAssociations[:min(2, len(ch.NativeAssociations))])
		ch.NativeCostAssociations = slices.Clone(ch.NativeCostAssociations[:min(2, len(ch.NativeCostAssociations))])
		in.channels[i] = ch
	}
}

// No gateway request on read. This is a comparison at the observation time,
// never a claim that the current gateway still matches the sampled routes.
func (s *Service) adviceForOverview(overview *Overview, now time.Time) *V2Advice {
	snap := s.advice.latest.Load()
	if snap == nil || !overview.Policy.Enabled {
		return nil
	}
	view := snap.view
	if view.Status != "ready" {
		return &view
	}
	stale := func(status string) *V2Advice {
		view.Status, view.Groups, view.Omitted = status, nil, 0
		return &view
	}
	if now.Before(view.ObservedAt) || !now.Before(view.ValidUntil) {
		return stale("expired")
	}
	plan := overview.LatestPlan
	if plan != nil && plan.ID != view.PlanID {
		// Overview orders by creation, while preparePlanDigest can reuse A
		// after A -> B -> A. Check A itself unless another evaluation has
		// actually observed a newer configuration since this snapshot.
		if s.repo == nil || plan.ObservationAt.After(view.ObservedAt) {
			return stale("changed")
		}
		linked, err := s.Plan(view.PlanID)
		if err != nil {
			return stale("changed")
		}
		plan = linked
	}
	if plan == nil || plan.ID != view.PlanID || plan.BaseStateHash != snap.baseHash ||
		plan.Status == "conflicted" || plan.Status == "superseded" ||
		snap.policyDigest != digest(overview.Policy) || s.downstreams == nil {
		return stale("changed")
	}
	if !plan.ValidUntil.After(now) {
		return stale("expired")
	}
	item, err := s.downstreams.Get()
	if err != nil || !item.Enabled || item.ID != view.DownstreamID || !item.UpdatedAt.Equal(snap.downstreamUpdated) {
		return stale("changed")
	}
	view.AfterExecution = plan.ExecutedAt != nil || plan.Status == "executing" ||
		overview.LastExecution != nil && !overview.LastExecution.StartedAt.Before(view.ObservedAt)
	for _, a := range plan.Actions {
		if a.Status == "applied" {
			view.AfterExecution = true
			break
		}
	}
	if s.advice.latest.Load() != snap {
		return nil
	}
	return &view
}

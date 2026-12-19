package health

import (
	"context"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

func (s *Service) Overview(start, end time.Time) (*Overview, error) {
	return s.OverviewContext(context.Background(), start, end)
}

// ReadScoped creates a request-only reader. Collection/scheduling continues to
// use the original service and repository, with no mutable scope on either.
func (s *Service) ReadScoped(scope storage.NativeReadScope) *Service {
	return &Service{repo: s.repo.WithNativeReadScope(scope), log: s.log}
}

type OpsChannelsOverview struct {
	Channels   []ChannelOverview
	ScanCapped bool
}

// An overviewWindow is owned by one request. Keep the repository scope on
// every query: a target's current owner need not own all of its observations.
type overviewWindow struct {
	targets    []storage.HealthTarget
	settings   *storage.HealthSettings
	byTarget   map[uint][]storage.HealthObservation
	snapshots  map[uint]storage.HealthSnapshot
	rowCount   int
	scanCapped bool
}

type overviewReadOptions struct {
	maxTargets       int
	maxObservations  int
	includeSnapshots bool
}

// Fetch one extra row to distinguish a complete window from a truncated one.
func overviewQueryLimit(maxRows int) int {
	if maxRows > 0 {
		return maxRows + 1
	}
	return -1
}

func loadOverviewWindow(ctx context.Context, repo *storage.Health, start, end time.Time, opts overviewReadOptions) (*overviewWindow, error) {
	targets, settings, err := repo.LoadHealthTargets(true, overviewQueryLimit(opts.maxTargets), nil)
	if err != nil {
		return nil, err
	}
	if opts.maxTargets > 0 && len(targets) > opts.maxTargets {
		return &overviewWindow{scanCapped: true}, nil
	}
	rows, err := repo.OverviewObservationsBounded(storage.SortedTargetIDs(targets), start, end, overviewQueryLimit(opts.maxObservations))
	if err != nil {
		return nil, err
	}
	window := &overviewWindow{
		targets: targets, settings: settings,
		byTarget: make(map[uint][]storage.HealthObservation, len(targets)),
	}
	if opts.maxObservations > 0 && len(rows) > opts.maxObservations {
		// No partial counts. The targets and any permitted states remain useful.
		window.scanCapped = true
		rows = nil
	}
	window.rowCount = len(rows)
	for index, row := range rows {
		if index%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		window.byTarget[row.TargetID] = append(window.byTarget[row.TargetID], row)
	}
	if opts.includeSnapshots {
		snapshots, err := repo.ListSnapshots()
		if err != nil {
			return nil, err
		}
		window.snapshots = make(map[uint]storage.HealthSnapshot, len(snapshots))
		for _, snapshot := range snapshots {
			window.snapshots[snapshot.TargetID] = snapshot
		}
	}
	return window, ctx.Err()
}

// Both projections report unfiltered business requests. Only the full
// overview adds policy-filtered health metrics, groups and diagnostic reasons.
func (w *overviewWindow) channel(target storage.HealthTarget) (ChannelOverview, []storage.HealthObservation) {
	downstream := filterSource(w.byTarget[target.ID], "downstream")
	channel := ChannelOverview{
		Target: target, State: storage.HealthStateUnknown,
		RequestMetrics: summarizeRelevant(downstream),
	}
	if snapshot, ok := w.snapshots[target.ID]; ok {
		channel.State, channel.ObservedAt = snapshot.State, snapshot.ObservedAt
	}
	return channel, downstream
}

// OpsChannels reads only the requested native namespace. It performs no
// collection, association reconciliation, settings writes or global aggregation.
func (s *Service) OpsChannels(ctx context.Context, scope storage.NativeReadScope, start, end time.Time) (*OpsChannelsOverview, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	repo := s.repo.WithContext(ctx).WithNativeReadScope(scope).ReadOnly()
	// Snapshots lack the historical account ownership of their evidence.
	window, err := loadOverviewWindow(ctx, repo, start, end, overviewReadOptions{
		maxTargets: 2000, maxObservations: 10000, includeSnapshots: scope.AllUpstreams,
	})
	if err != nil {
		return nil, err
	}
	channels := make([]ChannelOverview, 0, len(window.targets))
	for _, target := range window.targets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		channel, _ := window.channel(target)
		channel.Metrics = summarizeRelevant(window.byTarget[target.ID])
		channels = append(channels, channel)
	}
	return &OpsChannelsOverview{Channels: channels, ScanCapped: window.scanCapped}, nil
}

func (s *Service) OverviewContext(ctx context.Context, start, end time.Time) (*Overview, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	repo := s.repo.WithContext(ctx).ReadOnly()
	window, err := loadOverviewWindow(ctx, repo, start, end, overviewReadOptions{includeSnapshots: true})
	if err != nil {
		return nil, err
	}
	consumption, err := loadProbeConsumption(repo, start, end)
	if err != nil {
		return nil, err
	}
	return window.overview(ctx, start, end, consumption)
}

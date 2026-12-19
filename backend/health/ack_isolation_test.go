package health

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

type gatedProbeUsage struct {
	fakeProbeUsageUpstream
	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
	overlap atomic.Bool
}

func (g *gatedProbeUsage) GetMarginUsage(context.Context, uint, connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
	if g.calls.Add(1) == 1 {
		close(g.started)
		<-g.release
	} else {
		select {
		case <-g.release:
		default:
			g.overlap.Store(true)
		}
	}
	return &connector.MarginUsageResult{}, nil
}

func TestPassiveIngestionContinuesDuringProbeUsage(t *testing.T) {
	repo := openBackfillTestRepo(t)
	_, err := repo.CreateProbePlan(storage.HealthProbePlan{
		Name: "dedicated", Enabled: true, ProbeOnly: true,
		UpstreamChannelID: 7, UpstreamKeyID: 101,
		Model: "fixture", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	})
	require.NoError(t, err)
	usage := &gatedProbeUsage{started: make(chan struct{}), release: make(chan struct{})}
	svc := NewService(repo, nativePassiveHealthSource{}, usage, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var workers sync.WaitGroup
	release := sync.OnceFunc(func() { close(usage.release) })
	defer workers.Wait()
	defer release() // Unblock the supplier before joining workers, including on failure.

	collected := make(chan error, 2)
	collect := func() { collected <- svc.CollectProbeUsage(ctx) }
	workers.Go(collect)
	select {
	case <-usage.started:
	case err := <-collected:
		t.Fatalf("collection returned without fetching probe usage: %v", err)
	case <-ctx.Done():
		t.Fatal("probe usage collection did not start")
	}

	// A second collection must queue behind the supplier call, but the native
	// consumer must be able to persist its batch and return to the ACK loop.
	secondStarted := make(chan struct{})
	workers.Go(func() {
		close(secondStarted)
		collect()
	})
	<-secondStarted
	now := time.Now()
	ingested := make(chan error, 1)
	workers.Go(func() {
		ingested <- svc.IngestNativeLogs(ctx, []downstream.HealthLog{{
			ID: 1, Type: 2, ChannelID: 10, CreatedAt: now.Add(-time.Second), HealthOutcome: "success",
		}})
	})
	select {
	case err := <-ingested:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("supplier usage collection blocked native log ingestion")
	}
	snapshots, err := repo.ListSnapshots()
	require.NoError(t, err)
	require.Len(t, snapshots, 1)
	require.Equal(t, 1, snapshots[0].SuccessCount)
	rows, err := repo.Observations([]uint{snapshots[0].TargetID}, now.Add(-time.Minute), now.Add(time.Minute))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "downstream", rows[0].Source)

	release()
	for range 2 {
		select {
		case err := <-collected:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("probe usage collection did not finish after release")
		}
	}
	require.EqualValues(t, 2, usage.calls.Load())
	require.False(t, usage.overlap.Load(), "two probe usage collections reached the supplier concurrently")
}

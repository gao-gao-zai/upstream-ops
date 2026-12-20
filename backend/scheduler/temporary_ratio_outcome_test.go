package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/bejix/upstream-ops/backend/eventbus"
)

type scriptedTemporaryRatios struct{ results []error }

func (s *scriptedTemporaryRatios) EvaluateTemporaryGroupRatios(context.Context) error {
	err := s.results[0]
	s.results = s.results[1:]
	return err
}

type recordingPublisher struct{ events []eventbus.Event }

func (p *recordingPublisher) Publish(ctx context.Context, event eventbus.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.events = append(p.events, event)
	return nil
}

func TestTemporaryGroupRatiosPublishesRecoveryOnly(t *testing.T) {
	failure := errors.New("boom")
	publisher := &recordingPublisher{}
	s := &Scheduler{ctx: context.Background(), log: slog.New(slog.NewTextHandler(io.Discard, nil)), temporaryRatios: &scriptedTemporaryRatios{results: []error{nil, nil, failure, failure, nil, nil}}}
	s.SetEventPublisher(publisher)
	for range 6 {
		s.runTemporaryGroupRatios(s.ctx)
	}
	var types []string
	for _, event := range publisher.events {
		if event.Data["job"] != "temporary_group_ratios" {
			t.Fatalf("job = %v", event.Data["job"])
		}
		types = append(types, event.Type)
	}
	want := []string{"scheduler.job.completed", "scheduler.job.failed", "scheduler.job.failed", "scheduler.job.completed"}
	if len(types) != len(want) {
		t.Fatalf("events = %v, want %v", types, want)
	}
	for index := range want {
		if types[index] != want[index] {
			t.Fatalf("events = %v, want %v", types, want)
		}
	}
}

type rejectFirstRecovery struct {
	recordingPublisher
	rejected bool
}

func (p *rejectFirstRecovery) Publish(ctx context.Context, event eventbus.Event) error {
	if event.Type == "scheduler.job.completed" && !p.rejected {
		p.rejected = true
		return errors.New("append failed")
	}
	return p.recordingPublisher.Publish(ctx, event)
}

func TestTemporaryRatioRecoveryRetriesAfterPublishFailure(t *testing.T) {
	p := &rejectFirstRecovery{}
	s := &Scheduler{
		ctx: context.Background(), log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		temporaryRatios:         &scriptedTemporaryRatios{results: []error{errors.New("failed"), nil, nil, nil}},
		temporaryRatioSucceeded: true,
	}
	s.SetEventPublisher(p)
	for range 4 {
		s.runTemporaryGroupRatios(s.ctx)
	}
	if !p.rejected || len(p.events) != 2 || p.events[0].Type != "scheduler.job.failed" || p.events[1].Type != "scheduler.job.completed" {
		t.Fatalf("expected failure and one delivered recovery, got %+v", p.events)
	}
}

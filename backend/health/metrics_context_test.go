package health

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

func TestOverviewContextCancellationAndCompatibility(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if result, err := (&Service{}).OverviewContext(ctx, start, end); result != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request must return before accessing repositories: %v, %v", result, err)
	}
	repo := openBackfillTestRepo(t)
	svc := NewService(repo, nil, nil, nil)
	want, err := svc.Overview(start, end)
	if err != nil {
		t.Fatal(err)
	}
	got, err := svc.OverviewContext(context.Background(), start, end)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("context-aware overview changed results")
	}
}

func TestCompactProbeAggregationMatchesLegacy(t *testing.T) {
	one, two, deleted := uint(1), uint(2), uint(99)
	tokens := int64(123)
	rows := []storage.HealthObservation{
		{ProbeRequestID: " first ", ProbePlanID: &one, Success: true, PromptTokens: &tokens},
		{ProbeRequestID: "first", ProbePlanID: &two, CompletionTokens: &tokens},
		{ProbeRequestID: "", Success: true},
		{ProbeRequestID: " \t\n ", ProbePlanID: &one},
		{ProbeRequestID: "second", ProbePlanID: &deleted, CacheTokens: &tokens},
		{ProbeRequestID: "third", Success: true, CompletionTokens: &tokens},
		{ProbeRequestID: "fourth", ProbePlanID: &two, Success: true},
	}
	compact := make([]storage.ProbeConsumptionObservation, len(rows))
	for i, row := range rows {
		compact[i] = storage.ProbeConsumptionObservation{ProbeRequestID: row.ProbeRequestID, ProbePlanID: row.ProbePlanID, Success: row.Success, PromptTokens: row.PromptTokens, CompletionTokens: row.CompletionTokens, CacheTokens: row.CacheTokens, StartedAt: row.StartedAt, MatchConfidence: row.MatchConfidence}
	}
	plans := []storage.HealthProbePlan{{ID: one, Name: " plan-one "}, {ID: two, Name: ""}}
	usage := []storage.HealthProbeUsageRecord{{ProbePlanID: &one, ActualCost: 0.25}, {ProbePlanID: &one, ActualCost: 0.5}, {ActualCost: 1}}
	usageAggregates := []storage.ProbeUsageAggregateRow{{ProbePlanID: &one, UsageRecordCount: 2, ActualCost: 0.75}, {UsageRecordCount: 1, ActualCost: 1}}
	got := aggregateProbeConsumptionAggregates(compact, usageAggregates, plans)
	want := aggregateProbeConsumption(rows, usage, plans)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("aggregate mismatch: got %#v want %#v", got, want)
	}
	if got.Total.RequestCount != 4 || got.LegacyObservationCount != 2 {
		t.Fatalf("deduplication changed: %#v", got)
	}
	if got, want := aggregateProbeConsumptionAggregates(nil, nil, nil), aggregateProbeConsumption(nil, nil, nil); !reflect.DeepEqual(got, want) {
		t.Fatal("empty aggregate changed")
	}
}

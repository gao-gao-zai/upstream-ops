package health

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

type probeUsageCall struct {
	channelID uint
	query     connector.MarginUsageQuery
}

type fakeProbeUsageUpstream struct {
	mu      sync.Mutex
	results map[int64]*connector.MarginUsageResult
	calls   []probeUsageCall
}

func (f *fakeProbeUsageUpstream) GetMarginUsage(
	_ context.Context,
	channelID uint,
	query connector.MarginUsageQuery,
) (*connector.MarginUsageResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, probeUsageCall{channelID: channelID, query: query})
	return f.results[query.KeyID], nil
}

func (f *fakeProbeUsageUpstream) ProbeAPIKey(
	context.Context,
	uint,
	int64,
	connector.HealthProbeRequest,
) (*connector.HealthProbeResult, error) {
	return nil, nil
}

func (f *fakeProbeUsageUpstream) usageCalls() []probeUsageCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]probeUsageCall(nil), f.calls...)
}

func TestCollectProbeUsageStoresDedicatedKeyCostAndSkipsBusinessPlans(t *testing.T) {
	repo := openBackfillTestRepo(t)
	dedicated, err := repo.CreateProbePlan(storage.HealthProbePlan{
		Name:              "dedicated",
		Enabled:           true,
		ProbeOnly:         true,
		UpstreamChannelID: 7,
		UpstreamKeyID:     101,
		Model:             "probe-model",
		APIFormat:         connector.HealthProbeAPIFormatOpenAIChat,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CreateProbePlan(storage.HealthProbePlan{
		Name:              "business",
		Enabled:           true,
		ProbeOnly:         false,
		UpstreamChannelID: 8,
		UpstreamKeyID:     202,
		Model:             "business-model",
		APIFormat:         connector.HealthProbeAPIFormatOpenAIChat,
	}); err != nil {
		t.Fatal(err)
	}

	usedAt := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
	upstream := &fakeProbeUsageUpstream{results: map[int64]*connector.MarginUsageResult{
		101: {
			QuotaPerUnit: 100,
			Records: []connector.MarginUsageRecord{{
				RemoteID:         9001,
				CreatedAt:        usedAt,
				ModelName:        " probe-model ",
				GroupName:        " probe-group ",
				Quota:            25,
				PromptTokens:     12,
				CompletionTokens: 3,
				CacheTokens:      2,
			}},
		},
		202: {
			QuotaPerUnit: 1,
			Records: []connector.MarginUsageRecord{{
				RemoteID:  9002,
				CreatedAt: usedAt,
				Quota:     99,
			}},
		},
	}}
	service := NewService(repo, nil, upstream, nil)

	if err := service.CollectProbeUsage(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := service.CollectProbeUsage(context.Background()); err != nil {
		t.Fatal(err)
	}

	rows, err := repo.ProbeUsageRecords(usedAt.Add(-time.Second), usedAt.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("probe usage records = %#v, want one deduplicated dedicated-key record", rows)
	}
	row := rows[0]
	if row.ProbePlanID == nil || *row.ProbePlanID != dedicated.ID {
		t.Fatalf("probe plan id = %v, want %d", row.ProbePlanID, dedicated.ID)
	}
	if row.UpstreamChannelID != 7 || row.UpstreamKeyID != 101 || row.UpstreamRecordID != 9001 {
		t.Fatalf("upstream attribution = %#v", row)
	}
	if math.Abs(row.ActualCost-0.25) > 0.000001 || row.Quota != 25 || row.QuotaPerUnit != 100 {
		t.Fatalf("cost fields = %#v, want actual cost 0.25", row)
	}
	if row.ModelName != "probe-model" || row.GroupName != "probe-group" ||
		row.PromptTokens != 12 || row.CompletionTokens != 3 || row.CacheTokens != 2 {
		t.Fatalf("usage details = %#v", row)
	}

	calls := upstream.usageCalls()
	if len(calls) != 2 {
		t.Fatalf("usage calls = %#v, want one dedicated-key call per collection", calls)
	}
	for _, call := range calls {
		if call.channelID != 7 || call.query.KeyID != 101 {
			t.Fatalf("unexpected usage call = %#v", call)
		}
		if call.query.End.Sub(call.query.Start) != probeUsageLookback {
			t.Fatalf("lookback = %v, want %v", call.query.End.Sub(call.query.Start), probeUsageLookback)
		}
	}
}

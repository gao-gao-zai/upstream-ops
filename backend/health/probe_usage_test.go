package health

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func TestCollectProbeUsageRetainsReleasedKeyCostAndSkipsBusinessPlans(t *testing.T) {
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

	usedAt := time.Now()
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
	require.NoError(t, repo.DeleteProbePlan(dedicated.ID))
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

func TestCollectProbeUsageStartsAtRecordedDedicatedIdentity(t *testing.T) {
	for _, source := range []string{"existing", "system", "legacy"} {
		t.Run(source, func(t *testing.T) {
			repo, db := openBackfillTestRepoWithDB(t)
			plan, err := repo.CreateProbePlan(storage.HealthProbePlan{
				Name: "登记边界", Enabled: true, ProbeOnly: true,
				UpstreamChannelID: 7, UpstreamKeyID: 303,
				Model: "probe-model", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
			})
			require.NoError(t, err)
			keys, err := repo.ListProbeKeys()
			require.NoError(t, err)
			require.Len(t, keys, 1)
			registeredAt := time.Now().Add(-time.Minute).Truncate(time.Second).Add(500 * time.Millisecond)
			require.NoError(t, db.Model(&storage.HealthProbeKey{}).Where("id = ?", keys[0].ID).Updates(map[string]any{
				"created_at": registeredAt, "source": source,
			}).Error)
			require.NoError(t, db.Model(&storage.HealthProbeKeyAssignment{}).Where("probe_key_id = ?", keys[0].ID).Update("valid_from", registeredAt).Error)
			upstream := &fakeProbeUsageUpstream{results: map[int64]*connector.MarginUsageResult{
				303: {QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
					{RemoteID: 9100, CreatedAt: registeredAt.Add(-10 * time.Second).Truncate(time.Second), Quota: 5000, ModelName: "old-business-model"},
					{RemoteID: 9101, CreatedAt: registeredAt.Truncate(time.Second), Quota: 10, ModelName: "probe-model"},
					{RemoteID: 9102, CreatedAt: registeredAt.Truncate(time.Second).Add(time.Second), Quota: 20, ModelName: "probe-model"},
				}},
			}}
			service := NewService(repo, nil, upstream, nil)
			require.NoError(t, service.CollectProbeUsage(context.Background()))
			rows, err := repo.ProbeUsageRecords(registeredAt.Add(-time.Hour), time.Now())
			require.NoError(t, err)
			expectedCount := 1
			if source == "system" {
				// A system-created key cannot have business consumption before its
				// creation; its first whole-second bill must remain attributable.
				expectedCount = 2
			}
			require.Len(t, rows, expectedCount)
			for _, row := range rows {
				assert.NotEqualValues(t, 9100, row.UpstreamRecordID, "pre-registration business spend is not probe spend")
				if source != "system" {
					assert.NotEqualValues(t, 9101, row.UpstreamRecordID, "an existing key's registration second is ambiguous")
				}
				require.NotNil(t, row.ProbePlanID)
				assert.Equal(t, plan.ID, *row.ProbePlanID)
			}
		})
	}
}

func TestCollectProbeUsageDoesNotGuessPlanAcrossWholeSecondTransition(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	oldPlan, err := repo.CreateProbePlan(storage.HealthProbePlan{
		Name: "原计划", Enabled: true, ProbeOnly: true,
		UpstreamChannelID: 7, UpstreamKeyID: 404,
		Model: "probe-model", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	})
	require.NoError(t, err)
	keys, err := repo.ListProbeKeys()
	require.NoError(t, err)
	require.Len(t, keys, 1)
	bucket := time.Now().Add(-time.Minute).Truncate(time.Second)
	switchedAt := bucket.Add(600 * time.Millisecond)
	require.NoError(t, db.Model(&storage.HealthProbeKey{}).Where("id = ?", keys[0].ID).Update("created_at", bucket.Add(-10*time.Second)).Error)
	require.NoError(t, db.Model(&storage.HealthProbeKeyAssignment{}).Where("probe_key_id = ? AND plan_id = ?", keys[0].ID, oldPlan.ID).Updates(map[string]any{
		"valid_from": bucket.Add(-5 * time.Second), "valid_until": switchedAt,
	}).Error)
	newPlan := storage.HealthProbePlan{
		Name: "后续计划", Enabled: true, ProbeOnly: true,
		UpstreamChannelID: 7, UpstreamKeyID: 404,
		Model: "probe-model", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}
	require.NoError(t, db.Create(&newPlan).Error)
	require.NoError(t, db.Create(&storage.HealthProbeKeyAssignment{ProbeKeyID: keys[0].ID, PlanID: newPlan.ID, ValidFrom: switchedAt}).Error)
	upstream := &fakeProbeUsageUpstream{results: map[int64]*connector.MarginUsageResult{
		404: {QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
			{RemoteID: 9201, CreatedAt: bucket, Quota: 10},
			{RemoteID: 9202, CreatedAt: bucket.Add(800 * time.Millisecond), Quota: 20},
			{RemoteID: 9203, CreatedAt: bucket.Add(time.Second), Quota: 30},
		}},
	}}
	service := NewService(repo, nil, upstream, nil)
	require.NoError(t, service.CollectProbeUsage(context.Background()))
	rows, err := repo.ProbeUsageRecords(bucket.Add(-time.Second), bucket.Add(2*time.Second))
	require.NoError(t, err)
	require.Len(t, rows, 3)
	assert.Nil(t, rows[0].ProbePlanID, "the whole-second bill overlaps two plans and must remain unallocated")
	for _, row := range rows[1:] {
		require.NotNil(t, row.ProbePlanID)
		assert.Equal(t, newPlan.ID, *row.ProbePlanID)
	}
}

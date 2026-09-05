package health

import (
	"encoding/json"
	"math"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

// Preserve the original implementation as an equivalence and benchmark reference.
func buildTrendLegacyReference(rows []storage.HealthObservation, start, end time.Time) []TrendPoint {
	interval := 5 * time.Minute
	duration := end.Sub(start)
	switch {
	case duration > 7*24*time.Hour:
		interval = 6 * time.Hour
	case duration > 24*time.Hour:
		interval = time.Hour
	case duration > 6*time.Hour:
		interval = 30 * time.Minute
	case duration > time.Hour:
		interval = 15 * time.Minute
	}
	buckets := make(map[time.Time][]storage.HealthObservation)
	for _, row := range rows {
		bucket := row.StartedAt.Truncate(interval)
		buckets[bucket] = append(buckets[bucket], row)
	}
	keys := make([]time.Time, 0, len(buckets))
	for key := range buckets {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Before(keys[j]) })
	out := make([]TrendPoint, 0, len(keys))
	for _, key := range keys {
		metrics := summarizeRelevant(buckets[key])
		out = append(out, TrendPoint{
			Time: key, Availability: metrics.Availability, TTFTP95MS: metrics.TTFTP95MS,
			OutputTPSP50: metrics.OutputTPSP50, RequestCount: metrics.RequestCount,
		})
	}
	return out
}

func trendPerformanceRows(count int, start time.Time) []storage.HealthObservation {
	rows := make([]storage.HealthObservation, count)
	for i := range rows {
		ttft, latency, tokens := int64((i*7919)%3000), int64((i*3571)%30000), int64(i%1000)
		tps := float64((i*97)%2000) / 10
		rows[i] = storage.HealthObservation{
			StartedAt: start.Add(time.Duration((i*7919)%86400) * time.Second),
			Success:   i%7 != 0, Source: "downstream",
			FirstTokenMS: &ttft, TotalLatencyMS: &latency, OutputTPS: &tps,
			PromptTokens: &tokens, CompletionTokens: &tokens, CacheTokens: &tokens,
		}
		if i%3 == 0 {
			rows[i].FirstTokenMS = nil
		}
		if i%5 == 0 {
			rows[i].OutputTPS = nil
		}
	}
	return rows
}

func TestBuildTrendLegacyEquivalence(t *testing.T) {
	start := time.Date(2025, 1, 2, 3, 7, 11, 0, time.FixedZone("offset", 19800))
	rows := trendPerformanceRows(100000, start)
	before := append([]storage.HealthObservation(nil), rows...)
	for _, duration := range []time.Duration{-time.Hour, 0, time.Hour, time.Hour + 1, 6 * time.Hour, 6*time.Hour + 1, 24 * time.Hour, 24*time.Hour + 1, 7 * 24 * time.Hour, 7*24*time.Hour + 1} {
		t.Run(duration.String(), func(t *testing.T) {
			end := start.Add(duration)
			got, want := buildTrend(rows, start, end), buildTrendLegacyReference(rows, start, end)
			if !reflect.DeepEqual(got, want) {
				t.Fatal("trend differs from legacy reference")
			}
		})
	}
	if !reflect.DeepEqual(rows, before) {
		t.Fatal("input observations mutated")
	}
	for _, input := range [][]storage.HealthObservation{nil, {}, {{StartedAt: start}}, {{StartedAt: start.Add(-time.Hour), Success: true}, {StartedAt: start.Add(2 * time.Hour)}}} {
		if got, want := buildTrend(input, start, start.Add(time.Hour)), buildTrendLegacyReference(input, start, start.Add(time.Hour)); !reflect.DeepEqual(got, want) {
			t.Fatalf("empty/sparse trend differs: got %+v want %+v", got, want)
		}
	}
}

func TestBuildTrendNearestRank(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := make([]storage.HealthObservation, 20)
	for i := range rows {
		value, tps := int64(20-i), float64(20-i)
		rows[i] = storage.HealthObservation{StartedAt: start, Success: i%2 == 0, FirstTokenMS: &value, OutputTPS: &tps}
	}
	got := buildTrend(rows, start, start.Add(time.Hour))
	if len(got) != 1 || got[0].RequestCount != 20 || got[0].Availability == nil || *got[0].Availability != 0.5 || got[0].TTFTP95MS == nil || *got[0].TTFTP95MS != 19 || got[0].OutputTPSP50 == nil || *got[0].OutputTPSP50 != 10 {
		t.Fatalf("unexpected nearest-rank result: %+v", got)
	}
}

func TestBuildTrendNonFiniteEquivalence(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, values := range [][]float64{
		{math.NaN()}, {math.Inf(1)}, {math.Inf(-1)},
		{math.Inf(1), 3, math.NaN(), math.Inf(-1), 1},
		{math.NaN(), math.NaN(), 1},
	} {
		rows := make([]storage.HealthObservation, len(values)+1)
		for i := range rows {
			rows[i].StartedAt = start
			if i < len(values) {
				rows[i].OutputTPS = &values[i]
			}
		}
		got, want := buildTrend(rows, start, start.Add(time.Hour)), buildTrendLegacyReference(rows, start, start.Add(time.Hour))
		if len(got) != 1 || len(want) != 1 || got[0].OutputTPSP50 == nil || want[0].OutputTPSP50 == nil {
			t.Fatal("missing non-finite percentile")
		}
		a, b := *got[0].OutputTPSP50, *want[0].OutputTPSP50
		if a != b && !(math.IsNaN(a) && math.IsNaN(b)) {
			t.Fatalf("non-finite percentile differs: %v != %v", a, b)
		}
		// encoding/json rejects NaN and infinities; preserve that existing behavior.
		if math.IsNaN(a) || math.IsInf(a, 0) {
			if _, err := json.Marshal(got); err == nil {
				t.Fatal("expected JSON to reject non-finite percentile")
			}
		}
		got[0].OutputTPSP50, want[0].OutputTPSP50 = nil, nil
		if !reflect.DeepEqual(got, want) {
			t.Fatal("other trend fields differ")
		}
	}
}

func TestBuildTrendExactBucketBoundaries(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []storage.HealthObservation{
		{StartedAt: start.Add(5*time.Minute + 1)},
		{StartedAt: start.Add(-1)},
		{StartedAt: start.Add(5*time.Minute - 1)},
		{StartedAt: start.Add(5 * time.Minute)},
		{StartedAt: start},
	}
	got := buildTrend(rows, start, start.Add(time.Hour))
	want := buildTrendLegacyReference(rows, start, start.Add(time.Hour))
	if !reflect.DeepEqual(got, want) || len(got) != 3 {
		t.Fatal("boundary buckets differ")
	}
	for i, count := range []int{1, 2, 2} {
		if got[i].Time != start.Add(time.Duration(i-1)*5*time.Minute) || got[i].RequestCount != count || got[i].TTFTP95MS != nil || got[i].OutputTPSP50 != nil {
			t.Fatalf("unexpected boundary bucket: %+v", got[i])
		}
	}
}

func TestOverviewEmptySummaryNilAvailability(t *testing.T) {
	repo := openBackfillTestRepo(t)
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	got, err := NewService(repo, nil, nil, nil).Overview(start, start.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	legacy := summarizeRelevant(nil)
	if got.Summary.RequestCount != legacy.RequestCount || got.Summary.Availability != nil {
		t.Fatalf("empty summary lost nil semantics: %+v", got.Summary)
	}
	if got.TotalAvailabilityTrend == nil || len(got.TotalAvailabilityTrend) != 0 {
		t.Fatalf("empty trend must remain a non-nil empty slice: %+v", got.TotalAvailabilityTrend)
	}
}

var trendPerformanceSink []TrendPoint

func BenchmarkBuildTrend100K(b *testing.B) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := trendPerformanceRows(100000, start)
	end := start.Add(24 * time.Hour)
	for _, implementation := range []struct {
		name  string
		build func([]storage.HealthObservation, time.Time, time.Time) []TrendPoint
	}{{"Legacy", buildTrendLegacyReference}, {"Current", buildTrend}} {
		b.Run(implementation.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				trendPerformanceSink = implementation.build(rows, start, end)
			}
		})
	}
}

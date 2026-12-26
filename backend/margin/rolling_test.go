package margin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/connector/newapi"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

type rollingLogs struct {
	*fakeDownstream
	windows [][2]time.Time
	failAt  time.Time
}

func (l *rollingLogs) MarginLogs(_ context.Context, start, end time.Time) ([]downstream.MarginLog, error) {
	l.windows = append(l.windows, [2]time.Time{start, end})
	if l.failAt.Equal(start) {
		return nil, errors.New("log feed incomplete")
	}
	return l.logs, nil
}

type rollingUsage struct {
	*fakeUpstream
	scan func(uint, string, time.Time, time.Time, []int64) (map[int64]*connector.MarginUsageResult, error)
}

func (u *rollingUsage) GetMarginUsageByKey(_ context.Context, id uint, version string, start, end time.Time, keys []int64) (map[int64]*connector.MarginUsageResult, error) {
	return u.scan(id, version, start, end, keys)
}

func TestNativeCostOnlyBillsRemainSeparateFromOrdinaryHours(t *testing.T) {
	for _, scenario := range []string{"verified", "media", "mixed_owner", "untrusted_count", "partial_bill", "rotated_account", "no_basis", "early"} {
		t.Run(scenario, func(t *testing.T) {
			f := newSettlementSnapshot(t, true)
			account, err := f.svc.channels.FindByID(2)
			require.NoError(t, err)
			start := time.Now().In(shanghai).Truncate(time.Hour).Add(-6 * time.Hour)
			end := start.Add(2 * time.Hour)
			readThrough := end.Add(storage.MarginAuditLag)
			ordinary, cost := f.down.logs[0], f.down.logs[1]
			ordinary.CreatedAt, ordinary.NativeAuditBasis = start, "standard"
			b := *cost.NativeBinding
			b.DownstreamChannelID = 11
			cost.ChannelID, cost.NativeBinding = 11, &b
			cost.CreatedAt, cost.NativeAuditBasis = start.Add(time.Hour), "verified"
			cost.NativeCostAccountVersion = storage.NativeAccountVersion(account)
			switch scenario {
			case "media":
				cost.NativeBillingBasis = "media_or_mixed"
			case "rotated_account":
				cost.NativeCostAccountVersion = "different"
			case "no_basis":
				cost.NativeAuditBasis = ""
			case "early":
				readThrough = readThrough.Add(-time.Second)
			}
			f.down.logs = []downstream.MarginLog{ordinary, cost}
			f.svc.upstream = &rollingUsage{f.up, func(id uint, version string, from, until time.Time, keys []int64) (map[int64]*connector.MarginUsageResult, error) {
				require.Equal(t, storage.ProbeAccountVersion(account), version)
				require.Equal(t, []int64{20}, keys)
				result := &connector.MarginUsageResult{AuditReady: scenario != "partial_bill", QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
					{CreatedAt: start, Quota: 30}, {CreatedAt: start.Add(time.Hour), Quota: 60},
				}}
				if scenario == "untrusted_count" || scenario == "mixed_owner" {
					result.Records = append(result.Records, result.Records[1])
				}
				return map[int64]*connector.MarginUsageResult{20: result}, nil
			}}
			if scenario == "mixed_owner" {
				other := ordinary
				other.CreatedAt = cost.CreatedAt
				f.down.logs = append(f.down.logs, other)
			}
			require.NoError(t, f.svc.settle(t.Context(), start, end, false, readThrough))
			rows, err := f.svc.Detail("channel", "10", start, end)
			require.NoError(t, err)
			require.NotEmpty(t, rows)
			require.Equal(t, storage.MarginQualityExact, rows[0].Quality)
			require.InDelta(t, .1, rows[0].Cost, 1e-9)
			require.Positive(t, rows[0].ExpectedCost)
			observations, err := f.svc.Detail("channel", "11", start, end)
			require.NoError(t, err)
			require.Len(t, observations, 1)
			row := observations[0]
			require.Equal(t, 3.0, row.Revenue)
			require.Zero(t, row.ExpectedCost)
			require.Zero(t, row.ExpectedRevenue)
			require.False(t, row.CanCalibrateRate())
			require.Nil(t, storage.AggregateMargins(observations).Cost)
			summary, err := f.svc.Summary(t.Context(), start, end)
			require.NoError(t, err)
			require.NotNil(t, summary.Cost)
			if scenario != "verified" && scenario != "media" {
				require.Equal(t, storage.MarginQualityIncomplete, row.Quality)
				require.Zero(t, row.Cost)
				require.Nil(t, row.AuditQuote)
				require.InDelta(t, .1, *summary.Cost, 1e-9)
				return
			}
			require.Equal(t, storage.MarginQualityCostOnly, row.Quality)
			require.InDelta(t, .2, row.Cost, 1e-9)
			require.InDelta(t, .3, *summary.Cost, 1e-9)
			if scenario == "media" {
				require.Equal(t, storage.NativeNonRatioCalculation, row.CalculationVersion)
				require.Nil(t, row.AuditQuote)
			} else {
				require.NotNil(t, row.AuditQuote)
				require.Equal(t, "verified", row.AuditQuote.Basis)
			}
		})
	}
}

func TestNativeCostOnlyReviewRetractsDisprovedReceipts(t *testing.T) {
	for _, scenario := range []string{"extra_charge", "empty_receipt", "late_request", "cross_hour", "mixed_owner"} {
		t.Run(scenario, func(t *testing.T) {
			f := newSettlementSnapshot(t, true)
			account, err := f.svc.channels.FindByID(2)
			require.NoError(t, err)
			start := time.Now().In(shanghai).Truncate(time.Hour).Add(-6 * time.Hour)
			end := start.Add(time.Hour)
			review := end.Add(storage.MarginAuditLag)
			for i := range f.down.logs {
				entry := &f.down.logs[i]
				entry.CreatedAt, entry.NativeAuditBasis = start, "terms"
				entry.NativeCostAccountVersion = storage.NativeAccountVersion(account)
			}
			bill := &connector.MarginUsageResult{AuditReady: true, QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
				{CreatedAt: start, Quota: 30}, {CreatedAt: start, Quota: 60},
			}}
			f.svc.upstream = &rollingUsage{f.up, func(uint, string, time.Time, time.Time, []int64) (map[int64]*connector.MarginUsageResult, error) {
				return map[int64]*connector.MarginUsageResult{20: bill}, nil
			}}
			check := func(through time.Time, valid bool, revenue float64) {
				t.Helper()
				require.NoError(t, f.svc.settle(t.Context(), start, end, false, through))
				rows, err := f.svc.repo.ListFacts(1, start, end)
				require.NoError(t, err)
				require.Len(t, rows, 2)
				require.Equal(t, revenue, rows[0].Revenue+rows[1].Revenue)
				require.Nil(t, storage.AggregateMargins(rows).Cost)
				for _, row := range rows {
					require.False(t, row.CanCalibrateRate())
					require.Zero(t, row.ExpectedCost)
					require.Zero(t, row.ExpectedRevenue)
					if valid {
						require.Equal(t, storage.MarginQualityCostOnly, row.Quality)
						require.NotNil(t, row.AuditQuote)
						require.Positive(t, row.Cost)
					} else {
						require.Equal(t, storage.MarginQualityIncomplete, row.Quality)
						require.Nil(t, row.AuditQuote)
						require.Zero(t, row.Cost)
						require.Zero(t, row.UpstreamQuota)
					}
				}
			}
			check(review, true, 4)
			check(review.Add(-time.Second), true, 4)
			bill.AuditReady = false
			check(review, true, 4)
			bill.AuditReady = true
			revenue := 4.0
			original := bill.Records
			switch scenario {
			case "empty_receipt":
				bill.Records = nil
				bill.AuditReady = false
				check(review, true, 4)
				bill.AuditReady = true
				bill.UnstableRecords = true
				check(review, true, 4)
				bill.UnstableRecords = false
				bill.QuotaPerUnit = 0
				check(review, true, 4)
				bill.QuotaPerUnit = 100
				check(review.Add(-time.Second), true, 4)
			case "extra_charge":
				bill.Records = append(bill.Records, connector.MarginUsageRecord{CreatedAt: start, Quota: 15})
			case "late_request":
				f.down.logs = append(f.down.logs, f.down.logs[0])
				bill.AuditReady = false
				revenue++
			case "cross_hour":
				f.down.logs[0].NativeAuditBasis = ""
				bill.AuditReady = false // local proof alone invalidates the old quote
			case "mixed_owner":
				f.down.logs[0].NativeCostAccountVersion = ""
			}
			check(review, false, revenue)
			bill.AuditReady = false
			check(review, false, revenue)
			if scenario == "empty_receipt" {
				bill.AuditReady = true
				bill.Records = original
				check(review, true, revenue)
			}
			if scenario == "late_request" {
				bill.AuditReady = true
				bill.Records = append(bill.Records, connector.MarginUsageRecord{CreatedAt: start, Quota: 15})
				check(review, true, revenue)
			}
		})
	}
}

func TestHourlyReviewIsolatedAndIdempotent(t *testing.T) {
	f := newSettlementSnapshot(t, true)
	start := time.Now().In(shanghai).Truncate(time.Hour).Add(-6 * time.Hour)
	end := start.Add(3 * time.Hour)
	first := f.down.logs[0]
	first.CreatedAt, first.NativeAuditBasis = start, "terms"
	other := first
	b := *first.NativeBinding
	b.UpstreamKeyID = 21
	other.NativeBinding = &b
	middle := first
	m := b
	m.UpstreamKeyID = 22
	middle.NativeBinding, middle.CreatedAt = &m, start.Add(time.Hour)
	latest := first
	latest.CreatedAt = end.Add(-time.Hour)
	f.down.logs = []downstream.MarginLog{first, other, middle, latest}
	logs := &rollingLogs{fakeDownstream: f.down}
	f.svc.downstream = logs
	round, scans := 0, 0
	f.svc.upstream = &rollingUsage{f.up, func(id uint, version string, from, until time.Time, keys []int64) (map[int64]*connector.MarginUsageResult, error) {
		scans++
		require.Equal(t, uint(2), id)
		require.NotEmpty(t, version)
		require.Equal(t, time.Hour, until.Sub(from))
		bill := func(cost float64) *connector.MarginUsageResult {
			return &connector.MarginUsageResult{AuditReady: true, QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{{CreatedAt: from, Quota: cost}, {CreatedAt: until, Quota: 9000}}}
		}
		if from.Equal(end.Add(-time.Hour)) {
			require.Equal(t, []int64{20}, keys)
			return map[int64]*connector.MarginUsageResult{20: bill(30)}, nil
		}
		require.True(t, from.Equal(start))
		require.ElementsMatch(t, []int64{20, 21}, keys)
		results := map[int64]*connector.MarginUsageResult{20: bill(60), 21: bill(30)}
		switch round {
		case 1:
			delete(results, 20)
			results[21] = bill(90)
		case 2:
			results[20].UnstableRecords = true
			results[20].Records = append(results[20].Records, results[20].Records[0])
			results[21].Records = nil
		case 3:
			return results, errors.New("page failed")
		}
		return results, nil
	}}
	for round = 0; round < 4; round++ {
		require.NoError(t, f.svc.SettleHourly(t.Context(), end))
		require.Equal(t, (round+1)*2, scans)
		require.Empty(t, f.up.calls)
		require.Equal(t, [][2]time.Time{{end.Add(-time.Hour), end}, {start, end}}, logs.windows[2*round:])
		rows, err := f.svc.repo.ListFacts(1, start, end)
		require.NoError(t, err)
		require.Len(t, rows, 3)
		for _, row := range rows {
			require.Equal(t, 1.0, row.Revenue)
			require.Equal(t, storage.MarginQualityExact, row.Quality)
			if row.BucketStart.Equal(latest.CreatedAt) {
				require.Nil(t, row.AuditQuote)
				continue
			}
			require.True(t, row.BucketStart.Equal(start))
			require.NotNil(t, row.AuditQuote)
			require.Equal(t, 1, row.AuditQuote.Charges)
			want := .2
			if row.UpstreamKeyID == 21 {
				want = .1
				if round > 0 {
					want = .3
				}
			}
			require.InDelta(t, want, row.Cost, 1e-10)
		}
	}
	// A local reread failure cannot roll back a successful fresh hour.
	logs.failAt = start
	f.down.logs[3].Quota = 200
	require.ErrorContains(t, f.svc.SettleHourly(t.Context(), end), "log feed incomplete")
	rows, err := f.svc.repo.ListFacts(1, start, end)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, 2.0, rows[2].Revenue)
	require.NotNil(t, rows[0].AuditQuote)
}

func TestHourlyStandaloneKeepsOriginalWindow(t *testing.T) {
	f := newSettlementSnapshot(t, false)
	logs := &rollingLogs{fakeDownstream: f.down}
	f.svc.downstream = logs
	end := f.start.Add(time.Hour)
	require.NoError(t, f.svc.SettleHourly(t.Context(), end))
	require.Equal(t, [][2]time.Time{{f.start, end}}, logs.windows)
	require.Equal(t, []int64{20}, f.up.calls)
}

func TestHourlyReviewRejectsFallbackSupplierUnit(t *testing.T) {
	f := newSettlementSnapshot(t, true)
	start := time.Now().In(shanghai).Truncate(time.Hour).Add(-6 * time.Hour)
	end := start.Add(3 * time.Hour)
	f.down.logs = f.down.logs[:1]
	entry := &f.down.logs[0]
	entry.CreatedAt, entry.NativeAuditBasis = start, "terms"
	entry.NativeRechargeMultiplier = nil
	status := []string{`{"quota_per_unit":1000000}`, `{}`, `{"quota_per_unit":null}`, `{"quota_per_unit":0}`, `{"quota_per_unit":-1}`}
	var attempt, pages atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/status":
			fmt.Fprintf(w, `{"success":true,"data":%s}`, status[attempt.Load()])
		case "/api/log/self":
			pages.Add(1)
			fmt.Fprintf(w, `{"success":true,"data":{"total":1,"items":[{"token_id":20,"request_id":"a","created_at":%d,"quota":1000000}]}}`, start.Unix())
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	f.svc.upstream = &rollingUsage{f.up, func(_ uint, _ string, from, until time.Time, keys []int64) (map[int64]*connector.MarginUsageResult, error) {
		return newapi.New().GetMarginUsageByKey(t.Context(), &connector.Channel{SiteURL: srv.URL}, nil, from, until, keys)
	}}
	for i := range status {
		attempt.Store(int32(i))
		require.NoError(t, f.svc.SettleHourly(t.Context(), end))
		rows, err := f.svc.repo.ListFacts(1, start, end)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, 1.0, rows[0].Cost)
		require.Equal(t, storage.MarginQualityExact, rows[0].Quality)
		require.NotNil(t, rows[0].AuditQuote)
		require.EqualValues(t, 1, pages.Load())
	}
}

func TestNativeBillProtectionAcrossOverlappingWindows(t *testing.T) {
	f := newSettlementSnapshot(t, true)
	start := time.Now().In(shanghai).Truncate(time.Hour).Add(-6 * time.Hour)
	end := start.Add(3 * time.Hour)
	for i := range f.down.logs {
		f.down.logs[i].CreatedAt = start
		f.down.logs[i].NativeAuditBasis = "terms"
	}
	f.up.result = &connector.MarginUsageResult{AuditReady: true, QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{{CreatedAt: start, Quota: 60}, {CreatedAt: start, Quota: 30}}}
	require.NoError(t, f.svc.Settle(t.Context(), start, end, false))
	check := func() {
		t.Helper()
		rows, err := f.svc.repo.ListFacts(1, start, end)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.InDelta(t, .3, rows[0].Cost+rows[1].Cost, 1e-10)
		require.Equal(t, 4.0, rows[0].Revenue+rows[1].Revenue)
		for _, row := range rows {
			require.NotNil(t, row.AuditQuote)
			require.Equal(t, 2, row.AuditQuote.Charges)
		}
	}
	check()
	require.NoError(t, f.svc.Settle(t.Context(), start, start.Add(time.Hour), false))
	check()
	f.up.result.Records = f.up.result.Records[:1]
	require.NoError(t, f.svc.Settle(t.Context(), start, end, false))
	check()
	f.down.logs[1].NativeBinding = nil
	require.NoError(t, f.svc.Settle(t.Context(), start, end, false))
	check()
	f.down.logs = nil
	require.NoError(t, f.svc.Settle(t.Context(), start, end, false))
	check()
}

func TestReviewRequiresComparableEvidenceToReduceInitialBill(t *testing.T) {
	f := newSettlementSnapshot(t, true)
	start := time.Now().In(shanghai).Truncate(time.Hour).Add(-6 * time.Hour)
	end := start.Add(3 * time.Hour)
	for i := range f.down.logs {
		f.down.logs[i].CreatedAt = start
		f.down.logs[i].NativeAuditBasis = "terms"
	}
	bill := &connector.MarginUsageResult{AuditReady: true, QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{{CreatedAt: start, Quota: 60}, {CreatedAt: start, Quota: 30}}}
	f.up.result = bill
	check := func(cost float64, audited bool) {
		t.Helper()
		rows, err := f.svc.repo.ListFacts(1, start, end)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.InDelta(t, cost, rows[0].Cost+rows[1].Cost, 1e-10)
		for _, row := range rows {
			require.Equal(t, audited, row.AuditQuote != nil)
		}
	}
	require.NoError(t, f.svc.SettleHourly(t.Context(), start.Add(time.Hour)))
	check(.3, false)
	bill.Records = bill.Records[:1]
	require.NoError(t, f.svc.SettleHourly(t.Context(), end))
	check(.3, false)
	bill.Records = append(bill.Records, connector.MarginUsageRecord{CreatedAt: start, Quota: 15})
	require.NoError(t, f.svc.SettleHourly(t.Context(), end))
	check(.25, true)
	// A late cross-hour request makes the original comparison unsafe.
	f.down.logs[0].NativeAuditBasis = ""
	require.NoError(t, f.svc.SettleHourly(t.Context(), end))
	check(.25, false)
}

package strategy

import (
	"encoding/json"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func auditFixture(actual ...float64) (time.Time, routeComparison, []storage.MarginFact) {
	now := time.Date(2026, 7, 18, 12, 0, 0, 0, time.UTC)
	_, s := pairFixture(.1, .13)
	s.now = now
	ch := &s.channels[0]
	ch.NativeBinding = true
	ch.Binding.DownstreamID, ch.Binding.UpstreamKeyID = 1, 12345678
	until := now.Add(10 * time.Minute)
	a := storage.NativeKeyAssociation{ID: 501, DownstreamID: 1, ChannelID: 1, UpstreamChannelID: 1, UpstreamKeyID: 12345678, GroupName: "up", Ratio: .1,
		Active: true, Reason: "matched", Epoch: "version", Fingerprint: "not-public", CredentialVersion: "private-version", ValidFrom: now.Add(-20 * time.Minute), ValidUntil: &until}
	ch.NativeAssociations = []storage.NativeKeyAssociation{a}
	s.candidates[0].channel = *ch
	var facts []storage.MarginFact
	for i, cost := range actual {
		start := now.Add(-time.Duration(2+len(actual)-i) * time.Hour)
		q := &storage.MarginAuditQuote{Basis: a.AuditBasis(), Dimensions: 1, Requests: 2, Charges: 2, Expected: 1}
		facts = append(facts, storage.MarginFact{DownstreamID: 1, DownstreamChannelID: 1, DownstreamGroup: "g", ModelName: "x",
			UpstreamChannelID: 1, UpstreamKeyID: 12345678, BucketStart: start, BucketEnd: start.Add(time.Hour), UpdatedAt: now.Add(-time.Minute),
			Cost: cost, ExpectedCost: 1, Revenue: 2, ExpectedRevenue: 2, SettlementStatus: "settled", Quality: storage.MarginQualityExact,
			CalculationVersion: storage.NativeRatioCalculation, AuditQuote: q})
	}
	return now, s, facts
}

func TestAuditCountsOneBillAcrossGroups(t *testing.T) {
	now, s, f := auditFixture(2)
	channels := map[int64]downstream.RemoteChannel{1: s.channels[0]}
	f[0].AuditQuote.Dimensions = 2
	f[0].AuditQuote.Expected = 2
	f[0].Revenue, f[0].ExpectedRevenue, f[0].Cost = 1, 1, .2
	f = append(f, f[0])
	f[1].Revenue, f[1].ExpectedRevenue, f[1].Cost = 9, 9, 1.8
	f[1].DownstreamGroup, f[1].ModelName = "other", "y"
	a := auditCosts(f, channels, now)[1]
	require.Equal(t, &costAudit{Checked: 1, Expected: 2, Actual: 2, Revenue: 10, contract: .1}, a)
	for _, rows := range [][]storage.MarginFact{f[:1], {f[0], f[0]}, append(slices.Clone(f), f[1])} {
		require.Equal(t, &costAudit{Unknown: 1}, auditCosts(rows, channels, now)[1])
	}
	f[1].DownstreamChannelID = 2
	audits := auditCosts(f, channels, now)
	require.Equal(t, 1, audits[1].Unknown)
	require.Equal(t, 1, audits[2].Unknown)
}

func TestAuditAgeQualityCountsAndTails(t *testing.T) {
	now, s, f := auditFixture(1.3, .5, 1.25)
	ch := map[int64]downstream.RemoteChannel{1: s.channels[0]}
	a := auditCosts(f, ch, now)[1]
	require.InDelta(t, .55, a.Excess, 1e-10)
	require.Equal(t, .5, a.Shortfall)
	require.Equal(t, "excess", a.Review)
	require.Zero(t, a.Factor)
	slices.Reverse(f)
	require.Equal(t, a, auditCosts(f, ch, now)[1])
	f[0].AuditQuote.Charges++
	a = auditCosts(f, ch, now)[1]
	require.Equal(t, "request_count_mismatch", a.Review)
	require.Equal(t, 2, a.Checked)
	require.Equal(t, 1, a.CountMismatch)
	require.Equal(t, 1, a.ExtraCharges)
	require.Zero(t, a.MissingCharges)
	require.InDelta(t, .3, a.Excess, 1e-10)
	require.Zero(t, a.Factor)
	f[0].AuditQuote.Charges--
	for _, bad := range []func(*storage.MarginFact){
		func(r *storage.MarginFact) { r.AuditQuote = nil },
		func(r *storage.MarginFact) { r.Quality = storage.MarginQualityEstimated },
		func(r *storage.MarginFact) { r.Quality = storage.MarginQualityBackfilledEstimate },
		func(r *storage.MarginFact) { r.CalculationVersion = storage.NativeNonRatioCalculation },
		func(r *storage.MarginFact) { r.UpdatedAt = r.BucketEnd },
		func(r *storage.MarginFact) { r.UpdatedAt = now.Add(time.Second) },
		func(r *storage.MarginFact) { r.BucketEnd = r.BucketEnd.Add(time.Second) },
		func(r *storage.MarginFact) { r.Cost = 0 },
		func(r *storage.MarginFact) { r.Cost = math.Inf(1) },
		func(r *storage.MarginFact) { r.Cost = math.NaN() },
		func(r *storage.MarginFact) { r.ExpectedRevenue-- },
	} {
		row := f[0]
		bad(&row)
		require.Equal(t, &costAudit{Unknown: 1}, auditCosts([]storage.MarginFact{row}, ch, now)[1])
	}
	f[0].BucketStart = now.Add(-time.Hour)
	f[0].BucketEnd = now
	require.Equal(t, &costAudit{Pending: 1}, auditCosts(f[:1], ch, now)[1])
}

func TestAuditContractRevisionsAndRecovery(t *testing.T) {
	now, s, f := auditFixture(1.25, 1.25, 1.25, 1.25)
	for _, change := range []string{"refresh", "credential", "price", "recharge", "key", "expired", "manual", "multiple", "epoch"} {
		t.Run(change, func(t *testing.T) {
			ch := s.channels[0]
			b := *ch.Binding
			ch.Binding = &b
			a := ch.NativeAssociations[0]
			ch.NativeAssociations = []storage.NativeKeyAssociation{a}
			switch change {
			case "refresh":
				a.ID++
				a.SourceVersion = "new"
				a.ValidFrom = now
			case "credential":
				a.Fingerprint = "new"
			case "price":
				a.Ratio = .2
				b.UpstreamRatio = .2
			case "recharge":
				m := 2.0
				a.RechargeMultiplier = &m
			case "key":
				a.UpstreamKeyID++
				b.UpstreamKeyID++
			case "expired":
				a.ValidUntil = &now
			case "manual":
				b.UpstreamRatioOverride = &a.Ratio
			case "multiple":
				ch.NativeAssociations = append(ch.NativeAssociations, a)
			case "epoch":
				a.Epoch = "new"
			}
			ch.NativeAssociations[0] = a
			result := auditCosts(f, map[int64]downstream.RemoteChannel{1: ch}, now)[1]
			require.Equal(t, 4, result.Checked)
			require.Equal(t, 1., result.Excess)
			if change == "refresh" {
				require.Equal(t, 1.25, result.Factor)
				require.Equal(t, "repeated_excess", result.Review)
			} else {
				require.Empty(t, result.Review)
				require.Zero(t, result.Factor)
			}
		})
	}
	for _, costs := range [][]float64{{1.25, 1.25, 1.25, 1.25, 1}, {1.25, 1.25, 1.25, 1.25, .5}, {1.1}, {1.25, 1.25, 1.25, 20}, {1.25, 1, 1.25, 1.25}} {
		_, _, rows := auditFixture(costs...)
		a := auditCosts(rows, map[int64]downstream.RemoteChannel{1: s.channels[0]}, now)[1]
		require.Zero(t, a.Factor)
		if costs[len(costs)-1] <= 1.1 {
			require.Empty(t, a.Review)
		}
	}
}

func TestAuditUnknownIsNotFreeAndRevertedTermsDoNotResurrectRisk(t *testing.T) {
	now, s, f := auditFixture(1.25, 1.25, 1.25, 1.25, 1.25)
	ch := map[int64]downstream.RemoteChannel{1: s.channels[0]}
	f[4].AuditQuote.Basis = "intervening-price"
	a := auditCosts(f, ch, now)[1]
	require.Empty(t, a.Review)
	require.Zero(t, a.Factor)
	require.Equal(t, 5, a.Checked)
	require.Zero(t, a.contract, "bills checked under superseded terms cannot confirm the current price")
	f[4].AuditQuote = nil
	raw, err := json.Marshal(auditCosts(f[4:], ch, now))
	require.NoError(t, err)
	require.NotContains(t, string(raw), "billed_cost")
	require.Contains(t, string(raw), `"unknown_hours":1`)
	f[3].AuditQuote.Charges--
	a = auditCosts(f[3:], ch, now)[1]
	require.Equal(t, 1, a.MissingCharges)
	require.Zero(t, a.ExtraCharges)
	require.Equal(t, "request_count_mismatch", a.Review)
}

func TestAuditMaterialityExamples(t *testing.T) {
	for _, tc := range []struct {
		expected, billed float64
		review           string
	}{
		{.08, .10, "excess"}, {2, 2.02, ""},
		{.05, .06, ""}, {1, 1.15, "excess"},
	} {
		a := costAudit{}
		a.observe(auditSample{expected: tc.expected, actual: tc.billed, revenue: 1})
		require.Equal(t, tc.review, a.Review)
		require.Zero(t, a.Factor)
	}
}

func TestAuditJointCostAndPromotionGuard(t *testing.T) {
	now, s, f := auditFixture(1.25, 1.25, 1.25, 1.25)
	in := previewInput()
	ch := map[int64]downstream.RemoteChannel{1: s.channels[0]}
	s.audits = auditCosts(f, ch, now)
	s.candidates[0].modelCostBases["x"] = .11
	s.candidates[0].costBase = .11
	for _, groupOnly := range []bool{true, false} {
		s.policy.IgnoreChannelModels = groupOnly
		j := s.search(in)
		require.NotNil(t, j.Choice)
		require.Equal(t, 1, j.Restricted)
		require.LessOrEqual(t, j.Choice.Share[1], .5001+1e-12)
		lo := j.Choice.Share[0]
		require.InDelta(t, .125*lo+.13*(1-lo), j.Choice.Normal, 1e-10)
	}
	s.audits = auditCosts(f[:1], ch, now)
	s.channels[0].Priority--
	j := s.search(in)
	require.Equal(t, "billing_review", j.Reason)
	require.Nil(t, j.Choice)
	s.audits = nil
	j = s.search(in)
	require.NotNil(t, j.Choice)
	require.InDelta(t, .1*j.Choice.Share[0]+.13*(1-j.Choice.Share[0]), j.Choice.Normal, 1e-10)
}

func TestAuditOnlyEntersShadowSummary(t *testing.T) {
	now, s, f := auditFixture(1.25, 1.25, 1.25, 1.25)
	second := &s.channels[1]
	second.NativeBinding = true
	second.Binding.DownstreamID, second.Binding.UpstreamKeyID = 1, 2
	a := s.channels[0].NativeAssociations[0]
	a.ChannelID, a.UpstreamChannelID, a.UpstreamKeyID, a.Ratio, a.Fingerprint = 2, 2, 2, .13, "other"
	second.NativeAssociations = []storage.NativeKeyAssociation{a}
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	svc := &Service{repo: repo}
	state := &downstream.ControlState{Hash: "test", GroupRatios: map[string]float64{"g": .20}, Channels: s.channels}
	p := s.policy
	p.IgnoreChannelModels = true
	require.Equal(t, "high", p.AutoMinCostConfidence)
	plan, actions, scenarios, err := svc.buildPlan(p, state, f, nil, s.signals, healthSummary{used: true}, "test", now)
	require.NoError(t, err)
	require.Contains(t, plan.SummaryJSON, "cost_audit")
	require.Contains(t, plan.SummaryJSON, "repeated_excess")
	var payload struct {
		Shadow struct {
			Audit  costAudits          `json:"cost_audit"`
			Groups map[int]shadowGroup `json:"groups"`
		} `json:"shadow_v2"`
	}
	require.NoError(t, json.Unmarshal([]byte(plan.SummaryJSON), &payload))
	require.Equal(t, 1.25, payload.Shadow.Audit[1].Factor)
	j := payload.Shadow.Groups[0].Joint
	require.NotNil(t, j)
	require.NotNil(t, j.Choice)
	require.NotNil(t, j.CurrentStress)
	require.Equal(t, 1, j.Restricted)
	require.Equal(t, 2, j.ContractOnly)
	summary, _ := json.Marshal(decodeMap(plan.SummaryJSON)["shadow_v2"])
	for _, private := range []string{"12345678", "not-public", "private-version", f[0].AuditQuote.Basis} {
		require.NotContains(t, string(summary), private)
	}
	for i := range f {
		f[i].AuditQuote = nil
	}
	old, oldActions, oldScenarios, err := svc.buildPlan(p, state, f, nil, s.signals, healthSummary{used: true}, "test", now)
	require.NoError(t, err)
	require.Equal(t, oldActions, actions)
	require.Equal(t, oldScenarios, scenarios)
	require.Equal(t, old.InputDigest, plan.InputDigest)
	require.Equal(t, old.PlanDigest, plan.PlanDigest)
	require.NotContains(t, old.SummaryJSON, "repeated_excess")
	require.False(t, strings.Contains(plan.BlockedReason, "audit"))
}

func TestAuditDoesNotDisplaceExistingPreview(t *testing.T) {
	base := "{\"groups\":[{\"group\":\"g\"}]}"
	summary := map[string]any{"groups": []map[string]any{{"group": "g"}}}
	in := previewInput()
	groups := map[string]*shadowGroup{"g": {Input: &in}}
	previous := appendShadow(base, summary, groups, nil, 32768)
	audits := costAudits{1: {Checked: 12, Expected: 12, Actual: 15, Review: "excess"}}
	require.Equal(t, previous, appendShadow(base, summary, groups, nil, len(previous)-len(base), audits))
}

func TestAuditSkipSameAccountBeforeBudget(t *testing.T) {
	costs := make([]float64, 22)
	for i := range costs {
		costs[i] = .1
	}
	in, s := pairFixture(costs...)
	for i := 0; i < 21; i++ {
		s.channels[i].Binding.UpstreamChannelID = 1
	}
	j := s.search(in)
	require.True(t, j.Complete)
	require.Equal(t, 21, j.Checked)
	require.NotNil(t, j.Choice)
	require.Contains(t, j.Choice.Channels, int64(22))
}

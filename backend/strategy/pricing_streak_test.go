package strategy

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type streakPriceChange struct {
	before float64
	after  float64
	manual bool
}

// Changes are chronological. Use persisted successful actions so the tests
// exercise the same history selection and automatic eligibility as a plan.
func seedStreakPriceHistory(t *testing.T, changes []streakPriceChange, now time.Time) *Service {
	t.Helper()
	times := make([]time.Time, len(changes))
	for i := range changes {
		times[i] = now.Add(-time.Duration(len(changes)-i) * time.Hour)
	}
	return seedStreakPriceHistoryAt(t, changes, times)
}

// seedStreakPriceHistoryAt persists chronological changes at explicit times.
func seedStreakPriceHistoryAt(t *testing.T, changes []streakPriceChange, times []time.Time) *Service {
	t.Helper()
	require.Len(t, times, len(changes))
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	for i, change := range changes {
		at := times[i]
		plan := &storage.RecommendationPlan{
			PolicyID: 1, Status: "applied", Trigger: "test", PlannerVersion: plannerVersion,
			ObservationAt: at.Add(-time.Minute), ValidUntil: at.Add(time.Hour),
			BaseStateHash: "state", InputDigest: fmt.Sprintf("streak-input-%d", i),
			PlanDigest: fmt.Sprintf("streak-plan-%d", i), Confidence: "high", SummaryJSON: "{}",
		}
		actions := []storage.RecommendationAction{{
			Sequence: 1, ActionType: "set_group_ratio", Status: "pending", ScopeType: "group", ScopeID: "Plus",
			BeforeJSON: fmt.Sprintf(`{"ratio":%.17g}`, change.before),
			AfterJSON:  fmt.Sprintf(`{"ratio":%.17g}`, change.after), ImpactJSON: "{}",
			AutoEligible: !change.manual,
		}}
		actor := "test-auto"
		if change.manual {
			actor = "test-manual"
			actions[0].ConfirmedAt = &at
			actions[0].ConfirmedBy = actor
		}
		require.NoError(t, repo.CreatePlan(plan, actions, nil))
		run := &storage.StrategyExecutionRun{PlanID: plan.ID, Status: "applied", StartedAt: at, FinishedAt: &at}
		require.NoError(t, repo.CreateRun(run))
		require.NoError(t, repo.UpdateActionExecution(actions[0].ID, "applied", actor, &run.ID, &at))
	}
	return &Service{repo: repo}
}

func TestRatioAutomationStreakPriceContinuity(t *testing.T) {
	now := time.Date(2026, time.November, 12, 22, 0, 0, 0, time.UTC)
	lowers := []streakPriceChange{{0.30, 0.25, false}, {0.25, 0.20, false}, {0.20, 0.15, false}}
	raises := []streakPriceChange{{0.10, 0.15, false}, {0.15, 0.20, false}, {0.20, 0.25, false}}
	tests := []struct {
		name      string
		direction string
		current   float64
		history   []streakPriceChange
		wantCount int
	}{
		{"three continuous lowers", "lower", 0.15, lowers, 3},
		{"external raise after lowers", "lower", 0.17, lowers, 0},
		{"external lower preserves lower count", "lower", 0.14, lowers, 3},
		{"adjacent external raise ends older lower streak", "lower", 0.15, []streakPriceChange{{0.30, 0.25, false}, {0.25, 0.20, false}, {0.22, 0.15, false}}, 1},
		{"adjacent external lower preserves lower count", "lower", 0.15, []streakPriceChange{{0.30, 0.25, false}, {0.25, 0.20, false}, {0.18, 0.15, false}}, 3},
		{"three continuous raises", "raise", 0.25, raises, 3},
		{"external lower after raises", "raise", 0.23, raises, 0},
		{"external raise preserves raise count", "raise", 0.27, raises, 3},
		{"adjacent external lower ends older raise streak", "raise", 0.25, []streakPriceChange{{0.10, 0.15, false}, {0.15, 0.20, false}, {0.18, 0.25, false}}, 1},
		{"adjacent external raise preserves raise count", "raise", 0.25, []streakPriceChange{{0.10, 0.15, false}, {0.15, 0.20, false}, {0.22, 0.25, false}}, 3},
		{"manual lower is counted", "lower", 0.15, []streakPriceChange{{0.30, 0.25, false}, {0.25, 0.20, false}, {0.20, 0.15, true}}, 3},
		{"recorded reversal ends lower streak", "lower", 0.25, []streakPriceChange{{0.30, 0.20, false}, {0.20, 0.25, true}}, 0},
		{"current floating point noise is not reversal", "lower", math.Nextafter(0.15, 1), lowers, 3},
		{"adjacent floating point noise is not reversal", "lower", 0.15, []streakPriceChange{{0.30, 0.25, false}, {0.25, 0.20, false}, {math.Nextafter(0.20, 1), 0.15, false}}, 3},
		{"real sub-cent movement is reversal", "lower", 0.150001, lowers, 0},
		{"missing history", "lower", 0.17, nil, 0},
		// Sanitized production sequence: three automatic lowers on Nov 6,
		// followed by a manually confirmed lower on Nov 7. External rises
		// between them and after the final 0.15 must not be ignored.
		{"production Plus current ratio", "lower", 0.17, []streakPriceChange{{0.17, 0.13, false}, {0.17, 0.13, false}, {0.14, 0.11, false}, {0.20, 0.15, true}}, 0},
		{"production Plus before latest external rise", "lower", 0.15, []streakPriceChange{{0.17, 0.13, false}, {0.17, 0.13, false}, {0.14, 0.11, false}, {0.20, 0.15, true}}, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := seedStreakPriceHistory(t, tc.history, now)
			proposed := tc.current * 0.95
			if tc.direction == "raise" {
				proposed = tc.current * 1.05
			}
			control := storage.EffectiveStrategyPriceControl{MaxConsecutiveLowers: 3, MaxConsecutiveRaises: 3}
			assessment := svc.assessRatioAutomation("Plus", tc.direction, tc.current, proposed, storage.MarginAggregate{}, control, false, now)
			assert.Equal(t, tc.wantCount, assessment.consecutiveDirectionCount)
			assert.Equal(t, tc.wantCount < 3, assessment.eligible)
			if tc.wantCount >= 3 {
				assert.Contains(t, strings.Join(assessment.reasons, ";"), "连续")
			} else {
				assert.Empty(t, assessment.reasons)
			}
		})
	}
}

func TestRatioAutomationStreakReversalPreservesOtherGates(t *testing.T) {
	now := time.Date(2026, time.November, 12, 22, 0, 0, 0, time.UTC)
	svc := seedStreakPriceHistory(t, []streakPriceChange{{0.30, 0.25, false}, {0.25, 0.20, false}, {0.20, 0.15, false}}, now)
	control := storage.EffectiveStrategyPriceControl{
		MaxConsecutiveLowers: 3, LowerCooldownMinutes: 120, DailyMaxLowerPct: 0.1,
		MinRevenue: 10, LowerMinCoverage: 0.8, LowerConfirmations: 2, LowerStableWindowMinutes: 10,
	}
	assessment := svc.assessRatioAutomation("Plus", "lower", 0.17, 0.13, storage.MarginAggregate{}, control, false, now)
	assert.Zero(t, assessment.consecutiveDirectionCount)
	assert.False(t, assessment.eligible)
	assert.InDelta(t, 1.0/6+0.2+0.25, assessment.dailyDirectionPct, 1e-12)
	joined := strings.Join(assessment.reasons, ";")
	for _, reason := range []string{"最低有效收入", "成本覆盖率", "降价冷却", "累计降幅", "确认"} {
		assert.Contains(t, joined, reason)
	}
	assert.NotContains(t, joined, "连续降价次数")

	// A later external lower ends the raise streak, but does not remove the
	// previously observed lower's anti-reversal lock.
	svc = seedStreakPriceHistory(t, []streakPriceChange{{0.30, 0.20, false}, {0.20, 0.25, false}}, now)
	control = storage.EffectiveStrategyPriceControl{MaxConsecutiveRaises: 1, LowerToRaiseLockMinutes: 180, DailyMaxRaisePct: 0.1}
	assessment = svc.assessRatioAutomation("Plus", "raise", 0.23, 0.24, storage.MarginAggregate{}, control, false, now)
	assert.Zero(t, assessment.consecutiveDirectionCount)
	assert.False(t, assessment.eligible)
	joined = strings.Join(assessment.reasons, ";")
	assert.Contains(t, joined, "反向涨价锁定")
	assert.Contains(t, joined, "累计涨幅")
}

func TestRatioAutomationStreakTimeReset(t *testing.T) {
	now := time.Date(2026, time.November, 19, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	lowers := []streakPriceChange{{0.30, 0.25, false}, {0.25, 0.20, false}, {0.20, 0.15, false}}
	raises := []streakPriceChange{{0.10, 0.15, false}, {0.15, 0.20, false}, {0.20, 0.25, false}}
	tests := []struct {
		name      string
		direction string
		current   float64
		reset     int
		history   []streakPriceChange
		times     []time.Time
		wantCount int
	}{
		{"recent lowers still block", "lower", 0.15, 1440, lowers, []time.Time{ago(3 * time.Hour), ago(2 * time.Hour), ago(time.Hour)}, 3},
		{"just inside reset window", "lower", 0.15, 1440, lowers, []time.Time{ago(26 * time.Hour), ago(25 * time.Hour), ago(24*time.Hour - time.Minute)}, 3},
		{"last lower exactly reset ago", "lower", 0.15, 1440, lowers, []time.Time{ago(26 * time.Hour), ago(25 * time.Hour), ago(24 * time.Hour)}, 0},
		{"quiet gap inside history ends older streak", "lower", 0.15, 1440, lowers, []time.Time{ago(80 * time.Hour), ago(3 * time.Hour), ago(time.Hour)}, 2},
		{"zero reset keeps legacy count", "lower", 0.15, 0, lowers, []time.Time{ago(100 * time.Hour), ago(99 * time.Hour), ago(98 * time.Hour)}, 3},
		{"raises reset symmetrically", "raise", 0.25, 1440, raises, []time.Time{ago(50 * time.Hour), ago(49 * time.Hour), ago(48 * time.Hour)}, 0},
		{"recent raises still block", "raise", 0.25, 1440, raises, []time.Time{ago(3 * time.Hour), ago(2 * time.Hour), ago(time.Hour)}, 3},
		{"reversal still ends streak inside window", "lower", 0.17, 1440, lowers, []time.Time{ago(3 * time.Hour), ago(2 * time.Hour), ago(time.Hour)}, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := seedStreakPriceHistoryAt(t, tc.history, tc.times)
			proposed := tc.current * 0.95
			if tc.direction == "raise" {
				proposed = tc.current * 1.05
			}
			control := storage.EffectiveStrategyPriceControl{MaxConsecutiveLowers: 3, MaxConsecutiveRaises: 3, ConsecutiveResetMinutes: tc.reset}
			assessment := svc.assessRatioAutomation("Plus", tc.direction, tc.current, proposed, storage.MarginAggregate{}, control, false, now)
			assert.Equal(t, tc.wantCount, assessment.consecutiveDirectionCount)
			assert.Equal(t, tc.wantCount < 3, assessment.eligible)
			if tc.wantCount >= 3 {
				assert.Contains(t, strings.Join(assessment.reasons, ";"), "连续")
			} else {
				assert.Empty(t, assessment.reasons)
			}
		})
	}
}

func TestRatioAutomationStreakTimeResetPreservesOtherGates(t *testing.T) {
	now := time.Date(2026, time.November, 19, 12, 0, 0, 0, time.UTC)
	times := []time.Time{now.Add(-26 * time.Hour), now.Add(-25 * time.Hour), now.Add(-24 * time.Hour)}
	svc := seedStreakPriceHistoryAt(t, []streakPriceChange{{0.30, 0.25, false}, {0.25, 0.20, false}, {0.20, 0.15, false}}, times)
	control := storage.EffectiveStrategyPriceControl{
		MaxConsecutiveLowers: 3, ConsecutiveResetMinutes: 1440, LowerCooldownMinutes: 1500,
	}
	assessment := svc.assessRatioAutomation("Plus", "lower", 0.15, 0.14, storage.MarginAggregate{}, control, false, now)
	assert.Zero(t, assessment.consecutiveDirectionCount)
	assert.False(t, assessment.eligible)
	joined := strings.Join(assessment.reasons, ";")
	assert.Contains(t, joined, "降价冷却")
	assert.NotContains(t, joined, "连续降价次数")
}

func TestPolicyConsecutiveResetMinutesPersistence(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	policy, err := repo.EnsureDefaultPolicy()
	require.NoError(t, err)
	require.Equal(t, 1440, policy.ConsecutiveResetMinutes)
	svc := &Service{repo: repo}

	// Older clients omit the field: the stored value must be kept.
	input := defaultPolicyUpdate(*policy)
	require.Nil(t, input.ConsecutiveResetMinutes)
	updated, err := svc.UpdatePolicy(input)
	require.NoError(t, err)
	assert.Equal(t, 1440, updated.ConsecutiveResetMinutes)

	zero := 0
	input = defaultPolicyUpdate(*updated)
	input.ConsecutiveResetMinutes = &zero
	updated, err = svc.UpdatePolicy(input)
	require.NoError(t, err)
	assert.Equal(t, 0, updated.ConsecutiveResetMinutes)
	reloaded, err := repo.Policy()
	require.NoError(t, err)
	assert.Equal(t, 0, reloaded.ConsecutiveResetMinutes)
	assert.Equal(t, 0, storage.EffectiveStrategyPriceControlForGroup(*reloaded, "Plus").ConsecutiveResetMinutes)

	for _, bad := range []int{-1, 43201} {
		value := bad
		input = defaultPolicyUpdate(*reloaded)
		input.ConsecutiveResetMinutes = &value
		_, err = svc.UpdatePolicy(input)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "重置时间")
	}
}

package strategy

import (
	"math"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
)

// 本文件用**线上真实发生的两次事故**作为回归夹具。数值取自 upstream-ops
// 实例（sjiyun-nat）的 recommendation_plans / recommendation_actions /
// margin_facts，因此这里的断言等价于“重放当时的数据，新逻辑是否还会做
// 出同样的错误决策”。

// TestRegressionPlan12169RejectsTwoRowCostSample 复现 2026-09-11 08:08 的
// 自动降价：Z30-Pro 渠道（申报倍率 0.14）在 24 小时窗口内只有 2 行、
// 同属 1 个小时分桶的观测，偏差系数 0.2143，据此把 Pro 组从 0.17 砍到
// 0.11（-35.3%，自动执行）。
//
// 该小时的偏差系数与整个窗口严重不一致：同一天其余分桶分别落在
// 0.027 / 0.766 / 1.294，最高 6.833——即同一天内摆动约 250 倍。
// 这种量是流量结构（模型级倍率错配）的产物，不是成本水平。
func TestRegressionPlan12169RejectsTwoRowCostSample(t *testing.T) {
	now := time.Date(2026, 9, 11, 8, 8, 39, 0, time.UTC)
	contract := 0.14 // ch19 Z30-Pro 的申报上游倍率

	// 事故当时的真实观测：2 行，同属 06:00–07:00 一个分桶。
	facts := []storage.MarginFact{
		{
			BucketStart: now.Add(-2 * time.Hour), BucketEnd: now.Add(-time.Hour),
			Revenue: 0.502596, Cost: 0.088719, ExpectedRevenue: 0.502596, ExpectedCost: 0.413903,
			Quality: storage.MarginQualityExact, SettlementStatus: "settled",
			UpdatedAt: now.Add(-2 * time.Hour),
		},
		{
			BucketStart: now.Add(-2 * time.Hour), BucketEnd: now.Add(-time.Hour),
			Revenue: 0.137122, Cost: 0.024205, ExpectedRevenue: 0.137122, ExpectedCost: 0.112924,
			Quality: storage.MarginQualityExact, SettlementStatus: "settled",
			UpdatedAt: now.Add(-2 * time.Hour),
		},
	}
	// 先确认夹具确实复现了当时的偏差系数，避免测试因数值抄错而空转。
	stats := collectBucketStats(facts)
	if variance := stats.actual / stats.expected; math.Abs(variance-0.214347) > 1e-5 {
		t.Fatalf("fixture variance = %f, want 0.214347", variance)
	}

	basis, ok := deriveCostBasisAmendment(contract, facts, now)
	if ok {
		t.Fatalf("2 行 / 1 小时的观测不应被接受为成本修正，却得到 %+v", basis)
	}

	// 拒绝修正后必须回落到合同成本，而不是把偏差系数乘上去。
	service := &Service{}
	got, ok := service.channelCostBasisAt(downstream.RemoteChannel{
		ID: 19, Binding: &storage.DownstreamKeyBinding{
			DownstreamChannelID: 19, UpstreamChannelID: 3, UpstreamKeyID: 1,
			UpstreamKeyGroup: "z30", UpstreamRatio: contract,
		},
	}, 0.17, facts, now)
	if !ok {
		t.Fatal("expected a cost basis")
	}
	if got.Source != "contract" {
		t.Fatalf("source = %s, want contract", got.Source)
	}
	if math.Abs(got.Value-contract) > 1e-9 {
		t.Fatalf("cost basis = %f, want contract %f", got.Value, contract)
	}

	// 用事故当时的权重（单一渠道）验证：以合同成本 0.14 计，0.11 的价格
	// 已经跌破 0.10 硬底线，因此价格下界必须拦住它。
	routes := []simulator.Route{{ChannelID: 19, Share: 1, CostBase: contract}}
	floor := simulator.RatioFloor(routes, 0.10, 1)
	if floor <= 0.11 {
		t.Fatalf("cost floor = %f, expected it to block ratio 0.11", floor)
	}
}

// TestRegressionPlan12169RejectsStableBucketsWithLooseDispersion 用事故当时
// **完整**的 24 小时窗口复现同一决策。这个变体比上一个更严格：它满足
// 6 个分桶的最小跨度要求，因此只能靠分散度门禁拦下——正是分散度而非
// 样本量，识别出“这个偏差系数是流量结构的产物”。
//
// 真实观测（ch19 / Pro / Z30-Pro，2026-09-10 09:00 至 09-11 08:00）：
// 各分桶 variance ≈ 1.294274, 0.999999, 0.214347, 0.026915, 0.765762。
// 注意原样本中还有一个 variance = 0 的分桶，现已按“成本未回传”被排除
// （见 collectBucketStats），因此这里用其余 5 个真实分桶复现。
func TestRegressionPlan12169RejectsStableBucketsWithLooseDispersion(t *testing.T) {
	now := time.Date(2026, 9, 11, 8, 8, 39, 0, time.UTC)
	variances := []float64{1.294274, 0.999999, 0.214347, 0.026915, 0.765762}

	facts := make([]storage.MarginFact, 0, len(variances))
	for index, variance := range variances {
		// 分桶从最早到最近排列，每个分桶 1 条观测、收入 10、预期成本 10。
		end := now.Add(-time.Duration(len(variances)-index) * time.Hour)
		facts = append(facts, storage.MarginFact{
			BucketStart: end.Add(-time.Hour), BucketEnd: end,
			Revenue: 10, Cost: 10 * variance, ExpectedRevenue: 10, ExpectedCost: 10,
			Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: end,
		})
	}

	stats := collectBucketStats(facts)
	if stats.samples != len(variances) || len(stats.hours) != len(variances) {
		t.Fatalf("fixture = %d samples / %d buckets, want %d/%d", stats.samples, len(stats.hours), len(variances), len(variances))
	}
	// 等权分桶（每个分桶预期成本相同）时，加权与未加权结果一致。
	got := stats.dispersion()
	if got <= amendLowerMaxDispersion {
		t.Fatalf("fixture mismatch: dispersion %f should exceed the lower gate %f", got, amendLowerMaxDispersion)
	}
	if _, ok := deriveCostBasisAmendment(0.14, facts, now); ok {
		t.Fatal("分桶间剧烈摆动的观测即使满足样本量要求，也不得驱动成本修正")
	}
}

// 2026-09-13 05:06 计划试图把 Pro 组的主渠道切到 gptstore-pro（申报倍率
// 0.16），但压力场景在冻结的当前价 0.17 下算出利润率 0.0588、低于 0.10
// 硬底线，于是路由被 scenario_failed 阻断——同时涨价也被挡住，因为按被
// 低估的成本算，分组利润率看起来高达 0.706，远超调价上边界 0.31，
// raiseEvidence 为假，proposed_ratio 原地不动。
//
// 结果：渠道坏了切不过去，想切也涨不了价，且人工也不许覆盖。
func TestRegressionPlan12972CostFloorBreaksRoutingDeadlock(t *testing.T) {
	// 要切到申报 0.16 的渠道，最低价格由硬底线算术决定。注意下界必须
	// 覆盖最坏压力场景（上游倍率冲击 ×1.05），因此是 0.16×1.05/0.9，
	// 而不是朴素的 0.16/0.9——否则一次上游涨价就会击穿硬底线。
	proposedRoutes := []simulator.Route{{ChannelID: 27, Share: 1, CostBase: 0.16}}
	required := simulator.RatioFloor(proposedRoutes, 0.10, 1)
	wantRequired := 0.16 * simulator.ShockCostMultiplier / 0.9
	if math.Abs(required-wantRequired) > 1e-9 {
		t.Fatalf("required ratio = %f, want %f", required, wantRequired)
	}
	// 当前的 0.17 低于该下限，这正是场景失败的原因。
	if !(required > 0.17) {
		t.Fatalf("fixture mismatch: required %f should exceed current 0.17", required)
	}
	// 把价格抬到下限后，同一组路线必须通过全部压力场景。
	results := simulator.Evaluate(proposedRoutes, required, 0.10, 1)
	for _, result := range results {
		if !result.Passed {
			t.Fatalf("scenario %s still fails at cost floor: margin=%v", result.Code, result.Margin)
		}
	}

	// 死锁的第二半：路由门禁必须允许人工覆盖，否则价格修好了也切不过去。
	authorization := authorizeRoutingTransition(storage.StrategyPolicy{}, routingTransition{
		Groups: []routingGroupTransition{{
			Group: "Pro", ScenariosPassed: false,
			CurrentPrimary: []routingEndpoint{{ID: 19, Name: "Z30-Pro", HealthState: storage.HealthStateDegraded}},
			ProposedPrimary: []routingEndpoint{
				{ID: 27, Name: "gptstore-pro", HealthState: storage.HealthStateHealthy},
			},
		}},
	})
	if authorization.reason != "scenario_failed" {
		t.Fatalf("reason = %s, want scenario_failed", authorization.reason)
	}
	if authorization.autoEligible {
		t.Fatal("scenario failure must not be auto eligible")
	}
	if !authorization.manualOverrideAllowed {
		t.Fatal("渠道故障时的场景失败必须允许人工覆盖，否则死锁不可解")
	}
}

// TestPricingNeverBelowDeclaredCost 复现 2026-09-04 15:12 的降价
// （Pro 0.12 → 0.11）。当时 ai-886-pro 申报倍率 0.12，观测偏差系数
// 0.6579 把它折算成成本 0.0789，于是 0.11 看起来仍有 28.2% 利润率。
//
// 但 0.11 低于所有申报 0.12 渠道的盈亏平衡点，这正是“售价低于成本”
// 这一状态此前的不可表达性——系统里没有任何地方要求价格 ≥ 成本。
func TestPricingNeverBelowDeclaredCost(t *testing.T) {
	// 申报 0.12 的渠道，硬底线 0.10 → 价格必须 ≥ 0.12×1.05/0.9 = 0.14
	// （含上游倍率冲击场景）。
	routes := []simulator.Route{{ChannelID: 87, Share: 1, CostBase: 0.12}}
	floor := simulator.RatioFloor(routes, 0.10, 1)
	wantFloor := 0.12 * simulator.ShockCostMultiplier / 0.9
	if math.Abs(floor-wantFloor) > 1e-9 {
		t.Fatalf("floor = %f, want %f", floor, wantFloor)
	}
	if floor <= 0.11 {
		t.Fatalf("floor %f must block the historical ratio 0.11", floor)
	}

	// 下限必须按最坏压力场景计算，否则一次上游涨价就会击穿硬底线。
	shock := simulator.Evaluate(routes, floor, 0.10, 1)
	for _, result := range shock {
		if !result.Passed {
			t.Fatalf("floor %f does not survive scenario %s (margin=%v)", floor, result.Code, result.Margin)
		}
	}
}

// TestCostFloorRaisePrefersSmallestSufficientStep 验证成本底线修复采用
// 最小足够步长，而不是借机过度涨价。
func TestCostFloorRaisePrefersSmallestSufficientStep(t *testing.T) {
	routes := []simulator.Route{{ChannelID: 1, Share: 1, CostBase: 0.12}}
	floor := ceilToPrecision(simulator.RatioFloor(routes, 0.10, 1), 2)
	if math.Abs(floor-0.14) > 1e-9 {
		t.Fatalf("grid floor = %f, want 0.14 (ceil of 0.1333)", floor)
	}
	ratio, results := costFloorRaise(routes, nil, floor, 2, 0.10, 1)
	if math.Abs(ratio-floor) > 1e-9 {
		t.Fatalf("costFloorRaise = %f, want the smallest sufficient step %f", ratio, floor)
	}
	for _, result := range results {
		if !result.Passed {
			t.Fatalf("scenario %s should pass at the floor", result.Code)
		}
	}
}

// TestTargetUnreachableTakesMinimalStep 复现事故中“目标不可达时选最低价”
// 的方向性缺陷：成本被低估使所有候选都远高于目标利润率，此时“最接近
// 目标”必然等于“取最低价”，形成自动压价棘轮。
// 正确行为是：目标不可达就不要朝边界猛冲，只走最小一步。
func TestTargetUnreachableTakesMinimalStep(t *testing.T) {
	// 成本 0.030（事故中被严重低估的成本基准），目标利润率 0.3。
	// 任何 0.11–0.12 的价格都对应 72%+ 的利润率，目标完全不可达。
	routes := []simulator.Route{{ChannelID: 19, Share: 1, CostBase: 0.03000858565}}
	// raw 提议 0.1191，网格邻居只有 0.12 与 0.11。
	got, results := selectRatioCandidate(0.119148, 0.17, 0.11, 0.20, 2, routes, 0.10, 1, 0.30)
	if len(results) == 0 || results[0].Margin == nil {
		t.Fatal("expected scenario results")
	}
	margin := *results[0].Margin
	if margin < 0.30 {
		t.Fatalf("fixture mismatch: margin %f should be far above target 0.30", margin)
	}
	// 目标不可达时，应取离当前价 0.17 最近的一步（0.12），而不是更低的 0.11。
	if math.Abs(got-0.12) > 1e-9 {
		t.Fatalf("selected ratio = %f, want the minimal step 0.12 (not the lowest 0.11)", got)
	}
}

// TestAmendmentRequiresDirectionAsymmetricEvidence 验证方向不对称：观测比
// 合同便宜（降价方向）要求显著更高的证据门槛，因为降价是永久的、全体
// 用户可见的、且极难收回；而观测比合同贵（涨价方向）是安全方向。
func TestAmendmentRequiresDirectionAsymmetricEvidence(t *testing.T) {
	now := time.Now()
	makeFacts := func(cost, expected float64, buckets int) []storage.MarginFact {
		out := make([]storage.MarginFact, 0, buckets)
		for index := 0; index < buckets; index++ {
			bucket := now.Add(-time.Duration(index+2) * time.Hour).Truncate(time.Hour)
			out = append(out, storage.MarginFact{
				BucketStart: bucket, BucketEnd: bucket.Add(time.Hour),
				Revenue: 10, Cost: cost, ExpectedRevenue: 10, ExpectedCost: expected,
				Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: bucket,
			})
		}
		return out
	}

	// 4 个分桶、variance=0.5（便宜一半）：足以支持涨价方向，但不足以支持
	// 降价方向。
	cheap := makeFacts(5, 10, 4)
	if _, ok := deriveCostBasisAmendment(0.14, cheap, now); ok {
		t.Fatal("降价方向不应在仅 4 个分桶时被接受（可能把一次性便宜永久资本化）")
	}

	// 同样的样本量、variance=2.0（贵一倍）：涨价方向可以接受，但幅度必须
	// 受 amendMaxStepPct 限制。
	expensive := makeFacts(20, 10, 4)
	basis, ok := deriveCostBasisAmendment(0.14, expensive, now)
	if !ok {
		t.Fatal("涨价方向在样本充足时应当被接受")
	}
	if basis.Value > 0.14*(1+amendMaxStepPct)+1e-9 {
		t.Fatalf("amendment %f exceeded step limit", basis.Value)
	}
	if basis.ValidUntil.IsZero() {
		t.Fatal("修正必须带有效期，否则会永久偏离合同成本")
	}
}

// TestContractBasisNeverClaimsUnverifiedHigh 验证“未验证的申报值不得标为
// high”：置信度若被无条件抬高，会顺带放宽 modelCostConfidenceBlock 门禁，
// 让更多自动降价变得可用——正是本次修复要抑制的方向。
func TestContractBasisNeverClaimsUnverifiedHigh(t *testing.T) {
	// 完全没有观测：只能算“已声明未验证”。
	if got := gradeContractBasis(nil); got == "high" {
		t.Fatal("无观测的合同成本不应为 high")
	}
	// 观测与合同明显不符（variance 0.5）：我们拒绝据此改价，但也不能
	// 声称已经确认。
	mismatch := []storage.MarginFact{{
		Revenue: 10, Cost: 5, ExpectedRevenue: 10, ExpectedCost: 10,
		Quality: storage.MarginQualityExact, SettlementStatus: "settled",
	}}
	if got := gradeContractBasis(mismatch); got == "high" {
		t.Fatal("与观测明显不符的合同成本不应为 high")
	}
}

// TestLowerEvidenceGateIsReachableInProduction 防止修复走向另一个极端。
//
// 新增的“证据充分性”门槛如果永远无法满足，就不是更安全，而是把自动降价
// 静默关闭——那同样是一个 bug，只是更隐蔽。这里验证：一份正常的、有 8 个
// 小时稳定历史的证据可以通过门槛。
//
// 同时锁住一个真实踩中的陷阱：门槛曾用 LowerStableWindowMinutes 衡量，
// 而线上每个分组该值都被覆盖为 120 分钟，最多只含 1–2 个小时分桶，永远
// 凑不满 6 小时跨度要求——等于在线上静默关闭自动降价。
// 现在统一用 24 小时窗口（aggregate24）。
func TestLowerEvidenceGateIsReachableInProduction(t *testing.T) {
	now := time.Now()
	facts := make([]storage.MarginFact, 0, 8)
	for offset := 0; offset < 8; offset++ {
		end := now.Add(-time.Duration(offset) * time.Hour)
		facts = append(facts, storage.MarginFact{
			BucketStart: end.Add(-time.Hour), BucketEnd: end,
			Revenue: 100, Cost: 70, ExpectedRevenue: 100, ExpectedCost: 70,
			Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: end,
		})
	}
	stable := storage.AggregateMargins(facts)
	if stable.Samples != 8 || stable.Buckets != 8 {
		t.Fatalf("stable aggregate = %d samples / %d buckets, want 8/8", stable.Samples, stable.Buckets)
	}
	if !lowerEvidenceSufficient(stable) {
		t.Fatalf("正常稳定历史必须能通过降价证据门槛（samples=%d buckets=%d dispersion=%f）", stable.Samples, stable.Buckets, stable.Dispersion)
	}

	// 触发窗口形态（1 个小时分桶）则必须被拒绝：这正是事故形态。
	trigger := storage.AggregateMargins(facts[:1])
	if lowerEvidenceSufficient(trigger) {
		t.Fatal("单分桶触发窗口不应通过降价证据门槛")
	}

	// 样本足够但分桶间剧烈摆动：同样必须拒绝，因为量级是流量结构的产物。
	noisy := make([]storage.MarginFact, 0, 8)
	for offset := 0; offset < 8; offset++ {
		end := now.Add(-time.Duration(offset) * time.Hour)
		cost := 70.0
		if offset%2 == 0 {
			cost = 7
		}
		noisy = append(noisy, storage.MarginFact{
			BucketStart: end.Add(-time.Hour), BucketEnd: end,
			Revenue: 100, Cost: cost, ExpectedRevenue: 100, ExpectedCost: 70,
			Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: end,
		})
	}
	if lowerEvidenceSufficient(storage.AggregateMargins(noisy)) {
		t.Fatal("分桶间剧烈摆动的样本不应通过降价证据门槛")
	}
}

// TestZeroCostRowsAreNotCheapCostEvidence 锁定一项来自实盘数据的修正。
//
// 上游用量回传有延迟：收入先落账、成本后到，于是存在大量
// “有收入、成本为 0、预期成本为正”的行，且质量标记仍是 exact。
// 实盘实测 Plus 组 24 小时内 exact 质量 72 行中有 15 行如此，占该组收入 34%。
//
// 这些行的 variance 恒为 0，会把分桶方差整体往下拽，让分组看起来异常
// 便宜——正好伪造出“可以降价”的证据。它们必须被当作“成本尚未回传”
// 排除，而不是当作“成本极低”采信。
func TestZeroCostRowsAreNotCheapCostEvidence(t *testing.T) {
	now := time.Now()
	// 一个健康背景：3 个分桶 variance 都接近 1。
	facts := make([]storage.MarginFact, 0, 6)
	for offset := 0; offset < 3; offset++ {
		end := now.Add(-time.Duration(offset+2) * time.Hour)
		facts = append(facts, storage.MarginFact{
			BucketStart: end.Add(-time.Hour), BucketEnd: end,
			Revenue: 10, Cost: 10, ExpectedRevenue: 10, ExpectedCost: 10,
			Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: end,
		})
	}
	healthy := collectBucketStats(facts)
	if math.Abs(healthy.actual/healthy.expected-1) > 1e-9 {
		t.Fatalf("background variance = %f, want 1", healthy.actual/healthy.expected)
	}

	// 再混入一批“成本未回传”的行，且金额可观（足以把整体方差拽低）。
	withPending := append([]storage.MarginFact(nil), facts...)
	for offset := 0; offset < 3; offset++ {
		end := now.Add(-time.Duration(offset+2) * time.Hour)
		withPending = append(withPending, storage.MarginFact{
			BucketStart: end.Add(-time.Hour), BucketEnd: end,
			Revenue: 30, Cost: 0, ExpectedRevenue: 30, ExpectedCost: 30,
			Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: end,
		})
	}
	pending := collectBucketStats(withPending)
	if math.Abs(pending.actual/pending.expected-1) > 1e-9 {
		t.Fatalf("零成本行污染了成本基准：variance = %f, want 1", pending.actual/pending.expected)
	}
	if pending.samples != healthy.samples {
		t.Fatalf("零成本行被计入样本：%d vs %d", pending.samples, healthy.samples)
	}

	// 反向验证：如果未排除这些行，方差会被明显压低（说明门禁确实在起作用）。
	naiveActual, naiveExpected := 0.0, 0.0
	for _, fact := range withPending {
		if fact.ExpectedCost > 0 {
			naiveActual += fact.Cost
			naiveExpected += fact.ExpectedCost
		}
	}
	if naiveActual/naiveExpected >= 0.6 {
		t.Fatalf("fixture mismatch: naive variance %f should be dragged well below 1", naiveActual/naiveExpected)
	}
}

// TestDispersionIsCostWeighted 锁定另一项来自实盘数据的修正。
//
// 未加权的分散度会被经济上可忽略的极小分桶主导。实盘实测（24 小时窗口）
// GrokHeavy 未加权 1.679、加权仅 0.339——差值几乎全部来自两个噪音桶
// （收入 0.0034 却方差 13.26、收入 0.0166 却方差 2.91），而主分桶方差
// 都在 0.79–1.12。若不加权，一个健康分组会被误判为“极不稳定”而永久
// 无法自动降价。
func TestDispersionIsCostWeighted(t *testing.T) {
	now := time.Now()
	facts := make([]storage.MarginFact, 0, 6)
	// 3 个有经济意义的分桶：方差稳定在 1.0 附近，预期成本各 100。
	for offset := 0; offset < 3; offset++ {
		end := now.Add(-time.Duration(offset+2) * time.Hour)
		facts = append(facts, storage.MarginFact{
			BucketStart: end.Add(-time.Hour), BucketEnd: end,
			Revenue: 100, Cost: 100, ExpectedRevenue: 100, ExpectedCost: 100,
			Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: end,
		})
	}
	// 1 个噪音分桶：方差 13 倍，但预期成本只有 0.01（金额可忽略）。
	noisyEnd := now.Add(-6 * time.Hour)
	facts = append(facts, storage.MarginFact{
		BucketStart: noisyEnd.Add(-time.Hour), BucketEnd: noisyEnd,
		Revenue: 0.01, Cost: 0.13, ExpectedRevenue: 0.01, ExpectedCost: 0.01,
		Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: noisyEnd,
	})

	stats := collectBucketStats(facts)
	weighted := stats.dispersion()
	if weighted > amendLowerMaxDispersion {
		t.Fatalf("成本加权分散度 = %f，噪音桶不应主导（门槛 %f）", weighted, amendLowerMaxDispersion)
	}

	// 未加权算法会产生高得多的值，说明加权确实改变了结论。
	unweighted := 0.0
	values := []float64{}
	for _, entry := range stats.byBucket {
		if entry[1] > 0 {
			values = append(values, entry[0]/entry[1])
		}
	}
	mean := 0.0
	for _, value := range values {
		mean += value
	}
	mean /= float64(len(values))
	for _, value := range values {
		delta := value - mean
		unweighted += delta * delta
	}
	unweighted = math.Sqrt(unweighted/float64(len(values)-1)) / mean
	if unweighted <= weighted {
		t.Fatalf("未加权 %f 应高于加权 %f（否则用例没有验证到加权逻辑）", unweighted, weighted)
	}
}

// 满滞后量”的分桶。线上观察到的 09-10 分桶在 09-13 00:38 仍被重算，
// 说明最近的分桶只到账了一部分用量——把它当成低成本会造成降价。
func TestSettleLagExcludesUnsettledBuckets(t *testing.T) {
	now := time.Now()
	fresh := storage.MarginFact{
		BucketStart: now.Add(-30 * time.Minute), BucketEnd: now,
		SettlementStatus: "settled", UpdatedAt: now,
	}
	if got := settledFactRows([]storage.MarginFact{fresh}, now); len(got) != 0 {
		t.Fatalf("刚结束的分桶必须被排除，得到 %d 条", len(got))
	}
	old := storage.MarginFact{
		BucketStart: now.Add(-4 * time.Hour), BucketEnd: now.Add(-3 * time.Hour),
		SettlementStatus: "settled", UpdatedAt: now.Add(-3 * time.Hour),
	}
	if got := settledFactRows([]storage.MarginFact{old}, now); len(got) != 1 {
		t.Fatal("已充分结算的历史分桶必须保留")
	}
	pending := storage.MarginFact{
		BucketStart: now.Add(-4 * time.Hour), BucketEnd: now.Add(-3 * time.Hour),
		SettlementStatus: "pending", UpdatedAt: now.Add(-3 * time.Hour),
	}
	if got := settledFactRows([]storage.MarginFact{pending}, now); len(got) != 0 {
		t.Fatal("未结算的分桶必须被排除")
	}
}

func TestObservedCostUsesOnlyMatchingRevenue(t *testing.T) {
	now := time.Now()
	priced := storage.MarginFact{SettlementStatus: "settled", Revenue: 10, Cost: 6, Quality: storage.MarginQualityExact}
	for _, quality := range []storage.MarginQuality{storage.MarginQualityIncomplete, storage.MarginQualityUnavailable} {
		for _, missing := range []float64{0, 5, 10, 11} {
			other := storage.MarginFact{SettlementStatus: "settled", Revenue: missing, Quality: quality}
			got, ok := deriveObservedCostBase([]storage.MarginFact{priced, other}, .30, now)
			if missing > priced.Revenue {
				if ok {
					t.Fatalf("below coverage threshold, got %+v", got)
				}
				continue
			}
			if !ok || got.Source != "observed_only" || math.Abs(got.Value-.18) > 1e-12 {
				t.Fatalf("quality %s, uncovered revenue %v, got %+v, want cost 0.18", quality, missing, got)
			}
		}
	}
}

// TestObservedOnlyPathIgnoresUnsettledBuckets 锁定“仅用已结算分桶定价”这条
// 不变量在**纯观测路径**上同样成立。
//
// 该路径用于没有合同成本（绑定未申报上游倍率）的渠道，此时观测是唯一定价
// 信号，风险最高：未结算的分桶可能只回传了一部分上游用量，把“尚未到账”
// 读成“成本很低”会直接造成降价。这是与修正路径同一 bug 类的残留缺口。
//
// 注意这里刻意只排除 settlement_status <> 'settled'，**不**套用
// costBasisSettleLag：滞后量会改变 qualityConfidence，而后者同时被模型成本
// 置信度门禁与健康切换授权使用，套在这里会让 4 个与定价无关的路由/健康
// 用例的授权结果漂移。定价侧真正需要的是“不要把未到账当便宜”，而不是
// “不看最近一小时”。
func TestObservedOnlyPathIgnoresUnsettledBuckets(t *testing.T) {
	now := time.Now()
	// 已结算的历史分桶：成本健康（variance≈1）。
	settled := storage.MarginFact{
		BucketStart: now.Add(-4 * time.Hour), BucketEnd: now.Add(-3 * time.Hour),
		Revenue: 10, Cost: 10, ExpectedRevenue: 10, ExpectedCost: 10,
		Quality: storage.MarginQualityExact, SettlementStatus: "settled", UpdatedAt: now.Add(-3 * time.Hour),
	}
	// 尚未结算、只到账了一小部分成本的分桶：看起来便宜了 10 倍。
	pending := storage.MarginFact{
		BucketStart: now.Add(-30 * time.Minute), BucketEnd: now,
		Revenue: 10, Cost: 1, ExpectedRevenue: 10, ExpectedCost: 10,
		Quality: storage.MarginQualityExact, SettlementStatus: "pending", UpdatedAt: now,
	}

	basis, ok := deriveObservedCostBase([]storage.MarginFact{settled, pending}, 1.0, now)
	if !ok {
		t.Fatal("expected an observed cost basis")
	}
	// 只采信已结算分桶 → 成本率 1.0，而不是被未到账分桶拉低到 0.55。
	if math.Abs(basis.Value-1.0) > 1e-9 {
		t.Fatalf("observed cost base = %f, want 1.0 (未结算的分桶必须被排除)", basis.Value)
	}
	if basis.Source != "observed_only" {
		t.Fatalf("source = %s, want observed_only", basis.Source)
	}

	// 反证：如果连未结算分桶一起用，同样的输入会得到明显更低的成本基准。
	all := storage.AggregateMargins([]storage.MarginFact{settled, pending})
	naive := (*all.Cost / all.Revenue) * 1.0
	if naive >= basis.Value {
		t.Fatalf("用例未验证到过滤的作用：naive=%f basis=%f", naive, basis.Value)
	}

	// 全部未结算时不应产出 pure-observed 基准（否则会用未到账数据定价）。
	if got, ok := deriveObservedCostBase([]storage.MarginFact{pending}, 1.0, now); ok && got.Source == "observed_only" {
		t.Fatalf("分桶全部未结算时不应产出 pure-observed 基准：%+v", got)
	}
}

// TestCostFloorRepairIsExemptFromEvidenceGates 锁定一个会让修复自我否定的
// 交互，它由收紧线上配置而暴露出来。
//
// 成本底线缺口是用合同成本基准推出的**算术结论**；min_revenue 与
// raise_min_coverage 衡量的是“观测样本够不够可信”，属于**证据类门禁**。
// 两者叠加会产生自相矛盾：
//
//	价格低于成本 → 必须涨价修复 → 涨价窗口流水太少 → 证据门禁拒绝涨价
//	→ 价格永远停在成本之下。
//
// 实盘形状：Pro 组 30 分钟涨价窗口收入 0.786，按 min_revenue=1.0 会被
// 直接拒绝。因此修复路径必须摘掉收入与覆盖率门禁——但保留冷却、单日
// 累计幅度、连续次数与反向锁定，因为那些衡量的是“现在动价安不安全”。
func TestCostFloorRepairIsExemptFromEvidenceGates(t *testing.T) {
	base := storage.EffectiveStrategyPriceControlForGroup(storage.DefaultStrategyPolicy(), "Pro")
	base.MinRevenue = 1.0
	base.RaiseMinCoverage = 0.50

	// 实盘数值：Pro 的涨价窗口收入 0.786 < 1.0，覆盖率也偏低。
	thinEvidence := storage.MarginAggregate{Revenue: 0.786, CoverageRate: 0.0}
	thickEvidence := storage.MarginAggregate{Revenue: 0.786, CoverageRate: 0.0}

	blocked := (&Service{}).assessRatioAutomation("Pro", "raise", 0.21, 0.23, thinEvidence, base, false, time.Now())
	if blocked.eligible {
		t.Fatal("未豁免时，薄样本涨价必须被收入/覆盖率门禁拒绝（否则本用例没有验证到豁免逻辑）")
	}

	relaxed := costFloorRepairControl(base)
	repaired := (&Service{}).assessRatioAutomation("Pro", "raise", 0.21, 0.23, thickEvidence, relaxed, false, time.Now())
	if !repaired.eligible {
		t.Fatalf("成本底线修复不应被证据类门禁拒绝，得到 %v", repaired.reasons)
	}

	// 豁免必须只针对收入与覆盖率：安全类门禁仍然生效。
	if relaxed.RaiseCooldownMinutes != base.RaiseCooldownMinutes ||
		relaxed.DailyMaxRaisePct != base.DailyMaxRaisePct ||
		relaxed.MaxConsecutiveRaises != base.MaxConsecutiveRaises ||
		relaxed.LowerToRaiseLockMinutes != base.LowerToRaiseLockMinutes ||
		relaxed.EmergencyMaxRaisePct != base.EmergencyMaxRaisePct {
		t.Fatal("豁免范围过宽：冷却、单日幅度、连续次数、反向锁定与紧急涨幅必须保留")
	}
	if relaxed.MinRevenue != 0 || relaxed.RaiseMinCoverage != 0 {
		t.Fatal("豁免应清零收入与覆盖率门槛")
	}
}

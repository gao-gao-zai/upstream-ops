"""Executable examples. Run with py -3 -B check.py. No third-party packages."""
from dataclasses import replace
from datetime import datetime, timedelta
from fractions import Fraction as F
from random import Random
from unittest import TestCase, main

from evidence import Adjustment, Attempt, Budget, Charge, Order, Outcome, reconcile, verify
from history import Sample, boundary, followups, sample, sequence, snapshots
from policy import (Case, Channel, Market, Pool, Route, Rule, Tape,
                    bounded, candidates, evaluate, neighbours, plan, quote, stress)
from replay import bills, compare, grid, market_of, price_metrics, price_series, timeline


class Prices(TestCase):
    def test_exact_rounding(self):
        rule = Rule(target=F(1, 2), tolerance=0)
        self.assertEqual(quote([Case("n", F(1349, 200))], 13, rule).price, 14)

    def test_stress_overrides_tolerance(self):
        cases = [Case("n", 10), Case("discount", 9, F(1, 2))]
        self.assertEqual(quote(cases, 15).price, 20)
        self.assertEqual(quote(cases, 15, Rule(ceiling=19)).price, None)
        self.assertEqual(quote(cases, 15, Rule(fixed=True)).minimum, 20)

    def test_free_or_missing_not_sold(self):
        for c, b, p in [(0, 1, 15), (1, 0, 15), (10, 1, 0)]:
            with self.assertRaises(ValueError):
                quote([Case("n", c, b)], p)

    def test_enumerate_all_prices_independently(self):
        rng = Random(9103)
        for _ in range(2000):
            # Cost in hundredths of a tick, base in percent. At price p,
            # revenue in those same units is p*b. No production helper here.
            a, b, x, y = (rng.randint(10, 4000), rng.randint(30, 150),
                          rng.randint(10, 4000), rng.randint(30, 150))
            p, cap = rng.randint(1, 80), rng.randint(10, 80)
            rule = Rule(ceiling=cap, fixed=rng.choice([True, False]))
            cases = [Case("n", F(a, 100), F(b, 100)), Case("s", F(x, 100), F(y, 100))]
            actual = quote(cases, p, rule)
            valid = [v for v in range(1, cap + 1) if 10*a <= 9*b*v and 10*x <= 9*y*v
                     and (not rule.fixed or v == p)]
            if p in valid and abs(65*b*p - 100*a) <= 2*b*p:
                expected = p
            else:
                expected = min(valid, default=None,
                               key=lambda v: (F(abs(65*b*v - 100*a), b*v), abs(v-p), v))
            self.assertEqual(actual.price, expected, (a, b, x, y, p, cap, rule))

    def test_no_wait_for_sales(self):
        tape = Tape(15)
        for seq, cost, price in [(1, 10, 15), (2, 20, 31), (3, 8, 12)]:
            tape.observe(seq, Case("n", cost), verified=True)
            self.assertEqual(tape.price, price)

    def test_unverified_noise_and_floor(self):
        self.assertEqual(price_metrics(price_series([10, 11]*6, True))[:2], (11, 0))
        self.assertEqual(price_metrics(price_series([10, 11]*6, False))[:2], (0, 0))
        self.assertEqual([row[2] for row in price_series([10, 20, 8, 8], False)], [15, 31, 31, 12])

    def test_duplicates_gaps_and_old_versions(self):
        tape = Tape(31)
        for seq, price in [(2, 8), (2, 8), (1, 8), (3, 0), (4, 8)]:
            tape.observe(seq, Case("n", price))
            self.assertEqual(tape.price, 31)
        tape.observe(5, Case("n", 9))
        self.assertEqual(tape.price, 14)


class Routing(TestCase):
    def test_sequential_price_risk_and_failover(self):
        rows = list(timeline())
        self.assertEqual([row[5] for row in rows], [15, 15, 31, 31, 12])
        self.assertEqual([row[6] for row in rows], [12, 15, 23, 9, 9])
        self.assertEqual(rows[:3], list(timeline(arrival=100))[:3])
        self.assertEqual(rows[3][3].difference, 5)
        self.assertNotIn("C", rows[3][4].shares())
        self.assertLessEqual(rows[3][4].shares()["B"], rows[2][4].shares()["B"])
        self.assertNotIn("B", rows[4][4].shares())

    def test_same_result_after_permutation(self):
        m = market_of([10, 10, 11])
        old = Route.of(A=4, B=4, C=2)
        options, _ = bounded(old, m)
        normal, _ = plan(old, options, 15, m)
        flipped, _ = plan(old, reversed(options), 15, m)
        self.assertEqual(normal, flipped)

    def test_local_gate_can_hide_a_large_saving(self):
        m = market_of([20, 24, 21])
        old = Route.of(A=4, C=6)
        before, _ = plan(old, neighbours(old, "ABC"), 30, m, Rule(fixed=True))
        after, _ = plan(old, candidates(old, m), 30, m, Rule(fixed=True))
        self.assertEqual(before.route, old)
        self.assertEqual(after.route, Route.of(A=7, C=3))
        self.assertEqual(after.batch(m), 2030)

    def test_bounded_scope(self):
        small = market_of([20, 24, 21])
        old = Route.of(A=4, C=6)
        self.assertEqual(set(bounded(old, small)[0]), set(grid()))
        self.assertEqual(bounded(old, small, 65)[1], "局部")
        self.assertEqual(bounded(old, small, 66)[1], "完整")
        self.assertEqual(bounded(Route.of(A=40, C=60), small)[1], "局部")

    def test_only_spare_must_take_the_whole_pool(self):
        m = market_of([7, 7, 13, 22, 20])
        m.channels["B"] = Channel("A", 7)
        m.channels["C"] = Channel("C", 13, capacity=60)
        old = Route.of(A=1, B=4, D=1, E=4)
        routes, scope = bounded(old, m)
        winner, _ = plan(old, routes, 30, m, Rule(fixed=True))
        self.assertEqual(scope, "局部")
        self.assertEqual(winner.cases[0].cost, F(83, 10))
        self.assertEqual(winner.route.shares()["E"], F(1, 10))
        with self.assertRaisesRegex(ValueError, "超载"):
            stress(Route.of(A=7, B=2, C=1), m)

    def test_oracle_small_sample(self):
        for both, size in [(False, 3), (True, 3), (True, 4)]:
            misses, _, _ = compare(8039, 8, both, size)
            self.assertEqual(misses[-1], 0)
            self.assertLessEqual(misses[2], misses[0])

    def test_fixed_price_rejects_cheapest_normal(self):
        costs = dict(A=16, B=16, C=10, D=20, E=14)
        m = Market({n: Channel(n, x) for n, x in costs.items()}, {n: Pool() for n in costs})
        old, cheap, safe = Route.of(A=5, B=5), Route.of(C=7, D=3), Route.of(E=7, B=3)
        result, trials = plan(old, [cheap, safe], 18, m, Rule(fixed=True))
        self.assertEqual(result.route, safe)
        self.assertEqual(result.batch(m), 1460)
        self.assertTrue(next(t for t in trials if t.route == cheap).rejected)

    def test_supplier_loss_and_retry(self):
        m = market_of([10, 10, 20], retry_fee=2)
        m.channels["B"] = Channel("A", 10)
        with self.assertRaisesRegex(ValueError, "无人接管"):
            stress(Route.of(A=7, B=3), m)
        cases = stress(Route.of(A=4, B=4, C=2), m)
        self.assertEqual(max(c.cost for c in cases), F(108, 5))
        self.assertEqual(quote(cases, 15).minimum, 24)

    def test_pool_capacity_and_runway(self):
        m = market_of([10, 10, 10])
        m.channels["B"] = Channel("A", 10)
        r = Route.of(A=4, B=4, C=2)
        m.pools["A"] = Pool(capacity=90)
        with self.assertRaisesRegex(ValueError, "共享池"):
            stress(r, m)
        m.pools["A"] = Pool(balance=4999)
        with self.assertRaisesRegex(ValueError, "余额"):
            stress(r, m)
        m.pools["A"] = Pool(balance=5000)
        self.assertTrue(stress(r, m))

    def test_unavailable_and_degraded_only_if_authorized(self):
        m = market_of([10, 11, 12])
        m.channels["A"] = Channel("A", 10, ready=False)
        old = Route.of(A=7, B=3)
        new = Route.of(B=7, C=3)
        recovered, _ = plan(old, [new], 15, m, incident=True)
        self.assertEqual((recovered.route, recovered.quote.price), (new, 15))
        m.channels["C"] = Channel("C", 12, ready=False)
        single = Route.of(B=10)
        self.assertIsNone(plan(old, [new, single], 15, m, incident=True)[0])
        allowed = replace(m, require_takeover=False, cap=F(1))
        self.assertEqual(plan(old, [single], 15, allowed, incident=True)[0].route, single)

    def test_switch_must_repay_warmup(self):
        m = market_of([20, 10, 30], require_takeover=False)
        m = replace(m, cap=F(1))
        m.channels["B"] = Channel("B", 10, warmup=1700)
        old, new = Route.of(A=1), Route.of(B=1)
        best, _ = plan(old, [new], 31, m)
        self.assertEqual(best.route, old)
        best, _ = plan(old, [new], 31, replace(m, horizon=200))
        self.assertEqual(best.route, new)

    def test_warmup_consumes_balance(self):
        m = Market({"A": Channel("A", 20), "B": Channel("B", 1, warmup=6000)},
                   {"A": Pool(), "B": Pool(balance=3000)}, require_takeover=False, horizon=500)
        t = evaluate(Route.of(B=1), Route.of(A=1), 31, m, Rule())
        self.assertIn("余额", t.rejected)

    def test_switch_and_outage_coexist(self):
        costs = dict(A=30, B=10, C=20, E=30)
        m = Market({n: Channel(n, x, warmup=500 if n in "BC" else 0) for n, x in costs.items()},
                   {n: Pool() for n in costs})
        t = evaluate(Route.of(B=1, C=1), Route.of(A=1, E=1), 23, m, Rule())
        self.assertEqual(t.quote.minimum, 28)
        self.assertEqual(t.quote.binding, "失去渠道 B叠加切换")
        self.assertEqual(max(c.cost for c in t.cases), 25)

    def test_risk_does_not_reset_with_new_price(self):
        risk = reconcile(*bills(), 8).restricted
        tape = Tape(20)
        _, q = tape.observe(2, Case("new", 6), verified=True, restricted="P" in risk)
        self.assertEqual((q.price, tape.price), (9, 20))
        m = market_of([10, 8, 12])
        m.channels["B"] = Channel("B", 8, restricted=True)
        t = evaluate(Route.of(B=7, C=3), Route.of(A=7, C=3), 20, m, Rule())
        self.assertIn("禁止增流", t.rejected)


class Evidence(TestCase):
    def test_delayed_bills_and_partial_coverage(self):
        orders, charges = bills()
        early = reconcile(orders, charges, 1)
        self.assertEqual((early.coverage, early.margin, early.paid), (F(1, 2), F(3, 4), 10))
        self.assertFalse(early.restricted)
        self.assertEqual(reconcile(orders, charges, 5).overdue, {"P": 50})
        late = reconcile(orders, charges, 8)
        self.assertEqual((late.coverage, late.margin, late.difference), (1, F(1, 8), 10))
        self.assertEqual(late, reconcile(orders * 2, charges[::-1] * 2, 8))
        self.assertEqual(early, reconcile(orders, charges[:2], 1))

    def test_attempts_not_income(self):
        order = Order("r", 0, 20, (Attempt("1", "X", "v1", 3), Attempt("2", "Y", "v1", 5)))
        lines = [Charge("a", "1", 3, 1), Charge("b", "2", 5, 2), Charge("c", "?", 2, 2)]
        self.assertIsNone(reconcile([order], lines, 1).margin)
        a = reconcile([order], lines, 2)
        self.assertEqual((a.margin, a.unmatched), (F(3, 5), 2))

    def test_late_refund_and_duplicate_debit(self):
        orders = [Order("r", 0, 100, (Attempt("x", "P", "v1", 10),))]
        lines = [Charge("a", "x", 10, 1), Charge("b", "x", 10, 2), Charge("c", "x", -10, 3)]
        changes = [Adjustment("refund", "r", -20, 8)] * 2
        get = lambda t: reconcile(orders, lines, t, adjustments=changes)
        self.assertEqual(get(1).margin, F(9, 10))
        self.assertEqual(get(2).difference, 10)
        self.assertEqual(get(8).margin, F(7, 8))
        self.assertEqual((get(8).difference, get(8).repeated), (0, {"P"}))

    def test_positive_difference_not_hidden_by_credits(self):
        orders, lines = bills()
        lines[0] = replace(lines[0], paid=0)
        a = reconcile(orders, lines, 8)
        self.assertEqual((a.difference, a.excess), (5, {"P": 10}))
        with self.assertRaises(ValueError):
            reconcile(orders, lines + [replace(lines[0], paid=99)], 8)

    def test_group_results_independent_of_channel_attempts(self):
        events = [Outcome("A", str(i), 11, i+12, True, 2 if i < 20 else 1) for i in range(100)]
        events += [Outcome("B", "no-channel", 11, 12, False, 0), Outcome("C", "old", 9, 12, True)]
        self.assertEqual(verify("A", 10, events * 2, 150, required=100), [(111, "处置成功")])
        self.assertEqual(verify("B", 10, events, 150), [(12, "仍故障")])
        self.assertEqual(verify("C", 10, events, 129), [])
        self.assertEqual(verify("C", 10, events, 135), [(130, "待确认")])

    def test_one_result_after_failure(self):
        events = [Outcome("A", "x", 11, 12, False)]
        events += [Outcome("A", str(i), 13, 14+i, True) for i in range(3)]
        self.assertEqual(verify("A", 10, events[::-1], 150), [(12, "仍故障"), (16, "恢复")])
        self.assertEqual(verify("A", 10, events, 150, execution="unknown"), [(130, "待确认")])
        self.assertEqual(verify("A", 10, events, 150, execution="failed"), [(10, "执行失败")])

    def test_reserve_before_accepting(self):
        b = Budget(50, 10)
        self.assertTrue(b.admit(0, "x", 35))
        self.assertFalse(b.admit(1, "y", 20))
        b.settle("x", 30)
        b.settle("x", 30)
        self.assertTrue(b.admit(2, "y", 20))
        self.assertFalse(b.admit(2, "z", None))
        self.assertFalse(b.admit(10, "t", 0))
        with self.assertRaises(ValueError):
            b.settle("y", 21)
        self.assertFalse(b.admit(3, "z", 0))


class History(TestCase):
    params = dict(hard_floor=0.1, max_primary_share=0.7, max_raise_pct=0.5, max_lower_pct=0.5)

    def setUp(self):
        now = datetime(2020, 1, 1)
        self.base = Sample(1, now, now + timedelta(minutes=1), "G1", "applied", False,
                           "usable", 50, 40, Rule(target=F(1, 2)),
                           (("C1", F(5), 60), ("C2", F(15), 20)),
                           (Case("normal", F(8)), Case("shock", F(42, 5)), Case("concentration", F(12))))

    def test_import_validates_archive_and_does_not_clip_large_prices(self):
        p = dict(seq=1, when="2020-01-01 00:00", actions=[])
        def scenario(cost, **kwargs):
            return dict(cost=cost, revenue=1.2, margin=1-cost/1.2, **kwargs)
        g = dict(group="G1", current_ratio=1.2, proposed_ratio=1.2, target_margin=0.5,
                 proposed_margin=0.25, worst_margin=0.2125, ratio_precision=2, target_deadband=0.01,
                 basis="contract", confidence="medium", health_auto_eligible=True,
                 channels=[dict(ch="C1", weight=80, share=1, cost_rate=0.75, health="healthy")],
                 ignore_channel_models=True, models=[], scenarios=dict(
                     normal=scenario(0.9), upstream_rate_shock=scenario(0.945, cost_multiplier=1.05),
                     channel_concentration=scenario(0.9, max_share=0.7)))
        s = sample(p, g, self.params)
        self.assertEqual(s.recommend(120), 180)
        self.assertIsNone(s.risk(120))
        for change in (dict(proposed_margin=0.5), dict(group="raw-name"), dict(ratio_precision=3)):
            with self.assertRaises(ValueError):
                sample(p, {**g, **change}, self.params)

    def test_eligible_pairs_only_and_fixed_incident_route(self):
        s = self.base
        r, duplicate, incident, bad = snapshots(
            [s, replace(s, seq=2), replace(s, incident=True), replace(s, quality="health")], self.params)
        self.assertEqual((r["direct"], r["protected"], r["v2"]), (0.16, 0.17, 0.17))
        self.assertEqual(r["state"], duplicate["state"])
        self.assertLess(r["direct_takeover_pct"], 10)
        self.assertGreaterEqual(r["v2_takeover_pct"], 10)
        self.assertEqual(incident["v2"], 0.5)
        self.assertTrue(r["raw_cap_exceeded"])
        self.assertNotIn("v2", bad)

    def test_out_of_range_does_not_ratchet_or_fake_a_safe_price(self):
        locks = {}
        self.assertEqual(boundary(self.base, 51, locks, self.params), (26, "limit"))
        self.assertEqual(boundary(self.base, 26, locks, self.params), (26, "locked"))
        self.assertEqual(boundary(self.base, 10, {}, self.params), (10, "unsafe"))

    def test_execution_order_group_independence_and_no_lookahead(self):
        a = self.base
        other = replace(a, group="G2", current=24, old=20)
        later = replace(a, seq=3, when=a.when+timedelta(minutes=3),
                        executed=a.when+timedelta(minutes=4), current=40, old=32)
        pending = replace(a, seq=2, status="pending", executed=None, when=a.executed)
        samples = [a, other, pending, later]
        events = list(sequence(samples, self.params))
        self.assertEqual([(e["v2"], e["edge"]) for e in events], [(0.5, 0.25), (0.17, 0.17), (0.5, 0.25)])
        held, = followups(samples, events)
        self.assertEqual((held["seq"], held["prior_seq"], held["old"], held["edge"]), (3, 1, 0.4, 0.25))
        self.assertEqual(list(sequence([a], self.params))[0], events[0])
        for change in (dict(when=a.executed), dict(current=37), dict(quality="cost")):
            with self.assertRaises(ValueError):
                list(sequence([a, replace(later, **change)], self.params))


if __name__ == "__main__":
    main(verbosity=2)

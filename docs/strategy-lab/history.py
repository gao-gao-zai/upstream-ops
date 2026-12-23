"""Conditional, offline replay of anonymized v19 plan exports. See README."""
import argparse
import csv
import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime
from fractions import Fraction as F
from math import ceil, floor
from pathlib import Path

from policy import Case, Channel, Market, Pool, Route, Rule, bounded, plan, quote


def number(value):
    return F(str(value))


def ticks(value):
    price = number(value) * 100
    if price <= 0 or price.denominator != 1:
        raise ValueError("expected a positive price on the 0.01 grid")
    return int(price)


def close(actual, expected):
    if abs(actual - number(expected)) > F(1, 10**9):
        raise ValueError("inconsistent archive")


def timestamp(value):
    return datetime.strptime(value, "%Y-%m-%d %H:%M")


@dataclass(frozen=True)
class Sample:
    seq: int
    when: datetime
    executed: datetime | None
    group: str
    status: str
    incident: bool
    quality: str
    current: int
    old: int
    rule: Rule
    channels: tuple  # anonymous name, normalized cost in ticks, original weight
    legacy: tuple    # normal first, plus archived stress costs

    def state(self):
        # Collapse repeats even if historical actions have different statuses.
        return (self.group, self.current, self.incident, self.rule.target, self.rule.tolerance,
                self.rule.minimum, self.channels, self.legacy[1].cost / self.legacy[0].cost)

    def cases(self):
        if len(self.channels) == 1:
            return self.legacy
        return self.legacy + (Case("takeover", max(c for _, c, _ in self.channels)),)

    def recommend(self, current):
        q = quote(self.cases(), current, self.rule)
        # Fixed route, incident branch of plan(): restore at the lowest safe
        # non-decreasing price. Authorization is evaluated separately.
        return max(current, q.minimum) if self.incident else q.price

    def error(self, price):
        return abs(self.legacy[0].margin(price) - self.rule.target) * 100

    def risk(self, price):
        if len(self.channels) == 1:
            return None
        return self.cases()[-1].margin(price) * 100


def sample(p, g, params):
    name, channels = g["group"], g["channels"]
    if (not re.fullmatch(r"G[0-9]+", name) or g["ratio_precision"] != 2
            or not 1 <= len(channels) <= 2 or not g["ignore_channel_models"]):
        raise ValueError("unsupported group, precision or routing semantics")
    current, old = ticks(g["current_ratio"]), ticks(g["proposed_ratio"])
    total = sum(c["weight"] + 10 for c in channels)
    data = []
    for c in channels:
        if not re.fullmatch(r"C[0-9]+", c["ch"]) or not isinstance(c["weight"], int) or c["weight"] <= 0:
            raise ValueError("expected anonymous positive-weight routes")
        close(F(c["weight"] + 10, total), c["share"])
        cost = round(number(c["cost_rate"]) * current, 8)
        data.append((c["ch"], cost, c["weight"]))
    costs = {n: c for n, c, w in data}
    if len(costs) != len(data) or min(costs.values()) <= 0:
        raise ValueError("duplicate channel or unknown cost")
    for model in g["models"]:
        if sorted(c["ch"] for c in model["channels"]) != sorted(costs):
            raise ValueError("model-specific routing needs a different replay")
        for c in model["channels"]:
            close(costs[c["ch"]] / 100, c["cost_base"])
            close(next(x["share"] for x in channels if x["ch"] == c["ch"]), c["share"])
    normal = sum(cost * (weight + 10) for _, cost, weight in data) / total
    scenarios = g["scenarios"]
    shock = number(scenarios["upstream_rate_shock"]["cost_multiplier"])
    cases = (Case("normal", normal), Case("shock", normal * shock),
             Case("concentration", round(number(scenarios["channel_concentration"]["cost"]) * 100, 8)))
    for case, key in zip(cases, ("normal", "upstream_rate_shock", "channel_concentration")):
        s = scenarios[key]
        close(case.cost / 100, s["cost"])
        close(F(old, 100), s["revenue"])
        close(case.margin(old), s["margin"])
    close(cases[0].margin(old), g["proposed_margin"])
    close(min(c.margin(old) for c in cases), g["worst_margin"])
    close(number(params["max_primary_share"]), scenarios["channel_concentration"]["max_share"])
    target, minimum = number(g["target_margin"]), number(params["hard_floor"])
    # Non-binding analytical ceiling. Never clip an out-of-scope recommendation
    # and count it as a safe automatic action.
    upper = max(current, ceil(max(*costs.values(), *(c.cost for c in cases)) / (1 - target)))
    rule = Rule(target, minimum, number(g["target_deadband"]), upper)
    status, = [a["status"] for a in p["actions"] if a["type"] == "set_group_ratio"
               and a.get("group") == name] or ["none"]
    if (status == "none") != (current == old) or status not in {"applied", "pending", "blocked", "none"}:
        raise ValueError("inconsistent ratio action")
    incident = any(a["type"] == "set_group_routing" and name in a.get("groups", ())
                   and a["reason"] == "health_failover" for a in p["actions"])
    quality = "usable"
    if g["basis"] != "contract" or g["confidence"] not in ("medium", "high"):
        quality = "cost"
    elif not g["health_auto_eligible"] or not all(c["health"] == "healthy" for c in channels):
        quality = "health"
    return Sample(p["seq"], timestamp(p["when"]),
                  timestamp(p["executed"]) if status == "applied" else None, name, status,
                  incident, quality, current, old, rule, tuple(sorted(data)), cases)


def allowed(before, after, params):
    return (-number(params["max_lower_pct"]) <= F(after - before, before)
            <= number(params["max_raise_pct"]))


def routing(s, cap):
    # Preserve historical nominal shares exactly. Independent, ample pools,
    # no transition or retry charges. Only a sensitivity test on two survivors.
    market = Market({n: Channel(n, cost) for n, cost, _ in s.channels},
                    {n: Pool() for n, _, _ in s.channels}, cap=cap)
    base = Route.of(**{n: w + 10 for n, _, w in s.channels})
    raw = Route.of(**{n: w for n, _, w in s.channels})
    choices, scope = bounded(base, market)
    best, _ = plan(base, choices, s.current, market, s.rule, incident=s.incident)
    raw_cost = sum(cost * raw.shares()[n] for n, cost, _ in s.channels)
    if not best:
        raise ValueError("no feasible two-route sensitivity test")
    return dict(raw_cap_exceeded=max(raw.shares().values()) > cap, raw_cost=raw_cost / 100,
                search=scope, allocation=best.route.label(), reweighted=best.route != base,
                modeled_cost=best.cases[0].cost / 100,
                saving_pct=100 * (1 - best.cases[0].cost / s.legacy[0].cost))


def common(s):
    return dict(seq=s.seq, when=s.when, group=s.group, status=s.status, quality=s.quality,
                incident=s.incident, n=len(s.channels), current=s.current / 100,
                old=s.old / 100, normal=s.legacy[0].cost / 100, target_pct=100*s.rule.target,
                floor_pct=100*s.rule.minimum, tolerance_pp=100*s.rule.tolerance,
                old_error_pp=s.error(s.old), old_takeover_pct=s.risk(s.old))


def snapshots(samples, params):
    states = {}
    for s in samples:
        r = common(s)
        if s.quality == "usable":
            direct = quote(s.legacy, s.current, s.rule).price
            protected = quote(s.cases(), s.current, s.rule)
            proposed = s.recommend(s.current)
            limit_ok = allowed(s.current, proposed, params)
            edge, reason = boundary(s, s.current, {}, params)
            r.update(state=states.setdefault(s.state(), len(states) + 1), direct=direct / 100,
                     direct_error_pp=s.error(direct), direct_takeover_pct=s.risk(direct),
                     protected=protected.price / 100, protected_error_pp=s.error(protected.price),
                     protected_takeover_pct=s.risk(protected.price),
                     v2=proposed / 100, v2_error_pp=s.error(proposed), v2_takeover_pct=s.risk(proposed),
                     minimum=protected.minimum / 100, within_step=limit_ok,
                     held_error_pp=s.error(proposed if limit_ok else s.current),
                     held_takeover_pct=s.risk(proposed if limit_ok else s.current),
                     edge=edge / 100, edge_reason=reason, edge_error_pp=s.error(edge),
                     edge_takeover_pct=s.risk(edge))
            if len(s.channels) == 2:
                r.update(routing(s, number(params["max_primary_share"])))
        yield r


def boundary(s, before, locks, params):
    """Alternative to holding an entire out-of-range move. Never cross an
    exhausted directional limit in this window, even on repeat observations."""
    requested = s.recommend(before)
    low = max(1, ceil(before * (1 - number(params["max_lower_pct"]))), locks.get("low", 1))
    high = floor(before * (1 + number(params["max_raise_pct"])))
    high = min(high, locks.get("high", high))
    candidate = min(high, max(low, requested))
    if any(c.margin(candidate) < s.rule.minimum for c in s.cases()):
        return before, "unsafe"
    if candidate != requested:
        key = "low" if requested < low else "high"
        locks[key] = candidate
        return candidate, "limit" if candidate != before else "locked"
    return candidate, "ok"


def sequence(samples, params):
    # Select historical opportunities only, then advance each group on its
    # own clock. Missing inputs or discontinuities invalidate this comparison.
    previous, locks = {}, {}
    for s in sorted((s for s in samples if s.status == "applied"), key=lambda s: (s.executed, s.seq)):
        if s.quality != "usable" or s.executed < s.when:
            raise ValueError("unusable input for an applied action")
        last, before, edge, time = previous.get(s.group, (s.current, s.current, s.current, None))
        if last != s.current or (time and time >= s.when):
            raise ValueError("ambiguous order or external price change")
        requested = s.recommend(before)
        review = not allowed(before, requested, params)
        after = before if review else requested
        edge_after, reason = boundary(s, edge, locks.setdefault(s.group, {}), params)
        previous[s.group] = s.old, after, edge_after, s.executed
        yield dict(**common(s), executed=s.executed, before=before / 100,
                   requested=requested / 100, review=review, v2=after / 100,
                   v2_error_pp=s.error(after), v2_takeover_pct=s.risk(after),
                   edge_before=edge / 100, edge=edge_after / 100, edge_reason=reason,
                   edge_error_pp=s.error(edge_after), edge_takeover_pct=s.risk(edge_after))


def followups(samples, events):
    """Hold each decision against later proposed routes, before the next
    application. Omit ambiguous minute ties. Never feed this back to pricing."""
    seen = set()
    for s in samples:
        if s.quality != "usable" or len(s.channels) != 2:
            continue
        group = [e for e in events if e["group"] == s.group]
        if any(e["executed"] == s.when for e in group):
            continue
        previous = next((e for e in reversed(group) if e["executed"] < s.when), None)
        if previous is None:
            continue
        if ticks(previous["old"]) != s.current:
            raise ValueError("historical price discontinuity between events")
        key = (s.group, previous["seq"])
        row = dict(seq=s.seq, when=s.when, group=s.group, prior_seq=previous["seq"],
                   first_after=key not in seen, normal=s.legacy[0].cost / 100,
                   target_pct=100*s.rule.target, floor_pct=100*s.rule.minimum)
        seen.add(key)
        for mode in ("old", "v2", "edge"):
            price = ticks(previous[mode])
            row[mode] = previous[mode]
            row[mode+"_error_pp"] = s.error(price)
            row[mode+"_takeover_pct"] = s.risk(price)
        yield row


def export(path, rows):
    fields = dict.fromkeys(k for r in rows for k in r)
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for r in rows:
            writer.writerow({k: round(float(v), 10) if isinstance(v, F) else v for k, v in r.items()})


def report(rows, events, later):
    paired = [r for r in rows if r["quality"] == "usable" and r["n"] == 2]
    print("Out-of-step paired proposals:", sum(not r["within_step"] for r in paired))
    for label, subset, columns in [
        ("paired", paired, ("old", "direct", "protected", "v2", "held", "edge")),
        ("applied", events, ("old", "v2", "edge")),
        ("later", later, ("old", "v2", "edge")),
        ("next", [r for r in later if r["first_after"]], ("old", "v2", "edge")),
    ]:
        if not subset:
            continue
        for c in columns:
            errors = [r[c+"_error_pp"] for r in subset]
            risks = [r[c+"_takeover_pct"] < r["floor_pct"] for r in subset
                     if r[c+"_takeover_pct"] is not None]
            print(label, c, len(subset), "MAE (pp)", round(float(sum(errors)/len(errors)), 4),
                  "takeover below floor", sum(risks), "/", len(risks))
            if label == "paired":
                by_state = defaultdict(list)
                for r, error in zip(subset, errors):
                    by_state[r["state"]].append(error)
                balanced = sum(sum(v)/len(v) for v in by_state.values()) / len(by_state)
                print("  state-balanced", len(by_state), "MAE (pp)", round(float(balanced), 4))
            if label == "applied":
                before = dict(old="current", v2="before", edge="edge_before")[c]
                moves = [abs(r[c]/r[before] - 1) for r in subset if r[c] != r[before]]
                print("  changes", len(moves), "largest (%)", round(100*max(moves, default=0), 4))


def run(folder, output):
    meta = json.loads((folder / "meta.json").read_text(encoding="utf-8"))
    params = meta["params"]
    plans = [json.loads(line) for line in (folder / "observations.jsonl").read_text(
        encoding="utf-8").splitlines()]
    if not plans or len(plans) != meta["available"]:
        raise ValueError("empty or truncated input")
    samples = []
    for i, p in enumerate(plans, 1):
        if (p["planner"] != 19 or p["version"] != params["version"] or p["seq"] != i
                or (i > 1 and p["when"] < plans[i-2]["when"])):
            raise ValueError("mixed versions or out-of-order plan")
        groups = {g["group"] for g in p["groups"]}
        if len(groups) != len(p["groups"]) or any(a["group"] not in groups for a in p["actions"]
                                                 if a["type"] == "set_group_ratio"):
            raise ValueError("duplicate or missing group")
        samples.extend(sample(p, g, params) for g in p["groups"])
    rows, events = list(snapshots(samples, params)), list(sequence(samples, params))
    later = list(followups(samples, events))
    output.mkdir(exist_ok=True, parents=True)
    export(output / "snapshots.csv", rows)
    export(output / "events.csv", events)
    export(output / "followups.csv", later)
    print(len(plans), "plans,", len(events), "applied opportunities,", dict(Counter(s.quality for s in samples)))
    report(rows, events, later)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    run(args.input, args.output)

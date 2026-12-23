"""Offline, exact-arithmetic reference model. One price tick is 0.01.
All costs are in ticks. A sale at price p yields p * base ticks.
No clocks, external data sources, API clients or actions.
"""
from dataclasses import dataclass, field
from fractions import Fraction as F
from itertools import combinations_with_replacement
from math import ceil, comb, floor


@dataclass(frozen=True)
class Rule:
    target: F = F(35, 100)
    minimum: F = F(1, 10)
    tolerance: F = F(2, 100)
    ceiling: int = 100
    fixed: bool = False

    def __post_init__(self):
        if not (0 <= self.minimum <= self.target < 1 and self.tolerance >= 0
                and isinstance(self.ceiling, int) and self.ceiling > 0):
            raise ValueError("invalid policy")


@dataclass(frozen=True)
class Case:
    name: str
    cost: F
    base: F = F(1)

    def rate(self):
        if self.cost <= 0 or self.base <= 0:
            raise ValueError("missing or free tariff requires review")
        return F(self.cost, self.base)

    def margin(self, price):
        return 1 - self.rate() / price


@dataclass(frozen=True)
class Quote:
    price: int | None
    minimum: int
    binding: str


def quote(cases, current, rule=Rule()):
    """First case is normal. Every scenario must independently clear the floor."""
    if current <= 0 or not cases:
        raise ValueError("free group or no evidence")
    normal = cases[0]
    worst = max(cases, key=Case.rate)
    low = ceil(worst.rate() / (1 - rule.minimum))
    high = rule.ceiling
    if rule.fixed:
        return Quote(current if low <= current <= high else None, low, worst.name)
    if low > high:
        return Quote(None, low, worst.name)
    if low <= current <= high and abs(normal.margin(current) - rule.target) <= rule.tolerance:
        return Quote(current, low, worst.name)
    target = normal.rate() / (1 - rule.target)
    # Margin increases monotonically. Check both neighbours and clipped edges.
    prices = {min(high, max(low, x)) for x in (floor(target), ceil(target))}
    pick = min(prices, key=lambda p: (abs(normal.margin(p) - rule.target), abs(p - current), p))
    return Quote(pick, low, worst.name)


@dataclass
class Tape:
    """A trusted revision is actionable on receipt. Only provisional quotes
    require a second independent observation for non-urgent movement."""
    price: int
    rule: Rule = Rule()
    last: int = -1
    pending: int | None = None

    def observe(self, seq, case, *, verified=False, restricted=False):
        if seq <= self.last:
            return "旧报或重复", None
        self.last = seq
        prior, self.pending = self.pending, None
        if case is None or case.cost <= 0 or case.base <= 0:
            return "缺价", None
        q = quote([case], self.price, self.rule)
        if q.price is None:
            return "越权告警", q
        if restricted and q.price < self.price:
            return "风险未解除", q
        if q.price == self.price:
            return "保持", q
        if verified or self.price < q.minimum:
            self.price = q.price
            return "立即", q
        self.pending = q.price
        if prior is None or (prior - self.price) * (q.price - self.price) <= 0:
            return "待确认", q
        # Take only the part of the change both observations support.
        self.price = max(q.minimum, sorted((prior, self.price, q.price))[1])
        self.pending = None
        return "两次同向", q


@dataclass(frozen=True)
class Channel:
    pool: str
    cost: F
    capacity: int = 1000        # successful requests per minute
    ready: bool = True
    warmup: F = F(0)            # extra ticks for moving the entire batch here
    restricted: bool = False


@dataclass(frozen=True)
class Pool:
    capacity: int = 1000        # residual capacity after other groups
    balance: int | None = None  # ticks, None explicitly means unlimited credit


@dataclass(frozen=True)
class Market:
    channels: dict[str, Channel]
    pools: dict[str, Pool]
    demand: int = 100
    runway: int = 5             # minutes
    base: F = F(1)
    retry_fee: F = F(0)         # cost per affected request before takeover
    require_takeover: bool = True
    cap: F = F(1)               # primary share, relaxed on simulated takeover
    horizon: int = 100          # planned batch size, never derived from future traffic
    improvement: F = F(1, 100)

    def __post_init__(self):
        if not (self.demand > 0 and self.runway > 0 and self.horizon > 0
                and 0 < self.cap <= 1 and 0 <= self.improvement < 1 and self.retry_fee >= 0):
            raise ValueError("invalid market")


@dataclass(frozen=True)
class Route:
    weights: tuple[tuple[str, int], ...]

    @classmethod
    def of(cls, **weights):
        if not weights or any(w <= 0 or not isinstance(w, int) for w in weights.values()):
            raise ValueError("represent only reachable channels, all weights positive")
        return cls(tuple(sorted(weights.items())))

    def shares(self):
        total = sum(w for _, w in self.weights)
        return {name: F(w, total) for name, w in self.weights}

    def label(self):
        return "+".join(f"{n}×{w}" for n, w in self.weights)


def neighbours(current, names):
    """One transfer per candidate. Weights here are exact, positive memory-mode units."""
    weights = dict(current.weights)
    result = {current}
    for donor, weight in current.weights:
        for other in sorted(names):
            if donor == other:
                continue
            for step in {1, weight}:
                new = weights.copy()
                new[donor] -= step
                if not new[donor]:
                    del new[donor]
                new[other] = new.get(other, 0) + step
                result.add(Route.of(**new))
    return sorted(result, key=lambda r: r.weights)


def candidates(current, market, *, diversify=True):
    """Keep local moves. Add at most one split for the same weight budget."""
    names = [n for n, c in market.channels.items() if c.ready and c.cost > 0 and not c.restricted]
    routes = set(neighbours(current, names))
    units = left = sum(w for _, w in current.weights)
    split = {}
    ordered = sorted(names, key=lambda n: (market.channels[n].cost, n))
    for n in ordered:
        amount = min(left, floor(units * market.cap))
        if amount > 0:
            split[n] = amount
            left -= amount
        if not left:
            # If a whole-pool outage would remove every route, reserve the
            # smallest weight unit on another pool at minimum marginal cost.
            pools = {market.channels[k].pool for k in split}
            if diversify and market.require_takeover and len(pools) == 1 and units > 1:
                # This ONE spare must carry the entire demand if the primary
                # pool disappears. A cheaper partial spare cannot do that.
                spare = next((k for k in ordered
                              if market.channels[k].pool not in pools
                              and market.channels[k].capacity >= market.demand
                              and market.channels[k].pool in market.pools
                              and market.pools[market.channels[k].pool].capacity >= market.demand),
                             None)
                if spare:
                    split[spare] = 1
                    split[n] -= 1
                    if not split[n]:
                        del split[n]
            routes.add(Route.of(**split))
            break
    return sorted(routes, key=lambda r: r.weights)


def bounded(current, market, limit=300):
    """Keep local moves when the grid must be restricted to a shortlist."""
    names = sorted(n for n, c in market.channels.items() if c.ready and c.cost > 0)
    units = sum(w for _, w in current.weights)
    if not names:
        return [current], "无可用候选"
    if len(names) == 1:
        return [current, Route.of(**{names[0]: units})], "完整"
    complete = comb(units + len(names) - 1, units) <= limit
    routes = {current}
    if not complete:
        routes.update(candidates(current, market))
        # Spend the same enumeration budget on distinct cheap suppliers
        # first. Retain local moves that use channels outside the shortlist.
        ordered = sorted(names, key=lambda n: (market.channels[n].cost, n))
        cheapest = {}
        for name in ordered:
            if not market.channels[name].restricted:
                cheapest.setdefault(market.channels[name].pool, name)
        shortlist = list(cheapest.values())
        shortlist += [n for n in ordered if n not in shortlist and not market.channels[n].restricted]
        names = []
        for n in shortlist:
            if comb(units + len(names), units) > limit:
                break
            names.append(n)
        if len(names) < 2:
            return sorted(routes, key=lambda r: r.weights), "局部"
    for split in combinations_with_replacement(names, units):
        weights = {n: split.count(n) for n in set(split)}
        if max(weights.values()) <= market.cap * units:
            routes.add(Route.of(**weights))
    return sorted(routes, key=lambda r: r.weights), "完整" if complete else "局部"


def stress(route, market, committed=None):
    """All survivors take traffic pro rata. Test both channel loss and pool loss."""
    shares = route.shares()
    committed = committed or {}
    channels = market.channels
    if max(shares.values()) > market.cap:
        raise ValueError("正常占比越界")
    for n in shares:
        c = channels.get(n)
        if not c or not c.ready or c.cost <= 0 or c.pool not in market.pools or c.warmup < 0:
            raise ValueError(f"{n} 不可用或证据不足")
    failures = {"正常": set()}
    if market.require_takeover:
        for n in shares:
            failures[f"失去渠道 {n}"] = {n}
        for p in sorted({channels[n].pool for n in shares}):
            affected = {n for n in shares if channels[n].pool == p}
            if len(affected) > 1:
                failures[f"失去供应商 {p}"] = affected
    cases = []
    for label, lost in failures.items():
        lost_share = sum((shares[n] for n in lost), F(0))
        if lost_share == 1:
            raise ValueError(f"{label} 后无人接管")
        load, spend = {}, {}
        for n, share in shares.items():
            if n in lost:
                continue
            c = channels[n]
            rpm = market.demand * share / (1 - lost_share)
            if rpm > c.capacity:
                raise ValueError(f"{label} 后渠道 {n} 超载")
            load[c.pool] = load.get(c.pool, 0) + rpm
            spend[c.pool] = spend.get(c.pool, 0) + rpm * c.cost
        for p, rpm in load.items():
            pool = market.pools[p]
            if rpm > pool.capacity:
                raise ValueError(f"{label} 后共享池 {p} 超载")
        for name in lost:
            pool = channels[name].pool
            spend[pool] = spend.get(pool, 0) + market.demand * shares[name] * market.retry_fee
        for p in sorted(spend.keys() | committed.keys()):
            pool = market.pools[p]
            due = spend.get(p, 0) * market.runway + committed.get(p, 0)
            if pool.balance is not None and due > pool.balance:
                raise ValueError(f"{label} 下 {p} 余额续航不足")
        cost = sum(spend.values()) / market.demand
        cases.append(Case(label, cost, market.base))
        if committed:
            cases.append(Case(label + "叠加切换", cost + sum(committed.values()) / market.horizon,
                              market.base))
    return cases


@dataclass
class Trial:
    route: Route
    cases: list[Case] = field(default_factory=list)
    quote: Quote | None = None
    extra: F = F(0)
    rejected: str = ""

    def batch(self, market):
        return self.cases[0].cost * market.horizon + self.extra


def evaluate(route, current, price, market, rule):
    t = Trial(route)
    old = current.shares()
    try:
        restricted = False
        committed = {}
        for name, share in route.shares().items():
            c = market.channels.get(name)
            if c is None:
                raise ValueError(f"{name} 缺渠道信息")
            added = max(0, share - old.get(name, 0))
            if c.restricted and added:
                raise ValueError(f"{name} 风险未解除，禁止增流")
            restricted |= c.restricted
            if c.warmup and added:
                committed[c.pool] = committed.get(c.pool, 0) + c.warmup * added
        t.extra = sum(committed.values(), F(0))
        t.cases = stress(route, market, committed)
        t.quote = quote(t.cases, price, rule)
        if t.quote.price is None:
            raise ValueError(f"最低需 {t.quote.minimum}，没有授权价位")
        if restricted and t.quote.price < price:
            if price > rule.ceiling:
                raise ValueError("风险未解除且现价超界")
            t.quote = Quote(price, t.quote.minimum, t.quote.binding)
    except ValueError as exc:
        t.rejected = str(exc)
    return t


def plan(current, alternatives, price, market, rule=Rule(), *, incident=False):
    """Returns proposals and rejection evidence. Never executes a change."""
    routes = sorted(set(alternatives) | {current}, key=lambda r: r.weights)
    trials = [evaluate(r, current, price, market, rule) for r in routes]
    base = next(t for t in trials if t.route == current)
    feasible = [t for t in trials if not t.rejected]
    if not feasible:
        return None, trials
    def movement(t):
        before, after = current.shares(), t.route.shares()
        return sum(abs(before.get(n, 0) - after.get(n, 0)) for n in before.keys() | after.keys()) / 2
    # Unavailable route or unsafe current price: first restore at today's price.
    urgent = incident or bool(base.rejected) or price < base.quote.minimum
    if urgent:
        def recovery_rank(t):
            return (max(0, t.quote.minimum - price), movement(t), t.batch(market), t.route.weights)
        best = min(feasible, key=recovery_rank)
        if not incident and best.quote.minimum > price:
            # Every option needs a price change. A pure market shock still
            # follows the target; raising just to the floor is for outages.
            return min(feasible, key=lambda t: (t.quote.price, t.batch(market),
                                               movement(t), t.route.weights)), trials
        restore = max(price, best.quote.minimum)
        if restore <= rule.ceiling:
            best.quote = Quote(restore, best.quote.minimum, best.quote.binding)
        return best, trials
    for t in feasible:
        if t is base:
            continue
        # A lower retail price must never conceal an unrecouped transition.
        # Without a transition fee a safer backup can justify a lower tariff
        # even when normal procurement is slightly more expensive.
        if (t.extra or t.quote.price >= base.quote.price) and (
                t.batch(market) >= base.batch(market) or
                t.batch(market) > base.batch(market) * (1 - market.improvement)):
            t.rejected = "切换净节省不足"
    best = min((t for t in feasible if not t.rejected),
               key=lambda t: (t.quote.price, t.batch(market), movement(t), t.route.weights))
    return best, trials

"""Small replay models, all inputs are synthetic. No external state."""
from dataclasses import dataclass
from fractions import Fraction as F


@dataclass(frozen=True)
class Attempt:
    key: str
    pool: str
    version: str
    expected: int  # frozen at service, in ticks; zero means explicitly free


@dataclass(frozen=True)
class Order:
    key: str
    at: int
    received: int  # amount known at acceptance. Later changes have their own arrival.
    attempts: tuple[Attempt, ...]


@dataclass(frozen=True)
class Adjustment:
    key: str
    order: str
    amount: int    # signed correction to net proceeds
    arrival: int


@dataclass(frozen=True)
class Charge:
    key: str       # upstream line id, stable across redeliveries
    attempt: str
    paid: int
    arrival: int


@dataclass(frozen=True)
class Audit:
    margin: F | None
    coverage: F | None
    paid: int
    difference: int
    excess: dict[str, int]
    overdue: dict[str, int]
    restricted: frozenset[str]
    unmatched: int
    repeated: frozenset[str]


def reconcile(orders, charges, now, *, adjustments=(), deadline=5, limit=10, anomaly=1):
    """A fixture supplies one final bill per attempt. No inferred zero fees.
    A second distinct debit is recorded, even when a credit cancels its net effect.
    """
    if min(deadline, limit, anomaly) <= 0:
        raise ValueError("positive thresholds required")
    visible = {}
    for order in orders:
        if order.at <= now and visible.setdefault(order.key, order) != order:
            raise ValueError("conflicting order")
    received = {key: order.received for key, order in visible.items()}
    corrections = {}
    for adj in adjustments:
        if adj.arrival > now:
            continue
        if adj.key in corrections:
            if corrections[adj.key] != adj:
                raise ValueError("conflicting adjustment")
            continue
        if adj.order not in visible:
            raise ValueError("unknown order adjustment")
        corrections[adj.key] = adj
        received[adj.order] += adj.amount
    if any(v < 0 for v in received.values()):
        raise ValueError("refund exceeds receipt")
    lines, paid, debits = {}, {}, {}
    for line in charges:
        if line.arrival > now:
            continue
        value = (line.attempt, line.paid)
        if line.key in lines:
            if lines[line.key] != value:
                raise ValueError("conflicting bill line")
            continue
        lines[line.key] = value
        paid[line.attempt] = paid.get(line.attempt, 0) + line.paid
        if line.paid > 0:
            debits[line.attempt] = debits.get(line.attempt, 0) + 1
    matched = income = expense = diff = 0
    excess, overdue = {}, {}
    seen, repeated = set(), set()
    for order in visible.values():
        income += received[order.key]
        complete = bool(order.attempts)
        for attempt in order.attempts:
            k, p = attempt.key, attempt.pool
            if k in seen or attempt.expected < 0 or not attempt.version:
                raise ValueError("invalid attempt identity or quote")
            seen.add(k)
            if debits.get(k, 0) > 1:
                repeated.add(p)
            if k not in paid:
                complete = False
                if now - order.at >= deadline:
                    overdue[p] = overdue.get(p, 0) + attempt.expected
                continue
            delta = paid[k] - attempt.expected
            diff += delta
            if delta > 0:
                excess[p] = excess.get(p, 0) + delta
        if complete:
            matched += received[order.key]
            expense += sum(paid[a.key] for a in order.attempts)
    frozen = repeated | {p for p, value in excess.items() if value >= anomaly}
    frozen.update(p for p, value in overdue.items() if value >= limit)
    return Audit(1 - F(expense, matched) if matched > 0 else None,
                 F(matched, income) if income > 0 else None,
                 sum(paid.values()), diff, excess, overdue, frozenset(frozen),
                 sum(v for k, v in paid.items() if k not in seen), frozenset(repeated))


@dataclass(frozen=True)
class Outcome:
    group: str
    request: str
    started: int
    arrived: int
    success: bool | None  # only gateway terminal results; None = unresolved
    attempts: int = 1      # diagnostic only; zero can mean no available channel


def verify(group, applied, outcomes, now, *, required=3, timeout=120, execution="ok"):
    """One instance + incident. Replay the original timeline to reconstruct
    unique notification intents. A failure here is a confirmed group failure
    in the synthetic fixture (strict threshold of one terminal failure).
    """
    if required < 1 or timeout <= 0 or execution not in ("ok", "unknown", "failed", "blocked"):
        raise ValueError("invalid verification inputs")
    if now < applied:
        return []
    if execution in ("blocked", "failed"):
        return [(applied, "无法处置" if execution == "blocked" else "执行失败")]
    end = applied + timeout
    notices, seen = [], {}
    consecutive = 0
    for event in sorted(outcomes, key=lambda e: (e.arrived, e.request)):
        if event.group != group or event.arrived > now or event.started < applied:
            continue
        if event.arrived < event.started:
            raise ValueError("outcome arrives before request starts")
        if execution != "ok" or event.success is None:
            continue
        if event.request in seen:
            if seen[event.request] != event.success:
                raise ValueError("contradictory final result")
            continue
        seen[event.request] = event.success
        if event.arrived > end and not notices:
            notices.append((end, "待确认"))
        if not event.success:
            if not notices or notices[-1][1] == "待确认":
                notices.append((event.arrived, "仍故障"))
            consecutive = 0
        else:
            consecutive += 1
            if consecutive >= required:
                notices.append((event.arrived, "恢复" if notices else "处置成功"))
                return notices
    if not notices and now >= end:
        notices.append((end, "待确认"))
    return notices


class Budget:
    """Single, finite episode. Serial admission only, no real gateway."""
    def __init__(self, limit, expires):
        self.limit = limit
        self.expires = expires
        self.held = {}
        self.used = 0
        self.settled = {}

    def admit(self, now, key, bound):
        if key in self.held or key in self.settled or now >= self.expires or bound is None or bound < 0:
            return False
        if self.used + sum(self.held.values()) + bound > self.limit:
            return False
        self.held[key] = bound
        return True

    def settle(self, key, loss):
        if key in self.settled:
            if self.settled[key] != loss:
                raise ValueError("conflicting settlement")
            return
        bound = self.held.pop(key)
        self.used += max(loss, 0)
        self.settled[key] = loss
        if loss > bound:
            self.expires = 0
            raise ValueError("loss exceeded bound; halt emergency admissions")

"""Reproducible synthetic experiments and a small route inspector. Python 3.10+."""
import argparse
from dataclasses import replace
from fractions import Fraction as F
from itertools import product
from random import Random

from evidence import Attempt, Charge, Order, Outcome, reconcile, verify
from policy import Case, Channel, Market, Pool, Route, Rule, Tape, bounded, candidates, neighbours, plan


def market_of(costs, **kwargs):
    names = "ABCDE"[:len(costs)]
    return Market({n: Channel(n, c) for n, c in zip(names, costs)},
                  {n: Pool() for n in names}, cap=F(7, 10), **kwargs)


def grid(names="ABC"):
    """All ten-unit splits with at most seven units per channel."""
    return [Route.of(**{n: v for n, v in zip(names, w) if v})
            for w in product(range(8), repeat=len(names)) if sum(w) == 10]


def capacity_ok(route):
    # A+B share a pool, C can only deliver 60/min, each other channel can do 100.
    w = dict(route.weights)
    largest = max(w.get("A", 0) + w.get("B", 0), w.get("D", 0), w.get("E", 0))
    return largest < 10 and 100 * w.get("C", 0) <= 60 * (10 - largest)


def compare(seed, count, constrained=False, size=3):
    """No price changes here: isolate routing. Oracle never calls the planner.
    For these markets all costs <= 25, so 30 clears the 10% floor
    even after full takeover. A common pool cannot survive losing all members.
    """
    rng = Random(seed)
    names = "ABCDE"[:size]
    routes = grid(names)
    if size >= 4:
        valid = [r for r in routes if capacity_ok(r)]
    else:
        valid = [r for r in routes if not constrained or "C" in dict(r.weights)]
    misses = [0, 0, 0, 0]
    regret = [F(0)] * 4
    max_regret = [F(0)] * 4
    for _ in range(count):
        costs = [rng.randint(4, 25) for _ in names]
        m = market_of(costs)
        if constrained or size >= 4:
            # A and B share a provider. All weights on that pool is invalid.
            m.channels["B"] = replace(m.channels["B"], pool="A")
        if size >= 4:
            m.channels["C"] = replace(m.channels["C"], capacity=60)
        current = rng.choice(valid)
        def amount(r):
            return sum(w * costs[names.index(n)] for n, w in r.weights)
        optimum = min(map(amount, valid))
        if 100 * optimum > 99 * amount(current):
            optimum = amount(current)   # same 1% gate, otherwise keep the baseline
        proposals = [neighbours(current, names), candidates(current, m, diversify=False),
                     candidates(current, m), bounded(current, m)[0]]
        for j, choices in enumerate(proposals):
            best, _ = plan(current, choices, 30, m, Rule(fixed=True))
            if best is None or best.route not in valid or best.quote.price != 30:
                raise AssertionError((current, costs, best))
            gap = F(amount(best.route) - optimum, 10)
            if gap < 0:
                raise AssertionError("inconsistent independent reference")
            if gap:
                misses[j] += 1
            regret[j] += gap
            max_regret[j] = max(max_regret[j], gap)
    return misses, regret, max_regret


def walk(costs, weights, price, fixed=False, full=False):
    m = market_of(costs)
    r = Route.of(**{n: w for n, w in zip("ABC", weights) if w})
    routes = bounded(r, m)[0] if full else candidates(r, m)
    best, trials = plan(r, routes, price, m, Rule(fixed=fixed))
    print("|候选权重|正常成本|最差成本|最低售价|提议售价|结果|")
    print("|---|---:|---:|---:|---:|---|")
    for t in trials:
        fields = ["—"] * 4
        if t.cases:
            fields[:2] = [f"{float(x)/100:.3f}" for x in
                          (t.cases[0].cost, max(c.cost for c in t.cases))]
        if t.quote:
            fields[2] = f"{t.quote.minimum/100:.2f}"
            if t.quote.price is not None:
                fields[3] = f"{t.quote.price/100:.2f}"
        status = t.rejected or ("选中" if t is best else "可行")
        print("|" + "|".join([t.route.label(), *fields, status]) + "|")
    if best:
        print(f"\n选中 {best.route.label()}，底线取决于{best.quote.binding}。")
    else:
        print("\n未找到可执行方案，告警。")


def price_series(costs, verified):
    tape = Tape(15)
    rows = []
    for i, cost in enumerate(costs):
        result, q = tape.observe(i, Case("正常", cost), verified=verified)
        rows.append((cost, q.price, tape.price, result))
    return rows


def price_metrics(rows):
    changes = breaches = 0
    prev = 15
    deviation = F(0)
    for cost, _, price, _ in rows:
        changes += price != prev
        breaches += cost * 10 > price * 9
        deviation += abs(1 - F(cost, price) - F(35, 100))
        prev = price
    return changes, breaches, float(100 * deviation / len(rows))


def bills():
    orders = [Order(str(i), 0, 20, (Attempt(str(i), "P", "v1", x),))
              for i, x in enumerate((5, 5, 25, 25))]
    charges = [Charge("line" + str(i), str(i), paid, at)
               for i, (paid, at) in enumerate(((5, 1), (5, 1), (30, 8), (30, 8)))]
    return orders, charges


def timeline(arrival=3):
    """Replan from last simulated state. Future bills are invisible to the policy."""
    orders = [Order("r", 0, 15, (Attempt("a", "B", "v1", 10),))]
    bills_later = [Charge("b", "a", 15, arrival)]
    current, price = Route.of(A=7, B=3), 15
    ticks = [
        ("起点", [10, 10, 11], False),
        ("A 涨价", [20, 10, 11], False),
        ("全线上涨", [20, 20, 20], False),
        ("C 故障，市场降价", [8, 5, 8], True),
        ("C 通过恢复观察", [8, 5, 8], False),
    ]
    for t, (event, costs, incident) in enumerate(ticks):
        audit = reconcile(orders, bills_later, t)
        market = market_of(costs)
        for name, channel in market.channels.items():
            market.channels[name] = replace(channel, ready=not (incident and name == "C"),
                                            restricted=channel.pool in audit.restricted)
        options, _ = bounded(current, market)
        winner, _ = plan(current, options, price, market, incident=incident)
        if not winner:
            yield t, event, costs, audit, None, price, None
            continue
        current, price = winner.route, winner.quote.price
        yield t, event, costs, audit, current, price, winner.quote.minimum


def report():
    print("# 自动策略离线实验记录\n")
    print("全部为合成输入。报价和成本以 0.01 为一档，例中的货币仅用于演算。")
    print("下面每组对照只改变一项规则，输入、流量和执行权限相同。\n")
    print("## 连续五次决策\n")
    print("以本次选中的配置作为下一次起点，假定写入成功。报价已核实。"
          "第 0 刻 B 的一笔业务应付 10，第 3 刻收到实扣 15 的旧账。\n")
    print("|时刻|事件|最新成本 A / B / C|已知异常|选中路由|售价|最低价|")
    print("|---:|---|---|---|---|---:|---:|")
    for t, event, costs, audit, route, price, low in timeline():
        explanation = "B 多扣 5" if audit.restricted else "待核"
        label = route.label() if route else "无解"
        print(f"|{t}|{event}|{' / '.join(map(str, costs))}|{explanation}|{label}|{price}|{low}|")
    print("\n先尝试按现价切换。所有路由都需要涨价时才跟随目标。"
          "故障期间只恢复服务，B 的旧账不按新价重估，风险未解除时禁止增加 B 的份额或依赖 B 降价。\n")
    print("## 一次分流决策\n")
    print("三个渠道的成本为 0.20、0.24、0.21。初始 A、C 权重 4 / 6，"
          "B 未启用，固定价 0.30，单路最多 70%。\n")
    walk([20, 24, 21], [4, 0, 6], 30, fixed=True)
    print("\n## 有限候选与穷举对照\n")
    print("每次只做一轮决策。权重共 10 份，三个渠道有 48 种符合占比上限的分配。"
          "穷举独立计算最低采购成本，同样要求至少节省 1%。未选到同等最低成本计一次偏差。\n")
    print("|样本|轮数|局部移动偏差|加低价候选偏差|再考虑共用供应商偏差|限量搜索偏差|"
          "平均多付档数，前 → 后|最大多付档数，前 → 后|")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for label, seed, count, correlated, size in [
            ("开发样本 163", 163, 120, False, 3),
            ("独立种子 829", 829, 500, False, 3),
            ("A、B 同供应商 1973", 1973, 500, True, 3),
            ("四渠道，C 限流 7619", 7619, 300, True, 4),
            ("五渠道，回退局部搜索 12497", 12497, 200, True, 5)]:
        misses, avg, high = compare(seed, count, correlated, size)
        print(f"|{label}|{count}|{misses[0]}|{misses[1]}|{misses[2]}|{misses[3]}|"
              f"{float(avg[0]/count):.3f} → {float(avg[-1]/count):.3f}|"
              f"{float(high[0]):.1f} → {float(high[-1]):.1f}|")
    print("\n偏差按同一批请求的单位成本计，前后为局部移动和限量搜索。故障时允许剩余渠道全接管。"
          "共享池样本中 A、B 同时失效后也须能接管。四、五渠道另有独立渠道，C 每分钟最多 60 笔，需求为 100。"
          "五渠道的 1001 种原始组合超过 300 的完整搜索预算，保留这一行观察回退后的代价。")
    print("\n## 行情抖动与真实跳价\n")
    rng = Random(351)
    paths = [("反复跳一档", [10, 11] * 6), ("跳涨后跳跌", [10, 20, 8, 8]),
             ("持续上涨", list(range(10, 25))),
             ("混合报价 351", [rng.choice([8, 10, 11, 13, 20]) for _ in range(300)])]
    print("|报价路径|执行规则|调价次数|低于毛利底线次数|偏离目标的平均绝对百分点|")
    print("|---|---|---:|---:|---:|")
    for label, path in paths:
        for quick in (True, False):
            n, failures, distance = price_metrics(price_series(path, quick))
            print(f"|{label}|{'每次立即跟价' if quick else '非紧急等两次同向'}|"
                  f"{n}|{failures}|{distance:.2f}|")
    print("\n两种规则每次都计算建议价。单次可疑波动推迟执行会牺牲跟价精度。"
          "已核实报价立即采用，未经第二次确认时只要现价破底也立即响应。\n")
    print("|成本|当次建议价|报价已核实|普通观察|普通观察的解释|")
    print("|---:|---:|---:|---:|---|")
    path = [10, 11, 10, 20, 8, 8]
    for instant, delayed in zip(price_series(path, True), price_series(path, False)):
        print(f"|{instant[0]}|{instant[1]}|{instant[2]}|{delayed[2]}|{delayed[3]}|")
    print("\n## 迟到账单和分组验证\n")
    print("4 笔请求各实收 20，历史报价依次为 5、5、25、25。后两笔实扣各 30，延至第 8 刻才到。"
          "第 5 刻起检查逾期，限额 10，额外扣费达到 1 即限制。\n")
    print("|时刻|已知实付|收入覆盖率|已核毛利|实付减历史应付|超期未核|限制增流及降价|")
    print("|---:|---:|---:|---:|---:|---:|---|")
    for t in (1, 5, 8):
        a = reconcile(*bills(), t)
        print(f"|{t}|{a.paid}|{float(a.coverage):.0%}|{float(a.margin):.1%}|"
              f"{a.difference}|{sum(a.overdue.values())}|{'是' if a.restricted else '否'}|")
    events = [Outcome("甲", str(i), 11, 12+i, True) for i in range(100)]
    events += [Outcome("乙", "none", 11, 12, False, 0)]
    events += [Outcome("丙", "late", 9, 20, True)]
    print("\n第 10 秒已确认配置生效。分组甲连续成功，乙未选到渠道，丙只有切换前的迟到请求。"
          "实验用连续 3 次成功、确认失败 1 次、120 秒期限。\n")
    for group in "甲乙丙":
        print(f"- {group}组 " + "，".join(f"第 {at} 秒{reason}" for at, reason in verify(group, 10, events, 140)))
    print("\n仅为模拟决策和通知意图，没有发送通知。假设与未覆盖范围见 [实验说明](README.md)。")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--costs", nargs=3, type=int, help="A B C cost ticks")
    parser.add_argument("--weights", nargs=3, type=int, default=[4, 4, 2])
    parser.add_argument("--price", type=int, default=15)
    parser.add_argument("--fixed", action="store_true")
    parser.add_argument("--full", action="store_true", help="list every bounded candidate")
    args = parser.parse_args()
    if args.costs is None:
        report()
    elif min(args.weights) < 0 or sum(args.weights) != 10 or min(args.costs) < 0 or args.price < 1:
        parser.error("use positive price, non-negative costs and ten units of non-negative weights")
    else:
        walk(args.costs, args.weights, args.price, args.fixed, args.full)

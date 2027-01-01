"""A2 dated event measurements. Cash and prices are from the isolated historical simulator only."""
from __future__ import annotations

from collections import Counter, defaultdict
from math import ceil, fsum, isclose, isfinite, prod
from statistics import fmean, median

from tools import strategy_risk_pair as pair
from tools.paper_forward_strategies import is_week_last_session

check = pair.check
SEMI = ("588170", "512480")
SHIELD = ("Q001", "Q003")
SIGNALS = ("drawdown_pct", "worst20_pct", "weak_mean_pct")
CATEGORIES = ("switch", "only_buy", "only_sell", "uneven", "no_fill", "retry", "off_schedule")


def _valid(values):
    return all(isfinite(v) and v > 0 for v in values)


def _measure(nav, weak, strong):
    check(len(nav) >= 21 and nav[0] == 1 and _valid(nav), "invalid_path")
    windows = [(nav[i]/nav[i-20]-1, i) for i in range(20, len(nav))]
    worst, end = min(windows)

    def mean(chosen):
        return 100*fmean(nav[i]/nav[i-1]-1 for i in chosen)

    return dict(return_pct=100*(nav[-1]-1), drawdown_pct=pair._drawdown(nav),
                worst20_pct=100*worst, worst20_end_index=end,
                weak_mean_pct=mean(weak), strong_mean_pct=mean(strong))


def downside(paths, baseline):
    """Tail days are fixed by the passive pool, never by either strategy or any shock."""
    check(set(paths) == set(SHIELD), "unexpected_pair")
    dates = paths["Q001"].days
    check(len(dates) >= 21 and tuple(sorted(set(dates))) == dates
          and all(p.days == dates and len(p.nav) == len(dates) for p in paths.values()), "unaligned_pair")
    check(set(baseline) == set(dates) and _valid(baseline.values()), "wrong_control")
    n = ceil((len(dates)-1)/10)
    returns = {i: baseline[d]/baseline[dates[i-1]]-1 for i, d in enumerate(dates) if i}
    weak = sorted(returns, key=lambda i: (returns[i], dates[i]))[:n]
    strong = sorted(returns, key=lambda i: (-returns[i], dates[i]))[:n]
    by_cost = {}
    for bps in pair.BPS:
        rows = {k: _measure(pair.cost_path(p, bps), weak, strong) for k, p in paths.items()}
        for row in rows.values():
            i = row.pop("worst20_end_index")
            row["worst20_span"] = [dates[i-19], dates[i]]
        diffs = {k: rows["Q001"][k]-rows["Q003"][k] for k in (*SIGNALS, "return_pct", "strong_mean_pct")}
        by_cost[str(bps)] = dict(values=rows, differences_pp=diffs,
                                 improved={k: diffs[k] > 0 for k in SIGNALS})
    return dict(by_cost=by_cost, tail_count=n, weak_dates=[dates[i] for i in weak],
                strong_dates=[dates[i] for i in strong],
                consistent=all(all(r["improved"].values()) for r in by_cost.values()))


def terminal_unit(code, start, end, marks, *, splits=pair.SPLITS, dividends=pair.replay.DIVIDENDS):
    """Value per unit held from trading on start to closing on end. No reinvestment."""
    check(start <= end and (end, code) in marks and _valid([marks[end, code]]), "terminal_mark")

    def units(cut):
        ratios = [v for (symbol, day), v in splits.items() if symbol == code and start < day <= cut]
        check(_valid(ratios), "invalid_split")
        return prod(ratios)

    earned = [(record, rate) for c, record, ex, _, rate, _ in dividends
              if c == code and start <= record <= ex <= end]
    check(_valid(rate for _, rate in earned), "invalid_distribution")
    income = fsum(units(record)*rate for record, rate in earned)
    value = units(end)*marks[end, code]+income
    check(_valid([value]), "terminal_value")
    return value


def _leg(fill, end, marks):
    code, price, n = fill["code"], fill["price"], fill["shares"]
    check(fill["side"] in ("buy", "sell") and code in pair.CODES and _valid([price])
          and type(n) is int and n > 0 and isfinite(fill["fee"]) and 0 <= fill["fee"] < price*n, "bad_leg")
    return terminal_unit(code, fill["day"], end, marks)/price, fill["fee"]/(price*n)


def exit_effect(fills, end, marks, bps):
    """Trading out now vs holding the same units; entry costs and prior entitlement cancel."""
    check(fills and bps in pair.BPS and len({(f["day"], f["code"]) for f in fills}) == 1
          and all(f["side"] == "sell" for f in fills), "mixed_exit")
    gross, delta = 0., 0.
    for f in fills:
        hold, fee = _leg(f, end, marks)
        check(fee+bps/10000 < 1, "excessive_fee")
        weight = f["price"]*f["shares"]
        gross += weight
        delta += weight*(1-fee-bps/10000-hold)
    return 100*delta/gross


def switch_effect(fills, end, marks, bps):
    """One unit of gross proceeds. Equal weights within outgoing and incoming baskets."""
    check(bps in pair.BPS and len(fills) in (2, 4) and len({f["code"] for f in fills}) == len(fills)
          and len({f["day"] for f in fills}) == 1, "mixed_switch")
    sold, proceeds, incoming = [], [], []
    for f in fills:
        factor, fee = _leg(f, end, marks)
        cost = fee+bps/10000
        check(cost < 1, "excessive_fee")
        if f["side"] == "sell":
            sold.append(factor)
            proceeds.append(1-cost)
        else:
            incoming.append(factor/(1+cost))
    check(len(sold) == len(incoming), "unequal_switch")
    return 100*(fmean(proceeds)*fmean(incoming)-fmean(sold))


def describe_events(rows):
    complete = [r for r in rows if r["effect_pp"] is not None]
    unique = len({r["day"] for r in complete})
    costs = {}
    for bp in pair.BPS:
        vals = [r["effect_pp"][str(bp)] for r in complete]
        check(all(isfinite(v) for v in vals), "invalid_event_value")
        costs[str(bp)] = (dict(mean_pp=fmean(vals), median_pp=median(vals),
                               worst_pp=min(vals), wins=sum(v > 0 for v in vals),
                               win_pct=100*sum(v > 0 for v in vals)/len(vals)) if vals else None)
    return dict(events=len(rows), complete=len(complete), censored=len(rows)-len(complete),
                distinct_days=unique, sufficient_dates=unique >= 5, costs=costs)


def _effects(calc, fills, end, marks):
    return {str(k): calc(fills, end, marks, k) for k in pair.BPS} if end else None


def _buckets(series, path):
    dates = path.days
    check(len(dates) >= 2 and tuple(sorted(set(dates))) == dates
          and len(path.nav) == len(dates) and _valid(path.nav)
          and [d["day"] for d in series["daily"]] == list(dates[1:])
          and len(path.daily_pnl) == len(dates)-1, "event_calendar")
    prior = dict(zip(dates[1:], dates[:-1], strict=True))
    by_day = defaultdict(list)
    for row in series["daily"]:
        check(set(row["shares"]) == set(pair.CODES)
              and all(type(n) is int and n >= 0 for n in row["shares"].values()), "bad_inventory")
    for fill in series["fills"]:
        check(fill["day"] in prior and fill["signal_day"] == prior[fill["day"]]
              and fill["code"] in pair.CODES and fill["side"] in ("buy", "sell"), "off_calendar_fill")
        by_day[fill["day"]].append(fill)
    return by_day


def left_cycles(path, series, observations, marks):
    dates = path.days
    by_day = _buckets(series, path)
    check(set(observations) == set(dates[1:]), "cycle_dates")
    active, cycles, exits = {}, [], []
    counters = Counter()
    previous = dict.fromkeys(pair.CODES, 0)
    for i, row in enumerate(series["daily"], 1):
        day = dates[i]
        check(set(observations[day]) == set(pair.CODES), "missing_cycle_observation")
        for code in pair.CODES:
            mark = observations[day][code]
            prev, held = previous[code], row["shares"][code]
            check((prev > 0) == (code in active), "cycle_inventory")
            fills = [f for f in by_day[day] if f["code"] == code]
            buys = [f for f in fills if f["side"] == "buy"]
            sales = [f for f in fills if f["side"] == "sell"]
            check(not (buys and sales) and len(fills) == len(buys)+len(sales), "cycle_direction")
            check(not mark["pending"] or mark["emergency"], "pending_outside_exit")
            check(mark["crash"] in (0, 1) and (not mark["crash"] or buys)
                  and mark["closed"] == int(prev > 0 and held == 0), "cycle_counters")
            if not prev and held:
                check(buys, "cycle_start")
                active[code] = dict(code=code, start=day, end=None, last_mark=None, sessions=0,
                                    crash_count=0, buys=0, sales=0, pnl_pp=0., state="open")
            if mark["emergency"]:
                check(not buys, "emergency_purchase")
                if not prev:
                    counters["flat_pauses"] += 1
                elif not sales:
                    check(mark["pending"] and held, "unfilled_exit")
                    counters["blocked_slot_days"] += 1
                else:
                    check(not held and not mark["pending"], "incomplete_exit")
                    counters["exit_events"] += 1
                    event = dict(day=day, code=code, orders=len(sales), horizons={})
                    for h in (5, 20):
                        last = dates[i+h] if i+h < len(dates) else None
                        event["horizons"][str(h)] = dict(day=day, end=last, effect_pp=_effects(
                            exit_effect, sales, last, marks))
                    exits.append(event)
            if code not in active:
                check(not fills and abs(path.daily_pnl[i-1][code]) < 1e-10, "pnl_while_flat")
                continue
            c = active[code]
            c["sessions"] += 1
            c["last_mark"] = day
            c["pnl_pp"] += path.daily_pnl[i-1][code]*100
            c["crash_count"] += mark["crash"]
            c["buys"] += len(buys)
            c["sales"] += len(sales)
            if not held:
                check(sales, "missing_exit")
                c.update(end=day, state="emergency" if mark["emergency"] else "profit")
                cycles.append(active.pop(code))
        previous = row["shares"]
    cycles.extend(active.values())
    totals = {}
    for label, subset in (("closed", [c for c in cycles if c["end"]]),
                          ("open", [c for c in cycles if not c["end"]]),
                          ("reserve", [c for c in cycles if c["crash_count"]]),
                          ("regular", [c for c in cycles if not c["crash_count"]])):
        totals[label] = dict(count=len(subset), pnl_pp=fsum(c["pnl_pp"] for c in subset))
    net = 100*(path.nav[-1]-path.nav[0])
    for x, y in (("closed", "open"), ("reserve", "regular")):
        check(isclose(totals[x]["pnl_pp"]+totals[y]["pnl_pp"], net, abs_tol=1e-7), "cycle_sum")
    return dict(return_pct=net, totals=totals, active_reserve_buys=sum(c["crash_count"] for c in cycles),
                profit_closures=sum(c["state"] == "profit" for c in cycles), exit_count=counters["exit_events"],
                blocked_slot_days=counters["blocked_slot_days"], flat_pauses=counters["flat_pauses"],
                exit_review={str(h): describe_events([r["horizons"][str(h)] for r in exits]) for h in (5, 20)},
                cycles=cycles, exits=exits)


def drawdown_span(nav):
    """First occurrence of the deepest drawdown, starting at the last equal high."""
    check(len(nav) >= 2 and _valid(nav), "bad_drawdown_series")
    peak = start = end = 0
    loss = 0.
    for i, v in enumerate(nav):
        if v >= nav[peak]:
            peak = i
        if v/nav[peak]-1 < loss:
            start, end, loss = peak, i, v/nav[peak]-1
    return start, end, loss


def overlap(path, daily, marks):
    start, end, loss = drawdown_span(path.nav)
    check([row["day"] for row in daily] == list(path.days[1:]), "overlap_calendar")
    exposed = joint = semi = 0
    peak_pct = 0.
    for i, row in enumerate(daily, 1):
        held = {c for c, n in row["shares"].items() if n}
        check(len(held) <= 2 and "510300" not in held, "rotation_cap")
        exposed += bool(held)
        semi += bool(held.intersection(SEMI))
        joint += set(SEMI) <= held
        weight = sum(row["shares"][c]*marks[row["day"], c] for c in SEMI)
        peak_pct = max(peak_pct, 100*weight/(path.nav[i]*pair.TOTAL))
    check(isclose(fsum(fsum(x.values()) for x in path.daily_pnl[start:end])/path.nav[start], loss,
                  abs_tol=1e-8), "peak_to_trough_attribution")
    return dict(holding_days=exposed, semiconductor_days=semi, both_days=joint,
                both_pct=100*joint/exposed if exposed else None, peak_pct=peak_pct,
                return_contribution_pp=100*fsum(path.contributions[c] for c in SEMI),
                drawdown_pct=100*loss, peak=path.days[start] if loss else None,
                trough=path.days[end] if loss else None,
                drawdown_contribution_pp=100*fsum(r[c] for r in path.daily_pnl[start:end]
                                                  for c in SEMI)/path.nav[start] if loss else None)


def rotation(path, series, observations, marks):
    dates = path.days
    check(set(observations) == set(dates[1:]), "missing_rotation_day")
    grouped = _buckets(series, path)
    counts, events, prior, calendar = Counter(), [], set(), []
    for i, row in enumerate(series["daily"], 1):
        day = dates[i]
        fills = grouped[day]
        bought = {f["code"] for f in fills if f["side"] == "buy"}
        sold = {f["code"] for f in fills if f["side"] == "sell"}
        held = {c for c, n in row["shares"].items() if n}
        check(not bought & sold and len(bought)+len(sold) == len(fills)
              and bought == held-prior and sold == prior-held, "rotation_inventory")
        info = observations[day]
        week = is_week_last_session(dates[i-1])
        check(set(info["selected"]) >= bought and (not bought or week), "unselected_purchase")
        selected = set(info["selected"])
        check(len(selected) == len(info["selected"]) <= 2
              and selected <= set(pair.CODES)-{"510300"}, "invalid_selection")
        prior = held
        if not (week or fills or info["retry"]):
            continue
        counts["scheduled"] += week
        if info["retry"]:
            kind = "retry"
        elif not week:
            kind = "off_schedule"
        elif sold and bought:
            kind = "switch" if len(bought) == len(sold) else "uneven"
        else:
            kind = "only_buy" if bought else "only_sell" if sold else "no_fill"
        counts[kind] += 1
        calendar.append(dict(day=day, signal=dates[i-1], kind=kind, scheduled=week,
                             selected=list(info["selected"]), sold=sorted(sold), bought=sorted(bought)))
        if kind == "switch":
            stop = next((d for d in dates[i:] if is_week_last_session(d)), None)
            events.append(dict(day=day, signal=dates[i-1], sold=sorted(sold), bought=sorted(bought),
                               end=stop, effect_pp=_effects(switch_effect, fills, stop, marks)))
    return dict(scheduled=counts["scheduled"], counts={k: counts[k] for k in CATEGORIES}, calendar=calendar,
                review=describe_events(events), switches=events, concentration=overlap(path, series["daily"], marks))


def switch_verdict(reviews):
    check(len(reviews) == 2, "require_both_segments")
    if not all(r["sufficient_dates"] for r in reviews):
        return "insufficient"
    return ("consistent" if all(r["costs"][str(b)]["median_pp"] > 0 for r in reviews for b in pair.BPS)
            else "not_consistent")

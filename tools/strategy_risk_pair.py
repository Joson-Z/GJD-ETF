"""A2 v1: two fixed, known historical windows. No fitting on the comparison period.

Rebuild the reduced-capital strategy in a separate in-memory replay instance.
No allocation from this diagnostic reaches a paper or real account.
"""
from __future__ import annotations

from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import date
from decimal import Context, Decimal, ROUND_FLOOR, localcontext
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import sqlite3
import statistics
import sys

from tools import paper_forward_replay as replay
from tools import strategy_robustness as original

ROOT = Path(__file__).resolve().parents[1]
HISTORY = ROOT / "data/history.sqlite"
RADAR = ROOT / "data/_scratch/market_radar/upload_backup_market_radar.sqlite"
FILES = {
    "history": "38c1a0df07ffdfa649d68ef31066fc64491527e18ef8cdcedb77d804998790c3",
    "radar": "93e1988cc238e988ad3e343d11f25d61edf062375b12ebfa5a186d267a8b15a4",
}
CORE = "f8ac44eacc21eb177328311ea18eb71b08342ec3bd60a1545ccc955cd206150f"
EXTENSION = "b185aaeb9d75805caa6bc0d339f8e8c52dbef804baa097499e9acbca63df7243"
CODES = ("588170", "512480", "515980", "562500", "510300")
PAIR = {"Q002": ("Q002_TREND_CAP_HUNTER_SHADOW", 4), "Q003": ("Q003_NAIVE_MA40_CAP", 3)}
BASE, PIVOT, END = date(2025, 6, 30), date(2025, 12, 31), date(2026, 12, 17)
SPLITS = {("515980", "2025-09-30"): 2, ("512480", "2026-07-03"): 2, ("588170", "2026-07-06"): 3}
SEED = replay.SEED
TOTAL = SEED * len(CODES)
BPS = (0, 5, 10)
WINDOW = 20
check = original.check


@dataclass(frozen=True)
class PathData:
    days: tuple[str, ...]
    nav: tuple[float, ...]
    invested: tuple[float, ...]
    traded: tuple[float, ...]
    fees: float
    fills: int
    allocation: float
    contributions: dict[str, float]
    daily_pnl: tuple[dict[str, float], ...] = ()


def _inputs():
    """Refuse version drift, open journals and redirections. Only two literal public copies."""
    result = {}
    for name, path in (("history", HISTORY), ("radar", RADAR)):
        check(path.resolve(strict=True) == path and path.is_file() and path.stat().st_nlink == 1, "input_path")
        for tail in ("-shm", "-wal", "-journal"):
            side = path.with_name(path.name+tail)
            check(not side.exists() and not side.is_symlink(), "hot_database")
        with path.open("rb") as f:
            digest = hashlib.sha256()
            for block in iter(lambda: f.read(131072), b""):
                digest.update(block)
        result[name] = digest.hexdigest()
    check(result == FILES, "new_input_version")
    check(replay.pf.full_protocol_bundle()["protocol_sha256"] == CORE and
          replay.pf.extension_protocol_bundle()["protocol_sha256"] == EXTENSION and
          tuple(replay.CODES) == CODES and TOTAL == replay.TOTAL and original.SHOCKS == BPS,
          "protocol_drift")
    return result


def _close_grid(days):
    closes = {}
    with closing(sqlite3.connect(HISTORY.as_uri()+"?mode=ro&immutable=1", uri=True)) as db:
        for code in CODES:
            rows = db.execute("SELECT day,close FROM daily WHERE symbol=? AND day BETWEEN ? AND ? ORDER BY day",
                              ("sh"+code, days[1], days[-1])).fetchall()
            check([day for day, _ in rows] == list(days[1:]), "close_calendar")
            for day, close in rows:
                check(math.isfinite(close) and close > 0, "close_price")
                closes[day, code] = close
    return closes


def _check_run(raw, days, seed):
    check(raw["kind"] == "historical_reconstruction" and type(raw["forward_days"]) is int
          and raw["forward_days"] == 0 and not raw["share_gaps"], "not_offline_strict")
    check(raw["execution"] == {"strict": True, "commission_rate": .0001, "min_commission": .1}
          and raw["execution"]["strict"] is True and raw["initial_cash"] == seed*len(CODES),
          "execution_drift")
    check(raw["core_protocol"] == CORE and raw["extension_protocol"] == EXTENSION, "protocol_drift")
    check(raw["sessions"] == len(days)-1 and raw["start_day"] == days[1] and raw["end_day"] == days[-1]
          and raw["base_day"] == days[0] and raw["checked_settlements"] == (len(days)-1)*25, "calendar")
    expected = {k: v for k, v in SPLITS.items() if days[0] < k[1] <= days[-1]}
    found = {(e["code"], e["day"]): e["ratio"] for e in raw["splits"]}
    check(found == expected and len(raw["splits"]) == len(found), "corporate_actions")


def _near(left, right, rule):
    check(math.isclose(left, right, rel_tol=0, abs_tol=.00001), rule)


def _explain(days, qty, trades, prices, dividends, nav):
    """Separate carrying a position through a split from trading on the ex-date."""
    income = defaultdict(float)
    for event in dividends:
        income[event["ex_day"], event["code"]] += event["cash"]
    history = []
    for i, day in enumerate(days[1:], 1):
        prior = days[i-1]
        gains = {}
        for code in CODES:
            held = qty[prior][code] if i > 1 else 0
            ratio = SPLITS.get((code, day), 1)
            carry = held*(ratio*prices[day, code]-prices[prior, code]) if held else 0.
            gains[code] = carry + income[day, code]
        for fill in trades[day]:
            sign = 1 if fill["side"] == "buy" else -1
            move = prices[day, fill["code"]]-fill["price"]
            gains[fill["code"]] += sign*fill["shares"]*move - fill["fee"]
        _near(math.fsum(gains.values()), (nav[i]-nav[i-1])*TOTAL, "daily_pnl")
        history.append({c: v/TOTAL for c, v in gains.items()})
    return tuple(history)


def reconstruct(raw, short_id, days, seed, closes):
    """Independent per-code share, cash, fee, lot, dividend and close-value reconciliation."""
    _check_run(raw, days, seed)
    registered = {sid[:4]: (sid, version) for sid, version, *_ in replay.pf.ALL_REGISTERED_RULES}
    check(short_id in registered and len(registered) == 5 and
          all(registered.get(k) == v for k, v in PAIR.items()), "strategy_identity")
    sid, version = registered[short_id]
    data = raw["strategies"][sid]
    daily, fills = data["daily"], data["fills"]
    check(data["version"] == version and [d["day"] for d in daily] == list(days[1:]), "strategy_dates")
    check(data["trade_count"] == len(fills) and 0 < seed <= SEED, "fills_or_seed")
    turnover = original.traded_path(list(days), fills)
    trades = defaultdict(list)
    fees = 0.
    for f in fills:
        code = f["code"]
        check(code in CODES and f["shares"] % 100 == 0, "pool_or_lot")
        fee = replay.pf.calc_trade_fee(f["price"]*f["shares"], f["side"], replay.META[code].kind,
                                      replay.EXECUTION)
        _near(f["fee"], fee, "fee_drift")
        fees += fee
        trades[f["day"]].append(f)
    check(abs(fees-data["fees"]) <= .0050001, "fee_total")
    cash, qty = dict.fromkeys(CODES, seed), dict.fromkeys(CODES, 0)
    invested = [0.]
    base_value = seed*len(CODES)
    plain = {days[0]: base_value}
    positions = {}
    for d in daily:
        day = d["day"]
        for c in CODES:
            qty[c] *= SPLITS.get((c, day), 1)
        sellable = qty.copy()
        for f in trades[day]:
            code, n = f["code"], f["shares"]
            if f["side"] == "sell":
                check(n <= sellable[code], "same_day_sale")
                sellable[code] -= n
                n = -n
            qty[code] += n
            cash[code] -= n*f["price"]+f["fee"]
            check(cash[code] >= -1e-6, "overdraft")
        check(qty == d["shares"] and set(d["equity_per_code"]) == set(CODES), "inventory")
        assets = {c: qty[c]*closes[day, c] for c in CODES}
        for c in CODES:
            _near(cash[c]+assets[c], d["equity_per_code"][c], "slot_mark")
        _near(sum(cash.values()), d["cash"], "closing_cash")
        _near(sum(assets.values())+d["cash"], d["equity"], "closing_equity")
        plain[day] = d["equity"]
        positions[day] = qty.copy()
        invested.append(sum(assets.values())/TOTAL)

    dividends = replay._with_dividends(plain, positions)
    check(dividends == data["with_dividends"], "dividend_drift")
    reserve = TOTAL-base_value
    nav = tuple((dividends["equity_by_day"][d]+reserve)/TOTAL for d in days)
    # The dividend ledger stores amounts to six decimal places. Check the funded
    # base and cash reserve first, then use the exact unit index at inception.
    check(math.isclose(nav[0], 1., rel_tol=0., abs_tol=1e-14), "opening_balance")
    nav = (1., *nav[1:])
    check(all(math.isfinite(v) and v > 0 and 0 <= risk <= v+1e-9
              for v, risk in zip(nav, invested, strict=True)), "invalid_risk_path")
    contrib = {c: (daily[-1]["equity_per_code"][c]-seed)/TOTAL for c in CODES}
    for payment in dividends["events"]:
        contrib[payment["code"]] += payment["cash"]/TOTAL
    _near(sum(contrib.values())*TOTAL, (nav[-1]-1)*TOTAL, "attribution")
    history = _explain(days, positions, trades, closes, dividends["events"], nav)
    for code in CODES:
        _near(math.fsum(r[code] for r in history)*TOTAL, contrib[code]*TOTAL, "asset_pnl")
    return PathData(tuple(days), nav, tuple(invested), tuple(v/TOTAL for v in turnover),
                    fees/TOTAL, len(fills), seed/SEED, contrib, history)


def sigma(curve):
    check(len(curve) >= 3 and all(math.isfinite(v) and v > 0 for v in curve), "invalid_returns")
    risk = statistics.stdev(y/x-1 for x, y in zip(curve, curve[1:]))
    check(math.isfinite(risk) and risk > 0, "zero_or_invalid_risk")
    return risk


def budgets(curves, *, seed=SEED):
    """Estimated one-day risk only. No evaluation returns, ex-post matching or leverage."""
    return pair_budgets(curves, "Q002", seed=seed)


def pair_budgets(curves, challenger, *, seed=SEED):
    """Frozen forecast rule shared by two separately registered comparisons against Q003."""
    keys = (challenger, "Q003")
    check(challenger in ("Q001", "Q002") and set(curves) == set(keys)
          and len({len(c) for c in curves.values()}) == 1, "unaligned_estimates")
    risks = {s: sigma(curves[s]) for s in keys}
    target = min(risks.values())
    amounts = {}
    for s in keys:
        with localcontext(Context(prec=50)):
            value = Decimal(str(seed))*Decimal(str(target))/Decimal(str(risks[s]))
            amounts[s] = float(value.quantize(Decimal(".01"), rounding=ROUND_FLOOR))
        check(0 < amounts[s] <= seed, "unusable_budget")
    return risks, amounts


def _isolated(seed):
    """Import a private replay module. Never patch real strategy constants or module globals."""
    check(0 < seed <= SEED, "invalid_capital")
    spec = importlib.util.spec_from_file_location("_paired_capital_replay", replay.__file__)
    engine = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(engine)
    engine.SEED, engine.TOTAL = seed, seed*len(CODES)
    return engine


def calibrate():
    engine, event = original.split_study_engine(HISTORY, RADAR, BASE, PIVOT)
    raw = engine.replay(HISTORY, PIVOT, BASE)
    original.analyze(raw)
    days = [BASE.isoformat(), *replay._window(PIVOT, BASE)[1]]
    check(len(days) == 127 and days[-1] == PIVOT.isoformat(), "estimation_calendar")
    closes = _close_grid(days)
    training = {s: reconstruct(raw, s, days, SEED, closes).nav for s in PAIR}
    risks, funds = budgets(training)
    return funds, dict(first=days[1], last=days[-1], sessions=len(days)-1, checked_split=event["effective"],
                       daily_volatility_pct={s: v*100 for s, v in risks.items()},
                       predicted_daily_pct={s: 100*risks[s]*funds[s]/SEED for s in PAIR},
                       initial_allocation_pct={s: 100*v/SEED for s, v in funds.items()},
                       estimation_path_sha256=hashlib.sha256(json.dumps(training, sort_keys=True).encode()).hexdigest())


def _evaluate(funds):
    days = [PIVOT.isoformat(), *replay._window(END, PIVOT)[1]]
    check(len(days) == 233 and days[-1] == END.isoformat(), "evaluation_calendar")
    closes = _close_grid(days)
    alternatives = {}
    for seed in sorted(set(funds.values()) | {SEED}):
        # Starting cash changes in this process-local research copy only. Use the two target rules only for scoring.
        engine = replay if seed == SEED else _isolated(seed)
        raw = engine.replay(HISTORY, END, PIVOT)
        if seed == SEED:
            original.analyze(raw)
        for i in (60, 120):
            partial = engine.replay(HISTORY, date.fromisoformat(days[i]), PIVOT)
            _check_run(partial, days[:i+1], seed)
            original.check_prefix(raw, partial)
        alternatives[seed] = {
            s: reconstruct(raw, s, days, seed, closes) for s in PAIR if seed == SEED or funds[s] == seed
        }
    return {s: alternatives[funds[s]][s] for s in PAIR}, alternatives[SEED], [days[i] for i in (60, 120)]


def cost_path(path, bps):
    """Secondary scenarios hold fills unchanged. The primary comparison always has native costs."""
    check(bps in BPS and len(path.traded) == len(path.nav) and path.traded[0] == 0 and
          all(a <= b for a, b in zip(path.traded, path.traded[1:])), "cost_path")
    values = tuple(a-b*bps/10000 for a, b in zip(path.nav, path.traded, strict=True))
    check(all(math.isfinite(v) and v > 0 for v in values), "costs_deplete_path")
    return values


def _drawdown(nav):
    high, lowest = nav[0], 0.
    for value in nav:
        high = max(high, value)
        lowest = min(lowest, value/high-1)
    return 100*lowest


def describe(path, unscaled):
    nav = path.nav
    check(path.days == unscaled.days and len(nav) == len(path.days)
          and nav[0] == 1 and unscaled.nav[0] == 1, "unaligned_bases")
    costs = {}
    for b in BPS:
        values = cost_path(path, b)
        costs[str(b)] = dict(return_pct=100*(values[-1]-1), drawdown_pct=_drawdown(values))
    linear = path.allocation*(unscaled.nav[-1]-1)
    return dict(initial_allocation_pct=path.allocation*100, unscaled_return_pct=(unscaled.nav[-1]-1)*100,
                linear_proxy_pct=linear*100, lot_replay_minus_linear_pp=(nav[-1]-1-linear)*100,
                gross_turnover_pct=100*path.traded[-1], fees_bp=path.fees*10000, fills=path.fills,
                mean_exposure_pct=100*statistics.fmean(a/v for a, v in zip(path.invested[1:], nav[1:], strict=True)),
                daily_volatility_pct=100*sigma(nav), costs=costs,
                contribution_pp={k: v*100 for k, v in path.contributions.items()})


def paired_windows(left, right):
    """11 complete windows plus one visible stub. Return signs use unrounded changes."""
    days, a, b = left.days, left.nav, right.nav
    check(days == right.days and len(days) == len(a) == len(b) and len(days) > WINDOW
          and list(days) == sorted(set(days)), "unaligned_windows")
    blocks = []
    for start in range(0, len(days)-1, WINDOW):
        stop = min(start+WINDOW, len(days)-1)
        ra, rb = a[stop]/a[start]-1, b[stop]/b[start]-1
        blocks.append(dict(start=days[start+1], end=days[stop], days=stop-start,
                           q002_pct=ra*100, q003_pct=rb*100, gap_pp=(ra-rb)*100))
    full = [w for w in blocks if w["days"] == WINDOW]
    best = max(full, key=lambda w: w["gap_pp"])
    x, y = (math.prod(1+w[k]/100 for w in blocks if w is not best) for k in ("q002_pct", "q003_pct"))
    return dict(full_windows=len(full), wins=sum(w["gap_pp"] > 0 for w in full),
                omitted_end=best["end"], without_best_pp=100*(x-y), rows=blocks)


def judge(rows, windows):
    a, b = rows["Q002"], rows["Q003"]
    check(windows["full_windows"] == 11 and len(windows["rows"]) == 12 and
          [r["days"] for r in windows["rows"]] == [20]*11+[12], "incomplete_window_count")
    ratio = a["daily_volatility_pct"]/b["daily_volatility_pct"]
    gap = {k: a["costs"][k]["return_pct"]-b["costs"][k]["return_pct"] for k in ("0", "5", "10")}
    dd = a["costs"]["0"]["drawdown_pct"]-b["costs"]["0"]["drawdown_pct"]
    check(all(math.isfinite(v) for v in (ratio, dd, windows["without_best_pp"], *gap.values())),
          "invalid_comparison")
    gates = dict(risk_close=.90 <= ratio <= 1.10, positive_at_all_costs=min(gap.values()) > 0,
                 no_deeper_drawdown=dd >= 0, majority=windows["wins"] >= 6,
                 robust_to_best_window=windows["without_best_pp"] > 0)
    return dict(realized_risk_ratio=ratio, gap_pp=gap, drawdown_gap_pp=dd, gates=gates,
                decision="new_sample_only" if all(gates.values()) else "insufficient_support")


def event_check(paths, windows):
    """Follow-up audit, outside the prespecified gates. All numbers are percentage points."""
    left, right = (paths[k] for k in PAIR)
    i = left.days.index(windows["omitted_end"])
    start = i-WINDOW
    check(start >= 0 and left.days == right.days and len(left.daily_pnl) == len(right.daily_pnl) ==
          len(left.days)-1, "event_coverage")
    drivers = {}
    split_days = []
    for code in CODES:
        def impact(path):
            return 100*math.fsum(row[code] for row in path.daily_pnl[start:i])/path.nav[start]
        drivers[code] = impact(left)-impact(right)
        for (symbol, day), factor in SPLITS.items():
            if symbol != code or day not in left.days[start+1:i+1]:
                continue
            pos = left.days.index(day)-1
            entry = dict(day=day, code=code, ratio=factor)
            for sid, path in paths.items():
                entry[sid] = 100*path.daily_pnl[pos][code]/path.nav[start]
            entry["gap_pp"] = entry["Q002"]-entry["Q003"]
            split_days.append(entry)
    best = next(w for w in windows["rows"] if w["end"] == windows["omitted_end"])
    _near(math.fsum(drivers.values()), best["gap_pp"], "window_decomposition")
    return dict(window_gap_by_code=drivers, split_rows=sorted(split_days, key=lambda r: r["day"]),
                split_rows_total_pp=math.fsum(r["gap_pp"] for r in split_days))


def run():
    before = _inputs()
    funds, estimate = calibrate()  # Always finalise initial budgets before opening the test replay.
    matched, full, cuts = _evaluate(funds)
    stats = {s: describe(matched[s], full[s]) for s in PAIR}
    windows = paired_windows(matched["Q002"], matched["Q003"])
    result = judge(stats, windows)
    check(before == _inputs(), "changed_inputs")
    return dict(version="a2-pair-v1", kind="known_history", forward_days=0, approved_for_trading=False,
                calibration=estimate, test=dict(first=matched["Q002"].days[1], last=END.isoformat(),
                sessions=len(matched["Q002"].days)-1, matched=stats, prefix_dates=cuts),
                windows=windows, comparison=result, follow_up=event_check(matched, windows),
                inputs=before, core_protocol=CORE, extension_protocol=EXTENSION)


def main(argv=None):
    if (sys.argv[1:] if argv is None else argv) != ["--run-history"]:
        print("Expected --run-history. No account, network or file arguments.", file=sys.stderr)
        return 2
    try:
        result = run()
    except (ValueError, TypeError, ArithmeticError, OSError, RuntimeError, sqlite3.Error, KeyError) as exc:
        print("A2 check stopped: "+type(exc).__name__, file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Read-only diagnostics for a five-strategy replay. No tuning, publication or live orders."""
from __future__ import annotations

import argparse
import importlib.util
import json
import math
import sqlite3
import statistics
from collections import defaultdict
from contextlib import closing
from datetime import date
from decimal import Decimal
from itertools import combinations
from pathlib import Path

from tools import paper_forward_replay as replay

SHOCKS = (0, 5, 10)
MIXES = {
    "equal_five": dict.fromkeys(("Q001", "Q002", "Q003", "Q004", "Q005"), 1/5),
    "equal_families": {"Q001": 1/9, "Q002": 1/9, "Q003": 1/9, "Q004": 1/3, "Q005": 1/3},
}


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def metrics(curve):
    """Percent changes on a positive total-return path, including the initial close."""
    check(len(curve) > 1 and all(math.isfinite(v) and v > 0 for v in curve), "invalid_curve")
    peak, dd, age, longest = curve[0], 0.0, 0, 0
    for value in curve[1:]:
        peak = max(peak, value)
        dd = min(dd, value/peak-1)
        age = age+1 if value < peak else 0
        longest = max(longest, age)
    return {"return_pct": round(100*(curve[-1]/curve[0]-1), 4), "max_drawdown_pct": round(100*dd, 4),
            "longest_underwater": longest}


def traded_path(days, fills):
    check(days == sorted(set(days)), "date_mismatch")
    prior = dict(zip(days[1:], days))
    turnover = defaultdict(float)
    for fill in fills:
        d = fill["day"]
        check(d in prior and prior[d] == fill["signal_day"], "wrong_execution_day")
        check(fill["side"] in ("buy", "sell") and math.isfinite(fill["price"]) and fill["price"] > 0 and
              type(fill["shares"]) is int and fill["shares"] > 0, "bad_execution")
        turnover[d] += fill["price"]*fill["shares"]
    total = 0.0
    cumulative = []
    for d in days:
        total += turnover[d]
        cumulative.append(total)
    return cumulative


def stress_metrics(curve, cumulative):
    return {str(bps): metrics([v - traded*bps/10000 for v, traded in zip(curve, cumulative, strict=True)])
            for bps in SHOCKS}


def shocks(days, curve, fills):
    """Fixed executions, no reinvestment. Incremental costs on both sides, on the fill date."""
    check(len(days) == len(curve), "date_mismatch")
    cumulative = traded_path(days, fills)
    return {"fills": len(fills), "gross_traded_over_start_pct": round(cumulative[-1]/curve[0]*100, 3),
            "extra_bps": stress_metrics(curve, cumulative)}


def sensitivity(curve):
    """Ex-post concentration diagnostics only. No way to know the best days ex ante."""
    returns = [b/a-1 for a, b in zip(curve, curve[1:])]
    best = sorted((r for r in returns if r > 0), reverse=True)[:5]
    remaining = math.prod(1+r for r in returns) / math.prod(1+r for r in best)
    out = {"gain_days_removed": len(best), "best_five_flat_pct": round(100*(remaining-1), 4)}
    for window in (20, 60):
        windows = [100*(curve[i]/curve[i-window]-1) for i in range(window, len(curve))]
        out[f"worst_{window}_pct"] = round(min(windows), 4) if windows else None
    return out, returns


def mix(paths, weights):
    """Each sleeve starts at one unit and drifts. Never reset weights at a later close."""
    check(set(paths) == set(weights) and all(w >= 0 for w in weights.values())
          and math.isclose(sum(weights.values()), 1, abs_tol=1e-12), "bad_mix")
    lengths = {len(p[field]) for p in paths.values() for field in ("nav", "assets", "traded")}
    check(len(lengths) == 1 and min(lengths) > 1, "unaligned_paths")
    check(all(p["nav"][0] == 1 and p["traded"][0] == 0 for p in paths.values()), "not_rebased")
    return {field: [math.fsum(weights[k]*paths[k][field][i] for k in weights)
                    for i in range(min(lengths))] for field in ("nav", "assets", "traded")}


def with_cash(path, fraction):
    check(0 <= fraction <= 1, "no_leverage")
    return {"nav": [1+fraction*(v-1) for v in path["nav"]],
            "assets": [fraction*v for v in path["assets"]],
            "traded": [fraction*v for v in path["traded"]]}


def exposure(path):
    """Market value divided by total equity including distributions, after each session."""
    ratios = []
    for value, assets in zip(path["nav"][1:], path["assets"][1:], strict=True):
        check(math.isfinite(value) and value > 0 and -1e-8 <= assets <= value+1e-8, "bad_exposure")
        ratios.append(assets/value)
    return statistics.fmean(ratios)


def exposure_control(path, target):
    """Ex-post scale to the lower mean exposure. Never feed this number to a strategy."""
    check(0 <= target <= exposure(path), "unreachable_exposure")
    lo, hi = 0., 1.
    for _ in range(48):
        mid = (lo+hi)/2
        if exposure(with_cash(path, mid)) < target:
            lo = mid
        else:
            hi = mid
    return hi


def mix_report(days, path, allocation=1.):
    curve = path["nav"]
    check(len(days) == len(curve), "date_mismatch")
    groups = {}
    for i, day in enumerate(days[1:], 1):
        d = date.fromisoformat(day)
        quarter = f"{d.year}Q{(d.month-1)//3+1}"
        groups.setdefault(quarter, [curve[i-1]]).append(curve[i])
    return dict(initial_invested_pct=round(allocation*100, 4),
                mean_exposure_pct=round(exposure(path)*100, 4),
                gross_traded_over_start_pct=round(path["traded"][-1]*100, 4),
                extra_bps=stress_metrics(curve, path["traded"]),
                quarterly={q: dict(days=len(v)-1, **metrics(v)) for q, v in groups.items()},
                **sensitivity(curve)[0])


def compare_mixes(days, paths):
    sleeves = {name: mix(paths, weights) for name, weights in MIXES.items()}
    output = {name: mix_report(days, path) for name, path in sleeves.items()}
    low, high = sorted(sleeves, key=lambda k: exposure(sleeves[k]))
    target = exposure(sleeves[low])
    fraction = exposure_control(sleeves[high], target)
    scaled = with_cash(sleeves[high], fraction)
    check(abs(exposure(scaled)-target) < 1e-10, "exposure_control")
    output["matched"] = dict(scaled_from=high, matched_to=low,
                             **mix_report(days, scaled, fraction))
    return output


def analyze(raw):
    check(raw["kind"] == "historical_reconstruction" and raw["forward_days"] == 0
          and raw["execution"]["strict"] is True and not raw["share_gaps"], "unverified_replay")
    expected = {sid: version for sid, version, *_ in replay.pf.ALL_REGISTERED_RULES}
    check({s: v["version"] for s, v in raw["strategies"].items()} == expected, "wrong_rules")
    check(raw["core_protocol"] == replay.pf.full_protocol_bundle()["protocol_sha256"]
          and raw["extension_protocol"] == replay.pf.extension_protocol_bundle()["protocol_sha256"],
          "wrong_protocol")
    _, days = replay._window(date.fromisoformat(raw["end_day"]), date.fromisoformat(raw["base_day"]))
    check(raw["start_day"] == days[0] and raw["sessions"] == len(days)
          and raw["checked_settlements"] == len(days)*len(expected)*len(replay.CODES), "missing_sessions")
    dates = [raw["base_day"], *days]
    daily_returns = {}
    result, sleeves = {}, {}
    for sid in sorted(expected):
        row = raw["strategies"][sid]
        check([d["day"] for d in row["daily"]] == days and row["trade_count"] == len(row["fills"]),
              "path_incomplete")
        check(all(fill["code"] in replay.CODES for fill in row["fills"]), "wrong_pool")
        calculated = replay._with_dividends(
            {dates[0]: replay.TOTAL, **{d["day"]: d["equity"] for d in row["daily"]}},
            {d["day"]: d["shares"] for d in row["daily"]})
        check(row["with_dividends"] == calculated, "dividend_reconciliation")
        path = calculated["equity_by_day"]
        curve = [path[d] for d in dates]
        costs = shocks(dates, curve, row["fills"])
        check(all(abs(costs["extra_bps"]["0"][k]-calculated[k]) <= .0001
                  for k in ("return_pct", "max_drawdown_pct")), "reconciliation")
        key = sid[:4]
        sleeves[key] = dict(nav=[v/curve[0] for v in curve],
                            assets=[0.]+[(d["equity"]-d["cash"])/curve[0] for d in row["daily"]],
                            traded=[v/curve[0] for v in traded_path(dates, row["fills"])])
        stats, daily_returns[key] = sensitivity(curve)
        result[key] = {**costs, **stats, "exposure_pct": row["average_exposure_pct"]}
    similarities = {}
    for a, b in combinations(result, 2):
        x, y = daily_returns[a], daily_returns[b]
        correlation = (statistics.correlation(x, y) if len(set(x)) > 1 and len(set(y)) > 1 else None)
        similarities[a+"/"+b] = round(correlation, 4) if correlation is not None else None
    peers = {}
    for name in ("510300", "equal5", "equal5_38pct"):
        path = raw["benchmarks"][name]["with_dividends"]["equity_by_day"]
        check(set(path) == set(dates), "benchmark_dates")
        peers[name] = metrics([path[d] for d in dates])
    return dict(kind="offline_stress", forward_days=0, start=days[0], end=days[-1], sessions=len(days),
                strategies=result, baseline_cost_peers=peers, correlations=similarities,
                weights=MIXES, portfolios=compare_mixes(dates, sleeves),
                assumptions=["历史回放，不计入正式前瞻。历史数据可能含事后修订。",
                             "已核实分红计入收益，额外摩擦按每笔双向成交分别计提，固定成交路径。",
                             "组合按期初份额合成，不重设权重，不模拟小额账户整手约束。均仓对照事后求解，禁止用于实盘信号。",
                             "最佳五个正收益日置零只用于识别收益集中度，无法预知，不作为交易信号。"])


def split_study_engine(history, ledger, base, end):
    """Specific, read-only 2025 cross-check. A separate research instance owns the event map."""
    from tools import market_radar_store as store

    code, register, effective = "515980", "2025-09-29", "2025-09-30"
    check(str(base) == "2025-06-30" and effective <= str(end) <= "2025-12-31", "study_range")
    warm, sessions = replay._window(end, base)
    days = warm+sessions
    with store.reader(ledger) as db, closing(sqlite3.connect(
            history.resolve().as_uri()+"?mode=ro", uri=True)) as ref:
        last = db.execute("SELECT max(day) FROM daily_raw WHERE code=?", (code,)).fetchone()[0]
        prices, events, error = store.verify_series(db, code, last)
        actions = [(e.kind, e.register_day, e.effective_day, e.value) for _, _, e in events
                   if days[0] <= e.effective_day <= days[-1]]
        check(actions == [("split", register, effective, "2")], "split_unconfirmed")
        units = store.unit_rows(db)
        observed = ref.execute("""SELECT d.day,d.open,d.close,d.high,d.low,u.shares
            FROM daily d JOIN units u ON d.day=u.day
            WHERE d.symbol=? AND u.code=? AND d.day BETWEEN ? AND ? ORDER BY d.day""",
                               ("sh"+code, code, days[0], days[-1])).fetchall()
        check([row[0] for row in observed] == days, "split_session_gap")
        for day, *bar, amount in observed:
            check(tuple(Decimal(str(x))*1000 for x in bar) == prices[day][1][:4], "split_price_gap")
            check(units[code, day][1:3] == ("ok", amount), "split_units_gap")
        before = days[days.index(register)-1]
        jump = units[code, register][2]/units[code, before][2]
        check(1.9 < jump < 2.1 and days[days.index(register)+1] == effective, "wrong_split_session")
        adjusted = store.adj_rows(db, code)
        for day, factor in [(register, "0.5"), (effective, "1")]:
            key, _, scale, offset = json.loads(adjusted[day][1][-1])
            check(key == "qfqday" and Decimal(scale) == Decimal(factor) and Decimal(offset) == 0,
                  "split_cross_check")
    spec = importlib.util.spec_from_file_location("_isolated_replay_2025", replay.__file__)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.SPLITS = {**module.SPLITS, (code, effective): (register, 2)}
    return module, dict(code=code, register=register, effective=effective, ratio=2,
                        checked_sessions=len(days), max_error=str(error), historical_only=True)


def check_prefix(full, shorter):
    cut = shorter["end_day"]
    check(shorter["base_day"] == full["base_day"] and cut < full["end_day"]
          and set(full["strategies"]) == set(shorter["strategies"]), "prefix_range")
    for sid, long in full["strategies"].items():
        short = shorter["strategies"][sid]
        for field in ("daily", "fills"):
            check([r for r in long[field] if r["day"] <= cut] == short[field],
                  f"prefix_{field}:{sid[:4]}")
        path = long["with_dividends"]["equity_by_day"]
        check({d: v for d, v in path.items() if d <= cut} == short["with_dividends"]["equity_by_day"],
              f"prefix_distributions:{sid[:4]}")


def run(history, base, end, *, ledger=None, verify_prefixes=False):
    engine, evidence = replay, None
    if ledger:
        engine, evidence = split_study_engine(history, ledger, base, end)
    raw = engine.replay(history, end, base)
    report = analyze(raw)
    if evidence:
        check(raw["splits"] == [dict(code=evidence["code"], day=evidence["effective"], ratio=2)],
              "study_event_mismatch")
        report["supplemental_split"] = evidence
    if verify_prefixes:
        dates = [row["day"] for row in next(iter(raw["strategies"].values()))["daily"]]
        cuts = set(dates[59:-1:60])
        for event in raw["splits"]:
            i = dates.index(event["day"])
            cuts.update(dates[max(i-1, 0):min(i+1, len(dates)-1)])
        for day in sorted(cuts):
            check_prefix(raw, engine.replay(history, date.fromisoformat(day), base))
        report["prefixes_checked"] = sorted(cuts)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history-db", type=Path, required=True)
    parser.add_argument("--base", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--verify-prefixes", action="store_true")
    parser.add_argument("--confirm-2025-split-from", type=Path,
                        help="Independent verified radar SQLite copy for the 2025 H2 study only")
    args = parser.parse_args()
    report = run(args.history_db, args.base, args.end, ledger=args.confirm_2025_split_from,
                 verify_prefixes=args.verify_prefixes)
    print(json.dumps(report, ensure_ascii=False, allow_nan=False, indent=2))


if __name__ == "__main__":
    main()

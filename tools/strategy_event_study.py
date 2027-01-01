"""Run the fixed A2 event protocol. Strict local public history, no ledger writes or order output."""
from __future__ import annotations

import hashlib
import json
from datetime import date
import sys

from tools import paper_forward_strategies as rules
from tools import strategy_events as events
from tools import strategy_risk_pair as pair

check = pair.check
IDS = {sid[:4]: sid for sid, *_ in pair.replay.pf.ALL_REGISTERED_RULES}
PROTOCOL = "A2-events-v1"
PLAN = "91bf11c"
SLICES = ((pair.BASE, pair.PIVOT, 126), (pair.PIVOT, pair.END, 232))


def _trace(engine, base, end):
    """Observe immutable before/after state. Never replace production module globals."""
    check(engine is not pair.replay and engine.SEED == pair.SEED, "isolated_full_capital_required")
    original = engine._settle
    q4, q5 = {}, {}

    def watch(states, before, current, day, context):
        sid = next(iter(states.values())).strategy_id
        signal = before["510300"][-1].timestamp
        check(all(bars[-1].timestamp == signal < day and bars[-1].shares is None for bars in before.values()),
              "lookahead_in_signal")
        if sid == IDS["Q004"]:
            q4[day] = {}
        elif sid == IDS["Q005"]:
            ranking = rules.rank_q005_candidates(before, pair.CODES)
            check(ranking["signal_day"] == signal, "rotation_signal_day")
            q5[day] = dict(selected=ranking["selected"], retry=any(
                s.extra_meta_dict().get("q005", {}).get("pending_exit", False) for s in states.values()))
        for c, after, fills in original(states, before, current, day, context):
            prior = states[c]
            if sid == IDS["Q004"]:
                plan = engine.pf.compute_next_day_plan(prior, before[c], day, context, engine.META[c].decimals)
                check(plan["signal_day"] == signal and plan["target_day"] == day, "left_signal_day")
                a, b = (s.extra_meta_dict().get("q004", {}) for s in (prior, after))
                emergency = plan["macro_label"] == "Q004:emergency_exit"
                crash = b["crash_add_count"]-a.get("crash_add_count", 0)
                expected = int(any(o.get("tranche_kind") == "crash" and o["action"] == "limit_buy"
                                   for o in plan["orders"]) and any(f["side"] == "buy" for f in fills))
                check(crash == expected and (not b["pending_exit_mode"] or emergency), "reserve_or_exit")
                check(not (emergency and prior.total_shares()) or any(
                    o["action"] == "open_sell" for o in plan["orders"]), "exit_plan")
                q4[day][c] = dict(emergency=emergency, pending=b["pending_exit_mode"], crash=crash,
                                  closed=b["completed_cycles"]-a.get("completed_cycles", 0))
            elif sid == IDS["Q005"]:
                a, b = (s.extra_meta_dict().get("q005", {}) for s in (prior, after))
                changes = b["position_change_count"]-a.get("position_change_count", 0)
                rebalance = b["rebalance_count"]-a.get("rebalance_count", 0)
                check(changes == len(fills) and rebalance == int(
                    c != "510300" and rules.is_week_last_session(signal)), "rotation_counters")
            yield c, after, fills

    engine._settle = watch
    try:
        raw = engine.replay(pair.HISTORY, end, base)
    finally:
        engine._settle = original
    return raw, q4, q5


def _prefixes(engine, raw, dates, seed):
    check(len(dates) > 121, "short_history")
    for n in (60, 120):
        partial = engine.replay(pair.HISTORY, date.fromisoformat(dates[n]), date.fromisoformat(dates[0]))
        pair._check_run(partial, dates[:n+1], seed)
        pair.original.check_prefix(raw, partial)
    return [dates[60], dates[120]]


def _all_overlap(raw, dates):
    histogram = [0]*6
    for i, day in enumerate(dates[1:]):
        held = []
        for sid in IDS.values():
            row = raw["strategies"][sid]["daily"][i]
            check(row["day"] == day, "dates_for_overlap")
            held.append(any(row["shares"][c] > 0 for c in events.SEMI))
        histogram[sum(held)] += 1
    check(sum(histogram) == len(dates)-1, "overlap_days")
    return dict(all_five=histogram[5], number_exposed_days=histogram)


def _base_run(base, end, size):
    if base == pair.BASE:
        engine, evidence = pair.original.split_study_engine(pair.HISTORY, pair.RADAR, base, end)
        check(evidence["effective"] == "2025-09-30", "split_2025")
    else:
        engine = pair._isolated(pair.SEED)
    dates = (base.isoformat(), *engine._window(end, base)[1])
    check(len(dates) == size+1 and dates[-1] == end.isoformat(), "wrong_segment")
    raw, q4, q5 = _trace(engine, base, end)
    pair.original.analyze(raw)
    cuts = _prefixes(engine, raw, dates, pair.SEED)
    closes = pair._close_grid(dates)
    paths = {sid: pair.reconstruct(raw, sid, dates, pair.SEED, closes) for sid in IDS}
    metrics = raw["strategies"]
    result = dict(base=dates[0], start=dates[1], end=dates[-1], sessions=size, prefixes=cuts,
                  settlement_checks=raw["checked_settlements"], h00300=raw["benchmarks"]["H00300"]["available"],
                  overlap=_all_overlap(raw, dates),
                  left=events.left_cycles(paths["Q004"], metrics[IDS["Q004"]], q4, closes),
                  rotation=events.rotation(paths["Q005"], metrics[IDS["Q005"]], q5, closes))
    control = raw["benchmarks"]["equal5"]["with_dividends"]["equity_by_day"]
    return result, {s: paths[s] for s in events.SHIELD}, control


def _shield(training, original, control):
    risks, budgets = pair.pair_budgets({k: v.nav for k, v in training.items()}, "Q001")
    dates = original["Q003"].days
    check(all(p.days[-1] == dates[0] for p in training.values()), "overlap_in_calibration")
    alternatives = {}
    comparisons = {}
    for k, seed in budgets.items():
        if seed == pair.SEED:
            p = original[k]
        else:
            engine = pair._isolated(seed)
            raw = engine.replay(pair.HISTORY, pair.END, pair.PIVOT)
            _prefixes(engine, raw, dates, seed)
            p = pair.reconstruct(raw, k, dates, seed, pair._close_grid(dates))
        alternatives[k] = p
        comparisons[k] = dict(training_sigma_pct=100*risks[k], predicted_pct=100*risks[k]*p.allocation,
                              initial_pct=100*p.allocation, realized_pct=100*pair.sigma(p.nav),
                              mean_exposure_pct=100*pair.original.exposure({"nav": p.nav, "assets": p.invested}),
                              unscaled_return_pct=100*(original[k].nav[-1]-1),
                              unscaled_drawdown_pct=pair._drawdown(original[k].nav),
                              fees_bp=p.fees*10000, fills=p.fills)
    return dict(estimation=comparisons, **events.downside(alternatives, control))


def run():
    inputs = pair._inputs()
    first, training, _ = _base_run(*SLICES[0])
    second, original, control = _base_run(*SLICES[1])
    shield = _shield(training, original, control)
    segments = [first, second]
    consistency = events.switch_verdict([r["rotation"]["review"] for r in segments])
    check(pair._inputs() == inputs, "input_drift")
    return dict(protocol=PROTOCOL, plan_commit=PLAN, mode="known_history", forward_days=0,
                approved_for_trading=False, files=inputs, core=pair.CORE, extension=pair.EXTENSION,
                segments=segments, shield=shield, rotation_verdict=consistency)


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def result_digest(result):
    return hashlib.sha256(encode(result).encode("utf-8")).hexdigest()


def main(argv=None):
    if (sys.argv[1:] if argv is None else argv) != ["--run-history"]:
        print("Expected --run-history. No account or alternate data paths.", file=sys.stderr)
        return 2
    print(encode(run()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

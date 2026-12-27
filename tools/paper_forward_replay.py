"""Offline historical reconstruction. No forward ledger, orders, feeds or notifications."""
from __future__ import annotations

import argparse
import json
import math
import sqlite3
import statistics
from contextlib import closing
from dataclasses import asdict, replace
from datetime import date, datetime, time
from pathlib import Path

from etf_monitor.calendar import archive_session
from etf_monitor.quotes import classify_security
from tools import paper_forward as pf
from tools import paper_forward_benchmark as benchmark
from tools import paper_forward_leaderboard as board
from tools.paper_forward_integrity import TZ_SHANGHAI, open_sessions_between, previous_official_session
from tools.paper_forward_strategies import opening_buy_shares
from tools.quant_engine import BROAD_BASE_GROUPS, HARD_POLICY_PATTERN
from tools.splits import OhlcvBar, reconcile_daily_splits

CODES = pf.DEFAULT_CODES
META = {code: classify_security(code) for code in CODES}
SEED = pf.STANDARD_BENCHMARK_CASH
TOTAL = SEED * len(CODES)
EXECUTION = pf.ExecutionConfig(strict=True)
ROTATION = "Q005_MOMENTUM_ROTATION"

# Deliberately explicit. Never infer an order's price scale from tomorrow's open.
# Dates and ratios cross-checked against the project's 2026-12-24 price/share audit.
SPLITS = {
    ("512480", "2026-07-03"): ("2026-07-02", 2),
    ("588170", "2026-07-06"): ("2026-07-03", 3),
}
# Confirmed fund announcement, 2026-01-12. For performance attribution only.
# Track the receivable from the ex-date and keep it out of all order budgets.
DIVIDENDS = (
    ("510300", "2026-01-16", "2026-01-19", "2026-01-27", 0.123,
     "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2026-01-12/510300_20260112_VTCZ.pdf"),
)


def _window(end: date, base: date | None) -> tuple[list[str], list[str]]:
    if base is None:
        try:
            base = end.replace(year=end.year - 1)
        except ValueError:  # leap day
            base = date(end.year - 1, 2, 28)
    warmup = [archive_session(base).isoformat()]
    for _ in range(pf.WARMUP_BARS):
        warmup.append(previous_official_session(warmup[-1]))
    days = open_sessions_between(warmup[0], end.isoformat())
    if not days:
        raise ValueError("回放区间没有交易日")
    return warmup[::-1], days


def _articles(db):
    """Use historical article versions, never today's metadata backdated by title date."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='input_versions'").fetchone():
        return []
    events = []
    for recorded, body in db.execute(
        "SELECT recorded_utc,body FROM input_versions WHERE kind='articles' ORDER BY recorded_utc,id"
    ):
        when = datetime.fromisoformat(recorded)
        if when.tzinfo is None:
            raise ValueError("公告采集时间缺少时区")
        url, day, title, source = json.loads(body)
        title = title or ""
        hit = (source == "huijin" and ("增持" in title or "ETF" in title)) or HARD_POLICY_PATTERN.search(title)
        events.append((when.astimezone(TZ_SHANGHAI), url, str(day)[:10] if hit and day else ""))
    return events


def _load(db, sessions):
    """Keep original traded prices. Reject price gaps and unverifiable splits."""
    broad = {c for group in BROAD_BASE_GROUPS.values() for c in group}
    by_code = {}
    splits = {}
    for code in sorted(set(CODES) | broad):
        symbol = classify_security(code).symbol
        rows = db.execute(
            """SELECT d.day,d.open,d.high,d.low,d.close,d.volume,u.shares
               FROM daily d LEFT JOIN units u ON u.code=? AND u.day=d.day
               WHERE d.symbol=? AND d.day BETWEEN ? AND ? ORDER BY d.day""",
            (code, symbol, sessions[0], sessions[-1]),
        )
        bars = {d: OhlcvBar(code, d, o, h, l, c, v, shares=sh) for d, o, h, l, c, v, sh in rows}
        if code in CODES:
            for day in sessions:
                bar = bars.get(day)
                if not bar or not bar.volume or not math.isfinite(bar.volume) or bar.volume <= 0:
                    raise ValueError(f"{code} {day} 行情或成交量缺失，拒绝跳日")
                error = pf._validate_bar_ohlc(bar)
                if error:
                    raise ValueError(error)
        _, events = reconcile_daily_splits(list(bars.values()))
        for event in events:
            key = (code, event.price_day)
            if key not in SPLITS or code in broad:
                raise ValueError(f"待核实的拆分 {event}")
            registration, ratio = SPLITS[key]
            if event.shares_jump_day != registration or not math.isclose(event.factor, ratio):
                raise ValueError(f"折算与登记资料不符 {event}")
            splits[key] = ratio
        by_code[code] = bars
    return by_code, splits


def _contexts(sessions, by_code, articles, gaps):
    """Yield only information available to T-close orders. Shares stop at T-1."""
    groups = list(BROAD_BASE_GROUPS.values())
    prior_totals = None
    sync, computable = [], set()
    versions, pos = {}, 0
    for i, day in enumerate(sessions[:-2]):
        totals = []
        for group in groups:
            values = [by_code[c][day].shares if day in by_code[c] else None for c in group]
            if any(not v or not math.isfinite(v) or v <= 0 for v in values):
                break
            totals.append(sum(values))
        if len(totals) == len(groups):
            if prior_totals is not None:
                computable.add(day)
                if sum(a > b for a, b in zip(totals, prior_totals)) >= 3:
                    sync.append(day)
            prior_totals = totals
        else:
            prior_totals = None
        if i < pf.WARMUP_BARS - 1:
            continue
        signal = sessions[i + 1]
        missing = []
        # Check all lags read by _lagged_etf_flow_confirmed, including warm-up.
        for code in CODES:
            for index in (i, i - 1, i - 5):
                shares = by_code[code][sessions[index]].shares
                if shares is None or not math.isfinite(shares) or shares <= 0:
                    missing.append(f"{code}@{sessions[index]}")
        if any(s not in computable for s in sessions[i-8:i+1]):
            missing.append("broad")
        if missing:
            gaps[day] = missing
        cutoff = datetime.combine(date.fromisoformat(signal), time(15), TZ_SHANGHAI)
        while pos < len(articles) and articles[pos][0] <= cutoff:
            _, url, policy_day = articles[pos]
            versions[url] = policy_day
            pos += 1
        policies = {d for d in versions.values() if d and sessions[i - 8] <= d <= signal}
        yield pf.ASharePolicyContext(tuple(sorted(policies)), tuple(sync), frozenset(computable))


def _initial(rule, code, history):
    sid, version, role, _ = rule
    return pf.StrategyState(
        strategy_id=sid, rule_version=version, role=role, code=code, as_of_day=history[-1].timestamp,
        cash=SEED, core_shares=0, core_cost_yuan=0, core_buy_day="", core_peak=0,
        tactical_tranches=(), used_tiers=(), active_days=0, exposed_days=0,
        peak_equity=SEED, max_drawdown_pct=0, trade_count=0, total_fees=0, positive_wins=(),
        prev_above_ma40=history[-1].close >= sum(b.close for b in history[-40:]) / 40,
        ma40_cross_down_count=0, ma40_cross_up_count=0,
    )


def _convert(state, ratio):
    meta = state.extra_meta_dict()
    if meta.get("q004", {}).get("ref_high_locked") is not None:
        meta["q004"]["ref_high_locked"] /= ratio
    return replace(
        state, core_shares=state.core_shares * ratio, core_peak=state.core_peak / ratio,
        tactical_tranches=tuple(
            dict(t, shares=t["shares"] * ratio, buy_price=t["buy_price"] / ratio)
            for t in state.tactical_tranches
        ),
        extra_meta_json=json.dumps(meta),
    )


def _rescale(bars, registration, ratio):
    """Adjust only the past bars already visible when the split takes effect."""
    return [
        replace(b, open=round(b.open / ratio, 6), high=round(b.high / ratio, 6),
                low=round(b.low / ratio, 6), close=round(b.close / ratio, 6), volume=b.volume * ratio,
                shares=b.shares * ratio if b.shares and b.timestamp < registration else b.shares)
        if b.timestamp <= registration else b for b in bars
    ]


def _rotation(states, before, current, day):
    slots = {
        c: dict(cash=s.cash, core_shares=s.core_shares, core_buy_day=s.core_buy_day,
                core_cost_yuan=s.core_cost_yuan, positive_wins=s.positive_wins, extra_meta=s.extra_meta_dict())
        for c, s in states.items()
    }
    plans = pf.compute_q005_plans(
        strategy_id=ROTATION, codes=CODES, states_by_code=slots, bars_by_code=before,
        target_day=day, decimals_by_code={c: META[c].decimals for c in CODES},
    )
    result = pf.settle_q005_sessions(
        strategy_id=ROTATION, codes=CODES, states_by_code=slots, bars_before_by_code=before,
        target_bars_by_code=current, metas_by_code=META, exec_cfg=EXECUTION, recorded_plans=plans,
    )
    for c, r in result.items():
        s = states[c]
        updated = replace(
            s, as_of_day=day, cash=r["cash"], core_shares=r["core_shares"],
            core_buy_day=r["core_buy_day"], core_cost_yuan=r["core_cost_yuan"],
            extra_meta_json=json.dumps({"q005": r["q005_meta"]}), positive_wins=r["positive_wins"],
            active_days=s.active_days + 1, trade_count=s.trade_count + len(r["fills"]),
            total_fees=s.total_fees + sum(f["fee"] for f in r["fills"]),
        )
        yield c, updated, r["fills"]


def _settle(states, before, current, day, ctx):
    if next(iter(states.values())).strategy_id == ROTATION:
        yield from _rotation(states, before, current, day)
    else:
        for code, state in states.items():
            plan = pf.compute_next_day_plan(state, before[code], day, ctx, META[code].decimals)
            updated, fills, _ = pf.settle_one_session(
                state, before[code], current[code], ctx, META[code], EXECUTION, recorded_plan=plan,
            )
            yield code, updated, fills


def _metrics(curve):
    values = list(curve.values())
    changes = [b / a - 1 for a, b in zip(values, values[1:])]
    sigma = statistics.stdev(changes) if len(changes) > 1 else None
    monthly = {}
    for day, value in list(curve.items())[1:]:
        monthly[day[:7]] = value
    previous = values[0]
    monthly_returns = {}
    for month, value in monthly.items():
        monthly_returns[month] = round((value / previous - 1) * 100, 4)
        previous = value
    return {
        "return_pct": round((values[-1] / values[0] - 1) * 100, 4),
        "max_drawdown_pct": round(board.compute_portfolio_max_drawdown_pct(values), 4),
        "daily_sharpe_annualized_252_rf0": round(statistics.mean(changes) / sigma * math.sqrt(252), 4) if sigma else None,
        "monthly_returns_pct": monthly_returns,
        "equity_by_day": curve,
    }


def _with_dividends(curve, positions):
    """Add verified distributions without changing any strategy state or fill."""
    events = []
    for code, record, ex_day, pay_day, rate, source in DIVIDENDS:
        if record not in positions or ex_day not in curve:
            continue
        qty = positions[record].get(code, 0)
        if qty:
            events.append(dict(code=code, record_day=record, ex_day=ex_day, pay_day=pay_day,
                               shares=qty, cash=round(qty * rate, 2), source=source))
    adjusted = {d: round(v + sum(e["cash"] for e in events if e["ex_day"] <= d), 6)
                for d, v in curve.items()}
    return {**_metrics(adjusted), "events": events,
            "dividends": round(sum(e["cash"] for e in events), 2)}


def _buy_hold(codes, budget, by_code, base, days, splits):
    """Leaderboard execution convention plus native pre-split lots and idle cash."""
    curve = {base: TOTAL}
    cash = {c: budget for c in codes}
    qty = dict.fromkeys(codes, 0)
    fees = 0
    positions = {}
    previous = base
    for day in days:
        value = TOTAL - len(codes) * budget
        for code in codes:
            bar = by_code[code][day]
            ratio = splits.get((code, day), 1)
            qty[code] *= ratio
            if not qty[code]:
                meta = META[code]
                close = by_code[code][previous].close / ratio
                n = opening_buy_shares(cash[code], close, meta, EXECUTION)
                up, _, locked, _ = pf._bar_price_limits(bar, close, meta.decimals)
                price = pf._try_open_buy(bar, meta.decimals, up, locked, EXECUTION)
                if n and price:
                    fee = pf.calc_trade_fee(n * price, "buy", meta.kind, EXECUTION)
                    if n * price + fee <= cash[code] + 1e-9:
                        cash[code] -= n * price + fee
                        qty[code] = n
                        fees += fee
            value += cash[code] + qty[code] * bar.close
        curve[day] = round(value, 6)
        positions[day] = qty.copy()
        previous = day
    return {**_metrics(curve), "fees": round(fees, 2), "shares": qty,
            "with_dividends": _with_dividends(curve, positions)}


def replay(history_db: Path, end: date, base: date | None = None, *, allow_missing_shares=False,
           benchmark_file: Path | None = None):
    warmup, days = _window(end, base)
    sessions = warmup + days
    with closing(sqlite3.connect(history_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        by_code, splits = _load(db, sessions)
        articles = _articles(db)
    gaps = {}
    contexts = list(_contexts(sessions, by_code, articles, gaps))
    if gaps and not allow_missing_shares:
        raise ValueError(f"缺 {len(gaps)} 日滞后份额，首条 {next(iter(gaps.items()))}，仅探索可用 --allow-missing-shares")
    history = {c: [by_code[c][d] for d in warmup] for c in CODES}
    for (code, day), scale in sorted(splits.items()):
        if day <= warmup[-1]:
            history[code] = _rescale(history[code], SPLITS[code, day][0], scale)
    rules = pf.ALL_REGISTERED_RULES
    states = {r[0]: {c: _initial(r, c, history[c]) for c in CODES} for r in rules}
    output = {sid: dict(version=ver, label=label, daily=[], fills=[]) for sid, ver, _, label in rules}
    base_day = warmup[-1]
    for i, (day, ctx) in enumerate(zip(days, contexts, strict=True)):
        signal = sessions[pf.WARMUP_BARS + i]
        for c in CODES:
            if (c, day) in splits:
                scale = splits[c, day]
                history[c] = _rescale(history[c], SPLITS[c, day][0], scale)
                for slots in states.values():
                    prior_value = slots[c].equity_at(by_code[c][signal].close)
                    updated = _convert(slots[c], scale)
                    if abs(updated.equity_at(by_code[c][signal].close / scale) - prior_value) > 0.01:
                        raise ValueError(f"{c} {day} 份额折算前后权益不一致")
                    slots[c] = updated
        before = {c: bars[:-1] + [replace(bars[-1], shares=None)] for c, bars in history.items()}
        current = {c: replace(by_code[c][day], shares=None) for c in CODES}
        for sid, slots in states.items():
            row = output[sid]
            for c, updated, fills in _settle(slots, before, current, day, ctx):
                error = pf._validate_settlement_cashflow(slots[c], updated, fills, current[c].close)
                if error:
                    raise ValueError(f"{day} {error}")
                slots[c] = updated
                row["fills"].extend(dict(f, code=c, day=day, signal_day=signal) for f in fills)
            if any(s.as_of_day != day for s in slots.values()):
                raise ValueError(f"{sid} {day} 结算不完整")
            equity = sum(s.equity_at(current[c].close) for c, s in slots.items())
            cash = sum(s.cash for s in slots.values())
            row["daily"].append(dict(
                day=day, equity=round(equity, 6), cash=round(cash, 6),
                exposure_pct=round((1 - cash / equity) * 100, 4),
                shares={c: s.total_shares() for c, s in slots.items()},
                equity_per_code={c: round(s.equity_at(current[c].close), 6) for c, s in slots.items()},
            ))
        for c in CODES:
            history[c] = history[c][-pf.WARMUP_BARS:] + [by_code[c][day]]
    for sid, row in output.items():
        daily = row["daily"]
        curve = {base_day: TOTAL, **{d["day"]: d["equity"] for d in daily}}
        row.update(_metrics(curve))
        row.update(
            with_dividends=_with_dividends(curve, {d["day"]: d["shares"] for d in daily}),
            trade_count=len(row["fills"]), fees=round(sum(f["fee"] for f in row["fills"]), 2),
            average_exposure_pct=round(sum(d["exposure_pct"] for d in daily) / len(daily), 4),
            end_equity=daily[-1]["equity"],
        )
    if benchmark_file is not None:
        tr, source = benchmark.read_cache(benchmark_file), benchmark.SOURCE
    else:
        tr, source = board.load_csi300_tr_from_history(history_db)
    missing_tr = [d for d in [base_day, *days] if d not in tr]
    benchmarks = {
        "H00300": {"available": not missing_tr, "missing_days": missing_tr, "source": source},
        "510300": _buy_hold(["510300"], TOTAL, by_code, base_day, days, splits),
        "equal5": _buy_hold(CODES, SEED, by_code, base_day, days, splits),
        "equal5_38pct": _buy_hold(CODES, SEED * 0.38, by_code, base_day, days, splits),
    }
    if not missing_tr:
        benchmarks["H00300"].update(_metrics({d: TOTAL * tr[d] / tr[base_day] for d in [base_day, *days]}))
    return {
        "kind": "historical_reconstruction", "forward_days": 0, "base_day": base_day,
        "start_day": days[0], "end_day": days[-1], "sessions": len(days), "initial_cash": TOTAL,
        "execution": asdict(EXECUTION), "checked_settlements": len(days) * len(CODES) * len(rules),
        "core_protocol": pf.full_protocol_bundle()["protocol_sha256"],
        "extension_protocol": pf.extension_protocol_bundle()["protocol_sha256"],
        "splits": [dict(code=c, day=d, ratio=r) for (c, d), r in splits.items()],
        "share_gaps": gaps, "signals_with_policy": sum(bool(ctx.hard_policy_days) for ctx in contexts),
        "first_article_capture": articles[0][0].isoformat() if articles else None,
        "limitations": [
            "收盘日线与滞后一交易日份额取历史快照，可能含事后修订，无法证明当时可见。",
            "政策仅用信号日北京时间15点前的采集版本，未建档期不使用政策。",
            "现金不计息，期末持仓按收盘市值计价。原规则不计现金分红，with_dividends 另按登记日持仓计入已核实红利，除息日确认应收，不再投入。",
            "固定候选池的历史重建，不计入前瞻，不发布排名。",
        ] + (["存在滞后份额缺口，按冻结公式原样传入缺数，Q001/Q002结果仅供探索。"] if gaps else []),
        "strategies": output, "benchmarks": benchmarks,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history-db", type=Path, required=True)
    parser.add_argument("--base", type=date.fromisoformat, help="基期收盘日，默认上一年同日或之前最近交易日")
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--allow-missing-shares", action="store_true")
    parser.add_argument("--benchmark-file", type=Path, help="已校验的 H00300 独立缓存")
    parser.add_argument("--json-out", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.json_out.suffix.lower() != ".json" or args.json_out.exists():
        parser.error("请指定新的 .json 输出文件，拒绝覆盖")
    result = replay(args.history_db, args.end, args.base, allow_missing_shares=args.allow_missing_shares,
                    benchmark_file=args.benchmark_file)
    text = json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2)
    with args.json_out.open("x", encoding="utf-8") as out:
        out.write(text + "\n")
    print(result["base_day"], result["end_day"], result["sessions"], "sessions", len(result["share_gaps"]), "share gaps")
    for name, r in {**result["strategies"], **result["benchmarks"]}.items():
        print(name, {k: r[k] for k in ("available", "return_pct", "max_drawdown_pct", "trade_count", "fees", "average_exposure_pct") if k in r})


if __name__ == "__main__":
    main()

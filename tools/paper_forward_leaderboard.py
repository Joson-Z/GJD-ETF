"""Server-side full-ledger strategy leaderboard engine (P2) for Guanchao paper-forward arena.

Strict quantitative fairness guarantees (C1-C5):
1. Computes exclusively from the full daily SQLite ledger (`forward_states` + `forward_settlements`
   + `forward_plans`) scoped by `batch_id`; NEVER uses `recent_settlements LIMIT 15`, UI rows,
   or single-code max active days.
2. Portfolio daily equity E(t) sums ALL slots (including flat cash slots) per strategy;
   window return = E(end) / E(prior_close) - 1 (50,000 yuan on start day);
   max drawdown is computed on the portfolio equity curve including base equity (NEVER average
   of per-slot drawdowns).
3. Primary excess return compares against CSI 300 Total Return Index (`H00300` / `csi300_tr`)
   with explicit source attribution. When unavailable, primary excess is marked missing (`None`)
   and NEVER silently replaced by price-only CSI 300 or 510300; ETF proxy benchmarks (`510300`
   Buy&Hold and 5-ETF equal-weight Buy&Hold under identical ExecutionConfig(strict=True) fees
   and slippage) are listed separately and never counted in strategy ranks.
4. Ranking tie-break: unrounded excess return DESC -> smaller max drawdown ASC -> strategy_id ASC.
   Negative return that outperforms benchmark is explicitly flagged (`negative_but_outperformed`).
   Under 120 common trading days is labeled an observation board (`is_observation=True`).
5. Incomplete days, missing slots, mixed versions, or missing primary benchmark freeze the
   affected leaderboard with exact reason, last complete date, and pending count; never drops
   an incomplete strategy to re-rank remaining strategies.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Mapping, Sequence

from etf_monitor.quotes import classify_security
from tools.paper_forward_integrity import open_sessions_between, sanitize_public_text
from tools.paper_forward_strategies import evaluate_strategy_completion, opening_buy_shares
from tools.quant_engine import (
    ExecutionConfig,
    _bar_price_limits,
    _try_open_buy,
    calc_trade_fee,
)
from tools.splits import OhlcvBar

LEGACY_KEY_GLOB = "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]:*"
WINDOWS = ("since_start", "20d", "60d", "120d")
CSI300_TR_SYMBOLS = ("shH00300", "H00300", "csi300_tr", "sh000300_tr")


def compute_portfolio_max_drawdown_pct(equity_curve_with_base: Sequence[float]) -> float:
    """Compute exact peak-to-trough max drawdown (<= 0.0, in percent) over curve including base equity."""
    if not equity_curve_with_base:
        return 0.0
    peak = float(equity_curve_with_base[0])
    max_dd = 0.0
    for val in equity_curve_with_base:
        v = float(val)
        if v > peak:
            peak = v
        if peak > 0:
            dd = (v / peak - 1.0) * 100.0
            if dd < max_dd:
                max_dd = dd
    return max_dd


def load_csi300_tr_from_history(history_db: Path | None) -> tuple[dict[str, float], str]:
    """Load CSI 300 Total Return Index daily closes if explicitly present in `history.sqlite`.

    Never falls back to price-only `sh000300` or ETF `sh510300`.
    """
    if history_db is None or not history_db.is_file():
        return {}, ""
    uri = history_db.resolve().as_uri() + "?mode=ro"
    db = sqlite3.connect(uri, uri=True)
    try:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "daily" not in tables:
            return {}, ""
        for sym in CSI300_TR_SYMBOLS:
            rows = db.execute(
                "SELECT day, close FROM daily WHERE symbol=? AND close > 0 ORDER BY day ASC",
                (sym,),
            ).fetchall()
            if rows:
                return {str(d): float(c) for d, c in rows}, f"history.sqlite:{sym}(沪深300全收益指数)"
        return {}, ""
    finally:
        db.close()


def _simulate_buy_and_hold_series(
    codes: Sequence[str],
    days: Sequence[str],
    base_day: str,
    bars_by_code_day: Mapping[str, Mapping[str, OhlcvBar]],
    prev_close_by_code: Mapping[str, float],
    initial_cash_per_code: float,
    exec_cfg: ExecutionConfig = ExecutionConfig(strict=True),
    suspended: frozenset[tuple[str, str]] = frozenset(),
) -> dict[str, object]:
    """Simulate fair T+1 open buy-and-hold with identical ExecutionConfig(strict=True) costs & 100-share lots."""
    n = len(codes)
    total_seed = float(initial_cash_per_code) * n
    cash_by_code = {c: float(initial_cash_per_code) for c in codes}
    shares_by_code = {c: 0 for c in codes}
    bought_by_code = {c: False for c in codes}
    total_fees = 0.0
    fees_by_day: dict[str, float] = {}
    trade_count = 0
    equity_by_day: dict[str, float] = {base_day: round(total_seed, 6)}
    last_close = dict(prev_close_by_code)

    for day in days:
        day_eq = 0.0
        for code in codes:
            bar = bars_by_code_day.get(code, {}).get(day)
            if bar is None:
                # Missing bar -> cannot complete benchmark reliably
                return {"available": False, "equity_by_day": {}, "total_fees": 0.0, "trade_count": 0}
            meta = classify_security(code)
            prev_c = last_close.get(code)
            if prev_c is None or prev_c <= 0:
                return {"available": False, "equity_by_day": {}, "total_fees": 0.0, "trade_count": 0}
            if not bought_by_code[code] and (code, day) not in suspended:
                qty = opening_buy_shares(cash_by_code[code], prev_c, meta, exec_cfg)
                lim_up, _ld, locked_up, _lkd = _bar_price_limits(bar, prev_c, meta.decimals)
                fp = _try_open_buy(bar, meta.decimals, lim_up, locked_up, exec_cfg)
                if qty > 0 and fp is not None and fp > 0:
                    amt = qty * fp
                    fee = calc_trade_fee(amt, "buy", meta.kind, exec_cfg)
                    if amt + fee <= cash_by_code[code] + 1e-9:
                        cash_by_code[code] -= amt + fee
                        shares_by_code[code] = qty
                        total_fees += fee
                        fees_by_day[day] = fees_by_day.get(day, 0.0) + fee
                        trade_count += 1
                        bought_by_code[code] = True
            last_close[code] = bar.close
            day_eq += cash_by_code[code] + shares_by_code[code] * bar.close
        equity_by_day[day] = round(day_eq, 6)

    return {
        "available": True,
        "equity_by_day": equity_by_day,
        "total_fees": round(total_fees, 2),
        "fees_by_day": fees_by_day,
        "trade_count": trade_count,
        "seed_cash": total_seed,
    }


def _window_benchmark_summary(
    bench_id: str,
    name: str,
    source: str,
    series_by_day: Mapping[str, float],
    base_day: str,
    window_days: Sequence[str],
    *,
    fees: float = 0.0,
    is_proxy: bool = False,
) -> dict[str, object]:
    if base_day not in series_by_day or any(d not in series_by_day for d in window_days):
        return {
            "id": bench_id,
            "name": name,
            "source": source,
            "available": False,
            "is_proxy": is_proxy,
            "return_pct": None,
            "return_exact": None,
            "max_drawdown_pct": None,
            "fees": round(fees, 2),
            "curve": [],
        }
    base_val = float(series_by_day[base_day])
    end_val = float(series_by_day[window_days[-1]])
    ret_exact = (end_val / base_val - 1.0) * 100.0 if base_val > 0 else 0.0
    curve_vals = [base_val] + [float(series_by_day[d]) for d in window_days]
    mdd_exact = compute_portfolio_max_drawdown_pct(curve_vals)
    nav_curve = [
        {"day": base_day, "nav": 100.0},
        *[
            {"day": d, "nav": round(float(series_by_day[d]) / base_val * 100.0, 4)}
            for d in window_days
        ],
    ]
    return {
        "id": bench_id,
        "name": name,
        "source": source,
        "available": True,
        "is_proxy": is_proxy,
        "return_pct": round(ret_exact, 2),
        "return_exact": ret_exact,
        "max_drawdown_pct": round(mdd_exact, 2),
        "max_drawdown_exact": mdd_exact,
        "fees": round(fees, 2),
        "curve": nav_curve,
    }


def build_batch_leaderboard(
    db: sqlite3.Connection,
    batch_row: Mapping[str, object],
    *,
    due_day: str,
    latest_complete_day: str,
    csi300_tr_series: Mapping[str, float] | None = None,
    csi300_tr_source: str = "",
    history_db: Path | None = None,
    exec_cfg: ExecutionConfig = ExecutionConfig(strict=True),
) -> dict[str, object]:
    """Build complete multi-window strategy leaderboard for a single isolated batch."""
    batch_id = str(batch_row["batch_id"])
    started_day = str(batch_row["started_day"])
    is_legacy = bool(batch_row["is_legacy_key_format"])
    rules_raw = list(batch_row["rules"])  # type: ignore[arg-type]
    codes = sorted(str(c) for c in batch_row["codes"])  # type: ignore[arg-type]
    seed_cash = float(batch_row["seed_cash"])
    min_days = int(batch_row["min_days"])
    portfolio_seed = seed_cash * len(codes)

    # Load CSI 300 Total Return series (never silently fall back to price-only index or ETF)
    if csi300_tr_series is not None:
        tr_map = {str(k): float(v) for k, v in csi300_tr_series.items() if float(v) > 0}
        tr_source = csi300_tr_source or "injected:csi300_tr"
    else:
        tr_map, tr_source = load_csi300_tr_from_history(history_db)

    # instr is case-sensitive and treats '_' and '%' literally. Include the
    # separator so e.g. cmp_1 is also isolated from cmp_10.
    key_filter = "state_key GLOB ?" if is_legacy else "instr(state_key, ?) = 1"
    key_param = LEGACY_KEY_GLOB if is_legacy else f"{batch_id}:"
    state_rows = db.execute(
        f"""SELECT as_of_day, strategy_id, rule_version, role, code, cash, core_shares, equity,
                   active_days, exposed_days, max_drawdown_pct, ma40_cross_down_count, ma40_cross_up_count,
                   trade_count, total_fees, extra_json
            FROM forward_states
            WHERE {key_filter} AND as_of_day >= ?
            ORDER BY as_of_day ASC, strategy_id ASC, code ASC""",
        (key_param, started_day),
    ).fetchall()

    s_filter = "settle_key GLOB ?" if is_legacy else "instr(settle_key, ?) = 1"
    settle_rows = db.execute(
        f"""SELECT target_day, strategy_id, rule_version, code, bar_open, bar_high, bar_low, bar_close, bar_shares,
                   fills_json, fill_count, day_fees, end_equity, day_return_pct
            FROM forward_settlements
            WHERE {s_filter} AND target_day > ?
            ORDER BY target_day ASC, strategy_id ASC, code ASC""",
        (key_param, started_day),
    ).fetchall()

    p_filter = "plan_key GLOB ?" if is_legacy else "instr(plan_key, ?) = 1"
    plan_rows = db.execute(
        f"""SELECT target_day, strategy_id, rule_version, code, signal_close, summary
            FROM forward_plans
            WHERE {p_filter} AND target_day > ?
            ORDER BY target_day ASC, strategy_id ASC, code ASC""",
        (key_param, started_day),
    ).fetchall()

    # Index states, settlements, plans, and check version purity & completeness
    expected_rules = [
        {
            "strategy_id": str(r["strategy_id"]),
            "rule_version": int(r["rule_version"]),
            "role": str(r.get("role", "shadow_paper_forward")),
            "label": str(r.get("label", r["strategy_id"])),
        }
        for r in rules_raw
    ]
    expected_ver_by_sid = {r["strategy_id"]: r["rule_version"] for r in expected_rules}
    sids_ordered = [r["strategy_id"] for r in expected_rules]

    freeze_reasons: list[dict[str, str]] = []
    versions_seen: dict[str, set[int]] = {sid: set() for sid in sids_ordered}

    # (sid, code, day) -> state dict
    states_idx: dict[tuple[str, str, str], dict[str, object]] = {}
    suspended: set[tuple[str, str]] = set()
    for row in state_rows:
        as_of, sid, ver, role, code, cash, csh, eq, ad, ed, mdd, cd, cu, tc, tf, extra_j = row
        sid_s, code_s, day_s = str(sid), str(code), str(as_of)
        if sid_s in versions_seen:
            versions_seen[sid_s].add(int(ver))
        extra = json.loads(extra_j) if extra_j else {}
        if extra.get("suspended_day") == day_s:
            suspended.add((code_s, day_s))
        states_idx[(sid_s, code_s, day_s)] = {
            "as_of_day": day_s,
            "rule_version": int(ver),
            "role": str(role),
            "cash": float(cash),
            "core_shares": int(csh),
            "equity": float(eq),
            "active_days": int(ad),
            "exposed_days": int(ed),
            "ma40_cross_down": int(cd),
            "ma40_cross_up": int(cu),
            "trade_count": int(tc),
            "total_fees": float(tf),
            "extra": extra,
        }

    # (sid, code, day) -> settlement dict; also build audited market bars per (code, day)
    settles_idx: dict[tuple[str, str, str], dict[str, object]] = {}
    bars_by_code_day: dict[str, dict[str, OhlcvBar]] = {c: {} for c in codes}
    all_settled_days_set: set[str] = set()
    for row in settle_rows:
        t_day, sid, ver, code, bo, bh, bl, bc, bsh, fills_j, fc, dfee, end_eq, dret = row
        sid_s, code_s, day_s = str(sid), str(code), str(t_day)
        if sid_s in versions_seen:
            versions_seen[sid_s].add(int(ver))
        all_settled_days_set.add(day_s)
        fills = json.loads(fills_j) if fills_j else []
        settles_idx[(sid_s, code_s, day_s)] = {
            "rule_version": int(ver),
            "bar_close": float(bc),
            "fills": fills,
            "fill_count": int(fc),
            "day_fees": float(dfee),
            "end_equity": float(end_eq),
            "day_return_pct": float(dret),
        }
        if code_s in bars_by_code_day and day_s not in bars_by_code_day[code_s]:
            bars_by_code_day[code_s][day_s] = OhlcvBar(
                code_s, day_s, float(bo), float(bh), float(bl), float(bc), 0.0, 0.0, bsh
            )

    latest_plan_summary: dict[tuple[str, str], str] = {}
    start_close_by_code: dict[str, float] = {}
    for t_day, sid, ver, code, sig_c, summary in plan_rows:
        sid_s, code_s = str(sid), str(code)
        if sid_s in versions_seen:
            versions_seen[sid_s].add(int(ver))
        latest_plan_summary[(sid_s, code_s)] = str(summary)
        if code_s not in start_close_by_code:
            start_close_by_code[code_s] = float(sig_c)

    # Integrity check 1: version purity
    for sid, vers in versions_seen.items():
        if len(vers) > 1 or (vers and expected_ver_by_sid[sid] not in vers):
            freeze_reasons.append(
                {
                    "code": "version_mixed",
                    "message": f"策略 {sid} 在批次 {batch_id} 中存在版本混用({sorted(vers)})",
                }
            )

    # Integrity check 2: expected trading days from started_day through due_day vs complete settled days
    expected_sessions = open_sessions_between(started_day, due_day) if due_day > started_day else []
    complete_days: list[str] = []
    pending_missing_slots = 0

    for day in expected_sessions:
        day_missing = 0
        for sid in sids_ordered:
            for code in codes:
                if (sid, code, day) not in settles_idx or (sid, code, day) not in states_idx:
                    day_missing += 1
        if day_missing == 0:
            complete_days.append(day)
        else:
            pending_missing_slots += day_missing

    if expected_sessions and len(complete_days) < len(expected_sessions):
        missing_days = [d for d in expected_sessions if d not in complete_days]
        freeze_reasons.append(
            {
                "code": "incomplete_ledger",
                "message": f"存在缺日或缺格（缺 {len(missing_days)} 个交易日 / 待补 {pending_missing_slots} 格，如 {missing_days[0]}），已冻结榜单并禁止删策略重排",
            }
        )

    # Check start-day base states exist for all strategies x codes
    for sid in sids_ordered:
        for code in codes:
            if (sid, code, started_day) not in states_idx:
                freeze_reasons.append(
                    {
                        "code": "missing_start_state",
                        "message": f"缺少起跑日 {started_day} 初始状态({sid}|{code})",
                    }
                )
                break

    # Build full common settled days sequence (strictly contiguous from start up to last complete day)
    contiguous_days: list[str] = []
    for day in expected_sessions:
        if day in complete_days:
            contiguous_days.append(day)
        else:
            break
    # Also handle case where due_day == started_day (brand new batch, 0 settled days yet)
    common_days = len(contiguous_days)
    last_complete_in_batch = contiguous_days[-1] if contiguous_days else started_day

    # Precompute B001 (510300 Buy&Hold) & B002 (Equal-5 Buy&Hold) over contiguous_days
    bh_510300 = (
        _simulate_buy_and_hold_series(
            ["510300"], contiguous_days, started_day, bars_by_code_day, start_close_by_code, portfolio_seed, exec_cfg,
            suspended=frozenset(suspended),
        )
        if contiguous_days and "510300" in codes
        else {"available": False, "equity_by_day": {}, "total_fees": 0.0}
    )
    bh_equal5 = (
        _simulate_buy_and_hold_series(
            codes, contiguous_days, started_day, bars_by_code_day, start_close_by_code, seed_cash, exec_cfg,
            suspended=frozenset(suspended),
        )
        if contiguous_days
        else {"available": False, "equity_by_day": {}, "total_fees": 0.0}
    )

    # Precompute daily portfolio equity & cash per strategy across [started_day] + contiguous_days
    strat_eq_series: dict[str, dict[str, float]] = {}
    strat_cash_series: dict[str, dict[str, float]] = {}
    for sid in sids_ordered:
        eq_map: dict[str, float] = {}
        cash_map: dict[str, float] = {}
        for day in [started_day, *contiguous_days]:
            if all((sid, c, day) in states_idx for c in codes):
                eq_map[day] = round(sum(float(states_idx[(sid, c, day)]["equity"]) for c in codes), 6)
                cash_map[day] = round(sum(float(states_idx[(sid, c, day)]["cash"]) for c in codes), 6)
        strat_eq_series[sid] = eq_map
        strat_cash_series[sid] = cash_map

    # Check primary benchmark availability over since_start
    primary_bench_ok = bool(
        contiguous_days
        and started_day in tr_map
        and all(d in tr_map for d in contiguous_days)
    )
    if contiguous_days and not primary_bench_ok:
        freeze_reasons.append(
            {
                "code": "benchmark_missing",
                "message": "缺少沪深300全收益指数(H00300)完整日频数据，主超额列标缺失并冻结正式排名（ETF代理另列参考，不静默替换）",
            }
        )

    windows_out: dict[str, dict[str, object]] = {}
    for w_key in WINDOWS:
        w_len = None if w_key == "since_start" else int(w_key[:-1])
        if common_days == 0:
            windows_out[w_key] = {
                "window": w_key,
                "available": False,
                "unavailable_reason": "尚无已完成结算的共同交易日",
                "sample_days": 0,
                "base_day": started_day,
                "end_day": started_day,
                "frozen": True,
                "freeze_reasons": freeze_reasons,
                "is_observation": True,
                "primary_benchmark_available": False,
                "benchmarks": {},
                "rows": [],
            }
            continue
        if w_len is not None and common_days < w_len:
            windows_out[w_key] = {
                "window": w_key,
                "available": False,
                "unavailable_reason": f"共同完整前瞻样本仅 {common_days} 个交易日，不足 {w_len} 日（严禁用起跑前历史回测补齐）",
                "sample_days": common_days,
                "base_day": started_day,
                "end_day": contiguous_days[-1],
                "frozen": bool(freeze_reasons),
                "freeze_reasons": freeze_reasons,
                "is_observation": common_days < min_days,
                "primary_benchmark_available": primary_bench_ok,
                "benchmarks": {},
                "rows": [],
            }
            continue

        if w_len is None:
            w_days = list(contiguous_days)
            base_day = started_day
        else:
            w_days = list(contiguous_days[-w_len:])
            base_day = started_day if common_days == w_len else contiguous_days[-w_len - 1]

        b_csi300_tr = _window_benchmark_summary(
            "B000_CSI300_TR",
            "沪深300全收益指数",
            tr_source or "未接入(H00300)",
            tr_map,
            base_day,
            w_days,
            is_proxy=False,
        )
        b_510300 = _window_benchmark_summary(
            "B001_510300_BH",
            "510300 买入持有(5万·含成本)",
            "paper_forward.sqlite:510300(同口径撮合)",
            bh_510300["equity_by_day"] if bh_510300["available"] else {},  # type: ignore[arg-type]
            base_day,
            w_days,
            fees=sum(bh_510300.get("fees_by_day", {}).get(day, 0.0) for day in w_days),
            is_proxy=True,
        )
        b_eq5 = _window_benchmark_summary(
            "B002_EQUAL5_BH",
            "五标的等额买入持有(5×1万·含成本)",
            "paper_forward.sqlite:5ETF(同口径撮合)",
            bh_equal5["equity_by_day"] if bh_equal5["available"] else {},  # type: ignore[arg-type]
            base_day,
            w_days,
            fees=sum(bh_equal5.get("fees_by_day", {}).get(day, 0.0) for day in w_days),
            is_proxy=True,
        )

        w_bench_ok = bool(b_csi300_tr["available"])
        # A missing index observation outside this window only affects longer windows.
        w_freeze_reasons = [r for r in freeze_reasons if r["code"] != "benchmark_missing" or not w_bench_ok]
        w_frozen = bool(w_freeze_reasons) or not w_bench_ok
        if not w_bench_ok and not any(r["code"] == "benchmark_missing" for r in w_freeze_reasons):
            w_freeze_reasons.append(
                {
                    "code": "benchmark_missing",
                    "message": f"窗口 {w_key} 缺少沪深300全收益指数数据",
                }
            )

        rows: list[dict[str, object]] = []
        for r_spec in expected_rules:
            sid = r_spec["strategy_id"]
            eq_map = strat_eq_series[sid]
            cash_map = strat_cash_series[sid]
            if base_day not in eq_map or any(d not in eq_map for d in w_days):
                continue
            e_base = eq_map[base_day]
            e_end = eq_map[w_days[-1]]
            ret_exact = (e_end / e_base - 1.0) * 100.0 if e_base > 0 else 0.0
            curve_vals = [e_base] + [eq_map[d] for d in w_days]
            mdd_exact = compute_portfolio_max_drawdown_pct(curve_vals)

            # Average position ratio across w_days (including all 5 slots!)
            pos_ratios = [
                max(0.0, min(1.0, (eq_map[d] - cash_map[d]) / eq_map[d]))
                for d in w_days
                if eq_map[d] > 0
            ]
            avg_pos_pct = (sum(pos_ratios) / len(pos_ratios) * 100.0) if pos_ratios else 0.0

            # Window trades, fees, turnover, per-ETF contributions, unfilled events
            w_trades = 0
            w_fees = 0.0
            w_notional = 0.0
            etf_details: list[dict[str, object]] = []
            unfilled_list: list[str] = []

            for code in codes:
                s_base_eq = float(states_idx[(sid, code, base_day)]["equity"])
                s_end_st = states_idx[(sid, code, w_days[-1])]
                s_end_eq = float(s_end_st["equity"])
                c_trades = 0
                c_fees = 0.0
                for d in w_days:
                    sr = settles_idx[(sid, code, d)]
                    c_trades += int(sr["fill_count"])
                    c_fees += float(sr["day_fees"])
                    for f in sr["fills"]:  # type: ignore[union-attr]
                        w_notional += abs(int(f["shares"]) * float(f["price"]))
                w_trades += c_trades
                w_fees += c_fees
                contrib_pct = (s_end_eq - s_base_eq) / e_base * 100.0 if e_base > 0 else 0.0
                slot_ret_pct = (s_end_eq / s_base_eq - 1.0) * 100.0 if s_base_eq > 0 else 0.0
                extra = s_end_st["extra"]
                assert isinstance(extra, dict)
                for sub_key in ("q004", "q005"):
                    sub = extra.get(sub_key)
                    if isinstance(sub, dict):
                        for uev in sub.get("unfilled_events", []):
                            unfilled_list.append(f"{code}:{uev}")
                etf_details.append(
                    {
                        "code": code,
                        "contribution_pct": round(contrib_pct, 2),
                        "slot_return_pct": round(slot_ret_pct, 2),
                        "end_equity": round(s_end_eq, 2),
                        "trades": c_trades,
                        "fees": round(c_fees, 2),
                        "latest_signal": sanitize_public_text(latest_plan_summary.get((sid, code), "")),
                    }
                )

            turnover_pct = (w_notional / e_base * 100.0) if e_base > 0 else 0.0
            excess_tr_exact = (
                ret_exact - float(b_csi300_tr["return_exact"])
                if b_csi300_tr["available"]
                else None
            )
            excess_510300_exact = (
                ret_exact - float(b_510300["return_exact"])
                if b_510300["available"]
                else None
            )
            excess_eq5_exact = (
                ret_exact - float(b_eq5["return_exact"])
                if b_eq5["available"]
                else None
            )
            neg_outperform_tr = bool(ret_exact < 0.0 and excess_tr_exact is not None and excess_tr_exact > 0.0)
            neg_outperform_proxy = bool(ret_exact < 0.0 and excess_510300_exact is not None and excess_510300_exact > 0.0)

            # Aggregate strategy-level completion gate across its 5 slots
            end_slots = [states_idx[(sid, c, w_days[-1])] for c in codes]
            agg_extra: dict[str, object] = {}
            if sid == "Q004_LEFT_D_BATCH":
                agg_extra["q004"] = {
                    "completed_cycles": sum(int((s["extra"].get("q004") or {}).get("completed_cycles", 0)) for s in end_slots),
                    "crash_add_count": sum(int((s["extra"].get("q004") or {}).get("crash_add_count", 0)) for s in end_slots),
                }
            elif sid == "Q005_MOMENTUM_ROTATION":
                agg_extra["q005"] = {
                    "rebalance_count": max((int((s["extra"].get("q005") or {}).get("rebalance_count", 0)) for s in end_slots), default=0),
                    "position_change_count": sum(int((s["extra"].get("q005") or {}).get("position_change_count", 0)) for s in end_slots),
                }
            gate = evaluate_strategy_completion(
                sid,
                active_days=common_days,
                ma40_cross_down=min(int(s["ma40_cross_down"]) for s in end_slots),
                ma40_cross_up=min(int(s["ma40_cross_up"]) for s in end_slots),
                extra_meta=agg_extra,
                min_days=min_days,
            )

            nav_curve = [
                {"day": base_day, "nav": 100.0, "equity": round(e_base, 2)},
                *[
                    {"day": d, "nav": round(eq_map[d] / e_base * 100.0, 4), "equity": round(eq_map[d], 2)}
                    for d in w_days
                ],
            ]

            rows.append(
                {
                    "rank": None,
                    "strategy_id": sid,
                    "strategy": r_spec["label"],
                    "version": r_spec["rule_version"],
                    "role": "primary" if r_spec["role"] == "primary_paper_forward" else "shadow",
                    "return_pct": round(ret_exact, 2),
                    "return_exact": ret_exact,
                    "excess_pct": round(excess_tr_exact, 2) if excess_tr_exact is not None else None,
                    "excess_exact": excess_tr_exact,
                    "excess_510300_proxy_pct": round(excess_510300_exact, 2) if excess_510300_exact is not None else None,
                    "excess_equal5_proxy_pct": round(excess_eq5_exact, 2) if excess_eq5_exact is not None else None,
                    "max_drawdown_pct": round(mdd_exact, 2),
                    "max_drawdown_exact": mdd_exact,
                    "avg_position_pct": round(avg_pos_pct, 1),
                    "end_equity": round(e_end, 2),
                    "base_equity": round(e_base, 2),
                    "trade_count": w_trades,
                    "total_fees": round(w_fees, 2),
                    "turnover_pct": round(turnover_pct, 1),
                    "negative_but_outperformed": neg_outperform_tr if excess_tr_exact is not None else neg_outperform_proxy,
                    "still_losing_tag": "仍亏损" if (neg_outperform_tr if excess_tr_exact is not None else neg_outperform_proxy) else "",
                    "evidence_sufficient": bool(gate["evidence_sufficient"]),
                    "gate_summary": str(gate["gate_summary"]),
                    "etf_contributions": etf_details,
                    "unfilled_events": [sanitize_public_text(u) for u in unfilled_list[-10:]],
                    "curve": nav_curve,
                }
            )

        # Sort & assign ranks ONLY when not frozen!
        if not w_frozen:
            rows.sort(
                key=lambda r: (
                    -round(float(r["excess_exact"]), 10),
                    round(abs(float(r["max_drawdown_exact"])), 10),
                    str(r["strategy_id"]),
                )
            )
            for idx, r in enumerate(rows, start=1):
                r["rank"] = idx
        else:
            # Deterministic non-ranked display order (by strategy_id) when frozen
            rows.sort(key=lambda r: str(r["strategy_id"]))

        windows_out[w_key] = {
            "window": w_key,
            "available": True,
            "unavailable_reason": "",
            "sample_days": len(w_days),
            "base_day": base_day,
            "end_day": w_days[-1],
            "frozen": w_frozen,
            "freeze_reasons": w_freeze_reasons,
            "is_observation": len(w_days) < min_days,
            "observation_note": f"观察榜（共同样本 {len(w_days)}/{min_days} 交易日，暂不宣称胜者）" if len(w_days) < min_days else "",
            "primary_benchmark_available": w_bench_ok,
            "benchmarks": {
                "csi300_tr": b_csi300_tr,
                "bh_510300": b_510300,
                "bh_equal5": b_eq5,
            },
            "rows": rows,
        }

    return {
        "batch_id": batch_id,
        "track_type": "real_paper_forward",
        "is_legacy_track": is_legacy,
        "started_day": started_day,
        "due_day": due_day,
        "latest_complete_day": last_complete_in_batch or latest_complete_day,
        "common_days": common_days,
        "min_days": min_days,
        "is_observation": common_days < min_days,
        "portfolio_seed_cash": portfolio_seed,
        "slot_seed_cash": seed_cash,
        "codes": codes,
        "participants": expected_rules,
        "expected_slots_per_day": len(expected_rules) * len(codes),
        "pending_missing_slots": pending_missing_slots,
        "frozen": bool(freeze_reasons),
        "freeze_reasons": freeze_reasons,
        "primary_benchmark_available": primary_bench_ok,
        "primary_benchmark_source": tr_source or "未接入(H00300)",
        "default_window": "since_start",
        "windows": windows_out,
    }

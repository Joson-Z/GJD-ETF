"""Offline Q006 v1 controlled ablation, counterfactual flow-filter, and stability engine.

Strictly local offline diagnostic research (in-sample diagnostic analysis, NOT parameter optimization):
- Never touches production strategy registries, live forward ledgers, cloud, or network.
- Never modifies `tools/q006_replay.py`, frozen modules, or `data/pf-release-20261226/*`.
- Opens `history.sqlite` strictly read-only (`?mode=ro`) and verifies all 4 input SHA-256 hashes
  before and after execution.
- Reuses `tools/q006_replay.py`, `tools/paper_forward_replay.py`, `tools/paper_forward.py`,
  `tools/paper_forward_strategies.py`, and `tools/quant_engine.py`.
"""
from __future__ import annotations

import argparse
import json
import math
import random
import sqlite3
import statistics
from contextlib import closing
from dataclasses import asdict, dataclass, replace
from datetime import date
from pathlib import Path
from typing import Mapping, Sequence

from etf_monitor.quotes import SecurityMeta, classify_security
from tools import paper_forward as pf
from tools import paper_forward_leaderboard as board
from tools import paper_forward_replay as pfr
from tools import q006_replay as q6
from tools.paper_forward_strategies import (
    _plan_digest,
    is_week_last_session,
    opening_buy_shares,
    rank_q005_candidates,
    witnessed_orders,
)
from tools.quant_engine import (
    ExecutionConfig,
    _bar_price_limits,
    _lagged_etf_flow_confirmed,
    _try_limit_buy,
    _try_open_buy,
    _try_open_sell,
    calc_trade_fee,
    round_tick,
)
from tools.splits import OhlcvBar

CODES: tuple[str, ...] = q6.CODES
TECH_CODES: tuple[str, ...] = tuple(c for c in CODES if c != q6.BENCHMARK_CODE)
META: dict[str, SecurityMeta] = q6.META
BENCHMARK_CODE = q6.BENCHMARK_CODE
INDUSTRY_MAP: dict[str, str] = q6.INDUSTRY_MAP
SEED_CASH: float = q6.SEED_CASH
TOTAL_CASH: float = q6.TOTAL_CASH
SLOT_COST_CAP: float = q6.SLOT_COST_CAP
PORTFOLIO_COST_CAP: float = q6.PORTFOLIO_COST_CAP
MAX_OCCUPIED_SLOTS: int = q6.MAX_OCCUPIED_SLOTS
EXECUTION: ExecutionConfig = q6.EXECUTION

FULL_YEAR_BASE: date = q6.FULL_YEAR_BASE
FULL_YEAR_END: date = q6.FULL_YEAR_END
INDEPENDENT_PERIODS: tuple[tuple[date, date, int], ...] = q6.INDEPENDENT_PERIODS
SECOND_HALF_BASE: date = date(2026, 7, 1)
SECOND_HALF_END: date = date(2026, 12, 25)
SECOND_HALF_EXPECTED_SESSIONS: int = 121

DEFAULT_MC_TRIALS = 1000
DEFAULT_MC_SEED = 20261227


@dataclass(frozen=True)
class AblationConfig:
    """Explicit single-module ablation toggles for Q006 v1 (default = exact Q006 v1 baseline)."""

    name: str = "baseline"
    label: str = "Q006 v1 完整基线"
    description: str = "完整 Q006 v1 规则（与 replay-1y-q006.json 逐日逐笔一致）"
    enable_dip: bool = True
    enable_flow_filter: bool = True
    enable_strong_boost: bool = True
    enable_industry_dedup: bool = True
    enable_daily_exit: bool = True
    enable_ma40_break_exit: bool = True
    enable_trailing_stop_exit: bool = True


BASELINE_CONFIG = AblationConfig()

CORE_ABLATION_CONFIGS: tuple[AblationConfig, ...] = (
    BASELINE_CONFIG,
    AblationConfig(
        name="A1_no_dip",
        label="A1: 关闭分档低吸 (无Q004)",
        description="完全关闭 Q004 分档低吸限价单，保留周度选股、行业去重、强弱首仓与每日退出",
        enable_dip=False,
    ),
    AblationConfig(
        name="A2_no_flow_filter",
        label="A2: 关闭份额确认过滤 (无Q001)",
        description="保留 Q004 分档低吸，关闭 Q001 _lagged_etf_flow_confirmed 份额确认过滤",
        enable_flow_filter=False,
    ),
    AblationConfig(
        name="A3_no_strong_boost",
        label="A3: 关闭强势增配 (无Q002)",
        description="始终按 38% 普通首仓开仓，关闭 Q002 78% 强势首仓增配",
        enable_strong_boost=False,
    ),
    AblationConfig(
        name="A4_no_industry_dedup",
        label="A4: 关闭行业去重 (允许双半导体)",
        description="关闭同行业最多1只限制，允许 588170 与 512480 同时入选并持有（仍受最多2只及成本上限约束）",
        enable_industry_dedup=False,
    ),
    AblationConfig(
        name="A5_no_daily_exit",
        label="A5: 关闭每日风控退出 (无Q003日内止损)",
        description="仅保留周度落选退出（及受阻重试），关闭每日 MA40 跌破与 ATR 移动止损",
        enable_daily_exit=False,
    ),
)

DIAGNOSTIC_EXIT_DECOMP_CONFIGS: tuple[AblationConfig, ...] = (
    AblationConfig(
        name="A5a_no_ma40_break",
        label="A5a(诊断): 仅关MA40破位退出",
        description="仅关闭每日 MA40*0.98 破位退出，保留移动止损与周度落选退出",
        enable_ma40_break_exit=False,
    ),
    AblationConfig(
        name="A5b_no_trailing_stop",
        label="A5b(诊断): 仅关ATR移动止损",
        description="仅关闭每日 ATR 移动止损退出，保留 MA40 破位与周度落选退出",
        enable_trailing_stop_exit=False,
    ),
)


@dataclass(frozen=True)
class LoadedWindow:
    """Immutable read-only snapshot data for one replay window."""

    warmup: list[str]
    days: list[str]
    sessions: list[str]
    by_code: dict[str, dict[str, OhlcvBar]]
    splits: dict[tuple[str, str], int]
    articles: list[tuple[object, str, str]]
    contexts: list[pf.ASharePolicyContext]
    gaps: dict[str, list[str]]


def load_window_readonly(
    history_db: Path,
    end: date,
    base: date | None = None,
    *,
    allow_missing_shares: bool = False,
) -> LoadedWindow:
    """Load window bars, splits, articles, and contexts strictly read-only (`?mode=ro`)."""
    warmup, days = pfr._window(end, base)
    sessions = warmup + days
    with closing(sqlite3.connect(history_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        by_code, splits = pfr._load(db, sessions)
        articles = pfr._articles(db)
    gaps: dict[str, list[str]] = {}
    contexts = list(pfr._contexts(sessions, by_code, articles, gaps))
    if gaps and not allow_missing_shares:
        raise ValueError(f"缺 {len(gaps)} 日滞后份额，首条 {next(iter(gaps.items()))}")
    return LoadedWindow(
        warmup=warmup,
        days=days,
        sessions=sessions,
        by_code=by_code,
        splits=splits,
        articles=articles,
        contexts=contexts,
        gaps=gaps,
    )


def select_q006_weekly_candidates_ablation(
    bars_by_code: Mapping[str, Sequence[OhlcvBar]],
    codes: Sequence[str] = CODES,
    *,
    benchmark_code: str = BENCHMARK_CODE,
    industry_map: Mapping[str, str] = INDUSTRY_MAP,
    enable_industry_dedup: bool = True,
) -> dict[str, object]:
    """Q006 weekly selection with isolated `enable_industry_dedup` flag."""
    ranking = rank_q005_candidates(bars_by_code, codes, benchmark_code=benchmark_code)
    ranked = list(ranking["ranked"])  # type: ignore[arg-type]
    indicators: dict[str, dict[str, float]] = {
        c: pf._compute_indicators(bars_by_code[c]) for c in sorted(set(codes))
    }

    selected: list[str] = []
    qualified_after_ma20: list[str] = []
    skipped_same_industry: list[dict[str, str]] = []
    seen_industries: set[str] = set()

    for item in ranked:
        code = str(item["code"])
        ind = indicators[code]
        ma20_ok = ind["ma20"] >= ind["ma20_prev"] * q6.MA20_SLOPE_TOL
        if not (bool(item["qualified"]) and ma20_ok):
            continue
        qualified_after_ma20.append(code)
        industry = industry_map[code]
        if enable_industry_dedup and industry in seen_industries:
            skipped_same_industry.append({"code": code, "industry": industry})
            continue
        seen_industries.add(industry)
        selected.append(code)
        if len(selected) >= MAX_OCCUPIED_SLOTS:
            break

    return {
        "signal_day": str(ranking["signal_day"]),
        "bench_ret20": float(ranking["bench_ret20"]),
        "selected": selected,
        "qualified_after_ma20": qualified_after_ma20,
        "skipped_same_industry": skipped_same_industry,
        "ranked": ranked,
        "by_code": ranking["by_code"],
        "indicators": indicators,
    }


def compute_q006_plans_ablation(
    *,
    states_by_code: Mapping[str, q6.Q006SlotState],
    bars_by_code: Mapping[str, Sequence[OhlcvBar]],
    target_day: str,
    config: AblationConfig = BASELINE_CONFIG,
    metas_by_code: Mapping[str, SecurityMeta] | None = None,
    exec_cfg: ExecutionConfig = EXECUTION,
    codes: Sequence[str] = CODES,
    benchmark_code: str = BENCHMARK_CODE,
    industry_map: Mapping[str, str] = INDUSTRY_MAP,
    seed_cash: float = SEED_CASH,
    slot_cost_cap: float = SLOT_COST_CAP,
    portfolio_cost_cap: float = PORTFOLIO_COST_CAP,
) -> dict[str, dict[str, object]]:
    """Generate deterministic T+1 pre-placed orders strictly from completed bars `<= T`."""
    metas = dict(metas_by_code) if metas_by_code is not None else {c: classify_security(c) for c in codes}
    selection = select_q006_weekly_candidates_ablation(
        bars_by_code,
        codes,
        benchmark_code=benchmark_code,
        industry_map=industry_map,
        enable_industry_dedup=config.enable_industry_dedup,
    )
    signal_day = str(selection["signal_day"])
    rebalance_today = is_week_last_session(signal_day)
    weekly_selected: list[str] = list(selection["selected"]) if rebalance_today else []  # type: ignore[arg-type]
    indicators: dict[str, dict[str, float]] = selection["indicators"]  # type: ignore[assignment]
    bench_ind = indicators[benchmark_code]
    bench_above_ma40 = bench_ind["prev_c"] > bench_ind["ma40"]

    # Pass 1: evaluate exits for every slot using only enabled exit triggers
    exit_triggers_by_code: dict[str, list[str]] = {}
    planned_exit_codes: set[str] = set()
    for code in sorted(set(codes)):
        if code == benchmark_code:
            exit_triggers_by_code[code] = []
            continue
        slot = states_by_code[code]
        ind = indicators[code]
        held_shares = slot.total_shares()
        sellable_shares = sum(int(lot["shares"]) for lot in slot.sellable_lots(target_day))
        triggers: list[str] = []
        if held_shares > 0:
            eff_peak = max(slot.position_peak, ind["prev_h"])
            if slot.pending_exit:
                triggers.append("retry_exit")
            if rebalance_today and code not in weekly_selected:
                triggers.append("weekly_dropout")
            if config.enable_daily_exit:
                if config.enable_ma40_break_exit:
                    if ind["prev_c"] < ind["ma40"] * q6.MA40_BREAK_BAND and ind["ma20"] < ind["ma20_prev"]:
                        triggers.append("ma40_break")
                if config.enable_trailing_stop_exit:
                    trail_threshold = eff_peak * (1.0 - max(q6.TRAIL_MIN_DROP, q6.TRAIL_ATR_MULT * ind["atr_pct"]))
                    if eff_peak > 0 and ind["prev_c"] < trail_threshold:
                        triggers.append("trailing_stop")
        exit_triggers_by_code[code] = triggers
        if triggers and sellable_shares > 0:
            planned_exit_codes.add(code)

    kept_portfolio_cost = sum(
        states_by_code[c].open_cost_yuan() for c in codes if c not in planned_exit_codes
    )

    plans: dict[str, dict[str, object]] = {}
    for code in sorted(set(codes)):
        slot = states_by_code[code]
        bars = bars_by_code[code]
        meta = metas[code]
        ind = indicators[code]
        prev_c = ind["prev_c"]
        ma20 = ind["ma20"]
        ma40 = ind["ma40"]
        ma20_prev = ind["ma20_prev"]
        atr_pct = ind["atr_pct"]
        ref_high = ind["ref_high"]
        industry = industry_map[code]

        etf_flow_ok = _lagged_etf_flow_confirmed(list(bars), len(bars) - 1)
        orders: list[dict[str, object]] = []
        dip_flow_blocked = False
        dip_blocked_detail: dict[str, object] | None = None
        exit_triggers = list(exit_triggers_by_code[code])

        if code == benchmark_code:
            orders.append(
                {
                    "action": "hold_flat",
                    "shares": 0,
                    "reason": "基准对照格(510300始终留现金)",
                }
            )
        else:
            held_shares = slot.total_shares()
            sellable = slot.sellable_lots(target_day)
            sellable_shares = sum(int(lot["shares"]) for lot in sellable)

            if exit_triggers and sellable_shares > 0:
                primary = exit_triggers[0]
                orders.append(
                    {
                        "action": "open_sell",
                        "shares": sellable_shares,
                        "exit_triggers": list(exit_triggers),
                        "primary_trigger": primary,
                        "reason": "退出清仓(" + "+".join(exit_triggers) + ")",
                    }
                )
            elif held_shares == 0 and rebalance_today and code in weekly_selected:
                rank_pos = weekly_selected.index(code) + 1
                is_strong = (
                    config.enable_strong_boost
                    and prev_c > ma20
                    and ma20 > ma40
                    and ma20 > ma20_prev
                    and bench_above_ma40
                )
                budget_pct = q6.STRONG_OPEN_PCT if is_strong else q6.NORMAL_OPEN_PCT
                entry_kind = "strong" if is_strong else "normal"
                raw_budget = min(slot.cash, seed_cash) * budget_pct
                rem_slot_cap = max(0.0, slot_cost_cap - slot.open_cost_yuan())
                rem_port_cap = max(0.0, portfolio_cost_cap - kept_portfolio_cost)
                eff_budget = round(min(raw_budget, slot.cash, rem_slot_cap, rem_port_cap), 2)
                qty = opening_buy_shares(eff_budget, prev_c, meta, exec_cfg)
                if qty > 0:
                    orders.append(
                        {
                            "action": "open_buy",
                            "entry_kind": entry_kind,
                            "rank": rank_pos,
                            "industry": industry,
                            "budget_yuan": eff_budget,
                            "shares": qty,
                            "reason": f"周度入选#{rank_pos}·{'强势' if is_strong else '普通'}首仓({int(budget_pct*100)}%)",
                        }
                    )
                else:
                    orders.append(
                        {
                            "action": "hold_flat",
                            "shares": 0,
                            "reason": f"周度入选#{rank_pos}但预算不足1手观望",
                        }
                    )
            elif held_shares > 0 and not exit_triggers:
                placed_dip = False
                if config.enable_dip:
                    unused_tiers = [i for i in range(len(q6.DIP_TIERS)) if i not in slot.used_dip_tiers]
                    if prev_c > ma40 and unused_tiers:
                        t_idx = unused_tiers[0]
                        dd = q6.DIP_TIERS[t_idx]
                        limit_p = round_tick(min(prev_c, ref_high * (1.0 - dd)), meta.decimals)
                        rem_slot_cap = max(0.0, slot_cost_cap - slot.open_cost_yuan())
                        rem_port_cap = max(0.0, portfolio_cost_cap - kept_portfolio_cost)
                        tier_cap = min(seed_cash * q6.DIP_TIER_BUDGET_PCT, slot.cash, rem_slot_cap, rem_port_cap)
                        qty = 100 * q6._affordable_lots_with_fee(tier_cap, limit_p, meta.kind, exec_cfg)
                        if qty > 0:
                            flow_allowed = etf_flow_ok if config.enable_flow_filter else True
                            if flow_allowed:
                                if config.enable_flow_filter:
                                    dip_reason = f"低吸档#{t_idx+1}(-{int(dd*100)}%·份额确认通过)"
                                else:
                                    dip_reason = (
                                        f"低吸档#{t_idx+1}(-{int(dd*100)}%·"
                                        f"{'份额确认通过' if etf_flow_ok else '关闭份额过滤放行'})"
                                    )
                                orders.append(
                                    {
                                        "action": "limit_buy",
                                        "tier": t_idx,
                                        "drawdown_pct": round(dd * 100.0, 2),
                                        "price": limit_p,
                                        "ref_high": round(ref_high, 6),
                                        "budget_yuan": round(tier_cap, 2),
                                        "shares": qty,
                                        "reason": dip_reason,
                                    }
                                )
                                placed_dip = True
                            else:
                                dip_flow_blocked = True
                                dip_blocked_detail = {
                                    "tier": t_idx,
                                    "drawdown_pct": round(dd * 100.0, 2),
                                    "price": limit_p,
                                    "ref_high": round(ref_high, 6),
                                    "budget_yuan": round(tier_cap, 2),
                                    "shares": qty,
                                }
                if not placed_dip:
                    orders.append(
                        {
                            "action": "hold_position",
                            "shares": held_shares,
                            "reason": (
                                f"继续持有(低吸档#{dip_blocked_detail['tier']+1}份额确认拦截)"
                                if dip_flow_blocked and dip_blocked_detail is not None
                                else "继续持有"
                            ),
                        }
                    )
            else:
                orders.append(
                    {
                        "action": "hold_position" if held_shares > 0 else "hold_flat",
                        "shares": held_shares,
                        "reason": "继续持有(待T+1可卖)" if held_shares > 0 else "空仓观望",
                    }
                )

        orders_json = json.dumps(orders, sort_keys=True, ensure_ascii=False)
        summary = "；".join(str(od["reason"]) for od in orders)
        plans[code] = {
            "signal_day": signal_day,
            "target_day": target_day,
            "code": code,
            "industry": industry,
            "signal_close": prev_c,
            "ma20": round(ma20, 6),
            "ma40": round(ma40, 6),
            "ma20_prev": round(ma20_prev, 6),
            "atr_pct": round(atr_pct, 6),
            "ref_high": round(ref_high, 6),
            "rebalance_today": rebalance_today,
            "weekly_selected": list(weekly_selected),
            "bench_above_ma40": bench_above_ma40,
            "etf_flow_ok": etf_flow_ok,
            "dip_flow_blocked": dip_flow_blocked,
            "dip_blocked_detail": dip_blocked_detail,
            "exit_triggers": exit_triggers,
            "orders": orders,
            "orders_json": orders_json,
            "summary": summary,
            "plan_digest": _plan_digest(signal_day, target_day, q6.Q006_STRATEGY_ID, code, prev_c, orders_json),
        }
    return plans


def settle_q006_sessions_ablation(
    *,
    states_by_code: Mapping[str, q6.Q006SlotState],
    bars_before_by_code: Mapping[str, Sequence[OhlcvBar]],
    target_bars_by_code: Mapping[str, OhlcvBar],
    config: AblationConfig = BASELINE_CONFIG,
    metas_by_code: Mapping[str, SecurityMeta] | None = None,
    exec_cfg: ExecutionConfig = EXECUTION,
    codes: Sequence[str] = CODES,
    benchmark_code: str = BENCHMARK_CODE,
    industry_map: Mapping[str, str] = INDUSTRY_MAP,
    suspended_codes: frozenset[str] = frozenset(),
    recorded_plans: Mapping[str, Mapping[str, object]] | None = None,
    seed_cash: float = SEED_CASH,
    slot_cost_cap: float = SLOT_COST_CAP,
    portfolio_cost_cap: float = PORTFOLIO_COST_CAP,
) -> dict[str, object]:
    """Settle one T+1 session under the specified ablation configuration."""
    metas = dict(metas_by_code) if metas_by_code is not None else {c: classify_security(c) for c in codes}
    target_day = next(iter(target_bars_by_code.values())).timestamp

    plans = compute_q006_plans_ablation(
        states_by_code=states_by_code,
        bars_by_code=bars_before_by_code,
        target_day=target_day,
        config=config,
        metas_by_code=metas,
        exec_cfg=exec_cfg,
        codes=codes,
        benchmark_code=benchmark_code,
        industry_map=industry_map,
        seed_cash=seed_cash,
        slot_cost_cap=slot_cost_cap,
        portfolio_cost_cap=portfolio_cost_cap,
    )
    for code, plan in plans.items():
        assert isinstance(plan["orders"], list)
        plan["orders"] = witnessed_orders(
            code,
            plan["orders"],
            recorded_plans[code] if recorded_plans is not None else None,
            float(plan["signal_close"]),
        )

    work: dict[str, dict[str, object]] = {}
    for code in sorted(set(codes)):
        st = states_by_code[code]
        prev_h = bars_before_by_code[code][-1].high
        peak = max(st.position_peak, prev_h) if st.total_shares() > 0 else 0.0
        work[code] = {
            "cash": float(st.cash),
            "lots": [dict(lot) for lot in st.lots],
            "position_peak": peak,
            "used_dip_tiers": set(st.used_dip_tiers),
            "pending_exit": bool(st.pending_exit),
            "positive_wins": list(st.positive_wins),
            "fills": [],
        }

    def _slot_shares(c: str) -> int:
        return sum(int(lot["shares"]) for lot in work[c]["lots"])  # type: ignore[union-attr]

    def _slot_cost(c: str) -> float:
        return sum(float(lot["cost_yuan"]) for lot in work[c]["lots"])  # type: ignore[union-attr]

    def _portfolio_cost() -> float:
        return sum(_slot_cost(c) for c in codes)

    def _occupied_slots_and_industries() -> tuple[int, set[str]]:
        occ_codes = [c for c in codes if c != benchmark_code and _slot_shares(c) > 0]
        return len(occ_codes), {industry_map[c] for c in occ_codes}

    plan_outcomes: dict[str, dict[str, object]] = {}
    for code in sorted(set(codes)):
        plan = plans[code]
        od = plan["orders"][0]  # type: ignore[index]
        plan_outcomes[code] = {
            "signal_day": plan["signal_day"],
            "target_day": target_day,
            "code": code,
            "industry": industry_map[code],
            "action": od["action"],
            "reason": od["reason"],
            "shares": int(od.get("shares", 0)),
            "limit_price": od.get("price"),
            "budget_yuan": od.get("budget_yuan"),
            "tier": od.get("tier"),
            "entry_kind": od.get("entry_kind"),
            "exit_triggers": list(plan["exit_triggers"]),  # type: ignore[arg-type]
            "etf_flow_ok": bool(plan["etf_flow_ok"]),
            "dip_flow_blocked": bool(plan["dip_flow_blocked"]),
            "dip_blocked_detail": plan["dip_blocked_detail"],
            "plan_digest": plan["plan_digest"],
            "status": "hold" if od["action"] in ("hold_flat", "hold_position") else "pending",
            "fill_price": None,
            "fill_shares": 0,
            "fill_fee": 0.0,
            "realized_pnl": 0.0,
            "unfilled_reason": None,
        }

    # Phase 1: Exits (open_sell)
    for code in sorted(set(codes)):
        orders = plans[code]["orders"]
        assert isinstance(orders, list)
        if not orders or orders[0]["action"] != "open_sell":
            continue
        od = orders[0]
        w = work[code]
        outcome = plan_outcomes[code]
        if code in suspended_codes:
            w["pending_exit"] = True
            outcome["status"] = "blocked"
            outcome["unfilled_reason"] = "停牌无法开盘卖出，保留仓位与行业占用并次日重试"
            continue
        target_bar = target_bars_by_code[code]
        prev_c = bars_before_by_code[code][-1].close
        meta = metas[code]
        _lu, lim_dn, _lku, locked_dn = _bar_price_limits(target_bar, prev_c, meta.decimals)
        fp = _try_open_sell(target_bar, meta.decimals, lim_dn, locked_dn, exec_cfg)
        if fp is None:
            w["pending_exit"] = True
            outcome["status"] = "blocked"
            outcome["unfilled_reason"] = "跌停封板无法开盘卖出，保留仓位与行业占用并次日重试"
            continue
        lots: list[dict[str, object]] = w["lots"]  # type: ignore[assignment]
        sellable = [lot for lot in lots if str(lot["buy_day"]) < target_day]
        qty = sum(int(lot["shares"]) for lot in sellable)
        if qty != int(od["shares"]) or qty <= 0:
            raise ValueError(f"{code} {target_day} 卖出数量与预挂计划不一致: {qty} vs {od['shares']}")
        amt = qty * fp
        fee = calc_trade_fee(amt, "sell", meta.kind, exec_cfg)
        cost_basis = sum(float(lot["cost_yuan"]) for lot in sellable)
        pnl = amt - fee - cost_basis
        w["cash"] = float(w["cash"]) + amt - fee
        remaining = [lot for lot in lots if str(lot["buy_day"]) >= target_day]
        w["lots"] = remaining
        if not remaining:
            w["position_peak"] = 0.0
            w["used_dip_tiers"] = set()
            w["pending_exit"] = False
        else:
            w["pending_exit"] = True
        if pnl > 0:
            w["positive_wins"].append(round(pnl, 4))  # type: ignore[union-attr]
        fill = {
            "side": "sell",
            "order_kind": "exit",
            "exit_triggers": list(od.get("exit_triggers", [])),
            "primary_trigger": od.get("primary_trigger"),
            "shares": qty,
            "price": fp,
            "fee": fee,
            "cost_yuan": round(cost_basis, 4),
            "pnl": round(pnl, 2),
            "note": str(od["reason"]),
        }
        w["fills"].append(fill)  # type: ignore[union-attr]
        outcome["status"] = "filled"
        outcome["fill_price"] = fp
        outcome["fill_shares"] = qty
        outcome["fill_fee"] = fee
        outcome["realized_pnl"] = round(pnl, 2)

    # Phase 2: Opening buys (open_buy)
    open_buy_candidates: list[tuple[int, str, dict[str, object]]] = []
    for code in sorted(set(codes)):
        orders = plans[code]["orders"]
        assert isinstance(orders, list)
        if orders and orders[0]["action"] == "open_buy":
            open_buy_candidates.append((int(orders[0].get("rank", 99)), code, orders[0]))
    open_buy_candidates.sort(key=lambda item: (item[0], item[1]))

    for _rank, code, od in open_buy_candidates:
        w = work[code]
        outcome = plan_outcomes[code]
        occ_slots, occ_industries = _occupied_slots_and_industries()
        industry = industry_map[code]
        if code in suspended_codes:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = "停牌无法开盘买入，整单取消"
            continue
        if occ_slots >= MAX_OCCUPIED_SLOTS:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = f"已有{occ_slots}/{MAX_OCCUPIED_SLOTS}只持仓未释放，整单取消"
            continue
        if config.enable_industry_dedup and industry in occ_industries:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = f"同行业({industry})已有持仓未释放，整单取消"
            continue
        target_bar = target_bars_by_code[code]
        prev_c = bars_before_by_code[code][-1].close
        meta = metas[code]
        lim_up, _ld, locked_up, _lkd = _bar_price_limits(target_bar, prev_c, meta.decimals)
        fp = _try_open_buy(target_bar, meta.decimals, lim_up, locked_up, exec_cfg)
        if fp is None:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = "涨停封板无法开盘买入，整单取消"
            continue
        qty = int(od["shares"])
        amt = qty * fp
        fee = calc_trade_fee(amt, "buy", meta.kind, exec_cfg)
        total_cost = amt + fee
        if qty <= 0:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = "预定股数不足1手，整单取消"
            continue
        if total_cost > float(w["cash"]) + 1e-9:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = f"开盘跳空导致现金不足({total_cost:.2f}>{float(w['cash']):.2f})，整单取消"
            continue
        if _slot_cost(code) + total_cost > slot_cost_cap + 1e-9:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = f"开盘跳空导致单格成本超上限({slot_cost_cap:.0f})，整单取消"
            continue
        if _portfolio_cost() + total_cost > portfolio_cost_cap + 1e-9:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = f"开盘跳空导致组合成本超上限({portfolio_cost_cap:.0f})，整单取消"
            continue
        w["cash"] = float(w["cash"]) - total_cost
        w["lots"].append(  # type: ignore[union-attr]
            {
                "kind": "open",
                "entry_kind": str(od["entry_kind"]),
                "tier": None,
                "shares": qty,
                "buy_price": fp,
                "buy_fee": fee,
                "cost_yuan": round(total_cost, 6),
                "buy_day": target_day,
            }
        )
        w["position_peak"] = max(float(w["position_peak"]), fp)
        fill = {
            "side": "buy",
            "order_kind": f"open_{od['entry_kind']}",
            "shares": qty,
            "price": fp,
            "fee": fee,
            "cost_yuan": round(total_cost, 4),
            "pnl": 0.0,
            "note": str(od["reason"]),
        }
        w["fills"].append(fill)  # type: ignore[union-attr]
        outcome["status"] = "filled"
        outcome["fill_price"] = fp
        outcome["fill_shares"] = qty
        outcome["fill_fee"] = fee

    # Phase 3: Dip limit-buys (limit_buy)
    for code in sorted(set(codes)):
        orders = plans[code]["orders"]
        assert isinstance(orders, list)
        if not orders or orders[0]["action"] != "limit_buy":
            continue
        od = orders[0]
        w = work[code]
        outcome = plan_outcomes[code]
        if code in suspended_codes:
            outcome["status"] = "unfilled"
            outcome["unfilled_reason"] = "停牌低吸未成交"
            continue
        target_bar = target_bars_by_code[code]
        prev_c = bars_before_by_code[code][-1].close
        meta = metas[code]
        lim_up, _ld, locked_up, _lkd = _bar_price_limits(target_bar, prev_c, meta.decimals)
        limit_p = float(od["price"])
        fp = _try_limit_buy(target_bar, limit_p, meta.decimals, lim_up, locked_up, exec_cfg)
        if fp is None:
            outcome["status"] = "unfilled"
            if locked_up:
                outcome["unfilled_reason"] = "涨停封板低吸未成交"
            elif target_bar.low <= limit_p + 1e-9:
                outcome["unfilled_reason"] = f"触及限价@{limit_p:.{meta.decimals}f}但未穿透1跳(严格撮合未成交)"
            else:
                outcome["unfilled_reason"] = f"盘中最低{target_bar.low:.{meta.decimals}f}高于限价@{limit_p:.{meta.decimals}f}未成交"
            continue
        qty = int(od["shares"])
        amt = qty * fp
        fee = calc_trade_fee(amt, "buy", meta.kind, exec_cfg)
        total_cost = amt + fee
        if qty <= 0 or total_cost > float(w["cash"]) + 1e-9:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = "低吸资金不足或不足1手，整单取消"
            continue
        if _slot_cost(code) + total_cost > slot_cost_cap + 1e-9:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = f"低吸单格成本超上限({slot_cost_cap:.0f})，整单取消"
            continue
        if _portfolio_cost() + total_cost > portfolio_cost_cap + 1e-9:
            outcome["status"] = "cancelled"
            outcome["unfilled_reason"] = f"低吸组合成本超上限({portfolio_cost_cap:.0f})，整单取消"
            continue
        w["cash"] = float(w["cash"]) - total_cost
        tier_id = int(od["tier"])
        w["lots"].append(  # type: ignore[union-attr]
            {
                "kind": "dip",
                "tier": tier_id,
                "shares": qty,
                "buy_price": fp,
                "buy_fee": fee,
                "cost_yuan": round(total_cost, 6),
                "buy_day": target_day,
            }
        )
        w["used_dip_tiers"].add(tier_id)  # type: ignore[union-attr]
        fill = {
            "side": "buy",
            "order_kind": f"dip_tier{tier_id + 1}",
            "tier": tier_id,
            "shares": qty,
            "price": fp,
            "fee": fee,
            "cost_yuan": round(total_cost, 4),
            "pnl": 0.0,
            "note": str(od["reason"]),
        }
        w["fills"].append(fill)  # type: ignore[union-attr]
        outcome["status"] = "filled"
        outcome["fill_price"] = fp
        outcome["fill_shares"] = qty
        outcome["fill_fee"] = fee

    # Finalize slot states and verify accounting invariants
    new_states: dict[str, q6.Q006SlotState] = {}
    fills_by_code: dict[str, list[dict[str, object]]] = {}
    for code in sorted(set(codes)):
        old = states_by_code[code]
        w = work[code]
        target_bar = target_bars_by_code[code]
        lots = tuple(w["lots"])  # type: ignore[arg-type]
        shares_now = sum(int(lot["shares"]) for lot in lots)
        peak_now = max(float(w["position_peak"]), target_bar.high) if shares_now > 0 else 0.0
        cash_now = round(float(w["cash"]), 6)
        fills = list(w["fills"])  # type: ignore[arg-type]

        expected_cash = old.cash
        expected_shares = old.total_shares()
        for f in fills:
            q = int(f["shares"])
            p = float(f["price"])
            fee = float(f["fee"])
            if f["side"] == "buy":
                expected_cash -= q * p + fee
                expected_shares += q
            else:
                expected_cash += q * p - fee
                expected_shares -= q
        if abs(cash_now - expected_cash) > 0.02:
            raise ValueError(f"Q006({config.name}) {target_day} {code} 现金不守恒: {cash_now} vs {expected_cash}")
        if shares_now != expected_shares:
            raise ValueError(f"Q006({config.name}) {target_day} {code} 份额不守恒: {shares_now} vs {expected_shares}")
        if cash_now < -1e-6 or shares_now < 0:
            raise ValueError(f"Q006({config.name}) {target_day} {code} 出现负现金或负份额")

        st_new = q6.Q006SlotState(
            code=code,
            as_of_day=target_day,
            cash=cash_now,
            lots=lots,
            position_peak=round(peak_now, 6),
            used_dip_tiers=tuple(sorted(w["used_dip_tiers"])),  # type: ignore[arg-type]
            pending_exit=bool(w["pending_exit"]),
            active_days=old.active_days + 1,
            exposed_days=old.exposed_days + (1 if shares_now > 0 else 0),
            trade_count=old.trade_count + len(fills),
            total_fees=round(old.total_fees + sum(float(f["fee"]) for f in fills), 4),
            positive_wins=tuple(w["positive_wins"]),  # type: ignore[arg-type]
        )
        if st_new.open_cost_yuan() > slot_cost_cap + 1e-6:
            raise ValueError(f"Q006({config.name}) {target_day} {code} 单格开仓成本超上限: {st_new.open_cost_yuan()}")
        if code == benchmark_code and shares_now != 0:
            raise ValueError(f"Q006({config.name}) {target_day} 基准格 510300 必须保持空仓")
        new_states[code] = st_new
        fills_by_code[code] = fills

    occ_slots, occ_industries = _occupied_slots_and_industries()
    port_cost = round(sum(s.open_cost_yuan() for s in new_states.values()), 6)
    if occ_slots > MAX_OCCUPIED_SLOTS:
        raise ValueError(f"Q006({config.name}) {target_day} 持仓数超上限: {occ_slots} > {MAX_OCCUPIED_SLOTS}")
    if config.enable_industry_dedup and len(occ_industries) != occ_slots:
        raise ValueError(
            f"Q006({config.name}) {target_day} 同行业重复持仓: slots={occ_slots}, industries={occ_industries}"
        )
    if port_cost > portfolio_cost_cap + 1e-6:
        raise ValueError(f"Q006({config.name}) {target_day} 组合开仓成本超上限: {port_cost} > {portfolio_cost_cap}")

    return {
        "states": new_states,
        "fills_by_code": fills_by_code,
        "plan_outcomes": plan_outcomes,
        "occupied_slots": occ_slots,
        "occupied_industries": sorted(occ_industries),
        "portfolio_open_cost": port_cost,
    }


def _replay_q006_loaded(window: LoadedWindow, config: AblationConfig = BASELINE_CONFIG) -> dict[str, object]:
    """Run Q006 ablation variant on a preloaded read-only window."""
    warmup = window.warmup
    days = window.days
    sessions = window.sessions
    by_code = window.by_code
    splits = window.splits
    contexts = window.contexts

    history = {c: [by_code[c][d] for d in warmup] for c in CODES}
    for (code, sday), scale in sorted(splits.items()):
        if sday <= warmup[-1]:
            history[code] = pfr._rescale(history[code], pfr.SPLITS[code, sday][0], scale)

    base_day = warmup[-1]
    states = q6.initial_q006_states(base_day, CODES, SEED_CASH)

    daily: list[dict[str, object]] = []
    fills: list[dict[str, object]] = []
    plan_records: list[dict[str, object]] = []
    split_checks: list[dict[str, object]] = []

    order_stats: dict[str, object] = {
        "weekly_rebalance_days": 0,
        "open_buy_normal_planned": 0,
        "open_buy_normal_filled": 0,
        "open_buy_normal_cancelled": 0,
        "open_buy_strong_planned": 0,
        "open_buy_strong_filled": 0,
        "open_buy_strong_cancelled": 0,
        "dip_tier1_flow_passed": 0,
        "dip_tier1_flow_blocked": 0,
        "dip_tier1_filled": 0,
        "dip_tier1_unfilled": 0,
        "dip_tier1_cancelled": 0,
        "dip_tier2_flow_passed": 0,
        "dip_tier2_flow_blocked": 0,
        "dip_tier2_filled": 0,
        "dip_tier2_unfilled": 0,
        "dip_tier2_cancelled": 0,
        "dip_total_flow_passed": 0,
        "dip_total_flow_blocked": 0,
        "dip_total_filled": 0,
        "exit_planned": 0,
        "exit_filled": 0,
        "exit_blocked": 0,
        "exit_primary_triggers": {
            "weekly_dropout": 0,
            "ma40_break": 0,
            "trailing_stop": 0,
            "retry_exit": 0,
        },
        "exit_all_triggers": {
            "weekly_dropout": 0,
            "ma40_break": 0,
            "trailing_stop": 0,
            "retry_exit": 0,
        },
    }

    extra_stats: dict[str, int] = {
        "dip_flow_bypassed_planned": 0,
        "dip_flow_bypassed_filled": 0,
        "dual_semiconductor_rebalance_weeks": 0,
        "dual_semiconductor_held_days": 0,
    }

    round_trips: list[dict[str, object]] = []
    open_cycles: dict[str, dict[str, object]] = {}

    for i, (day, _ctx) in enumerate(zip(days, contexts, strict=True)):
        signal = sessions[pf.WARMUP_BARS + i]
        for c in CODES:
            if (c, day) in splits:
                scale = splits[c, day]
                history[c] = pfr._rescale(history[c], pfr.SPLITS[c, day][0], scale)
                pre_close = by_code[c][signal].close
                prior_val = states[c].equity_at(pre_close)
                prior_cost = states[c].open_cost_yuan()
                prior_shares = states[c].total_shares()
                converted = q6.convert_q006_slot_for_split(states[c], scale)
                post_val = converted.equity_at(pre_close / scale)
                post_cost = converted.open_cost_yuan()
                if abs(post_val - prior_val) > 0.01:
                    raise ValueError(f"Q006({config.name}) {c} {day} 拆分前后权益不守恒")
                if abs(post_cost - prior_cost) > 1e-6:
                    raise ValueError(f"Q006({config.name}) {c} {day} 拆分前后成本不守恒")
                states[c] = converted
                split_checks.append(
                    {
                        "code": c,
                        "ex_day": day,
                        "registration_day": pfr.SPLITS[c, day][0],
                        "ratio": scale,
                        "shares_before": prior_shares,
                        "shares_after": converted.total_shares(),
                        "equity_before": prior_val,
                        "equity_after": post_val,
                        "cost_before": prior_cost,
                        "cost_after": post_cost,
                        "conserved": True,
                    }
                )

        # Strictly backward-looking T-close bars (`shares=None` on T so shares stop at T-1)
        before = {c: bars[:-1] + [replace(bars[-1], shares=None)] for c, bars in history.items()}
        current = {c: replace(by_code[c][day], shares=None) for c in CODES}

        saved_plans = compute_q006_plans_ablation(
            states_by_code=states,
            bars_by_code=before,
            target_day=day,
            config=config,
            metas_by_code=META,
            exec_cfg=EXECUTION,
        )
        if any(bool(p["rebalance_today"]) for p in saved_plans.values()):
            order_stats["weekly_rebalance_days"] = int(order_stats["weekly_rebalance_days"]) + 1
            wsel = next(iter(saved_plans.values()))["weekly_selected"]
            if isinstance(wsel, list) and "588170" in wsel and "512480" in wsel:
                extra_stats["dual_semiconductor_rebalance_weeks"] += 1

        settled = settle_q006_sessions_ablation(
            states_by_code=states,
            bars_before_by_code=before,
            target_bars_by_code=current,
            config=config,
            metas_by_code=META,
            exec_cfg=EXECUTION,
            recorded_plans=saved_plans,
        )
        states = settled["states"]  # type: ignore[assignment]
        fills_by_code: dict[str, list[dict[str, object]]] = settled["fills_by_code"]  # type: ignore[assignment]
        outcomes: dict[str, dict[str, object]] = settled["plan_outcomes"]  # type: ignore[assignment]

        if states["588170"].total_shares() > 0 and states["512480"].total_shares() > 0:
            extra_stats["dual_semiconductor_held_days"] += 1

        for c in CODES:
            outcome = outcomes[c]
            plan_records.append(outcome)
            act = str(outcome["action"])
            st_str = str(outcome["status"])

            if outcome["dip_flow_blocked"] and outcome["dip_blocked_detail"] is not None:
                t_idx = int(outcome["dip_blocked_detail"]["tier"])  # type: ignore[index]
                key_b = f"dip_tier{t_idx + 1}_flow_blocked"
                order_stats[key_b] = int(order_stats[key_b]) + 1
                order_stats["dip_total_flow_blocked"] = int(order_stats["dip_total_flow_blocked"]) + 1

            if act == "open_buy":
                ek = str(outcome["entry_kind"])
                order_stats[f"open_buy_{ek}_planned"] = int(order_stats[f"open_buy_{ek}_planned"]) + 1
                if st_str == "filled":
                    order_stats[f"open_buy_{ek}_filled"] = int(order_stats[f"open_buy_{ek}_filled"]) + 1
                else:
                    order_stats[f"open_buy_{ek}_cancelled"] = int(order_stats[f"open_buy_{ek}_cancelled"]) + 1
            elif act == "limit_buy":
                t_idx = int(outcome["tier"])  # type: ignore[arg-type]
                pfx = f"dip_tier{t_idx + 1}"
                if not bool(outcome["etf_flow_ok"]):
                    extra_stats["dip_flow_bypassed_planned"] += 1
                    if st_str == "filled":
                        extra_stats["dip_flow_bypassed_filled"] += 1
                order_stats[f"{pfx}_flow_passed"] = int(order_stats[f"{pfx}_flow_passed"]) + 1
                order_stats["dip_total_flow_passed"] = int(order_stats["dip_total_flow_passed"]) + 1
                if st_str == "filled":
                    order_stats[f"{pfx}_filled"] = int(order_stats[f"{pfx}_filled"]) + 1
                    order_stats["dip_total_filled"] = int(order_stats["dip_total_filled"]) + 1
                elif st_str == "cancelled":
                    order_stats[f"{pfx}_cancelled"] = int(order_stats[f"{pfx}_cancelled"]) + 1
                else:
                    order_stats[f"{pfx}_unfilled"] = int(order_stats[f"{pfx}_unfilled"]) + 1
            elif act == "open_sell":
                order_stats["exit_planned"] = int(order_stats["exit_planned"]) + 1
                if st_str == "filled":
                    order_stats["exit_filled"] = int(order_stats["exit_filled"]) + 1
                else:
                    order_stats["exit_blocked"] = int(order_stats["exit_blocked"]) + 1
                triggers = list(outcome["exit_triggers"])  # type: ignore[arg-type]
                if triggers:
                    prim_map: dict[str, int] = order_stats["exit_primary_triggers"]  # type: ignore[assignment]
                    all_map: dict[str, int] = order_stats["exit_all_triggers"]  # type: ignore[assignment]
                    prim_map[triggers[0]] = prim_map.get(triggers[0], 0) + 1
                    for trg in triggers:
                        all_map[trg] = all_map.get(trg, 0) + 1

            for f in fills_by_code[c]:
                rec_fill = dict(f, code=c, industry=INDUSTRY_MAP[c], day=day, signal_day=signal)
                fills.append(rec_fill)
                if f["side"] == "buy":
                    if c not in open_cycles:
                        open_cycles[c] = {
                            "code": c,
                            "industry": INDUSTRY_MAP[c],
                            "entry_day": day,
                            "entry_kind": str(f["order_kind"]),
                            "dip_tiers_filled": [],
                            "buy_fills": 1,
                            "total_cost_yuan": float(f["cost_yuan"]),
                            "buy_fees": float(f["fee"]),
                            "buy_lots": [
                                {
                                    "day": day,
                                    "signal_day": signal,
                                    "order_kind": str(f["order_kind"]),
                                    "tier": f.get("tier"),
                                    "shares": int(f["shares"]),
                                    "price": float(f["price"]),
                                    "fee": float(f["fee"]),
                                    "cost_yuan": float(f["cost_yuan"]),
                                    "etf_flow_ok": bool(outcome["etf_flow_ok"]),
                                }
                            ],
                        }
                    else:
                        cyc = open_cycles[c]
                        cyc["buy_fills"] = int(cyc["buy_fills"]) + 1
                        cyc["total_cost_yuan"] = round(float(cyc["total_cost_yuan"]) + float(f["cost_yuan"]), 4)
                        cyc["buy_fees"] = round(float(cyc["buy_fees"]) + float(f["fee"]), 4)
                        if "tier" in f:
                            cyc["dip_tiers_filled"].append(int(f["tier"]) + 1)  # type: ignore[union-attr]
                        cyc["buy_lots"].append(  # type: ignore[union-attr]
                            {
                                "day": day,
                                "signal_day": signal,
                                "order_kind": str(f["order_kind"]),
                                "tier": f.get("tier"),
                                "shares": int(f["shares"]),
                                "price": float(f["price"]),
                                "fee": float(f["fee"]),
                                "cost_yuan": float(f["cost_yuan"]),
                                "etf_flow_ok": bool(outcome["etf_flow_ok"]),
                            }
                        )
                elif f["side"] == "sell" and c in open_cycles and states[c].total_shares() == 0:
                    cyc = open_cycles.pop(c)
                    round_trips.append(
                        {
                            **{k: v for k, v in cyc.items() if k != "buy_lots"},
                            "exit_day": day,
                            "exit_price": float(f["price"]),
                            "exit_shares": int(f["shares"]),
                            "exit_reason": str(f.get("primary_trigger") or f["note"]),
                            "exit_triggers": list(f.get("exit_triggers", [])),
                            "proceeds_net_yuan": round(int(f["shares"]) * float(f["price"]) - float(f["fee"]), 4),
                            "sell_fee": float(f["fee"]),
                            "total_fees": round(float(cyc["buy_fees"]) + float(f["fee"]), 4),
                            "pnl_yuan": float(f["pnl"]),
                            "status": "closed",
                            "buy_lots": cyc["buy_lots"],
                        }
                    )

        equity = sum(states[c].equity_at(current[c].close) for c in CODES)
        cash = sum(states[c].cash for c in CODES)
        port_open_cost = float(settled["portfolio_open_cost"])
        exposure_pct = round((1.0 - cash / equity) * 100.0, 4)
        daily.append(
            {
                "day": day,
                "equity": round(equity, 6),
                "cash": round(cash, 6),
                "exposure_pct": exposure_pct,
                "open_cost_yuan": round(port_open_cost, 4),
                "open_cost_pct": round(port_open_cost / TOTAL_CASH * 100.0, 4),
                "occupied_slots": int(settled["occupied_slots"]),
                "occupied_industries": list(settled["occupied_industries"]),  # type: ignore[arg-type]
                "shares": {c: states[c].total_shares() for c in CODES},
                "equity_per_code": {c: round(states[c].equity_at(current[c].close), 6) for c in CODES},
            }
        )

        for c in CODES:
            history[c] = history[c][-pf.WARMUP_BARS:] + [by_code[c][day]]

    end_day = days[-1]
    for c, cyc in sorted(open_cycles.items()):
        end_close = by_code[c][end_day].close
        mkt_val = round(states[c].total_shares() * end_close, 4)
        round_trips.append(
            {
                **{k: v for k, v in cyc.items() if k != "buy_lots"},
                "exit_day": None,
                "exit_price": end_close,
                "exit_shares": states[c].total_shares(),
                "exit_reason": None,
                "exit_triggers": [],
                "mark_to_market_yuan": mkt_val,
                "sell_fee": 0.0,
                "total_fees": float(cyc["buy_fees"]),
                "pnl_yuan": round(mkt_val - float(cyc["total_cost_yuan"]), 2),
                "status": "open_at_end",
                "buy_lots": cyc["buy_lots"],
            }
        )

    curve = {base_day: TOTAL_CASH, **{d["day"]: d["equity"] for d in daily}}
    metrics = pfr._metrics(curve)
    with_div = pfr._with_dividends(curve, {d["day"]: d["shares"] for d in daily})

    peak_exp_row = max(daily, key=lambda d: float(d["exposure_pct"]))
    peak_cost_row = max(daily, key=lambda d: float(d["open_cost_yuan"]))

    per_code_summary: dict[str, dict[str, object]] = {}
    for c in CODES:
        c_fills = [f for f in fills if f["code"] == c]
        end_close = by_code[c][end_day].close
        end_eq = states[c].equity_at(end_close)
        realized = round(sum(float(f["pnl"]) for f in c_fills if f["side"] == "sell"), 2)
        unrealized = round(states[c].total_shares() * end_close - states[c].open_cost_yuan(), 2)
        per_code_summary[c] = {
            "industry": INDUSTRY_MAP[c],
            "trade_count": len(c_fills),
            "buy_count": sum(1 for f in c_fills if f["side"] == "buy"),
            "sell_count": sum(1 for f in c_fills if f["side"] == "sell"),
            "open_buy_fills": sum(1 for f in c_fills if str(f.get("order_kind", "")).startswith("open_")),
            "dip_buy_fills": sum(1 for f in c_fills if str(f.get("order_kind", "")).startswith("dip_")),
            "exit_fills": sum(1 for f in c_fills if f["side"] == "sell"),
            "fees": round(sum(float(f["fee"]) for f in c_fills), 2),
            "end_shares": states[c].total_shares(),
            "end_cash": round(states[c].cash, 2),
            "end_open_cost_yuan": round(states[c].open_cost_yuan(), 2),
            "end_equity": round(end_eq, 2),
            "net_pnl_yuan": round(end_eq - SEED_CASH, 2),
            "realized_pnl_yuan": realized,
            "unrealized_pnl_yuan": unrealized,
            "exposed_days": states[c].exposed_days,
        }

    # Independent equity verification for every ablation variant
    split_list = [{"code": c, "day": d, "ratio": r} for (c, d), r in splits.items()]
    end_closes = {c: by_code[c][end_day].close for c in CODES}
    recomp = q6.recompute_equity_independently(
        days=days,
        fills=fills,
        end_closes=end_closes,
        splits=split_list,
    )
    if (
        abs(float(recomp["end_equity"]) - float(daily[-1]["equity"])) > 1e-3
        or abs(float(recomp["end_equity_with_dividends"]) - float(with_div["equity_by_day"][end_day])) > 1e-3
        or abs(float(recomp["total_fees"]) - round(sum(float(f["fee"]) for f in fills), 2)) > 1e-2
    ):
        raise RuntimeError(f"消融变体 {config.name} 独立权益复算不匹配: {recomp}")

    return {
        "variant": config.name,
        "label": config.label,
        "description": config.description,
        "config": asdict(config),
        "strategy_id": q6.Q006_STRATEGY_ID,
        "version": q6.Q006_RULE_VERSION,
        "base_day": base_day,
        "start_day": days[0],
        "end_day": end_day,
        "sessions": len(days),
        "checked_settlements": len(days) * len(CODES),
        "daily": daily,
        "fills": fills,
        "plan_records": plan_records,
        "split_checks": split_checks,
        "order_stats": order_stats,
        "extra_stats": extra_stats,
        "round_trips": round_trips,
        "per_code_summary": per_code_summary,
        "splits": split_list,
        **metrics,
        "with_dividends": with_div,
        "trade_count": len(fills),
        "fees": round(sum(float(f["fee"]) for f in fills), 2),
        "average_exposure_pct": round(sum(float(d["exposure_pct"]) for d in daily) / len(daily), 4),
        "peak_exposure_pct": float(peak_exp_row["exposure_pct"]),
        "peak_exposure_day": str(peak_exp_row["day"]),
        "max_open_cost_yuan": float(peak_cost_row["open_cost_yuan"]),
        "max_open_cost_pct": float(peak_cost_row["open_cost_pct"]),
        "max_open_cost_day": str(peak_cost_row["day"]),
        "end_equity": daily[-1]["equity"],
        "end_equity_with_dividends": with_div["equity_by_day"][end_day],
        "independent_recomp_ok": True,
    }


def replay_q006_ablation(
    history_db: Path,
    end: date,
    base: date | None = None,
    *,
    config: AblationConfig = BASELINE_CONFIG,
    allow_missing_shares: bool = False,
) -> dict[str, object]:
    """Run one Q006 ablation variant on read-only `history.sqlite`."""
    window = load_window_readonly(history_db, end, base, allow_missing_shares=allow_missing_shares)
    return _replay_q006_loaded(window, config)


def summarize_variant(res: Mapping[str, object], baseline_ref: Mapping[str, object] | None = None) -> dict[str, object]:
    """Extract compact standardized KPI table row for any strategy or ablation variant."""
    wd = res.get("with_dividends")
    if isinstance(wd, Mapping):
        wd_ret = float(wd["return_pct"])
        wd_mdd = float(wd["max_drawdown_pct"])
        wd_sharpe = wd["daily_sharpe_annualized_252_rf0"]
        wd_eq_map = wd["equity_by_day"]
        end_key = str(res["end_day"]) if "end_day" in res else max(wd_eq_map.keys())
        end_eq_wd = float(wd_eq_map[end_key])
    else:
        wd_ret = float(res["return_pct"])
        wd_mdd = float(res["max_drawdown_pct"])
        wd_sharpe = res.get("daily_sharpe_annualized_252_rf0")
        eq_map = res.get("equity_by_day")
        if isinstance(eq_map, Mapping) and eq_map:
            end_key = str(res["end_day"]) if "end_day" in res else max(eq_map.keys())
            end_eq_wd = float(eq_map[end_key])
        else:
            end_eq_wd = float(res.get("end_equity", TOTAL_CASH * (1.0 + wd_ret / 100.0)))

    raw_ret = float(res["return_pct"])
    avg_exp = float(res["average_exposure_pct"]) if res.get("average_exposure_pct") is not None else None
    peak_exp = float(res["peak_exposure_pct"]) if res.get("peak_exposure_pct") is not None else None
    calmar = round(wd_ret / abs(wd_mdd), 4) if wd_mdd < -1e-9 else None
    ret_per_exp = round(wd_ret / avg_exp, 4) if avg_exp and avg_exp > 1e-9 else None
    mdd_per_exp = round(abs(wd_mdd) / avg_exp, 4) if avg_exp and avg_exp > 1e-9 else None

    row: dict[str, object] = {
        "with_dividends_return_pct": round(wd_ret, 4),
        "raw_return_pct": round(raw_ret, 4),
        "max_drawdown_pct": round(wd_mdd, 4),
        "daily_sharpe_annualized_252_rf0": wd_sharpe,
        "calmar_ratio": calmar,
        "average_exposure_pct": round(avg_exp, 4) if avg_exp is not None else None,
        "peak_exposure_pct": round(peak_exp, 4) if peak_exp is not None else None,
        "peak_exposure_day": res.get("peak_exposure_day"),
        "max_open_cost_yuan": res.get("max_open_cost_yuan"),
        "max_open_cost_pct": res.get("max_open_cost_pct"),
        "return_per_avg_exposure": ret_per_exp,
        "mdd_per_avg_exposure": mdd_per_exp,
        "trade_count": res.get("trade_count"),
        "fees": res.get("fees"),
        "end_equity": round(float(res.get("end_equity", end_eq_wd)), 2),
        "end_equity_with_dividends": round(end_eq_wd, 2),
    }
    if baseline_ref is not None:
        b_wd = baseline_ref["with_dividends"]  # type: ignore[index]
        b_ret = float(b_wd["return_pct"])  # type: ignore[index]
        b_mdd = float(b_wd["max_drawdown_pct"])  # type: ignore[index]
        b_sh = b_wd["daily_sharpe_annualized_252_rf0"]  # type: ignore[index]
        b_exp = float(baseline_ref["average_exposure_pct"])
        b_eq = float(b_wd["equity_by_day"][str(baseline_ref["end_day"])])  # type: ignore[index]
        row["delta_vs_baseline"] = {
            "return_pct": round(wd_ret - b_ret, 4),
            "max_drawdown_pct": round(wd_mdd - b_mdd, 4),
            "sharpe": round(float(wd_sharpe) - float(b_sh), 4)
            if wd_sharpe is not None and b_sh is not None
            else None,
            "average_exposure_pct": round(avg_exp - b_exp, 4) if avg_exp is not None else None,
            "end_equity_yuan": round(end_eq_wd - b_eq, 2),
        }
    return row


def slice_continuous_subwindow(
    strategy_data: Mapping[str, object],
    base_day: str,
    end_day: str,
) -> dict[str, object]:
    """Slice a continuous equity curve (`with_dividends` + raw) from `base_day` to `end_day`."""
    wd = strategy_data.get("with_dividends")
    raw_eq_map: Mapping[str, float] = strategy_data["equity_by_day"]  # type: ignore[assignment]
    wd_eq_map: Mapping[str, float] = (
        wd["equity_by_day"] if isinstance(wd, Mapping) else raw_eq_map  # type: ignore[assignment]
    )
    days_all = sorted(d for d in wd_eq_map if base_day <= d <= end_day)
    if not days_all or days_all[0] != base_day or days_all[-1] != end_day:
        raise ValueError(f"连续切片缺少边界日期: {base_day}..{end_day}")

    raw_curve = {d: float(raw_eq_map[d]) for d in days_all}
    wd_curve = {d: float(wd_eq_map[d]) for d in days_all}
    raw_m = pfr._metrics(raw_curve)
    wd_m = pfr._metrics(wd_curve)
    active_days = days_all[1:]

    daily_rows = strategy_data.get("daily")
    avg_exp = None
    peak_exp = None
    peak_exp_day = None
    if isinstance(daily_rows, Sequence):
        sub_daily = [d for d in daily_rows if base_day < str(d["day"]) <= end_day]
        if sub_daily:
            avg_exp = round(sum(float(d["exposure_pct"]) for d in sub_daily) / len(sub_daily), 4)
            pk = max(sub_daily, key=lambda d: float(d["exposure_pct"]))
            peak_exp = float(pk["exposure_pct"])
            peak_exp_day = str(pk["day"])

    fills = strategy_data.get("fills")
    sub_trades = None
    sub_fees = None
    if isinstance(fills, Sequence):
        sub_fills = [f for f in fills if base_day < str(f["day"]) <= end_day]
        sub_trades = len(sub_fills)
        sub_fees = round(sum(float(f["fee"]) for f in sub_fills), 2)

    return {
        "base_day": base_day,
        "start_day": active_days[0],
        "end_day": end_day,
        "sessions": len(active_days),
        "start_equity_with_dividends": round(wd_curve[base_day], 2),
        "end_equity_with_dividends": round(wd_curve[end_day], 2),
        "with_dividends_return_pct": wd_m["return_pct"],
        "raw_return_pct": raw_m["return_pct"],
        "max_drawdown_pct": wd_m["max_drawdown_pct"],
        "daily_sharpe_annualized_252_rf0": wd_m["daily_sharpe_annualized_252_rf0"],
        "average_exposure_pct": avg_exp,
        "peak_exposure_pct": peak_exp,
        "peak_exposure_day": peak_exp_day,
        "trade_count": sub_trades,
        "fees": sub_fees,
    }


def _split_factor_between(
    splits: Mapping[tuple[str, str], int],
    code: str,
    buy_day: str,
    exit_day: str,
) -> int:
    factor = 1
    for (c, sday), ratio in sorted(splits.items()):
        if c == code and buy_day < sday <= exit_day:
            factor *= ratio
    return factor


def compute_lot_and_concentration_attribution(
    res: Mapping[str, object],
    splits: Mapping[tuple[str, str], int],
) -> dict[str, object]:
    """Compute cycle PnL concentration, symbol/industry attribution, and exact lot-type PnL breakdown."""
    round_trips: list[dict[str, object]] = list(res["round_trips"])  # type: ignore[arg-type]
    end_day = str(res["end_day"])
    total_net_pnl = round(float(res["end_equity"]) - TOTAL_CASH, 2)

    sorted_desc = sorted(round_trips, key=lambda r: float(r["pnl_yuan"]), reverse=True)
    sorted_asc = sorted(round_trips, key=lambda r: float(r["pnl_yuan"]))
    wins = [r for r in round_trips if float(r["pnl_yuan"]) > 0]
    losses = [r for r in round_trips if float(r["pnl_yuan"]) <= 0]
    gross_profit = round(sum(float(r["pnl_yuan"]) for r in wins), 2)
    gross_loss = round(sum(float(r["pnl_yuan"]) for r in losses), 2)

    top1_pnl = round(float(sorted_desc[0]["pnl_yuan"]), 2) if sorted_desc else 0.0
    top3_pnl = round(sum(float(r["pnl_yuan"]) for r in sorted_desc[:3]), 2)
    worst1_pnl = round(float(sorted_asc[0]["pnl_yuan"]), 2) if sorted_asc else 0.0
    worst3_pnl = round(sum(float(r["pnl_yuan"]) for r in sorted_asc[:3]), 2)

    pos_hhi = (
        round(sum((float(r["pnl_yuan"]) / gross_profit) ** 2 for r in wins), 4)
        if gross_profit > 1e-9
        else None
    )

    # Exact lot-level PnL attribution (open_normal, open_strong, dip_tier1, dip_tier2)
    lot_groups: dict[str, dict[str, object]] = {}
    lot_records: list[dict[str, object]] = []
    max_reconcile_err = 0.0

    for rt in round_trips:
        code = str(rt["code"])
        exit_day = str(rt["exit_day"]) if rt["exit_day"] is not None else end_day
        exit_price = float(rt["exit_price"])
        total_exit_shares = int(rt["exit_shares"])
        total_sell_fee = float(rt["sell_fee"])
        buy_lots: list[dict[str, object]] = list(rt.get("buy_lots", []))  # type: ignore[arg-type]

        cycle_lot_sum = 0.0
        for lot in buy_lots:
            bday = str(lot["day"])
            sfac = _split_factor_between(splits, code, bday, exit_day)
            adj_shares = int(lot["shares"]) * sfac
            prop_sell_fee = (
                total_sell_fee * (adj_shares / total_exit_shares) if total_exit_shares > 0 else 0.0
            )
            proceeds_net = adj_shares * exit_price - prop_sell_fee
            lot_pnl = proceeds_net - float(lot["cost_yuan"])
            cycle_lot_sum += lot_pnl
            kind = str(lot["order_kind"])
            grp = lot_groups.setdefault(
                kind,
                {
                    "lot_count": 0,
                    "win_count": 0,
                    "loss_count": 0,
                    "total_cost_yuan": 0.0,
                    "total_pnl_yuan": 0.0,
                },
            )
            grp["lot_count"] = int(grp["lot_count"]) + 1
            if lot_pnl > 0:
                grp["win_count"] = int(grp["win_count"]) + 1
            else:
                grp["loss_count"] = int(grp["loss_count"]) + 1
            grp["total_cost_yuan"] = round(float(grp["total_cost_yuan"]) + float(lot["cost_yuan"]), 2)
            grp["total_pnl_yuan"] = round(float(grp["total_pnl_yuan"]) + lot_pnl, 2)

            lot_records.append(
                {
                    "code": code,
                    "industry": INDUSTRY_MAP[code],
                    "buy_day": bday,
                    "signal_day": str(lot["signal_day"]),
                    "exit_day": rt["exit_day"],
                    "status": rt["status"],
                    "order_kind": kind,
                    "tier": lot.get("tier"),
                    "etf_flow_ok": bool(lot.get("etf_flow_ok", True)),
                    "buy_shares": int(lot["shares"]),
                    "split_factor": sfac,
                    "buy_price": float(lot["price"]),
                    "exit_price": exit_price,
                    "cost_yuan": round(float(lot["cost_yuan"]), 2),
                    "pnl_yuan": round(lot_pnl, 2),
                    "return_pct": round(lot_pnl / float(lot["cost_yuan"]) * 100.0, 2)
                    if float(lot["cost_yuan"]) > 0
                    else 0.0,
                }
            )
        max_reconcile_err = max(max_reconcile_err, abs(cycle_lot_sum - float(rt["pnl_yuan"])))

    for grp in lot_groups.values():
        cnt = int(grp["lot_count"])
        cost = float(grp["total_cost_yuan"])
        pnl = float(grp["total_pnl_yuan"])
        grp["win_rate_pct"] = round(int(grp["win_count"]) / cnt * 100.0, 2) if cnt else 0.0
        grp["return_on_cost_pct"] = round(pnl / cost * 100.0, 2) if cost > 0 else 0.0

    # Symbol & industry attribution
    per_code: Mapping[str, Mapping[str, object]] = res["per_code_summary"]  # type: ignore[assignment]
    symbol_attr: dict[str, dict[str, object]] = {}
    industry_attr: dict[str, dict[str, object]] = {}
    for c in CODES:
        pc = per_code[c]
        net_pnl = float(pc["net_pnl_yuan"])
        ind = str(pc["industry"])
        symbol_attr[c] = {
            "industry": ind,
            "net_pnl_yuan": round(net_pnl, 2),
            "share_of_total_net_pnl_pct": round(net_pnl / total_net_pnl * 100.0, 2)
            if abs(total_net_pnl) > 1e-6
            else None,
            "realized_pnl_yuan": pc["realized_pnl_yuan"],
            "unrealized_pnl_yuan": pc["unrealized_pnl_yuan"],
            "trade_count": pc["trade_count"],
            "open_buy_fills": pc["open_buy_fills"],
            "dip_buy_fills": pc["dip_buy_fills"],
            "exit_fills": pc["exit_fills"],
            "fees": pc["fees"],
            "exposed_days": pc["exposed_days"],
        }
        ia = industry_attr.setdefault(
            ind,
            {"codes": [], "net_pnl_yuan": 0.0, "trade_count": 0, "exposed_days": 0},
        )
        ia["codes"].append(c)  # type: ignore[union-attr]
        ia["net_pnl_yuan"] = round(float(ia["net_pnl_yuan"]) + net_pnl, 2)
        ia["trade_count"] = int(ia["trade_count"]) + int(pc["trade_count"])
        ia["exposed_days"] = int(ia["exposed_days"]) + int(pc["exposed_days"])
    for ia in industry_attr.values():
        ia["share_of_total_net_pnl_pct"] = (
            round(float(ia["net_pnl_yuan"]) / total_net_pnl * 100.0, 2)
            if abs(total_net_pnl) > 1e-6
            else None
        )

    def _compact_rt(rt: Mapping[str, object]) -> dict[str, object]:
        return {
            "code": rt["code"],
            "industry": rt["industry"],
            "entry_day": rt["entry_day"],
            "exit_day": rt["exit_day"],
            "entry_kind": rt["entry_kind"],
            "dip_tiers_filled": rt["dip_tiers_filled"],
            "total_cost_yuan": rt["total_cost_yuan"],
            "pnl_yuan": rt["pnl_yuan"],
            "exit_reason": rt["exit_reason"],
            "status": rt["status"],
        }

    return {
        "total_net_pnl_yuan": total_net_pnl,
        "cycle_count": len(round_trips),
        "closed_cycles": sum(1 for r in round_trips if r["status"] == "closed"),
        "open_cycles_at_end": sum(1 for r in round_trips if r["status"] != "closed"),
        "win_cycles": len(wins),
        "loss_cycles": len(losses),
        "win_rate_pct": round(len(wins) / len(round_trips) * 100.0, 2) if round_trips else 0.0,
        "gross_profit_yuan": gross_profit,
        "gross_loss_yuan": gross_loss,
        "profit_factor": round(gross_profit / abs(gross_loss), 4) if gross_loss < -1e-6 else None,
        "avg_win_yuan": round(gross_profit / len(wins), 2) if wins else 0.0,
        "avg_loss_yuan": round(gross_loss / len(losses), 2) if losses else 0.0,
        "top1_pnl_yuan": top1_pnl,
        "top1_share_of_net_pnl_pct": round(top1_pnl / total_net_pnl * 100.0, 2)
        if abs(total_net_pnl) > 1e-6
        else None,
        "top1_share_of_gross_profit_pct": round(top1_pnl / gross_profit * 100.0, 2)
        if gross_profit > 1e-6
        else None,
        "top3_pnl_yuan": top3_pnl,
        "top3_share_of_net_pnl_pct": round(top3_pnl / total_net_pnl * 100.0, 2)
        if abs(total_net_pnl) > 1e-6
        else None,
        "top3_share_of_gross_profit_pct": round(top3_pnl / gross_profit * 100.0, 2)
        if gross_profit > 1e-6
        else None,
        "net_pnl_ex_top1_yuan": round(total_net_pnl - top1_pnl, 2),
        "net_pnl_ex_top3_yuan": round(total_net_pnl - top3_pnl, 2),
        "worst1_pnl_yuan": worst1_pnl,
        "worst3_pnl_yuan": worst3_pnl,
        "positive_pnl_hhi": pos_hhi,
        "top3_cycles": [_compact_rt(r) for r in sorted_desc[:3]],
        "worst3_cycles": [_compact_rt(r) for r in sorted_asc[:3]],
        "lot_type_attribution": lot_groups,
        "lot_reconcile_max_err_yuan": round(max_reconcile_err, 4),
        "symbol_attribution": symbol_attr,
        "industry_attribution": industry_attr,
        "lot_records": lot_records,
    }


def analyze_flow_filter_counterfactual(
    window: LoadedWindow,
    baseline_res: Mapping[str, object],
    a2_res: Mapping[str, object],
) -> dict[str, object]:
    """Analyze the 78 flow-blocked dip opportunities AND full end-to-end A2_no_flow_filter delta."""
    by_code = window.by_code
    splits = window.splits
    end_day = str(baseline_res["end_day"])
    base_plans: list[dict[str, object]] = list(baseline_res["plan_records"])  # type: ignore[arg-type]
    base_rts: list[dict[str, object]] = list(baseline_res["round_trips"])  # type: ignore[arg-type]
    base_daily_map: dict[str, dict[str, object]] = {
        str(d["day"]): d for d in baseline_res["daily"]  # type: ignore[index]
    }

    # Map (code, day) -> baseline holding cycle active on day
    def _find_cycle(code: str, target_day: str) -> dict[str, object] | None:
        for rt in base_rts:
            if str(rt["code"]) != code:
                continue
            entry_d = str(rt["entry_day"])
            exit_d = str(rt["exit_day"]) if rt["exit_day"] is not None else end_day
            if entry_d <= target_day <= exit_d:
                return rt
        return None

    blocked_plans = [p for p in base_plans if bool(p["dip_flow_blocked"])]
    opp_details: list[dict[str, object]] = []
    dedup_seen_cycle_tier: set[tuple[str, str, int]] = set()

    # Keep track of prior-day close (handling split on target_day)
    sessions = window.sessions
    idx_map = {d: i for i, d in enumerate(sessions)}

    for p in blocked_plans:
        code = str(p["code"])
        signal_day = str(p["signal_day"])
        target_day = str(p["target_day"])
        detail = dict(p["dip_blocked_detail"])  # type: ignore[arg-type]
        tier = int(detail["tier"])
        limit_p = float(detail["price"])
        qty = int(detail["shares"])
        budget = float(detail["budget_yuan"])
        meta = META[code]

        # Replicate exact split scaling on target_day if split occurs on target_day
        target_bar = by_code[code][target_day]
        prev_bar = by_code[code][signal_day]
        split_ratio_today = splits.get((code, target_day), 1)
        prev_c = round(prev_bar.close / split_ratio_today, 6)
        lim_up, _ld, locked_up, _lkd = _bar_price_limits(target_bar, prev_c, meta.decimals)
        fp = _try_limit_buy(target_bar, limit_p, meta.decimals, lim_up, locked_up, EXECUTION)

        cycle = _find_cycle(code, target_day)
        cycle_entry = str(cycle["entry_day"]) if cycle else ""
        cycle_exit = str(cycle["exit_day"]) if (cycle and cycle["exit_day"] is not None) else end_day
        cycle_exit_price = float(cycle["exit_price"]) if cycle else by_code[code][end_day].close
        cycle_closed = bool(cycle and cycle["status"] == "closed")

        if fp is None:
            if locked_up:
                match_status = "locked_up"
            elif target_bar.low <= limit_p + 1e-9:
                match_status = "touched_no_penetration"
            else:
                match_status = "not_reached"
            cf_pnl = None
            cf_ret_pct = None
            cf_cost = None
            dedup_first = False
        else:
            buy_amt = qty * fp
            buy_fee = calc_trade_fee(buy_amt, "buy", meta.kind, EXECUTION)
            buy_cost = buy_amt + buy_fee
            sfac = _split_factor_between(splits, code, target_day, cycle_exit)
            adj_qty = qty * sfac
            exit_amt = adj_qty * cycle_exit_price
            sell_fee = calc_trade_fee(exit_amt, "sell", meta.kind, EXECUTION) if cycle_closed else 0.0
            cf_pnl = round(exit_amt - sell_fee - buy_cost, 2)
            cf_ret_pct = round(cf_pnl / buy_cost * 100.0, 2)
            cf_cost = round(buy_cost, 2)
            match_status = "would_fill"
            key = (code, cycle_entry, tier)
            dedup_first = key not in dedup_seen_cycle_tier
            if dedup_first:
                dedup_seen_cycle_tier.add(key)

        opp_details.append(
            {
                "signal_day": signal_day,
                "target_day": target_day,
                "code": code,
                "industry": INDUSTRY_MAP[code],
                "tier": tier + 1,
                "limit_price": limit_p,
                "target_open": target_bar.open,
                "target_low": target_bar.low,
                "shares": qty,
                "budget_yuan": budget,
                "match_status": match_status,
                "fill_price": fp,
                "cost_yuan": cf_cost,
                "cycle_entry_day": cycle_entry,
                "cycle_exit_day": cycle["exit_day"] if cycle else None,
                "cycle_exit_reason": cycle["exit_reason"] if cycle else None,
                "cycle_exit_price": cycle_exit_price,
                "counterfactual_pnl_yuan": cf_pnl,
                "counterfactual_return_pct": cf_ret_pct,
                "dedup_first_in_cycle_tier": dedup_first,
            }
        )

    would_fill_all = [o for o in opp_details if o["match_status"] == "would_fill"]
    would_fill_dedup = [o for o in would_fill_all if bool(o["dedup_first_in_cycle_tier"])]
    touched_no_pen = [o for o in opp_details if o["match_status"] == "touched_no_penetration"]
    not_reached = [o for o in opp_details if o["match_status"] == "not_reached"]

    def _agg_opps(rows: Sequence[Mapping[str, object]]) -> dict[str, object]:
        wins = [r for r in rows if float(r["counterfactual_pnl_yuan"]) > 0]
        losses = [r for r in rows if float(r["counterfactual_pnl_yuan"]) <= 0]
        tot_pnl = round(sum(float(r["counterfactual_pnl_yuan"]) for r in rows), 2)
        win_pnl = round(sum(float(r["counterfactual_pnl_yuan"]) for r in wins), 2)
        loss_pnl = round(sum(float(r["counterfactual_pnl_yuan"]) for r in losses), 2)
        return {
            "count": len(rows),
            "winning_count": len(wins),
            "losing_count": len(losses),
            "win_rate_pct": round(len(wins) / len(rows) * 100.0, 2) if rows else 0.0,
            "total_counterfactual_pnl_yuan": tot_pnl,
            "missed_profit_from_winners_yuan": win_pnl,
            "avoided_loss_from_losers_yuan": loss_pnl,
            "net_filter_value_yuan": round(-tot_pnl, 2),
        }

    # Level 2: End-to-end A2_no_flow_filter lot attribution (flow-passed vs flow-bypassed dip lots)
    a2_attr = compute_lot_and_concentration_attribution(a2_res, splits)
    base_attr = compute_lot_and_concentration_attribution(baseline_res, splits)

    a2_dip_lots = [r for r in a2_attr["lot_records"] if str(r["order_kind"]).startswith("dip_")]
    a2_bypassed_dips = [r for r in a2_dip_lots if not bool(r["etf_flow_ok"])]
    a2_passed_dips = [r for r in a2_dip_lots if bool(r["etf_flow_ok"])]
    base_dip_lots = [r for r in base_attr["lot_records"] if str(r["order_kind"]).startswith("dip_")]

    def _agg_lots(lots: Sequence[Mapping[str, object]]) -> dict[str, object]:
        wins = [x for x in lots if float(x["pnl_yuan"]) > 0]
        losses = [x for x in lots if float(x["pnl_yuan"]) <= 0]
        tot_cost = round(sum(float(x["cost_yuan"]) for x in lots), 2)
        tot_pnl = round(sum(float(x["pnl_yuan"]) for x in lots), 2)
        return {
            "count": len(lots),
            "winning_count": len(wins),
            "losing_count": len(losses),
            "win_rate_pct": round(len(wins) / len(lots) * 100.0, 2) if lots else 0.0,
            "total_cost_yuan": tot_cost,
            "total_pnl_yuan": tot_pnl,
            "return_on_cost_pct": round(tot_pnl / tot_cost * 100.0, 2) if tot_cost > 0 else 0.0,
        }

    # Compare baseline vs A2 dip fills by (code, cycle_entry, tier) to spot shifted/added fills
    base_dip_keys = {(str(x["code"]), str(x["buy_day"]), int(x["tier"])) for x in base_dip_lots}
    a2_dip_keys = {(str(x["code"]), str(x["buy_day"]), int(x["tier"])) for x in a2_dip_lots}
    only_in_a2 = [x for x in a2_dip_lots if (str(x["code"]), str(x["buy_day"]), int(x["tier"])) not in base_dip_keys]
    only_in_base = [x for x in base_dip_lots if (str(x["code"]), str(x["buy_day"]), int(x["tier"])) not in a2_dip_keys]

    return {
        "blocked_opportunities_total": len(blocked_plans),
        "blocked_by_tier": {
            "tier1": sum(1 for o in opp_details if o["tier"] == 1),
            "tier2": sum(1 for o in opp_details if o["tier"] == 2),
        },
        "opportunity_match_breakdown": {
            "would_fill_all_days": len(would_fill_all),
            "would_fill_dedup_cycle_tier": len(would_fill_dedup),
            "touched_no_penetration": len(touched_no_pen),
            "not_reached": len(not_reached),
        },
        "counterfactual_78_all_hits": _agg_opps(would_fill_all),
        "counterfactual_78_dedup_cycle_tier": _agg_opps(would_fill_dedup),
        "would_fill_opportunity_details": would_fill_all,
        "end_to_end_a2_vs_baseline": {
            "baseline_dip_fills": _agg_lots(base_dip_lots),
            "a2_all_dip_fills": _agg_lots(a2_dip_lots),
            "a2_flow_passed_dip_fills": _agg_lots(a2_passed_dips),
            "a2_flow_bypassed_dip_fills": _agg_lots(a2_bypassed_dips),
            "dips_added_or_shifted_in_a2": only_in_a2,
            "dips_displaced_from_baseline": only_in_base,
            "portfolio_equity_delta_baseline_minus_a2_yuan": round(
                float(baseline_res["end_equity"]) - float(a2_res["end_equity"]), 2
            ),
            "portfolio_return_delta_baseline_minus_a2_pct": round(
                float(baseline_res["return_pct"]) - float(a2_res["return_pct"]), 4
            ),
            "portfolio_mdd_delta_baseline_minus_a2_pct": round(
                float(baseline_res["max_drawdown_pct"]) - float(a2_res["max_drawdown_pct"]), 4
            ),
            "portfolio_sharpe_delta_baseline_minus_a2": round(
                float(baseline_res["with_dividends"]["daily_sharpe_annualized_252_rf0"])  # type: ignore[index]
                - float(a2_res["with_dividends"]["daily_sharpe_annualized_252_rf0"]),  # type: ignore[index]
                4,
            ),
        },
    }


def _split_adjusted_daily_returns(
    by_code: Mapping[str, Mapping[str, OhlcvBar]],
    splits: Mapping[tuple[str, str], int],
    base_day: str,
    days: Sequence[str],
    codes: Sequence[str],
) -> dict[str, list[float]]:
    """Compute exact split-adjusted close-to-close simple returns for each day in `days`."""
    rets: dict[str, list[float]] = {c: [] for c in codes}
    prev_day = base_day
    for day in days:
        for c in codes:
            ratio = splits.get((c, day), 1)
            prev_c = by_code[c][prev_day].close / ratio
            cur_c = by_code[c][day].close
            rets[c].append(cur_c / prev_c - 1.0)
        prev_day = day
    return rets


def _linear_cash_scaled_curve(
    curve_map: Mapping[str, float],
    scale_factor: float,
    base_day: str,
    days: Sequence[str],
) -> dict[str, object]:
    """Scale daily returns of an equity curve linearly to match target exposure (rest in 0% cash)."""
    ordered = [base_day, *days]
    eq = TOTAL_CASH
    scaled = {base_day: round(eq, 6)}
    for prev_d, cur_d in zip(ordered, ordered[1:]):
        r = float(curve_map[cur_d]) / float(curve_map[prev_d]) - 1.0
        eq *= 1.0 + r * scale_factor
        scaled[cur_d] = round(eq, 6)
    m = pfr._metrics(scaled)
    return {
        "scale_factor": round(scale_factor, 4),
        "return_pct": m["return_pct"],
        "max_drawdown_pct": m["max_drawdown_pct"],
        "daily_sharpe_annualized_252_rf0": m["daily_sharpe_annualized_252_rf0"],
        "end_equity": round(scaled[days[-1]], 2),
    }


def _percentile_rank(values: Sequence[float], target: float) -> float:
    if not values:
        return 0.0
    below = sum(1 for v in values if v < target)
    equal = sum(1 for v in values if abs(v - target) <= 1e-12)
    return round((below + 0.5 * equal) / len(values) * 100.0, 2)


def _distribution_summary(values: Sequence[float], q006_val: float, *, higher_is_better: bool = True) -> dict[str, object]:
    sv = sorted(values)
    n = len(sv)
    def _q(p: float) -> float:
        idx = min(n - 1, max(0, int(round(p * (n - 1)))))
        return round(sv[idx], 4)
    p_value = (
        round(sum(1 for v in sv if v >= q006_val - 1e-12) / n, 4)
        if higher_is_better
        else round(sum(1 for v in sv if v <= q006_val + 1e-12) / n, 4)
    )
    return {
        "trials": n,
        "mean": round(statistics.mean(sv), 4),
        "std": round(statistics.stdev(sv), 4) if n > 1 else 0.0,
        "p5": _q(0.05),
        "p10": _q(0.10),
        "p25": _q(0.25),
        "median": _q(0.50),
        "p75": _q(0.75),
        "p90": _q(0.90),
        "p95": _q(0.95),
        "q006_value": round(q006_val, 4),
        "q006_minus_median": round(q006_val - _q(0.50), 4),
        "q006_percentile": _percentile_rank(sv, q006_val),
        "one_sided_p_value": p_value,
    }


def prepare_strict_market_arrays(
    window: LoadedWindow,
    *,
    exec_cfg: ExecutionConfig = EXECUTION,
) -> dict[str, list[dict[str, object]]]:
    """Precompute strictly zero-lookahead daily market arrays matching `q006_replay` conventions."""
    history = {c: [window.by_code[c][d] for d in window.warmup] for c in CODES}
    for (code, sday), scale in sorted(window.splits.items()):
        if sday <= window.warmup[-1]:
            history[code] = pfr._rescale(history[code], pfr.SPLITS[code, sday][0], scale)

    mkt: dict[str, list[dict[str, object]]] = {c: [] for c in CODES}
    for day in window.days:
        for c in CODES:
            sratio = window.splits.get((c, day), 1)
            if sratio != 1:
                history[c] = pfr._rescale(history[c], pfr.SPLITS[c, day][0], sratio)
            before_c = history[c][:-1] + [replace(history[c][-1], shares=None)]
            ind = pf._compute_indicators(before_c)
            flow_ok = _lagged_etf_flow_confirmed(before_c, len(before_c) - 1)
            tbar = replace(window.by_code[c][day], shares=None)
            meta = META[c]
            lim_up, lim_dn, locked_up, locked_dn = _bar_price_limits(tbar, ind["prev_c"], meta.decimals)
            open_buy_px = _try_open_buy(tbar, meta.decimals, lim_up, locked_up, exec_cfg)
            open_sell_px = _try_open_sell(tbar, meta.decimals, lim_dn, locked_dn, exec_cfg)
            mkt[c].append(
                {
                    "day": day,
                    "split_ratio": sratio,
                    "prev_c": ind["prev_c"],
                    "ma40": ind["ma40"],
                    "ref_high": ind["ref_high"],
                    "etf_flow_ok": flow_ok,
                    "target_bar": tbar,
                    "lim_up": lim_up,
                    "locked_up": locked_up,
                    "open_buy_px": open_buy_px,
                    "open_sell_px": open_sell_px,
                    "close": tbar.close,
                }
            )
        for c in CODES:
            history[c] = history[c][-pf.WARMUP_BARS:] + [window.by_code[c][day]]
    return mkt


def run_strict_matched_trial(
    days: Sequence[str],
    mkt: Mapping[str, Sequence[Mapping[str, object]]],
    assigned_episodes: Sequence[tuple[int, str, int, int | None, float]],
    *,
    enable_dip_tiers: bool,
    enforce_dedup: bool = True,
    exec_cfg: ExecutionConfig = EXECUTION,
    seed_cash: float = SEED_CASH,
    slot_cost_cap: float = SLOT_COST_CAP,
    portfolio_cost_cap: float = PORTFOLIO_COST_CAP,
) -> dict[str, object]:
    """Execute one strictly production-parity trial (100-share lots, no close fallback, 10k/20k caps)."""
    n_days = len(days)
    opens_by_t: list[list[tuple[int, str, float, int | None]]] = [[] for _ in range(n_days)]
    for rank, code, s_idx, e_idx, bpct in assigned_episodes:
        if 0 <= s_idx < n_days:
            opens_by_t[s_idx].append((rank, code, bpct, e_idx))
    for lst in opens_by_t:
        lst.sort(key=lambda x: (x[0], x[1]))

    cash: dict[str, float] = {c: float(seed_cash) for c in CODES}
    lots: dict[str, list[list[object]]] = {c: [] for c in CODES}  # [shares_int, cost_yuan_float, buy_day_str]
    used_tiers: dict[str, set[int]] = {c: set() for c in CODES}
    pending_exit: dict[str, bool] = {c: False for c in CODES}
    sched_exit: dict[str, int | None] = {c: None for c in CODES}

    values: list[float] = [float(seed_cash) * len(CODES)]
    exps: list[float] = []
    fills = 0
    fees = 0.0
    locked_up_cancels = 0
    locked_dn_deferrals = 0
    cap_or_cash_cancels = 0
    fractional_violations = 0
    close_fallback_count = 0
    max_slot_cost = 0.0
    max_port_cost = 0.0
    cash_conserved = True

    for t in range(n_days):
        day = days[t]

        # Step 0: Splits before trading (exact share scaling, cost_yuan invariant)
        for c in TECH_CODES:
            sratio = int(mkt[c][t]["split_ratio"])
            if sratio != 1 and lots[c]:
                for lt in lots[c]:
                    lt[0] = int(lt[0]) * sratio
                    if int(lt[0]) % 100 != 0:
                        fractional_violations += 1

        # Snapshot T-close state before Phase 1/2/3 fills (zero lookahead sizing)
        planned_exits: set[str] = set()
        tclose_held: dict[str, int] = {}
        tclose_cash: dict[str, float] = {}
        tclose_cost: dict[str, float] = {}
        for c in TECH_CODES:
            sh = sum(int(lt[0]) for lt in lots[c])
            tclose_held[c] = sh
            tclose_cash[c] = cash[c]
            tclose_cost[c] = sum(float(lt[1]) for lt in lots[c])
            if sh > 0 and (pending_exit[c] or sched_exit[c] == t):
                if any(str(lt[2]) < day for lt in lots[c]):
                    planned_exits.add(c)
        kept_port_cost = sum(tclose_cost[c] for c in TECH_CODES if c not in planned_exits)
        cash_before_day = {c: cash[c] for c in CODES}
        day_cash_delta = {c: 0.0 for c in CODES}

        # Phase 1: Exits (strict open_sell; locked limit-down defers to next day, NEVER falls back to close)
        for c in TECH_CODES:
            if c not in planned_exits:
                continue
            os_px = mkt[c][t]["open_sell_px"]
            if os_px is None:
                pending_exit[c] = True
                locked_dn_deferrals += 1
                continue
            sellable = [lt for lt in lots[c] if str(lt[2]) < day]
            qty = sum(int(lt[0]) for lt in sellable)
            if qty <= 0:
                continue
            if qty % 100 != 0:
                fractional_violations += 1
            fp = float(os_px)
            amt = qty * fp
            fee = calc_trade_fee(amt, "sell", META[c].kind, exec_cfg)
            cash[c] += amt - fee
            day_cash_delta[c] += amt - fee
            rem = [lt for lt in lots[c] if str(lt[2]) >= day]
            lots[c] = rem
            if not rem:
                used_tiers[c].clear()
                pending_exit[c] = False
                sched_exit[c] = None
            else:
                pending_exit[c] = True
            fills += 1
            fees += fee

        # Phase 2: Opening buys (strict 100-share integer lots, locked limit-up cancels whole order)
        for _rank, c, bpct, e_idx in opens_by_t[t]:
            if tclose_held[c] > 0 or lots[c]:
                cap_or_cash_cancels += 1
                continue
            occ_codes = [x for x in TECH_CODES if lots[x]]
            if len(occ_codes) >= MAX_OCCUPIED_SLOTS:
                cap_or_cash_cancels += 1
                continue
            if enforce_dedup and INDUSTRY_MAP[c] in {INDUSTRY_MAP[x] for x in occ_codes}:
                cap_or_cash_cancels += 1
                continue
            step = mkt[c][t]
            prev_c = float(step["prev_c"])
            meta = META[c]
            raw_budget = min(tclose_cash[c], seed_cash) * bpct
            rem_slot = max(0.0, slot_cost_cap - tclose_cost[c])
            rem_port = max(0.0, portfolio_cost_cap - kept_port_cost)
            eff_budget = round(min(raw_budget, tclose_cash[c], rem_slot, rem_port), 2)
            qty = opening_buy_shares(eff_budget, prev_c, meta, exec_cfg)
            if qty <= 0:
                cap_or_cash_cancels += 1
                continue
            if qty % 100 != 0:
                fractional_violations += 1
            ob_px = step["open_buy_px"]
            if ob_px is None:
                locked_up_cancels += 1
                continue
            fp = float(ob_px)
            amt = qty * fp
            fee = calc_trade_fee(amt, "buy", meta.kind, exec_cfg)
            total_cost = amt + fee
            cur_slot_cost = sum(float(lt[1]) for lt in lots[c])
            cur_port_cost = sum(sum(float(lt[1]) for lt in lots[x]) for x in TECH_CODES)
            if (
                total_cost > cash[c] + 1e-9
                or cur_slot_cost + total_cost > slot_cost_cap + 1e-9
                or cur_port_cost + total_cost > portfolio_cost_cap + 1e-9
            ):
                cap_or_cash_cancels += 1
                continue
            cash[c] -= total_cost
            day_cash_delta[c] -= total_cost
            lots[c].append([qty, round(total_cost, 6), day])
            used_tiers[c].clear()
            sched_exit[c] = e_idx
            fills += 1
            fees += fee

        # Phase 3: Dip limit-buys (only when enabled, strictly 100-share lots + 1-tick penetration)
        if enable_dip_tiers:
            for c in TECH_CODES:
                if tclose_held[c] <= 0 or c in planned_exits:
                    continue
                unused = [i for i in range(len(q6.DIP_TIERS)) if i not in used_tiers[c]]
                if not unused:
                    continue
                step = mkt[c][t]
                prev_c = float(step["prev_c"])
                ma40 = float(step["ma40"])
                if prev_c <= ma40 or not bool(step["etf_flow_ok"]):
                    continue
                t_idx = unused[0]
                dd = q6.DIP_TIERS[t_idx]
                meta = META[c]
                ref_high = float(step["ref_high"])
                limit_p = round_tick(min(prev_c, ref_high * (1.0 - dd)), meta.decimals)
                rem_slot = max(0.0, slot_cost_cap - tclose_cost[c])
                rem_port = max(0.0, portfolio_cost_cap - kept_port_cost)
                tier_cap = min(seed_cash * q6.DIP_TIER_BUDGET_PCT, tclose_cash[c], rem_slot, rem_port)
                qty = 100 * q6._affordable_lots_with_fee(tier_cap, limit_p, meta.kind, exec_cfg)
                if qty <= 0:
                    continue
                if qty % 100 != 0:
                    fractional_violations += 1
                tbar: OhlcvBar = step["target_bar"]  # type: ignore[assignment]
                fp = _try_limit_buy(
                    tbar, limit_p, meta.decimals, float(step["lim_up"]), bool(step["locked_up"]), exec_cfg
                )
                if fp is None:
                    continue
                amt = qty * fp
                fee = calc_trade_fee(amt, "buy", meta.kind, exec_cfg)
                total_cost = amt + fee
                cur_slot_cost = sum(float(lt[1]) for lt in lots[c])
                cur_port_cost = sum(sum(float(lt[1]) for lt in lots[x]) for x in TECH_CODES)
                if (
                    total_cost > cash[c] + 1e-9
                    or cur_slot_cost + total_cost > slot_cost_cap + 1e-9
                    or cur_port_cost + total_cost > portfolio_cost_cap + 1e-9
                ):
                    cap_or_cash_cancels += 1
                    continue
                cash[c] -= total_cost
                day_cash_delta[c] -= total_cost
                lots[c].append([qty, round(total_cost, 6), day])
                used_tiers[c].add(t_idx)
                fills += 1
                fees += fee

        # EOD invariants & accounting
        for c in CODES:
            if abs((cash_before_day[c] + day_cash_delta[c]) - cash[c]) > 1e-4 or cash[c] < -1e-6:
                cash_conserved = False
        if lots[BENCHMARK_CODE] or abs(cash[BENCHMARK_CODE] - seed_cash) > 1e-6:
            raise AssertionError("strict random trial violated 510300 cash-only invariant")

        tot_cash = sum(cash.values())
        tot_mv = 0.0
        port_cost = 0.0
        occ_now = [c for c in TECH_CODES if lots[c]]
        if len(occ_now) > MAX_OCCUPIED_SLOTS:
            raise AssertionError(f"strict random trial breached max slots: {len(occ_now)}")
        if enforce_dedup and len({INDUSTRY_MAP[c] for c in occ_now}) != len(occ_now):
            raise AssertionError("strict random trial breached industry dedup")
        for c in TECH_CODES:
            sh = sum(int(lt[0]) for lt in lots[c])
            sc = sum(float(lt[1]) for lt in lots[c])
            if sc > slot_cost_cap + 1e-6:
                raise AssertionError(f"strict random trial breached slot cost cap: {sc}")
            max_slot_cost = max(max_slot_cost, sc)
            port_cost += sc
            tot_mv += sh * float(mkt[c][t]["close"])
        if port_cost > portfolio_cost_cap + 1e-6:
            raise AssertionError(f"strict random trial breached portfolio cost cap: {port_cost}")
        max_port_cost = max(max_port_cost, port_cost)
        eq = tot_cash + tot_mv
        values.append(eq)
        exps.append((1.0 - tot_cash / eq) * 100.0 if eq > 0 else 0.0)

    changes = [b / a - 1.0 for a, b in zip(values, values[1:])]
    ret_pct = (values[-1] / values[0] - 1.0) * 100.0
    mdd_pct = board.compute_portfolio_max_drawdown_pct(values)
    sigma = statistics.stdev(changes) if len(changes) > 1 else 0.0
    sharpe = (statistics.mean(changes) / sigma * math.sqrt(252.0)) if sigma > 1e-12 else None
    avg_exp = sum(exps) / len(exps) if exps else 0.0
    peak_exp = max(exps) if exps else 0.0

    return {
        "return_pct": ret_pct,
        "max_drawdown_pct": mdd_pct,
        "sharpe": sharpe,
        "average_exposure_pct": avg_exp,
        "peak_exposure_pct": peak_exp,
        "trade_count": fills,
        "fees": round(fees, 2),
        "end_equity": round(values[-1], 2),
        "locked_up_cancellations": locked_up_cancels,
        "locked_down_deferrals": locked_dn_deferrals,
        "cap_or_cash_cancellations": cap_or_cash_cancels,
        "fractional_share_violations": fractional_violations,
        "close_fallback_count": close_fallback_count,
        "max_slot_cost_yuan": round(max_slot_cost, 2),
        "max_portfolio_cost_yuan": round(max_port_cost, 2),
        "cash_conserved": cash_conserved,
    }


def run_strict_matched_random_baseline(
    *,
    window: LoadedWindow,
    strategy_res: Mapping[str, object],
    strategy_label: str,
    enable_dip_tiers: bool,
    n_trials: int = DEFAULT_MC_TRIALS,
    seed: int = DEFAULT_MC_SEED,
    precomputed_mkt: Mapping[str, Sequence[Mapping[str, object]]] | None = None,
) -> dict[str, object]:
    """Run strict production-parity matched-execution random baseline (100-share lots, no close fallback)."""
    days = [str(d["day"]) for d in strategy_res["daily"]]  # type: ignore[index]
    n_days = len(days)
    day_to_idx = {d: i for i, d in enumerate(days)}
    mkt = precomputed_mkt if precomputed_mkt is not None else prepare_strict_market_arrays(window)

    target_ret = float(strategy_res["with_dividends"]["return_pct"])  # type: ignore[index]
    target_mdd = float(strategy_res["with_dividends"]["max_drawdown_pct"])  # type: ignore[index]
    target_sh = strategy_res["with_dividends"]["daily_sharpe_annualized_252_rf0"]  # type: ignore[index]
    target_avg_exp = float(strategy_res["average_exposure_pct"])

    episodes: list[tuple[int, str, int, int | None, float]] = []
    for idx, rt in enumerate(strategy_res["round_trips"]):  # type: ignore[index]
        s_idx = day_to_idx[str(rt["entry_day"])]
        e_idx = day_to_idx[str(rt["exit_day"])] if rt["exit_day"] is not None else None
        bpct = q6.STRONG_OPEN_PCT if str(rt["entry_kind"]) == "open_strong" else q6.NORMAL_OPEN_PCT
        episodes.append((idx, str(rt["code"]), s_idx, e_idx, bpct))
    episodes.sort(key=lambda x: (x[2], x[3] if x[3] is not None else n_days, x[0]))

    # Strict identity check (actual symbols, shift=0) -> MUST reproduce target strategy with ~0.0000pp distortion
    ident = run_strict_matched_trial(days, mkt, episodes, enable_dip_tiers=enable_dip_tiers, enforce_dedup=True)

    def _run_suite(shift_time: bool, rng: random.Random) -> dict[str, object]:
        rets: list[float] = []
        mdds: list[float] = []
        sharpes: list[float] = []
        exps: list[float] = []
        trades: list[int] = []
        fees_list: list[float] = []
        tot_fills = 0
        tot_lu = 0
        tot_ld = 0
        tot_cap = 0
        tot_frac = 0
        tot_fb = 0
        max_sc = 0.0
        max_pc = 0.0
        all_conserved = True

        for _ in range(n_trials):
            shift = rng.randrange(n_days) if shift_time and n_days > 0 else 0
            used_c: list[set[str]] = [set() for _ in range(n_days)]
            used_i: list[set[str]] = [set() for _ in range(n_days)]
            assigned: list[tuple[int, str, int, int | None, float]] = []

            for rnk, _orig_c, s, e, bpct in episodes:
                end_i = e if e is not None else n_days
                dur = end_i - s
                if not shift_time:
                    segs = [(s, e)]
                else:
                    ns = (s + shift) % n_days
                    ne = ns + dur
                    segs = []
                    if ne <= n_days:
                        seg_e = None if (e is None and ne == n_days) else (ne if ne < n_days else None)
                        segs.append((ns, seg_e))
                    else:
                        segs.append((ns, None))
                        rem_end = ne - n_days
                        if rem_end > 0:
                            segs.append((0, rem_end))

                for seg_s, seg_e in segs:
                    stop = seg_e if seg_e is not None else n_days
                    # Prevent impossible same-day sell+open_buy on the exact same ticker (`tclose_held[c] > 0`),
                    # while allowing same-industry handoff after Phase 1 exit (`used_i` spans `[seg_s, stop)`).
                    stop_code = min(n_days, stop + 1) if seg_e is not None else n_days
                    uc: set[str] = set()
                    ui: set[str] = set()
                    for t in range(seg_s, stop_code):
                        uc.update(used_c[t])
                    for t in range(seg_s, stop):
                        ui.update(used_i[t])
                    cands = [c for c in TECH_CODES if c not in uc and INDUSTRY_MAP[c] not in ui]
                    if not cands:
                        cands = [c for c in TECH_CODES if c not in uc] or list(TECH_CODES)
                    picked = rng.choice(cands)
                    for t in range(seg_s, stop_code):
                        used_c[t].add(picked)
                    for t in range(seg_s, stop):
                        used_i[t].add(INDUSTRY_MAP[picked])
                    assigned.append((rnk, picked, seg_s, seg_e, bpct))

            res = run_strict_matched_trial(days, mkt, assigned, enable_dip_tiers=enable_dip_tiers, enforce_dedup=True)
            rets.append(float(res["return_pct"]))
            mdds.append(float(res["max_drawdown_pct"]))
            if res["sharpe"] is not None:
                sharpes.append(float(res["sharpe"]))
            exps.append(float(res["average_exposure_pct"]))
            trades.append(int(res["trade_count"]))
            fees_list.append(float(res["fees"]))
            tot_fills += int(res["trade_count"])
            tot_lu += int(res["locked_up_cancellations"])
            tot_ld += int(res["locked_down_deferrals"])
            tot_cap += int(res["cap_or_cash_cancellations"])
            tot_frac += int(res["fractional_share_violations"])
            tot_fb += int(res["close_fallback_count"])
            max_sc = max(max_sc, float(res["max_slot_cost_yuan"]))
            max_pc = max(max_pc, float(res["max_portfolio_cost_yuan"]))
            all_conserved = all_conserved and bool(res["cash_conserved"])

        avg_exp_mean = round(statistics.mean(exps), 4) if exps else 0.0
        return {
            "avg_exposure_mean_pct": avg_exp_mean,
            "avg_exposure_gap_vs_target_pct": round(avg_exp_mean - target_avg_exp, 4),
            "trade_count_mean": round(statistics.mean(trades), 2) if trades else 0.0,
            "fees_mean_yuan": round(statistics.mean(fees_list), 2) if fees_list else 0.0,
            "return_pct": _distribution_summary(rets, target_ret, higher_is_better=True),
            "max_drawdown_pct": _distribution_summary(mdds, target_mdd, higher_is_better=True),
            "sharpe": _distribution_summary(sharpes, float(target_sh), higher_is_better=True)
            if target_sh is not None and sharpes
            else None,
            "execution_audit": {
                "total_fills_across_trials": tot_fills,
                "locked_up_cancellations": tot_lu,
                "locked_down_deferrals": tot_ld,
                "cap_or_cash_cancellations": tot_cap,
                "fractional_share_violations": tot_frac,
                "close_fallback_count": tot_fb,
                "max_slot_cost_yuan_observed": round(max_sc, 2),
                "max_portfolio_cost_yuan_observed": round(max_pc, 2),
                "all_cash_conserved": all_conserved,
            },
        }

    both = _run_suite(shift_time=True, rng=random.Random(seed))
    sel = _run_suite(shift_time=False, rng=random.Random(seed + 1))

    both_med = float(both["return_pct"]["median"])  # type: ignore[index]
    sel_med = float(sel["return_pct"]["median"])  # type: ignore[index]

    return {
        "strategy_label": strategy_label,
        "enable_dip_tiers": enable_dip_tiers,
        "n_trials": n_trials,
        "seed": seed,
        "target_metrics": {
            "return_pct": round(target_ret, 4),
            "max_drawdown_pct": round(target_mdd, 4),
            "sharpe": target_sh,
            "average_exposure_pct": round(target_avg_exp, 4),
            "trade_count": int(strategy_res["trade_count"]),
            "fees": float(strategy_res["fees"]),
            "end_equity": round(float(strategy_res["end_equity"]), 2),
        },
        "identity_strict_check": {
            "return_pct": round(float(ident["return_pct"]), 4),
            "max_drawdown_pct": round(float(ident["max_drawdown_pct"]), 4),
            "sharpe": round(float(ident["sharpe"]), 4) if ident["sharpe"] is not None else None,
            "average_exposure_pct": round(float(ident["average_exposure_pct"]), 4),
            "trade_count": int(ident["trade_count"]),
            "fees": float(ident["fees"]),
            "end_equity": float(ident["end_equity"]),
            "return_distortion_pp": round(float(ident["return_pct"]) - target_ret, 4),
            "mdd_distortion_pp": round(float(ident["max_drawdown_pct"]) - target_mdd, 4),
            "fractional_share_violations": int(ident["fractional_share_violations"]),
            "close_fallback_count": int(ident["close_fallback_count"]),
            "cash_conserved": bool(ident["cash_conserved"]),
        },
        "random_timing_and_selection": both,
        "matched_timing_random_selection": sel,
        "alpha_decomposition_vs_random_median": {
            "random_timing_selection_median_return_pct": round(both_med, 4),
            "matched_timing_random_selection_median_return_pct": round(sel_med, 4),
            "strategy_return_pct": round(target_ret, 4),
            "timing_and_exposure_modulation_component_pct": round(sel_med - both_med, 4),
            "symbol_selection_component_pct": round(target_ret - sel_med, 4),
            "total_excess_over_random_median_pct": round(target_ret - both_med, 4),
        },
    }


def run_a6_exposure_and_random_benchmarks(
    *,
    window: LoadedWindow,
    q006_res: Mapping[str, object],
    q006_lite_res: Mapping[str, object] | None = None,
    orig_strategies: Mapping[str, Mapping[str, object]] | None = None,
    benchmarks: Mapping[str, Mapping[str, object]] | None = None,
    n_trials: int = DEFAULT_MC_TRIALS,
    seed: int = DEFAULT_MC_SEED,
) -> dict[str, object]:
    """Run A6 matched-exposure passive, linear-scaled strategy, exploratory & strict random tests."""
    base_day = str(q006_res["base_day"])
    days = [str(d["day"]) for d in q006_res["daily"]]  # type: ignore[index]
    n_days = len(days)
    target_avg_exp_frac = float(q006_res["average_exposure_pct"]) / 100.0
    q6_ret = float(q006_res["with_dividends"]["return_pct"])  # type: ignore[index]
    q6_mdd = float(q006_res["with_dividends"]["max_drawdown_pct"])  # type: ignore[index]
    q6_sh = q006_res["with_dividends"]["daily_sharpe_annualized_252_rf0"]  # type: ignore[index]

    rets_tech = _split_adjusted_daily_returns(window.by_code, window.splits, base_day, days, TECH_CODES)
    rets_all = _split_adjusted_daily_returns(window.by_code, window.splits, base_day, days, CODES)

    # 1. Exact constant-exposure passive portfolios matching Q006's average exposure
    def _constant_weight_passive(code_list: Sequence[str], weight_total: float, ret_map: Mapping[str, Sequence[float]]) -> dict[str, object]:
        k = len(code_list)
        w_each = weight_total / k
        eq = TOTAL_CASH * (1.0 - weight_total * EXECUTION.commission_rate)
        curve = {base_day: TOTAL_CASH}
        for t, d in enumerate(days):
            r_port = sum(w_each * ret_map[c][t] for c in code_list)
            eq *= 1.0 + r_port
            curve[d] = round(eq, 6)
        m = pfr._metrics(curve)
        return {
            "target_exposure_pct": round(weight_total * 100.0, 4),
            "return_pct": m["return_pct"],
            "max_drawdown_pct": m["max_drawdown_pct"],
            "daily_sharpe_annualized_252_rf0": m["daily_sharpe_annualized_252_rf0"],
            "end_equity": round(curve[days[-1]], 2),
        }

    # Whole-lot buy-and-hold of 4 tech ETFs sized to match Q006's average exposure
    bh_tech4_matched = pfr._buy_hold(
        list(TECH_CODES),
        TOTAL_CASH * target_avg_exp_frac / len(TECH_CODES),
        window.by_code,
        base_day,
        days,
        window.splits,
    )
    bh_tech4_full = pfr._buy_hold(
        list(TECH_CODES),
        TOTAL_CASH / len(TECH_CODES),
        window.by_code,
        base_day,
        days,
        window.splits,
    )
    bh_equal5_matched = pfr._buy_hold(
        list(CODES),
        TOTAL_CASH * target_avg_exp_frac / len(CODES),
        window.by_code,
        base_day,
        days,
        window.splits,
    )

    static_matched: dict[str, object] = {
        "tech4_constant_matched_exposure": _constant_weight_passive(TECH_CODES, target_avg_exp_frac, rets_tech),
        "tech4_buy_hold_matched_lots": {
            "target_exposure_pct": round(target_avg_exp_frac * 100.0, 4),
            "return_pct": bh_tech4_matched["with_dividends"]["return_pct"],
            "raw_return_pct": bh_tech4_matched["return_pct"],
            "max_drawdown_pct": bh_tech4_matched["with_dividends"]["max_drawdown_pct"],
            "daily_sharpe_annualized_252_rf0": bh_tech4_matched["with_dividends"]["daily_sharpe_annualized_252_rf0"],
            "fees": bh_tech4_matched["fees"],
            "end_equity": round(bh_tech4_matched["with_dividends"]["equity_by_day"][days[-1]], 2),
        },
        "tech4_buy_hold_100pct": {
            "target_exposure_pct": 100.0,
            "return_pct": bh_tech4_full["with_dividends"]["return_pct"],
            "max_drawdown_pct": bh_tech4_full["with_dividends"]["max_drawdown_pct"],
            "daily_sharpe_annualized_252_rf0": bh_tech4_full["with_dividends"]["daily_sharpe_annualized_252_rf0"],
            "end_equity": round(bh_tech4_full["with_dividends"]["equity_by_day"][days[-1]], 2),
        },
        "equal5_constant_matched_exposure": _constant_weight_passive(CODES, target_avg_exp_frac, rets_all),
        "equal5_buy_hold_matched_lots": {
            "target_exposure_pct": round(target_avg_exp_frac * 100.0, 4),
            "return_pct": bh_equal5_matched["with_dividends"]["return_pct"],
            "raw_return_pct": bh_equal5_matched["return_pct"],
            "max_drawdown_pct": bh_equal5_matched["with_dividends"]["max_drawdown_pct"],
            "daily_sharpe_annualized_252_rf0": bh_equal5_matched["with_dividends"]["daily_sharpe_annualized_252_rf0"],
            "fees": bh_equal5_matched["fees"],
            "end_equity": round(bh_equal5_matched["with_dividends"]["equity_by_day"][days[-1]], 2),
        },
    }

    if benchmarks is not None and "H00300" in benchmarks and benchmarks["H00300"].get("available"):
        h_curve = benchmarks["H00300"]["equity_by_day"]  # type: ignore[index]
        static_matched["h00300_scaled_matched_exposure"] = _linear_cash_scaled_curve(
            h_curve, target_avg_exp_frac, base_day, days
        )

    # 2. Linear cash-scaled original 5 strategies at Q006's exact average exposure
    scaled_orig: dict[str, object] = {}
    if orig_strategies is not None:
        for sid, sdata in orig_strategies.items():
            s_exp = float(sdata["average_exposure_pct"])
            if s_exp > 1e-6:
                scale = float(q006_res["average_exposure_pct"]) / s_exp
                wd_curve = sdata["with_dividends"]["equity_by_day"]  # type: ignore[index]
                scaled_orig[sid] = {
                    "original_avg_exposure_pct": s_exp,
                    "target_avg_exposure_pct": float(q006_res["average_exposure_pct"]),
                    **_linear_cash_scaled_curve(wd_curve, scale, base_day, days),
                }

    # 3. Exact open-to-open strict-execution Monte Carlo matching Q006's actual holding cycles
    # Precompute split-adjusted strict open-buy, open-sell, and close prices for O(1) lookup.
    # Split happens BEFORE trading on split_day, so scaling raw prices by cumulative split factor
    # preserves exact cashflow and equity across split boundaries.
    day_to_idx = {d: i for i, d in enumerate(days)}
    cum_split: dict[str, list[float]] = {c: [1.0] * n_days for c in TECH_CODES}
    for c in TECH_CODES:
        fac = 1.0
        for t, day in enumerate(days):
            fac *= window.splits.get((c, day), 1)
            cum_split[c][t] = fac

    adj_buy: dict[str, list[float]] = {c: [] for c in TECH_CODES}
    adj_sell: dict[str, list[float]] = {c: [] for c in TECH_CODES}
    adj_close: dict[str, list[float]] = {c: [] for c in TECH_CODES}
    for c in TECH_CODES:
        meta = META[c]
        for t, day in enumerate(days):
            prev_day = base_day if t == 0 else days[t - 1]
            bar = window.by_code[c][day]
            prev_c = window.by_code[c][prev_day].close / window.splits.get((c, day), 1)
            lu, ld, lku, lkd = _bar_price_limits(bar, prev_c, meta.decimals)
            bp = _try_open_buy(bar, meta.decimals, lu, lku, EXECUTION) or bar.close
            sp = _try_open_sell(bar, meta.decimals, ld, lkd, EXECUTION) or bar.close
            f = cum_split[c][t]
            adj_buy[c].append(bp * f)
            adj_sell[c].append(sp * f)
            adj_close[c].append(bar.close * f)

    # Extract Q006's actual holding cycles: (orig_code, start_idx, exit_idx_or_None, [(rel_buy_off, budget)])
    cycles: list[tuple[str, int, int | None, list[tuple[int, float]]]] = []
    for rt in q006_res["round_trips"]:  # type: ignore[index]
        s_idx = day_to_idx[str(rt["entry_day"])]
        e_idx = day_to_idx[str(rt["exit_day"])] if rt["exit_day"] is not None else None
        sub_lots = [
            (day_to_idx[str(lot["day"])] - s_idx, float(lot["cost_yuan"]))
            for lot in rt["buy_lots"]
        ]
        cycles.append((str(rt["code"]), s_idx, e_idx, sub_lots))

    def _run_open_to_open_trial(
        assigned: Sequence[tuple[str, int, int | None, Sequence[tuple[int, float]]]],
    ) -> tuple[float, float, float | None, float, float]:
        cash = TOTAL_CASH
        active: list[tuple[str, float, int | None]] = []  # (code, adj_shares, exit_idx)
        buys_by_t: list[list[tuple[str, float, int | None]]] = [[] for _ in range(n_days)]
        for code, _s, ex_i, blist in assigned:
            for b_i, bud in blist:
                if 0 <= b_i < n_days:
                    buys_by_t[b_i].append((code, bud, ex_i))

        values = [cash]
        exps: list[float] = []
        for t in range(n_days):
            still: list[tuple[str, float, int | None]] = []
            for c, ash, ex_i in active:
                if ex_i == t:
                    amt = ash * adj_sell[c][t]
                    fee = max(EXECUTION.min_commission, amt * EXECUTION.commission_rate)
                    cash += amt - fee
                else:
                    still.append((c, ash, ex_i))
            active = still

            for c, bud, ex_i in buys_by_t[t]:
                if ex_i is not None and ex_i <= t:
                    continue
                bp = adj_buy[c][t]
                amt = bud / (1.0 + EXECUTION.commission_rate)
                fee = max(EXECUTION.min_commission, amt * EXECUTION.commission_rate)
                ash = amt / bp
                cash -= amt + fee
                active.append((c, ash, ex_i))

            mv = sum(ash * adj_close[c][t] for c, ash, _ in active)
            eq = cash + mv
            values.append(eq)
            exps.append((mv / eq * 100.0) if eq > 0 else 0.0)

        changes = [b / a - 1.0 for a, b in zip(values, values[1:])]
        ret_pct = (values[-1] / values[0] - 1.0) * 100.0
        mdd_pct = board.compute_portfolio_max_drawdown_pct(values)
        sigma = statistics.stdev(changes) if len(changes) > 1 else 0.0
        sharpe = (statistics.mean(changes) / sigma * math.sqrt(252.0)) if sigma > 1e-12 else None
        avg_e = sum(exps) / len(exps) if exps else 0.0
        peak_e = max(exps) if exps else 0.0
        return ret_pct, mdd_pct, sharpe, avg_e, peak_e

    # Identity verification: run simulator on Q006's ACTUAL unshifted symbols & schedule
    ident_ret, ident_mdd, ident_sh, ident_avg_e, ident_peak_e = _run_open_to_open_trial(
        [(c, s, e, [(s + off, b) for off, b in sl]) for c, s, e, sl in cycles]
    )

    def _simulate_mc(shift_time: bool, enforce_dedup: bool, rng: random.Random) -> tuple[float, float, float | None, float, float]:
        shift = rng.randrange(n_days) if shift_time and n_days > 0 else 0
        used_c: list[set[str]] = [set() for _ in range(n_days)]
        used_i: list[set[str]] = [set() for _ in range(n_days)]
        assigned: list[tuple[str, int, int | None, list[tuple[int, float]]]] = []

        for _orig_c, s, e, sl in cycles:
            end_i = e if e is not None else n_days
            dur = end_i - s
            if not shift_time:
                segs = [(s, e, [(s + off, b) for off, b in sl])]
            else:
                ns = (s + shift) % n_days
                ne = ns + dur
                segs = []
                if ne <= n_days:
                    seg_e = None if (e is None and ne == n_days) else (ne if ne < n_days else None)
                    segs.append((ns, seg_e, [(ns + off, b) for off, b in sl if ns + off < n_days]))
                else:
                    # Split across year boundary cleanly without an artificial Dec25->Dec26 overnight jump
                    seg1_buys = [(ns + off, b) for off, b in sl if ns + off < n_days]
                    if seg1_buys:
                        segs.append((ns, None, seg1_buys))
                    rem_end = ne - n_days
                    seg2_init = sum(b for off, b in sl if ns + off < n_days)
                    seg2_buys = ([(0, seg2_init)] if seg2_init > 0 else []) + [
                        (ns + off - n_days, b)
                        for off, b in sl
                        if ns + off >= n_days and ns + off - n_days < rem_end
                    ]
                    if rem_end > 0 and seg2_buys:
                        segs.append((0, rem_end, seg2_buys))

            for seg_s, seg_e, seg_buys in segs:
                stop = seg_e if seg_e is not None else n_days
                uc: set[str] = set()
                ui: set[str] = set()
                for t in range(seg_s, stop):
                    uc.update(used_c[t])
                    ui.update(used_i[t])
                cands = [
                    c for c in TECH_CODES
                    if c not in uc and (not enforce_dedup or INDUSTRY_MAP[c] not in ui)
                ]
                if not cands:
                    cands = [c for c in TECH_CODES if c not in uc] or list(TECH_CODES)
                picked = rng.choice(cands)
                for t in range(seg_s, stop):
                    used_c[t].add(picked)
                    used_i[t].add(INDUSTRY_MAP[picked])
                assigned.append((picked, seg_s, seg_e, seg_buys))

        return _run_open_to_open_trial(assigned)

    rng_both = random.Random(seed)
    both_rets: list[float] = []
    both_mdds: list[float] = []
    both_sharpes: list[float] = []
    both_exps: list[float] = []
    for _ in range(n_trials):
        r, m, sh, ae, _pe = _simulate_mc(shift_time=True, enforce_dedup=True, rng=rng_both)
        both_rets.append(r)
        both_mdds.append(m)
        if sh is not None:
            both_sharpes.append(sh)
        both_exps.append(ae)

    rng_sel = random.Random(seed + 1)
    sel_rets: list[float] = []
    sel_mdds: list[float] = []
    sel_sharpes: list[float] = []
    sel_exps: list[float] = []
    for _ in range(n_trials):
        r, m, sh, ae, _pe = _simulate_mc(shift_time=False, enforce_dedup=True, rng=rng_sel)
        sel_rets.append(r)
        sel_mdds.append(m)
        if sh is not None:
            sel_sharpes.append(sh)
        sel_exps.append(ae)

    both_ret_dist = _distribution_summary(both_rets, q6_ret, higher_is_better=True)
    sel_ret_dist = _distribution_summary(sel_rets, q6_ret, higher_is_better=True)

    timing_component_pct = round(float(sel_ret_dist["median"]) - float(both_ret_dist["median"]), 4)
    selection_and_limit_component_pct = round(q6_ret - float(sel_ret_dist["median"]), 4)
    pure_selection_open_to_open_pct = round(ident_ret - float(sel_ret_dist["median"]), 4)
    intraday_dip_limit_discount_pct = round(q6_ret - ident_ret, 4)

    exploratory_open_model = {
        "model_role": "exploratory_open_model_round1_retained_for_comparability",
        "n_trials": n_trials,
        "seed": seed,
        "execution_model": "simplified_open_to_open_fractional_shares_close_fallback_on_lock",
        "q006_avg_exposure_pct": float(q006_res["average_exposure_pct"]),
        "identity_open_to_open_check": {
            "return_pct": round(ident_ret, 4),
            "max_drawdown_pct": round(ident_mdd, 4),
            "sharpe": round(ident_sh, 4) if ident_sh is not None else None,
            "avg_exposure_pct": round(ident_avg_e, 4),
            "peak_exposure_pct": round(ident_peak_e, 4),
            "q006_actual_minus_open_identity_pct": intraday_dip_limit_discount_pct,
        },
        "random_timing_and_selection": {
            "avg_exposure_mean_pct": round(statistics.mean(both_exps), 4) if both_exps else 0.0,
            "avg_exposure_gap_vs_target_pct": round(
                (statistics.mean(both_exps) if both_exps else 0.0) - float(q006_res["average_exposure_pct"]), 4
            ),
            "return_pct": both_ret_dist,
            "max_drawdown_pct": _distribution_summary(both_mdds, q6_mdd, higher_is_better=True),
            "sharpe": _distribution_summary(both_sharpes, float(q6_sh), higher_is_better=True)
            if q6_sh is not None and both_sharpes
            else None,
        },
        "matched_timing_random_selection": {
            "avg_exposure_mean_pct": round(statistics.mean(sel_exps), 4) if sel_exps else 0.0,
            "avg_exposure_gap_vs_target_pct": round(
                (statistics.mean(sel_exps) if sel_exps else 0.0) - float(q006_res["average_exposure_pct"]), 4
            ),
            "return_pct": sel_ret_dist,
            "max_drawdown_pct": _distribution_summary(sel_mdds, q6_mdd, higher_is_better=True),
            "sharpe": _distribution_summary(sel_sharpes, float(q6_sh), higher_is_better=True)
            if q6_sh is not None and sel_sharpes
            else None,
        },
        "alpha_decomposition_vs_random_median": {
            "random_timing_selection_median_return_pct": both_ret_dist["median"],
            "matched_timing_random_selection_median_return_pct": sel_ret_dist["median"],
            "q006_open_to_open_identity_return_pct": round(ident_ret, 4),
            "q006_actual_return_pct": round(q6_ret, 4),
            "timing_and_exposure_modulation_component_pct": timing_component_pct,
            "pure_symbol_selection_open_to_open_component_pct": pure_selection_open_to_open_pct,
            "intraday_dip_limit_discount_component_pct": intraday_dip_limit_discount_pct,
            "selection_plus_limit_component_pct": selection_and_limit_component_pct,
            "total_excess_over_random_median_pct": round(q6_ret - float(both_ret_dist["median"]), 4),
        },
    }

    # 4. Strict production-parity matched-execution random baselines (P1-02 remediation)
    precomputed_mkt = prepare_strict_market_arrays(window)
    strict_matched_random: dict[str, object] = {
        "model_role": "strict_matched_execution_production_parity",
        "guarantees": [
            "strict_100_share_integer_lots_only",
            "strict_bar_price_limits_1tick_slippage_no_close_fallback",
            "locked_limit_up_cancel_and_locked_limit_down_daily_retry",
            "exact_calc_trade_fee_0.0001_min_0.10",
            "isolated_10k_slot_cash_and_10k_slot_20k_portfolio_cost_caps",
            "exact_split_share_scaling_and_cash_conservation",
        ],
        "Q006_v1": run_strict_matched_random_baseline(
            window=window,
            strategy_res=q006_res,
            strategy_label="Q006 v1 (归档基线)",
            enable_dip_tiers=True,
            n_trials=n_trials,
            seed=seed,
            precomputed_mkt=precomputed_mkt,
        ),
    }
    if q006_lite_res is not None:
        strict_matched_random["Q006_Lite_A1_no_dip"] = run_strict_matched_random_baseline(
            window=window,
            strategy_res=q006_lite_res,
            strategy_label="Q006-Lite (A1_no_dip 研究候选)",
            enable_dip_tiers=False,
            n_trials=n_trials,
            seed=seed,
            precomputed_mkt=precomputed_mkt,
        )

    return {
        "methodology": {
            "n_trials": n_trials,
            "seed": seed,
            "primary_random_model": "strict_matched_random",
            "legacy_exploratory_model": "exploratory_open_model",
            "q006_avg_exposure_pct": float(q006_res["average_exposure_pct"]),
            "identity_open_to_open_check": exploratory_open_model["identity_open_to_open_check"],
            "cycle_count": len(cycles),
            "commission_rate": EXECUTION.commission_rate,
            "note": (
                "strict_matched_random 为主随机基准：严格 100 股整手、严格涨跌停 1 跳滑点与顺延/整单取消（绝不回退收盘价）、"
                "严格万一/0.1元佣金、单格1万/组合2万成本上限与拆分守恒，且分别对 Q006 v1 与 Q006-Lite(A1_no_dip) 达到 0.00pp 恒等校验误差；"
                "exploratory_open_model 仅作为第一轮探索口径保留对照。"
            ),
        },
        "static_matched_exposure": static_matched,
        "linear_cash_scaled_original_5": scaled_orig,
        "strict_matched_random": strict_matched_random,
        "exploratory_open_model": exploratory_open_model,
        # Retain top-level views pointing to exploratory_open_model for backward compatibility
        "random_timing_and_selection": exploratory_open_model["random_timing_and_selection"],
        "matched_timing_random_selection": exploratory_open_model["matched_timing_random_selection"],
        "alpha_decomposition_vs_random_median": exploratory_open_model["alpha_decomposition_vs_random_median"],
    }


def verify_baseline_matches_artifact(
    baseline_res: Mapping[str, object],
    artifact_q006: Mapping[str, object],
    direct_q006: Mapping[str, object],
) -> dict[str, object]:
    """Fail closed if `baseline` ablation deviates from `replay_q006` or `replay-1y-q006.json`."""
    diffs: list[str] = []
    scalar_keys = (
        "base_day",
        "start_day",
        "end_day",
        "sessions",
        "return_pct",
        "max_drawdown_pct",
        "daily_sharpe_annualized_252_rf0",
        "average_exposure_pct",
        "peak_exposure_pct",
        "peak_exposure_day",
        "max_open_cost_yuan",
        "trade_count",
        "fees",
        "end_equity",
        "end_equity_with_dividends",
    )
    for tag, ref in (("replay-1y-q006.json", artifact_q006), ("replay_q006()", direct_q006)):
        for k in scalar_keys:
            if baseline_res.get(k) != ref.get(k):
                diffs.append(f"{tag}.{k}: {baseline_res.get(k)} != {ref.get(k)}")
        if baseline_res["daily"] != ref["daily"]:
            diffs.append(f"{tag}.daily_mismatch")
        if baseline_res["fills"] != ref["fills"]:
            diffs.append(f"{tag}.fills_mismatch")
        if baseline_res["order_stats"] != ref["order_stats"]:
            diffs.append(f"{tag}.order_stats_mismatch")
        if baseline_res["per_code_summary"] != ref["per_code_summary"]:
            diffs.append(f"{tag}.per_code_summary_mismatch")
        if baseline_res["with_dividends"] != ref["with_dividends"]:
            diffs.append(f"{tag}.with_dividends_mismatch")
    if baseline_res["plan_records"] != direct_q006["plan_records"]:
        diffs.append("replay_q006().plan_records_mismatch")

    if diffs:
        raise RuntimeError("Q006 ablation baseline 与原版回放不一致: " + "; ".join(diffs))
    return {"matched": True, "diffs": []}


def strict_window_verified(window: dict) -> bool:
    """Require both identities and both random arms for each strategy."""
    try:
        for name in ("Q006_v1", "Q006_Lite_A1_no_dip"):
            result = window["strict_matched_random"][name]
            identity = result["identity_strict_check"]
            if (identity["return_distortion_pp"] != 0 or identity["mdd_distortion_pp"] != 0
                    or identity["cash_conserved"] is not True
                    or identity["fractional_share_violations"] != 0 or identity["close_fallback_count"] != 0):
                return False
            for arm in ("random_timing_and_selection", "matched_timing_random_selection"):
                audit = result[arm]["execution_audit"]
                if (audit["fractional_share_violations"] != 0 or audit["close_fallback_count"] != 0
                        or audit["all_cash_conserved"] is not True
                        or not 0 <= audit["max_slot_cost_yuan_observed"] <= 10000
                        or not 0 <= audit["max_portfolio_cost_yuan_observed"] <= 20000):
                    return False
    except (KeyError, TypeError):
        return False
    return True


def run_ablation_study(
    input_dir: Path,
    q006_dir: Path,
    out_json: Path,
    *,
    n_trials: int = DEFAULT_MC_TRIALS,
    seed: int = DEFAULT_MC_SEED,
) -> dict[str, object]:
    """Execute complete Q006 v1 ablation, counterfactual, 2H, and stability study."""
    in_resolved = input_dir.resolve()
    out_resolved = out_json.resolve()
    if "pf-release-20261226" in out_resolved.as_posix() or out_resolved.parent == in_resolved:
        raise ValueError("拒绝写入固定输入目录 data/pf-release-20261226")

    # 1. Verify fixed input SHA-256 BEFORE running
    pre_hashes = q6.verify_input_hashes(input_dir)
    history_db = input_dir / "history.sqlite"
    h00300_file = input_dir / "H00300.json"

    ref_q006_1y = json.loads((q006_dir / "replay-1y-q006.json").read_text(encoding="utf-8"))
    ref_q006_periods = json.loads((q006_dir / "independent-periods-q006.json").read_text(encoding="utf-8"))

    # 2. Full-year 242-session window
    win_1y = load_window_readonly(history_db, FULL_YEAR_END, FULL_YEAR_BASE)
    direct_q006_1y = q6.replay_q006(history_db, FULL_YEAR_END, FULL_YEAR_BASE)

    full_year_raw: dict[str, dict[str, object]] = {}
    for cfg in (*CORE_ABLATION_CONFIGS, *DIAGNOSTIC_EXIT_DECOMP_CONFIGS):
        full_year_raw[cfg.name] = _replay_q006_loaded(win_1y, cfg)

    baseline_check = verify_baseline_matches_artifact(
        full_year_raw["baseline"],
        ref_q006_1y["strategies"][q6.Q006_STRATEGY_ID],
        direct_q006_1y,
    )

    orig_5_1y: Mapping[str, Mapping[str, object]] = {
        sid: sdata for sid, sdata in ref_q006_1y["strategies"].items() if sid != q6.Q006_STRATEGY_ID
    }
    bm_1y: Mapping[str, Mapping[str, object]] = ref_q006_1y["benchmarks"]

    full_year_summary: dict[str, object] = {}
    for cfg in (*CORE_ABLATION_CONFIGS, *DIAGNOSTIC_EXIT_DECOMP_CONFIGS):
        res = full_year_raw[cfg.name]
        full_year_summary[cfg.name] = {
            "label": cfg.label,
            "description": cfg.description,
            "config": asdict(cfg),
            **summarize_variant(res, baseline_ref=full_year_raw["baseline"] if cfg.name != "baseline" else None),
            "order_stats": res["order_stats"],
            "extra_stats": res["extra_stats"],
        }

    # Reference original 5 & benchmarks full-year summary
    ref_strategies_1y_summary = {
        sid: summarize_variant(sdata, baseline_ref=full_year_raw["baseline"])
        for sid, sdata in orig_5_1y.items()
    }
    ref_benchmarks_1y_summary = {
        bname: summarize_variant({**bdata, "end_day": ref_q006_1y["end_day"]})
        for bname, bdata in bm_1y.items()
    }

    # 3. Flow-filter counterfactual analysis (78 blocked opportunities + full A2 comparison)
    flow_cf = analyze_flow_filter_counterfactual(
        win_1y,
        full_year_raw["baseline"],
        full_year_raw["A2_no_flow_filter"],
    )

    # 4. PnL concentration & symbol-level attribution for baseline + A1..A5
    attribution_1y = {
        cfg.name: {
            k: v
            for k, v in compute_lot_and_concentration_attribution(
                full_year_raw[cfg.name], win_1y.splits
            ).items()
            if k != "lot_records"
        }
        for cfg in CORE_ABLATION_CONFIGS
    }

    # 5. A6 matched-exposure & strict/exploratory random-timing/selection study on full-year
    a6_full_year = run_a6_exposure_and_random_benchmarks(
        window=win_1y,
        q006_res=full_year_raw["baseline"],
        q006_lite_res=full_year_raw["A1_no_dip"],
        orig_strategies=orig_5_1y,
        benchmarks=bm_1y,
        n_trials=n_trials,
        seed=seed,
    )

    # 6. Four independent start-date periods
    periods_out: list[dict[str, object]] = []
    for p_idx, (p_base, p_end, exp_sessions) in enumerate(INDEPENDENT_PERIODS):
        win_p = load_window_readonly(history_db, p_end, p_base)
        if len(win_p.days) != exp_sessions:
            raise RuntimeError(f"独立分段 {p_base}..{p_end} 天数不符: {len(win_p.days)} != {exp_sessions}")

        p_variants_raw: dict[str, dict[str, object]] = {}
        for cfg in (*CORE_ABLATION_CONFIGS, *DIAGNOSTIC_EXIT_DECOMP_CONFIGS):
            p_variants_raw[cfg.name] = _replay_q006_loaded(win_p, cfg)

        # Verify baseline period matches independent-periods-q006.json
        ref_p_q6 = ref_q006_periods[p_idx]["stats"][q6.Q006_STRATEGY_ID]
        if (
            p_variants_raw["baseline"]["with_dividends"]["return_pct"] != ref_p_q6["return_pct"]
            or p_variants_raw["baseline"]["with_dividends"]["max_drawdown_pct"] != ref_p_q6["max_drawdown_pct"]
            or p_variants_raw["baseline"]["trade_count"] != ref_p_q6["trade_count"]
        ):
            raise RuntimeError(f"分段 P{p_idx+1} baseline 与 independent-periods-q006.json 不一致")

        p_variants_summary = {
            cfg.name: {
                "label": cfg.label,
                **summarize_variant(
                    p_variants_raw[cfg.name],
                    baseline_ref=p_variants_raw["baseline"] if cfg.name != "baseline" else None,
                ),
                "extra_stats": p_variants_raw[cfg.name]["extra_stats"],
            }
            for cfg in (*CORE_ABLATION_CONFIGS, *DIAGNOSTIC_EXIT_DECOMP_CONFIGS)
        }
        p_a6 = run_a6_exposure_and_random_benchmarks(
            window=win_p,
            q006_res=p_variants_raw["baseline"],
            q006_lite_res=p_variants_raw["A1_no_dip"],
            n_trials=n_trials,
            seed=seed + 100 * (p_idx + 1),
        )
        periods_out.append(
            {
                "period_id": f"P{p_idx + 1}",
                "base_day": win_p.warmup[-1],
                "start_day": win_p.days[0],
                "end_day": win_p.days[-1],
                "sessions": len(win_p.days),
                "variants": p_variants_summary,
                "reference_stats": ref_q006_periods[p_idx]["stats"],
                "a6_matched_exposure": p_a6,
            }
        )

    # 7. Second Half (2H: 2026-07-01..2026-12-25) — BOTH continuous slice & independent start!
    h2_base_str = SECOND_HALF_BASE.isoformat()
    h2_end_str = SECOND_HALF_END.isoformat()

    h2_continuous_variants = {
        cfg.name: slice_continuous_subwindow(full_year_raw[cfg.name], h2_base_str, h2_end_str)
        for cfg in (*CORE_ABLATION_CONFIGS, *DIAGNOSTIC_EXIT_DECOMP_CONFIGS)
    }
    h2_continuous_orig5 = {
        sid: slice_continuous_subwindow(sdata, h2_base_str, h2_end_str)
        for sid, sdata in orig_5_1y.items()
    }
    h2_continuous_benchmarks = {
        bname: slice_continuous_subwindow(bdata, h2_base_str, h2_end_str)
        for bname, bdata in bm_1y.items()
    }

    # Independent-start 2H replay (starting 100% cash on 2026-07-01)
    win_2h = load_window_readonly(history_db, SECOND_HALF_END, SECOND_HALF_BASE)
    if len(win_2h.days) != SECOND_HALF_EXPECTED_SESSIONS:
        raise RuntimeError(f"2H 独立分段天数不符: {len(win_2h.days)} != {SECOND_HALF_EXPECTED_SESSIONS}")
    orig_2h_indep = pfr.replay(history_db, SECOND_HALF_END, SECOND_HALF_BASE, benchmark_file=h00300_file)
    h2_indep_raw = {
        cfg.name: _replay_q006_loaded(win_2h, cfg)
        for cfg in (*CORE_ABLATION_CONFIGS, *DIAGNOSTIC_EXIT_DECOMP_CONFIGS)
    }
    h2_indep_variants = {
        cfg.name: {
            "label": cfg.label,
            **summarize_variant(
                h2_indep_raw[cfg.name],
                baseline_ref=h2_indep_raw["baseline"] if cfg.name != "baseline" else None,
            ),
            "extra_stats": h2_indep_raw[cfg.name]["extra_stats"],
        }
        for cfg in (*CORE_ABLATION_CONFIGS, *DIAGNOSTIC_EXIT_DECOMP_CONFIGS)
    }
    h2_indep_orig5 = {}
    for sid, sdata in orig_2h_indep["strategies"].items():
        pk = max(sdata["daily"], key=lambda d: float(d["exposure_pct"]))
        enriched = {
            **sdata,
            "end_day": orig_2h_indep["end_day"],
            "peak_exposure_pct": float(pk["exposure_pct"]),
            "peak_exposure_day": str(pk["day"]),
        }
        h2_indep_orig5[sid] = summarize_variant(enriched, baseline_ref=h2_indep_raw["baseline"])
    h2_indep_benchmarks = {
        bname: summarize_variant({**bdata, "end_day": orig_2h_indep["end_day"]})
        for bname, bdata in orig_2h_indep["benchmarks"].items()
    }
    h2_indep_a6 = run_a6_exposure_and_random_benchmarks(
        window=win_2h,
        q006_res=h2_indep_raw["baseline"],
        q006_lite_res=h2_indep_raw["A1_no_dip"],
        orig_strategies=orig_2h_indep["strategies"],
        benchmarks=orig_2h_indep["benchmarks"],
        n_trials=n_trials,
        seed=seed + 999,
    )

    # Extract exact ATR trailing-stop exit events for explicit small-sample caveat documentation
    trailing_stop_exits = [
        {
            "day": str(f["day"]),
            "signal_day": str(f["signal_day"]),
            "code": str(f["code"]),
            "industry": str(f["industry"]),
            "primary_trigger": str(f.get("primary_trigger")),
            "exit_triggers": list(f.get("exit_triggers", [])),
            "independent": list(f.get("exit_triggers", [])) == ["trailing_stop"],
            "price": float(f["price"]),
            "pnl_yuan": float(f["pnl"]),
        }
        for f in full_year_raw["baseline"]["fills"]  # type: ignore[index]
        if f["side"] == "sell" and "trailing_stop" in list(f.get("exit_triggers", []))
    ]
    trailing_stop_independent_count = sum(1 for x in trailing_stop_exits if x["independent"])
    trailing_stop_concurrent_count = len(trailing_stop_exits) - trailing_stop_independent_count

    # 8. Verify fixed input SHA-256 AFTER running
    post_hashes = q6.verify_input_hashes(input_dir)
    strict_checks = [strict_window_verified(w) for w in
                     (a6_full_year, *(p["a6_matched_exposure"] for p in periods_out), h2_indep_a6)]

    payload: dict[str, object] = {
        "kind": "q006_v1_ablation_and_stability_study",
        "research_status": "in_sample_diagnostic_analysis_not_parameter_optimization",
        "research_governance": {
            "q006_v1_status": "frozen_archive",
            "q006_lite_candidate": {
                "variant_name": "A1_no_dip",
                "alias": "Q006-Lite",
                "status": "offline_research_candidate_zero_parameter_tuning",
                "production_authorized": False,
                "claims_5pct_significant_alpha": False,
            },
            "trailing_stop_sample_caveat": {
                "independent_trailing_stop_exits": trailing_stop_independent_count,
                "concurrent_trailing_stop_exits": trailing_stop_concurrent_count,
                "total_trailing_stop_trigger_exits": len(trailing_stop_exits),
                "events": trailing_stop_exits,
                "note": (
                    "全年仅发生 4 次独立 ATR 移动止损退出（且全部集中在单只高波标的 588170，其中 2026-07-03 单次主导了 A5b 6.02pp 回撤差）"
                    "另加 1 次与 weekly_dropout/ma40_break 并发触发（2026-02-09 515980）。样本量极小，不构成统计显著的样本外规律。"
                ),
            },
        },
        "rules_sha256": ref_q006_1y["rules_sha256"],
        "window_full_year": {
            "base_day": win_1y.warmup[-1],
            "start_day": win_1y.days[0],
            "end_day": win_1y.days[-1],
            "sessions": len(win_1y.days),
        },
        "verification": {
            "baseline_exact_match": baseline_check,
            "input_hashes_pre": pre_hashes,
            "input_hashes_post": post_hashes,
            "all_variants_independent_recomp_ok": all(
                bool(r["independent_recomp_ok"]) for r in full_year_raw.values()
            ),
            "strict_windows_passed": strict_checks,
            "all_passed": (
                len(strict_checks) == 2 + len(INDEPENDENT_PERIODS)
                and all(strict_checks)
                and bool(baseline_check["matched"])
                and bool(pre_hashes["all_ok"])
                and bool(post_hashes["all_ok"])
                and all(bool(r["independent_recomp_ok"]) for r in full_year_raw.values())
            ),
        },
        "full_year": {
            "variants": full_year_summary,
            "original_five": ref_strategies_1y_summary,
            "benchmarks": ref_benchmarks_1y_summary,
            "a6_equal_exposure_random": a6_full_year,
            "flow_filter_counterfactual": flow_cf,
            "attribution_and_concentration": attribution_1y,
        },
        "independent_periods": periods_out,
        "second_half_2026H2": {
            "base_day": h2_base_str,
            "start_day": win_2h.days[0],
            "end_day": h2_end_str,
            "sessions": len(win_2h.days),
            "continuous_slice_from_1y": {
                "variants": h2_continuous_variants,
                "original_five": h2_continuous_orig5,
                "benchmarks": h2_continuous_benchmarks,
            },
            "independent_start_from_cash": {
                "variants": h2_indep_variants,
                "original_five": h2_indep_orig5,
                "benchmarks": h2_indep_benchmarks,
                "a6_equal_exposure_random": h2_indep_a6,
            },
        },
    }

    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(
        json.dumps(payload, ensure_ascii=False, allow_nan=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return payload


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=Path("data/pf-release-20261226"),
        help="固定输入快照目录（只读）",
    )
    parser.add_argument(
        "--q006-dir",
        type=Path,
        default=Path("data/q006-v1"),
        help="Q006 v1 既有基线输出目录（只读比对）",
    )
    parser.add_argument(
        "--out-json",
        type=Path,
        default=Path("data/q006-v1/ablation.json"),
        help="消融研究 JSON 输出路径",
    )
    parser.add_argument(
        "--mc-trials",
        type=int,
        default=DEFAULT_MC_TRIALS,
        help="A6 随机基准蒙特卡洛次数",
    )
    parser.add_argument(
        "--mc-seed",
        type=int,
        default=DEFAULT_MC_SEED,
        help="A6 随机种子",
    )
    args = parser.parse_args(argv)
    result = run_ablation_study(
        args.input_dir,
        args.q006_dir,
        args.out_json,
        n_trials=args.mc_trials,
        seed=args.mc_seed,
    )
    ver = result["verification"]
    print(f"Q006 ablation study complete: all_passed={ver['all_passed']}, out={args.out_json}")
    if not ver["all_passed"]:
        raise SystemExit("Q006 verification failed")
    fy = result["full_year"]["variants"]
    for name, row in fy.items():
        d = row.get("delta_vs_baseline") or {}
        d_ret = f"{d['return_pct']:+6.2f}%" if "return_pct" in d else "   base"
        print(
            f"  {name:24s} ret={row['with_dividends_return_pct']:+7.2f}% ({d_ret}) "
            f"mdd={row['max_drawdown_pct']:+7.2f}% sh={str(row['daily_sharpe_annualized_252_rf0']):>7s} "
            f"avgE={row['average_exposure_pct']:5.2f}% pkE={row['peak_exposure_pct']:5.2f}% "
            f"tr={row['trade_count']:3d} fee={row['fees']:5.2f} eq={row['end_equity_with_dividends']:9.2f}"
        )


if __name__ == "__main__":
    main()

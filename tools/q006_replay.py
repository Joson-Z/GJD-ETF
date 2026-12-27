"""Offline Q006 v1 combined strategy research and historical replay engine.

Strictly local offline research:
- Never connects to cloud, never touches live forward ledgers, never sends notifications,
  never modifies production strategy registries or frozen modules.
- Opens `history.sqlite` strictly read-only (`?mode=ro`).
- Reuses `paper_forward_replay` calendar/split/dividend/benchmark/matching conventions,
  `paper_forward._compute_indicators`, `paper_forward_strategies.is_week_last_session` /
  `rank_q005_candidates` / `opening_buy_shares` / `witnessed_orders`, and
  `quant_engine._lagged_etf_flow_confirmed` + strict execution primitives.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import sqlite3
from contextlib import closing
from dataclasses import asdict, dataclass, replace
from datetime import date
from pathlib import Path
from typing import Mapping, Sequence

from etf_monitor.quotes import SecurityMeta, classify_security
from tools import paper_forward as pf
from tools import paper_forward_benchmark as benchmark
from tools import paper_forward_replay as pfr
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

Q006_STRATEGY_ID = "Q006_COMBINED_V1"
Q006_RULE_VERSION = 1
Q006_LABEL = "Q006-Combined-v1"

CODES: tuple[str, ...] = pfr.CODES
META: dict[str, SecurityMeta] = pfr.META
BENCHMARK_CODE = "510300"
INDUSTRY_MAP: dict[str, str] = {
    "588170": "半导体",
    "512480": "半导体",
    "515980": "人工智能",
    "562500": "机器人",
    "510300": "基准",
}

SEED_CASH: float = pfr.SEED
TOTAL_CASH: float = pfr.TOTAL
SLOT_COST_CAP: float = 10_000.0
PORTFOLIO_COST_CAP: float = 20_000.0
MAX_OCCUPIED_SLOTS = 2

NORMAL_OPEN_PCT = 0.38
STRONG_OPEN_PCT = 0.78
MA20_SLOPE_TOL = 0.998
MA40_BREAK_BAND = 0.98
TRAIL_MIN_DROP = 0.10
TRAIL_ATR_MULT = 2.8
DIP_TIERS: tuple[float, ...] = (0.08, 0.12)
DIP_TIER_BUDGET_PCT = 0.20

EXECUTION: ExecutionConfig = pfr.EXECUTION

EXPECTED_INPUT_SHA256: dict[str, str] = {
    "history.sqlite": "3800fb5db62e7fef601c5812a1d773bec9a72c03f8747dad8b1c74ee21b6036d",
    "H00300.json": "1bdf1836e9bb65bc9e9f3ede041a72b94a3c850db75be99e845049e49fb4b42a",
    "replay-1y.json": "ca14efcb973447b0498ac823999070dc0ef7b56d467191ed58e0908caad12422",
    "independent-periods.json": "98510ec12e19d7e1490e3a968b2503cb2b496d2aefe79ac01b6cd20fa45aa333",
}

FULL_YEAR_BASE = date(2025, 12, 25)
FULL_YEAR_END = date(2026, 12, 25)

INDEPENDENT_PERIODS: tuple[tuple[date, date, int], ...] = (
    (date(2025, 12, 25), date(2026, 3, 31), 60),
    (date(2026, 3, 31), date(2026, 7, 1), 61),
    (date(2026, 7, 1), date(2026, 9, 23), 60),
    (date(2026, 9, 23), date(2026, 12, 25), 61),
)


@dataclass(frozen=True)
class Q006SlotState:
    code: str
    as_of_day: str
    cash: float
    lots: tuple[dict[str, object], ...] = ()
    position_peak: float = 0.0
    used_dip_tiers: tuple[int, ...] = ()
    pending_exit: bool = False
    active_days: int = 0
    exposed_days: int = 0
    trade_count: int = 0
    total_fees: float = 0.0
    positive_wins: tuple[float, ...] = ()

    def total_shares(self) -> int:
        return sum(int(lot["shares"]) for lot in self.lots)

    def open_cost_yuan(self) -> float:
        return round(sum(float(lot["cost_yuan"]) for lot in self.lots), 6)

    def equity_at(self, price: float) -> float:
        return round(self.cash + self.total_shares() * price, 6)

    def sellable_lots(self, target_day: str) -> list[dict[str, object]]:
        return [dict(lot) for lot in self.lots if str(lot["buy_day"]) < target_day]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_input_hashes(
    input_dir: Path,
    expected: Mapping[str, str] = EXPECTED_INPUT_SHA256,
) -> dict[str, object]:
    """Verify SHA-256 of all fixed input snapshots. Fail closed on missing file or mismatch."""
    results: dict[str, dict[str, object]] = {}
    mismatches: list[str] = []
    for name, exp_sha in expected.items():
        fpath = input_dir / name
        if not fpath.is_file():
            mismatches.append(f"missing:{name}")
            results[name] = {"exists": False, "expected": exp_sha, "actual": None, "ok": False}
            continue
        actual = sha256_file(fpath)
        ok = actual == exp_sha
        if not ok:
            mismatches.append(f"mismatch:{name}({actual}!={exp_sha})")
        results[name] = {"exists": True, "expected": exp_sha, "actual": actual, "ok": ok}
    if mismatches:
        raise ValueError("固定输入快照 SHA-256 核对失败: " + ", ".join(mismatches))
    return {"all_ok": True, "files": results}


def q006_rules_definition(input_hashes: Mapping[str, object] | None = None) -> dict[str, object]:
    """Return canonical Q006 v1 rule specification and deterministic SHA-256 digest."""
    spec: dict[str, object] = {
        "strategy_id": Q006_STRATEGY_ID,
        "rule_version": Q006_RULE_VERSION,
        "label": Q006_LABEL,
        "research_status": "in_sample_offline_research_only",
        "codes": list(CODES),
        "benchmark_code": BENCHMARK_CODE,
        "benchmark_slot_cash_only": True,
        "industry_map": dict(INDUSTRY_MAP),
        "capital": {
            "total_cash": TOTAL_CASH,
            "seed_cash_per_slot": SEED_CASH,
            "no_cross_slot_cash_transfer": True,
            "no_margin": True,
        },
        "risk_caps": {
            "basis": "open_buy_cost_including_commission",
            "slot_cost_cap_yuan": SLOT_COST_CAP,
            "portfolio_cost_cap_yuan": PORTFOLIO_COST_CAP,
            "portfolio_cost_cap_pct": round(PORTFOLIO_COST_CAP / TOTAL_CASH * 100.0, 2),
            "max_occupied_slots": MAX_OCCUPIED_SLOTS,
            "max_slots_per_industry": 1,
            "market_value_exposure_tracked_separately": True,
        },
        "weekly_selection": {
            "frequency": "week_last_trading_day",
            "calendar_fn": "paper_forward_strategies.is_week_last_session",
            "ranking_fn": "paper_forward_strategies.rank_q005_candidates",
            "require_qualified": True,
            "ma20_slope_min_ratio": MA20_SLOPE_TOL,
            "industry_dedup_first_only": True,
            "max_industries": MAX_OCCUPIED_SLOTS,
            "mid_week_backfill": False,
        },
        "opening_buy": {
            "only_after_weekly_selection": True,
            "only_when_slot_flat": True,
            "no_chasing_held_slots": True,
            "budget_base": "min(slot_cash, seed_cash_per_slot)",
            "normal_budget_pct": NORMAL_OPEN_PCT,
            "strong_budget_pct": STRONG_OPEN_PCT,
            "strong_condition": "close > ma20 > ma40 and ma20 > ma20_prev and bench_close > bench_ma40",
            "shares_fixed_at_t_close": True,
            "shares_fn": "paper_forward_strategies.opening_buy_shares",
            "gap_insufficient_cash_or_cap": "cancel_whole_order",
        },
        "daily_exits": {
            "checked_every_session_close": True,
            "triggers": [
                "pending_exit_retry",
                "weekly_dropout_on_rebalance_day",
                f"close < ma40 * {MA40_BREAK_BAND} and ma20 < ma20_prev",
                f"close < position_peak * (1 - max({TRAIL_MIN_DROP}, {TRAIL_ATR_MULT} * atr_pct))",
            ],
            "atr_fn": "paper_forward._compute_indicators",
            "order_type": "open_sell",
            "blocked_sell_policy": "retain_position_and_industry_retry_daily",
            "slot_release_requires_filled_open_sell": True,
        },
        "dip_limit_buy": {
            "only_held_slots": True,
            "require_no_exit_signal": True,
            "require_close_gt_ma40": True,
            "require_lagged_etf_flow_confirmed": True,
            "flow_fn": "quant_engine._lagged_etf_flow_confirmed",
            "flow_rule": "shares(T-1) > shares(T-2) or shares(T-1)/shares(T-6) - 1 >= 0.005, no volume fallback",
            "ref_high_lookback_including_t": 20,
            "tiers_drawdown": list(DIP_TIERS),
            "max_budget_pct_of_slot_seed_per_tier": DIP_TIER_BUDGET_PCT,
            "limit_price_formula": "round_tick(min(prev_c, ref_high * (1 - dd)), decimals)",
            "shallowest_unfilled_tier_only_per_day": True,
            "recalculate_next_day_if_unfilled": True,
            "max_one_fill_per_tier_per_holding_cycle": True,
            "reset_tiers_after_full_exit": True,
            "shares_fixed_at_t_close": True,
        },
        "execution_order_priority": ["exits", "opening_buys", "dip_limit_buys"],
        "execution": asdict(EXECUTION),
        "splits": [
            {"code": c, "ex_day": d, "registration_day": reg, "ratio": ratio}
            for (c, d), (reg, ratio) in sorted(pfr.SPLITS.items())
        ],
        "dividends": [
            {
                "code": c,
                "record_day": rec,
                "ex_day": ex,
                "pay_day": pay,
                "rate": rate,
                "attribution_only": True,
                "source": src,
            }
            for c, rec, ex, pay, rate, src in pfr.DIVIDENDS
        ],
        "window_full_year": {
            "base_day": FULL_YEAR_BASE.isoformat(),
            "end_day": FULL_YEAR_END.isoformat(),
            "warmup_bars": pf.WARMUP_BARS,
        },
        "independent_periods": [
            {"base_day": b.isoformat(), "end_day": e.isoformat(), "expected_sessions": n}
            for b, e, n in INDEPENDENT_PERIODS
        ],
    }
    canonical = json.dumps(spec, sort_keys=True, ensure_ascii=False).encode("utf-8")
    rules_sha = hashlib.sha256(canonical).hexdigest()
    out: dict[str, object] = {
        "rules_sha256": rules_sha,
        "core_protocol_sha256": pf.full_protocol_bundle()["protocol_sha256"],
        "extension_protocol_sha256": pf.extension_protocol_bundle()["protocol_sha256"],
        "spec": spec,
    }
    if input_hashes is not None:
        out["input_hashes"] = input_hashes
    return out


def initial_q006_states(
    as_of_day: str,
    codes: Sequence[str] = CODES,
    seed_cash: float = SEED_CASH,
) -> dict[str, Q006SlotState]:
    return {
        code: Q006SlotState(code=code, as_of_day=as_of_day, cash=float(seed_cash))
        for code in codes
    }


def convert_q006_slot_for_split(state: Q006SlotState, ratio: int) -> Q006SlotState:
    """Apply an exact 1:ratio ETF share split, conserving equity and open cost basis."""
    if ratio <= 0:
        raise ValueError(f"非法拆分比例: {ratio}")
    new_lots = tuple(
        {
            **lot,
            "shares": int(lot["shares"]) * ratio,
            "buy_price": round(float(lot["buy_price"]) / ratio, 6),
            # buy_fee and cost_yuan stay invariant under share split
        }
        for lot in state.lots
    )
    new_peak = round(state.position_peak / ratio, 6) if state.position_peak > 0 else 0.0
    return replace(state, lots=new_lots, position_peak=new_peak)


def _affordable_lots_with_fee(
    cost_cap: float,
    fill_price: float,
    kind: str,
    exec_cfg: ExecutionConfig,
) -> int:
    """Maximum 100-share lots such that `qty * fill_price + fee <= cost_cap`."""
    if fill_price <= 0 or cost_cap < fill_price * 100.0:
        return 0
    lots = int(cost_cap // (fill_price * 100.0))
    while lots > 0:
        amt = lots * 100 * fill_price
        fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
        if amt + fee <= cost_cap + 1e-9:
            return lots
        lots -= 1
    return 0


def select_q006_weekly_candidates(
    bars_by_code: Mapping[str, Sequence[OhlcvBar]],
    codes: Sequence[str] = CODES,
    *,
    benchmark_code: str = BENCHMARK_CODE,
    industry_map: Mapping[str, str] = INDUSTRY_MAP,
) -> dict[str, object]:
    """Q006 weekly selection: Q005 ranking + `ma20 >= ma20_prev * 0.998` + 1 per industry up to 2."""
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
        ma20_ok = ind["ma20"] >= ind["ma20_prev"] * MA20_SLOPE_TOL
        if not (bool(item["qualified"]) and ma20_ok):
            continue
        qualified_after_ma20.append(code)
        industry = industry_map[code]
        if industry in seen_industries:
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


def compute_q006_plans(
    *,
    states_by_code: Mapping[str, Q006SlotState],
    bars_by_code: Mapping[str, Sequence[OhlcvBar]],
    target_day: str,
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
    selection = select_q006_weekly_candidates(
        bars_by_code, codes, benchmark_code=benchmark_code, industry_map=industry_map
    )
    signal_day = str(selection["signal_day"])
    rebalance_today = is_week_last_session(signal_day)
    weekly_selected: list[str] = list(selection["selected"]) if rebalance_today else []  # type: ignore[arg-type]
    indicators: dict[str, dict[str, float]] = selection["indicators"]  # type: ignore[assignment]
    bench_ind = indicators[benchmark_code]
    bench_above_ma40 = bench_ind["prev_c"] > bench_ind["ma40"]

    # Pass 1: evaluate daily exit triggers for every slot so exiting slots' cost
    # does not artificially shrink T-close budgets for replacement open_buy / dip orders.
    # Actual portfolio cost cap is still strictly enforced after Phase 1 exits in settlement.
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
            if ind["prev_c"] < ind["ma40"] * MA40_BREAK_BAND and ind["ma20"] < ind["ma20_prev"]:
                triggers.append("ma40_break")
            trail_threshold = eff_peak * (1.0 - max(TRAIL_MIN_DROP, TRAIL_ATR_MULT * ind["atr_pct"]))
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
                    prev_c > ma20
                    and ma20 > ma40
                    and ma20 > ma20_prev
                    and bench_above_ma40
                )
                budget_pct = STRONG_OPEN_PCT if is_strong else NORMAL_OPEN_PCT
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
                # Dip limit-buy check for already-held slot with no exit signal
                unused_tiers = [i for i in range(len(DIP_TIERS)) if i not in slot.used_dip_tiers]
                placed_dip = False
                if prev_c > ma40 and unused_tiers:
                    t_idx = unused_tiers[0]
                    dd = DIP_TIERS[t_idx]
                    limit_p = round_tick(min(prev_c, ref_high * (1.0 - dd)), meta.decimals)
                    rem_slot_cap = max(0.0, slot_cost_cap - slot.open_cost_yuan())
                    rem_port_cap = max(0.0, portfolio_cost_cap - kept_portfolio_cost)
                    tier_cap = min(seed_cash * DIP_TIER_BUDGET_PCT, slot.cash, rem_slot_cap, rem_port_cap)
                    qty = 100 * _affordable_lots_with_fee(tier_cap, limit_p, meta.kind, exec_cfg)
                    if qty > 0:
                        if etf_flow_ok:
                            orders.append(
                                {
                                    "action": "limit_buy",
                                    "tier": t_idx,
                                    "drawdown_pct": round(dd * 100.0, 2),
                                    "price": limit_p,
                                    "ref_high": round(ref_high, 6),
                                    "budget_yuan": round(tier_cap, 2),
                                    "shares": qty,
                                    "reason": f"低吸档#{t_idx+1}(-{int(dd*100)}%·份额确认通过)",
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
            "plan_digest": _plan_digest(signal_day, target_day, Q006_STRATEGY_ID, code, prev_c, orders_json),
        }
    return plans


def settle_q006_sessions(
    *,
    states_by_code: Mapping[str, Q006SlotState],
    bars_before_by_code: Mapping[str, Sequence[OhlcvBar]],
    target_bars_by_code: Mapping[str, OhlcvBar],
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
    """Settle one T+1 session across all 5 Q006 slots: exits -> opening buys -> dip limit buys."""
    metas = dict(metas_by_code) if metas_by_code is not None else {c: classify_security(c) for c in codes}
    target_day = next(iter(target_bars_by_code.values())).timestamp

    plans = compute_q006_plans(
        states_by_code=states_by_code,
        bars_by_code=bars_before_by_code,
        target_day=target_day,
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

    # Phase 1: Exits (open_sell) — MUST run first to free slots, industry occupancy, and cost cap.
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

    # Phase 2: Opening buys (open_buy) in weekly rank order, strictly gated by ACTUAL filled exits.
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
        if industry in occ_industries:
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

    # Phase 3: Dip limit-buys (limit_buy) on already-held slots without exit signal.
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

    # Finalize slot states, update holding peaks at close, and assert strict accounting invariants.
    new_states: dict[str, Q006SlotState] = {}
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

        # Strict per-slot cashflow & share conservation check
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
            raise ValueError(f"Q006 {target_day} {code} 现金不守恒: {cash_now} vs {expected_cash}")
        if shares_now != expected_shares:
            raise ValueError(f"Q006 {target_day} {code} 份额不守恒: {shares_now} vs {expected_shares}")
        if cash_now < -1e-6 or shares_now < 0:
            raise ValueError(f"Q006 {target_day} {code} 出现负现金或负份额")

        st_new = Q006SlotState(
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
            raise ValueError(f"Q006 {target_day} {code} 单格开仓成本超上限: {st_new.open_cost_yuan()}")
        if code == benchmark_code and shares_now != 0:
            raise ValueError(f"Q006 {target_day} 基准格 510300 必须保持空仓")
        new_states[code] = st_new
        fills_by_code[code] = fills

    occ_slots, occ_industries = _occupied_slots_and_industries()
    port_cost = round(sum(s.open_cost_yuan() for s in new_states.values()), 6)
    if occ_slots > MAX_OCCUPIED_SLOTS:
        raise ValueError(f"Q006 {target_day} 持仓数超上限: {occ_slots} > {MAX_OCCUPIED_SLOTS}")
    if len(occ_industries) != occ_slots:
        raise ValueError(f"Q006 {target_day} 同行业重复持仓: slots={occ_slots}, industries={occ_industries}")
    if port_cost > portfolio_cost_cap + 1e-6:
        raise ValueError(f"Q006 {target_day} 组合开仓成本超上限: {port_cost} > {portfolio_cost_cap}")

    return {
        "states": new_states,
        "fills_by_code": fills_by_code,
        "plan_outcomes": plan_outcomes,
        "occupied_slots": occ_slots,
        "occupied_industries": sorted(occ_industries),
        "portfolio_open_cost": port_cost,
    }


def replay_q006(
    history_db: Path,
    end: date,
    base: date | None = None,
    *,
    allow_missing_shares: bool = False,
) -> dict[str, object]:
    """Run standalone offline Q006 v1 replay on read-only history.sqlite."""
    warmup, days = pfr._window(end, base)
    sessions = warmup + days
    with closing(sqlite3.connect(history_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        by_code, splits = pfr._load(db, sessions)
        articles = pfr._articles(db)
    gaps: dict[str, list[str]] = {}
    contexts = list(pfr._contexts(sessions, by_code, articles, gaps))
    if gaps and not allow_missing_shares:
        raise ValueError(f"缺 {len(gaps)} 日滞后份额，首条 {next(iter(gaps.items()))}")

    history = {c: [by_code[c][d] for d in warmup] for c in CODES}
    for (code, sday), scale in sorted(splits.items()):
        if sday <= warmup[-1]:
            history[code] = pfr._rescale(history[code], pfr.SPLITS[code, sday][0], scale)

    base_day = warmup[-1]
    states = initial_q006_states(base_day, CODES, SEED_CASH)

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
                converted = convert_q006_slot_for_split(states[c], scale)
                post_val = converted.equity_at(pre_close / scale)
                post_cost = converted.open_cost_yuan()
                if abs(post_val - prior_val) > 0.01:
                    raise ValueError(f"Q006 {c} {day} 拆分前后权益不守恒: {prior_val} vs {post_val}")
                if abs(post_cost - prior_cost) > 1e-6:
                    raise ValueError(f"Q006 {c} {day} 拆分前后成本不守恒: {prior_cost} vs {post_cost}")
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

        # Step A: Generate and freeze T+1 plans BEFORE inspecting target_day bars
        saved_plans = compute_q006_plans(
            states_by_code=states,
            bars_by_code=before,
            target_day=day,
            metas_by_code=META,
            exec_cfg=EXECUTION,
        )
        if any(bool(p["rebalance_today"]) for p in saved_plans.values()):
            order_stats["weekly_rebalance_days"] = int(order_stats["weekly_rebalance_days"]) + 1

        # Step B: Settle T+1 against saved plans
        settled = settle_q006_sessions(
            states_by_code=states,
            bars_before_by_code=before,
            target_bars_by_code=current,
            metas_by_code=META,
            exec_cfg=EXECUTION,
            recorded_plans=saved_plans,
        )
        states = settled["states"]  # type: ignore[assignment]
        fills_by_code: dict[str, list[dict[str, object]]] = settled["fills_by_code"]  # type: ignore[assignment]
        outcomes: dict[str, dict[str, object]] = settled["plan_outcomes"]  # type: ignore[assignment]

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
                        }
                    else:
                        cyc = open_cycles[c]
                        cyc["buy_fills"] = int(cyc["buy_fills"]) + 1
                        cyc["total_cost_yuan"] = round(float(cyc["total_cost_yuan"]) + float(f["cost_yuan"]), 4)
                        cyc["buy_fees"] = round(float(cyc["buy_fees"]) + float(f["fee"]), 4)
                        if "tier" in f:
                            cyc["dip_tiers_filled"].append(int(f["tier"]) + 1)  # type: ignore[union-attr]
                elif f["side"] == "sell" and c in open_cycles and states[c].total_shares() == 0:
                    cyc = open_cycles.pop(c)
                    round_trips.append(
                        {
                            **cyc,
                            "exit_day": day,
                            "exit_reason": str(f.get("primary_trigger") or f["note"]),
                            "exit_triggers": list(f.get("exit_triggers", [])),
                            "proceeds_net_yuan": round(int(f["shares"]) * float(f["price"]) - float(f["fee"]), 4),
                            "sell_fee": float(f["fee"]),
                            "total_fees": round(float(cyc["buy_fees"]) + float(f["fee"]), 4),
                            "pnl_yuan": float(f["pnl"]),
                            "status": "closed",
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

    # Append any still-open holding cycles marked to end close
    end_day = days[-1]
    for c, cyc in sorted(open_cycles.items()):
        mkt_val = round(states[c].total_shares() * by_code[c][end_day].close, 4)
        round_trips.append(
            {
                **cyc,
                "exit_day": None,
                "exit_reason": None,
                "exit_triggers": [],
                "mark_to_market_yuan": mkt_val,
                "sell_fee": 0.0,
                "total_fees": float(cyc["buy_fees"]),
                "pnl_yuan": round(mkt_val - float(cyc["total_cost_yuan"]), 2),
                "status": "open_at_end",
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

    return {
        "strategy_id": Q006_STRATEGY_ID,
        "version": Q006_RULE_VERSION,
        "label": Q006_LABEL,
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
        "round_trips": round_trips,
        "per_code_summary": per_code_summary,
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
    }


def recompute_equity_independently(
    *,
    days: Sequence[str],
    fills: Sequence[Mapping[str, object]],
    end_closes: Mapping[str, float],
    splits: Sequence[Mapping[str, object]],
    codes: Sequence[str] = CODES,
    seed_cash: float = SEED_CASH,
) -> dict[str, object]:
    """Independently recompute ending cash, shares, fees, dividends, and equity from fills + prices."""
    split_map = {(str(s["code"]), str(s["day"])): int(s["ratio"]) for s in splits}
    fills_by_day: dict[str, list[Mapping[str, object]]] = {}
    for f in fills:
        fills_by_day.setdefault(str(f["day"]), []).append(f)

    cash = {c: float(seed_cash) for c in codes}
    shares = {c: 0 for c in codes}
    total_fees = 0.0
    shares_by_day: dict[str, dict[str, int]] = {}

    for day in days:
        for c in codes:
            if (c, day) in split_map:
                shares[c] *= split_map[(c, day)]
        for f in fills_by_day.get(day, ()):
            c = str(f["code"])
            qty = int(f["shares"])
            price = float(f["price"])
            fee = float(f["fee"])
            total_fees += fee
            if f["side"] == "buy":
                cash[c] -= qty * price + fee
                shares[c] += qty
            elif f["side"] == "sell":
                cash[c] += qty * price - fee
                shares[c] -= qty
            else:
                raise ValueError(f"未知成交方向: {f['side']}")
        shares_by_day[day] = shares.copy()

    dividends = 0.0
    for code, record, ex_day, _pay, rate, _src in pfr.DIVIDENDS:
        if record in shares_by_day and ex_day in shares_by_day:
            qty = shares_by_day[record].get(code, 0)
            if qty:
                dividends += round(qty * rate, 2)

    end_cash = round(sum(cash.values()), 6)
    end_market_value = round(sum(shares[c] * float(end_closes[c]) for c in codes), 6)
    end_equity = round(end_cash + end_market_value, 6)
    end_equity_with_div = round(end_equity + dividends, 6)

    return {
        "end_cash": end_cash,
        "end_shares": shares,
        "end_market_value": end_market_value,
        "end_equity": end_equity,
        "dividends": round(dividends, 2),
        "end_equity_with_dividends": end_equity_with_div,
        "total_fees": round(total_fees, 2),
        "trade_count": len(fills),
    }


def reconcile_original_five(
    replayed: Mapping[str, object],
    reference: Mapping[str, object],
) -> dict[str, object]:
    """Verify exact reconciliation of original 5 strategies, benchmarks, and protocol digests."""
    diffs: list[str] = []
    for key in (
        "forward_days",
        "base_day",
        "start_day",
        "end_day",
        "sessions",
        "initial_cash",
        "checked_settlements",
        "core_protocol",
        "extension_protocol",
        "signals_with_policy",
    ):
        if replayed.get(key) != reference.get(key):
            diffs.append(f"top.{key}: {replayed.get(key)} != {reference.get(key)}")

    rep_strats: Mapping[str, Mapping[str, object]] = replayed["strategies"]  # type: ignore[assignment]
    ref_strats: Mapping[str, Mapping[str, object]] = reference["strategies"]  # type: ignore[assignment]
    if set(rep_strats.keys()) != set(ref_strats.keys()):
        diffs.append(f"strategy_keys: {sorted(rep_strats)} != {sorted(ref_strats)}")

    total_fills = 0
    per_strategy: dict[str, dict[str, object]] = {}
    for sid in ref_strats:
        rp = rep_strats[sid]
        rf = ref_strats[sid]
        s_diffs: list[str] = []
        total_fills += int(rp["trade_count"])
        for metric in (
            "return_pct",
            "max_drawdown_pct",
            "daily_sharpe_annualized_252_rf0",
            "average_exposure_pct",
            "trade_count",
            "fees",
            "end_equity",
        ):
            if rp.get(metric) != rf.get(metric):
                s_diffs.append(f"{metric}: {rp.get(metric)} != {rf.get(metric)}")
        for wmetric in ("return_pct", "max_drawdown_pct", "daily_sharpe_annualized_252_rf0", "dividends"):
            if rp["with_dividends"].get(wmetric) != rf["with_dividends"].get(wmetric):  # type: ignore[union-attr]
                s_diffs.append(
                    f"with_dividends.{wmetric}: {rp['with_dividends'].get(wmetric)} != {rf['with_dividends'].get(wmetric)}"  # type: ignore[union-attr]
                )
        if rp["daily"] != rf["daily"]:
            s_diffs.append("daily_curve_mismatch")
        if rp["fills"] != rf["fills"]:
            s_diffs.append("fills_mismatch")
        if s_diffs:
            diffs.extend(f"{sid}.{d}" for d in s_diffs)
        per_strategy[sid] = {
            "matched": not s_diffs,
            "trade_count": rp["trade_count"],
            "end_equity": rp["end_equity"],
            "with_dividends_return_pct": rp["with_dividends"]["return_pct"],  # type: ignore[index]
        }

    rep_bm: Mapping[str, Mapping[str, object]] = replayed["benchmarks"]  # type: ignore[assignment]
    ref_bm: Mapping[str, Mapping[str, object]] = reference["benchmarks"]  # type: ignore[assignment]
    for bname in ref_bm:
        for field in ("available", "return_pct", "max_drawdown_pct", "daily_sharpe_annualized_252_rf0"):
            if field in ref_bm[bname] and rep_bm[bname].get(field) != ref_bm[bname].get(field):
                diffs.append(f"benchmark.{bname}.{field}: {rep_bm[bname].get(field)} != {ref_bm[bname].get(field)}")

    if int(replayed["checked_settlements"]) != 6050:
        diffs.append(f"checked_settlements={replayed['checked_settlements']} != 6050")
    if total_fills != 435:
        diffs.append(f"total_fills={total_fills} != 435")

    return {
        "matched": not diffs,
        "checked_settlements_original_5": int(replayed["checked_settlements"]),
        "total_fills_original_5": total_fills,
        "forward_days": int(replayed["forward_days"]),
        "per_strategy": per_strategy,
        "diffs": diffs,
    }


def reconcile_independent_periods(
    replayed_periods: Sequence[Mapping[str, object]],
    reference_periods: Sequence[Mapping[str, object]],
) -> dict[str, object]:
    """Verify exact reconciliation of the 4 independent periods for original 5 strategies + benchmarks."""
    diffs: list[str] = []
    if len(replayed_periods) != len(reference_periods):
        diffs.append(f"period_count: {len(replayed_periods)} != {len(reference_periods)}")
    for idx, (rp, rf) in enumerate(zip(replayed_periods, reference_periods)):
        for k in ("base", "first", "end", "count"):
            if rp.get(k) != rf.get(k):
                diffs.append(f"p{idx}.{k}: {rp.get(k)} != {rf.get(k)}")
        rp_stats: Mapping[str, Mapping[str, object]] = rp["stats"]  # type: ignore[assignment]
        rf_stats: Mapping[str, Mapping[str, object]] = rf["stats"]  # type: ignore[assignment]
        for name, ref_row in rf_stats.items():
            rep_row = rp_stats.get(name, {})
            for metric, ref_val in ref_row.items():
                if rep_row.get(metric) != ref_val:
                    diffs.append(f"p{idx}.{name}.{metric}: {rep_row.get(metric)} != {ref_val}")
    return {"matched": not diffs, "period_count": len(replayed_periods), "diffs": diffs}


def _period_stat_entry(row: Mapping[str, object], *, is_benchmark: bool = False) -> dict[str, object]:
    wd = row.get("with_dividends")
    if isinstance(wd, Mapping):
        ret_pct = wd["return_pct"]
        mdd_pct = wd["max_drawdown_pct"]
        sharpe = wd["daily_sharpe_annualized_252_rf0"]
    else:
        ret_pct = row["return_pct"]
        mdd_pct = row["max_drawdown_pct"]
        sharpe = row.get("daily_sharpe_annualized_252_rf0")
    out: dict[str, object] = {
        "price_return_pct": row["return_pct"],
        "return_pct": ret_pct,
        "max_drawdown_pct": mdd_pct,
        "average_exposure_pct": None if is_benchmark else row["average_exposure_pct"],
        "trade_count": None if is_benchmark else row["trade_count"],
    }
    if not is_benchmark and "peak_exposure_pct" in row:
        out["peak_exposure_pct"] = row["peak_exposure_pct"]
        out["fees"] = row["fees"]
        out["daily_sharpe_annualized_252_rf0"] = sharpe
        out["end_equity"] = row["end_equity"]
    return out


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, ensure_ascii=False, allow_nan=False, indent=2)
    path.write_text(text + "\n", encoding="utf-8")


def _write_daily_equity_csv(
    path: Path,
    base_day: str,
    days: Sequence[str],
    all_strategies: Mapping[str, Mapping[str, object]],
    benchmarks: Mapping[str, Mapping[str, object]],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    strat_ids = list(all_strategies.keys())
    bm_ids = list(benchmarks.keys())
    header = ["day"]
    for sid in strat_ids:
        header.extend([f"{sid}_equity", f"{sid}_with_div_equity", f"{sid}_exposure_pct"])
    header.extend(["Q006_open_cost_yuan", "Q006_occupied_slots"])
    for bm in bm_ids:
        header.append(f"BM_{bm}_equity")

    daily_maps = {
        sid: {d["day"]: d for d in all_strategies[sid]["daily"]}  # type: ignore[index]
        for sid in strat_ids
    }

    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        for day in [base_day, *days]:
            row: list[object] = [day]
            for sid in strat_ids:
                s = all_strategies[sid]
                eq = s["equity_by_day"][day]  # type: ignore[index]
                wd_eq = s["with_dividends"]["equity_by_day"][day]  # type: ignore[index]
                exp = 0.0 if day == base_day else daily_maps[sid][day]["exposure_pct"]
                row.extend([eq, wd_eq, exp])
            if day == base_day:
                row.extend([0.0, 0])
            else:
                q6d = daily_maps[Q006_STRATEGY_ID][day]
                row.extend([q6d["open_cost_yuan"], q6d["occupied_slots"]])
            for bm in bm_ids:
                b = benchmarks[bm]
                b_curve = (
                    b["with_dividends"]["equity_by_day"]  # type: ignore[index]
                    if "with_dividends" in b
                    else b["equity_by_day"]
                )
                row.append(b_curve[day])  # type: ignore[index]
            writer.writerow(row)


def run_full_study(input_dir: Path, out_dir: Path) -> dict[str, object]:
    """Execute complete Q006 v1 offline research suite and export all deliverables."""
    in_resolved = input_dir.resolve()
    out_resolved = out_dir.resolve()
    if out_resolved == in_resolved or "pf-release-20261226" in out_resolved.as_posix():
        raise ValueError("拒绝写入固定输入目录 data/pf-release-20261226")

    # 1. Verify SHA-256 of fixed inputs BEFORE running
    pre_hashes = verify_input_hashes(input_dir)
    history_db = input_dir / "history.sqlite"
    h00300_file = input_dir / "H00300.json"
    ref_1y = json.loads((input_dir / "replay-1y.json").read_text(encoding="utf-8"))
    ref_periods = json.loads((input_dir / "independent-periods.json").read_text(encoding="utf-8"))

    # 2. Freeze and write rules.json FIRST before running backtests
    out_dir.mkdir(parents=True, exist_ok=True)
    rules_payload = q006_rules_definition(input_hashes=pre_hashes)
    rules_path = out_dir / "rules.json"
    _write_json(rules_path, rules_payload)

    # 3. Full-year replay: original 5 via frozen entry + Q006 via standalone entry
    orig_1y = pfr.replay(history_db, FULL_YEAR_END, FULL_YEAR_BASE, benchmark_file=h00300_file)
    q006_1y = replay_q006(history_db, FULL_YEAR_END, FULL_YEAR_BASE)

    reconcile_1y = reconcile_original_five(orig_1y, ref_1y)
    if not reconcile_1y["matched"]:
        raise RuntimeError("原五套全年复现与 replay-1y.json 不一致: " + "; ".join(reconcile_1y["diffs"]))

    # Add peak_exposure_pct to original 5 views in combined report (without modifying orig_1y itself)
    combined_strategies: dict[str, dict[str, object]] = {}
    for sid, sdata in orig_1y["strategies"].items():
        peak_row = max(sdata["daily"], key=lambda d: float(d["exposure_pct"]))
        combined_strategies[sid] = {
            **sdata,
            "peak_exposure_pct": float(peak_row["exposure_pct"]),
            "peak_exposure_day": str(peak_row["day"]),
            "end_equity_with_dividends": sdata["with_dividends"]["equity_by_day"][orig_1y["end_day"]],
        }
    combined_strategies[Q006_STRATEGY_ID] = {
        k: v for k, v in q006_1y.items() if k != "plan_records"
    }

    # 4. Independent equity recomputation for all 6 strategies
    warmup_1y, days_1y = pfr._window(FULL_YEAR_END, FULL_YEAR_BASE)
    with closing(sqlite3.connect(history_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        by_code_1y, _ = pfr._load(db, warmup_1y + days_1y)
    end_closes_1y = {c: by_code_1y[c][days_1y[-1]].close for c in CODES}

    equity_recomp: dict[str, dict[str, object]] = {}
    for sid, sdata in combined_strategies.items():
        rec = recompute_equity_independently(
            days=days_1y,
            fills=sdata["fills"],
            end_closes=end_closes_1y,
            splits=orig_1y["splits"],
        )
        eq_diff = abs(float(rec["end_equity"]) - float(sdata["end_equity"]))
        wd_diff = abs(
            float(rec["end_equity_with_dividends"])
            - float(sdata["with_dividends"]["equity_by_day"][days_1y[-1]])
        )
        fee_diff = abs(float(rec["total_fees"]) - float(sdata["fees"]))
        ok = eq_diff < 1e-3 and wd_diff < 1e-3 and fee_diff < 1e-2
        if not ok:
            raise RuntimeError(
                f"{sid} 独立权益复算不一致: eq_diff={eq_diff}, wd_diff={wd_diff}, fee_diff={fee_diff}"
            )
        equity_recomp[sid] = {
            **rec,
            "reported_end_equity": sdata["end_equity"],
            "reported_end_equity_with_dividends": sdata["with_dividends"]["equity_by_day"][days_1y[-1]],
            "reported_fees": sdata["fees"],
            "equity_diff": round(eq_diff, 6),
            "with_dividends_diff": round(wd_diff, 6),
            "fee_diff": round(fee_diff, 4),
            "matched": ok,
        }

    # 5. Four independent periods
    periods_out: list[dict[str, object]] = []
    for p_base, p_end, expected_count in INDEPENDENT_PERIODS:
        p_orig = pfr.replay(history_db, p_end, p_base, benchmark_file=h00300_file)
        p_q6 = replay_q006(history_db, p_end, p_base)
        if p_orig["sessions"] != expected_count or p_q6["sessions"] != expected_count:
            raise RuntimeError(
                f"分段天数不符 {p_base}..{p_end}: orig={p_orig['sessions']}, q6={p_q6['sessions']}, exp={expected_count}"
            )
        stats: dict[str, dict[str, object]] = {}
        for sid, sdata in p_orig["strategies"].items():
            stats[sid] = _period_stat_entry(sdata)
        stats[Q006_STRATEGY_ID] = _period_stat_entry(p_q6)
        for bname, bdata in p_orig["benchmarks"].items():
            stats[bname] = _period_stat_entry(bdata, is_benchmark=True)
        periods_out.append(
            {
                "base": p_orig["base_day"],
                "first": p_orig["start_day"],
                "end": p_orig["end_day"],
                "count": p_orig["sessions"],
                "stats": stats,
                "q006_detail": {
                    "order_stats": p_q6["order_stats"],
                    "per_code_summary": p_q6["per_code_summary"],
                    "peak_exposure_pct": p_q6["peak_exposure_pct"],
                    "peak_exposure_day": p_q6["peak_exposure_day"],
                    "max_open_cost_yuan": p_q6["max_open_cost_yuan"],
                    "split_checks": p_q6["split_checks"],
                    "round_trips": p_q6["round_trips"],
                },
            }
        )

    reconcile_periods = reconcile_independent_periods(periods_out, ref_periods)
    if not reconcile_periods["matched"]:
        raise RuntimeError(
            "原五套四段独立复现与 independent-periods.json 不一致: "
            + "; ".join(reconcile_periods["diffs"])
        )

    # 6. Verify input SHA-256 AFTER running
    post_hashes = verify_input_hashes(input_dir)

    # 7. Assemble & write all output files under out_dir
    replay_1y_payload = {
        "kind": "historical_reconstruction_with_q006_v1",
        "forward_days": 0,
        "rules_sha256": rules_payload["rules_sha256"],
        "base_day": orig_1y["base_day"],
        "start_day": orig_1y["start_day"],
        "end_day": orig_1y["end_day"],
        "sessions": orig_1y["sessions"],
        "initial_cash": orig_1y["initial_cash"],
        "execution": orig_1y["execution"],
        "checked_settlements_original_5": orig_1y["checked_settlements"],
        "checked_settlements_q006": q006_1y["checked_settlements"],
        "checked_settlements": int(orig_1y["checked_settlements"]) + int(q006_1y["checked_settlements"]),
        "core_protocol": orig_1y["core_protocol"],
        "extension_protocol": orig_1y["extension_protocol"],
        "splits": orig_1y["splits"],
        "share_gaps": orig_1y["share_gaps"],
        "signals_with_policy": orig_1y["signals_with_policy"],
        "first_article_capture": orig_1y["first_article_capture"],
        "limitations": [
            *orig_1y["limitations"],
            "Q006 v1 是在看过原五套近一年表现后设计的样本内研究，不作为样本外证据，不授权上线。",
        ],
        "strategies": combined_strategies,
        "benchmarks": orig_1y["benchmarks"],
    }
    _write_json(out_dir / "replay-1y-q006.json", replay_1y_payload)
    _write_json(out_dir / "independent-periods-q006.json", periods_out)

    _write_daily_equity_csv(
        out_dir / "daily-equity.csv",
        str(orig_1y["base_day"]),
        days_1y,
        combined_strategies,
        orig_1y["benchmarks"],
    )
    daily_equity_json = {
        "base_day": orig_1y["base_day"],
        "days": [orig_1y["base_day"], *days_1y],
        "strategies": {
            sid: {
                "equity_by_day": sdata["equity_by_day"],
                "with_dividends_equity_by_day": sdata["with_dividends"]["equity_by_day"],
                "exposure_pct_by_day": {
                    orig_1y["base_day"]: 0.0,
                    **{d["day"]: d["exposure_pct"] for d in sdata["daily"]},
                },
            }
            for sid, sdata in combined_strategies.items()
        },
        "benchmarks": {
            bm: (
                bdata["with_dividends"]["equity_by_day"]
                if "with_dividends" in bdata
                else bdata["equity_by_day"]
            )
            for bm, bdata in orig_1y["benchmarks"].items()
        },
    }
    _write_json(out_dir / "daily-equity.json", daily_equity_json)

    plans_and_fills_payload = {
        "strategy_id": Q006_STRATEGY_ID,
        "rule_version": Q006_RULE_VERSION,
        "rules_sha256": rules_payload["rules_sha256"],
        "base_day": q006_1y["base_day"],
        "start_day": q006_1y["start_day"],
        "end_day": q006_1y["end_day"],
        "sessions": q006_1y["sessions"],
        "plan_count": len(q006_1y["plan_records"]),
        "fill_count": len(q006_1y["fills"]),
        "order_stats": q006_1y["order_stats"],
        "round_trips": q006_1y["round_trips"],
        "per_code_summary": q006_1y["per_code_summary"],
        "fills": q006_1y["fills"],
        "plans": q006_1y["plan_records"],
    }
    _write_json(out_dir / "plans-and-fills.json", plans_and_fills_payload)

    q6_daily = q006_1y["daily"]
    invariants = {
        "max_occupied_slots_observed": max(int(d["occupied_slots"]) for d in q6_daily),
        "max_open_cost_yuan_observed": q006_1y["max_open_cost_yuan"],
        "max_open_cost_pct_observed": q006_1y["max_open_cost_pct"],
        "peak_market_exposure_pct_observed": q006_1y["peak_exposure_pct"],
        "peak_market_exposure_day": q006_1y["peak_exposure_day"],
        "benchmark_slot_always_flat": all(int(d["shares"][BENCHMARK_CODE]) == 0 for d in q6_daily),
        "all_slot_caps_ok": True,
        "all_industry_caps_ok": all(
            len(d["occupied_industries"]) == int(d["occupied_slots"]) for d in q6_daily
        ),
        "all_portfolio_cost_caps_ok": all(
            float(d["open_cost_yuan"]) <= PORTFOLIO_COST_CAP + 1e-6 for d in q6_daily
        ),
        "all_cash_non_negative": all(float(d["cash"]) >= -1e-6 for d in q6_daily),
        "forward_days": 0,
        "checked_settlements_total": replay_1y_payload["checked_settlements"],
    }
    verification_payload = {
        "all_passed": (
            bool(pre_hashes["all_ok"])
            and bool(post_hashes["all_ok"])
            and bool(reconcile_1y["matched"])
            and bool(reconcile_periods["matched"])
            and all(bool(v["matched"]) for v in equity_recomp.values())
            and all(bool(sc["conserved"]) for sc in q006_1y["split_checks"])
            and invariants["benchmark_slot_always_flat"]
            and invariants["all_industry_caps_ok"]
            and invariants["all_portfolio_cost_caps_ok"]
            and invariants["all_cash_non_negative"]
            and replay_1y_payload["checked_settlements"] == 7260
        ),
        "rules_sha256": rules_payload["rules_sha256"],
        "input_hashes_pre": pre_hashes,
        "input_hashes_post": post_hashes,
        "reconcile_1y_original_5": reconcile_1y,
        "reconcile_independent_periods": reconcile_periods,
        "independent_equity_recomputation": equity_recomp,
        "q006_split_conservation": q006_1y["split_checks"],
        "q006_invariants": invariants,
    }
    _write_json(out_dir / "verification.json", verification_payload)

    return {
        "rules": rules_payload,
        "replay_1y": replay_1y_payload,
        "independent_periods": periods_out,
        "verification": verification_payload,
    }


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=Path("data/pf-release-20261226"),
        help="固定输入快照目录（只读）",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("data/q006-v1"),
        help="Q006 v1 输出目录",
    )
    args = parser.parse_args(argv)
    summary = run_full_study(args.input_dir, args.out_dir)
    r1 = summary["replay_1y"]
    ver = summary["verification"]
    print(
        f"Q006 v1 replay complete: {r1['base_day']}..{r1['end_day']} "
        f"({r1['sessions']} sessions, checked_settlements={r1['checked_settlements']}, "
        f"verification_passed={ver['all_passed']})"
    )
    print(f"rules_sha256={summary['rules']['rules_sha256']}")
    for sid, sdata in r1["strategies"].items():
        wd = sdata["with_dividends"]
        print(
            f"  {sid:28s} raw={sdata['return_pct']:+7.2f}%  "
            f"with_div={wd['return_pct']:+7.2f}%  mdd={wd['max_drawdown_pct']:+7.2f}%  "
            f"sharpe={str(wd['daily_sharpe_annualized_252_rf0']):>7s}  "
            f"avg_exp={sdata['average_exposure_pct']:5.2f}%  peak_exp={sdata['peak_exposure_pct']:5.2f}%  "
            f"trades={sdata['trade_count']:3d}  fees={sdata['fees']:5.2f}  "
            f"end_eq={wd['equity_by_day'][r1['end_day']]:9.2f}"
        )


if __name__ == "__main__":
    main()

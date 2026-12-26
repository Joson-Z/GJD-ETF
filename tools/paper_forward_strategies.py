"""Extension shadow strategies (P1) for Guanchao paper-forward validation arena.

Strictly isolated from `tools/quant_engine.py` and `tools/splits.py` so existing frozen
protocol hashes for Q001-Q003 remain bit-for-bit untouched.

Strategies registered here:
- `Q004_LEFT_D_BATCH` v2 (`D-Left-Batch`): Left-side drawdown staged buying + crash-dip reserve
  + 25% drawdown exit cap, strictly single-direction per day, zero lookahead.
- `Q005_MOMENTUM_ROTATION` v2 (`Momentum-Rotation`): Weekly cross-sectional 20d momentum top-2
  rotation over industry ETFs vs 510300 benchmark slot (cash-constrained 5x10,000 yuan).

Any change to signal, execution, state, parameters, or data dependencies requires incrementing
the rule version and opening a new auditable verification batch.
"""
from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Mapping, Sequence

from etf_monitor.quotes import SecurityMeta, classify_security
from tools.paper_forward_integrity import next_official_session, previous_official_session
from tools.quant_engine import (
    ExecutionConfig,
    STANDARD_BENCHMARK_CASH,
    WARMUP_BARS,
    _bar_price_limits,
    _try_limit_buy,
    _try_limit_sell,
    _try_open_buy,
    _try_open_sell,
    calc_trade_fee,
    round_tick,
)
from tools.splits import OhlcvBar

ROOT = Path(__file__).resolve().parents[1]

EXTENSION_RULES: tuple[tuple[str, int, str, str], ...] = (
    ("Q004_LEFT_D_BATCH", 2, "shadow_paper_forward", "D-Left-Batch"),
    ("Q005_MOMENTUM_ROTATION", 2, "shadow_paper_forward", "Momentum-Rotation"),
)

EXTENSION_STRATEGY_CONSTANTS: dict[str, object] = {
    "warmup_bars": WARMUP_BARS,
    "seed_cash_per_slot": STANDARD_BENCHMARK_CASH,
    "execution_strict": {
        "strict": True,
        "penetration_ticks": 1,
        "slippage_ticks": 1,
        "commission_rate": 0.0001,
        "min_commission": 0.10,
        "stock_sell_stamp_tax": 0.0005,
        "buy_quantity": "fixed_at_signal_limit_or_close_plus_tick",
        "insufficient_cash": "cancel_whole_order",
    },
    "q004_left_d_batch": {
        "ref_high_lookback": 20,
        "regular_tier_drawdowns": [0.08, 0.12, 0.16, 0.20],
        "regular_tier_budget_pct": 0.20,
        "crash_reserve_budget_pct": 0.20,
        "crash_day_drop_pct": 0.05,
        "crash_min_dd_from_h": 0.08,
        "crash_max_dd_from_h": 0.25,
        "take_profit_pct": 0.055,
        "emergency_exit_dd_from_h": 0.25,
        "cycle_reset_ratio": 0.98,
        "single_direction_per_day": True,
        "data_dependencies": ["ohlcv_daily_qfq_split_reconciled"],
    },
    "q005_momentum_rotation": {
        "benchmark_code": "510300",
        "benchmark_slot_cash_only": True,
        "rebalance_frequency": "week_last_trading_day",
        "lookback_return_sessions": 20,
        "ma_filter_sessions": 40,
        "top_k": 2,
        "tie_break": "code_asc",
        "max_occupied_slots": 2,
        "exit_before_entry_cap_guard": True,
        "unfilled_exit_retries_next_day": True,
        "unfilled_buy_cancels_until_next_rebalance": True,
        "cash_constrained_per_slot": True,
        "data_dependencies": ["ohlcv_daily_qfq_split_reconciled", "official_trading_calendar"],
    },
}


def extension_protocol_bundle() -> dict[str, object]:
    """Cryptographically freeze Q004/Q005 source, execution engine source, and all parameters."""
    ext_bytes = Path(__file__).read_bytes().replace(b"\r\n", b"\n")
    quant_bytes = (ROOT / "tools/quant_engine.py").read_bytes().replace(b"\r\n", b"\n")
    splits_bytes = (ROOT / "tools/splits.py").read_bytes().replace(b"\r\n", b"\n")
    src_sha = hashlib.sha256(
        ext_bytes + b"\n---QUANT---\n" + quant_bytes + b"\n---SPLITS---\n" + splits_bytes
    ).hexdigest()
    params = {
        "constants": EXTENSION_STRATEGY_CONSTANTS,
        "rules": [list(r) for r in EXTENSION_RULES],
        "source_sha256": src_sha,
    }
    digest = hashlib.sha256(json.dumps(params, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    return {"protocol_sha256": digest, "definition": params}


def freeze_extension_rules_to_research_db(db_path: Path | None = None) -> dict[str, object]:
    """Append the registered extension versions without changing earlier research evidence."""
    target = db_path or (ROOT / "data/research.sqlite")
    bundle = extension_protocol_bundle()
    full_def = bundle["definition"]
    assert isinstance(full_def, dict)
    records = []
    for sid, version, role, _ in EXTENSION_RULES:
        definition = {
            "id": sid,
            "version": version,
            "role": role,
            "protocol_sha256": bundle["protocol_sha256"],
            "source_sha256": full_def["source_sha256"],
            "warmup_bars": WARMUP_BARS,
            "execution": EXTENSION_STRATEGY_CONSTANTS["execution_strict"],
            "params": EXTENSION_STRATEGY_CONSTANTS[sid.lower()],
        }
        records.append((sid, version, json.dumps(definition, sort_keys=True, ensure_ascii=False)))

    with closing(sqlite3.connect(target)) as db, db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS rules(id TEXT, version INTEGER, definition TEXT, PRIMARY KEY(id, version))"
        )
        for rid, ver, rec in records:
            db.execute("INSERT OR IGNORE INTO rules VALUES(?, ?, ?)", (rid, ver, rec))
            existing = db.execute("SELECT definition FROM rules WHERE id=? AND version=?", (rid, ver)).fetchone()[0]
            if existing != rec:
                raise ValueError(f"{rid} v{ver} 已冻结不同定义，修改规则须递增 version")

    return {
        "db_path": str(target),
        "protocol_sha256": bundle["protocol_sha256"],
        "source_sha256": full_def["source_sha256"],
        "rules": [(r[0], r[1]) for r in records],
    }


def verify_extension_protocol(research_db: Path) -> dict[str, str]:
    """Fail closed if Q004/Q005 code or parameters drift from frozen `research.sqlite` records."""
    if not research_db.is_file():
        raise RuntimeError(f"未找到冻结规则库: {research_db}")
    bundle = extension_protocol_bundle()
    live_proto = str(bundle["protocol_sha256"])
    live_src = str(bundle["definition"]["source_sha256"])  # type: ignore[index]

    uri = research_db.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        for rule_id, ver, role, _label in EXTENSION_RULES:
            row = db.execute(
                "SELECT definition FROM rules WHERE id=? AND version=?", (rule_id, ver)
            ).fetchone()
            if row is None:
                raise RuntimeError(f"规则库缺失扩展冻结规则 {rule_id} v{ver}")
            defn = json.loads(row[0])
            if defn.get("protocol_sha256") != live_proto or defn.get("source_sha256") != live_src:
                raise RuntimeError(
                    f"扩展规则冻结哈希漂移: {rule_id} v{ver} "
                    f"(db={str(defn.get('protocol_sha256',''))[:12]} vs live={live_proto[:12]})"
                )
            if defn.get("role") != role:
                raise RuntimeError(f"扩展规则角色不匹配: {rule_id} v{ver}")

    return {"protocol_sha256": live_proto, "source_sha256": live_src}


class PlanConflict(ValueError):
    """A previously witnessed order is no longer reproducible from its signal inputs."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(f"{code} 预挂订单与信号日复核结果不符，已停止撮合")


def witnessed_orders(
    code: str, expected: list[dict[str, object]], recorded: Mapping[str, object] | None,
    signal_close: float,
) -> list[dict[str, object]]:
    # Only standalone research calls omit a ledger row. A live cycle always
    # supplies the already digest-checked row, never a replacement order.
    if recorded is None:
        return expected
    raw = str(recorded["orders_json"])
    if (raw != json.dumps(expected, sort_keys=True, ensure_ascii=False)
            or abs(float(recorded["signal_close"]) - signal_close) > 1e-8):
        raise PlanConflict(code)
    return json.loads(raw)


def _affordable_lots(budget_yuan: float, cash: float, fill_price: float, kind: str, exec_cfg: ExecutionConfig) -> int:
    """Compute maximum affordable 100-share lots within `min(budget_yuan, cash)` including fees."""
    cap = min(budget_yuan, cash)
    if fill_price <= 0 or cap < fill_price * 100.0:
        return 0
    lots = int(cap // (fill_price * 100.0))
    while lots > 0:
        amt = lots * 100 * fill_price
        fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
        if amt + fee <= cash + 1e-9 and amt <= budget_yuan + 1e-6:
            return lots
        lots -= 1
    return 0


def _plan_digest(signal_day: str, target_day: str, sid: str, code: str, prev_c: float, orders_json: str) -> str:
    payload = f"{signal_day}|{target_day}|{sid}|{code}|{prev_c:.6f}|{orders_json}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def opening_buy_shares(cash: float, signal_close: float, meta: SecurityMeta,
                       exec_cfg: ExecutionConfig = ExecutionConfig(strict=True)) -> int:
    """Fix the submitted quantity at T close, including one tick of expected slippage."""
    quote = round_tick(signal_close + (10 ** -meta.decimals if exec_cfg.strict else 0), meta.decimals)
    return 100 * _affordable_lots(cash, cash, quote, meta.kind, exec_cfg)


def _tranche_take_profit_price(tr: Mapping[str, object], decimals: int, take_profit_pct: float = 0.055) -> float:
    shares = int(tr["shares"])
    buy_price = float(tr["buy_price"])
    buy_fee = float(tr.get("buy_fee", 0.0))
    unit_cost = (shares * buy_price + buy_fee) / shares if shares > 0 else buy_price
    return round_tick(unit_cost * (1.0 + take_profit_pct), decimals)


# =============================================================================
# Q004 · D-Left-Batch (左侧分档低吸 + 暴跌备用一档 + 25%封顶回撤退出)
# =============================================================================

Q004_TIERS: tuple[float, ...] = (0.08, 0.12, 0.16, 0.20)
Q004_TIER_BUDGET_PCT = 0.20
Q004_CRASH_BUDGET_PCT = 0.20
Q004_CRASH_DROP_PCT = 0.05
Q004_CRASH_MIN_DD = 0.08
Q004_EMERGENCY_DD = 0.25
Q004_TAKE_PROFIT_PCT = 0.055
Q004_RESET_RATIO = 0.98


def default_q004_meta() -> dict[str, object]:
    return {
        "ref_high_locked": None,
        "crash_reserve_used": False,
        "last_buy_day": "",
        "pending_exit_mode": False,
        "cycle_had_buy": False,
        "completed_cycles": 0,
        "crash_add_count": 0,
        "unfilled_events": [],
    }


def _extract_q004_meta(extra: Mapping[str, object]) -> dict[str, object]:
    base = default_q004_meta()
    raw = extra.get("q004")
    if isinstance(raw, Mapping):
        base.update(raw)
    return base


def _q004_evaluate_signal(
    *,
    cash: float,
    tranches: Sequence[Mapping[str, object]],
    used_tiers: Sequence[int],
    q004_meta: Mapping[str, object],
    bars: Sequence[OhlcvBar],
    target_day: str,
    decimals: int,
    seed_cash: float = STANDARD_BENCHMARK_CASH,
) -> dict[str, object]:
    """Pure T-close signal evaluation for Q004 (strictly backward-looking `bars <= T`)."""
    if len(bars) < WARMUP_BARS + 1:
        raise ValueError(f"Q004 至少需要 {WARMUP_BARS + 1} 根已收盘日线，当前仅 {len(bars)} 根")

    prev_c = bars[-1].close
    prev_prev_c = bars[-2].close
    signal_day = bars[-1].timestamp
    rolling_h20 = max(b.high for b in bars[-20:])
    ma20 = sum(b.close for b in bars[-20:]) / 20.0
    ma40 = sum(b.close for b in bars[-40:]) / 40.0

    ref_locked = q004_meta.get("ref_high_locked")
    ref_locked_f = float(ref_locked) if ref_locked is not None else None
    used_reg = tuple(sorted(set(int(x) for x in used_tiers)))
    crash_used = bool(q004_meta.get("crash_reserve_used", False))
    last_buy_day = str(q004_meta.get("last_buy_day", ""))
    pending_exit = bool(q004_meta.get("pending_exit_mode", False))

    cycle_reset = False
    if len(tranches) == 0 and ref_locked_f is not None and prev_c >= ref_locked_f * Q004_RESET_RATIO:
        ref_locked_f = None
        used_reg = ()
        crash_used = False
        pending_exit = False
        cycle_reset = True

    eff_h = ref_locked_f if ref_locked_f is not None else rolling_h20
    dd_from_h = (eff_h - prev_c) / eff_h if eff_h > 0 else 0.0
    day_ret = (prev_c / prev_prev_c - 1.0) if prev_prev_c > 0 else 0.0

    sellable = [dict(tr) for tr in tranches if str(tr["buy_day"]) < target_day]
    profit_hit = [
        tr for tr in sellable if prev_c >= _tranche_take_profit_price(tr, decimals, Q004_TAKE_PROFIT_PCT)
    ]
    has_regular_pos = any(str(tr.get("kind", "regular")) == "regular" for tr in tranches)
    unused_regular = [idx for idx in range(len(Q004_TIERS)) if idx not in used_reg]

    orders: list[dict[str, object]] = []
    mode = "hold"
    enter_emergency = dd_from_h >= Q004_EMERGENCY_DD or pending_exit

    # Strict single-direction priority tree (B1)
    if enter_emergency:
        mode = "emergency_exit"
        if sellable:
            total_sell_shares = sum(int(tr["shares"]) for tr in sellable)
            orders.append(
                {
                    "action": "open_sell",
                    "shares": total_sell_shares,
                    "exit_all_sellable": True,
                    "ref_high": round(eff_h, 6),
                    "reason": f"D型左侧-25%回撤封顶退出(距H回撤{dd_from_h*100:.1f}%)",
                }
            )
        else:
            orders.append(
                {
                    "action": "hold_flat",
                    "shares": 0,
                    "ref_high": round(eff_h, 6),
                    "reason": f"D型左侧-25%回撤暂停新增(距H回撤{dd_from_h*100:.1f}%)",
                }
            )
    elif profit_hit:
        mode = "take_profit_sell"
        for tr in profit_hit:
            tp = _tranche_take_profit_price(tr, decimals, Q004_TAKE_PROFIT_PCT)
            tag = "急跌备用" if str(tr.get("kind")) == "crash" else f"档#{int(tr['tier'])+1}"
            orders.append(
                {
                    "action": "limit_sell",
                    "tier": int(tr["tier"]),
                    "tranche_kind": str(tr.get("kind", "regular")),
                    "buy_day": str(tr["buy_day"]),
                    "shares": int(tr["shares"]),
                    "price": tp,
                    "reason": f"D型左侧止盈+5.5%({tag})",
                }
            )
    elif (
        day_ret <= -Q004_CRASH_DROP_PCT
        and Q004_CRASH_MIN_DD <= dd_from_h < Q004_EMERGENCY_DD
        and not crash_used
        and has_regular_pos
        and last_buy_day != signal_day
    ):
        mode = "crash_reserve_buy"
        limit_p = round_tick(prev_c, decimals)
        budget = round(min(seed_cash * Q004_CRASH_BUDGET_PCT, cash), 2)
        if budget >= limit_p * 100.0:
            orders.append(
                {
                    "action": "limit_buy",
                    "tier": 99,
                    "tranche_kind": "crash",
                    "price": limit_p,
                    "budget_yuan": budget,
                    "ref_high": round(eff_h, 6),
                    "reason": f"D型左侧暴跌备用档(单日{day_ret*100:.1f}%·限价≤T收)",
                }
            )
        else:
            orders.append(
                {
                    "action": "hold_position",
                    "shares": sum(int(t["shares"]) for t in tranches),
                    "reason": "D型左侧暴跌备用资金不足1手",
                }
            )
    elif unused_regular:
        t_idx = unused_regular[0]
        dd_tier = Q004_TIERS[t_idx]
        limit_p = round_tick(eff_h * (1.0 - dd_tier), decimals)
        budget = round(min(seed_cash * Q004_TIER_BUDGET_PCT, cash), 2)
        if budget >= limit_p * 100.0:
            mode = "regular_buy"
            orders.append(
                {
                    "action": "limit_buy",
                    "tier": t_idx,
                    "tranche_kind": "regular",
                    "price": limit_p,
                    "budget_yuan": budget,
                    "ref_high": round(eff_h, 6),
                    "reason": f"D型左侧常规档#{t_idx+1}(-{int(dd_tier*100)}%·H={eff_h:.{decimals}f})",
                }
            )
        elif sellable:
            # Insufficient cash for next buy tier -> fall back to take-profit limit sells for existing tranches
            mode = "full_tier_take_profit"
            for tr in sellable:
                tp = _tranche_take_profit_price(tr, decimals, Q004_TAKE_PROFIT_PCT)
                tag = "急跌备用" if str(tr.get("kind")) == "crash" else f"档#{int(tr['tier'])+1}"
                orders.append(
                    {
                        "action": "limit_sell",
                        "tier": int(tr["tier"]),
                        "tranche_kind": str(tr.get("kind", "regular")),
                        "buy_day": str(tr["buy_day"]),
                        "shares": int(tr["shares"]),
                        "price": tp,
                        "reason": f"D型左侧资金不足转挂止盈({tag})",
                    }
                )
        else:
            orders.append(
                {
                    "action": "hold_flat",
                    "shares": 0,
                    "reason": "D型左侧现金不足1手观望",
                }
            )
    else:
        # All 4 regular tiers used -> place take-profit sells for existing sellable tranches, or wait for 98%H reset
        if sellable:
            mode = "full_tier_take_profit"
            for tr in sellable:
                tp = _tranche_take_profit_price(tr, decimals, Q004_TAKE_PROFIT_PCT)
                tag = "急跌备用" if str(tr.get("kind")) == "crash" else f"档#{int(tr['tier'])+1}"
                orders.append(
                    {
                        "action": "limit_sell",
                        "tier": int(tr["tier"]),
                        "tranche_kind": str(tr.get("kind", "regular")),
                        "buy_day": str(tr["buy_day"]),
                        "shares": int(tr["shares"]),
                        "price": tp,
                        "reason": f"D型左侧满档待止盈({tag})",
                    }
                )
        else:
            orders.append(
                {
                    "action": "hold_flat",
                    "shares": 0,
                    "ref_high": round(eff_h, 6),
                    "reason": f"D型左侧全平待回升至98%H({eff_h*Q004_RESET_RATIO:.{decimals}f})重置",
                }
            )

    for order in orders:
        if order["action"] == "limit_buy":
            order["shares"] = 100 * _affordable_lots(
                float(order["budget_yuan"]), cash, float(order["price"]),
                classify_security(bars[-1].code).kind, ExecutionConfig(strict=True),
            )
    return {
        "signal_day": signal_day,
        "target_day": target_day,
        "prev_c": prev_c,
        "ma20": ma20,
        "ma40": ma40,
        "eff_h": eff_h,
        "dd_from_h": dd_from_h,
        "day_ret": day_ret,
        "cycle_reset": cycle_reset,
        "ref_locked_after_reset": ref_locked_f,
        "used_reg_after_reset": used_reg,
        "crash_used_after_reset": crash_used,
        "pending_exit_after_reset": pending_exit,
        "enter_emergency": enter_emergency,
        "mode": mode,
        "orders": orders,
    }


def compute_q004_plan(
    *,
    strategy_id: str,
    code: str,
    cash: float,
    tranches: Sequence[Mapping[str, object]],
    used_tiers: Sequence[int],
    extra_meta: Mapping[str, object],
    bars: Sequence[OhlcvBar],
    target_day: str,
    decimals: int,
    seed_cash: float = STANDARD_BENCHMARK_CASH,
) -> dict[str, object]:
    qmeta = _extract_q004_meta(extra_meta)
    ev = _q004_evaluate_signal(
        cash=cash,
        tranches=tranches,
        used_tiers=used_tiers,
        q004_meta=qmeta,
        bars=bars,
        target_day=target_day,
        decimals=decimals,
        seed_cash=seed_cash,
    )
    orders = ev["orders"]
    assert isinstance(orders, list)
    summary_parts: list[str] = []
    for od in orders:
        act = str(od["action"])
        if act == "open_sell":
            summary_parts.append(f"开盘卖({od['shares']}份·{od['reason']})")
        elif act == "limit_buy":
            summary_parts.append(f"限价买@{od['price']:.{decimals}f}({od['budget_yuan']:.0f}元·{od['reason']})")
        elif act == "limit_sell":
            summary_parts.append(f"限价卖@{od['price']:.{decimals}f}({od['shares']}份·{od['reason']})")
        else:
            summary_parts.append(str(od["reason"]))

    orders_json = json.dumps(orders, sort_keys=True, ensure_ascii=False)
    prev_c = float(ev["prev_c"])
    return {
        "signal_day": str(ev["signal_day"]),
        "target_day": target_day,
        "signal_close": prev_c,
        "ma20": round(float(ev["ma20"]), 6),
        "ma40": round(float(ev["ma40"]), 6),
        "atr_pct": 0.0,
        "macro_shield": False,
        "macro_label": f"Q004:{ev['mode']}",
        "etf_flow_ok": False,
        "orders": orders,
        "orders_json": orders_json,
        "summary": "；".join(summary_parts),
        "plan_digest": _plan_digest(str(ev["signal_day"]), target_day, strategy_id, code, prev_c, orders_json),
    }


def settle_q004_session(
    *,
    cash: float,
    tranches: Sequence[Mapping[str, object]],
    used_tiers: Sequence[int],
    positive_wins: Sequence[float],
    extra_meta: Mapping[str, object],
    bars_before: Sequence[OhlcvBar],
    target_bar: OhlcvBar,
    meta: SecurityMeta,
    exec_cfg: ExecutionConfig = ExecutionConfig(strict=True),
    seed_cash: float = STANDARD_BENCHMARK_CASH,
    recorded_plan: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Settle one session for Q004 strictly matching `compute_q004_plan` with zero lookahead."""
    qmeta = _extract_q004_meta(extra_meta)
    decimals, kind = meta.decimals, meta.kind
    day = target_bar.timestamp
    ev = _q004_evaluate_signal(
        cash=cash,
        tranches=tranches,
        used_tiers=used_tiers,
        q004_meta=qmeta,
        bars=bars_before,
        target_day=day,
        decimals=decimals,
        seed_cash=seed_cash,
    )
    prev_c = float(ev["prev_c"])
    lim_up, lim_dn, locked_up, locked_dn = _bar_price_limits(target_bar, prev_c, decimals)

    new_cash = float(cash)
    new_tranches = [dict(t) for t in tranches]
    new_used_reg = set(int(x) for x in ev["used_reg_after_reset"])  # type: ignore[union-attr]
    ref_locked = ev["ref_locked_after_reset"]
    crash_used = bool(ev["crash_used_after_reset"])
    last_buy_day = str(qmeta.get("last_buy_day", ""))
    pending_exit = bool(ev["enter_emergency"])
    cycle_had_buy = bool(qmeta.get("cycle_had_buy", False))
    completed_cycles = int(qmeta.get("completed_cycles", 0))
    crash_add_count = int(qmeta.get("crash_add_count", 0))
    wins = list(positive_wins)
    fills: list[dict[str, object]] = []
    unfilled_reasons: list[str] = []

    assert isinstance(ev["orders"], list)
    orders = witnessed_orders(target_bar.code, ev["orders"], recorded_plan, prev_c)
    for od in orders:
        act = str(od["action"])
        if act == "open_sell":
            sellable = [tr for tr in list(new_tranches) if str(tr["buy_day"]) < day]
            fp = _try_open_sell(target_bar, decimals, lim_dn, locked_dn, exec_cfg)
            if fp is None:
                unfilled_reasons.append(f"{day}:25%回撤开盘卖出跌停未成交，次日继续退出")
            else:
                for tr in sellable:
                    qty = int(tr["shares"])
                    amt = qty * fp
                    fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                    cost = qty * float(tr["buy_price"]) + float(tr.get("buy_fee", 0.0))
                    pnl = amt - fee - cost
                    new_cash += amt - fee
                    new_tranches.remove(tr)
                    if pnl > 0:
                        wins.append(round(pnl, 4))
                    fills.append(
                        {
                            "side": "sell",
                            "shares": qty,
                            "price": fp,
                            "fee": fee,
                            "pnl": round(pnl, 2),
                            "note": str(od["reason"]),
                        }
                    )
        elif act == "limit_sell":
            target_p = float(od["price"])
            fp = _try_limit_sell(target_bar, target_p, decimals, lim_dn, locked_dn, exec_cfg)
            if fp is None:
                unfilled_reasons.append(f"{day}:止盈限价@{target_p:.{decimals}f}未触发")
                continue
            # Match specific tranche
            matched = None
            for tr in new_tranches:
                if (
                    int(tr["tier"]) == int(od["tier"])
                    and str(tr.get("kind", "regular")) == str(od["tranche_kind"])
                    and str(tr["buy_day"]) == str(od["buy_day"])
                    and str(tr["buy_day"]) < day
                ):
                    matched = tr
                    break
            if matched is not None:
                qty = int(matched["shares"])
                amt = qty * fp
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                cost = qty * float(matched["buy_price"]) + float(matched.get("buy_fee", 0.0))
                pnl = amt - fee - cost
                new_cash += amt - fee
                new_tranches.remove(matched)
                if pnl > 0:
                    wins.append(round(pnl, 4))
                fills.append(
                    {
                        "side": "sell",
                        "shares": qty,
                        "price": fp,
                        "fee": fee,
                        "pnl": round(pnl, 2),
                        "note": str(od["reason"]),
                    }
                )
        elif act == "limit_buy":
            limit_p = float(od["price"])
            budget = float(od["budget_yuan"])
            fp = _try_limit_buy(target_bar, limit_p, decimals, lim_up, locked_up, exec_cfg)
            if fp is None:
                unfilled_reasons.append(f"{day}:限价买@{limit_p:.{decimals}f}未成交")
                continue
            qty = int(od["shares"])
            amt = qty * fp
            fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
            if qty <= 0 or amt > budget + 1e-6 or amt + fee > new_cash + 1e-9:
                unfilled_reasons.append(f"{day}:限价买预挂数量不足一手或资金不足，撤单")
                continue
            new_cash -= amt + fee
            tr_kind = str(od["tranche_kind"])
            tier_id = int(od["tier"])
            new_tranches.append(
                {
                    "tier": tier_id,
                    "kind": tr_kind,
                    "shares": qty,
                    "buy_price": fp,
                    "buy_fee": fee,
                    "buy_day": day,
                }
            )
            last_buy_day = day
            cycle_had_buy = True
            if tr_kind == "regular":
                new_used_reg.add(tier_id)
                if ref_locked is None:
                    ref_locked = float(od["ref_high"])
            else:
                crash_used = True
                crash_add_count += 1
            fills.append(
                {
                    "side": "buy",
                    "shares": qty,
                    "price": fp,
                    "fee": fee,
                    "pnl": 0.0,
                    "note": str(od["reason"]),
                }
            )

    # Check if emergency exit finished clearing all tranches
    if len(new_tranches) == 0:
        pending_exit = False
        if cycle_had_buy:
            completed_cycles += 1
            cycle_had_buy = False

    prev_unfilled = list(qmeta.get("unfilled_events", []))
    prev_unfilled.extend(unfilled_reasons)
    updated_qmeta = {
        "ref_high_locked": round(float(ref_locked), 6) if ref_locked is not None else None,
        "crash_reserve_used": crash_used,
        "last_buy_day": last_buy_day,
        "pending_exit_mode": pending_exit,
        "cycle_had_buy": cycle_had_buy,
        "completed_cycles": completed_cycles,
        "crash_add_count": crash_add_count,
        "unfilled_events": prev_unfilled[-20:],
    }
    return {
        "cash": round(new_cash, 6),
        "tranches": tuple(new_tranches),
        "used_tiers": tuple(sorted(new_used_reg)),
        "positive_wins": tuple(wins),
        "q004_meta": updated_qmeta,
        "fills": fills,
    }


# =============================================================================
# Q005 · Momentum-Rotation (周频20日相对强势动量前2名轮动，510300基准格留现金)
# =============================================================================

Q005_BENCHMARK_CODE = "510300"
Q005_LOOKBACK_RETURN = 20
Q005_MA_WINDOW = 40
Q005_TOP_K = 2


def is_week_last_session(day_str: str) -> bool:
    """Return True iff `day_str` is the last official A-share trading session of its ISO week."""
    cur = date.fromisoformat(day_str)
    nxt = date.fromisoformat(next_official_session(day_str))
    return nxt.isocalendar()[:2] != cur.isocalendar()[:2]


def default_q005_meta() -> dict[str, object]:
    return {
        "pending_exit": False,
        "rebalance_count": 0,
        "position_change_count": 0,
        "last_rank": None,
        "last_ret20_pct": None,
        "unfilled_events": [],
    }


def _extract_q005_meta(extra: Mapping[str, object]) -> dict[str, object]:
    base = default_q005_meta()
    raw = extra.get("q005")
    if isinstance(raw, Mapping):
        base.update(raw)
    return base


class RotationDataGap(ValueError):
    """A common window cannot be established for the entire rotation pool."""


def rank_q005_candidates(
    bars_by_code: Mapping[str, Sequence[OhlcvBar]],
    codes: Sequence[str],
    *,
    benchmark_code: str = Q005_BENCHMARK_CODE,
) -> dict[str, object]:
    """Compute strictly backward-looking 20d return ranking across all candidate ETFs vs 510300."""
    if benchmark_code not in bars_by_code:
        raise RotationDataGap(f"Q005 缺少基准标的 {benchmark_code} 行情，整组等待")
    bench_bars = bars_by_code[benchmark_code]
    if len(bench_bars) < WARMUP_BARS + 1:
        raise RotationDataGap(f"Q005 基准 {benchmark_code} 历史不足 {WARMUP_BARS + 1} 根")
    signal_day = bench_bars[-1].timestamp
    calendar = [signal_day]
    for _ in range(WARMUP_BARS):
        calendar.append(previous_official_session(calendar[-1]))
    calendar.reverse()
    if next_official_session(calendar[-2]) != signal_day:
        raise RotationDataGap(f"Q005 信号日 {signal_day} 不是交易日")
    for code in sorted(set(codes) | {benchmark_code}):
        sample = bars_by_code.get(code, ())[-len(calendar):]
        if [b.timestamp for b in sample] != calendar or any(
            not math.isfinite(b.close) or b.close <= 0 for b in sample
        ):
            raise RotationDataGap(f"Q005 {code} 截至 {signal_day} 的交易日或收盘价不完整，整组等待")
    bench_ret20 = bench_bars[-1].close / bench_bars[-1 - Q005_LOOKBACK_RETURN].close - 1.0

    candidates = sorted(c for c in set(codes) if c != benchmark_code)
    scored: list[dict[str, object]] = []
    for code in candidates:
        bars = bars_by_code[code]
        close_now = bars[-1].close
        close_prev20 = bars[-1 - Q005_LOOKBACK_RETURN].close
        ret20 = close_now / close_prev20 - 1.0
        ma40 = sum(b.close for b in bars[-Q005_MA_WINDOW:]) / float(Q005_MA_WINDOW)
        qualified = (ret20 > 0.0) and (ret20 > bench_ret20) and (close_now > ma40)
        scored.append(
            {
                "code": code,
                "close": close_now,
                "ma40": ma40,
                "ret20": ret20,
                "bench_ret20": bench_ret20,
                "qualified": qualified,
            }
        )

    # Sort descending by 20d return (rounded to 12 decimals to prevent float noise), tie-break by code asc
    qualified_sorted = sorted(
        [s for s in scored if s["qualified"]],
        key=lambda item: (-round(float(item["ret20"]), 12), str(item["code"])),
    )
    selected = [str(item["code"]) for item in qualified_sorted[:Q005_TOP_K]]
    all_ranked = sorted(
        scored,
        key=lambda item: (-round(float(item["ret20"]), 12), str(item["code"])),
    )
    return {
        "signal_day": signal_day,
        "bench_ret20": bench_ret20,
        "selected": selected,
        "ranked": all_ranked,
        "by_code": {str(item["code"]): item for item in all_ranked},
    }


def compute_q005_plans(
    *,
    strategy_id: str,
    codes: Sequence[str],
    states_by_code: Mapping[str, Mapping[str, object]],
    bars_by_code: Mapping[str, Sequence[OhlcvBar]],
    target_day: str,
    decimals_by_code: Mapping[str, int],
    benchmark_code: str = Q005_BENCHMARK_CODE,
) -> dict[str, dict[str, object]]:
    """Generate deterministic cross-slot T+1 pre-placed orders for all 5 codes of Q005."""
    ranking = rank_q005_candidates(bars_by_code, codes, benchmark_code=benchmark_code)
    signal_day = str(ranking["signal_day"])
    rebalance_today = is_week_last_session(signal_day)
    selected = list(ranking["selected"])  # type: ignore[arg-type]
    by_code = ranking["by_code"]
    assert isinstance(by_code, dict)

    plans: dict[str, dict[str, object]] = {}
    for code in sorted(set(codes)):
        bars = bars_by_code[code]
        prev_c = bars[-1].close
        ma20 = sum(b.close for b in bars[-20:]) / 20.0
        ma40 = sum(b.close for b in bars[-40:]) / 40.0
        st = states_by_code[code]
        cash = float(st["cash"])
        core_shares = int(st["core_shares"])
        core_buy_day = str(st.get("core_buy_day", ""))
        qmeta = _extract_q005_meta(st.get("extra_meta", {}))  # type: ignore[arg-type]
        pending_exit = bool(qmeta.get("pending_exit", False))
        orders: list[dict[str, object]] = []

        if code == benchmark_code:
            orders.append(
                {
                    "action": "hold_flat",
                    "shares": 0,
                    "reason": "动量轮动基准对照格(510300始终留现金)",
                }
            )
            macro_label = "Q005:benchmark_cash"
        else:
            info = by_code[code]
            ret20_pct = float(info["ret20"]) * 100.0
            bench_pct = float(info["bench_ret20"]) * 100.0
            if pending_exit and core_shares > 0 and core_buy_day < target_day:
                orders.append(
                    {
                        "action": "open_sell",
                        "shares": core_shares,
                        "priority_retry_exit": True,
                        "reason": "动量轮动未成交退出单次日优先复核退出",
                    }
                )
                macro_label = "Q005:retry_exit"
            elif rebalance_today:
                if code in selected:
                    rank_pos = selected.index(code) + 1
                    if core_shares > 0:
                        orders.append(
                            {
                                "action": "hold_position",
                                "shares": core_shares,
                                "rank": rank_pos,
                                "reason": f"动量周频留榜#{rank_pos}(20日{ret20_pct:+.1f}% vs 300 {bench_pct:+.1f}%)",
                            }
                        )
                        macro_label = f"Q005:rebalance_hold_r{rank_pos}"
                    else:
                        orders.append(
                            {
                                "action": "open_buy",
                                "budget_yuan": round(cash, 2),
                                "shares": opening_buy_shares(cash, prev_c, classify_security(code)),
                                "rank": rank_pos,
                                "reason": f"动量周频入选#{rank_pos}(20日{ret20_pct:+.1f}% vs 300 {bench_pct:+.1f}%)",
                            }
                        )
                        macro_label = f"Q005:rebalance_buy_r{rank_pos}"
                else:
                    if core_shares > 0 and core_buy_day < target_day:
                        orders.append(
                            {
                                "action": "open_sell",
                                "shares": core_shares,
                                "reason": f"动量周频落选退出(20日{ret20_pct:+.1f}% vs 300 {bench_pct:+.1f}%)",
                            }
                        )
                        macro_label = "Q005:rebalance_sell"
                    else:
                        orders.append(
                            {
                                "action": "hold_flat",
                                "shares": 0,
                                "reason": f"动量周频未入选留现金(20日{ret20_pct:+.1f}%)",
                            }
                        )
                        macro_label = "Q005:rebalance_flat"
            else:
                if core_shares > 0:
                    orders.append(
                        {
                            "action": "hold_position",
                            "shares": core_shares,
                            "reason": "非调仓日继续持有",
                        }
                    )
                    macro_label = "Q005:hold"
                else:
                    orders.append(
                        {
                            "action": "hold_flat",
                            "shares": 0,
                            "reason": "非调仓日空仓等待",
                        }
                    )
                    macro_label = "Q005:flat"

        dec = decimals_by_code[code]
        summary_parts: list[str] = []
        for od in orders:
            act = str(od["action"])
            if act == "open_buy":
                summary_parts.append(f"开盘买({od['budget_yuan']:.0f}元·{od['reason']})")
            elif act == "open_sell":
                summary_parts.append(f"开盘卖({od['shares']}份·{od['reason']})")
            else:
                summary_parts.append(str(od["reason"]))

        orders_json = json.dumps(orders, sort_keys=True, ensure_ascii=False)
        plans[code] = {
            "signal_day": signal_day,
            "target_day": target_day,
            "signal_close": prev_c,
            "ma20": round(ma20, 6),
            "ma40": round(ma40, 6),
            "atr_pct": 0.0,
            "macro_shield": False,
            "macro_label": macro_label,
            "etf_flow_ok": False,
            "orders": orders,
            "orders_json": orders_json,
            "summary": "；".join(summary_parts),
            "plan_digest": _plan_digest(signal_day, target_day, strategy_id, code, prev_c, orders_json),
        }
    return plans


def settle_q005_sessions(
    *,
    strategy_id: str,
    codes: Sequence[str],
    states_by_code: Mapping[str, Mapping[str, object]],
    bars_before_by_code: Mapping[str, Sequence[OhlcvBar]],
    target_bars_by_code: Mapping[str, OhlcvBar],
    metas_by_code: Mapping[str, SecurityMeta],
    exec_cfg: ExecutionConfig = ExecutionConfig(strict=True),
    benchmark_code: str = Q005_BENCHMARK_CODE,
    suspended_codes: frozenset[str] = frozenset(),
    recorded_plans: Mapping[str, Mapping[str, object]] | None = None,
) -> dict[str, dict[str, object]]:
    """Settle one session across all 5 Q005 slots: exits execute FIRST, entries respect <=2-slot cap."""
    target_day = next(iter(target_bars_by_code.values())).timestamp
    decimals_by_code = {c: metas_by_code[c].decimals for c in codes}
    plans = compute_q005_plans(
        strategy_id=strategy_id,
        codes=codes,
        states_by_code=states_by_code,
        bars_by_code=bars_before_by_code,
        target_day=target_day,
        decimals_by_code=decimals_by_code,
        benchmark_code=benchmark_code,
    )
    for code, plan in plans.items():
        assert isinstance(plan["orders"], list)
        plan["orders"] = witnessed_orders(
            code, plan["orders"], recorded_plans[code] if recorded_plans is not None else None,
            float(plan["signal_close"]),
        )
    ranking = rank_q005_candidates(bars_before_by_code, codes, benchmark_code=benchmark_code)
    rebalance_today = is_week_last_session(str(ranking["signal_day"]))
    by_code_rank = ranking["by_code"]
    assert isinstance(by_code_rank, dict)

    # Mutable working copies per code
    work: dict[str, dict[str, object]] = {}
    for code in sorted(set(codes)):
        st = states_by_code[code]
        qmeta = _extract_q005_meta(st.get("extra_meta", {}))  # type: ignore[arg-type]
        work[code] = {
            "cash": float(st["cash"]),
            "core_shares": int(st["core_shares"]),
            "core_cost_yuan": float(st.get("core_cost_yuan", 0.0)),
            "core_buy_day": str(st.get("core_buy_day", "")),
            "positive_wins": list(st.get("positive_wins", ())),
            "pending_exit": bool(qmeta.get("pending_exit", False)),
            "rebalance_count": int(qmeta.get("rebalance_count", 0)) + (1 if rebalance_today and code != benchmark_code else 0),
            "position_change_count": int(qmeta.get("position_change_count", 0)),
            "unfilled_events": list(qmeta.get("unfilled_events", [])),
            "fills": [],
            "last_ret20_pct": round(float(by_code_rank[code]["ret20"]) * 100.0, 2) if code in by_code_rank else None,
        }

    # Phase 1: execute ALL open_sell orders first (exits release slots before any entry!)
    for code in sorted(set(codes)):
        orders = plans[code]["orders"]
        assert isinstance(orders, list)
        if not orders or orders[0]["action"] != "open_sell":
            continue
        w = work[code]
        if code in suspended_codes:
            w["pending_exit"] = True
            w["unfilled_events"].append(f"{target_day}:停牌无法退出，顺延次日优先复核")  # type: ignore[union-attr]
            continue
        target_bar = target_bars_by_code[code]
        prev_c = bars_before_by_code[code][-1].close
        meta = metas_by_code[code]
        _lu, lim_dn, _lku, locked_dn = _bar_price_limits(target_bar, prev_c, meta.decimals)
        fp = _try_open_sell(target_bar, meta.decimals, lim_dn, locked_dn, exec_cfg)
        if fp is None:
            w["pending_exit"] = True
            w["unfilled_events"].append(f"{target_day}:退出单跌停未成交，顺延次日优先复核")  # type: ignore[union-attr]
        else:
            qty = int(w["core_shares"])
            amt = qty * fp
            fee = calc_trade_fee(amt, "sell", meta.kind, exec_cfg)
            pnl = amt - fee - float(w["core_cost_yuan"])
            w["cash"] = float(w["cash"]) + amt - fee
            w["core_shares"] = 0
            w["core_cost_yuan"] = 0.0
            w["core_buy_day"] = ""
            w["pending_exit"] = False
            w["position_change_count"] = int(w["position_change_count"]) + 1
            if pnl > 0:
                w["positive_wins"].append(round(pnl, 4))  # type: ignore[union-attr]
            w["fills"].append(  # type: ignore[union-attr]
                {
                    "side": "sell",
                    "shares": qty,
                    "price": fp,
                    "fee": fee,
                    "pnl": round(pnl, 2),
                    "note": str(orders[0]["reason"]),
                }
            )

    # Count occupied slots AFTER exits (strict <= 2-slot cap guard!)
    occupied_slots = sum(1 for c, w in work.items() if c != benchmark_code and int(w["core_shares"]) > 0)

    # Phase 2: execute open_buy orders in rank order (rank 1, then rank 2), never breaching 2-slot cap
    buy_candidates: list[tuple[int, str, dict[str, object]]] = []
    for code in sorted(set(codes)):
        orders = plans[code]["orders"]
        assert isinstance(orders, list)
        if orders and orders[0]["action"] == "open_buy":
            buy_candidates.append((int(orders[0].get("rank", 99)), code, orders[0]))
    buy_candidates.sort(key=lambda item: (item[0], item[1]))

    for _rank, code, od in buy_candidates:
        w = work[code]
        if code in suspended_codes:
            w["unfilled_events"].append(f"{target_day}:停牌无法买入，当日取消等下次调仓")  # type: ignore[union-attr]
            continue
        if occupied_slots >= Q005_TOP_K:
            w["unfilled_events"].append(f"{target_day}:旧仓未释放(已占{occupied_slots}/{Q005_TOP_K}格)，取消新买单等下次调仓")  # type: ignore[union-attr]
            continue
        target_bar = target_bars_by_code[code]
        prev_c = bars_before_by_code[code][-1].close
        meta = metas_by_code[code]
        lim_up, _ld, locked_up, _lkd = _bar_price_limits(target_bar, prev_c, meta.decimals)
        fp = _try_open_buy(target_bar, meta.decimals, lim_up, locked_up, exec_cfg)
        if fp is None:
            w["unfilled_events"].append(f"{target_day}:新买单涨停未成交，当日取消等下次调仓")  # type: ignore[union-attr]
            continue
        qty = int(od["shares"])
        amt = qty * fp
        fee = calc_trade_fee(amt, "buy", meta.kind, exec_cfg)
        if qty <= 0 or amt + fee > float(w["cash"]) + 1e-9:
            w["unfilled_events"].append(f"{target_day}:预挂数量不足一手或现金不足，整单取消")  # type: ignore[union-attr]
            continue
        w["cash"] = float(w["cash"]) - (amt + fee)
        w["core_shares"] = qty
        w["core_cost_yuan"] = amt + fee
        w["core_buy_day"] = target_day
        w["position_change_count"] = int(w["position_change_count"]) + 1
        occupied_slots += 1
        w["fills"].append(  # type: ignore[union-attr]
            {
                "side": "buy",
                "shares": qty,
                "price": fp,
                "fee": fee,
                "pnl": 0.0,
                "note": str(od["reason"]),
            }
        )

    results: dict[str, dict[str, object]] = {}
    for code, w in work.items():
        results[code] = {
            "cash": round(float(w["cash"]), 6),
            "core_shares": int(w["core_shares"]),
            "core_cost_yuan": round(float(w["core_cost_yuan"]), 6),
            "core_buy_day": str(w["core_buy_day"]),
            "positive_wins": tuple(w["positive_wins"]),  # type: ignore[arg-type]
            "fills": list(w["fills"]),  # type: ignore[arg-type]
            "q005_meta": {
                "pending_exit": bool(w["pending_exit"]),
                "rebalance_count": int(w["rebalance_count"]),
                "position_change_count": int(w["position_change_count"]),
                "last_ret20_pct": w["last_ret20_pct"],
                "unfilled_events": list(w["unfilled_events"])[-20:],  # type: ignore[index]
            },
        }
    return results


# =============================================================================
# Strategy-specific completion gates (B3)
# =============================================================================

def evaluate_strategy_completion(
    strategy_id: str,
    *,
    active_days: int,
    ma40_cross_down: int,
    ma40_cross_up: int,
    extra_meta: Mapping[str, object],
    min_days: int = 120,
) -> dict[str, object]:
    """Return independent completion & evidence-sufficiency gate per strategy family (B3)."""
    if strategy_id == "Q004_LEFT_D_BATCH":
        qm = _extract_q004_meta(extra_meta)
        cycles = int(qm.get("completed_cycles", 0))
        crashes = int(qm.get("crash_add_count", 0))
        days_ok = active_days >= min_days
        ev_ok = cycles >= 1 and crashes >= 1
        note = (
            f"已完成{cycles}轮·急跌加仓{crashes}次"
            if ev_ok
            else f"证据不足(已完成{cycles}轮·急跌加仓{crashes}次)"
        )
        return {
            "completed": days_ok and ev_ok,
            "evidence_sufficient": ev_ok,
            "gate_summary": note,
            "metrics": {"completed_cycles": cycles, "crash_add_count": crashes},
        }
    if strategy_id == "Q005_MOMENTUM_ROTATION":
        qm = _extract_q005_meta(extra_meta)
        rebal = int(qm.get("rebalance_count", 0))
        changes = int(qm.get("position_change_count", 0))
        days_ok = active_days >= min_days
        ev_ok = rebal >= 1 and changes >= 1
        note = (
            f"调仓{rebal}次·持仓变化{changes}次"
            if ev_ok
            else f"证据不足(调仓{rebal}次·持仓变化{changes}次)"
        )
        return {
            "completed": days_ok and ev_ok,
            "evidence_sufficient": ev_ok,
            "gate_summary": note,
            "metrics": {"rebalance_count": rebal, "position_change_count": changes},
        }
    # Legacy Q001-Q003 retain original 120-day + MA40 cross down/up completion gate
    ev_ok = ma40_cross_down >= 1 and ma40_cross_up >= 1
    return {
        "completed": active_days >= min_days and ev_ok,
        "evidence_sufficient": ev_ok,
        "gate_summary": f"MA40下穿{ma40_cross_down}/上穿{ma40_cross_up}",
        "metrics": {"ma40_cross_down": ma40_cross_down, "ma40_cross_up": ma40_cross_up},
    }

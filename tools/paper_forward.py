"""Append-only paper forward validation ledger for frozen Guanchao quant rules.

Enforces the frozen protocol recorded in `data/research.sqlite` without modifying
`tools/quant_engine.py` or `tools/splits.py`:
- Primary validation: `Q003_NAIVE_MA40_CAP` v1 (`Naive-MA40-Cap`)
- Shadow observations: `Q001_TREND_CAP_SHIELD` v2 (`Trend-Cap-Shield`) and
  `Q002_TREND_CAP_HUNTER_SHADOW` v2 (`Trend-Cap-Hunter`)

Protocol rules:
1. Verify live `source_sha256` & `protocol_sha256` against `data/research.sqlite` before every action.
2. Zero extra real capital; standardized `10,000.0` paper equity per `(strategy_id, code)` slot.
3. Strict after-close ordering: pre-placed orders for `target_day` are computed exclusively from
   completed bars `<= signal_day` (`bars[-1] == signal_day`) and appended with timestamp + SHA-256.
4. Immutable ledger via `tools.journal.protect()` triggers (no UPDATE / DELETE / key overwrite).
5. Completion gate: `active_days >= 120`, `ma40_cross_down_count >= 1`, `ma40_cross_up_count >= 1`.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Sequence

from etf_monitor.calendar import official_days
from etf_monitor.core import local_now
from etf_monitor.quotes import SecurityMeta, classify_security
from tools.journal import protect
from tools.quant_engine import (
    ASharePolicyContext,
    ExecutionConfig,
    FastMultiSourceFeed,
    STANDARD_BENCHMARK_CASH,
    WARMUP_BARS,
    _bar_price_limits,
    _lagged_etf_flow_confirmed,
    _try_limit_buy,
    _try_limit_sell,
    _try_open_buy,
    _try_open_sell,
    _try_stop_sell,
    calc_trade_fee,
    full_protocol_bundle,
    load_ashare_policy_context,
    load_readonly_history,
    round_tick,
)
from tools.splits import OhlcvBar

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LEDGER_DB = ROOT / "data/paper_forward.sqlite"
DEFAULT_RESEARCH_DB = ROOT / "data/research.sqlite"
DEFAULT_CODES = ("588170", "512480", "515980", "562500", "510300")
MIN_FORWARD_DAYS = 120

FROZEN_RULES: tuple[tuple[str, int, str, str], ...] = (
    ("Q003_NAIVE_MA40_CAP", 1, "primary_paper_forward", "Naive-MA40-Cap"),
    ("Q001_TREND_CAP_SHIELD", 2, "shadow_paper_forward", "Trend-Cap-Shield"),
    ("Q002_TREND_CAP_HUNTER_SHADOW", 2, "shadow_paper_forward", "Trend-Cap-Hunter"),
)


@dataclass(frozen=True)
class StrategyState:
    strategy_id: str
    rule_version: int
    role: str
    code: str
    as_of_day: str
    cash: float
    core_shares: int
    core_cost_yuan: float
    core_buy_day: str
    core_peak: float
    tactical_tranches: tuple[dict, ...]
    used_tiers: tuple[int, ...]
    active_days: int
    exposed_days: int
    peak_equity: float
    max_drawdown_pct: float
    prev_above_ma40: bool | None
    ma40_cross_down_count: int
    ma40_cross_up_count: int
    trade_count: int
    total_fees: float
    positive_wins: tuple[float, ...]

    def total_shares(self) -> int:
        return self.core_shares + sum(int(t["shares"]) for t in self.tactical_tranches)

    def equity_at(self, price: float) -> float:
        return round(self.cash + self.total_shares() * price, 6)

    def to_json(self) -> str:
        return json.dumps(
            {
                "core_cost_yuan": self.core_cost_yuan,
                "core_buy_day": self.core_buy_day,
                "core_peak": self.core_peak,
                "tactical_tranches": list(self.tactical_tranches),
                "used_tiers": list(self.used_tiers),
                "positive_wins": list(self.positive_wins),
            },
            sort_keys=True,
            ensure_ascii=False,
        )


def verify_frozen_protocol(research_db: Path = DEFAULT_RESEARCH_DB) -> dict[str, str]:
    """Fail closed if live `quant_engine.py` / `splits.py` drift from `research.sqlite` frozen rules."""
    if not research_db.is_file():
        raise RuntimeError(f"未找到冻结规则库: {research_db}")
    bundle = full_protocol_bundle()
    live_proto = str(bundle["protocol_sha256"])
    live_src = str(bundle["definition"]["source_sha256"])  # type: ignore[index]

    uri = research_db.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        for rule_id, ver, role, _label in FROZEN_RULES:
            row = db.execute(
                "SELECT definition FROM rules WHERE id=? AND version=?", (rule_id, ver)
            ).fetchone()
            if row is None:
                raise RuntimeError(f"规则库缺失冻结规则 {rule_id} v{ver}")
            defn = json.loads(row[0])
            if defn.get("protocol_sha256") != live_proto or defn.get("source_sha256") != live_src:
                raise RuntimeError(
                    f"冻结哈希漂移: {rule_id} v{ver} "
                    f"(db={str(defn.get('protocol_sha256',''))[:12]} vs live={live_proto[:12]})"
                )
            if defn.get("role") != role:
                raise RuntimeError(f"冻结角色不匹配: {rule_id} v{ver} db={defn.get('role')} vs expected={role}")

    return {"protocol_sha256": live_proto, "source_sha256": live_src}


def next_official_session(after_day: str) -> str:
    """Return the next official A-share trading day strictly after `after_day`."""
    closed = official_days()
    d = date.fromisoformat(after_day)
    for _ in range(30):
        d += timedelta(days=1)
        if d.year not in closed:
            raise RuntimeError(f"交易日历未覆盖年份 {d.year}")
        if d.weekday() < 5 and d not in closed[d.year]:
            return d.isoformat()
    raise RuntimeError(f"无法找到 {after_day} 之后的下一个交易日")


def init_ledger_schema(db: sqlite3.Connection) -> None:
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_runs(
            run_id TEXT PRIMARY KEY,
            started_at TEXT NOT NULL,
            protocol_sha256 TEXT NOT NULL,
            source_sha256 TEXT NOT NULL,
            codes_json TEXT NOT NULL,
            seed_cash REAL NOT NULL,
            min_days INTEGER NOT NULL,
            note TEXT NOT NULL
        )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_states(
            state_key TEXT PRIMARY KEY,
            as_of_day TEXT NOT NULL,
            strategy_id TEXT NOT NULL,
            rule_version INTEGER NOT NULL,
            role TEXT NOT NULL,
            code TEXT NOT NULL,
            cash REAL NOT NULL,
            core_shares INTEGER NOT NULL,
            equity REAL NOT NULL,
            active_days INTEGER NOT NULL,
            exposed_days INTEGER NOT NULL,
            peak_equity REAL NOT NULL,
            max_drawdown_pct REAL NOT NULL,
            prev_above_ma40 INTEGER,
            ma40_cross_down_count INTEGER NOT NULL,
            ma40_cross_up_count INTEGER NOT NULL,
            trade_count INTEGER NOT NULL,
            total_fees REAL NOT NULL,
            extra_json TEXT NOT NULL,
            recorded_at TEXT NOT NULL
        )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_plans(
            plan_key TEXT PRIMARY KEY,
            signal_day TEXT NOT NULL,
            target_day TEXT NOT NULL,
            strategy_id TEXT NOT NULL,
            rule_version INTEGER NOT NULL,
            code TEXT NOT NULL,
            protocol_sha256 TEXT NOT NULL,
            signal_close REAL NOT NULL,
            ma20 REAL NOT NULL,
            ma40 REAL NOT NULL,
            atr_pct REAL NOT NULL,
            macro_shield INTEGER NOT NULL,
            macro_label TEXT NOT NULL,
            etf_flow_ok INTEGER NOT NULL,
            orders_json TEXT NOT NULL,
            summary TEXT NOT NULL,
            plan_digest TEXT NOT NULL,
            created_at TEXT NOT NULL
        )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_settlements(
            settle_key TEXT PRIMARY KEY,
            signal_day TEXT NOT NULL,
            target_day TEXT NOT NULL,
            strategy_id TEXT NOT NULL,
            rule_version INTEGER NOT NULL,
            code TEXT NOT NULL,
            protocol_sha256 TEXT NOT NULL,
            bar_open REAL NOT NULL,
            bar_high REAL NOT NULL,
            bar_low REAL NOT NULL,
            bar_close REAL NOT NULL,
            bar_shares REAL,
            fills_json TEXT NOT NULL,
            fill_count INTEGER NOT NULL,
            day_fees REAL NOT NULL,
            end_equity REAL NOT NULL,
            day_return_pct REAL NOT NULL,
            ma40_cross_event TEXT NOT NULL,
            settled_at TEXT NOT NULL
        )"""
    )
    for tbl, col in (
        ("forward_runs", "run_id"),
        ("forward_states", "state_key"),
        ("forward_plans", "plan_key"),
        ("forward_settlements", "settle_key"),
    ):
        protect(db, tbl, col)


def _compute_indicators(bars: Sequence[OhlcvBar]) -> dict[str, float]:
    """Compute strictly backward-looking indicators from completed `bars` ending at `signal_day`."""
    if len(bars) < WARMUP_BARS + 1:
        raise ValueError(f"至少需要 {WARMUP_BARS + 1} 根已收盘日线，当前仅 {len(bars)} 根")
    prev_closes = [b.close for b in bars[-40:]]
    ma20 = sum(prev_closes[-20:]) / 20.0
    ma40 = sum(prev_closes) / 40.0
    ma20_prev = sum(b.close for b in bars[-21:-1]) / 20.0
    trs = [
        max(
            bars[k].high - bars[k].low,
            abs(bars[k].high - bars[k - 1].close),
            abs(bars[k].low - bars[k - 1].close),
        )
        / (bars[k - 1].close if bars[k - 1].close > 0 else 1.0)
        for k in range(len(bars) - 14, len(bars))
    ]
    atr_pct = max(0.015, min(0.055, sum(trs) / len(trs)))
    ref_high = max(b.high for b in bars[-20:])
    return {
        "prev_c": bars[-1].close,
        "prev_h": bars[-1].high,
        "ma20": ma20,
        "ma40": ma40,
        "ma20_prev": ma20_prev,
        "atr_pct": atr_pct,
        "ref_high": ref_high,
    }


def compute_next_day_plan(
    state: StrategyState,
    bars: Sequence[OhlcvBar],
    target_day: str,
    policy_ctx: ASharePolicyContext,
    decimals: int,
) -> dict[str, object]:
    """Generate deterministic next-session pre-placed orders strictly from `bars <= signal_day`."""
    ind = _compute_indicators(bars)
    prev_c = ind["prev_c"]
    prev_h = ind["prev_h"]
    ma20 = ind["ma20"]
    ma40 = ind["ma40"]
    ma20_prev = ind["ma20_prev"]
    atr_pct = ind["atr_pct"]
    ref_high = ind["ref_high"]

    prior_days = [b.timestamp for b in bars[-11:]]
    pol_ok, broad_ok, macro_label = policy_ctx.evaluate_prior_to(target_day, prior_days)
    macro_shield = pol_ok or broad_ok
    etf_flow_ok = _lagged_etf_flow_confirmed(list(bars), len(bars) - 1)

    orders: list[dict[str, object]] = []
    sid = state.strategy_id

    if sid == "Q003_NAIVE_MA40_CAP":
        core_peak = max(state.core_peak, prev_h) if state.core_shares > 0 else 0.0
        trailing_hit = (
            state.core_shares > 0
            and core_peak > 0
            and prev_c < core_peak * (1.0 - max(0.10, 2.8 * atr_pct))
        )
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.998 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.98 and ma20 < ma20_prev) or trailing_hit
        eq_prev = state.cash + state.core_shares * prev_c
        if trend_broken and state.core_shares > 0 and state.core_buy_day < target_day:
            orders.append({"action": "open_sell", "shares": state.core_shares, "reason": "朴素MA40止盈/破位退出"})
        elif trend_up and state.core_shares == 0:
            orders.append(
                {
                    "action": "open_buy",
                    "budget_yuan": round(min(state.cash - 1.0, eq_prev * 0.38), 2),
                    "reason": "朴素MA40建仓(38%)",
                }
            )
        else:
            orders.append(
                {
                    "action": "hold_position" if state.core_shares > 0 else "hold_flat",
                    "shares": state.core_shares,
                    "reason": "继续持有" if state.core_shares > 0 else "空仓观望(等待MA40上穿)",
                }
            )

    elif sid == "Q001_TREND_CAP_SHIELD":
        core_peak = max(state.core_peak, prev_h) if state.core_shares > 0 else 0.0
        trailing_hit = (
            state.core_shares > 0
            and core_peak > 0
            and prev_c < core_peak * (1.0 - max(0.10, 2.8 * atr_pct))
        )
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.998 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.98 and ma20 < ma20_prev) or trailing_hit
        eq_prev = state.cash + state.total_shares() * prev_c

        if trend_broken and state.core_shares > 0 and state.core_buy_day < target_day:
            orders.append({"action": "open_sell", "shares": state.core_shares, "reason": "底仓止盈/破位退出"})
        for tr in state.tactical_tranches:
            if str(tr["buy_day"]) < target_day:
                stop_p = round_tick(float(tr["buy_price"]) * 0.93, decimals)
                orders.append(
                    {
                        "action": "stop_sell",
                        "tier": int(tr["tier"]),
                        "shares": int(tr["shares"]),
                        "price": stop_p,
                        "reason": f"护盾-7%止损#{int(tr['tier'])+1}",
                    }
                )
        if trend_up and state.core_shares == 0:
            core_pct = 0.42 if macro_shield else 0.35
            orders.append(
                {
                    "action": "open_buy",
                    "budget_yuan": round(min(state.cash - 1.0, eq_prev * core_pct), 2),
                    "reason": f"顺势底仓({int(core_pct*100)}%)",
                }
            )
        stop_floor = round_tick(ref_high * (1.0 - max(0.19, 4.0 * atr_pct)), decimals)
        allow_dip = etf_flow_ok and (prev_c >= ma40 or macro_shield) and prev_c >= stop_floor
        if allow_dip and len(state.tactical_tranches) < 2:
            for t_idx, mult in enumerate((1.8, 2.7)):
                if t_idx in state.used_tiers:
                    continue
                min_dd = 0.065 * (t_idx + 1) if prev_c >= ma40 else (0.095 + 0.045 * t_idx)
                dd = min(0.20, max(min_dd, mult * atr_pct))
                limit_buy = round_tick(ref_high * (1.0 - dd), decimals)
                orders.append(
                    {
                        "action": "limit_buy",
                        "tier": t_idx,
                        "price": limit_buy,
                        "budget_yuan": round(eq_prev * 0.15, 2),
                        "reason": f"护盾低吸#{t_idx+1}",
                    }
                )
                break
        if state.tactical_tranches:
            rebound_pct = max(0.045, 1.7 * atr_pct)
            for tr in state.tactical_tranches:
                if str(tr["buy_day"]) < target_day:
                    target_sell = round_tick(float(tr["buy_price"]) * (1.0 + rebound_pct), decimals)
                    orders.append(
                        {
                            "action": "limit_sell",
                            "tier": int(tr["tier"]),
                            "shares": int(tr["shares"]),
                            "price": target_sell,
                            "reason": f"护盾止盈#{int(tr['tier'])+1}",
                        }
                    )
        if not orders:
            orders.append(
                {
                    "action": "hold_position" if state.total_shares() > 0 else "hold_flat",
                    "shares": state.total_shares(),
                    "reason": "继续持有" if state.total_shares() > 0 else "空仓观望",
                }
            )

    elif sid == "Q002_TREND_CAP_HUNTER_SHADOW":
        max_core_pct = 0.78
        eq_prev = state.cash + state.total_shares() * prev_c
        sim_core = state.core_shares
        sim_cost = state.core_cost_yuan
        sim_peak = state.core_peak
        sim_tranches = [dict(t) for t in state.tactical_tranches]
        sim_used = set(state.used_tiers)
        if prev_c > ma20 and prev_c > ma40 and sim_tranches:
            for tr in list(sim_tranches):
                if str(tr["buy_day"]) < target_day and prev_c > float(tr["buy_price"]):
                    if (sim_core + int(tr["shares"])) * prev_c <= eq_prev * (max_core_pct + 0.06):
                        sim_core += int(tr["shares"])
                        sim_cost += int(tr["shares"]) * float(tr["buy_price"]) + float(tr["buy_fee"])
                        sim_peak = max(sim_peak, prev_h, float(tr["buy_price"]))
                        sim_tranches.remove(tr)
                        sim_used.discard(int(tr["tier"]))
        if sim_core > 0:
            sim_peak = max(sim_peak, prev_h)
        trail_drop = max(0.13, min(0.20, 3.4 * atr_pct))
        trailing_hit = sim_core > 0 and sim_peak > 0 and prev_c < sim_peak * (1.0 - trail_drop)
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.997 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.972 and ma20 < ma20_prev) or trailing_hit

        if sim_core > 0 and state.core_buy_day < target_day:
            avg_c = sim_cost / sim_core
            orders.append(
                {
                    "action": "stop_sell",
                    "shares": sim_core,
                    "price": round_tick(avg_c * 0.88, decimals),
                    "reason": "主仓硬止损保护(-12%)",
                }
            )
            if trend_broken:
                orders.append({"action": "open_sell", "shares": sim_core, "reason": "主仓移动止盈/破位退出"})
        for tr in sim_tranches:
            if str(tr["buy_day"]) < target_day:
                orders.append(
                    {
                        "action": "stop_sell",
                        "tier": int(tr["tier"]),
                        "shares": int(tr["shares"]),
                        "price": round_tick(float(tr["buy_price"]) * 0.925, decimals),
                        "reason": f"伏击仓-7.5%止损#{int(tr['tier'])+1}",
                    }
                )
        target_pct = max_core_pct if macro_shield else max(0.35, max_core_pct - 0.07)
        if trend_up and sim_core * prev_c < eq_prev * (target_pct * 0.70):
            orders.append(
                {
                    "action": "open_buy",
                    "budget_yuan": round(min(state.cash - 1.0, max(0.0, eq_prev * target_pct - sim_core * prev_c)), 2),
                    "reason": f"顺势主仓({int(target_pct*100)}%)",
                }
            )
        stop_floor = round_tick(ref_high * (1.0 - max(0.20, 4.2 * atr_pct)), decimals)
        cur_inv = (sim_core + sum(int(t["shares"]) for t in sim_tranches)) * prev_c
        if etf_flow_ok and (prev_c >= ma40 or macro_shield) and prev_c >= stop_floor and cur_inv < eq_prev * max_core_pct:
            if len(sim_tranches) < 2:
                for t_idx, mult in enumerate((1.6, 2.5)):
                    if t_idx in sim_used:
                        continue
                    min_dd = 0.055 * (t_idx + 1) if prev_c >= ma40 else (0.085 + 0.045 * t_idx)
                    dd = min(0.20, max(min_dd, mult * atr_pct))
                    orders.append(
                        {
                            "action": "limit_buy",
                            "tier": t_idx,
                            "price": round_tick(ref_high * (1.0 - dd), decimals),
                            "budget_yuan": round(min(eq_prev * 0.22, max(0.0, eq_prev * max_core_pct - cur_inv)), 2),
                            "reason": f"托底伏击#{t_idx+1}",
                        }
                    )
                    break
        if not orders:
            orders.append(
                {
                    "action": "hold_position" if state.total_shares() > 0 else "hold_flat",
                    "shares": state.total_shares(),
                    "reason": "继续持有" if state.total_shares() > 0 else "空仓观望",
                }
            )
    else:
        raise ValueError(f"未知冻结策略ID: {sid}")

    summary_parts = []
    for od in orders:
        act = str(od["action"])
        if act == "open_buy":
            summary_parts.append(f"开盘买({od['budget_yuan']:.0f}元·{od['reason']})")
        elif act == "open_sell":
            summary_parts.append(f"开盘卖({od['shares']}份·{od['reason']})")
        elif act == "limit_buy":
            summary_parts.append(f"限价买@{od['price']:.{decimals}f}({od['budget_yuan']:.0f}元·{od['reason']})")
        elif act == "limit_sell":
            summary_parts.append(f"限价卖@{od['price']:.{decimals}f}({od['shares']}份·{od['reason']})")
        elif act == "stop_sell":
            summary_parts.append(f"止损@{od['price']:.{decimals}f}({od['shares']}份·{od['reason']})")
        else:
            summary_parts.append(str(od["reason"]))

    orders_json = json.dumps(orders, sort_keys=True, ensure_ascii=False)
    digest_payload = f"{bars[-1].timestamp}|{target_day}|{sid}|{state.code}|{prev_c:.6f}|{orders_json}"
    return {
        "signal_day": bars[-1].timestamp,
        "target_day": target_day,
        "signal_close": prev_c,
        "ma20": round(ma20, 6),
        "ma40": round(ma40, 6),
        "atr_pct": round(atr_pct, 6),
        "macro_shield": macro_shield,
        "macro_label": macro_label,
        "etf_flow_ok": etf_flow_ok,
        "orders": orders,
        "orders_json": orders_json,
        "summary": "；".join(summary_parts),
        "plan_digest": hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()[:16],
    }


def settle_one_session(
    state: StrategyState,
    bars_before: Sequence[OhlcvBar],
    target_bar: OhlcvBar,
    policy_ctx: ASharePolicyContext,
    meta: SecurityMeta,
    exec_cfg: ExecutionConfig = ExecutionConfig(strict=True),
) -> tuple[StrategyState, list[dict[str, object]], str]:
    """Settle `target_bar` using bit-for-bit identical rules to the frozen `quant_engine.py` backtesters."""
    ind = _compute_indicators(bars_before)
    prev_c = ind["prev_c"]
    prev_h = ind["prev_h"]
    ma20 = ind["ma20"]
    ma40 = ind["ma40"]
    ma20_prev = ind["ma20_prev"]
    atr_pct = ind["atr_pct"]
    ref_high = ind["ref_high"]
    decimals, kind = meta.decimals, meta.kind
    day = target_bar.timestamp
    lim_up, lim_dn, locked_up, locked_dn = _bar_price_limits(target_bar, prev_c, decimals)

    prior_days = [b.timestamp for b in bars_before[-11:]]
    pol_ok, broad_ok, _ = policy_ctx.evaluate_prior_to(day, prior_days)
    macro_shield = pol_ok or broad_ok
    etf_flow_ok = _lagged_etf_flow_confirmed(list(bars_before), len(bars_before) - 1)

    cash = state.cash
    core_shares = state.core_shares
    core_cost_yuan = state.core_cost_yuan
    core_buy_day = state.core_buy_day
    core_peak = state.core_peak
    tranches = [dict(t) for t in state.tactical_tranches]
    used_tiers = set(state.used_tiers)
    wins = list(state.positive_wins)
    fills: list[dict[str, object]] = []
    sid = state.strategy_id

    if sid == "Q003_NAIVE_MA40_CAP":
        if core_shares > 0:
            core_peak = max(core_peak, prev_h)
        trailing_hit = core_shares > 0 and core_peak > 0 and prev_c < core_peak * (1.0 - max(0.10, 2.8 * atr_pct))
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.998 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.98 and ma20 < ma20_prev) or trailing_hit
        eq_prev = cash + core_shares * prev_c

        if trend_broken and core_shares > 0 and core_buy_day < day:
            fp = _try_open_sell(target_bar, decimals, lim_dn, locked_dn, exec_cfg)
            if fp is not None:
                qty = core_shares
                amt = qty * fp
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                pnl = amt - fee - core_cost_yuan
                cash += amt - fee
                core_shares = 0
                core_cost_yuan = 0.0
                core_peak = 0.0
                if pnl > 0:
                    wins.append(round(pnl, 4))
                fills.append({"side": "sell", "shares": qty, "price": fp, "fee": fee, "pnl": round(pnl, 2), "note": "朴素MA40止盈/破位退出"})
        elif trend_up and core_shares == 0:
            fp = _try_open_buy(target_bar, decimals, lim_up, locked_up, exec_cfg)
            if fp is not None and fp > 0:
                lots = int(min(cash - 1.0, eq_prev * 0.38) // (fp * 100.0))
                if lots > 0:
                    qty = lots * 100
                    amt = qty * fp
                    fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                    if amt + fee <= cash:
                        cash -= amt + fee
                        core_shares = qty
                        core_cost_yuan = amt + fee
                        core_buy_day = day
                        core_peak = fp
                        fills.append({"side": "buy", "shares": qty, "price": fp, "fee": fee, "pnl": 0.0, "note": "朴素MA40建仓(38%)"})

    elif sid == "Q001_TREND_CAP_SHIELD":
        if core_shares > 0:
            core_peak = max(core_peak, prev_h)
        trailing_hit = core_shares > 0 and core_peak > 0 and prev_c < core_peak * (1.0 - max(0.10, 2.8 * atr_pct))
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.998 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.98 and ma20 < ma20_prev) or trailing_hit
        eq_prev = cash + (core_shares + sum(int(t["shares"]) for t in tranches)) * prev_c

        exited_today = False
        if trend_broken and core_shares > 0 and core_buy_day < day:
            fp = _try_open_sell(target_bar, decimals, lim_dn, locked_dn, exec_cfg)
            if fp is not None:
                qty = core_shares
                amt = qty * fp
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                pnl = amt - fee - core_cost_yuan
                cash += amt - fee
                core_shares = 0
                core_cost_yuan = 0.0
                core_peak = 0.0
                if pnl > 0:
                    wins.append(round(pnl, 4))
                fills.append({"side": "sell", "shares": qty, "price": fp, "fee": fee, "pnl": round(pnl, 2), "note": "底仓止盈/破位退出"})
                exited_today = True

        for tr in list(tranches):
            if str(tr["buy_day"]) >= day:
                continue
            stop_p = round_tick(float(tr["buy_price"]) * 0.93, decimals)
            fp = _try_stop_sell(target_bar, stop_p, decimals, lim_dn, locked_dn, exec_cfg)
            if fp is not None:
                qty = int(tr["shares"])
                amt = qty * fp
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                pnl = amt - fee - (qty * float(tr["buy_price"]) + float(tr["buy_fee"]))
                cash += amt - fee
                tranches.remove(tr)
                if pnl > 0:
                    wins.append(round(pnl, 4))
                fills.append({"side": "sell", "shares": qty, "price": fp, "fee": fee, "pnl": round(pnl, 2), "note": f"护盾-7%止损#{int(tr['tier'])+1}"})
                exited_today = True

        bought_today = False
        if not exited_today and trend_up and core_shares == 0:
            core_pct = 0.42 if macro_shield else 0.35
            fp = _try_open_buy(target_bar, decimals, lim_up, locked_up, exec_cfg)
            if fp is not None and fp > 0:
                lots = int(min(cash - 1.0, eq_prev * core_pct) // (fp * 100.0))
                if lots > 0:
                    qty = lots * 100
                    amt = qty * fp
                    fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                    if amt + fee <= cash:
                        cash -= amt + fee
                        core_shares = qty
                        core_cost_yuan = amt + fee
                        core_buy_day = day
                        core_peak = fp
                        fills.append({"side": "buy", "shares": qty, "price": fp, "fee": fee, "pnl": 0.0, "note": f"顺势底仓({int(core_pct*100)}%)"})
                        bought_today = True

        stop_floor = round_tick(ref_high * (1.0 - max(0.19, 4.0 * atr_pct)), decimals)
        allow_dip = etf_flow_ok and (prev_c >= ma40 or macro_shield) and prev_c >= stop_floor
        if not exited_today and not bought_today and allow_dip and len(tranches) < 2:
            tranche_budget = eq_prev * 0.15
            for t_idx, mult in enumerate((1.8, 2.7)):
                if t_idx in used_tiers:
                    continue
                min_dd = 0.065 * (t_idx + 1) if prev_c >= ma40 else (0.095 + 0.045 * t_idx)
                dd = min(0.20, max(min_dd, mult * atr_pct))
                limit_buy = round_tick(ref_high * (1.0 - dd), decimals)
                fp = _try_limit_buy(target_bar, limit_buy, decimals, lim_up, locked_up, exec_cfg)
                if fp is not None:
                    lots = int(min(tranche_budget, cash - 1.0) // (fp * 100.0))
                    if lots > 0:
                        qty = lots * 100
                        amt = qty * fp
                        fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                        if amt + fee <= cash:
                            cash -= amt + fee
                            tranches.append({"tier": t_idx, "shares": qty, "buy_price": fp, "buy_fee": fee, "buy_day": day})
                            used_tiers.add(t_idx)
                            fills.append({"side": "buy", "shares": qty, "price": fp, "fee": fee, "pnl": 0.0, "note": f"护盾低吸#{t_idx+1}"})
                            bought_today = True
                    break

        if not exited_today and not bought_today and tranches:
            rebound_pct = max(0.045, 1.7 * atr_pct)
            for tr in [t for t in tranches if str(t["buy_day"]) < day]:
                target_sell = round_tick(float(tr["buy_price"]) * (1.0 + rebound_pct), decimals)
                fp = _try_limit_sell(target_bar, target_sell, decimals, lim_dn, locked_dn, exec_cfg)
                if fp is not None:
                    qty = int(tr["shares"])
                    amt = qty * fp
                    fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                    pnl = amt - fee - (qty * float(tr["buy_price"]) + float(tr["buy_fee"]))
                    cash += amt - fee
                    tranches.remove(tr)
                    used_tiers.discard(int(tr["tier"]))
                    if pnl > 0:
                        wins.append(round(pnl, 4))
                    fills.append({"side": "sell", "shares": qty, "price": fp, "fee": fee, "pnl": round(pnl, 2), "note": f"护盾止盈#{int(tr['tier'])+1}"})
                    break

        if prev_c >= ref_high * 0.985 and not tranches:
            used_tiers.clear()

    elif sid == "Q002_TREND_CAP_HUNTER_SHADOW":
        max_core_pct = 0.78
        eq_prev = cash + (core_shares + sum(int(t["shares"]) for t in tranches)) * prev_c
        if prev_c > ma20 and prev_c > ma40 and tranches:
            for tr in list(tranches):
                if str(tr["buy_day"]) < day and prev_c > float(tr["buy_price"]):
                    if (core_shares + int(tr["shares"])) * prev_c <= eq_prev * (max_core_pct + 0.06):
                        core_shares += int(tr["shares"])
                        core_cost_yuan += int(tr["shares"]) * float(tr["buy_price"]) + float(tr["buy_fee"])
                        if str(tr["buy_day"]) > core_buy_day:
                            core_buy_day = str(tr["buy_day"])
                        core_peak = max(core_peak, prev_h, float(tr["buy_price"]))
                        tranches.remove(tr)
                        used_tiers.discard(int(tr["tier"]))
        if core_shares > 0:
            core_peak = max(core_peak, prev_h)
        trail_drop = max(0.13, min(0.20, 3.4 * atr_pct))
        trailing_hit = core_shares > 0 and core_peak > 0 and prev_c < core_peak * (1.0 - trail_drop)
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.997 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.972 and ma20 < ma20_prev) or trailing_hit

        exited_today = False
        if core_shares > 0 and core_buy_day < day:
            avg_c = core_cost_yuan / core_shares
            core_stop_p = round_tick(avg_c * 0.88, decimals)
            stop_fill = _try_stop_sell(target_bar, core_stop_p, decimals, lim_dn, locked_dn, exec_cfg)
            if stop_fill is not None:
                qty = core_shares
                amt = qty * stop_fill
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                pnl = amt - fee - core_cost_yuan
                cash += amt - fee
                core_shares = 0
                core_cost_yuan = 0.0
                core_peak = 0.0
                if pnl > 0:
                    wins.append(round(pnl, 4))
                fills.append({"side": "sell", "shares": qty, "price": stop_fill, "fee": fee, "pnl": round(pnl, 2), "note": "主仓硬止损保护"})
                exited_today = True
            elif trend_broken:
                open_fill = _try_open_sell(target_bar, decimals, lim_dn, locked_dn, exec_cfg)
                if open_fill is not None:
                    qty = core_shares
                    amt = qty * open_fill
                    fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                    pnl = amt - fee - core_cost_yuan
                    cash += amt - fee
                    core_shares = 0
                    core_cost_yuan = 0.0
                    core_peak = 0.0
                    if pnl > 0:
                        wins.append(round(pnl, 4))
                    fills.append({"side": "sell", "shares": qty, "price": open_fill, "fee": fee, "pnl": round(pnl, 2), "note": "主仓移动止盈/破位退出"})
                    exited_today = True

        for tr in list(tranches):
            if str(tr["buy_day"]) >= day:
                continue
            stop_p = round_tick(float(tr["buy_price"]) * 0.925, decimals)
            fp = _try_stop_sell(target_bar, stop_p, decimals, lim_dn, locked_dn, exec_cfg)
            if fp is not None:
                qty = int(tr["shares"])
                amt = qty * fp
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                pnl = amt - fee - (qty * float(tr["buy_price"]) + float(tr["buy_fee"]))
                cash += amt - fee
                tranches.remove(tr)
                if pnl > 0:
                    wins.append(round(pnl, 4))
                fills.append({"side": "sell", "shares": qty, "price": fp, "fee": fee, "pnl": round(pnl, 2), "note": f"伏击仓-7.5%止损#{int(tr['tier'])+1}"})
                exited_today = True

        bought_today = False
        target_pct = max_core_pct if macro_shield else max(0.35, max_core_pct - 0.07)
        if not exited_today and trend_up and core_shares * prev_c < eq_prev * (target_pct * 0.70):
            add_budget = min(cash - 1.0, max(0.0, eq_prev * target_pct - core_shares * prev_c))
            fp = _try_open_buy(target_bar, decimals, lim_up, locked_up, exec_cfg)
            if fp is not None and fp > 0:
                lots = int(add_budget // (fp * 100.0))
                if lots > 0:
                    qty = lots * 100
                    amt = qty * fp
                    fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                    if amt + fee <= cash:
                        cash -= amt + fee
                        core_shares += qty
                        core_cost_yuan += amt + fee
                        core_buy_day = day
                        core_peak = max(core_peak, fp)
                        fills.append({"side": "buy", "shares": qty, "price": fp, "fee": fee, "pnl": 0.0, "note": f"顺势主仓({int(target_pct*100)}%)"})
                        bought_today = True

        stop_floor = round_tick(ref_high * (1.0 - max(0.20, 4.2 * atr_pct)), decimals)
        cur_inv = (core_shares + sum(int(t["shares"]) for t in tranches)) * prev_c
        if (
            not exited_today
            and not bought_today
            and etf_flow_ok
            and (prev_c >= ma40 or macro_shield)
            and prev_c >= stop_floor
            and cur_inv < eq_prev * max_core_pct
            and len(tranches) < 2
        ):
            tranche_budget = min(eq_prev * 0.22, max(0.0, eq_prev * max_core_pct - cur_inv))
            for t_idx, mult in enumerate((1.6, 2.5)):
                if t_idx in used_tiers:
                    continue
                min_dd = 0.055 * (t_idx + 1) if prev_c >= ma40 else (0.085 + 0.045 * t_idx)
                dd = min(0.20, max(min_dd, mult * atr_pct))
                limit_buy = round_tick(ref_high * (1.0 - dd), decimals)
                fp = _try_limit_buy(target_bar, limit_buy, decimals, lim_up, locked_up, exec_cfg)
                if fp is not None:
                    lots = int(min(tranche_budget, cash - 1.0) // (fp * 100.0))
                    if lots > 0:
                        qty = lots * 100
                        amt = qty * fp
                        fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                        if amt + fee <= cash:
                            cash -= amt + fee
                            tranches.append({"tier": t_idx, "shares": qty, "buy_price": fp, "buy_fee": fee, "buy_day": day})
                            used_tiers.add(t_idx)
                            fills.append({"side": "buy", "shares": qty, "price": fp, "fee": fee, "pnl": 0.0, "note": f"托底伏击#{t_idx+1}"})
                            bought_today = True
                    break

        if not exited_today and not bought_today and tranches and prev_c < ma20:
            rebound_pct = max(0.06, 2.0 * atr_pct)
            for tr in [t for t in tranches if str(t["buy_day"]) < day]:
                target_sell = round_tick(float(tr["buy_price"]) * (1.0 + rebound_pct), decimals)
                fp = _try_limit_sell(target_bar, target_sell, decimals, lim_dn, locked_dn, exec_cfg)
                if fp is not None:
                    qty = int(tr["shares"])
                    amt = qty * fp
                    fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                    pnl = amt - fee - (qty * float(tr["buy_price"]) + float(tr["buy_fee"]))
                    cash += amt - fee
                    tranches.remove(tr)
                    used_tiers.discard(int(tr["tier"]))
                    if pnl > 0:
                        wins.append(round(pnl, 4))
                    fills.append({"side": "sell", "shares": qty, "price": fp, "fee": fee, "pnl": round(pnl, 2), "note": f"弱反抽止盈#{int(tr['tier'])+1}"})
                    break

        if prev_c >= ref_high * 0.985 and not tranches:
            used_tiers.clear()
    else:
        raise ValueError(f"未知冻结策略ID: {sid}")

    # Update MA40 cross tracking strictly on completed `target_bar.close` vs updated MA40
    after_closes = [b.close for b in bars_before[-39:]] + [target_bar.close]
    new_ma40 = sum(after_closes) / len(after_closes)
    now_above = target_bar.close >= new_ma40
    cross_event = ""
    c_down = state.ma40_cross_down_count
    c_up = state.ma40_cross_up_count
    if state.prev_above_ma40 is True and not now_above:
        c_down += 1
        cross_event = "DOWN"
    elif state.prev_above_ma40 is False and now_above:
        c_up += 1
        cross_event = "UP"

    total_shares = core_shares + sum(int(t["shares"]) for t in tranches)
    end_eq = cash + total_shares * target_bar.close
    peak_eq = max(state.peak_equity, end_eq)
    dd_pct = (end_eq / peak_eq - 1.0) * 100.0 if peak_eq > 0 else 0.0
    max_dd = min(state.max_drawdown_pct, dd_pct)
    day_fees = round(sum(float(f["fee"]) for f in fills), 2)

    new_state = StrategyState(
        strategy_id=sid,
        rule_version=state.rule_version,
        role=state.role,
        code=state.code,
        as_of_day=day,
        cash=round(cash, 6),
        core_shares=core_shares,
        core_cost_yuan=round(core_cost_yuan, 6),
        core_buy_day=core_buy_day,
        core_peak=round(core_peak, 6),
        tactical_tranches=tuple(tranches),
        used_tiers=tuple(sorted(used_tiers)),
        active_days=state.active_days + 1,
        exposed_days=state.exposed_days + (1 if total_shares > 0 else 0),
        peak_equity=round(peak_eq, 6),
        max_drawdown_pct=round(max_dd, 4),
        prev_above_ma40=now_above,
        ma40_cross_down_count=c_down,
        ma40_cross_up_count=c_up,
        trade_count=state.trade_count + len(fills),
        total_fees=round(state.total_fees + day_fees, 4),
        positive_wins=tuple(wins),
    )
    return new_state, fills, cross_event


def _load_latest_state(db: sqlite3.Connection, strategy_id: str, code: str) -> StrategyState | None:
    row = db.execute(
        """SELECT as_of_day, rule_version, role, cash, core_shares, equity, active_days, exposed_days,
                  peak_equity, max_drawdown_pct, prev_above_ma40, ma40_cross_down_count, ma40_cross_up_count,
                  trade_count, total_fees, extra_json
           FROM forward_states
           WHERE strategy_id=? AND code=?
           ORDER BY as_of_day DESC LIMIT 1""",
        (strategy_id, code),
    ).fetchone()
    if row is None:
        return None
    extra = json.loads(row[15])
    return StrategyState(
        strategy_id=strategy_id,
        rule_version=int(row[1]),
        role=str(row[2]),
        code=code,
        as_of_day=str(row[0]),
        cash=float(row[3]),
        core_shares=int(row[4]),
        core_cost_yuan=float(extra["core_cost_yuan"]),
        core_buy_day=str(extra["core_buy_day"]),
        core_peak=float(extra["core_peak"]),
        tactical_tranches=tuple(extra["tactical_tranches"]),
        used_tiers=tuple(int(x) for x in extra["used_tiers"]),
        active_days=int(row[6]),
        exposed_days=int(row[7]),
        peak_equity=float(row[8]),
        max_drawdown_pct=float(row[9]),
        prev_above_ma40=(None if row[10] is None else bool(row[10])),
        ma40_cross_down_count=int(row[11]),
        ma40_cross_up_count=int(row[12]),
        trade_count=int(row[13]),
        total_fees=float(row[14]),
        positive_wins=tuple(float(x) for x in extra.get("positive_wins", ())),
    )


def _insert_state(db: sqlite3.Connection, st: StrategyState, close_price: float, stamp: str) -> None:
    key = f"{st.as_of_day}:{st.strategy_id}:{st.code}"
    db.execute(
        """INSERT INTO forward_states(
            state_key, as_of_day, strategy_id, rule_version, role, code, cash, core_shares, equity,
            active_days, exposed_days, peak_equity, max_drawdown_pct, prev_above_ma40,
            ma40_cross_down_count, ma40_cross_up_count, trade_count, total_fees, extra_json, recorded_at
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            key,
            st.as_of_day,
            st.strategy_id,
            st.rule_version,
            st.role,
            st.code,
            st.cash,
            st.core_shares,
            st.equity_at(close_price),
            st.active_days,
            st.exposed_days,
            st.peak_equity,
            st.max_drawdown_pct,
            None if st.prev_above_ma40 is None else int(st.prev_above_ma40),
            st.ma40_cross_down_count,
            st.ma40_cross_up_count,
            st.trade_count,
            st.total_fees,
            st.to_json(),
            stamp,
        ),
    )


def _insert_plan(
    db: sqlite3.Connection,
    plan: dict[str, object],
    strategy_id: str,
    rule_version: int,
    code: str,
    protocol_sha: str,
    stamp: str,
) -> bool:
    key = f"{plan['target_day']}:{strategy_id}:{code}"
    if db.execute("SELECT 1 FROM forward_plans WHERE plan_key=?", (key,)).fetchone():
        return False
    db.execute(
        """INSERT INTO forward_plans(
            plan_key, signal_day, target_day, strategy_id, rule_version, code, protocol_sha256,
            signal_close, ma20, ma40, atr_pct, macro_shield, macro_label, etf_flow_ok,
            orders_json, summary, plan_digest, created_at
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            key,
            plan["signal_day"],
            plan["target_day"],
            strategy_id,
            rule_version,
            code,
            protocol_sha,
            plan["signal_close"],
            plan["ma20"],
            plan["ma40"],
            plan["atr_pct"],
            int(bool(plan["macro_shield"])),
            plan["macro_label"],
            int(bool(plan["etf_flow_ok"])),
            plan["orders_json"],
            plan["summary"],
            plan["plan_digest"],
            stamp,
        ),
    )
    return True


def _load_bars_for_codes(codes: Sequence[str], *, through_day: str | None = None, fetch: bool = True) -> dict[str, list[OhlcvBar]]:
    out: dict[str, list[OhlcvBar]] = {}
    if fetch:
        with FastMultiSourceFeed() as feed:
            for code in codes:
                bars, _ = load_readonly_history(code, supplement_feed=feed, through_day=through_day)
                out[code] = bars
    else:
        for code in codes:
            bars, _ = load_readonly_history(code, through_day=through_day)
            out[code] = bars
    return out


def cmd_init(
    ledger_db: Path,
    research_db: Path,
    codes: Sequence[str],
    *,
    through_day: str | None = None,
    fetch: bool = True,
    now: datetime | None = None,
) -> int:
    hashes = verify_frozen_protocol(research_db)
    stamp = (now or local_now()).isoformat(timespec="seconds")
    bars_map = _load_bars_for_codes(codes, through_day=through_day, fetch=fetch)
    policy_ctx = load_ashare_policy_context()

    with closing(sqlite3.connect(ledger_db)) as db, db:
        init_ledger_schema(db)
        if db.execute("SELECT COUNT(*) FROM forward_runs").fetchone()[0] == 0:
            db.execute(
                "INSERT INTO forward_runs VALUES(?,?,?,?,?,?,?,?)",
                (
                    f"pf-{stamp[:19].replace(':', '')}",
                    stamp,
                    hashes["protocol_sha256"],
                    hashes["source_sha256"],
                    json.dumps(list(codes)),
                    STANDARD_BENCHMARK_CASH,
                    MIN_FORWARD_DAYS,
                    "实盘零额外资金纸面前瞻：Q003主验证 + Q001/Q002影子观察",
                ),
            )
        for code in codes:
            bars = bars_map[code]
            last_bar = bars[-1]
            ma40 = sum(b.close for b in bars[-40:]) / 40.0
            meta = classify_security(code)
            target_day = next_official_session(last_bar.timestamp)
            for sid, ver, role, _label in FROZEN_RULES:
                st = _load_latest_state(db, sid, code)
                if st is None:
                    st = StrategyState(
                        strategy_id=sid,
                        rule_version=ver,
                        role=role,
                        code=code,
                        as_of_day=last_bar.timestamp,
                        cash=STANDARD_BENCHMARK_CASH,
                        core_shares=0,
                        core_cost_yuan=0.0,
                        core_buy_day="",
                        core_peak=0.0,
                        tactical_tranches=(),
                        used_tiers=(),
                        active_days=0,
                        exposed_days=0,
                        peak_equity=STANDARD_BENCHMARK_CASH,
                        max_drawdown_pct=0.0,
                        prev_above_ma40=(last_bar.close >= ma40),
                        ma40_cross_down_count=0,
                        ma40_cross_up_count=0,
                        trade_count=0,
                        total_fees=0.0,
                        positive_wins=(),
                    )
                    _insert_state(db, st, last_bar.close, stamp)
                plan = compute_next_day_plan(st, bars, target_day, policy_ctx, meta.decimals)
                _insert_plan(db, plan, sid, ver, code, hashes["protocol_sha256"], stamp)

    print(render_status(ledger_db, research_db, codes))
    return 0


def cmd_settle(
    ledger_db: Path,
    research_db: Path,
    codes: Sequence[str],
    *,
    through_day: str | None = None,
    fetch: bool = True,
    now: datetime | None = None,
) -> int:
    hashes = verify_frozen_protocol(research_db)
    stamp = (now or local_now()).isoformat(timespec="seconds")
    bars_map = _load_bars_for_codes(codes, through_day=through_day, fetch=fetch)
    policy_ctx = load_ashare_policy_context()
    settled_cnt = 0

    with closing(sqlite3.connect(ledger_db)) as db, db:
        init_ledger_schema(db)
        pending = db.execute(
            """SELECT p.plan_key, p.signal_day, p.target_day, p.strategy_id, p.rule_version, p.code
               FROM forward_plans p
               LEFT JOIN forward_settlements s ON s.settle_key = p.plan_key
               WHERE s.settle_key IS NULL
               ORDER BY p.target_day ASC, p.code ASC, p.strategy_id ASC"""
        ).fetchall()
        for plan_key, signal_day, target_day, sid, ver, code in pending:
            bars = bars_map.get(code)
            if not bars:
                continue
            day_idx = {b.timestamp: i for i, b in enumerate(bars)}
            if target_day not in day_idx:
                continue
            t_idx = day_idx[target_day]
            bars_before = bars[:t_idx]
            if not bars_before or bars_before[-1].timestamp != signal_day:
                raise RuntimeError(f"{code} {signal_day}->{target_day} 交易日序列不连续，拒绝结算")
            st = _load_latest_state(db, sid, code)
            if st is None or st.as_of_day != signal_day:
                continue
            meta = classify_security(code)
            prev_eq = st.equity_at(bars_before[-1].close)
            new_st, fills, cross_event = settle_one_session(st, bars_before, bars[t_idx], policy_ctx, meta)
            new_eq = new_st.equity_at(bars[t_idx].close)
            day_ret = round((new_eq / prev_eq - 1.0) * 100.0, 2) if prev_eq > 0 else 0.0
            day_fees = round(sum(float(f["fee"]) for f in fills), 2)

            _insert_state(db, new_st, bars[t_idx].close, stamp)
            db.execute(
                """INSERT INTO forward_settlements(
                    settle_key, signal_day, target_day, strategy_id, rule_version, code, protocol_sha256,
                    bar_open, bar_high, bar_low, bar_close, bar_shares,
                    fills_json, fill_count, day_fees, end_equity, day_return_pct, ma40_cross_event, settled_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    plan_key,
                    signal_day,
                    target_day,
                    sid,
                    int(ver),
                    code,
                    hashes["protocol_sha256"],
                    bars[t_idx].open,
                    bars[t_idx].high,
                    bars[t_idx].low,
                    bars[t_idx].close,
                    bars[t_idx].shares,
                    json.dumps(fills, ensure_ascii=False),
                    len(fills),
                    day_fees,
                    round(new_eq, 2),
                    day_ret,
                    cross_event,
                    stamp,
                ),
            )
            settled_cnt += 1

    print(f"本次结算完成: {settled_cnt} 条")
    return settled_cnt


def cmd_plan(
    ledger_db: Path,
    research_db: Path,
    codes: Sequence[str],
    *,
    through_day: str | None = None,
    fetch: bool = True,
    now: datetime | None = None,
) -> int:
    hashes = verify_frozen_protocol(research_db)
    stamp = (now or local_now()).isoformat(timespec="seconds")
    bars_map = _load_bars_for_codes(codes, through_day=through_day, fetch=fetch)
    policy_ctx = load_ashare_policy_context()
    added = 0

    with closing(sqlite3.connect(ledger_db)) as db, db:
        init_ledger_schema(db)
        for code in codes:
            bars = bars_map[code]
            last_day = bars[-1].timestamp
            target_day = next_official_session(last_day)
            meta = classify_security(code)
            for sid, ver, _role, _label in FROZEN_RULES:
                st = _load_latest_state(db, sid, code)
                if st is None:
                    raise RuntimeError(f"缺少初始状态: {sid} {code}，请先运行 init")
                if st.as_of_day != last_day:
                    continue
                plan = compute_next_day_plan(st, bars, target_day, policy_ctx, meta.decimals)
                if _insert_plan(db, plan, sid, ver, code, hashes["protocol_sha256"], stamp):
                    added += 1

    print(f"本次新增次日预挂单: {added} 条")
    return added


def render_status(ledger_db: Path, research_db: Path, codes: Sequence[str]) -> str:
    hashes = verify_frozen_protocol(research_db)
    role_map = {sid: (label, "主验证" if role == "primary_paper_forward" else "影子") for sid, _v, role, label in FROZEN_RULES}
    lines: list[str] = []
    lines.append(f"# 观潮纸面前瞻台账状态 · {local_now().strftime('%Y-%m-%d %H:%M:%S')}")
    lines.append(f"- 冻结协议：`{hashes['protocol_sha256'][:16]}…`｜源码：`{hashes['source_sha256'][:16]}…`（**实盘零额外资金**）")
    lines.append(f"- 台账库：`{ledger_db}`｜完结门槛：`>= {MIN_FORWARD_DAYS}` 个交易日 且 经历 `>= 1` 次 MA40 下穿与 `>= 1` 次 MA40 上穿")
    lines.append("")

    with closing(sqlite3.connect(ledger_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        lines.append("## 1. 各标的与策略纸面净值及 MA40 穿越进度")
        lines.append("| 标的 | 策略 (定位) | 最新日 | 权益(元) | 累计收益 | 最大回撤 | 成交/费用 | 前瞻天数 | MA40 下穿/上穿 | 达标 |")
        lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|---|")
        for code in codes:
            for sid, _ver, _role, _label in FROZEN_RULES:
                st = _load_latest_state(db, sid, code)
                if st is None:
                    continue
                eq_row = db.execute(
                    "SELECT equity FROM forward_states WHERE strategy_id=? AND code=? ORDER BY as_of_day DESC LIMIT 1",
                    (sid, code),
                ).fetchone()
                eq = float(eq_row[0]) if eq_row else STANDARD_BENCHMARK_CASH
                ret_pct = (eq / STANDARD_BENCHMARK_CASH - 1.0) * 100.0
                label, role_cn = role_map[sid]
                done = st.active_days >= MIN_FORWARD_DAYS and st.ma40_cross_down_count >= 1 and st.ma40_cross_up_count >= 1
                lines.append(
                    f"| {code} | {label} ({role_cn}) | {st.as_of_day} | {eq:,.2f} | {ret_pct:+.2f}% | "
                    f"{st.max_drawdown_pct:.2f}% | {st.trade_count}/{st.total_fees:.2f} | "
                    f"{st.active_days}/{MIN_FORWARD_DAYS} | {st.ma40_cross_down_count}/{st.ma40_cross_up_count} | "
                    f"{'已达标' if done else '进行中'} |"
                )

        pending = db.execute(
            """SELECT p.signal_day, p.target_day, p.code, p.strategy_id, p.signal_close, p.ma40, p.summary, p.plan_digest
               FROM forward_plans p
               LEFT JOIN forward_settlements s ON s.settle_key = p.plan_key
               WHERE s.settle_key IS NULL
               ORDER BY p.target_day ASC, p.code ASC, p.strategy_id DESC"""
        ).fetchall()
        lines.append("")
        lines.append(f"## 2. 待结算的「次日预挂单」（共 {len(pending)} 条）")
        if not pending:
            lines.append("- 当前无待结算挂单")
        else:
            lines.append("| 信号日 | 目标交易日 | 标的 | 策略 | 信号收盘/MA40 | 预挂单指令 | 摘要哈希 |")
            lines.append("|---|---|---|---|---:|---|---|")
            for sig_d, tgt_d, code, sid, sig_c, ma40, summary, digest in pending:
                label, role_cn = role_map.get(sid, (sid, ""))
                dec = classify_security(code).decimals
                lines.append(
                    f"| {sig_d} | **{tgt_d}** | {code} | {label}({role_cn}) | "
                    f"{sig_c:.{dec}f} / {ma40:.{dec}f} | {summary} | `{digest}` |"
                )

        recent = db.execute(
            """SELECT target_day, code, strategy_id, bar_close, fill_count, day_return_pct, end_equity, ma40_cross_event
               FROM forward_settlements
               ORDER BY target_day DESC, code ASC, strategy_id DESC
               LIMIT 15"""
        ).fetchall()
        if recent:
            lines.append("")
            lines.append("## 3. 最近纸面结算记录")
            lines.append("| 交易日 | 标的 | 策略 | 收盘 | 成交笔数 | 当日收益 | 期末权益 | MA40穿越 |")
            lines.append("|---|---|---|---:|---:|---:|---:|---|")
            for td, code, sid, bc, fc, dr, eq, ce in recent:
                label, _ = role_map.get(sid, (sid, ""))
                dec = classify_security(code).decimals
                lines.append(
                    f"| {td} | {code} | {label} | {bc:.{dec}f} | {fc} | {dr:+.2f}% | {eq:,.2f} | {ce or '—'} |"
                )

    return "\n".join(lines) + "\n"


def export_status_json(
    ledger_db: Path,
    research_db: Path,
    codes: Sequence[str],
    *,
    run_state: str = "ok",
    error_note: str = "",
) -> dict[str, object]:
    """Export sanitized, standardized (10,000 yuan) read-only status JSON for dashboard observability."""
    hashes = verify_frozen_protocol(research_db)
    role_map = {
        sid: (label, "primary" if role == "primary_paper_forward" else "shadow")
        for sid, _v, role, label in FROZEN_RULES
    }
    slots: list[dict[str, object]] = []
    pending_orders: list[dict[str, object]] = []
    recent_settlements: list[dict[str, object]] = []

    with closing(sqlite3.connect(ledger_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        for code in codes:
            for sid, ver, _role, _label in FROZEN_RULES:
                st = _load_latest_state(db, sid, code)
                if st is None:
                    continue
                eq_row = db.execute(
                    "SELECT equity FROM forward_states WHERE strategy_id=? AND code=? ORDER BY as_of_day DESC LIMIT 1",
                    (sid, code),
                ).fetchone()
                eq = float(eq_row[0]) if eq_row else STANDARD_BENCHMARK_CASH
                label, role_key = role_map[sid]
                done = (
                    st.active_days >= MIN_FORWARD_DAYS
                    and st.ma40_cross_down_count >= 1
                    and st.ma40_cross_up_count >= 1
                )
                slots.append(
                    {
                        "code": code,
                        "strategy_id": sid,
                        "strategy": label,
                        "version": ver,
                        "role": role_key,
                        "as_of_day": st.as_of_day,
                        "equity": round(eq, 2),
                        "return_pct": round((eq / STANDARD_BENCHMARK_CASH - 1.0) * 100.0, 2),
                        "max_drawdown_pct": round(st.max_drawdown_pct, 2),
                        "trade_count": st.trade_count,
                        "total_fees": round(st.total_fees, 2),
                        "active_days": st.active_days,
                        "ma40_cross_down": st.ma40_cross_down_count,
                        "ma40_cross_up": st.ma40_cross_up_count,
                        "above_ma40": st.prev_above_ma40,
                        "completed": done,
                    }
                )

        pending = db.execute(
            """SELECT p.signal_day, p.target_day, p.code, p.strategy_id, p.signal_close, p.ma40, p.summary, p.plan_digest, p.orders_json
               FROM forward_plans p
               LEFT JOIN forward_settlements s ON s.settle_key = p.plan_key
               WHERE s.settle_key IS NULL
               ORDER BY p.target_day ASC, p.code ASC, p.strategy_id DESC"""
        ).fetchall()
        for sig_d, tgt_d, code, sid, sig_c, ma40, summary, digest, orders_json in pending:
            label, role_key = role_map.get(sid, (sid, "shadow"))
            dec = classify_security(code).decimals
            parsed_orders = json.loads(orders_json) if orders_json else []
            has_trade = any(o.get("action") in ("open_buy", "open_sell", "limit_buy", "limit_sell", "stop_sell") for o in parsed_orders)
            pending_orders.append(
                {
                    "signal_day": sig_d,
                    "target_day": tgt_d,
                    "code": code,
                    "strategy_id": sid,
                    "strategy": label,
                    "role": role_key,
                    "signal_close": round(float(sig_c), dec),
                    "ma40": round(float(ma40), dec),
                    "summary": summary,
                    "digest": digest,
                    "has_trade": has_trade,
                }
            )

        recent = db.execute(
            """SELECT target_day, code, strategy_id, bar_close, fill_count, day_return_pct, end_equity, ma40_cross_event
               FROM forward_settlements
               ORDER BY target_day DESC, code ASC, strategy_id DESC
               LIMIT 15"""
        ).fetchall()
        for td, code, sid, bc, fc, dr, eq, ce in recent:
            label, _ = role_map.get(sid, (sid, "shadow"))
            dec = classify_security(code).decimals
            recent_settlements.append(
                {
                    "target_day": td,
                    "code": code,
                    "strategy": label,
                    "close": round(float(bc), dec),
                    "fills": int(fc),
                    "day_return_pct": round(float(dr), 2),
                    "end_equity": round(float(eq), 2),
                    "ma40_cross": ce or "",
                }
            )

    return {
        "generated_at": local_now().isoformat(timespec="seconds"),
        "state": run_state,
        "error": error_note,
        "protocol_sha256": hashes["protocol_sha256"][:16],
        "source_sha256": hashes["source_sha256"][:16],
        "seed_cash": STANDARD_BENCHMARK_CASH,
        "min_days": MIN_FORWARD_DAYS,
        "zero_real_capital": True,
        "slots": slots,
        "pending_orders": pending_orders,
        "recent_settlements": recent_settlements,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="观潮纸面前瞻验证台账（只追加、零实盘资金）")
    parser.add_argument("command", choices=("init", "plan", "settle", "daily", "status", "export-json"))
    parser.add_argument("--ledger", type=Path, default=DEFAULT_LEDGER_DB)
    parser.add_argument("--research", type=Path, default=DEFAULT_RESEARCH_DB)
    parser.add_argument("--json-out", type=Path, default=None, help="export-json 输出路径")
    parser.add_argument("--codes", default=",".join(DEFAULT_CODES))
    parser.add_argument("--through-day", default=None)
    parser.add_argument("--no-fetch", action="store_true", help="仅读本地 history.sqlite，不联网补采")
    args = parser.parse_args(argv)

    codes = [c.strip() for c in args.codes.split(",") if c.strip()]
    fetch = not args.no_fetch

    if args.command == "init":
        return cmd_init(args.ledger, args.research, codes, through_day=args.through_day, fetch=fetch)
    if args.command == "settle":
        cmd_settle(args.ledger, args.research, codes, through_day=args.through_day, fetch=fetch)
        print(render_status(args.ledger, args.research, codes))
        return 0
    if args.command == "plan":
        cmd_plan(args.ledger, args.research, codes, through_day=args.through_day, fetch=fetch)
        print(render_status(args.ledger, args.research, codes))
        return 0
    if args.command == "daily":
        cmd_settle(args.ledger, args.research, codes, through_day=args.through_day, fetch=fetch)
        cmd_plan(args.ledger, args.research, codes, through_day=args.through_day, fetch=fetch)
        print(render_status(args.ledger, args.research, codes))
        return 0
    if args.command == "export-json":
        payload = json.dumps(
            export_status_json(args.ledger, args.research, codes),
            ensure_ascii=False,
            indent=2,
        )
        if args.json_out:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(payload + "\n", encoding="utf-8")
        else:
            print(payload)
        return 0
    print(render_status(args.ledger, args.research, codes))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

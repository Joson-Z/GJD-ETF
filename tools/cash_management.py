"""Independent offline Idle Cash Management evaluation module.

Evaluates idle cash availability and strictly decoupled cash-sweep overlays
(1-day exchange reverse repo and causal T+0 money market ETF) on top of
untouched, 0%-interest strategy baselines (Q001-Q006).

Methodological boundaries:
- Strictly offline and read-only on all replay inputs.
- Original strategy baselines, fills, shares, and order budgets remain 100%
  immutable (0% cash interest, zero feedback loop into strategy trades).
- Because local ``history.sqlite`` contains neither historical GC001/R-001
  repo rates nor 511880/511990 daily NAV/price series, all sweep outputs are
  **mechanism and rate-sensitivity simulations**, NOT live historical rate
  backtests.
- Model B (``money_etf_t0_causal``) enforces strict causal cash sequencing
  (P1-03): required cash + fee reserve for day-T opening buys MUST already be
  free cash BEFORE day-T open via an ex-ante working cash buffer. Never use
  intraday MMF liquidation. Accrued vs settled end-of-period interest is
  reported separately for both Model A and Model B.
"""
from __future__ import annotations

import argparse
import copy
import csv
import hashlib
import json
import math
import statistics
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

from etf_monitor.calendar import CalendarUnavailable, official_days
from tools import paper_forward_leaderboard as board

EXPECTED_REPLAY_1Y_SHA256 = "ca14efcb973447b0498ac823999070dc0ef7b56d467191ed58e0908caad12422"

DEFAULT_CODES: tuple[str, ...] = ("588170", "512480", "515980", "562500", "510300")
STRATEGY_ORDER: tuple[str, ...] = (
    "Q003_NAIVE_MA40_CAP",
    "Q001_TREND_CAP_SHIELD",
    "Q002_TREND_CAP_HUNTER_SHADOW",
    "Q004_LEFT_D_BATCH",
    "Q005_MOMENTUM_ROTATION",
    "Q006_COMBINED_V1",
)

# Ex-ante frozen-rule working cash buffers (RMB) for strict 15:00-close causal MMF
# operation when T-1 plan logs are absent (zero peeking at future fills):
# - Q003 (5 slots * 38% ~ 19k) -> 20,000
# - Q001 (5 slots * 42% ~ 21k, post-day0 max <= 13k) -> 20,000
# - Q002 (multi-slot 78% opening cap) -> 25,000
# - Q004 (0 open buys; 5 slots * 20% left-side dip limit = 10k) -> 10,000
# - Q005 (2 full slots * ~10k-12.5k weekly rotation) -> 25,000
# - Q006 (hard 20k portfolio open-cost cap) -> 20,000
DEFAULT_WORKING_CASH_BUFFERS: dict[str, float] = {
    "Q003_NAIVE_MA40_CAP": 20000.0,
    "Q001_TREND_CAP_SHIELD": 20000.0,
    "Q002_TREND_CAP_HUNTER_SHADOW": 25000.0,
    "Q004_LEFT_D_BATCH": 10000.0,
    "Q005_MOMENTUM_ROTATION": 25000.0,
    "Q006_COMBINED_V1": 20000.0,
}

# Unified SSE GC001 (204001) & SZSE R-001 (131810) rules since May 2022.
REPO_LOT_YUAN = 1000.0
REPO_FEE_RATE_1D = 0.00001  # 0.001% per trade (1 yuan per 100,000 yuan)
REPO_DAY_COUNT = 365.0
REPO_RATE_GRID: tuple[float, ...] = (0.012, 0.015, 0.018, 0.022)

# Typical SSE T+0 money market ETFs (e.g. 511880 / 511990: ~100 RMB/share, 100 shares = ~10,000 RMB/lot).
MONEY_ETF_LOT_YUAN_10K = 10000.0
MONEY_ETF_LOT_YUAN_100 = 100.0
MONEY_ETF_DAY_COUNT = 365.0
MONEY_ETF_RATE_GRID: tuple[float, ...] = (0.012, 0.015, 0.018)
MONEY_ETF_SPREAD_GRID_BPS: tuple[float, ...] = (1.0, 2.0)

DEFAULT_OPEN_GAP_BUFFER_PCT = 0.05  # 5% gap-up buffer on T-1 planned open_buy budgets
DEFAULT_ETF_FEE_RESERVE_RATE = 0.0002  # 2 bps upfront ETF buy commission safety reserve

SIMULATION_DISCLAIMER = (
    "本模块为离线现金管理机制与利率敏感性模拟（sensitivity/mechanism simulation），"
    "并非历史真实逆回购利率或货币ETF真实盘口回测（本地快照未收录GC001/R-001分时利率与"
    "511880/511990净值及折溢价序列）。原策略0%计息基线完全未改动，现金收益作为严格解耦"
    "的叠加层单独核算，不回流策略交易本金。Model B 主口径采用严格因果现金时序"
    "（money_etf_t0_causal），收盘计划预留、盘中赎回及14:50逆回购仅作事后对照。"
)


@dataclass(frozen=True)
class RepoConfig:
    """Configuration for Model A: 1-day exchange reverse repo (GC001 / R-001)."""

    annual_rate: float
    lot_yuan: float = REPO_LOT_YUAN
    fee_rate: float = REPO_FEE_RATE_1D
    day_count: float = REPO_DAY_COUNT
    pooling_mode: str = "account_pooled"  # "account_pooled" | "per_slot_isolated"
    sweep_timing: str = "post_close_1500_1530"  # "post_close_1500_1530" | "pre_close_1450" | "withdrawable_only"
    skip_buy_days: bool = False
    label: str = ""

    def __post_init__(self) -> None:
        if self.annual_rate < 0:
            raise ValueError("annual_rate must be non-negative")
        if self.lot_yuan <= 0:
            raise ValueError("lot_yuan must be positive")
        if self.fee_rate < 0:
            raise ValueError("fee_rate must be non-negative")
        if self.day_count <= 0:
            raise ValueError("day_count must be positive")
        if self.pooling_mode not in ("account_pooled", "per_slot_isolated"):
            raise ValueError(f"Unsupported pooling_mode: {self.pooling_mode}")
        if self.sweep_timing not in ("post_close_1500_1530", "pre_close_1450", "withdrawable_only"):
            raise ValueError(f"Unsupported sweep_timing: {self.sweep_timing}")


@dataclass(frozen=True)
class MoneyEtfConfig:
    """Configuration for Model B: T+0 on-exchange money market ETF (511880 / 511990 style).

    Funding modes:
    - ``"working_cash_buffer"`` (causal, default): permanently holds ``working_cash_buffer_yuan``
      in free broker cash (rebalanced after opening buys and before limit orders),
      requiring zero T-1 plan logs and zero 14:55 pre-close signal estimation.
    - ``"t1_plan_prefund"`` (diagnostic only, requires T-1 closing plans): reads T-1 planned buy
      orders (``signal_day == T-1``) and redeems MMF on T-1 before 15:00 close with
      ``open_gap_buffer_pct`` + ``etf_fee_reserve_rate`` + upfront MMF friction reservation
      so day-T opening buys are 100% funded BEFORE day-T open. Fails closed if plans absent.
    - ``"naive_intraday_upper_bound"`` (NON-CAUSAL diagnostic only): reproduces the round-1
      retroactive same-day redemption behavior to report exact pre-open cash shortfalls and
      before/after remediation diffs.
    """

    annual_rate: float
    lot_yuan: float = MONEY_ETF_LOT_YUAN_10K
    spread_bps_per_switch: float = 1.0  # Explicit one-way entry/exit spread friction in bps
    commission_rate: float = 0.0  # Configurable broker commission rate (0 for most A-share MMF ETFs)
    min_hold_days: int = 5  # Causal anti-churn cooldown (trading days) & early-exit threshold
    day_count: float = MONEY_ETF_DAY_COUNT
    pooling_mode: str = "account_pooled"  # "account_pooled" | "per_slot_isolated"
    funding_mode: str = "working_cash_buffer"  # "working_cash_buffer" | "t1_plan_prefund" | "naive_intraday_upper_bound"
    working_cash_buffer_yuan: float = 0.0
    open_gap_buffer_pct: float = DEFAULT_OPEN_GAP_BUFFER_PCT
    etf_fee_reserve_rate: float = DEFAULT_ETF_FEE_RESERVE_RATE
    allow_intraday_t0_for_limits: bool = False
    intraday_t0_liquidity_ok: bool = True
    label: str = ""

    def __post_init__(self) -> None:
        if self.annual_rate < 0:
            raise ValueError("annual_rate must be non-negative")
        if self.lot_yuan <= 0:
            raise ValueError("lot_yuan must be positive")
        if self.spread_bps_per_switch < 0:
            raise ValueError("spread_bps_per_switch must be non-negative")
        if self.commission_rate < 0:
            raise ValueError("commission_rate must be non-negative")
        if self.spread_bps_per_switch / 10000.0 + self.commission_rate >= 1.0:
            raise ValueError("Total friction rate per switch must be < 1.0")
        if self.min_hold_days < 0:
            raise ValueError("min_hold_days must be non-negative")
        if self.day_count <= 0:
            raise ValueError("day_count must be positive")
        if self.pooling_mode not in ("account_pooled", "per_slot_isolated"):
            raise ValueError(f"Unsupported pooling_mode: {self.pooling_mode}")
        if self.funding_mode not in ("working_cash_buffer", "t1_plan_prefund", "naive_intraday_upper_bound"):
            raise ValueError(f"Unsupported funding_mode: {self.funding_mode}")
        if self.working_cash_buffer_yuan < 0:
            raise ValueError("working_cash_buffer_yuan must be non-negative")
        if self.open_gap_buffer_pct < 0:
            raise ValueError("open_gap_buffer_pct must be non-negative")
        if self.etf_fee_reserve_rate < 0:
            raise ValueError("etf_fee_reserve_rate must be non-negative")


@dataclass(frozen=True)
class DailyCashRecord:
    """Reconstructed daily cash, order-reservation, and T+1 settlement state."""

    day: str
    equity: float
    eod_cash: float
    sod_cash: float
    eod_cash_pct: float
    is_fully_flat: bool
    occupied_slots: int
    buy_fill_cash: float
    open_buy_fill_cash: float
    limit_buy_fill_cash: float
    sell_fill_proceeds: float
    has_buy_fill: bool
    has_sell_fill: bool
    withdrawable_eod_cash: float
    planned_buy_budget: float
    unfilled_limit_reserved: float
    has_buy_plan: bool
    has_exact_plan_logs: bool
    # Strictly causal T-close plans targeting the NEXT trading day (signal_day == day)
    next_day_planned_open_buy_budget: float
    next_day_planned_limit_buy_budget: float
    sod_slot_cash: dict[str, float]
    eod_slot_cash: dict[str, float]
    slot_buy_cash: dict[str, float]
    slot_open_buy_cash: dict[str, float]
    slot_limit_buy_cash: dict[str, float]
    slot_sell_proceeds: dict[str, float]
    slot_unfilled_limit_reserved: dict[str, float]
    slot_next_day_planned_open_buy: dict[str, float]
    slot_next_day_planned_limit_buy: dict[str, float]


def sha256_file(path: Path) -> str:
    """Compute lowercase hexadecimal SHA-256 digest of a file."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def strategy_baseline_digest(strategy_payload: Mapping[str, Any]) -> str:
    """Return a deterministic SHA-256 digest over immutable baseline curves, fills, and daily rows."""
    snapshot = {
        "return_pct": strategy_payload.get("return_pct"),
        "max_drawdown_pct": strategy_payload.get("max_drawdown_pct"),
        "daily_sharpe_annualized_252_rf0": strategy_payload.get("daily_sharpe_annualized_252_rf0"),
        "end_equity": strategy_payload.get("end_equity"),
        "fees": strategy_payload.get("fees"),
        "trade_count": strategy_payload.get("trade_count"),
        "daily": strategy_payload.get("daily"),
        "fills": strategy_payload.get("fills"),
        "equity_by_day": strategy_payload.get("equity_by_day"),
        "with_dividends": strategy_payload.get("with_dividends"),
    }
    raw = json.dumps(snapshot, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def is_limit_buy_fill(fill: Mapping[str, Any]) -> bool:
    """Classify a buy fill as an intraday limit-buy (vs 09:30 opening buy).

    Uses explicit ``order_kind`` when present (Q006), falling back to the frozen
    strategy fill note conventions (Q001/Q002/Q004). Any unrecognized buy fill
    defaults conservatively to an opening buy (requiring pre-open free cash).
    """
    if fill.get("side") != "buy":
        return False
    kind = str(fill.get("order_kind") or "").strip().lower()
    if kind:
        if kind.startswith("dip") or "limit" in kind:
            return True
        if kind.startswith("open"):
            return False
    note = str(fill.get("note") or "")
    return any(tok in note for tok in ("低吸", "伏击", "左侧", "限价"))


def _to_date(value: str | date) -> date:
    return value if isinstance(value, date) else date.fromisoformat(value)


def is_official_trading_day(day: str | date, closed_by_year: Mapping[int, set[date]] | None = None) -> bool:
    """Check whether ``day`` is an official SSE/SZSE session using ``etf_monitor.calendar.official_days()``."""
    d = _to_date(day)
    closed = closed_by_year if closed_by_year is not None else official_days()
    if d.year not in closed:
        raise CalendarUnavailable(f"交易日历未覆盖年份 {d.year}")
    return d.weekday() < 5 and d not in closed[d.year]


def next_official_trading_day(day: str | date, closed_by_year: Mapping[int, set[date]] | None = None) -> date:
    """Return the earliest official SSE/SZSE trading session strictly after ``day``."""
    d = _to_date(day)
    closed = closed_by_year if closed_by_year is not None else official_days()
    cur = d
    for _ in range(30):
        cur += timedelta(days=1)
        if is_official_trading_day(cur, closed):
            return cur
    raise CalendarUnavailable(f"无法找到 {d.isoformat()} 之后的下一个官方交易日")


def repo_1d_occupancy(
    trade_day: str | date,
    closed_by_year: Mapping[int, set[date]] | None = None,
) -> dict[str, Any]:
    """Compute SSE/SZSE 1-day reverse repo settlement dates and actual occupancy days.

    Per May 2017 SSE/SZSE repo rules (actual occupancy calendar days, 365-day basis):
    - ``available_day`` (T1, 首次交收日 / 到期清算日): next trading day after ``trade_day``;
      principal + interest is usable (可用) at T1 open for stock/ETF buys.
    - ``withdrawable_day`` (T2, 到期交收日): next trading day after T1;
      funds become withdrawable (可取) to bank.
    - ``occupancy_days`` (实际占款天数): ``(T2 - T1).days``.
    """
    d = _to_date(trade_day)
    closed = closed_by_year if closed_by_year is not None else official_days()
    if not is_official_trading_day(d, closed):
        raise ValueError(f"{d.isoformat()} 不是官方交易日，无法成交1天期国债逆回购")
    t1 = next_official_trading_day(d, closed)
    t2 = next_official_trading_day(t1, closed)
    occ = (t2 - t1).days
    return {
        "trade_day": d.isoformat(),
        "available_day": t1.isoformat(),
        "withdrawable_day": t2.isoformat(),
        "occupancy_days": occ,
    }


def money_etf_accrual_days(
    trade_day: str | date,
    *,
    end_day: str | date | None = None,
    closed_by_year: Mapping[int, set[date]] | None = None,
) -> int:
    """Compute calendar accrual days for an SSE/SZSE T+0 money market ETF held at ``trade_day`` close.

    Under A-share 511880/511990 rules ("算头不算尾": holding at close of day T earns day T
    through the calendar day before the next trading day T1):
    - Normal Mon-Thu = 1 calendar day; Friday = 3 calendar days (Fri+Sat+Sun);
      last trading day before a holiday earns the full holiday span.
    - When ``end_day`` is provided, accrual is capped at ``end_day`` inclusive so
      a 1-year study window sums to exact window calendar days without leaking
      into post-window weekend days.
    """
    d = _to_date(trade_day)
    closed = closed_by_year if closed_by_year is not None else official_days()
    if not is_official_trading_day(d, closed):
        raise ValueError(f"{d.isoformat()} 不是官方交易日")
    t1 = next_official_trading_day(d, closed)
    if end_day is not None:
        cap = _to_date(end_day) + timedelta(days=1)
        t1 = min(t1, cap)
    return max(1, (t1 - d).days)


def compute_curve_metrics(curve: Mapping[str, float]) -> dict[str, Any]:
    """Compute portfolio metrics matching ``tools.paper_forward_replay._metrics`` exactly."""
    values = list(curve.values())
    if len(values) < 2:
        raise ValueError("curve must contain at least 2 points (base_day + >=1 session)")
    changes = [b / a - 1.0 for a, b in zip(values, values[1:])]
    sigma = statistics.stdev(changes) if len(changes) > 1 else None
    sharpe = round(statistics.mean(changes) / sigma * math.sqrt(252), 4) if sigma and sigma > 0 else None
    return {
        "return_pct": round((values[-1] / values[0] - 1.0) * 100.0, 4),
        "max_drawdown_pct": round(board.compute_portfolio_max_drawdown_pct(values), 4),
        "daily_sharpe_annualized_252_rf0": sharpe,
        "end_equity": round(values[-1], 6),
    }


def _floor_lot(amount: float, lot_yuan: float) -> float:
    if amount <= 0:
        return 0.0
    return math.floor((amount + 1e-9) / lot_yuan) * lot_yuan


def _ceil_lot(amount: float, lot_yuan: float) -> float:
    if amount <= 0:
        return 0.0
    return math.ceil((amount - 1e-9) / lot_yuan) * lot_yuan


def reconstruct_daily_cash_records(
    strategy_payload: Mapping[str, Any],
    *,
    codes: Sequence[str] = DEFAULT_CODES,
    initial_slot_cash: float = 10000.0,
    plans: Sequence[Mapping[str, Any]] | None = None,
) -> list[DailyCashRecord]:
    """Reconstruct exact daily account-level and per-slot cash states from replay outputs.

    Verifies per-slot cash sums to ``daily[t]["cash"]`` within 1e-2 RMB on every session.
    When ``plans`` are provided, populates BOTH day-T resting limit-order reserves
    (``target_day == day``) AND strictly causal T-close planned budgets for the NEXT
    trading day (``signal_day == day``, reading ONLY ``action`` and ``budget_yuan``).
    """
    daily_rows = strategy_payload["daily"]
    fills_by_day: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for fl in strategy_payload.get("fills", []):
        fills_by_day[str(fl["day"])].append(fl)

    plans_by_target: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    plans_by_signal: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    if plans is not None:
        for p in plans:
            if p.get("signal_day") and str(p["signal_day"]) >= str(p["target_day"]):
                raise ValueError("计划信号必须早于执行日")
            plans_by_target[str(p["target_day"])].append(p)
            if p.get("signal_day"):
                plans_by_signal[str(p["signal_day"])].append(p)

    slot_cash: dict[str, float] = {c: float(initial_slot_cash) for c in codes}
    records: list[DailyCashRecord] = []

    for row in daily_rows:
        day = str(row["day"])
        sod_slot = dict(slot_cash)
        sod_total = sum(sod_slot.values())

        slot_buy: dict[str, float] = {c: 0.0 for c in codes}
        slot_open_buy: dict[str, float] = {c: 0.0 for c in codes}
        slot_limit_buy: dict[str, float] = {c: 0.0 for c in codes}
        slot_sell: dict[str, float] = {c: 0.0 for c in codes}
        for fl in fills_by_day.get(day, []):
            code = str(fl["code"])
            amt = float(fl["shares"]) * float(fl["price"])
            fee = float(fl["fee"])
            if fl["side"] == "buy":
                cost = amt + fee
                slot_cash[code] -= cost
                slot_buy[code] += cost
                if is_limit_buy_fill(fl):
                    slot_limit_buy[code] += cost
                else:
                    slot_open_buy[code] += cost
            elif fl["side"] == "sell":
                proceeds = amt - fee
                slot_cash[code] += proceeds
                slot_sell[code] += proceeds
            else:
                raise ValueError(f"Unknown fill side {fl['side']!r} on {day}")

        eod_slot = dict(slot_cash)
        eod_total = sum(eod_slot.values())
        reported_cash = float(row["cash"])
        if abs(eod_total - reported_cash) > 1e-2:
            raise ValueError(
                f"Per-slot cash reconstruction mismatch on {day}: "
                f"reconstructed={eod_total:.6f} vs reported={reported_cash:.6f}"
            )
        buy_total = sum(slot_buy.values())
        open_buy_total = sum(slot_open_buy.values())
        limit_buy_total = sum(slot_limit_buy.values())
        sell_total = sum(slot_sell.values())
        withdrawable_eod = max(0.0, reported_cash - sell_total)

        slot_unfilled: dict[str, float] = {c: 0.0 for c in codes}
        slot_next_open: dict[str, float] = {c: 0.0 for c in codes}
        slot_next_limit: dict[str, float] = {c: 0.0 for c in codes}
        planned_buy_total = 0.0
        has_buy_plan = False
        if plans is not None:
            for p in plans_by_target.get(day, []):
                action = str(p.get("action", ""))
                if action in ("open_buy", "limit_buy"):
                    has_buy_plan = True
                    budget = float(p.get("budget_yuan") or 0.0)
                    planned_buy_total += budget
                    if action == "limit_buy" and p.get("status") != "filled":
                        code = str(p["code"])
                        slot_unfilled[code] = slot_unfilled.get(code, 0.0) + budget
            # Strictly causal next-day plan budgets generated on signal_day == day
            for np in plans_by_signal.get(day, []):
                action = str(np.get("action", ""))
                code = str(np["code"])
                budget = float(np.get("budget_yuan") or 0.0)
                if action == "open_buy":
                    slot_next_open[code] = slot_next_open.get(code, 0.0) + budget
                elif action == "limit_buy":
                    slot_next_limit[code] = slot_next_limit.get(code, 0.0) + budget
        else:
            planned_buy_total = buy_total
            has_buy_plan = buy_total > 0.0

        shares_map = row.get("shares", {})
        occupied_slots = sum(1 for v in shares_map.values() if float(v) > 0)
        is_flat = occupied_slots == 0
        equity = float(row["equity"])
        eod_cash_pct = (reported_cash / equity * 100.0) if equity > 0 else 0.0

        records.append(
            DailyCashRecord(
                day=day,
                equity=equity,
                eod_cash=reported_cash,
                sod_cash=sod_total,
                eod_cash_pct=eod_cash_pct,
                is_fully_flat=is_flat,
                occupied_slots=occupied_slots,
                buy_fill_cash=buy_total,
                open_buy_fill_cash=open_buy_total,
                limit_buy_fill_cash=limit_buy_total,
                sell_fill_proceeds=sell_total,
                has_buy_fill=buy_total > 0.0,
                has_sell_fill=sell_total > 0.0,
                withdrawable_eod_cash=withdrawable_eod,
                planned_buy_budget=planned_buy_total,
                unfilled_limit_reserved=sum(slot_unfilled.values()),
                has_buy_plan=has_buy_plan,
                has_exact_plan_logs=bool(plans_by_signal) and all(
                    any(p.get("signal_day") and p["code"] == code
                        and p.get("action") == action and float(p.get("budget_yuan") or 0) > 0
                        for p in plans_by_target.get(day, []))
                    for action, costs in (("open_buy", slot_open_buy), ("limit_buy", slot_limit_buy))
                    for code, amount in costs.items() if amount > 0
                ),
                next_day_planned_open_buy_budget=sum(slot_next_open.values()),
                next_day_planned_limit_buy_budget=sum(slot_next_limit.values()),
                sod_slot_cash=sod_slot,
                eod_slot_cash=eod_slot,
                slot_buy_cash=slot_buy,
                slot_open_buy_cash=slot_open_buy,
                slot_limit_buy_cash=slot_limit_buy,
                slot_sell_proceeds=slot_sell,
                slot_unfilled_limit_reserved=slot_unfilled,
                slot_next_day_planned_open_buy=slot_next_open,
                slot_next_day_planned_limit_buy=slot_next_limit,
            )
        )
    return records


def _streaks(flags: Sequence[bool]) -> list[int]:
    out: list[int] = []
    run = 0
    for f in flags:
        if f:
            run += 1
        elif run > 0:
            out.append(run)
            run = 0
    if run > 0:
        out.append(run)
    return out


def decompose_cash_availability(
    strategy_id: str,
    label: str,
    records: Sequence[DailyCashRecord],
    *,
    initial_cash: float = 50000.0,
    has_plan_logs: bool = False,
) -> dict[str, Any]:
    """Decompose raw cash ratio into investable overnight cash, multi-day idle cash, and liquidity frictions."""
    n = len(records)
    if n == 0:
        raise ValueError("records must be non-empty")

    eod_cash_list = [r.eod_cash for r in records]
    cash_pct_list = [r.eod_cash_pct for r in records]
    flat_flags = [r.is_fully_flat for r in records]
    flat_streaks = _streaks(flat_flags)
    no_buy_streaks = _streaks([not r.has_buy_fill for r in records])

    buy_days = sum(1 for r in records if r.has_buy_fill)
    open_buy_days = sum(1 for r in records if r.open_buy_fill_cash > 0)
    limit_buy_days = sum(1 for r in records if r.limit_buy_fill_cash > 0)
    sell_days = sum(1 for r in records if r.has_sell_fill)
    both_days = sum(1 for r in records if r.has_buy_fill and r.has_sell_fill)
    trade_days = sum(1 for r in records if r.has_buy_fill or r.has_sell_fill)
    planned_buy_days = sum(1 for r in records if r.has_buy_plan)
    unfilled_limit_days = sum(1 for r in records if r.unfilled_limit_reserved > 0)

    total_buy_cash = sum(r.buy_fill_cash for r in records)
    total_open_buy_cash = sum(r.open_buy_fill_cash for r in records)
    total_limit_buy_cash = sum(r.limit_buy_fill_cash for r in records)
    total_sell_proceeds = sum(r.sell_fill_proceeds for r in records)
    avg_eod_cash = sum(eod_cash_list) / n
    avg_cash_pct = sum(cash_pct_list) / n
    avg_withdrawable = sum(r.withdrawable_eod_cash for r in records) / n
    avg_t1_sell_proceeds = total_sell_proceeds / n
    avg_planned_buy = sum(r.planned_buy_budget for r in records) / n
    avg_unfilled_limit = sum(r.unfilled_limit_reserved for r in records) / n

    pooled_1k_list = [_floor_lot(r.eod_cash, REPO_LOT_YUAN) for r in records]
    slot_1k_list = [
        sum(_floor_lot(max(0.0, sc), REPO_LOT_YUAN) for sc in r.eod_slot_cash.values())
        for r in records
    ]
    pooled_10k_list = [_floor_lot(r.eod_cash, MONEY_ETF_LOT_YUAN_10K) for r in records]
    slot_10k_list = [
        sum(_floor_lot(max(0.0, sc), MONEY_ETF_LOT_YUAN_10K) for sc in r.eod_slot_cash.values())
        for r in records
    ]

    avg_pooled_1k = sum(pooled_1k_list) / n
    avg_slot_1k = sum(slot_1k_list) / n
    avg_pooled_10k = sum(pooled_10k_list) / n
    avg_slot_10k = sum(slot_10k_list) / n

    # Multi-day idle cash diagnostics:
    post_buy_unspent = [max(0.0, r.sod_cash - r.buy_fill_cash) for r in records]
    ex_post_5d = [min(post_buy_unspent[i : min(n, i + 5)]) for i in range(n)]
    ex_post_20d = [min(post_buy_unspent[i : min(n, i + 20)]) for i in range(n)]
    causal_trl_5d = [min(eod_cash_list[max(0, i - 4) : i + 1]) for i in range(n)]

    codes = list(records[0].eod_slot_cash.keys())
    always_idle_codes = [
        c for c in codes if all(r.slot_buy_cash[c] == 0.0 and r.slot_sell_proceeds[c] == 0.0 for r in records)
    ]

    return {
        "strategy_id": strategy_id,
        "label": label,
        "sessions": n,
        "initial_cash_yuan": round(initial_cash, 2),
        "plan_reservation_source": "exact_plan_logs" if has_plan_logs else "fills_only_lower_bound",
        "avg_eod_cash_yuan": round(avg_eod_cash, 2),
        "avg_eod_cash_pct": round(avg_cash_pct, 4),
        "avg_exposure_pct": round(100.0 - avg_cash_pct, 4),
        "min_eod_cash_yuan": round(min(eod_cash_list), 2),
        "min_eod_cash_pct_of_initial": round(min(eod_cash_list) / initial_cash * 100.0, 2),
        "max_eod_cash_yuan": round(max(eod_cash_list), 2),
        "fully_flat_days": sum(flat_flags),
        "fully_flat_pct": round(sum(flat_flags) / n * 100.0, 2),
        "active_position_days": n - sum(flat_flags),
        "avg_occupied_slots": round(sum(r.occupied_slots for r in records) / n, 3),
        "flat_streaks": flat_streaks,
        "longest_flat_streak_days": max(flat_streaks, default=0),
        "days_in_flat_streak_ge_5": sum(s for s in flat_streaks if s >= 5),
        "days_in_flat_streak_ge_20": sum(s for s in flat_streaks if s >= 20),
        "buy_fill_days": buy_days,
        "open_buy_fill_days": open_buy_days,
        "limit_buy_fill_days": limit_buy_days,
        "sell_fill_days": sell_days,
        "both_buy_and_sell_days": both_days,
        "any_trade_days": trade_days,
        "planned_buy_order_days": planned_buy_days,
        "unfilled_limit_order_days": unfilled_limit_days,
        "longest_no_buy_streak_days": max(no_buy_streaks, default=0),
        "total_buy_cash_yuan": round(total_buy_cash, 2),
        "total_open_buy_cash_yuan": round(total_open_buy_cash, 2),
        "total_limit_buy_cash_yuan": round(total_limit_buy_cash, 2),
        "total_sell_proceeds_yuan": round(total_sell_proceeds, 2),
        "avg_buy_cash_on_buy_days_yuan": round(total_buy_cash / buy_days, 2) if buy_days else 0.0,
        "avg_t1_unwithdrawable_sell_proceeds_yuan": round(avg_t1_sell_proceeds, 2),
        "avg_sell_proceeds_on_sell_days_yuan": round(total_sell_proceeds / sell_days, 2) if sell_days else 0.0,
        "avg_withdrawable_eod_cash_yuan": round(avg_withdrawable, 2),
        "avg_planned_buy_reserved_yuan": round(avg_planned_buy, 2),
        "avg_unfilled_limit_reserved_yuan": round(avg_unfilled_limit, 2),
        "overnight_usable_pooled_1k_yuan": round(avg_pooled_1k, 2),
        "overnight_usable_pooled_1k_pct_of_cash": round(avg_pooled_1k / avg_eod_cash * 100.0, 2) if avg_eod_cash else 0.0,
        "pooled_1k_odd_lot_drag_yuan": round(avg_eod_cash - avg_pooled_1k, 2),
        "overnight_usable_per_slot_1k_yuan": round(avg_slot_1k, 2),
        "overnight_usable_per_slot_1k_pct_of_cash": round(avg_slot_1k / avg_eod_cash * 100.0, 2) if avg_eod_cash else 0.0,
        "per_slot_1k_odd_lot_drag_yuan": round(avg_eod_cash - avg_slot_1k, 2),
        "pooling_1k_capacity_gain_yuan": round(avg_pooled_1k - avg_slot_1k, 2),
        "investable_pooled_10k_yuan": round(avg_pooled_10k, 2),
        "investable_pooled_10k_pct_of_cash": round(avg_pooled_10k / avg_eod_cash * 100.0, 2) if avg_eod_cash else 0.0,
        "investable_per_slot_10k_yuan": round(avg_slot_10k, 2),
        "investable_per_slot_10k_pct_of_cash": round(avg_slot_10k / avg_eod_cash * 100.0, 2) if avg_eod_cash else 0.0,
        "pooling_10k_capacity_gain_yuan": round(avg_pooled_10k - avg_slot_10k, 2),
        "multi_day_ex_post_5d_idle_yuan": round(sum(ex_post_5d) / n, 2),
        "multi_day_ex_post_20d_idle_yuan": round(sum(ex_post_20d) / n, 2),
        "multi_day_causal_trailing_5d_min_yuan": round(sum(causal_trl_5d) / n, 2),
        "always_idle_codes": always_idle_codes,
    }


def _apply_overlay_curves(
    strategy_payload: Mapping[str, Any],
    base_day: str,
    cum_net_by_day: Mapping[str, float],
    cum_settled_by_day: Mapping[str, float] | None = None,
) -> dict[str, Any]:
    """Build decoupled raw and with_dividends overlay curves without mutating strategy_payload."""
    raw_base = dict(strategy_payload["equity_by_day"])
    wd_section = strategy_payload.get("with_dividends")
    wd_base = (
        dict(wd_section["equity_by_day"])
        if isinstance(wd_section, Mapping) and "equity_by_day" in wd_section
        else dict(raw_base)
    )

    raw_overlay = {base_day: raw_base[base_day]}
    wd_overlay = {base_day: wd_base[base_day]}
    for day, cum_net in cum_net_by_day.items():
        raw_overlay[day] = round(raw_base[day] + cum_net, 6)
        wd_overlay[day] = round(wd_base[day] + cum_net, 6)

    raw_base_m = compute_curve_metrics(raw_base)
    raw_ov_m = compute_curve_metrics(raw_overlay)
    wd_base_m = compute_curve_metrics(wd_base)
    wd_ov_m = compute_curve_metrics(wd_overlay)

    def _delta(ov: Mapping[str, Any], bs: Mapping[str, Any]) -> dict[str, Any]:
        sh_delta = None
        if ov["daily_sharpe_annualized_252_rf0"] is not None and bs["daily_sharpe_annualized_252_rf0"] is not None:
            sh_delta = round(ov["daily_sharpe_annualized_252_rf0"] - bs["daily_sharpe_annualized_252_rf0"], 4)
        return {
            "return_delta_pct": round(ov["return_pct"] - bs["return_pct"], 4),
            "max_drawdown_delta_pct": round(ov["max_drawdown_pct"] - bs["max_drawdown_pct"], 4),
            "sharpe_delta": sh_delta,
            "end_equity_delta_yuan": round(ov["end_equity"] - bs["end_equity"], 4),
        }

    out: dict[str, Any] = {
        "baseline_raw": raw_base_m,
        "overlay_raw": raw_ov_m,
        "delta_raw": _delta(raw_ov_m, raw_base_m),
        "baseline_with_dividends": wd_base_m,
        "overlay_with_dividends": wd_ov_m,
        "delta_with_dividends": _delta(wd_ov_m, wd_base_m),
    }

    if cum_settled_by_day is not None:
        wd_settled = {base_day: wd_base[base_day]}
        for day, cum_set in cum_settled_by_day.items():
            wd_settled[day] = round(wd_base[day] + cum_set, 6)
        wd_set_m = compute_curve_metrics(wd_settled)
        out["overlay_settled_only_with_dividends"] = wd_set_m
        out["delta_settled_only_with_dividends"] = _delta(wd_set_m, wd_base_m)

    return out


def simulate_overnight_repo_1d(
    strategy_payload: Mapping[str, Any],
    records: Sequence[DailyCashRecord],
    config: RepoConfig,
    *,
    base_day: str,
    closed_by_year: Mapping[int, set[date]] | None = None,
    include_daily_log: bool = False,
) -> dict[str, Any]:
    """Model A: 1-day exchange reverse repo (GC001 / R-001) decoupled overlay simulation.

    Mechanics:
    - Order-day cash reservation: day-T ETF buy cash is excluded from ``eod_cash`` (never
      double-spent). ``pre_close_1450`` deducts unfilled limit reserves; ``withdrawable_only``
      excludes day-T T+1 sell proceeds; ``skip_buy_days=True`` deploys 0 on buy-fill days.
    - 1,000 RMB lot rounding (account-pooled or per-slot isolated).
    - Actual occupancy calendar days via ``etf_monitor.calendar.official_days()``.
    - Commission: ``principal * fee_rate`` (0.001% per trade, debited on trade day).
    - Separate settled vs accrued interest accounting at window end:
      * Repos with ``available_day <= end_day`` settle gross interest on ``available_day``
        (usable at open for ETF buys).
      * Repos with ``available_day > end_day`` (e.g. Friday 2026-12-25 settling Monday
        2026-12-28) have trade-day fee realized in ``settled_cash_interest_yuan`` while
        their gross interest receivable is reported separately in
        ``accrued_unsettled_interest_yuan`` (``settled + accrued == total_net_income_yuan``).
    """
    closed = closed_by_year if closed_by_year is not None else official_days()
    end_day = records[-1].day
    cum_net = 0.0
    cum_net_by_day: dict[str, float] = {}
    settled_gross_by_day: dict[str, float] = defaultdict(float)
    trade_fee_by_day: dict[str, float] = defaultdict(float)
    daily_log: list[dict[str, Any]] = []

    total_gross = 0.0
    total_fee = 0.0
    total_turnover = 0.0
    total_occ_days = 0
    settled_occ_days = 0
    unsettled_occ_days = 0
    settled_gross_total = 0.0
    accrued_unsettled_gross = 0.0
    unsettled_repo_fee = 0.0
    weighted_principal_days = 0.0
    deployed_sum = 0.0
    eligible_cash_sum = 0.0
    odd_lot_sum = 0.0
    days_deployed = 0
    days_blocked_by_buy = 0
    days_with_t1_sell = 0
    switch_count = 0

    for rec in records:
        occ_info = repo_1d_occupancy(rec.day, closed)
        occ_days = int(occ_info["occupancy_days"])
        avail_day = str(occ_info["available_day"])
        total_occ_days += occ_days

        if rec.has_buy_fill:
            days_blocked_by_buy += 1
        if rec.has_sell_fill:
            days_with_t1_sell += 1

        if config.skip_buy_days and rec.has_buy_fill:
            eligible_cash = 0.0
            deployed = 0.0
        elif config.pooling_mode == "account_pooled":
            if config.sweep_timing == "post_close_1500_1530":
                eligible_cash = max(0.0, rec.eod_cash)
            elif config.sweep_timing == "pre_close_1450":
                eligible_cash = max(0.0, rec.eod_cash - rec.unfilled_limit_reserved)
            else:  # withdrawable_only
                eligible_cash = max(0.0, rec.withdrawable_eod_cash)
            deployed = _floor_lot(eligible_cash, config.lot_yuan)
        else:  # per_slot_isolated
            eligible_cash = 0.0
            deployed = 0.0
            for code, sc in rec.eod_slot_cash.items():
                if config.sweep_timing == "post_close_1500_1530":
                    slot_elig = max(0.0, sc)
                elif config.sweep_timing == "pre_close_1450":
                    slot_elig = max(0.0, sc - rec.slot_unfilled_limit_reserved.get(code, 0.0))
                else:
                    slot_elig = max(0.0, sc - rec.slot_sell_proceeds.get(code, 0.0))
                eligible_cash += slot_elig
                slot_dep = _floor_lot(slot_elig, config.lot_yuan)
                deployed += slot_dep
                if slot_dep > 0:
                    switch_count += 1

        if config.pooling_mode == "account_pooled" and deployed > 0:
            switch_count += 1

        if deployed > 0:
            days_deployed += 1
        gross = deployed * config.annual_rate * occ_days / config.day_count
        fee = deployed * config.fee_rate
        net = gross - fee

        trade_fee_by_day[rec.day] += fee
        if avail_day <= end_day:
            settled_occ_days += occ_days
            settled_gross_total += gross
            settled_gross_by_day[avail_day] += gross
        else:
            unsettled_occ_days += occ_days
            accrued_unsettled_gross += gross
            unsettled_repo_fee += fee

        cum_net += net
        cum_net_by_day[rec.day] = cum_net
        total_gross += gross
        total_fee += fee
        total_turnover += deployed
        weighted_principal_days += deployed * occ_days
        deployed_sum += deployed
        eligible_cash_sum += eligible_cash
        odd_lot_sum += max(0.0, eligible_cash - deployed)

        if include_daily_log:
            daily_log.append(
                {
                    "day": rec.day,
                    "available_day": avail_day,
                    "withdrawable_day": occ_info["withdrawable_day"],
                    "settled_in_window": avail_day <= end_day,
                    "occupancy_days": occ_days,
                    "eod_cash_yuan": round(rec.eod_cash, 2),
                    "eligible_cash_yuan": round(eligible_cash, 2),
                    "deployed_yuan": round(deployed, 2),
                    "gross_interest_yuan": round(gross, 4),
                    "fee_yuan": round(fee, 4),
                    "net_income_yuan": round(net, 4),
                }
            )

    # Strictly cash-settled cumulative curve: gross credited on available_day, fee debited on trade_day
    cum_settled = 0.0
    cum_settled_by_day: dict[str, float] = {}
    for rec in records:
        cum_settled += settled_gross_by_day.get(rec.day, 0.0) - trade_fee_by_day.get(rec.day, 0.0)
        cum_settled_by_day[rec.day] = cum_settled
    settled_cash_interest = settled_gross_total - total_fee
    assert abs(cum_settled - settled_cash_interest) < 1e-6
    assert abs((settled_cash_interest + accrued_unsettled_gross) - cum_net) < 1e-6

    n = len(records)
    avg_eod_cash = sum(r.eod_cash for r in records) / n
    avg_deployed = deployed_sum / n
    avg_principal_weighted = weighted_principal_days / total_occ_days if total_occ_days > 0 else 0.0
    annualize_factor = config.day_count / total_occ_days if total_occ_days > 0 else 1.0

    net_yield_on_deployed = (
        (cum_net / avg_principal_weighted) * annualize_factor * 100.0
        if avg_principal_weighted > 0
        else 0.0
    )
    net_yield_on_avg_cash = (
        (cum_net / avg_eod_cash) * annualize_factor * 100.0
        if avg_eod_cash > 0
        else 0.0
    )
    fee_drag_ann = (
        (total_fee / avg_principal_weighted) * annualize_factor * 100.0
        if avg_principal_weighted > 0
        else 0.0
    )
    fee_share_of_gross = (total_fee / total_gross * 100.0) if total_gross > 0 else 0.0

    curves_summary = _apply_overlay_curves(
        strategy_payload, base_day, cum_net_by_day, cum_settled_by_day=cum_settled_by_day
    )

    out: dict[str, Any] = {
        "model": "overnight_repo_1d",
        "is_causal": config.sweep_timing != "pre_close_1450",
        "diagnostic_only": config.sweep_timing == "pre_close_1450",
        "simulation_type": "rate_sensitivity_mechanism_simulation",
        "config": asdict(config),
        "total_occupancy_days": total_occ_days,
        "settled_occupancy_days": settled_occ_days,
        "unsettled_occupancy_days": unsettled_occ_days,
        "days_deployed": days_deployed,
        "days_blocked_by_buy_orders": days_blocked_by_buy,
        "days_with_t1_sell_proceeds": days_with_t1_sell,
        "switch_count": switch_count,
        "turnover_yuan": round(total_turnover, 2),
        "avg_deployed_principal_yuan": round(avg_deployed, 2),
        "avg_occupancy_weighted_principal_yuan": round(avg_principal_weighted, 2),
        "avg_eligible_cash_yuan": round(eligible_cash_sum / n, 2),
        "avg_odd_lot_stranded_yuan": round(odd_lot_sum / n, 2),
        "total_gross_interest_yuan": round(total_gross, 4),
        "total_friction_yuan": round(total_fee, 4),
        "total_net_income_yuan": round(cum_net, 4),
        "settled_cash_interest_yuan": round(settled_cash_interest, 4),
        "accrued_unsettled_interest_yuan": round(accrued_unsettled_gross, 4),
        "unsettled_repo_trade_fee_yuan": round(unsettled_repo_fee, 4),
        "fee_drag_annualized_pct": round(fee_drag_ann, 4),
        "fee_share_of_gross_pct": round(fee_share_of_gross, 2),
        "net_annualized_yield_on_deployed_pct": round(net_yield_on_deployed, 4),
        "net_annualized_yield_on_avg_cash_pct": round(net_yield_on_avg_cash, 4),
        **curves_summary,
    }
    if include_daily_log:
        out["daily_log"] = daily_log
    return out


def _simulate_money_etf_sleeve_causal(
    days: Sequence[str],
    sod_cash_series: Sequence[float],
    eod_cash_series: Sequence[float],
    open_buy_series: Sequence[float],
    limit_buy_series: Sequence[float],
    unfilled_res_series: Sequence[float],
    next_open_plan_series: Sequence[float],
    next_limit_plan_series: Sequence[float],
    accrual_days_series: Sequence[int],
    full_accrual_days_series: Sequence[int],
    next_session_series: Sequence[str],
    end_day: str,
    config: MoneyEtfConfig,
    *,
    working_buffer_yuan: float,
) -> dict[str, Any]:
    """Debit cumulative fees before the open, then size the working buffer
    without closing data. Plan-based and intraday redemptions use future
    observations and are exported only as diagnostic counterfactuals.
    """
    friction_rate = config.spread_bps_per_switch / 10000.0 + config.commission_rate
    mmf_lots: list[tuple[int, float]] = []
    mmf_pos = 0.0
    daily_net: list[float] = []
    daily_settled_net: list[float] = []
    daily_pos: list[float] = []
    daily_events: list[dict[str, Any]] = []

    total_gross = 0.0
    total_spread_drag = 0.0
    total_commission = 0.0
    total_turnover = 0.0
    settled_gross_total = 0.0
    accrued_unsettled_gross = 0.0
    post_window_weekend_accrual = 0.0

    buy_switches = 0
    sell_switches = 0
    t1_prefund_switches = 0
    intraday_limit_t0_switches = 0
    early_redemptions = 0
    days_held = 0
    days_blocked_by_buy = 0
    days_blocked_by_cooldown = 0
    weighted_pos_days = 0.0

    pre_open_shortfalls: list[dict[str, Any]] = []
    intraday_limit_shortfalls: list[dict[str, Any]] = []

    quiet_days = config.min_hold_days
    n = len(days)

    for idx, day in enumerate(days):
        sod_cash = sod_cash_series[idx]
        eod_cash = eod_cash_series[idx]
        open_buy = open_buy_series[idx]
        limit_buy = limit_buy_series[idx]
        buy_cash = open_buy + limit_buy
        unfilled_res = unfilled_res_series[idx]
        cal_days = accrual_days_series[idx]
        full_days = full_accrual_days_series[idx]
        next_sess = next_session_series[idx]

        # 1) 09:25 PRE-OPEN CHECK: opening buys MUST be covered by pre-existing free cash!
        # The replay contains no overlay fees. Debit every prior switch once.
        # Interest stays outside the trading account (no reinvestment).
        prior_fees = total_spread_drag + total_commission
        pre_open_free = sod_cash - mmf_pos - prior_fees
        if pre_open_free < open_buy - 1e-6:
            pre_open_shortfalls.append(
                {
                    "day": day,
                    "pre_open_free_yuan": round(pre_open_free, 2),
                    "required_open_buy_yuan": round(open_buy, 2),
                    "deficit_yuan": round(open_buy - pre_open_free, 2),
                }
            )

        free_after_open = pre_open_free - open_buy
        intraday_limit_need = limit_buy + unfilled_res

        redeemed_today = False
        day_fric = 0.0
        day_buy_amt = 0.0
        day_sell_t1_amt = 0.0
        day_sell_limit_amt = 0.0

        def _redeem_causal(shortfall: float, *, is_t1_prefund: bool) -> float:
            nonlocal mmf_pos, total_spread_drag, total_commission, total_turnover
            nonlocal sell_switches, t1_prefund_switches, intraday_limit_t0_switches
            nonlocal early_redemptions, redeemed_today, day_fric, day_sell_t1_amt, day_sell_limit_amt
            if shortfall <= 1e-9 or mmf_pos <= 1e-9:
                return 0.0
            # Explicit upfront exit fee reservation: each redeemed lot nets lot * (1 - friction_rate)
            net_per_lot = config.lot_yuan * (1.0 - friction_rate)
            lots_needed = math.ceil((shortfall - 1e-9) / net_per_lot)
            sell_amt = min(mmf_pos, lots_needed * config.lot_yuan)
            if sell_amt <= 0.0:
                return 0.0
            redeemed_today = True
            rem = sell_amt
            had_early = False
            while rem > 1e-9 and mmf_lots:
                e_idx, e_amt = mmf_lots.pop()
                if config.min_hold_days > 0 and (idx - e_idx) < config.min_hold_days:
                    had_early = True
                if e_amt > rem + 1e-9:
                    mmf_lots.append((e_idx, e_amt - rem))
                    rem = 0.0
                else:
                    rem -= e_amt
            if had_early:
                early_redemptions += 1
            mmf_pos = max(0.0, mmf_pos - sell_amt)
            sp_cost = sell_amt * (config.spread_bps_per_switch / 10000.0)
            cm_cost = sell_amt * config.commission_rate
            fric = sp_cost + cm_cost
            total_spread_drag += sp_cost
            total_commission += cm_cost
            total_turnover += sell_amt
            day_fric += fric
            sell_switches += 1
            if is_t1_prefund:
                t1_prefund_switches += 1
                day_sell_t1_amt += sell_amt
            else:
                intraday_limit_t0_switches += 1
                day_sell_limit_amt += sell_amt
            return sell_amt - fric

        # 2) 09:30-15:00 INTRADAY LIMIT-BUY WINDOW
        if ((config.allow_intraday_t0_for_limits or config.funding_mode == "t1_plan_prefund")
                and intraday_limit_need > 1e-9 and free_after_open < intraday_limit_need - 1e-6):
            if config.allow_intraday_t0_for_limits and config.intraday_t0_liquidity_ok and mmf_pos > 1e-9:
                net_raised = _redeem_causal(intraday_limit_need - free_after_open, is_t1_prefund=False)
                if free_after_open + net_raised < intraday_limit_need - 1e-6:
                    intraday_limit_shortfalls.append(
                        {
                            "day": day,
                            "available_after_t0_yuan": round(free_after_open + net_raised, 2),
                            "required_limit_yuan": round(intraday_limit_need, 2),
                            "deficit_yuan": round(intraday_limit_need - (free_after_open + net_raised), 2),
                        }
                    )
            else:
                intraday_limit_shortfalls.append(
                    {
                        "day": day,
                        "available_free_yuan": round(free_after_open, 2),
                        "required_limit_yuan": round(intraday_limit_need, 2),
                        "deficit_yuan": round(intraday_limit_need - free_after_open, 2),
                    }
                )

        # Only the diagnostic uses closing plans/closing cash. In the primary
        # model size the sweep after the open and before resting limit orders.
        # Ignore all same-day sales. Today's later fills can reset tomorrow's
        # cooldown but cannot affect today's sweep.
        if config.funding_mode == "t1_plan_prefund":
            next_open_bud = next_open_plan_series[idx] if idx + 1 < n else 0.0
            next_lim_bud = next_limit_plan_series[idx] if idx + 1 < n else 0.0
            next_day_reserve = next_open_bud * (1.0 + config.open_gap_buffer_pct + config.etf_fee_reserve_rate)
            if not config.allow_intraday_t0_for_limits:
                next_day_reserve += next_lim_bud * (1.0 + config.etf_fee_reserve_rate)
        else:  # working_cash_buffer (always reserved, including on final day -> zero window-end lookahead)
            next_day_reserve = working_buffer_yuan

        opening_sweep = (config.funding_mode == "working_cash_buffer"
                         and not config.allow_intraday_t0_for_limits)
        # The previous session's plan is known now, before fill / cancel outcomes.
        reserved_limit = next_limit_plan_series[idx - 1] if idx else 0.0
        cash_at_sweep = (sod_cash - open_buy - reserved_limit if opening_sweep
                         else eod_cash - unfilled_res)
        max_mmf_eod = max(0.0, cash_at_sweep - prior_fees - day_fric - next_day_reserve)
        if mmf_pos > max_mmf_eod + 1e-9:
            _redeem_causal(mmf_pos - max_mmf_eod, is_t1_prefund=True)

        # Lock proceeds from today's redemption against a same-day round trip.
        known_buy = open_buy if opening_sweep else buy_cash
        if known_buy > 1e-9 or redeemed_today:
            quiet_days = 0
            days_blocked_by_buy += 1
        else:
            quiet_days += 1

        # Buy new MMF lots with explicit upfront entry-fee reservation:
        # buy_amt * (1 + friction_rate) <= avail_to_buy
        avail_to_buy = 0.0 if redeemed_today else max_mmf_eod - mmf_pos
        unit_cost_with_fee = config.lot_yuan * (1.0 + friction_rate)
        candidate_buy = math.floor((avail_to_buy + 1e-9) / unit_cost_with_fee) * config.lot_yuan if avail_to_buy > 0 else 0.0
        if candidate_buy >= config.lot_yuan:
            if quiet_days >= config.min_hold_days:
                mmf_pos += candidate_buy
                mmf_lots.append((idx, candidate_buy))
                sp_cost = candidate_buy * (config.spread_bps_per_switch / 10000.0)
                cm_cost = candidate_buy * config.commission_rate
                fric = sp_cost + cm_cost
                total_spread_drag += sp_cost
                total_commission += cm_cost
                total_turnover += candidate_buy
                day_fric += fric
                day_buy_amt = candidate_buy
                buy_switches += 1
            elif known_buy <= 1e-9 and not redeemed_today:
                days_blocked_by_cooldown += 1

        if opening_sweep:
            # Compare actual limit needs with the cash remaining after the sweep.
            # No retroactive redemption based on the eventual fill.
            remaining = sod_cash - open_buy - mmf_pos - prior_fees - day_fric
            intraday_limit_need = max(intraday_limit_need, reserved_limit)
            if intraday_limit_need > 0 and remaining < intraday_limit_need - 1e-6:
                intraday_limit_shortfalls.append({
                    "day": day, "available_free_yuan": round(remaining, 2),
                    "required_limit_yuan": round(intraday_limit_need, 2),
                    "deficit_yuan": round(intraday_limit_need - remaining, 2),
                })
            if limit_buy > 0:
                quiet_days = 0
        assert mmf_pos <= max_mmf_eod + 1e-6, f"Causal MMF over-allocation on {day}: {mmf_pos} > {max_mmf_eod}"

        # 4) Accrual & Settled vs Accrued split
        if mmf_pos > 0:
            days_held += 1
        gross = mmf_pos * config.annual_rate * cal_days / config.day_count
        total_gross += gross
        weighted_pos_days += mmf_pos * cal_days

        if next_sess <= end_day:
            settled_gross_total += gross
            day_settled_net = gross - day_fric
        else:
            accrued_unsettled_gross += gross
            day_settled_net = -day_fric
            extra_wknd_days = max(0, full_days - cal_days)
            if extra_wknd_days > 0:
                post_window_weekend_accrual += mmf_pos * config.annual_rate * extra_wknd_days / config.day_count

        daily_net.append(gross - day_fric)
        daily_settled_net.append(day_settled_net)
        daily_pos.append(mmf_pos)
        daily_events.append(
            {
                "day": day,
                "pre_open_free_yuan": round(pre_open_free, 2),
                "open_buy_yuan": round(open_buy, 2),
                "limit_buy_yuan": round(limit_buy, 2),
                "unfilled_limit_reserved_yuan": round(unfilled_res, 2),
                "next_day_reserve_yuan": round(next_day_reserve, 2),
                "max_mmf_eod_yuan": round(max_mmf_eod, 2),
                "mmf_buy_yuan": round(day_buy_amt, 2),
                "mmf_sell_t1_prefund_yuan": round(day_sell_t1_amt, 2),
                "mmf_sell_intraday_limit_yuan": round(day_sell_limit_amt, 2),
                "prior_overlay_fees_yuan": round(prior_fees, 4),
                "sweep_basis": "post_open" if opening_sweep else "diagnostic_close",
                "redemption_confirmed_before_next_open": opening_sweep and day_sell_t1_amt > 0.0,
                "mmf_pos_yuan": round(mmf_pos, 2),
                "accrual_calendar_days": cal_days,
                "settled_in_window": (next_sess <= end_day),
                "daily_net_yuan": round(gross - day_fric, 4),
            }
        )

    total_friction = total_spread_drag + total_commission
    total_net = total_gross - total_friction
    settled_cash_interest = settled_gross_total - total_friction
    assert abs((settled_cash_interest + accrued_unsettled_gross) - total_net) < 1e-6

    return {
        "daily_net": daily_net,
        "daily_settled_net": daily_settled_net,
        "daily_pos": daily_pos,
        "daily_events": daily_events,
        "total_gross": total_gross,
        "total_spread_drag": total_spread_drag,
        "total_commission": total_commission,
        "total_friction": total_friction,
        "total_net": total_net,
        "settled_cash_interest": settled_cash_interest,
        "accrued_unsettled_interest": accrued_unsettled_gross,
        "post_window_weekend_accrual": post_window_weekend_accrual,
        "total_turnover": total_turnover,
        "buy_switches": buy_switches,
        "sell_switches": sell_switches,
        "t1_prefund_switches": t1_prefund_switches,
        "intraday_limit_t0_switches": intraday_limit_t0_switches,
        "switch_count": buy_switches + sell_switches,
        "early_redemptions": early_redemptions,
        "days_held": days_held,
        "days_blocked_by_buy": days_blocked_by_buy,
        "days_blocked_by_cooldown": days_blocked_by_cooldown,
        "weighted_pos_days": weighted_pos_days,
        "pre_open_shortfalls": pre_open_shortfalls,
        "intraday_limit_shortfalls": intraday_limit_shortfalls,
    }


def _simulate_money_etf_sleeve_naive_diagnostic(
    days: Sequence[str],
    sod_cash_series: Sequence[float],
    eod_cash_series: Sequence[float],
    buy_cash_series: Sequence[float],
    unfilled_res_series: Sequence[float],
    accrual_days_series: Sequence[int],
    full_accrual_days_series: Sequence[int],
    next_session_series: Sequence[str],
    end_day: str,
    config: MoneyEtfConfig,
) -> dict[str, Any]:
    """NON-CAUSAL diagnostic ONLY (reproduces round-1 retroactive intraday redemption)."""
    mmf_lots: list[tuple[int, float]] = []
    mmf_pos = 0.0
    daily_net: list[float] = []
    daily_settled_net: list[float] = []
    daily_pos: list[float] = []
    daily_events: list[dict[str, Any]] = []

    total_gross = 0.0
    total_spread_drag = 0.0
    total_commission = 0.0
    total_turnover = 0.0
    settled_gross_total = 0.0
    accrued_unsettled_gross = 0.0
    post_window_weekend_accrual = 0.0
    buy_switches = 0
    sell_switches = 0
    early_redemptions = 0
    days_held = 0
    days_blocked_by_buy = 0
    days_blocked_by_cooldown = 0
    weighted_pos_days = 0.0
    pre_open_shortfalls: list[dict[str, Any]] = []

    quiet_days = config.min_hold_days

    for idx, day in enumerate(days):
        sod_cash = sod_cash_series[idx]
        eod_cash = eod_cash_series[idx]
        buy_cash = buy_cash_series[idx]
        unfilled_res = unfilled_res_series[idx]
        cal_days = accrual_days_series[idx]
        full_days = full_accrual_days_series[idx]
        next_sess = next_session_series[idx]

        free_sod = sod_cash - mmf_pos
        if buy_cash > 1e-9 and free_sod < buy_cash - 1e-6:
            pre_open_shortfalls.append(
                {
                    "day": day,
                    "pre_open_free_yuan": round(free_sod, 2),
                    "required_buy_yuan": round(buy_cash, 2),
                    "deficit_yuan": round(buy_cash - free_sod, 2),
                }
            )

        needed_cash = buy_cash + unfilled_res
        redeemed_today = False
        day_fric = 0.0

        def _redeem_naive(amount: float) -> None:
            nonlocal mmf_pos, total_spread_drag, total_commission, total_turnover
            nonlocal sell_switches, early_redemptions, redeemed_today, day_fric
            sell_amt = min(mmf_pos, _ceil_lot(amount, config.lot_yuan))
            if sell_amt <= 0:
                return
            redeemed_today = True
            rem = sell_amt
            had_early = False
            while rem > 1e-9 and mmf_lots:
                e_idx, e_amt = mmf_lots.pop()
                if config.min_hold_days > 0 and (idx - e_idx) < config.min_hold_days:
                    had_early = True
                if e_amt > rem + 1e-9:
                    mmf_lots.append((e_idx, e_amt - rem))
                    rem = 0.0
                else:
                    rem -= e_amt
            if had_early:
                early_redemptions += 1
            mmf_pos = max(0.0, mmf_pos - sell_amt)
            sp_cost = sell_amt * (config.spread_bps_per_switch / 10000.0)
            cm_cost = sell_amt * config.commission_rate
            total_spread_drag += sp_cost
            total_commission += cm_cost
            total_turnover += sell_amt
            day_fric += sp_cost + cm_cost
            sell_switches += 1

        if free_sod < needed_cash - 1e-9 and mmf_pos > 0:
            _redeem_naive(needed_cash - free_sod)

        usable_for_mmf = max(0.0, eod_cash - unfilled_res)
        if mmf_pos > usable_for_mmf + 1e-9:
            _redeem_naive(mmf_pos - usable_for_mmf)

        if buy_cash > 0.0 or redeemed_today:
            quiet_days = 0
            days_blocked_by_buy += 1
        else:
            quiet_days += 1

        avail_to_buy = usable_for_mmf - mmf_pos
        candidate_buy = _floor_lot(avail_to_buy, config.lot_yuan)
        if candidate_buy >= config.lot_yuan:
            if quiet_days >= config.min_hold_days:
                mmf_pos += candidate_buy
                mmf_lots.append((idx, candidate_buy))
                sp_cost = candidate_buy * (config.spread_bps_per_switch / 10000.0)
                cm_cost = candidate_buy * config.commission_rate
                total_spread_drag += sp_cost
                total_commission += cm_cost
                total_turnover += candidate_buy
                day_fric += sp_cost + cm_cost
                buy_switches += 1
            elif buy_cash == 0.0 and not redeemed_today:
                days_blocked_by_cooldown += 1

        if mmf_pos > 0:
            days_held += 1
        gross = mmf_pos * config.annual_rate * cal_days / config.day_count
        total_gross += gross
        weighted_pos_days += mmf_pos * cal_days
        if next_sess <= end_day:
            settled_gross_total += gross
            day_settled_net = gross - day_fric
        else:
            accrued_unsettled_gross += gross
            day_settled_net = -day_fric
            extra_wknd_days = max(0, full_days - cal_days)
            if extra_wknd_days > 0:
                post_window_weekend_accrual += mmf_pos * config.annual_rate * extra_wknd_days / config.day_count

        daily_net.append(gross - day_fric)
        daily_settled_net.append(day_settled_net)
        daily_pos.append(mmf_pos)
        daily_events.append(
            {
                "day": day,
                "pre_open_free_yuan": round(free_sod, 2),
                "buy_fill_yuan": round(buy_cash, 2),
                "unfilled_limit_reserved_yuan": round(unfilled_res, 2),
                "usable_for_mmf_yuan": round(usable_for_mmf, 2),
                "mmf_pos_yuan": round(mmf_pos, 2),
                "accrual_calendar_days": cal_days,
                "settled_in_window": (next_sess <= end_day),
                "daily_net_yuan": round(gross - day_fric, 4),
            }
        )

    total_friction = total_spread_drag + total_commission
    total_net = total_gross - total_friction
    settled_cash_interest = settled_gross_total - total_friction
    return {
        "daily_net": daily_net,
        "daily_settled_net": daily_settled_net,
        "daily_pos": daily_pos,
        "daily_events": daily_events,
        "total_gross": total_gross,
        "total_spread_drag": total_spread_drag,
        "total_commission": total_commission,
        "total_friction": total_friction,
        "total_net": total_net,
        "settled_cash_interest": settled_cash_interest,
        "accrued_unsettled_interest": accrued_unsettled_gross,
        "post_window_weekend_accrual": post_window_weekend_accrual,
        "total_turnover": total_turnover,
        "buy_switches": buy_switches,
        "sell_switches": sell_switches,
        "t1_prefund_switches": 0,
        "intraday_limit_t0_switches": 0,
        "switch_count": buy_switches + sell_switches,
        "early_redemptions": early_redemptions,
        "days_held": days_held,
        "days_blocked_by_buy": days_blocked_by_buy,
        "days_blocked_by_cooldown": days_blocked_by_cooldown,
        "weighted_pos_days": weighted_pos_days,
        "pre_open_shortfalls": pre_open_shortfalls,
        "intraday_limit_shortfalls": [],
    }


def simulate_money_etf_t0_causal(
    strategy_payload: Mapping[str, Any],
    records: Sequence[DailyCashRecord],
    config: MoneyEtfConfig,
    *,
    base_day: str,
    end_day: str,
    closed_by_year: Mapping[int, set[date]] | None = None,
    include_daily_log: bool = False,
) -> dict[str, Any]:
    """Model B: only the working buffer without intraday redemption is causal.

    - ``funding_mode == "t1_plan_prefund"`` is diagnostic only and requires T-1 plan logs on ``records``
      (fails closed with ``ValueError`` if absent!).
    - ``funding_mode == "working_cash_buffer"`` reserves ``working_cash_buffer_yuan`` at all
      times with zero future peeking and zero 14:55 pre-close estimation.
    - ``funding_mode == "naive_intraday_upper_bound"`` runs the non-causal diagnostic only
      (tagged ``is_causal=False, diagnostic_only=True``).
    """
    if config.funding_mode == "t1_plan_prefund" and (not records or not all(r.has_exact_plan_logs for r in records)):
        raise ValueError(
            "funding_mode='t1_plan_prefund' requires exact T-1 plan logs (plans-and-fills.json); "
            "refusing to peek at same-day fills."
        )

    closed = closed_by_year if closed_by_year is not None else official_days()
    days = [r.day for r in records]
    accrual_days = [money_etf_accrual_days(d, end_day=end_day, closed_by_year=closed) for d in days]
    full_accrual_days = [money_etf_accrual_days(d, end_day=None, closed_by_year=closed) for d in days]
    next_sessions = [next_official_trading_day(d, closed).isoformat() for d in days]
    total_cal_days = sum(accrual_days)
    n = len(records)
    is_causal = (config.funding_mode == "working_cash_buffer"
                 and not config.allow_intraday_t0_for_limits)

    def _run_sleeve(
        sod_s: Sequence[float],
        eod_s: Sequence[float],
        open_buy_s: Sequence[float],
        limit_buy_s: Sequence[float],
        buy_s: Sequence[float],
        unfilled_s: Sequence[float],
        next_open_s: Sequence[float],
        next_limit_s: Sequence[float],
        buf_yuan: float,
    ) -> dict[str, Any]:
        if config.funding_mode != "naive_intraday_upper_bound":
            return _simulate_money_etf_sleeve_causal(
                days=days,
                sod_cash_series=sod_s,
                eod_cash_series=eod_s,
                open_buy_series=open_buy_s,
                limit_buy_series=limit_buy_s,
                unfilled_res_series=unfilled_s,
                next_open_plan_series=next_open_s,
                next_limit_plan_series=next_limit_s,
                accrual_days_series=accrual_days,
                full_accrual_days_series=full_accrual_days,
                next_session_series=next_sessions,
                end_day=end_day,
                config=config,
                working_buffer_yuan=buf_yuan,
            )
        return _simulate_money_etf_sleeve_naive_diagnostic(
            days=days,
            sod_cash_series=sod_s,
            eod_cash_series=eod_s,
            buy_cash_series=buy_s,
            unfilled_res_series=unfilled_s,
            accrual_days_series=accrual_days,
            full_accrual_days_series=full_accrual_days,
            next_session_series=next_sessions,
            end_day=end_day,
            config=config,
        )

    if config.pooling_mode == "account_pooled":
        res = _run_sleeve(
            [r.sod_cash for r in records],
            [r.eod_cash for r in records],
            [r.open_buy_fill_cash for r in records],
            [r.limit_buy_fill_cash for r in records],
            [r.buy_fill_cash for r in records],
            [r.unfilled_limit_reserved for r in records],
            [r.next_day_planned_open_buy_budget for r in records],
            [r.next_day_planned_limit_buy_budget for r in records],
            config.working_cash_buffer_yuan,
        )
        daily_net = res["daily_net"]
        daily_settled_net = res["daily_settled_net"]
        daily_pos = res["daily_pos"]
        daily_events = res["daily_events"]
        total_gross = res["total_gross"]
        total_spread_drag = res["total_spread_drag"]
        total_commission = res["total_commission"]
        total_friction = res["total_friction"]
        total_net = res["total_net"]
        settled_cash_interest = res["settled_cash_interest"]
        accrued_unsettled_interest = res["accrued_unsettled_interest"]
        post_window_weekend_accrual = res["post_window_weekend_accrual"]
        total_turnover = res["total_turnover"]
        buy_switches = res["buy_switches"]
        sell_switches = res["sell_switches"]
        t1_prefund_switches = res["t1_prefund_switches"]
        intraday_limit_t0_switches = res["intraday_limit_t0_switches"]
        switch_count = res["switch_count"]
        early_redemptions = res["early_redemptions"]
        days_held = res["days_held"]
        days_blocked_by_buy = res["days_blocked_by_buy"]
        days_blocked_by_cooldown = res["days_blocked_by_cooldown"]
        weighted_pos_days = res["weighted_pos_days"]
        pre_open_shortfalls = res["pre_open_shortfalls"]
        intraday_limit_shortfalls = res["intraday_limit_shortfalls"]
    else:
        codes = list(records[0].eod_slot_cash.keys())
        per_slot_buf = config.working_cash_buffer_yuan / len(codes) if codes else 0.0
        daily_net = [0.0] * n
        daily_settled_net = [0.0] * n
        daily_pos = [0.0] * n
        daily_events = []
        total_gross = total_spread_drag = total_commission = total_friction = total_net = total_turnover = 0.0
        settled_cash_interest = accrued_unsettled_interest = post_window_weekend_accrual = 0.0
        buy_switches = sell_switches = t1_prefund_switches = intraday_limit_t0_switches = switch_count = 0
        early_redemptions = days_blocked_by_cooldown = 0
        weighted_pos_days = 0.0
        pre_open_shortfalls = []
        intraday_limit_shortfalls = []
        for code in codes:
            sres = _run_sleeve(
                [r.sod_slot_cash[code] for r in records],
                [r.eod_slot_cash[code] for r in records],
                [r.slot_open_buy_cash[code] for r in records],
                [r.slot_limit_buy_cash[code] for r in records],
                [r.slot_buy_cash[code] for r in records],
                [r.slot_unfilled_limit_reserved.get(code, 0.0) for r in records],
                [r.slot_next_day_planned_open_buy.get(code, 0.0) for r in records],
                [r.slot_next_day_planned_limit_buy.get(code, 0.0) for r in records],
                per_slot_buf,
            )
            for i in range(n):
                daily_net[i] += sres["daily_net"][i]
                daily_settled_net[i] += sres["daily_settled_net"][i]
                daily_pos[i] += sres["daily_pos"][i]
            total_gross += sres["total_gross"]
            total_spread_drag += sres["total_spread_drag"]
            total_commission += sres["total_commission"]
            total_friction += sres["total_friction"]
            total_net += sres["total_net"]
            settled_cash_interest += sres["settled_cash_interest"]
            accrued_unsettled_interest += sres["accrued_unsettled_interest"]
            post_window_weekend_accrual += sres["post_window_weekend_accrual"]
            total_turnover += sres["total_turnover"]
            buy_switches += sres["buy_switches"]
            sell_switches += sres["sell_switches"]
            t1_prefund_switches += sres["t1_prefund_switches"]
            intraday_limit_t0_switches += sres["intraday_limit_t0_switches"]
            switch_count += sres["switch_count"]
            early_redemptions += sres["early_redemptions"]
            days_blocked_by_cooldown += sres["days_blocked_by_cooldown"]
            weighted_pos_days += sres["weighted_pos_days"]
            for sf in sres["pre_open_shortfalls"]:
                pre_open_shortfalls.append(dict(sf, code=code))
            for sf in sres["intraday_limit_shortfalls"]:
                intraday_limit_shortfalls.append(dict(sf, code=code))
        days_held = sum(1 for p in daily_pos if p > 0)
        days_blocked_by_buy = sum(1 for r in records if r.has_buy_fill)

    cum_net = 0.0
    cum_net_by_day: dict[str, float] = {}
    cum_settled = 0.0
    cum_settled_by_day: dict[str, float] = {}
    for day, dn, dsn in zip(days, daily_net, daily_settled_net):
        cum_net += dn
        cum_net_by_day[day] = cum_net
        cum_settled += dsn
        cum_settled_by_day[day] = cum_settled

    avg_eod_cash = sum(r.eod_cash for r in records) / n
    avg_deployed = sum(daily_pos) / n
    avg_pos_weighted = weighted_pos_days / total_cal_days if total_cal_days > 0 else 0.0
    annualize_factor = config.day_count / total_cal_days if total_cal_days > 0 else 1.0

    net_yield_on_deployed = (
        (total_net / avg_pos_weighted) * annualize_factor * 100.0
        if avg_pos_weighted > 0
        else 0.0
    )
    net_yield_on_avg_cash = (
        (total_net / avg_eod_cash) * annualize_factor * 100.0
        if avg_eod_cash > 0
        else 0.0
    )
    round_trip_bps = 2.0 * (config.spread_bps_per_switch + config.commission_rate * 10000.0)
    daily_rate_bps = config.annual_rate * 10000.0 / config.day_count
    breakeven_calendar_days = round(round_trip_bps / daily_rate_bps, 2) if daily_rate_bps > 0 else None

    pre_open_shortfall_days = len({ev["day"] for ev in pre_open_shortfalls})
    intraday_limit_shortfall_days = len({ev["day"] for ev in intraday_limit_shortfalls})
    causal_shortfall_days = len({ev["day"] for ev in pre_open_shortfalls} | {ev["day"] for ev in intraday_limit_shortfalls})

    curves_summary = _apply_overlay_curves(
        strategy_payload, base_day, cum_net_by_day, cum_settled_by_day=cum_settled_by_day
    )

    out: dict[str, Any] = {
        "model": ("money_etf_t0_causal" if is_causal else "money_etf_t0_naive_diagnostic"
                  if config.funding_mode == "naive_intraday_upper_bound" else "money_etf_t0_timing_diagnostic"),
        "is_causal": is_causal,
        "diagnostic_only": (not is_causal),
        "funding_mode": config.funding_mode,
        "simulation_type": "rate_sensitivity_mechanism_simulation",
        "config": asdict(config),
        "total_accrual_calendar_days": total_cal_days,
        "round_trip_friction_bps": round(round_trip_bps, 2),
        "breakeven_hold_calendar_days": breakeven_calendar_days,
        "days_held": days_held,
        "days_blocked_by_buy_orders": days_blocked_by_buy,
        "days_blocked_by_cooldown": days_blocked_by_cooldown,
        "buy_switches": buy_switches,
        "sell_switches": sell_switches,
        "t1_prefund_switches": t1_prefund_switches,
        "intraday_limit_t0_switches": intraday_limit_t0_switches,
        "switch_count": switch_count,
        "early_redemption_count": early_redemptions,
        "pre_open_shortfall_days": pre_open_shortfall_days,
        "intraday_limit_shortfall_days": intraday_limit_shortfall_days,
        "causal_shortfall_days": causal_shortfall_days,
        "pre_open_shortfall_events": pre_open_shortfalls,
        "intraday_limit_shortfall_events": intraday_limit_shortfalls,
        "turnover_yuan": round(total_turnover, 2),
        "avg_deployed_principal_yuan": round(avg_deployed, 2),
        "avg_calendar_weighted_principal_yuan": round(avg_pos_weighted, 2),
        "total_gross_interest_yuan": round(total_gross, 4),
        "total_spread_drag_yuan": round(total_spread_drag, 4),
        "total_commission_yuan": round(total_commission, 4),
        "total_friction_yuan": round(total_friction, 4),
        "total_net_income_yuan": round(total_net, 4),
        "settled_cash_interest_yuan": round(settled_cash_interest, 4),
        "accrued_unsettled_interest_yuan": round(accrued_unsettled_interest, 4),
        "post_window_weekend_accrual_yuan": round(post_window_weekend_accrual, 4),
        "friction_share_of_gross_pct": round(total_friction / total_gross * 100.0, 2) if total_gross > 0 else 0.0,
        "net_annualized_yield_on_deployed_pct": round(net_yield_on_deployed, 4),
        "net_annualized_yield_on_avg_cash_pct": round(net_yield_on_avg_cash, 4),
        **curves_summary,
    }
    if include_daily_log:
        if daily_events:
            out["daily_log"] = daily_events
        else:
            out["daily_log"] = [
                {
                    "day": r.day,
                    "eod_cash_yuan": round(r.eod_cash, 2),
                    "unfilled_limit_reserved_yuan": round(r.unfilled_limit_reserved, 2),
                    "mmf_pos_yuan": round(pos, 2),
                    "accrual_calendar_days": cal_d,
                    "daily_net_yuan": round(dn, 4),
                }
                for r, pos, cal_d, dn in zip(records, daily_pos, accrual_days, daily_net)
            ]
    return out


# Backwards-compatible alias pointing to the upgraded causal/configurable engine
simulate_money_etf_t0 = simulate_money_etf_t0_causal


def load_replay_inputs(
    replay_5_path: Path,
    replay_q006_path: Path,
    q006_plans_path: Path,
    *,
    expected_replay_5_sha256: str | None = EXPECTED_REPLAY_1Y_SHA256,
) -> dict[str, Any]:
    """Load read-only replay inputs, verify SHA-256, and cross-check Q001-Q005 identity."""
    replay_5_hash = sha256_file(replay_5_path)
    if expected_replay_5_sha256 and replay_5_hash != expected_replay_5_sha256:
        raise ValueError(
            f"replay-1y.json SHA-256 mismatch: got {replay_5_hash}, expected {expected_replay_5_sha256}"
        )
    replay_q006_hash = sha256_file(replay_q006_path)
    q006_plans_hash = sha256_file(q006_plans_path)

    with replay_5_path.open("r", encoding="utf-8") as f:
        replay_5 = json.load(f)
    with replay_q006_path.open("r", encoding="utf-8") as f:
        replay_q006 = json.load(f)
    with q006_plans_path.open("r", encoding="utf-8") as f:
        q006_plans = json.load(f)

    for sid, s5 in replay_5["strategies"].items():
        s6 = replay_q006["strategies"].get(sid)
        if s6 is None:
            raise ValueError(f"Missing {sid} in {replay_q006_path}")
        if s5["daily"] != s6["daily"] or s5["fills"] != s6["fills"]:
            raise ValueError(f"Strategy {sid} differs between replay-1y.json and replay-1y-q006.json")

    strategies = {
        **{sid: copy.deepcopy(replay_5["strategies"][sid]) for sid in replay_5["strategies"]},
        "Q006_COMBINED_V1": copy.deepcopy(replay_q006["strategies"]["Q006_COMBINED_V1"]),
    }

    return {
        "base_day": replay_5["base_day"],
        "start_day": replay_5["start_day"],
        "end_day": replay_5["end_day"],
        "sessions": int(replay_5["sessions"]),
        "initial_cash": float(replay_5["initial_cash"]),
        "strategies": strategies,
        "q006_plans": q006_plans["plans"],
        "input_hashes": {
            "replay_1y_json": replay_5_hash,
            "replay_1y_q006_json": replay_q006_hash,
            "q006_plans_and_fills_json": q006_plans_hash,
        },
    }


def build_repo_scenarios() -> list[tuple[str, RepoConfig]]:
    """Construct Model A (1-day reverse repo) rate grid and structural mechanism contrasts."""
    repo_scenarios: list[tuple[str, RepoConfig]] = []
    for rate in REPO_RATE_GRID:
        pct = f"{rate * 100:.1f}pct"
        repo_scenarios.append(
            (
                f"repo_1d_pooled_{pct}",
                RepoConfig(
                    annual_rate=rate,
                    lot_yuan=REPO_LOT_YUAN,
                    fee_rate=REPO_FEE_RATE_1D,
                    pooling_mode="account_pooled",
                    sweep_timing="post_close_1500_1530",
                    label=f"1D逆回购·账户归集·15:00-15:30·{rate*100:.1f}%",
                ),
            )
        )
    repo_scenarios.extend(
        [
            (
                "repo_1d_perslot_1.5pct",
                RepoConfig(
                    annual_rate=0.015,
                    lot_yuan=REPO_LOT_YUAN,
                    fee_rate=REPO_FEE_RATE_1D,
                    pooling_mode="per_slot_isolated",
                    sweep_timing="post_close_1500_1530",
                    label="1D逆回购·分格隔离(1k取整)·1.5%",
                ),
            ),
            (
                "repo_1d_preclose1450_1.5pct",
                RepoConfig(
                    annual_rate=0.015,
                    lot_yuan=REPO_LOT_YUAN,
                    fee_rate=REPO_FEE_RATE_1D,
                    pooling_mode="account_pooled",
                    sweep_timing="pre_close_1450",
                    label="1D逆回购·14:50扣未成限价预留·1.5%",
                ),
            ),
            (
                "repo_1d_withdrawable_only_1.5pct",
                RepoConfig(
                    annual_rate=0.015,
                    lot_yuan=REPO_LOT_YUAN,
                    fee_rate=REPO_FEE_RATE_1D,
                    pooling_mode="account_pooled",
                    sweep_timing="withdrawable_only",
                    label="1D逆回购·仅可取资金(扣T日卖出款)·1.5%",
                ),
            ),
            (
                "repo_1d_skip_buydays_1.5pct",
                RepoConfig(
                    annual_rate=0.015,
                    lot_yuan=REPO_LOT_YUAN,
                    fee_rate=REPO_FEE_RATE_1D,
                    pooling_mode="account_pooled",
                    sweep_timing="post_close_1500_1530",
                    skip_buy_days=True,
                    label="1D逆回购·买入日停做压力测试·1.5%",
                ),
            ),
        ]
    )
    return repo_scenarios


def build_money_etf_scenarios_for_strategy(
    strategy_id: str,
    *,
    has_plan_logs: bool,
) -> tuple[list[tuple[str, MoneyEtfConfig]], list[tuple[str, MoneyEtfConfig]]]:
    """Construct primary strict-causal Model B scenarios and non-causal diagnostics."""
    buf = DEFAULT_WORKING_CASH_BUFFERS.get(strategy_id, 20000.0)
    buf_k = f"{int(buf // 1000)}k"
    causal_scenarios: list[tuple[str, MoneyEtfConfig]] = []

    # 1) Primary strict-causal working-cash-buffer grid (100% zero-plan-log causal for ALL 6 strategies)
    for spread_bps in MONEY_ETF_SPREAD_GRID_BPS:
        sp_tag = f"{int(spread_bps)}bp" if spread_bps.is_integer() else f"{spread_bps}bp"
        for rate in MONEY_ETF_RATE_GRID:
            pct = f"{rate * 100:.1f}pct"
            causal_scenarios.append(
                (
                    f"mmf_causal_buf_10k_mh5_{sp_tag}_{pct}",
                    MoneyEtfConfig(
                        annual_rate=rate,
                        lot_yuan=MONEY_ETF_LOT_YUAN_10K,
                        spread_bps_per_switch=spread_bps,
                        commission_rate=0.0,
                        min_hold_days=5,
                        pooling_mode="account_pooled",
                        funding_mode="working_cash_buffer",
                        working_cash_buffer_yuan=buf,
                        allow_intraday_t0_for_limits=False,
                        label=f"因果T+0货基·常备缓冲{buf_k}·1万手·防抖5日·单边{sp_tag}·{rate*100:.1f}%",
                    ),
                )
            )

    # 2) Anti-churn & small-lot contrasts under strict causal working-cash-buffer (1.5% ref)
    causal_scenarios.extend(
        [
            (
                "mmf_causal_buf_10k_mh0_1bp_1.5pct",
                MoneyEtfConfig(
                    annual_rate=0.015,
                    lot_yuan=MONEY_ETF_LOT_YUAN_10K,
                    spread_bps_per_switch=1.0,
                    commission_rate=0.0,
                    min_hold_days=0,
                    pooling_mode="account_pooled",
                    funding_mode="working_cash_buffer",
                    working_cash_buffer_yuan=buf,
                    allow_intraday_t0_for_limits=False,
                    label=f"因果T+0货基·常备缓冲{buf_k}·1万手·无防抖(0日)·单边1bp·1.5%",
                ),
            ),
            (
                "mmf_causal_buf_10k_mh0_2bp_1.5pct",
                MoneyEtfConfig(
                    annual_rate=0.015,
                    lot_yuan=MONEY_ETF_LOT_YUAN_10K,
                    spread_bps_per_switch=2.0,
                    commission_rate=0.0,
                    min_hold_days=0,
                    pooling_mode="account_pooled",
                    funding_mode="working_cash_buffer",
                    working_cash_buffer_yuan=buf,
                    allow_intraday_t0_for_limits=False,
                    label=f"因果T+0货基·常备缓冲{buf_k}·1万手·无防抖(0日)·单边2bp·1.5%",
                ),
            ),
            (
                "mmf_causal_buf_100_mh5_1.5bp_1.5pct",
                MoneyEtfConfig(
                    annual_rate=0.015,
                    lot_yuan=MONEY_ETF_LOT_YUAN_100,
                    spread_bps_per_switch=1.5,
                    commission_rate=0.0,
                    min_hold_days=5,
                    pooling_mode="account_pooled",
                    funding_mode="working_cash_buffer",
                    working_cash_buffer_yuan=buf,
                    allow_intraday_t0_for_limits=False,
                    label=f"因果T+0货基·常备缓冲{buf_k}·百元小手·防抖5日·单边1.5bp·1.5%",
                ),
            ),
        ]
    )

    timing_diagnostics = []
    # 3) Q004 diagnostic: 0 opening buys -> intraday T+0 sell for dip limits ONLY
    if strategy_id == "Q004_LEFT_D_BATCH":
        timing_diagnostics.append(
            (
                "mmf_diag_intradaylim_10k_mh5_1bp_1.5pct",
                MoneyEtfConfig(
                    annual_rate=0.015,
                    lot_yuan=MONEY_ETF_LOT_YUAN_10K,
                    spread_bps_per_switch=1.0,
                    commission_rate=0.0,
                    min_hold_days=5,
                    pooling_mode="account_pooled",
                    funding_mode="working_cash_buffer",
                    working_cash_buffer_yuan=0.0,
                    allow_intraday_t0_for_limits=True,
                    label="事后对照货基·Q004零开盘买·盘中限价T+0赎回·1万手·单边1bp·1.5%",
                ),
            )
        )

    # 4) Exact T-1 plan pre-funding grid when exact plan logs exist (Q006)
    if has_plan_logs:
        for spread_bps in MONEY_ETF_SPREAD_GRID_BPS:
            sp_tag = f"{int(spread_bps)}bp" if spread_bps.is_integer() else f"{spread_bps}bp"
            for rate in MONEY_ETF_RATE_GRID:
                pct = f"{rate * 100:.1f}pct"
                timing_diagnostics.append(
                    (
                        f"mmf_diag_t1plan_10k_mh5_{sp_tag}_{pct}",
                        MoneyEtfConfig(
                            annual_rate=rate,
                            lot_yuan=MONEY_ETF_LOT_YUAN_10K,
                            spread_bps_per_switch=spread_bps,
                            commission_rate=0.0,
                            min_hold_days=5,
                            pooling_mode="account_pooled",
                            funding_mode="t1_plan_prefund",
                            open_gap_buffer_pct=DEFAULT_OPEN_GAP_BUFFER_PCT,
                            etf_fee_reserve_rate=DEFAULT_ETF_FEE_RESERVE_RATE,
                            allow_intraday_t0_for_limits=False,
                            label=f"事后对照货基·T-1计划预留(+5%跳空)·1万手·防抖5日·单边{sp_tag}·{rate*100:.1f}%",
                        ),
                    )
                )
        timing_diagnostics.append(
            (
                "mmf_diag_t1plan_limt0_10k_mh5_1bp_1.5pct",
                MoneyEtfConfig(
                    annual_rate=0.015,
                    lot_yuan=MONEY_ETF_LOT_YUAN_10K,
                    spread_bps_per_switch=1.0,
                    commission_rate=0.0,
                    min_hold_days=5,
                    pooling_mode="account_pooled",
                    funding_mode="t1_plan_prefund",
                    open_gap_buffer_pct=DEFAULT_OPEN_GAP_BUFFER_PCT,
                    etf_fee_reserve_rate=DEFAULT_ETF_FEE_RESERVE_RATE,
                    allow_intraday_t0_for_limits=True,
                    label="事后对照货基·T-1预留开盘买+盘中限价T+0·1万手·单边1bp·1.5%",
                ),
            )
        )

    # 5) Non-causal diagnostic scenarios (strictly labeled diagnostic_only=True for before/after diff)
    naive_diagnostics: list[tuple[str, MoneyEtfConfig]] = [
        (
            "mmf_naive_diag_10k_mh5_1bp_1.5pct",
            MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=MONEY_ETF_LOT_YUAN_10K,
                spread_bps_per_switch=1.0,
                commission_rate=0.0,
                min_hold_days=5,
                pooling_mode="account_pooled",
                funding_mode="naive_intraday_upper_bound",
                label="[非因果诊断上界]旧版事后日内赎回·1万手·防抖5日·单边1bp·1.5%",
            ),
        ),
        (
            "mmf_naive_diag_10k_mh5_2bp_1.5pct",
            MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=MONEY_ETF_LOT_YUAN_10K,
                spread_bps_per_switch=2.0,
                commission_rate=0.0,
                min_hold_days=5,
                pooling_mode="account_pooled",
                funding_mode="naive_intraday_upper_bound",
                label="[非因果诊断上界]旧版事后日内赎回·1万手·防抖5日·单边2bp·1.5%",
            ),
        ),
        (
            "mmf_naive_diag_10k_mh0_1bp_1.5pct",
            MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=MONEY_ETF_LOT_YUAN_10K,
                spread_bps_per_switch=1.0,
                commission_rate=0.0,
                min_hold_days=0,
                pooling_mode="account_pooled",
                funding_mode="naive_intraday_upper_bound",
                label="[非因果诊断上界]旧版事后日内赎回·1万手·无防抖(0日)·单边1bp·1.5%",
            ),
        ),
    ]
    return causal_scenarios, naive_diagnostics + timing_diagnostics


def run_cash_management_study(
    replay_5_path: Path,
    replay_q006_path: Path,
    q006_plans_path: Path,
    out_dir: Path | None = None,
    *,
    expected_replay_5_sha256: str | None = EXPECTED_REPLAY_1Y_SHA256,
) -> dict[str, Any]:
    """Execute the full Q001-Q006 idle cash decomposition & causal overlay sensitivity study."""
    loaded = load_replay_inputs(
        replay_5_path,
        replay_q006_path,
        q006_plans_path,
        expected_replay_5_sha256=expected_replay_5_sha256,
    )
    closed = official_days()
    base_day = loaded["base_day"]
    end_day = loaded["end_day"]
    initial_cash = loaded["initial_cash"]
    strategies = loaded["strategies"]

    pre_digests = {sid: strategy_baseline_digest(strategies[sid]) for sid in STRATEGY_ORDER}
    repo_scenarios = build_repo_scenarios()

    sample_days = [d["day"] for d in strategies["Q006_COMBINED_V1"]["daily"]]
    occ_entries = [repo_1d_occupancy(d, closed) for d in sample_days]
    multi_day_occ = [e for e in occ_entries if e["occupancy_days"] > 1]
    holiday_occ = [e for e in occ_entries if e["occupancy_days"] > 3]
    mmf_cal_days = [money_etf_accrual_days(d, end_day=end_day, closed_by_year=closed) for d in sample_days]

    calendar_summary = {
        "base_day": base_day,
        "start_day": loaded["start_day"],
        "end_day": end_day,
        "sessions": loaded["sessions"],
        "repo_1d_total_occupancy_days": sum(e["occupancy_days"] for e in occ_entries),
        "repo_1d_settled_occupancy_days": sum(e["occupancy_days"] for e in occ_entries if e["available_day"] <= end_day),
        "repo_1d_unsettled_occupancy_days": sum(e["occupancy_days"] for e in occ_entries if e["available_day"] > end_day),
        "money_etf_total_accrual_days": sum(mmf_cal_days),
        "repo_multi_day_sessions_gt1": len(multi_day_occ),
        "repo_holiday_sessions_gt3": holiday_occ,
    }

    per_strategy_out: dict[str, Any] = {}
    csv_rows: list[dict[str, Any]] = []
    causal_scenarios_checked = 0

    def _append_csv_row(
        sid: str,
        label: str,
        scen_id: str,
        model_name: str,
        is_causal: bool,
        funding_mode: str,
        pooling_mode: str,
        rate_pct: float,
        lot_yuan: float,
        spread_bps: float,
        min_hold: int,
        buf_yuan: float,
        decomp: Mapping[str, Any],
        res: Mapping[str, Any] | None,
        wd_base_m: Mapping[str, Any],
        raw_base_m: Mapping[str, Any],
    ) -> None:
        if res is None:
            csv_rows.append(
                {
                    "strategy_id": sid,
                    "label": label,
                    "scenario_id": scen_id,
                    "model": model_name,
                    "is_causal": True,
                    "funding_mode": "n/a",
                    "pooling_mode": "n/a",
                    "annual_rate_pct": 0.0,
                    "lot_yuan": 0.0,
                    "spread_bps_per_switch": 0.0,
                    "min_hold_days": 0,
                    "working_cash_buffer_yuan": 0.0,
                    "causal_shortfall_days": 0,
                    "avg_eod_cash_yuan": decomp["avg_eod_cash_yuan"],
                    "avg_eod_cash_pct": decomp["avg_eod_cash_pct"],
                    "fully_flat_days": decomp["fully_flat_days"],
                    "days_blocked_by_buy_orders": decomp["buy_fill_days"],
                    "avg_deployed_principal_yuan": 0.0,
                    "switch_count": 0,
                    "turnover_yuan": 0.0,
                    "total_gross_interest_yuan": 0.0,
                    "total_friction_yuan": 0.0,
                    "total_net_income_yuan": 0.0,
                    "settled_cash_interest_yuan": 0.0,
                    "accrued_unsettled_interest_yuan": 0.0,
                    "post_window_weekend_accrual_yuan": 0.0,
                    "net_yield_on_deployed_pct": 0.0,
                    "net_yield_on_avg_cash_pct": 0.0,
                    "base_return_wd_pct": wd_base_m["return_pct"],
                    "overlay_return_wd_pct": wd_base_m["return_pct"],
                    "return_delta_wd_pct": 0.0,
                    "base_sharpe_wd": wd_base_m["daily_sharpe_annualized_252_rf0"],
                    "overlay_sharpe_wd": wd_base_m["daily_sharpe_annualized_252_rf0"],
                    "sharpe_delta_wd": 0.0,
                    "base_mdd_wd_pct": wd_base_m["max_drawdown_pct"],
                    "overlay_mdd_wd_pct": wd_base_m["max_drawdown_pct"],
                    "mdd_delta_wd_pct": 0.0,
                    "base_return_raw_pct": raw_base_m["return_pct"],
                    "overlay_return_raw_pct": raw_base_m["return_pct"],
                    "return_delta_raw_pct": 0.0,
                    "end_equity_wd_yuan": round(wd_base_m["end_equity"], 2),
                }
            )
            return
        csv_rows.append(
            {
                "strategy_id": sid,
                "label": label,
                "scenario_id": scen_id,
                "model": model_name,
                "is_causal": is_causal,
                "funding_mode": funding_mode,
                "pooling_mode": pooling_mode,
                "annual_rate_pct": rate_pct,
                "lot_yuan": lot_yuan,
                "spread_bps_per_switch": spread_bps,
                "min_hold_days": min_hold,
                "working_cash_buffer_yuan": buf_yuan,
                "causal_shortfall_days": int(res.get("causal_shortfall_days", 0)),
                "avg_eod_cash_yuan": decomp["avg_eod_cash_yuan"],
                "avg_eod_cash_pct": decomp["avg_eod_cash_pct"],
                "fully_flat_days": decomp["fully_flat_days"],
                "days_blocked_by_buy_orders": res["days_blocked_by_buy_orders"],
                "avg_deployed_principal_yuan": res["avg_deployed_principal_yuan"],
                "switch_count": res["switch_count"],
                "turnover_yuan": res["turnover_yuan"],
                "total_gross_interest_yuan": res["total_gross_interest_yuan"],
                "total_friction_yuan": res["total_friction_yuan"],
                "total_net_income_yuan": res["total_net_income_yuan"],
                "settled_cash_interest_yuan": res["settled_cash_interest_yuan"],
                "accrued_unsettled_interest_yuan": res["accrued_unsettled_interest_yuan"],
                "post_window_weekend_accrual_yuan": res.get("post_window_weekend_accrual_yuan", 0.0),
                "net_yield_on_deployed_pct": res["net_annualized_yield_on_deployed_pct"],
                "net_yield_on_avg_cash_pct": res["net_annualized_yield_on_avg_cash_pct"],
                "base_return_wd_pct": res["baseline_with_dividends"]["return_pct"],
                "overlay_return_wd_pct": res["overlay_with_dividends"]["return_pct"],
                "return_delta_wd_pct": res["delta_with_dividends"]["return_delta_pct"],
                "base_sharpe_wd": res["baseline_with_dividends"]["daily_sharpe_annualized_252_rf0"],
                "overlay_sharpe_wd": res["overlay_with_dividends"]["daily_sharpe_annualized_252_rf0"],
                "sharpe_delta_wd": res["delta_with_dividends"]["sharpe_delta"],
                "base_mdd_wd_pct": res["baseline_with_dividends"]["max_drawdown_pct"],
                "overlay_mdd_wd_pct": res["overlay_with_dividends"]["max_drawdown_pct"],
                "mdd_delta_wd_pct": res["delta_with_dividends"]["max_drawdown_delta_pct"],
                "base_return_raw_pct": res["baseline_raw"]["return_pct"],
                "overlay_return_raw_pct": res["overlay_raw"]["return_pct"],
                "return_delta_raw_pct": res["delta_raw"]["return_delta_pct"],
                "end_equity_wd_yuan": round(res["overlay_with_dividends"]["end_equity"], 2),
            }
        )

    for sid in STRATEGY_ORDER:
        spayload = strategies[sid]
        label = str(spayload["label"])
        plans = loaded["q006_plans"] if sid == "Q006_COMBINED_V1" else None
        records = reconstruct_daily_cash_records(
            spayload,
            codes=DEFAULT_CODES,
            initial_slot_cash=initial_cash / len(DEFAULT_CODES),
            plans=plans,
        )
        decomp = decompose_cash_availability(
            sid,
            label,
            records,
            initial_cash=initial_cash,
            has_plan_logs=(plans is not None),
        )

        wd_base_m = compute_curve_metrics(spayload["with_dividends"]["equity_by_day"])
        raw_base_m = compute_curve_metrics(spayload["equity_by_day"])

        _append_csv_row(
            sid, label, "baseline_0pct", "baseline_0pct", True, "n/a", "n/a",
            0.0, 0.0, 0.0, 0, 0.0, decomp, None, wd_base_m, raw_base_m,
        )

        repo_results: dict[str, Any] = {}
        for scen_id, cfg in repo_scenarios:
            res = simulate_overnight_repo_1d(
                spayload,
                records,
                cfg,
                base_day=base_day,
                closed_by_year=closed,
            )
            repo_results[scen_id] = res
            _append_csv_row(
                sid, label, scen_id, "overnight_repo_1d", res["is_causal"], cfg.sweep_timing, cfg.pooling_mode,
                round(cfg.annual_rate * 100.0, 2), cfg.lot_yuan, 0.0, 0, 0.0,
                decomp, res, wd_base_m, raw_base_m,
            )

        causal_mmf_scenarios, naive_mmf_diagnostics = build_money_etf_scenarios_for_strategy(
            sid, has_plan_logs=(plans is not None)
        )
        mmf_causal_results: dict[str, Any] = {}
        for scen_id, cfg in causal_mmf_scenarios:
            res = simulate_money_etf_t0_causal(
                spayload,
                records,
                cfg,
                base_day=base_day,
                end_day=end_day,
                closed_by_year=closed,
            )
            assert res["is_causal"] and not res["diagnostic_only"]
            # Fail-closed P1-03 assertion: strict causal scenarios MUST have ZERO pre-open or limit shortfalls!
            if res["causal_shortfall_days"] != 0:
                raise AssertionError(
                    f"Causal shortfall detected in {sid}/{scen_id}: "
                    f"pre_open={res['pre_open_shortfall_events']}, limit={res['intraday_limit_shortfall_events']}"
                )
            causal_scenarios_checked += 1
            mmf_causal_results[scen_id] = res
            _append_csv_row(
                sid, label, scen_id, "money_etf_t0_causal", True, cfg.funding_mode, cfg.pooling_mode,
                round(cfg.annual_rate * 100.0, 2), cfg.lot_yuan, cfg.spread_bps_per_switch,
                cfg.min_hold_days, cfg.working_cash_buffer_yuan, decomp, res, wd_base_m, raw_base_m,
            )

        timing_results: dict[str, Any] = {}
        mmf_naive_results: dict[str, Any] = {}
        for scen_id, cfg in naive_mmf_diagnostics:
            res = simulate_money_etf_t0_causal(
                spayload,
                records,
                cfg,
                base_day=base_day,
                end_day=end_day,
                closed_by_year=closed,
            )
            assert res["diagnostic_only"] and not res["is_causal"]
            dest = mmf_naive_results if cfg.funding_mode == "naive_intraday_upper_bound" else timing_results
            dest[scen_id] = res
            _append_csv_row(
                sid, label, scen_id, res["model"], False, cfg.funding_mode, cfg.pooling_mode,
                round(cfg.annual_rate * 100.0, 2), cfg.lot_yuan, cfg.spread_bps_per_switch,
                cfg.min_hold_days, cfg.working_cash_buffer_yuan, decomp, res, wd_base_m, raw_base_m,
            )

        per_strategy_out[sid] = {
            "label": label,
            "baseline_0pct_with_dividends": wd_base_m,
            "baseline_0pct_raw": raw_base_m,
            "baseline_digest": pre_digests[sid],
            "decomposition": decomp,
            "overnight_repo_1d": repo_results,
            "money_etf_t0_causal": mmf_causal_results,
            "money_etf_t0_naive_diagnostic": mmf_naive_results,
            "money_etf_t0_timing_diagnostic": timing_results,
        }

    # Verify strict 0%-interest baseline immutability & input file hash integrity post-run
    post_digests = {sid: strategy_baseline_digest(strategies[sid]) for sid in STRATEGY_ORDER}
    if pre_digests != post_digests:
        raise RuntimeError("Baseline immutability check failed: strategy payload was mutated")

    post_replay_5_hash = sha256_file(replay_5_path)
    if post_replay_5_hash != loaded["input_hashes"]["replay_1y_json"]:
        raise RuntimeError("Input integrity check failed: replay-1y.json changed during study")

    result = {
        "kind": "idle_cash_management_offline_study",
        "remediation_version": "P1-03_causal_v3",
        "simulation_type": "rate_sensitivity_mechanism_simulation",
        "disclaimer": SIMULATION_DISCLAIMER,
        "window": calendar_summary,
        "initial_cash_yuan": initial_cash,
        "input_verification": {
            "pre_hashes": loaded["input_hashes"],
            "post_replay_1y_sha256": post_replay_5_hash,
            "replay_1y_sha256_matched_expected": (
                expected_replay_5_sha256 is None or post_replay_5_hash == expected_replay_5_sha256
            ),
            "baseline_immutability_verified": True,
            "original_five_cross_file_matched": True,
            "causal_mmf_scenarios_checked": causal_scenarios_checked,
            "causal_mmf_zero_shortfalls_verified": True,
        },
        "assumptions": {
            "repo_1d": {
                "instrument": "SSE GC001 (204001) / SZSE R-001 (131810)",
                "lot_yuan": REPO_LOT_YUAN,
                "fee_rate_per_trade": REPO_FEE_RATE_1D,
                "day_count": REPO_DAY_COUNT,
                "occupancy_rule": "2017年5月后实际占款天数=(到期交收日T2 - 首次交收日T1).days，依赖 etf_monitor.calendar.official_days()",
                "availability_window": "T日15:00-15:30可用资金拆出，T+1日开盘本息可用(可买ETF)，T+2日可取",
                "period_end_settlement_split": "available_day<=end_day计入已结算现金息(364天)，2026-12-25拆出次周一交收计入未结算应计息(1天)",
                "rate_grid_pct": [round(r * 100.0, 2) for r in REPO_RATE_GRID],
            },
            "money_etf_t0_causal": {
                "instrument": "场内T+0货币ETF（如511880银华日利/511990华宝添益风格）",
                "primary_lot_yuan": MONEY_ETF_LOT_YUAN_10K,
                "small_unit_reference_lot_yuan": MONEY_ETF_LOT_YUAN_100,
                "spread_grid_bps_per_switch": list(MONEY_ETF_SPREAD_GRID_BPS),
                "default_commission_rate": 0.0,
                "default_min_hold_days": 5,
                "causal_funding_modes": {
                    "working_cash_buffer": "开盘买入后、限价成交前按期初现金减开盘买入、累计费用和已知限价预算调整，忽略当日卖出款。Q001/Q003/Q006=2万、Q002/Q005=2.5万、Q004=1万",
                },
                "timing_diagnostics_only": {
                    "t1_plan_prefund": "使用收盘后计划模拟收盘前赎回，含前视",
                    "allow_intraday_t0_for_limits": "缺少盘中可用时刻，仅事后诊断",
                },
                "upfront_fee_reservation": "买入按 lot*(1+friction_rate) 预留费率，赎回按 lot*(1-friction_rate) 计算净得款",
                "accrual_rule": "算头不算尾；期末分离已结算息(364天)、窗口内未结算应计息(12-25当日1天)及窗口外周末备忘(12-26..27两天，不计入全年收益)",
                "trading_window": "09:30-15:00（禁止事后用T日盘中卖货基倒推T日09:30开盘买单资金）",
                "rate_grid_pct": [round(r * 100.0, 2) for r in MONEY_ETF_RATE_GRID],
            },
        },
        "strategies": per_strategy_out,
    }

    if out_dir is not None:
        out_dir.mkdir(parents=True, exist_ok=True)
        json_path = out_dir / "cash-study-1y.json"
        csv_path = out_dir / "summary.csv"
        json_path.write_text(
            json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2) + "\n",
            encoding="utf-8",
        )
        fieldnames = list(csv_rows[0].keys())
        with csv_path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(csv_rows)

    return result


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline idle cash management causal sensitivity & mechanism study.")
    parser.add_argument(
        "--replay-5",
        type=Path,
        default=Path("data/pf-release-20261226/replay-1y.json"),
        help="Path to Q001-Q005 replay-1y.json",
    )
    parser.add_argument(
        "--replay-q006",
        type=Path,
        default=Path("data/q006-v1/replay-1y-q006.json"),
        help="Path to Q006 replay-1y-q006.json",
    )
    parser.add_argument(
        "--q006-plans",
        type=Path,
        default=Path("data/q006-v1/plans-and-fills.json"),
        help="Path to Q006 plans-and-fills.json",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("data/cash-mgmt-study"),
        help="Output directory for cash-study-1y.json and summary.csv",
    )
    args = parser.parse_args(argv)
    result = run_cash_management_study(
        args.replay_5,
        args.replay_q006,
        args.q006_plans,
        args.out_dir,
    )
    print(
        f"Study complete ({result['remediation_version']}): "
        f"{result['window']['start_day']}..{result['window']['end_day']} "
        f"({result['window']['sessions']} sessions, "
        f"repo_occ={result['window']['repo_1d_total_occupancy_days']}d "
        f"[settled={result['window']['repo_1d_settled_occupancy_days']}d, "
        f"unsettled={result['window']['repo_1d_unsettled_occupancy_days']}d], "
        f"mmf_cal={result['window']['money_etf_total_accrual_days']}d)"
    )
    print(
        f"replay-1y.json SHA-256 verified: {result['input_verification']['post_replay_1y_sha256']} | "
        f"causal MMF scenarios checked={result['input_verification']['causal_mmf_scenarios_checked']} (0 shortfalls)"
    )
    for sid in STRATEGY_ORDER:
        s = result["strategies"][sid]
        r15 = s["overnight_repo_1d"]["repo_1d_pooled_1.5pct"]
        mbuf = s["money_etf_t0_causal"]["mmf_causal_buf_10k_mh5_1bp_1.5pct"]
        mnaive = s["money_etf_t0_naive_diagnostic"]["mmf_naive_diag_10k_mh5_1bp_1.5pct"]
        extra = ""
        if "mmf_diag_t1plan_10k_mh5_1bp_1.5pct" in s["money_etf_t0_timing_diagnostic"]:
            mt1 = s["money_etf_t0_timing_diagnostic"]["mmf_diag_t1plan_10k_mh5_1bp_1.5pct"]
            extra = f" | DiagnosticT1Plan1.5%: net={mt1['total_net_income_yuan']:.2f}(sf=0)"
        print(
            f"  {sid:28s} | Repo1.5%: net={r15['total_net_income_yuan']:6.2f}(set={r15['settled_cash_interest_yuan']:6.2f},accr={r15['accrued_unsettled_interest_yuan']:.2f}) "
            f"| CausalBuf1.5%: net={mbuf['total_net_income_yuan']:6.2f}(sf=0) "
            f"| OldNaive1.5%: net={mnaive['total_net_income_yuan']:6.2f}(sf={mnaive['pre_open_shortfall_days']}d){extra}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

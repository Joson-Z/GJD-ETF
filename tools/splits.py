"""Offline corporate-action and ETF share-split reconciler (zero network dependency).

Addresses S1 & S2:
- Distinguishes genuine institutional share creation from corporate splits/merges by requiring
  price jump (`prev_close / cur_open` outside `[0.68, 1.45]`) AND inverse share jump (`T-1` or `T`)
  to cross-confirm within tolerance, supporting non-integer conversion ratios (e.g. 1:2.5, 1:3.2).
- Never falsely triggers on 10% or 20% daily limit-up/down gaps (`1 / 0.80 = 1.25 < 1.45`).
  Known boundary: mild conversion ratios inside `[0.68, 1.45]` (e.g. `1:1.3`) overlap the 20% price-limit
  band and are NOT auto-inferred; pass `explicit_actions={price_day: factor}` for such events.
- Refuses to guess silently (`UnresolvedCorporateActionError`) when price jumps >32% without
  confirming share jump or explicit corporate-action entry (e.g. stocks or missing share rows).
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Mapping


class UnresolvedCorporateActionError(ValueError):
    """Raised when an extreme overnight price jump lacks confirming share split or explicit factor."""


@dataclass(frozen=True)
class OhlcvBar:
    code: str
    timestamp: str        # YYYY-MM-DD or YYYY-MM-DD HH:MM:SS
    open: float
    high: float
    low: float
    close: float
    volume: float         # shares
    amount: float = 0.0   # RMB yuan
    shares: float | None = None  # total ETF shares outstanding (daily)


@dataclass(frozen=True)
class SplitEvent:
    code: str
    price_day: str
    shares_jump_day: str | None
    factor: float
    source: str = "share_cross_verified"


def _clean_factor(share_ratio: float, price_ratio_open: float) -> float:
    """Derive exact split factor from share ratio & open price ratio.

    Exchange share totals on registration day include small same-day organic basket creations/redemptions
    (typically 0%–3%, e.g. 3.077x on a 1:3 split or 2.508x on a 1:2.5 split). If both ratios sit within
    3.5% of a clean 0.05-step rational multiple (covering 2.0, 2.5, 3.0, 3.2, 0.5, 0.4, 0.25, 0.2), snap
    to that exact contractual ratio so organic basket flow is preserved; otherwise use `share_ratio`.
    """
    mid = 0.5 * (share_ratio + price_ratio_open)
    snapped = round(mid * 20.0) / 20.0
    if (
        snapped > 0
        and abs(share_ratio / snapped - 1.0) <= 0.045
        and abs(price_ratio_open / snapped - 1.0) <= 0.045
    ):
        return round(snapped, 6)
    return round(share_ratio, 6)


def reconcile_daily_splits(
    bars: list[OhlcvBar],
    *,
    kind: str = "etf",
    explicit_actions: Mapping[str, float] | None = None,
    unit_nav: Mapping[str, float] | None = None,
    cross_tol: float = 0.12,
    strict: bool = True,
) -> tuple[list[OhlcvBar], list[SplitEvent]]:
    """Backward-adjust pre-split prices and misaligned T-1/T total shares onto latest 1.0x scale."""
    if len(bars) < 2:
        return list(bars), []

    opens = [b.open for b in bars]
    highs = [b.high for b in bars]
    lows = [b.low for b in bars]
    closes = [b.close for b in bars]
    vols = [b.volume for b in bars]
    shares: list[float | None] = [float(b.shares) if b.shares is not None else None for b in bars]
    events: list[SplitEvent] = []
    explicit = dict(explicit_actions or {})
    nav_map = dict(unit_nav or {})

    for i in range(len(bars) - 1, 0, -1):
        day_s = bars[i].timestamp
        prev_c = closes[i - 1]
        cur_o = opens[i]
        cur_c = closes[i]
        if min(prev_c, cur_o, cur_c) <= 0 or not all(math.isfinite(x) for x in (prev_c, cur_o, cur_c)):
            continue

        p_ratio_open = prev_c / cur_o
        p_ratio_close = prev_c / cur_c
        explicit_factor = explicit.get(day_s)

        # Normal 10% or 20% daily limit bands produce at most 1/0.80 = 1.25 or 1/1.20 = 0.833.
        # Only inspect bars outside [0.68, 1.45] unless explicitly listed in corporate actions.
        if explicit_factor is None and 0.68 <= p_ratio_open <= 1.45:
            continue

        factor: float | None = None
        share_cut = -1
        jump_day: str | None = None
        src = "explicit"

        if explicit_factor is not None:
            if explicit_factor <= 0 or not math.isfinite(explicit_factor):
                raise ValueError(f"{bars[0].code} {day_s} 显式除权因子无效: {explicit_factor}")
            factor = float(explicit_factor)
            if (
                i >= 2
                and shares[i - 1] is not None
                and shares[i - 2] is not None
                and shares[i - 2] > 0
                and abs((shares[i - 1] / shares[i - 2]) / factor - 1.0) <= cross_tol
            ):
                share_cut = i - 1
                jump_day = bars[i - 1].timestamp
            elif (
                shares[i] is not None
                and shares[i - 1] is not None
                and shares[i - 1] > 0
                and abs((shares[i] / shares[i - 1]) / factor - 1.0) <= cross_tol
            ):
                share_cut = i
                jump_day = day_s
        elif kind == "etf":
            cand_t1: float | None = None
            cand_t0: float | None = None
            if i >= 2 and shares[i - 1] is not None and shares[i - 2] is not None and shares[i - 2] > 0:
                cand_t1 = shares[i - 1] / shares[i - 2]
            if shares[i] is not None and shares[i - 1] is not None and shares[i - 1] > 0:
                cand_t0 = shares[i] / shares[i - 1]

            # Prefer official unit_nav ratio when available (free of basket creation/redemption noise)
            nav_factor: float | None = None
            if i >= 2 and bars[i - 2].timestamp in nav_map and bars[i - 1].timestamp in nav_map:
                n_ratio = nav_map[bars[i - 2].timestamp] / nav_map[bars[i - 1].timestamp]
                if abs(n_ratio / p_ratio_open - 1.0) <= 0.08:
                    nav_factor = round(n_ratio, 6)
            if nav_factor is None and bars[i - 1].timestamp in nav_map and day_s in nav_map:
                n_ratio0 = nav_map[bars[i - 1].timestamp] / nav_map[day_s]
                if abs(n_ratio0 / p_ratio_open - 1.0) <= 0.08:
                    nav_factor = round(n_ratio0, 6)

            if cand_t1 is not None and (
                abs(cand_t1 / p_ratio_open - 1.0) <= cross_tol
                or abs(cand_t1 / p_ratio_close - 1.0) <= cross_tol
            ):
                factor = nav_factor if nav_factor is not None else _clean_factor(cand_t1, p_ratio_open)
                share_cut = i - 1
                jump_day = bars[i - 1].timestamp
                src = "nav_and_share_t_minus_1" if nav_factor is not None else "share_t_minus_1"
            elif cand_t0 is not None and (
                abs(cand_t0 / p_ratio_open - 1.0) <= cross_tol
                or abs(cand_t0 / p_ratio_close - 1.0) <= cross_tol
            ):
                factor = nav_factor if nav_factor is not None else _clean_factor(cand_t0, p_ratio_open)
                share_cut = i
                jump_day = day_s
                src = "nav_and_share_t0" if nav_factor is not None else "share_t0"

        if factor is None:
            if strict:
                raise UnresolvedCorporateActionError(
                    f"{bars[0].code} 在 {day_s} 出现未确认除权跳变 (prev_close={prev_c}, open={cur_o}, ratio={p_ratio_open:.4f})，"
                    "缺少匹配份额跳变或显式公司行动表，拒绝静默复权"
                )
            continue

        for j in range(i):
            opens[j] = round(opens[j] / factor, 6)
            highs[j] = round(highs[j] / factor, 6)
            lows[j] = round(lows[j] / factor, 6)
            closes[j] = round(closes[j] / factor, 6)
            vols[j] = vols[j] * factor

        if share_cut > 0:
            for j in range(share_cut):
                if shares[j] is not None:
                    shares[j] = round(shares[j] * factor, 2)

        events.append(SplitEvent(bars[0].code, day_s, jump_day, factor, src))

    events.reverse()
    adjusted = [
        OhlcvBar(
            code=b.code,
            timestamp=b.timestamp,
            open=opens[idx],
            high=highs[idx],
            low=lows[idx],
            close=closes[idx],
            volume=vols[idx],
            amount=b.amount,
            shares=shares[idx],
        )
        for idx, b in enumerate(bars)
    ]
    return adjusted, events

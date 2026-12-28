"""Round 2 study: Counter-cyclical ETF flow & downside risk protection.

Strictly read-only against `data/history.sqlite` (`?mode=ro`). Does NOT modify
Round 1 scripts, frozen five-strategy paper-forward code, ledgers, cloud, or QQ.

Design addresses all five points from GPT's Round 1 independent review:
1. Multiple-testing control: Holm-Bonferroni (and BH-FDR q-value) across the
   declared primary hypothesis family (explicitly reporting family size `m`).
2. Strict pre-outcome covariate matching (zero lookahead): 1:1 nearest-neighbor
   matching WITHOUT replacement on 5 causal covariates known at day T close:
   `(ret_1d, ret_prev1, draw_20, vol_20, trend_ma40)` with pre-specified calipers,
   full before/after SMD balance diagnostics, and symmetric non-overlapping view.
3. Strictly isolated evaluation periods: `1Y` (2025-12-18..2026-12-17),
   `prior_4y` (2021-12-13..2025-12-17), and each calendar year (2022..2026).
   Every outcome window (`entry .. exit`) stays strictly inside its period.
4. Statistical clarity: mean-diff & median-diff each carry their own moving-block
   bootstrap 95% CI and paired test p-value; actual permutation count is always
   reported separately from the configured cap.
5. Tech-ETF confounding check (588170 / 512480) using the same 5-covariate
   matching framework (diagnostic only; never flipped into a trading signal).

Data boundary reminder: ETF share expansion does NOT identify National Team
buying. Historical `units` / `unit_nav` rows lack live `first_seen` timestamps
before 2026-12-14, so `T+1` close/open prices are hypothetical observation
benchmarks, NOT proven historically executable trades.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import random
import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path
from statistics import mean, median, pstdev
from typing import Callable, Mapping, Sequence

from tools.national_team_signal_study import (
    DEFAULT_DB,
    DEFAULT_END,
    DEFAULT_SEED,
    DEFAULT_START,
    INDEX_MAP,
    _build_signal_definitions,
    _load_db_readonly,
    build_feature_panel,
    pct_change,
    sha256_file,
    spaced_indices,
)
from tools.quant_engine import HARD_POLICY_PATTERN

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT = ROOT / "data/national-team-study-r2"
HORIZONS: tuple[int, ...] = (5, 10, 20)
PRIMARY_SIGNALS: tuple[str, ...] = (
    "S1_broad_sync_3of4",
    "S1c_broad_sync_on_down",
    "S2b_flow_down_p80",
    "S2c_r003_full",
    "S2e_down_sync_3of3",
)
EXPLORATORY_SIGNALS: tuple[str, ...] = (
    "E1_turn_3neg_to_pos",
    "E1b_turn_5neg_to_pos",
    "E1c_turn_3neg_to_2pos",
    "E2_deep_dd_consec_inflow",
)

# Pre-specified matching covariates & hard calipers (frozen prior to viewing outcomes)
COVARIATE_NAMES: tuple[str, ...] = ("ret_1d", "ret_prev1", "draw_20", "vol_20", "trend_ma40")
COVARIATE_CALIPERS: dict[str, float] = {
    "ret_1d": 1.0,       # percentage points
    "ret_prev1": 1.2,    # percentage points (critical: flow(T) strongly correlates with ret(T-1))
    "draw_20": 2.5,      # percentage points
    "vol_20": 0.5,       # percentage points (daily std of returns)
    "trend_ma40": 4.0,   # percentage points (close / MA40 - 1) * 100
}
DEFAULT_BOOTSTRAPS = 2000
DEFAULT_PERMS = 2000


def compute_ma40_dev(prices: Sequence[float | None]) -> list[float | None]:
    out: list[float | None] = []
    for i in range(len(prices)):
        win = prices[max(0, i - 39) : i + 1]
        if len(win) < 40 or any(x is None or x <= 0 for x in win) or prices[i] is None:
            out.append(None)
        else:
            ma = sum(float(x) for x in win) / 40.0
            out.append((float(prices[i]) / ma - 1.0) * 100.0)
    return out


def compute_covariates(
    prices: Sequence[float | None],
    ret_1d: Sequence[float | None],
    draw_20: Sequence[float | None],
    vol_20: Sequence[float | None],
) -> dict[str, list[float | None]]:
    ret_prev1: list[float | None] = [None] + list(ret_1d[:-1])
    trend_ma40 = compute_ma40_dev(prices)
    return {
        "ret_1d": list(ret_1d),
        "ret_prev1": ret_prev1,
        "draw_20": list(draw_20),
        "vol_20": list(vol_20),
        "trend_ma40": trend_ma40,
    }


def _smd(vals_a: Sequence[float], vals_b: Sequence[float]) -> float | None:
    if len(vals_a) < 2 or len(vals_b) < 2:
        return None
    va = pstdev(vals_a) ** 2
    vb = pstdev(vals_b) ** 2
    pooled = math.sqrt(0.5 * (va + vb))
    if pooled == 0.0:
        return 0.0
    return (mean(vals_a) - mean(vals_b)) / pooled


def match_pairs_nearest(
    hit_indices: Sequence[int],
    ctrl_indices: Sequence[int],
    covariates: Mapping[str, Sequence[float | None]],
    *,
    min_gap: int,
    calipers: Mapping[str, float] = COVARIATE_CALIPERS,
    names: Sequence[str] = COVARIATE_NAMES,
    non_overlapping_hits: bool = False,
) -> dict[str, object]:
    """1:1 greedy nearest-neighbor matching WITHOUT replacement using pre-outcome covariates.

    Uses standardized caliper-scaled Euclidean distance:
      d(i, j) = sqrt(sum(((x_i - x_j) / caliper_k)^2))
    Rejects any candidate pair where any covariate exceeds its caliper or |i - j| < min_gap.
    Never reads any future outcome.
    """
    def _vec(idx: int) -> tuple[float, ...] | None:
        vals = [covariates[k][idx] for k in names]
        if any(v is None or not math.isfinite(float(v)) for v in vals):
            return None
        return tuple(float(v) for v in vals)

    valid_hits = [(i, v) for i in sorted(set(hit_indices)) if (v := _vec(i)) is not None]
    hit_set = {i for i, _ in valid_hits}
    # A hit day is never allowed to serve as a control
    valid_ctrls = [(j, v) for j in sorted(set(ctrl_indices)) if j not in hit_set and (v := _vec(j)) is not None]

    scales = [float(calipers[k]) for k in names]
    edges: list[tuple[float, int, int]] = []
    for i, va in valid_hits:
        for j, vb in valid_ctrls:
            if abs(i - j) < min_gap:
                continue
            diffs = [abs(a - b) / s for a, b, s in zip(va, vb, scales)]
            if max(diffs) <= 1.0:
                dist = math.sqrt(sum(d * d for d in diffs))
                edges.append((dist, i, j))
    edges.sort()

    used_hits: set[int] = set()
    used_ctrls: set[int] = set()
    kept_hit_positions: list[int] = []
    kept_ctrl_positions: list[int] = []
    pairs: list[tuple[int, int, float]] = []

    for dist, i, j in edges:
        if i in used_hits or j in used_ctrls:
            continue
        if non_overlapping_hits:
            if any(abs(i - ki) < min_gap for ki in kept_hit_positions):
                continue
            if any(abs(j - kj) < min_gap for kj in kept_ctrl_positions):
                continue
            kept_hit_positions.append(i)
            kept_ctrl_positions.append(j)
        used_hits.add(i)
        used_ctrls.add(j)
        pairs.append((i, j, dist))

    pairs.sort(key=lambda x: x[0])

    # Covariate balance BEFORE vs AFTER matching
    balance: dict[str, dict[str, float | None]] = {}
    h_vec_map = dict(valid_hits)
    c_vec_map = dict(valid_ctrls)
    for k_idx, k_name in enumerate(names):
        pre_h = [v[k_idx] for _, v in valid_hits]
        pre_c = [v[k_idx] for _, v in valid_ctrls]
        post_h = [h_vec_map[i][k_idx] for i, _, _ in pairs]
        post_c = [c_vec_map[j][k_idx] for _, j, _ in pairs]
        abs_diff_post = [abs(a - b) for a, b in zip(post_h, post_c)]
        balance[k_name] = {
            "pre_hit_mean": round(mean(pre_h), 4) if pre_h else None,
            "pre_ctrl_mean": round(mean(pre_c), 4) if pre_c else None,
            "pre_smd": round(s, 3) if (s := _smd(pre_h, pre_c)) is not None else None,
            "post_hit_mean": round(mean(post_h), 4) if post_h else None,
            "post_ctrl_mean": round(mean(post_c), 4) if post_c else None,
            "post_smd": round(s, 3) if (s := _smd(post_h, post_c)) is not None else None,
            "post_mae": round(mean(abs_diff_post), 4) if abs_diff_post else None,
        }

    return {
        "pairs": pairs,
        "total_hits": len(valid_hits),
        "total_ctrls": len(valid_ctrls),
        "matched_n": len(pairs),
        "unmatched_n": len(valid_hits) - len(pairs),
        "avg_dist": round(mean(d for _, _, d in pairs), 4) if pairs else None,
        "balance": balance,
    }


def compute_risk_outcomes(
    close: Sequence[float | None],
    low: Sequence[float | None],
    idx_t: int,
    *,
    horizon: int,
    delay: int = 1,
    max_exit_idx: int,
) -> dict[str, float | int | None] | None:
    """Compute forward downside-risk & stabilization outcomes strictly inside `<= max_exit_idx`."""
    entry = idx_t + delay
    exit_i = entry + horizon
    if idx_t < 19 or entry < 0 or exit_i > max_exit_idx or exit_i >= len(close):
        return None
    p_t = close[idx_t]
    p_e = close[entry]
    p_x = close[exit_i]
    if p_t is None or p_e is None or p_x is None or p_t <= 0 or p_e <= 0:
        return None

    win_c_raw = close[entry : exit_i + 1]
    if any(v is None or v <= 0 for v in win_c_raw):
        return None
    win_c = [float(v) for v in win_c_raw]
    win_l_raw = low[entry : exit_i + 1]
    has_low = all(v is not None and v > 0 for v in win_l_raw)
    win_l = [float(v) for v in win_l_raw] if has_low else win_c

    # 1. Forward close-to-close return from entry
    fwd_ret = (float(p_x) / float(p_e) - 1.0) * 100.0

    # 2. Max drawdown (peak-to-trough) during [entry .. exit_i] on closing prices
    peak = win_c[0]
    max_dd = 0.0
    for c in win_c[1:]:
        if c > peak:
            peak = c
        dd = (c / peak - 1.0) * 100.0
        if dd < max_dd:
            max_dd = dd

    # 3. Worst loss from entry price (close and intraday low)
    future_c = win_c[1:]
    future_l = win_l[1:]
    worst_from_entry_c = (min(future_c) / float(p_e) - 1.0) * 100.0
    worst_from_entry_l = (min(future_l) / float(p_e) - 1.0) * 100.0 if has_low else None

    # 4. Break prior 20-day low (close strictly below min(close[T-19..T]))
    prior_20_raw = close[idx_t - 19 : idx_t + 1]
    if any(v is None or v <= 0 for v in prior_20_raw):
        return None
    prior_20_low_c = min(float(v) for v in prior_20_raw)
    break_prior_20_low = 1.0 if min(future_c) < prior_20_low_c else 0.0

    # Secondary: break signal-day T close / intraday low
    break_t_close = 1.0 if min(future_c) < float(p_t) else 0.0
    low_t = low[idx_t]
    break_t_low = (
        (1.0 if min(future_l) < float(low_t) else 0.0)
        if (has_low and low_t is not None and low_t > 0)
        else None
    )

    # 5. Stabilization / recovery time
    # days_to_trough: 1..horizon index of minimum future close
    trough_val = min(future_c)
    days_to_trough = future_c.index(trough_val) + 1
    # recovered_entry: first day k in 1..horizon closing >= entry
    rec_entry = next((k + 1 for k, c in enumerate(future_c) if c >= float(p_e)), None)
    # recovered_t: first day k in 1..horizon closing >= close[T]
    rec_t = next((k + 1 for k, c in enumerate(future_c) if c >= float(p_t)), None)

    return {
        "fwd_ret": fwd_ret,
        "max_dd": max_dd,
        "worst_from_entry_c": worst_from_entry_c,
        "worst_from_entry_l": worst_from_entry_l,
        "break_prior_20_low": break_prior_20_low,
        "break_t_close": break_t_close,
        "break_t_low": break_t_low,
        "days_to_trough": float(days_to_trough),
        "recovered_t": 1.0 if rec_t is not None else 0.0,
        "days_to_recover_t": float(rec_t) if rec_t is not None else None,
        "recovered_entry": 1.0 if rec_entry is not None else 0.0,
        "days_to_recover_entry": float(rec_entry) if rec_entry is not None else None,
    }


def moving_block_bootstrap_paired(
    diffs: Sequence[float],
    *,
    block_len: int = 1,
    n_boot: int = DEFAULT_BOOTSTRAPS,
    seed: int = DEFAULT_SEED,
    stat: str = "mean",
) -> dict[str, float | int | None]:
    """Paired moving-block bootstrap CI and two-sided p-value around H0: diff = 0."""
    xs = [float(x) for x in diffs if x is not None and math.isfinite(float(x))]
    n = len(xs)
    if n < 3:
        return {
            "n": n,
            "obs": round(mean(xs), 4) if (xs and stat == "mean") else (round(median(xs), 4) if xs else None),
            "ci95_lo": None,
            "ci95_hi": None,
            "p_two_sided": None,
            "block_len": block_len,
            "n_boot": 0,
        }
    bl = max(1, min(block_len, n))
    fn = mean if stat == "mean" else median
    obs = fn(xs)
    # Center sample around 0 for bootstrap hypothesis test (Efron & Tibshirani)
    centered = [x - obs for x in xs]
    rng = random.Random(seed)
    n_blocks = math.ceil(n / bl)
    max_start = n - bl

    boot_vals: list[float] = []
    extreme_null = 0
    for _ in range(n_boot):
        sample: list[float] = []
        null_sample: list[float] = []
        for _ in range(n_blocks):
            st = rng.randint(0, max_start) if max_start > 0 else 0
            sample.extend(xs[st : st + bl])
            null_sample.extend(centered[st : st + bl])
        sample = sample[:n]
        null_sample = null_sample[:n]
        bval = fn(sample)
        boot_vals.append(bval)
        if abs(fn(null_sample)) >= abs(obs) - 1e-12:
            extreme_null += 1

    boot_vals.sort()
    lo_idx = int(0.025 * (n_boot - 1))
    hi_idx = int(0.975 * (n_boot - 1))
    return {
        "n": n,
        "obs": round(obs, 4),
        "ci95_lo": round(boot_vals[lo_idx], 4),
        "ci95_hi": round(boot_vals[hi_idx], 4),
        "p_two_sided": round((extreme_null + 1) / (n_boot + 1), 4),
        "block_len": bl,
        "n_boot": n_boot,
    }


def paired_sign_flip_perm_test(
    diffs: Sequence[float],
    *,
    max_perms: int = DEFAULT_PERMS,
    seed: int = DEFAULT_SEED,
    stat: str = "mean",
) -> dict[str, float | int | None]:
    """Exact (when 2^n <= max_perms) or Monte-Carlo paired sign-flip test."""
    xs = [float(x) for x in diffs if x is not None and math.isfinite(float(x))]
    n = len(xs)
    if n < 3:
        return {"n": n, "obs": None, "p_two_sided": None, "n_perms_actual": 0, "max_perms": max_perms, "exact": False}
    fn = mean if stat == "mean" else median
    obs = fn(xs)
    if n <= 11 and (1 << n) <= max_perms:
        total = 1 << n
        ge = 0
        for bits in range(total):
            flipped = [xs[k] if ((bits >> k) & 1) else -xs[k] for k in range(n)]
            if abs(fn(flipped)) >= abs(obs) - 1e-12:
                ge += 1
        return {
            "n": n,
            "obs": round(obs, 4),
            "p_two_sided": round(ge / total, 4),
            "n_perms_actual": total,
            "max_perms": max_perms,
            "exact": True,
        }
    rng = random.Random(seed)
    ge = 0
    for _ in range(max_perms):
        flipped = [x if rng.getrandbits(1) else -x for x in xs]
        if abs(fn(flipped)) >= abs(obs) - 1e-12:
            ge += 1
    return {
        "n": n,
        "obs": round(obs, 4),
        "p_two_sided": round((ge + 1) / (max_perms + 1), 4),
        "n_perms_actual": max_perms,
        "max_perms": max_perms,
        "exact": False,
    }


def quantile_linear(vals: Sequence[float], q: float) -> float | None:
    if not vals:
        return None
    s = sorted(float(v) for v in vals)
    if len(s) == 1:
        return s[0]
    pos = q * (len(s) - 1)
    lo = int(math.floor(pos))
    hi = min(len(s) - 1, lo + 1)
    frac = pos - lo
    return s[lo] * (1.0 - frac) + s[hi] * frac


def expected_shortfall(vals: Sequence[float], q: float = 0.10) -> float | None:
    if len(vals) < 5:
        return None
    s = sorted(float(v) for v in vals)
    k = max(1, int(math.ceil(q * len(s))))
    return mean(s[:k])


def holm_adjust(pvals: Mapping[str, float | None]) -> dict[str, float | None]:
    """Holm-Bonferroni step-down adjusted p-values for a declared hypothesis family."""
    valid = [(k, float(v)) for k, v in pvals.items() if v is not None]
    out: dict[str, float | None] = {k: None for k in pvals}
    m = len(valid)
    if m == 0:
        return out
    valid.sort(key=lambda x: x[1])
    running_max = 0.0
    for rank, (k, p) in enumerate(valid):
        adj = min(1.0, p * (m - rank))
        running_max = max(running_max, adj)
        out[k] = round(running_max, 4)
    return out


def bh_fdr_adjust(pvals: Mapping[str, float | None]) -> dict[str, float | None]:
    """Benjamini-Hochberg FDR q-values for a declared hypothesis family."""
    valid = [(k, float(v)) for k, v in pvals.items() if v is not None]
    out: dict[str, float | None] = {k: None for k in pvals}
    m = len(valid)
    if m == 0:
        return out
    valid.sort(key=lambda x: x[1], reverse=True)
    running_min = 1.0
    for rev_rank, (k, p) in enumerate(valid):
        rank = m - rev_rank  # 1-indexed ascending
        adj = min(1.0, p * m / rank)
        running_min = min(running_min, adj)
        out[k] = round(running_min, 4)
    return out


def build_round2_exploratory_signals(panel: Mapping[str, object], index_name: str) -> dict[str, tuple[list[bool | None], list[bool], str]]:
    """Build strictly causal Round 2 exploratory signals (separate from frozen Round 1)."""
    days: list[str] = list(panel["days"])  # type: ignore[arg-type]
    n = len(days)
    fl3: list[float | None] = panel["total_flow_3g"]  # type: ignore[assignment]
    draw20: list[float | None] = panel["indices"][index_name]["draw_20"]  # type: ignore[index]

    def _turn_mask(neg_streak: int, pos_streak: int) -> tuple[list[bool | None], list[bool]]:
        mask: list[bool | None] = []
        elig: list[bool] = []
        need = neg_streak + pos_streak
        for i in range(n):
            if i < need:
                mask.append(None)
                elig.append(False)
                continue
            win = fl3[i - need + 1 : i + 1]
            if any(v is None for v in win):
                mask.append(None)
                elig.append(False)
                continue
            neg_part = win[:neg_streak]
            pos_part = win[neg_streak:]
            hit = all(float(v) < 0 for v in neg_part) and all(float(v) > 0 for v in pos_part)
            mask.append(hit)
            elig.append(True)
        return mask, elig

    e1_m, e1_e = _turn_mask(3, 1)
    e1b_m, e1b_e = _turn_mask(5, 1)
    e1c_m, e1c_e = _turn_mask(3, 2)

    # E2: deep drawdown (<= -5%) + at least 2 consecutive positive 3g inflow days
    e2_m: list[bool | None] = []
    e2_e: list[bool] = []
    for i in range(n):
        if i < 1 or draw20[i] is None or fl3[i] is None or fl3[i - 1] is None:
            e2_m.append(None)
            e2_e.append(False)
            continue
        ok = float(draw20[i]) <= -5.0 and float(fl3[i]) > 0 and float(fl3[i - 1]) > 0
        e2_m.append(ok)
        # Eligible = same deep drawdown regime (so we isolate consecutive inflow inside drawdowns)
        elig = float(draw20[i]) <= -5.0
        e2_e.append(elig)
        if not elig:
            e2_m[-1] = None

    return {
        "E1_turn_3neg_to_pos": (e1_m, e1_e, "三大宽基合计连续3日净赎回后当日转净申购"),
        "E1b_turn_5neg_to_pos": (e1b_m, e1b_e, "三大宽基合计连续5日净赎回后当日转净申购"),
        "E1c_turn_3neg_to_2pos": (e1c_m, e1c_e, "三大宽基合计连续3日净赎回后连续2日转净申购"),
        "E2_deep_dd_consec_inflow": (e2_m, e2_e, "20日回撤>=5%且三大宽基连续2日净申购（对照=同回撤未达）"),
    }


def _evaluate_matched_block(
    close: Sequence[float | None],
    low: Sequence[float | None],
    days: Sequence[str],
    covariates: Mapping[str, Sequence[float | None]],
    mask: Sequence[bool | None],
    eligible: Sequence[bool],
    period_start_idx: int,
    period_end_idx: int,
    *,
    horizon: int,
    delay: int,
    non_overlapping: bool,
    n_boot: int,
    n_perms: int,
    seed: int,
) -> dict[str, object]:
    # Strict window isolation: entry >= period_start_idx + delay AND exit <= period_end_idx
    # So signal day `i` must satisfy period_start_idx <= i AND i + delay + horizon <= period_end_idx
    hit_idx: list[int] = []
    ctrl_idx: list[int] = []
    outcomes_cache: dict[int, dict[str, float | int | None]] = {}

    for i in range(period_start_idx, period_end_idx + 1):
        if not eligible[i] or mask[i] is None:
            continue
        out = compute_risk_outcomes(close, low, i, horizon=horizon, delay=delay, max_exit_idx=period_end_idx)
        if out is None:
            continue
        outcomes_cache[i] = out
        if mask[i]:
            hit_idx.append(i)
        else:
            ctrl_idx.append(i)

    # Note: min_gap = horizon prevents overlapping forward windows between a hit and its matched control
    match_res = match_pairs_nearest(
        hit_idx,
        ctrl_idx,
        covariates,
        min_gap=horizon,
        non_overlapping_hits=non_overlapping,
    )
    pairs: list[tuple[int, int, float]] = match_res["pairs"]  # type: ignore[assignment]
    if not pairs:
        return {
            "horizon": horizon,
            "delay": delay,
            "non_overlapping": non_overlapping,
            "matching": {k: v for k, v in match_res.items() if k != "pairs"},
            "metrics": None,
            "block_len": None,
        }

    # Block length for paired moving-block bootstrap:
    # If non-overlapping, pairs are spaced >= h so block_len = 1.
    # Otherwise use block_len = max(1, min(5, round(horizon / avg_gap))) to capture residual overlap.
    if non_overlapping or len(pairs) < 4:
        bl = 1
    else:
        gaps = [pairs[k + 1][0] - pairs[k][0] for k in range(len(pairs) - 1)]
        avg_gap = max(1.0, mean(gaps))
        bl = max(1, min(5, round(horizon / avg_gap)))

    def _summarize_metric(key: str, *, include_tail: bool = False) -> dict[str, object]:
        hv: list[float] = []
        cv: list[float] = []
        diffs: list[float] = []
        for i, j, _d in pairs:
            a = outcomes_cache[i].get(key)
            b = outcomes_cache[j].get(key)
            if a is not None and b is not None:
                fa, fb = float(a), float(b)
                hv.append(fa)
                cv.append(fb)
                diffs.append(fa - fb)
        if not diffs:
            return {"n": 0}
        b_mean = moving_block_bootstrap_paired(diffs, block_len=bl, n_boot=n_boot, seed=seed, stat="mean")
        b_med = moving_block_bootstrap_paired(diffs, block_len=bl, n_boot=n_boot, seed=seed + 1, stat="median")
        p_flip = paired_sign_flip_perm_test(diffs, max_perms=n_perms, seed=seed + 2, stat="mean")
        res: dict[str, object] = {
            "n": len(diffs),
            "hit_mean": round(mean(hv), 4),
            "ctrl_mean": round(mean(cv), 4),
            "hit_median": round(median(hv), 4),
            "ctrl_median": round(median(cv), 4),
            "mean_diff": b_mean,
            "median_diff": b_med,
            "sign_flip_mean": p_flip,
        }
        if include_tail:
            hq10, cq10 = quantile_linear(hv, 0.10), quantile_linear(cv, 0.10)
            hes10, ces10 = expected_shortfall(hv, 0.10), expected_shortfall(cv, 0.10)
            res["hit_q10"] = round(hq10, 4) if hq10 is not None else None
            res["ctrl_q10"] = round(cq10, 4) if cq10 is not None else None
            res["q10_diff"] = round(hq10 - cq10, 4) if (hq10 is not None and cq10 is not None) else None
            res["hit_es10"] = round(hes10, 4) if hes10 is not None else None
            res["ctrl_es10"] = round(ces10, 4) if ces10 is not None else None
            res["es10_diff"] = round(hes10 - ces10, 4) if (hes10 is not None and ces10 is not None) else None
        return res

    # Also summarize stabilization time conditionally on recovered pairs (plus overall recovery rate)
    metrics = {
        "max_dd": _summarize_metric("max_dd", include_tail=True),
        "worst_from_entry_c": _summarize_metric("worst_from_entry_c", include_tail=True),
        "worst_from_entry_l": _summarize_metric("worst_from_entry_l", include_tail=True),
        "break_prior_20_low": _summarize_metric("break_prior_20_low"),
        "break_t_close": _summarize_metric("break_t_close"),
        "break_t_low": _summarize_metric("break_t_low"),
        "days_to_trough": _summarize_metric("days_to_trough"),
        "recovered_t": _summarize_metric("recovered_t"),
        "recovered_entry": _summarize_metric("recovered_entry"),
        "fwd_ret": _summarize_metric("fwd_ret", include_tail=True),
    }

    # Unconditional summary of days_to_recover_t among events that actually recovered
    rec_h = [float(outcomes_cache[i]["days_to_recover_t"]) for i, _, _ in pairs if outcomes_cache[i]["days_to_recover_t"] is not None]
    rec_c = [float(outcomes_cache[j]["days_to_recover_t"]) for _, j, _ in pairs if outcomes_cache[j]["days_to_recover_t"] is not None]
    metrics["days_to_recover_t_cond"] = {
        "hit_recovered_n": len(rec_h),
        "hit_median_days": round(median(rec_h), 2) if rec_h else None,
        "ctrl_recovered_n": len(rec_c),
        "ctrl_median_days": round(median(rec_c), 2) if rec_c else None,
    }

    return {
        "horizon": horizon,
        "delay": delay,
        "non_overlapping": non_overlapping,
        "block_len": bl,
        "matching": {k: v for k, v in match_res.items() if k != "pairs"},
        "pair_dates": [(days[i], days[j], round(d, 3)) for i, j, d in pairs[:15]],
        "metrics": metrics,
    }


def _evaluate_policy_resonance(
    days: Sequence[str],
    panel: Mapping[str, object],
    raw: Mapping[str, object],
) -> list[dict[str, object]]:
    """P2 audit: classify official policy articles and check overlap with broad ETF inflow."""
    close = panel["indices"]["沪深300"]["p"]
    low_map = raw["low"]  # type: ignore[assignment]
    low = [low_map.get(("sh000300", d)) for d in days]
    sync_flags = panel["sync_3of4_flags"]
    fl3 = panel["total_flow_3g"]
    rows: list[dict[str, object]] = []
    for item in panel["policy_hits"]:  # type: ignore[assignment]
        d = str(item["day"])
        pos = next((i for i, td in enumerate(days) if td >= d), None)
        if pos is None:
            continue
        # Check whether 3/4 broad sync occurred in [pos-2 .. pos+2]
        win_sync = [days[k] for k in range(max(0, pos - 2), min(len(days), pos + 3)) if sync_flags[k]]
        flow_sum_3d = sum(float(fl3[k]) for k in range(max(0, pos), min(len(days), pos + 3)) if fl3[k] is not None)
        rets = {}
        for h in (5, 10, 20):
            out = compute_risk_outcomes(close, low, pos, horizon=h, delay=1, max_exit_idx=len(days) - 1)
            rets[f"{h}d"] = {
                "fwd_ret": round(out["fwd_ret"], 2) if out else None,
                "max_dd": round(out["max_dd"], 2) if out else None,
                "break_prior_20_low": int(out["break_prior_20_low"]) if out else None,
            }
        rows.append({
            "day": d,
            "event_trading_day": days[pos],
            "source": item["source"],
            "classification": item["classification"],
            "title": item["title"],
            "sync_3of4_nearby": win_sync,
            "resonance": bool(item["classification"] == "equity_stabilization" and win_sync),
            "flow_3g_3d_sum_yi": round(flow_sum_3d, 1),
            "outcomes_T1c": rets,
        })
    return rows


# Verified 2026 ETF share splits: code -> (price_ex_day, shares_reg_day, ratio)
# Sources: SSE 512480_20260629_CA4B.pdf (1:2) and 588170_20260831_ADJ2.pdf#page=27 (1:3)
VERIFIED_TECH_SPLITS: dict[str, tuple[str, str, float]] = {
    "512480": ("2026-07-03", "2026-07-02", 2.0),
    "588170": ("2026-07-06", "2026-07-03", 3.0),
}


def _evaluate_tech_etf_confounding(
    raw: Mapping[str, object],
    days: Sequence[str],
    start_idx: int,
    end_idx: int,
    *,
    codes: Sequence[str] = ("588170", "512480"),
    n_boot: int = DEFAULT_BOOTSTRAPS,
    n_perms: int = DEFAULT_PERMS,
    seed: int = DEFAULT_SEED,
) -> dict[str, object]:
    """Fix 5 diagnostic: check whether tech-ETF negative flow gap survives split-adjust & matching."""
    close_map = raw["close"]  # type: ignore[assignment]
    low_map = raw["low"]  # type: ignore[assignment]
    units = raw["units"]  # type: ignore[assignment]

    out: dict[str, object] = {}
    for code in codes:
        sym = ("sh" if code.startswith(("5", "6")) else "sz") + code
        split_info = VERIFIED_TECH_SPLITS.get(code)
        if split_info is not None:
            p_ex, s_reg, ratio = split_info
            p = [
                (close_map[(sym, d)] / ratio if d < p_ex else close_map[(sym, d)])
                if (sym, d) in close_map else None
                for d in days
            ]
            lo = [
                (low_map[(sym, d)] / ratio if d < p_ex else low_map[(sym, d)])
                if (sym, d) in low_map else None
                for d in days
            ]
            s = [
                (units[(code, d)] * ratio if d < s_reg else units[(code, d)])
                if (code, d) in units else None
                for d in days
            ]
        else:
            p = [close_map.get((sym, d)) for d in days]
            lo = [low_map.get((sym, d)) for d in days]
            s = [units.get((code, d)) for d in days]
        ret1 = [None] + [pct_change(p, i - 1, i) for i in range(1, len(days))]
        draw20: list[float | None] = []
        vol20: list[float | None] = []
        for i in range(len(days)):
            wp = [x for x in p[max(0, i - 19) : i + 1] if x is not None]
            draw20.append(100.0 * (p[i] / max(wp) - 1.0) if p[i] is not None and len(wp) == 20 else None)
            wr = [x for x in ret1[max(0, i - 19) : i + 1] if x is not None]
            vol20.append(pstdev(wr) if len(wr) == 20 else None)
        cov = compute_covariates(p, ret1, draw20, vol20)
        # Wider calipers scaled for high-beta sector ETFs (pre-specified)
        tech_calipers = {"ret_1d": 2.5, "ret_prev1": 3.0, "draw_20": 6.0, "vol_20": 1.2, "trend_ma40": 10.0}

        # Exact Q001 `_lagged_etf_flow_confirmed` rule evaluated at day T close
        mask: list[bool | None] = []
        elig: list[bool] = []
        for i in range(len(days)):
            if i < 6 or s[i - 1] is None or s[i - 2] is None or s[i - 6] is None:
                mask.append(None)
                elig.append(False)
                continue
            ok = (float(s[i - 2]) > 0 and float(s[i - 1]) > float(s[i - 2])) or (
                float(s[i - 6]) > 0 and (float(s[i - 1]) / float(s[i - 6]) - 1.0) >= 0.005
            )
            mask.append(bool(ok))
            elig.append(True)

        h1_end = next((k for k, d in enumerate(days) if d >= "2026-07-01"), end_idx + 1) - 1
        h2_start = min(end_idx, h1_end + 1)
        code_res: dict[str, object] = {
            "split_adjusted": split_info is not None,
            "split_params": {"price_ex_day": split_info[0], "shares_reg_day": split_info[1], "ratio": split_info[2]} if split_info else None,
        }
        for h in (5, 20):
            # Unmatched baseline
            h_un, c_un = [], []
            for i in range(start_idx, end_idx + 1):
                if not elig[i] or mask[i] is None:
                    continue
                ev = compute_risk_outcomes(p, lo, i, horizon=h, delay=1, max_exit_idx=end_idx)
                if ev is None:
                    continue
                (h_un if mask[i] else c_un).append(ev)
            unmatched = {
                "hit_n": len(h_un),
                "ctrl_n": len(c_un),
                "hit_ret_mean": round(mean(x["fwd_ret"] for x in h_un), 4) if h_un else None,
                "ctrl_ret_mean": round(mean(x["fwd_ret"] for x in c_un), 4) if c_un else None,
                "diff_ret_mean": round(mean(x["fwd_ret"] for x in h_un) - mean(x["fwd_ret"] for x in c_un), 4) if (h_un and c_un) else None,
                "hit_trend_ma40_mean": round(mean(cov["trend_ma40"][i] for i in range(start_idx, end_idx + 1) if elig[i] and mask[i] and cov["trend_ma40"][i] is not None), 2),
                "ctrl_trend_ma40_mean": round(mean(cov["trend_ma40"][i] for i in range(start_idx, end_idx + 1) if elig[i] and mask[i] is False and cov["trend_ma40"][i] is not None), 2),
                "hit_dd20_mean": round(mean(cov["draw_20"][i] for i in range(start_idx, end_idx + 1) if elig[i] and mask[i] and cov["draw_20"][i] is not None), 2),
                "ctrl_dd20_mean": round(mean(cov["draw_20"][i] for i in range(start_idx, end_idx + 1) if elig[i] and mask[i] is False and cov["draw_20"][i] is not None), 2),
            }
            # Subperiod split (1H vs 2H) to check regime reversal
            subperiods: dict[str, object] = {}
            for lbl, lo_i, hi_i in (("1H", start_idx, h1_end), ("2H", h2_start, end_idx)):
                hs = [ev for i in range(lo_i, hi_i + 1) if elig[i] and mask[i] and (ev := compute_risk_outcomes(p, lo, i, horizon=h, delay=1, max_exit_idx=hi_i)) is not None]
                cs = [ev for i in range(lo_i, hi_i + 1) if elig[i] and mask[i] is False and (ev := compute_risk_outcomes(p, lo, i, horizon=h, delay=1, max_exit_idx=hi_i)) is not None]
                hi_s = [i for i in range(lo_i, hi_i + 1) if elig[i] and mask[i] and compute_risk_outcomes(p, lo, i, horizon=h, delay=1, max_exit_idx=hi_i) is not None]
                ci_s = [i for i in range(lo_i, hi_i + 1) if elig[i] and mask[i] is False and compute_risk_outcomes(p, lo, i, horizon=h, delay=1, max_exit_idx=hi_i) is not None]
                ms = match_pairs_nearest(hi_s, ci_s, cov, min_gap=h, calipers=tech_calipers, non_overlapping_hits=False)
                ps = ms["pairs"]  # type: ignore[assignment]
                drs = [float(compute_risk_outcomes(p, lo, i, horizon=h, delay=1, max_exit_idx=hi_i)["fwd_ret"]) - float(compute_risk_outcomes(p, lo, j, horizon=h, delay=1, max_exit_idx=hi_i)["fwd_ret"]) for i, j, _ in ps]  # type: ignore[index]
                bls = 1 if len(ps) < 4 else max(1, min(5, round(h / max(1.0, mean(ps[k+1][0]-ps[k][0] for k in range(len(ps)-1))))))
                subperiods[lbl] = {
                    "unmatched_diff": round(mean(x["fwd_ret"] for x in hs) - mean(x["fwd_ret"] for x in cs), 4) if (hs and cs) else None,
                    "unmatched_hit_n": len(hs),
                    "unmatched_ctrl_n": len(cs),
                    "matched_n": len(ps),
                    "matched_ret_diff": moving_block_bootstrap_paired(drs, block_len=bls, n_boot=n_boot, seed=seed + int(code) + h, stat="mean"),
                    "sign_flip_ret": paired_sign_flip_perm_test(drs, max_perms=n_perms, seed=seed + int(code) + h, stat="mean"),
                }
            # Matched full 1Y check
            hit_i = [i for i in range(start_idx, end_idx + 1) if elig[i] and mask[i] and compute_risk_outcomes(p, lo, i, horizon=h, delay=1, max_exit_idx=end_idx) is not None]
            ctrl_i = [i for i in range(start_idx, end_idx + 1) if elig[i] and mask[i] is False and compute_risk_outcomes(p, lo, i, horizon=h, delay=1, max_exit_idx=end_idx) is not None]
            m_res = match_pairs_nearest(hit_i, ctrl_i, cov, min_gap=h, calipers=tech_calipers, non_overlapping_hits=False)
            pairs: list[tuple[int, int, float]] = m_res["pairs"]  # type: ignore[assignment]
            diffs_ret = []
            diffs_dd = []
            for i, j, _d in pairs:
                oi = compute_risk_outcomes(p, lo, i, horizon=h, delay=1, max_exit_idx=end_idx)
                oj = compute_risk_outcomes(p, lo, j, horizon=h, delay=1, max_exit_idx=end_idx)
                if oi and oj:
                    diffs_ret.append(float(oi["fwd_ret"]) - float(oj["fwd_ret"]))
                    diffs_dd.append(float(oi["max_dd"]) - float(oj["max_dd"]))
            bl = 1 if len(pairs) < 4 else max(1, min(5, round(h / max(1.0, mean(pairs[k+1][0]-pairs[k][0] for k in range(len(pairs)-1))))))
            code_res[f"{h}d"] = {
                "unmatched": unmatched,
                "matched_n": len(pairs),
                "unmatched_hits": m_res["unmatched_n"],
                "balance": m_res["balance"],
                "matched_ret_diff": moving_block_bootstrap_paired(diffs_ret, block_len=bl, n_boot=n_boot, seed=seed + int(code) + h, stat="mean"),
                "matched_max_dd_diff": moving_block_bootstrap_paired(diffs_dd, block_len=bl, n_boot=n_boot, seed=seed + int(code) + h + 99, stat="mean"),
                "sign_flip_ret": paired_sign_flip_perm_test(diffs_ret, max_perms=n_perms, seed=seed + int(code) + h, stat="mean"),
                "subperiods": subperiods,
            }
        out[code] = code_res
    return out


def run_study(
    db_path: Path = DEFAULT_DB,
    out_dir: Path = DEFAULT_OUT,
    start_day: str = DEFAULT_START,
    end_day: str = DEFAULT_END,
    n_boot: int = DEFAULT_BOOTSTRAPS,
    n_perms: int = DEFAULT_PERMS,
    seed: int = DEFAULT_SEED,
) -> dict[str, object]:
    db_sha_before = sha256_file(db_path)
    raw = _load_db_readonly(db_path)
    panel = build_feature_panel(raw)
    days: list[str] = list(panel["days"])  # type: ignore[arg-type]
    low_map: Mapping[tuple[str, str], float] = raw["low"]  # type: ignore[assignment]

    # Define strictly isolated periods (index ranges [lo, hi] inclusive)
    def _range(lo_d: str, hi_d: str) -> tuple[int, int]:
        idxs = [i for i, d in enumerate(days) if lo_d <= d <= hi_d]
        if not idxs:
            raise ValueError(f"区间无交易日: {lo_d}..{hi_d}")
        return idxs[0], idxs[-1]

    periods: dict[str, tuple[int, int]] = {
        "1Y": _range(start_day, end_day),
        "prior_4y": _range(days[0], "2025-12-17"),
    }
    for yr in ("2022", "2023", "2024", "2025", "2026"):
        yr_end = min(f"{yr}-12-31", end_day)
        periods[yr] = _range(f"{yr}-01-01", yr_end)

    # Primary focus: CSI300 (`sh000300`), plus secondary verification on ZZ500 / ZZ1000 for 1Y & prior_4y
    results: dict[str, dict[str, dict[str, dict[str, object]]]] = {}
    descriptions: dict[str, str] = {}
    primary_pvals_for_holm: dict[str, float | None] = {}

    for idx_name, sym in INDEX_MAP.items():
        idx_d = panel["indices"][idx_name]  # type: ignore[index]
        close = idx_d["p"]
        low = [low_map.get((sym, d)) for d in days]
        cov = compute_covariates(close, idx_d["ret_1d"], idx_d["draw_20"], idx_d["vol_20"])

        r1_defs = _build_signal_definitions(panel, idx_name)
        r2_defs = build_round2_exploratory_signals(panel, idx_name)
        all_defs: dict[str, tuple[list[bool | None], list[bool], str]] = {
            **{k: r1_defs[k] for k in PRIMARY_SIGNALS},
            **r2_defs,
        }
        for k, (_m, _e, desc) in all_defs.items():
            descriptions[k] = desc

        target_periods = periods.keys() if idx_name == "沪深300" else ("1Y", "prior_4y")
        results[idx_name] = {}

        for p_name in target_periods:
            p_lo, p_hi = periods[p_name]
            results[idx_name][p_name] = {}
            for sid, (mask, elig, _desc) in all_defs.items():
                # Calendar years only run primary signals + E1/E2 for T+1 close (compact & fast)
                if p_name in ("2022", "2023", "2024", "2025", "2026") and sid not in ("S1_broad_sync_3of4", "S1c_broad_sync_on_down", "E1_turn_3neg_to_pos", "E2_deep_dd_consec_inflow"):
                    continue
                sig_out: dict[str, object] = {}
                for h in HORIZONS:
                    # Matched full pairs (T+1 close)
                    full = _evaluate_matched_block(
                        close, low, days, cov, mask, elig, p_lo, p_hi,
                        horizon=h, delay=1, non_overlapping=False,
                        n_boot=n_boot, n_perms=n_perms,
                        seed=seed + hash((idx_name, p_name, sid, h)) % 10000,
                    )
                    # Symmetric non-overlapping matched pairs (T+1 close)
                    nonov = _evaluate_matched_block(
                        close, low, days, cov, mask, elig, p_lo, p_hi,
                        horizon=h, delay=1, non_overlapping=True,
                        n_boot=n_boot, n_perms=n_perms,
                        seed=seed + hash((idx_name, p_name, sid, h, "no")) % 10000,
                    )
                    entry_map: dict[str, object] = {"matched_full_T1": full, "matched_nonov_T1": nonov}

                    # T+2 delay sensitivity for 1Y & prior_4y on CSI300
                    if idx_name == "沪深300" and p_name in ("1Y", "prior_4y"):
                        entry_map["matched_full_T2"] = _evaluate_matched_block(
                            close, low, days, cov, mask, elig, p_lo, p_hi,
                            horizon=h, delay=2, non_overlapping=False,
                            n_boot=n_boot, n_perms=n_perms,
                            seed=seed + hash((idx_name, p_name, sid, h, "t2")) % 10000,
                        )
                    sig_out[f"{h}d"] = entry_map

                    # Collect declared primary hypothesis family for Holm-Bonferroni correction:
                    # CSI300 x 1Y x 5 frozen signals x 3 horizons x 3 core downside-risk outcomes (45 tests)
                    if idx_name == "沪深300" and p_name == "1Y" and sid in PRIMARY_SIGNALS and full["metrics"] is not None:
                        for mk in ("max_dd", "break_prior_20_low", "worst_from_entry_c"):
                            mval = full["metrics"][mk]  # type: ignore[index]
                            pkey = f"{sid}|{h}d|{mk}"
                            primary_pvals_for_holm[pkey] = (mval.get("sign_flip_mean") or {}).get("p_two_sided")

                results[idx_name][p_name][sid] = sig_out

    holm_1y = holm_adjust(primary_pvals_for_holm)
    bh_1y = bh_fdr_adjust(primary_pvals_for_holm)
    multiple_testing = {
        "family_definition": "沪深300 × 1Y × 5个冻结信号 × 3期限(5/10/20d) × 3核心下行风险指标(max_dd/break_prior_20_low/worst_from_entry_c)，paired sign-flip mean 双侧 p 值",
        "family_size": len(primary_pvals_for_holm),
        "n_raw_p_lt_005": sum(1 for v in primary_pvals_for_holm.values() if v is not None and v < 0.05),
        "n_holm_p_lt_005": sum(1 for v in holm_1y.values() if v is not None and v < 0.05),
        "n_bh_q_lt_005": sum(1 for v in bh_1y.values() if v is not None and v < 0.05),
        "min_raw_p": min((v for v in primary_pvals_for_holm.values() if v is not None), default=None),
        "min_holm_p": min((v for v in holm_1y.values() if v is not None), default=None),
        "details": [
            {
                "test_id": k,
                "raw_p": primary_pvals_for_holm[k],
                "holm_p": holm_1y[k],
                "bh_q": bh_1y[k],
            }
            for k in sorted(primary_pvals_for_holm, key=lambda x: primary_pvals_for_holm[x] if primary_pvals_for_holm[x] is not None else 1.0)
        ],
    }

    # Policy-flow resonance (P2 audit)
    policy_resonance = _evaluate_policy_resonance(days, panel, raw)

    # Fix 5 tech-ETF confounding diagnostic (1Y window)
    p1y_lo, p1y_hi = periods["1Y"]
    tech_diag = _evaluate_tech_etf_confounding(raw, days, p1y_lo, p1y_hi, n_boot=n_boot, n_perms=n_perms, seed=seed)

    # DB integrity invariant
    db_sha_after = sha256_file(db_path)
    if db_sha_before != db_sha_after:
        raise RuntimeError("只读历史库 SHA-256 发生变化，已终止！")

    report = {
        "meta": {
            "study": "national_team_risk_protection_r2",
            "db_path": str(db_path),
            "db_sha256": db_sha_after,
            "periods": {k: [days[lo], days[hi], hi - lo + 1] for k, (lo, hi) in periods.items()},
            "covariates": list(COVARIATE_NAMES),
            "calipers": COVARIATE_CALIPERS,
            "n_boot": n_boot,
            "max_perms": n_perms,
            "seed": seed,
            "caveats": [
                "ETF净申购不等于国家队实际买入，无法识别申购主体。",
                "历史份额/净值首次采集时间为 2026-12-14 至 2026-12-18，历史可见时刻缺失，T+1 收盘仅为观察基准而非已证可交易收益。",
                "匹配变量(ret_1d, ret_prev1, draw_20, vol_20, trend_ma40)全部在 T 日收盘前已知，不含未来信息；所有检验窗口严格隔离在各自时段内。",
                "第一轮五个信号定义完全冻结、零阈值调优；E1/E2 属第二轮探索性假设，单独报告。",
                "只读研究，不影响现有五套前瞻策略、冻结规则、云端或 QQ。",
            ],
        },
        "signal_descriptions": descriptions,
        "multiple_testing_primary_1y": multiple_testing,
        "policy_resonance_audit": policy_resonance,
        "tech_etf_confounding_1y": tech_diag,
        "results": results,
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "report-r2.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    _write_flat_csv(out_dir / "summary-csi300-r2.csv", report)
    return report


def _write_flat_csv(path: Path, report: Mapping[str, object]) -> None:
    csi = report["results"]["沪深300"]  # type: ignore[index]
    cols = [
        "period", "signal_id", "horizon", "variant", "matched_n", "unmatched_n", "block_len",
        "metric", "hit_mean", "ctrl_mean", "mean_diff", "mean_ci95_lo", "mean_ci95_hi",
        "median_diff", "med_ci95_lo", "med_ci95_hi", "sign_flip_p", "n_perms_actual",
        "hit_q10", "ctrl_q10", "hit_es10", "ctrl_es10",
    ]
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(cols)
        for p_name, p_map in csi.items():
            for sid, s_map in p_map.items():
                for h_key, h_map in s_map.items():
                    for var_key, blk in h_map.items():
                        mets = blk.get("metrics")
                        if not mets:
                            continue
                        m_info = blk["matching"]
                        for mk in ("max_dd", "worst_from_entry_c", "worst_from_entry_l", "break_prior_20_low", "break_t_close", "recovered_t", "days_to_trough", "fwd_ret"):
                            mv = mets.get(mk) or {}
                            if not mv.get("n"):
                                continue
                            md = mv["mean_diff"]
                            med = mv["median_diff"]
                            sf = mv["sign_flip_mean"]
                            w.writerow([
                                p_name, sid, h_key, var_key, m_info["matched_n"], m_info["unmatched_n"], blk["block_len"],
                                mk, mv["hit_mean"], mv["ctrl_mean"], md["obs"], md["ci95_lo"], md["ci95_hi"],
                                med["obs"], med["ci95_lo"], med["ci95_hi"], sf["p_two_sided"], sf["n_perms_actual"],
                                mv.get("hit_q10"), mv.get("ctrl_q10"), mv.get("hit_es10"), mv.get("ctrl_es10"),
                            ])


def main() -> None:
    ap = argparse.ArgumentParser(description="Round 2: matched downside-risk protection study.")
    ap.add_argument("--db", type=Path, default=DEFAULT_DB)
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT)
    ap.add_argument("--start", default=DEFAULT_START)
    ap.add_argument("--end", default=DEFAULT_END)
    ap.add_argument("--boots", type=int, default=DEFAULT_BOOTSTRAPS)
    ap.add_argument("--perms", type=int, default=DEFAULT_PERMS)
    ap.add_argument("--seed", type=int, default=DEFAULT_SEED)
    args = ap.parse_args()
    rep = run_study(args.db, args.out_dir, args.start, args.end, args.boots, args.perms, args.seed)
    mt = rep["multiple_testing_primary_1y"]
    print(f"DONE: db_sha={str(rep['meta']['db_sha256'])[:12]} | Holm family m={mt['family_size']} raw<0.05={mt['n_raw_p_lt_005']} holm<0.05={mt['n_holm_p_lt_005']} bh<0.05={mt['n_bh_q_lt_005']}")
    print(f"OUT: {args.out_dir / 'report-r2.json'}")


if __name__ == "__main__":
    main()

"""Offline validity study of National Team ETF flow & policy proxy signals.

Strictly read-only against `data/history.sqlite` (`?mode=ro`). Does NOT touch
any paper-forward ledger, frozen strategy rule, cloud host, or QQ channel.

Key methodological safeguards:
1. Full history warmup (from 2021-12-13) so 60-day rolling ranks in late 2025 /
   early 2026 have zero cold-start distortion, while primary evaluation is
   scoped strictly to the requested 1-year window (default 2025-12-18..2026-12-17).
2. Zero lookahead in signal construction (`<= T`) and dual execution-delay
   evaluation (`T+1` close baseline and `T+2` close lag stress test).
3. Symmetric de-overlapping (`spaced` applied to both hit and control sets) and
   circular-shift permutation tests (`N=2000`, preserves signal clustering).
4. Explicit covariate balance (`ret_1d`, `draw_20`, `vol_20`) to distinguish
   flow alpha from simple oversold-bounce beta.
5. Explicit `evidence_date` awareness for `named` vs `control` ETF comparisons
   and explicit policy-regex false-positive auditing (`bond` vs `equity` SFISF).
6. Exact SHA-256 verification of the read-only input database before/after run.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import random
import re
import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path
from statistics import mean, median, pstdev
from typing import Callable, Mapping, Sequence

from tools.flows import calculate as calc_index_flows, runs as calc_flow_runs
from tools.quant_engine import BROAD_BASE_GROUPS, HARD_POLICY_PATTERN
from tools.r003 import RULE as R003_RULE, classify as r003_classify
from tools.unit_nav import SAMPLES

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = ROOT / "data/history.sqlite"
DEFAULT_OUT = ROOT / "data/national-team-study"
DEFAULT_START = "2025-12-18"
DEFAULT_END = "2026-12-17"
DEFAULT_SEED = 20261228
DEFAULT_PERMS = 2000

INDEX_MAP: dict[str, str] = {
    "沪深300": "sh000300",
    "中证500": "sh000905",
    "中证1000": "sh000852",
}
HORIZONS: tuple[int, ...] = (1, 5, 10, 20, 60)
DELAYS: tuple[int, ...] = (1, 2)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def pct_change(series: Sequence[float | None], start: int, end: int) -> float | None:
    if start < 0 or end >= len(series) or end < 0:
        return None
    a, b = series[start], series[end]
    if a is None or b is None or a <= 0 or b <= 0:
        return None
    return 100.0 * (b / a - 1.0)


def spaced_indices(indices: Sequence[int], gap: int) -> list[int]:
    kept: list[int] = []
    for idx in sorted(indices):
        if not kept or idx - kept[-1] >= gap:
            kept.append(idx)
    return kept


def _rankdata_avg_ties(vals: Sequence[float]) -> list[float]:
    order = sorted(range(len(vals)), key=lambda i: vals[i])
    ranks = [0.0] * len(vals)
    i = 0
    while i < len(vals):
        j = i
        while j + 1 < len(vals) and vals[order[j + 1]] == vals[order[i]]:
            j += 1
        avg_rank = 0.5 * (i + j) + 1.0
        for k in range(i, j + 1):
            ranks[order[k]] = avg_rank
        i = j + 1
    return ranks


def spearman_ic(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    if len(xs) != len(ys) or len(xs) < 10:
        return None
    rx = _rankdata_avg_ties(xs)
    ry = _rankdata_avg_ties(ys)
    mx, my = mean(rx), mean(ry)
    num = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    dx = math.sqrt(sum((a - mx) ** 2 for a in rx))
    dy = math.sqrt(sum((b - my) ** 2 for b in ry))
    if dx == 0.0 or dy == 0.0:
        return None
    return num / (dx * dy)


def rolling_quantile_flag(
    series: Sequence[float | None],
    lookback: int,
    pct_threshold: float,
    *,
    direction: str = "high",
    positive_only: bool = False,
) -> list[bool | None]:
    """Strictly causal rolling percentile flag using only prior `lookback` valid observations."""
    hist: list[float] = []
    out: list[bool | None] = []
    for val in series:
        if val is None or not math.isfinite(val):
            out.append(None)
            continue
        if len(hist) < lookback:
            out.append(None)
        else:
            window = hist[-lookback:]
            if direction == "high":
                rank = 100.0 * sum(a < val for a in window) / lookback
                flag = rank >= pct_threshold and (val > 0 if positive_only else True)
            elif direction == "low":
                rank = 100.0 * sum(a <= val for a in window) / lookback
                flag = rank <= pct_threshold and (val < 0 if positive_only else True)
            else:
                raise ValueError(f"unsupported direction: {direction}")
            out.append(flag)
        hist.append(val)
    return out


def circular_shift_perm_test(
    mask: Sequence[bool],
    eligible: Sequence[bool],
    returns: Sequence[float | None],
    *,
    n_perms: int = DEFAULT_PERMS,
    seed: int = DEFAULT_SEED,
) -> dict[str, float | int | None]:
    """Circular-shift permutation test over eligible observations.

    Preserves the exact hit count and temporal clustering of the signal mask
    while breaking its alignment with forward returns.
    """
    seq = [
        (bool(m), float(r))
        for m, e, r in zip(mask, eligible, returns)
        if e and r is not None and math.isfinite(r)
    ]
    n = len(seq)
    if n < 20:
        return {"n_obs": n, "p_mean_greater": None, "p_mean_two_sided": None, "p_median_greater": None, "n_perms": 0}
    flags = [x[0] for x in seq]
    rets = [x[1] for x in seq]
    n_hit = sum(flags)
    if n_hit < 3 or n - n_hit < 3:
        return {"n_obs": n, "p_mean_greater": None, "p_mean_two_sided": None, "p_median_greater": None, "n_perms": 0}

    def _diffs(fl: Sequence[bool]) -> tuple[float, float]:
        hits = [r for f, r in zip(fl, rets) if f]
        ctrls = [r for f, r in zip(fl, rets) if not f]
        return mean(hits) - mean(ctrls), median(hits) - median(ctrls)

    obs_mean_diff, obs_med_diff = _diffs(flags)
    rng = random.Random(seed)
    # Use deterministic circular shifts if n <= n_perms, else sample distinct non-zero shifts
    if n - 1 <= n_perms:
        shifts = list(range(1, n))
    else:
        shifts = [rng.randint(1, n - 1) for _ in range(n_perms)]

    ge_mean = 0
    ge_abs_mean = 0
    ge_med = 0
    for s in shifts:
        shifted = flags[s:] + flags[:s]
        dm, dmed = _diffs(shifted)
        if dm >= obs_mean_diff - 1e-12:
            ge_mean += 1
        if abs(dm) >= abs(obs_mean_diff) - 1e-12:
            ge_abs_mean += 1
        if dmed >= obs_med_diff - 1e-12:
            ge_med += 1
    k = len(shifts)
    return {
        "n_obs": n,
        "n_perms": k,
        "obs_mean_diff": round(obs_mean_diff, 4),
        "obs_median_diff": round(obs_med_diff, 4),
        "p_mean_greater": round((ge_mean + 1) / (k + 1), 4),
        "p_mean_two_sided": round((ge_abs_mean + 1) / (k + 1), 4),
        "p_median_greater": round((ge_med + 1) / (k + 1), 4),
    }


def _stats_summary(vals: Sequence[float]) -> dict[str, float | int | None]:
    if not vals:
        return {"n": 0, "mean": None, "median": None, "win_rate_pct": None, "q25": None, "q75": None}
    s = sorted(vals)
    n = len(s)
    q25 = s[int(0.25 * (n - 1))]
    q75 = s[int(0.75 * (n - 1))]
    return {
        "n": n,
        "mean": round(mean(s), 4),
        "median": round(median(s), 4),
        "win_rate_pct": round(100.0 * sum(x > 0 for x in s) / n, 2),
        "q25": round(q25, 4),
        "q75": round(q75, 4),
    }


def evaluate_binary_signal(
    days: Sequence[str],
    prices: Sequence[float | None],
    ret_1d: Sequence[float | None],
    draw_20: Sequence[float | None],
    vol_20: Sequence[float | None],
    signal_mask: Sequence[bool | None],
    eligible_mask: Sequence[bool],
    eval_indices: Sequence[int],
    *,
    horizon: int,
    delay: int,
    n_perms: int = DEFAULT_PERMS,
    seed: int = DEFAULT_SEED,
    run_perm: bool = True,
) -> dict[str, object]:
    """Compare forward index returns on signal vs eligible non-signal days."""
    eval_set = set(eval_indices)
    window_idx = sorted(i for i in eval_set if 0 <= i < len(days))
    hit_idx: list[int] = []
    ctrl_idx: list[int] = []
    fwd_ret_map: dict[int, float] = {}

    for i in window_idx:
        if not eligible_mask[i] or signal_mask[i] is None:
            continue
        r = pct_change(prices, i + delay, i + delay + horizon)
        if r is None:
            continue
        fwd_ret_map[i] = r
        if signal_mask[i]:
            hit_idx.append(i)
        else:
            ctrl_idx.append(i)

    hit_vals = [fwd_ret_map[i] for i in hit_idx]
    ctrl_vals = [fwd_ret_map[i] for i in ctrl_idx]

    hit_sp_idx = spaced_indices(hit_idx, horizon)
    ctrl_sp_idx = spaced_indices(ctrl_idx, horizon)
    hit_sp_vals = [fwd_ret_map[i] for i in hit_sp_idx]
    ctrl_sp_vals = [fwd_ret_map[i] for i in ctrl_sp_idx]

    # Covariate balance (check if signal merely selects bigger crash / higher vol days)
    def _cov_mean(indices: Sequence[int], arr: Sequence[float | None]) -> float | None:
        xs = [arr[i] for i in indices if arr[i] is not None]
        return round(mean(xs), 4) if xs else None

    balance = {
        "hit_ret1d_mean": _cov_mean(hit_idx, ret_1d),
        "ctrl_ret1d_mean": _cov_mean(ctrl_idx, ret_1d),
        "hit_draw20_mean": _cov_mean(hit_idx, draw_20),
        "ctrl_draw20_mean": _cov_mean(ctrl_idx, draw_20),
        "hit_vol20_mean": _cov_mean(hit_idx, vol_20),
        "ctrl_vol20_mean": _cov_mean(ctrl_idx, vol_20),
    }

    hit_s = _stats_summary(hit_vals)
    ctrl_s = _stats_summary(ctrl_vals)
    hit_sp_s = _stats_summary(hit_sp_vals)
    ctrl_sp_s = _stats_summary(ctrl_sp_vals)

    diff_mean = round(hit_s["mean"] - ctrl_s["mean"], 4) if hit_s["mean"] is not None and ctrl_s["mean"] is not None else None
    diff_median = round(hit_s["median"] - ctrl_s["median"], 4) if hit_s["median"] is not None and ctrl_s["median"] is not None else None
    diff_sp_median = (
        round(hit_sp_s["median"] - ctrl_sp_s["median"], 4)
        if hit_sp_s["median"] is not None and ctrl_sp_s["median"] is not None
        else None
    )

    perm = None
    if run_perm:
        # Build aligned arrays restricted to window_idx
        p_mask = [bool(signal_mask[i]) for i in window_idx]
        p_elig = [bool(eligible_mask[i] and signal_mask[i] is not None and i in fwd_ret_map) for i in window_idx]
        p_rets = [fwd_ret_map.get(i) for i in window_idx]
        perm = circular_shift_perm_test(p_mask, p_elig, p_rets, n_perms=n_perms, seed=seed)

    return {
        "horizon": horizon,
        "delay": delay,
        "hit": hit_s,
        "ctrl": ctrl_s,
        "diff_mean": diff_mean,
        "diff_median": diff_median,
        "hit_spaced": hit_sp_s,
        "ctrl_spaced": ctrl_sp_s,
        "diff_spaced_median": diff_sp_median,
        "balance": balance,
        "perm": perm,
        "hit_dates": [days[i] for i in hit_idx],
    }


def _load_db_readonly(db_path: Path) -> dict[str, object]:
    uri = db_path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        days = [
            str(r[0])
            for r in db.execute("SELECT day FROM daily WHERE symbol='sh000300' ORDER BY day")
        ]
        daily_close: dict[tuple[str, str], float] = {}
        daily_high: dict[tuple[str, str], float] = {}
        daily_low: dict[tuple[str, str], float] = {}
        daily_vol: dict[tuple[str, str], float] = {}
        for sym, d, h, lo, c, v in db.execute("SELECT symbol, day, high, low, close, volume FROM daily"):
            daily_close[(str(sym), str(d))] = float(c)
            daily_high[(str(sym), str(d))] = float(h)
            daily_low[(str(sym), str(d))] = float(lo)
            daily_vol[(str(sym), str(d))] = float(v)

        units: dict[tuple[str, str], float] = {
            (str(c), str(d)): float(s)
            for c, d, s in db.execute("SELECT code, day, shares FROM units")
            if s is not None
        }
        unit_nav: dict[tuple[str, str], tuple[float | None, str]] = {}
        nav_first_seen: dict[str, tuple[str, str]] = {}
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='unit_nav'").fetchone():
            for c, d, nav, note in db.execute("SELECT code, day, nav, note FROM unit_nav"):
                unit_nav[(str(c), str(d))] = (float(nav) if nav is not None else None, str(note or ""))
            for c, lo, hi in db.execute("SELECT code, min(first_seen), max(first_seen) FROM unit_nav GROUP BY code"):
                nav_first_seen[str(c)] = (str(lo), str(hi))

        articles = [
            (str(d), str(src), str(title or ""), str(url))
            for d, src, title, url in db.execute("SELECT day, source, title, url FROM articles ORDER BY day")
        ]
        iv_bounds: dict[str, tuple[int, str, str]] = {}
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='input_versions'").fetchone():
            for kind, cnt, lo, hi in db.execute(
                "SELECT kind, count(*), min(recorded_utc), max(recorded_utc) FROM input_versions GROUP BY kind"
            ):
                iv_bounds[str(kind)] = (int(cnt), str(lo), str(hi))

    return {
        "days": days,
        "close": daily_close,
        "high": daily_high,
        "low": daily_low,
        "volume": daily_vol,
        "units": units,
        "unit_nav": unit_nav,
        "nav_first_seen": nav_first_seen,
        "articles": articles,
        "input_versions": iv_bounds,
    }


def _symbol_for_code(code: str) -> str:
    return ("sh" if code.startswith(("5", "6")) else "sz") + code


def build_feature_panel(raw: Mapping[str, object]) -> dict[str, object]:
    """Build strictly causal daily features for indices and broad-base ETF groups."""
    days: list[str] = list(raw["days"])  # type: ignore[arg-type]
    close_map: Mapping[tuple[str, str], float] = raw["close"]  # type: ignore[assignment]
    units: Mapping[tuple[str, str], float] = raw["units"]  # type: ignore[assignment]
    unit_nav: Mapping[tuple[str, str], tuple[float | None, str]] = raw["unit_nav"]  # type: ignore[assignment]
    n_days = len(days)

    # 1. Index prices, ret_1d, draw_20, vol_20
    indices: dict[str, dict[str, list[float | None]]] = {}
    for name, sym in INDEX_MAP.items():
        p = [close_map.get((sym, d)) for d in days]
        ret1: list[float | None] = [None] + [pct_change(p, i - 1, i) for i in range(1, n_days)]
        draw20: list[float | None] = []
        vol20: list[float | None] = []
        for i in range(n_days):
            win_p = [x for x in p[max(0, i - 19) : i + 1] if x is not None]
            draw20.append(100.0 * (p[i] / max(win_p) - 1.0) if p[i] is not None and len(win_p) == 20 else None)
            win_r = [x for x in ret1[max(0, i - 19) : i + 1] if x is not None]
            vol20.append(pstdev(win_r) if len(win_r) == 20 else None)
        indices[name] = {"p": p, "ret_1d": ret1, "draw_20": draw20, "vol_20": vol20}

    # 2. Flows via repo's canonical tools.flows.calculate (named vs control + flow_down + flow_top)
    flows_by_idx: dict[str, dict[str, list[float | None]]] = {}
    for name in INDEX_MAP:
        samples = [s for s in SAMPLES if s["index"] == name]
        metrics: list[tuple[float | None, float | None, float | None]] = []
        amounts, named_rate, ctrl_rate, rate_gap = calc_index_flows(
            days, samples, units, unit_nav, prices=indices[name]["p"], metrics=metrics
        )
        flow_top, flow_named_share, flow_down = map(list, zip(*metrics))
        run_len, run_amt = map(list, zip(*calc_flow_runs(amounts)))

        # Also compute unconstrained named/control rate gap for diagnostic comparison
        # (explicitly labeled as post-hoc-sample diagnostic, NOT live-executable before 2026-03-31)
        raw_gap: list[float | None] = []
        raw_named_r: list[float | None] = []
        raw_ctrl_r: list[float | None] = []
        for i, d in enumerate(days):
            prev = days[i - 1] if i else ""
            nr_list: list[float] = []
            cr_list: list[float] = []
            ok = i > 0
            for s in samples:
                c = s["code"]
                if prev < s["listed"] or d in s.get("unit_changes", []):
                    ok = False
                    break
                b = units.get((c, prev))
                a = units.get((c, d))
                nv, note = unit_nav.get((c, d), (None, ""))
                pnv = unit_nav.get((c, prev), (None, ""))[0]
                if not b or not a or not nv or not pnv or abs(nv / pnv - 1.0) > 0.15 or any(w in note for w in ("拆分", "折算", "合并")):
                    ok = False
                    break
                r = (a / b - 1.0) * 100.0
                (nr_list if s["role"] == "named" else cr_list).append(r)
            if ok and nr_list and cr_list:
                nm, cm = median(nr_list), median(cr_list)
                raw_named_r.append(nm)
                raw_ctrl_r.append(cm)
                raw_gap.append(nm - cm)
            else:
                raw_named_r.append(None)
                raw_ctrl_r.append(None)
                raw_gap.append(None)

        flows_by_idx[name] = {
            "flow_1": amounts,
            "flow_top": list(flow_top),
            "flow_named_share": list(flow_named_share),
            "flow_down": list(flow_down),
            "flow_run": list(run_len),
            "flow_run_amt": list(run_amt),
            "named_rate": named_rate,
            "control_rate": ctrl_rate,
            "rate_gap": rate_gap,
            "raw_named_rate": raw_named_r,
            "raw_control_rate": raw_ctrl_r,
            "raw_rate_gap": raw_gap,
        }

    flow_sync_3g: list[int | None] = [
        None if any(flows_by_idx[n]["flow_1"][i] is None for n in INDEX_MAP)
        else sum(1 for n in INDEX_MAP if (flows_by_idx[n]["flow_1"][i] or 0.0) > 0)
        for i in range(n_days)
    ]
    total_flow_3g: list[float | None] = [
        None if any(flows_by_idx[n]["flow_1"][i] is None for n in INDEX_MAP)
        else sum(float(flows_by_idx[n]["flow_1"][i] or 0.0) for n in INDEX_MAP)
        for i in range(n_days)
    ]
    for name in INDEX_MAP:
        flows_by_idx[name]["flow_sync"] = flow_sync_3g

    # 3. Exact Q001/Q002/Q006 BROAD_BASE_GROUPS expansion count (4 groups)
    broad_expand_cnt: list[int | None] = []
    broad_group_delta: dict[str, list[float | None]] = {g: [] for g in BROAD_BASE_GROUPS}
    for i, d in enumerate(days):
        if i == 0:
            broad_expand_cnt.append(None)
            for g in BROAD_BASE_GROUPS:
                broad_group_delta[g].append(None)
            continue
        prev = days[i - 1]
        exp_cnt = 0
        all_ok = True
        for g, codes in BROAD_BASE_GROUPS.items():
            s_prev = [units.get((c, prev)) for c in codes]
            s_cur = [units.get((c, d)) for c in codes]
            if any(x is None or x <= 0 for x in s_prev + s_cur):
                broad_group_delta[g].append(None)
                all_ok = False
            else:
                diff = sum(float(x) for x in s_cur) - sum(float(x) for x in s_prev)
                broad_group_delta[g].append(diff)
                if diff > 0:
                    exp_cnt += 1
        broad_expand_cnt.append(exp_cnt if all_ok else None)

    # 4. Exact lagged broad_ok as used inside Q001/Q002 policy_filter:
    #    at signal day T, check if any sync day (>=3 of 4 groups expanding) falls in [T-11, T-2]
    sync_3of4_flags = [None if c is None else (c >= 3) for c in broad_expand_cnt]
    q001_broad_shield_10d: list[bool | None] = []
    for i in range(n_days):
        if i < 11:
            q001_broad_shield_10d.append(None)
        else:
            win = sync_3of4_flags[i - 11 : i - 1]  # indices [i-11 .. i-2] inclusive (10 days, lag>=2)
            q001_broad_shield_10d.append(any(bool(x) for x in win))

    # 5. Extra broad ETFs (close-proxy flow, NOT used in canonical 3g/4g signals)
    extra_codes = ("588000", "588080", "159915", "159338")
    extra_flows: dict[str, dict[str, object]] = {}
    split_flags: list[dict[str, object]] = []
    for code in extra_codes:
        sym = _symbol_for_code(code)
        amts: list[float | None] = [None]
        for i in range(1, n_days):
            d0, d1 = days[i - 1], days[i]
            s0, s1 = units.get((code, d0)), units.get((code, d1))
            c0, c1 = close_map.get((sym, d0)), close_map.get((sym, d1))
            if s0 and s1 and c0 and c1:
                if abs(c1 / c0 - 1.0) >= 0.15:
                    split_flags.append({"code": code, "day": d1, "close_chg_pct": round((c1 / c0 - 1.0) * 100.0, 2)})
                amts.append((s1 - s0) * c1 / 1e8)
            else:
                amts.append(None)
        extra_flows[code] = {"flow_yuan_close_proxy": amts}

    # 6. Policy articles matching HARD_POLICY_PATTERN (plus manual equity-vs-bond audit tag)
    policy_hits: list[dict[str, object]] = []
    for d, src, title, url in raw["articles"]:  # type: ignore[assignment]
        if (src == "huijin" and ("增持" in title or "ETF" in title)) or HARD_POLICY_PATTERN.search(title):
            is_bond_sfisf = ("债市" in title and "互换便利" in title)
            policy_hits.append({
                "day": d,
                "source": src,
                "title": title,
                "url": url,
                "classification": "false_positive_bond_sfisf" if is_bond_sfisf else "equity_stabilization",
            })

    return {
        "days": days,
        "indices": indices,
        "flows": flows_by_idx,
        "flow_sync_3g": flow_sync_3g,
        "total_flow_3g": total_flow_3g,
        "broad_expand_cnt": broad_expand_cnt,
        "broad_group_delta": broad_group_delta,
        "sync_3of4_flags": sync_3of4_flags,
        "q001_broad_shield_10d": q001_broad_shield_10d,
        "extra_flows": extra_flows,
        "extra_price_jump_flags": split_flags,
        "policy_hits": policy_hits,
    }


def compute_monthly_landscape(
    days: Sequence[str],
    panel: Mapping[str, object],
    start_day: str,
    end_day: str,
) -> list[dict[str, object]]:
    indices = panel["indices"]  # type: ignore[index]
    flows = panel["flows"]  # type: ignore[index]
    broad_cnt = panel["broad_expand_cnt"]  # type: ignore[index]

    months: dict[str, list[int]] = defaultdict(list)
    for i, d in enumerate(days):
        if start_day <= d <= end_day:
            months[d[:7]].append(i)

    rows: list[dict[str, object]] = []
    for ym in sorted(months):
        idxs = months[ym]
        i0, i1 = idxs[0], idxs[-1]
        prev_idx = i0 - 1 if i0 > 0 else i0
        row: dict[str, object] = {
            "month": ym,
            "trading_days": len(idxs),
            "sync_3of4_days": sum(1 for i in idxs if (broad_cnt[i] or 0) >= 3),
            "sync_4of4_days": sum(1 for i in idxs if broad_cnt[i] == 4),
        }
        tot = 0.0
        for name in INDEX_MAP:
            fvals = [float(flows[name]["flow_1"][i]) for i in idxs if flows[name]["flow_1"][i] is not None]
            fsum = round(sum(fvals), 2)
            tot += fsum
            ret = pct_change(indices[name]["p"], prev_idx, i1)
            row[f"{name}_flow_yi"] = fsum
            row[f"{name}_ret_pct"] = round(ret, 2) if ret is not None else None
        row["total_3g_flow_yi"] = round(tot, 2)
        rows.append(row)
    return rows


def evaluate_lagged_etf_flow_filter(
    raw: Mapping[str, object],
    start_day: str,
    end_day: str,
    *,
    codes: Sequence[str] = ("510300", "510500", "512100", "588170", "512480", "515980", "562500"),
) -> dict[str, object]:
    """Evaluate exact Q001 `_lagged_etf_flow_confirmed` rule as a standalone return filter."""
    days: list[str] = list(raw["days"])  # type: ignore[arg-type]
    close_map: Mapping[tuple[str, str], float] = raw["close"]  # type: ignore[assignment]
    units: Mapping[tuple[str, str], float] = raw["units"]  # type: ignore[assignment]
    eval_idx = [i for i, d in enumerate(days) if start_day <= d <= end_day]

    results: dict[str, object] = {}
    for code in codes:
        sym = _symbol_for_code(code)
        p = [close_map.get((sym, d)) for d in days]
        s = [units.get((code, d)) for d in days]
        # Signal evaluated at day T close (corresponding to idx_prev = T, so shares <= T-1)
        mask: list[bool | None] = []
        for i in range(len(days)):
            if i < 6 or s[i - 1] is None or s[i - 2] is None or s[i - 6] is None:
                mask.append(None)
                continue
            ok = (s[i - 2] > 0 and s[i - 1] > s[i - 2]) or (s[i - 6] > 0 and (s[i - 1] / s[i - 6] - 1.0) >= 0.005)
            mask.append(bool(ok))
        elig = [m is not None for m in mask]
        by_h: dict[str, object] = {}
        for h in (1, 5, 10, 20):
            # Entry is T+1 close (since signal T uses shares <= T-1, fully known before T+1 close!)
            ev = evaluate_binary_signal(
                days, p, [None] * len(days), [None] * len(days), [None] * len(days),
                mask, elig, eval_idx, horizon=h, delay=1, run_perm=(h in (5, 20)),
                seed=DEFAULT_SEED + int(code) + h,
            )
            by_h[f"{h}d"] = {
                "hit_n": ev["hit"]["n"],
                "ctrl_n": ev["ctrl"]["n"],
                "hit_mean": ev["hit"]["mean"],
                "ctrl_mean": ev["ctrl"]["mean"],
                "hit_median": ev["hit"]["median"],
                "ctrl_median": ev["ctrl"]["median"],
                "diff_median": ev["diff_median"],
                "diff_spaced_median": ev["diff_spaced_median"],
                "perm_p_two_sided": ev["perm"]["p_mean_two_sided"] if ev["perm"] else None,
            }
        results[code] = by_h
    return results


def _build_signal_definitions(
    panel: Mapping[str, object],
    index_name: str,
) -> dict[str, tuple[list[bool | None], list[bool], str]]:
    """Return map: signal_id -> (mask, eligible_mask, description)."""
    days: list[str] = list(panel["days"])  # type: ignore[arg-type]
    n = len(days)
    idx_data = panel["indices"][index_name]  # type: ignore[index]
    fl = panel["flows"][index_name]  # type: ignore[index]
    ret1 = idx_data["ret_1d"]
    draw20 = idx_data["draw_20"]
    broad_cnt: list[int | None] = panel["broad_expand_cnt"]  # type: ignore[assignment]
    total_flow_3g: list[float | None] = panel["total_flow_3g"]  # type: ignore[assignment]
    flow_sync_3g: list[int | None] = panel["flow_sync_3g"]  # type: ignore[assignment]

    is_down = [r is not None and r < 0 for r in ret1]
    all_valid_broad = [c is not None for c in broad_cnt]

    # S1: exact BROAD_BASE_GROUPS >= 3/4 expanding
    s1_mask = [None if c is None else (c >= 3) for c in broad_cnt]
    # S1b: strict 4/4 expanding
    s1b_mask = [None if c is None else (c == 4) for c in broad_cnt]
    # S1c: BROAD_BASE_GROUPS >= 3/4 AND index down day (eligible = down days with broad data)
    s1c_elig = [is_down[i] and all_valid_broad[i] for i in range(n)]
    s1c_mask = [None if not s1c_elig[i] else bool(s1_mask[i]) for i in range(n)]

    # S2a: 3-group total named net inflow strictly > prior 60d P90 (and positive)
    s2a_flag = rolling_quantile_flag(total_flow_3g, 60, 90.0, direction="high", positive_only=True)
    s2a_elig = [f is not None for f in s2a_flag]

    # S2b: Down-day high-intensity net inflow (flow_down > 0, > prior 60 valid down days P80)
    s2b_flag = rolling_quantile_flag(fl["flow_down"], 60, 80.0, direction="high", positive_only=True)
    s2b_elig = [is_down[i] and s2b_flag[i] is not None for i in range(n)]

    # S2c: Exact R003 rule (draw_20 <= -3%, down-day P80, top >= 70%, sync >= 2)
    r003_input = {
        "draw_20": draw20,
        "flow_down": fl["flow_down"],
        "flow_top": fl["flow_top"],
        "flow_sync": flow_sync_3g,
    }
    r003_rows = r003_classify(r003_input, R003_RULE)
    s2c_elig = [False] * n
    s2c_mask: list[bool | None] = [None] * n
    for i, _rank, _high, _focused, hit in r003_rows:
        s2c_elig[i] = True
        s2c_mask[i] = bool(hit)

    # S2d: Consecutive positive flow days >= 3
    s2d_mask = [None if r is None else (r >= 3) for r in fl["flow_run"]]
    s2d_elig = [m is not None for m in s2d_mask]

    # S2e: Down day AND all 3 priced broad-base groups net inflow > 0
    s2e_elig = [is_down[i] and flow_sync_3g[i] is not None for i in range(n)]
    s2e_mask = [None if not s2e_elig[i] else (flow_sync_3g[i] == 3) for i in range(n)]

    # S2f: Contrarian check - 3-group total named net outflow strictly <= prior 60d P10
    s2f_flag = rolling_quantile_flag(total_flow_3g, 60, 10.0, direction="low", positive_only=True)
    s2f_elig = [f is not None for f in s2f_flag]

    # S3a: Evidence-gated named_rate > control_rate (only valid after all control evidence_dates)
    s3a_elig = [g is not None for g in fl["rate_gap"]]
    s3a_mask = [None if g is None else (g > 0) for g in fl["rate_gap"]]

    # S3b: Unconstrained down-day named expansion > control expansion (diagnostic!)
    s3b_elig = [is_down[i] and fl["raw_rate_gap"][i] is not None and fl["raw_named_rate"][i] is not None for i in range(n)]
    s3b_mask = [
        None if not s3b_elig[i] else (float(fl["raw_named_rate"][i]) > 0 and float(fl["raw_rate_gap"][i]) > 0)
        for i in range(n)
    ]

    # S3c: Evidence-gated down-day named > 0 AND named > control
    s3c_elig = [is_down[i] and fl["rate_gap"][i] is not None and fl["named_rate"][i] is not None for i in range(n)]
    s3c_mask = [
        None if not s3c_elig[i] else (float(fl["named_rate"][i]) > 0 and float(fl["rate_gap"][i]) > 0)
        for i in range(n)
    ]

    return {
        "S1_broad_sync_3of4": (s1_mask, all_valid_broad, "4大宽基(Q001/Q002口径)当日至少3组份额净增加"),
        "S1b_broad_sync_4of4": (s1b_mask, all_valid_broad, "4大宽基当日全部4组份额净增加"),
        "S1c_broad_sync_on_down": (s1c_mask, s1c_elig, "指数下跌日且4大宽基至少3组份额净增加（对照=下跌日未达）"),
        "S2a_flow_3g_p90": (s2a_flag, s2a_elig, "三大宽基合计估算净申购>0且超此前60日90%分位"),
        "S2b_flow_down_p80": (s2b_flag, s2b_elig, "指数下跌日净申购强度>0且超此前60个下跌日80%分位"),
        "S2c_r003_full": (s2c_mask, s2c_elig, "R003完整条件(回撤>=3%+下跌P80+集中>=70%+同步>=2组)"),
        "S2d_flow_run_ge3": (s2d_mask, s2d_elig, "目标指数披露组连续>=3日估算净申购为正"),
        "S2e_down_sync_3of3": (s2e_mask, s2e_elig, "指数下跌日且三大宽基估算净申购全部为正（对照=下跌日未达）"),
        "S2f_flow_3g_outflow_p10": (s2f_flag, s2f_elig, "反向对照：三大宽基合计估算净赎回达此前60日极端10%"),
        "S3a_rate_gap_pos_evidenced": (s3a_mask, s3a_elig, "证据日后：披露组扩份率中位数>同指数对照组"),
        "S3b_raw_down_gap_pos": (s3b_mask, s3b_elig, "诊断(含证据日前)：下跌日披露组扩份>0且高于同指数对照组"),
        "S3c_evidenced_down_gap_pos": (s3c_mask, s3c_elig, "证据日后：下跌日披露组扩份>0且高于同指数对照组"),
    }


def run_study(
    db_path: Path = DEFAULT_DB,
    out_dir: Path = DEFAULT_OUT,
    start_day: str = DEFAULT_START,
    end_day: str = DEFAULT_END,
    n_perms: int = DEFAULT_PERMS,
    seed: int = DEFAULT_SEED,
) -> dict[str, object]:
    db_sha_before = sha256_file(db_path)
    raw = _load_db_readonly(db_path)
    panel = build_feature_panel(raw)
    days: list[str] = list(panel["days"])  # type: ignore[arg-type]

    eval_1y = [i for i, d in enumerate(days) if start_day <= d <= end_day]
    if not eval_1y:
        raise ValueError(f"评估区间无交易日: {start_day}..{end_day}")
    mid_day = "2026-07-01"
    eval_1h = [i for i in eval_1y if days[i] < mid_day]
    eval_2h = [i for i in eval_1y if days[i] >= mid_day]
    eval_post_ev = [i for i in eval_1y if days[i] > "2026-03-31"]
    eval_prior = [i for i, d in enumerate(days) if d < start_day]

    # Monthly landscape
    monthly = compute_monthly_landscape(days, panel, start_day, end_day)

    # Signal evaluation across indices (1Y primary: all horizons & delays)
    signals_1y: dict[str, dict[str, dict[str, object]]] = {}
    descriptions: dict[str, str] = {}
    subperiod_checks: dict[str, dict[str, object]] = {}
    prior_ref: dict[str, dict[str, object]] = {}
    ic_summary: dict[str, dict[str, object]] = {}

    for idx_name in INDEX_MAP:
        idx_d = panel["indices"][idx_name]  # type: ignore[index]
        fl = panel["flows"][idx_name]  # type: ignore[index]
        defs = _build_signal_definitions(panel, idx_name)
        signals_1y[idx_name] = {}

        # Continuous IC (all days in 1Y, plus down-days only for flow_down)
        ic_map: dict[str, dict[str, float | int | None]] = {}
        cont_series = {
            "total_flow_3g_yi": (panel["total_flow_3g"], False),
            "index_flow_yi": (fl["flow_1"], False),
            "broad_expand_cnt": (panel["broad_expand_cnt"], False),
            "flow_down_pct": (fl["flow_down"], True),
            "raw_rate_gap_pct": (fl["raw_rate_gap"], False),
        }
        for cname, (arr, _down_only) in cont_series.items():
            ic_h: dict[str, float | int | None] = {}
            for h in (1, 5, 10, 20):
                for delay in (1, 2):
                    xs, ys = [], []
                    for i in eval_1y:
                        v = arr[i]
                        r = pct_change(idx_d["p"], i + delay, i + delay + h)
                        if v is not None and r is not None and math.isfinite(v) and math.isfinite(r):
                            xs.append(float(v))
                            ys.append(r)
                    val = spearman_ic(xs, ys)
                    ic_h[f"{h}d_T+{delay}"] = round(val, 4) if val is not None else None
                    if delay == 1:
                        ic_h[f"{h}d_n"] = len(xs)
            ic_map[cname] = ic_h
        ic_summary[idx_name] = ic_map

        for sid, (mask, elig, desc) in defs.items():
            descriptions[sid] = desc
            sig_res: dict[str, object] = {}
            for delay in DELAYS:
                dkey = f"T+{delay}"
                dmap: dict[str, object] = {}
                for h in HORIZONS:
                    run_p = (delay == 1 and h in (1, 5, 10, 20))
                    dmap[f"{h}d"] = evaluate_binary_signal(
                        days, idx_d["p"], idx_d["ret_1d"], idx_d["draw_20"], idx_d["vol_20"],
                        mask, elig, eval_1y, horizon=h, delay=delay,
                        n_perms=n_perms, seed=seed + hash((idx_name, sid, h)) % 10000,
                        run_perm=run_p,
                    )
                sig_res[dkey] = dmap
            signals_1y[idx_name][sid] = sig_res

        # Subperiod & prior 4Y baseline (focused on CSI300 for compact clarity, plus 5d/20d T+1)
        if idx_name == "沪深300":
            for sid, (mask, elig, _desc) in defs.items():
                sp: dict[str, object] = {}
                for label, eidx in (("1H", eval_1h), ("2H", eval_2h), ("post_ev", eval_post_ev)):
                    sp[label] = {
                        f"{h}d": {
                            "hit_n": ev["hit"]["n"],
                            "ctrl_n": ev["ctrl"]["n"],
                            "hit_median": ev["hit"]["median"],
                            "ctrl_median": ev["ctrl"]["median"],
                            "diff_median": ev["diff_median"],
                            "diff_spaced_median": ev["diff_spaced_median"],
                        }
                        for h in (5, 20)
                        for ev in [evaluate_binary_signal(
                            days, idx_d["p"], idx_d["ret_1d"], idx_d["draw_20"], idx_d["vol_20"],
                            mask, elig, eidx, horizon=h, delay=1, run_perm=False,
                        )]
                    }
                subperiod_checks[sid] = sp

                pr: dict[str, object] = {}
                for h in (1, 5, 10, 20):
                    ev = evaluate_binary_signal(
                        days, idx_d["p"], idx_d["ret_1d"], idx_d["draw_20"], idx_d["vol_20"],
                        mask, elig, eval_prior, horizon=h, delay=1, run_perm=(h in (5, 20)),
                        n_perms=n_perms, seed=seed + 999 + h,
                    )
                    pr[f"{h}d"] = {
                        "hit_n": ev["hit"]["n"],
                        "ctrl_n": ev["ctrl"]["n"],
                        "hit_mean": ev["hit"]["mean"],
                        "ctrl_mean": ev["ctrl"]["mean"],
                        "hit_median": ev["hit"]["median"],
                        "ctrl_median": ev["ctrl"]["median"],
                        "diff_median": ev["diff_median"],
                        "diff_spaced_median": ev["diff_spaced_median"],
                        "perm_p_two_sided": ev["perm"]["p_mean_two_sided"] if ev["perm"] else None,
                    }
                prior_ref[sid] = pr

    # Q001 macro_shield 10d active rate audit
    q001_shield = panel["q001_broad_shield_10d"]
    shield_1y = [q001_shield[i] for i in eval_1y if q001_shield[i] is not None]
    shield_prior = [q001_shield[i] for i in eval_prior if q001_shield[i] is not None]
    broad_cnt = panel["broad_expand_cnt"]
    macro_audit = {
        "1y_days": len(shield_1y),
        "1y_shield_true": sum(1 for x in shield_1y if x),
        "1y_shield_false": sum(1 for x in shield_1y if not x),
        "1y_vacuum_pct": round(100.0 * sum(1 for x in shield_1y if not x) / len(shield_1y), 2) if shield_1y else None,
        "1y_daily_sync_3of4_days": sum(1 for i in eval_1y if (broad_cnt[i] or 0) >= 3),
        "prior_days": len(shield_prior),
        "prior_vacuum_pct": round(100.0 * sum(1 for x in shield_prior if not x) / len(shield_prior), 2) if shield_prior else None,
    }

    # Policy hits in 1Y window (case-study audit)
    policy_1y = []
    for item in panel["policy_hits"]:  # type: ignore[assignment]
        d = str(item["day"])
        if start_day <= d <= end_day:
            # Find first trading day >= d
            pos = next((i for i, td in enumerate(days) if td >= d), None)
            rets: dict[str, float | None] = {}
            if pos is not None:
                for h in (1, 5, 10, 20):
                    r = pct_change(panel["indices"]["沪深300"]["p"], pos, pos + h)  # type: ignore[index]
                    rets[f"csi300_{h}d_from_pub"] = round(r, 2) if r is not None else None
            policy_1y.append({**item, "event_trading_day": days[pos] if pos is not None else None, "returns": rets})

    # Top-10 biggest inflow & outflow days in 1Y (for sanity checking & economic context)
    flow_events_1y = [
        {
            "day": days[i],
            "total_3g_yi": round(float(panel["total_flow_3g"][i]), 2),  # type: ignore[index]
            "hs300_yi": round(float(panel["flows"]["沪深300"]["flow_1"][i]), 2),  # type: ignore[index]
            "zz500_yi": round(float(panel["flows"]["中证500"]["flow_1"][i]), 2),  # type: ignore[index]
            "zz1000_yi": round(float(panel["flows"]["中证1000"]["flow_1"][i]), 2),  # type: ignore[index]
            "broad_expand_cnt": panel["broad_expand_cnt"][i],  # type: ignore[index]
            "csi300_ret1d": round(float(panel["indices"]["沪深300"]["ret_1d"][i]), 2) if panel["indices"]["沪深300"]["ret_1d"][i] is not None else None,  # type: ignore[index]
            "csi300_T1_to_T6_5d": round(r5, 2) if (r5 := pct_change(panel["indices"]["沪深300"]["p"], i + 1, i + 6)) is not None else None,  # type: ignore[index]
            "csi300_T1_to_T21_20d": round(r20, 2) if (r20 := pct_change(panel["indices"]["沪深300"]["p"], i + 1, i + 21)) is not None else None,  # type: ignore[index]
        }
        for i in eval_1y
        if panel["total_flow_3g"][i] is not None  # type: ignore[index]
    ]
    top_inflows = sorted(flow_events_1y, key=lambda x: x["total_3g_yi"], reverse=True)[:10]
    top_outflows = sorted(flow_events_1y, key=lambda x: x["total_3g_yi"])[:10]

    # Standalone lagged ETF flow confirmation check
    lagged_etf = evaluate_lagged_etf_flow_filter(raw, start_day, end_day)

    # DB integrity invariant
    db_sha_after = sha256_file(db_path)
    if db_sha_before != db_sha_after:
        raise RuntimeError("只读历史库 SHA-256 发生变化，已终止！")

    report = {
        "meta": {
            "study": "national_team_signal_validity_1y",
            "db_path": str(db_path),
            "db_sha256": db_sha_after,
            "start_day": days[eval_1y[0]],
            "end_day": days[eval_1y[-1]],
            "n_days_1y": len(eval_1y),
            "prior_start": days[eval_prior[0]] if eval_prior else None,
            "prior_end": days[eval_prior[-1]] if eval_prior else None,
            "n_days_prior": len(eval_prior),
            "n_perms": n_perms,
            "seed": seed,
            "input_versions": raw["input_versions"],
            "unit_nav_first_seen_sample": raw["nav_first_seen"],
            "extra_price_jump_flags": panel["extra_price_jump_flags"],
            "caveats": [
                "ETF份额扩张与机构持仓披露须分开解释，不能据扩份认定国家队买入。",
                "history.sqlite 中 unit_nav / units / daily 的首次采集时间均为 2026-12-14 至 2026-12-18，历史可见时刻缺失，因此同步报告 T+1 与 T+2 收盘基准。",
                "固定样本池基于事后年报/半年报披露选取，2026-03-31 之前的 named vs control 存在样本选择偏差。",
                "本研究完全只读、隔离于 data/national-team-study/，不影响现有五套策略前瞻验证。",
            ],
        },
        "macro_shield_audit": macro_audit,
        "monthly_landscape": monthly,
        "top_inflows_1y": top_inflows,
        "top_outflows_1y": top_outflows,
        "policy_hits_1y": policy_1y,
        "signal_descriptions": descriptions,
        "ic_summary_1y": ic_summary,
        "signals_1y": signals_1y,
        "subperiod_checks_csi300": subperiod_checks,
        "prior_4y_reference_csi300": prior_ref,
        "lagged_etf_flow_filter_1y": lagged_etf,
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "report-1y.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    _write_summary_csv(out_dir / "summary-csi300-1y.csv", report)
    _write_monthly_csv(out_dir / "monthly-flows-1y.csv", monthly)
    return report


def _write_summary_csv(path: Path, report: Mapping[str, object]) -> None:
    csi = report["signals_1y"]["沪深300"]  # type: ignore[index]
    cols = [
        "signal_id", "delay", "horizon", "hit_n", "ctrl_n",
        "hit_mean", "ctrl_mean", "diff_mean",
        "hit_median", "ctrl_median", "diff_median",
        "hit_win_pct", "ctrl_win_pct",
        "hit_sp_n", "ctrl_sp_n", "diff_sp_median",
        "hit_ret1d", "ctrl_ret1d", "hit_draw20", "ctrl_draw20",
        "perm_p_mean_2s", "perm_p_mean_gt", "perm_p_med_gt",
    ]
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(cols)
        for sid, dmap in csi.items():
            for delay_key, hmap in dmap.items():
                for h_key, ev in hmap.items():
                    perm = ev.get("perm") or {}
                    bal = ev["balance"]
                    w.writerow([
                        sid, delay_key, h_key,
                        ev["hit"]["n"], ev["ctrl"]["n"],
                        ev["hit"]["mean"], ev["ctrl"]["mean"], ev["diff_mean"],
                        ev["hit"]["median"], ev["ctrl"]["median"], ev["diff_median"],
                        ev["hit"]["win_rate_pct"], ev["ctrl"]["win_rate_pct"],
                        ev["hit_spaced"]["n"], ev["ctrl_spaced"]["n"], ev["diff_spaced_median"],
                        bal["hit_ret1d_mean"], bal["ctrl_ret1d_mean"], bal["hit_draw20_mean"], bal["ctrl_draw20_mean"],
                        perm.get("p_mean_two_sided"), perm.get("p_mean_greater"), perm.get("p_median_greater"),
                    ])


def _write_monthly_csv(path: Path, rows: Sequence[Mapping[str, object]]) -> None:
    if not rows:
        return
    cols = list(rows[0].keys())
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(cols)
        for r in rows:
            w.writerow([r.get(c) for c in cols])


def main() -> None:
    ap = argparse.ArgumentParser(description="Validate National Team ETF flow signals over recent 1 year.")
    ap.add_argument("--db", type=Path, default=DEFAULT_DB)
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT)
    ap.add_argument("--start", default=DEFAULT_START)
    ap.add_argument("--end", default=DEFAULT_END)
    ap.add_argument("--perms", type=int, default=DEFAULT_PERMS)
    ap.add_argument("--seed", type=int, default=DEFAULT_SEED)
    args = ap.parse_args()
    rep = run_study(args.db, args.out_dir, args.start, args.end, args.perms, args.seed)
    meta = rep["meta"]
    print(f"DONE: {meta['start_day']}..{meta['end_day']} ({meta['n_days_1y']} days), db_sha={str(meta['db_sha256'])[:12]}")
    print(f"OUT: {args.out_dir / 'report-1y.json'}")


if __name__ == "__main__":
    main()

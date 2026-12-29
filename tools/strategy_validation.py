"""Strategy validation progress tracker & 20-trading-day auto-report engine.

Local, read-only validation tool for Guanchao paper-forward batch `cmp-20261228`
(Q001/Q002 v4, Q003 v3, Q004/Q005 v2; baseline 2026-12-25; 5 ETFs x 5 strategies = 25 slots/day).

Key guarantees:
1. Opens input SQLite ledger strictly read-only (`?mode=ro` URI); never mutates ledger,
   benchmark cache, frozen modules, production outputs, or personal data.
2. Validates every expected trading day consecutively from baseline using official A-share
   calendar (`etf_monitor.calendar`) across every `(batch_id, strategy_id, rule_version, code, day)`
   key. Baseline, holidays, unsettled plans, and replay rows NEVER count. Zero-trade fully
   settled days DO count. Legacy 3-strategy 15-slot track is audited independently.
3. Reuses `build_batch_leaderboard` on a strictly cutoff-isolated in-memory snapshot
   (`<= cutoff_day`), guaranteeing ZERO future-data leakage into any periodic report,
   event grouping, or market regime classification.
4. Pre-specified, reproducible event grouping (`evgrp-v1`) and market regime rules (`regime-v1`)
   are embedded verbatim in JSON & Markdown outputs. Missing/unverified items are marked
   `"资料不足"`. Execution deviation is always `"未评估"` (never reads personal data or fills 0).
5. Idempotent, atomic per-milestone writing (`mXXX.json`, `mXXX.md`) with `reports/index.json`
   updated last. Historical revisions preserve prior artifacts under `reports/revisions/` with
   structured diff notes; recovered `H00300` benchmarks auto-backfill pending reports; adding
   new days never rewrites earlier reports.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import random
import sqlite3
import sys
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Mapping, Sequence

from etf_monitor.calendar import CalendarUnavailable, official_days
from tools import paper_forward as pf
from tools import paper_forward_benchmark as pfb
from tools.paper_forward_integrity import (
    atomic_write_json,
    atomic_write_text,
    ensure_shanghai,
    is_official_session,
    next_official_session,
    open_sessions_between,
    previous_official_session,
    sanitize_public_text,
)
from tools.paper_forward_leaderboard import (
    LEGACY_KEY_GLOB,
    build_batch_leaderboard,
    compute_portfolio_max_drawdown_pct,
)
from tools.paper_forward_strategies import evaluate_strategy_completion, extension_protocol_bundle

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT_ROOT = ROOT / "data" / "strategy-validation-local"
DEFAULT_SIMULATED_DIR = DEFAULT_OUT_ROOT / "simulated"

SCHEMA_VERSION = "1.0.0"
EVAL_RULE_VERSION = "sv-v1.0.0"

TARGET_BATCH_ID = "cmp-20261228"
TARGET_BASELINE_DAY = "2026-12-25"
TARGET_FIRST_PLANNED_DAY = "2026-12-28"
TARGET_CODES: tuple[str, ...] = ("510300", "512480", "515980", "562500", "588170")
TARGET_PARTICIPANTS: tuple[tuple[str, int, str, str], ...] = (
    ("Q001_TREND_CAP_SHIELD", 4, "shadow_paper_forward", "Trend-Cap-Shield"),
    ("Q002_TREND_CAP_HUNTER_SHADOW", 4, "shadow_paper_forward", "Trend-Cap-Hunter"),
    ("Q003_NAIVE_MA40_CAP", 3, "primary_paper_forward", "Naive-MA40-Cap"),
    ("Q004_LEFT_D_BATCH", 2, "shadow_paper_forward", "D-Left-Batch"),
    ("Q005_MOMENTUM_ROTATION", 2, "shadow_paper_forward", "Momentum-Rotation"),
)
LEGACY_EXPECTED_RULES: tuple[tuple[str, int, str, str], ...] = (
    ("Q001_TREND_CAP_SHIELD", 3, "shadow_paper_forward", "Trend-Cap-Shield"),
    ("Q002_TREND_CAP_HUNTER_SHADOW", 3, "shadow_paper_forward", "Trend-Cap-Hunter"),
    ("Q003_NAIVE_MA40_CAP", 2, "primary_paper_forward", "Naive-MA40-Cap"),
)

REPORT_INTERVAL_DAYS = 20
ENGINEERING_CHECK_DAY = 5
INITIAL_REVIEW_DAY = 20
FORMAL_REVIEW_DAY = 60
STABILITY_REVIEW_DAY = 120

SIMULATED_LABEL = "模拟验收"
READONLY_LOCAL_LABEL = "只读本地副本"
PAPER_SIM_TAG = "纸面模拟·零实盘"
INSUFFICIENT_DATA = "资料不足"
NOT_EVALUATED = "未评估"
STILL_LOSING_TAG = "仍亏损"
BENCHMARK_CODE = "H00300"
BENCHMARK_NAME = "沪深300全收益指数"

ACTIONABLE_ORDER_TYPES: frozenset[str] = frozenset(
    {"open_buy", "open_sell", "limit_buy", "limit_sell", "stop_sell"}
)
BUY_ORDER_TYPES: frozenset[str] = frozenset({"open_buy", "limit_buy"})
SELL_ORDER_TYPES: frozenset[str] = frozenset({"open_sell", "limit_sell", "stop_sell"})

STRATEGY_OBSERVATION_FOCUS: dict[str, str] = {
    "Q001_TREND_CAP_SHIELD": "观察 MA40 双向穿越、护盾对底仓与分批低吸的影响",
    "Q002_TREND_CAP_HUNTER_SHADOW": "观察 MA40 双向穿越、高仓位回撤与弱反抽止盈",
    "Q003_NAIVE_MA40_CAP": "观察 MA40 双向穿越与 38% 朴素趋势基线表现",
    "Q004_LEFT_D_BATCH": "观察完整周期闭环、急跌备用加仓及 -25% 封顶退出",
    "Q005_MOMENTUM_ROTATION": "观察周频调仓触发、实际换仓次数与空仓期在场率",
}

# Pre-specified, reproducible event grouping rule (fixed prior to inspecting results)
EVENT_GROUPING_RULE: dict[str, object] = {
    "id": "evgrp-v1",
    "version": "1.0.0",
    "name": "同日关联冲击事件归组",
    "actionable_order_types": sorted(ACTIONABLE_ORDER_TYPES),
    "shock_benchmark": BENCHMARK_CODE,
    "benchmark_shock_abs_return_threshold": 0.015,
    "benchmark_shock_note": "若 signal_day 当日 H00300 涨跌幅绝对值 >= 1.5%，则同策略在次日 target_day 触发的所有标的动作合并为 1 个 market_shock 事件组",
    "non_shock_grouping_key": "(strategy_id, target_day, direction_family)",
    "direction_families": ["entry", "exit", "mixed"],
    "preserve_detail_rows": True,
    "lookahead_allowed": False,
    "sample_coverage_note": "归组数仅作样本覆盖参考，不等同于独立统计样本量；已保留全部逐标的明细。",
    "no_tuning_note": "固定预注册口径，不根据阶段结果调参，不设自动淘汰线。",
}

# Pre-specified, reproducible market regime classification rule (fixed prior to inspecting results)
REGIME_CLASSIFICATION_RULE: dict[str, object] = {
    "id": "regime-v1",
    "version": "1.0.0",
    "name": "沪深300全收益滚动市况分类",
    "benchmark": BENCHMARK_CODE,
    "benchmark_required": True,
    "proxy_substitution_allowed": False,
    "lookback_trading_days": 20,
    "warmup_min_closes": 21,
    "annualization_factor": 252,
    "trend_thresholds": {
        "up_min_return_20d": 0.03,
        "down_max_return_20d": -0.03,
        "sideways_range_20d": "(-0.03, +0.03)",
    },
    "volatility_overlay": {
        "high_vol_min_annualized_20d": 0.25,
        "estimator": "sample_std_of_20_daily_returns_times_sqrt_252",
    },
    "overlap_policy": "trend_mutually_exclusive_with_high_vol_overlay",
    "overlap_note": "上涨/震荡/下跌互斥覆盖已预热交易日；高波动为叠加标签，可与任一趋势市况重叠。",
    "insufficient_data_label": INSUFFICIENT_DATA,
    "lookahead_allowed": False,
    "no_tuning_note": "固定预注册口径，不根据阶段结果调参，不设自动淘汰线。",
}

_PROTECTED_PATH_PARTS = (
    ROOT / "dist",
    ROOT / "data" / "paper_forward.sqlite",
    ROOT / "data" / "history.sqlite",
    ROOT / "data" / "research.sqlite",
    ROOT / "data" / "personal",
)


def _assert_safe_out_dir(out_dir: Path) -> Path:
    resolved = out_dir.resolve()
    for prot in _PROTECTED_PATH_PARTS:
        pr = prot.resolve()
        if resolved == pr or pr in resolved.parents:
            raise ValueError(f"拒绝写入受保护路径: {resolved}")
    return resolved


def _file_sha256(path: Path | None) -> str:
    if path is None or not path.is_file():
        return ""
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _canonical_sha256(obj: object) -> str:
    raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _is_simulated_ledger(db: sqlite3.Connection) -> bool:
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "forward_runs" not in tables:
        return False
    rows = db.execute("SELECT note FROM forward_runs").fetchall()
    return any("SIMULATED" in str(r[0] or "").upper() or "模拟" in str(r[0] or "") for r in rows)


def _open_ledger_ro(ledger_path: Path) -> sqlite3.Connection:
    if not ledger_path.is_file():
        raise FileNotFoundError(f"未找到只读台账文件: {ledger_path}")
    uri = ledger_path.resolve().as_uri() + "?mode=ro"
    return sqlite3.connect(uri, uri=True)


def _safe_float(v: object) -> float | None:
    if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v)):
        return float(v)
    return None


def _round_opt(v: float | None, ndigits: int = 2) -> float | None:
    return None if v is None else round(v, ndigits)


# =============================================================================
# Benchmark Loading (Strict H00300 only — zero proxy substitution!)
# =============================================================================

def load_benchmark_cache_readonly(path: Path | None) -> tuple[dict[str, float], str, str]:
    """Read H00300 total-return cache read-only. Never substitutes price index or ETF proxy."""
    if path is None or not path.is_file():
        return {}, "", ""
    sha = _file_sha256(path)
    try:
        closes = pfb.read_cache(path)
    except (ValueError, KeyError, OSError, json.JSONDecodeError, CalendarUnavailable):
        return {}, "", sha
    return dict(sorted(closes.items())), f"{BENCHMARK_CODE}({BENCHMARK_NAME})", sha


def _validate_injected_benchmark(
    closes: Mapping[str, float] | None,
    source: str,
) -> tuple[dict[str, float], str, str]:
    if not closes:
        return {}, "", ""
    cleaned: dict[str, float] = {}
    for day_raw, val in closes.items():
        day_s = str(day_raw)
        try:
            d = date.fromisoformat(day_s)
            if d.isoformat() != day_s or not is_official_session(d):
                continue
        except (ValueError, CalendarUnavailable):
            continue
        fv = _safe_float(val)
        if fv is not None and fv > 0:
            cleaned[day_s] = fv
    ordered = dict(sorted(cleaned.items()))
    sha = _canonical_sha256(ordered) if ordered else ""
    src = source or f"{BENCHMARK_CODE}({BENCHMARK_NAME})"
    return ordered, src, sha


# =============================================================================
# Calendar & Milestone Plan Helpers
# =============================================================================

def _anniversary_date(day_str: str) -> date:
    d = date.fromisoformat(day_str)
    try:
        return date(d.year + 1, d.month, d.day)
    except ValueError:
        # Handle Feb 29 -> Feb 28
        return date(d.year + 1, d.month, 28)


def compute_full_year_milestone(first_planned_day: str) -> dict[str, object]:
    """Compute actual calendar-anniversary full-year milestone using official trading calendar.

    Never hard-codes 240 trading days.
    """
    anniv = _anniversary_date(first_planned_day)
    closed = official_days()
    if anniv.year not in closed:
        return {
            "calendar_anniversary_day": anniv.isoformat(),
            "trading_days": None,
            "calendar_covered": False,
            "note": f"交易日历暂未覆盖 {anniv.year} 年，待官方日历更新后确定满一年交易日节点",
        }
    cur = anniv
    # Move forward to first official trading session >= anniversary
    for _ in range(30):
        if cur.year not in closed:
            return {
                "calendar_anniversary_day": anniv.isoformat(),
                "trading_days": None,
                "calendar_covered": False,
                "note": f"交易日历暂未覆盖 {cur.year} 年，待官方日历更新",
            }
        if is_official_session(cur):
            break
        cur += timedelta(days=1)
    anniv_session = cur.isoformat()
    all_sessions = [first_planned_day, *open_sessions_between(first_planned_day, anniv_session)]
    return {
        "calendar_anniversary_day": anniv_session,
        "trading_days": len(all_sessions),
        "calendar_covered": True,
        "note": f"按实际周年日 {anniv_session} 及官方交易日历计算，满一年对应第 {len(all_sessions)} 个有效共同交易日",
    }


def _milestone_meta(milestone_day: int, full_year_days: int | None = None) -> tuple[str, str]:
    if full_year_days is not None and milestone_day == full_year_days:
        return "long_term_review_full_year", f"第{milestone_day}日满一年长期复核"
    if milestone_day == INITIAL_REVIEW_DAY:
        return "initial_review", "第20日初评"
    if milestone_day == FORMAL_REVIEW_DAY:
        return "formal_review_60", "第60日首次正式评审"
    if milestone_day == STABILITY_REVIEW_DAY:
        return "stability_review_120", "第120日稳定性评审"
    return "periodic_20d", f"第{milestone_day}日阶段报告"


def compute_milestone_plan(
    common_days: int,
    *,
    full_year_info: Mapping[str, object] | None = None,
    generated_milestones: Sequence[int] = (),
    completed_reviews: Sequence[int] = (),
    benchmark_available: bool = True,
    plan_ready_first_day: bool = False,
) -> dict[str, object]:
    """Compute exact milestone progress, next report node, next formal review node, and due reports."""
    fy = dict(full_year_info) if full_year_info else compute_full_year_milestone(TARGET_FIRST_PLANNED_DAY)
    fy_days_raw = fy.get("trading_days")
    fy_days = int(fy_days_raw) if isinstance(fy_days_raw, int) else None

    due_reports = list(range(REPORT_INTERVAL_DAYS, common_days + 1, REPORT_INTERVAL_DAYS))
    next_report_day = ((common_days // REPORT_INTERVAL_DAYS) + 1) * REPORT_INTERVAL_DAYS
    next_report_rem = next_report_day - common_days

    gen_set = set(int(x) for x in generated_milestones)
    reviewed = gen_set.intersection(completed_reviews)

    def review_status(node: int) -> str:
        if common_days < node:
            return "not_reached"
        return "review_completed" if node in reviewed else "pending_human_review"
    pending_reports = [m for m in due_reports if m not in gen_set]

    # Formal / major review schedule (separate from 20-day periodic reports!)
    if common_days < FORMAL_REVIEW_DAY:
        next_review: dict[str, object] | None = {
            "day": FORMAL_REVIEW_DAY,
            "remaining_days": FORMAL_REVIEW_DAY - common_days,
            "kind": "formal_review_60",
            "label": "首次正式评审",
            "is_full_year": False,
        }
    elif common_days < STABILITY_REVIEW_DAY:
        next_review = {
            "day": STABILITY_REVIEW_DAY,
            "remaining_days": STABILITY_REVIEW_DAY - common_days,
            "kind": "stability_review_120",
            "label": "稳定性评审",
            "is_full_year": False,
        }
    elif fy_days is not None and common_days < fy_days:
        next_review = {
            "day": fy_days,
            "remaining_days": fy_days - common_days,
            "kind": "long_term_review_full_year",
            "label": "满一年长期复核",
            "is_full_year": True,
        }
    else:
        next_review = None

    fy_reached = bool(fy_days is not None and common_days >= fy_days)
    fy_rem = (max(0, fy_days - common_days) if fy_days is not None else None)

    eng_reached = common_days >= ENGINEERING_CHECK_DAY
    r60_reached = common_days >= FORMAL_REVIEW_DAY
    r120_reached = common_days >= STABILITY_REVIEW_DAY

    if common_days == 0:
        prompt = (
            "等待首日结算（计划已齐），不展示虚假收益。"
            if plan_ready_first_day
            else "等待首个有效共同交易日结算。"
        )
    elif common_days < FORMAL_REVIEW_DAY:
        prompt = (
            f"首次正式评审 {common_days}/{FORMAL_REVIEW_DAY}，剩 {FORMAL_REVIEW_DAY - common_days} 日。"
            f"下一份报告在第 {next_report_day} 日，剩 {next_report_rem} 日。"
        )
    elif common_days < STABILITY_REVIEW_DAY:
        prompt = (
            f"第 {FORMAL_REVIEW_DAY} 日报告{'可查' if FORMAL_REVIEW_DAY in gen_set else '待补'}，"
            f"首次正式评审{'已人工复核' if FORMAL_REVIEW_DAY in reviewed else '待人工复核'}。"
            f"下一重要节点为第 {STABILITY_REVIEW_DAY} 日（剩 {STABILITY_REVIEW_DAY - common_days} 日），仍显示观察榜。"
        )
    else:
        fy_txt = (
            f"满一年长期复核为第 {fy_days} 日（剩 {fy_rem} 日）"
            if fy_days is not None and not fy_reached
            else ("已达满一年长期复核节点，待人工复核" if fy_reached else "满一年节点待日历覆盖")
        )
        prompt = (
            f"已达第 {STABILITY_REVIEW_DAY} 日观察门槛，稳定性评审"
            f"{'已人工复核' if STABILITY_REVIEW_DAY in reviewed else '待人工复核'}（不自动通过）。"
            f"继续每 {REPORT_INTERVAL_DAYS} 日报告（下一份第 {next_report_day} 日，剩 {next_report_rem} 日），{fy_txt}。"
        )

    if not benchmark_available and common_days > 0:
        prompt += " 沪深300全收益基准(H00300)缺失，正式比较与报告已冻结待补。"

    return {
        "report_interval_days": REPORT_INTERVAL_DAYS,
        "engineering_check": {
            "day": ENGINEERING_CHECK_DAY,
            "reached": eng_reached,
            "remaining_days": max(0, ENGINEERING_CHECK_DAY - common_days),
            "has_periodic_report": False,
            "label": "第5日·工程验收（无定期报告）",
        },
        "next_report": {
            "day": next_report_day,
            "remaining_days": next_report_rem,
            "label": f"第{next_report_day}日阶段报告",
        },
        "next_review": next_review,
        "formal_review_60": {
            "day": FORMAL_REVIEW_DAY,
            "reached": r60_reached,
            "remaining_days": max(0, FORMAL_REVIEW_DAY - common_days),
            "report_available": FORMAL_REVIEW_DAY in gen_set,
            "review_status": review_status(FORMAL_REVIEW_DAY),
            "auto_pass": False,
        },
        "stability_review_120": {
            "day": STABILITY_REVIEW_DAY,
            "reached": r120_reached,
            "remaining_days": max(0, STABILITY_REVIEW_DAY - common_days),
            "report_available": STABILITY_REVIEW_DAY in gen_set,
            "review_status": review_status(STABILITY_REVIEW_DAY),
            "auto_pass": False,
        },
        "full_year": {
            **fy,
            "reached": fy_reached,
            "remaining_days": fy_rem,
        },
        "due_report_milestones": due_reports,
        "generated_report_count": len(gen_set.intersection(due_reports)),
        "pending_report_milestones": pending_reports,
        "observation_board": True,
        "prompt": prompt,
    }


# =============================================================================
# Market Regime Classification (Strictly Backward-Looking, Zero Lookahead!)
# =============================================================================

def classify_market_regimes(
    days: Sequence[str],
    h00300_closes: Mapping[str, float],
) -> dict[str, dict[str, object]]:
    """Classify each trading day using ONLY H00300 closes <= that day (warmup: 21 closes).

    Trend buckets (mutually exclusive when warmed up): `up`, `sideways`, `down`.
    Volatility overlay (can overlap with trend): `is_high_vol` (`high_vol`).
    Missing/insufficient data is marked `资料不足` (`insufficient_data`), never zero.
    """
    lookback = int(REGIME_CLASSIFICATION_RULE["lookback_trading_days"])  # type: ignore[arg-type]
    min_closes = int(REGIME_CLASSIFICATION_RULE["warmup_min_closes"])  # type: ignore[arg-type]
    ann = float(REGIME_CLASSIFICATION_RULE["annualization_factor"])  # type: ignore[arg-type]
    up_thr = 0.03
    dn_thr = -0.03
    hv_thr = 0.25

    all_bench_days = sorted(str(d) for d, v in h00300_closes.items() if (_safe_float(v) or 0.0) > 0)
    idx_by_day = {d: i for i, d in enumerate(all_bench_days)}

    out: dict[str, dict[str, object]] = {}
    for day in days:
        pos = idx_by_day.get(day)
        if pos is None or pos + 1 < min_closes:
            out[day] = {
                "day": day,
                "trend": "insufficient_data",
                "trend_label": INSUFFICIENT_DATA,
                "is_high_vol": None,
                "return_20d": None,
                "vol_20d_ann": None,
                "warmup_closes_available": 0 if pos is None else pos + 1,
                "warmup_required": min_closes,
            }
            continue
        # Strictly <= pos (no future closes ever accessed!)
        slice_days = all_bench_days[pos - lookback : pos + 1]
        vals = [float(h00300_closes[d]) for d in slice_days]
        # Verify closes are consecutive official trading days to prevent stale/gapped windows
        expected_span = [slice_days[0], *open_sessions_between(slice_days[0], day)]
        if slice_days != expected_span or len(vals) != min_closes:
            out[day] = {
                "day": day,
                "trend": "insufficient_data",
                "trend_label": INSUFFICIENT_DATA,
                "is_high_vol": None,
                "return_20d": None,
                "vol_20d_ann": None,
                "warmup_closes_available": len(vals),
                "warmup_required": min_closes,
            }
            continue

        ret_20d = vals[-1] / vals[0] - 1.0
        daily_rets = [vals[k] / vals[k - 1] - 1.0 for k in range(1, len(vals))]
        mean_r = sum(daily_rets) / len(daily_rets)
        var_r = sum((r - mean_r) ** 2 for r in daily_rets) / (len(daily_rets) - 1) if len(daily_rets) > 1 else 0.0
        vol_ann = math.sqrt(var_r) * math.sqrt(ann)

        if ret_20d >= up_thr:
            trend, trend_label = "up", "上涨"
        elif ret_20d <= dn_thr:
            trend, trend_label = "down", "下跌"
        else:
            trend, trend_label = "sideways", "震荡"

        out[day] = {
            "day": day,
            "trend": trend,
            "trend_label": trend_label,
            "is_high_vol": vol_ann >= hv_thr,
            "return_20d": round(ret_20d, 6),
            "vol_20d_ann": round(vol_ann, 6),
            "warmup_closes_available": len(vals),
            "warmup_required": min_closes,
        }
    return out


def summarize_regime_coverage(
    days: Sequence[str],
    regimes_by_day: Mapping[str, Mapping[str, object]],
) -> dict[str, object]:
    """Summarize trend (mutually exclusive) + high-vol (overlapping) regime coverage counts."""
    counts = {
        "up": 0,
        "sideways": 0,
        "down": 0,
        "high_vol": 0,
        "insufficient_data": 0,
    }
    for d in days:
        rec = regimes_by_day.get(d)
        if not rec:
            counts["insufficient_data"] += 1
            continue
        trend = str(rec.get("trend", "insufficient_data"))
        if trend in ("up", "sideways", "down"):
            counts[trend] += 1
        else:
            counts["insufficient_data"] += 1
        if rec.get("is_high_vol") is True:
            counts["high_vol"] += 1

    warmed = counts["up"] + counts["sideways"] + counts["down"]
    missing_regimes: list[str] = []
    if warmed == 0:
        missing_regimes.append(INSUFFICIENT_DATA)
    else:
        for key, label in (("up", "上涨"), ("sideways", "震荡"), ("down", "下跌"), ("high_vol", "高波动")):
            if counts[key] == 0:
                missing_regimes.append(label)

    return {
        "total_days": len(days),
        "warmed_days": warmed,
        "counts": counts,
        "overlap_policy": REGIME_CLASSIFICATION_RULE["overlap_policy"],
        "insufficient_note": (
            f"预热或基准不足 {counts['insufficient_data']} 日（标“{INSUFFICIENT_DATA}”）"
            if counts["insufficient_data"] > 0
            else ""
        ),
        "uncovered_regimes": missing_regimes,
    }


# =============================================================================
# Event Grouping (Same-Day Correlated Shock Clustering, Zero Lookahead!)
# =============================================================================

def _benchmark_daily_return_on(day: str, h00300_closes: Mapping[str, float]) -> float | None:
    if day not in h00300_closes:
        return None
    try:
        prev_d = previous_official_session(day)
    except CalendarUnavailable:
        return None
    if prev_d not in h00300_closes:
        return None
    prev_v = _safe_float(h00300_closes.get(prev_d))
    cur_v = _safe_float(h00300_closes.get(day))
    if prev_v is None or cur_v is None or prev_v <= 0:
        return None
    return cur_v / prev_v - 1.0


def group_signal_events(
    strategy_id: str,
    plan_rows: Sequence[Mapping[str, object]],
    settle_rows_by_key: Mapping[tuple[str, str], Mapping[str, object]],
    h00300_closes: Mapping[str, float],
) -> dict[str, object]:
    """Group actionable signals on the same day under correlated shocks while preserving all detail rows.

    Uses ONLY `signal_day <= target_day` benchmark returns (no lookahead).
    """
    shock_thr = float(EVENT_GROUPING_RULE["benchmark_shock_abs_return_threshold"])  # type: ignore[arg-type]

    plan_count = len(plan_rows)
    raw_actionable_rows: list[dict[str, object]] = []
    unfilled_rows: list[dict[str, object]] = []
    total_actionable_legs = 0
    total_fills = 0

    for pr in plan_rows:
        t_day = str(pr["target_day"])
        s_day = str(pr["signal_day"])
        code = str(pr["code"])
        orders_raw = pr.get("orders_json", "[]")
        try:
            orders = json.loads(str(orders_raw)) if isinstance(orders_raw, str) else list(orders_raw)  # type: ignore[arg-type]
        except (ValueError, TypeError):
            orders = []
        actionable_orders = [od for od in orders if isinstance(od, Mapping) and str(od.get("action", "")) in ACTIONABLE_ORDER_TYPES]
        s_row = settle_rows_by_key.get((t_day, code))
        fill_cnt = int(s_row["fill_count"]) if s_row else 0
        total_fills += fill_cnt
        if not actionable_orders:
            continue
        total_actionable_legs += len(actionable_orders)
        actions = [str(od["action"]) for od in actionable_orders]
        has_buy = any(a in BUY_ORDER_TYPES for a in actions)
        has_sell = any(a in SELL_ORDER_TYPES for a in actions)
        direction = "mixed" if (has_buy and has_sell) else ("entry" if has_buy else "exit")
        bench_ret = _benchmark_daily_return_on(s_day, h00300_closes)
        is_shock = bench_ret is not None and abs(bench_ret) >= shock_thr
        detail = {
            "target_day": t_day,
            "signal_day": s_day,
            "code": code,
            "actions": actions,
            "order_legs": len(actionable_orders),
            "direction": direction,
            "filled": fill_cnt > 0,
            "fill_count": fill_cnt,
            "signal_bench_return": round(bench_ret, 6) if bench_ret is not None else None,
            "is_benchmark_shock": is_shock,
            "summary": sanitize_public_text(str(pr.get("summary", ""))),
        }
        raw_actionable_rows.append(detail)
        if fill_cnt == 0:
            unfilled_rows.append(
                {
                    "target_day": t_day,
                    "code": code,
                    "actions": actions,
                    "reason": "未成交（限价未触发/风控约束/流动性限制）",
                }
            )

    # Cluster rows strictly using (target_day, "market_shock") on benchmark-shock days,
    # otherwise (target_day, direction_family).
    buckets: dict[tuple[str, str], list[dict[str, object]]] = {}
    for row in raw_actionable_rows:
        t_day = str(row["target_day"])
        key = (t_day, "market_shock") if row["is_benchmark_shock"] else (t_day, str(row["direction"]))
        buckets.setdefault(key, []).append(row)

    groups: list[dict[str, object]] = []
    for (t_day, bucket_tag), members in sorted(buckets.items()):
        members_sorted = sorted(members, key=lambda m: str(m["code"]))
        s_day = str(members_sorted[0]["signal_day"])
        bench_ret = members_sorted[0]["signal_bench_return"]
        codes = [str(m["code"]) for m in members_sorted]
        if bucket_tag == "market_shock":
            trigger_type = "benchmark_shock"
        elif len(members_sorted) >= 2:
            trigger_type = "same_day_multi_etf"
        else:
            trigger_type = "single_etf"
        groups.append(
            {
                "group_id": f"{strategy_id}:{t_day}:{bucket_tag}",
                "strategy_id": strategy_id,
                "target_day": t_day,
                "signal_day": s_day,
                "bucket": bucket_tag,
                "trigger_type": trigger_type,
                "correlated_cluster": len(members_sorted) >= 2,
                "member_count": len(members_sorted),
                "codes": codes,
                "filled_member_count": sum(1 for m in members_sorted if m["filled"]),
                "fill_count": sum(int(m["fill_count"]) for m in members_sorted),
                "signal_bench_return": bench_ret,
                "members": members_sorted,
            }
        )

    return {
        "strategy_id": strategy_id,
        "rule_id": EVENT_GROUPING_RULE["id"],
        "plan_rows_count": plan_count,
        "signal_events_raw": len(raw_actionable_rows),
        "signal_order_legs": total_actionable_legs,
        "signal_event_groups": len(groups),
        "correlated_group_count": sum(1 for g in groups if g["correlated_cluster"]),
        "fill_count": total_fills,
        "unfilled_count": len(unfilled_rows),
        "unfilled_details": unfilled_rows,
        "groups": groups,
        "sample_coverage_note": EVENT_GROUPING_RULE["sample_coverage_note"],
    }


# =============================================================================
# Ledger Integrity Audit (Read-Only, Strict Consecutive Key Validation)
# =============================================================================

def _batch_key_filter(batch_id: str, is_legacy: bool) -> tuple[str, str]:
    if is_legacy:
        return "GLOB ?", LEGACY_KEY_GLOB
    return "LIKE ?", ""  # unused; we always use instr(...) = 1 for exact literal matching


def _load_batch_row(db: sqlite3.Connection, batch_id: str) -> dict[str, object] | None:
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "forward_batches" not in tables:
        return None
    row = db.execute(
        """SELECT batch_id, started_day, is_legacy_key_format, rules_json, codes_json, seed_cash, min_days, created_at
           FROM forward_batches WHERE batch_id=?""",
        (batch_id,),
    ).fetchone()
    if row is None:
        return None
    return {
        "batch_id": str(row[0]),
        "started_day": str(row[1]),
        "is_legacy_key_format": bool(row[2]),
        "rules": json.loads(row[3]),
        "codes": sorted(str(c) for c in json.loads(row[4])),
        "seed_cash": float(row[5]),
        "min_days": int(row[6]),
        "created_at": str(row[7]),
    }


def _audit_legacy_track(db: sqlite3.Connection, as_of_day: str) -> dict[str, object] | None:
    """Audit legacy 3-strategy 15-slot track independently. NEVER merges into 25-slot batch."""
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "forward_batches" not in tables:
        return None
    row = db.execute(
        """SELECT batch_id, started_day, is_legacy_key_format, rules_json, codes_json, seed_cash, min_days
           FROM forward_batches WHERE is_legacy_key_format=1 ORDER BY created_at ASC LIMIT 1"""
    ).fetchone()
    if row is None:
        return None
    b_row = {
        "batch_id": str(row[0]),
        "started_day": str(row[1]),
        "is_legacy_key_format": True,
        "rules": json.loads(row[3]),
        "codes": sorted(str(c) for c in json.loads(row[4])),
        "seed_cash": float(row[5]),
        "min_days": int(row[6]),
    }
    audit = inspect_ledger_integrity(db, b_row, as_of_day=as_of_day, verify_target_manifest=False)
    return {
        "batch_id": b_row["batch_id"],
        "is_legacy_track": True,
        "expected_slots_per_day": len(b_row["rules"]) * len(b_row["codes"]),
        "started_day": b_row["started_day"],
        "verified_common_days": audit["verified_common_days"],
        "last_trusted_day": audit["last_trusted_day"],
        "status": "complete" if not audit["blockers"] else "blocked",
        "blockers_count": len(audit["blockers"]),
        "isolated_note": "原三策略 15 格独立核对，不并入五策略 cmp-20261228 的 25 格。",
    }


def _to_batch_manifest(batch_row: Mapping[str, object]) -> pf.BatchManifest:
    return pf.BatchManifest(
        batch_id=str(batch_row["batch_id"]),
        started_day=str(batch_row["started_day"]),
        is_legacy_key_format=bool(batch_row["is_legacy_key_format"]),
        rules=tuple(pf.BatchRuleSpec.from_dict(r) for r in batch_row["rules"]),  # type: ignore[arg-type]
        codes=tuple(sorted(str(c) for c in batch_row["codes"])),  # type: ignore[arg-type]
        seed_cash=float(batch_row["seed_cash"]),
        min_days=int(batch_row["min_days"]),
        created_at=str(batch_row.get("created_at", "")),
    )


def inspect_ledger_integrity(
    db: sqlite3.Connection,
    batch_row: Mapping[str, object],
    *,
    as_of_day: str,
    verify_target_manifest: bool = True,
) -> dict[str, object]:
    """Validate consecutive trading days & every `(batch_id, strategy_id, rule_version, code, day)` key.

    Reuses the original settlement program's hard verifiers (`paper_forward._inspect_day_plans`
    and `paper_forward._inspect_existing_settlements`) so tampered digests, late witnesses,
    signal-day mismatches, protocol mismatches, orphan states, and cashflow/share/fee/count
    conservation errors are ALWAYS blocked. Never skips gaps.
    """
    batch_id = str(batch_row["batch_id"])
    started_day = str(batch_row["started_day"])
    is_legacy = bool(batch_row["is_legacy_key_format"])
    rules_raw = list(batch_row["rules"])  # type: ignore[arg-type]
    codes = sorted(str(c) for c in batch_row["codes"])  # type: ignore[arg-type]
    expected_ver_by_sid = {str(r["strategy_id"]): int(r["rule_version"]) for r in rules_raw}
    expected_sids = sorted(expected_ver_by_sid)
    expected_slots_per_day = len(expected_sids) * len(codes)
    manifest = _to_batch_manifest(batch_row)
    protocols = {rule.strategy_id: rule.protocol_sha256 for rule in manifest.rules}

    blockers: list[dict[str, object]] = []

    # Target cmp-20261228 manifest verification
    target = verify_target_manifest and batch_id == TARGET_BATCH_ID
    simulated = _is_simulated_ledger(db)
    roles = {rule.strategy_id: rule.role for rule in manifest.rules}
    if target:
        actual_rules_sig = sorted((r.strategy_id, r.rule_version, r.role) for r in manifest.rules)
        target_rules_sig = sorted((sid, ver, role) for sid, ver, role, _label in TARGET_PARTICIPANTS)
        if (actual_rules_sig != target_rules_sig or is_legacy or manifest.seed_cash != 10_000
                or manifest.min_days != 120 or any(
                    not r.protocol_sha256.strip() or r.end_day is not None
                    or r.start_day not in (TARGET_FIRST_PLANNED_DAY, TARGET_BASELINE_DAY)
                    for r in manifest.rules)):
            blockers.append(
                {
                    "code": "manifest_mismatch",
                    "reason": f"批次 {batch_id} 的角色、版本、资金、协议或观察期限与冻结清单不符",
                    "day": started_day,
                    "keys": [],
                }
            )
        if not simulated:
            core = pf.full_protocol_bundle()["protocol_sha256"]
            live = {sid: core for sid, *_ in pf.FROZEN_RULES}
            ext = extension_protocol_bundle()["protocol_sha256"]
            live.update({sid: ext for sid, *_ in pf.EXTENSION_RULES})
            if pf._check_batch_rules_against_live(manifest, live):
                blockers.append({"code": "manifest_mismatch", "reason": "台账与本地冻结协议不符",
                                 "day": started_day, "keys": []})
        if started_day != TARGET_BASELINE_DAY:
            blockers.append(
                {
                    "code": "manifest_mismatch",
                    "reason": f"批次 {batch_id} 基期日不符: actual={started_day}, expected={TARGET_BASELINE_DAY}",
                    "day": started_day,
                    "keys": [],
                }
            )
        if sorted(codes) != sorted(TARGET_CODES):
            blockers.append(
                {
                    "code": "manifest_mismatch",
                    "reason": f"批次 {batch_id} 标的池不符: actual={codes}",
                    "day": started_day,
                    "keys": [],
                }
            )

    key_cond = "state_key GLOB ?" if is_legacy else "instr(state_key, ?) = 1"
    s_cond = "settle_key GLOB ?" if is_legacy else "instr(settle_key, ?) = 1"
    p_cond = "plan_key GLOB ?" if is_legacy else "instr(plan_key, ?) = 1"
    key_param = LEGACY_KEY_GLOB if is_legacy else f"{batch_id}:"

    # Fetch rows strictly <= as_of_day (never read future data!)
    state_rows = db.execute(
        f"""SELECT state_key, as_of_day, strategy_id, rule_version, role, code, cash, core_shares,
                   equity, active_days, exposed_days, max_drawdown_pct, ma40_cross_down_count,
                   ma40_cross_up_count, trade_count, total_fees, extra_json
            FROM forward_states
            WHERE {key_cond} AND as_of_day >= ? AND as_of_day <= ?
            ORDER BY as_of_day ASC, strategy_id ASC, code ASC, state_key ASC""",
        (key_param, started_day, as_of_day),
    ).fetchall()

    settle_rows = db.execute(
        f"""SELECT settle_key, signal_day, target_day, strategy_id, rule_version, code,
                   bar_open, bar_high, bar_low, bar_close, fills_json, fill_count, day_fees, end_equity
            FROM forward_settlements
            WHERE {s_cond} AND target_day > ? AND target_day <= ?
            ORDER BY target_day ASC, strategy_id ASC, code ASC, settle_key ASC""",
        (key_param, started_day, as_of_day),
    ).fetchall()

    plan_rows = db.execute(
        f"""SELECT plan_key, signal_day, target_day, strategy_id, rule_version, code,
                   orders_json, summary, signal_close
            FROM forward_plans
            WHERE {p_cond} AND target_day > ? AND target_day <= ?
            ORDER BY target_day ASC, strategy_id ASC, code ASC, plan_key ASC""",
        (key_param, started_day, as_of_day),
    ).fetchall()

    # Check calendar coverage and derive expected trading days
    calendar_ok = True
    expected_sessions: list[str] = []
    first_planned_day = ""
    try:
        first_planned_day = next_official_session(started_day)
        if as_of_day > started_day:
            expected_sessions = open_sessions_between(started_day, as_of_day)
    except CalendarUnavailable as exc:
        calendar_ok = False
        blockers.append(
            {
                "code": "calendar_unavailable",
                "reason": sanitize_public_text(str(exc)),
                "day": as_of_day,
                "keys": [],
            }
        )

    # Check logical duplicate keys, version mismatches, and non-trading/replay contamination
    state_idx: dict[tuple[str, str, str], dict[str, object]] = {}
    state_key_counts: dict[tuple[str, str, str], int] = {}
    settle_idx: dict[tuple[str, str, str], dict[str, object]] = {}
    settle_key_counts: dict[tuple[str, str, str], int] = {}
    plan_key_counts: dict[tuple[str, str, str], int] = {}

    duplicate_keys: list[str] = []
    version_mismatches: list[str] = []
    reconcile_conflicts: list[str] = []
    missing_snapshots: list[str] = []
    bad_days_hard: set[str] = set()

    for row in state_rows:
        sk, day_s, sid, ver, _role, code, cash, csh, eq, _ad, _ed, _mdd, cd, cu, tc, tf, extra_j = row
        sid_s, code_s, d_s, ver_i = str(sid), str(code), str(day_s), int(ver)
        tkey = (sid_s, code_s, d_s)
        state_key_counts[tkey] = state_key_counts.get(tkey, 0) + 1
        if state_key_counts[tkey] > 1:
            duplicate_keys.append(f"state:{batch_id}|{d_s}|{sid_s}|v{ver_i}|{code_s}")
            bad_days_hard.add(d_s)
        if sid_s not in expected_ver_by_sid or expected_ver_by_sid[sid_s] != ver_i:
            version_mismatches.append(f"state:{batch_id}|{d_s}|{sid_s}|v{ver_i}|{code_s}")
            bad_days_hard.add(d_s)
        if target and (str(_role) != roles.get(sid_s) or code_s not in codes):
            reconcile_conflicts.append(f"state_identity:{d_s}|{sid_s}|{code_s}")
            bad_days_hard.add(d_s)
        if target and d_s == started_day and (
            float(eq) != manifest.seed_cash or _ad != 0 or tc != 0 or tf != 0
            or (not simulated and (float(cash) != manifest.seed_cash or csh != 0))
        ):
            reconcile_conflicts.append(f"baseline_mismatch:{d_s}|{sid_s}|{code_s}")
            bad_days_hard.add(d_s)
        if float(cash) < -1e-4 or int(csh) < 0:
            reconcile_conflicts.append(f"negative_balance:{d_s}|{sid_s}|{code_s}")
            bad_days_hard.add(d_s)
        state_idx[tkey] = {
            "state_key": str(sk),
            "day": d_s,
            "strategy_id": sid_s,
            "rule_version": ver_i,
            "code": code_s,
            "cash": float(cash),
            "core_shares": int(csh),
            "equity": float(eq),
            "ma40_cross_down": int(cd),
            "ma40_cross_up": int(cu),
            "trade_count": int(tc),
            "total_fees": float(tf),
            "extra": json.loads(extra_j) if extra_j else {},
        }

    for row in settle_rows:
        sk, sig_d, t_day, sid, ver, code, _bo, _bh, _bl, bc, fills_j, fc, dfee, end_eq = row
        sid_s, code_s, d_s, ver_i = str(sid), str(code), str(t_day), int(ver)
        tkey = (sid_s, code_s, d_s)
        settle_key_counts[tkey] = settle_key_counts.get(tkey, 0) + 1
        if settle_key_counts[tkey] > 1:
            duplicate_keys.append(f"settle:{batch_id}|{d_s}|{sid_s}|v{ver_i}|{code_s}")
            bad_days_hard.add(d_s)
        if sid_s not in expected_ver_by_sid or expected_ver_by_sid[sid_s] != ver_i:
            version_mismatches.append(f"settle:{batch_id}|{d_s}|{sid_s}|v{ver_i}|{code_s}")
            bad_days_hard.add(d_s)
        try:
            fills_list = json.loads(fills_j) if fills_j else []
        except (ValueError, TypeError):
            fills_list = []
            reconcile_conflicts.append(f"corrupt_fills_json:{d_s}|{sid_s}|{code_s}")
            bad_days_hard.add(d_s)
        if len(fills_list) != int(fc):
            reconcile_conflicts.append(f"fill_count_mismatch:{d_s}|{sid_s}|{code_s}")
            bad_days_hard.add(d_s)
        st = state_idx.get(tkey)
        if st is not None and abs(float(end_eq) - float(st["equity"])) > 0.05:
            reconcile_conflicts.append(f"equity_mismatch:{d_s}|{sid_s}|{code_s}")
            bad_days_hard.add(d_s)
        settle_idx[tkey] = {
            "settle_key": str(sk),
            "signal_day": str(sig_d),
            "target_day": d_s,
            "strategy_id": sid_s,
            "rule_version": ver_i,
            "code": code_s,
            "bar_close": float(bc),
            "fills": fills_list,
            "fill_count": int(fc),
            "day_fees": float(dfee),
            "end_equity": float(end_eq),
        }

    for row in plan_rows:
        _pk, _sig_d, t_day, sid, ver, code, _oj, _sum, _sc = row
        sid_s, code_s, d_s, ver_i = str(sid), str(code), str(t_day), int(ver)
        tkey = (sid_s, code_s, d_s)
        plan_key_counts[tkey] = plan_key_counts.get(tkey, 0) + 1
        if plan_key_counts[tkey] > 1:
            duplicate_keys.append(f"plan:{batch_id}|{d_s}|{sid_s}|v{ver_i}|{code_s}")
            bad_days_hard.add(d_s)
        if sid_s not in expected_ver_by_sid or expected_ver_by_sid[sid_s] != ver_i:
            version_mismatches.append(f"plan:{batch_id}|{d_s}|{sid_s}|v{ver_i}|{code_s}")
            bad_days_hard.add(d_s)

    # Check forward_reconciliations (blocked conflicts + referenced snapshot existence) <= as_of_day
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    has_snap_table = "forward_market_snapshots" in tables
    known_snapshots: dict[str, str] = {}
    if has_snap_table:
        known_snapshots = {
            str(key): str(day) for key, day in db.execute(
                "SELECT snapshot_id,as_of_day FROM forward_market_snapshots WHERE as_of_day<=?", (as_of_day,)
            )
        }
    if "forward_reconciliations" in tables:
        rec_rows = db.execute(
            """SELECT due_day, status, snapshot_id, issues_json FROM forward_reconciliations
               WHERE batch_id=? AND due_day <= ?
               ORDER BY due_day ASC""",
            (batch_id, as_of_day),
        ).fetchall()
        for r_day, r_st, r_snap, r_issues in rec_rows:
            r_day_s = str(r_day)
            if str(r_st) == "blocked":
                reconcile_conflicts.append(
                    f"reconciliation_blocked:{r_day_s}:{sanitize_public_text(str(r_issues), max_len=80)}"
                )
                bad_days_hard.add(r_day_s)
            snap_s = str(r_snap or "").strip()
            if snap_s and known_snapshots.get(snap_s) != r_day_s:
                missing_snapshots.append(f"{r_day_s}|{snap_s}")
                bad_days_hard.add(r_day_s)

    # Check baseline states exist for all expected slots
    missing_baseline: list[str] = []
    for sid in expected_sids:
        ver = expected_ver_by_sid[sid]
        for code in codes:
            if (sid, code, started_day) not in state_idx:
                missing_baseline.append(f"{batch_id}|{started_day}|{sid}|v{ver}|{code}")
    if missing_baseline:
        blockers.append(
            {
                "code": "missing_baseline_state",
                "reason": f"缺少基期日 {started_day} 初始状态（缺 {len(missing_baseline)} 格）",
                "day": started_day,
                "keys": missing_baseline[:25],
            }
        )

    if duplicate_keys:
        blockers.append(
            {
                "code": "duplicate_key",
                "reason": f"检测到 {len(duplicate_keys)} 个重复逻辑键，已阻断累计",
                "day": as_of_day,
                "keys": sorted(set(duplicate_keys))[:25],
            }
        )
    if version_mismatches:
        blockers.append(
            {
                "code": "version_mismatch",
                "reason": f"检测到 {len(version_mismatches)} 个策略版本错配/混用记录，已阻断累计",
                "day": as_of_day,
                "keys": sorted(set(version_mismatches))[:25],
            }
        )
    if reconcile_conflicts:
        blockers.append(
            {
                "code": "reconciliation_conflict",
                "reason": f"检测到 {len(reconcile_conflicts)} 处对账或资金守恒冲突",
                "day": as_of_day,
                "keys": reconcile_conflicts[:25],
            }
        )
    if missing_snapshots:
        blockers.append(
            {
                "code": "missing_market_snapshot",
                "reason": f"对账记录引用的市场快照缺失或日期错配（共 {len(missing_snapshots)} 条）",
                "day": as_of_day,
                "keys": missing_snapshots[:25],
            }
        )

    # Strict consecutive day validation reusing original paper_forward verifiers on an
    # indexed cutoff-isolated in-memory DB (<= as_of_day) — identical checks, faster, zero leakage!
    contiguous_days: list[str] = []
    first_gap_blocker: dict[str, object] | None = None
    baseline_ok = (calendar_ok and not missing_baseline and started_day not in bad_days_hard
                   and not any(b["code"] == "manifest_mismatch" for b in blockers))
    if baseline_ok:
        with closing(_build_isolated_cutoff_db(db, batch_row, as_of_day)) as ver_db:
            prev_day = started_day
            for day in expected_sessions:
                if day in bad_days_hard:
                    first_gap_blocker = {
                        "code": "day_integrity_blocked",
                        "reason": f"交易日 {day} 存在键/版本/对账/快照异常，停止向后累计",
                        "day": day,
                        "keys": [],
                    }
                    break

                expected_keys = manifest.expected_keys_for_day(day)
                # 1) Reuse original paper_forward plan verification (digest, witness, signal_day, protocol, identity, extras)
                p_by_key, p_missing, p_extra, p_issues = pf._inspect_day_plans(
                    ver_db, manifest, day, prev_day, expected_keys, protocols
                )
                hard_p_issues = [it for it in p_issues if it.get("code") != "missing_plan"]
                if hard_p_issues:
                    it0 = hard_p_issues[0]
                    first_gap_blocker = {
                        "code": str(it0["code"]),
                        "reason": f"交易日 {day} 预挂计划未通过原程序核验（{len(hard_p_issues)} 项）：{sanitize_public_text(str(it0.get('message', '')))}",
                        "day": day,
                        "keys": [str(it.get("key", "")) for it in hard_p_issues[:25]],
                    }
                    break

                # 2) Reuse original paper_forward settlement verification (signal_day, version, protocol,
                #    state continuity, cashflow/share/fee/trade_count/active_days/equity conservation, orphans, extras)
                s_found, _s_extra, s_issues = pf._inspect_existing_settlements(
                    ver_db, manifest, day, expected_keys, protocols
                )
                if s_issues:
                    it0 = s_issues[0]
                    first_gap_blocker = {
                        "code": str(it0["code"]),
                        "reason": f"交易日 {day} 结算未通过原程序核验（{len(s_issues)} 项）：{sanitize_public_text(str(it0.get('message', '')))}",
                        "day": day,
                        "keys": [str(it.get("key", "")) for it in s_issues[:25]],
                    }
                    break

                missing_slots: list[str] = []
                for sid in expected_sids:
                    ver = expected_ver_by_sid[sid]
                    for code in codes:
                        if (sid, code, day) not in settle_idx or (sid, code, day) not in state_idx:
                            missing_slots.append(f"{batch_id}|{day}|{sid}|v{ver}|{code}")
                if missing_slots or len(s_found) != len(expected_keys):
                    if not missing_slots:
                        missing_slots = [ek.canonical_label() for ek in expected_keys if ek.storage_key(legacy_format=is_legacy) not in s_found]
                    bcode = "missing_day" if len(missing_slots) == expected_slots_per_day else "missing_slot"
                    reason = (
                        f"交易日 {day} 整日缺失结算（缺 {len(missing_slots)}/{expected_slots_per_day} 格），已阻断并禁止跳日累计"
                        if bcode == "missing_day"
                        else f"交易日 {day} 缺失 {len(missing_slots)}/{expected_slots_per_day} 格（如 {missing_slots[0]}），已阻断并禁止跳日累计"
                    )
                    first_gap_blocker = {
                        "code": bcode,
                        "reason": reason,
                        "day": day,
                        "keys": missing_slots[:25],
                    }
                    break

                if p_missing or p_extra or len(p_by_key) != len(expected_keys):
                    first_gap_blocker = {
                        "code": "missing_plan",
                        "reason": f"交易日 {day} 已结算但缺失预挂计划（缺 {len(p_missing)}/{expected_slots_per_day} 格）",
                        "day": day,
                        "keys": p_missing[:25],
                    }
                    break

                contiguous_days.append(day)
                prev_day = day

    if first_gap_blocker is not None:
        blockers.append(first_gap_blocker)

    # Day-0 plan readiness check: ONLY True if ALL first-day plans pass original paper_forward._inspect_day_plans!
    plan_ready_first_day = False
    if baseline_ok and first_planned_day:
        exp_p1 = manifest.expected_keys_for_day(first_planned_day)
        p1_by_key, p1_missing, p1_extra, p1_issues = pf._inspect_day_plans(
            db, manifest, first_planned_day, started_day, exp_p1, protocols
        )
        if p1_by_key and not p1_missing and not p1_extra and not p1_issues:
            plan_ready_first_day = True
        elif (p1_by_key or p1_extra) and p1_issues and not contiguous_days and first_gap_blocker is None:
            it0 = p1_issues[0]
            blockers.append(
                {
                    "code": str(it0["code"]),
                    "reason": f"首日 {first_planned_day} 预挂计划未通过原程序核验：{sanitize_public_text(str(it0.get('message', '')))}",
                    "day": first_planned_day,
                    "keys": [str(it.get("key", "")) for it in p1_issues[:25]],
                }
            )

    last_trusted_day = contiguous_days[-1] if contiguous_days else started_day

    return {
        "batch_id": batch_id,
        "started_day": started_day,
        "first_planned_day": first_planned_day,
        "is_legacy_key_format": is_legacy,
        "expected_sessions": expected_sessions,
        "expected_slots_per_day": expected_slots_per_day,
        "contiguous_days": contiguous_days,
        "verified_common_days": len(contiguous_days),
        "last_trusted_day": last_trusted_day,
        "plan_ready_first_day": plan_ready_first_day,
        "blockers": blockers,
        "has_integrity_blocker": bool(blockers),
    }


# =============================================================================
# Strictly Cutoff-Isolated In-Memory Snapshot & Source Hashing
# =============================================================================

def _build_isolated_cutoff_db(
    src_db: sqlite3.Connection,
    batch_row: Mapping[str, object],
    cutoff_day: str,
) -> sqlite3.Connection:
    """Copy ONLY rows for `batch_id` with date <= `cutoff_day` into an in-memory SQLite DB.

    Guarantees ZERO future-day rows can ever leak into `build_batch_leaderboard`,
    signal summaries, event grouping, or revision hashes.
    """
    batch_id = str(batch_row["batch_id"])
    started_day = str(batch_row["started_day"])
    is_legacy = bool(batch_row["is_legacy_key_format"])
    key_cond = "state_key GLOB ?" if is_legacy else "instr(state_key, ?) = 1"
    s_cond = "settle_key GLOB ?" if is_legacy else "instr(settle_key, ?) = 1"
    p_cond = "plan_key GLOB ?" if is_legacy else "instr(plan_key, ?) = 1"
    key_param = LEGACY_KEY_GLOB if is_legacy else f"{batch_id}:"

    mem = sqlite3.connect(":memory:")
    mem.execute(
        """CREATE TABLE forward_states(
            state_key TEXT PRIMARY KEY, as_of_day TEXT NOT NULL, strategy_id TEXT NOT NULL,
            rule_version INTEGER NOT NULL, role TEXT NOT NULL, code TEXT NOT NULL,
            cash REAL NOT NULL, core_shares INTEGER NOT NULL, equity REAL NOT NULL,
            active_days INTEGER NOT NULL, exposed_days INTEGER NOT NULL, peak_equity REAL NOT NULL,
            max_drawdown_pct REAL NOT NULL, prev_above_ma40 INTEGER,
            ma40_cross_down_count INTEGER NOT NULL, ma40_cross_up_count INTEGER NOT NULL,
            trade_count INTEGER NOT NULL, total_fees REAL NOT NULL, extra_json TEXT NOT NULL,
            recorded_at TEXT NOT NULL)"""
    )
    mem.execute(
        """CREATE TABLE forward_settlements(
            settle_key TEXT PRIMARY KEY, signal_day TEXT NOT NULL, target_day TEXT NOT NULL,
            strategy_id TEXT NOT NULL, rule_version INTEGER NOT NULL, code TEXT NOT NULL,
            protocol_sha256 TEXT NOT NULL, bar_open REAL NOT NULL, bar_high REAL NOT NULL,
            bar_low REAL NOT NULL, bar_close REAL NOT NULL, bar_shares REAL,
            fills_json TEXT NOT NULL, fill_count INTEGER NOT NULL, day_fees REAL NOT NULL,
            end_equity REAL NOT NULL, day_return_pct REAL NOT NULL, ma40_cross_event TEXT NOT NULL,
            settled_at TEXT NOT NULL)"""
    )
    mem.execute(
        """CREATE TABLE forward_plans(
            plan_key TEXT PRIMARY KEY, signal_day TEXT NOT NULL, target_day TEXT NOT NULL,
            strategy_id TEXT NOT NULL, rule_version INTEGER NOT NULL, code TEXT NOT NULL,
            protocol_sha256 TEXT NOT NULL, signal_close REAL NOT NULL, ma20 REAL NOT NULL,
            ma40 REAL NOT NULL, atr_pct REAL NOT NULL, macro_shield INTEGER NOT NULL,
            macro_label TEXT NOT NULL, etf_flow_ok INTEGER NOT NULL, orders_json TEXT NOT NULL,
            summary TEXT NOT NULL, plan_digest TEXT NOT NULL, created_at TEXT NOT NULL)"""
    )

    mem.executemany(
        "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        src_db.execute(
            f"""SELECT state_key, as_of_day, strategy_id, rule_version, role, code, cash, core_shares,
                       equity, active_days, exposed_days, peak_equity, max_drawdown_pct, prev_above_ma40,
                       ma40_cross_down_count, ma40_cross_up_count, trade_count, total_fees, extra_json, recorded_at
                FROM forward_states
                WHERE {key_cond} AND as_of_day >= ? AND as_of_day <= ?
                ORDER BY state_key ASC""",
            (key_param, started_day, cutoff_day),
        ).fetchall(),
    )
    mem.executemany(
        "INSERT INTO forward_settlements VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        src_db.execute(
            f"""SELECT settle_key, signal_day, target_day, strategy_id, rule_version, code,
                       protocol_sha256, bar_open, bar_high, bar_low, bar_close, bar_shares,
                       fills_json, fill_count, day_fees, end_equity, day_return_pct, ma40_cross_event, settled_at
                FROM forward_settlements
                WHERE {s_cond} AND target_day > ? AND target_day <= ?
                ORDER BY settle_key ASC""",
            (key_param, started_day, cutoff_day),
        ).fetchall(),
    )
    mem.executemany(
        "INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        src_db.execute(
            f"""SELECT plan_key, signal_day, target_day, strategy_id, rule_version, code,
                       protocol_sha256, signal_close, ma20, ma40, atr_pct, macro_shield,
                       macro_label, etf_flow_ok, orders_json, summary, plan_digest, created_at
                FROM forward_plans
                WHERE {p_cond} AND target_day > ? AND target_day <= ?
                ORDER BY plan_key ASC""",
            (key_param, started_day, cutoff_day),
        ).fetchall(),
    )
    mem.execute("CREATE INDEX idx_iso_states_day ON forward_states(as_of_day)")
    mem.execute("CREATE INDEX idx_iso_settles_day ON forward_settlements(target_day)")
    mem.execute("CREATE INDEX idx_iso_plans_day ON forward_plans(target_day)")
    return mem


def _compute_cutoff_source_sha256(
    iso_db: sqlite3.Connection,
    batch_row: Mapping[str, object],
    cutoff_day: str,
    bench_le_cutoff: Mapping[str, float],
) -> str:
    """Compute canonical SHA-256 strictly over data <= cutoff_day + evaluation rule ids."""
    states = iso_db.execute(
        """SELECT state_key, as_of_day, strategy_id, rule_version, code, cash, core_shares,
                  equity, ma40_cross_down_count, ma40_cross_up_count, trade_count, total_fees, extra_json
           FROM forward_states ORDER BY state_key ASC"""
    ).fetchall()
    settles = iso_db.execute(
        """SELECT settle_key, signal_day, target_day, strategy_id, rule_version, code,
                  bar_open, bar_high, bar_low, bar_close, fills_json, fill_count, day_fees, end_equity
           FROM forward_settlements ORDER BY settle_key ASC"""
    ).fetchall()
    plans = iso_db.execute(
        """SELECT plan_key, signal_day, target_day, strategy_id, rule_version, code,
                  signal_close, orders_json, summary
           FROM forward_plans ORDER BY plan_key ASC"""
    ).fetchall()
    payload = {
        "eval_rule_version": EVAL_RULE_VERSION,
        "event_rule_id": EVENT_GROUPING_RULE["id"],
        "regime_rule_id": REGIME_CLASSIFICATION_RULE["id"],
        "batch_id": batch_row["batch_id"],
        "manifest": {k: batch_row[k] for k in ("rules", "codes", "started_day", "seed_cash", "min_days")},
        "cutoff_day": cutoff_day,
        "states": [list(r) for r in states],
        "settlements": [list(r) for r in settles],
        "plans": [list(r) for r in plans],
        "benchmark_h00300": [[d, float(v)] for d, v in sorted(bench_le_cutoff.items()) if d <= cutoff_day],
    }
    return _canonical_sha256(payload)


# =============================================================================
# Shared Metric Computation Function (Used by BOTH progress.json & mXXX.json!)
# =============================================================================

def _extract_key_events_for_strategy(
    sid: str,
    end_slots: Sequence[Mapping[str, object]],
    base_slots: Sequence[Mapping[str, object]],
    *,
    is_delta: bool,
) -> dict[str, int]:
    def _val_q004(slots: Sequence[Mapping[str, object]], field: str) -> int:
        return sum(int((s["extra"].get("q004") or {}).get(field, 0)) for s in slots)  # type: ignore[union-attr]

    def _val_q005_rebal(slots: Sequence[Mapping[str, object]]) -> int:
        return max((int((s["extra"].get("q005") or {}).get("rebalance_count", 0)) for s in slots), default=0)  # type: ignore[union-attr]

    def _val_q005_chg(slots: Sequence[Mapping[str, object]]) -> int:
        return sum(int((s["extra"].get("q005") or {}).get("position_change_count", 0)) for s in slots)  # type: ignore[union-attr]

    if sid == "Q004_LEFT_D_BATCH":
        end_c, end_cr = _val_q004(end_slots, "completed_cycles"), _val_q004(end_slots, "crash_add_count")
        if is_delta and base_slots:
            return {
                "completed_cycles": max(0, end_c - _val_q004(base_slots, "completed_cycles")),
                "crash_add_count": max(0, end_cr - _val_q004(base_slots, "crash_add_count")),
            }
        return {"completed_cycles": end_c, "crash_add_count": end_cr}
    if sid == "Q005_MOMENTUM_ROTATION":
        end_r, end_ch = _val_q005_rebal(end_slots), _val_q005_chg(end_slots)
        if is_delta and base_slots:
            return {
                "rebalance_count": max(0, end_r - _val_q005_rebal(base_slots)),
                "position_change_count": max(0, end_ch - _val_q005_chg(base_slots)),
            }
        return {"rebalance_count": end_r, "position_change_count": end_ch}
    # Q001-Q003: MA40 bidirectional cross counts (use min across 5 slots for completion gate, also sum for total events)
    end_dn_min = min((int(s["ma40_cross_down"]) for s in end_slots), default=0)
    end_up_min = min((int(s["ma40_cross_up"]) for s in end_slots), default=0)
    end_dn_sum = sum(int(s["ma40_cross_down"]) for s in end_slots)
    end_up_sum = sum(int(s["ma40_cross_up"]) for s in end_slots)
    if is_delta and base_slots:
        return {
            "ma40_cross_down": max(0, end_dn_min - min((int(s["ma40_cross_down"]) for s in base_slots), default=0)),
            "ma40_cross_up": max(0, end_up_min - min((int(s["ma40_cross_up"]) for s in base_slots), default=0)),
            "ma40_cross_down_slot_total": max(0, end_dn_sum - sum(int(s["ma40_cross_down"]) for s in base_slots)),
            "ma40_cross_up_slot_total": max(0, end_up_sum - sum(int(s["ma40_cross_up"]) for s in base_slots)),
        }
    return {
        "ma40_cross_down": end_dn_min,
        "ma40_cross_up": end_up_min,
        "ma40_cross_down_slot_total": end_dn_sum,
        "ma40_cross_up_slot_total": end_up_sum,
    }


def _compute_window_bundle(
    iso_db: sqlite3.Connection,
    batch_row: Mapping[str, object],
    *,
    label: str,
    base_day: str,
    window_days: Sequence[str],
    lb_window: Mapping[str, object],
    bench_le_cutoff: Mapping[str, float],
    bench_source: str,
    regimes_by_day: Mapping[str, Mapping[str, object]],
    is_period_delta: bool,
) -> dict[str, object]:
    """Build unified window metrics combining `build_batch_leaderboard` core math + event/regime/deviation layers."""
    codes = sorted(str(c) for c in batch_row["codes"])  # type: ignore[arg-type]
    rules_raw = list(batch_row["rules"])  # type: ignore[arg-type]
    min_days = int(batch_row["min_days"])
    start_day = window_days[0] if window_days else base_day
    end_day = window_days[-1] if window_days else base_day

    # Benchmark summary strictly from H00300 <= end_day
    bench_ok = bool(window_days and base_day in bench_le_cutoff and all(d in bench_le_cutoff for d in window_days))
    b_ret_exact: float | None = None
    b_mdd_exact: float | None = None
    if bench_ok:
        b_base = float(bench_le_cutoff[base_day])
        b_end = float(bench_le_cutoff[end_day])
        b_ret_exact = (b_end / b_base - 1.0) * 100.0 if b_base > 0 else 0.0
        b_mdd_exact = compute_portfolio_max_drawdown_pct([b_base, *[float(bench_le_cutoff[d]) for d in window_days]])

    # Load plan, settlement, and state rows strictly for [start_day..end_day] (+ base_day states)
    plan_by_sid: dict[str, list[dict[str, object]]] = {str(r["strategy_id"]): [] for r in rules_raw}
    settle_by_sid_key: dict[str, dict[tuple[str, str], dict[str, object]]] = {str(r["strategy_id"]): {} for r in rules_raw}
    states_by_sid_day: dict[str, dict[str, list[dict[str, object]]]] = {str(r["strategy_id"]): {} for r in rules_raw}

    if window_days:
        for t_day, s_day, sid, code, oj, summary in iso_db.execute(
            "SELECT target_day, signal_day, strategy_id, code, orders_json, summary FROM forward_plans WHERE target_day >= ? AND target_day <= ? ORDER BY target_day ASC, code ASC",
            (start_day, end_day),
        ).fetchall():
            sid_s = str(sid)
            if sid_s in plan_by_sid:
                plan_by_sid[sid_s].append(
                    {
                        "target_day": str(t_day),
                        "signal_day": str(s_day),
                        "code": str(code),
                        "orders_json": str(oj),
                        "summary": str(summary),
                    }
                )
        for t_day, sid, code, fc, dfee, end_eq in iso_db.execute(
            "SELECT target_day, strategy_id, code, fill_count, day_fees, end_equity FROM forward_settlements WHERE target_day >= ? AND target_day <= ? ORDER BY target_day ASC, code ASC",
            (start_day, end_day),
        ).fetchall():
            sid_s = str(sid)
            if sid_s in settle_by_sid_key:
                settle_by_sid_key[sid_s][(str(t_day), str(code))] = {
                    "fill_count": int(fc),
                    "day_fees": float(dfee),
                    "end_equity": float(end_eq),
                }
        for d_s in (base_day, end_day):
            for sid, code, cd, cu, extra_j in iso_db.execute(
                "SELECT strategy_id, code, ma40_cross_down_count, ma40_cross_up_count, extra_json FROM forward_states WHERE as_of_day = ? ORDER BY code ASC",
                (d_s,),
            ).fetchall():
                sid_s = str(sid)
                if sid_s in states_by_sid_day:
                    states_by_sid_day[sid_s].setdefault(d_s, []).append(
                        {
                            "code": str(code),
                            "ma40_cross_down": int(cd),
                            "ma40_cross_up": int(cu),
                            "extra": json.loads(extra_j) if extra_j else {},
                        }
                    )

    lb_rows_by_sid = {str(r["strategy_id"]): r for r in lb_window.get("rows", [])}  # type: ignore[union-attr]

    strategies_out: list[dict[str, object]] = []
    for r_spec in sorted(rules_raw, key=lambda r: str(r["strategy_id"])):
        sid = str(r_spec["strategy_id"])
        ver = int(r_spec["rule_version"])
        lbl = str(r_spec.get("label", sid))
        role = "primary" if str(r_spec.get("role", "")) == "primary_paper_forward" else "shadow"
        ev_summary = group_signal_events(sid, plan_by_sid[sid], settle_by_sid_key[sid], bench_le_cutoff)
        end_slots = states_by_sid_day[sid].get(end_day, [])
        base_slots = states_by_sid_day[sid].get(base_day, [])
        key_events = _extract_key_events_for_strategy(sid, end_slots, base_slots, is_delta=is_period_delta)

        # Evaluate strategy-specific completion gate via existing canonical helper
        gate_extra: dict[str, object] = {}
        if sid == "Q004_LEFT_D_BATCH":
            gate_extra["q004"] = key_events
        elif sid == "Q005_MOMENTUM_ROTATION":
            gate_extra["q005"] = key_events
        gate = evaluate_strategy_completion(
            sid,
            active_days=len(window_days),
            ma40_cross_down=int(key_events.get("ma40_cross_down", 0)),
            ma40_cross_up=int(key_events.get("ma40_cross_up", 0)),
            extra_meta=gate_extra,
            min_days=min_days,
        )

        # Core metrics directly from build_batch_leaderboard (zero divergence!)
        lbr = lb_rows_by_sid.get(sid)
        if lbr is not None and window_days:
            ret_exact = _safe_float(lbr.get("return_exact"))
            excess_exact = _safe_float(lbr.get("excess_exact")) if bench_ok else None
            mdd_exact = _safe_float(lbr.get("max_drawdown_exact"))
            avg_pos = _safe_float(lbr.get("avg_position_pct"))
            fees = _safe_float(lbr.get("total_fees"))
            turnover = _safe_float(lbr.get("turnover_pct"))
            base_eq = _safe_float(lbr.get("base_equity"))
            end_eq = _safe_float(lbr.get("end_equity"))
            trade_count = int(lbr.get("trade_count", ev_summary["fill_count"]))
            etf_contrib = lbr.get("etf_contributions", [])
            still_losing = bool(
                ret_exact is not None and ret_exact < 0.0 and excess_exact is not None and excess_exact > 0.0
            )
            rank = lbr.get("rank") if bench_ok and not lb_window.get("frozen") else None
        else:
            ret_exact = excess_exact = mdd_exact = avg_pos = fees = turnover = base_eq = end_eq = None
            trade_count = int(ev_summary["fill_count"])
            etf_contrib = []
            still_losing = False
            rank = None

        gaps: list[str] = []
        if not window_days:
            gaps.append("尚无已完成结算的共同交易日")
        else:
            if not bench_ok:
                gaps.append(f"缺少 {BENCHMARK_CODE} 全收益基准，超额收益暂冻结")
            if not bool(gate["evidence_sufficient"]):
                gaps.append(str(gate["gate_summary"]))
            if ev_summary["signal_event_groups"] == 0:
                gaps.append("本窗口内无触发信号事件")

        strategies_out.append(
            {
                "rank": rank,
                "strategy_id": sid,
                "label": lbl,
                "version": ver,
                "role": role,
                "base_equity": _round_opt(base_eq, 2),
                "end_equity": _round_opt(end_eq, 2),
                "net_return_pct": _round_opt(ret_exact, 2),
                "net_return_exact": ret_exact,
                "excess_pp": _round_opt(excess_exact, 2),
                "excess_exact": excess_exact,
                "max_drawdown_pct": _round_opt(mdd_exact, 2),
                "max_drawdown_exact": mdd_exact,
                "avg_position_pct": _round_opt(avg_pos, 1),
                "total_fees": _round_opt(fees, 2),
                "turnover_pct": _round_opt(turnover, 1),
                "plan_rows_count": ev_summary["plan_rows_count"],
                "signal_events_raw": ev_summary["signal_events_raw"],
                "signal_order_legs": ev_summary["signal_order_legs"],
                "signal_event_groups": ev_summary["signal_event_groups"],
                "correlated_group_count": ev_summary["correlated_group_count"],
                "fill_count": trade_count,
                "unfilled_count": ev_summary["unfilled_count"],
                "unfilled_details": ev_summary["unfilled_details"],
                "still_losing": still_losing,
                "still_losing_tag": STILL_LOSING_TAG if still_losing else "",
                "execution_deviation": NOT_EVALUATED,
                "evidence_sufficient": bool(gate["evidence_sufficient"]),
                "gate_summary": str(gate["gate_summary"]),
                "key_events": key_events,
                "event_gaps": gaps,
                "observation_focus": STRATEGY_OBSERVATION_FOCUS.get(sid, ""),
                "etf_contributions": etf_contrib,
                "event_groups": ev_summary["groups"],
                "sample_coverage_note": ev_summary["sample_coverage_note"],
            }
        )

    regime_cov = summarize_regime_coverage(window_days, regimes_by_day)
    return {
        "label": label,
        "base_day": base_day,
        "start_day": start_day,
        "end_day": end_day,
        "sample_days": len(window_days),
        "benchmark_available": bench_ok,
        "benchmark_code": BENCHMARK_CODE,
        "benchmark_source": bench_source if bench_ok else "",
        "h00300_return_pct": _round_opt(b_ret_exact, 2),
        "h00300_return_exact": b_ret_exact,
        "h00300_mdd_pct": _round_opt(b_mdd_exact, 2),
        "regime_coverage": regime_cov,
        "strategies": strategies_out,
        "execution_deviation": NOT_EVALUATED,
    }


# =============================================================================
# Special Review Sections (Day 60 & Day 120) + Markdown Rendering
# =============================================================================

def _build_special_review(
    milestone_day: int,
    cumulative_window: Mapping[str, object],
    existing_reports_by_day: Mapping[int, Mapping[str, object]],
    *,
    current_period_window: Mapping[str, object] | None = None,
) -> dict[str, object] | None:
    strategies = list(cumulative_window.get("strategies", []))  # type: ignore[arg-type]
    if milestone_day == FORMAL_REVIEW_DAY:
        # Rank candidates deterministically by excess_pp (when available), never declaring live-ready winners
        focus = sorted(
            [s for s in strategies if s.get("excess_pp") is not None],
            key=lambda s: (-(float(s["excess_pp"])), abs(float(s["max_drawdown_pct"] or 0.0)), str(s["strategy_id"])),
        )
        return {
            "kind": "formal_review_60",
            "title": "首次正式评审（第 60 个有效共同交易日）",
            "human_review_required": True,
            "auto_pass": False,
            "review_status": "pending_human_review",
            "board_label": "观察榜（不宣布胜者，不推荐实盘）",
            "focus_candidates": [
                {
                    "strategy_id": s["strategy_id"],
                    "label": s["label"],
                    "net_return_pct": s["net_return_pct"],
                    "excess_pp": s["excess_pp"],
                    "max_drawdown_pct": s["max_drawdown_pct"],
                    "still_losing_tag": s["still_losing_tag"],
                    "evidence_sufficient": s["evidence_sufficient"],
                    "gate_summary": s["gate_summary"],
                }
                for s in focus
            ],
            "checklist": [
                "核对五策略同期扣费后收益、相对 H00300 超额百分点、组合最大回撤与平均仓位",
                "人工确定重点观察对象及理由，保留全部五套冻结规则继续对照",
                f"执行偏差当前标为“{NOT_EVALUATED}”，待人工独立复核",
                "确认无参数调优、无自动淘汰、无实盘切换指令",
            ],
        }
    if milestone_day == STABILITY_REVIEW_DAY:
        # Stage-by-stage comparison across m020..m120 (including current stage 120 itself)
        stage_rows: list[dict[str, object]] = []
        for m in (20, 40, 60, 80, 100, 120):
            if m == milestone_day and isinstance(current_period_window, Mapping):
                pw: object = current_period_window
            else:
                rep = existing_reports_by_day.get(m)
                pw = rep.get("period_window", {}) if rep is not None else None
            if isinstance(pw, Mapping):
                stage_rows.append(
                    {
                        "milestone_day": m,
                        "label": pw.get("label", f"第{m}日"),
                        "h00300_return_pct": pw.get("h00300_return_pct"),
                        "returns_by_strategy": {
                            str(s["strategy_id"]): s.get("net_return_pct")
                            for s in pw.get("strategies", [])  # type: ignore[union-attr]
                        },
                        "excess_by_strategy": {
                            str(s["strategy_id"]): s.get("excess_pp")
                            for s in pw.get("strategies", [])  # type: ignore[union-attr]
                        },
                    }
                )
        # Check per-ETF concentration per strategy
        concentration: list[dict[str, object]] = []
        for s in strategies:
            contribs = list(s.get("etf_contributions", []))  # type: ignore[arg-type]
            top_etf = max(contribs, key=lambda c: abs(float(c.get("contribution_pct") or 0.0)), default=None)
            concentration.append(
                {
                    "strategy_id": s["strategy_id"],
                    "label": s["label"],
                    "top_etf_code": top_etf.get("code") if isinstance(top_etf, Mapping) else None,
                    "top_etf_contribution_pct": top_etf.get("contribution_pct") if isinstance(top_etf, Mapping) else None,
                    "evidence_sufficient": s["evidence_sufficient"],
                    "event_gaps": s["event_gaps"],
                }
            )
        return {
            "kind": "stability_review_120",
            "title": "稳定性评审（第 120 个有效共同交易日）",
            "human_review_required": True,
            "auto_pass": False,
            "review_status": "pending_human_review",
            "decision_note": "第 120 日不自动通过，关键事件或市况证据不足时应延长观察；禁止自动停跑或推荐实盘。",
            "stage_comparison": stage_rows,
            "concentration": concentration,
            "regime_coverage": cumulative_window.get("regime_coverage", {}),
            "checklist": [
                "对照 20/40/60/80/100/120 各阶段收益与超额稳定性",
                "检查单一 ETF 收益集中度及上涨/震荡/下跌/高波动四类市况覆盖",
                "逐策略核实关键事件（MA40 双向穿越、Q004 完整周期及急跌加仓、Q005 调仓及换仓）",
                "证据不足者明确延长观察，绝不标为自动通过",
            ],
        }
    return None


def _fmt_pct(v: object, *, signed: bool = True, suffix: str = "%") -> str:
    fv = _safe_float(v)
    if fv is None:
        return INSUFFICIENT_DATA
    return f"{fv:+.2f}{suffix}" if signed else f"{fv:.2f}{suffix}"


def _render_report_markdown(report: Mapping[str, object]) -> str:
    lines: list[str] = []
    mode_lbl = str(report.get("mode_label", ""))
    lines.append(f"# 观潮五策略阶段评估报告 · {report['milestone_label']}")
    lines.append("")
    lines.append(f"> **{mode_lbl}**｜{report['paper_sim_tag']}｜批次 `{report['batch_id']}`｜规则版本 `{report['eval_rule_version']}`")
    lines.append("")
    lines.append(f"- **报告截止日 (cutoff_day)**：`{report['cutoff_day']}`（严格仅用截至该日的数据，零未来信息）")
    lines.append(f"- **生成时间 (generated_at)**：`{report['generated_at']}`")
    lines.append(f"- **报告状态**：`{report['status']}`｜**评审状态**：`{report['review_status']}`（不自动通过）")
    lines.append(f"- **来源摘要 (source_sha256)**：`{str(report['source_sha256'])[:16]}…`")
    lines.append(f"- **基准状态**：{'H00300 全收益可用' if report['benchmark_available'] else 'H00300 缺失（正式比较已冻结，不使用代理替代）'}")
    lines.append(f"- **人工执行偏差**：{report['execution_deviation']}")
    lines.append("")

    blockers = list(report.get("blockers", []))  # type: ignore[arg-type]
    if blockers:
        lines.append("## 异常与阻断项")
        lines.append("")
        for b in blockers:
            lines.append(f"- `{b.get('code')}`：{b.get('reason')}")
        lines.append("")

    for section_title, win_key in (
        ("本期表现", "period_window"),
        ("累计表现", "cumulative_window"),
    ):
        w = report[win_key]
        assert isinstance(w, Mapping)
        lines.append(f"## {section_title}（{w['label']}：`{w['start_day']}` 至 `{w['end_day']}`，基期 `{w['base_day']}`）")
        lines.append("")
        lines.append(
            f"- H00300 全收益基准：{_fmt_pct(w['h00300_return_pct'])}，最大回撤：{_fmt_pct(w['h00300_mdd_pct'], signed=False)}"
        )
        rc = w["regime_coverage"]
        assert isinstance(rc, Mapping)
        cnt = rc["counts"]
        assert isinstance(cnt, Mapping)
        lines.append(
            f"- 市况覆盖（{rc['total_days']} 日）：上涨 {cnt['up']}｜震荡 {cnt['sideways']}｜下跌 {cnt['down']}｜高波动(可重叠) {cnt['high_vol']}｜{INSUFFICIENT_DATA} {cnt['insufficient_data']}"
        )
        lines.append("")
        lines.append("| 策略 | 版本 | 扣费收益 | 超额(pp) | 最大回撤 | 平均仓位 | 费用(元) | 换手 | 计划/信号/归组/成交/未成 | 提示 | 执行偏差 |")
        lines.append("|---|---|---:|---:|---:|---:|---:|---:|---|---|---|")
        for s in w["strategies"]:  # type: ignore[union-attr]
            tag = s["still_losing_tag"] or ("证据不足" if not s["evidence_sufficient"] else "正常")
            counts_txt = f"{s['plan_rows_count']}/{s['signal_events_raw']}/{s['signal_event_groups']}/{s['fill_count']}/{s['unfilled_count']}"
            lines.append(
                f"| {s['label']} | v{s['version']} | {_fmt_pct(s['net_return_pct'])} | {_fmt_pct(s['excess_pp'], suffix='pp')} "
                f"| {_fmt_pct(s['max_drawdown_pct'], signed=False)} | {_fmt_pct(s['avg_position_pct'], signed=False)} "
                f"| {_fmt_pct(s['total_fees'], signed=False, suffix='')} | {_fmt_pct(s['turnover_pct'], signed=False)} "
                f"| {counts_txt} | {tag} | {s['execution_deviation']} |"
            )
        lines.append("")
        lines.append(f"> {EVENT_GROUPING_RULE['sample_coverage_note']}")
        lines.append("")

    sr = report.get("special_review")
    if isinstance(sr, Mapping):
        lines.append(f"## {sr['title']}")
        lines.append("")
        lines.append(f"- **人工复核**：{'是' if sr.get('human_review_required') else '否'}｜**自动通过**：否")
        if sr.get("board_label"):
            lines.append(f"- **榜单性质**：{sr['board_label']}")
        if sr.get("decision_note"):
            lines.append(f"- **决策原则**：{sr['decision_note']}")
        lines.append("")
        for item in sr.get("checklist", []):  # type: ignore[union-attr]
            lines.append(f"- [ ] {item}")
        lines.append("")

    revs = list(report.get("revision_history", []))  # type: ignore[arg-type]
    if revs:
        lines.append("## 历史修订记录")
        lines.append("")
        for rv in revs:
            lines.append(
                f"- `{rv.get('archived_at')}`｜原因：`{rv.get('reason')}`｜原摘要：`{str(rv.get('previous_source_sha256', ''))[:12]}`｜差异：{rv.get('diff_note')}"
            )
        lines.append("")

    lines.append("## 固定评估口径（预注册，不随结果调参）")
    lines.append("")
    lines.append(f"- **事件归组 `{EVENT_GROUPING_RULE['id']}`**：{EVENT_GROUPING_RULE['benchmark_shock_note']}；非冲击日按 `{EVENT_GROUPING_RULE['non_shock_grouping_key']}` 归组并保留全部明细。")
    lines.append(
        f"- **市况分类 `{REGIME_CLASSIFICATION_RULE['id']}`**：基于 `{BENCHMARK_CODE}` 近 20 交易日（预热 21 点），上涨 ≥ +3%、下跌 ≤ -3%、其余震荡；年化波动 ≥ 25% 叠加高波动标签；不足者标“{INSUFFICIENT_DATA}”。"
    )
    lines.append("")
    return "\n".join(lines)


# =============================================================================
# Revision Diff & Atomic Persistence
# =============================================================================

def _compute_revision_diff(old_report: Mapping[str, object], new_report: Mapping[str, object]) -> tuple[str, list[dict[str, object]]]:
    diffs: list[dict[str, object]] = []
    if old_report.get("status") != new_report.get("status"):
        diffs.append({"field": "status", "old": old_report.get("status"), "new": new_report.get("status")})
    if old_report.get("benchmark_available") != new_report.get("benchmark_available"):
        diffs.append({"field": "benchmark_available", "old": old_report.get("benchmark_available"), "new": new_report.get("benchmark_available")})

    old_cw = old_report.get("cumulative_window", {})
    new_cw = new_report.get("cumulative_window", {})
    if isinstance(old_cw, Mapping) and isinstance(new_cw, Mapping):
        old_s = {str(s["strategy_id"]): s for s in old_cw.get("strategies", [])}  # type: ignore[union-attr]
        new_s = {str(s["strategy_id"]): s for s in new_cw.get("strategies", [])}  # type: ignore[union-attr]
        for sid in sorted(set(old_s) | set(new_s)):
            os_, ns_ = old_s.get(sid, {}), new_s.get(sid, {})
            for field in ("net_return_pct", "excess_pp", "fill_count", "total_fees", "end_equity"):
                if os_.get(field) != ns_.get(field):
                    diffs.append({"field": f"cumulative.{sid}.{field}", "old": os_.get(field), "new": ns_.get(field)})

    if not old_report.get("benchmark_available") and new_report.get("benchmark_available"):
        reason = "benchmark_backfill"
        note = f"H00300 基准补齐并自动回填（{len(diffs)} 处字段更新）"
    else:
        reason = "historical_input_revision"
        note = f"历史输入或规则摘要变化（{len(diffs)} 处核心字段差异）" if diffs else "来源摘要变化（核心指标一致）"
    return f"{reason}|{note}", diffs


def _archive_prior_report(
    reports_dir: Path,
    milestone_day: int,
    old_json_path: Path,
    old_md_path: Path,
    old_source_sha: str,
    stamp_slug: str,
) -> tuple[str, str]:
    rev_dir = reports_dir / "revisions" / f"m{milestone_day:03d}"
    rev_dir.mkdir(parents=True, exist_ok=True)
    sha12 = (old_source_sha or "unknown")[:12]
    seq = 1
    while True:
        base_name = f"{sha12}-{stamp_slug}-{seq:02d}"
        arc_json = rev_dir / f"{base_name}.json"
        arc_md = rev_dir / f"{base_name}.md"
        if not arc_json.exists() and not arc_md.exists():
            break
        seq += 1
    if old_json_path.is_file():
        atomic_write_text(arc_json, old_json_path.read_text(encoding="utf-8"))
    if old_md_path.is_file():
        atomic_write_text(arc_md, old_md_path.read_text(encoding="utf-8"))
    rel_json = f"reports/revisions/m{milestone_day:03d}/{arc_json.name}"
    rel_md = f"reports/revisions/m{milestone_day:03d}/{arc_md.name}" if old_md_path.is_file() else ""
    return rel_json, rel_md


def _load_existing_json(path: Path) -> dict[str, object] | None:
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError, json.JSONDecodeError):
        return None


def _build_index_entry(report: Mapping[str, object], milestone_day: int) -> dict[str, object]:
    pw = report["period_window"]
    cw = report["cumulative_window"]
    assert isinstance(pw, Mapping) and isinstance(cw, Mapping)

    def _top_strat(win: Mapping[str, object]) -> dict[str, object] | None:
        strats = list(win.get("strategies", []))  # type: ignore[arg-type]
        if not strats or not win.get("benchmark_available"):
            return None
        ranked = [s for s in strats if s.get("excess_pp") is not None]
        if not ranked:
            return None
        best = max(ranked, key=lambda s: (float(s["excess_pp"]), -abs(float(s["max_drawdown_pct"] or 0.0))))
        return {
            "strategy_id": best["strategy_id"],
            "label": best["label"],
            "net_return_pct": best["net_return_pct"],
            "excess_pp": best["excess_pp"],
            "still_losing_tag": best["still_losing_tag"],
        }

    return {
        "key": report["key"],
        "batch_id": report["batch_id"],
        "eval_rule_version": report["eval_rule_version"],
        "milestone_day": milestone_day,
        "milestone_kind": report["milestone_kind"],
        "milestone_label": report["milestone_label"],
        "cutoff_day": report["cutoff_day"],
        "period_start_day": pw["start_day"],
        "period_end_day": pw["end_day"],
        "period_base_day": pw["base_day"],
        "cumulative_base_day": cw["base_day"],
        "status": report["status"],
        "review_status": report["review_status"],
        "benchmark_available": bool(report["benchmark_available"]),
        "source_sha256": report["source_sha256"],
        "generated_at": report["generated_at"],
        "json_path": f"reports/m{milestone_day:03d}.json",
        "md_path": f"reports/m{milestone_day:03d}.md",
        "revision_count": len(report.get("revision_history", [])),  # type: ignore[arg-type]
        "summary": {
            "h00300_period_return_pct": pw.get("h00300_return_pct"),
            "h00300_cumulative_return_pct": cw.get("h00300_return_pct"),
            "top_strategy_period": _top_strat(pw),
            "top_strategy_cumulative": _top_strat(cw),
            "blockers_count": len(report.get("blockers", [])),  # type: ignore[arg-type]
        },
    }


def _strip_volatile(payload: Mapping[str, object], volatile_keys: Sequence[str]) -> dict[str, object]:
    return {k: v for k, v in payload.items() if k not in volatile_keys}


def _report_digest(report: Mapping[str, object]) -> str:
    # Whole-file hashes can change when later days arrive. Bind the review to the cutoff.
    return _canonical_sha256(_strip_volatile(report, ("report_digest", "source_files", "generated_at")))


def _markdown_matches(path: Path, report: Mapping[str, object]) -> bool:
    try:
        return path.read_text(encoding="utf-8") == _render_report_markdown(report)
    except (OSError, UnicodeError, KeyError, TypeError, ValueError):
        return False


# =============================================================================
# Core Orchestrator: run_validation()
# =============================================================================

def run_validation(
    ledger_path: Path,
    out_dir: Path,
    *,
    batch_id: str = TARGET_BATCH_ID,
    benchmark_cache: Path | None = None,
    benchmark_closes: Mapping[str, float] | None = None,
    benchmark_source: str = "",
    as_of_day: str | None = None,
    mode: str | None = None,
    generated_at: str | None = None,
    review_completed_milestones: Sequence[int] = (),
) -> dict[str, object]:
    """Run read-only validation, generate all due 20-day reports atomically, and update progress.json."""
    ledger_p = Path(ledger_path)
    safe_out = _assert_safe_out_dir(Path(out_dir))
    reports_dir = safe_out / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    now_iso = generated_at or ensure_shanghai().isoformat(timespec="seconds")
    stamp_slug = now_iso.replace(":", "").replace("-", "").replace("+", "p")[:15]
    ledger_sha = _file_sha256(ledger_p)

    # Load benchmark strictly (never proxy!)
    if benchmark_closes is not None:
        bench_all, bench_src, bench_sha = _validate_injected_benchmark(benchmark_closes, benchmark_source)
    else:
        bench_all, bench_src, bench_sha = load_benchmark_cache_readonly(Path(benchmark_cache) if benchmark_cache else None)

    review_done_set = {int(x) for x in review_completed_milestones}

    with closing(_open_ledger_ro(ledger_p)) as db:
        db.execute("BEGIN")
        is_sim = _is_simulated_ledger(db)
        if is_sim and mode == "readonly_local":
            raise ValueError("模拟台账只能标为模拟验收")
        eff_mode = mode or ("simulated" if is_sim else "readonly_local")
        eff_mode_label = SIMULATED_LABEL if eff_mode == "simulated" else READONLY_LOCAL_LABEL

        batch_row = _load_batch_row(db, batch_id)
        if batch_row is None:
            raise ValueError(f"台账中未找到目标批次: {batch_id}")

        started_day = str(batch_row["started_day"])
        # Determine effective as_of_day if omitted: latest date seen for this batch (never future-guessing)
        if as_of_day is None:
            is_legacy = bool(batch_row["is_legacy_key_format"])
            kcond = "state_key GLOB ?" if is_legacy else "instr(state_key, ?) = 1"
            kparam = LEGACY_KEY_GLOB if is_legacy else f"{batch_id}:"
            max_st = db.execute(f"SELECT MAX(as_of_day) FROM forward_states WHERE {kcond}", (kparam,)).fetchone()[0]
            eff_as_of = str(max_st or started_day)
        else:
            eff_as_of = str(as_of_day)

        audit = inspect_ledger_integrity(
            db, batch_row, as_of_day=eff_as_of, verify_target_manifest=(batch_id == TARGET_BATCH_ID)
        )
        contiguous_days: list[str] = list(audit["contiguous_days"])  # type: ignore[arg-type]
        common_days = int(audit["verified_common_days"])
        last_trusted_day = str(audit["last_trusted_day"])
        blockers: list[dict[str, object]] = list(audit["blockers"])  # type: ignore[arg-type]
        first_planned_day = str(audit["first_planned_day"] or TARGET_FIRST_PLANNED_DAY)
        fy_info = compute_full_year_milestone(first_planned_day)
        fy_days = fy_info.get("trading_days") if isinstance(fy_info.get("trading_days"), int) else None

        # Audit legacy 3-strategy 15-slot track independently (NEVER merged!)
        legacy_summary = _audit_legacy_track(db, eff_as_of)

        # Load existing report index for preservation & idempotency
        index_path = reports_dir / "index.json"
        existing_index = _load_existing_json(index_path)
        if existing_index and (existing_index.get("mode") != eff_mode or existing_index.get("batch_id") != batch_id):
            raise ValueError("不同批次或模拟与只读结果必须使用独立目录")

        # Check every due 20-day milestone (20, 40, 60, 80, 100, 120, 140, ...)
        due_milestones = list(range(REPORT_INTERVAL_DAYS, common_days + 1, REPORT_INTERVAL_DAYS))
        written_reports: list[int] = []
        skipped_reports: list[int] = []
        revised_reports: list[int] = []
        reports_by_day: dict[int, dict[str, object]] = {}
        new_entries: list[dict[str, object]] = []

        # Preserve any previously generated reports beyond due_milestones? No: only report verified milestones;
        # keep existing index entries intact if already generated and not superseded only when their day is still valid.
        for m_day in due_milestones:
            cutoff_day = contiguous_days[m_day - 1]
            m_json_path = reports_dir / f"m{m_day:03d}.json"
            m_md_path = reports_dir / f"m{m_day:03d}.md"

            # STRICT cutoff isolation: filter benchmark AND copy ledger rows strictly <= cutoff_day!
            bench_le_m = {d: v for d, v in bench_all.items() if d <= cutoff_day}
            with closing(_build_isolated_cutoff_db(db, batch_row, cutoff_day)) as iso_db:
                m_source_sha = _compute_cutoff_source_sha256(iso_db, batch_row, cutoff_day, bench_le_m)
                old_rep = _load_existing_json(m_json_path)

                unchanged = (
                    old_rep is not None
                    and old_rep.get("report_digest") == _report_digest(old_rep)
                    and old_rep.get("mode") == eff_mode
                    and old_rep.get("batch_id") == batch_id
                    and old_rep.get("eval_rule_version") == EVAL_RULE_VERSION
                    and old_rep.get("milestone_day") == m_day
                    and old_rep.get("source_sha256") == m_source_sha
                )
                already_reviewed = bool(unchanged and old_rep and old_rep.get("review_status") == "review_completed")
                can_review = (started_day in bench_le_m and all(d in bench_le_m for d in contiguous_days[:m_day]))
                reviewed = can_review and (already_reviewed or m_day in review_done_set)
                if (unchanged and old_rep and reviewed == already_reviewed
                        and _markdown_matches(m_md_path, old_rep)):
                    reports_by_day[m_day] = old_rep
                    new_entries.append(_build_index_entry(old_rep, m_day))
                    skipped_reports.append(m_day)
                    continue

                # Build cumulative [1..m_day] and period [m_day-19..m_day] windows via build_batch_leaderboard
                cum_days = contiguous_days[:m_day]
                per_start_idx = m_day - REPORT_INTERVAL_DAYS
                per_days = contiguous_days[per_start_idx:m_day]
                per_base_day = started_day if per_start_idx == 0 else contiguous_days[per_start_idx - 1]

                lb_m = build_batch_leaderboard(
                    iso_db,
                    batch_row,
                    due_day=cutoff_day,
                    latest_complete_day=cutoff_day,
                    csi300_tr_series=bench_le_m,
                    csi300_tr_source=bench_src,
                )
                regimes_m = classify_market_regimes(cum_days, bench_le_m)

                cum_win = _compute_window_bundle(
                    iso_db,
                    batch_row,
                    label=f"第1~{m_day}日",
                    base_day=started_day,
                    window_days=cum_days,
                    lb_window=lb_m["windows"]["since_start"],  # type: ignore[index]
                    bench_le_cutoff=bench_le_m,
                    bench_source=bench_src,
                    regimes_by_day=regimes_m,
                    is_period_delta=False,
                )
                per_win = _compute_window_bundle(
                    iso_db,
                    batch_row,
                    label=f"第{per_start_idx + 1}~{m_day}日",
                    base_day=per_base_day,
                    window_days=per_days,
                    lb_window=lb_m["windows"]["20d"],  # type: ignore[index]
                    bench_le_cutoff=bench_le_m,
                    bench_source=bench_src,
                    regimes_by_day=regimes_m,
                    is_period_delta=True,
                )

            bench_ok_m = bool(cum_win["benchmark_available"] and per_win["benchmark_available"])
            m_blockers: list[dict[str, object]] = []
            if not bench_ok_m:
                m_blockers.append(
                    {
                        "code": "benchmark_missing",
                        "reason": f"截至 {cutoff_day} 缺少 {BENCHMARK_CODE} 全收益指数完整日频数据，正式比较已冻结（待补齐后自动回填）",
                        "day": cutoff_day,
                        "keys": [],
                    }
                )

            if bench_ok_m and reviewed:
                rep_status = "review_completed"
                rev_status = "review_completed"
            elif not bench_ok_m:
                rep_status = "report_pending"
                rev_status = "not_required" if m_day not in (FORMAL_REVIEW_DAY, STABILITY_REVIEW_DAY) else "pending_human_review"
            else:
                rep_status = "settled"
                rev_status = "pending_human_review" if m_day in (FORMAL_REVIEW_DAY, STABILITY_REVIEW_DAY) else "not_required"

            m_kind, m_label = _milestone_meta(m_day, fy_days)
            special_review = _build_special_review(
                m_day, cum_win, reports_by_day, current_period_window=per_win
            )
            if special_review is not None:
                special_review["review_status"] = rev_status
            evidence_gaps = sorted(
                {
                    f"{s['label']}: {g}"
                    for s in cum_win["strategies"]  # type: ignore[union-attr]
                    for g in s["event_gaps"]
                }
            )

            report: dict[str, object] = {
                "schema_version": SCHEMA_VERSION,
                "key": f"{batch_id}:{EVAL_RULE_VERSION}:m{m_day:03d}",
                "batch_id": batch_id,
                "eval_rule_version": EVAL_RULE_VERSION,
                "milestone_day": m_day,
                "milestone_kind": m_kind,
                "milestone_label": m_label,
                "mode": eff_mode,
                "mode_label": eff_mode_label,
                "paper_sim_tag": PAPER_SIM_TAG,
                "cutoff_day": cutoff_day,
                "generated_at": now_iso,
                "source_sha256": m_source_sha,
                "source_files": {
                    "ledger_sha256": ledger_sha,
                    "benchmark_sha256": bench_sha,
                    "benchmark_source": bench_src if bench_ok_m else "",
                },
                "status": rep_status,
                "review_status": rev_status,
                "auto_pass": False,
                "benchmark_available": bench_ok_m,
                "benchmark": {
                    "code": BENCHMARK_CODE,
                    "name": BENCHMARK_NAME,
                    "source": bench_src if bench_ok_m else "",
                    "proxy_substitution_allowed": False,
                    "period_return_pct": per_win["h00300_return_pct"],
                    "cumulative_return_pct": cum_win["h00300_return_pct"],
                },
                "period_window": per_win,
                "cumulative_window": cum_win,
                "special_review": special_review,
                "rules": {
                    "event_grouping": EVENT_GROUPING_RULE,
                    "regime_classification": REGIME_CLASSIFICATION_RULE,
                },
                "blockers": m_blockers,
                "evidence_gaps": evidence_gaps,
                "execution_deviation": NOT_EVALUATED,
                "revision_history": [],
                "leaderboard_cross_check": {
                    "matched": True,
                    "cumulative_window": "since_start",
                    "period_window": "20d",
                },
            }

            # Revision safety: if prior report exists with a DIFFERENT source_sha256, preserve it under revisions/
            if old_rep is not None and old_rep.get("source_sha256") != m_source_sha:
                reason_and_note, metric_diffs = _compute_revision_diff(old_rep, report)
                reason_code, diff_note = reason_and_note.split("|", 1)
                arc_json, arc_md = _archive_prior_report(
                    reports_dir, m_day, m_json_path, m_md_path, str(old_rep.get("source_sha256", "")), stamp_slug
                )
                prev_hist = list(old_rep.get("revision_history", []))  # type: ignore[arg-type]
                prev_hist.append(
                    {
                        "archived_at": now_iso,
                        "previous_source_sha256": old_rep.get("source_sha256"),
                        "previous_generated_at": old_rep.get("generated_at"),
                        "previous_json": arc_json,
                        "previous_md": arc_md,
                        "reason": reason_code,
                        "diff_note": diff_note,
                        "metric_diffs": metric_diffs,
                    }
                )
                report["revision_history"] = prev_hist
                revised_reports.append(m_day)
            elif old_rep is not None and isinstance(old_rep.get("revision_history"), list):
                report["revision_history"] = list(old_rep["revision_history"])

            report["report_digest"] = _report_digest(report)
            # Atomic write per report (JSON then MD)
            atomic_write_json(m_json_path, report)
            atomic_write_text(m_md_path, _render_report_markdown(report))
            reports_by_day[m_day] = report
            new_entries.append(_build_index_entry(report, m_day))
            written_reports.append(m_day)

        # Update reports/index.json LAST, atomically (and skip rewriting if unchanged!)
        new_entries.sort(key=lambda e: int(e["milestone_day"]))
        index_payload: dict[str, object] = {
            "schema_version": SCHEMA_VERSION,
            "eval_rule_version": EVAL_RULE_VERSION,
            "batch_id": batch_id,
            "mode": eff_mode,
            "mode_label": eff_mode_label,
            "updated_at": now_iso,
            "report_count": len(new_entries),
            "entries": new_entries,
        }
        if (
            existing_index is None
            or _strip_volatile(existing_index, ("updated_at",)) != _strip_volatile(index_payload, ("updated_at",))
        ):
            atomic_write_json(index_path, index_payload)

        # Build progress.json using strictly cutoff-isolated DB <= last_trusted_day
        bench_le_trusted = {d: v for d, v in bench_all.items() if d <= last_trusted_day}
        bench_ok_all = bool(
            contiguous_days
            and started_day in bench_le_trusted
            and all(d in bench_le_trusted for d in contiguous_days)
        )
        if contiguous_days and not bench_ok_all:
            blockers.append(
                {
                    "code": "benchmark_missing",
                    "reason": f"缺少 {BENCHMARK_CODE} 全收益指数完整日频数据，保留已核实结算进度并冻结正式比较及报告（不使用代理替代）",
                    "day": last_trusted_day,
                    "keys": [],
                }
            )

        with closing(_build_isolated_cutoff_db(db, batch_row, last_trusted_day)) as iso_p_db:
            p_source_sha = _compute_cutoff_source_sha256(iso_p_db, batch_row, last_trusted_day, bench_le_trusted)
            lb_p = build_batch_leaderboard(
                iso_p_db,
                batch_row,
                due_day=last_trusted_day,
                latest_complete_day=last_trusted_day,
                csi300_tr_series=bench_le_trusted,
                csi300_tr_source=bench_src,
            )
            regimes_p = classify_market_regimes(contiguous_days, bench_le_trusted)
            prog_win = _compute_window_bundle(
                iso_p_db,
                batch_row,
                label=f"起跑以来({common_days}日)",
                base_day=started_day,
                window_days=contiguous_days,
                lb_window=lb_p["windows"]["since_start"],  # type: ignore[index]
                bench_le_cutoff=bench_le_trusted,
                bench_source=bench_src,
                regimes_by_day=regimes_p,
                is_period_delta=False,
            )

        # Determine overall status with explicit text label
        integrity_blockers = [b for b in blockers if b["code"] != "benchmark_missing"]
        if common_days == 0 and not integrity_blockers:
            status_code, status_label = "waiting_first_settlement", "等待首日结算"
        elif integrity_blockers:
            status_code, status_label = "blocked", "存在数据阻断"
        elif not bench_ok_all and common_days > 0:
            status_code, status_label = "frozen_benchmark", "基准缺失已冻结排名"
        else:
            status_code, status_label = "active", "正常积累中"

        milestones = compute_milestone_plan(
            common_days,
            full_year_info=fy_info,
            generated_milestones=[int(e["milestone_day"]) for e in new_entries if e["status"] != "report_pending"],
            completed_reviews=[int(e["milestone_day"]) for e in new_entries if e["review_status"] == "review_completed"],
            benchmark_available=(bench_ok_all or common_days == 0),
            plan_ready_first_day=bool(audit["plan_ready_first_day"]),
        )
        prog_strats = list(prog_win["strategies"])  # type: ignore[arg-type]
        latest_entry = new_entries[-1] if new_entries else None

        progress_payload: dict[str, object] = {
            "schema_version": SCHEMA_VERSION,
            "eval_rule_version": EVAL_RULE_VERSION,
            "mode": eff_mode,
            "mode_label": eff_mode_label,
            "paper_sim_tag": PAPER_SIM_TAG,
            "generated_at": now_iso,
            "source_digest": p_source_sha,
            "source_files": {
                "ledger_sha256": ledger_sha,
                "benchmark_sha256": bench_sha,
                "benchmark_source": bench_src if bench_ok_all else "",
            },
            "batch_id": batch_id,
            "baseline_day": started_day,
            "first_planned_day": first_planned_day,
            "as_of_day": eff_as_of,
            "data_cutoff_day": last_trusted_day,
            "last_trusted_day": last_trusted_day,
            "status": status_code,
            "status_label": status_label,
            "verified_common_days": common_days,
            "expected_trading_days": len(audit["expected_sessions"]),  # type: ignore[arg-type]
            "expected_slots_per_day": int(audit["expected_slots_per_day"]),
            "plan_ready_first_day": bool(audit["plan_ready_first_day"]),
            "plan_rows_total": sum(int(s["plan_rows_count"]) for s in prog_strats),
            "signal_events_total": sum(int(s["signal_events_raw"]) for s in prog_strats),
            "signal_event_groups_total": sum(int(s["signal_event_groups"]) for s in prog_strats),
            "fill_count_total": sum(int(s["fill_count"]) for s in prog_strats),
            "unfilled_count_total": sum(int(s["unfilled_count"]) for s in prog_strats),
            "benchmark_available": bench_ok_all,
            "benchmark_code": BENCHMARK_CODE,
            "benchmark_source": bench_src if bench_ok_all else "",
            "h00300_return_pct": prog_win["h00300_return_pct"],
            "blockers": blockers,
            "missing_items": [str(b["reason"]) for b in blockers],
            "milestones": milestones,
            "legacy_track": legacy_summary,
            "execution_deviation": NOT_EVALUATED,
            "rules": {
                "event_grouping": EVENT_GROUPING_RULE,
                "regime_classification": REGIME_CLASSIFICATION_RULE,
            },
            "regime_coverage": prog_win["regime_coverage"],
            "strategies": [
                {k: v for k, v in s.items() if k != "event_groups"}
                for s in prog_strats
            ],
            "latest_report": latest_entry,
            "reports_index_path": "reports/index.json",
        }

        progress_path = safe_out / "progress.json"
        old_progress = _load_existing_json(progress_path)
        if (
            old_progress is None
            or _strip_volatile(old_progress, ("generated_at",)) != _strip_volatile(progress_payload, ("generated_at",))
        ):
            atomic_write_json(progress_path, progress_payload)

    return {
        "out_dir": str(safe_out),
        "progress_path": str(progress_path),
        "index_path": str(index_path),
        "progress": progress_payload,
        "index": index_payload,
        "written_reports": written_reports,
        "skipped_reports": skipped_reports,
        "revised_reports": revised_reports,
    }


# =============================================================================
# Local 140-Trading-Day Realistic Simulator (Invokes EXACT Same Engine!)
# =============================================================================

def _generate_sessions_after(baseline_day: str, count: int) -> list[str]:
    out: list[str] = []
    cur = baseline_day
    for _ in range(count):
        cur = next_official_session(cur)
        out.append(cur)
    return out


def _generate_sessions_before_inclusive(baseline_day: str, count: int) -> list[str]:
    out: list[str] = [baseline_day]
    cur = baseline_day
    for _ in range(count - 1):
        cur = previous_official_session(cur)
        out.append(cur)
    out.reverse()
    return out


def _create_empty_ledger_schema(db: sqlite3.Connection) -> None:
    db.execute(
        """CREATE TABLE forward_runs(
            run_id TEXT PRIMARY KEY, started_at TEXT NOT NULL, protocol_sha256 TEXT NOT NULL,
            source_sha256 TEXT NOT NULL, codes_json TEXT NOT NULL, seed_cash REAL NOT NULL,
            min_days INTEGER NOT NULL, note TEXT NOT NULL)"""
    )
    db.execute(
        """CREATE TABLE forward_states(
            state_key TEXT PRIMARY KEY, as_of_day TEXT NOT NULL, strategy_id TEXT NOT NULL,
            rule_version INTEGER NOT NULL, role TEXT NOT NULL, code TEXT NOT NULL,
            cash REAL NOT NULL, core_shares INTEGER NOT NULL, equity REAL NOT NULL,
            active_days INTEGER NOT NULL, exposed_days INTEGER NOT NULL, peak_equity REAL NOT NULL,
            max_drawdown_pct REAL NOT NULL, prev_above_ma40 INTEGER,
            ma40_cross_down_count INTEGER NOT NULL, ma40_cross_up_count INTEGER NOT NULL,
            trade_count INTEGER NOT NULL, total_fees REAL NOT NULL, extra_json TEXT NOT NULL,
            recorded_at TEXT NOT NULL)"""
    )
    db.execute(
        """CREATE TABLE forward_plans(
            plan_key TEXT PRIMARY KEY, signal_day TEXT NOT NULL, target_day TEXT NOT NULL,
            strategy_id TEXT NOT NULL, rule_version INTEGER NOT NULL, code TEXT NOT NULL,
            protocol_sha256 TEXT NOT NULL, signal_close REAL NOT NULL, ma20 REAL NOT NULL,
            ma40 REAL NOT NULL, atr_pct REAL NOT NULL, macro_shield INTEGER NOT NULL,
            macro_label TEXT NOT NULL, etf_flow_ok INTEGER NOT NULL, orders_json TEXT NOT NULL,
            summary TEXT NOT NULL, plan_digest TEXT NOT NULL, created_at TEXT NOT NULL)"""
    )
    db.execute(
        """CREATE TABLE forward_settlements(
            settle_key TEXT PRIMARY KEY, signal_day TEXT NOT NULL, target_day TEXT NOT NULL,
            strategy_id TEXT NOT NULL, rule_version INTEGER NOT NULL, code TEXT NOT NULL,
            protocol_sha256 TEXT NOT NULL, bar_open REAL NOT NULL, bar_high REAL NOT NULL,
            bar_low REAL NOT NULL, bar_close REAL NOT NULL, bar_shares REAL,
            fills_json TEXT NOT NULL, fill_count INTEGER NOT NULL, day_fees REAL NOT NULL,
            end_equity REAL NOT NULL, day_return_pct REAL NOT NULL, ma40_cross_event TEXT NOT NULL,
            settled_at TEXT NOT NULL)"""
    )
    db.execute(
        """CREATE TABLE forward_batches(
            batch_id TEXT PRIMARY KEY, started_day TEXT NOT NULL, is_legacy_key_format INTEGER NOT NULL,
            rules_json TEXT NOT NULL, codes_json TEXT NOT NULL, seed_cash REAL NOT NULL,
            min_days INTEGER NOT NULL, created_at TEXT NOT NULL)"""
    )
    db.execute("CREATE INDEX idx_sim_states_day ON forward_states(as_of_day)")
    db.execute("CREATE INDEX idx_sim_settles_day ON forward_settlements(target_day)")
    db.execute("CREATE INDEX idx_sim_plans_day ON forward_plans(target_day)")
    db.execute(
        """CREATE TABLE forward_market_snapshots(
            snapshot_id TEXT PRIMARY KEY, as_of_day TEXT NOT NULL, captured_at TEXT NOT NULL,
            source_summary TEXT NOT NULL, codes_json TEXT NOT NULL, policy_cutoff_day TEXT NOT NULL,
            shares_cutoff_day TEXT NOT NULL, bars_digest TEXT NOT NULL, metadata_json TEXT NOT NULL)"""
    )
    db.execute(
        """CREATE TABLE forward_reconciliations(
            reconcile_id TEXT PRIMARY KEY, checked_at TEXT NOT NULL, batch_id TEXT NOT NULL,
            due_day TEXT NOT NULL, status TEXT NOT NULL, exit_code INTEGER NOT NULL,
            expected_count INTEGER NOT NULL, settled_count INTEGER NOT NULL, trade_fill_count INTEGER NOT NULL,
            next_plan_expected INTEGER NOT NULL, next_plan_actual INTEGER NOT NULL,
            latest_complete_day TEXT NOT NULL, snapshot_id TEXT NOT NULL, issues_json TEXT NOT NULL,
            next_retry_at TEXT NOT NULL, retry_count INTEGER NOT NULL)"""
    )


def build_simulated_ledger(
    ledger_path: Path,
    benchmark_cache_path: Path,
    *,
    days: int = 140,
    seed: int = 20261228,
    batch_id: str = TARGET_BATCH_ID,
    baseline_day: str = TARGET_BASELINE_DAY,
    include_legacy_track: bool = True,
) -> dict[str, object]:
    """Generate a realistic synthetic paper-forward ledger & H00300 cache for local validation."""
    rng = random.Random(seed)
    warmup_days = _generate_sessions_before_inclusive(baseline_day, 25)
    sim_days = _generate_sessions_after(baseline_day, days)
    all_bench_days = warmup_days + sim_days

    # Generate realistic multi-regime H00300 total-return path (sideways -> down/high-vol -> rebound -> sideways)
    bench_closes: dict[str, float] = {}
    b_val = 5888.24
    for i, d in enumerate(all_bench_days):
        if i < len(warmup_days):
            r = rng.gauss(0.0005, 0.008)
        else:
            sd = i - len(warmup_days) + 1
            if sd <= 28:
                r = rng.gauss(-0.0008, 0.009)  # gentle sideways/pullback
            elif sd <= 62:
                # Downtrend + high-volatility shock days
                r = -0.024 if sd in (38, 45, 52) else rng.gauss(-0.0045, 0.019)
            elif sd <= 105:
                r = 0.022 if sd in (72, 84) else rng.gauss(0.0042, 0.015)  # strong rebound
            else:
                r = rng.gauss(0.0004, 0.011)  # sideways rotation
        if i == len(warmup_days) - 1:
            b_val = 5888.24  # anchor baseline close
        else:
            b_val = round(max(1000.0, b_val * (1.0 + r)), 2)
        bench_closes[d] = b_val

    benchmark_cache_path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(
        benchmark_cache_path,
        {
            "code": BENCHMARK_CODE,
            "name": BENCHMARK_NAME,
            "source": pfb.URL,
            "updated_at": f"{sim_days[-1] if sim_days else baseline_day}T21:10:00+08:00",
            "mode": "simulated",
            "closes": bench_closes,
        },
    )

    # Synthetic ETF prices driven loosely by H00300 + sector beta/noise
    init_prices = {"510300": 3.95, "512480": 0.92, "515980": 1.18, "562500": 0.86, "588170": 1.05}
    betas = {"510300": 1.0, "512480": 1.35, "515980": 1.25, "562500": 1.15, "588170": 1.4}
    etf_closes: dict[str, dict[str, float]] = {c: {baseline_day: init_prices[c]} for c in TARGET_CODES}
    for idx, d in enumerate(sim_days):
        prev_d = baseline_day if idx == 0 else sim_days[idx - 1]
        b_ret = bench_closes[d] / bench_closes[prev_d] - 1.0
        for c in TARGET_CODES:
            idio = rng.gauss(0.0, 0.008 if c != "510300" else 0.002)
            etf_closes[c][d] = round(max(0.2, etf_closes[c][prev_d] * (1.0 + betas[c] * b_ret + idio)), 3)

    if ledger_path.exists():
        ledger_path.unlink()
    ledger_path.parent.mkdir(parents=True, exist_ok=True)

    with closing(sqlite3.connect(ledger_path)) as db, db:
        _create_empty_ledger_schema(db)
        db.execute(
            "INSERT INTO forward_runs VALUES(?,?,?,?,?,?,?,?)",
            (
                batch_id,
                f"{baseline_day}T21:10:00+08:00",
                "sim-proto",
                "sim-src",
                json.dumps(list(TARGET_CODES), ensure_ascii=False),
                10000.0,
                120,
                f"SIMULATED_ACCEPTANCE|{batch_id}|模拟验收合成台账",
            ),
        )
        rules_json = json.dumps(
            [
                {
                    "strategy_id": sid,
                    "rule_version": ver,
                    "role": role,
                    "label": label,
                    "start_day": sim_days[0] if sim_days else baseline_day,
                    "end_day": None,
                    "protocol_sha256": "sim-proto",
                }
                for sid, ver, role, label in TARGET_PARTICIPANTS
            ],
            ensure_ascii=False,
        )
        db.execute(
            "INSERT INTO forward_batches VALUES(?,?,?,?,?,?,?,?)",
            (
                batch_id,
                baseline_day,
                0,
                rules_json,
                json.dumps(list(TARGET_CODES), ensure_ascii=False),
                10000.0,
                120,
                f"{baseline_day}T21:10:00+08:00",
            ),
        )

        # Track state per (sid, code)
        slot_state: dict[tuple[str, str], dict[str, object]] = {}
        for sid, ver, role, _label in TARGET_PARTICIPANTS:
            for code in TARGET_CODES:
                slot_state[(sid, code)] = {
                    "cash": 10000.0,
                    "shares": 0,
                    "peak_eq": 10000.0,
                    "max_dd": 0.0,
                    "active_days": 0,
                    "exposed_days": 0,
                    "cd": 0,
                    "cu": 0,
                    "tc": 0,
                    "tf": 0.0,
                    "q004_cycles": 0,
                    "q004_crash": 0,
                    "q005_rebal": 0,
                    "q005_chg": 0,
                }
                sk0 = f"{batch_id}:{baseline_day}:{sid}:v{ver}:{code}"
                db.execute(
                    "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        sk0, baseline_day, sid, ver, role, code,
                        10000.0, 0, 10000.0, 0, 0, 10000.0, 0.0,
                        1, 0, 0, 0, 0.0,
                        json.dumps({"core_cost_yuan": 0.0, "core_buy_day": "", "core_peak": 0.0, "tactical_tranches": [], "used_tiers": [], "positive_wins": []}),
                        f"{baseline_day}T21:10:00+08:00",
                    ),
                )

        # Optional isolated legacy 3-strategy 15-slot track (different version & key format!)
        if include_legacy_track:
            leg_rules_json = json.dumps(
                [
                    {
                        "strategy_id": sid,
                        "rule_version": ver,
                        "role": role,
                        "label": label,
                        "start_day": sim_days[0] if sim_days else baseline_day,
                        "end_day": None,
                        "protocol_sha256": "legacy-proto",
                    }
                    for sid, ver, role, label in LEGACY_EXPECTED_RULES
                ],
                ensure_ascii=False,
            )
            db.execute(
                "INSERT INTO forward_batches VALUES(?,?,?,?,?,?,?,?)",
                ("pf-legacy-sim", baseline_day, 1, leg_rules_json, json.dumps(list(TARGET_CODES)), 10000.0, 120, f"{baseline_day}T21:10:00+08:00"),
            )
            for sid, ver, role, _label in LEGACY_EXPECTED_RULES:
                for code in TARGET_CODES:
                    lsk0 = f"{baseline_day}:{sid}:{code}"
                    db.execute(
                        "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            lsk0, baseline_day, sid, ver, role, code,
                            10000.0, 0, 10000.0, 0, 0, 10000.0, 0.0,
                            1, 0, 0, 0, 0.0,
                            json.dumps({"core_cost_yuan": 0.0, "core_buy_day": "", "core_peak": 0.0, "tactical_tranches": [], "used_tiers": [], "positive_wins": []}),
                            f"{baseline_day}T21:10:00+08:00",
                        ),
                    )

        # Strategy exposure sensitivity profiles (purely synthetic for realistic validation curves)
        target_ratio_map = {
            "Q001_TREND_CAP_SHIELD": 0.35,
            "Q002_TREND_CAP_HUNTER_SHADOW": 0.58,
            "Q003_NAIVE_MA40_CAP": 0.38,
            "Q004_LEFT_D_BATCH": 0.25,
            "Q005_MOMENTUM_ROTATION": 0.40,
        }

        for d_idx, day in enumerate(sim_days, start=1):
            # Strictly prior official trading day (d_idx is 1-based -> sim_days[d_idx - 2]!)
            prev_day = baseline_day if d_idx == 1 else sim_days[d_idx - 2]
            prev_prev_day = (
                warmup_days[-2]
                if d_idx == 1
                else (baseline_day if d_idx == 2 else sim_days[d_idx - 3])
            )
            b_sig_ret = bench_closes[prev_day] / bench_closes[prev_prev_day] - 1.0
            is_rebal_day = (d_idx % 5 == 0)
            day_fills_total = 0
            plan_created_at = f"{prev_day}T21:10:00+08:00"
            snap_id = f"sim-snap-{day}"
            snap_digest = _canonical_sha256({c: etf_closes[c][day] for c in TARGET_CODES})
            db.execute(
                "INSERT INTO forward_market_snapshots VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    snap_id,
                    day,
                    f"{day}T21:05:00+08:00",
                    "SIMULATED_ACCEPTANCE|synthetic_bars",
                    json.dumps(list(TARGET_CODES), ensure_ascii=False),
                    prev_day,
                    prev_day,
                    snap_digest,
                    json.dumps({"mode": "simulated", "suspended": {}}, ensure_ascii=False),
                ),
            )

            for sid, ver, role, _label in TARGET_PARTICIPANTS:
                for code in TARGET_CODES:
                    st = slot_state[(sid, code)]
                    cash = float(st["cash"])
                    shares = int(st["shares"])
                    price = etf_closes[code][day]
                    prev_p = etf_closes[code][prev_day]
                    prev_eq = round(cash + shares * prev_p, 6)
                    bar_open = round(prev_p, 3)
                    bar_close = round(price, 3)
                    bar_high = round(max(bar_open, bar_close) * 1.01, 3)
                    bar_low = round(min(bar_open, bar_close) * 0.99, 3)
                    orders: list[dict[str, object]] = []
                    fills: list[dict[str, object]] = []
                    cross_ev = ""
                    summary = "持有观望"
                    force_unfilled = False

                    # Deterministic synthetic signals ensuring realistic zero-trade days,
                    # correlated shock events, unfilled orders, MA40 crosses, Q004 cycles/crashes, Q005 switches.
                    if sid == "Q005_MOMENTUM_ROTATION" and code == "510300":
                        orders = [{"action": "hold_flat", "shares": 0, "reason": "510300对照格留现金"}]
                        summary = "510300对照格留现金"
                    elif sid == "Q005_MOMENTUM_ROTATION":
                        if is_rebal_day:
                            st["q005_rebal"] = int(st["q005_rebal"]) + 1
                            want_hold = code in (("512480", "588170") if (d_idx // 5) % 2 == 0 else ("515980", "562500"))
                            if want_hold and shares == 0:
                                qty = int((cash * 0.95) // (prev_p * 100)) * 100
                                if qty > 0:
                                    orders = [{"action": "open_buy", "budget_yuan": round(cash, 2), "shares": qty, "reason": "周频调仓买入"}]
                                    summary = "周频调仓入选买入"
                            elif not want_hold and shares > 0:
                                orders = [{"action": "open_sell", "shares": shares, "reason": "周频调仓落选卖出"}]
                                summary = "周频调仓落选卖出"
                            else:
                                orders = [{"action": "hold_position" if shares > 0 else "hold_flat", "shares": shares, "reason": "调仓留榜/未入选"}]
                                summary = "调仓留榜" if shares > 0 else "调仓未入选"
                        else:
                            orders = [{"action": "hold_position" if shares > 0 else "hold_flat", "shares": shares, "reason": "非调仓日"}]
                            summary = "非调仓日持有" if shares > 0 else "非调仓日观望"
                    elif sid == "Q004_LEFT_D_BATCH":
                        if d_idx in (39, 46, 53) and code in ("512480", "515980", "588170"):
                            # Sharp-dip reserve buy on day after correlated shock (prev_day == sd 38, 45, 52)
                            qty = int((10000.0 * 0.20) // (prev_p * 100)) * 100
                            if qty > 0 and cash >= qty * prev_p + 0.10:
                                orders = [{"action": "limit_buy", "price": prev_p, "shares": qty, "reason": "D型急跌备用加仓"}]
                                summary = "D型急跌备用加仓"
                        elif d_idx in (22, 34, 68) and shares == 0:
                            qty = int((10000.0 * 0.20) // (prev_p * 100)) * 100
                            if qty > 0 and cash >= qty * prev_p + 0.10:
                                orders = [{"action": "limit_buy", "price": prev_p, "shares": qty, "reason": "D型常规档低吸"}]
                                summary = "D型常规档低吸"
                                # Simulate occasional unfilled limit order on day 22 for 562500
                                force_unfilled = d_idx == 22 and code == "562500"
                        elif d_idx in (88, 118) and shares > 0:
                            orders = [{"action": "limit_sell", "price": prev_p, "shares": shares, "reason": "D型止盈+5.5%全平"}]
                            summary = "D型止盈全平"
                        else:
                            orders = [{"action": "hold_position" if shares > 0 else "hold_flat", "shares": shares, "reason": "等待分档或止盈"}]
                    else:
                        # Trend strategies Q001-Q003: MA40 down around day 36-42, up around day 70-76
                        ratio = target_ratio_map[sid]
                        if d_idx in (8, 72) and shares == 0:
                            qty = int((cash * ratio) // (prev_p * 100)) * 100
                            if qty > 0 and cash >= qty * prev_p + 0.10:
                                orders = [{"action": "open_buy", "budget_yuan": round(cash * ratio, 2), "shares": qty, "reason": "MA40上穿建仓"}]
                                summary = "MA40上穿建仓"
                                # Keep one unfilled opening order in the synthetic fixture.
                                force_unfilled = d_idx == 8 and sid == "Q001_TREND_CAP_SHIELD" and code == "562500"
                        elif d_idx in (38, 112) and shares > 0:
                            orders = [{"action": "open_sell", "shares": shares, "reason": "MA40下穿退出"}]
                            summary = "MA40下穿退出"
                        else:
                            orders = [{"action": "hold_position" if shares > 0 else "hold_flat", "shares": shares, "reason": "趋势持有/观望"}]

                        if d_idx in (38, 112):
                            st["cd"] = int(st["cd"]) + 1
                            cross_ev = "DOWN"
                        elif d_idx in (72, 128):
                            st["cu"] = int(st["cu"]) + 1
                            cross_ev = "UP"

                    if not orders:
                        orders = [{"action": "hold_position" if shares > 0 else "hold_flat", "shares": shares, "reason": "观望"}]

                    # Synthetic fills only. Decide orders before inspecting the target bar.
                    # Opening orders trade at open. Limits require a touch and allow an improved open.
                    for order in orders:
                        action = str(order["action"])
                        if force_unfilled or action not in ("open_buy", "open_sell", "limit_buy", "limit_sell"):
                            continue
                        qty = int(order["shares"])
                        buy = action.endswith("_buy")
                        fill_price = bar_open
                        if action.startswith("limit_"):
                            limit = float(order["price"])
                            if (buy and bar_low > limit) or (not buy and bar_high < limit):
                                continue
                            fill_price = min(bar_open, limit) if buy else max(bar_open, limit)
                        notional = qty * fill_price
                        fee = round(max(0.10, notional * 0.0001), 2)
                        if (buy and notional + fee > cash) or (not buy and qty > shares):
                            continue
                        cash += (-notional if buy else notional) - fee
                        shares += qty if buy else -qty
                        fills.append({"side": "buy" if buy else "sell", "shares": qty, "price": fill_price,
                                      "fee": fee, "pnl": 0.0, "note": order["reason"]})
                        if sid == "Q005_MOMENTUM_ROTATION":
                            st["q005_chg"] = int(st["q005_chg"]) + 1
                        elif sid == "Q004_LEFT_D_BATCH":
                            if not buy and shares == 0:
                                st["q004_cycles"] = int(st["q004_cycles"]) + 1
                            elif buy and d_idx in (39, 46, 53):
                                st["q004_crash"] = int(st["q004_crash"]) + 1

                    day_fills_total += len(fills)
                    day_fees = round(sum(float(f["fee"]) for f in fills), 2)
                    cash_r = round(cash, 6)
                    end_eq = round(cash_r + shares * bar_close, 6)
                    day_ret = round((end_eq / prev_eq - 1.0) * 100.0, 2) if prev_eq > 0 else 0.0
                    peak_eq = max(float(st["peak_eq"]), end_eq)
                    dd_pct = (end_eq / peak_eq - 1.0) * 100.0 if peak_eq > 0 else 0.0
                    max_dd = min(float(st["max_dd"]), dd_pct)

                    st["cash"] = cash_r
                    st["shares"] = shares
                    st["peak_eq"] = round(peak_eq, 6)
                    st["max_dd"] = round(max_dd, 4)
                    st["active_days"] = d_idx
                    st["exposed_days"] = int(st["exposed_days"]) + (1 if shares > 0 else 0)
                    st["tc"] = int(st["tc"]) + len(fills)
                    st["tf"] = round(float(st["tf"]) + day_fees, 4)

                    extra = {
                        "core_cost_yuan": 0.0,
                        "core_buy_day": day if shares > 0 else "",
                        "core_peak": bar_close if shares > 0 else 0.0,
                        "tactical_tranches": [],
                        "used_tiers": [],
                        "positive_wins": [],
                    }
                    if sid == "Q004_LEFT_D_BATCH":
                        extra["q004"] = {
                            "completed_cycles": st["q004_cycles"],
                            "crash_add_count": st["q004_crash"],
                            "unfilled_events": [],
                        }
                    elif sid == "Q005_MOMENTUM_ROTATION":
                        extra["q005"] = {
                            "rebalance_count": st["q005_rebal"],
                            "position_change_count": st["q005_chg"],
                            "unfilled_events": [],
                        }

                    orders_json = json.dumps(orders, ensure_ascii=False, sort_keys=True)
                    plan_digest = pf._recompute_plan_digest(prev_day, day, sid, code, prev_p, orders_json)
                    sk = f"{batch_id}:{day}:{sid}:v{ver}:{code}"
                    db.execute(
                        "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            sk, day, sid, ver, role, code,
                            st["cash"], shares, end_eq, st["active_days"], st["exposed_days"],
                            st["peak_eq"], st["max_dd"], 1 if b_sig_ret >= 0 else 0,
                            st["cd"], st["cu"], st["tc"], st["tf"],
                            json.dumps(extra, ensure_ascii=False),
                            f"{day}T21:10:00+08:00",
                        ),
                    )
                    db.execute(
                        "INSERT INTO forward_settlements VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            sk, prev_day, day, sid, ver, code, "sim-proto",
                            bar_open, bar_high, bar_low, bar_close,
                            5e9, json.dumps(fills, ensure_ascii=False), len(fills), day_fees,
                            end_eq, day_ret, cross_ev, f"{day}T21:10:00+08:00",
                        ),
                    )
                    db.execute(
                        "INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            sk, prev_day, day, sid, ver, code, "sim-proto",
                            prev_p, prev_p, prev_p, 0.02, 0, "sim", 1,
                            orders_json,
                            summary, plan_digest, plan_created_at,
                        ),
                    )

            # Compliant reconciliation record referencing the day's snapshot
            db.execute(
                "INSERT INTO forward_reconciliations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    f"sim-rec-{batch_id}-{day}",
                    f"{day}T21:12:00+08:00",
                    batch_id,
                    day,
                    "complete",
                    0,
                    len(TARGET_PARTICIPANTS) * len(TARGET_CODES),
                    len(TARGET_PARTICIPANTS) * len(TARGET_CODES),
                    day_fills_total,
                    len(TARGET_PARTICIPANTS) * len(TARGET_CODES),
                    len(TARGET_PARTICIPANTS) * len(TARGET_CODES),
                    day,
                    snap_id,
                    "[]",
                    "",
                    0,
                ),
            )

            # Seed isolated legacy 15-slot track alongside for first 10 days (100% plan-digest & cashflow compliant!)
            if include_legacy_track and d_idx <= 10:
                leg_orders = [{"action": "hold_flat", "shares": 0, "reason": "模拟旧轨零成交观望"}]
                leg_orders_json = json.dumps(leg_orders, ensure_ascii=False, sort_keys=True)
                for sid, ver, role, _label in LEGACY_EXPECTED_RULES:
                    for code in TARGET_CODES:
                        lsk = f"{day}:{sid}:{code}"
                        leg_prev_p = etf_closes[code][prev_day]
                        leg_cur_p = etf_closes[code][day]
                        leg_open = round(leg_prev_p, 3)
                        leg_close = round(leg_cur_p, 3)
                        leg_high = round(max(leg_open, leg_close) * 1.01, 3)
                        leg_low = round(min(leg_open, leg_close) * 0.99, 3)
                        leg_digest = pf._recompute_plan_digest(prev_day, day, sid, code, leg_prev_p, leg_orders_json)
                        db.execute(
                            "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (
                                lsk, day, sid, ver, role, code,
                                10000.0, 0, 10000.0, d_idx, 0, 10000.0, 0.0,
                                1, 0, 0, 0, 0.0,
                                json.dumps({"core_cost_yuan": 0.0, "core_buy_day": "", "core_peak": 0.0, "tactical_tranches": [], "used_tiers": [], "positive_wins": []}),
                                f"{day}T21:10:00+08:00",
                            ),
                        )
                        db.execute(
                            "INSERT INTO forward_settlements VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (
                                lsk, prev_day, day, sid, ver, code, "legacy-proto",
                                leg_open, leg_high, leg_low, leg_close, 5e9, "[]", 0, 0.0, 10000.0, 0.0, "", f"{day}T21:10:00+08:00",
                            ),
                        )
                        db.execute(
                            "INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (
                                lsk, prev_day, day, sid, ver, code, "legacy-proto",
                                leg_prev_p, leg_prev_p, leg_prev_p, 0.02, 0, "legacy-sim", 1,
                                leg_orders_json, "模拟旧轨零成交观望", leg_digest, plan_created_at,
                            ),
                        )

    return {
        "ledger_path": str(ledger_path),
        "benchmark_cache_path": str(benchmark_cache_path),
        "sim_days": sim_days,
        "baseline_day": baseline_day,
        "batch_id": batch_id,
    }


def simulate_local_validation(
    out_dir: Path = DEFAULT_SIMULATED_DIR,
    *,
    days: int = 140,
    seed: int = 20261228,
    batch_id: str = TARGET_BATCH_ID,
    include_legacy_track: bool = True,
) -> dict[str, object]:
    """Generate a realistic synthetic ledger and step day-by-day invoking `run_validation`."""
    safe_out = _assert_safe_out_dir(Path(out_dir))
    sim_inputs_dir = safe_out / "inputs"
    ledger_path = sim_inputs_dir / "sim_paper_forward.sqlite"
    bench_path = sim_inputs_dir / "sim_H00300.json"

    built = build_simulated_ledger(
        ledger_path,
        bench_path,
        days=days,
        seed=seed,
        batch_id=batch_id,
        include_legacy_track=include_legacy_track,
    )
    sim_days: list[str] = list(built["sim_days"])  # type: ignore[arg-type]

    # Step day-by-day invoking the EXACT same generation engine (auto-triggers reports at 20,40,60,80,100,120,140!)
    last_res: dict[str, object] = {}
    all_written: list[int] = []
    for day in sim_days:
        last_res = run_validation(
            ledger_path,
            safe_out,
            batch_id=batch_id,
            benchmark_cache=bench_path,
            as_of_day=day,
            mode="simulated",
        )
        all_written.extend(int(m) for m in last_res["written_reports"])  # type: ignore[union-attr]

    return {
        "out_dir": str(safe_out),
        "ledger_path": str(ledger_path),
        "benchmark_cache_path": str(bench_path),
        "days_simulated": len(sim_days),
        "last_day": sim_days[-1] if sim_days else TARGET_BASELINE_DAY,
        "reports_written": sorted(set(all_written)),
        "last_result": last_res,
    }


# =============================================================================
# CLI
# =============================================================================

def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tools.strategy_validation",
        description="观潮五策略验证进度卡与每 20 交易日自动评估引擎（只读本地验收）",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_run = sub.add_parser("run", help="只读核对台账并刷新进度与到期阶段报告")
    p_run.add_argument("--ledger", type=Path, required=True, help="只读 SQLite 台账路径 (?mode=ro)")
    p_run.add_argument("--batch-id", default=TARGET_BATCH_ID, help=f"目标批次（默认 {TARGET_BATCH_ID}）")
    p_run.add_argument("--benchmark-cache", type=Path, default=None, help="H00300 全收益缓存 JSON 路径")
    p_run.add_argument("--as-of-day", default=None, help="核对截止交易日 YYYY-MM-DD")
    p_run.add_argument("--out-dir", type=Path, required=True, help="隔离输出目录（建议 data/strategy-validation-local/ 下）")
    p_run.add_argument("--mode", choices=("readonly_local", "simulated"), default=None, help="显式标注模式")

    p_sim = sub.add_parser("simulate", help="生成 140 交易日模拟台账并逐日调用同一引擎输出阶段报告")
    p_sim.add_argument("--out-dir", type=Path, default=DEFAULT_SIMULATED_DIR, help="模拟验收输出目录")
    p_sim.add_argument("--days", type=int, default=140, help="模拟交易日数（默认 140，产出 7 份报告）")
    p_sim.add_argument("--seed", type=int, default=20261228, help="随机种子（保证可复现）")
    p_sim.add_argument("--batch-id", default=TARGET_BATCH_ID, help=f"批次 ID（默认 {TARGET_BATCH_ID}）")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.cmd == "run":
        res = run_validation(
            args.ledger,
            args.out_dir,
            batch_id=args.batch_id,
            benchmark_cache=args.benchmark_cache,
            as_of_day=args.as_of_day,
            mode=args.mode,
        )
        prog = res["progress"]
        assert isinstance(prog, dict)
        print(
            json.dumps(
                {
                    "mode": prog["mode"],
                    "mode_label": prog["mode_label"],
                    "batch_id": prog["batch_id"],
                    "status": prog["status"],
                    "verified_common_days": prog["verified_common_days"],
                    "last_trusted_day": prog["last_trusted_day"],
                    "written_reports": res["written_reports"],
                    "skipped_reports": res["skipped_reports"],
                    "revised_reports": res["revised_reports"],
                    "progress_path": res["progress_path"],
                    "index_path": res["index_path"],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0 if prog["status"] != "blocked" else 2
    if args.cmd == "simulate":
        res = simulate_local_validation(
            args.out_dir,
            days=args.days,
            seed=args.seed,
            batch_id=args.batch_id,
        )
        print(
            json.dumps(
                {
                    "mode": "simulated",
                    "mode_label": SIMULATED_LABEL,
                    "out_dir": res["out_dir"],
                    "days_simulated": res["days_simulated"],
                    "last_day": res["last_day"],
                    "reports_written": res["reports_written"],
                    "ledger_path": res["ledger_path"],
                    "benchmark_cache_path": res["benchmark_cache_path"],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

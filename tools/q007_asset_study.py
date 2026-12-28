"""Offline Q007 cross-asset offensive-defensive rotation research & feasibility engine.

Strictly local offline research:
- Never connects to external networks, never modifies `data/pf-release-20261226/*` or any
  production/frozen module, never sends notifications, never reads private configs.
- Opens `history.sqlite` strictly read-only (`?mode=ro`) and verifies SHA-256 of fixed inputs.
- Inventories every symbol in `history.sqlite` (283-day window + 5-year archive, split-adjusted
  via `tools/splits.py` and cross-checked against `paper_forward_replay.SPLITS`), computes
  2026 known-stress-regime (full-year, 1H, 2H, 4-period) and 2022-2025 historical cross-cycle
  correlations/drawdowns/regime dispersion.
- Enforces fail-closed missing-asset & full data-contract checks STRICTLY against the formal
  pre-registered 5-bucket Q007 candidate pool before any full Q007 backtest.
- Locks the parameter-free/low-parameter Q007 v0 & v1 pre-registered protocol digest BEFORE
  collecting new asset classes, runs a clearly labeled partial-pool feasibility diagnostic,
  and evaluates 50k / 100k / 200k capital-scale & bond-ETF lot-granularity sensitivity.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import sqlite3
import statistics
import tomllib
from contextlib import closing
from dataclasses import asdict, dataclass, replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Mapping, Sequence

from etf_monitor.quotes import SecurityMeta, classify_security
from tools import paper_forward as pf
from tools import paper_forward_benchmark as benchmark
from tools import paper_forward_leaderboard as board
from tools import paper_forward_replay as pfr
from tools.paper_forward_strategies import is_week_last_session, opening_buy_shares
from tools.quant_engine import (
    ExecutionConfig,
    _bar_price_limits,
    _try_open_buy,
    _try_open_sell,
    calc_trade_fee,
    round_tick,
)
from tools.splits import OhlcvBar, SplitEvent, reconcile_daily_splits

ROOT = Path(__file__).resolve().parents[1]

EXPECTED_INPUT_SHA256: dict[str, str] = {
    "history.sqlite": "3800fb5db62e7fef601c5812a1d773bec9a72c03f8747dad8b1c74ee21b6036d",
    "H00300.json": "1bdf1836e9bb65bc9e9f3ede041a72b94a3c850db75be99e845049e49fb4b42a",
}

FULL_YEAR_BASE = date(2025, 12, 25)
FULL_YEAR_END = date(2026, 12, 25)
H2_INCLUSIVE_START = "2026-07-01"

INDEPENDENT_PERIODS: tuple[tuple[str, str, str, int], ...] = (
    ("P1_2026Q1", "2025-12-25", "2026-03-31", 60),
    ("P2_2026Q2", "2026-03-31", "2026-07-01", 61),
    ("P3_2026Q3", "2026-07-01", "2026-09-23", 60),
    ("P4_2026Q4", "2026-09-23", "2026-12-25", 61),
)

INDEX_SYMBOLS: frozenset[str] = frozenset({"sh000300", "sh000852", "sh000905"})
TECH4_CODES: tuple[str, ...] = ("588170", "512480", "515980", "562500")
TECH4_SYMBOLS: tuple[str, ...] = tuple("sh" + c for c in TECH4_CODES)

# Representative 17 ETFs across all asset styles currently present in history.sqlite
REPRESENTATIVE_17_CODES: tuple[str, ...] = (
    "588170", "512480", "515980", "562500",  # Tech growth (existing 4)
    "510300", "159338", "510500", "512100", "510050",  # Broad market
    "512800", "515220", "515600", "512010", "512690",  # Defensive/value/SOE sector proxies
    "518880",  # Gold
    "513500", "513100",  # Overseas QDII (US equity)
)

# Authoritative formal pre-registered candidate pool for the 5 core Q007 buckets.
# Backup codes (e.g. 561580, 159934, 518800, 511090, 511220, 511030) and sector/SOE proxies
# (e.g. 512800, 515220, 512950, 515600, 560170) are STRICTLY EXCLUDED from formal eligibility.
Q007_CORE_BUCKETS: tuple[str, ...] = (
    "OFFENSE_TECH",
    "CORE_BROAD",
    "STYLE_DIVIDEND",
    "CROSS_GOLD",
    "DEFENSE_BOND",
)

Q007_FORMAL_CANDIDATE_POOL: dict[str, tuple[str, ...]] = {
    "OFFENSE_TECH": ("512480", "588170", "515980", "562500"),
    "CORE_BROAD": ("510300", "159338", "510500", "512100"),
    "STYLE_DIVIDEND": ("512890", "510880", "515080", "560700"),
    "CROSS_GOLD": ("518880",),
    "DEFENSE_BOND": ("511360", "511010", "511260", "511520"),
}

Q007_BOND_SHORT_FORMAL: tuple[str, ...] = ("511360",)
Q007_BOND_RATE_FORMAL: tuple[str, ...] = ("511010", "511260", "511520")

# Codex-approved collection priority list & mandatory data contract fields
Q007_COLLECTION_CONTRACT: dict[str, object] = {
    "p0_new_collection": [
        {"code": "512890", "bucket": "STYLE_DIVIDEND", "name": "华泰柏瑞中证红利低波动ETF"},
        {"code": "510880", "bucket": "STYLE_DIVIDEND", "name": "华泰柏瑞上证红利ETF"},
        {"code": "511360", "bucket": "DEFENSE_BOND", "name": "海富通中证短融ETF"},
        {"code": "511010", "bucket": "DEFENSE_BOND", "name": "国泰上证5年期国债ETF"},
        {"code": "511260", "bucket": "DEFENSE_BOND", "name": "国泰上证10年期国债ETF"},
    ],
    "p1_new_collection": [
        {"code": "515080", "bucket": "STYLE_DIVIDEND", "name": "招商中证红利ETF"},
        {"code": "560700", "bucket": "STYLE_DIVIDEND", "name": "广发中证国新央企股东回报ETF"},
        {
            "code": "511520",
            "bucket": "DEFENSE_BOND",
            "name": "富国中债7-10年政策性金融债ETF",
            "official_listing_date": "2022-10-25",
            "listing_source": "SSE announcement c_20221024_5710431.shtml",
        },
    ],
    "required_fields": [
        "ohlcv",
        "amount",
        "shares",
        "unit_nav",
        "cum_nav",
        "dividends",
        "splits",
        "official_listing_date",
    ],
    "min_avg_daily_turnover_yuan": 50_000_000.0,
    "min_effective_listing_sessions": 60,
    "max_missing_session_ratio": 0.0,
    "point_in_time_availability_required": True,
}

# Validation stage taxonomy (strictly aligned with Codex P1-04 terminology)
Q007_VALIDATION_STAGES: dict[str, str] = {
    "2022_2025": "历史跨周期研究与滚动验证",
    "2026": "已知压力行情诊断",
    "future_unobserved": "真正独立样本外验证",
    "post_freeze_live": "纸面前瞻验证",
}

Q007_TARGET_UNIVERSE: dict[str, dict[str, object]] = {
    "OFFENSE_TECH": {
        "zh_name": "科技成长（进攻桶）",
        "role": "offense",
        "required_for_full_q007": True,
        "qualifying_codes": Q007_FORMAL_CANDIDATE_POOL["OFFENSE_TECH"],
        "secondary_codes": ("159995", "159819", "159770", "588000"),
        "bucket_cap_pct": 35.0,
        "max_holdings": 1,
        "sub_industry_groups": {"588170": "半导体", "512480": "半导体", "515980": "人工智能", "562500": "机器人"},
        "candidate_specs": [
            {
                "code": "512480", "name": "国联安中证全指半导体ETF", "exchange": "SSE",
                "index": "中证全指半导体", "typical_lot_yuan": "~100",
                "status_note": "已在库(1222日, 2021-12-13..2026-12-25)，含2026-07-03一拆二；需补amount/净值/分红契约字段",
            },
            {
                "code": "588170", "name": "华夏上证科创板半导体材料设备主题ETF", "exchange": "SSE",
                "index": "上证科创板半导体材料设备", "official_listing_date": "2025-04-08", "typical_lot_yuan": "~150",
                "status_note": "已在库(420日, 2025-04-08起)，含2026-07-06一拆三；历史跨周期研究按上市满60日动态纳入",
            },
            {
                "code": "515980", "name": "华富中证人工智能产业ETF", "exchange": "SSE",
                "index": "中证人工智能产业", "typical_lot_yuan": "~100",
                "status_note": "已在库(1222日)，含2025-09-30一拆二",
            },
            {
                "code": "562500", "name": "华夏中证机器人ETF", "exchange": "SSE",
                "index": "中证机器人", "official_listing_date": "2021-12-29", "typical_lot_yuan": "~100",
                "status_note": "已在库(1210日, 2021-12-29起)",
            },
        ],
    },
    "CORE_BROAD": {
        "zh_name": "宽基趋势（核心权益桶）",
        "role": "broad_equity",
        "required_for_full_q007": True,
        "qualifying_codes": Q007_FORMAL_CANDIDATE_POOL["CORE_BROAD"],
        "secondary_codes": ("510050", "560610", "510310", "159919"),
        "bucket_cap_pct": 30.0,
        "max_holdings": 1,
        "candidate_specs": [
            {
                "code": "510300", "name": "华泰柏瑞沪深300ETF", "exchange": "SSE",
                "index": "沪深300", "official_listing_date": "2012-05-28", "typical_lot_yuan": "~400",
                "status_note": "已在库(1222日)，缺amount与全历史分红表/累计净值(目前仅硬编码2026-01-19分红)",
            },
            {
                "code": "159338", "name": "华夏中证A500ETF", "exchange": "SZSE",
                "index": "中证A500", "official_listing_date": "2024-10-15", "typical_lot_yuan": "~100",
                "status_note": "已在库(537日, 2024-10-15起)，日均成交约51亿，按上市满60日动态纳入",
            },
            {
                "code": "510500", "name": "南方中证500ETF", "exchange": "SSE",
                "index": "中证500", "official_listing_date": "2013-03-15", "typical_lot_yuan": "~600",
                "status_note": "已在库(1222日)，需补amount/分红/累计净值",
            },
            {
                "code": "512100", "name": "南方中证1000ETF", "exchange": "SSE",
                "index": "中证1000", "official_listing_date": "2016-11-04", "typical_lot_yuan": "~250",
                "status_note": "已在库(1221日，缺2022-09-02折算停牌日)，含2022-09-05缩股",
            },
        ],
    },
    "STYLE_DIVIDEND": {
        "zh_name": "红利价值（风格分散桶）",
        "role": "value_dividend",
        "required_for_full_q007": True,
        "qualifying_codes": Q007_FORMAL_CANDIDATE_POOL["STYLE_DIVIDEND"],
        "secondary_codes": ("561580", "515450", "515180"),
        "bucket_cap_pct": 30.0,
        "max_holdings": 1,
        "candidate_specs": [
            {
                "code": "512890", "name": "华泰柏瑞中证红利低波动ETF", "exchange": "SSE",
                "index": "中证红利低波动(H30269)", "listed_approx": "2019-01",
                "typical_lot_yuan": "~110", "dividend_profile": "高频/年度或季度分红，必须配累计净值与分红表",
                "priority": "P0_primary", "in_formal_pool": True,
            },
            {
                "code": "510880", "name": "华泰柏瑞上证红利ETF", "exchange": "SSE",
                "index": "上证红利(000015)", "listed_approx": "2007-01",
                "typical_lot_yuan": "~300", "dividend_profile": "历史最长、高流动性，年度现金分红",
                "priority": "P0_primary", "in_formal_pool": True,
            },
            {
                "code": "515080", "name": "招商中证红利ETF", "exchange": "SSE",
                "index": "中证红利(000922)", "listed_approx": "2019-12",
                "typical_lot_yuan": "~150", "dividend_profile": "季度现金分红机制，验证分红复权口径的关键样本",
                "priority": "P1_secondary", "in_formal_pool": True,
            },
            {
                "code": "560700", "name": "广发中证国新央企股东回报ETF", "exchange": "SSE",
                "index": "中证国新央企股东回报", "listed_approx": "2023-06",
                "typical_lot_yuan": "~110", "dividend_profile": "央企红利/回购代表；2023-06后动态纳入，避免替代2022长样本",
                "priority": "P1_soe_dividend", "in_formal_pool": True,
            },
            {
                "code": "561580", "name": "华泰柏瑞中证中央企业红利ETF", "exchange": "SSE",
                "index": "中证中央企业红利", "listed_approx": "2023-06",
                "typical_lot_yuan": "~110", "dividend_profile": "非正式备选，不计入正式红利桶准入覆盖",
                "priority": "P2_backup_non_formal", "in_formal_pool": False,
            },
        ],
    },
    "CROSS_GOLD": {
        "zh_name": "黄金（跨资产分散桶）",
        "role": "commodity_diversifier",
        "required_for_full_q007": True,
        "qualifying_codes": Q007_FORMAL_CANDIDATE_POOL["CROSS_GOLD"],
        "secondary_codes": ("159934", "518800"),
        "bucket_cap_pct": 25.0,
        "max_holdings": 1,
        "candidate_specs": [
            {
                "code": "518880", "name": "华安黄金易ETF", "exchange": "SSE",
                "index": "上海黄金交易所Au99.99现货", "typical_lot_yuan": "~750-1000",
                "priority": "P0_primary", "in_formal_pool": True,
                "status_note": "已在库(1222日, 2021-12-13..2026-12-25, 日均成交约52亿)；实盘T+0但回测统一按T+1保守口径；需补amount与unit_nav/cum_nav",
            },
            {
                "code": "159934", "name": "易方达黄金ETF", "exchange": "SZSE",
                "index": "上海黄金交易所Au99.99现货", "typical_lot_yuan": "~750-1000",
                "priority": "P2_backup_non_formal", "in_formal_pool": False,
                "status_note": "仅作双源交叉核验备选，不计入正式黄金桶准入覆盖",
            },
        ],
    },
    "DEFENSE_BOND": {
        "zh_name": "固定收益（防守压舱桶）",
        "role": "defensive_ballast",
        "required_for_full_q007": True,
        "qualifying_codes": Q007_FORMAL_CANDIDATE_POOL["DEFENSE_BOND"],
        "secondary_codes": ("511090", "511220", "511030"),
        "bucket_cap_pct": 100.0,
        "max_holdings": 2,
        "treasury_cap_pct": 60.0,
        "candidate_specs": [
            {
                "code": "511360", "name": "海富通中证短融ETF", "exchange": "SSE",
                "index": "中证短融(久期~0.3-0.5年)", "listed_approx": "2020-09",
                "typical_lot_yuan": "~11,000+ (100元面值x100份)", "t_plus_0": True,
                "priority": "P0_short_ballast", "in_formal_pool": True,
                "lot_warning": "单手超1万元，禁止沿用每格1万孤立现金架构，需统一现金池(>=10万/推荐20万)",
            },
            {
                "code": "511010", "name": "国泰上证5年期国债ETF", "exchange": "SSE",
                "index": "上证5年期国债", "listed_approx": "2013-03",
                "typical_lot_yuan": "~13,000+ (100元面值x100份)", "t_plus_0": True,
                "priority": "P0_mid_treasury", "in_formal_pool": True,
                "lot_warning": "历史最长利率债ETF；无信用风险，适合主防守压舱",
            },
            {
                "code": "511260", "name": "国泰上证10年期国债ETF", "exchange": "SSE",
                "index": "上证10年期国债", "listed_approx": "2017-08",
                "typical_lot_yuan": "~13,000+ (100元面值x100份)", "t_plus_0": True,
                "priority": "P0_long_mid_treasury", "in_formal_pool": True,
                "lot_warning": "与511010二选一或作10年利率债对照；需趋势过滤防利率急升回撤",
            },
            {
                "code": "511520", "name": "富国中债7-10年政策性金融债ETF", "exchange": "SSE",
                "index": "中债7-10年政策性金融债",
                "official_listing_date": "2022-10-25",
                "listing_source": "SSE announcement c_20221024_5710431.shtml",
                "typical_lot_yuan": "~11,000+ (100元面值x100份)", "t_plus_0": True,
                "priority": "P1_policy_bank_bond", "in_formal_pool": True,
                "lot_warning": "高流动性利率债；官方上市日2022-10-25(上交所公告c_20221024_5710431.shtml)，2022前段历史需由511010/511260覆盖",
            },
            {
                "code": "511090", "name": "鹏扬中债-30年期国债ETF", "exchange": "SSE",
                "index": "中债-30年期国债", "listed_approx": "2023-06",
                "typical_lot_yuan": "~11,500+ (100元面值x100份)", "t_plus_0": True,
                "priority": "P2_duration_satellite_only", "in_formal_pool": False,
                "lot_warning": "超长久期波动接近权益(10%-15%+)，仅作观察/久期卫星，严禁当作低波防守压舱",
            },
            {
                "code": "511220", "name": "海富通上证城投债ETF", "exchange": "SSE",
                "index": "上证城投债", "listed_approx": "2014-12",
                "typical_lot_yuan": "~1,000+ (10元面值x100份)", "t_plus_0": True,
                "priority": "P2_small_capital_fallback", "in_formal_pool": False,
                "lot_warning": "小资金粒度备选(约1000元/手)，含城投信用利差风险，不计入正式固收桶准入覆盖",
            },
        ],
    },
    "CASH_MANAGEMENT": {
        "zh_name": "现金管理（独立外挂模块）",
        "role": "external_cash_overlay",
        "required_for_full_q007": False,
        "qualifying_codes": (),
        "candidate_specs": [
            {
                "code": "GC001/R-001", "name": "沪深1天期国债逆回购", "exchange": "SSE/SZSE",
                "typical_lot_yuan": "1,000 (2022年起沪深均1000元起)",
                "boundary": "由独立模块 tools/cash_management.py 事后叠加评估，Q007核心回测保持0%现金利息",
            },
            {
                "code": "511880/511990", "name": "银华日利 / 华宝添益（场内货币ETF）", "exchange": "SSE",
                "typical_lot_yuan": "~10,000 (100元面值x100份)",
                "boundary": "独立现金管理模块评估T+0点差与折溢价摩擦，不混入Q007策略Alpha",
            },
        ],
    },
}

# Pre-registered core parameter constants (LOCKED BEFORE NEW DATA COLLECTION)
Q007_RESEARCH_CAPITAL = 200_000.0
Q007_MOM_LOOKBACK = 20
Q007_MA_WINDOW = 40
Q007_VOL_WINDOW = 20
Q007_MIN_LISTING_SESSIONS = 60
Q007_REBALANCE_DEADBAND_PCT = 5.0
Q007_V0_BUCKET_BUDGET_PCT = 25.0
Q007_V1_TARGET_BUCKET_VOL = 0.04
Q007_V1_VOL_FLOOR = 0.06
Q007_V1_VOL_CAP = 0.80
Q007_EQUITY_COMBINED_CAP_PCT = 55.0
Q007_V1_RISK_ON_MAX_PCT = 85.0
Q007_POOLED_GAP_BUFFER_PCT = 3.0  # Reserve 3% cash buffer when pooled target weight > 97% to prevent T+1 gap-up order starvation
Q007_EXECUTION = ExecutionConfig(strict=True)

# Monitor.toml groups whose member ETFs track the same/nearly identical underlying index
# (used to detect unadjusted cash-dividend ex-date gaps cleanly without heterogeneous-index noise).
SAME_INDEX_PEER_GROUPS: frozenset[str] = frozenset({
    "沪深300", "上证50", "中证500", "中证1000", "中证A500", "创业板", "科创50",
    "银行", "证券", "光伏", "军工", "新能源", "机器人", "计算机",
})


class MissingAssetClassError(ValueError):
    """Fail-closed error raised when required Q007 asset classes are absent from the database."""


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def canonical_digest(payload: object) -> str:
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, allow_nan=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def verify_input_hashes(
    input_dir: Path,
    expected: Mapping[str, str] = EXPECTED_INPUT_SHA256,
) -> dict[str, object]:
    """Verify SHA-256 of fixed read-only snapshots. Fails closed on missing/mismatched files."""
    files: dict[str, dict[str, object]] = {}
    problems: list[str] = []
    for name, exp in expected.items():
        fpath = input_dir / name
        if not fpath.is_file():
            problems.append(f"missing:{name}")
            files[name] = {"exists": False, "expected": exp, "actual": None, "ok": False}
            continue
        actual = sha256_file(fpath)
        ok = actual == exp
        if not ok:
            problems.append(f"mismatch:{name}({actual}!={exp})")
        files[name] = {"exists": True, "expected": exp, "actual": actual, "ok": ok}
    if problems:
        raise ValueError("固定输入快照 SHA-256 核对失败: " + ", ".join(problems))
    return {"all_ok": True, "files": files}


def _open_readonly_db(db_path: Path) -> sqlite3.Connection:
    if not db_path.is_file():
        raise FileNotFoundError(f"只读数据库不存在: {db_path}")
    return sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)


def pearson_corr(xs: Sequence[float], ys: Sequence[float]) -> float:
    """Compute exact sample Pearson correlation between two equal-length series."""
    if len(xs) != len(ys) or len(xs) < 2:
        raise ValueError("相关性计算要求等长且至少 2 个观测值")
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if vx <= 0.0 or vy <= 0.0:
        return 0.0
    cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    val = cov / math.sqrt(vx * vy)
    return max(-1.0, min(1.0, val))


def _daily_returns(closes_by_day: Mapping[str, float], base_day: str, days: Sequence[str]) -> list[float]:
    seq = [base_day, *days]
    out: list[float] = []
    for i in range(1, len(seq)):
        p0 = closes_by_day[seq[i - 1]]
        p1 = closes_by_day[seq[i]]
        if p0 <= 0 or p1 <= 0:
            raise ValueError(f"非法价格序列: {seq[i - 1]}={p0}, {seq[i]}={p1}")
        out.append(p1 / p0 - 1.0)
    return out


def compute_correlation_matrix(
    closes_by_symbol: Mapping[str, Mapping[str, float]],
    symbols: Sequence[str],
    base_day: str,
    active_days: Sequence[str],
) -> dict[str, object]:
    """Compute split-adjusted daily return correlation matrix and off-diagonal summary."""
    ordered = list(symbols)
    rets = {s: _daily_returns(closes_by_symbol[s], base_day, active_days) for s in ordered}
    matrix: dict[str, dict[str, float]] = {s: {} for s in ordered}
    pairs: list[dict[str, object]] = []
    for i, s1 in enumerate(ordered):
        matrix[s1][s1] = 1.0
        for j in range(i + 1, len(ordered)):
            s2 = ordered[j]
            c = round(pearson_corr(rets[s1], rets[s2]), 6)
            matrix[s1][s2] = c
            matrix[s2][s1] = c
            pairs.append({"a": s1, "b": s2, "corr": c})
    avg_pair = round(sum(float(p["corr"]) for p in pairs) / len(pairs), 6) if pairs else None
    min_pair = min(pairs, key=lambda p: float(p["corr"])) if pairs else None
    max_pair = max(pairs, key=lambda p: float(p["corr"])) if pairs else None
    return {
        "base_day": base_day,
        "start_day": active_days[0] if active_days else None,
        "end_day": active_days[-1] if active_days else None,
        "return_days": len(active_days),
        "symbols": ordered,
        "avg_pairwise_corr": avg_pair,
        "min_pair": min_pair,
        "max_pair": max_pair,
        "matrix": matrix,
    }


def _symbol_bucket_tag(symbol: str, monitor_group: str) -> str:
    if symbol in INDEX_SYMBOLS:
        return "INDEX_BENCHMARK"
    code = symbol[2:]
    for bucket in Q007_CORE_BUCKETS:
        spec = Q007_TARGET_UNIVERSE[bucket]
        if code in spec["qualifying_codes"]:
            return bucket
        if code in spec.get("secondary_codes", ()):
            return f"{bucket}_SECONDARY"
    if code in {"513500", "513100"}:
        return "OVERSEAS_QDII_NON_CORE"
    if code in {"512800", "512700", "515220", "512950", "515600", "560170"}:
        return "VALUE_OR_SOE_PROXY_NOT_DIVIDEND_INDEX"
    if monitor_group in {"半导体", "半导体设备材料", "人工智能", "机器人", "通信", "计算机", "科创50", "创业板"}:
        return "TECH_GROWTH_OTHER"
    return "SECTOR_OTHER"


def _load_monitor_groups(root: Path = ROOT) -> tuple[dict[str, list[str]], dict[str, str], dict[str, dict[str, object]]]:
    toml_path = root / "monitor.toml"
    groups: dict[str, list[str]] = {}
    code_to_group: dict[str, str] = {}
    if toml_path.is_file():
        raw = tomllib.loads(toml_path.read_text("utf-8"))
        for g, codes in raw.get("groups", {}).items():
            groups[str(g)] = [str(c) for c in codes]
            for c in codes:
                code_to_group[str(c)] = str(g)
    samples_path = root / "etf_monitor" / "unit_samples.json"
    unit_samples: dict[str, dict[str, object]] = {}
    if samples_path.is_file():
        for row in json.loads(samples_path.read_text("utf-8")):
            unit_samples[str(row["code"])] = row
    return groups, code_to_group, unit_samples


def _reconcile_symbol_bars(
    code: str,
    bars: list[OhlcvBar],
    *,
    is_index: bool,
    unit_nav: Mapping[str, float],
    verify_replay_splits: bool = True,
) -> tuple[list[OhlcvBar], list[SplitEvent]]:
    adj, events = reconcile_daily_splits(
        bars,
        kind="index" if is_index else "etf",
        unit_nav=unit_nav,
        strict=True,
    )
    if verify_replay_splits:
        ev_by_day = {e.price_day: e for e in events}
        bar_days = {b.timestamp for b in bars}
        for (sc, ex_day), (reg_day, ratio) in pfr.SPLITS.items():
            if sc == code and ex_day in bar_days and bars[0].timestamp < ex_day:
                ev = ev_by_day.get(ex_day)
                if ev is None:
                    raise ValueError(f"{code} 缺少已核实拆分 {ex_day} (1:{ratio})")
                if ev.shares_jump_day != reg_day or not math.isclose(ev.factor, ratio, rel_tol=1e-6):
                    raise ValueError(f"{code} {ex_day} 拆分校验不一致: {ev} vs ({reg_day}, {ratio})")
    return adj, events


def detect_unadjusted_dividend_gaps(
    adj_bars_by_code: Mapping[str, Mapping[str, OhlcvBar]],
    monitor_groups: Mapping[str, Sequence[str]],
    sessions: Sequence[str],
    *,
    threshold_pct: float = 1.5,
    same_index_groups: frozenset[str] = SAME_INDEX_PEER_GROUPS,
) -> list[dict[str, object]]:
    """Flag same-index peer overnight open-gap discrepancies caused by unrecorded cash dividends."""
    findings: list[dict[str, object]] = []
    for grp, codes in sorted(monitor_groups.items()):
        if grp not in same_index_groups:
            continue
        present = [c for c in codes if c in adj_bars_by_code]
        if len(present) < 2:
            continue
        for i in range(len(present)):
            for j in range(i + 1, len(present)):
                c1, c2 = present[i], present[j]
                b1, b2 = adj_bars_by_code[c1], adj_bars_by_code[c2]
                for k in range(1, len(sessions)):
                    d0, d1 = sessions[k - 1], sessions[k]
                    if d0 not in b1 or d1 not in b1 or d0 not in b2 or d1 not in b2:
                        continue
                    g1 = (b1[d1].open / b1[d0].close - 1.0) * 100.0
                    g2 = (b2[d1].open / b2[d0].close - 1.0) * 100.0
                    diff = g1 - g2
                    if abs(diff) >= threshold_pct:
                        findings.append({
                            "group": grp,
                            "day": d1,
                            "code_a": c1,
                            "code_b": c2,
                            "gap_a_pct": round(g1, 3),
                            "gap_b_pct": round(g2, 3),
                            "diff_pct": round(diff, 3),
                        })
    return findings


def _is_valid_iso_date(value: object) -> bool:
    if not isinstance(value, str) or len(value) != 10:
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def validate_asset_data_contract(
    code: str,
    contract: Mapping[str, object],
    *,
    min_turnover_yuan: float = float(Q007_COLLECTION_CONTRACT["min_avg_daily_turnover_yuan"]),
    min_sessions: int = int(Q007_COLLECTION_CONTRACT["min_effective_listing_sessions"]),
) -> list[str]:
    """Validate a single formal candidate's data contract; returns list of failure reasons (empty = pass)."""
    reasons: list[str] = []
    req_bool_fields = (
        ("has_ohlcv", "missing_ohlcv"),
        ("has_amount", "missing_amount"),
        ("has_shares", "missing_shares"),
        ("has_unit_nav", "missing_unit_nav"),
        ("has_cum_nav", "missing_cum_nav"),
        ("has_dividends", "missing_dividends"),
        ("has_splits", "missing_splits"),
    )
    for flag, err in req_bool_fields:
        if contract.get(flag) is not True:
            reasons.append(err)

    listing_date = contract.get("official_listing_date")
    if not _is_valid_iso_date(listing_date):
        reasons.append("missing_or_invalid_official_listing_date")
    else:
        first_bar = contract.get("first_bar_day")
        if not _is_valid_iso_date(first_bar):
            reasons.append("missing_or_invalid_first_bar")
        elif str(first_bar) < str(listing_date):
            reasons.append(f"pre_listing_bar_data({first_bar}<{listing_date})")

    eff_sessions = contract.get("effective_sessions")
    if type(eff_sessions) is not int or eff_sessions < min_sessions:
        reasons.append(f"insufficient_effective_sessions({eff_sessions}<{min_sessions})")

    miss_after = contract.get("missing_sessions_after_listing")
    if type(miss_after) is not int or miss_after != 0:
        reasons.append(f"missing_sessions_after_listing({miss_after})")

    turnover = contract.get("avg_daily_turnover_yuan")
    if type(turnover) not in (float, int) or abs(turnover) > 1e100 or not math.isfinite(turnover) or float(turnover) < min_turnover_yuan:
        reasons.append(f"turnover_below_threshold({turnover}<{min_turnover_yuan:.0f})")

    if code == "511520" and listing_date != "2022-10-25":
        reasons.append("listing_date_conflicts_with_verified_source")
    if contract.get("point_in_time_verified") is not True:
        reasons.append("point_in_time_unverified")

    return reasons


def _positive(value: object) -> bool:
    return type(value) in (int, float) and 0 < value < math.inf


def _has_provenance(row: Mapping[str, object], day: str | None = None) -> bool:
    source = row.get("source_url") or row.get("source")
    if not isinstance(source, str) or not source.strip():
        return False
    try:
        stamp = datetime.fromisoformat(str(row.get("available_at")))
        if stamp.utcoffset() is None:
            return False
        local = stamp.astimezone(timezone(timedelta(hours=8)))
        if day and local.date().isoformat() < day:
            return False
        if row.get("revised_at") is not None:
            revised = datetime.fromisoformat(str(row["revised_at"]))
            if revised.utcoffset() is None or revised > stamp:
                return False  # a revision cannot masquerade as the original release
        return True
    except (ValueError, OverflowError):
        return False


def inspect_history_db_contract(
    history_db: Path,
    inventory_rows: Sequence[Mapping[str, object]],
) -> dict[str, dict[str, object]]:
    """Verify each instrument against actual dated rows, never table existence alone."""
    contracts = {}
    with closing(_open_readonly_db(history_db)) as db:
        db.row_factory = sqlite3.Row
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}

        def read(table: str, key: str, value: str) -> list[dict]:
            if table not in tables or key not in columns[table]:
                return []
            return [dict(r) for r in db.execute(f"SELECT * FROM {table} WHERE {key}=?", (value,))]

        columns = {t: {r[1] for r in db.execute(f"PRAGMA table_info({t})")}
                   for t in ("daily", "units", "unit_nav_ext", "security_metadata", "corporate_actions")}
        sessions = {r["day"] for r in read("daily", "symbol", "sh000300")
                    if _is_valid_iso_date(r.get("day"))}
        for row in inventory_rows:
            if row.get("kind") != "etf":
                continue
            code = str(row["code"])
            symbol = ("sh" if code.startswith("5") else "sz") + code
            metadata = read("security_metadata", "code", code)
            meta = metadata[0] if len(metadata) == 1 else {}
            listing = meta.get("official_listing_date")
            valid_listing = _is_valid_iso_date(listing)
            expected = {d for d in sessions if valid_listing and d >= listing}
            daily = read("daily", "symbol", symbol)
            units = read("units", "code", code)
            nav = read("unit_nav_ext", "code", code)
            actions = read("corporate_actions", "code", code)

            def covered(rows: list[dict], *fields: str) -> bool:
                return (bool(expected) and len(rows) == len(expected)
                        and {r.get("day") for r in rows} == expected
                        and all(_positive(r.get(k)) for r in rows for k in fields))

            traded = {r["day"] for r in daily if _is_valid_iso_date(r.get("day"))}
            has_amount = covered(daily, "amount")
            # Empty event histories require a sourced, dated attestation of coverage.
            through = meta.get("actions_verified_through")
            verified = (bool(expected) and _is_valid_iso_date(through) and through >= max(expected)
                        and {"action_type", "ex_day", "cash_per_share", "split_ratio",
                             "source_url", "available_at"} <= columns["corporate_actions"]
                        and all(r.get("action_type") in ("dividend", "split")
                                and _is_valid_iso_date(r.get("ex_day")) and r["ex_day"] >= listing
                                and _positive(r.get("cash_per_share" if r["action_type"] == "dividend"
                                                    else "split_ratio"))
                                and _has_provenance(r) for r in actions))
            contracts[code] = {
                "has_ohlcv": covered(daily, "open", "high", "low", "close", "volume")
                    and all(r["low"] <= min(r["open"], r["close"])
                            <= max(r["open"], r["close"]) <= r["high"] for r in daily),
                "has_amount": has_amount,
                "has_shares": covered(units, "shares"),
                "has_unit_nav": covered(nav, "unit_nav"),
                "has_cum_nav": covered(nav, "cum_nav"),
                "has_dividends": verified,
                "has_splits": verified,
                "official_listing_date": listing,
                "first_bar_day": min(traded, default=None),
                "effective_sessions": len(expected & traded),
                "missing_sessions_after_listing": len(expected - traded),
                "avg_daily_turnover_yuan": statistics.fmean(r["amount"] for r in daily) if has_amount else None,
                "point_in_time_verified": verified and _has_provenance(meta, through)
                    and all(_has_provenance(r, r.get("day")) for rows in (daily, units, nav) for r in rows),
            }
    return contracts


def validate_q007_universe_coverage(
    available_codes: Sequence[str] | set[str] | frozenset[str],
    *,
    asset_contracts: Mapping[str, Mapping[str, object]] | None = None,
    require_short_and_rate_bond: bool = True,
    fail_closed: bool = True,
) -> dict[str, object]:
    """Validate whether all 5 core Q007 asset classes have contract-valid FORMAL candidates.

    Strict P1-01 enforcement:
    - ONLY codes in `Q007_FORMAL_CANDIDATE_POOL` can satisfy a bucket; backup codes outside
      the formal list (e.g. `561580`, `159934`, `511090`, `511220`) and sector/SOE proxies
      (`512800`, `515600`) are strictly rejected from formal readiness.
    - When `require_short_and_rate_bond=True`, `DEFENSE_BOND` requires at least one formal
      short-duration ballast (`511360`) AND at least one formal rate bond (`511010/511260/511520`).
    - When `asset_contracts` is provided, every present formal code MUST pass all 8-field +
      listing-date + liquidity + completeness + point-in-time contract checks.
    """
    code_set = {str(c).strip() for c in available_codes}
    all_formal_codes = {c for cs in Q007_FORMAL_CANDIDATE_POOL.values() for c in cs}
    rejected_non_formal = sorted(c for c in code_set if c not in all_formal_codes)

    present_buckets: dict[str, list[str]] = {}
    missing_buckets: list[str] = []
    contract_failed_codes: dict[str, list[str]] = {}
    bucket_reports: dict[str, dict[str, object]] = {}

    for bucket, spec in Q007_TARGET_UNIVERSE.items():
        required = bool(spec["required_for_full_q007"])
        formal_codes = Q007_FORMAL_CANDIDATE_POOL.get(bucket, ())
        secondary = tuple(spec.get("secondary_codes", ()))
        present_formal_raw = sorted(c for c in formal_codes if c in code_set)
        found_secondary = sorted(c for c in secondary if c in code_set)

        qualified_formal: list[str] = []
        bucket_contract_failures: dict[str, list[str]] = {}
        for c in present_formal_raw:
            if asset_contracts is not None:
                c_contract = asset_contracts.get(c)
                if not isinstance(c_contract, Mapping):
                    reasons = ["missing_contract_metadata"]
                else:
                    reasons = validate_asset_data_contract(c, c_contract)
                if reasons:
                    bucket_contract_failures[c] = reasons
                    contract_failed_codes[c] = reasons
                    continue
            qualified_formal.append(c)

        bucket_sub_errors: list[str] = []
        if bucket == "DEFENSE_BOND" and require_short_and_rate_bond and required:
            if not any(c in qualified_formal for c in Q007_BOND_SHORT_FORMAL):
                bucket_sub_errors.append("missing_formal_short_bond(511360)")
            if not any(c in qualified_formal for c in Q007_BOND_RATE_FORMAL):
                bucket_sub_errors.append("missing_formal_rate_bond(511010/511260/511520)")

        if not required:
            status = "EXTERNAL_OVERLAY_MODULE"
        elif qualified_formal and not bucket_sub_errors:
            status = "PRESENT"
            present_buckets[bucket] = qualified_formal
        elif present_formal_raw and bucket_contract_failures:
            status = "CONTRACT_INCOMPLETE"
            missing_buckets.append(bucket)
        else:
            status = "MISSING"
            missing_buckets.append(bucket)

        bucket_reports[bucket] = {
            "zh_name": spec["zh_name"],
            "role": spec["role"],
            "required_for_full_q007": required,
            "status": status,
            "formal_candidate_pool": list(formal_codes),
            "present_formal_codes_raw": present_formal_raw,
            "present_qualifying_codes": qualified_formal,
            "present_secondary_non_formal_codes": found_secondary,
            "contract_failures": bucket_contract_failures,
            "sub_role_errors": bucket_sub_errors,
            "required_candidate_tickers": spec["candidate_specs"],
        }

    # Code-only inventory remains useful but can never authorize a full run.
    ready = not missing_buckets and asset_contracts is not None and require_short_and_rate_bond is True
    report = {
        "ready_for_full_q007_backtest": ready,
        "formal_pool_only_enforced": True,
        "contract_validation_applied": asset_contracts is not None,
        "required_buckets": list(Q007_CORE_BUCKETS),
        "present_buckets": present_buckets,
        "missing_buckets": missing_buckets,
        "contract_failed_codes": contract_failed_codes,
        "rejected_non_formal_codes": rejected_non_formal,
        "collection_contract": Q007_COLLECTION_CONTRACT,
        "bucket_reports": bucket_reports,
    }
    if fail_closed and not ready:
        detail = f"缺少/未达标必填资产桶 {missing_buckets}"
        if asset_contracts is None:
            detail += "；未提供逐标的数据契约"
        if require_short_and_rate_bond is not True:
            detail += "；未启用短融及利率债双重检查"
        if contract_failed_codes:
            detail += f"；数据契约未通过标的 {sorted(contract_failed_codes.keys())}"
        raise MissingAssetClassError(
            f"Q007 全资产池校验未通过(fail-closed)：{detail}，拒绝执行完整跨资产回测"
        )
    return report


def q007_protocol_definition(input_hashes: Mapping[str, object] | None = None) -> dict[str, object]:
    """Return canonical, deterministic, parameter-locked Q007 v0/v1 pre-registration spec."""
    spec: dict[str, object] = {
        "protocol_id": "Q007_CROSS_ASSET_ROTATION",
        "protocol_version": 2,
        "registration_status": "pre_registered_locked_before_new_asset_collection",
        "design_principles": [
            "Occam's razor: max 4-5 core parameters, zero discretionary/policy/dip overlays in v0/v1",
            "Two-layer decoupling: Layer 1 Bucket Risk Budget + Layer 2 Low-Parameter Dual Momentum",
            "Max 1 holding per correlated risk-on bucket; pooled cash account for 100-RMB bond ETF lot granularity",
            "Strict formal-pool-only eligibility & 8-field data contract before any full Q007 backtest",
            "Total-return (split+dividend adjusted) series for signals; raw traded OHLCV for strict T+1 fills",
            "0%-interest cash in core backtest; cash management strictly external via tools/cash_management.py",
        ],
        "capital_and_account": {
            "account_mode": "pooled_portfolio_cash",
            "research_capital_yuan": Q007_RESEARCH_CAPITAL,
            "sensitivity_capital_levels_yuan": [50_000.0, 100_000.0, 200_000.0],
            "lot_size_shares": 100,
            "pooled_execution_cash_buffer_pct": Q007_POOLED_GAP_BUFFER_PCT,
            "why_pooled_200k": (
                "100元面值债券ETF(511010/511260/511360/511520)单手约1.1万-1.4万元，"
                "旧五策略每格1万元孤立账户无法买入1手；统一20万元现金池使单手粒度误差<=6.5%，"
                "并保留3%现金跳空缓冲避免满仓调仓时次日高开整单拒单；同步核验5万/10万/20万资金规模敏感性"
            ),
            "no_margin": True,
            "cash_interest_rate_in_core": 0.0,
        },
        "layer1_bucket_risk_budget": {
            "formal_candidate_pool": {k: list(v) for k, v in Q007_FORMAL_CANDIDATE_POOL.items()},
            "buckets": {
                "OFFENSE_TECH": {
                    "candidates": list(Q007_FORMAL_CANDIDATE_POOL["OFFENSE_TECH"]),
                    "max_holdings": 1,
                    "max_weight_pct": 35.0,
                },
                "CORE_BROAD": {
                    "candidates": list(Q007_FORMAL_CANDIDATE_POOL["CORE_BROAD"]),
                    "max_holdings": 1,
                    "max_weight_pct": 30.0,
                },
                "STYLE_DIVIDEND": {
                    "candidates": list(Q007_FORMAL_CANDIDATE_POOL["STYLE_DIVIDEND"]),
                    "max_holdings": 1,
                    "max_weight_pct": 30.0,
                },
                "CROSS_GOLD": {
                    "candidates": list(Q007_FORMAL_CANDIDATE_POOL["CROSS_GOLD"]),
                    "max_holdings": 1,
                    "max_weight_pct": 25.0,
                },
                "DEFENSE_BOND": {
                    "treasury_primary": ["511010", "511260"],
                    "policy_bank_bond_p1": ["511520"],
                    "short_bond_fallback": ["511360"],
                    "role": "residual_defensive_absorber",
                    "treasury_max_weight_pct": 60.0,
                    "treasury_trend_gate": "close_tr > MA40",
                    "fallback_when_treasury_below_ma40": "511360_or_cash",
                },
            },
            "combined_equity_risk_on_cap_pct": Q007_EQUITY_COMBINED_CAP_PCT,
            "combined_equity_buckets": ["OFFENSE_TECH", "CORE_BROAD"],
            "min_listing_sessions_before_eligible": Q007_MIN_LISTING_SESSIONS,
        },
        "layer2_rotation_variants": {
            "shared_signal_rules": {
                "rebalance_cadence": "week_last_trading_day",
                "calendar_fn": "paper_forward_strategies.is_week_last_session",
                "signal_price_basis": "total_return_split_and_dividend_backward_adjusted_using_data_le_T",
                "momentum_lookback_sessions": Q007_MOM_LOOKBACK,
                "trend_ma_sessions": Q007_MA_WINDOW,
                "eligibility_gate": "close_tr(T) > MA40(T) and mom_20d_tr(T) > 0",
                "intra_bucket_selection": "top_1_by_mom_20d_tr_tiebreak_code_asc",
                "rebalance_deadband_pct": Q007_REBALANCE_DEADBAND_PCT,
                "execution_timing": "T_close_plan_T_plus_1_open_strict_fill",
                "execution_order_priority": ["exits_and_trims_first", "entries_and_adds_second"],
            },
            "Q007_V0_BUCKET_DUAL_MOM": {
                "parameter_count": 4,
                "risk_on_bucket_target_pct": Q007_V0_BUCKET_BUDGET_PCT,
                "weighting": "equal_bucket_budget_subject_to_caps",
                "risk_on_sum_cap_pct": 100.0,
                "residual_to_defense_bond": True,
                "daily_stop_loss": None,
            },
            "Q007_V1_INVVOL_RISK_BUDGET": {
                "parameter_count": 5,
                "vol_lookback_sessions": Q007_VOL_WINDOW,
                "target_bucket_vol_annualized": Q007_V1_TARGET_BUCKET_VOL,
                "vol_clip_annualized": [Q007_V1_VOL_FLOOR, Q007_V1_VOL_CAP],
                "weighting": "min(bucket_cap, target_bucket_vol / clip(sigma_20d_ann))_rescaled_to_caps",
                "risk_on_sum_cap_pct": Q007_V1_RISK_ON_MAX_PCT,
                "min_structural_defense_pct": round(100.0 - Q007_V1_RISK_ON_MAX_PCT, 2),
                "residual_to_defense_bond": True,
                "daily_stop_loss": None,
            },
        },
        "execution": asdict(Q007_EXECUTION),
        "cash_management_interface_boundary": {
            "module_owner": "tools/cash_management.py",
            "decoupled_overlay_only": True,
            "core_strategy_baseline_cash_rate": 0.0,
            "exported_daily_ledger_schema": [
                "day",
                "equity",
                "cash",
                "same_day_buy_cash_used",
                "same_day_sell_proceeds",
                "split_cash_in_lieu",
                "reserved_buy_cash",
                "investable_overnight_cash",
                "investable_free_cash_ex_t1_reserve",
                "is_fully_flat",
                "account_mode",
            ],
            "notes": (
                "Q007防守债券桶(短融/国债/政金债ETF)属于含久期/净值波动的策略大类配置；"
                "闲置现金由外挂现金管理模块独立测算：investable_overnight_cash=当日收盘现金(供1天逆回购，无重复扣减)，"
                "investable_free_cash_ex_t1_reserve=max(0, 收盘现金-T+1预留买入现金)(供因果T+0货基模型)。"
            ),
        },
        "data_collection_schema": {
            "collection_contract": Q007_COLLECTION_CONTRACT,
            "tables": {
                "daily": "PRIMARY KEY(symbol, day) — raw traded OHLCV + amount (open, high, low, close, volume, amount)",
                "units": "PRIMARY KEY(code, day) — exchange-reported daily ETF shares outstanding",
                "unit_nav_ext": "PRIMARY KEY(code, day) — official unit_nav, cum_nav, iopv_ref, source (mandatory for all formal Q007 ETFs)",
                "corporate_actions": "PRIMARY KEY(code, action_type, ex_day) — record_day, ex_day, pay_day, cash_per_share, split_ratio, source_url",
                "security_metadata": "PRIMARY KEY(code) — official_listing_date, exchange, index_name, source_url",
            },
            "liquidity_and_quality_gates": {
                "min_avg_daily_turnover_yuan": 50_000_000.0,
                "max_missing_session_ratio": 0.0,
                "dividend_and_split_verification": "cross_verify_cum_nav_vs_raw_close_and_exchange_announcements",
                "formal_pool_only": True,
                "fail_closed_on_missing_bucket_or_contract": True,
            },
        },
        "validation_protocol": {
            "validation_stage_taxonomy": dict(Q007_VALIDATION_STAGES),
            "mandatory_benchmarks": [
                "Q003_NAIVE_MA40_CAP",
                "Q005_MOMENTUM_ROTATION",
                "Q006_COMBINED_V1_REF",
                "H00300",
                "EW_5BUCKET_MONTHLY",
                "STATIC_60_40_QUARTERLY",
                "STATIC_INVVOL_RISK_PARITY_MONTHLY",
            ],
            "windows": {
                "historical_cross_cycle_research_and_rolling_validation": "2022-01-01..2025-12-25（历史跨周期研究与滚动验证，非独立样本外）",
                "known_stress_regime_diagnostic_2026": "2025-12-26..2026-12-25（242日，已知压力行情诊断，含2026-2H 122日与四段独立起点）",
                "true_independent_out_of_sample": "2026-12-26之后尚未观察的新增历史区间（真正独立样本外验证）",
                "paper_forward_validation": "正式冻结协议与全量数据契约后的实时纸面前瞻验证",
                "four_independent_start_periods": [p[0] for p in INDEPENDENT_PERIODS],
                "annual_rolling_folds": ["2022", "2023", "2024", "2025", "2026"],
            },
            "ablations": [
                "AB1_no_bond_ballast (replace DEFENSE_BOND with 0% cash)",
                "AB2_no_dividend_bucket (drop STYLE_DIVIDEND)",
                "AB3_no_gold_bucket (drop CROSS_GOLD)",
                "AB4_no_trend_filter (static inverse-vol risk parity)",
                "AB5_no_vol_sizing (Q007_V0 vs Q007_V1)",
                "AB6_rebalance_cadence (weekly vs bi-weekly vs monthly)",
                "AB7_cash_management_overlay (external tools/cash_management.py)",
            ],
            "acceptance_gates_before_shadow_forward": {
                "max_drawdown_5y_limit_pct": -15.0,
                "max_drawdown_2026_2h_limit_pct": -10.0,
                "avg_cross_bucket_corr_limit": 0.35,
                "must_beat_or_match_static_risk_parity_on_calmar_in_2022_2025_historical": True,
                "zero_lookahead_and_split_dividend_conservation_tests_pass": True,
            },
        },
    }
    if input_hashes is not None:
        spec["input_hashes"] = input_hashes
    return {
        "protocol_sha256": canonical_digest(spec),
        "spec": spec,
    }


def inventory_history_db(
    history_db: Path,
    *,
    h00300_path: Path | None = None,
    root: Path = ROOT,
    base: date = FULL_YEAR_BASE,
    end: date = FULL_YEAR_END,
) -> dict[str, object]:
    """Inventory every symbol in `history.sqlite` strictly read-only with split reconciliation."""
    warmup, active = pfr._window(end, base)
    base_day = warmup[-1]
    sessions_283 = warmup + active
    idx_h2_inc = active.index(H2_INCLUSIVE_START)
    h1_days = active[:idx_h2_inc]
    h2_inc_days = active[idx_h2_inc:]
    h2_exc_days = active[idx_h2_inc + 1:]

    monitor_groups, code_to_group, unit_samples = _load_monitor_groups(root)

    with closing(_open_readonly_db(history_db)) as db:
        all_bench_days = [
            r[0] for r in db.execute("SELECT day FROM daily WHERE symbol='sh000300' ORDER BY day")
        ]
        symbols = [r[0] for r in db.execute("SELECT DISTINCT symbol FROM daily ORDER BY symbol")]
        tables = [
            r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        ]

        inventory_rows: list[dict[str, object]] = []
        adj_closes_283: dict[str, dict[str, float]] = {}
        adj_bars_283_by_code: dict[str, dict[str, OhlcvBar]] = {}
        splits_283_all: list[dict[str, object]] = []
        splits_5y_all: list[dict[str, object]] = []
        daily_rets_full: dict[str, list[float]] = {}
        daily_rets_2h_inc: dict[str, list[float]] = {}

        for sym in symbols:
            is_idx = sym in INDEX_SYMBOLS
            code = sym[2:]
            rows_all = db.execute(
                """SELECT d.day, d.open, d.high, d.low, d.close, d.volume, u.shares
                   FROM daily d LEFT JOIN units u ON u.code=? AND u.day=d.day
                   WHERE d.symbol=? ORDER BY d.day""",
                (code, sym),
            ).fetchall()
            units_stats = db.execute(
                "SELECT COUNT(*), MIN(day), MAX(day) FROM units WHERE code=?", (code,)
            ).fetchone()
            nav_map: dict[str, float] = {}
            if "unit_nav" in tables:
                nav_map = {
                    str(d): float(v)
                    for d, v in db.execute("SELECT day, nav FROM unit_nav WHERE code=?", (code,))
                    if v is not None and v > 0
                }

            bar_map_all = {
                str(r[0]): OhlcvBar(code, str(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]),
                                    shares=(float(r[6]) if r[6] is not None else None))
                for r in rows_all
            }
            first_day = rows_all[0][0]
            last_day = rows_all[-1][0]
            missing_5y_after_list = [d for d in all_bench_days if d >= first_day and d not in bar_map_all]

            # Full-history split check
            bars_all = [bar_map_all[str(r[0])] for r in rows_all]
            _, ev_5y = _reconcile_symbol_bars(code, bars_all, is_index=is_idx, unit_nav=nav_map)
            for ev in ev_5y:
                splits_5y_all.append({
                    "symbol": sym, "code": code, "ex_day": ev.price_day,
                    "shares_jump_day": ev.shares_jump_day, "factor": ev.factor, "source": ev.source,
                })

            # 283-day window check
            miss_283 = [d for d in sessions_283 if d not in bar_map_all]
            bars_283 = [bar_map_all[d] for d in sessions_283 if d in bar_map_all]
            zero_vol_283 = [
                b.timestamp for b in bars_283
                if b.volume is None or not math.isfinite(b.volume) or b.volume <= 0
            ]
            miss_units_283 = 0 if is_idx else sum(1 for b in bars_283 if b.shares is None)
            ohlc_errs_283 = sum(1 for b in bars_283 if pf._validate_bar_ohlc(b) is not None)
            adj_283, ev_283 = _reconcile_symbol_bars(code, bars_283, is_index=is_idx, unit_nav=nav_map)
            for ev in ev_283:
                splits_283_all.append({
                    "symbol": sym, "code": code, "ex_day": ev.price_day,
                    "shares_jump_day": ev.shares_jump_day, "factor": ev.factor, "source": ev.source,
                })

            cmap = {b.timestamp: b.close for b in adj_283}
            adj_closes_283[sym] = cmap
            if not is_idx:
                adj_bars_283_by_code[code] = {b.timestamp: b for b in adj_283}

            complete_283 = (
                len(miss_283) == 0 and len(zero_vol_283) == 0 and ohlc_errs_283 == 0
                and (is_idx or miss_units_283 == 0)
            )
            group_name = (
                "INDEX"
                if is_idx
                else code_to_group.get(code, str(unit_samples.get(code, {}).get("index", "UNGROUPED")))
            )

            row: dict[str, object] = {
                "symbol": sym,
                "code": code,
                "kind": "index" if is_idx else "etf",
                "monitor_group": group_name,
                "q007_bucket_tag": _symbol_bucket_tag(sym, group_name),
                "first_day": first_day,
                "last_day": last_day,
                "total_daily_rows": len(rows_all),
                "total_units_rows": int(units_stats[0]) if units_stats else 0,
                "total_unit_nav_rows": len(nav_map),
                "missing_5y_after_listing": len(missing_5y_after_list),
                "window_283_rows": len(bars_283),
                "missing_283_count": len(miss_283),
                "zero_vol_283_count": len(zero_vol_283),
                "missing_units_283_count": miss_units_283,
                "ohlc_error_283_count": ohlc_errs_283,
                "complete_283": complete_283,
                "splits_283_count": len(ev_283),
                "splits_5y_count": len(ev_5y),
            }

            if complete_283:
                rets_f = _daily_returns(cmap, base_day, active)
                rets_h2 = _daily_returns(cmap, active[idx_h2_inc - 1], h2_inc_days)
                daily_rets_full[sym] = rets_f
                daily_rets_2h_inc[sym] = rets_h2

                curve_full = [cmap[d] for d in [base_day, *active]]
                curve_h1 = [cmap[d] for d in [base_day, *h1_days]]
                curve_h2_inc = [cmap[d] for d in [active[idx_h2_inc - 1], *h2_inc_days]]
                curve_h2_exc = [cmap[d] for d in [H2_INCLUSIVE_START, *h2_exc_days]]

                std_f = statistics.stdev(rets_f)
                std_h2 = statistics.stdev(rets_h2)
                avg_turn_yi = (
                    sum(b.volume * b.close for b in adj_283[len(warmup):]) / len(active) / 1e8
                    if not is_idx else None
                )
                row.update({
                    "ret_full_pct": round((curve_full[-1] / curve_full[0] - 1.0) * 100.0, 4),
                    "ret_1h_pct": round((curve_h1[-1] / curve_h1[0] - 1.0) * 100.0, 4),
                    "ret_2h_inc_pct": round((curve_h2_inc[-1] / curve_h2_inc[0] - 1.0) * 100.0, 4),
                    "ret_2h_exc_pct": round((curve_h2_exc[-1] / curve_h2_exc[0] - 1.0) * 100.0, 4),
                    "ret_p1_pct": round((cmap["2026-03-31"] / cmap["2025-12-25"] - 1.0) * 100.0, 4),
                    "ret_p2_pct": round((cmap["2026-07-01"] / cmap["2026-03-31"] - 1.0) * 100.0, 4),
                    "ret_p3_pct": round((cmap["2026-09-23"] / cmap["2026-07-01"] - 1.0) * 100.0, 4),
                    "ret_p4_pct": round((cmap["2026-12-25"] / cmap["2026-09-23"] - 1.0) * 100.0, 4),
                    "vol_full_ann_pct": round(std_f * math.sqrt(252) * 100.0, 4),
                    "vol_2h_ann_pct": round(std_h2 * math.sqrt(252) * 100.0, 4),
                    "mdd_full_pct": round(board.compute_portfolio_max_drawdown_pct(curve_full), 4),
                    "mdd_1h_pct": round(board.compute_portfolio_max_drawdown_pct(curve_h1), 4),
                    "mdd_2h_pct": round(board.compute_portfolio_max_drawdown_pct(curve_h2_inc), 4),
                    "sharpe_full_rf0": round(statistics.mean(rets_f) / std_f * math.sqrt(252), 4) if std_f > 0 else None,
                    "avg_daily_turnover_yi": round(avg_turn_yi, 4) if avg_turn_yi is not None else None,
                })
            inventory_rows.append(row)

    # Enrich each row with correlation to Tech4, 510300, and 518880
    for row in inventory_rows:
        sym = str(row["symbol"])
        if sym not in daily_rets_full:
            continue
        t_peers = [t for t in TECH4_SYMBOLS if t != sym and t in daily_rets_full]
        row["avg_corr_tech4_full"] = round(
            sum(pearson_corr(daily_rets_full[sym], daily_rets_full[t]) for t in t_peers) / len(t_peers), 4
        ) if t_peers else None
        row["avg_corr_tech4_2h"] = round(
            sum(pearson_corr(daily_rets_2h_inc[sym], daily_rets_2h_inc[t]) for t in t_peers) / len(t_peers), 4
        ) if t_peers else None
        row["corr_510300_full"] = round(
            pearson_corr(daily_rets_full[sym], daily_rets_full["sh510300"]), 4
        ) if "sh510300" in daily_rets_full else None
        row["corr_518880_full"] = round(
            pearson_corr(daily_rets_full[sym], daily_rets_full["sh518880"]), 4
        ) if "sh518880" in daily_rets_full else None

    h00300_stats = None
    if h00300_path is not None and h00300_path.is_file():
        tr = benchmark.read_cache(h00300_path)
        if all(d in tr for d in [base_day, *active]):
            tr_rets = _daily_returns(tr, base_day, active)
            tr_h2_rets = _daily_returns(tr, active[idx_h2_inc - 1], h2_inc_days)
            tr_curve = [tr[d] for d in [base_day, *active]]
            tr_h2_curve = [tr[d] for d in [active[idx_h2_inc - 1], *h2_inc_days]]
            h00300_stats = {
                "code": "H00300",
                "ret_full_pct": round((tr_curve[-1] / tr_curve[0] - 1.0) * 100.0, 4),
                "ret_1h_pct": round((tr[h1_days[-1]] / tr[base_day] - 1.0) * 100.0, 4),
                "ret_2h_inc_pct": round((tr_h2_curve[-1] / tr_h2_curve[0] - 1.0) * 100.0, 4),
                "ret_2h_exc_pct": round((tr[active[-1]] / tr[H2_INCLUSIVE_START] - 1.0) * 100.0, 4),
                "mdd_full_pct": round(board.compute_portfolio_max_drawdown_pct(tr_curve), 4),
                "mdd_2h_pct": round(board.compute_portfolio_max_drawdown_pct(tr_h2_curve), 4),
                "vol_full_ann_pct": round(statistics.stdev(tr_rets) * math.sqrt(252) * 100.0, 4),
                "vol_2h_ann_pct": round(statistics.stdev(tr_h2_rets) * math.sqrt(252) * 100.0, 4),
                "sharpe_full_rf0": round(statistics.mean(tr_rets) / statistics.stdev(tr_rets) * math.sqrt(252), 4),
            }

    dividend_gap_flags = detect_unadjusted_dividend_gaps(adj_bars_283_by_code, monitor_groups, sessions_283)

    return {
        "window": {
            "warmup_start": warmup[0],
            "warmup_end_base_day": base_day,
            "warmup_sessions": len(warmup),
            "active_start": active[0],
            "active_end": active[-1],
            "active_sessions": len(active),
            "total_window_sessions": len(sessions_283),
            "h1_sessions": len(h1_days),
            "h2_inc_start": h2_inc_days[0],
            "h2_inc_sessions": len(h2_inc_days),
            "h2_exc_start": h2_exc_days[0],
            "h2_exc_sessions": len(h2_exc_days),
        },
        "counts": {
            "total_symbols": len(inventory_rows),
            "indices": sum(1 for r in inventory_rows if r["kind"] == "index"),
            "etfs": sum(1 for r in inventory_rows if r["kind"] == "etf"),
            "complete_283_count": sum(1 for r in inventory_rows if r["complete_283"]),
            "splits_in_283_window": len(splits_283_all),
            "splits_in_5y_archive": len(splits_5y_all),
        },
        "tables": tables,
        "h00300_benchmark": h00300_stats,
        "splits_283": splits_283_all,
        "splits_5y": splits_5y_all,
        "unadjusted_dividend_gap_flags": dividend_gap_flags,
        "symbols": inventory_rows,
        "_adj_closes_283": adj_closes_283,
        "_sessions": {"warmup": warmup, "active": active, "h1": h1_days, "h2_inc": h2_inc_days, "h2_exc": h2_exc_days},
    }


def compute_regime_dispersion(
    adj_closes_by_sym: Mapping[str, Mapping[str, float]],
    etf_symbols: Sequence[str],
    regimes: Sequence[tuple[str, str, str]],
) -> list[dict[str, object]]:
    """Compute cross-sectional return dispersion across ETF universe for each regime window."""
    results: list[dict[str, object]] = []
    for label, b_day, e_day in regimes:
        scored = sorted(
            ((adj_closes_by_sym[s][e_day] / adj_closes_by_sym[s][b_day] - 1.0) * 100.0, s)
            for s in etf_symbols
            if b_day in adj_closes_by_sym[s] and e_day in adj_closes_by_sym[s]
        )
        if not scored:
            continue
        vals = [v for v, _ in scored]
        n = len(vals)
        pos_cnt = sum(1 for v in vals if v > 0.0)
        q25 = vals[n // 4]
        med = statistics.median(vals)
        q75 = vals[(3 * n) // 4]
        results.append({
            "regime": label,
            "base_day": b_day,
            "end_day": e_day,
            "etf_count": n,
            "positive_count": pos_cnt,
            "positive_ratio_pct": round(pos_cnt / n * 100.0, 2),
            "min_pct": round(vals[0], 3),
            "q25_pct": round(q25, 3),
            "median_pct": round(med, 3),
            "q75_pct": round(q75, 3),
            "max_pct": round(vals[-1], 3),
            "iqr_pct": round(q75 - q25, 3),
            "cross_sectional_std_pct": round(statistics.stdev(vals), 3) if n > 1 else 0.0,
            "top3": [{"symbol": s, "return_pct": round(v, 3)} for v, s in reversed(scored[-3:])],
            "bottom3": [{"symbol": s, "return_pct": round(v, 3)} for v, s in scored[:3]],
        })
    return results


def compute_multiyear_stability(
    history_db: Path,
    codes: Sequence[str] = (
        "512480", "515980", "562500", "510300", "510050", "510500",
        "512100", "512800", "515220", "515600", "518880", "513500", "513100",
    ),
) -> dict[str, object]:
    """Compare 2022-2025 historical cross-cycle research vs 2026 known-stress diagnostic."""
    adj_map: dict[str, dict[str, float]] = {}
    with closing(_open_readonly_db(history_db)) as db:
        has_nav = bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='unit_nav'").fetchone())
        for c in codes:
            sym = ("sh" if c.startswith("5") else "sz") + c
            rows = db.execute(
                """SELECT d.day, d.open, d.high, d.low, d.close, d.volume, u.shares
                   FROM daily d LEFT JOIN units u ON u.code=? AND u.day=d.day
                   WHERE d.symbol=? ORDER BY d.day""",
                (c, sym),
            ).fetchall()
            nav = (
                {str(d): float(v) for d, v in db.execute("SELECT day, nav FROM unit_nav WHERE code=?", (c,)) if v and v > 0}
                if has_nav else {}
            )
            bars = [
                OhlcvBar(c, str(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]),
                         shares=(float(r[6]) if r[6] is not None else None))
                for r in rows
            ]
            adj, _ = _reconcile_symbol_bars(c, bars, is_index=False, unit_nav=nav, verify_replay_splits=False)
            adj_map[sym] = {b.timestamp: b.close for b in adj}

    common_days = sorted(set.intersection(*(set(m.keys()) for m in adj_map.values())))
    tech3 = ("sh512480", "sh515980", "sh562500")
    periods = (
        ("historical_2022_2025", "2022-01-01", "2025-12-25", Q007_VALIDATION_STAGES["2022_2025"]),
        ("stress_diagnostic_2026_full", "2025-12-26", "2026-12-25", Q007_VALIDATION_STAGES["2026"]),
        ("stress_diagnostic_2026_h2", "2026-07-01", "2026-12-25", Q007_VALIDATION_STAGES["2026"]),
    )
    summary: dict[str, object] = {
        "common_days": len(common_days),
        "common_start": common_days[0] if common_days else None,
        "common_end": common_days[-1] if common_days else None,
        "validation_stage_taxonomy": dict(Q007_VALIDATION_STAGES),
        "windows": {},
        "calendar_year_returns_pct": {},
    }
    for pname, lo, hi, stage_label in periods:
        idxs = [i for i in range(1, len(common_days)) if lo <= common_days[i] <= hi]
        rets = {
            s: [adj_map[s][common_days[i]] / adj_map[s][common_days[i - 1]] - 1.0 for i in idxs]
            for s in adj_map
        }
        t3_pairs = [pearson_corr(rets[tech3[i]], rets[tech3[j]]) for i in range(3) for j in range(i + 1, 3)]
        per_sym: dict[str, dict[str, float]] = {}
        for s in sorted(adj_map):
            peers = [t for t in tech3 if t != s]
            cum = (adj_map[s][common_days[idxs[-1]]] / adj_map[s][common_days[idxs[0] - 1]] - 1.0) * 100.0
            vol = statistics.stdev(rets[s]) * math.sqrt(252) * 100.0
            per_sym[s] = {
                "cum_return_pct": round(cum, 3),
                "vol_ann_pct": round(vol, 3),
                "avg_corr_tech3": round(sum(pearson_corr(rets[s], rets[t]) for t in peers) / len(peers), 4),
                "corr_510300": round(pearson_corr(rets[s], rets["sh510300"]), 4),
                "corr_518880": round(pearson_corr(rets[s], rets["sh518880"]), 4),
            }
        summary["windows"][pname] = {
            "validation_stage": stage_label,
            "return_days": len(idxs),
            "tech3_avg_pairwise_corr": round(sum(t3_pairs) / len(t3_pairs), 4),
            "symbols": per_sym,
        }

    for s in sorted(adj_map):
        by_year: dict[str, list[str]] = {}
        for d in common_days:
            by_year.setdefault(d[:4], []).append(d)
        y_map: dict[str, float] = {}
        for yr in ("2022", "2023", "2024", "2025", "2026"):
            prev_yr = str(int(yr) - 1)
            if prev_yr in by_year and yr in by_year:
                r = (adj_map[s][by_year[yr][-1]] / adj_map[s][by_year[prev_yr][-1]] - 1.0) * 100.0
                y_map[yr] = round(r, 2)
        summary["calendar_year_returns_pct"][s] = y_map

    return summary


# ---------------------------------------------------------------------------
# Partial-Pool Feasibility Diagnostic Engine (strictly zero-lookahead, T+1 open)
# ---------------------------------------------------------------------------

PARTIAL_BUCKETS: dict[str, tuple[str, ...]] = {
    "OFFENSE_TECH": ("512480", "515980", "562500", "588170"),
    "CORE_BROAD": ("510300", "510500", "512100", "159338"),
    "CROSS_GOLD": ("518880",),
}

PARTIAL_BUCKET_CAPS: dict[str, float] = {
    "OFFENSE_TECH": 0.35,
    "CORE_BROAD": 0.30,
    "CROSS_GOLD": 0.25,
}


@dataclass(frozen=True)
class _LoadedAsset:
    code: str
    meta: SecurityMeta
    raw_by_day: dict[str, OhlcvBar]
    splits_by_ex_day: dict[str, float]  # ex_day -> factor
    ordered_days: tuple[str, ...]


def _load_partial_assets(history_db: Path, codes: Sequence[str]) -> dict[str, _LoadedAsset]:
    assets: dict[str, _LoadedAsset] = {}
    with closing(_open_readonly_db(history_db)) as db:
        has_nav = bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='unit_nav'").fetchone())
        for code in codes:
            meta = classify_security(code)
            rows = db.execute(
                """SELECT d.day, d.open, d.high, d.low, d.close, d.volume, u.shares
                   FROM daily d LEFT JOIN units u ON u.code=? AND u.day=d.day
                   WHERE d.symbol=? ORDER BY d.day""",
                (code, meta.symbol),
            ).fetchall()
            nav = (
                {str(d): float(v) for d, v in db.execute("SELECT day, nav FROM unit_nav WHERE code=?", (code,)) if v and v > 0}
                if has_nav else {}
            )
            bars = [
                OhlcvBar(code, str(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]),
                         shares=(float(r[6]) if r[6] is not None else None))
                for r in rows
            ]
            _, events = _reconcile_symbol_bars(code, bars, is_index=False, unit_nav=nav)
            splits_map = {e.price_day: float(e.factor) for e in events}
            assets[code] = _LoadedAsset(
                code=code,
                meta=meta,
                raw_by_day={b.timestamp: b for b in bars},
                splits_by_ex_day=splits_map,
                ordered_days=tuple(b.timestamp for b in bars),
            )
    return assets


def _causal_adjusted_closes(asset: _LoadedAsset, as_of_day: str, max_bars: int = 80) -> list[float]:
    """Return split-adjusted close history <= as_of_day using ONLY splits <= as_of_day (zero lookahead)."""
    hist = [asset.raw_by_day[d] for d in asset.ordered_days if d <= as_of_day]
    if not hist:
        return []
    tail = hist[-max_bars:]
    closes = [b.close for b in tail]
    for i in range(len(tail) - 1, 0, -1):
        factor = asset.splits_by_ex_day.get(tail[i].timestamp)
        if factor is not None and factor > 0:
            for j in range(i):
                closes[j] /= factor
    return closes


def _listing_sessions_up_to(asset: _LoadedAsset, as_of_day: str) -> int:
    # Fast count of trading sessions <= as_of_day
    cnt = 0
    for d in asset.ordered_days:
        if d <= as_of_day:
            cnt += 1
        else:
            break
    return cnt


def _compute_signal_metrics(closes: Sequence[float]) -> dict[str, float] | None:
    if len(closes) < Q007_MA_WINDOW:
        return None
    c_now = closes[-1]
    ma40 = sum(closes[-Q007_MA_WINDOW:]) / Q007_MA_WINDOW
    c_prev20 = closes[-1 - Q007_MOM_LOOKBACK]
    mom20 = c_now / c_prev20 - 1.0
    rets20 = [closes[i] / closes[i - 1] - 1.0 for i in range(len(closes) - Q007_VOL_WINDOW, len(closes))]
    vol20 = statistics.stdev(rets20) * math.sqrt(252) if len(rets20) > 1 else Q007_V1_VOL_FLOOR
    return {"close": c_now, "ma40": ma40, "mom20": mom20, "vol20_ann": vol20}


def compute_q007_target_weights(
    variant: str,
    assets: Mapping[str, _LoadedAsset],
    buckets: Mapping[str, Sequence[str]],
    as_of_day: str,
) -> dict[str, float]:
    """Compute pre-registered Q007 target weights at T close using ONLY data <= as_of_day."""
    if variant not in {"Q007_V0_PARTIAL", "Q007_V1_PARTIAL", "STATIC_EW_PARTIAL", "STATIC_RP_PARTIAL", "TECH_ONLY_EW_REF"}:
        raise ValueError(f"未知方案: {variant}")

    if variant == "TECH_ONLY_EW_REF":
        elig = [c for c in buckets["OFFENSE_TECH"] if _listing_sessions_up_to(assets[c], as_of_day) >= Q007_MIN_LISTING_SESSIONS]
        if not elig:
            return {}
        w = 1.0 / len(elig)
        return {c: w for c in elig}

    if variant in {"STATIC_EW_PARTIAL", "STATIC_RP_PARTIAL"}:
        # Fixed 1 representative per present bucket (longest history: 512480, 510300, 518880)
        reps = [buckets["OFFENSE_TECH"][0], buckets["CORE_BROAD"][0], buckets["CROSS_GOLD"][0]]
        if variant == "STATIC_EW_PARTIAL":
            w = 1.0 / len(reps)
            return {c: w for c in reps}
        inv_vols: dict[str, float] = {}
        for c in reps:
            closes = _causal_adjusted_closes(assets[c], as_of_day, max_bars=60)
            m = _compute_signal_metrics(closes)
            v = min(Q007_V1_VOL_CAP, max(Q007_V1_VOL_FLOOR, m["vol20_ann"])) if m else 0.20
            inv_vols[c] = 1.0 / v
        tot = sum(inv_vols.values())
        return {c: inv_vols[c] / tot for c in reps}

    # Q007_V0_PARTIAL or Q007_V1_PARTIAL: Dual-momentum bucket selection
    selected: dict[str, tuple[str, dict[str, float]]] = {}
    for bucket, codes in buckets.items():
        cands: list[tuple[float, str, dict[str, float]]] = []
        for c in codes:
            if _listing_sessions_up_to(assets[c], as_of_day) < Q007_MIN_LISTING_SESSIONS:
                continue
            closes = _causal_adjusted_closes(assets[c], as_of_day, max_bars=60)
            m = _compute_signal_metrics(closes)
            if m is None:
                continue
            if m["close"] > m["ma40"] and m["mom20"] > 0.0:
                cands.append((m["mom20"], c, m))
        if cands:
            cands.sort(key=lambda x: (-x[0], x[1]))
            _, best_code, best_metrics = cands[0]
            selected[bucket] = (best_code, best_metrics)

    weights_by_bucket: dict[str, float] = {}
    for bucket, (code, m) in selected.items():
        cap = PARTIAL_BUCKET_CAPS[bucket]
        if variant == "Q007_V0_PARTIAL":
            w = min(cap, Q007_V0_BUCKET_BUDGET_PCT / 100.0)
        else:
            vol_clipped = min(Q007_V1_VOL_CAP, max(Q007_V1_VOL_FLOOR, m["vol20_ann"]))
            w = min(cap, Q007_V1_TARGET_BUCKET_VOL / vol_clipped)
        weights_by_bucket[bucket] = w

    # Enforce combined equity cap (OFFENSE_TECH + CORE_BROAD <= 55%)
    eq_sum = weights_by_bucket.get("OFFENSE_TECH", 0.0) + weights_by_bucket.get("CORE_BROAD", 0.0)
    eq_cap = Q007_EQUITY_COMBINED_CAP_PCT / 100.0
    if eq_sum > eq_cap and eq_sum > 0:
        scale = eq_cap / eq_sum
        for b in ("OFFENSE_TECH", "CORE_BROAD"):
            if b in weights_by_bucket:
                weights_by_bucket[b] *= scale

    # Enforce v1 risk-on sum cap (<= 85%)
    max_risk_on = (Q007_V1_RISK_ON_MAX_PCT / 100.0) if variant == "Q007_V1_PARTIAL" else 1.0
    tot_w = sum(weights_by_bucket.values())
    if tot_w > max_risk_on and tot_w > 0:
        scale = max_risk_on / tot_w
        for b in list(weights_by_bucket):
            weights_by_bucket[b] *= scale

    return {selected[b][0]: round(w, 6) for b, w in weights_by_bucket.items() if w > 0}


def _is_week_last_session_for_window(day_str: str, next_day_str: str | None) -> bool:
    """Use `is_week_last_session` when covered by official calendar; fallback to observed session sequence."""
    try:
        return is_week_last_session(day_str)
    except Exception:
        if next_day_str is None:
            return True
        return date.fromisoformat(next_day_str).isocalendar()[:2] != date.fromisoformat(day_str).isocalendar()[:2]


def _is_month_last_session(sessions: Sequence[str], idx: int) -> bool:
    if idx >= len(sessions) - 1:
        return True
    return sessions[idx][:7] != sessions[idx + 1][:7]


def _apply_split_to_position_and_orders(
    code: str,
    factor: float,
    shares_by_code: dict[str, int],
    last_close_by_code: dict[str, float],
    pending_orders: Sequence[Mapping[str, object]],
    *,
    meta: SecurityMeta,
    exec_cfg: ExecutionConfig,
) -> tuple[float, list[dict[str, object]]]:
    """Apply corporate split/consolidation factor to reference price, holdings, AND ALL pending orders.

    Fixes P0-02: order scaling runs INDEPENDENTLY of whether `shares_by_code[code] > 0`, safely covering:
    1. Flat first-buy on split day (scales buy shares to post-split 100-share lots without cash breach);
    2. Add-on buy on split day (scales existing holdings + add-on order independently);
    3. Full sell on split day (liquidates 100% of post-split holdings including odd lots);
    4. Reverse split / consolidation (`factor < 1`: fractional holdings -> cash-in-lieu; buys truncated
       down to 100-share lots and dropped if < 100, never forced up to 100);
    5. Partial trim & odd lots (integer 100-share lots bounded by held shares).
    """
    if factor <= 0 or not math.isfinite(factor):
        raise ValueError(f"{code} 非法折算因子: {factor}")

    if code in last_close_by_code:
        last_close_by_code[code] = round(last_close_by_code[code] / factor, 6)
    post_ref_p = last_close_by_code.get(code)

    cash_in_lieu = 0.0
    if shares_by_code.get(code, 0) > 0:
        exact_new = shares_by_code[code] * factor
        int_new = int(math.floor(exact_new + 1e-9))
        frac = exact_new - int_new
        if frac > 1e-6 and post_ref_p is not None and post_ref_p > 0:
            cash_in_lieu = round(frac * post_ref_p, 6)
        shares_by_code[code] = int_new

    updated_orders: list[dict[str, object]] = []
    for raw_od in pending_orders:
        od = dict(raw_od)
        if str(od["code"]) != code:
            updated_orders.append(od)
            continue

        side = str(od["side"])
        old_qty = int(od["shares"])
        if side == "buy":
            # Truncate down to integer 100-share lots so post-split notional never breaches pre-split budget.
            new_qty = int(math.floor(old_qty * factor / 100.0 + 1e-9)) * 100
            budget_yuan = od.get("budget_yuan")
            if budget_yuan is not None and post_ref_p is not None and post_ref_p > 0:
                max_afford = opening_buy_shares(float(budget_yuan), post_ref_p, meta, exec_cfg)
                new_qty = min(new_qty, max_afford)
            if new_qty >= 100:
                od["shares"] = new_qty
                if post_ref_p is not None and post_ref_p > 0:
                    est_p = round_tick(post_ref_p + (10 ** (-meta.decimals) if exec_cfg.strict else 0.0), meta.decimals)
                    od["est_cost"] = new_qty * est_p + calc_trade_fee(new_qty * est_p, "buy", meta.kind, exec_cfg)
                updated_orders.append(od)
            # If reverse split reduces buy below 1 lot (<100 shares), drop cleanly rather than forcing 100 shares.
        else:
            cur_held = shares_by_code.get(code, 0)
            if bool(od.get("full_exit", False)):
                # Full exit sells 100% of post-split holdings, including any odd lots left by consolidation.
                if cur_held > 0:
                    od["shares"] = cur_held
                    updated_orders.append(od)
            else:
                scaled_lots = int(math.floor(old_qty * factor / 100.0 + 1e-9)) * 100
                new_qty = min(cur_held, scaled_lots)
                if new_qty >= 100:
                    od["shares"] = new_qty
                    updated_orders.append(od)
                elif 0 < cur_held < 100 and old_qty * factor >= cur_held - 1e-6:
                    # Only liquidate sub-100 residual odd lot if intended trim covers the entire odd lot.
                    od["shares"] = cur_held
                    updated_orders.append(od)

    return cash_in_lieu, updated_orders


def simulate_partial_pool_variant(
    variant: str,
    assets: Mapping[str, _LoadedAsset],
    buckets: Mapping[str, Sequence[str]],
    base_day: str,
    active_days: Sequence[str],
    *,
    initial_cash: float = Q007_RESEARCH_CAPITAL,
    exec_cfg: ExecutionConfig = Q007_EXECUTION,
) -> dict[str, object]:
    """Run strict zero-lookahead T+1 open simulation on pooled cash account (0% cash interest)."""
    all_codes = sorted({c for cs in buckets.values() for c in cs})
    cash = float(initial_cash)
    shares: dict[str, int] = {c: 0 for c in all_codes}
    last_close: dict[str, float] = {}
    for c in all_codes:
        bar0 = assets[c].raw_by_day.get(base_day)
        if bar0 is not None:
            last_close[c] = bar0.close
        else:
            prev_days = [d for d in assets[c].ordered_days if d <= base_day]
            if prev_days:
                last_close[c] = assets[c].raw_by_day[prev_days[-1]].close

    curve: dict[str, float] = {base_day: round(initial_cash, 6)}
    daily_ledger: list[dict[str, object]] = []
    fills: list[dict[str, object]] = []
    total_fees = 0.0
    total_turnover = 0.0
    max_cash_conservation_err = 0.0
    pending_orders: list[dict[str, object]] = []
    pending_reserved_cash = 0.0

    def _plan_rebalance(signal_day: str, target_weights: Mapping[str, float], prev_equity: float) -> tuple[list[dict[str, object]], float]:
        orders: list[dict[str, object]] = []
        deadband = Q007_REBALANCE_DEADBAND_PCT / 100.0
        max_deploy = 1.0 - Q007_POOLED_GAP_BUFFER_PCT / 100.0
        tot_tgt = sum(target_weights.values())
        w_scale = (max_deploy / tot_tgt) if tot_tgt > max_deploy else 1.0
        sells: list[dict[str, object]] = []
        buys: list[dict[str, object]] = []
        reserved = 0.0
        for code in all_codes:
            cur_sh = shares[code]
            ref_p = last_close.get(code)
            cur_w = (cur_sh * ref_p / prev_equity) if (cur_sh > 0 and ref_p and prev_equity > 0) else 0.0
            tgt_w = float(target_weights.get(code, 0.0)) * w_scale
            if tgt_w == 0.0 and cur_sh > 0:
                sells.append({"code": code, "side": "sell", "shares": cur_sh, "signal_day": signal_day, "full_exit": True})
                continue
            if tgt_w > 0.0 and cur_sh > 0 and abs(tgt_w - cur_w) < deadband:
                continue
            if ref_p is None or ref_p <= 0:
                continue
            delta_val = (tgt_w - cur_w) * prev_equity
            if delta_val < 0 and cur_sh > 0:
                sell_lots = int(abs(delta_val) / (ref_p * 100.0)) * 100
                sell_qty = min(cur_sh, sell_lots)
                if sell_qty >= 100:
                    sells.append({"code": code, "side": "sell", "shares": sell_qty, "signal_day": signal_day, "full_exit": False})
            elif delta_val > 0:
                meta = assets[code].meta
                max_lots = opening_buy_shares(delta_val, ref_p, meta, exec_cfg)
                if max_lots >= 100:
                    est_price = round_tick(ref_p + (10 ** (-meta.decimals) if exec_cfg.strict else 0.0), meta.decimals)
                    est_notional = max_lots * est_price + calc_trade_fee(max_lots * est_price, "buy", meta.kind, exec_cfg)
                    buys.append({
                        "code": code,
                        "side": "buy",
                        "shares": max_lots,
                        "signal_day": signal_day,
                        "budget_yuan": round(delta_val, 6),
                        "est_cost": est_notional,
                    })
                    reserved += est_notional
        orders.extend(sells)
        orders.extend(buys)
        return orders, round(reserved, 2)

    days_list = list(active_days)
    # Initial rebalance plan generated at base_day close for active_days[0] open
    if variant in {"STATIC_EW_PARTIAL", "STATIC_RP_PARTIAL", "TECH_ONLY_EW_REF"}:
        init_w = compute_q007_target_weights(variant, assets, buckets, base_day)
        pending_orders, pending_reserved_cash = _plan_rebalance(base_day, init_w, initial_cash)
    elif _is_week_last_session_for_window(base_day, days_list[0] if days_list else None):
        init_w = compute_q007_target_weights(variant, assets, buckets, base_day)
        pending_orders, pending_reserved_cash = _plan_rebalance(base_day, init_w, initial_cash)

    for idx, day in enumerate(days_list):
        cash_start_of_day = cash
        split_cash_in_lieu_today = 0.0

        # Step 1: Apply corporate splits effective at `day` open (holdings AND all pending orders independently)
        for code in all_codes:
            factor = assets[code].splits_by_ex_day.get(day)
            if factor is not None and factor > 0:
                cash_in_lieu, pending_orders = _apply_split_to_position_and_orders(
                    code,
                    factor,
                    shares,
                    last_close,
                    pending_orders,
                    meta=assets[code].meta,
                    exec_cfg=exec_cfg,
                )
                cash += cash_in_lieu
                split_cash_in_lieu_today += cash_in_lieu

        # Step 2: Execute pending T+1 open orders (sells first, then buys)
        same_day_sell_proceeds = 0.0
        buy_cash_used_today = 0.0
        for od in pending_orders:
            code = str(od["code"])
            bar = assets[code].raw_by_day.get(day)
            prev_c = last_close.get(code)
            if bar is None or prev_c is None or prev_c <= 0 or bar.volume <= 0:
                continue  # Suspended or missing bar: no fill
            meta = assets[code].meta
            up, dn, up_locked, dn_locked = _bar_price_limits(bar, prev_c, meta.decimals)
            qty = int(od["shares"])
            if od["side"] == "sell":
                qty = min(qty, shares[code])
                if qty <= 0:
                    continue
                fill_p = _try_open_sell(bar, meta.decimals, dn, dn_locked, exec_cfg)
                if fill_p is not None:
                    gross = qty * fill_p
                    fee = calc_trade_fee(gross, "sell", meta.kind, exec_cfg)
                    proceeds = gross - fee
                    cash += proceeds
                    shares[code] -= qty
                    same_day_sell_proceeds += proceeds
                    total_fees += fee
                    total_turnover += gross
                    fills.append({"day": day, "signal_day": od["signal_day"], "code": code, "side": "sell",
                                  "shares": qty, "price": fill_p, "fee": round(fee, 4)})
            else:
                fill_p = _try_open_buy(bar, meta.decimals, up, up_locked, exec_cfg)
                if fill_p is not None:
                    gross = qty * fill_p
                    fee = calc_trade_fee(gross, "buy", meta.kind, exec_cfg)
                    cost = gross + fee
                    if cost <= cash + 1e-9:
                        cash -= cost
                        shares[code] += qty
                        buy_cash_used_today += cost
                        total_fees += fee
                        total_turnover += gross
                        fills.append({"day": day, "signal_day": od["signal_day"], "code": code, "side": "buy",
                                      "shares": qty, "price": fill_p, "fee": round(fee, 4)})
                    # Insufficient cash on gap-up -> cancel whole order (consistent with Q005/Q006 strict rule)

        # Daily cash conservation check (P1-03 audit invariant)
        expected_cash = cash_start_of_day + split_cash_in_lieu_today + same_day_sell_proceeds - buy_cash_used_today
        cash_err = abs(cash - expected_cash)
        if cash_err > max_cash_conservation_err:
            max_cash_conservation_err = cash_err
        if cash_err > 1e-5:
            raise ValueError(f"{day} 现金守恒校验失败: actual={cash:.6f} vs expected={expected_cash:.6f}")

        # Step 3: Mark-to-market at day close
        for code in all_codes:
            bar = assets[code].raw_by_day.get(day)
            if bar is not None:
                last_close[code] = bar.close
        mv = sum(shares[c] * last_close[c] for c in all_codes if shares[c] > 0 and c in last_close)
        equity = cash + mv
        curve[day] = round(equity, 6)

        # Step 4: Generate next-day plan at T close (zero lookahead!)
        pending_orders = []
        pending_reserved_cash = 0.0
        if idx < len(days_list) - 1:
            should_rebal = False
            if variant in {"Q007_V0_PARTIAL", "Q007_V1_PARTIAL"}:
                should_rebal = _is_week_last_session_for_window(day, days_list[idx + 1])
            elif variant in {"STATIC_EW_PARTIAL", "STATIC_RP_PARTIAL"}:
                should_rebal = _is_month_last_session(days_list, idx)
            if should_rebal:
                tgt_w = compute_q007_target_weights(variant, assets, buckets, day)
                pending_orders, pending_reserved_cash = _plan_rebalance(day, tgt_w, equity)

        # P1-03 fix: `cash` ALREADY reflects today's buy cash outflow; do NOT double-subtract `buy_cash_used_today`.
        # - `investable_overnight_cash`: EOD cash available for 1-day reverse repo (matures T+1 09:15 for ETF buys).
        # - `investable_free_cash_ex_t1_reserve`: EOD cash net of T+1 pre-planned buy reservation (for causal T+0 MMF).
        investable_overnight = max(0.0, cash)
        investable_free_ex_t1 = max(0.0, cash - pending_reserved_cash)
        daily_ledger.append({
            "day": day,
            "equity": round(equity, 4),
            "cash": round(cash, 4),
            "exposure_pct": round((mv / equity) * 100.0, 4) if equity > 0 else 0.0,
            "same_day_buy_cash_used": round(buy_cash_used_today, 4),
            "same_day_sell_proceeds": round(same_day_sell_proceeds, 4),
            "split_cash_in_lieu": round(split_cash_in_lieu_today, 4),
            "reserved_buy_cash": round(pending_reserved_cash, 2),
            "investable_overnight_cash": round(investable_overnight, 4),
            "investable_free_cash_ex_t1_reserve": round(investable_free_ex_t1, 4),
            "is_fully_flat": mv <= 1e-6,
            "account_mode": "pooled_portfolio_cash",
        })

    # Compute summary metrics
    values = list(curve.values())
    changes = [b / a - 1.0 for a, b in zip(values, values[1:])]
    sigma = statistics.stdev(changes) if len(changes) > 1 else 0.0
    mdd = board.compute_portfolio_max_drawdown_pct(values)
    ret_pct = (values[-1] / values[0] - 1.0) * 100.0
    ann_ret = ((values[-1] / values[0]) ** (252.0 / len(days_list)) - 1.0) * 100.0 if days_list else 0.0
    calmar = (ann_ret / abs(mdd)) if mdd < -1e-9 else None
    avg_exp = sum(float(r["exposure_pct"]) for r in daily_ledger) / len(daily_ledger)
    peak_exp = max(float(r["exposure_pct"]) for r in daily_ledger)
    flat_days = sum(1 for r in daily_ledger if r["is_fully_flat"])
    avg_cash_pct = 100.0 - avg_exp
    avg_overnight_cash_pct = sum(float(r["investable_overnight_cash"]) / float(r["equity"]) * 100.0 for r in daily_ledger) / len(daily_ledger)
    avg_free_ex_t1_pct = sum(float(r["investable_free_cash_ex_t1_reserve"]) / float(r["equity"]) * 100.0 for r in daily_ledger) / len(daily_ledger)

    # Sub-window metrics if H2 is inside active_days
    h2_metrics = None
    if H2_INCLUSIVE_START in curve and len(days_list) >= 122:
        h2_idx = days_list.index(H2_INCLUSIVE_START)
        if h2_idx > 0:
            h2_base = days_list[h2_idx - 1]
            h2_curve = [curve[h2_base], *[curve[d] for d in days_list[h2_idx:]]]
            h2_metrics = {
                "base_day": h2_base,
                "start_day": H2_INCLUSIVE_START,
                "end_day": days_list[-1],
                "sessions": len(days_list[h2_idx:]),
                "return_pct": round((h2_curve[-1] / h2_curve[0] - 1.0) * 100.0, 4),
                "max_drawdown_pct": round(board.compute_portfolio_max_drawdown_pct(h2_curve), 4),
            }

    return {
        "variant": variant,
        "base_day": base_day,
        "start_day": days_list[0],
        "end_day": days_list[-1],
        "sessions": len(days_list),
        "initial_cash": initial_cash,
        "end_equity": round(values[-1], 2),
        "return_pct": round(ret_pct, 4),
        "cagr_252_pct": round(ann_ret, 4),
        "max_drawdown_pct": round(mdd, 4),
        "calmar_ratio": round(calmar, 4) if calmar is not None else None,
        "vol_ann_pct": round(sigma * math.sqrt(252) * 100.0, 4),
        "sharpe_252_rf0": round(statistics.mean(changes) / sigma * math.sqrt(252), 4) if sigma > 0 else None,
        "average_exposure_pct": round(avg_exp, 4),
        "peak_exposure_pct": round(peak_exp, 4),
        "trade_count": len(fills),
        "total_fees": round(total_fees, 2),
        "fee_drag_bps": round(total_fees / initial_cash * 10_000.0, 2),
        "turnover_multiple": round(total_turnover / initial_cash, 4),
        "h2_2026": h2_metrics,
        "cash_interface_summary": {
            "account_mode": "pooled_portfolio_cash",
            "average_cash_pct": round(avg_cash_pct, 2),
            "average_investable_overnight_cash_pct": round(avg_overnight_cash_pct, 2),
            "average_free_cash_ex_t1_reserve_pct": round(avg_free_ex_t1_pct, 2),
            "cash_conservation_max_abs_error": round(max_cash_conservation_err, 8),
            "fully_flat_days": flat_days,
            "days_with_buy_reservation": sum(1 for r in daily_ledger if float(r["reserved_buy_cash"]) > 0),
            "days_with_sell_proceeds": sum(1 for r in daily_ledger if float(r["same_day_sell_proceeds"]) > 0),
        },
        "daily_ledger_sample_head": daily_ledger[:3],
        "daily_ledger_sample_tail": daily_ledger[-3:],
    }


def compute_bond_lot_granularity_matrix(
    capital_levels: Sequence[float] = (50_000.0, 100_000.0, 200_000.0),
    target_weights_pct: Sequence[float] = (15.0, 30.0, 50.0, 60.0, 85.0),
) -> list[dict[str, object]]:
    """Quantify 100-share lot ticket-size impact for 100-RMB bond ETFs across 50k/100k/200k accounts."""
    bond_profiles = (
        ("511360", "短融ETF(100元面值)", 11_000.0),
        ("511010/511260", "5年/10年国债ETF(100元面值)", 13_000.0),
        ("511220_ref", "城投债ETF参考(10元面值,非正式主池)", 1_000.0),
    )
    rows: list[dict[str, object]] = []
    for cap in capital_levels:
        for code_label, desc, lot_yuan in bond_profiles:
            step_pct = round(lot_yuan / cap * 100.0, 2)
            for tgt_pct in target_weights_pct:
                budget = cap * (tgt_pct / 100.0)
                lots = int(budget // lot_yuan)
                actual_pct = round(lots * lot_yuan / cap * 100.0, 2)
                drag_pct = round(tgt_pct - actual_pct, 2)
                rows.append({
                    "capital_yuan": cap,
                    "bond_profile": code_label,
                    "description": desc,
                    "est_lot_yuan": lot_yuan,
                    "single_lot_step_pct": step_pct,
                    "target_weight_pct": tgt_pct,
                    "affordable_lots": lots,
                    "actual_weight_pct": actual_pct,
                    "uninvested_rounding_drag_pct": drag_pct,
                    "can_buy_at_least_one_lot": lots >= 1,
                })
    return rows


def run_capital_scale_sensitivity(
    assets: Mapping[str, _LoadedAsset],
    buckets: Mapping[str, Sequence[str]],
    base_2026: str,
    active_2026: Sequence[str],
    hist_base: str,
    hist_active: Sequence[str],
    *,
    capital_levels: Sequence[float] = (50_000.0, 100_000.0, 200_000.0),
) -> dict[str, object]:
    """Evaluate 50k / 100k / 200k capital-scale impact on partial-pool execution & bond lot granularity."""
    variants = ("Q007_V0_PARTIAL", "Q007_V1_PARTIAL", "STATIC_RP_PARTIAL")
    windows = (
        ("historical_2022_2025", Q007_VALIDATION_STAGES["2022_2025"], hist_base, hist_active),
        ("stress_diagnostic_2026", Q007_VALIDATION_STAGES["2026"], base_2026, active_2026),
    )
    sim_rows: list[dict[str, object]] = []
    ref_200k: dict[tuple[str, str], float] = {}

    # Run 200k first to compute exact delta vs 200k baseline
    ordered_caps = sorted(set(float(c) for c in capital_levels))
    cached: dict[tuple[str, str, float], dict[str, object]] = {}
    for w_key, w_stage, b_day, a_days in windows:
        for v in variants:
            for cap in ordered_caps:
                res = simulate_partial_pool_variant(v, assets, buckets, b_day, a_days, initial_cash=cap)
                cached[(w_key, v, cap)] = res
                if math.isclose(cap, 200_000.0):
                    ref_200k[(w_key, v)] = float(res["return_pct"])

    for w_key, w_stage, _, _ in windows:
        for v in variants:
            base_ret = ref_200k.get((w_key, v))
            for cap in ordered_caps:
                res = cached[(w_key, v, cap)]
                sim_rows.append({
                    "window": w_key,
                    "validation_stage": w_stage,
                    "variant": v,
                    "capital_yuan": cap,
                    "return_pct": res["return_pct"],
                    "delta_vs_200k_return_pp": round(float(res["return_pct"]) - base_ret, 4) if base_ret is not None else None,
                    "max_drawdown_pct": res["max_drawdown_pct"],
                    "sharpe_252_rf0": res["sharpe_252_rf0"],
                    "average_exposure_pct": res["average_exposure_pct"],
                    "trade_count": res["trade_count"],
                    "total_fees": res["total_fees"],
                    "fee_drag_bps": res["fee_drag_bps"],
                })

    return {
        "capital_levels_yuan": ordered_caps,
        "partial_pool_simulations": sim_rows,
        "bond_etf_lot_granularity": compute_bond_lot_granularity_matrix(ordered_caps),
    }


def run_partial_pool_diagnostic(history_db: Path, *, end: date = FULL_YEAR_END, base: date = FULL_YEAR_BASE) -> dict[str, object]:
    """Run clearly labeled partial-pool baseline using ONLY assets already in `history.sqlite`."""
    all_codes = sorted({c for cs in PARTIAL_BUCKETS.values() for c in cs})
    gap_check = validate_q007_universe_coverage(all_codes, fail_closed=False)
    assets = _load_partial_assets(history_db, all_codes)

    warmup_2026, active_2026 = pfr._window(end, base)
    base_2026 = warmup_2026[-1]

    # 2022-2025 historical cross-cycle research window (starts 60 trading sessions after 562500 listing on 2021-12-29)
    with closing(_open_readonly_db(history_db)) as db:
        bench_days = [r[0] for r in db.execute("SELECT day FROM daily WHERE symbol='sh000300' ORDER BY day")]
    idx_562500_start = bench_days.index("2021-12-29")
    hist_base_idx = idx_562500_start + Q007_MIN_LISTING_SESSIONS
    hist_base_day = bench_days[hist_base_idx]
    hist_end_idx = bench_days.index("2025-12-25")
    hist_active_days = bench_days[hist_base_idx + 1: hist_end_idx + 1]

    variants = (
        "Q007_V0_PARTIAL",
        "Q007_V1_PARTIAL",
        "STATIC_EW_PARTIAL",
        "STATIC_RP_PARTIAL",
        "TECH_ONLY_EW_REF",
    )

    res_2026 = {
        v: simulate_partial_pool_variant(v, assets, PARTIAL_BUCKETS, base_2026, active_2026)
        for v in variants
    }
    res_hist = {
        v: simulate_partial_pool_variant(v, assets, PARTIAL_BUCKETS, hist_base_day, hist_active_days)
        for v in variants
    }

    # 4 independent start-date sub-periods in 2026 (known stress regime diagnostic)
    four_periods: list[dict[str, object]] = []
    for pid, p_base, p_end, expected_cnt in INDEPENDENT_PERIODS:
        p_days = [d for d in active_2026 if p_base < d <= p_end]
        if len(p_days) != expected_cnt:
            raise ValueError(f"独立分段 {pid} 交易日数不符: {len(p_days)} != {expected_cnt}")
        p_stats = {}
        for v in variants:
            sim = simulate_partial_pool_variant(v, assets, PARTIAL_BUCKETS, p_base, p_days)
            p_stats[v] = {
                "return_pct": sim["return_pct"],
                "max_drawdown_pct": sim["max_drawdown_pct"],
                "average_exposure_pct": sim["average_exposure_pct"],
                "trade_count": sim["trade_count"],
            }
        four_periods.append({
            "period_id": pid, "base_day": p_base, "first_day": p_days[0], "end_day": p_end,
            "sessions": len(p_days), "stats": p_stats,
        })

    capital_sensitivity = run_capital_scale_sensitivity(
        assets, PARTIAL_BUCKETS, base_2026, active_2026, hist_base_day, hist_active_days
    )

    return {
        "is_partial_pool": True,
        "ready_for_full_q007_backtest": gap_check["ready_for_full_q007_backtest"],
        "present_buckets": list(PARTIAL_BUCKETS.keys()),
        "missing_buckets": gap_check["missing_buckets"],
        "ballast_placeholder": "0pct_cash_only",
        "validation_stage_taxonomy": dict(Q007_VALIDATION_STAGES),
        "warning": (
            "PARTIAL-POOL BASELINE ONLY: STYLE_DIVIDEND 和 DEFENSE_BOND 在 history.sqlite 中完全缺失，"
            "本诊断仅使用已在库的 科技+宽基+黄金 + 0%现金 检验分桶与波动率控仓可行性，不代表完整 Q007 表现，"
            "不参与生产策略排名。2022-2025 为历史跨周期研究与滚动验证，2026 为已知压力行情诊断，二者均非独立样本外。"
        ),
        "research_capital_yuan": Q007_RESEARCH_CAPITAL,
        "windows": {
            "stress_diagnostic_2026": {
                "validation_stage": Q007_VALIDATION_STAGES["2026"],
                "base_day": base_2026, "start_day": active_2026[0], "end_day": active_2026[-1],
                "sessions": len(active_2026), "variants": res_2026,
            },
            "historical_2022_2025": {
                "validation_stage": Q007_VALIDATION_STAGES["2022_2025"],
                "base_day": hist_base_day, "start_day": hist_active_days[0], "end_day": hist_active_days[-1],
                "sessions": len(hist_active_days), "variants": res_hist,
            },
            "four_independent_periods_2026": four_periods,
        },
        "capital_scale_sensitivity": capital_sensitivity,
    }


def _write_json(path: Path, payload: object) -> None:
    text = json.dumps(payload, ensure_ascii=False, allow_nan=False, indent=2)
    path.write_text(text + "\n", encoding="utf-8")


def _write_csv(path: Path, rows: Sequence[Mapping[str, object]], fieldnames: Sequence[str]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def run_full_study(
    input_dir: Path,
    out_dir: Path,
    *,
    verify_hashes: bool = True,
) -> dict[str, object]:
    """Execute complete offline Q007 data-feasibility study & export artifacts to `out_dir`."""
    out_dir.mkdir(parents=True, exist_ok=True)
    history_db = input_dir / "history.sqlite"
    h00300_path = input_dir / "H00300.json"

    pre_hashes = verify_input_hashes(input_dir) if verify_hashes else {"all_ok": False, "skipped": True}

    # 1. Pre-registered protocol (locked & written FIRST)
    protocol = q007_protocol_definition(input_hashes=pre_hashes)
    _write_json(out_dir / "protocol_preregistered.json", protocol)

    # 2. Full history.sqlite inventory
    inv = inventory_history_db(history_db, h00300_path=h00300_path)
    adj_closes = inv.pop("_adj_closes_283")
    sessions_info = inv.pop("_sessions")
    base_day = inv["window"]["warmup_end_base_day"]
    active = sessions_info["active"]
    h1_days = sessions_info["h1"]
    h2_inc = sessions_info["h2_inc"]
    h2_exc = sessions_info["h2_exc"]

    # 3. Fail-closed gap check: both code-presence check AND full 8-field DB data-contract check
    etf_codes_present = [str(r["code"]) for r in inv["symbols"] if r["kind"] == "etf" and r["complete_283"]]
    db_contracts = inspect_history_db_contract(history_db, inv["symbols"])

    fail_closed_triggered = False
    fail_closed_message = ""
    try:
        validate_q007_universe_coverage(etf_codes_present, asset_contracts=db_contracts, fail_closed=True)
    except MissingAssetClassError as exc:
        fail_closed_triggered = True
        fail_closed_message = str(exc)

    code_coverage_report = validate_q007_universe_coverage(etf_codes_present, fail_closed=False)
    contract_coverage_report = validate_q007_universe_coverage(
        etf_codes_present, asset_contracts=db_contracts, fail_closed=False
    )
    gap_report = dict(contract_coverage_report)
    gap_report["inventory_missing_buckets"] = code_coverage_report["missing_buckets"]
    gap_report["inventory_present_buckets"] = code_coverage_report["present_buckets"]
    gap_report["code_coverage_only"] = not code_coverage_report["missing_buckets"]
    gap_report["fail_closed_gate_verified"] = fail_closed_triggered
    gap_report["fail_closed_error_message"] = fail_closed_message
    gap_report["strict_data_contract_audit"] = {
        "ready_under_full_contract": contract_coverage_report["ready_for_full_q007_backtest"],
        "missing_or_incomplete_buckets_under_contract": contract_coverage_report["missing_buckets"],
        "contract_failed_codes": contract_coverage_report["contract_failed_codes"],
    }

    # 4. Correlation matrices (Tech4, Rep17, Partial-A 3-bucket, 4-bucket bank-proxy note) & Regime dispersion
    rep17_syms = [("sh" if c.startswith("5") else "sz") + c for c in REPRESENTATIVE_17_CODES]
    partial3_syms = ["sh512480", "sh510300", "sh518880"]
    all_etf_syms = [str(r["symbol"]) for r in inv["symbols"] if r["kind"] == "etf" and r["complete_283"]]

    correlations = {
        "tech4_full_242d": compute_correlation_matrix(adj_closes, TECH4_SYMBOLS, base_day, active),
        "tech4_1h_120d": compute_correlation_matrix(adj_closes, TECH4_SYMBOLS, base_day, h1_days),
        "tech4_2h_122d_inc_0701": compute_correlation_matrix(adj_closes, TECH4_SYMBOLS, h1_days[-1], h2_inc),
        "tech4_2h_121d_exc_0701": compute_correlation_matrix(adj_closes, TECH4_SYMBOLS, H2_INCLUSIVE_START, h2_exc),
        "partial3_rep_full_242d": compute_correlation_matrix(adj_closes, partial3_syms, base_day, active),
        "partial3_rep_2h_122d": compute_correlation_matrix(adj_closes, partial3_syms, h1_days[-1], h2_inc),
        "rep17_full_242d": compute_correlation_matrix(adj_closes, rep17_syms, base_day, active),
        "rep17_2h_122d": compute_correlation_matrix(adj_closes, rep17_syms, h1_days[-1], h2_inc),
        "multiyear_stability_2022_2026": compute_multiyear_stability(history_db),
    }

    regimes = [
        ("Full_2026", base_day, active[-1]),
        ("1H_2026", base_day, h1_days[-1]),
        ("2H_2026_inc", h1_days[-1], active[-1]),
        ("2H_2026_exc", H2_INCLUSIVE_START, active[-1]),
        *[(pid, pb, pe) for pid, pb, pe, _ in INDEPENDENT_PERIODS],
    ]
    dispersion = compute_regime_dispersion(adj_closes, all_etf_syms, regimes)
    correlations["regime_dispersion_54_etfs"] = dispersion

    # 5. Partial-pool feasibility diagnostic
    diagnostic = run_partial_pool_diagnostic(history_db)

    # 6. Export CSV/JSON files
    inv_fields = [
        "symbol", "code", "kind", "monitor_group", "q007_bucket_tag", "first_day", "last_day",
        "total_daily_rows", "total_units_rows", "total_unit_nav_rows", "missing_5y_after_listing",
        "window_283_rows", "complete_283", "splits_283_count", "splits_5y_count",
        "ret_full_pct", "ret_1h_pct", "ret_2h_inc_pct", "ret_2h_exc_pct",
        "ret_p1_pct", "ret_p2_pct", "ret_p3_pct", "ret_p4_pct",
        "vol_full_ann_pct", "vol_2h_ann_pct", "mdd_full_pct", "mdd_2h_pct",
        "sharpe_full_rf0", "avg_daily_turnover_yi",
        "avg_corr_tech4_full", "avg_corr_tech4_2h", "corr_510300_full", "corr_518880_full",
    ]
    _write_csv(out_dir / "inventory_57_symbols.csv", inv["symbols"], inv_fields)
    _write_json(out_dir / "inventory_57_symbols.json", inv)
    _write_json(out_dir / "correlation_full_and_2h.json", correlations)
    _write_json(out_dir / "data_gaps_and_candidates.json", gap_report)
    _write_json(out_dir / "partial_pool_diagnostic.json", diagnostic)

    summary_csv_rows: list[dict[str, object]] = []
    for win_name in ("historical_2022_2025", "stress_diagnostic_2026"):
        w_obj = diagnostic["windows"][win_name]
        for v_name, v_res in w_obj["variants"].items():
            h2 = v_res.get("h2_2026") or {}
            ci = v_res.get("cash_interface_summary") or {}
            summary_csv_rows.append({
                "window": win_name,
                "validation_stage": w_obj["validation_stage"],
                "variant": v_name,
                "is_partial_pool": True,
                "sessions": v_res["sessions"],
                "return_pct": v_res["return_pct"],
                "cagr_252_pct": v_res["cagr_252_pct"],
                "max_drawdown_pct": v_res["max_drawdown_pct"],
                "calmar_ratio": v_res["calmar_ratio"],
                "vol_ann_pct": v_res["vol_ann_pct"],
                "sharpe_252_rf0": v_res["sharpe_252_rf0"],
                "h2_2026_return_pct": h2.get("return_pct"),
                "h2_2026_mdd_pct": h2.get("max_drawdown_pct"),
                "average_exposure_pct": v_res["average_exposure_pct"],
                "peak_exposure_pct": v_res["peak_exposure_pct"],
                "average_cash_pct": ci.get("average_cash_pct"),
                "average_investable_overnight_cash_pct": ci.get("average_investable_overnight_cash_pct"),
                "average_free_cash_ex_t1_reserve_pct": ci.get("average_free_cash_ex_t1_reserve_pct"),
                "trade_count": v_res["trade_count"],
                "total_fees": v_res["total_fees"],
                "turnover_multiple": v_res["turnover_multiple"],
                "end_equity": v_res["end_equity"],
            })
    _write_csv(
        out_dir / "partial_pool_summary.csv",
        summary_csv_rows,
        [
            "window", "validation_stage", "variant", "is_partial_pool", "sessions", "return_pct",
            "cagr_252_pct", "max_drawdown_pct", "calmar_ratio", "vol_ann_pct", "sharpe_252_rf0",
            "h2_2026_return_pct", "h2_2026_mdd_pct", "average_exposure_pct", "peak_exposure_pct",
            "average_cash_pct", "average_investable_overnight_cash_pct", "average_free_cash_ex_t1_reserve_pct",
            "trade_count", "total_fees", "turnover_multiple", "end_equity",
        ],
    )
    _write_csv(
        out_dir / "capital_scale_sensitivity.csv",
        diagnostic["capital_scale_sensitivity"]["partial_pool_simulations"],
        [
            "window", "validation_stage", "variant", "capital_yuan", "return_pct",
            "delta_vs_200k_return_pp", "max_drawdown_pct", "sharpe_252_rf0",
            "average_exposure_pct", "trade_count", "total_fees", "fee_drag_bps",
        ],
    )

    post_hashes = verify_input_hashes(input_dir) if verify_hashes else {"all_ok": False, "skipped": True}
    master = {
        "study": "Q007_cross_asset_feasibility_and_preregistration",
        "protocol_sha256": protocol["protocol_sha256"],
        "validation_stage_taxonomy": dict(Q007_VALIDATION_STAGES),
        "input_hashes_pre_post_match": pre_hashes == post_hashes,
        "input_hashes": post_hashes,
        "inventory_counts": inv["counts"],
        "h00300_benchmark": inv["h00300_benchmark"],
        "tech4_avg_corr_full_242d": correlations["tech4_full_242d"]["avg_pairwise_corr"],
        "tech4_avg_corr_2h_122d": correlations["tech4_2h_122d_inc_0701"]["avg_pairwise_corr"],
        "tech4_avg_corr_2h_121d": correlations["tech4_2h_121d_exc_0701"]["avg_pairwise_corr"],
        "partial3_avg_corr_full_242d": correlations["partial3_rep_full_242d"]["avg_pairwise_corr"],
        "partial3_avg_corr_2h_122d": correlations["partial3_rep_2h_122d"]["avg_pairwise_corr"],
        "ready_for_full_q007_backtest": gap_report["ready_for_full_q007_backtest"],
        "ready_under_full_data_contract": gap_report["strict_data_contract_audit"]["ready_under_full_contract"],
        "present_q007_buckets": sorted(code_coverage_report["present_buckets"].keys()),
        "missing_q007_buckets": code_coverage_report["missing_buckets"],
        "missing_or_incomplete_buckets_under_contract": contract_coverage_report["missing_buckets"],
        "unadjusted_dividend_gap_flags_count": len(inv["unadjusted_dividend_gap_flags"]),
        "partial_pool_stress_diagnostic_2026": {
            k: {m: v[m] for m in ("return_pct", "max_drawdown_pct", "sharpe_252_rf0", "average_exposure_pct", "trade_count", "h2_2026", "cash_interface_summary")}
            for k, v in diagnostic["windows"]["stress_diagnostic_2026"]["variants"].items()
        },
        "partial_pool_historical_2022_2025": {
            k: {m: v[m] for m in ("return_pct", "cagr_252_pct", "max_drawdown_pct", "calmar_ratio", "sharpe_252_rf0", "average_exposure_pct", "trade_count", "cash_interface_summary")}
            for k, v in diagnostic["windows"]["historical_2022_2025"]["variants"].items()
        },
        "capital_scale_sensitivity_summary": diagnostic["capital_scale_sensitivity"]["partial_pool_simulations"],
    }
    _write_json(out_dir / "study_summary.json", master)
    return master


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=ROOT / "data/pf-release-20261226")
    parser.add_argument("--out-dir", type=Path, default=ROOT / "data/q007-research")
    parser.add_argument("--skip-hash-check", action="store_true")
    args = parser.parse_args(argv)
    summary = run_full_study(args.input_dir, args.out_dir, verify_hashes=not args.skip_hash_check)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

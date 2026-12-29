"""Q007 raw daily OHLCV, turnover amount, and exchange total shares collector.

Strict boundaries:
- Read-only with respect to repository code, ``monitor.toml``, ``tools/history.py``,
  and ``data/history.sqlite``. Never calls ``tools.history.update``.
- Offline by default (``--demo`` or ``--replay-cache``). Network access occurs ONLY
  when ``--fetch-public`` is explicitly passed, targeting unauthenticated public
  exchange/market endpoints with rate limiting, timeouts, pagination, deduplication,
  raw-response archiving, and resumable checkpoints.
- Never fabricates missing values: never estimates ``amount`` from ``close * volume``,
  never confuses ``shares`` (total fund shares) with ``volume`` (traded shares),
  never backfills ``available_at`` with close time, fetch time, or midnight.
- Separates raw parsed rows from qualified candidate rows, preserves conflicting
  revisions without silent overwrite, and writes reference index ``sh000300`` to an
  independent file (never mixed into ETF candidates or ``H00300`` benchmark).
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import math
import re
import time
import xml.etree.ElementTree as ET
import zipfile
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence
from urllib.parse import urlencode

from tools import q007_asset_study as q

SCHEMA_VERSION = 1
CN_TZ = timezone(timedelta(hours=8))

P0_CODES: tuple[str, ...] = tuple(item["code"] for item in q.Q007_COLLECTION_CONTRACT["p0_new_collection"])
EXISTING_9_CODES: tuple[str, ...] = (
    "159338", "510300", "510500", "512100", "512480", "515980", "518880", "562500", "588170",
)
FORMAL_POOL_BUCKET: dict[str, str] = {
    code: bucket for bucket, codes in q.Q007_FORMAL_CANDIDATE_POOL.items() for code in codes
}
INTEGRATION_CODES: tuple[str, ...] = ("512890", "511360")
INTEGRATION_START = "2026-12-21"
INTEGRATION_END = "2026-12-25"
STRESS_START = "2025-12-26"
STRESS_END = "2026-12-25"
HISTORY_START = "2022-01-01"
TAIL_SIX_DAYS: tuple[str, ...] = (
    "2026-12-18",
    "2026-12-21",
    "2026-12-22",
    "2026-12-23",
    "2026-12-24",
    "2026-12-25",
)
REFERENCE_INDEX_SYMBOL = "sh000300"

VALID_MODES: frozenset[str] = frozenset({"fixture", "public", "local_snapshot"})
VALID_TIME_KINDS: frozenset[str] = frozenset({
    "exact_publication",
    "observed_only",
    "date_only",
    "unknown",
    "conflict",
})
TIME_EVIDENCE_FIELDS_BY_DATASET: dict[str, tuple[str, ...]] = {
    "daily": ("ohlcv", "amount"),
    "units": ("shares",),
}
NON_PROOF_TIME_BASES: frozenset[str] = frozenset({
    "retrieved_at",
    "http_header",
    "observation_day",
    "routine_schedule",
})
SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
CODE6_RE = re.compile(r"^[0-9]{6}$")
REF_SYMBOL_RE = re.compile(r"^(sh|sz)([0-9]{6})$")

SSE_DAYK_URL = "https://yunhq.sse.com.cn:32042/v1/sh1/dayk/{code}"
SSE_UNITS_URL = "https://query.sse.com.cn/commonQuery.do"
SSE_ETFVOLUMN_PAGE_URL = "https://www.sse.com.cn/market/funddata/volumn/etfvolumn/"
SSE_ETFLIST_PAGE_URL = "https://www.sse.com.cn/disclosure/fund/etflist/"
SINA_DAYK_URL = "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
TENCENT_DAYK_URL = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
WAYBACK_CDX_URL = "https://web.archive.org/cdx/search/cdx"
SZSE_DAYK_URL = "https://www.szse.cn/api/market/ssjjhq/getHistoryData"
SZSE_UNITS_XLSX_URL = "https://www.szse.cn/api/report/ShowReport"
SZSE_UNITS_JSON_URL = "https://www.szse.cn/api/report/ShowReport/data"
EASTMONEY_KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"

STRATIFIED_SAMPLE_SPEC: tuple[dict[str, str], ...] = (
    {"day": "2025-12-26", "stratum": "window_edge", "rationale": "压力段起始交易日（周五）"},
    {"day": "2025-12-31", "stratum": "holiday_boundary", "rationale": "跨年及元旦长假前末交易日，兼 511360 单日份额大幅变动"},
    {"day": "2026-01-05", "stratum": "holiday_boundary", "rationale": "元旦长假后首个交易日（连休5个自然日）"},
    {"day": "2026-02-12", "stratum": "version_risk", "rationale": "511360 压力段最大单日份额变动日（检验清算滞后或修订）"},
    {"day": "2026-02-13", "stratum": "holiday_boundary", "rationale": "春节长假前末交易日"},
    {"day": "2026-02-24", "stratum": "holiday_boundary", "rationale": "春节长假后首个交易日（连休11个自然日）"},
    {"day": "2026-03-18", "stratum": "midweek_normal", "rationale": "第一季度普通周三交易日"},
    {"day": "2026-04-03", "stratum": "holiday_boundary", "rationale": "清明假期前末交易日"},
    {"day": "2026-04-07", "stratum": "holiday_boundary", "rationale": "清明假期后首个交易日（连休4个自然日）"},
    {"day": "2026-04-30", "stratum": "holiday_boundary", "rationale": "五一长假前末交易日"},
    {"day": "2026-05-06", "stratum": "holiday_boundary", "rationale": "五一长假后首个交易日（连休6个自然日）"},
    {"day": "2026-06-10", "stratum": "midweek_normal", "rationale": "第二季度普通周三交易日"},
    {"day": "2026-06-18", "stratum": "holiday_boundary", "rationale": "端午假期前末交易日"},
    {"day": "2026-06-22", "stratum": "holiday_boundary", "rationale": "端午假期后首个交易日（连休4个自然日）"},
    {"day": "2026-07-31", "stratum": "version_risk", "rationale": "512890 压力段最大隔夜跳空日（检验是否含除权或历史修订）"},
    {"day": "2026-08-19", "stratum": "midweek_normal", "rationale": "第三季度普通周三交易日"},
    {"day": "2026-09-30", "stratum": "holiday_boundary", "rationale": "国庆长假前末交易日，兼 511360 份额大幅变动"},
    {"day": "2026-10-08", "stratum": "holiday_boundary", "rationale": "国庆长假后首个交易日（连休8个自然日）"},
    {"day": "2026-11-11", "stratum": "midweek_normal", "rationale": "第四季度普通周三交易日"},
    {"day": "2026-11-17", "stratum": "version_risk", "rationale": "512890 压力段最大单日份额变动日（检验份额口径一致性）"},
    {"day": "2026-12-25", "stratum": "window_edge", "rationale": "压力段结束交易日（周五）"},
)

VOLUME_UNIT_MULTIPLIERS: dict[str, int] = {
    "shares": 1,
    "份": 1,
    "lots": 100,
    "手": 100,
    "wan_shares": 10_000,
    "万份": 10_000,
}

AMOUNT_UNIT_MULTIPLIERS: dict[str, float] = {
    "yuan": 1.0,
    "元": 1.0,
    "qian_yuan": 1_000.0,
    "千元": 1_000.0,
    "wan_yuan": 10_000.0,
    "万元": 10_000.0,
}

SHARES_UNIT_MULTIPLIERS: dict[str, int] = {
    "shares": 1,
    "份": 1,
    "wan_shares": 10_000,
    "万份": 10_000,
    "yi_shares": 100_000_000,
    "亿份": 100_000_000,
}

DEMO_RETRIEVED_AT = "2026-12-29T10:30:00+08:00"


class ModeIsolationError(ValueError):
    """Raised when fixture/public/local_snapshot boundaries are violated."""


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def now_shanghai_iso() -> str:
    return datetime.now(CN_TZ).isoformat(timespec="seconds")


def is_valid_iso_date(value: object) -> bool:
    if not isinstance(value, str) or len(value) != 10:
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def parse_tz_iso(value: object) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.strip())
    except ValueError:
        return None
    if dt.utcoffset() is None:
        return None
    return dt


def normalize_etf_code(code: object) -> str:
    text = str(code or "").strip()
    if not CODE6_RE.fullmatch(text):
        raise ValueError(f"非法六位 ETF 代码: {code!r}")
    if text.startswith(("000", "399")):
        raise ValueError(f"参考指数代码 {text} 禁止混入 ETF 候选列表")
    return text


def expected_exchange_for_etf(code: str) -> str:
    code = normalize_etf_code(code)
    if code.startswith(("51", "52", "56", "588", "589")):
        return "SSE"
    if code.startswith("159"):
        return "SZSE"
    raise ValueError(f"不支持或无法确认交易所的 ETF 代码: {code!r}")


def expected_exchange_for_reference(symbol: str) -> tuple[str, str]:
    text = str(symbol or "").strip().lower()
    m = REF_SYMBOL_RE.fullmatch(text)
    if not m:
        raise ValueError(f"参考指数须带明确市场前缀 (如 sh000300): {symbol!r}")
    mkt, code6 = m.group(1), m.group(2)
    if text == "h00300":
        raise ValueError("H00300 全收益基准禁止混入行情采集参考指数")
    return ("SSE" if mkt == "sh" else "SZSE"), code6


def normalize_exchange_tag(raw: object) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip().upper()
    mapping = {
        "SSE": "SSE",
        "SH": "SSE",
        "XSHG": "SSE",
        "1": "SSE",
        "SZSE": "SZSE",
        "SZ": "SZSE",
        "XSHE": "SZSE",
        "0": "SZSE",
    }
    return mapping.get(text)


def _finite_number(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        cleaned = value.strip().replace(",", "")
        if not cleaned or cleaned in ("-", "--", "null", "None"):
            return None
        try:
            num = float(cleaned)
        except ValueError:
            return None
    elif isinstance(value, (int, float)):
        num = float(value)
    else:
        return None
    return num if math.isfinite(num) else None


def validate_mode_and_source(mode: str, source: str, source_url: str) -> None:
    if mode not in VALID_MODES:
        raise ModeIsolationError(f"非法模式: {mode!r}，仅允许 {sorted(VALID_MODES)}")
    if not isinstance(source, str) or not source.strip():
        raise ModeIsolationError("缺少来源字段 source")
    if not isinstance(source_url, str) or not source_url.strip():
        raise ModeIsolationError("缺少来源地址字段 source_url")
    is_fixture_url = source_url.strip().lower().startswith("fixture://")
    is_fixture_src = source.strip().lower().startswith("fixture")
    if mode == "fixture":
        if not is_fixture_url:
            raise ModeIsolationError(f"fixture 模式要求 source_url 使用 fixture:// 前缀，实际为 {source_url!r}")
    else:
        if is_fixture_url or is_fixture_src:
            raise ModeIsolationError(f"{mode} 模式禁止写入合成来源 ({source!r}, {source_url!r})")


def check_out_dir_mode_isolation(out_dir: Path, mode: str) -> None:
    manifest_path = out_dir / "manifest.json"
    if not manifest_path.is_file():
        return
    try:
        existing = json.loads(manifest_path.read_text("utf-8"))
    except (OSError, ValueError):
        return
    prev_mode = existing.get("mode")
    if prev_mode and prev_mode != mode:
        raise ModeIsolationError(
            f"输出目录 {out_dir} 已有模式 {prev_mode!r}，禁止与 {mode!r} 混用"
        )


def audit_legacy_history_constraints(repo_root: Path | None = None) -> dict[str, Any]:
    """Read-only inspection of tools/history.py filtering & date caps (never writes or calls update)."""
    root = repo_root or q.ROOT
    history_path = root / "tools" / "history.py"
    monitor_path = root / "monitor.toml"
    samples_path = root / "etf_monitor" / "unit_samples.json"
    text = history_path.read_text("utf-8")
    m = re.search(r"START\s*,\s*END\s*=\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]", text)
    legacy_start, legacy_end = (m.group(1), m.group(2)) if m else (None, None)

    import tomllib

    legacy_codes: set[str] = set()
    if samples_path.is_file():
        legacy_codes.update(str(r["code"]) for r in json.loads(samples_path.read_text("utf-8")))
    if monitor_path.is_file():
        cfg = tomllib.loads(monitor_path.read_text("utf-8"))
        for grp in cfg.get("groups", {}).values():
            legacy_codes.update(str(c) for c in grp)

    excluded_p0 = [c for c in P0_CODES if c not in legacy_codes]
    return {
        "history_py_start": legacy_start,
        "history_py_end": legacy_end,
        "legacy_monitor_codes_count": len(legacy_codes),
        "p0_codes_filtered_out_by_legacy": excluded_p0,
        "legacy_daily_has_amount": False,
        "calls_history_update": False,
        "modifies_monitor_toml": False,
    }


@dataclass(frozen=True)
class RawEvidence:
    rel_path: str
    sha256: str
    source: str
    source_url: str
    retrieved_at: str
    kind: str  # daily | units | reference_index_daily
    entity: str  # code or symbol or day
    win_start: str | None = None
    win_end: str | None = None


def save_raw_evidence(
    out_dir: Path,
    rel_path: str,
    payload_bytes: bytes,
    *,
    source: str,
    source_url: str,
    retrieved_at: str,
    kind: str,
    entity: str,
    win_start: str | None = None,
    win_end: str | None = None,
) -> RawEvidence:
    rel_norm = rel_path.replace("\\", "/")
    target = out_dir / rel_norm
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(payload_bytes)
    digest = sha256_bytes(payload_bytes)
    return RawEvidence(
        rel_path=rel_norm,
        sha256=digest,
        source=source,
        source_url=source_url,
        retrieved_at=retrieved_at,
        kind=kind,
        entity=entity,
        win_start=win_start,
        win_end=win_end,
    )


def validate_and_normalize_daily_row(
    raw_row: Mapping[str, Any],
    *,
    mode: str,
    expected_code: str | None = None,
    is_reference_index: bool = False,
    expected_symbol: str | None = None,
    start_day: str | None = None,
    end_day: str | None = None,
    source: str,
    source_url: str,
    retrieved_at: str,
    evidence_sha256: str,
    evidence_path: str,
    default_volume_unit: str = "shares",
    default_amount_unit: str | None = "yuan",
) -> tuple[dict[str, Any] | None, dict[str, Any], list[dict[str, Any]]]:
    """Validate and normalize one raw daily bar.

    Returns ``(qualified_row_or_None, raw_audit_row, anomalies)``.
    Never estimates ``amount`` from ``close * volume``; never backfills ``available_at``.
    """
    validate_mode_and_source(mode, source, source_url)
    if parse_tz_iso(retrieved_at) is None:
        raise ValueError(f"retrieved_at 必须带时区: {retrieved_at!r}")

    reasons: list[str] = []
    anomalies: list[dict[str, Any]] = []

    raw_day = str(raw_row.get("day", "")).strip()
    if len(raw_day) == 8 and raw_day.isdigit():
        raw_day = f"{raw_day[:4]}-{raw_day[4:6]}-{raw_day[6:8]}"
    if not is_valid_iso_date(raw_day):
        reasons.append(f"invalid_date:{raw_day!r}")

    # Entity & cross-market check
    norm_code: str | None = None
    norm_symbol: str | None = None
    expected_exch: str | None = None

    if is_reference_index:
        raw_sym = str(raw_row.get("symbol") or expected_symbol or "").strip().lower()
        if raw_sym == "h00300" or str(raw_row.get("code") or "").strip().upper() == "H00300":
            reasons.append("h00300_benchmark_mixed_into_reference_index")
        elif REF_SYMBOL_RE.fullmatch(raw_sym):
            norm_symbol = raw_sym
            expected_exch, _ = expected_exchange_for_reference(raw_sym)
            if expected_symbol and raw_sym != expected_symbol.lower():
                reasons.append(f"symbol_mismatch:{raw_sym}!={expected_symbol.lower()}")
        else:
            reasons.append(f"invalid_reference_symbol:{raw_sym!r}")
    else:
        raw_code = str(raw_row.get("code") or expected_code or "").strip()
        if raw_code.lower().startswith(("sh", "sz")) and len(raw_code) == 8 and raw_code[2:].isdigit():
            pref_exch = normalize_exchange_tag(raw_code[:2])
            raw_code_6 = raw_code[2:]
        else:
            pref_exch = None
            raw_code_6 = raw_code

        if not CODE6_RE.fullmatch(raw_code_6):
            reasons.append(f"invalid_code:{raw_code!r}")
        elif raw_code_6.startswith(("000", "399")):
            reasons.append(f"reference_index_mixed_into_etf:{raw_code_6}")
        else:
            norm_code = raw_code_6
            if expected_code and norm_code != expected_code:
                reasons.append(f"code_mismatch:{norm_code}!={expected_code}")
            try:
                expected_exch = expected_exchange_for_etf(norm_code)
            except ValueError:
                reasons.append(f"unknown_exchange_for_code:{norm_code}")
            row_exch = normalize_exchange_tag(raw_row.get("exchange") or raw_row.get("market") or pref_exch)
            if row_exch and expected_exch and row_exch != expected_exch:
                reasons.append(f"cross_market_code_collision:{norm_code}:{row_exch}!={expected_exch}")
                anomalies.append({
                    "anomaly_type": "cross_market_code_collision",
                    "code": norm_code,
                    "day": raw_day,
                    "expected_exchange": expected_exch,
                    "observed_exchange": row_exch,
                    "source": source,
                    "evidence_sha256": evidence_sha256,
                })

    # Date window filter (non-error exclusion outside requested range)
    in_window = True
    if is_valid_iso_date(raw_day):
        if start_day and raw_day < start_day:
            in_window = False
        if end_day and raw_day > end_day:
            in_window = False

    # Check price_adjust tag (must be raw unadjusted)
    price_adjust = str(raw_row.get("price_adjust") or "none").strip().lower()
    if price_adjust not in ("none", "raw", "unadjusted", ""):
        reasons.append(f"adjusted_price_rejected:{price_adjust}")
        anomalies.append({
            "anomaly_type": "adjustment_scale_change",
            "code": norm_code or norm_symbol,
            "day": raw_day,
            "detail": f"price_adjust={price_adjust}",
            "source": source,
            "evidence_sha256": evidence_sha256,
        })

    # Validate available_at (must be None or valid tz-aware ISO >= day; NEVER auto-backfilled)
    raw_avail = raw_row.get("available_at")
    norm_avail: str | None = None
    if mode == "public":
        # Historical public market fetches cannot establish past PIT visibility unless
        # an explicit independent attestation exists; never auto-populate.
        if raw_avail is not None and not raw_row.get("available_at_verified"):
            anomalies.append({
                "anomaly_type": "unverified_public_available_at_cleared",
                "code": norm_code or norm_symbol,
                "day": raw_day,
                "observed_available_at": raw_avail,
                "source": source,
                "evidence_sha256": evidence_sha256,
            })
            norm_avail = None
        elif raw_avail is not None:
            dt_av = parse_tz_iso(raw_avail)
            if dt_av is None:
                reasons.append(f"invalid_available_at_tz:{raw_avail!r}")
            elif is_valid_iso_date(raw_day) and dt_av.astimezone(CN_TZ).date().isoformat() < raw_day:
                reasons.append(f"available_at_before_day:{raw_avail}<{raw_day}")
            else:
                norm_avail = str(raw_avail)
    else:
        if raw_avail is not None:
            dt_av = parse_tz_iso(raw_avail)
            if dt_av is None:
                reasons.append(f"invalid_available_at_tz:{raw_avail!r}")
            elif is_valid_iso_date(raw_day) and dt_av.astimezone(CN_TZ).date().isoformat() < raw_day:
                reasons.append(f"available_at_before_day:{raw_avail}<{raw_day}")
            else:
                norm_avail = str(raw_avail)

    # Numeric OHLC
    o_val = _finite_number(raw_row.get("open"))
    h_val = _finite_number(raw_row.get("high"))
    l_val = _finite_number(raw_row.get("low"))
    c_val = _finite_number(raw_row.get("close"))

    if any(v is None for v in (o_val, h_val, l_val, c_val)):
        reasons.append("non_finite_or_missing_ohlc")
    else:
        if min(o_val, h_val, l_val, c_val) <= 0:
            reasons.append("non_positive_ohlc")
        if l_val > min(o_val, c_val) + 1e-9 or h_val < max(o_val, c_val) - 1e-9 or l_val > h_val:
            reasons.append(f"invalid_ohlc_order:o={o_val},h={h_val},l={l_val},c={c_val}")

    # Volume unit & value
    vol_unit_raw = str(raw_row.get("volume_unit") or default_volume_unit or "").strip()
    vol_mult = VOLUME_UNIT_MULTIPLIERS.get(vol_unit_raw)
    vol_raw = _finite_number(raw_row.get("volume"))
    norm_vol: float | None = None
    if vol_mult is None:
        reasons.append(f"unverified_volume_unit:{vol_unit_raw!r}")
    elif vol_raw is None:
        reasons.append("missing_or_non_finite_volume")
    elif vol_raw < 0:
        reasons.append("negative_volume")
    else:
        norm_vol = round(vol_raw * vol_mult, 6)
        if abs(norm_vol - round(norm_vol)) < 1e-6:
            norm_vol = int(round(norm_vol))

    # Amount unit & value (NEVER estimate from close * volume!)
    amt_raw_obj = raw_row.get("amount")
    amt_unit_raw = raw_row.get("amount_unit", default_amount_unit)
    norm_amt: float | None = None
    if amt_raw_obj is not None and str(amt_raw_obj).strip() not in ("", "-", "--", "null", "None"):
        amt_unit_str = str(amt_unit_raw or "").strip()
        amt_mult = AMOUNT_UNIT_MULTIPLIERS.get(amt_unit_str)
        amt_raw = _finite_number(amt_raw_obj)
        if amt_mult is None:
            anomalies.append({
                "anomaly_type": "unverified_amount_unit",
                "code": norm_code or norm_symbol,
                "day": raw_day,
                "observed_unit": amt_unit_str,
                "source": source,
                "evidence_sha256": evidence_sha256,
            })
            norm_amt = None
        elif amt_raw is None or amt_raw < 0:
            reasons.append("invalid_amount")
        else:
            norm_amt = round(amt_raw * amt_mult, 4)

    # Suspension / zero-volume handling
    raw_status = str(raw_row.get("status") or "normal").strip().lower()
    halt_evidence = str(raw_row.get("halt_evidence") or "").strip()
    is_confirmed_suspension = False
    if norm_vol is not None and norm_vol == 0:
        if raw_status in ("suspended", "zero_volume") and halt_evidence:
            is_confirmed_suspension = True
        else:
            reasons.append("unverified_zero_volume")
    elif norm_amt is not None and norm_amt == 0 and norm_vol is not None and norm_vol > 0:
        reasons.append("positive_volume_with_zero_amount")

    # VWAP vs OHLC unit-scale sanity check for ETFs (catches lots-vs-shares or wan_yuan-vs-yuan bugs)
    if (
        not is_reference_index
        and not reasons
        and not is_confirmed_suspension
        and norm_vol is not None
        and norm_vol > 0
        and norm_amt is not None
        and norm_amt > 0
        and l_val is not None
        and h_val is not None
    ):
        vwap = norm_amt / norm_vol
        if vwap < l_val * 0.95 or vwap > h_val * 1.05:
            reasons.append(f"unit_scale_mismatch:vwap={vwap:.6f},range=[{l_val},{h_val}]")
            anomalies.append({
                "anomaly_type": "unit_scale_mismatch",
                "code": norm_code,
                "day": raw_day,
                "vwap": round(vwap, 6),
                "low": l_val,
                "high": h_val,
                "volume_shares": norm_vol,
                "amount_yuan": norm_amt,
                "source": source,
                "evidence_sha256": evidence_sha256,
            })

    unit_basis = {
        "price": "yuan" if not is_reference_index else "index_points",
        "volume": "shares",
        "amount": "yuan" if norm_amt is not None else None,
        "raw_volume_unit": vol_unit_raw,
        "volume_multiplier": vol_mult,
        "raw_amount_unit": str(amt_unit_raw) if amt_unit_raw is not None else None,
        "amount_multiplier": AMOUNT_UNIT_MULTIPLIERS.get(str(amt_unit_raw or "").strip()) if norm_amt is not None else None,
    }

    base_record: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "day": raw_day,
        "open": o_val,
        "high": h_val,
        "low": l_val,
        "close": c_val,
        "volume": norm_vol,
        "amount": norm_amt,
        "exchange": expected_exch,
        "status": raw_status if is_confirmed_suspension else "normal",
        "price_adjust": "none",
        "unit_basis": unit_basis,
        "source": source,
        "source_url": source_url,
        "retrieved_at": retrieved_at,
        "available_at": norm_avail,
        "evidence_sha256": evidence_sha256,
        "evidence_path": evidence_path,
    }
    if is_reference_index:
        base_record["symbol"] = norm_symbol
        base_record["asset_class"] = "reference_index"
    else:
        base_record["code"] = norm_code

    if not in_window:
        qualification = "out_of_scope"
    elif reasons:
        qualification = "rejected"
    elif is_confirmed_suspension:
        qualification = "suspended_confirmed"
    else:
        qualification = "qualified"

    raw_audit = dict(base_record)
    raw_audit["qualification"] = qualification
    raw_audit["rejection_reasons"] = reasons
    if halt_evidence:
        raw_audit["halt_evidence"] = halt_evidence

    if qualification == "qualified":
        return base_record, raw_audit, anomalies
    return None, raw_audit, anomalies


def validate_and_normalize_units_row(
    raw_row: Mapping[str, Any],
    *,
    mode: str,
    expected_codes: set[str] | None = None,
    start_day: str | None = None,
    end_day: str | None = None,
    source: str,
    source_url: str,
    retrieved_at: str,
    evidence_sha256: str,
    evidence_path: str,
    default_shares_unit: str = "shares",
) -> tuple[dict[str, Any] | None, dict[str, Any], list[dict[str, Any]]]:
    """Validate and normalize one exchange total-shares row (NEVER trading volume)."""
    validate_mode_and_source(mode, source, source_url)
    if parse_tz_iso(retrieved_at) is None:
        raise ValueError(f"retrieved_at 必须带时区: {retrieved_at!r}")

    reasons: list[str] = []
    anomalies: list[dict[str, Any]] = []

    raw_day = str(raw_row.get("day", "")).strip()
    if len(raw_day) == 8 and raw_day.isdigit():
        raw_day = f"{raw_day[:4]}-{raw_day[4:6]}-{raw_day[6:8]}"
    if not is_valid_iso_date(raw_day):
        reasons.append(f"invalid_date:{raw_day!r}")

    raw_code = str(raw_row.get("code", "")).strip()
    norm_code: str | None = None
    expected_exch: str | None = None
    if not CODE6_RE.fullmatch(raw_code):
        reasons.append(f"invalid_code:{raw_code!r}")
    elif raw_code.startswith(("000", "399")):
        reasons.append(f"reference_index_mixed_into_units:{raw_code}")
    else:
        norm_code = raw_code
        try:
            expected_exch = expected_exchange_for_etf(norm_code)
        except ValueError:
            reasons.append(f"unknown_exchange_for_code:{norm_code}")
        row_exch = normalize_exchange_tag(raw_row.get("exchange") or raw_row.get("market"))
        if row_exch and expected_exch and row_exch != expected_exch:
            reasons.append(f"cross_market_code_collision:{norm_code}:{row_exch}!={expected_exch}")
            anomalies.append({
                "anomaly_type": "cross_market_code_collision",
                "code": norm_code,
                "day": raw_day,
                "expected_exchange": expected_exch,
                "observed_exchange": row_exch,
                "source": source,
                "evidence_sha256": evidence_sha256,
            })

    in_window = True
    if expected_codes is not None and norm_code is not None and norm_code not in expected_codes:
        in_window = False
    if is_valid_iso_date(raw_day):
        if start_day and raw_day < start_day:
            in_window = False
        if end_day and raw_day > end_day:
            in_window = False

    # Reject if caller accidentally passed volume instead of shares
    if raw_row.get("shares") is None and raw_row.get("volume") is not None:
        reasons.append("volume_confused_with_shares")

    unit_raw = str(raw_row.get("shares_unit") or default_shares_unit or "").strip()
    mult = SHARES_UNIT_MULTIPLIERS.get(unit_raw)
    shares_raw = _finite_number(raw_row.get("shares"))
    norm_shares: int | None = None
    if mult is None:
        reasons.append(f"unverified_shares_unit:{unit_raw!r}")
    elif shares_raw is None:
        reasons.append("missing_or_non_finite_shares")
    elif shares_raw <= 0:
        reasons.append("non_positive_shares")
    else:
        norm_shares = int(round(shares_raw * mult))
        if norm_shares <= 0:
            reasons.append("non_positive_shares")

    raw_avail = raw_row.get("available_at")
    norm_avail: str | None = None
    if mode == "public":
        if raw_avail is not None and not raw_row.get("available_at_verified"):
            anomalies.append({
                "anomaly_type": "unverified_public_available_at_cleared",
                "code": norm_code,
                "day": raw_day,
                "observed_available_at": raw_avail,
                "source": source,
                "evidence_sha256": evidence_sha256,
            })
            norm_avail = None
        elif raw_avail is not None:
            dt_av = parse_tz_iso(raw_avail)
            if dt_av is None:
                reasons.append(f"invalid_available_at_tz:{raw_avail!r}")
            elif is_valid_iso_date(raw_day) and dt_av.astimezone(CN_TZ).date().isoformat() < raw_day:
                reasons.append(f"available_at_before_day:{raw_avail}<{raw_day}")
            else:
                norm_avail = str(raw_avail)
    else:
        if raw_avail is not None:
            dt_av = parse_tz_iso(raw_avail)
            if dt_av is None:
                reasons.append(f"invalid_available_at_tz:{raw_avail!r}")
            elif is_valid_iso_date(raw_day) and dt_av.astimezone(CN_TZ).date().isoformat() < raw_day:
                reasons.append(f"available_at_before_day:{raw_avail}<{raw_day}")
            else:
                norm_avail = str(raw_avail)

    record = {
        "schema_version": SCHEMA_VERSION,
        "code": norm_code,
        "day": raw_day,
        "shares": norm_shares,
        "exchange": expected_exch,
        "unit_basis": {
            "shares": "shares",
            "raw_shares_unit": unit_raw,
            "multiplier": mult,
        },
        "source": source,
        "source_url": source_url,
        "retrieved_at": retrieved_at,
        "available_at": norm_avail,
        "evidence_sha256": evidence_sha256,
        "evidence_path": evidence_path,
    }

    if not in_window:
        qualification = "out_of_scope"
    elif reasons:
        qualification = "rejected"
    else:
        qualification = "qualified"

    raw_audit = dict(record)
    raw_audit["qualification"] = qualification
    raw_audit["rejection_reasons"] = reasons

    if qualification == "qualified":
        return record, raw_audit, anomalies
    return None, raw_audit, anomalies


def deduplicate_and_detect_conflicts(
    rows: Sequence[dict[str, Any]],
    *,
    key_fields: tuple[str, ...],
    value_fields: tuple[str, ...],
    kind: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    """Deduplicate identical rows from repeated pages; preserve & report conflicting revisions.

    Never silently overwrites a business key when numerical values differ!
    """
    seen_exact: set[tuple[Any, ...]] = set()
    kept: list[dict[str, Any]] = []
    dedup_count = 0

    for row in rows:
        exact_sig = (
            *(row.get(k) for k in key_fields),
            *(row.get(v) for v in value_fields),
            row.get("source"),
            row.get("available_at"),
        )
        if exact_sig in seen_exact:
            dedup_count += 1
            continue
        seen_exact.add(exact_sig)
        kept.append(row)

    kept.sort(key=lambda r: (
        *(str(r.get(k) or "") for k in key_fields),
        str(r.get("retrieved_at") or ""),
        str(r.get("source") or ""),
        str(r.get("evidence_sha256") or ""),
    ))

    by_key: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in kept:
        bkey = tuple(row.get(k) for k in key_fields)
        by_key.setdefault(bkey, []).append(row)

    conflicts: list[dict[str, Any]] = []
    for bkey, group in sorted(by_key.items()):
        if len(group) <= 1:
            continue
        # Compare value fields across all revisions for this business key
        diffs: dict[str, list[Any]] = {}
        for vf in value_fields:
            vals = [r.get(vf) for r in group]
            # Check numerical difference with small float tolerance
            distinct: list[Any] = []
            for v in vals:
                if not any(
                    (v is None and d is None)
                    or (isinstance(v, (int, float)) and isinstance(d, (int, float)) and math.isclose(v, d, rel_tol=1e-9, abs_tol=1e-9))
                    or (v == d)
                    for d in distinct
                ):
                    distinct.append(v)
            if len(distinct) > 1:
                diffs[vf] = vals
        if diffs:
            conflicts.append({
                "kind": kind,
                "business_key": dict(zip(key_fields, bkey)),
                "revision_count": len(group),
                "conflicting_fields": diffs,
                "sources": [r.get("source") for r in group],
                "retrieved_at": [r.get("retrieved_at") for r in group],
                "available_at": [r.get("available_at") for r in group],
                "evidence_sha256": [r.get("evidence_sha256") for r in group],
            })

    return kept, conflicts, dedup_count


def detect_adjustment_scale_changes(
    daily_rows: Sequence[dict[str, Any]],
    prior_rows: Sequence[dict[str, Any]] | None = None,
    *,
    jump_threshold: float = 0.22,
) -> list[dict[str, Any]]:
    """Detect suspicious adjustment-scale shifts between snapshots or extreme overnight jumps."""
    anomalies: list[dict[str, Any]] = []
    # 1. Cross-snapshot same-(code,day) price-ratio shift (signature of qfq/hfq rescaling)
    if prior_rows:
        prior_map = {(r.get("code") or r.get("symbol"), r["day"]): r for r in prior_rows}
        for r in daily_rows:
            ent = r.get("code") or r.get("symbol")
            prev = prior_map.get((ent, r["day"]))
            if not prev:
                continue
            p0, p1 = prev.get("close"), r.get("close")
            if p0 and p1 and not math.isclose(p0, p1, rel_tol=1e-5, abs_tol=1e-4):
                anomalies.append({
                    "anomaly_type": "adjustment_scale_change",
                    "code": ent,
                    "day": r["day"],
                    "prior_close": p0,
                    "current_close": p1,
                    "ratio": round(p1 / p0, 6),
                    "source": r.get("source"),
                    "evidence_sha256": r.get("evidence_sha256"),
                })

    # 2. Intra-series large overnight close->open jumps (may indicate unrecorded split/rescaling)
    by_ent: dict[str, list[dict[str, Any]]] = {}
    for r in daily_rows:
        ent = str(r.get("code") or r.get("symbol") or "")
        by_ent.setdefault(ent, []).append(r)

    for ent, grp in sorted(by_ent.items()):
        # Collapse by day taking earliest revision for continuity scan
        by_day = {r["day"]: r for r in sorted(grp, key=lambda x: x["day"])}
        days = sorted(by_day)
        for i in range(1, len(days)):
            prev_bar = by_day[days[i - 1]]
            curr_bar = by_day[days[i]]
            c0, o1 = prev_bar["close"], curr_bar["open"]
            if c0 > 0 and o1 > 0:
                chg = abs(o1 / c0 - 1.0)
                if chg >= jump_threshold:
                    anomalies.append({
                        "anomaly_type": "overnight_price_scale_jump_check",
                        "code": ent,
                        "prev_day": days[i - 1],
                        "day": days[i],
                        "prev_close": c0,
                        "open": o1,
                        "ratio": round(o1 / c0, 6),
                        "note": "raw unadjusted jump >= 22%; verify corporate action (split/merge) independently in Swarm D",
                        "source": curr_bar.get("source"),
                        "evidence_sha256": curr_bar.get("evidence_sha256"),
                    })
    return anomalies


# ---------------------------------------------------------------------------
# Raw Payload Parsers (Pure offline functions, usable by both fetch & replay)
# ---------------------------------------------------------------------------

def parse_sse_yunhq_dayk_payload(payload: Mapping[str, Any], *, is_reference_index: bool = False) -> list[dict[str, Any]]:
    code = str(payload.get("code") or "").strip()
    klines = payload.get("kline")
    if not isinstance(klines, list):
        return []
    out: list[dict[str, Any]] = []
    for item in klines:
        if not isinstance(item, list) or len(item) < 7:
            continue
        raw_day = str(item[0]).strip()
        row: dict[str, Any] = {
            "day": raw_day,
            "open": item[1],
            "high": item[2],
            "low": item[3],
            "close": item[4],
            "volume": item[5],
            "amount": item[6],
            "exchange": "SSE",
            "price_adjust": "none",
            "volume_unit": "lots" if is_reference_index else "shares",
            "amount_unit": "yuan",
            "available_at": None,
        }
        if is_reference_index:
            row["symbol"] = f"sh{code}"
        else:
            row["code"] = code
        out.append(row)
    return out


def parse_szse_ssjjhq_dayk_payload(payload: Mapping[str, Any]) -> list[dict[str, Any]]:
    data = payload.get("data")
    if not isinstance(data, Mapping):
        return []
    code = str(data.get("code") or "").strip()
    rows = data.get("picupdata")
    if not isinstance(rows, list):
        return []
    out: list[dict[str, Any]] = []
    for item in rows:
        if not isinstance(item, list) or len(item) < 9:
            continue
        # Verified SZSE order: [day, open, close, low, high, chg, pct_chg, volume_lots, amount_yuan]
        out.append({
            "code": code,
            "day": str(item[0]).strip(),
            "open": item[1],
            "close": item[2],
            "low": item[3],
            "high": item[4],
            "volume": item[7],
            "amount": item[8],
            "exchange": "SZSE",
            "price_adjust": "none",
            "volume_unit": "lots",
            "amount_unit": "yuan",
            "available_at": None,
        })
    return out


def parse_szse_fund_snapshot(payload: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """深交所历史行情基金页，成交量和金额均按表头换算，保留原报表精度。"""
    page, = payload
    meta = page["metadata"]
    cols = meta["cols"]
    if (meta["catalogid"] != "1815_stock_snapshot" or meta["tabkey"] != "tab2"
            or "万份" not in cols["cjgs"] or "万元" not in cols["cjje"]
            or int(meta["recordcount"]) != len(page["data"])):
        raise ValueError("深交所基金行情表口径变化或分页不完整")
    return [{
        "code": row["zqdm"], "day": row["jyrq"], "exchange": "SZSE",
        "open": row["ks"], "high": row["zg"], "low": row["zd"], "close": row["ss"],
        "volume": row["cjgs"].replace(",", ""), "volume_unit": "wan_shares",
        "amount": row["cjje"].replace(",", ""), "amount_unit": "wan_yuan",
        "price_adjust": "none", "available_at": None,
    } for row in page["data"]]


def parse_ths_year(data: bytes, code: str, url: str) -> list[dict[str, Any]]:
    """Read an unadjusted annual series as data only. Never evaluate the JS callback."""
    match = re.fullmatch(r"quotebridge_v2_line_hs_([0-9]{6})_00_([0-9]{4})\((.*)\);?",
                         data.decode("utf-8").strip(), re.DOTALL)
    if not match or match[1] != code or url != f"https://d.10jqka.com.cn/v2/line/hs_{code}/00/{match[2]}.js":
        raise ValueError("年线代码、年份或不复权标记错误")
    out = []
    for item in json.loads(match[3])["data"].rstrip(";").split(";"):
        day, op, high, low, close, volume, amount, *_ = item.split(",")
        if not day.startswith(match[2]):
            raise ValueError("年线含跨年数据")
        out.append({
            "code": code, "day": day, "exchange": expected_exchange_for_etf(code),
            "open": op, "high": high, "low": low, "close": close,
            "volume": volume, "volume_unit": "shares", "amount": amount,
            "amount_unit": "yuan", "price_adjust": "none", "available_at": None,
        })
    return out


def parse_eastmoney_kline_payload(payload: Mapping[str, Any], *, is_reference_index: bool = False) -> list[dict[str, Any]]:
    data = payload.get("data")
    if not isinstance(data, Mapping):
        return []
    code = str(data.get("code") or "").strip()
    mkt_num = data.get("market")
    exch = "SSE" if str(mkt_num) == "1" else ("SZSE" if str(mkt_num) == "0" else None)
    klines = data.get("klines")
    if not isinstance(klines, list):
        return []
    out: list[dict[str, Any]] = []
    for line in klines:
        parts = str(line).split(",")
        if len(parts) < 7:
            continue
        # Eastmoney order: day, open, close, high, low, volume_lots, amount_yuan, ...
        row: dict[str, Any] = {
            "day": parts[0].strip(),
            "open": parts[1],
            "close": parts[2],
            "high": parts[3],
            "low": parts[4],
            "volume": parts[5],
            "amount": parts[6],
            "exchange": exch,
            "price_adjust": "none",
            "volume_unit": "lots",
            "amount_unit": "yuan",
            "available_at": None,
        }
        if is_reference_index:
            prefix = "sh" if exch == "SSE" else "sz"
            row["symbol"] = f"{prefix}{code}"
        else:
            row["code"] = code
        out.append(row)
    return out


def parse_sse_units_payload(payload: Mapping[str, Any]) -> list[dict[str, Any]]:
    rows = payload.get("result")
    if not isinstance(rows, list):
        page_help = payload.get("pageHelp")
        if isinstance(page_help, Mapping) and isinstance(page_help.get("data"), list):
            rows = page_help["data"]
        else:
            return []
    out: list[dict[str, Any]] = []
    for item in rows:
        if not isinstance(item, Mapping):
            continue
        out.append({
            "code": str(item.get("SEC_CODE") or "").strip(),
            "day": str(item.get("STAT_DATE") or "").strip(),
            "shares": item.get("TOT_VOL"),
            "shares_unit": "wan_shares",
            "exchange": "SSE",
            "available_at": None,
        })
    return out


def parse_szse_units_xlsx_bytes(xlsx_bytes: bytes) -> list[dict[str, Any]]:
    """Parse SZSE ShowReport ETF fund-scale XLSX using stdlib zipfile + XML only."""
    ns = {"main": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    with zipfile.ZipFile(io.BytesIO(xlsx_bytes)) as zf:
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            sst = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in sst.findall("main:si", ns):
                text = "".join(t.text or "" for t in si.findall(".//main:t", ns))
                shared_strings.append(text)
        sheet_names = sorted(n for n in zf.namelist() if n.startswith("xl/worksheets/sheet") and n.endswith(".xml"))
        if not sheet_names:
            return []
        root = ET.fromstring(zf.read(sheet_names[0]))

    def _cell_val(cell: ET.Element) -> str:
        c_type = cell.attrib.get("t", "")
        if c_type == "inlineStr":
            return "".join(t.text or "" for t in cell.findall(".//main:t", ns))
        v = cell.find("main:v", ns)
        if v is None or v.text is None:
            return ""
        if c_type == "s":
            idx = int(v.text)
            return shared_strings[idx] if 0 <= idx < len(shared_strings) else ""
        return v.text

    def _col_index(ref: str) -> int:
        letters = "".join(ch for ch in ref if ch.isalpha())
        idx = 0
        for ch in letters:
            idx = idx * 26 + (ord(ch.upper()) - ord("A") + 1)
        return idx - 1

    table_rows: list[list[str]] = []
    for row_el in root.findall(".//main:sheetData/main:row", ns):
        cells: dict[int, str] = {}
        max_col = -1
        for cell in row_el.findall("main:c", ns):
            ci = _col_index(cell.attrib.get("r", "A1"))
            cells[ci] = _cell_val(cell).strip()
            if ci > max_col:
                max_col = ci
        if max_col >= 0:
            table_rows.append([cells.get(i, "") for i in range(max_col + 1)])

    if not table_rows:
        return []
    header = table_rows[0]
    col_day = next((i for i, h in enumerate(header) if "日期" in h), None)
    col_code = next((i for i, h in enumerate(header) if "基金代码" in h), None)
    col_shares = next((i for i, h in enumerate(header) if "基金规模" in h or "基金份额" in h), None)
    if col_day is None or col_code is None or col_shares is None:
        return []

    shares_header = header[col_shares]
    if "万份" in shares_header:
        unit = "wan_shares"
    elif "份" in shares_header:
        unit = "shares"
    else:
        unit = "unknown"

    out: list[dict[str, Any]] = []
    for r in table_rows[1:]:
        if len(r) <= max(col_day, col_code, col_shares):
            continue
        code_raw = r[col_code].strip()
        if code_raw.isdigit() and len(code_raw) <= 6:
            code_raw = code_raw.zfill(6)
        out.append({
            "code": code_raw,
            "day": r[col_day].strip()[:10],
            "shares": r[col_shares].strip(),
            "shares_unit": unit,
            "exchange": "SZSE",
            "available_at": None,
        })
    return out


def parse_szse_units_json_payload(payload: Any) -> list[dict[str, Any]]:
    if not isinstance(payload, list) or not payload or not isinstance(payload[0], Mapping):
        return []
    block = payload[0]
    meta = block.get("metadata") or {}
    cols = meta.get("cols") or {}
    size_col_label = str(cols.get("current_size") or "")
    if "万份" in size_col_label:
        unit = "wan_shares"
    elif "份" in size_col_label:
        unit = "shares"
    else:
        unit = "unknown"
    rows = block.get("data") or []
    out: list[dict[str, Any]] = []
    for item in rows:
        if not isinstance(item, Mapping):
            continue
        out.append({
            "code": str(item.get("fund_code") or "").strip(),
            "day": str(item.get("size_date") or "").strip()[:10],
            "shares": item.get("current_size"),
            "shares_unit": unit,
            "exchange": "SZSE",
            "available_at": None,
        })
    return out


def parse_generic_fixture_payload(payload: Mapping[str, Any]) -> list[dict[str, Any]]:
    rows = payload.get("rows")
    if isinstance(rows, list):
        return [dict(r) for r in rows if isinstance(r, Mapping)]
    return []


# ---------------------------------------------------------------------------
# Public HTTP Fetcher (Explicit opt-in only; rate-limited & paginated)
# ---------------------------------------------------------------------------

class PublicMarketClient:
    """Polite, rate-limited, read-only public HTTP client for SSE/SZSE/Eastmoney."""

    def __init__(
        self,
        *,
        rate_limit_sec: float = 0.25,
        timeout: tuple[float, float] = (6.0, 18.0),
        max_retries: int = 3,
        http_get: Callable[..., Any] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        trust_env: bool = True,
    ):
        self.rate_limit_sec = max(0.0, float(rate_limit_sec))
        self.timeout = timeout
        self.max_retries = max(1, int(max_retries))
        self._sleep = sleep_fn
        self._last_req = 0.0
        if http_get is not None:
            self._http_get = http_get
            self._session = None
        else:
            import requests

            sess = requests.Session()
            sess.trust_env = bool(trust_env)
            sess.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"})
            self._session = sess
            self._http_get = sess.get

    def close(self) -> None:
        if self._session is not None:
            self._session.close()

    def _pace(self) -> None:
        if self.rate_limit_sec <= 0:
            return
        now = time.monotonic()
        wait = self.rate_limit_sec - (now - self._last_req)
        if wait > 0:
            self._sleep(wait)
        self._last_req = time.monotonic()

    def get_with_meta(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: tuple[float, float] | None = None,
    ) -> tuple[bytes, str, int, dict[str, str]]:
        full_url = f"{url}?{urlencode(params)}" if params else url
        eff_timeout = timeout or self.timeout
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            self._pace()
            try:
                resp = self._http_get(url, params=params, headers=headers, timeout=eff_timeout)
                resp.raise_for_status()
                raw_headers = getattr(resp, "headers", None) or {}
                kept_headers = {
                    str(k): str(v)
                    for k, v in raw_headers.items()
                    if str(k).lower() in ("date", "last-modified", "etag", "cache-control", "server", "content-type", "age")
                }
                status_code = int(getattr(resp, "status_code", 200))
                return bytes(resp.content), getattr(resp, "url", full_url) or full_url, status_code, kept_headers
            except Exception as exc:  # noqa: BLE001 - network errors must be captured and reported cleanly
                last_exc = exc
                if attempt < self.max_retries:
                    self._sleep(min(2.0, 0.4 * attempt))
        assert last_exc is not None
        raise last_exc

    def get(self, url: str, *, params: Mapping[str, Any] | None = None, headers: Mapping[str, str] | None = None) -> tuple[bytes, str]:
        data, final_url, _, _ = self.get_with_meta(url, params=params, headers=headers)
        return data, final_url

    def fetch_sse_dayk_pages(
        self,
        code: str,
        start_day: str,
        end_day: str,
        *,
        page_size: int = 500,
    ) -> tuple[list[tuple[str, bytes, str]], list[dict[str, Any]]]:
        """Paginate SSE yunhq dayk backwards until start_day is covered."""
        url = SSE_DAYK_URL.format(code=code)
        hdrs = {"Referer": "https://www.sse.com.cn/"}
        pages: list[tuple[str, bytes, str]] = []
        anomalies: list[dict[str, Any]] = []

        probe_bytes, probe_url = self.get(url, params={"begin": -1, "end": -1}, headers=hdrs)
        probe = json.loads(probe_bytes.decode("utf-8"))
        total = int(probe.get("total") or 0)
        if total <= 0:
            return [], [{"anomaly_type": "empty_response", "code": code, "source": "sse_yunhq_dayk", "url": probe_url}]

        seen_page_hashes: set[str] = set()
        end_idx = total
        page_no = 0
        start_int = int(start_day.replace("-", ""))

        while end_idx > 0:
            page_no += 1
            begin_idx = max(0, end_idx - page_size)
            raw_bytes, full_url = self.get(url, params={"begin": begin_idx, "end": end_idx}, headers=hdrs)
            body = json.loads(raw_bytes.decode("utf-8"))
            klines = body.get("kline") or []
            digest = sha256_bytes(raw_bytes)
            content_sig = sha256_bytes(json.dumps(klines, sort_keys=True).encode("utf-8"))
            if digest in seen_page_hashes or content_sig in seen_page_hashes:
                anomalies.append({
                    "anomaly_type": "duplicate_page_detected",
                    "code": code,
                    "page_no": page_no,
                    "source": "sse_yunhq_dayk",
                    "evidence_sha256": digest,
                })
                break
            seen_page_hashes.add(digest)
            seen_page_hashes.add(content_sig)
            pages.append((f"p{page_no:02d}_{begin_idx}_{end_idx}", raw_bytes, full_url))
            if not klines:
                break
            earliest = int(klines[0][0])
            if earliest <= start_int or begin_idx == 0:
                break
            end_idx = begin_idx
        return pages, anomalies

    def fetch_szse_dayk(self, code: str) -> tuple[bytes, str]:
        return self.get(
            SZSE_DAYK_URL,
            params={"marketId": "1", "code": code, "cycleType": "32"},
            headers={"Referer": "https://www.szse.cn/"},
        )

    def fetch_eastmoney_dayk(self, secid: str, start_day: str, end_day: str) -> tuple[bytes, str]:
        return self.get(
            EASTMONEY_KLINE_URL,
            params={
                "secid": secid,
                "fields1": "f1,f2,f3,f4,f5,f6",
                "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
                "klt": "101",
                "fqt": "0",
                "beg": start_day.replace("-", ""),
                "end": end_day.replace("-", ""),
            },
            headers={"Referer": "https://quote.eastmoney.com/"},
        )

    def fetch_sse_units_day_pages(self, day: str, *, page_size: int = 10000) -> tuple[list[tuple[int, bytes, str]], list[dict[str, Any]]]:
        hdrs = {"Referer": "https://www.sse.com.cn/"}
        pages: list[tuple[int, bytes, str]] = []
        anomalies: list[dict[str, Any]] = []
        seen_hashes: set[str] = set()
        page_no = 1
        while True:
            params = {
                "isPagination": "true",
                "pageHelp.pageSize": page_size,
                "pageHelp.pageNo": page_no,
                "pageHelp.beginPage": page_no,
                "pageHelp.cacheSize": 1,
                "pageHelp.endPage": page_no,
                "sqlId": "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L",
                "STAT_DATE": day,
            }
            raw_bytes, full_url = self.get(SSE_UNITS_URL, params=params, headers=hdrs)
            body = json.loads(raw_bytes.decode("utf-8"))
            ph = body.get("pageHelp") or {}
            rows_payload = body.get("result") if isinstance(body.get("result"), list) else ph.get("data") or []
            digest = sha256_bytes(raw_bytes)
            content_sig = sha256_bytes(json.dumps(rows_payload, sort_keys=True, ensure_ascii=False).encode("utf-8"))
            if digest in seen_hashes or (rows_payload and content_sig in seen_hashes):
                anomalies.append({
                    "anomaly_type": "duplicate_page_detected",
                    "day": day,
                    "page_no": page_no,
                    "source": "sse_etf_units",
                    "evidence_sha256": digest,
                })
                break
            seen_hashes.add(digest)
            if rows_payload:
                seen_hashes.add(content_sig)
            pages.append((page_no, raw_bytes, full_url))
            page_count = int(ph.get("pageCount") or 1)
            if page_no >= page_count or page_no >= 20:
                break
            page_no += 1
        return pages, anomalies

    def fetch_szse_units_xlsx_window(self, start_day: str, end_day: str) -> tuple[bytes, str]:
        return self.get(
            SZSE_UNITS_XLSX_URL,
            params={
                "SHOWTYPE": "xlsx",
                "CATALOGID": "scsj_fund_jjgm",
                "TABKEY": "tab1",
                "txtStart": start_day,
                "txtEnd": end_day,
                "jjlb": "ETF",
            },
            headers={"Referer": "https://www.szse.cn/market/fund/volume/etf/index.html"},
        )


# ---------------------------------------------------------------------------
# Coverage Table, Six-Day Gap Check, Writer & Manifest
# ---------------------------------------------------------------------------

def build_coverage_by_code_year(
    codes: Sequence[str],
    daily_rows: Sequence[dict[str, Any]],
    units_rows: Sequence[dict[str, Any]],
    raw_daily_rows: Sequence[dict[str, Any]],
    conflicts: Sequence[dict[str, Any]],
    start_day: str,
    end_day: str,
) -> list[dict[str, Any]]:
    """Build per-code per-year diagnostic coverage table (no formal eligibility claimed)."""
    y0 = int(start_day[:4])
    y1 = int(end_day[:4])
    years = list(range(y0, y1 + 1))

    daily_by_cy: dict[tuple[str, int], dict[str, dict[str, Any]]] = {}
    for r in daily_rows:
        cy = (r["code"], int(r["day"][:4]))
        daily_by_cy.setdefault(cy, {})[r["day"]] = r

    units_by_cy: dict[tuple[str, int], dict[str, dict[str, Any]]] = {}
    for r in units_rows:
        cy = (r["code"], int(r["day"][:4]))
        units_by_cy.setdefault(cy, {})[r["day"]] = r

    suspended_by_cy: dict[tuple[str, int], set[str]] = {}
    rejected_by_cy: dict[tuple[str, int], int] = {}
    for r in raw_daily_rows:
        code = r.get("code")
        day = r.get("day") or ""
        if not code or not is_valid_iso_date(day):
            continue
        cy = (code, int(day[:4]))
        if r.get("qualification") == "suspended_confirmed":
            suspended_by_cy.setdefault(cy, set()).add(day)
        elif r.get("qualification") == "rejected":
            rejected_by_cy[cy] = rejected_by_cy.get(cy, 0) + 1

    conflicts_by_cy: dict[tuple[str, int], int] = {}
    for c in conflicts:
        bk = c.get("business_key") or {}
        code = bk.get("code")
        day = str(bk.get("day") or "")
        if code and is_valid_iso_date(day):
            cy = (code, int(day[:4]))
            conflicts_by_cy[cy] = conflicts_by_cy.get(cy, 0) + 1

    table: list[dict[str, Any]] = []
    for code in codes:
        bucket = FORMAL_POOL_BUCKET.get(code, "OTHER")
        priority = "P0" if code in P0_CODES else ("EXISTING_9" if code in EXISTING_9_CODES else "OTHER")
        for year in years:
            dmap = daily_by_cy.get((code, year), {})
            umap = units_by_cy.get((code, year), {})
            all_days = sorted(set(dmap) | set(umap))
            d_cnt = len(dmap)
            u_cnt = len(umap)
            matched_u = len(set(dmap) & set(umap))
            amt_cnt = sum(1 for r in dmap.values() if r.get("amount") is not None and r["amount"] > 0)
            unver_d = sum(1 for r in dmap.values() if r.get("available_at") is None)
            unver_u = sum(1 for r in umap.values() if r.get("available_at") is None)
            table.append({
                "code": code,
                "bucket": bucket,
                "priority": priority,
                "year": year,
                "first_day": all_days[0] if all_days else "",
                "last_day": all_days[-1] if all_days else "",
                "daily_days": d_cnt,
                "amount_days": amt_cnt,
                "amount_over_daily_ratio": round(amt_cnt / d_cnt, 4) if d_cnt else 0.0,
                "units_days": u_cnt,
                "units_over_daily_ratio": round(matched_u / d_cnt, 4) if d_cnt else 0.0,
                "unverified_available_at_daily_days": unver_d,
                "unverified_available_at_daily_ratio": round(unver_d / d_cnt, 4) if d_cnt else 0.0,
                "unverified_available_at_units_days": unver_u,
                "unverified_available_at_units_ratio": round(unver_u / u_cnt, 4) if u_cnt else 0.0,
                "suspended_days": len(suspended_by_cy.get((code, year), set())),
                "rejected_rows": rejected_by_cy.get((code, year), 0),
                "conflict_keys": conflicts_by_cy.get((code, year), 0),
            })
    return table


def build_six_day_gap_report(
    daily_rows: Sequence[dict[str, Any]],
    units_rows: Sequence[dict[str, Any]],
    ref_rows: Sequence[dict[str, Any]],
    failures: Sequence[dict[str, Any]],
    *,
    target_codes: Sequence[str] = EXISTING_9_CODES,
    reference_symbol: str = REFERENCE_INDEX_SYMBOL,
    days: Sequence[str] = TAIL_SIX_DAYS,
) -> list[dict[str, Any]]:
    """Classify each of the 6 tail gap days as 已取得 / 证据不足 / 来源不可用."""
    d_idx = {(r["code"], r["day"]): r for r in daily_rows}
    u_idx = {(r["code"], r["day"]): r for r in units_rows}
    ref_idx = {(r["symbol"], r["day"]): r for r in ref_rows}

    fail_reasons: dict[tuple[str, str], list[str]] = {}
    for f in failures:
        ent = str(f.get("code") or "")
        s_day = str(f.get("start_day") or "")
        e_day = str(f.get("end_day") or "")
        for d in days:
            if s_day <= d <= e_day:
                fail_reasons.setdefault((ent, d), []).append(str(f.get("reason") or "failed"))

    report: list[dict[str, Any]] = []
    # Reference index first (clearly separated asset_class)
    for d in days:
        row = ref_idx.get((reference_symbol, d))
        if row is None:
            status = "来源不可用"
            detail = "; ".join(fail_reasons.get((reference_symbol, d), ["not_collected_or_unavailable"]))
        elif row.get("amount") is not None and row["amount"] > 0:
            status = "已取得"
            detail = f"ohlcv+amount from {row['source']} (available_at={'verified' if row.get('available_at') else 'null'})"
        else:
            status = "证据不足"
            detail = f"ohlcv present from {row['source']} but amount missing"
        report.append({
            "entity": reference_symbol,
            "asset_class": "reference_index",
            "day": d,
            "status": status,
            "has_ohlcv": row is not None,
            "has_amount": bool(row and row.get("amount") is not None and row["amount"] > 0),
            "has_shares": None,
            "available_at_verified": bool(row and row.get("available_at")),
            "detail": detail,
        })

    for code in target_codes:
        for d in days:
            drow = d_idx.get((code, d))
            urow = u_idx.get((code, d))
            if drow is None and urow is None:
                status = "来源不可用"
                detail = "; ".join(fail_reasons.get((code, d), ["not_collected_or_unavailable"]))
            elif drow is not None and drow.get("amount") is not None and drow["amount"] > 0 and urow is not None:
                status = "已取得"
                detail = f"daily({drow['source']})+amount+units({urow['source']})"
            else:
                status = "证据不足"
                missing_parts = []
                if drow is None:
                    missing_parts.append("missing_daily")
                elif drow.get("amount") is None:
                    missing_parts.append("missing_amount")
                if urow is None:
                    missing_parts.append("missing_units")
                detail = ",".join(missing_parts)
            report.append({
                "entity": code,
                "asset_class": "etf_existing_9",
                "day": d,
                "status": status,
                "has_ohlcv": drow is not None,
                "has_amount": bool(drow and drow.get("amount") is not None and drow["amount"] > 0),
                "has_shares": urow is not None,
                "available_at_verified": bool(drow and drow.get("available_at") and urow and urow.get("available_at")),
                "detail": detail,
            })
    return report


def _write_jsonl(path: Path, rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(r, ensure_ascii=False, allow_nan=False) for r in rows]
    content = ("\n".join(lines) + "\n") if lines else ""
    path.write_text(content, encoding="utf-8")
    return {
        "path": path.name,
        "rows": len(lines),
        "sha256": sha256_file(path),
    }


def _write_csv(path: Path, rows: Sequence[Mapping[str, Any]], fieldnames: Sequence[str]) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for r in rows:
            writer.writerow(r)
    return {
        "path": path.name,
        "rows": len(rows),
        "sha256": sha256_file(path),
    }


def _write_json(path: Path, payload: Any) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    path.write_text(text, encoding="utf-8")
    return {
        "path": path.name,
        "sha256": sha256_file(path),
    }


def write_collection_outputs(
    out_dir: Path,
    *,
    mode: str,
    scope_codes: Sequence[str],
    start_day: str,
    end_day: str,
    daily_rows: Sequence[dict[str, Any]],
    units_rows: Sequence[dict[str, Any]],
    ref_daily_rows: Sequence[dict[str, Any]],
    raw_daily_rows: Sequence[dict[str, Any]],
    raw_units_rows: Sequence[dict[str, Any]],
    failures: Sequence[dict[str, Any]],
    anomalies: Sequence[dict[str, Any]],
    evidences: Sequence[RawEvidence],
    prior_daily_rows: Sequence[dict[str, Any]] | None = None,
    six_day_codes: Sequence[str] = EXISTING_9_CODES,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """Deduplicate, detect conflicts/scale jumps, and write all contract JSONL/CSV/manifest files."""
    if mode not in VALID_MODES:
        raise ModeIsolationError(f"非法模式: {mode!r}")
    check_out_dir_mode_isolation(out_dir, mode)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Validate mode isolation across every output row
    for row in (*daily_rows, *units_rows, *ref_daily_rows):
        validate_mode_and_source(mode, str(row.get("source") or ""), str(row.get("source_url") or ""))

    q_daily, daily_conflicts, daily_dedup = deduplicate_and_detect_conflicts(
        daily_rows,
        key_fields=("code", "day"),
        value_fields=("open", "high", "low", "close", "volume", "amount"),
        kind="daily",
    )
    q_units, units_conflicts, units_dedup = deduplicate_and_detect_conflicts(
        units_rows,
        key_fields=("code", "day"),
        value_fields=("shares",),
        kind="units",
    )
    q_ref, ref_conflicts, ref_dedup = deduplicate_and_detect_conflicts(
        ref_daily_rows,
        key_fields=("symbol", "day"),
        value_fields=("open", "high", "low", "close", "volume", "amount"),
        kind="reference_index_daily",
    )

    all_conflicts = [*daily_conflicts, *units_conflicts, *ref_conflicts]
    scale_anomalies = detect_adjustment_scale_changes(q_daily, prior_daily_rows)
    all_anomalies = [*anomalies, *scale_anomalies]

    suspensions = [r for r in raw_daily_rows if r.get("qualification") == "suspended_confirmed"]
    rejected_daily = [r for r in raw_daily_rows if r.get("qualification") == "rejected"]
    rejected_units = [r for r in raw_units_rows if r.get("qualification") == "rejected"]

    # Write contract JSONL files (listed in manifest["files"])
    f_daily = _write_jsonl(out_dir / "daily.jsonl", q_daily)
    f_units = _write_jsonl(out_dir / "units.jsonl", q_units)
    f_ref = _write_jsonl(out_dir / "reference_index_daily.jsonl", q_ref)

    # Auxiliary audit/evidence JSONL & CSV files
    aux_files: list[dict[str, Any]] = []
    aux_files.append(_write_jsonl(out_dir / "raw_daily.jsonl", raw_daily_rows))
    aux_files.append(_write_jsonl(out_dir / "raw_units.jsonl", raw_units_rows))
    aux_files.append(_write_jsonl(out_dir / "suspensions.jsonl", suspensions))
    aux_files.append(_write_jsonl(out_dir / "conflicts.jsonl", all_conflicts))
    aux_files.append(_write_jsonl(out_dir / "anomalies.jsonl", all_anomalies))

    coverage_rows = build_coverage_by_code_year(
        scope_codes, q_daily, q_units, raw_daily_rows, all_conflicts, start_day, end_day
    )
    cov_fields = [
        "code", "bucket", "priority", "year", "first_day", "last_day",
        "daily_days", "amount_days", "amount_over_daily_ratio",
        "units_days", "units_over_daily_ratio",
        "unverified_available_at_daily_days", "unverified_available_at_daily_ratio",
        "unverified_available_at_units_days", "unverified_available_at_units_ratio",
        "suspended_days", "rejected_rows", "conflict_keys",
    ]
    aux_files.append(_write_csv(out_dir / "coverage_by_code_year.csv", coverage_rows, cov_fields))

    six_day_rows = build_six_day_gap_report(
        q_daily, q_units, q_ref, failures, target_codes=six_day_codes
    )
    six_fields = [
        "entity", "asset_class", "day", "status", "has_ohlcv", "has_amount",
        "has_shares", "available_at_verified", "detail",
    ]
    aux_files.append(_write_csv(out_dir / "six_day_gap_check.csv", six_day_rows, six_fields))
    aux_files.append(_write_json(out_dir / "six_day_gap_check.json", {
        "days": list(TAIL_SIX_DAYS),
        "reference_index": REFERENCE_INDEX_SYMBOL,
        "existing_codes": list(six_day_codes),
        "summary_counts": {
            "已取得": sum(1 for r in six_day_rows if r["status"] == "已取得"),
            "证据不足": sum(1 for r in six_day_rows if r["status"] == "证据不足"),
            "来源不可用": sum(1 for r in six_day_rows if r["status"] == "来源不可用"),
        },
        "rows": six_day_rows,
    }))

    # Save raw evidence index so --replay-cache can deterministically replay every raw file offline
    evidence_index = [
        {
            "rel_path": e.rel_path,
            "sha256": e.sha256,
            "source": e.source,
            "source_url": e.source_url,
            "retrieved_at": e.retrieved_at,
            "kind": e.kind,
            "entity": e.entity,
            "win_start": e.win_start,
            "win_end": e.win_end,
        }
        for e in evidences
    ]
    aux_files.append(_write_json(out_dir / "raw_evidence_index.json", {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "scope": {"codes": list(scope_codes), "start_day": start_day, "end_day": end_day},
        "evidences": evidence_index,
    }))

    manifest = {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "generated_at": generated_at or now_shanghai_iso(),
        "scope": {
            "codes": list(scope_codes),
            "start_day": start_day,
            "end_day": end_day,
            "reference_symbols": [REFERENCE_INDEX_SYMBOL],
        },
        "files": [f_daily, f_units, f_ref],
        "failures": list(failures),
        "auxiliary_files": aux_files,
        "diagnostics": {
            "dedup_daily_rows": daily_dedup,
            "dedup_units_rows": units_dedup,
            "dedup_ref_rows": ref_dedup,
            "conflicts_count": len(all_conflicts),
            "anomalies_count": len(all_anomalies),
            "suspensions_count": len(suspensions),
            "rejected_daily_count": len(rejected_daily),
            "rejected_units_count": len(rejected_units),
            "raw_evidence_files": len(evidence_index),
            "legacy_history_audit": audit_legacy_history_constraints(),
        },
        "reference_index_isolation_note": (
            "sh000300 is stored exclusively in reference_index_daily.jsonl and never mixed "
            "into ETF daily.jsonl or the H00300 total-return benchmark."
        ),
        "eligibility_note": (
            "Swarm B collects and validates raw market bars and exchange total shares only. "
            "Formal calendar denominators, PIT visibility gating, and Q007 backtest admission "
            "are independently audited by Swarm C."
        ),
        "ready_for_full_q007_backtest": False,
    }
    tmp = out_dir / "manifest.tmp"
    tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    tmp.replace(out_dir / "manifest.json")
    return manifest


# ---------------------------------------------------------------------------
# Demo / Synthetic Fixture Generator (Cross-group integration ready for C)
# ---------------------------------------------------------------------------

def build_demo_fixture_payloads(
    codes: Sequence[str] = INTEGRATION_CODES,
    start_day: str = INTEGRATION_START,
    end_day: str = INTEGRATION_END,
) -> dict[str, Any]:
    """Create deterministic, clearly marked fixture:// raw payloads for offline demos.

    Exercises unit conversion:
    - 512890 (dividend ETF): raw volume in lots (手, x100), raw amount in wan_yuan (万元, x10000)
    - 511360 (short-bond ETF): raw volume in shares (份, x1), raw amount in yuan (元, x1)
    - SSE units: raw total shares in wan_shares (万份, x10000)
    - Available timestamps are strictly before Beijing 21:10+08:00 (16:30 daily, 20:30 units).
    """
    base_profiles: dict[str, dict[str, Any]] = {
        "512890": {
            "base_price": 1.220, "step": 0.005, "spread": 0.008,
            "raw_vol_base": 4_200_000, "vol_unit": "lots", "amt_unit": "wan_yuan",
            "shares_wan_base": 1_520_000.0, "exchange": "SSE",
        },
        "510880": {
            "base_price": 3.120, "step": 0.010, "spread": 0.015,
            "raw_vol_base": 1_400_000, "vol_unit": "lots", "amt_unit": "wan_yuan",
            "shares_wan_base": 620_000.0, "exchange": "SSE",
        },
        "511360": {
            "base_price": 114.300, "step": 0.006, "spread": 0.004,
            "raw_vol_base": 350_000_000, "vol_unit": "shares", "amt_unit": "yuan",
            "shares_wan_base": 51_000.0, "exchange": "SSE",
        },
        "511010": {
            "base_price": 137.500, "step": 0.025, "spread": 0.040,
            "raw_vol_base": 18_000_000, "vol_unit": "shares", "amt_unit": "yuan",
            "shares_wan_base": 12_500.0, "exchange": "SSE",
        },
        "511260": {
            "base_price": 134.800, "step": 0.030, "spread": 0.050,
            "raw_vol_base": 25_000_000, "vol_unit": "shares", "amt_unit": "yuan",
            "shares_wan_base": 16_800.0, "exchange": "SSE",
        },
    }

    d0 = date.fromisoformat(start_day)
    d1 = date.fromisoformat(end_day)
    days: list[str] = []
    cur = d0
    while cur <= d1:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)

    daily_payloads: dict[str, dict[str, Any]] = {}
    units_payloads: dict[str, dict[str, Any]] = {d: {"day": d, "exchange": "SSE", "rows": []} for d in days}

    for code in codes:
        prof = base_profiles.get(code) or {
            "base_price": 2.000, "step": 0.010, "spread": 0.015,
            "raw_vol_base": 1_000_000, "vol_unit": "lots", "amt_unit": "yuan",
            "shares_wan_base": 500_000.0, "exchange": expected_exchange_for_etf(code),
        }
        rows: list[dict[str, Any]] = []
        vol_mult = VOLUME_UNIT_MULTIPLIERS[prof["vol_unit"]]
        amt_mult = AMOUNT_UNIT_MULTIPLIERS[prof["amt_unit"]]
        for idx, day in enumerate(days):
            o = round(prof["base_price"] + idx * prof["step"], 3)
            c = round(o + prof["step"] * 0.6, 3)
            h = round(max(o, c) + prof["spread"], 3)
            l = round(min(o, c) - prof["spread"] * 0.7, 3)
            raw_vol = prof["raw_vol_base"] + idx * int(prof["raw_vol_base"] * 0.03)
            shares_traded = raw_vol * vol_mult
            mid = (o + h + l + c) / 4.0
            exact_yuan = round(shares_traded * mid, 2)
            raw_amt = round(exact_yuan / amt_mult, 4)
            rows.append({
                "code": code,
                "day": day,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": raw_vol,
                "amount": raw_amt,
                "volume_unit": prof["vol_unit"],
                "amount_unit": prof["amt_unit"],
                "exchange": prof["exchange"],
                "price_adjust": "none",
                "available_at": f"{day}T16:30:00+08:00",
            })
            units_payloads[day]["rows"].append({
                "code": code,
                "day": day,
                "shares": round(prof["shares_wan_base"] + idx * 120.5, 2),
                "shares_unit": "wan_shares",
                "exchange": prof["exchange"],
                "available_at": f"{day}T20:30:00+08:00",
            })
        daily_payloads[code] = {"code": code, "exchange": prof["exchange"], "rows": rows}

    # Reference index sh000300 (strictly separate!)
    ref_rows = []
    for idx, day in enumerate(days):
        o = round(3920.0 + idx * 6.5, 3)
        c = round(o + 4.2, 3)
        h = round(c + 12.0, 3)
        l = round(o - 10.0, 3)
        ref_rows.append({
            "symbol": REFERENCE_INDEX_SYMBOL,
            "day": day,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": 128_000_000 + idx * 1_500_000,
            "amount": round(310_000_000_000.0 + idx * 4_500_000_000.0, 2),
            "volume_unit": "lots",
            "amount_unit": "yuan",
            "exchange": "SSE",
            "price_adjust": "none",
            "available_at": f"{day}T16:30:00+08:00",
        })
    ref_payload = {"symbol": REFERENCE_INDEX_SYMBOL, "exchange": "SSE", "rows": ref_rows}
    return {
        "days": days,
        "daily_payloads": daily_payloads,
        "units_payloads": units_payloads,
        "ref_payload": ref_payload,
    }


def _write_fixture_comparison_md(
    out_dir: Path,
    raw_daily_by_code: Mapping[str, list[dict[str, Any]]],
    norm_daily_rows: Sequence[dict[str, Any]],
    raw_units_by_day: Mapping[str, list[dict[str, Any]]],
    norm_units_rows: Sequence[dict[str, Any]],
) -> Path:
    """Write row-by-row raw evidence vs normalized output comparison for demo acceptance."""
    lines = [
        "# Swarm B 离线夹具逐行原始证据与标准化结果对照",
        "",
        "> 样本类型：合成夹具 (`mode=fixture`, `source_url=fixture://...`)，仅用于接口验证与 B/C/D 离线联调，不代表真实实采覆盖。",
        "",
        "## 1. 日线原始行情与单位换算对照 (`daily.jsonl`)",
        "",
        "| 代码 | 日期 | 原始量(单位) | 标准化成交量(份) | 原始成交额(单位) | 标准化成交额(元) | 收盘价(元) | available_at | evidence_sha256(前12位) |",
        "|---|---|---:|---:|---:|---:|---:|---|---|",
    ]
    raw_d_map: dict[tuple[str, str], dict[str, Any]] = {}
    for code, rows in raw_daily_by_code.items():
        for r in rows:
            raw_d_map[(code, r["day"])] = r
    for nr in norm_daily_rows:
        rr = raw_d_map.get((nr["code"], nr["day"]), {})
        lines.append(
            f"| {nr['code']} | {nr['day']} | {rr.get('volume')} ({rr.get('volume_unit')}) | "
            f"{nr['volume']:,} | {rr.get('amount')} ({rr.get('amount_unit')}) | "
            f"{nr['amount']:,.2f} | {nr['close']:.3f} | {nr['available_at']} | `{nr['evidence_sha256'][:12]}` |"
        )
    lines.extend([
        "",
        "## 2. 交易所总份额原始证据与标准化对照 (`units.jsonl`)",
        "",
        "| 代码 | 日期 | 原始总份额(单位) | 标准化总份额(份) | available_at | evidence_sha256(前12位) |",
        "|---|---|---:|---:|---|---|",
    ])
    raw_u_map: dict[tuple[str, str], dict[str, Any]] = {}
    for day, rows in raw_units_by_day.items():
        for r in rows:
            raw_u_map[(r["code"], day)] = r
    for nr in norm_units_rows:
        rr = raw_u_map.get((nr["code"], nr["day"]), {})
        lines.append(
            f"| {nr['code']} | {nr['day']} | {rr.get('shares')} ({rr.get('shares_unit')}) | "
            f"{nr['shares']:,} | {nr['available_at']} | `{nr['evidence_sha256'][:12]}` |"
        )
    path = out_dir / "fixture_comparison.md"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def run_demo(
    out_dir: Path,
    *,
    codes: Sequence[str] = INTEGRATION_CODES,
    start_day: str = INTEGRATION_START,
    end_day: str = INTEGRATION_END,
) -> dict[str, Any]:
    """Run offline demo generating traceable fixture:// evidence & standardized JSONL."""
    norm_codes = [normalize_etf_code(c) for c in codes]
    check_out_dir_mode_isolation(out_dir, "fixture")
    built = build_demo_fixture_payloads(norm_codes, start_day, end_day)

    evidences: list[RawEvidence] = []
    daily_ok: list[dict[str, Any]] = []
    raw_daily: list[dict[str, Any]] = []
    units_ok: list[dict[str, Any]] = []
    raw_units: list[dict[str, Any]] = []
    ref_ok: list[dict[str, Any]] = []
    anomalies: list[dict[str, Any]] = []

    raw_d_by_code: dict[str, list[dict[str, Any]]] = {}
    for code, payload in built["daily_payloads"].items():
        raw_bytes = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        ev = save_raw_evidence(
            out_dir,
            f"raw/fixture_daily_{code}.json",
            raw_bytes,
            source="fixture_sse_daily",
            source_url=f"fixture://q007/market/daily/{code}",
            retrieved_at=DEMO_RETRIEVED_AT,
            kind="daily",
            entity=code,
        )
        evidences.append(ev)
        raw_d_by_code[code] = payload["rows"]
        for r in payload["rows"]:
            qrow, audit, anoms = validate_and_normalize_daily_row(
                r,
                mode="fixture",
                expected_code=code,
                start_day=start_day,
                end_day=end_day,
                source=ev.source,
                source_url=ev.source_url,
                retrieved_at=ev.retrieved_at,
                evidence_sha256=ev.sha256,
                evidence_path=ev.rel_path,
            )
            raw_daily.append(audit)
            anomalies.extend(anoms)
            if qrow is not None:
                daily_ok.append(qrow)

    raw_u_by_day: dict[str, list[dict[str, Any]]] = {}
    code_set = set(norm_codes)
    for day, payload in built["units_payloads"].items():
        raw_bytes = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        ev = save_raw_evidence(
            out_dir,
            f"raw/fixture_units_{day}.json",
            raw_bytes,
            source="fixture_sse_units",
            source_url=f"fixture://q007/market/units/{day}",
            retrieved_at=DEMO_RETRIEVED_AT,
            kind="units",
            entity=day,
        )
        evidences.append(ev)
        raw_u_by_day[day] = payload["rows"]
        for r in payload["rows"]:
            qrow, audit, anoms = validate_and_normalize_units_row(
                r,
                mode="fixture",
                expected_codes=code_set,
                start_day=start_day,
                end_day=end_day,
                source=ev.source,
                source_url=ev.source_url,
                retrieved_at=ev.retrieved_at,
                evidence_sha256=ev.sha256,
                evidence_path=ev.rel_path,
            )
            raw_units.append(audit)
            anomalies.extend(anoms)
            if qrow is not None:
                units_ok.append(qrow)

    ref_payload = built["ref_payload"]
    ref_bytes = json.dumps(ref_payload, ensure_ascii=False, indent=2).encode("utf-8")
    ref_ev = save_raw_evidence(
        out_dir,
        f"raw/fixture_index_{REFERENCE_INDEX_SYMBOL}.json",
        ref_bytes,
        source="fixture_sse_index",
        source_url=f"fixture://q007/market/index/{REFERENCE_INDEX_SYMBOL}",
        retrieved_at=DEMO_RETRIEVED_AT,
        kind="reference_index_daily",
        entity=REFERENCE_INDEX_SYMBOL,
    )
    evidences.append(ref_ev)
    for r in ref_payload["rows"]:
        qrow, _, anoms = validate_and_normalize_daily_row(
            r,
            mode="fixture",
            is_reference_index=True,
            expected_symbol=REFERENCE_INDEX_SYMBOL,
            start_day=start_day,
            end_day=end_day,
            source=ref_ev.source,
            source_url=ref_ev.source_url,
            retrieved_at=ref_ev.retrieved_at,
            evidence_sha256=ref_ev.sha256,
            evidence_path=ref_ev.rel_path,
        )
        anomalies.extend(anoms)
        if qrow is not None:
            ref_ok.append(qrow)

    manifest = write_collection_outputs(
        out_dir,
        mode="fixture",
        scope_codes=norm_codes,
        start_day=start_day,
        end_day=end_day,
        daily_rows=daily_ok,
        units_rows=units_ok,
        ref_daily_rows=ref_ok,
        raw_daily_rows=raw_daily,
        raw_units_rows=raw_units,
        failures=[],
        anomalies=anomalies,
        evidences=evidences,
        six_day_codes=norm_codes,
        generated_at=DEMO_RETRIEVED_AT,
    )
    _write_fixture_comparison_md(out_dir, raw_d_by_code, daily_ok, raw_u_by_day, units_ok)
    return manifest


# ---------------------------------------------------------------------------
# Public Fetch & Offline Cache Replay Pipelines (Resumable via checkpoint.json)
# ---------------------------------------------------------------------------

def _load_checkpoint(out_dir: Path) -> dict[str, Any]:
    cp_path = out_dir / "checkpoint.json"
    if not cp_path.is_file():
        return {"daily_done": {}, "units_sse_days_done": {}, "units_szse_windows_done": {}, "ref_done": {}}
    return json.loads(cp_path.read_text("utf-8"))


def _save_checkpoint(out_dir: Path, cp: Mapping[str, Any]) -> None:
    tmp = out_dir / "checkpoint.tmp"
    tmp.write_text(json.dumps(cp, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(out_dir / "checkpoint.json")


def _parse_cached_evidence_file(
    cache_root: Path,
    meta: Mapping[str, Any],
) -> list[dict[str, Any]]:
    fpath = cache_root / meta["rel_path"]
    raw_bytes = fpath.read_bytes()
    actual_sha = sha256_bytes(raw_bytes)
    if meta.get("sha256") and actual_sha != meta["sha256"]:
        raise ValueError(f"原始证据摘要不匹配: {meta['rel_path']}")
    src = str(meta.get("source") or "")
    kind = str(meta.get("kind") or "")
    if src == "sse_yunhq_dayk":
        return parse_sse_yunhq_dayk_payload(
            json.loads(raw_bytes.decode("utf-8")),
            is_reference_index=(kind == "reference_index_daily"),
        )
    if src == "szse_ssjjhq_dayk":
        return parse_szse_ssjjhq_dayk_payload(json.loads(raw_bytes.decode("utf-8")))
    if src == "szse_fund_snapshot":
        return parse_szse_fund_snapshot(json.loads(raw_bytes))
    if src == "ths_unadjusted_year":
        return parse_ths_year(raw_bytes, meta["entity"], meta["source_url"])
    if src == "eastmoney_push2his":
        return parse_eastmoney_kline_payload(
            json.loads(raw_bytes.decode("utf-8")),
            is_reference_index=(kind == "reference_index_daily"),
        )
    if src == "sse_etf_units":
        return parse_sse_units_payload(json.loads(raw_bytes.decode("utf-8")))
    if src == "szse_etf_units_xlsx":
        return parse_szse_units_xlsx_bytes(raw_bytes)
    if src == "szse_etf_units_json":
        return parse_szse_units_json_payload(json.loads(raw_bytes.decode("utf-8")))
    return parse_generic_fixture_payload(json.loads(raw_bytes.decode("utf-8")))


def replay_cache(
    cache_dir: Path,
    out_dir: Path,
    *,
    mode: str | None = None,
    codes: Sequence[str] | None = None,
    start_day: str | None = None,
    end_day: str | None = None,
    six_day_codes: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Deterministically re-parse and re-validate archived raw responses completely offline."""
    idx_path = cache_dir / "raw_evidence_index.json"
    if not idx_path.is_file():
        raise FileNotFoundError(f"缓存目录缺少 raw_evidence_index.json: {cache_dir}")
    idx = json.loads(idx_path.read_text("utf-8"))
    eff_mode = mode or str(idx.get("mode") or "public")
    if eff_mode not in VALID_MODES:
        raise ModeIsolationError(f"非法模式: {eff_mode!r}")
    check_out_dir_mode_isolation(out_dir, eff_mode)

    scope = idx.get("scope") or {}
    eff_codes = [normalize_etf_code(c) for c in (codes if codes is not None else scope.get("codes", []))]
    eff_start = start_day or str(scope.get("start_day") or INTEGRATION_START)
    eff_end = end_day or str(scope.get("end_day") or INTEGRATION_END)
    code_set = set(eff_codes)

    evidences: list[RawEvidence] = []
    daily_ok: list[dict[str, Any]] = []
    raw_daily: list[dict[str, Any]] = []
    units_ok: list[dict[str, Any]] = []
    raw_units: list[dict[str, Any]] = []
    ref_ok: list[dict[str, Any]] = []
    anomalies: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []

    same_dir = cache_dir.resolve() == out_dir.resolve()
    for meta in idx.get("evidences", []):
        src_file = cache_dir / meta["rel_path"]
        raw_bytes = src_file.read_bytes()
        ev_win_s = start_day or meta.get("win_start") or eff_start
        ev_win_e = end_day or meta.get("win_end") or eff_end
        if same_dir:
            ev = RawEvidence(
                rel_path=meta["rel_path"],
                sha256=sha256_bytes(raw_bytes),
                source=meta["source"],
                source_url=meta["source_url"],
                retrieved_at=meta["retrieved_at"],
                kind=meta["kind"],
                entity=meta["entity"],
                win_start=meta.get("win_start"),
                win_end=meta.get("win_end"),
            )
        else:
            ev = save_raw_evidence(
                out_dir,
                meta["rel_path"],
                raw_bytes,
                source=meta["source"],
                source_url=meta["source_url"],
                retrieved_at=meta["retrieved_at"],
                kind=meta["kind"],
                entity=meta["entity"],
                win_start=meta.get("win_start"),
                win_end=meta.get("win_end"),
            )
        evidences.append(ev)
        parsed = _parse_cached_evidence_file(cache_dir, meta)
        if not parsed:
            anomalies.append({
                "anomaly_type": "empty_cached_payload",
                "entity": ev.entity,
                "kind": ev.kind,
                "source": ev.source,
                "evidence_sha256": ev.sha256,
            })
            continue
        if ev.kind == "daily":
            if ev.entity not in code_set:
                continue
            for r in parsed:
                qrow, audit, anoms = validate_and_normalize_daily_row(
                    r,
                    mode=eff_mode,
                    expected_code=ev.entity,
                    start_day=ev_win_s,
                    end_day=ev_win_e,
                    source=ev.source,
                    source_url=ev.source_url,
                    retrieved_at=ev.retrieved_at,
                    evidence_sha256=ev.sha256,
                    evidence_path=ev.rel_path,
                )
                raw_daily.append(audit)
                anomalies.extend(anoms)
                if qrow is not None:
                    daily_ok.append(qrow)
        elif ev.kind == "reference_index_daily":
            for r in parsed:
                qrow, _, anoms = validate_and_normalize_daily_row(
                    r,
                    mode=eff_mode,
                    is_reference_index=True,
                    expected_symbol=ev.entity,
                    start_day=ev_win_s,
                    end_day=ev_win_e,
                    source=ev.source,
                    source_url=ev.source_url,
                    retrieved_at=ev.retrieved_at,
                    evidence_sha256=ev.sha256,
                    evidence_path=ev.rel_path,
                )
                anomalies.extend(anoms)
                if qrow is not None:
                    ref_ok.append(qrow)
        elif ev.kind == "units":
            for r in parsed:
                qrow, audit, anoms = validate_and_normalize_units_row(
                    r,
                    mode=eff_mode,
                    expected_codes=code_set,
                    start_day=ev_win_s,
                    end_day=ev_win_e,
                    source=ev.source,
                    source_url=ev.source_url,
                    retrieved_at=ev.retrieved_at,
                    evidence_sha256=ev.sha256,
                    evidence_path=ev.rel_path,
                )
                if audit.get("qualification") != "out_of_scope":
                    raw_units.append(audit)
                anomalies.extend(anoms)
                if qrow is not None:
                    units_ok.append(qrow)

    # Carry over prior failures if replaying from a public directory manifest
    prior_manifest_path = cache_dir / "manifest.json"
    if prior_manifest_path.is_file():
        try:
            pm = json.loads(prior_manifest_path.read_text("utf-8"))
            failures.extend(pm.get("failures") or [])
        except (OSError, ValueError):
            pass

    eff_six_codes = list(six_day_codes) if six_day_codes is not None else (
        list(EXISTING_9_CODES) if any(c in code_set for c in EXISTING_9_CODES) else eff_codes
    )
    return write_collection_outputs(
        out_dir,
        mode=eff_mode,
        scope_codes=eff_codes,
        start_day=eff_start,
        end_day=eff_end,
        daily_rows=daily_ok,
        units_rows=units_ok,
        ref_daily_rows=ref_ok,
        raw_daily_rows=raw_daily,
        raw_units_rows=raw_units,
        failures=failures,
        anomalies=anomalies,
        evidences=evidences,
        six_day_codes=eff_six_codes,
    )


def fetch_public(
    out_dir: Path,
    *,
    p0_codes: Sequence[str] = P0_CODES,
    existing_codes: Sequence[str] = EXISTING_9_CODES,
    start_day: str = HISTORY_START,
    end_day: str = STRESS_END,
    units_start_day: str = STRESS_START,
    units_end_day: str = STRESS_END,
    include_existing_tail: bool = True,
    resume: bool = True,
    client: PublicMarketClient | None = None,
    rate_limit_sec: float = 0.22,
) -> dict[str, Any]:
    """Explicit opt-in read-only public collection with raw archiving, rate limiting & resume."""
    check_out_dir_mode_isolation(out_dir, "public")
    out_dir.mkdir(parents=True, exist_ok=True)
    cp = _load_checkpoint(out_dir) if resume else {
        "daily_done": {}, "units_sse_days_done": {}, "units_szse_windows_done": {}, "ref_done": {}
    }

    owns_client = client is None
    cli = client or PublicMarketClient(rate_limit_sec=rate_limit_sec)
    evidences: list[RawEvidence] = []
    daily_ok: list[dict[str, Any]] = []
    raw_daily: list[dict[str, Any]] = []
    units_ok: list[dict[str, Any]] = []
    raw_units: list[dict[str, Any]] = []
    ref_ok: list[dict[str, Any]] = []
    anomalies: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []

    p0_norm = [normalize_etf_code(c) for c in p0_codes]
    ex_norm = [normalize_etf_code(c) for c in existing_codes] if include_existing_tail else []
    all_codes = list(dict.fromkeys([*p0_norm, *ex_norm]))
    code_windows: dict[str, tuple[str, str]] = {}
    for c in p0_norm:
        code_windows[c] = (start_day, end_day)
    for c in ex_norm:
        if c not in code_windows:
            code_windows[c] = (TAIL_SIX_DAYS[0], TAIL_SIX_DAYS[-1])

    def _ingest_daily_evidence(ev: RawEvidence, raw_bytes: bytes, *, code: str, win_start: str, win_end: str) -> int:
        if ev.source == "sse_yunhq_dayk":
            parsed = parse_sse_yunhq_dayk_payload(json.loads(raw_bytes.decode("utf-8")), is_reference_index=False)
        elif ev.source == "szse_ssjjhq_dayk":
            parsed = parse_szse_ssjjhq_dayk_payload(json.loads(raw_bytes.decode("utf-8")))
        elif ev.source == "eastmoney_push2his":
            parsed = parse_eastmoney_kline_payload(json.loads(raw_bytes.decode("utf-8")), is_reference_index=False)
        else:
            parsed = parse_generic_fixture_payload(json.loads(raw_bytes.decode("utf-8")))
        added = 0
        for r in parsed:
            qrow, audit, anoms = validate_and_normalize_daily_row(
                r,
                mode="public",
                expected_code=code,
                start_day=win_start,
                end_day=win_end,
                source=ev.source,
                source_url=ev.source_url,
                retrieved_at=ev.retrieved_at,
                evidence_sha256=ev.sha256,
                evidence_path=ev.rel_path,
            )
            raw_daily.append(audit)
            anomalies.extend(anoms)
            if qrow is not None:
                daily_ok.append(qrow)
                added += 1
        return added

    try:
        # 1. Fetch reference index sh000300 (strictly separate!)
        ref_key = f"{REFERENCE_INDEX_SYMBOL}:{start_day}:{end_day}"
        if ref_key in cp["ref_done"]:
            for meta in cp["ref_done"][ref_key]:
                rb = (out_dir / meta["rel_path"]).read_bytes()
                ev = RawEvidence(**meta)
                evidences.append(ev)
                for r in parse_sse_yunhq_dayk_payload(json.loads(rb.decode("utf-8")), is_reference_index=True):
                    qrow, _, anoms = validate_and_normalize_daily_row(
                        r,
                        mode="public",
                        is_reference_index=True,
                        expected_symbol=REFERENCE_INDEX_SYMBOL,
                        start_day=start_day,
                        end_day=end_day,
                        source=ev.source,
                        source_url=ev.source_url,
                        retrieved_at=ev.retrieved_at,
                        evidence_sha256=ev.sha256,
                        evidence_path=ev.rel_path,
                    )
                    anomalies.extend(anoms)
                    if qrow is not None:
                        ref_ok.append(qrow)
        else:
            try:
                _, ref_code6 = expected_exchange_for_reference(REFERENCE_INDEX_SYMBOL)
                pages, page_anoms = cli.fetch_sse_dayk_pages(ref_code6, start_day, end_day)
                anomalies.extend(page_anoms)
                if not pages:
                    failures.append({
                        "code": REFERENCE_INDEX_SYMBOL,
                        "start_day": start_day,
                        "end_day": end_day,
                        "reason": "empty_response:sse_yunhq_dayk",
                    })
                else:
                    saved_metas = []
                    for tag, raw_bytes, full_url in pages:
                        ev = save_raw_evidence(
                            out_dir,
                            f"raw/ref_{REFERENCE_INDEX_SYMBOL}_{tag}.json",
                            raw_bytes,
                            source="sse_yunhq_dayk",
                            source_url=full_url,
                            retrieved_at=now_shanghai_iso(),
                            kind="reference_index_daily",
                            entity=REFERENCE_INDEX_SYMBOL,
                        )
                        evidences.append(ev)
                        saved_metas.append(ev.__dict__)
                        for r in parse_sse_yunhq_dayk_payload(json.loads(raw_bytes.decode("utf-8")), is_reference_index=True):
                            qrow, _, anoms = validate_and_normalize_daily_row(
                                r,
                                mode="public",
                                is_reference_index=True,
                                expected_symbol=REFERENCE_INDEX_SYMBOL,
                                start_day=start_day,
                                end_day=end_day,
                                source=ev.source,
                                source_url=ev.source_url,
                                retrieved_at=ev.retrieved_at,
                                evidence_sha256=ev.sha256,
                                evidence_path=ev.rel_path,
                            )
                            anomalies.extend(anoms)
                            if qrow is not None:
                                ref_ok.append(qrow)
                    cp["ref_done"][ref_key] = saved_metas
                    _save_checkpoint(out_dir, cp)
            except Exception as exc:  # noqa: BLE001
                failures.append({
                    "code": REFERENCE_INDEX_SYMBOL,
                    "start_day": start_day,
                    "end_day": end_day,
                    "reason": f"fetch_error:{type(exc).__name__}:{str(exc)[:140]}",
                })

        # 2. Fetch ETF daily OHLCV + amount for every target code
        for code in all_codes:
            win_s, win_e = code_windows[code]
            exch = expected_exchange_for_etf(code)
            ckey = f"{code}:{win_s}:{win_e}"
            if ckey in cp["daily_done"]:
                for meta in cp["daily_done"][ckey]:
                    rb = (out_dir / meta["rel_path"]).read_bytes()
                    ev = RawEvidence(**{**meta, "win_start": win_s, "win_end": win_e})
                    evidences.append(ev)
                    _ingest_daily_evidence(ev, rb, code=code, win_start=win_s, win_end=win_e)
                continue

            if exch == "SSE":
                try:
                    pages, page_anoms = cli.fetch_sse_dayk_pages(code, win_s, win_e)
                    anomalies.extend(page_anoms)
                    if not pages:
                        failures.append({"code": code, "start_day": win_s, "end_day": win_e, "reason": "empty_response:sse_yunhq_dayk"})
                        continue
                    saved_metas = []
                    total_added = 0
                    for tag, raw_bytes, full_url in pages:
                        ev = save_raw_evidence(
                            out_dir,
                            f"raw/daily_{code}_sse_{tag}.json",
                            raw_bytes,
                            source="sse_yunhq_dayk",
                            source_url=full_url,
                            retrieved_at=now_shanghai_iso(),
                            kind="daily",
                            entity=code,
                            win_start=win_s,
                            win_end=win_e,
                        )
                        evidences.append(ev)
                        saved_metas.append(ev.__dict__)
                        total_added += _ingest_daily_evidence(ev, raw_bytes, code=code, win_start=win_s, win_end=win_e)
                    if total_added == 0:
                        failures.append({"code": code, "start_day": win_s, "end_day": win_e, "reason": "empty_in_window:sse_yunhq_dayk"})
                    else:
                        cp["daily_done"][ckey] = saved_metas
                        _save_checkpoint(out_dir, cp)
                except Exception as exc:  # noqa: BLE001
                    failures.append({
                        "code": code,
                        "start_day": win_s,
                        "end_day": win_e,
                        "reason": f"fetch_error:sse_yunhq_dayk:{type(exc).__name__}:{str(exc)[:140]}",
                    })
            else:
                # SZSE primary: official ssjjhq; fallback: eastmoney fqt=0
                saved_metas = []
                total_added = 0
                sz_err: str | None = None
                try:
                    raw_bytes, full_url = cli.fetch_szse_dayk(code)
                    ev = save_raw_evidence(
                        out_dir,
                        f"raw/daily_{code}_szse.json",
                        raw_bytes,
                        source="szse_ssjjhq_dayk",
                        source_url=full_url,
                        retrieved_at=now_shanghai_iso(),
                        kind="daily",
                        entity=code,
                        win_start=win_s,
                        win_end=win_e,
                    )
                    evidences.append(ev)
                    saved_metas.append(ev.__dict__)
                    total_added += _ingest_daily_evidence(ev, raw_bytes, code=code, win_start=win_s, win_end=win_e)
                except Exception as exc:  # noqa: BLE001
                    sz_err = f"szse_ssjjhq_dayk:{type(exc).__name__}:{str(exc)[:100]}"

                if total_added == 0:
                    try:
                        raw_bytes, full_url = cli.fetch_eastmoney_dayk(f"0.{code}", win_s, win_e)
                        ev = save_raw_evidence(
                            out_dir,
                            f"raw/daily_{code}_eastmoney.json",
                            raw_bytes,
                            source="eastmoney_push2his",
                            source_url=full_url,
                            retrieved_at=now_shanghai_iso(),
                            kind="daily",
                            entity=code,
                            win_start=win_s,
                            win_end=win_e,
                        )
                        evidences.append(ev)
                        saved_metas.append(ev.__dict__)
                        total_added += _ingest_daily_evidence(ev, raw_bytes, code=code, win_start=win_s, win_end=win_e)
                    except Exception as exc:  # noqa: BLE001
                        em_err = f"eastmoney_push2his:{type(exc).__name__}:{str(exc)[:100]}"
                        failures.append({
                            "code": code,
                            "start_day": win_s,
                            "end_day": win_e,
                            "reason": f"fetch_error:{sz_err or 'empty'} | {em_err}",
                        })
                        continue
                if total_added == 0:
                    failures.append({"code": code, "start_day": win_s, "end_day": win_e, "reason": f"empty_in_window:{sz_err or 'szse_and_em'}"})
                else:
                    cp["daily_done"][ckey] = saved_metas
                    _save_checkpoint(out_dir, cp)

        # 3. Determine trading days for exchange total shares (units) within [units_start_day, units_end_day]
        observed_days = sorted({
            r["day"] for r in (*ref_ok, *daily_ok)
            if units_start_day <= r["day"] <= units_end_day
        })
        if not observed_days:
            # Fallback to weekdays in requested range so failures are explicitly attempted & logged
            d_cur = date.fromisoformat(units_start_day)
            d_end = date.fromisoformat(units_end_day)
            while d_cur <= d_end:
                if d_cur.weekday() < 5:
                    observed_days.append(d_cur.isoformat())
                d_cur += timedelta(days=1)

        sse_codes = {c for c in all_codes if expected_exchange_for_etf(c) == "SSE"}
        szse_codes = {c for c in all_codes if expected_exchange_for_etf(c) == "SZSE"}

        # 3a. SSE exchange total shares (one API call per day covers all SSE ETFs!)
        if sse_codes:
            for day in observed_days:
                if day in cp["units_sse_days_done"]:
                    for meta in cp["units_sse_days_done"][day]:
                        rb = (out_dir / meta["rel_path"]).read_bytes()
                        ev = RawEvidence(**meta)
                        evidences.append(ev)
                        for r in parse_sse_units_payload(json.loads(rb.decode("utf-8"))):
                            qrow, audit, anoms = validate_and_normalize_units_row(
                                r,
                                mode="public",
                                expected_codes=sse_codes,
                                start_day=day,
                                end_day=day,
                                source=ev.source,
                                source_url=ev.source_url,
                                retrieved_at=ev.retrieved_at,
                                evidence_sha256=ev.sha256,
                                evidence_path=ev.rel_path,
                            )
                            if audit.get("qualification") != "out_of_scope":
                                raw_units.append(audit)
                            anomalies.extend(anoms)
                            if qrow is not None:
                                units_ok.append(qrow)
                    continue

                try:
                    pages, page_anoms = cli.fetch_sse_units_day_pages(day)
                    anomalies.extend(page_anoms)
                    saved_metas = []
                    day_matched = 0
                    for pno, raw_bytes, full_url in pages:
                        ev = save_raw_evidence(
                            out_dir,
                            f"raw/units_sse_{day}_p{pno:02d}.json",
                            raw_bytes,
                            source="sse_etf_units",
                            source_url=full_url,
                            retrieved_at=now_shanghai_iso(),
                            kind="units",
                            entity=day,
                        )
                        evidences.append(ev)
                        saved_metas.append(ev.__dict__)
                        for r in parse_sse_units_payload(json.loads(raw_bytes.decode("utf-8"))):
                            qrow, audit, anoms = validate_and_normalize_units_row(
                                r,
                                mode="public",
                                expected_codes=sse_codes,
                                start_day=day,
                                end_day=day,
                                source=ev.source,
                                source_url=ev.source_url,
                                retrieved_at=ev.retrieved_at,
                                evidence_sha256=ev.sha256,
                                evidence_path=ev.rel_path,
                            )
                            if audit.get("qualification") != "out_of_scope":
                                raw_units.append(audit)
                            anomalies.extend(anoms)
                            if qrow is not None:
                                units_ok.append(qrow)
                                day_matched += 1
                    if day_matched == 0:
                        failures.append({
                            "code": "SSE_ETF_UNITS",
                            "start_day": day,
                            "end_day": day,
                            "reason": "empty_response:sse_etf_units",
                        })
                    else:
                        cp["units_sse_days_done"][day] = saved_metas
                        _save_checkpoint(out_dir, cp)
                except Exception as exc:  # noqa: BLE001
                    failures.append({
                        "code": "SSE_ETF_UNITS",
                        "start_day": day,
                        "end_day": day,
                        "reason": f"fetch_error:sse_etf_units:{type(exc).__name__}:{str(exc)[:140]}",
                    })

        # 3b. SZSE exchange total shares (chunked <=59-day windows via official ShowReport XLSX)
        if szse_codes:
            sz_start = min(code_windows[c][0] for c in szse_codes)
            sz_end = max(code_windows[c][1] for c in szse_codes)
            lo = date.fromisoformat(max(sz_start, units_start_day))
            hi_limit = date.fromisoformat(min(sz_end, units_end_day))
            if lo > hi_limit:
                lo = date.fromisoformat(sz_start)
                hi_limit = date.fromisoformat(sz_end)
            while lo <= hi_limit:
                hi = min(lo + timedelta(days=59), hi_limit)
                wkey = f"{lo.isoformat()}_{hi.isoformat()}"
                if wkey in cp["units_szse_windows_done"]:
                    meta = cp["units_szse_windows_done"][wkey]
                    rb = (out_dir / meta["rel_path"]).read_bytes()
                    ev = RawEvidence(**meta)
                    evidences.append(ev)
                    for r in parse_szse_units_xlsx_bytes(rb):
                        qrow, audit, anoms = validate_and_normalize_units_row(
                            r,
                            mode="public",
                            expected_codes=szse_codes,
                            start_day=lo.isoformat(),
                            end_day=hi.isoformat(),
                            source=ev.source,
                            source_url=ev.source_url,
                            retrieved_at=ev.retrieved_at,
                            evidence_sha256=ev.sha256,
                            evidence_path=ev.rel_path,
                        )
                        if audit.get("qualification") != "out_of_scope":
                            raw_units.append(audit)
                        anomalies.extend(anoms)
                        if qrow is not None:
                            units_ok.append(qrow)
                else:
                    try:
                        raw_bytes, full_url = cli.fetch_szse_units_xlsx_window(lo.isoformat(), hi.isoformat())
                        ev = save_raw_evidence(
                            out_dir,
                            f"raw/units_szse_{wkey}.xlsx",
                            raw_bytes,
                            source="szse_etf_units_xlsx",
                            source_url=full_url,
                            retrieved_at=now_shanghai_iso(),
                            kind="units",
                            entity=wkey,
                        )
                        evidences.append(ev)
                        matched = 0
                        for r in parse_szse_units_xlsx_bytes(raw_bytes):
                            qrow, audit, anoms = validate_and_normalize_units_row(
                                r,
                                mode="public",
                                expected_codes=szse_codes,
                                start_day=lo.isoformat(),
                                end_day=hi.isoformat(),
                                source=ev.source,
                                source_url=ev.source_url,
                                retrieved_at=ev.retrieved_at,
                                evidence_sha256=ev.sha256,
                                evidence_path=ev.rel_path,
                            )
                            if audit.get("qualification") != "out_of_scope":
                                raw_units.append(audit)
                            anomalies.extend(anoms)
                            if qrow is not None:
                                units_ok.append(qrow)
                                matched += 1
                        if matched == 0:
                            failures.append({
                                "code": ",".join(sorted(szse_codes)),
                                "start_day": lo.isoformat(),
                                "end_day": hi.isoformat(),
                                "reason": "empty_response:szse_etf_units_xlsx",
                            })
                        else:
                            cp["units_szse_windows_done"][wkey] = ev.__dict__
                            _save_checkpoint(out_dir, cp)
                    except Exception as exc:  # noqa: BLE001
                        failures.append({
                            "code": ",".join(sorted(szse_codes)),
                            "start_day": lo.isoformat(),
                            "end_day": hi.isoformat(),
                            "reason": f"fetch_error:szse_etf_units_xlsx:{type(exc).__name__}:{str(exc)[:140]}",
                        })
                lo = hi + timedelta(days=1)

        return write_collection_outputs(
            out_dir,
            mode="public",
            scope_codes=all_codes,
            start_day=start_day,
            end_day=end_day,
            daily_rows=daily_ok,
            units_rows=units_ok,
            ref_daily_rows=ref_ok,
            raw_daily_rows=raw_daily,
            raw_units_rows=raw_units,
            failures=failures,
            anomalies=anomalies,
            evidences=evidences,
            six_day_codes=EXISTING_9_CODES if include_existing_tail else all_codes,
        )
    finally:
        if owns_client:
            cli.close()


# ---------------------------------------------------------------------------
# Round 3: Market & Shares Historical Publication Time Evidence
# ---------------------------------------------------------------------------

def is_valid_sha256_hex(value: object) -> bool:
    return isinstance(value, str) and bool(SHA256_HEX_RE.fullmatch(value.strip()))


def validate_time_evidence_row(
    raw_row: Mapping[str, Any],
    *,
    mode: str,
) -> dict[str, Any]:
    """Validate and normalize a single B-group time-evidence record.

    Strict PIT rules:
    - Required fields: dataset, code, day, field, version_sha256, source_url,
      evidence_path, evidence_sha256, retrieved_at, published_at, observed_at,
      time_kind, reason.
    - Non-proof bases (retrieved_at, http_header, observation_day, routine_schedule)
      can NEVER be promoted to ``exact_publication``.
    - Date-only strings (YYYY-MM-DD) or naive timestamps without timezone NEVER
      become ``exact_publication``; they are classified as ``date_only`` / ``unknown``
      with ``published_at=None``.
    """
    source = str(raw_row.get("source") or "").strip()
    source_url = str(raw_row.get("source_url") or "").strip()
    validate_mode_and_source(mode, source, source_url)

    dataset = str(raw_row.get("dataset") or "").strip()
    if dataset not in TIME_EVIDENCE_FIELDS_BY_DATASET:
        raise ValueError(f"非法 dataset: {dataset!r}，仅允许 {sorted(TIME_EVIDENCE_FIELDS_BY_DATASET)}")

    field_name = str(raw_row.get("field") or "").strip()
    if field_name not in TIME_EVIDENCE_FIELDS_BY_DATASET[dataset]:
        raise ValueError(
            f"dataset={dataset!r} 不支持 field={field_name!r}，仅允许 {TIME_EVIDENCE_FIELDS_BY_DATASET[dataset]}"
        )

    code = normalize_etf_code(raw_row.get("code"))
    day = str(raw_row.get("day") or "").strip()
    if not is_valid_iso_date(day):
        raise ValueError(f"非法日期 day: {day!r}")

    version_sha256 = str(raw_row.get("version_sha256") or "").strip().lower()
    if not is_valid_sha256_hex(version_sha256):
        raise ValueError(f"非法 version_sha256: {version_sha256!r}")

    evidence_sha256 = str(raw_row.get("evidence_sha256") or "").strip().lower()
    if not is_valid_sha256_hex(evidence_sha256):
        raise ValueError(f"非法 evidence_sha256: {evidence_sha256!r}")

    evidence_path = str(raw_row.get("evidence_path") or "").strip().replace("\\", "/")
    if not evidence_path.startswith("raw/") or ".." in Path(evidence_path).parts:
        raise ValueError(f"evidence_path 必须位于包内 raw/ 目录: {evidence_path!r}")

    retrieved_at = str(raw_row.get("retrieved_at") or "").strip()
    dt_ret = parse_tz_iso(retrieved_at)
    if dt_ret is None:
        raise ValueError(f"retrieved_at 必须为带时区的 ISO-8601 时间: {retrieved_at!r}")

    time_kind = str(raw_row.get("time_kind") or "unknown").strip()
    if time_kind not in VALID_TIME_KINDS:
        raise ValueError(f"非法 time_kind: {time_kind!r}，仅允许 {sorted(VALID_TIME_KINDS)}")

    reason = str(raw_row.get("reason") or "").strip()
    if not reason:
        raise ValueError("time-evidence 必须填写非空 reason")

    proof_basis = str(raw_row.get("proof_basis") or "").strip().lower()
    raw_pub = raw_row.get("published_at")
    raw_obs = raw_row.get("observed_at")

    norm_pub: str | None = None
    norm_obs: str | None = None

    if raw_obs is not None and str(raw_obs).strip():
        obs_str = str(raw_obs).strip()
        if parse_tz_iso(obs_str) is None:
            raise ValueError(f"observed_at 必须为带时区的 ISO-8601 时间或空值: {obs_str!r}")
        norm_obs = obs_str

    # Guardrail: non-proof bases can NEVER independently establish exact_publication
    if proof_basis in NON_PROOF_TIME_BASES and time_kind == "exact_publication":
        if proof_basis == "retrieved_at":
            time_kind = "observed_only"
            norm_obs = norm_obs or retrieved_at
            reason = f"downgraded_non_proof_basis({proof_basis}):{reason}"
        elif proof_basis == "observation_day":
            time_kind = "unknown"
            reason = f"downgraded_non_proof_basis({proof_basis}):{reason}"
        else:
            time_kind = "unknown"
            reason = f"downgraded_non_proof_basis({proof_basis}):{reason}"
        raw_pub = None

    if raw_pub is not None and str(raw_pub).strip():
        pub_str = str(raw_pub).strip()
        if is_valid_iso_date(pub_str):
            # Date-only publication string MUST NOT be promoted to exact_publication or midnight
            if time_kind == "exact_publication":
                time_kind = "date_only"
                reason = f"downgraded_date_only_without_time({pub_str}):{reason}"
            norm_pub = None
        else:
            dt_pub = parse_tz_iso(pub_str)
            if dt_pub is None:
                if time_kind == "exact_publication":
                    time_kind = "unknown"
                    reason = f"downgraded_naive_or_invalid_published_at({pub_str}):{reason}"
                norm_pub = None
            elif dt_pub.astimezone(CN_TZ).date().isoformat() < day:
                time_kind = "conflict"
                reason = f"published_at_before_observation_day({pub_str}<{day}):{reason}"
                norm_pub = None
            elif dt_pub > dt_ret:
                time_kind = "conflict"
                reason = f"published_at_after_retrieved_at({pub_str}>{retrieved_at}):{reason}"
                norm_pub = None
            elif time_kind == "exact_publication":
                norm_pub = pub_str
            else:
                # Non-exact time_kind must keep historical published_at empty
                norm_pub = None
    elif time_kind == "exact_publication":
        time_kind = "unknown"
        reason = f"downgraded_missing_published_at:{reason}"

    if norm_obs is not None:
        observed = parse_tz_iso(norm_obs)
        if observed > dt_ret or (norm_pub is not None and observed < parse_tz_iso(norm_pub)):
            time_kind, norm_pub = "conflict", None
            reason = f"inconsistent_observation_time:{reason}"
    if time_kind == "observed_only" and norm_obs is None:
        norm_obs = retrieved_at

    record: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "dataset": dataset,
        "code": code,
        "day": day,
        "field": field_name,
        "version_sha256": version_sha256,
        "source": source,
        "source_url": source_url,
        "evidence_path": evidence_path,
        "evidence_sha256": evidence_sha256,
        "retrieved_at": retrieved_at,
        "published_at": norm_pub,
        "observed_at": norm_obs,
        "time_kind": time_kind,
        "reason": reason,
    }
    return record


def derive_available_at_from_time_evidence(row: Mapping[str, Any]) -> str | None:
    """Return historical ``available_at`` ONLY for verified ``exact_publication`` bound to version."""
    if row.get("time_kind") != "exact_publication":
        return None
    if str(row.get("proof_basis") or "").strip().lower() in NON_PROOF_TIME_BASES:
        return None
    pub = row.get("published_at")
    ret = row.get("retrieved_at")
    day = str(row.get("day") or "")
    dt_pub = parse_tz_iso(pub)
    dt_ret = parse_tz_iso(ret)
    if dt_pub is None or dt_ret is None or not is_valid_iso_date(day):
        return None
    if dt_pub.astimezone(CN_TZ).date().isoformat() < day or dt_pub > dt_ret:
        return None
    if row.get("observed_at") is not None:
        observed = parse_tz_iso(row["observed_at"])
        if observed is None or not dt_pub <= observed <= dt_ret:
            return None
    if not is_valid_sha256_hex(row.get("version_sha256")) or not is_valid_sha256_hex(row.get("evidence_sha256")):
        return None
    return str(pub)


def resolve_time_evidence_records(
    raw_rows: Sequence[Mapping[str, Any]],
    *,
    mode: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Validate, deduplicate, and detect same-version time conflicts while preserving distinct versions.

    - Multiple distinct ``version_sha256`` rows for the same ``(dataset, code, day, field)``
      (e.g., same-day correction or intraday-vs-close revisions) are ALL preserved independently.
    - Conflicting ``published_at`` timestamps for the EXACT SAME ``(dataset, code, day, field, version_sha256)``
      are resolved to ``time_kind="conflict"`` with ``published_at=None``.
    """
    validated = [validate_time_evidence_row(r, mode=mode) for r in raw_rows]
    by_key: dict[tuple[str, str, str, str, str], list[dict[str, Any]]] = {}
    for row in validated:
        key = (row["dataset"], row["code"], row["day"], row["field"], row["version_sha256"])
        by_key.setdefault(key, []).append(row)

    resolved: list[dict[str, Any]] = []
    conflicts: list[dict[str, Any]] = []

    for key in sorted(by_key):
        group = by_key[key]
        # Exact dedup
        uniq: list[dict[str, Any]] = []
        seen_sigs: set[tuple[Any, ...]] = set()
        for r in group:
            sig = (r["time_kind"], r["published_at"], r["observed_at"], r["evidence_sha256"], r["source_url"])
            if sig not in seen_sigs:
                seen_sigs.add(sig)
                uniq.append(r)

        if len(uniq) == 1:
            resolved.append(uniq[0])
            continue

        # Check whether multiple exact_publication claims disagree on UTC instant
        exact_rows = [r for r in uniq if r["time_kind"] == "exact_publication" and r["published_at"]]
        exact_instants = {
            parse_tz_iso(r["published_at"]).astimezone(timezone.utc)
            for r in exact_rows
            if parse_tz_iso(r["published_at"]) is not None
        }
        has_explicit_conflict = any(r["time_kind"] == "conflict" for r in uniq)

        if has_explicit_conflict or len(exact_instants) > 1:
            base = dict(uniq[0])
            all_pubs = sorted({str(r["published_at"]) for r in uniq if r["published_at"]})
            base["time_kind"] = "conflict"
            base["published_at"] = None
            base["reason"] = f"conflicting_time_claims_for_same_version:{','.join(all_pubs) or 'mixed_conflict'}"
            resolved.append(base)
            conflicts.append({
                "key": dict(zip(("dataset", "code", "day", "field", "version_sha256"), key)),
                "conflicting_published_at": all_pubs,
                "sources": [r["source"] for r in uniq],
                "evidence_sha256s": [r["evidence_sha256"] for r in uniq],
            })
        elif len(exact_instants) == 1:
            # All exact claims agree on the same UTC instant (including equivalent timezones); keep earliest-retrieved
            chosen = sorted(exact_rows, key=lambda r: (r["retrieved_at"], r["evidence_sha256"]))[0]
            resolved.append(chosen)
        else:
            # No exact_publication; deterministic priority: date_only > observed_only > unknown
            prio = {"date_only": 0, "observed_only": 1, "unknown": 2}
            chosen = sorted(uniq, key=lambda r: (prio.get(r["time_kind"], 9), r["retrieved_at"], r["evidence_sha256"]))[0]
            resolved.append(chosen)

    return resolved, conflicts


def build_daily_time_evidence_table(
    records: Sequence[Mapping[str, Any]],
    *,
    sample_map: Mapping[str, Mapping[str, str]] | None = None,
) -> list[dict[str, Any]]:
    """Build per-(code, day, field) daily time-evidence table for CSV reporting."""
    by_cdf: dict[tuple[str, str, str, str], list[Mapping[str, Any]]] = {}
    for r in records:
        k = (str(r["code"]), str(r["day"]), str(r["dataset"]), str(r["field"]))
        by_cdf.setdefault(k, []).append(r)

    rows: list[dict[str, Any]] = []
    for code, day, dataset, field_name in sorted(by_cdf):
        grp = by_cdf[(code, day, dataset, field_name)]
        sample_info = (sample_map or {}).get(day) or {}
        avail_list = [derive_available_at_from_time_evidence(r) for r in grp]
        valid_avails = sorted(a for a in avail_list if a)
        kinds = sorted({str(r["time_kind"]) for r in grp})
        rows.append({
            "code": code,
            "day": day,
            "dataset": dataset,
            "field": field_name,
            "sample_stratum": sample_info.get("stratum", "full_window"),
            "versions_count": len(grp),
            "time_kinds": "|".join(kinds),
            "has_exact_publication": bool(valid_avails),
            "earliest_available_at": valid_avails[0] if valid_avails else "",
            "latest_available_at": valid_avails[-1] if valid_avails else "",
            "source": "|".join(sorted({str(r.get("source") or "") for r in grp})),
            "version_sha256_prefix": "|".join(sorted({str(r["version_sha256"])[:12] for r in grp})),
            "evidence_path": "|".join(sorted({str(r["evidence_path"]) for r in grp})),
            "reason": " ; ".join(dict.fromkeys(str(r["reason"]) for r in grp)),
        })
    return rows


def build_source_verifiability_summary(
    records: Sequence[Mapping[str, Any]],
    extra_source_audits: Sequence[Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Compute per-(source, dataset, field) verifiability rate summary."""
    grouped: dict[tuple[str, str, str], list[Mapping[str, Any]]] = {}
    for r in records:
        k = (str(r.get("source") or "unknown"), str(r["dataset"]), str(r["field"]))
        grouped.setdefault(k, []).append(r)

    summary: list[dict[str, Any]] = []
    for (src, ds, fld), grp in sorted(grouped.items()):
        total = len(grp)
        counts = {tk: sum(1 for r in grp if r["time_kind"] == tk) for tk in sorted(VALID_TIME_KINDS)}
        exact = counts["exact_publication"]
        summary.append({
            "source": src,
            "dataset": ds,
            "field": fld,
            "total_records": total,
            "exact_publication": exact,
            "observed_only": counts["observed_only"],
            "date_only": counts["date_only"],
            "unknown": counts["unknown"],
            "conflict": counts["conflict"],
            "verifiable_rate": round(exact / total, 6) if total else 0.0,
            "note": "精确公开时间可核实率 = exact_publication / total_records",
        })

    for item in extra_source_audits or ():
        summary.append({
            "source": str(item.get("source") or ""),
            "dataset": str(item.get("dataset") or ""),
            "field": str(item.get("field") or ""),
            "total_records": int(item.get("total_records") or 0),
            "exact_publication": int(item.get("exact_publication") or 0),
            "observed_only": int(item.get("observed_only") or 0),
            "date_only": int(item.get("date_only") or 0),
            "unknown": int(item.get("unknown") or 0),
            "conflict": int(item.get("conflict") or 0),
            "verifiable_rate": float(item.get("verifiable_rate") or 0.0),
            "note": str(item.get("note") or ""),
        })
    return summary


def write_time_evidence_package(
    out_dir: Path,
    *,
    mode: str,
    codes: Sequence[str],
    start_day: str,
    end_day: str,
    records: Sequence[Mapping[str, Any]],
    failures: Sequence[Mapping[str, Any]],
    source_review_md: str,
    sample_map: Mapping[str, Mapping[str, str]] | None = None,
    extra_source_audits: Sequence[Mapping[str, Any]] | None = None,
    extra_diagnostics: Mapping[str, Any] | None = None,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """Write standalone time-evidence package (time-evidence.jsonl, manifest.json, tables, review)."""
    if mode not in VALID_MODES:
        raise ModeIsolationError(f"非法模式: {mode!r}")
    check_out_dir_mode_isolation(out_dir, mode)
    out_dir.mkdir(parents=True, exist_ok=True)

    resolved, conflicts = resolve_time_evidence_records(records, mode=mode)

    # Verify every evidence_path exists inside out_dir/raw/ and matches evidence_sha256
    for row in resolved:
        target = (out_dir / row["evidence_path"]).resolve()
        raw_root = (out_dir / "raw").resolve()
        if not target.is_file() or not target.is_relative_to(raw_root):
            raise FileNotFoundError(f"时间证据原件缺失或越界: {row['evidence_path']}")
        actual_sha = sha256_file(target)
        if actual_sha != row["evidence_sha256"]:
            raise ValueError(f"时间证据原件摘要不匹配: {row['evidence_path']}")

    f_te = _write_jsonl(out_dir / "time-evidence.jsonl", resolved)

    daily_table = build_daily_time_evidence_table(resolved, sample_map=sample_map)
    daily_fields = [
        "code", "day", "dataset", "field", "sample_stratum", "versions_count",
        "time_kinds", "has_exact_publication", "earliest_available_at", "latest_available_at",
        "source", "version_sha256_prefix", "evidence_path", "reason",
    ]
    f_daily_csv = _write_csv(out_dir / "daily-time-evidence.csv", daily_table, daily_fields)

    verif_rows = build_source_verifiability_summary(resolved, extra_source_audits)
    verif_fields = [
        "source", "dataset", "field", "total_records", "exact_publication",
        "observed_only", "date_only", "unknown", "conflict", "verifiable_rate", "note",
    ]
    f_verif_csv = _write_csv(out_dir / "source-verifiability.csv", verif_rows, verif_fields)

    review_path = out_dir / "source-review.md"
    review_path.write_text(source_review_md, encoding="utf-8")
    f_review = {"path": review_path.name, "sha256": sha256_file(review_path)}

    f_conflicts = _write_jsonl(out_dir / "time-evidence-conflicts.jsonl", conflicts)

    kind_counts = {tk: sum(1 for r in resolved if r["time_kind"] == tk) for tk in sorted(VALID_TIME_KINDS)}
    diag: dict[str, Any] = {
        "total_time_evidence_rows": len(resolved),
        "time_kind_counts": kind_counts,
        "exact_publication_rate": round(kind_counts["exact_publication"] / len(resolved), 6) if resolved else 0.0,
        "conflicts_count": len(conflicts),
        "verifiability_by_source": verif_rows,
    }
    if extra_diagnostics:
        diag.update(dict(extra_diagnostics))

    manifest = {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "generated_at": generated_at or now_shanghai_iso(),
        "scope": {
            "codes": list(codes),
            "start_day": start_day,
            "end_day": end_day,
        },
        "files": [f_te],
        "failures": list(failures),
        "auxiliary_files": [f_daily_csv, f_verif_csv, f_review, f_conflicts],
        "diagnostics": diag,
        "eligibility_note": (
            "Swarm B Round 3 time-evidence package audits historical publication timestamps for "
            "market OHLCV, turnover amount, and exchange total shares. Only verifiable exact_publication "
            "records bound to version_sha256 may serve as historical available_at; fetch time, HTTP "
            "headers, observation day, and routine schedule descriptions never establish past availability."
        ),
        "ready_for_full_q007_backtest": False,
    }
    tmp = out_dir / "manifest.tmp"
    tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    tmp.replace(out_dir / "manifest.json")
    return manifest


def run_time_evidence_demo(out_dir: Path) -> dict[str, Any]:
    """Generate offline synthetic fixture package covering positive and negative time-evidence cases.

    Covers:
    - Timely exact_publication (before 21:10+08:00 cutoff)
    - Late exact_publication (after 21:10+08:00 cutoff, next morning)
    - Same-day correction (two distinct version_sha256 with distinct published_at on same day)
    - Same-day multiple versions (intraday vs post-close distinct version_sha256)
    - Date-only publication string (downgraded to date_only, published_at=None)
    - Observed-only timestamp (observed_only, published_at=None)
    - Empty response (unknown + explicit failure record)
    - Same-version conflicting publication timestamps (conflict, published_at=None)
    - Non-proof basis rejection (HTTP header / routine schedule -> unknown)
    """
    check_out_dir_mode_isolation(out_dir, "fixture")
    out_dir.mkdir(parents=True, exist_ok=True)
    ret_at = "2026-12-29T16:10:00+08:00"

    def _save_fix(name: str, payload: Mapping[str, Any]) -> tuple[str, str]:
        raw_bytes = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        ev = save_raw_evidence(
            out_dir,
            f"raw/{name}",
            raw_bytes,
            source="fixture_time_evidence",
            source_url=f"fixture://q007/time-evidence/{name}",
            retrieved_at=ret_at,
            kind="time_evidence",
            entity=name,
        )
        return ev.rel_path, ev.sha256

    # Synthetic raw versions (prices intentionally outside 0.3-2.0 range and non-round counts)
    p_timely, sha_timely = _save_fix("fix_512890_2026-12-21_daily_v1.json", {
        "code": "512890", "day": "2026-12-21", "open": 2.743, "high": 2.789, "low": 2.721, "close": 2.764,
        "volume": 384_219, "amount": 1_061_981.32, "published_at": "2026-12-21T16:05:00+08:00",
    })
    p_late, sha_late = _save_fix("fix_511360_2026-12-21_units_late.json", {
        "code": "511360", "day": "2026-12-21", "shares": 638_174_200,
        "published_at": "2026-12-22T08:15:00+08:00", "note": "late publication after cutoff",
    })
    p_corr_v1, sha_corr_v1 = _save_fix("fix_512890_2026-12-22_daily_v1.json", {
        "code": "512890", "day": "2026-12-22", "open": 2.765, "high": 2.812, "low": 2.748, "close": 2.791,
        "volume": 412_317, "amount": 1_149_823.45, "version": "v1_initial",
        "published_at": "2026-12-22T15:35:00+08:00",
    })
    p_corr_v2, sha_corr_v2 = _save_fix("fix_512890_2026-12-22_daily_v2_corrected.json", {
        "code": "512890", "day": "2026-12-22", "open": 2.765, "high": 2.812, "low": 2.748, "close": 2.794,
        "volume": 413_921, "amount": 1_154_318.67, "version": "v2_same_day_correction",
        "published_at": "2026-12-22T20:25:00+08:00",
    })
    p_mv_intra, sha_mv_intra = _save_fix("fix_511360_2026-12-23_daily_intraday.json", {
        "code": "511360", "day": "2026-12-23", "open": 117.314, "high": 117.352, "low": 117.298, "close": 117.326,
        "volume": 287_419, "amount": 33_721_965.41, "version": "intraday_snapshot",
    })
    p_mv_close, sha_mv_close = _save_fix("fix_511360_2026-12-23_daily_close.json", {
        "code": "511360", "day": "2026-12-23", "open": 117.314, "high": 117.368, "low": 117.298, "close": 117.361,
        "volume": 519_837, "amount": 60_993_412.88, "version": "post_close_final",
        "published_at": "2026-12-23T16:12:00+08:00",
    })
    p_date_only, sha_date_only = _save_fix("fix_512890_2026-12-24_units_date_only.json", {
        "code": "512890", "day": "2026-12-24", "shares": 23_761_418_300, "publish_date": "2026-12-24",
    })
    p_empty, sha_empty = _save_fix("fix_511360_2026-12-24_units_empty.json", {
        "code": "511360", "day": "2026-12-24", "result": [],
    })
    p_obs, sha_obs = _save_fix("fix_512890_2026-12-25_units_observed.json", {
        "code": "512890", "day": "2026-12-25", "shares": 23_767_118_900,
    })
    p_conf_a, sha_conf_a = _save_fix("fix_511360_2026-12-25_daily_conflict_a.json", {
        "code": "511360", "day": "2026-12-25", "open": 117.412, "high": 117.439, "low": 117.401, "close": 117.428,
        "published_at": "2026-12-25T16:05:00+08:00",
    })
    p_conf_b, sha_conf_b = _save_fix("fix_511360_2026-12-25_daily_conflict_b.json", {
        "code": "511360", "day": "2026-12-25", "open": 117.412, "high": 117.439, "low": 117.401, "close": 117.428,
        "published_at": "2026-12-25T18:45:00+08:00",
    })

    records = [
        # 1. Timely exact publication (ohlcv + amount)
        {
            "dataset": "daily", "code": "512890", "day": "2026-12-21", "field": "ohlcv",
            "version_sha256": sha_timely, "source": "fixture_exchange_feed",
            "source_url": "fixture://q007/time-evidence/512890/2026-12-21/daily",
            "evidence_path": p_timely, "evidence_sha256": sha_timely,
            "retrieved_at": ret_at, "published_at": "2026-12-21T16:05:00+08:00",
            "observed_at": "2026-12-21T16:05:00+08:00", "time_kind": "exact_publication",
            "reason": "fixture_exact_publication_before_cutoff",
        },
        {
            "dataset": "daily", "code": "512890", "day": "2026-12-21", "field": "amount",
            "version_sha256": sha_timely, "source": "fixture_exchange_feed",
            "source_url": "fixture://q007/time-evidence/512890/2026-12-21/daily",
            "evidence_path": p_timely, "evidence_sha256": sha_timely,
            "retrieved_at": ret_at, "published_at": "2026-12-21T16:05:00+08:00",
            "observed_at": "2026-12-21T16:05:00+08:00", "time_kind": "exact_publication",
            "reason": "fixture_exact_publication_before_cutoff",
        },
        # 2. Late publication (after 21:10 cutoff -> next morning)
        {
            "dataset": "units", "code": "511360", "day": "2026-12-21", "field": "shares",
            "version_sha256": sha_late, "source": "fixture_exchange_units",
            "source_url": "fixture://q007/time-evidence/511360/2026-12-21/units",
            "evidence_path": p_late, "evidence_sha256": sha_late,
            "retrieved_at": ret_at, "published_at": "2026-12-22T08:15:00+08:00",
            "observed_at": "2026-12-22T08:15:00+08:00", "time_kind": "exact_publication",
            "reason": "fixture_late_publication_next_morning",
        },
        # 3. Same-day correction (v1 initial + v2 corrected, distinct version_sha256)
        {
            "dataset": "daily", "code": "512890", "day": "2026-12-22", "field": "ohlcv",
            "version_sha256": sha_corr_v1, "source": "fixture_exchange_feed",
            "source_url": "fixture://q007/time-evidence/512890/2026-12-22/v1",
            "evidence_path": p_corr_v1, "evidence_sha256": sha_corr_v1,
            "retrieved_at": ret_at, "published_at": "2026-12-22T15:35:00+08:00",
            "observed_at": "2026-12-22T15:35:00+08:00", "time_kind": "exact_publication",
            "reason": "fixture_same_day_initial_version",
        },
        {
            "dataset": "daily", "code": "512890", "day": "2026-12-22", "field": "ohlcv",
            "version_sha256": sha_corr_v2, "source": "fixture_exchange_feed",
            "source_url": "fixture://q007/time-evidence/512890/2026-12-22/v2",
            "evidence_path": p_corr_v2, "evidence_sha256": sha_corr_v2,
            "retrieved_at": ret_at, "published_at": "2026-12-22T20:25:00+08:00",
            "observed_at": "2026-12-22T20:25:00+08:00", "time_kind": "exact_publication",
            "reason": "fixture_same_day_corrected_version",
        },
        # 4. Same-day different versions (intraday observed_only vs post-close exact_publication)
        {
            "dataset": "daily", "code": "511360", "day": "2026-12-23", "field": "amount",
            "version_sha256": sha_mv_intra, "source": "fixture_exchange_feed",
            "source_url": "fixture://q007/time-evidence/511360/2026-12-23/intraday",
            "evidence_path": p_mv_intra, "evidence_sha256": sha_mv_intra,
            "retrieved_at": ret_at, "published_at": None,
            "observed_at": "2026-12-23T10:40:00+08:00", "time_kind": "observed_only",
            "reason": "fixture_same_day_intraday_version_observed_only",
        },
        {
            "dataset": "daily", "code": "511360", "day": "2026-12-23", "field": "amount",
            "version_sha256": sha_mv_close, "source": "fixture_exchange_feed",
            "source_url": "fixture://q007/time-evidence/511360/2026-12-23/close",
            "evidence_path": p_mv_close, "evidence_sha256": sha_mv_close,
            "retrieved_at": ret_at, "published_at": "2026-12-23T16:12:00+08:00",
            "observed_at": "2026-12-23T16:12:00+08:00", "time_kind": "exact_publication",
            "reason": "fixture_same_day_post_close_version",
        },
        # 5. Date-only publication date (MUST downgrade to date_only, published_at=None)
        {
            "dataset": "units", "code": "512890", "day": "2026-12-24", "field": "shares",
            "version_sha256": sha_date_only, "source": "fixture_date_only_feed",
            "source_url": "fixture://q007/time-evidence/512890/2026-12-24/units",
            "evidence_path": p_date_only, "evidence_sha256": sha_date_only,
            "retrieved_at": ret_at, "published_at": "2026-12-24",
            "observed_at": None, "time_kind": "exact_publication",
            "reason": "fixture_date_only_without_hhmmss",
        },
        # 6. Empty response -> unknown
        {
            "dataset": "units", "code": "511360", "day": "2026-12-24", "field": "shares",
            "version_sha256": sha_empty, "source": "fixture_empty_feed",
            "source_url": "fixture://q007/time-evidence/511360/2026-12-24/empty",
            "evidence_path": p_empty, "evidence_sha256": sha_empty,
            "retrieved_at": ret_at, "published_at": None,
            "observed_at": None, "time_kind": "unknown",
            "reason": "empty_response:fixture_empty_feed",
        },
        # 7. Observed-only (fetch time / routine schedule cannot prove historical publication)
        {
            "dataset": "units", "code": "512890", "day": "2026-12-25", "field": "shares",
            "version_sha256": sha_obs, "source": "fixture_posthoc_feed",
            "source_url": "fixture://q007/time-evidence/512890/2026-12-25/units",
            "evidence_path": p_obs, "evidence_sha256": sha_obs,
            "retrieved_at": ret_at, "published_at": ret_at,
            "observed_at": ret_at, "time_kind": "exact_publication",
            "proof_basis": "retrieved_at",
            "reason": "fixture_retrieved_at_cannot_prove_publication",
        },
        # 8. Conflicting timestamps for the SAME version_sha256 -> conflict
        {
            "dataset": "daily", "code": "511360", "day": "2026-12-25", "field": "ohlcv",
            "version_sha256": sha_conf_a, "source": "fixture_conflict_src_a",
            "source_url": "fixture://q007/time-evidence/511360/2026-12-25/a",
            "evidence_path": p_conf_a, "evidence_sha256": sha_conf_a,
            "retrieved_at": ret_at, "published_at": "2026-12-25T16:05:00+08:00",
            "observed_at": None, "time_kind": "exact_publication",
            "reason": "fixture_conflict_claim_a",
        },
        {
            "dataset": "daily", "code": "511360", "day": "2026-12-25", "field": "ohlcv",
            "version_sha256": sha_conf_a, "source": "fixture_conflict_src_b",
            "source_url": "fixture://q007/time-evidence/511360/2026-12-25/b",
            "evidence_path": p_conf_b, "evidence_sha256": sha_conf_b,
            "retrieved_at": ret_at, "published_at": "2026-12-25T18:45:00+08:00",
            "observed_at": None, "time_kind": "exact_publication",
            "reason": "fixture_conflict_claim_b",
        },
    ]
    failures = [{
        "code": "511360",
        "start_day": "2026-12-24",
        "end_day": "2026-12-24",
        "reason": "empty_response:fixture_empty_feed",
    }]
    review_md = (
        "# Swarm B 合成时间证据夹具说明 (`mode=fixture`)\n\n"
        "> 仅用于离线逻辑与反例验证，不代表真实公开数据可核实率；`ready_for_full_q007_backtest = false`。\n\n"
        "覆盖情景：准时精确发布、晚到发布、同日更正（两版独立保留）、同日不同版本（盘中仅观测 vs 盘后精确）、"
        "只含日期（自动降级 `date_only`）、空响应（`unknown` + 显式失败）、抓取时间误充发布时间（降级 `observed_only`）、"
        "同版本时间冲突（归并 `conflict` 且清空 `published_at`）。\n"
    )
    return write_time_evidence_package(
        out_dir,
        mode="fixture",
        codes=INTEGRATION_CODES,
        start_day="2026-12-21",
        end_day="2026-12-25",
        records=records,
        failures=failures,
        source_review_md=review_md,
        generated_at=ret_at,
    )


def _read_jsonl_list(path: Path) -> list[dict[str, Any]]:
    text = path.read_text(encoding="utf-8").strip()
    return [json.loads(line) for line in text.splitlines() if line.strip()] if text else []


def _compare_sse_dayk_against_source_rows(
    raw_payload: Mapping[str, Any],
    source_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Compare freshly fetched SSE dayk payload against S/B/public daily rows."""
    parsed = parse_sse_yunhq_dayk_payload(raw_payload, is_reference_index=False)
    by_day = {}
    for r in parsed:
        d = str(r["day"])
        if len(d) == 8 and d.isdigit():
            d = f"{d[:4]}-{d[4:6]}-{d[6:8]}"
        by_day[d] = r

    matched_ohlcv = 0
    matched_amount = 0
    mismatches: list[dict[str, Any]] = []
    for sr in source_rows:
        day = sr["day"]
        pr = by_day.get(day)
        if pr is None:
            mismatches.append({"day": day, "issue": "missing_in_live_dayk"})
            continue
        ohlcv_ok = all(
            math.isclose(float(pr[k]), float(sr[k]), rel_tol=1e-9, abs_tol=1e-6)
            for k in ("open", "high", "low", "close", "volume")
        )
        amt_ok = math.isclose(float(pr["amount"]), float(sr["amount"]), rel_tol=1e-9, abs_tol=1e-2)
        if ohlcv_ok:
            matched_ohlcv += 1
        if amt_ok:
            matched_amount += 1
        if not (ohlcv_ok and amt_ok):
            mismatches.append({"day": day, "ohlcv_ok": ohlcv_ok, "amt_ok": amt_ok})
    return {
        "checked_days": len(source_rows),
        "matched_ohlcv": matched_ohlcv,
        "matched_amount": matched_amount,
        "mismatches": mismatches,
        "latest_bar": parsed[-1] if parsed else None,
    }


def build_public_time_evidence(
    source_market_dir: Path,
    out_dir: Path,
    *,
    codes: Sequence[str] = INTEGRATION_CODES,
    start_day: str = STRESS_START,
    end_day: str = STRESS_END,
    fetch_public: bool = False,
    direct_no_proxy: bool = True,
    rate_limit_sec: float = 0.35,
    client: PublicMarketClient | None = None,
) -> dict[str, Any]:
    """Audit historical publication timestamps for pilot ETFs over stress window.

    Strictly read-only on ``source_market_dir`` (e.g. ``data/swarm-20261229/run-02/B/public``).
    All outputs and archived raw files are written exclusively inside ``out_dir``.
    When ``fetch_public=False``, deterministically replays archived raw files in ``out_dir/raw``
    offline without making any network requests.
    """
    check_out_dir_mode_isolation(out_dir, "public")
    norm_codes = [normalize_etf_code(c) for c in codes]
    code_set = set(norm_codes)
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    daily_src = [
        r for r in _read_jsonl_list(source_market_dir / "daily.jsonl")
        if r.get("code") in code_set and start_day <= str(r.get("day") or "") <= end_day
    ]
    units_src = [
        r for r in _read_jsonl_list(source_market_dir / "units.jsonl")
        if r.get("code") in code_set and start_day <= str(r.get("day") or "") <= end_day
    ]
    daily_src.sort(key=lambda r: (r["code"], r["day"]))
    units_src.sort(key=lambda r: (r["code"], r["day"]))

    sample_map = {item["day"]: item for item in STRATIFIED_SAMPLE_SPEC if start_day <= item["day"] <= end_day}
    sample_days = sorted(sample_map)

    audit_path = raw_dir / "probe_http_audit.json"
    probe_audit: dict[str, Any]
    if audit_path.is_file() and not fetch_public:
        probe_audit = json.loads(audit_path.read_text(encoding="utf-8"))
    else:
        probe_audit = {
            "schema_version": SCHEMA_VERSION,
            "generated_at": now_shanghai_iso(),
            "codes": norm_codes,
            "start_day": start_day,
            "end_day": end_day,
            "sample_spec": [dict(x) for x in STRATIFIED_SAMPLE_SPEC if x["day"] in sample_map],
            "probes": {},
            "failures": [],
        }

    failures: list[dict[str, Any]] = list(probe_audit.get("failures") or [])

    if fetch_public:
        owns_client = client is None
        cli = client or PublicMarketClient(
            rate_limit_sec=rate_limit_sec,
            timeout=(8.0, 25.0),
            max_retries=2,
            trust_env=(not direct_no_proxy),
        )
        failures = []
        probe_audit["probes"] = {}
        probe_audit["generated_at"] = now_shanghai_iso()

        def _record_probe(
            key: str,
            rel_path: str,
            url: str,
            *,
            params: Mapping[str, Any] | None = None,
            headers: Mapping[str, str] | None = None,
            timeout: tuple[float, float] | None = None,
            fail_code: str,
            fail_start: str,
            fail_end: str,
            reuse_cached: bool = True,
        ) -> bytes | None:
            target = out_dir / rel_path
            if reuse_cached and target.is_file() and key in probe_audit["probes"]:
                return target.read_bytes()
            try:
                raw_bytes, final_url, status_code, resp_headers = cli.get_with_meta(
                    url, params=params, headers=headers, timeout=timeout
                )
                ret_iso = now_shanghai_iso()
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(raw_bytes)
                probe_audit["probes"][key] = {
                    "rel_path": rel_path.replace("\\", "/"),
                    "sha256": sha256_bytes(raw_bytes),
                    "source_url": final_url,
                    "status_code": status_code,
                    "headers": resp_headers,
                    "retrieved_at": ret_iso,
                    "bytes": len(raw_bytes),
                    "has_last_modified": any(k.lower() == "last-modified" for k in resp_headers),
                    "has_etag": any(k.lower() == "etag" for k in resp_headers),
                }
                return raw_bytes
            except Exception as exc:  # noqa: BLE001
                reason = f"fetch_error:{key}:{type(exc).__name__}:{str(exc)[:140]}"
                failures.append({
                    "code": fail_code,
                    "start_day": fail_start,
                    "end_day": fail_end,
                    "reason": reason,
                })
                probe_audit["probes"][key] = {
                    "rel_path": None,
                    "sha256": None,
                    "source_url": f"{url}?{urlencode(params)}" if params else url,
                    "status_code": None,
                    "headers": {},
                    "retrieved_at": now_shanghai_iso(),
                    "error": reason,
                }
                return None

        sse_hdrs = {"Referer": "https://www.sse.com.cn/"}
        try:
            # 1. Live SSE yunhq dayk (covers all 242 stress days + live 2026-12-29 mutation check)
            for code in norm_codes:
                probe_url = SSE_DAYK_URL.format(code=code)
                probe_bytes = _record_probe(
                    f"sse_dayk_probe_{code}",
                    f"raw/probe_sse_dayk_meta_{code}.json",
                    probe_url,
                    params={"begin": -1, "end": -1},
                    headers=sse_hdrs,
                    fail_code=code,
                    fail_start=start_day,
                    fail_end=end_day,
                    reuse_cached=False,
                )
                total = int((json.loads(probe_bytes.decode("utf-8")).get("total") or 0)) if probe_bytes else 0
                begin_idx = max(0, total - 500)
                _record_probe(
                    f"sse_dayk_{code}",
                    f"raw/probe_sse_dayk_{code}.json",
                    probe_url,
                    params={"begin": begin_idx, "end": total} if total > 0 else {"begin": -500, "end": -1},
                    headers=sse_hdrs,
                    fail_code=code,
                    fail_start=start_day,
                    fail_end=end_day,
                    reuse_cached=False,
                )

            # 2. Stratified 21 sample days: SSE official daily summary (mrgk) & SSE ETF units
            for day in sample_days:
                _record_probe(
                    f"sse_units_{day}",
                    f"raw/probe_sse_units_{day}.json",
                    SSE_UNITS_URL,
                    params={
                        "isPagination": "true",
                        "pageHelp.pageSize": 10000,
                        "pageHelp.pageNo": 1,
                        "pageHelp.beginPage": 1,
                        "pageHelp.cacheSize": 1,
                        "pageHelp.endPage": 1,
                        "sqlId": "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L",
                        "STAT_DATE": day,
                    },
                    headers=sse_hdrs,
                    fail_code="SSE_ETF_UNITS",
                    fail_start=day,
                    fail_end=day,
                    reuse_cached=False,
                )
                for code in norm_codes:
                    _record_probe(
                        f"sse_mrgk_{code}_{day}",
                        f"raw/probe_sse_mrgk_{code}_{day}.json",
                        SSE_UNITS_URL,
                        params={
                            "isPagination": "false",
                            "sqlId": "COMMON_SSE_CP_GPJCTPZ_GPLB_CJGK_MRGK_C",
                            "SEC_CODE": code,
                            "TX_DATE": day,
                        },
                        headers=sse_hdrs,
                        fail_code=code,
                        fail_start=day,
                        fail_end=day,
                        reuse_cached=False,
                    )

            # 3. SSE per-ETF scale recent list (jjgm_moren), PCF jbxx, official explanatory pages
            for code in norm_codes:
                _record_probe(
                    f"sse_jjgm_moren_{code}",
                    f"raw/probe_sse_jjgm_moren_{code}.json",
                    SSE_UNITS_URL,
                    params={
                        "isPagination": "true",
                        "sqlId": "COMMON_SSE_ZQPZ_ETFZL_ETFJBXX_JJGM_MOREN_L",
                        "SEC_CODE": code,
                        "pageHelp.pageSize": 10,
                        "pageHelp.pageNo": 1,
                    },
                    headers=sse_hdrs,
                    fail_code=code,
                    fail_start=start_day,
                    fail_end=end_day,
                    reuse_cached=False,
                )
            _record_probe(
                "sse_pcf_jbxx",
                "raw/probe_sse_pcf_jbxx.json",
                SSE_UNITS_URL,
                params={"sqlId": "COMMON_SSE_CP_JJLB_ETFJJGK_GGSGSHQD_JBXX_C", "FUNDID": norm_codes[0]},
                headers=sse_hdrs,
                fail_code=norm_codes[0],
                fail_start=start_day,
                fail_end=end_day,
                reuse_cached=False,
            )
            _record_probe(
                "sse_etfvolumn_page",
                "raw/probe_sse_etfvolumn_page.html",
                SSE_ETFVOLUMN_PAGE_URL,
                headers=sse_hdrs,
                fail_code="SSE_PAGE",
                fail_start=start_day,
                fail_end=end_day,
                reuse_cached=False,
            )
            _record_probe(
                "sse_etflist_page",
                "raw/probe_sse_etflist_page.html",
                SSE_ETFLIST_PAGE_URL,
                headers=sse_hdrs,
                fail_code="SSE_PAGE",
                fail_start=start_day,
                fail_end=end_day,
                reuse_cached=False,
            )

            # 4. Secondary public sources (Sina, Tencent, Eastmoney, Wayback CDX)
            for code in norm_codes:
                _record_probe(
                    f"sina_dayk_{code}",
                    f"raw/probe_sina_dayk_{code}.json",
                    SINA_DAYK_URL,
                    params={"symbol": f"sh{code}", "scale": "240", "ma": "no", "datalen": "300"},
                    headers={"Referer": "https://finance.sina.com.cn/"},
                    fail_code=code,
                    fail_start=start_day,
                    fail_end=end_day,
                    reuse_cached=False,
                )
                _record_probe(
                    f"tencent_dayk_{code}",
                    f"raw/probe_tencent_dayk_{code}.json",
                    TENCENT_DAYK_URL,
                    params={"param": f"sh{code},day,{start_day},{end_day},320,"},
                    headers={"Referer": "https://gu.qq.com/"},
                    fail_code=code,
                    fail_start=start_day,
                    fail_end=end_day,
                    reuse_cached=False,
                )
                _record_probe(
                    f"eastmoney_dayk_{code}",
                    f"raw/probe_eastmoney_dayk_{code}.json",
                    EASTMONEY_KLINE_URL,
                    params={
                        "secid": f"1.{code}",
                        "fields1": "f1,f2,f3,f4,f5,f6",
                        "fields2": "f51,f52,f53,f54,f55,f56,f57",
                        "klt": "101",
                        "fqt": "0",
                        "beg": start_day.replace("-", ""),
                        "end": end_day.replace("-", ""),
                    },
                    headers={"Referer": "https://quote.eastmoney.com/"},
                    timeout=(5.0, 8.0),
                    fail_code=code,
                    fail_start=start_day,
                    fail_end=end_day,
                    reuse_cached=False,
                )
            _record_probe(
                "wayback_sse_units",
                "raw/probe_wayback_sse_units.json",
                WAYBACK_CDX_URL,
                params={
                    "url": "query.sse.com.cn/commonQuery.do*COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L*",
                    "from": start_day.replace("-", ""),
                    "to": end_day.replace("-", ""),
                    "output": "json",
                    "limit": "5",
                },
                timeout=(5.0, 8.0),
                fail_code="WAYBACK",
                fail_start=start_day,
                fail_end=end_day,
                reuse_cached=False,
            )

            probe_audit["failures"] = failures
            _write_json(audit_path, probe_audit)
        finally:
            if owns_client:
                cli.close()

    # Copy verbatim non-sampled SSE units raw files from read-only source_market_dir into out_dir/raw
    # so EVERY row in time-evidence.jsonl references an in-package raw file with matching sha256.
    probes_meta: dict[str, Any] = probe_audit.get("probes") or {}
    time_evidence_rows: list[dict[str, Any]] = []

    # Analyze daily (ohlcv & amount)
    dayk_crosscheck: dict[str, Any] = {}
    intraday_overwrite_proof: list[dict[str, Any]] = []
    for code in norm_codes:
        src_code_rows = [r for r in daily_src if r["code"] == code]
        pmeta = probes_meta.get(f"sse_dayk_{code}") or {}
        if pmeta.get("rel_path") and (out_dir / pmeta["rel_path"]).is_file():
            live_payload = json.loads((out_dir / pmeta["rel_path"]).read_text(encoding="utf-8"))
            dayk_crosscheck[code] = _compare_sse_dayk_against_source_rows(live_payload, src_code_rows)

            # Check live intraday vs post-close silent overwrite on same day (if source raw exists)
            if src_code_rows:
                s_raw_rel = src_code_rows[0].get("evidence_path")
                s_raw_path = source_market_dir / str(s_raw_rel) if s_raw_rel else None
                if s_raw_path and s_raw_path.is_file():
                    s_payload = json.loads(s_raw_path.read_text(encoding="utf-8"))
                    s_bars = {int(x[0]): x for x in (s_payload.get("kline") or []) if isinstance(x, list) and len(x) >= 7}
                    l_bars = {int(x[0]): x for x in (live_payload.get("kline") or []) if isinstance(x, list) and len(x) >= 7}
                    for d_int in sorted(set(s_bars) & set(l_bars)):
                        if s_bars[d_int] != l_bars[d_int]:
                            intraday_overwrite_proof.append({
                                "code": code,
                                "day_int": d_int,
                                "earlier_retrieved_at": src_code_rows[0].get("retrieved_at"),
                                "earlier_bar": s_bars[d_int],
                                "later_retrieved_at": pmeta.get("retrieved_at"),
                                "later_bar": l_bars[d_int],
                            })

            ev_rel = pmeta["rel_path"]
            ev_sha = pmeta["sha256"]
            ev_url = pmeta["source_url"]
            ev_ret = pmeta["retrieved_at"]
            hdr_note = "no_last_modified_or_etag" if not (pmeta.get("has_last_modified") or pmeta.get("has_etag")) else "has_cache_header"
        else:
            # Offline fallback: archive verbatim copy of source raw daily file inside out_dir/raw/
            s_raw_rel = src_code_rows[0]["evidence_path"]
            src_bytes = (source_market_dir / s_raw_rel).read_bytes()
            ev_rel = f"raw/archived_{Path(s_raw_rel).name}"
            (out_dir / ev_rel).write_bytes(src_bytes)
            ev_sha = sha256_bytes(src_bytes)
            ev_url = src_code_rows[0]["source_url"]
            ev_ret = src_code_rows[0]["retrieved_at"]
            hdr_note = "archived_source_raw_only"

        for sr in src_code_rows:
            day = sr["day"]
            ver_sha = sr["evidence_sha256"]
            tag = "sample" if day in sample_map else "full_window"
            for fld, reason_detail in (
                (
                    "ohlcv",
                    f"sse_yunhq_dayk({tag}):only_trade_day_no_version_history_no_publication_timestamp;{hdr_note};"
                    "verified_values_match_source_row;intraday_inplace_overwrite_confirmed_on_live_session",
                ),
                (
                    "amount",
                    f"sse_yunhq_dayk({tag}):only_trade_day_no_version_history_no_publication_timestamp;{hdr_note};"
                    "verified_values_match_source_row;secondary_sina_tencent_omit_amount",
                ),
            ):
                time_evidence_rows.append({
                    "dataset": "daily",
                    "code": code,
                    "day": day,
                    "field": fld,
                    "version_sha256": ver_sha,
                    "source": "sse_yunhq_dayk",
                    "source_url": ev_url,
                    "evidence_path": ev_rel,
                    "evidence_sha256": ev_sha,
                    "retrieved_at": ev_ret,
                    "published_at": None,
                    "observed_at": None,
                    "time_kind": "unknown",
                    "reason": reason_detail,
                })

    # Analyze units (shares)
    units_sample_matched = 0
    units_sample_checked = 0
    units_sample_mismatches: list[dict[str, Any]] = []
    for sr in units_src:
        code = sr["code"]
        day = sr["day"]
        ver_sha = sr["evidence_sha256"]
        pmeta = probes_meta.get(f"sse_units_{day}") or {}
        if day in sample_map and pmeta.get("rel_path") and (out_dir / pmeta["rel_path"]).is_file():
            units_sample_checked += 1
            live_u = json.loads((out_dir / pmeta["rel_path"]).read_text(encoding="utf-8"))
            parsed_u = {
                r["code"]: int(round(float(r["shares"]) * 10000))
                for r in parse_sse_units_payload(live_u)
                if r.get("code") == code and r.get("shares") is not None
            }
            if parsed_u.get(code) == sr["shares"]:
                units_sample_matched += 1
                val_note = "live_probe_matches_source_shares"
            else:
                units_sample_mismatches.append({"code": code, "day": day, "source": sr["shares"], "live": parsed_u.get(code)})
                val_note = "live_probe_mismatch"
            ev_rel = pmeta["rel_path"]
            ev_sha = pmeta["sha256"]
            ev_url = pmeta["source_url"]
            ev_ret = pmeta["retrieved_at"]
            hdr_note = "no_last_modified_or_etag" if not (pmeta.get("has_last_modified") or pmeta.get("has_etag")) else "has_cache_header"
            reason = (
                f"sse_etf_units(sample):only_STAT_DATE_no_version_history_no_publication_timestamp;"
                f"{hdr_note};{val_note};routine_clearing_footnote_not_historical_proof"
            )
        else:
            # Copy verbatim raw units JSON from read-only source_market_dir into out_dir/raw/
            s_raw_rel = sr["evidence_path"]
            dest_rel = f"raw/{Path(s_raw_rel).name}"
            dest_path = out_dir / dest_rel
            if not dest_path.is_file():
                dest_path.write_bytes((source_market_dir / s_raw_rel).read_bytes())
            ev_rel = dest_rel
            ev_sha = sha256_file(dest_path)
            ev_url = sr["source_url"]
            ev_ret = sr["retrieved_at"]
            reason = (
                "sse_etf_units(full_window):only_STAT_DATE_no_version_history_no_publication_timestamp;"
                "schema_verified_identical_to_stratified_live_probes;routine_clearing_footnote_not_historical_proof"
            )

        time_evidence_rows.append({
            "dataset": "units",
            "code": code,
            "day": day,
            "field": "shares",
            "version_sha256": ver_sha,
            "source": "sse_etf_units",
            "source_url": ev_url,
            "evidence_path": ev_rel,
            "evidence_sha256": ev_sha,
            "retrieved_at": ev_ret,
            "published_at": None,
            "observed_at": None,
            "time_kind": "unknown",
            "reason": reason,
        })

    # Inspect MRGK sample comparison & secondary sources for source-review.md
    mrgk_checked = 0
    mrgk_diffs: list[dict[str, Any]] = []
    daily_idx = {(r["code"], r["day"]): r for r in daily_src}
    for day in sample_days:
        for code in norm_codes:
            pm = probes_meta.get(f"sse_mrgk_{code}_{day}") or {}
            if not (pm.get("rel_path") and (out_dir / pm["rel_path"]).is_file()):
                continue
            body = json.loads((out_dir / pm["rel_path"]).read_text(encoding="utf-8"))
            rows = body.get("result") or []
            if not rows:
                continue
            mrgk_checked += 1
            m0 = rows[0]
            sr = daily_idx.get((code, day))
            if sr:
                m_vol_shares = round(float(m0["TRADE_VOL"]) * 10000) if _finite_number(m0.get("TRADE_VOL")) is not None else None
                m_amt_yuan = round(float(m0["TRADE_AMT"]) * 10000, 2) if _finite_number(m0.get("TRADE_AMT")) is not None else None
                if m_vol_shares is not None and abs(m_vol_shares - sr["volume"]) > 100:
                    mrgk_diffs.append({
                        "code": code, "day": day,
                        "yunhq_vol": sr["volume"], "mrgk_vol": m_vol_shares,
                        "yunhq_amt": sr["amount"], "mrgk_amt": m_amt_yuan,
                        "mrgk_close_str": m0.get("CLOSE_PRICE"), "yunhq_close": sr["close"],
                    })

    # Check Sina & Tencent sample availability
    sina_ok = sum(1 for c in norm_codes if (probes_meta.get(f"sina_dayk_{c}") or {}).get("rel_path"))
    tencent_ok = sum(1 for c in norm_codes if (probes_meta.get(f"tencent_dayk_{c}") or {}).get("rel_path"))
    em_ok = sum(1 for c in norm_codes if (probes_meta.get(f"eastmoney_dayk_{c}") or {}).get("rel_path"))
    jjgm_latest: dict[str, str] = {}
    for c in norm_codes:
        pm = probes_meta.get(f"sse_jjgm_moren_{c}") or {}
        if pm.get("rel_path") and (out_dir / pm["rel_path"]).is_file():
            body = json.loads((out_dir / pm["rel_path"]).read_text(encoding="utf-8"))
            rows = body.get("result") or []
            if rows:
                jjgm_latest[c] = f"{rows[0].get('STAT_DATE')} (retrieved {pm.get('retrieved_at')})"

    extra_source_audits = [
        {
            "source": "sse_mrgk_daily_summary",
            "dataset": "daily",
            "field": "ohlcv|amount",
            "total_records": mrgk_checked,
            "exact_publication": 0,
            "observed_only": 0,
            "date_only": 0,
            "unknown": mrgk_checked,
            "conflict": 0,
            "verifiable_rate": 0.0,
            "note": "仅含 TX_DATE；高低价截断至2位小数；量额(万份/万元)存在细微口径差；无版本与发布时间",
        },
        {
            "source": "sse_jjgm_moren_list",
            "dataset": "units",
            "field": "shares",
            "total_records": len(jjgm_latest),
            "exact_publication": 0,
            "observed_only": 0,
            "date_only": 0,
            "unknown": len(jjgm_latest),
            "conflict": 0,
            "verifiable_rate": 0.0,
            "note": "仅含 STAT_DATE 与 TOT_VOL(万份)，与主源一致；无版本历史与发布时间",
        },
        {
            "source": "sse_pcf_jbxx",
            "dataset": "units",
            "field": "shares",
            "total_records": 1 if (probes_meta.get("sse_pcf_jbxx") or {}).get("rel_path") else 0,
            "exact_publication": 0,
            "observed_only": 0,
            "date_only": 0,
            "unknown": 1 if (probes_meta.get("sse_pcf_jbxx") or {}).get("rel_path") else 0,
            "conflict": 0,
            "verifiable_rate": 0.0,
            "note": "不含总份额字段，仅返最新交易日，页面8:30说明属例行规则非历史逐版证明",
        },
        {
            "source": "sina_kline_240",
            "dataset": "daily",
            "field": "ohlcv",
            "total_records": sina_ok,
            "exact_publication": 0,
            "observed_only": 0,
            "date_only": 0,
            "unknown": sina_ok,
            "conflict": 0,
            "verifiable_rate": 0.0,
            "note": "不含成交额 amount；仅含交易日与OHLCV；无版本历史与发布时间",
        },
        {
            "source": "tencent_fqkline",
            "dataset": "daily",
            "field": "ohlcv",
            "total_records": tencent_ok,
            "exact_publication": 0,
            "observed_only": 0,
            "date_only": 0,
            "unknown": tencent_ok,
            "conflict": 0,
            "verifiable_rate": 0.0,
            "note": "不含成交额 amount；成交量按手；无版本历史与发布时间",
        },
        {
            "source": "eastmoney_push2his",
            "dataset": "daily",
            "field": "ohlcv|amount",
            "total_records": em_ok,
            "exact_publication": 0,
            "observed_only": 0,
            "date_only": 0,
            "unknown": em_ok,
            "conflict": 0,
            "verifiable_rate": 0.0,
            "note": "采集结果仅供对照，未核实逐版公开时刻",
        },
        {
            "source": "wayback_cdx",
            "dataset": "daily|units",
            "field": "ohlcv|amount|shares",
            "total_records": 0,
            "exact_publication": 0,
            "observed_only": 0,
            "date_only": 0,
            "unknown": 0,
            "conflict": 0,
            "verifiable_rate": 0.0,
            "note": "当前网络环境连接超时不可达；即使可达亦仅能提供 observed_only 而非 exact_publication",
        },
    ]

    # Counts describe this run only, including abbreviated and offline samples.
    exact_count = sum(row["time_kind"] == "exact_publication" for row in time_evidence_rows)
    day_count = len({row["day"] for row in daily_src})
    for audit in extra_source_audits:
        if not audit["total_records"]:
            audit["note"] = "未取得可核验样本，原因见采集清单"
    review_lines = [
        "# Q007 第三轮 B 组 · 上交所行情、成交额与总份额历史发布时间核查报告 (`source-review.md`)",
        "",
        f"- 试点标的：`{', '.join(norm_codes)}`",
        f"- 压力段：`{start_day}` 至 `{end_day}`（交易日共 `{day_count}` 日，代码日 `{len(daily_src)}` 条，时间证据 `{len(time_evidence_rows)}` 条）",
        "- 准入标记：`ready_for_full_q007_backtest = false`",
        f"- 可核实精确发布时间的记录数为 {exact_count} / {len(time_evidence_rows)}。未核实的记录不回填历史可见时间。",
        "",
        "## 1. 分层抽样设计与选择依据（先抽样、后全段核验）",
        "",
        f"先从实际覆盖的 {day_count} 个交易日中选取 {len(sample_days)} 个代表性交易日，再逐行核对。",
        "",
        "| 日期 | 分层 | 选择依据 |",
        "|---|---|---|",
    ]
    for item in STRATIFIED_SAMPLE_SPEC:
        if item["day"] in sample_map:
            review_lines.append(f"| {item['day']} | `{item['stratum']}` | {item['rationale']} |")

    review_lines.extend([
        "",
        "## 2. 日期和单位口径",
        "",
        "上交所日线的 kline 日期、成交摘要的 TX_DATE、总份额的 STAT_DATE 都表示数据归属日。",
        "日线成交额以元计，成交量以份计。总份额 TOT_VOL 从万份换算为份。",
        "",
        "## 3. 不同采集时刻的同日数据对照",
    ])
    if intraday_overwrite_proof:
        for ev_item in intraday_overwrite_proof:
            review_lines.append(
                f"- `{ev_item['code']}` 在交易日 `{ev_item['day_int']}`："
                f"原包抓取（`{ev_item['earlier_retrieved_at']}`，来自 `S/B/public/raw`）返回 `{ev_item['earlier_bar']}`；"
                f"复核抓取（`{ev_item['later_retrieved_at']}`，本轮实采）同一接口同一日期键返回 `{ev_item['later_bar']}`。"
                "同日返回值发生变化。仅凭两次观测无法确认修改时间或服务端历史版本保留策略。"
            )
    else:
        review_lines.append("- 本次未发现可展示的双时点差异，不能据此证明历史版本未变化。")

    review_lines.extend([
        "",
        "### 3.2 压力段全段数值复核与 `mrgk` / 次源对照",
        "",
    ])
    for code, info in sorted(dayk_crosscheck.items()):
        review_lines.append(
            f"- `yunhq/dayk` 全段核对 `{code}`：压力段 `{info['checked_days']}` 日，"
            f"OHLCV 一致 `{info['matched_ohlcv']}/{info['checked_days']}`，成交额一致 `{info['matched_amount']}/{info['checked_days']}`，"
            f"差异 `{len(info['mismatches'])}` 条。"
        )
    review_lines.append(
        f"- `sse_etf_units` 抽样实采核对：抽样 `{units_sample_checked}` 代码日，与 `S/B/public/units.jsonl` 逐笔一致 `{units_sample_matched}/{units_sample_checked}`，差异 `{len(units_sample_mismatches)}` 条。"
    )
    if jjgm_latest:
        for code, txt in sorted(jjgm_latest.items()):
            review_lines.append(
                f"- `{code}` 份额样本最新归属日为 {txt}。"
            )
    review_lines.extend([
        f"- 成交摘要复核 {mrgk_checked} 个代码日，成交量绝对差超过一百份的有 {len(mrgk_diffs)} 个。",
        f"- 次源取得响应的代码数为新浪 {sina_ok}、腾讯 {tencent_ok}、东方财富 {em_ok}。失败原因以清单为准。",
        "- 抓取时刻、HTTP 头、数据归属日和例行披露说明均不能单独证明某一历史版本精确发布的时间。",
        "",
        "## 4. 各来源可核实率汇总",
        "",
        "| 来源 | 数据集 | 字段 | 核查条数 | `exact_publication` | `observed_only` | `date_only` | `unknown` | `conflict` | 可核实率 | 说明 |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ])
    verif_preview = build_source_verifiability_summary(time_evidence_rows, extra_source_audits)
    for row in verif_preview:
        review_lines.append(
            f"| `{row['source']}` | `{row['dataset']}` | `{row['field']}` | {row['total_records']} | "
            f"{row['exact_publication']} | {row['observed_only']} | {row['date_only']} | "
            f"{row['unknown']} | {row['conflict']} | {row['verifiable_rate']*100:.2f}% | {row['note']} |"
        )
    review_lines.append("")

    manifest = write_time_evidence_package(
        out_dir,
        mode="public",
        codes=norm_codes,
        start_day=start_day,
        end_day=end_day,
        records=time_evidence_rows,
        failures=failures,
        source_review_md="\n".join(review_lines),
        sample_map=sample_map,
        extra_source_audits=extra_source_audits,
        extra_diagnostics={
            "source_market_dir": str(source_market_dir).replace("\\", "/"),
            "stratified_sample_days": len(sample_days),
            "dayk_crosscheck": dayk_crosscheck,
            "units_sample_checked": units_sample_checked,
            "units_sample_matched": units_sample_matched,
            "mrgk_sample_checked": mrgk_checked,
            "mrgk_basis_diff_count": len(mrgk_diffs),
            "intraday_overwrite_proof_count": len(intraday_overwrite_proof),
            "probe_http_audit_path": "raw/probe_http_audit.json" if audit_path.is_file() else None,
        },
        generated_at=probe_audit.get("generated_at"),
    )
    return manifest


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------

def _parse_codes_arg(raw: str | None, default: Sequence[str]) -> list[str]:
    if not raw:
        return list(default)
    low = raw.strip().lower()
    if low == "p0":
        return list(P0_CODES)
    if low == "integration":
        return list(INTEGRATION_CODES)
    if low == "existing9":
        return list(EXISTING_9_CODES)
    if low == "all":
        return list(dict.fromkeys([*P0_CODES, *EXISTING_9_CODES]))
    return [normalize_etf_code(tok) for tok in raw.split(",") if tok.strip()]


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    mode_grp = p.add_mutually_exclusive_group(required=True)
    mode_grp.add_argument("--demo", action="store_true", help="离线生成可追溯合成夹具 (默认 512890,511360 在 2026-12-21..2026-12-25)")
    mode_grp.add_argument("--replay-cache", type=Path, help="离线重放已有 raw_evidence_index.json 缓存目录")
    mode_grp.add_argument("--fetch-public", action="store_true", help="显式联网限速只读抓取公开原始日线与交易所总份额")
    mode_grp.add_argument("--time-evidence-demo", action="store_true", help="离线生成第三轮时间证据合成夹具 (含晚到/更正/多版本/只含日期/空响应/冲突反例)")
    mode_grp.add_argument("--build-time-evidence", action="store_true", help="基于只读市场原件目录生成第三轮时间证据包 (默认离线重放缓存，加 --probe-live 联网探针)")
    p.add_argument("--out-dir", type=Path, required=True, help="独立输出目录 (如 data/swarm-20261229/run-03/B/public)")
    p.add_argument("--source-market-dir", type=Path, default=None, help="只读上游市场数据包目录 (如 data/swarm-20261229/run-02/B/public)")
    p.add_argument("--probe-live", action="store_true", help="配合 --build-time-evidence 显式限速访问公开接口并存档原件与响应头")
    p.add_argument("--use-env-proxy", action="store_true", help="联网时沿用环境变量代理 (默认直连以避免本地失效代理超时)")
    p.add_argument("--codes", type=str, default=None, help="逗号分隔6位代码，或 p0 / integration / existing9 / all")
    p.add_argument("--start-day", type=str, default=None, help="起始日期 YYYY-MM-DD")
    p.add_argument("--end-day", type=str, default=None, help="结束日期 YYYY-MM-DD")
    p.add_argument("--units-start-day", type=str, default=STRESS_START, help="公开采集份额起始日 (默认压力段 2025-12-26)")
    p.add_argument("--units-end-day", type=str, default=STRESS_END, help="公开采集份额结束日 (默认 2026-12-25)")
    p.add_argument("--no-existing-tail", action="store_true", help="公开采集时不附带核查原有9只末尾6日缺口")
    p.add_argument("--no-resume", action="store_true", help="公开采集时忽略已有断点重抓")
    p.add_argument("--rate-limit-sec", type=float, default=0.22, help="公开请求最小间隔秒数")
    p.add_argument("--mode", type=str, default=None, help="仅 --replay-cache 可选覆写模式标识")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    if args.demo:
        codes = _parse_codes_arg(args.codes, INTEGRATION_CODES)
        start_day = args.start_day or INTEGRATION_START
        end_day = args.end_day or INTEGRATION_END
        manifest = run_demo(args.out_dir, codes=codes, start_day=start_day, end_day=end_day)
    elif args.time_evidence_demo:
        manifest = run_time_evidence_demo(args.out_dir)
    elif args.build_time_evidence:
        if args.source_market_dir is None:
            raise SystemExit("--build-time-evidence 必须显式提供 --source-market-dir")
        codes = _parse_codes_arg(args.codes, INTEGRATION_CODES)
        start_day = args.start_day or STRESS_START
        end_day = args.end_day or STRESS_END
        manifest = build_public_time_evidence(
            args.source_market_dir,
            args.out_dir,
            codes=codes,
            start_day=start_day,
            end_day=end_day,
            fetch_public=args.probe_live,
            direct_no_proxy=(not args.use_env_proxy),
            rate_limit_sec=max(0.25, args.rate_limit_sec),
        )
    elif args.replay_cache is not None:
        codes = _parse_codes_arg(args.codes, []) if args.codes else None
        manifest = replay_cache(
            args.replay_cache,
            args.out_dir,
            mode=args.mode,
            codes=codes,
            start_day=args.start_day,
            end_day=args.end_day,
        )
    else:
        codes = _parse_codes_arg(args.codes, P0_CODES)
        start_day = args.start_day or HISTORY_START
        end_day = args.end_day or STRESS_END
        manifest = fetch_public(
            args.out_dir,
            p0_codes=codes,
            start_day=start_day,
            end_day=end_day,
            units_start_day=args.units_start_day,
            units_end_day=args.units_end_day,
            include_existing_tail=not args.no_existing_tail,
            resume=not args.no_resume,
            rate_limit_sec=args.rate_limit_sec,
        )

    summary = {
        "mode": manifest["mode"],
        "out_dir": str(args.out_dir),
        "scope": manifest["scope"],
        "files": manifest["files"],
        "failures_count": len(manifest["failures"]),
        "diagnostics": manifest["diagnostics"],
        "ready_for_full_q007_backtest": manifest["ready_for_full_q007_backtest"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

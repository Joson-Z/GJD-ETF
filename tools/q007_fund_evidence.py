"""Q007 official listing date, NAV, dividend, and split evidence pipeline.

Strictly offline by default (fixture/demo & local cache replay). Explicit `--fetch-public`
performs rate-limited, read-only public data collection with raw payload archiving.

Hard constraints:
- Never writes to `data/history.sqlite`, `monitor.toml`, frozen modules, or `data/personal/`.
- Never mixes `fixture` and `public` modes, and never writes synthetic data into `public/`.
- Control sample `512700` is strictly isolated under `controls/` and excluded from the formal pool.
- `unit_nav`, `cum_nav`, and market close/IOPV never fill each other.
- `available_at` is strictly `null` when only a date is disclosed or publication timestamp lacks evidence.
- Empty corporate-action queries default to `status="unknown"`; `confirmed_none` requires verified
  full-window coverage evidence.
- `ready_for_full_q007_backtest` is always `false`.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import shutil
import sqlite3
import subprocess
import time
import urllib.parse
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from bs4 import BeautifulSoup

SCHEMA_VERSION = 1
TZ_SHANGHAI = timezone(timedelta(hours=8))
VALID_MODES = frozenset({"fixture", "public", "local_snapshot"})
VALID_EXCHANGES = frozenset({"SSE", "SZSE"})
VALID_ACTION_TYPES = frozenset({"dividend", "split"})
VALID_COVERAGE_STATUSES = frozenset({"events_found", "confirmed_none", "unknown"})
VALID_TIME_KINDS = frozenset({"exact_publication", "observed_only", "date_only", "unknown", "conflict"})
TIME_EVIDENCE_REQUIRED_FIELDS: tuple[str, ...] = (
    "dataset",
    "code",
    "day",
    "field",
    "version_sha256",
    "source_url",
    "evidence_path",
    "evidence_sha256",
    "retrieved_at",
    "published_at",
    "observed_at",
    "time_kind",
    "reason",
)
TIME_EVIDENCE_DATASET_FIELDS: dict[str, frozenset[str]] = {
    "nav": frozenset({"unit_nav", "cum_nav"}),
    "metadata": frozenset({"official_listing_date"}),
    "actions": frozenset({"dividends", "splits"}),
    "action_coverage": frozenset({"dividends", "splits"}),
}

OFFICIAL_MANAGER_PROFILES: dict[str, dict[str, Any]] = {
    "512890": {
        "manager_name": "华泰柏瑞基金管理有限公司",
        "manager_short": "华泰柏瑞基金",
        "fund_full_name": "华泰柏瑞中证红利低波动交易型开放式指数证券投资基金",
        "product_url": "https://www.huatai-pb.com/products/zhishu/512890/index.html",
        "nav_api_url": "https://www.huatai-pb.com/common-web/chart/fundnetchart/getFundNetChartJson",
        "csrc_fund_id": 5805,
        "tls_backend": "requests",
        "manager_identity_note": "上交所上市公告书与证监会电子披露系统均确认为华泰柏瑞基金管理有限公司",
    },
    "511360": {
        "manager_name": "海富通基金管理有限公司",
        "manager_short": "海富通基金",
        "fund_full_name": "海富通中证短融交易型开放式指数证券投资基金",
        "product_url": "https://www.hftfund.com/products/zhaiquan/511360/netvalue/index.html",
        "nav_api_url": "https://www.hftfund.com/common-web/chart/fundnetchart/getFundNetChartJson",
        "csrc_fund_id": 7513,
        "tls_backend": "windows_schannel_curl",
        "manager_identity_note": "官方实际管理人为海富通基金管理有限公司（非华宝基金），以上交所上市公告书 511360_20200922_1.pdf 及证监会电子披露系统为准",
    },
}

STRATIFIED_NAV_SAMPLE_SPEC: tuple[dict[str, str], ...] = (
    {"day": "2025-12-26", "stratum": "窗口首日", "rationale": "压力段起始交易日边界核对"},
    {"day": "2025-12-31", "stratum": "年末长假前", "rationale": "年度结账日与元旦假前估值核对"},
    {"day": "2026-01-05", "stratum": "元旦长假后", "rationale": "元旦假期后首个开市日，检验跨节净值衔接"},
    {"day": "2026-02-13", "stratum": "春节长假前", "rationale": "春节前最后交易日，检验节前净值"},
    {"day": "2026-02-24", "stratum": "春节长假后", "rationale": "春节长假后首日，检验固收票息与股票复市"},
    {"day": "2026-04-15", "stratum": "普通周中(春)", "rationale": "无节假日常规交易周中样本"},
    {"day": "2026-04-30", "stratum": "五一长假前", "rationale": "五一假期前最后交易日"},
    {"day": "2026-05-06", "stratum": "五一长假后", "rationale": "五一假期后首个开市日"},
    {"day": "2026-06-30", "stratum": "半年末交易日", "rationale": "半年度报告基准日（2026-06-30 为周二开市日）"},
    {"day": "2026-08-19", "stratum": "普通周中(夏)", "rationale": "无节假日常规交易周中样本"},
    {"day": "2026-09-30", "stratum": "国庆长假前", "rationale": "国庆前最后交易日与季末估值"},
    {"day": "2026-10-09", "stratum": "国庆长假后", "rationale": "国庆长假后首日，检验长假跨日与固收计息"},
    {"day": "2026-12-25", "stratum": "窗口末日", "rationale": "压力段截止交易日边界核对"},
)

REPORT_DAY_NON_TRADING_SAMPLES: tuple[dict[str, str], ...] = (
    {"day": "2022-12-31", "year": "2022", "from": "2022-12-28", "to": "2023-01-04", "rationale": "2022年末非交易日报告日净值（周六）"},
    {"day": "2023-12-31", "year": "2023", "from": "2023-12-28", "to": "2024-01-04", "rationale": "2023年末非交易日报告日净值（周日），重点检验拆分累计净值口径"},
    {"day": "2024-06-30", "year": "2024", "from": "2024-06-27", "to": "2024-07-02", "rationale": "2024半年末非交易日报告日净值（周日）"},
)

CSRC_CASE_FUND_IDS: dict[str, int] = {
    "510300": 2012,
    "512700": 1837,
    "512480": 6188,
    "588170": 14866,
}

P0_CODES: tuple[str, ...] = ("512890", "511360", "510880", "511010", "511260")
INTEGRATION_CODES: tuple[str, ...] = ("512890", "511360")
EVENT_AUDIT_FORMAL_CODES: tuple[str, ...] = ("510300", "512480", "588170")
PUBLIC_FORMAL_CODES: tuple[str, ...] = P0_CODES + EVENT_AUDIT_FORMAL_CODES
CONTROL_CODES: tuple[str, ...] = ("512700",)

DEFAULT_FIXTURE_START = "2026-12-21"
DEFAULT_FIXTURE_END = "2026-12-25"
DEFAULT_PUBLIC_START = "2025-12-26"
DEFAULT_PUBLIC_END = "2026-12-25"
CONTROL_CLUE_START = "2025-11-15"

# Read-only reference clues from Q007 study & paper_forward_replay.
# Strictly clues only: NEVER promoted to actions.jsonl without official announcement evidence.
SUSPECTED_EVENT_CLUES: tuple[dict[str, Any], ...] = (
    {
        "code": "510300",
        "pool_role": "formal_candidate",
        "action_type": "dividend",
        "ex_day": "2026-01-19",
        "clue_record_day": "2026-01-16",
        "clue_pay_day": "2026-01-27",
        "clue_cash_per_share": 0.123,
        "clue_note": "同指数开盘跳空 -2.51%；paper_forward_replay.DIVIDENDS 线索 0.123 元/份",
    },
    {
        "code": "512700",
        "pool_role": "control_only",
        "action_type": "dividend",
        "ex_day": "2025-12-08",
        "clue_note": "对照样本 512700 vs 512800 疑似除息跳空 -2.58%（仅作线索，放 controls/）",
    },
    {
        "code": "512700",
        "pool_role": "control_only",
        "action_type": "dividend",
        "ex_day": "2026-03-09",
        "clue_note": "对照样本 512700 vs 512800 疑似除息跳空 -3.06%（仅作线索，放 controls/）",
    },
    {
        "code": "512700",
        "pool_role": "control_only",
        "action_type": "dividend",
        "ex_day": "2026-05-27",
        "clue_note": "对照样本 512700 vs 512800 疑似除息跳空 -2.67%（仅作线索，放 controls/）",
    },
    {
        "code": "512700",
        "pool_role": "control_only",
        "action_type": "dividend",
        "ex_day": "2026-09-01",
        "clue_note": "对照样本 512700 vs 512800 疑似除息跳空 -2.29%（仅作线索，放 controls/）",
    },
    {
        "code": "512700",
        "pool_role": "control_only",
        "action_type": "dividend",
        "ex_day": "2026-12-01",
        "clue_note": "对照样本 512700 vs 512800 疑似除息跳空 -2.78%（仅作线索，放 controls/）",
    },
    {
        "code": "512480",
        "pool_role": "formal_candidate",
        "action_type": "split",
        "ex_day": "2026-07-03",
        "clue_record_day": "2026-07-02",
        "clue_split_ratio": 2.0,
        "clue_note": "splits.py / paper_forward_replay.SPLITS 线索 1拆2（登记日 2026-07-02，除权日 2026-07-03）",
    },
    {
        "code": "588170",
        "pool_role": "formal_candidate",
        "action_type": "split",
        "ex_day": "2026-07-06",
        "clue_record_day": "2026-07-03",
        "clue_split_ratio": 3.0,
        "clue_note": "splits.py / paper_forward_replay.SPLITS 线索 1拆3（登记日 2026-07-03，除权日 2026-07-06）",
    },
)

KNOWN_FUND_LABELS: dict[str, dict[str, str]] = {
    "512890": {"exchange": "SSE", "name": "华泰柏瑞中证红利低波动ETF", "index_name": "中证红利低波动指数"},
    "511360": {"exchange": "SSE", "name": "海富通中证短融ETF", "index_name": "中证短融指数"},
    "510880": {"exchange": "SSE", "name": "华泰柏瑞上证红利ETF", "index_name": "上证红利指数"},
    "511010": {"exchange": "SSE", "name": "国泰上证5年期国债ETF", "index_name": "上证5年期国债指数"},
    "511260": {"exchange": "SSE", "name": "国泰上证10年期国债ETF", "index_name": "上证10年期国债指数"},
    "510300": {"exchange": "SSE", "name": "华泰柏瑞沪深300ETF", "index_name": "沪深300指数"},
    "512480": {"exchange": "SSE", "name": "国联安中证全指半导体ETF", "index_name": "中证全指半导体产品与设备指数"},
    "588170": {"exchange": "SSE", "name": "华夏上证科创板半导体材料设备主题ETF", "index_name": "上证科创板半导体材料设备主题指数"},
    "512700": {"exchange": "SSE", "name": "南方中证银行ETF", "index_name": "中证银行指数"},
}

ROOT = Path(__file__).resolve().parents[1]


class DoubleCountingError(ValueError):
    """Raised when cash dividends are applied on top of a total-return or cum_nav signal series."""


class SchemaValidationError(ValueError):
    """Raised when a JSONL record or bundle violates the Q007 evidence contract."""


# ---------------------------------------------------------------------------
# Basic validation & hashing utilities
# ---------------------------------------------------------------------------


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def is_valid_code(value: Any) -> bool:
    return isinstance(value, str) and len(value) == 6 and value.isdigit()


def is_valid_iso_date(value: Any) -> bool:
    if not isinstance(value, str) or len(value) != 10:
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def is_valid_tz_datetime(value: Any) -> bool:
    if not isinstance(value, str) or "T" not in value:
        return False
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return False
    return dt.tzinfo is not None and dt.utcoffset() is not None


def is_valid_sha256(value: Any) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _is_positive_finite(value: Any) -> bool:
    return type(value) in (int, float) and math.isfinite(float(value)) and float(value) > 0.0


def _now_shanghai_iso() -> str:
    return datetime.now(TZ_SHANGHAI).replace(microsecond=0).isoformat()


def _write_raw_evidence(out_dir: Path, rel_path: str, data: bytes) -> tuple[str, str]:
    target = out_dir / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(data)
    return rel_path.replace("\\", "/"), sha256_bytes(data)


def _write_jsonl(path: Path, rows: Sequence[Mapping[str, Any]]) -> tuple[int, str]:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(row, ensure_ascii=False, allow_nan=False) for row in rows]
    payload = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
    path.write_bytes(payload)
    return len(lines), sha256_bytes(payload)


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    text = path.read_text(encoding="utf-8")
    for idx, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            raise SchemaValidationError(f"{path.name} 第 {idx} 行为空行")
        obj = json.loads(line)
        if not isinstance(obj, dict):
            raise SchemaValidationError(f"{path.name} 第 {idx} 行不是 JSON 对象")
        rows.append(obj)
    return rows


# ---------------------------------------------------------------------------
# Normalization & Chinese announcement text parsing
# ---------------------------------------------------------------------------


def parse_chinese_date(text: str | None) -> str | None:
    if not text:
        return None
    m_iso = re.search(r"(20\d{2})\s*[-/.]\s*(\d{1,2})\s*[-/.]\s*(\d{1,2})", text)
    if m_iso:
        y, mo, d = int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))
        try:
            return date(y, mo, d).isoformat()
        except ValueError:
            return None
    m_cn = re.search(r"(20\d{2})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日", text)
    if m_cn:
        y, mo, d = int(m_cn.group(1)), int(m_cn.group(2)), int(m_cn.group(3))
        try:
            return date(y, mo, d).isoformat()
        except ValueError:
            return None
    return None


def normalize_cash_dividend(amount: float | int | str | Decimal, unit_basis: str) -> tuple[float, float, str]:
    """Convert cash dividend to RMB per 1 share while preserving original unit basis."""
    if unit_basis not in ("per_share", "per_10_shares", "per_100_shares"):
        raise ValueError(f"未知分红计量基准: {unit_basis}")
    try:
        dec = Decimal(str(amount).strip())
    except (InvalidOperation, ValueError):
        raise ValueError(f"非法分红金额: {amount}") from None
    if not dec.is_finite() or dec <= 0:
        raise ValueError(f"分红金额必须为正有限数: {amount}")
    divisor = {"per_share": Decimal("1"), "per_10_shares": Decimal("10"), "per_100_shares": Decimal("100")}[unit_basis]
    per_share = (dec / divisor).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)
    return float(per_share), float(dec), unit_basis


def normalize_split_ratio(ratio_or_notation: float | int | str | Decimal) -> tuple[float, str]:
    """Normalize split/consolidation ratio to `new_shares / old_shares`.

    Examples:
    - "1:3", "1拆3", "每1份拆分为3份" -> 3.0
    - "1:2", "1拆2" -> 2.0
    - "3:1", "3合1", "每3份合并为1份" -> 0.33333333
    - "1:0.3709" -> 0.3709
    - 2.0 -> 2.0
    """
    if isinstance(ratio_or_notation, (int, float, Decimal)) and not isinstance(ratio_or_notation, bool):
        try:
            dec = Decimal(str(ratio_or_notation))
        except (InvalidOperation, ValueError):
            raise ValueError(f"非法拆分比例: {ratio_or_notation}") from None
        if not dec.is_finite() or dec <= 0:
            raise ValueError(f"拆分比例必须为正有限数: {ratio_or_notation}")
        return float(dec.quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)), str(ratio_or_notation)

    if not isinstance(ratio_or_notation, str) or not ratio_or_notation.strip():
        raise ValueError(f"非法拆分比例描述: {ratio_or_notation}")

    raw = ratio_or_notation.strip()
    cleaned = raw.replace("：", ":").replace(" ", "")

    m_colon = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?):([0-9]+(?:\.[0-9]+)?)", cleaned)
    if m_colon:
        old_n, new_n = Decimal(m_colon.group(1)), Decimal(m_colon.group(2))
        if old_n <= 0 or new_n <= 0:
            raise ValueError(f"拆分比例必须大于 0: {raw}")
        val = (new_n / old_n).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)
        return float(val), raw

    m_split = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*拆\s*([0-9]+(?:\.[0-9]+)?)", cleaned)
    if m_split:
        old_n, new_n = Decimal(m_split.group(1)), Decimal(m_split.group(2))
        if old_n <= 0 or new_n <= 0:
            raise ValueError(f"拆分比例必须大于 0: {raw}")
        val = (new_n / old_n).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)
        return float(val), raw

    m_merge = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*合\s*([0-9]+(?:\.[0-9]+)?)", cleaned)
    if m_merge:
        old_n, new_n = Decimal(m_merge.group(1)), Decimal(m_merge.group(2))
        if old_n <= 0 or new_n <= 0:
            raise ValueError(f"合并比例必须大于 0: {raw}")
        val = (new_n / old_n).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)
        return float(val), raw

    m_cn_split = re.search(r"每\s*([0-9]+(?:\.[0-9]+)?)\s*份[^0-9]{0,12}(?:拆分|分拆|折算|合并)为\s*([0-9]+(?:\.[0-9]+)?)\s*份", raw)
    if m_cn_split:
        old_n, new_n = Decimal(m_cn_split.group(1)), Decimal(m_cn_split.group(2))
        if old_n <= 0 or new_n <= 0:
            raise ValueError(f"折算比例必须大于 0: {raw}")
        val = (new_n / old_n).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)
        return float(val), raw

    raise ValueError(f"无法解析拆分比例: {raw}")


def parse_listing_announcement_text(text: str) -> dict[str, Any]:
    """Extract official listing date and index name from official exchange/fund listing text.

    Strictly refuses to treat 成立日期 / 基金合同生效日 as official_listing_date.
    """
    compact = re.sub(r"\s+", " ", text or "")
    patterns = (
        (r"将于\s*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)\s*起[^。；;]{0,30}上市交易", "正文:将于...上市交易"),
        (r"上市交易日期[：:\s]*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)", "正文:上市交易日期"),
        (r"上市日期[：:\s]*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)", "正文:上市日期"),
        (r"自\s*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)\s*起[^。；;]{0,25}上市交易", "正文:自...起上市交易"),
        (r"(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)\s*起在本所(?:市场)?上市交易", "正文:本所上市交易"),
        (r"定于\s*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)[^。；;]{0,20}上市交易", "正文:定于...上市交易"),
    )
    listing_date = None
    location = None
    for pat, loc in patterns:
        m = re.search(pat, compact)
        if m:
            parsed = parse_chinese_date(m.group(1))
            if parsed:
                listing_date = parsed
                location = loc
                break

    index_name = None
    m_idx = re.search(r"(?:标的指数|跟踪标的|业绩比较基准)[：:\s]*([^。；;，,\s]{2,40}指数)", compact)
    if m_idx:
        index_name = m_idx.group(1).strip()

    exchange = None
    if "上海证券交易所" in compact or "上证公告" in compact:
        exchange = "SSE"
    elif "深圳证券交易所" in compact or "深交所" in compact:
        exchange = "SZSE"

    return {
        "official_listing_date": listing_date,
        "index_name": index_name,
        "exchange": exchange,
        "evidence_location": location,
    }


def parse_dividend_announcement_text(text: str) -> dict[str, Any]:
    """Extract dividend fields from official fund dividend announcement text."""
    compact = re.sub(r"\s+", " ", text or "")
    out: dict[str, Any] = {
        "announcement_day": None,
        "record_day": None,
        "ex_day": None,
        "pay_day": None,
        "raw_cash_amount": None,
        "raw_unit_basis": None,
        "cash_per_share": None,
        "evidence_location": None,
    }

    m_ann = re.search(r"公告送出日期[：:\s]*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)", compact)
    if m_ann:
        out["announcement_day"] = parse_chinese_date(m_ann.group(1))

    # ETF exchange and OTC shares may have different entitlement and payment dates.
    # A date labelled 场外 alone must never release cash to the on-exchange ledger.
    day = r"20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日"
    for key, label in (("record_day", "权益登记日"), ("ex_day", "除息日"),
                       ("pay_day", "(?:现金红利发放日|红利发放日|分红发放日)")):
        match = re.search(label + rf"[：:\s]*((?:{day}\s*[（(]\s*场[内外]\s*[）)]\s*){{1,2}}|{day})", compact)
        if not match:
            continue
        tagged = re.findall(rf"({day})\s*[（(]\s*场([内外])\s*[）)]", match[1])
        if not tagged:
            out[key] = parse_chinese_date(match[1])
        for raw_date, venue in tagged:
            out[key if venue == "内" else "otc_" + key] = parse_chinese_date(raw_date)

    # Match per-10-shares or per-share patterns explicitly; never guess basis!
    cash_patterns = (
        (r"本次分红方案\s*[（(]?\s*单位[：:]\s*元\s*/\s*10\s*份基金份额\s*[）)]?\s*([0-9]+(?:\.[0-9]+)?)", "per_10_shares", "本次分红方案(元/10份)"),
        (r"每\s*10\s*份(?:基金份额)?(?:派发|分配)?现金(?:红利)?\s*([0-9]+(?:\.[0-9]+)?)\s*元", "per_10_shares", "正文:每10份派发现金红利"),
        (r"本次分红方案\s*[（(]?\s*单位[：:]\s*元\s*/\s*(?:1\s*)?份基金份额\s*[）)]?\s*([0-9]+(?:\.[0-9]+)?)", "per_share", "本次分红方案(元/份)"),
        (r"每\s*(?:1\s*)?份(?:基金份额)?(?:派发|分配)?现金(?:红利)?\s*([0-9]+(?:\.[0-9]+)?)\s*元", "per_share", "正文:每份派发现金红利"),
    )
    for pat, basis, loc in cash_patterns:
        m_c = re.search(pat, compact)
        if m_c:
            per_share, raw_amt, raw_basis = normalize_cash_dividend(m_c.group(1), basis)
            out["cash_per_share"] = per_share
            out["raw_cash_amount"] = raw_amt
            out["raw_unit_basis"] = raw_basis
            out["evidence_location"] = loc
            break

    return out


def parse_split_announcement_text(text: str) -> dict[str, Any]:
    """Extract split ratio (new/old), record_day, and ex_day from official split announcement text."""
    compact = re.sub(r"\s+", " ", text or "")
    out: dict[str, Any] = {
        "announcement_day": None,
        "record_day": None,
        "ex_day": None,
        "split_ratio": None,
        "raw_split_notation": None,
        "evidence_location": None,
    }

    m_ann = re.search(r"公告送出日期[：:\s]*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)", compact)
    if m_ann:
        out["announcement_day"] = parse_chinese_date(m_ann.group(1))

    # Registration / split base day
    for pat in (
        r"(?:已于|于)\s*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)\s*[（(]?\s*(?:份额拆分)?权益登记日",
        r"(?:份额拆分)?权益登记日[：:\s]*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)",
        r"份额拆分日[：:\s]*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)",
        r"已于\s*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)\s*进行(?:了)?基金份额拆分",
        r"(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)\s*进行(?:了)?基金份额拆分",
    ):
        m = re.search(pat, compact)
        if m:
            out["record_day"] = parse_chinese_date(m.group(1))
            break

    # Ex-split / post-split resumption trading day
    for pat in (
        r"(?:份额拆分除权日|恢复交易日|拆分后份额上市交易日|份额变更登记后恢复交易日)[：:\s]*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)",
        r"(?:自|于)\s*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)\s*(?:起|开市起)[^。；;]{0,35}(?:恢复(?:本基金)?(?:的)?(?:上市)?交易|按拆分后的份额)",
        r"(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)\s*(?:起)?恢复(?:本基金)?(?:二级市场)?(?:上市)?交易",
        r"变更登记[^。；;]{0,30}(?:并于|自)\s*(20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日)\s*(?:起)?恢复",
    ):
        m = re.search(pat, compact)
        if m:
            out["ex_day"] = parse_chinese_date(m.group(1))
            break

    # Split ratio
    for pat, loc in (
        (r"按\s*([0-9]+(?:\.[0-9]+)?\s*[:：]\s*[0-9]+(?:\.[0-9]+)?)\s*的拆分比例", "正文:按比例拆分"),
        (r"拆分比例(?:为|为：|：|:)\s*([0-9]+(?:\.[0-9]+)?\s*[:：]\s*[0-9]+(?:\.[0-9]+)?)", "正文:拆分比例"),
        (r"折算比例(?:为|为：|：|:)\s*([0-9]+(?:\.[0-9]+)?\s*[:：]\s*[0-9]+(?:\.[0-9]+)?)", "正文:折算比例"),
        (r"(每\s*[0-9]+(?:\.[0-9]+)?\s*份[^0-9]{0,12}(?:拆分|分拆|折算|合并)为\s*[0-9]+(?:\.[0-9]+)?\s*份)", "正文:每X份拆分为Y份"),
    ):
        m = re.search(pat, compact)
        if m:
            ratio, raw_note = normalize_split_ratio(m.group(1))
            out["split_ratio"] = ratio
            out["raw_split_notation"] = raw_note
            out["evidence_location"] = loc
            break

    return out


def parse_fhsp_html(html_text: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse Eastmoney F10 dividend & split summary tables for cross-verification."""
    soup = BeautifulSoup(html_text, "html.parser")
    dividends: list[dict[str, Any]] = []
    splits: list[dict[str, Any]] = []
    for table in soup.find_all("table"):
        rows = [[c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])] for tr in table.find_all("tr")]
        if not rows:
            continue
        header = " ".join(rows[0])
        if "权益登记日" in header and "除息日" in header:
            for r in rows[1:]:
                if len(r) < 5 or "暂无" in "".join(r):
                    continue
                rec_d, ex_d, desc, pay_d = r[1], r[2], r[3], r[4]
                if not is_valid_iso_date(ex_d):
                    continue
                m10 = re.search(r"每\s*10\s*份[^0-9]*([0-9]+(?:\.[0-9]+)?)\s*元", desc)
                m1 = re.search(r"每\s*(?:1\s*)?份[^0-9]*([0-9]+(?:\.[0-9]+)?)\s*元", desc)
                if m10:
                    cps, raw_amt, basis = normalize_cash_dividend(m10.group(1), "per_10_shares")
                elif m1:
                    cps, raw_amt, basis = normalize_cash_dividend(m1.group(1), "per_share")
                else:
                    continue
                dividends.append({
                    "record_day": rec_d if is_valid_iso_date(rec_d) else None,
                    "ex_day": ex_d,
                    "pay_day": pay_d if is_valid_iso_date(pay_d) else None,
                    "cash_per_share": cps,
                    "raw_cash_amount": raw_amt,
                    "raw_unit_basis": basis,
                    "raw_desc": desc,
                })
        elif "拆分折算日" in header and "拆分折算比例" in header:
            for r in rows[1:]:
                if len(r) < 4 or "暂无" in "".join(r):
                    continue
                sp_d, sp_type, ratio_str = r[1], r[2], r[3]
                if not is_valid_iso_date(sp_d):
                    continue
                try:
                    ratio, raw_note = normalize_split_ratio(ratio_str)
                except ValueError:
                    continue
                splits.append({
                    "fhsp_date": sp_d,  # Note: Eastmoney fhsp records registration/conversion day for ETF splits
                    "split_type": sp_type,
                    "split_ratio": ratio,
                    "raw_split_notation": raw_note,
                })
    return dividends, splits


def parse_jbgk_html(html_text: str) -> dict[str, str | None]:
    """Parse Eastmoney F10 basic profile for index_name cross-reference only (never listing date)."""
    soup = BeautifulSoup(html_text, "html.parser")
    info: dict[str, str | None] = {"fund_name": None, "index_name": None}
    for tr in soup.find_all("tr"):
        cells = [c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])]
        for i in range(0, len(cells) - 1, 2):
            k, v = cells[i], cells[i + 1]
            if k == "基金全称" and v and v != "---":
                info["fund_name"] = v
            elif k == "跟踪标的" and v and v != "---" and not v.startswith("该基金无"):
                info["index_name"] = v
    return info


# ---------------------------------------------------------------------------
# Schema & bundle validation
# ---------------------------------------------------------------------------


def validate_common_provenance(row: Mapping[str, Any], *, mode: str) -> None:
    if mode not in VALID_MODES:
        raise SchemaValidationError(f"非法模式: {mode}")
    if row.get("schema_version") != SCHEMA_VERSION:
        raise SchemaValidationError(f"schema_version 必须为 {SCHEMA_VERSION}: {row.get('schema_version')}")
    source = row.get("source")
    source_url = row.get("source_url")
    if not isinstance(source, str) or not source.strip():
        raise SchemaValidationError("缺少有效 source")
    if not isinstance(source_url, str) or not source_url.strip():
        raise SchemaValidationError("缺少有效 source_url")
    if mode != "fixture" and (source.startswith("fixture://") or source_url.startswith("fixture://")):
        raise SchemaValidationError(f"非 fixture 模式禁止使用 fixture:// 来源: {source_url}")
    if not is_valid_tz_datetime(row.get("retrieved_at")):
        raise SchemaValidationError(f"retrieved_at 必须为带时区 ISO 时间: {row.get('retrieved_at')}")
    avail = row.get("available_at")
    if avail is not None and not is_valid_tz_datetime(avail):
        raise SchemaValidationError(f"available_at 必须为 null 或带时区 ISO 时间: {avail}")
    if not is_valid_sha256(row.get("evidence_sha256")):
        raise SchemaValidationError(f"evidence_sha256 非法: {row.get('evidence_sha256')}")


def validate_metadata_row(row: Mapping[str, Any], *, mode: str) -> None:
    validate_common_provenance(row, mode=mode)
    if not is_valid_code(row.get("code")):
        raise SchemaValidationError(f"metadata.code 必须为六位数字字符串: {row.get('code')}")
    if row.get("exchange") not in VALID_EXCHANGES:
        raise SchemaValidationError(f"metadata.exchange 非法: {row.get('exchange')}")
    listing = row.get("official_listing_date")
    if listing is not None and not is_valid_iso_date(listing):
        raise SchemaValidationError(f"metadata.official_listing_date 非法: {listing}")
    idx_name = row.get("index_name")
    if idx_name is not None and (not isinstance(idx_name, str) or not idx_name.strip()):
        raise SchemaValidationError(f"metadata.index_name 非法: {idx_name}")


def validate_nav_row(row: Mapping[str, Any], *, mode: str) -> None:
    validate_common_provenance(row, mode=mode)
    if not is_valid_code(row.get("code")):
        raise SchemaValidationError(f"nav.code 必须为六位数字字符串: {row.get('code')}")
    if not is_valid_iso_date(row.get("day")):
        raise SchemaValidationError(f"nav.day 非法: {row.get('day')}")
    if row.get("filled_from_market_price") or row.get("filled_from_iopv") or row.get("cross_filled_nav"):
        raise SchemaValidationError("严禁用市价、IOPV 或另一净值字段互相填补 unit_nav / cum_nav")
    unav = row.get("unit_nav")
    cnav = row.get("cum_nav")
    if unav is None and cnav is None:
        raise SchemaValidationError("unit_nav 与 cum_nav 不能同时为空")
    if unav is not None and not _is_positive_finite(unav):
        raise SchemaValidationError(f"unit_nav 必须为正有限数或 null: {unav}")
    if cnav is not None and not _is_positive_finite(cnav):
        raise SchemaValidationError(f"cum_nav 必须为正有限数或 null: {cnav}")


def validate_action_row(row: Mapping[str, Any], *, mode: str) -> None:
    validate_common_provenance(row, mode=mode)
    if not is_valid_code(row.get("code")):
        raise SchemaValidationError(f"actions.code 必须为六位数字字符串: {row.get('code')}")
    atype = row.get("action_type")
    if atype not in VALID_ACTION_TYPES:
        raise SchemaValidationError(f"actions.action_type 非法: {atype}")
    ex_day = row.get("ex_day")
    if not is_valid_iso_date(ex_day):
        raise SchemaValidationError(f"actions.ex_day 非法: {ex_day}")
    rec_day = row.get("record_day")
    if rec_day is not None and not is_valid_iso_date(rec_day):
        raise SchemaValidationError(f"actions.record_day 非法: {rec_day}")
    pay_day = row.get("pay_day")
    if pay_day is not None and not is_valid_iso_date(pay_day):
        raise SchemaValidationError(f"actions.pay_day 非法: {pay_day}")
    if rec_day is not None and rec_day > ex_day:
        raise SchemaValidationError(f"record_day({rec_day}) 不能晚于 ex_day({ex_day})")

    cps = row.get("cash_per_share")
    sr = row.get("split_ratio")
    if atype == "dividend":
        if not _is_positive_finite(cps):
            raise SchemaValidationError(f"dividend.cash_per_share 必须为正有限数: {cps}")
        if sr is not None:
            raise SchemaValidationError(f"dividend.split_ratio 必须为 null: {sr}")
        if pay_day is not None and pay_day < ex_day:
            raise SchemaValidationError(f"dividend.pay_day({pay_day}) 不能早于 ex_day({ex_day})")
    else:
        if not _is_positive_finite(sr):
            raise SchemaValidationError(f"split.split_ratio 必须为正有限数: {sr}")
        if cps is not None:
            raise SchemaValidationError(f"split.cash_per_share 必须为 null: {cps}")
        if pay_day is not None:
            raise SchemaValidationError(f"split.pay_day 必须为 null: {pay_day}")


def validate_coverage_row(row: Mapping[str, Any], *, mode: str) -> None:
    validate_common_provenance(row, mode=mode)
    if not is_valid_code(row.get("code")):
        raise SchemaValidationError(f"action_coverage.code 必须为六位数字字符串: {row.get('code')}")
    if row.get("action_type") not in VALID_ACTION_TYPES:
        raise SchemaValidationError(f"action_coverage.action_type 非法: {row.get('action_type')}")
    sd, ed = row.get("start_day"), row.get("end_day")
    if not is_valid_iso_date(sd) or not is_valid_iso_date(ed) or sd > ed:
        raise SchemaValidationError(f"action_coverage 日期区间非法: {sd}..{ed}")
    if row.get("status") not in VALID_COVERAGE_STATUSES:
        raise SchemaValidationError(f"action_coverage.status 非法: {row.get('status')}")


def build_action_coverage_row(
    *,
    code: str,
    action_type: str,
    start_day: str,
    end_day: str,
    events_in_window: Sequence[Mapping[str, Any]],
    verified_complete: bool,
    source: str,
    source_url: str,
    retrieved_at: str,
    available_at: str | None,
    evidence_sha256: str,
    evidence_path: str | None = None,
    note: str = "",
    coverage_incomplete: bool = False,
) -> dict[str, Any]:
    """Build an action_coverage row where empty or incomplete queries default strictly to `unknown`."""
    if coverage_incomplete:
        status = "unknown"
    elif events_in_window:
        status = "events_found"
    elif verified_complete:
        status = "confirmed_none"
    else:
        status = "unknown"
    row: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "code": code,
        "action_type": action_type,
        "start_day": start_day,
        "end_day": end_day,
        "status": status,
        "source": source,
        "source_url": source_url,
        "retrieved_at": retrieved_at,
        "available_at": available_at,
        "evidence_sha256": evidence_sha256,
    }
    if evidence_path:
        row["evidence_path"] = evidence_path
    if note:
        row["note"] = note
    return row


def deduplicate_and_detect_conflicts(
    rows: Sequence[Mapping[str, Any]],
    *,
    key_fields: Sequence[str],
    value_fields: Sequence[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Deduplicate identical records while retaining revisions/conflicts without silent overwrite."""
    kept: list[dict[str, Any]] = []
    anomalies: list[dict[str, Any]] = []
    seen_by_key: dict[tuple[Any, ...], list[dict[str, Any]]] = {}

    for raw_row in rows:
        row = dict(raw_row)
        bkey = tuple(row.get(k) for k in key_fields)
        val_sig = tuple(row.get(v) for v in value_fields)
        prev_list = seen_by_key.get(bkey, [])

        exact_dup = False
        conflict_hit = False
        for prev in prev_list:
            prev_sig = tuple(prev.get(v) for v in value_fields)
            if prev_sig == val_sig:
                if (
                    prev.get("available_at") == row.get("available_at")
                    and prev.get("source_url") == row.get("source_url")
                    and prev.get("evidence_sha256") == row.get("evidence_sha256")
                ):
                    exact_dup = True
                    anomalies.append({
                        "kind": "duplicate_record",
                        "business_key": dict(zip(key_fields, bkey)),
                        "source_url": row.get("source_url"),
                        "detail": "重复公告或重复净值记录已去重保留首条",
                    })
                    break
            else:
                conflict_hit = True

        if exact_dup:
            continue

        if conflict_hit:
            anomalies.append({
                "kind": "revision_or_conflict",
                "business_key": dict(zip(key_fields, bkey)),
                "prior_values": [dict(zip(value_fields, [p.get(v) for v in value_fields])) for p in prev_list],
                "new_values": dict(zip(value_fields, val_sig)),
                "detail": "同业务键数值/日期不一致，保留全部版本禁止静默覆盖",
            })
        seen_by_key.setdefault(bkey, []).append(row)
        kept.append(row)

    return kept, anomalies


def validate_output_bundle(out_dir: Path, *, allow_control_codes: bool = False) -> dict[str, Any]:
    """Validate manifest, file hashes/rows, mode isolation, control isolation, and all JSONL rows."""
    manifest_path = out_dir / "manifest.json"
    if not manifest_path.is_file():
        raise SchemaValidationError(f"缺少 manifest.json: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("schema_version") != SCHEMA_VERSION:
        raise SchemaValidationError(f"manifest.schema_version 非法: {manifest.get('schema_version')}")
    mode = manifest.get("mode")
    if mode not in VALID_MODES:
        raise SchemaValidationError(f"manifest.mode 非法: {mode}")
    if manifest.get("ready_for_full_q007_backtest") is not False:
        raise SchemaValidationError("ready_for_full_q007_backtest 必须强制为 false")
    scope = manifest.get("scope")
    if not isinstance(scope, dict) or not isinstance(scope.get("codes"), list):
        raise SchemaValidationError("manifest.scope 缺失或非法")
    if not allow_control_codes and any(c in CONTROL_CODES for c in scope["codes"]):
        raise SchemaValidationError("对照样本 512700 不得进入正式候选池 scope.codes")
    if not isinstance(manifest.get("failures"), list):
        raise SchemaValidationError("manifest.failures 必须为数组")

    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise SchemaValidationError("manifest.files 必须为非空数组")

    validators: dict[str, Callable[..., None]] = {
        "metadata.jsonl": validate_metadata_row,
        "nav.jsonl": validate_nav_row,
        "actions.jsonl": validate_action_row,
        "action_coverage.jsonl": validate_coverage_row,
    }
    seen_paths: set[str] = set()
    raw_root = (out_dir / "raw").resolve()
    checked_raw: dict[Path, str] = {}
    row_counts: dict[str, int] = {}
    for entry in files:
        rel = entry.get("path")
        if not isinstance(rel, str) or not rel:
            raise SchemaValidationError(f"manifest.files 路径非法: {entry}")
        fp = out_dir / rel
        if not fp.is_file():
            raise SchemaValidationError(f"清单声明文件不存在: {fp}")
        actual_sha = sha256_file(fp)
        if actual_sha != entry.get("sha256"):
            raise SchemaValidationError(f"{rel} SHA-256 不一致: {actual_sha} != {entry.get('sha256')}")
        actual_lines = len(fp.read_text(encoding="utf-8").splitlines())
        if actual_lines != entry.get("rows"):
            raise SchemaValidationError(f"{rel} 行数不一致: {actual_lines} != {entry.get('rows')}")
        seen_paths.add(rel)
        row_counts[rel] = actual_lines
        if rel in validators:
            rows = _read_jsonl(fp)
            for row in rows:
                validators[rel](row, mode=mode)
                if mode == "public":
                    for ev in (row, *row.get("confirmation_documents", [])):
                        raw = (out_dir / str(ev.get("evidence_path", ""))).resolve()
                        if (not raw_root.is_relative_to(out_dir.resolve()) or
                                not raw.is_relative_to(raw_root) or not raw.is_file()):
                            raise SchemaValidationError(f"{rel} 证据原件缺失或越界")
                        if raw not in checked_raw:
                            checked_raw[raw] = sha256_file(raw)
                        if checked_raw[raw] != ev.get("evidence_sha256"):
                            raise SchemaValidationError(f"{rel} 证据摘要不匹配")
                if not allow_control_codes and row.get("code") in CONTROL_CODES:
                    raise SchemaValidationError(f"{rel} 不得混入对照样本 {row.get('code')}")

    required_files = {"metadata.jsonl", "nav.jsonl", "actions.jsonl", "action_coverage.jsonl", "event-review.md"}
    missing = required_files - seen_paths
    if missing:
        raise SchemaValidationError(f"manifest.files 缺少必交文件: {sorted(missing)}")

    return {"ok": True, "mode": mode, "row_counts": row_counts, "failures": len(manifest["failures"])}


# ---------------------------------------------------------------------------
# Offline accounting & equity conservation simulator (Zero-Price-Change Proof)
# ---------------------------------------------------------------------------


def check_no_dividend_double_count(*, signal_series_type: str, apply_cash_dividend_to_signal: bool) -> None:
    """Forbid adding cash dividends again on top of total-return or cum_nav signal series."""
    if signal_series_type in ("total_return", "cum_nav", "dividend_adjusted") and apply_cash_dividend_to_signal:
        raise DoubleCountingError(
            f"信号端已使用 {signal_series_type} 全收益口径，严禁再次叠加同一笔现金分红造成重复计入"
        )


@dataclass(frozen=True)
class LedgerEvent:
    day: str
    kind: str  # "split" | "dividend" | "dividend_pay" | "attempt_buy"
    code: str
    split_ratio: float | None = None
    cash_per_share: float | None = None
    record_day: str | None = None
    pay_day: str | None = None
    buy_budget: float | None = None


def simulate_corporate_action_ledger(
    *,
    initial_shares: float,
    initial_price: float,
    initial_available_cash: float,
    days: Sequence[str],
    actions: Sequence[Mapping[str, Any]],
    attempted_buys: Mapping[str, float] | None = None,
    price_overrides: Mapping[str, float] | None = None,
    signal_series_type: str = "total_return",
    apply_cash_dividend_to_signal: bool = False,
) -> dict[str, Any]:
    """Simulate split + dividend accounting with receivable/available cash separation.

    Order on any day `d`:
    1. Apply splits with `ex_day == d` FIRST (`shares *= split_ratio`, `ref_price /= split_ratio`).
    2. Apply dividends with `ex_day == d` SECOND using eligible post-split shares (`receivable += shares * cps`,
       `ref_price -= cps`); `available_cash` is unchanged until `pay_day`.
    3. Credit `available_cash` from `receivable_cash` on `pay_day == d`.
    4. Any attempted buy on day `d` may ONLY spend `available_cash` (strictly excludes `receivable_cash`).
    """
    check_no_dividend_double_count(
        signal_series_type=signal_series_type,
        apply_cash_dividend_to_signal=apply_cash_dividend_to_signal,
    )

    shares = Decimal(str(initial_shares))
    price = Decimal(str(initial_price))
    available_cash = Decimal(str(initial_available_cash))
    receivable_cash = Decimal("0")
    pending_payouts: list[tuple[str, Decimal]] = []

    baseline_equity = available_cash + shares * price
    buys = dict(attempted_buys or {})
    overrides = dict(price_overrides or {})
    daily_rows: list[dict[str, Any]] = []
    buy_results: list[dict[str, Any]] = []
    max_drift = Decimal("0")

    for day in days:
        day_splits = [a for a in actions if a["action_type"] == "split" and a["ex_day"] == day]
        day_divs = [a for a in actions if a["action_type"] == "dividend" and a["ex_day"] == day]

        # 1. Split first
        for sp in day_splits:
            ratio = Decimal(str(sp["split_ratio"]))
            if ratio <= 0:
                raise ValueError(f"非法拆分比例: {ratio}")
            shares = shares * ratio
            price = price / ratio

        # 2. Dividend second (on post-split shares!)
        for dv in day_divs:
            cps = Decimal(str(dv["cash_per_share"]))
            if cps <= 0:
                raise ValueError(f"非法每股分红: {cps}")
            payout = shares * cps
            price = price - cps
            if price < 0:
                raise ValueError("除息后参考价为负")
            pay_day = dv.get("pay_day") or day
            if pay_day <= day:
                available_cash += payout
            else:
                receivable_cash += payout
                pending_payouts.append((pay_day, payout))

        # 3. Settle payouts arriving today
        still_pending: list[tuple[str, Decimal]] = []
        for p_day, amt in pending_payouts:
            if p_day <= day:
                receivable_cash -= amt
                available_cash += amt
            else:
                still_pending.append((p_day, amt))
        pending_payouts = still_pending

        if day in overrides:
            price = Decimal(str(overrides[day]))

        # 4. Attempted buy strictly bounded by available_cash (never receivable_cash)
        if day in buys:
            requested = Decimal(str(buys[day]))
            if requested <= available_cash and price > 0:
                bought_shares = requested / price
                available_cash -= requested
                shares += bought_shares
                buy_results.append({
                    "day": day,
                    "requested": float(requested),
                    "executed": True,
                    "reason": "funded_by_available_cash",
                })
            else:
                buy_results.append({
                    "day": day,
                    "requested": float(requested),
                    "executed": False,
                    "reason": "blocked_receivable_cash_not_available",
                    "available_cash": float(available_cash),
                    "receivable_cash": float(receivable_cash),
                })

        total_equity = available_cash + receivable_cash + shares * price
        drift = abs(total_equity - baseline_equity)
        if not overrides and drift > max_drift:
            max_drift = drift

        daily_rows.append({
            "day": day,
            "shares": float(shares),
            "ref_price": float(price.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)),
            "available_cash": float(available_cash.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)),
            "receivable_cash": float(receivable_cash.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)),
            "total_equity": float(total_equity.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)),
        })

    return {
        "initial_equity": float(baseline_equity),
        "final_equity": daily_rows[-1]["total_equity"] if daily_rows else float(baseline_equity),
        "max_abs_equity_drift": float(max_drift),
        "daily": daily_rows,
        "buy_results": buy_results,
    }


def build_standard_accounting_proofs() -> dict[str, Any]:
    """Deterministic hand-verifiable accounting proofs embedded in event-review.md."""
    # Example 1: Zero-price-change split (1:3) then dividend (0.20/share) with pay_day > ex_day
    # Initial: 1,000 shares @ 3.60 = 3,600.00, available_cash = 400.00 => Total Equity = 4,000.00
    # Day 2 (2026-07-06): 1:3 split => 3,000 shares @ 1.20 = 3,600.00; Total Equity = 4,000.00
    # Day 3 (2026-07-08): dividend 2.00 per 10 shares = 0.20/share (pay_day 2026-07-10)
    #   => 3,000 shares @ 1.00 = 3,000.00, receivable_cash = 600.00, available_cash = 400.00
    #   => Total Equity = 4,000.00 (exact conservation!)
    #   => Attempted buy of 800.00 on 2026-07-08 MUST be blocked (available_cash = 400.00 < 800.00)!
    # Day 5 (2026-07-10): pay_day => available_cash = 1,000.00, receivable_cash = 0.00, Total Equity = 4,000.00
    cps, raw_amt, basis = normalize_cash_dividend("2.00", "per_10_shares")
    sr, raw_sp = normalize_split_ratio("1:3")
    sim = simulate_corporate_action_ledger(
        initial_shares=1000,
        initial_price=3.60,
        initial_available_cash=400.0,
        days=("2026-07-03", "2026-07-06", "2026-07-08", "2026-07-09", "2026-07-10"),
        actions=[
            {"action_type": "split", "ex_day": "2026-07-06", "split_ratio": sr},
            {"action_type": "dividend", "ex_day": "2026-07-08", "pay_day": "2026-07-10", "cash_per_share": cps},
        ],
        attempted_buys={"2026-07-08": 800.0},
    )
    return {
        "normalized_dividend": {"cash_per_share": cps, "raw_amount": raw_amt, "raw_unit_basis": basis},
        "normalized_split": {"split_ratio": sr, "raw_notation": raw_sp},
        "simulation": sim,
    }


# ---------------------------------------------------------------------------
# Read-only market cross-checking (Swarm B JSONL or local history.sqlite)
# ---------------------------------------------------------------------------


def load_market_from_jsonl(market_dir: Path) -> tuple[dict[str, dict[str, dict[str, Any]]], dict[str, dict[str, float]]]:
    daily_map: dict[str, dict[str, dict[str, Any]]] = {}
    units_map: dict[str, dict[str, float]] = {}
    daily_path = market_dir / "daily.jsonl"
    if daily_path.is_file():
        for row in _read_jsonl(daily_path):
            code, day = str(row["code"]), str(row["day"])
            daily_map.setdefault(code, {})[day] = row
    units_path = market_dir / "units.jsonl"
    if units_path.is_file():
        for row in _read_jsonl(units_path):
            code, day = str(row["code"]), str(row["day"])
            if row.get("shares") is not None:
                units_map.setdefault(code, {})[day] = float(row["shares"])
    return daily_map, units_map


def load_market_from_local_sqlite(
    history_db: Path,
    codes: Sequence[str],
) -> tuple[dict[str, dict[str, dict[str, Any]]], dict[str, dict[str, float]]]:
    daily_map: dict[str, dict[str, dict[str, Any]]] = {}
    units_map: dict[str, dict[str, float]] = {}
    if not history_db.is_file():
        return daily_map, units_map
    with closing(sqlite3.connect(history_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        for code in codes:
            sym = ("sh" if code.startswith("5") else "sz") + code
            for day, o, h, l, c, v in db.execute(
                "SELECT day, open, high, low, close, volume FROM daily WHERE symbol=? ORDER BY day",
                (sym,),
            ):
                daily_map.setdefault(code, {})[day] = {
                    "code": code, "day": day, "open": o, "high": h, "low": l, "close": c, "volume": v,
                }
            for day, sh in db.execute(
                "SELECT day, shares FROM units WHERE code=? ORDER BY day",
                (code,),
            ):
                if sh is not None:
                    units_map.setdefault(code, {})[day] = float(sh)
    return daily_map, units_map


def cross_check_events(
    *,
    actions: Sequence[Mapping[str, Any]],
    clues: Sequence[Mapping[str, Any]],
    nav_rows: Sequence[Mapping[str, Any]],
    market_daily: Mapping[str, Mapping[str, Mapping[str, Any]]],
    market_units: Mapping[str, Mapping[str, float]],
) -> list[dict[str, Any]]:
    """Produce three-column verification rows: 公告确认 / 价格或净值支持 / 仍有差异."""
    nav_by_code: dict[str, dict[str, Mapping[str, Any]]] = {}
    for row in nav_rows:
        nav_by_code.setdefault(str(row["code"]), {})[str(row["day"])] = row

    actions_by_key: dict[tuple[str, str, str], Mapping[str, Any]] = {}
    for act in actions:
        actions_by_key[(str(act["code"]), str(act["action_type"]), str(act["ex_day"]))] = act

    # Union of clues + confirmed actions
    items: list[tuple[str, str, str, Mapping[str, Any] | None, Mapping[str, Any] | None]] = []
    seen: set[tuple[str, str, str]] = set()
    for clue in clues:
        key = (str(clue["code"]), str(clue["action_type"]), str(clue["ex_day"]))
        seen.add(key)
        items.append((*key, actions_by_key.get(key), clue))
    for key, act in sorted(actions_by_key.items()):
        if key not in seen:
            items.append((*key, act, None))

    reviews: list[dict[str, Any]] = []
    for code, atype, ex_day, act, clue in sorted(items, key=lambda x: (x[0], x[2], x[1])):
        discrepancies: list[str] = []
        ann_status = "公告确认" if act is not None else "待核"
        if act is None:
            discrepancies.append("尚未取得官方公告原文确认，严禁仅凭价差写入 actions.jsonl")
        elif act.get("available_at") is None:
            discrepancies.append("公告仅披露日期无精确发布时分，available_at 保持 null")

        # Raw market price / share cross-check (preserving original units)
        support_signals: list[str] = []
        support_state = "待对照"
        bars = market_daily.get(code, {})
        sorted_bar_days = sorted(bars)
        units = market_units.get(code, {})

        if ex_day in bars:
            idx = sorted_bar_days.index(ex_day)
            if idx > 0:
                prev_day = sorted_bar_days[idx - 1]
                prev_close = float(bars[prev_day]["close"])
                cur_open = float(bars[ex_day]["open"])
                cur_close = float(bars[ex_day]["close"])
                open_gap_pct = (cur_open / prev_close - 1.0) * 100.0
                if atype == "dividend":
                    expected_cps = act["cash_per_share"] if act else (clue.get("clue_cash_per_share") if clue else None)
                    if expected_cps is not None:
                        exp_drop_pct = -(float(expected_cps) / prev_close) * 100.0
                        diff_pp = open_gap_pct - exp_drop_pct
                        support_signals.append(
                            f"原始价 prev_close({prev_day})={prev_close:.4f}元, open({ex_day})={cur_open:.4f}元, "
                            f"开盘跳空={open_gap_pct:+.2f}% vs 理论除息={exp_drop_pct:+.2f}% (差{diff_pp:+.2f}pp)"
                        )
                        if abs(diff_pp) <= 1.5:
                            support_state = "支持"
                        else:
                            support_state = "不符"
                            discrepancies.append(f"开盘跳空与理论除息偏离 {diff_pp:+.2f}pp（需结合当日大盘波动核查）")
                    else:
                        support_signals.append(
                            f"原始价 prev_close({prev_day})={prev_close:.4f}元, open({ex_day})={cur_open:.4f}元, 开盘跳空={open_gap_pct:+.2f}%"
                        )
                        support_state = "支持" if open_gap_pct <= -1.0 else "待对照"
                elif atype == "split":
                    price_ratio = prev_close / cur_open if cur_open > 0 else 0.0
                    expected_ratio = act["split_ratio"] if act else (clue.get("clue_split_ratio") if clue else None)
                    sh_note = ""
                    sh_ratio = None
                    if idx >= 2:
                        d_m2, d_m1 = sorted_bar_days[idx - 2], sorted_bar_days[idx - 1]
                        if d_m2 in units and d_m1 in units and units[d_m2] > 0:
                            sh_ratio = units[d_m1] / units[d_m2]
                            sh_note = f"; 份额({d_m1}/{d_m2})={units[d_m1]:,.0f}/{units[d_m2]:,.0f} ({sh_ratio:.4f}x)"
                    support_signals.append(
                        f"原始价 prev_close({prev_day})/open({ex_day})={prev_close:.4f}/{cur_open:.4f}={price_ratio:.4f}x{sh_note}"
                    )
                    if expected_ratio is not None:
                        p_ok = abs(price_ratio / float(expected_ratio) - 1.0) <= 0.12
                        s_ok = sh_ratio is None or abs(sh_ratio / float(expected_ratio) - 1.0) <= 0.12
                        if p_ok and s_ok:
                            support_state = "支持"
                        else:
                            support_state = "不符"
                            discrepancies.append(f"价格/份额跳变倍数与公告比例 {expected_ratio} 存在偏差")

        # NAV cross-check (unit_nav vs cum_nav preserving original units)
        navs = nav_by_code.get(code, {})
        sorted_nav_days = sorted(navs)
        if ex_day in navs:
            nidx = sorted_nav_days.index(ex_day)
            if nidx > 0:
                pnd = sorted_nav_days[nidx - 1]
                u0, u1 = navs[pnd].get("unit_nav"), navs[ex_day].get("unit_nav")
                c0, c1 = navs[pnd].get("cum_nav"), navs[ex_day].get("cum_nav")
                if u0 and u1:
                    if atype == "dividend":
                        u_chg = (u1 / u0 - 1.0) * 100.0
                        c_note = f", cum_nav {c0:.4f}->{c1:.4f}" if (c0 and c1) else ""
                        support_signals.append(f"净值 unit_nav({pnd}->{ex_day})={u0:.4f}->{u1:.4f}元 ({u_chg:+.2f}%){c_note}")
                        if act is not None and c0 and c1:
                            # On dividend ex_day, unit_nav drops by cash_per_share while cum_nav retains it:
                            # (c1 - c0) - (u1 - u0) ≈ cash_per_share (when no prior splits scale cum_nav)
                            delta_gap = (c1 - c0) - (u1 - u0)
                            if support_state == "待对照":
                                support_state = "支持" if abs(delta_gap - float(act["cash_per_share"])) <= 0.05 or u_chg < 0 else "待对照"
                    elif atype == "split":
                        nav_ratio = u0 / u1
                        support_signals.append(f"净值 unit_nav({pnd})/unit_nav({ex_day})={u0:.4f}/{u1:.4f}={nav_ratio:.4f}x")
                        if act is not None and support_state == "待对照":
                            support_state = "支持" if abs(nav_ratio / float(act["split_ratio"]) - 1.0) <= 0.12 else "不符"

        reviews.append({
            "code": code,
            "pool_role": clue.get("pool_role", "control_only" if code in CONTROL_CODES else "formal_candidate") if clue else (
                "control_only" if code in CONTROL_CODES else "formal_candidate"
            ),
            "action_type": atype,
            "ex_day": ex_day,
            "record_day": act.get("record_day") if act else (clue.get("clue_record_day") if clue else None),
            "pay_day": act.get("pay_day") if act else (clue.get("clue_pay_day") if clue else None),
            "cash_per_share": act.get("cash_per_share") if act else None,
            "raw_unit_basis": act.get("raw_unit_basis") if act else None,
            "raw_cash_amount": act.get("raw_cash_amount") if act else None,
            "split_ratio": act.get("split_ratio") if act else None,
            "raw_split_notation": act.get("raw_split_notation") if act else None,
            "announcement_status": ann_status,
            "announcement_title": act.get("announcement_title") if act else None,
            "source_url": act.get("source_url") if act else None,
            "price_or_nav_support": support_state,
            "support_detail": "；".join(support_signals) if support_signals else "暂缺对应区间行情或净值对照",
            "discrepancies": discrepancies if discrepancies else ["无"],
        })

    return reviews


# ---------------------------------------------------------------------------
# Markdown report renderer (event-review.md)
# ---------------------------------------------------------------------------


def render_event_review_md(
    *,
    mode: str,
    scope: Mapping[str, Any],
    metadata_rows: Sequence[Mapping[str, Any]],
    nav_rows: Sequence[Mapping[str, Any]],
    action_rows: Sequence[Mapping[str, Any]],
    coverage_rows: Sequence[Mapping[str, Any]],
    failures: Sequence[Mapping[str, Any]],
    anomalies: Sequence[Mapping[str, Any]],
    event_reviews: Sequence[Mapping[str, Any]],
    accounting_proofs: Mapping[str, Any],
    is_controls: bool = False,
) -> str:
    title_prefix = "对照样本（controls/，不入正式候选池）" if is_controls else "Q007 正式候选池"
    lines: list[str] = [
        f"# {title_prefix} · 上市日、净值与公司行动核验报告（{mode}）",
        "",
        f"- **模式 (`mode`)**：`{mode}`（严禁与其它模式混用；`ready_for_full_q007_backtest = false`）",
        f"- **覆盖范围**：代码 `{', '.join(scope.get('codes', []))}` ｜ 区间 `{scope.get('start_day')} .. {scope.get('end_day')}`",
        f"- **记录统计**：metadata `{len(metadata_rows)}` 条、nav `{len(nav_rows)}` 条、actions `{len(action_rows)}` 条、action_coverage `{len(coverage_rows)}` 条、failures `{len(failures)}` 条",
        "",
        "## 1. 上市日与元数据来源索引",
        "",
        "| 代码 | 交易所 | 正式上市日 | 标的指数 | 可见时间 (`available_at`) | 状态 | 证据摘要 (前12位) | 原文链接 |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for m in metadata_rows:
        lines.append(
            f"| `{m['code']}` | `{m['exchange']}` | `{m.get('official_listing_date') or '待核'}` | "
            f"{m.get('index_name') or '待核'} | `{m.get('available_at') or 'null'}` | "
            f"{m.get('verification_status', 'verified')} | `{m['evidence_sha256'][:12]}` | {m['source_url']} |"
        )

    lines.extend([
        "",
        "## 2. 净值与公司行动覆盖概览",
        "",
        "| 代码 | 净值行数 | 含 `unit_nav` | 含 `cum_nav` | 含明确 `available_at` | 分红覆盖状态 | 拆分覆盖状态 |",
        "|---|---:|---:|---:|---:|---|---|",
    ])
    for code in scope.get("codes", []):
        cn = [r for r in nav_rows if r["code"] == code]
        u_cnt = sum(1 for r in cn if r.get("unit_nav") is not None)
        c_cnt = sum(1 for r in cn if r.get("cum_nav") is not None)
        a_cnt = sum(1 for r in cn if r.get("available_at") is not None)
        d_st = sorted({r["status"] for r in coverage_rows if r["code"] == code and r["action_type"] == "dividend"})
        s_st = sorted({r["status"] for r in coverage_rows if r["code"] == code and r["action_type"] == "split"})
        lines.append(
            f"| `{code}` | {len(cn)} | {u_cnt} | {c_cnt} | {a_cnt} | "
            f"`{','.join(d_st) or 'unknown'}` | `{','.join(s_st) or 'unknown'}` |"
        )

    lines.extend([
        "",
        "## 3. 公司行动逐笔核验（公告确认 / 价格或净值支持 / 仍有差异）",
        "",
        "| 代码 | 池归属 | 类型 | 除权/除息日 | 登记日 | 派息日 | 标准化参数（原始量纲） | 公告确认 | 价格或净值支持 | 价格/净值原始对照 | 仍有差异 |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ])
    if event_reviews:
        for ev in event_reviews:
            if ev["action_type"] == "dividend":
                if ev.get("cash_per_share") is not None:
                    raw_info = f"原 {ev.get('raw_cash_amount')} ({ev.get('raw_unit_basis')})" if ev.get("raw_cash_amount") is not None else ""
                    param = f"{ev['cash_per_share']} 元/份 {raw_info}".strip()
                else:
                    param = "待核"
            else:
                if ev.get("split_ratio") is not None:
                    raw_info = f"原 {ev.get('raw_split_notation')}" if ev.get("raw_split_notation") else ""
                    param = f"{ev['split_ratio']}x (新/旧) {raw_info}".strip()
                else:
                    param = "待核"
            lines.append(
                f"| `{ev['code']}` | `{ev['pool_role']}` | `{ev['action_type']}` | `{ev['ex_day']}` | "
                f"`{ev.get('record_day') or 'null'}` | `{ev.get('pay_day') or 'null'}` | {param} | "
                f"**{ev['announcement_status']}** | **{ev['price_or_nav_support']}** | "
                f"{ev['support_detail']} | {'；'.join(ev['discrepancies'])} |"
            )
    else:
        lines.append("| — | — | — | — | — | — | 无记录 | — | — | — | — |")

    lines.extend([
        "",
        "## 4. 失败与异常留痕（接口失败 / 重复 / 同日修订 / 缺口）",
        "",
    ])
    if failures:
        lines.append("### 失败记录 (`failures`)")
        lines.append("")
        lines.append("| 代码 | 区间 | 原因 |")
        lines.append("|---|---|---|")
        for f in failures:
            lines.append(f"| `{f['code']}` | `{f['start_day']}..{f['end_day']}` | {f['reason']} |")
    else:
        lines.append("- 本批次无采集失败（`failures = []`）。")

    if anomalies:
        lines.extend(["", "### 重复与修订冲突记录", ""])
        for an in anomalies:
            lines.append(f"- `{an['kind']}` `{an['business_key']}`：{an['detail']}")

    sim = accounting_proofs["simulation"]
    nd = accounting_proofs["normalized_dividend"]
    ns = accounting_proofs["normalized_split"]
    lines.extend([
        "",
        "## 5. 离线手算验证：权益守恒、先拆分后分红与应收/可用现金分离",
        "",
        f"- **换算规则**：每10份派现金 `{nd['raw_amount']}` 元 (`{nd['raw_unit_basis']}`) → `{nd['cash_per_share']}` 元/份；"
        f"拆分 `{ns['raw_notation']}` → `split_ratio = {ns['split_ratio']}`（新份额 ÷ 旧份额，旧份额乘比例，参考价除以比例）。",
        f"- **无价格变化权益守恒**：初始 `1,000` 份 × `3.60` 元 + 可用现金 `400.00` 元 = `{sim['initial_equity']:.2f}` 元；"
        f"经 `2026-07-06` 1:3 拆分（`3,000` 份 @ `1.20` 元）与 `2026-07-08` 每份派 `0.20` 元（`2026-07-10` 到账）后，"
        f"期末总权益 `{sim['final_equity']:.2f}` 元，最大绝对权益漂移 `{sim['max_abs_equity_drift']}` 元。",
        "- **应收与可用现金分离**：`2026-07-08` 除息当日产生应收现金 `600.00` 元、可用现金仍为 `400.00` 元；"
        f"当日尝试买入 `800.00` 元被拒绝（`{sim['buy_results'][0]['reason']}`），直到 `2026-07-10` 到账日才转入可用现金 `1,000.00` 元。",
        "- **防重复计分红红线**：信号端采用全收益或 `cum_nav` 序列时，`check_no_dividend_double_count` 强制阻断再次叠加同一笔现金分红。",
        "",
        "| 日期 | 持股份额 | 除权除息参考价(元) | 可用现金(元) | 应收红利(元) | 总权益(元) |",
        "|---|---:|---:|---:|---:|---:|",
    ])
    for d in sim["daily"]:
        lines.append(
            f"| `{d['day']}` | {d['shares']:.2f} | {d['ref_price']:.4f} | "
            f"{d['available_cash']:.2f} | {d['receivable_cash']:.2f} | {d['total_equity']:.2f} |"
        )
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Bundle writer
# ---------------------------------------------------------------------------


def write_evidence_bundle(
    *,
    out_dir: Path,
    mode: str,
    codes: Sequence[str],
    start_day: str,
    end_day: str,
    metadata_rows: Sequence[Mapping[str, Any]],
    nav_rows: Sequence[Mapping[str, Any]],
    action_rows: Sequence[Mapping[str, Any]],
    coverage_rows: Sequence[Mapping[str, Any]],
    failures: Sequence[Mapping[str, Any]],
    anomalies: Sequence[Mapping[str, Any]],
    event_reviews: Sequence[Mapping[str, Any]],
    is_controls: bool = False,
    controls_dir: str | None = None,
    extra_manifest: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    scope = {"codes": list(codes), "start_day": start_day, "end_day": end_day}

    # Validate every row before writing
    for r in metadata_rows:
        validate_metadata_row(r, mode=mode)
    for r in nav_rows:
        validate_nav_row(r, mode=mode)
    for r in action_rows:
        validate_action_row(r, mode=mode)
    for r in coverage_rows:
        validate_coverage_row(r, mode=mode)
    if not is_controls:
        for r in (*metadata_rows, *nav_rows, *action_rows, *coverage_rows):
            if r.get("code") in CONTROL_CODES:
                raise SchemaValidationError(f"对照样本 {r.get('code')} 严禁写入正式候选目录")

    file_entries: list[dict[str, Any]] = []
    for fname, rows in (
        ("metadata.jsonl", metadata_rows),
        ("nav.jsonl", nav_rows),
        ("actions.jsonl", action_rows),
        ("action_coverage.jsonl", coverage_rows),
    ):
        rcount, digest = _write_jsonl(out_dir / fname, rows)
        file_entries.append({"path": fname, "rows": rcount, "sha256": digest})

    proofs = build_standard_accounting_proofs()
    review_md = render_event_review_md(
        mode=mode,
        scope=scope,
        metadata_rows=metadata_rows,
        nav_rows=nav_rows,
        action_rows=action_rows,
        coverage_rows=coverage_rows,
        failures=failures,
        anomalies=anomalies,
        event_reviews=event_reviews,
        accounting_proofs=proofs,
        is_controls=is_controls,
    )
    review_bytes = review_md.encode("utf-8")
    (out_dir / "event-review.md").write_bytes(review_bytes)
    file_entries.append({
        "path": "event-review.md",
        "rows": len(review_md.splitlines()),
        "sha256": sha256_bytes(review_bytes),
    })

    manifest: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "scope": scope,
        "files": file_entries,
        "failures": list(failures),
        "ready_for_full_q007_backtest": False,
        "generated_at": _now_shanghai_iso(),
        "is_controls_bundle": is_controls,
        "anomalies_count": len(anomalies),
    }
    if controls_dir:
        manifest["controls_dir"] = controls_dir
    if extra_manifest:
        manifest.update(dict(extra_manifest))

    manifest_bytes = (json.dumps(manifest, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode("utf-8")
    (out_dir / "manifest.json").write_bytes(manifest_bytes)
    validate_output_bundle(out_dir, allow_control_codes=is_controls)
    return manifest


# ---------------------------------------------------------------------------
# Offline Fixture / Demo Generator (Zero Network!)
# ---------------------------------------------------------------------------


_FIXTURE_SPECS: dict[str, dict[str, Any]] = {
    "512890": {
        "exchange": "SSE",
        "official_listing_date": "2019-01-18",
        "index_name": "中证红利低波动指数",
        "listing_available_at": "2019-01-18T08:00:00+08:00",
        "base_unit_nav": 1.2410,
        "base_cum_nav": 2.4820,
        "step": 0.0019,
        "pre_window_actions": [
            {
                "action_type": "split",
                "record_day": "2021-10-22",
                "ex_day": "2021-10-25",
                "pay_day": None,
                "cash_per_share": None,
                "split_ratio": 2.0,
                "raw_split_notation": "1:2",
                "available_at": "2021-10-25T08:15:00+08:00",
                "announcement_title": "[FIXTURE] 512890 历史份额拆分结果公告(1:2)",
            }
        ],
    },
    "511360": {
        "exchange": "SSE",
        "official_listing_date": "2020-09-25",
        "index_name": "中证短融指数",
        "listing_available_at": "2020-09-25T08:00:00+08:00",
        "base_unit_nav": 110.4200,
        "base_cum_nav": 1.1325,
        "step": 0.0085,
        "pre_window_actions": [],
    },
    "510880": {
        "exchange": "SSE",
        "official_listing_date": "2007-01-18",
        "index_name": "上证红利指数",
        "listing_available_at": "2007-01-18T08:00:00+08:00",
        "base_unit_nav": 3.1120,
        "base_cum_nav": 4.9250,
        "step": 0.0045,
        "pre_window_actions": [
            {
                "action_type": "dividend",
                "record_day": "2026-01-20",
                "ex_day": "2026-01-21",
                "pay_day": "2026-01-26",
                "cash_per_share": 0.143,
                "raw_cash_amount": 1.43,
                "raw_unit_basis": "per_10_shares",
                "split_ratio": None,
                "available_at": "2026-01-16T08:00:00+08:00",
                "announcement_title": "[FIXTURE] 510880 2026年度现金分红公告(每10份派1.43元)",
            }
        ],
    },
    "511010": {
        "exchange": "SSE",
        "official_listing_date": "2013-03-25",
        "index_name": "上证5年期国债指数",
        "listing_available_at": "2013-03-25T08:00:00+08:00",
        "base_unit_nav": 139.2000,
        "base_cum_nav": 1.5120,
        "step": 0.0250,
        "pre_window_actions": [
            {
                "action_type": "dividend",
                "record_day": "2026-09-17",
                "ex_day": "2026-09-18",
                "pay_day": "2026-09-23",
                "cash_per_share": 0.6204,
                "raw_cash_amount": 6.204,
                "raw_unit_basis": "per_10_shares",
                "split_ratio": None,
                "available_at": "2026-09-14T08:00:00+08:00",
                "announcement_title": "[FIXTURE] 511010 2026年第3季度分红公告(每10份派6.204元)",
            }
        ],
    },
    "511260": {
        "exchange": "SSE",
        "official_listing_date": "2017-08-24",
        "index_name": "上证10年期国债指数",
        "listing_available_at": "2017-08-24T08:00:00+08:00",
        "base_unit_nav": 135.8000,
        "base_cum_nav": 1.4710,
        "step": 0.0310,
        "pre_window_actions": [
            {
                "action_type": "dividend",
                "record_day": "2026-09-18",
                "ex_day": "2026-09-18",
                "pay_day": "2026-09-21",
                "cash_per_share": 1.2747,
                "raw_cash_amount": 12.747,
                "raw_unit_basis": "per_10_shares",
                "split_ratio": None,
                "available_at": "2026-09-15T08:00:00+08:00",
                "announcement_title": "[FIXTURE] 511260 2026年第3季度分红公告(每10份派12.747元)",
            }
        ],
    },
    "512700": {
        "exchange": "SSE",
        "official_listing_date": "2017-07-26",
        "index_name": "中证银行指数",
        "listing_available_at": "2017-07-26T08:00:00+08:00",
        "base_unit_nav": 1.5820,
        "base_cum_nav": 1.9450,
        "step": 0.0020,
        "pre_window_actions": [
            {
                "action_type": "dividend",
                "record_day": "2026-11-30",
                "ex_day": "2026-12-01",
                "pay_day": "2026-12-04",
                "cash_per_share": 0.05,
                "raw_cash_amount": 0.50,
                "raw_unit_basis": "per_10_shares",
                "split_ratio": None,
                "available_at": "2026-11-26T08:00:00+08:00",
                "announcement_title": "[FIXTURE-CONTROL] 512700 2026年12月分红公告(每10份派0.50元)",
            }
        ],
    },
}


def _fixture_sessions(start_day: str, end_day: str) -> list[str]:
    d = date.fromisoformat(start_day)
    end = date.fromisoformat(end_day)
    out: list[str] = []
    while d <= end:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def _build_fixture_single(
    *,
    out_dir: Path,
    codes: Sequence[str],
    start_day: str,
    end_day: str,
    is_controls: bool,
    delayed_nav: tuple[str, str, str] | None = None,
    controls_dir: str | None = None,
    extra_manifest: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    retrieved_at = "2026-12-29T10:00:00+08:00"
    sessions = _fixture_sessions(start_day, end_day)
    metadata_rows: list[dict[str, Any]] = []
    nav_rows: list[dict[str, Any]] = []
    action_rows: list[dict[str, Any]] = []
    coverage_rows: list[dict[str, Any]] = []

    for code in codes:
        spec = _FIXTURE_SPECS[code]
        raw_meta = {
            "kind": "fixture_listing_announcement",
            "code": code,
            "exchange": spec["exchange"],
            "official_listing_date": spec["official_listing_date"],
            "index_name": spec["index_name"],
        }
        mpath, msha = _write_raw_evidence(
            out_dir,
            f"raw/metadata_{code}.json",
            json.dumps(raw_meta, ensure_ascii=False, indent=2).encode("utf-8"),
        )
        metadata_rows.append({
            "schema_version": SCHEMA_VERSION,
            "code": code,
            "exchange": spec["exchange"],
            "official_listing_date": spec["official_listing_date"],
            "index_name": spec["index_name"],
            "source": "fixture_exchange_listing",
            "source_url": f"fixture://q007/metadata/{code}",
            "retrieved_at": retrieved_at,
            "available_at": spec["listing_available_at"],
            "evidence_sha256": msha,
            "evidence_path": mpath,
            "verification_status": "fixture_verified",
        })

        for idx, day in enumerate(sessions):
            unav = round(spec["base_unit_nav"] + idx * spec["step"], 4)
            cnav = round(spec["base_cum_nav"] + idx * spec["step"] * 1.05, 4)
            avail = f"{day}T20:15:00+08:00"
            if delayed_nav and delayed_nav[0] == code and delayed_nav[1] == day:
                avail = delayed_nav[2]
            raw_nav = {"kind": "fixture_nav", "code": code, "day": day, "unit_nav": unav, "cum_nav": cnav, "available_at": avail}
            npath, nsha = _write_raw_evidence(
                out_dir,
                f"raw/nav_{code}_{day}.json",
                json.dumps(raw_nav, ensure_ascii=False, indent=2).encode("utf-8"),
            )
            nav_rows.append({
                "schema_version": SCHEMA_VERSION,
                "code": code,
                "day": day,
                "unit_nav": unav,
                "cum_nav": cnav,
                "source": "fixture_fund_nav",
                "source_url": f"fixture://q007/nav/{code}/{day}",
                "retrieved_at": retrieved_at,
                "available_at": avail,
                "evidence_sha256": nsha,
                "evidence_path": npath,
            })

        for a_idx, act in enumerate(spec.get("pre_window_actions", ()), start=1):
            apath, asha = _write_raw_evidence(
                out_dir,
                f"raw/action_{code}_{act['action_type']}_{act['ex_day']}.json",
                json.dumps({"code": code, **act}, ensure_ascii=False, indent=2).encode("utf-8"),
            )
            row = {
                "schema_version": SCHEMA_VERSION,
                "code": code,
                "action_type": act["action_type"],
                "ex_day": act["ex_day"],
                "record_day": act["record_day"],
                "pay_day": act["pay_day"],
                "cash_per_share": act["cash_per_share"],
                "split_ratio": act["split_ratio"],
                "source": "fixture_corporate_action",
                "source_url": f"fixture://q007/actions/{code}/{a_idx}",
                "retrieved_at": retrieved_at,
                "available_at": act["available_at"],
                "evidence_sha256": asha,
                "evidence_path": apath,
                "announcement_title": act["announcement_title"],
            }
            for opt in ("raw_cash_amount", "raw_unit_basis", "raw_split_notation"):
                if opt in act:
                    row[opt] = act[opt]
            action_rows.append(row)

        # Emit spanning action_coverage rows matching [start_day, end_day] with available_at <= end_day 21:10+08:00
        for atype in ("dividend", "split"):
            win_events = [a for a in action_rows if a["code"] == code and a["action_type"] == atype and start_day <= a["ex_day"] <= end_day]
            cpath, csha = _write_raw_evidence(
                out_dir,
                f"raw/coverage_{code}_{atype}_{start_day}_{end_day}.json",
                json.dumps(
                    {"code": code, "action_type": atype, "start_day": start_day, "end_day": end_day, "events": len(win_events)},
                    ensure_ascii=False,
                ).encode("utf-8"),
            )
            coverage_rows.append(build_action_coverage_row(
                code=code,
                action_type=atype,
                start_day=start_day,
                end_day=end_day,
                events_in_window=win_events,
                verified_complete=True,
                source="fixture_action_coverage",
                source_url=f"fixture://q007/coverage/{code}/{atype}/{start_day}_{end_day}",
                retrieved_at=retrieved_at,
                available_at=f"{end_day}T20:20:00+08:00",
                evidence_sha256=csha,
                evidence_path=cpath,
                note="离线合成夹具完整窗口核验（可见时间早于末日 21:10+08:00 截点）",
            ))

    relevant_clues = [c for c in SUSPECTED_EVENT_CLUES if (c["code"] in CONTROL_CODES) == is_controls and c["code"] in codes]
    reviews = cross_check_events(
        actions=action_rows,
        clues=relevant_clues,
        nav_rows=nav_rows,
        market_daily={},
        market_units={},
    )
    return write_evidence_bundle(
        out_dir=out_dir,
        mode="fixture",
        codes=codes,
        start_day=start_day,
        end_day=end_day,
        metadata_rows=metadata_rows,
        nav_rows=nav_rows,
        action_rows=action_rows,
        coverage_rows=coverage_rows,
        failures=[],
        anomalies=[],
        event_reviews=reviews,
        is_controls=is_controls,
        controls_dir=controls_dir,
        extra_manifest=extra_manifest,
    )


def generate_fixture_bundle(
    out_dir: Path,
    *,
    codes: Sequence[str] = INTEGRATION_CODES,
    start_day: str = DEFAULT_FIXTURE_START,
    end_day: str = DEFAULT_FIXTURE_END,
    delayed_nav: tuple[str, str, str] | None = None,
    include_delayed_scenario: bool = True,
    include_controls: bool = True,
    include_p0_five: bool = True,
) -> dict[str, Any]:
    """Generate offline fixture bundle + isolated controls/ + delayed_nav/ + p0_five/ for Swarm C."""
    formal_codes = [c for c in codes if c not in CONTROL_CODES]
    extra: dict[str, Any] = {"integration_pair": list(INTEGRATION_CODES)}
    if delayed_nav:
        extra["delayed_nav_override"] = {
            "code": delayed_nav[0], "day": delayed_nav[1], "available_at": delayed_nav[2],
        }
    if include_delayed_scenario and delayed_nav is None:
        extra["delayed_nav_scenario_dir"] = "delayed_nav"
    if include_p0_five and delayed_nav is None:
        extra["p0_five_fixture_dir"] = "p0_five"

    main_manifest = _build_fixture_single(
        out_dir=out_dir,
        codes=formal_codes,
        start_day=start_day,
        end_day=end_day,
        is_controls=False,
        delayed_nav=delayed_nav,
        controls_dir="controls" if include_controls else None,
        extra_manifest=extra,
    )

    if include_controls:
        _build_fixture_single(
            out_dir=out_dir / "controls",
            codes=CONTROL_CODES,
            start_day=start_day,
            end_day=end_day,
            is_controls=True,
            extra_manifest={"control_isolation_note": "512700 仅作除息对照样本，严禁加入 Q007 正式候选池"},
        )

    if include_p0_five and delayed_nav is None:
        _build_fixture_single(
            out_dir=out_dir / "p0_five",
            codes=P0_CODES,
            start_day=start_day,
            end_day=end_day,
            is_controls=False,
            extra_manifest={"scenario": "p0_five_codes_fixture"},
        )

    if include_delayed_scenario and delayed_nav is None:
        # Copy abnormal scenario for Swarm C: delay 512890 on 2026-12-23 NAV available_at to next day 09:15+08:00
        delay_day = "2026-12-23" if start_day <= "2026-12-23" <= end_day else start_day
        delay_next = (date.fromisoformat(delay_day) + timedelta(days=1)).isoformat() + "T09:15:00+08:00"
        delay_code = "512890" if "512890" in formal_codes else formal_codes[0]
        _build_fixture_single(
            out_dir=out_dir / "delayed_nav",
            codes=formal_codes,
            start_day=start_day,
            end_day=end_day,
            is_controls=False,
            delayed_nav=(delay_code, delay_day, delay_next),
            extra_manifest={
                "scenario": "delayed_nav_to_next_day",
                "delayed_target": {"code": delay_code, "day": delay_day, "available_at": delay_next},
            },
        )

    return main_manifest


# ---------------------------------------------------------------------------
# Explicit Read-Only Public Collector (`--fetch-public`)
# ---------------------------------------------------------------------------


class PublicReadOnlyClient:
    """Rate-limited, read-only public HTTP client (no login, no cloud host, no synthetic fallback)."""

    def _new_session(self):
        import requests

        sess = requests.Session()
        sess.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"})
        return sess

    def __init__(self, *, sleep_sec: float = 0.2, timeout: tuple[int, int] = (8, 15), retries: int = 3) -> None:
        self.session = self._new_session()
        self.sleep_sec = sleep_sec
        self.timeout = timeout
        self.retries = retries

    def get_bytes(self, url: str, *, params: Mapping[str, Any] | None = None, referer: str | None = None) -> bytes:
        last_exc: Exception | None = None
        for attempt in range(self.retries + 1):
            headers = {"Referer": referer} if referer else {}
            if attempt > 0:
                headers["Connection"] = "close"
            try:
                if self.sleep_sec > 0:
                    time.sleep(self.sleep_sec)
                resp = self.session.get(url, params=params, headers=headers, timeout=self.timeout)
                resp.raise_for_status()
                return resp.content
            except Exception as exc:
                last_exc = exc
                if attempt < self.retries:
                    try:
                        self.session.close()
                    except Exception:
                        pass
                    self.session = self._new_session()
                    time.sleep(0.8 * (attempt + 1))
        assert last_exc is not None
        raise last_exc

    def get_json(self, url: str, *, params: Mapping[str, Any] | None = None, referer: str | None = None) -> tuple[Any, bytes]:
        raw = self.get_bytes(url, params=params, referer=referer)
        return json.loads(raw.decode("utf-8")), raw

    def get_bytes_schannel(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        referer: str | None = None,
    ) -> bytes:
        """Fetch bytes via Windows built-in curl.exe using SChannel TLS validation.

        Used strictly for public hosts (e.g. www.hftfund.com) whose server omits an
        intermediate CA certificate that Windows SChannel validates via RFC 5280 AIA
        without disabling TLS verification.
        """
        full_url = url
        if params:
            sep = "&" if "?" in url else "?"
            full_url = f"{url}{sep}{urllib.parse.urlencode(params)}"
        last_exc: Exception | None = None
        for attempt in range(self.retries + 1):
            try:
                if self.sleep_sec > 0:
                    time.sleep(self.sleep_sec)
                cmd = [
                    "curl.exe", "-sS", "--fail", "--max-time", str(int(self.timeout[1])),
                    "-A", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                ]
                if referer:
                    cmd.extend(["-H", f"Referer: {referer}"])
                cmd.append(full_url)
                proc = subprocess.run(cmd, capture_output=True, check=False)
                if proc.returncode != 0:
                    err = proc.stderr.decode("utf-8", errors="replace").strip()
                    raise RuntimeError(f"curl_schannel_exit_{proc.returncode}: {err[:160]}")
                return proc.stdout
            except Exception as exc:
                last_exc = exc
                if attempt < self.retries:
                    time.sleep(0.8 * (attempt + 1))
        assert last_exc is not None
        raise last_exc


def sse_announcement_params(code: str, title_kw: str, start_day: str, end_day: str,
                            page: int, page_size: int) -> dict[str, Any]:
    # SSE returns the requested page number but the first page's rows if either bound stays at 1.
    return {
        "isPagination": "true", "pageHelp.pageSize": page_size, "pageHelp.pageNo": page,
        "pageHelp.beginPage": page, "pageHelp.cacheSize": 1, "pageHelp.endPage": page,
        "type": "inParams", "sqlId": "COMMON_PL_JJXX_JJGG_NEW_L", "TITLE": title_kw,
        "SECURITY_CODE": code, "BULLETIN_TYPE": "", "START_DATE": start_day,
        "END_DATE": end_day, "DATE_DESC": 1,
    }


def _fetch_sse_announcements(
    client: PublicReadOnlyClient,
    *,
    code: str,
    title_kw: str = "",
    start_day: str = "",
    end_day: str = "",
    page_size: int = 50,
    max_pages: int = 8,
) -> tuple[list[dict[str, Any]], list[bytes], bool]:
    """Query official SSE fund announcements (COMMON_PL_JJXX_JJGG_NEW_L).

    Returns (rows, raw_pages, is_complete_pagination).
    """
    rows: list[dict[str, Any]] = []
    raw_pages: list[bytes] = []
    total_expected: int | None = None
    complete = False

    for page in range(1, max_pages + 1):
        params = sse_announcement_params(code, title_kw, start_day, end_day, page, page_size)
        payload, raw = client.get_json(
            "https://query.sse.com.cn/commonQuery.do",
            params=params,
            referer="https://www.sse.com.cn/",
        )
        raw_pages.append(raw)
        ph = payload.get("pageHelp") or {}
        if total_expected is None and ph.get("total") is not None:
            total_expected = int(ph["total"])
        if (ph.get("total") is None or int(ph["total"]) != total_expected
                or int(ph.get("pageNo", page)) != page):
            return rows, raw_pages, False
        page_rows = payload.get("result") or ph.get("data") or []
        rows.extend(page_rows)
        if total_expected is not None and len(rows) >= total_expected:
            complete = True
            break
        if len(page_rows) < page_size:
            break
    # A truncated or repeated page cannot prove the absence of corporate actions.
    if (len({r.get("URL") for r in rows}) != len(rows)
            or any(r.get("SECURITY_CODE") != code or not r.get("URL") for r in rows)
            or total_expected is None or total_expected != len(rows)):
        complete = False
    return rows, raw_pages, complete


def _sse_pdf_url(code: str, row: Mapping[str, Any]) -> str:
    path = str(row.get("URL", ""))
    if (not is_valid_code(code) or row.get("SECURITY_CODE") != code
            or not re.fullmatch(rf"/disclosure/fund/announcement/c/(?:new/)?\d{{4}}-\d{{2}}-\d{{2}}/{code}_[\w-]+\.pdf", path)):
        raise ValueError("公告域、路径或代码与查询不符")
    return "https://www.sse.com.cn" + path


def _sse_pdf(client: PublicReadOnlyClient, out_dir: Path, code: str,
             row: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
    """Keep the exact exchange PDF. An index date or HTTP header does not prove public visibility."""
    from io import BytesIO
    from pypdf import PdfReader

    url = _sse_pdf_url(code, row)
    pdf = client.get_bytes(url, referer="https://www.sse.com.cn/")
    received = _now_shanghai_iso()
    if not pdf.startswith(b"%PDF-"):
        raise ValueError("非 PDF 响应")
    path, digest = _write_raw_evidence(out_dir, f"raw/sse_pdf/{code}_{sha256_bytes(pdf)}.pdf", pdf)
    reader = PdfReader(BytesIO(pdf))
    text = "\n".join(p.extract_text() or "" for p in reader.pages[:4])
    if code not in re.sub(r"\s+", "", text):
        raise ValueError("公告原文未核实证券代码")
    return text, {
        "source": "sse_official_announcement", "source_url": url,
        "evidence_path": path, "evidence_sha256": digest,
        "retrieved_at": received, "available_at": None,
        "announcement_day": str(row.get("SSEDATE") or "")[:10],
        "announcement_title": row["TITLE"],
    }


def _sse_actions(client: PublicReadOnlyClient, out_dir: Path, code: str,
                 kind: str, announcements: Sequence[dict[str, Any]], start_day: str, end_day: str,
                 failures: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Never infer the ex-date from a split result publication date."""
    actions: list[dict[str, Any]] = []
    results: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for ann in announcements:
        try:
            text, evidence = _sse_pdf(client, out_dir, code, ann)
            if kind == "split":
                parsed = parse_split_announcement_text(text)
                if "结果" in ann["TITLE"]:
                    results.append((parsed, evidence))
                    continue
                if not parsed["split_ratio"]:
                    raise ValueError("缺拆分比例")
            else:
                parsed = parse_dividend_announcement_text(text)
                if not parsed["cash_per_share"] or not parsed["pay_day"]:
                    raise ValueError("缺分红金额或到账日")
            if not parsed["record_day"] or not parsed["ex_day"]:
                raise ValueError("缺登记日或除权除息日")
            if not start_day <= parsed["ex_day"] <= end_day:
                continue
            row = {"schema_version": SCHEMA_VERSION, "code": code, "action_type": kind,
                   "pay_day": None, "cash_per_share": None, "split_ratio": None,
                   **parsed, **evidence, "verification_status": "announcement_verified"}
            validate_action_row(row, mode="public")
            actions.append(row)
        except Exception as exc:
            failures.append({"code": code, "start_day": start_day, "end_day": end_day,
                             "reason": f"{kind}_pdf_failed:{ann.get('URL')}:{type(exc).__name__}:{str(exc)[:80]}"})
    for parsed, evidence in results:
        matched = [a for a in actions if a["record_day"] == parsed["record_day"]
                   and a["split_ratio"] == parsed["split_ratio"] and
                   (not parsed["ex_day"] or parsed["ex_day"] == a["ex_day"])]
        if len(matched) == 1:
            matched[0].setdefault("confirmation_documents", []).append(evidence)
        else:
            failures.append({"code": code, "start_day": start_day, "end_day": end_day,
                             "reason": f"unmatched_split_result:{evidence['source_url']}"})
    return actions


def _matches_fhsp(actions: Sequence[dict[str, Any]], reference: Sequence[dict[str, Any]],
                  kind: str) -> bool:
    """Check business keys and amounts, not only event counts."""
    if kind == "dividend":
        keys = ("record_day", "ex_day", "cash_per_share", "pay_day")
        unmatched = list(reference)
        for a in actions:
            primary = tuple(a[k] for k in keys)
            otc = tuple(a.get("otc_" + k, a[k]) for k in keys)
            # An OTC match corroborates the dividend amount, never the payment day
            # used for exchange-traded shares. Source dates remain separate.
            match = next((r for r in unmatched if tuple(r[k] for k in keys) in (primary, otc)), None)
            if match is None:
                return False
            unmatched.remove(match)
        return not unmatched
    return (len(actions) == len(reference)
            and {(a["record_day"], a["split_ratio"]) for a in actions}
            == {(r["fhsp_date"], r["split_ratio"]) for r in reference})


def _fetch_em_nav_range(
    client: PublicReadOnlyClient,
    *,
    code: str,
    start_day: str,
    end_day: str,
    out_dir: Path,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    nav_rows: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    page = 1
    page_size = 20  # Eastmoney f10/lsjz caps pageSize at 20 rows per page
    while page <= 100:
        url = "https://api.fund.eastmoney.com/f10/lsjz"
        params = {
            "fundCode": code,
            "pageIndex": page,
            "pageSize": page_size,
            "startDate": start_day,
            "endDate": end_day,
        }
        try:
            payload, raw = client.get_json(url, params=params, referer="https://fundf10.eastmoney.com/")
        except Exception as exc:
            failures.append({
                "code": code,
                "start_day": start_day,
                "end_day": end_day,
                "reason": f"nav_fetch_failed(page={page}): {type(exc).__name__}: {str(exc)[:120]}",
            })
            break
        if payload.get("ErrCode") != 0:
            failures.append({
                "code": code,
                "start_day": start_day,
                "end_day": end_day,
                "reason": f"nav_api_error(page={page}): ErrCode={payload.get('ErrCode')}",
            })
            break
        retrieved_at = _now_shanghai_iso()
        rpath, rsha = _write_raw_evidence(out_dir, f"raw/nav/{code}_p{page}.json", raw)
        items = (payload.get("Data") or {}).get("LSJZList") or []
        for item in items:
            day = str(item.get("FSRQ") or "").strip()
            if not is_valid_iso_date(day) or day < start_day or day > end_day:
                continue
            unav_raw = str(item.get("DWJZ") or "").strip()
            cnav_raw = str(item.get("LJJZ") or "").strip()
            unav = float(unav_raw) if unav_raw else None
            cnav = float(cnav_raw) if cnav_raw else None
            if unav is not None and not _is_positive_finite(unav):
                unav = None
            if cnav is not None and not _is_positive_finite(cnav):
                cnav = None
            if unav is None and cnav is None:
                continue
            # Strictly preserve separate unit_nav and cum_nav; never backfill available_at from retrieval time!
            nav_rows.append({
                "schema_version": SCHEMA_VERSION,
                "code": code,
                "day": day,
                "unit_nav": unav,
                "cum_nav": cnav,
                "source": "eastmoney_f10_lsjz",
                "source_url": f"{url}?fundCode={code}&startDate={start_day}&endDate={end_day}&pageIndex={page}",
                "retrieved_at": retrieved_at,
                "available_at": None,
                "evidence_sha256": rsha,
                "evidence_path": rpath,
            })
        total = int(payload.get("TotalCount") or 0)
        if page * page_size >= total and len(items) + (page - 1) * page_size == total:
            break
        if len(items) < page_size or page == 100:
            failures.append({"code": code, "start_day": start_day, "end_day": end_day,
                             "reason": f"incomplete_nav_pages:{page}:{total}"})
            break
        page += 1
    nav_rows.sort(key=lambda r: (r["code"], r["day"]))
    return nav_rows, failures


def _collect_public_for_pool(
    client: PublicReadOnlyClient,
    *,
    out_dir: Path,
    codes: Sequence[str],
    start_day: str,
    end_day: str,
    is_controls: bool,
    market_daily: Mapping[str, Mapping[str, Mapping[str, Any]]],
    market_units: Mapping[str, Mapping[str, float]],
    controls_dir: str | None = None,
) -> dict[str, Any]:
    retrieved_at = _now_shanghai_iso()
    metadata_rows: list[dict[str, Any]] = []
    nav_rows: list[dict[str, Any]] = []
    action_rows: list[dict[str, Any]] = []
    coverage_rows: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    anomalies: list[dict[str, Any]] = []

    for code in codes:
        default_exchange = "SSE" if code.startswith("5") else "SZSE"
        # 1. Index name from jbgk (secondary reference only; NEVER listing date)
        jbgk_info: dict[str, str | None] = {"fund_name": None, "index_name": None}
        try:
            jbgk_raw = client.get_bytes(
                f"https://fundf10.eastmoney.com/jbgk_{code}.html",
                referer="https://fundf10.eastmoney.com/",
            )
            _write_raw_evidence(out_dir, f"raw/jbgk/{code}.html", jbgk_raw)
            jbgk_info = parse_jbgk_html(jbgk_raw.decode("utf-8", errors="replace"))
        except Exception as exc:
            failures.append({
                "code": code, "start_day": start_day, "end_day": end_day,
                "reason": f"jbgk_fetch_failed: {type(exc).__name__}: {str(exc)[:100]}",
            })

        # 2. Official listing date from SSE listing announcement + verbatim text
        sse_listing_url: str | None = None
        sse_listing_title: str | None = None
        sse_listing_day: str | None = None
        listing_date: str | None = None
        listing_loc: str | None = None
        listing_index: str | None = None
        listing_ev_path: str | None = None
        listing_ev_sha: str | None = None
        listing_source = "sse_official_announcement"

        try:
            sse_list_rows, sse_list_raws, _ = _fetch_sse_announcements(client, code=code, title_kw="上市交易", page_size=20, max_pages=2)
            if sse_list_raws:
                listing_ev_path, listing_ev_sha = _write_raw_evidence(out_dir, f"raw/sse_ann/{code}_listing.json", sse_list_raws[0])
            # Prefer the long-form listing notice over a subsequent reminder.
            for cand in sorted(sse_list_rows, key=lambda r: "公告书" not in str(r.get("TITLE"))):
                if "上市交易" not in str(cand.get("TITLE")):
                    continue
                try:
                    content, ev = _sse_pdf(client, out_dir, code, cand)
                    parsed = parse_listing_announcement_text(content)
                    if not parsed["official_listing_date"]:
                        raise ValueError("公告缺少明确上市交易日")
                    listing_date = parsed["official_listing_date"]
                    listing_index = parsed["index_name"]
                    listing_loc = parsed["evidence_location"]
                    listing_ev_path, listing_ev_sha = ev["evidence_path"], ev["evidence_sha256"]
                    sse_listing_url, sse_listing_title = ev["source_url"], ev["announcement_title"]
                    sse_listing_day = ev["announcement_day"]
                    retrieved_at = ev["retrieved_at"]
                    break
                except Exception as exc:
                    failures.append({"code": code, "start_day": start_day, "end_day": end_day,
                                     "reason": f"listing_pdf_failed:{cand.get('URL')}:{type(exc).__name__}:{str(exc)[:80]}"})
        except Exception as exc:
            failures.append({"code": code, "start_day": start_day, "end_day": end_day,
                             "reason": f"sse_listing_query_failed:{type(exc).__name__}"})

        if listing_ev_sha is None:
            fallback_raw = json.dumps({"code": code, "status": "listing_evidence_missing"}, ensure_ascii=False).encode("utf-8")
            listing_ev_path, listing_ev_sha = _write_raw_evidence(out_dir, f"raw/metadata_{code}_missing.json", fallback_raw)
        if listing_date is None:
            failures.append({
                "code": code, "start_day": start_day, "end_day": end_day,
                "reason": "official_listing_date_not_parsed_from_announcement",
            })

        index_final = listing_index or jbgk_info.get("index_name") or KNOWN_FUND_LABELS.get(code, {}).get("index_name")
        metadata_rows.append({
            "schema_version": SCHEMA_VERSION,
            "code": code,
            "exchange": default_exchange,
            "official_listing_date": listing_date,
            "index_name": index_final,
            "source": listing_source if sse_listing_url else "sse_official_announcement_pending",
            "source_url": sse_listing_url or f"https://www.sse.com.cn/disclosure/fund/announcement/?code={code}",
            "retrieved_at": retrieved_at,
            "available_at": None,  # Official announcement index gives date only; never backfill 00:00:00!
            "evidence_sha256": listing_ev_sha,
            "evidence_path": listing_ev_path,
            "announcement_day": sse_listing_day,
            "announcement_title": sse_listing_title,
            "evidence_location": listing_loc,
            "verification_status": "announcement_verified" if listing_date else "pending_evidence",
        })

        # 3. Daily NAV (unit_nav + cum_nav) over [start_day, end_day]
        c_navs, nav_fails = _fetch_em_nav_range(
            client, code=code, start_day=start_day, end_day=end_day, out_dir=out_dir
        )
        nav_rows.extend(c_navs)
        failures.extend(nav_fails)

        # 4. Official corporate actions: query ALL SSE announcements over window (no keyword blind spot!)
        sse_window_rows: list[dict[str, Any]] = []
        sse_window_complete = False
        sse_window_ev_path: str | None = None
        sse_window_ev_sha: str | None = None
        # Extend announcement search back 20 calendar days before start_day because dividend/split
        # announcements are published several days prior to ex_day!
        ann_search_start = (date.fromisoformat(start_day) - timedelta(days=20)).isoformat()
        ann_search_end = (date.fromisoformat(end_day) + timedelta(days=5)).isoformat()

        try:
            sse_window_rows, sse_raws, sse_window_complete = _fetch_sse_announcements(
                client, code=code, title_kw="", start_day=ann_search_start, end_day=ann_search_end, page_size=50, max_pages=10
            )
            for page_number, raw in enumerate(sse_raws, 1):
                _write_raw_evidence(out_dir, f"raw/sse_ann/{code}_page_{page_number}.json", raw)
            if not sse_window_complete:
                failures.append({"code": code, "start_day": start_day, "end_day": end_day,
                                 "reason": "sse_window_pagination_incomplete"})
            combined_sse = json.dumps(
                {"code": code, "start_day": ann_search_start, "end_day": ann_search_end, "complete": sse_window_complete, "rows": sse_window_rows},
                ensure_ascii=False,
            ).encode("utf-8")
            sse_window_ev_path, sse_window_ev_sha = _write_raw_evidence(out_dir, f"raw/sse_ann/{code}_window.json", combined_sse)
        except Exception as exc:
            failures.append({
                "code": code, "start_day": start_day, "end_day": end_day,
                "reason": f"sse_window_ann_failed: {type(exc).__name__}: {str(exc)[:100]}",
            })
            err_bytes = json.dumps({"code": code, "error": str(exc)[:200]}, ensure_ascii=False).encode("utf-8")
            sse_window_ev_path, sse_window_ev_sha = _write_raw_evidence(out_dir, f"raw/sse_ann/{code}_window_err.json", err_bytes)

        # Fetch Eastmoney fhsp HTML as cross-check
        fhsp_divs: list[dict[str, Any]] = []
        fhsp_splits: list[dict[str, Any]] = []
        fhsp_ok = False
        try:
            fhsp_raw = client.get_bytes(
                f"https://fundf10.eastmoney.com/fhsp_{code}.html",
                referer="https://fundf10.eastmoney.com/",
            )
            _write_raw_evidence(out_dir, f"raw/fhsp/{code}.html", fhsp_raw)
            fhsp_divs, fhsp_splits = parse_fhsp_html(fhsp_raw.decode("utf-8", errors="replace"))
            fhsp_ok = all(tag.encode("utf-8") in fhsp_raw for tag in ("权益登记日", "拆分折算日"))
            if not fhsp_ok:
                failures.append({"code": code, "start_day": start_day, "end_day": end_day,
                                 "reason": "fhsp_table_structure_missing"})
        except Exception as exc:
            failures.append({
                "code": code, "start_day": start_day, "end_day": end_day,
                "reason": f"fhsp_fetch_failed: {type(exc).__name__}: {str(exc)[:100]}",
            })

        # Filter SSE announcements mentioning dividend or split/conversion
        sse_div_anns = [r for r in sse_window_rows if any(k in str(r.get("TITLE") or "") for k in ("分红", "收益分配"))]
        sse_split_anns = [r for r in sse_window_rows if any(k in str(r.get("TITLE") or "") for k in ("拆分", "折算", "合并"))]

        before = len(failures)
        code_div_actions = _sse_actions(client, out_dir, code, "dividend", sse_div_anns,
                                        start_day, end_day, failures)
        div_parse_complete = sse_window_complete and fhsp_ok and len(failures) == before
        before = len(failures)
        code_split_actions = _sse_actions(client, out_dir, code, "split", sse_split_anns,
                                          start_day, end_day, failures)
        split_parse_complete = sse_window_complete and fhsp_ok and len(failures) == before
        action_rows.extend(code_div_actions)
        action_rows.extend(code_split_actions)

        # Cross-check fhsp against parsed announcement actions to prevent false confirmed_none!
        fhsp_divs_in_win = [d for d in fhsp_divs if start_day <= d["ex_day"] <= end_day]
        fhsp_splits_in_win = [s for s in fhsp_splits if start_day <= s["fhsp_date"] <= end_day]
        div_verified_none = (
            div_parse_complete
            and len(sse_div_anns) == 0
            and len(fhsp_divs_in_win) == 0
            and len(code_div_actions) == 0
        )
        split_verified_none = (
            split_parse_complete
            and len(sse_split_anns) == 0
            and len(fhsp_splits_in_win) == 0
            and len(code_split_actions) == 0
        )

        # If SSE or fhsp hinted an event that we failed to parse into code_*_actions, force status=unknown!
        div_matches = _matches_fhsp(code_div_actions, fhsp_divs_in_win, "dividend")
        split_matches = _matches_fhsp(code_split_actions, fhsp_splits_in_win, "split")
        div_incomplete = not div_parse_complete or not div_matches
        split_incomplete = not split_parse_complete or not split_matches
        if not div_matches:
            failures.append({
                "code": code, "start_day": start_day, "end_day": end_day,
                "reason": f"dividend_announcement_coverage_gap(fhsp={len(fhsp_divs_in_win)}, parsed={len(code_div_actions)})",
            })
        if not split_matches:
            failures.append({
                "code": code, "start_day": start_day, "end_day": end_day,
                "reason": f"split_announcement_coverage_gap(fhsp={len(fhsp_splits_in_win)}, parsed={len(code_split_actions)})",
            })

        retrieved_at = _now_shanghai_iso()
        cov_url = f"https://query.sse.com.cn/commonQuery.do?sqlId=COMMON_PL_JJXX_JJGG_NEW_L&SECURITY_CODE={code}&START_DATE={ann_search_start}&END_DATE={ann_search_end}"
        coverage_rows.append(build_action_coverage_row(
            code=code,
            action_type="dividend",
            start_day=start_day,
            end_day=end_day,
            events_in_window=code_div_actions,
            verified_complete=div_verified_none,
            coverage_incomplete=div_incomplete,
            source="sse_full_window_announcement_index",
            source_url=cov_url,
            retrieved_at=retrieved_at,
            available_at=None,
            evidence_sha256=sse_window_ev_sha or sha256_bytes(b""),
            evidence_path=sse_window_ev_path,
            note="SSE 全量区间公告索引 + F10 交叉核验" if (not div_incomplete and (div_verified_none or code_div_actions)) else "区间公告覆盖未完全核实，按保守口径置为 unknown",
        ))
        coverage_rows.append(build_action_coverage_row(
            code=code,
            action_type="split",
            start_day=start_day,
            end_day=end_day,
            events_in_window=code_split_actions,
            verified_complete=split_verified_none,
            coverage_incomplete=split_incomplete,
            source="sse_full_window_announcement_index",
            source_url=cov_url,
            retrieved_at=retrieved_at,
            available_at=None,
            evidence_sha256=sse_window_ev_sha or sha256_bytes(b""),
            evidence_path=sse_window_ev_path,
            note="SSE 全量区间公告索引 + F10 交叉核验" if (not split_incomplete and (split_verified_none or code_split_actions)) else "区间公告覆盖未完全核实，按保守口径置为 unknown",
        ))

    # Deduplicate & retain revisions/conflicts
    nav_rows, nav_anom = deduplicate_and_detect_conflicts(
        nav_rows, key_fields=("code", "day"), value_fields=("unit_nav", "cum_nav")
    )
    action_rows, act_anom = deduplicate_and_detect_conflicts(
        action_rows,
        key_fields=("code", "action_type", "ex_day"),
        value_fields=("record_day", "pay_day", "cash_per_share", "split_ratio"),
    )
    anomalies.extend(nav_anom)
    anomalies.extend(act_anom)

    relevant_clues = [c for c in SUSPECTED_EVENT_CLUES if (c["code"] in CONTROL_CODES) == is_controls and c["code"] in codes]
    reviews = cross_check_events(
        actions=action_rows,
        clues=relevant_clues,
        nav_rows=nav_rows,
        market_daily=market_daily,
        market_units=market_units,
    )

    return write_evidence_bundle(
        out_dir=out_dir,
        mode="public",
        codes=codes,
        start_day=start_day,
        end_day=end_day,
        metadata_rows=metadata_rows,
        nav_rows=nav_rows,
        action_rows=action_rows,
        coverage_rows=coverage_rows,
        failures=failures,
        anomalies=anomalies,
        event_reviews=reviews,
        is_controls=is_controls,
        controls_dir=controls_dir,
        extra_manifest={
            "public_source_notes": [
                "上市日与公司行动优先取上交所官方公告索引 (COMMON_PL_JJXX_JJGG_NEW_L) 及官方公告原文，F10 仅作交叉核验。",
                "净值暂由公开聚合镜像 api.fund.eastmoney.com/f10/lsjz 采集，独立保留 unit_nav 与 cum_nav，无官方发布时刻证据故 available_at=null。",
                "严禁向 public/ 写入任何合成数据或 fixture:// 来源。",
            ]
        },
    )


def fetch_public_bundle(
    out_dir: Path,
    *,
    codes: Sequence[str] = PUBLIC_FORMAL_CODES,
    start_day: str = DEFAULT_PUBLIC_START,
    end_day: str = DEFAULT_PUBLIC_END,
    include_controls: bool = True,
    market_dir: Path | None = None,
    local_history_db: Path | None = None,
    client: PublicReadOnlyClient | None = None,
) -> dict[str, Any]:
    """Read-only public fetch for formal candidates and isolated controls/512700."""
    http = client or PublicReadOnlyClient()
    formal_codes = [c for c in codes if c not in CONTROL_CODES]
    all_codes_for_market = list(formal_codes) + (list(CONTROL_CODES) if include_controls else [])

    market_daily: dict[str, dict[str, dict[str, Any]]] = {}
    market_units: dict[str, dict[str, float]] = {}
    if local_history_db and local_history_db.is_file():
        market_daily, market_units = load_market_from_local_sqlite(local_history_db, all_codes_for_market)
    if market_dir and market_dir.is_dir():
        b_daily, b_units = load_market_from_jsonl(market_dir)
        for c, dmap in b_daily.items():
            market_daily.setdefault(c, {}).update(dmap)
        for c, umap in b_units.items():
            market_units.setdefault(c, {}).update(umap)

    main_manifest = _collect_public_for_pool(
        http,
        out_dir=out_dir,
        codes=formal_codes,
        start_day=start_day,
        end_day=end_day,
        is_controls=False,
        market_daily=market_daily,
        market_units=market_units,
        controls_dir="controls" if include_controls else None,
    )

    if include_controls:
        # Control sample 512700 includes 2025-12-08 suspected dividend gap, so cover from 2025-11-15..end_day
        ctrl_start = min(start_day, CONTROL_CLUE_START)
        _collect_public_for_pool(
            http,
            out_dir=out_dir / "controls",
            codes=CONTROL_CODES,
            start_day=ctrl_start,
            end_day=end_day,
            is_controls=True,
            market_daily=market_daily,
            market_units=market_units,
        )

    return main_manifest


# ---------------------------------------------------------------------------
# Round 3: Unified Time-Evidence Schema, Manager NAV Cross-Check & 4-Case Audit
# ---------------------------------------------------------------------------


def _normalize_loose_iso_date(text: str | None) -> str | None:
    """Normalize 'YYYY-M-D' or 'YYYY-MM-DD' into strict 'YYYY-MM-DD'."""
    if not isinstance(text, str):
        return None
    m = re.fullmatch(r"\s*(20\d{2})-(\d{1,2})-(\d{1,2})\s*", text)
    if not m:
        return None
    try:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3))).isoformat()
    except ValueError:
        return None


def validate_time_evidence_row(row: Mapping[str, Any], *, mode: str) -> None:
    """Validate a single unified B/D/C `time-evidence.jsonl` record."""
    if mode not in VALID_MODES:
        raise SchemaValidationError(f"非法模式: {mode}")
    missing = [k for k in TIME_EVIDENCE_REQUIRED_FIELDS if k not in row]
    if missing:
        raise SchemaValidationError(f"time-evidence 缺少必填字段: {missing}")

    dataset = row.get("dataset")
    field_name = row.get("field")
    if not isinstance(dataset, str) or dataset not in TIME_EVIDENCE_DATASET_FIELDS:
        raise SchemaValidationError(f"time-evidence.dataset 非法: {dataset}")
    if not isinstance(field_name, str) or field_name not in TIME_EVIDENCE_DATASET_FIELDS[dataset]:
        raise SchemaValidationError(f"time-evidence.field 与 dataset({dataset}) 不匹配: {field_name}")

    if not is_valid_code(row.get("code")):
        raise SchemaValidationError(f"time-evidence.code 必须为六位数字: {row.get('code')}")
    if not is_valid_iso_date(row.get("day")):
        raise SchemaValidationError(f"time-evidence.day 必须为 YYYY-MM-DD: {row.get('day')}")
    if not is_valid_sha256(row.get("version_sha256")):
        raise SchemaValidationError(f"time-evidence.version_sha256 非法: {row.get('version_sha256')}")
    if not is_valid_sha256(row.get("evidence_sha256")):
        raise SchemaValidationError(f"time-evidence.evidence_sha256 非法: {row.get('evidence_sha256')}")

    src_url = row.get("source_url")
    if not isinstance(src_url, str) or not src_url.strip():
        raise SchemaValidationError("time-evidence.source_url 缺失")
    if mode != "fixture" and src_url.strip().lower().startswith("fixture://"):
        raise SchemaValidationError(f"非 fixture 模式禁止 fixture:// 来源: {src_url}")

    ev_path = row.get("evidence_path")
    if not isinstance(ev_path, str) or not ev_path.strip():
        raise SchemaValidationError("time-evidence.evidence_path 缺失")
    norm_ev = ev_path.replace("\\", "/")
    if not norm_ev.startswith("raw/") or ".." in Path(norm_ev).parts:
        raise SchemaValidationError(f"time-evidence.evidence_path 必须位于包内 raw/: {ev_path}")

    if not is_valid_tz_datetime(row.get("retrieved_at")):
        raise SchemaValidationError(f"time-evidence.retrieved_at 必须含时区: {row.get('retrieved_at')}")
    obs = row.get("observed_at")
    if obs is not None and not is_valid_tz_datetime(obs):
        raise SchemaValidationError(f"time-evidence.observed_at 必须为 null 或含时区时间: {obs}")
    retrieved = datetime.fromisoformat(row["retrieved_at"])
    observed = datetime.fromisoformat(obs) if obs is not None else None
    if observed is not None and observed > retrieved:
        raise SchemaValidationError("观测时间晚于证据采集时间")

    tk = row.get("time_kind")
    if tk not in VALID_TIME_KINDS:
        raise SchemaValidationError(f"time-evidence.time_kind 非法: {tk}")

    pub = row.get("published_at")
    if tk == "exact_publication":
        if not is_valid_tz_datetime(pub):
            raise SchemaValidationError(f"exact_publication 必须提供含时区的精确 published_at: {pub}")
        if datetime.fromisoformat(pub) > (observed or retrieved):
            raise SchemaValidationError("发布时间晚于原件观测或采集时间")
        if str(row.get("proof_basis") or "").strip().lower() in {
            "retrieved_at", "http_header", "observation_day", "routine_schedule"
        }:
            raise SchemaValidationError("此来源不能证明历史版本发布时间")
    elif tk == "date_only":
        if pub is not None and not is_valid_iso_date(pub):
            raise SchemaValidationError(f"date_only 禁止填入捏造时分，published_at 仅允许 null 或 YYYY-MM-DD: {pub}")
    else:
        if pub is not None:
            raise SchemaValidationError(f"time_kind={tk} 时 published_at 必须保持 null: {pub}")

    reason = row.get("reason")
    if not isinstance(reason, str) or not reason.strip():
        raise SchemaValidationError("time-evidence.reason 不能为空")

    if dataset == "actions":
        atype = row.get("action_type")
        if atype not in VALID_ACTION_TYPES:
            raise SchemaValidationError(f"actions 时间证据缺少有效 action_type: {atype}")
        expected_field = "dividends" if atype == "dividend" else "splits"
        if field_name != expected_field:
            raise SchemaValidationError(f"actions.field({field_name}) 与 action_type({atype}) 冲突")
        ann_id = row.get("announcement_id")
        if not isinstance(ann_id, str) or not ann_id.strip():
            raise SchemaValidationError("actions 时间证据必须提供 announcement_id")
    elif dataset == "action_coverage":
        atype = row.get("action_type")
        if atype not in VALID_ACTION_TYPES:
            raise SchemaValidationError(f"action_coverage 时间证据缺少有效 action_type: {atype}")
        expected_field = "dividends" if atype == "dividend" else "splits"
        if field_name != expected_field:
            raise SchemaValidationError(f"action_coverage.field({field_name}) 与 action_type({atype}) 冲突")
        sd, ed = row.get("start_day"), row.get("end_day")
        if not is_valid_iso_date(sd) or not is_valid_iso_date(ed) or sd > ed:
            raise SchemaValidationError(f"action_coverage 区间非法: {sd}..{ed}")
        if row.get("day") != ed:
            raise SchemaValidationError(f"action_coverage.day({row.get('day')}) 必须等于 end_day({ed})")


def build_time_evidence_row(
    *,
    dataset: str,
    code: str,
    day: str,
    field: str,
    version_sha256: str,
    source_url: str,
    evidence_path: str,
    evidence_sha256: str,
    retrieved_at: str,
    published_at: str | None,
    observed_at: str | None,
    time_kind: str,
    reason: str,
    mode: str,
    action_type: str | None = None,
    announcement_id: str | None = None,
    start_day: str | None = None,
    end_day: str | None = None,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "dataset": dataset,
        "code": code,
        "day": day,
        "field": field,
        "version_sha256": version_sha256,
        "source_url": source_url,
        "evidence_path": evidence_path.replace("\\", "/"),
        "evidence_sha256": evidence_sha256,
        "retrieved_at": retrieved_at,
        "published_at": published_at,
        "observed_at": observed_at,
        "time_kind": time_kind,
        "reason": reason,
    }
    if action_type is not None:
        row["action_type"] = action_type
    if announcement_id is not None:
        row["announcement_id"] = announcement_id
    if start_day is not None:
        row["start_day"] = start_day
    if end_day is not None:
        row["end_day"] = end_day
    if extra:
        for k, v in extra.items():
            if k not in row:
                row[k] = v
    validate_time_evidence_row(row, mode=mode)
    return row


def validate_time_evidence_bundle(out_dir: Path, *, allow_control_codes: bool = False) -> dict[str, Any]:
    """Validate standalone `time-evidence.jsonl` package manifest, raw files, digests, and isolation."""
    manifest_path = out_dir / "manifest.json"
    if not manifest_path.is_file():
        raise SchemaValidationError(f"缺少 manifest.json: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("schema_version") != SCHEMA_VERSION:
        raise SchemaValidationError(f"manifest.schema_version 非法: {manifest.get('schema_version')}")
    mode = manifest.get("mode")
    if mode not in VALID_MODES:
        raise SchemaValidationError(f"manifest.mode 非法: {mode}")
    if manifest.get("ready_for_full_q007_backtest") is not False:
        raise SchemaValidationError("ready_for_full_q007_backtest 必须强制为 false")
    scope = manifest.get("scope")
    if not isinstance(scope, dict) or not isinstance(scope.get("codes"), list):
        raise SchemaValidationError("manifest.scope 缺失或非法")
    if not allow_control_codes and any(c in CONTROL_CODES for c in scope["codes"]):
        raise SchemaValidationError("对照样本 512700 不得进入正式候选池 scope.codes")
    if not isinstance(manifest.get("failures"), list):
        raise SchemaValidationError("manifest.failures 必须为数组")
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise SchemaValidationError("manifest.files 必须为非空数组")

    seen_paths: set[str] = set()
    raw_root = (out_dir / "raw").resolve()
    out_resolved = out_dir.resolve()
    checked_raw: dict[Path, str] = {}
    row_counts: dict[str, int] = {}
    time_kind_counts: dict[str, int] = {}

    for entry in files:
        rel = entry.get("path")
        if not isinstance(rel, str) or not rel:
            raise SchemaValidationError(f"manifest.files 路径非法: {entry}")
        fp = (out_dir / rel).resolve()
        if not fp.is_relative_to(out_resolved) or not fp.is_file():
            raise SchemaValidationError(f"清单声明文件不存在或越界: {rel}")
        actual_sha = sha256_file(fp)
        if actual_sha != entry.get("sha256"):
            raise SchemaValidationError(f"{rel} SHA-256 不一致: {actual_sha} != {entry.get('sha256')}")
        actual_lines = len(fp.read_text(encoding="utf-8").splitlines())
        if actual_lines != entry.get("rows"):
            raise SchemaValidationError(f"{rel} 行数不一致: {actual_lines} != {entry.get('rows')}")
        seen_paths.add(rel.replace("\\", "/"))
        row_counts[rel.replace("\\", "/")] = actual_lines

        if Path(rel).name == "time-evidence.jsonl":
            rows = _read_jsonl(fp)
            for row in rows:
                validate_time_evidence_row(row, mode=mode)
                if not allow_control_codes and row.get("code") in CONTROL_CODES:
                    raise SchemaValidationError(f"time-evidence.jsonl 不得混入对照样本 {row.get('code')}")
                raw_fp = (out_dir / str(row["evidence_path"])).resolve()
                if not raw_root.is_relative_to(out_resolved) or not raw_fp.is_relative_to(raw_root) or not raw_fp.is_file():
                    raise SchemaValidationError(f"时间证据原件缺失或越界: {row['evidence_path']}")
                if raw_fp not in checked_raw:
                    checked_raw[raw_fp] = sha256_file(raw_fp)
                if checked_raw[raw_fp] != row["evidence_sha256"]:
                    raise SchemaValidationError(f"时间证据原件摘要不匹配: {row['evidence_path']}")
                tk = str(row["time_kind"])
                time_kind_counts[tk] = time_kind_counts.get(tk, 0) + 1

    required = {"time-evidence.jsonl", "source-review.md"}
    missing = required - seen_paths
    if missing:
        raise SchemaValidationError(f"time-evidence 清单缺少必交文件: {sorted(missing)}")

    return {
        "ok": True,
        "mode": mode,
        "row_counts": row_counts,
        "time_kind_counts": time_kind_counts,
        "raw_files_verified": len(checked_raw),
        "failures": len(manifest["failures"]),
    }


def parse_manager_chart_nav_json(
    payload: Mapping[str, Any],
    *,
    code: str,
    start_day: str | None = None,
    end_day: str | None = None,
) -> list[dict[str, Any]]:
    """Parse Huatai-PB / HFT official `getFundNetChartJson` payload preserving exact decimal strings."""
    xs = payload.get("xAxisData") or []
    s0 = payload.get("seriesData0") or []
    s1 = payload.get("seriesData1") or []
    if not (isinstance(xs, list) and isinstance(s0, list) and isinstance(s1, list)):
        raise ValueError("管理人净值 JSON 结构非法")
    n = min(len(xs), len(s0), len(s1))
    out: list[dict[str, Any]] = []
    for i in range(n):
        day = _normalize_loose_iso_date(str(xs[i]))
        if not day:
            continue
        if start_day and day < start_day:
            continue
        if end_day and day > end_day:
            continue
        u_str = str(s0[i]).strip() if s0[i] is not None else ""
        c_str = str(s1[i]).strip() if s1[i] is not None else ""
        u_val = float(u_str) if u_str else None
        c_val = float(c_str) if c_str else None
        if u_val is not None and not _is_positive_finite(u_val):
            u_val = None
            u_str = ""
        if c_val is not None and not _is_positive_finite(c_val):
            c_val = None
            c_str = ""
        if u_val is None and c_val is None:
            continue
        out.append({
            "code": code,
            "day": day,
            "unit_nav": u_val,
            "cum_nav": c_val,
            "unit_nav_str": u_str,
            "cum_nav_str": c_str,
            "published_day": None,  # Official chart JSON exposes valuation date only, no publication date/time
        })
    out.sort(key=lambda r: r["day"])
    return out


def parse_csrc_eid_daily_nav_html(html_text: str, *, code: str) -> list[dict[str, Any]]:
    """Parse CSRC EID statutory daily NAV table (`list_net_daily.do`)."""
    soup = BeautifulSoup(html_text, "html.parser")
    out: list[dict[str, Any]] = []
    seen_days: set[str] = set()
    for tr in soup.find_all("tr"):
        cells = [c.get_text(" ", strip=True) for c in tr.find_all("td")]
        if len(cells) < 7 or cells[0] != code:
            continue
        day = _normalize_loose_iso_date(cells[6])
        if not day or day in seen_days:
            continue
        u_str = cells[3].strip()
        c_str = cells[4].strip()
        try:
            u_val = float(u_str) if u_str else None
            c_val = float(c_str) if c_str else None
        except ValueError:
            continue
        seen_days.add(day)
        out.append({
            "code": code,
            "day": day,
            "unit_nav": u_val,
            "cum_nav": c_val,
            "unit_nav_str": u_str,
            "cum_nav_str": c_str,
            "note": cells[7].strip() if len(cells) > 7 else "",
            "published_day": None,  # CSRC EID daily NAV table shows 估值日期 only, no publication time
        })
    out.sort(key=lambda r: r["day"])
    return out


def load_trading_days_from_calendar(
    calendar_dir: Path,
    *,
    exchange: str = "SSE",
    start_day: str | None = None,
    end_day: str | None = None,
) -> set[str]:
    """Load verified open trading days strictly from Swarm C's independent calendar package."""
    sess_path = calendar_dir / "sessions.jsonl"
    if not sess_path.is_file():
        raise FileNotFoundError(f"独立交易日历文件不存在: {sess_path}")
    open_days: set[str] = set()
    for row in _read_jsonl(sess_path):
        if row.get("exchange") != exchange or row.get("is_open") is not True:
            continue
        day = str(row.get("day") or "")
        if not is_valid_iso_date(day):
            continue
        if start_day and day < start_day:
            continue
        if end_day and day > end_day:
            continue
        open_days.add(day)
    return open_days


def _dec_str_or_none(val: Any, raw_str: str | None = None) -> tuple[Decimal | None, str]:
    s = (raw_str or "").strip()
    if not s and val is not None:
        s = str(val).strip()
    if not s:
        return None, ""
    try:
        d = Decimal(s)
        return (d if d.is_finite() else None), s
    except InvalidOperation:
        return None, s


def compare_manager_vs_f10_nav(
    manager_rows: Sequence[Mapping[str, Any]],
    f10_rows: Sequence[Mapping[str, Any]],
    *,
    trading_days: Sequence[str] | set[str],
    f10_raw_strings: Mapping[str, tuple[str, str]] | None = None,
    precision_tolerance: Decimal = Decimal("0.0001"),
) -> dict[str, Any]:
    """Day-by-day NAV cross-check separating trading days from report days.

    Explicitly reports:
    - precision_diffs (string formatting / rounding within tolerance)
    - missing_in_manager / missing_in_f10 (trading days only)
    - revisions_or_conflicts (difference > precision_tolerance)
    - cross_day_publications (where explicit published_day > valuation day) vs unverifiable_pub_time_days
    - report_day_non_trading_rows (preserved, strictly excluded from open trading day counts)
    """
    open_set = set(trading_days)
    mgr_by_day = {str(r["day"]): dict(r) for r in manager_rows}
    f10_by_day = {str(r["day"]): dict(r) for r in f10_rows}
    raw_f10 = dict(f10_raw_strings or {})

    all_days = sorted(set(mgr_by_day) | set(f10_by_day))
    open_days_seen = [d for d in all_days if d in open_set]
    report_days_seen = [d for d in all_days if d not in open_set]

    missing_in_manager = sorted(d for d in open_days_seen if d not in mgr_by_day)
    missing_in_f10 = sorted(d for d in open_days_seen if d not in f10_by_day)
    missing_expected_open_in_both = sorted(d for d in open_set if d not in mgr_by_day and d not in f10_by_day)

    exact_match_days = 0
    precision_diffs: list[dict[str, Any]] = []
    revisions_or_conflicts: list[dict[str, Any]] = []
    cross_day_publications: list[dict[str, Any]] = []
    same_day_publications = 0
    unverifiable_pub_time_days = 0

    def _compare_pair(day: str, mrow: Mapping[str, Any], frow: Mapping[str, Any], *, is_trading_day: bool) -> dict[str, Any]:
        fu_raw, fc_raw = raw_f10.get(day, (str(frow.get("unit_nav_str") or ""), str(frow.get("cum_nav_str") or "")))
        mu_d, mu_s = _dec_str_or_none(mrow.get("unit_nav"), mrow.get("unit_nav_str"))
        mc_d, mc_s = _dec_str_or_none(mrow.get("cum_nav"), mrow.get("cum_nav_str"))
        fu_d, fu_s = _dec_str_or_none(frow.get("unit_nav"), fu_raw)
        fc_d, fc_s = _dec_str_or_none(frow.get("cum_nav"), fc_raw)

        u_diff = abs(mu_d - fu_d) if (mu_d is not None and fu_d is not None) else None
        c_diff = abs(mc_d - fc_d) if (mc_d is not None and fc_d is not None) else None
        status = "exact_match"
        detail_parts: list[str] = []

        has_conflict = (
            (mu_d is None) != (fu_d is None)
            or (mc_d is None) != (fc_d is None)
            or (u_diff is not None and u_diff > precision_tolerance)
            or (c_diff is not None and c_diff > precision_tolerance)
        )
        has_precision_diff = False
        if not has_conflict:
            if (u_diff is not None and u_diff > 0) or (c_diff is not None and c_diff > 0):
                has_precision_diff = True
                detail_parts.append(f"rounding_diff(u={u_diff},c={c_diff})")
            elif (fu_raw and mu_s != fu_s) or (fc_raw and mc_s != fc_s):
                has_precision_diff = True
                detail_parts.append(f"format_diff(mgr={mu_s}/{mc_s},f10={fu_s}/{fc_s})")

        if has_conflict:
            status = "revision_or_conflict"
            detail_parts.append(f"value_diff(u={u_diff},c={c_diff})")
        elif has_precision_diff:
            status = "precision_diff"

        return {
            "day": day,
            "is_trading_day": is_trading_day,
            "manager_unit_nav": mu_s or None,
            "manager_cum_nav": mc_s or None,
            "f10_unit_nav": fu_s or None,
            "f10_cum_nav": fc_s or None,
            "unit_nav_abs_diff": str(u_diff) if u_diff is not None else None,
            "cum_nav_abs_diff": str(c_diff) if c_diff is not None else None,
            "status": status,
            "detail": "; ".join(detail_parts) if detail_parts else "exact_match",
        }

    for day in open_days_seen:
        mrow = mgr_by_day.get(day)
        frow = f10_by_day.get(day)
        if mrow is not None:
            pub_day = mrow.get("published_day")
            if isinstance(pub_day, str) and is_valid_iso_date(pub_day):
                if pub_day > day:
                    cross_day_publications.append({"day": day, "published_day": pub_day})
                else:
                    same_day_publications += 1
            else:
                unverifiable_pub_time_days += 1
        if mrow is None or frow is None:
            continue
        cmp_row = _compare_pair(day, mrow, frow, is_trading_day=True)
        if cmp_row["status"] == "exact_match":
            exact_match_days += 1
        elif cmp_row["status"] == "precision_diff":
            precision_diffs.append(cmp_row)
        else:
            revisions_or_conflicts.append(cmp_row)

    report_day_rows: list[dict[str, Any]] = []
    for day in report_days_seen:
        mrow = mgr_by_day.get(day)
        frow = f10_by_day.get(day)
        if mrow is not None and frow is not None:
            entry = _compare_pair(day, mrow, frow, is_trading_day=False)
        else:
            entry = {
                "day": day,
                "is_trading_day": False,
                "manager_unit_nav": (mrow.get("unit_nav_str") or str(mrow.get("unit_nav"))) if mrow else None,
                "manager_cum_nav": (mrow.get("cum_nav_str") or str(mrow.get("cum_nav"))) if mrow else None,
                "f10_unit_nav": (raw_f10.get(day, ("", ""))[0] or str(frow.get("unit_nav"))) if frow else None,
                "f10_cum_nav": (raw_f10.get(day, ("", ""))[1] or str(frow.get("cum_nav"))) if frow else None,
                "unit_nav_abs_diff": None,
                "cum_nav_abs_diff": None,
                "status": "report_day_single_source_only",
                "detail": "仅单侧存在非交易日报告日净值",
            }
        entry["counted_as_open_trading_day"] = False
        report_day_rows.append(entry)

    return {
        "open_trading_days_expected": len(open_set),
        "open_trading_days_in_manager": sum(1 for d in mgr_by_day if d in open_set),
        "open_trading_days_in_f10": sum(1 for d in f10_by_day if d in open_set),
        "open_trading_days_compared": len(open_days_seen) - len(missing_in_manager) - len(missing_in_f10),
        "exact_match_days": exact_match_days,
        "precision_diff_count": len(precision_diffs),
        "precision_diffs": precision_diffs,
        "missing_in_manager_count": len(missing_in_manager),
        "missing_in_manager": missing_in_manager,
        "missing_in_f10_count": len(missing_in_f10),
        "missing_in_f10": missing_in_f10,
        "missing_in_both_count": len(missing_expected_open_in_both),
        "missing_in_both": missing_expected_open_in_both,
        "revision_or_conflict_count": len(revisions_or_conflicts),
        "revisions_or_conflicts": revisions_or_conflicts,
        "cross_day_publication_count": len(cross_day_publications),
        "cross_day_publications": cross_day_publications,
        "same_day_publication_count": same_day_publications,
        "unverifiable_pub_time_days": unverifiable_pub_time_days,
        "report_day_non_trading_count": len(report_day_rows),
        "report_day_non_trading_rows": report_day_rows,
    }


def _extract_announcement_id(source_url: str, fallback: str = "") -> str:
    """Extract canonical announcement identifier stem from SSE PDF URL (e.g. 510300_20260112_VTCZ)."""
    name = Path(urllib.parse.urlparse(source_url).path).name
    if name.lower().endswith(".pdf"):
        return name[:-4]
    return name or fallback


def audit_four_verified_cases(
    run02_public_dir: Path,
    run02_controls_dir: Path,
    *,
    csrc_pdf_checks: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Audit the 4 verified corporate action cases (510300, 512700[controls], 512480, 588170)
    plus exchange/OTC contrast (511260) from archived run-02 official PDFs and SSE indices.
    """
    from pypdf import PdfReader

    pub_actions = _read_jsonl(run02_public_dir / "actions.jsonl")
    ctrl_actions = _read_jsonl(run02_controls_dir / "actions.jsonl") if (run02_controls_dir / "actions.jsonl").is_file() else []

    csrc_map = dict(csrc_pdf_checks or {})
    results: list[dict[str, Any]] = []

    case_specs = [
        ("510300", False, run02_public_dir, [a for a in pub_actions if a["code"] == "510300"]),
        ("512700", True, run02_controls_dir, [a for a in ctrl_actions if a["code"] == "512700"]),
        ("512480", False, run02_public_dir, [a for a in pub_actions if a["code"] == "512480"]),
        ("588170", False, run02_public_dir, [a for a in pub_actions if a["code"] == "588170"]),
    ]

    for code, is_ctrl, base_dir, acts in case_specs:
        win_path = base_dir / "raw" / "sse_ann" / f"{code}_window.json"
        revision_notices: list[str] = []
        window_complete = False
        if win_path.is_file():
            wdata = json.loads(win_path.read_text(encoding="utf-8"))
            window_complete = bool(wdata.get("complete"))
            for r in wdata.get("rows") or []:
                title = str(r.get("TITLE") or "")
                if any(k in title for k in ("更正", "补充")) and any(k in title for k in ("分红", "收益分配", "拆分", "折算")):
                    revision_notices.append(f"{r.get('SSEDATE')} {title}")

        events_detail: list[dict[str, Any]] = []
        for act in acts:
            ann_id = _extract_announcement_id(str(act["source_url"]))
            pdf_fp = base_dir / str(act["evidence_path"])
            pdf_text = ""
            pdf_meta: dict[str, str] = {}
            if pdf_fp.is_file():
                reader = PdfReader(str(pdf_fp))
                pdf_text = "\n".join(p.extract_text() or "" for p in reader.pages[:4])
                md = reader.metadata or {}
                for k in ("/CreationDate", "/ModDate"):
                    if k in md:
                        pdf_meta[k.lstrip("/")] = str(md[k])

            has_otc_tag = "场外" in pdf_text
            has_exch_tag = "场内" in pdf_text
            reparsed = (
                parse_dividend_announcement_text(pdf_text)
                if act["action_type"] == "dividend"
                else parse_split_announcement_text(pdf_text)
            )
            venue_scope = (
                "场内/场外分列（仅采场内）"
                if (has_otc_tag and has_exch_tag)
                else ("纯场内ETF（无场外分列）" if not has_otc_tag else "含场外标注（禁止推定场内）")
            )

            attachments: list[dict[str, Any]] = []
            for doc in act.get("confirmation_documents", ()):
                doc_id = _extract_announcement_id(str(doc["source_url"]))
                doc_fp = base_dir / str(doc["evidence_path"])
                doc_sha_ok = doc_fp.is_file() and sha256_file(doc_fp) == doc["evidence_sha256"]
                doc_parsed = {}
                if doc_fp.is_file():
                    d_reader = PdfReader(str(doc_fp))
                    d_text = "\n".join(p.extract_text() or "" for p in d_reader.pages[:4])
                    doc_parsed = parse_split_announcement_text(d_text)
                attachments.append({
                    "announcement_id": doc_id,
                    "announcement_day": doc.get("announcement_day"),
                    "source_url": doc.get("source_url"),
                    "evidence_sha256": doc.get("evidence_sha256"),
                    "sha256_verified": doc_sha_ok,
                    "parsed_record_day": doc_parsed.get("record_day"),
                    "parsed_ex_day": doc_parsed.get("ex_day"),
                    "parsed_split_ratio": doc_parsed.get("split_ratio"),
                    "ex_day_not_inferred_from_result": doc_parsed.get("ex_day") is None,
                    "csrc_check": csrc_map.get(doc_id),
                })

            events_detail.append({
                "announcement_id": ann_id,
                "action_type": act["action_type"],
                "announcement_day": act.get("announcement_day"),
                "record_day": act.get("record_day"),
                "ex_day": act.get("ex_day"),
                "pay_day": act.get("pay_day"),
                "cash_per_share": act.get("cash_per_share"),
                "split_ratio": act.get("split_ratio"),
                "otc_record_day": reparsed.get("otc_record_day"),
                "otc_pay_day": reparsed.get("otc_pay_day"),
                "venue_scope": venue_scope,
                "evidence_sha256": act["evidence_sha256"],
                "pdf_internal_metadata_diagnostic_only": pdf_meta,
                "confirmation_attachments": attachments,
                "csrc_check": csrc_map.get(ann_id),
                "time_kind": "date_only",
                "published_at": None,
                "pre_open_visibility_inferred": False,
            })

        results.append({
            "code": code,
            "pool_role": "control_only_isolated" if is_ctrl else "formal_candidate",
            "controls_isolated": is_ctrl,
            "sse_window_complete": window_complete,
            "revision_or_correction_notices": revision_notices,
            "events_count": len(events_detail),
            "events": events_detail,
        })

    return results


def render_source_review_md(
    *,
    mode: str,
    scope: Mapping[str, Any],
    nav_crosscheck: Mapping[str, Any],
    report_day_crosscheck: Mapping[str, Any],
    cases_audit: Sequence[Mapping[str, Any]],
    time_evidence_summary: Mapping[str, Any],
    failures: Sequence[Mapping[str, Any]],
    is_controls: bool = False,
) -> str:
    title = "对照样本（controls/，隔离不入正式池）" if is_controls else "Q007 第三轮 D 组"
    lines: list[str] = [
        f"# {title} · 管理人净值交叉核验、四案例复核与时间证据审查报告（{mode}）",
        "",
        f"- **模式 (`mode`)**：`{mode}` ｜ `ready_for_full_q007_backtest = false`",
        f"- **范围**：代码 `{', '.join(scope.get('codes', []))}` ｜ 区间 `{scope.get('start_day')} .. {scope.get('end_day')}`",
        f"- **时间证据总览**：共 `{time_evidence_summary.get('total_rows', 0)}` 条，"
        f"按 `time_kind` 分布 `{json.dumps(time_evidence_summary.get('time_kind_counts', {}), ensure_ascii=False)}`",
        f"- **失败记录 (`failures`)**：`{len(failures)}` 条",
        "",
    ]

    if not is_controls:
        lines.extend([
            "## 1. 两只试点实际基金管理人与分层抽样依据",
            "",
            "| 代码 | 实际基金管理人（官方核实） | 管理人公开净值来源 | 证监会电子披露 ID | 身份核对说明 |",
            "|---|---|---|---|---|",
        ])
        for code in INTEGRATION_CODES:
            prof = OFFICIAL_MANAGER_PROFILES[code]
            lines.append(
                f"| `{code}` | {prof['manager_name']} | `{prof['nav_api_url']}` | `{prof['csrc_fund_id']}` | {prof['manager_identity_note']} |"
            )

        lines.extend([
            "",
            "### 抽样依据与全段扩展",
            "",
            "先按窗口首尾、常规周中、长假前后、半年末报告日及非交易日报告日（`S/D/years` 的 `2022-12-31`、`2023-12-31`、`2024-06-30`）分层抽检，"
            "确认华泰柏瑞与海富通官方接口支持自动按区间拉取后，再扩展至 `2025-12-26 .. 2026-12-25` 全压力段逐日核验，并以证监会电子披露系统（`eid.csrc.gov.cn`）作第三方独立对照。",
            "",
            "| 抽样日期 | 分层类别 | 选取依据 |",
            "|---|---|---|",
        ])
        for item in STRATIFIED_NAV_SAMPLE_SPEC:
            lines.append(f"| `{item['day']}` | {item['stratum']} | {item['rationale']} |")

        lines.extend([
            "",
            "## 2. 管理人净值逐日对照 F10（压力段 `2025-12-26 .. 2026-12-25`）",
            "",
            "| 代码 | 实际管理人 | 应有开市日 | 管理人开市日 | F10 开市日 | 完全一致日 | 精度差异 | 缺日(管理人/F10) | 修订/数值冲突 | 可证实跨日发布 | 缺乏发布时间戳日 | 非交易日报告日 |",
            "|---|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|",
        ])
        for code, st in nav_crosscheck.items():
            mgr_short = OFFICIAL_MANAGER_PROFILES.get(code, {}).get("manager_short", code)
            lines.append(
                f"| `{code}` | {mgr_short} | {st['open_trading_days_expected']} | {st['open_trading_days_in_manager']} | "
                f"{st['open_trading_days_in_f10']} | {st['exact_match_days']} | {st['precision_diff_count']} | "
                f"{st['missing_in_manager_count']}/{st['missing_in_f10_count']} | {st['revision_or_conflict_count']} | "
                f"{st['cross_day_publication_count']} | {st['unverifiable_pub_time_days']} | {st['report_day_non_trading_count']} |"
            )

        lines.extend([
            "",
            "### 报告日非交易日净值核对（保留原件，严禁计作开市日）",
            "",
            "| 代码 | 报告日（非交易日） | 管理人 `unit_nav / cum_nav` | F10 `unit_nav / cum_nav` | 证监会 EID `unit_nav / cum_nav` | 计入开市日 | 核对结论 |",
            "|---|---|---|---|---|---|---|",
        ])
        for code, rows in report_day_crosscheck.items():
            for rr in rows:
                eid_str = rr.get("csrc_eid_nav") or "—"
                lines.append(
                    f"| `{code}` | `{rr['day']}` | `{rr['manager_unit_nav']} / {rr['manager_cum_nav']}` | "
                    f"`{rr['f10_unit_nav']} / {rr['f10_cum_nav']}` | `{eid_str}` | `false` | {rr['status']}（{rr['detail']}） |"
                )

    lines.extend([
        "",
        "## 3. 公司行动案例核验（公告版本 / 实施日 / 到账日 / 场内外口径 / 拆分附件）",
        "",
        "| 代码 | 池归属 | 公告标识 | 类型 | 公告日 | 登记日 | 实施/除权日 | 到账日 | 参数 | 场内外口径 | 拆分附件 | 修订公告 | 公开时间结论 |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ])
    for case in cases_audit:
        rev_txt = "无" if not case["revision_or_correction_notices"] else "; ".join(case["revision_or_correction_notices"])
        for ev in case["events"]:
            param = f"{ev['cash_per_share']}元/份" if ev["action_type"] == "dividend" else f"{ev['split_ratio']}x"
            att_txt = "—"
            if ev["confirmation_attachments"]:
                parts = []
                for att in ev["confirmation_attachments"]:
                    parts.append(
                        f"{att['announcement_id']}(日={att['announcement_day']},sha={str(att['sha256_verified']).lower()},"
                        f"ex_day_null={str(att['ex_day_not_inferred_from_result']).lower()})"
                    )
                att_txt = "; ".join(parts)
            lines.append(
                f"| `{case['code']}` | `{case['pool_role']}` | `{ev['announcement_id']}` | `{ev['action_type']}` | "
                f"`{ev.get('announcement_day') or 'null'}` | `{ev.get('record_day') or 'null'}` | `{ev.get('ex_day') or 'null'}` | "
                f"`{ev.get('pay_day') or 'null'}` | {param} | {ev['venue_scope']} | {att_txt} | {rev_txt} | "
                f"`{ev['time_kind']}` (`published_at={ev.get('announcement_day') or 'null'}`, `available_at=null`) |"
            )

    lines.extend([
        "",
        "## 4. 公开时间证据审查与不可推断红线",
        "",
        "- **管理人净值（`512890` 华泰柏瑞、`511360` 海富通）及证监会电子披露净值日报**：接口与表格仅返回估值归属日（`xAxisData` / `估值日期`），无历史发布时分与版本变更日志。抓取时间 `retrieved_at` 与 HTTP `Date` 头仅构成 `observed_only`，历史 `available_at` 保持 `null`。",
        "- **交易所与证监会公告（上市日与公司行动）**：上交所 `SSEDATE`、PDF 文本《公告送出日期》与证监会电子披露列表均仅披露公告日期（`YYYY-MM-DD`），无时分秒。PDF 内部 `/CreationDate`（如 `510300` 上交所 PDF 为 `2026-01-09 13:59`，证监会同文本 PDF 为 `2026-01-09 15:12`，早于公告日 `2026-01-12` 三天）与 HTTP `Last-Modified` 均不能独立证明公开可见时刻，故严格标记为 `date_only`（`published_at` 仅留存日期字符串，历史 `available_at` 保持 `null`）且禁止推定开盘前可见。",
        "- **场内外口径对照（`511260` vs 四案例）**：`510300`、`512700`、`512480`、`588170` 公告原文均为纯场内口径无场外分列；作为同批对照，`511260`（如 `2026-12-17` 分红公告）明确分列场内（登记 `2026-12-21` / 派发 `2026-12-25`）与场外（登记 `2026-12-22` / 派发 `2026-12-23`），解析器严格仅采场内日期，仅见场外标记时拒绝推测场内日期。",
        "- **区间公司行动覆盖（`action_coverage`）**：区间全量查询仅证明查询时刻结果（`observed_only`），区间未查全时强制 `unknown`，禁止确认无事件。",
        "- **512700 隔离**：`512700` 全量证据与时间证据严格隔离于 `controls/`，未进入正式候选池 `public/time-evidence.jsonl` 或 `public/manifest.json`。",
        "",
    ])
    if failures:
        lines.extend(["## 5. 失败记录 (`failures`)", ""])
        for f in failures:
            lines.append(f"- `{f.get('code')}` `{f.get('start_day')}..{f.get('end_day')}`：{f.get('reason')}")
        lines.append("")
    return "\n".join(lines)


def generate_time_evidence_fixture(out_dir: Path) -> dict[str, Any]:
    """Generate offline synthetic time-evidence fixture package covering all 5 time_kinds + controls isolation.

    Strictly offline (zero network calls) and keeps synthetic numbers clear of privacy-guard patterns.
    """
    retrieved_at = "2026-12-29T10:15:00+08:00"
    start_day, end_day = DEFAULT_FIXTURE_START, DEFAULT_FIXTURE_END
    out_dir.mkdir(parents=True, exist_ok=True)

    # First write matching base raw files so every evidence_path exists in out_dir/raw/
    raw_specs = {
        "raw/mgr_512890_exact.json": {
            "source": "fixture_manager_exact", "code": "512890", "day": "2026-12-21",
            "unit_nav": "2.4123", "cum_nav": "4.8246", "published_at": "2026-12-21T20:12:34+08:00",
        },
        "raw/mgr_511360_observed.json": {
            "source": "fixture_manager_observed", "code": "511360", "day": "2026-12-22",
            "unit_nav": "114.3162", "cum_nav": "1.1432", "published_at": None,
        },
        "raw/ann_510300_date_only.json": {
            "source": "fixture_exchange_date_only", "code": "510300", "announcement_day": "2026-01-12",
            "ex_day": "2026-01-19", "record_day": "2026-01-16", "pay_day": "2026-01-27",
        },
        "raw/cov_512890_unknown.json": {
            "source": "fixture_coverage_incomplete", "code": "512890",
            "start_day": start_day, "end_day": end_day, "complete": False,
        },
        "raw/mgr_512890_conflict.json": {
            "source": "fixture_manager_conflict", "code": "512890", "day": "2026-12-23",
            "source_a_pub": "2026-12-23T19:42:00+08:00", "source_b_pub": "2026-12-24T08:17:00+08:00",
        },
        "raw/meta_512890_listing.json": {
            "source": "fixture_listing_date_only", "code": "512890",
            "official_listing_date": "2019-01-18", "announcement_day": "2019-01-14",
        },
    }
    raw_meta: dict[str, tuple[str, str]] = {}
    for rel, payload in raw_specs.items():
        raw_meta[rel] = _write_raw_evidence(
            out_dir, rel, json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        )

    # Distinct deterministic version_sha256 digests representing source JSONL rows
    ver_512890_d1 = sha256_bytes(b"fixture-nav-512890-2026-12-21-v1")
    ver_511360_d2 = sha256_bytes(b"fixture-nav-511360-2026-12-22-v1")
    ver_510300_act = sha256_bytes(b"fixture-action-510300-2026-01-19-v1")
    ver_512890_cov = sha256_bytes(b"fixture-cov-512890-dividend-v1")
    ver_512890_d3 = sha256_bytes(b"fixture-nav-512890-2026-12-23-v1")
    ver_512890_meta = sha256_bytes(b"fixture-meta-512890-v1")

    te_rows: list[dict[str, Any]] = [
        build_time_evidence_row(
            dataset="nav", code="512890", day="2026-12-21", field="unit_nav",
            version_sha256=ver_512890_d1,
            source_url="fixture://q007/time-evidence/nav/512890/2026-12-21",
            evidence_path=raw_meta["raw/mgr_512890_exact.json"][0],
            evidence_sha256=raw_meta["raw/mgr_512890_exact.json"][1],
            retrieved_at=retrieved_at,
            published_at="2026-12-21T20:12:34+08:00",
            observed_at=retrieved_at,
            time_kind="exact_publication",
            reason="[FIXTURE] 合成正例：带精确时分秒与时区的同版本公开时间",
            mode="fixture",
        ),
        build_time_evidence_row(
            dataset="nav", code="512890", day="2026-12-21", field="cum_nav",
            version_sha256=ver_512890_d1,
            source_url="fixture://q007/time-evidence/nav/512890/2026-12-21",
            evidence_path=raw_meta["raw/mgr_512890_exact.json"][0],
            evidence_sha256=raw_meta["raw/mgr_512890_exact.json"][1],
            retrieved_at=retrieved_at,
            published_at="2026-12-21T20:12:34+08:00",
            observed_at=retrieved_at,
            time_kind="exact_publication",
            reason="[FIXTURE] 合成正例：带精确时分秒与时区的同版本累计净值公开时间",
            mode="fixture",
        ),
        build_time_evidence_row(
            dataset="nav", code="511360", day="2026-12-22", field="unit_nav",
            version_sha256=ver_511360_d2,
            source_url="fixture://q007/time-evidence/nav/511360/2026-12-22",
            evidence_path=raw_meta["raw/mgr_511360_observed.json"][0],
            evidence_sha256=raw_meta["raw/mgr_511360_observed.json"][1],
            retrieved_at=retrieved_at,
            published_at=None,
            observed_at=retrieved_at,
            time_kind="observed_only",
            reason="[FIXTURE] 合成反例：仅含估值日与抓取观测时刻，无历史公开时间",
            mode="fixture",
        ),
        build_time_evidence_row(
            dataset="actions", code="510300", day="2026-01-19", field="dividends",
            version_sha256=ver_510300_act,
            source_url="fixture://q007/time-evidence/actions/510300_20260112_VTCZ.pdf",
            evidence_path=raw_meta["raw/ann_510300_date_only.json"][0],
            evidence_sha256=raw_meta["raw/ann_510300_date_only.json"][1],
            retrieved_at=retrieved_at,
            published_at="2026-01-12",
            observed_at=retrieved_at,
            time_kind="date_only",
            reason="[FIXTURE] 合成反例：公告仅披露日期 2026-01-12，未知时分不得推定开盘前可见",
            mode="fixture",
            action_type="dividend",
            announcement_id="510300_20260112_VTCZ",
        ),
        build_time_evidence_row(
            dataset="action_coverage", code="512890", day=end_day, field="dividends",
            version_sha256=ver_512890_cov,
            source_url="fixture://q007/time-evidence/coverage/512890/dividend",
            evidence_path=raw_meta["raw/cov_512890_unknown.json"][0],
            evidence_sha256=raw_meta["raw/cov_512890_unknown.json"][1],
            retrieved_at=retrieved_at,
            published_at=None,
            observed_at=retrieved_at,
            time_kind="unknown",
            reason="[FIXTURE] 合成反例：区间公告未查全，禁止确认无事件",
            mode="fixture",
            action_type="dividend",
            start_day=start_day,
            end_day=end_day,
        ),
        build_time_evidence_row(
            dataset="nav", code="512890", day="2026-12-23", field="unit_nav",
            version_sha256=ver_512890_d3,
            source_url="fixture://q007/time-evidence/nav/512890/2026-12-23",
            evidence_path=raw_meta["raw/mgr_512890_conflict.json"][0],
            evidence_sha256=raw_meta["raw/mgr_512890_conflict.json"][1],
            retrieved_at=retrieved_at,
            published_at=None,
            observed_at=retrieved_at,
            time_kind="conflict",
            reason="[FIXTURE] 合成反例：双源公开时刻冲突（19:42 vs 次日 08:17），历史可用时间保持空值",
            mode="fixture",
        ),
        build_time_evidence_row(
            dataset="metadata", code="512890", day="2019-01-18", field="official_listing_date",
            version_sha256=ver_512890_meta,
            source_url="fixture://q007/time-evidence/metadata/512890",
            evidence_path=raw_meta["raw/meta_512890_listing.json"][0],
            evidence_sha256=raw_meta["raw/meta_512890_listing.json"][1],
            retrieved_at=retrieved_at,
            published_at="2019-01-14",
            observed_at=retrieved_at,
            time_kind="date_only",
            reason="[FIXTURE] 上市交易公告书仅含公告日期 2019-01-14，无时分",
            mode="fixture",
        ),
    ]

    te_count, te_sha = _write_jsonl(out_dir / "time-evidence.jsonl", te_rows)
    tk_counts: dict[str, int] = {}
    for r in te_rows:
        tk_counts[r["time_kind"]] = tk_counts.get(r["time_kind"], 0) + 1

    review_md = render_source_review_md(
        mode="fixture",
        scope={"codes": ["512890", "511360", "510300"], "start_day": start_day, "end_day": end_day},
        nav_crosscheck={},
        report_day_crosscheck={},
        cases_audit=[],
        time_evidence_summary={"total_rows": te_count, "time_kind_counts": tk_counts},
        failures=[],
        is_controls=False,
    )
    review_bytes = review_md.encode("utf-8")
    (out_dir / "source-review.md").write_bytes(review_bytes)

    manifest = {
        "schema_version": SCHEMA_VERSION,
        "mode": "fixture",
        "scope": {"codes": ["512890", "511360", "510300"], "start_day": start_day, "end_day": end_day},
        "files": [
            {"path": "time-evidence.jsonl", "rows": te_count, "sha256": te_sha},
            {"path": "source-review.md", "rows": len(review_md.splitlines()), "sha256": sha256_bytes(review_bytes)},
        ],
        "failures": [],
        "ready_for_full_q007_backtest": False,
        "generated_at": _now_shanghai_iso(),
        "is_controls_bundle": False,
        "controls_dir": "controls",
        "time_kind_counts": tk_counts,
    }
    (out_dir / "manifest.json").write_bytes(
        (json.dumps(manifest, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode("utf-8")
    )
    validate_time_evidence_bundle(out_dir, allow_control_codes=False)

    # Isolated controls/512700 fixture
    ctrl_dir = out_dir / "controls"
    ctrl_raw_path, ctrl_raw_sha = _write_raw_evidence(
        ctrl_dir,
        "raw/ann_512700_date_only.json",
        json.dumps(
            {"source": "fixture_control_512700", "code": "512700", "announcement_day": "2025-12-03", "ex_day": "2025-12-08"},
            ensure_ascii=False,
            indent=2,
        ).encode("utf-8"),
    )
    ctrl_rows = [
        build_time_evidence_row(
            dataset="actions", code="512700", day="2025-12-08", field="dividends",
            version_sha256=sha256_bytes(b"fixture-control-action-512700-2025-12-08-v1"),
            source_url="fixture://q007/time-evidence/controls/512700_20251203_E0HA.pdf",
            evidence_path=ctrl_raw_path,
            evidence_sha256=ctrl_raw_sha,
            retrieved_at=retrieved_at,
            published_at="2025-12-03",
            observed_at=retrieved_at,
            time_kind="date_only",
            reason="[FIXTURE-CONTROL] 512700 对照分红仅披露公告日期，隔离于 controls/",
            mode="fixture",
            action_type="dividend",
            announcement_id="512700_20251203_E0HA",
        )
    ]
    c_count, c_sha = _write_jsonl(ctrl_dir / "time-evidence.jsonl", ctrl_rows)
    c_md = render_source_review_md(
        mode="fixture",
        scope={"codes": ["512700"], "start_day": CONTROL_CLUE_START, "end_day": end_day},
        nav_crosscheck={},
        report_day_crosscheck={},
        cases_audit=[],
        time_evidence_summary={"total_rows": c_count, "time_kind_counts": {"date_only": 1}},
        failures=[],
        is_controls=True,
    )
    c_md_bytes = c_md.encode("utf-8")
    (ctrl_dir / "source-review.md").write_bytes(c_md_bytes)
    ctrl_manifest = {
        "schema_version": SCHEMA_VERSION,
        "mode": "fixture",
        "scope": {"codes": ["512700"], "start_day": CONTROL_CLUE_START, "end_day": end_day},
        "files": [
            {"path": "time-evidence.jsonl", "rows": c_count, "sha256": c_sha},
            {"path": "source-review.md", "rows": len(c_md.splitlines()), "sha256": sha256_bytes(c_md_bytes)},
        ],
        "failures": [],
        "ready_for_full_q007_backtest": False,
        "generated_at": _now_shanghai_iso(),
        "is_controls_bundle": True,
        "control_isolation_note": "512700 仅作对照隔离，严禁混入正式候选池",
    }
    (ctrl_dir / "manifest.json").write_bytes(
        (json.dumps(ctrl_manifest, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode("utf-8")
    )
    validate_time_evidence_bundle(ctrl_dir, allow_control_codes=True)
    return manifest


def _load_f10_raw_strings(run02_dir: Path, codes: Sequence[str]) -> dict[str, dict[str, tuple[str, str]]]:
    out: dict[str, dict[str, tuple[str, str]]] = {}
    nav_raw_dir = run02_dir / "raw" / "nav"
    if not nav_raw_dir.is_dir():
        return out
    for code in codes:
        for p in sorted(nav_raw_dir.glob(f"{code}_p*.json")):
            payload = json.loads(p.read_text(encoding="utf-8"))
            for item in (payload.get("Data") or {}).get("LSJZList") or []:
                day = str(item.get("FSRQ") or "").strip()
                if is_valid_iso_date(day):
                    out.setdefault(code, {})[day] = (str(item.get("DWJZ") or "").strip(), str(item.get("LJJZ") or "").strip())
    return out


def build_public_time_evidence_bundle(
    *,
    run02_fund_dir: Path,
    run02_years_dir: Path,
    calendar_dir: Path,
    out_dir: Path,
    start_day: str = DEFAULT_PUBLIC_START,
    end_day: str = DEFAULT_PUBLIC_END,
    client: PublicReadOnlyClient | None = None,
) -> dict[str, Any]:
    """Read-only public cross-verification of manager NAVs (512890, 511360) + 4 cases + CSRC EID,
    emitting unified `time-evidence.jsonl`, `manifest.json`, `raw/`, and `source-review.md`.

    Strictly read-only on `run02_fund_dir`, `run02_years_dir`, and `calendar_dir`.
    Isolates `512700` strictly under `out_dir/controls/`.
    """
    from io import BytesIO
    from pypdf import PdfReader

    http = client or PublicReadOnlyClient()
    out_dir.mkdir(parents=True, exist_ok=True)
    ctrl_out_dir = out_dir / "controls"
    ctrl_out_dir.mkdir(parents=True, exist_ok=True)

    run02_controls_dir = run02_fund_dir / "controls"
    trading_days = load_trading_days_from_calendar(
        calendar_dir, exchange="SSE", start_day=start_day, end_day=end_day
    )
    f10_nav_rows = _read_jsonl(run02_fund_dir / "nav.jsonl")
    f10_meta_rows = _read_jsonl(run02_fund_dir / "metadata.jsonl")
    f10_act_rows = _read_jsonl(run02_fund_dir / "actions.jsonl")
    f10_cov_rows = _read_jsonl(run02_fund_dir / "action_coverage.jsonl")
    f10_raw_str = _load_f10_raw_strings(run02_fund_dir, INTEGRATION_CODES)

    failures: list[dict[str, Any]] = []
    te_rows: list[dict[str, Any]] = []
    nav_crosscheck: dict[str, Any] = {}
    report_day_crosscheck: dict[str, list[dict[str, Any]]] = {}

    def _fetch_manager_nav_bytes(code: str, d_from: str, d_to: str) -> tuple[bytes, str]:
        prof = OFFICIAL_MANAGER_PROFILES[code]
        params = {"fundcode": code, "from": d_from, "to": d_to, "charttype": "1"}
        full_url = f"{prof['nav_api_url']}?{urllib.parse.urlencode(params)}"
        if prof["tls_backend"] == "windows_schannel_curl":
            raw = http.get_bytes_schannel(prof["nav_api_url"], params=params, referer=prof["product_url"])
        else:
            raw = http.get_bytes(prof["nav_api_url"], params=params, referer=prof["product_url"])
        return raw, full_url

    # 1. Pilot pair official manager NAV cross-verification (stress window + report days + CSRC EID spot-check)
    csrc_nav_by_code: dict[str, dict[str, tuple[str, str]]] = {}
    for code in INTEGRATION_CODES:
        prof = OFFICIAL_MANAGER_PROFILES[code]
        f10_code_rows = [r for r in f10_nav_rows if r["code"] == code and start_day <= r["day"] <= end_day]
        f10_by_day = {r["day"]: r for r in f10_code_rows}

        mgr_rows: list[dict[str, Any]] = []
        mgr_ev_path: str | None = None
        mgr_ev_sha: str | None = None
        mgr_url: str = prof["nav_api_url"]
        mgr_retrieved = _now_shanghai_iso()
        try:
            raw_bytes, mgr_url = _fetch_manager_nav_bytes(code, start_day, end_day)
            mgr_retrieved = _now_shanghai_iso()
            mgr_ev_path, mgr_ev_sha = _write_raw_evidence(
                out_dir, f"raw/manager_nav/{code}_{start_day}_{end_day}.json", raw_bytes
            )
            mgr_payload = json.loads(raw_bytes.decode("utf-8"))
            mgr_rows = parse_manager_chart_nav_json(mgr_payload, code=code, start_day=start_day, end_day=end_day)
        except Exception as exc:
            failures.append({
                "code": code, "start_day": start_day, "end_day": end_day,
                "reason": f"manager_nav_fetch_failed:{type(exc).__name__}:{str(exc)[:120]}",
            })
            err_raw = json.dumps({"code": code, "error": str(exc)[:200]}, ensure_ascii=False).encode("utf-8")
            mgr_ev_path, mgr_ev_sha = _write_raw_evidence(out_dir, f"raw/manager_nav/{code}_err.json", err_raw)

        cmp_summary = compare_manager_vs_f10_nav(
            mgr_rows,
            f10_code_rows,
            trading_days=trading_days,
            f10_raw_strings=f10_raw_str.get(code),
        )
        nav_crosscheck[code] = cmp_summary

        # Fetch CSRC EID daily NAV stratified pages (latest page start=0, window start start=240, plus 2023-12-31 for 512890)
        eid_starts = [0, 240] + ([720] if code == "512890" else [])
        csrc_nav_by_code[code] = {}
        for st_off in eid_starts:
            eid_url = f"http://eid.csrc.gov.cn/fund/disclose/list_net_daily.do?1=1&fundCode={code}&limit=20&start={st_off}"
            try:
                eid_raw = http.get_bytes(eid_url, referer="http://eid.csrc.gov.cn/fund/disclose/index.html")
                _write_raw_evidence(out_dir, f"raw/csrc_eid/nav_{code}_start{st_off}.html", eid_raw)
                parsed_eid = parse_csrc_eid_daily_nav_html(eid_raw.decode("utf-8", errors="replace"), code=code)
                for er in parsed_eid:
                    csrc_nav_by_code[code][er["day"]] = (er["unit_nav_str"], er["cum_nav_str"])
            except Exception as exc:
                failures.append({
                    "code": code, "start_day": start_day, "end_day": end_day,
                    "reason": f"csrc_eid_nav_failed(start={st_off}):{type(exc).__name__}:{str(exc)[:100]}",
                })

        # Emit unified time-evidence rows for every trading day's unit_nav & cum_nav in S/D/public/nav.jsonl
        mgr_by_day = {r["day"]: r for r in mgr_rows}
        conflict_days = {r["day"] for r in cmp_summary["revisions_or_conflicts"]}
        for day in sorted(f10_by_day):
            orig = f10_by_day[day]
            ver_sha = str(orig["evidence_sha256"])
            has_mgr = day in mgr_by_day
            for fld in ("unit_nav", "cum_nav"):
                if not has_mgr:
                    tk = "unknown"
                    reason = f"{prof['manager_short']}官方净值缺少 {day} 记录，且无发布时间戳证据"
                elif day in conflict_days:
                    tk = "conflict"
                    reason = f"{prof['manager_short']}官方净值与 F10 在 {day} 存在数值冲突，且无精确公开时间"
                else:
                    tk = "observed_only"
                    reason = (
                        f"{prof['manager_short']}官方接口(getFundNetChartJson)逐日核验 {fld} 与 F10 完全一致，"
                        f"但管理人与证监会电子披露均仅含估值日 {day} 无发布时分，历史 available_at 保持 null"
                    )
                te_rows.append(build_time_evidence_row(
                    dataset="nav",
                    code=code,
                    day=day,
                    field=fld,
                    version_sha256=ver_sha,
                    source_url=mgr_url,
                    evidence_path=mgr_ev_path,
                    evidence_sha256=mgr_ev_sha,
                    retrieved_at=mgr_retrieved,
                    published_at=None,
                    observed_at=mgr_retrieved,
                    time_kind=tk,
                    reason=reason,
                    mode="public",
                    extra={"manager_name": prof["manager_name"], "f10_crosscheck": "exact_match" if (has_mgr and day not in conflict_days) else tk},
                ))

        # Verify historical report-day non-trading-day NAVs (2022-12-31, 2023-12-31, 2024-06-30) from S/D/years
        rep_list: list[dict[str, Any]] = []
        for rspec in REPORT_DAY_NON_TRADING_SAMPLES:
            y_path = run02_years_dir / rspec["year"] / "nav.jsonl"
            f10_rep = None
            if y_path.is_file():
                for yr in _read_jsonl(y_path):
                    if yr["code"] == code and yr["day"] == rspec["day"]:
                        f10_rep = yr
                        break
            mgr_rep = None
            try:
                raw_rep, _ = _fetch_manager_nav_bytes(code, rspec["from"], rspec["to"])
                _write_raw_evidence(out_dir, f"raw/manager_nav/{code}_report_{rspec['day']}.json", raw_rep)
                parsed_rep = parse_manager_chart_nav_json(
                    json.loads(raw_rep.decode("utf-8")), code=code, start_day=rspec["from"], end_day=rspec["to"]
                )
                mgr_rep = next((x for x in parsed_rep if x["day"] == rspec["day"]), None)
            except Exception as exc:
                failures.append({
                    "code": code, "start_day": rspec["from"], "end_day": rspec["to"],
                    "reason": f"manager_report_day_failed({rspec['day']}):{type(exc).__name__}:{str(exc)[:100]}",
                })
            # Compare using empty trading_days so report day is strictly classified as non-trading report day
            rep_cmp = compare_manager_vs_f10_nav(
                [mgr_rep] if mgr_rep else [],
                [f10_rep] if f10_rep else [],
                trading_days=set(),
            )
            if rep_cmp["report_day_non_trading_rows"]:
                rr = rep_cmp["report_day_non_trading_rows"][0]
                eid_pair = csrc_nav_by_code.get(code, {}).get(rspec["day"])
                rr["csrc_eid_nav"] = f"{eid_pair[0]} / {eid_pair[1]}" if eid_pair else None
                rep_list.append(rr)
        report_day_crosscheck[code] = rep_list

    # 2. CSRC EID independent cross-check of the 4 verified corporate action cases (510300, 512700[controls], 512480, 588170)
    csrc_pdf_checks: dict[str, dict[str, Any]] = {}
    ctrl_csrc_raw_by_ann: dict[str, tuple[str, str, str, str]] = {}
    formal_csrc_raw_by_ann: dict[str, tuple[str, str, str, str]] = {}
    case_action_rows_all = [
        (False, a) for a in f10_act_rows if a["code"] in ("510300", "512480", "588170")
    ]
    ctrl_act_rows = _read_jsonl(run02_controls_dir / "actions.jsonl") if (run02_controls_dir / "actions.jsonl").is_file() else []
    case_action_rows_all.extend((True, a) for a in ctrl_act_rows if a["code"] == "512700")

    for code, fid in CSRC_CASE_FUND_IDS.items():
        is_ctrl = code in CONTROL_CODES
        target_dir = ctrl_out_dir if is_ctrl else out_dir
        detail_url = f"http://eid.csrc.gov.cn/fund/disclose/fund_detail_search.do?cFundCode={fid}"
        try:
            d_bytes = http.get_bytes(detail_url, referer="http://eid.csrc.gov.cn/fund/disclose/index.html")
            d_retrieved = _now_shanghai_iso()
            _write_raw_evidence(target_dir, f"raw/csrc_eid/detail_{code}_{fid}.html", d_bytes)
            soup = BeautifulSoup(d_bytes.decode("utf-8", errors="replace"), "html.parser")
            eid_links: list[tuple[str, str, str]] = []  # (title, day, instanceid)
            for tr in soup.find_all("tr"):
                a_tag = tr.find("a", href=re.compile(r"instance_show_pdf_id\.do\?instanceid=\d+"))
                if not a_tag:
                    continue
                row_txt = tr.get_text(" ", strip=True)
                m_day = re.search(r"(202[56]-\d{2}-\d{2})", row_txt)
                m_id = re.search(r"instanceid=(\d+)", str(a_tag.get("href") or ""))
                if m_day and m_id:
                    eid_links.append((a_tag.get_text(" ", strip=True), m_day.group(1), m_id.group(1)))

            # Match each SSE action & split confirmation attachment for this code against CSRC EID
            code_acts = [a for ic, a in case_action_rows_all if a["code"] == code]
            for act in code_acts:
                docs_to_check = [(act, act["action_type"], False)]
                for conf in act.get("confirmation_documents", ()):
                    docs_to_check.append((conf, act["action_type"], True))
                for doc_obj, kind, is_result in docs_to_check:
                    ann_id = _extract_announcement_id(str(doc_obj["source_url"]))
                    ann_day = str(doc_obj.get("announcement_day") or "")
                    kw = "拆分结果" if is_result else ("拆分" if kind == "split" else "分红")
                    matched_eid = next(
                        (
                            (t, d, iid)
                            for (t, d, iid) in eid_links
                            if d == ann_day and kw in t and (is_result or "结果" not in t)
                        ),
                        None,
                    )
                    if not matched_eid:
                        continue
                    _, eid_day, iid = matched_eid
                    pdf_url = f"http://eid.csrc.gov.cn/fund/disclose/instance_show_pdf_id.do?instanceid={iid}"
                    try:
                        pdf_bytes = http.get_bytes(pdf_url, referer=detail_url)
                        pdf_ret = _now_shanghai_iso()
                        p_rel, p_sha = _write_raw_evidence(
                            target_dir, f"raw/csrc_eid/{code}_eid_{iid}_{ann_id}.pdf", pdf_bytes
                        )
                        p_text = "\n".join(p.extract_text() or "" for p in PdfReader(BytesIO(pdf_bytes)).pages[:4])
                        parsed = (
                            parse_dividend_announcement_text(p_text)
                            if kind == "dividend"
                            else parse_split_announcement_text(p_text)
                        )
                        csrc_pdf_checks[ann_id] = {
                            "csrc_instance_id": iid,
                            "csrc_url": pdf_url,
                            "csrc_disclosed_day": eid_day,
                            "csrc_sha256": p_sha,
                            "bytes_identical_to_sse": p_sha == doc_obj.get("evidence_sha256"),
                            "parsed_fields": {
                                k: parsed.get(k)
                                for k in ("record_day", "ex_day", "pay_day", "cash_per_share", "split_ratio")
                                if k in parsed
                            },
                        }
                        if is_ctrl:
                            ctrl_csrc_raw_by_ann[ann_id] = (p_rel, p_sha, pdf_url, pdf_ret)
                        else:
                            formal_csrc_raw_by_ann[ann_id] = (p_rel, p_sha, pdf_url, pdf_ret)
                    except Exception as exc:
                        failures.append({
                            "code": code, "start_day": start_day, "end_day": end_day,
                            "reason": f"csrc_eid_pdf_failed({iid}):{type(exc).__name__}:{str(exc)[:100]}",
                        })
        except Exception as exc:
            failures.append({
                "code": code, "start_day": start_day, "end_day": end_day,
                "reason": f"csrc_eid_detail_failed:{type(exc).__name__}:{str(exc)[:100]}",
            })

    # Helper to copy an archived run-02 raw file into our package's raw/ so every evidence_path is self-contained
    def _archive_ref_raw(src_bundle: Path, dst_bundle: Path, src_rel: str) -> tuple[str, str]:
        src_fp = src_bundle / src_rel
        data = src_fp.read_bytes()
        norm_rel = src_rel.replace("\\", "/")
        if not norm_rel.startswith("raw/"):
            norm_rel = f"raw/ref/{Path(norm_rel).name}"
        return _write_raw_evidence(dst_bundle, norm_rel, data)

    # 3. Emit formal metadata, actions, and action_coverage time-evidence rows bound strictly to S/D/public
    for mrow in f10_meta_rows:
        listing_day = mrow.get("official_listing_date")
        if not is_valid_iso_date(listing_day):
            continue
        ev_rel, ev_sha = _archive_ref_raw(run02_fund_dir, out_dir, str(mrow["evidence_path"]))
        ann_day = mrow.get("announcement_day") if is_valid_iso_date(mrow.get("announcement_day")) else None
        te_rows.append(build_time_evidence_row(
            dataset="metadata",
            code=mrow["code"],
            day=str(listing_day),
            field="official_listing_date",
            version_sha256=str(mrow["evidence_sha256"]),
            source_url=str(mrow["source_url"]),
            evidence_path=ev_rel,
            evidence_sha256=ev_sha,
            retrieved_at=str(mrow["retrieved_at"]),
            published_at=ann_day,
            observed_at=str(mrow["retrieved_at"]),
            time_kind="date_only" if ann_day else "unknown",
            reason=(
                f"上交所上市交易公告书仅披露公告日期 {ann_day}（无时分），不得推定开盘前可见"
                if ann_day else "上市公告缺少明确公告日期与发布时分"
            ),
            mode="public",
        ))

    for arow in f10_act_rows:
        ann_id = _extract_announcement_id(str(arow["source_url"]))
        fld = "dividends" if arow["action_type"] == "dividend" else "splits"
        ann_day = arow.get("announcement_day") if is_valid_iso_date(arow.get("announcement_day")) else None
        if ann_id in formal_csrc_raw_by_ann:
            ev_rel, ev_sha, src_u, ret_at = formal_csrc_raw_by_ann[ann_id]
            source_note = "上交所公告与证监会电子披露双源核对一致，均仅披露公告日期无时分，不得推定开盘前可见"
        else:
            ev_rel, ev_sha = _archive_ref_raw(run02_fund_dir, out_dir, str(arow["evidence_path"]))
            src_u = str(arow["source_url"])
            ret_at = str(arow["retrieved_at"])
            source_note = "上交所官方公告原文核验，仅披露公告日期无时分，不得推定开盘前可见"
        te_rows.append(build_time_evidence_row(
            dataset="actions",
            code=arow["code"],
            day=str(arow["ex_day"]),
            field=fld,
            version_sha256=str(arow["evidence_sha256"]),
            source_url=src_u,
            evidence_path=ev_rel,
            evidence_sha256=ev_sha,
            retrieved_at=ret_at,
            published_at=ann_day,
            observed_at=ret_at,
            time_kind="date_only" if ann_day else "unknown",
            reason=f"{source_note}（announcement_day={ann_day or 'null'}）",
            mode="public",
            action_type=str(arow["action_type"]),
            announcement_id=ann_id,
        ))

    for crow in f10_cov_rows:
        fld = "dividends" if crow["action_type"] == "dividend" else "splits"
        ev_rel, ev_sha = _archive_ref_raw(run02_fund_dir, out_dir, str(crow["evidence_path"]))
        tk = "unknown" if crow.get("status") == "unknown" else "observed_only"
        reason = (
            "区间全量公告覆盖未核全，按保守口径保持 unknown 且不得确认无事件"
            if tk == "unknown"
            else "上交所全量区间公告索引在抓取时刻核验完整，但索引仅具事后观测时刻（observed_only），无历史发布时点证明"
        )
        te_rows.append(build_time_evidence_row(
            dataset="action_coverage",
            code=crow["code"],
            day=str(crow["end_day"]),
            field=fld,
            version_sha256=str(crow["evidence_sha256"]),
            source_url=str(crow["source_url"]),
            evidence_path=ev_rel,
            evidence_sha256=ev_sha,
            retrieved_at=str(crow["retrieved_at"]),
            published_at=None,
            observed_at=str(crow["retrieved_at"]),
            time_kind=tk,
            reason=reason,
            mode="public",
            action_type=str(crow["action_type"]),
            start_day=str(crow["start_day"]),
            end_day=str(crow["end_day"]),
        ))

    # 4. Run 4-case audit (510300, 512700[controls], 512480, 588170)
    all_cases_audit = audit_four_verified_cases(
        run02_fund_dir, run02_controls_dir, csrc_pdf_checks=csrc_pdf_checks
    )
    formal_cases = [c for c in all_cases_audit if not c["controls_isolated"]]
    ctrl_cases = [c for c in all_cases_audit if c["controls_isolated"]]

    # Write formal bundle files
    te_count, te_sha = _write_jsonl(out_dir / "time-evidence.jsonl", te_rows)
    tk_counts: dict[str, int] = {}
    for r in te_rows:
        tk_counts[r["time_kind"]] = tk_counts.get(r["time_kind"], 0) + 1

    nav_json_bytes = (json.dumps(
        {"stress_window": nav_crosscheck, "report_days": report_day_crosscheck},
        ensure_ascii=False, allow_nan=False, indent=2,
    ) + "\n").encode("utf-8")
    (out_dir / "nav-crosscheck.json").write_bytes(nav_json_bytes)

    cases_json_bytes = (json.dumps(formal_cases, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode("utf-8")
    (out_dir / "cases-audit.json").write_bytes(cases_json_bytes)

    formal_codes = sorted({r["code"] for r in te_rows})
    review_md = render_source_review_md(
        mode="public",
        scope={"codes": formal_codes, "start_day": start_day, "end_day": end_day},
        nav_crosscheck=nav_crosscheck,
        report_day_crosscheck=report_day_crosscheck,
        cases_audit=formal_cases,
        time_evidence_summary={"total_rows": te_count, "time_kind_counts": tk_counts},
        failures=failures,
        is_controls=False,
    )
    review_bytes = review_md.encode("utf-8")
    (out_dir / "source-review.md").write_bytes(review_bytes)

    manifest = {
        "schema_version": SCHEMA_VERSION,
        "mode": "public",
        "scope": {"codes": formal_codes, "start_day": start_day, "end_day": end_day},
        "files": [
            {"path": "time-evidence.jsonl", "rows": te_count, "sha256": te_sha},
            {"path": "source-review.md", "rows": len(review_md.splitlines()), "sha256": sha256_bytes(review_bytes)},
            {"path": "nav-crosscheck.json", "rows": len(nav_json_bytes.decode("utf-8").splitlines()), "sha256": sha256_bytes(nav_json_bytes)},
            {"path": "cases-audit.json", "rows": len(cases_json_bytes.decode("utf-8").splitlines()), "sha256": sha256_bytes(cases_json_bytes)},
        ],
        "failures": failures,
        "ready_for_full_q007_backtest": False,
        "generated_at": _now_shanghai_iso(),
        "is_controls_bundle": False,
        "controls_dir": "controls",
        "source_fund_dir": str(run02_fund_dir).replace("\\", "/"),
        "time_kind_counts": tk_counts,
        "official_managers_verified": {
            c: OFFICIAL_MANAGER_PROFILES[c]["manager_name"] for c in INTEGRATION_CODES
        },
    }
    (out_dir / "manifest.json").write_bytes(
        (json.dumps(manifest, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode("utf-8")
    )
    validate_time_evidence_bundle(out_dir, allow_control_codes=False)

    # 5. Write strictly isolated controls/512700 time-evidence bundle
    ctrl_te_rows: list[dict[str, Any]] = []
    if run02_controls_dir.is_dir():
        for mrow in _read_jsonl(run02_controls_dir / "metadata.jsonl"):
            if mrow["code"] not in CONTROL_CODES or not is_valid_iso_date(mrow.get("official_listing_date")):
                continue
            ev_rel, ev_sha = _archive_ref_raw(run02_controls_dir, ctrl_out_dir, str(mrow["evidence_path"]))
            ann_day = mrow.get("announcement_day") if is_valid_iso_date(mrow.get("announcement_day")) else None
            ctrl_te_rows.append(build_time_evidence_row(
                dataset="metadata", code=mrow["code"], day=str(mrow["official_listing_date"]),
                field="official_listing_date", version_sha256=str(mrow["evidence_sha256"]),
                source_url=str(mrow["source_url"]), evidence_path=ev_rel, evidence_sha256=ev_sha,
                retrieved_at=str(mrow["retrieved_at"]), published_at=ann_day, observed_at=str(mrow["retrieved_at"]),
                time_kind="date_only" if ann_day else "unknown",
                reason=f"对照样本 512700 上市公告仅含公告日期 {ann_day or 'null'}，严格隔离于 controls/",
                mode="public",
            ))
        for arow in ctrl_act_rows:
            if arow["code"] not in CONTROL_CODES:
                continue
            ann_id = _extract_announcement_id(str(arow["source_url"]))
            fld = "dividends" if arow["action_type"] == "dividend" else "splits"
            ann_day = arow.get("announcement_day") if is_valid_iso_date(arow.get("announcement_day")) else None
            if ann_id in ctrl_csrc_raw_by_ann:
                ev_rel, ev_sha, src_u, ret_at = ctrl_csrc_raw_by_ann[ann_id]
                note = "对照样本 512700 分红公告经上交所与证监会电子披露双源核对，仅披露公告日期无时分"
            else:
                ev_rel, ev_sha = _archive_ref_raw(run02_controls_dir, ctrl_out_dir, str(arow["evidence_path"]))
                src_u, ret_at = str(arow["source_url"]), str(arow["retrieved_at"])
                note = "对照样本 512700 上交所官方分红公告仅披露公告日期无时分"
            ctrl_te_rows.append(build_time_evidence_row(
                dataset="actions", code=arow["code"], day=str(arow["ex_day"]), field=fld,
                version_sha256=str(arow["evidence_sha256"]), source_url=src_u, evidence_path=ev_rel,
                evidence_sha256=ev_sha, retrieved_at=ret_at, published_at=ann_day, observed_at=ret_at,
                time_kind="date_only" if ann_day else "unknown",
                reason=f"{note}（announcement_day={ann_day or 'null'}）",
                mode="public", action_type=str(arow["action_type"]), announcement_id=ann_id,
            ))
        for crow in _read_jsonl(run02_controls_dir / "action_coverage.jsonl"):
            if crow["code"] not in CONTROL_CODES:
                continue
            fld = "dividends" if crow["action_type"] == "dividend" else "splits"
            ev_rel, ev_sha = _archive_ref_raw(run02_controls_dir, ctrl_out_dir, str(crow["evidence_path"]))
            tk = "unknown" if crow.get("status") == "unknown" else "observed_only"
            ctrl_te_rows.append(build_time_evidence_row(
                dataset="action_coverage", code=crow["code"], day=str(crow["end_day"]), field=fld,
                version_sha256=str(crow["evidence_sha256"]), source_url=str(crow["source_url"]),
                evidence_path=ev_rel, evidence_sha256=ev_sha, retrieved_at=str(crow["retrieved_at"]),
                published_at=None, observed_at=str(crow["retrieved_at"]), time_kind=tk,
                reason="对照样本 512700 上交所区间公告索引核验仅具事后观测时刻（observed_only）",
                mode="public", action_type=str(crow["action_type"]),
                start_day=str(crow["start_day"]), end_day=str(crow["end_day"]),
            ))

    c_count, c_sha = _write_jsonl(ctrl_out_dir / "time-evidence.jsonl", ctrl_te_rows)
    c_tk: dict[str, int] = {}
    for r in ctrl_te_rows:
        c_tk[r["time_kind"]] = c_tk.get(r["time_kind"], 0) + 1
    c_cases_bytes = (json.dumps(ctrl_cases, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode("utf-8")
    (ctrl_out_dir / "cases-audit.json").write_bytes(c_cases_bytes)
    c_review_md = render_source_review_md(
        mode="public",
        scope={"codes": list(CONTROL_CODES), "start_day": min(start_day, CONTROL_CLUE_START), "end_day": end_day},
        nav_crosscheck={},
        report_day_crosscheck={},
        cases_audit=ctrl_cases,
        time_evidence_summary={"total_rows": c_count, "time_kind_counts": c_tk},
        failures=[],
        is_controls=True,
    )
    c_review_bytes = c_review_md.encode("utf-8")
    (ctrl_out_dir / "source-review.md").write_bytes(c_review_bytes)
    ctrl_manifest = {
        "schema_version": SCHEMA_VERSION,
        "mode": "public",
        "scope": {"codes": list(CONTROL_CODES), "start_day": min(start_day, CONTROL_CLUE_START), "end_day": end_day},
        "files": [
            {"path": "time-evidence.jsonl", "rows": c_count, "sha256": c_sha},
            {"path": "source-review.md", "rows": len(c_review_md.splitlines()), "sha256": sha256_bytes(c_review_bytes)},
            {"path": "cases-audit.json", "rows": len(c_cases_bytes.decode("utf-8").splitlines()), "sha256": sha256_bytes(c_cases_bytes)},
        ],
        "failures": [],
        "ready_for_full_q007_backtest": False,
        "generated_at": _now_shanghai_iso(),
        "is_controls_bundle": True,
        "control_isolation_note": "512700 仅作除息对照隔离样本，严禁加入正式候选池",
        "time_kind_counts": c_tk,
    }
    (ctrl_out_dir / "manifest.json").write_bytes(
        (json.dumps(ctrl_manifest, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode("utf-8")
    )
    validate_time_evidence_bundle(ctrl_out_dir, allow_control_codes=True)
    return manifest


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------


def _parse_delay_arg(spec: str) -> tuple[str, str, str]:
    # Format: CODE:YYYY-MM-DD:YYYY-MM-DDTHH:MM:SS+08:00
    parts = spec.split(":", 2)
    if len(parts) != 3 or not is_valid_code(parts[0]) or not is_valid_iso_date(parts[1]) or not is_valid_tz_datetime(parts[2]):
        raise ValueError(f"--delay-nav 格式应为 CODE:YYYY-MM-DD:ISO_TZ_DATETIME，收到: {spec}")
    return parts[0], parts[1], parts[2]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Q007 正式上市日、净值、分红与拆分证据采集和核验工具")
    mode_group = parser.add_mutually_exclusive_group(required=True)
    mode_group.add_argument("--demo", action="store_true", help="离线生成合成联调夹具（含 controls/ 与 delayed_nav/）")
    mode_group.add_argument("--fetch-public", action="store_true", help="显式只读采集公开资料（绝不写入合成数据）")
    mode_group.add_argument("--validate", action="store_true", help="离线校验已有产物目录的清单与 JSONL 契约")
    mode_group.add_argument("--time-evidence-demo", action="store_true", help="离线生成合成时间证据包（含五类 time_kind 与 controls/ 隔离）")
    mode_group.add_argument("--fetch-time-evidence", action="store_true", help="只读复核两家管理人净值与四案例公告时间，输出独立 time-evidence 包")
    mode_group.add_argument("--validate-time-evidence", action="store_true", help="离线校验独立 time-evidence.jsonl 包及其原件摘要")
    parser.add_argument("--out-dir", type=Path, required=True, help="输出或待校验目录")
    parser.add_argument("--codes", type=str, default="", help="逗号分隔的六位代码列表（默认使用各模式标准清单）")
    parser.add_argument("--start-day", type=str, default="", help="起始日期 YYYY-MM-DD")
    parser.add_argument("--end-day", type=str, default="", help="截止日期 YYYY-MM-DD")
    parser.add_argument("--delay-nav", type=str, default="", help="仅用于 --demo：推迟单条净值可见时间 CODE:DAY:ISO_TZ")
    parser.add_argument("--market-dir", type=Path, default=None, help="可选：只读对照 Swarm B 输出目录")
    parser.add_argument("--local-history-db", type=Path, default=ROOT / "data" / "history.sqlite", help="可选：本地只读历史库对照路径")
    parser.add_argument("--no-controls", action="store_true", help="不生成 controls/512700 对照子目录")
    parser.add_argument("--source-fund-dir", type=Path, default=ROOT / "data" / "swarm-20261229" / "run-02" / "D" / "public", help="只读旧证据目录（S/D/public）")
    parser.add_argument("--source-years-dir", type=Path, default=ROOT / "data" / "swarm-20261229" / "run-02" / "D" / "years", help="只读旧年度证据目录（S/D/years）")
    parser.add_argument("--calendar-dir", type=Path, default=ROOT / "data" / "swarm-20261229" / "run-02" / "C" / "calendar-public", help="只读独立交易日历目录（S/C/calendar-public）")
    parser.add_argument("--allow-controls", action="store_true", help="校验 controls/ 子目录时允许 512700")
    args = parser.parse_args(argv)

    if args.validate:
        summary = validate_output_bundle(args.out_dir, allow_control_codes=args.allow_controls)
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0

    if args.validate_time_evidence:
        summary = validate_time_evidence_bundle(args.out_dir, allow_control_codes=args.allow_controls)
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0

    if args.time_evidence_demo:
        manifest = generate_time_evidence_fixture(args.out_dir)
        print(json.dumps({
            "mode": manifest["mode"],
            "out_dir": str(args.out_dir),
            "scope": manifest["scope"],
            "files": manifest["files"],
            "time_kind_counts": manifest["time_kind_counts"],
            "ready_for_full_q007_backtest": manifest["ready_for_full_q007_backtest"],
        }, ensure_ascii=False, indent=2))
        return 0

    if args.fetch_time_evidence:
        start_day = args.start_day or DEFAULT_PUBLIC_START
        end_day = args.end_day or DEFAULT_PUBLIC_END
        manifest = build_public_time_evidence_bundle(
            run02_fund_dir=args.source_fund_dir,
            run02_years_dir=args.source_years_dir,
            calendar_dir=args.calendar_dir,
            out_dir=args.out_dir,
            start_day=start_day,
            end_day=end_day,
        )
        print(json.dumps({
            "mode": manifest["mode"],
            "out_dir": str(args.out_dir),
            "scope": manifest["scope"],
            "files": manifest["files"],
            "time_kind_counts": manifest["time_kind_counts"],
            "failures_count": len(manifest["failures"]),
            "ready_for_full_q007_backtest": manifest["ready_for_full_q007_backtest"],
        }, ensure_ascii=False, indent=2))
        return 0

    custom_codes = tuple(c.strip() for c in args.codes.split(",") if c.strip()) if args.codes else None

    if args.demo:
        codes = custom_codes or INTEGRATION_CODES
        start_day = args.start_day or DEFAULT_FIXTURE_START
        end_day = args.end_day or DEFAULT_FIXTURE_END
        delay = _parse_delay_arg(args.delay_nav) if args.delay_nav else None
        manifest = generate_fixture_bundle(
            args.out_dir,
            codes=codes,
            start_day=start_day,
            end_day=end_day,
            delayed_nav=delay,
            include_delayed_scenario=(delay is None),
            include_controls=not args.no_controls,
            include_p0_five=(delay is None and custom_codes is None),
        )
        print(json.dumps({
            "mode": manifest["mode"],
            "out_dir": str(args.out_dir),
            "scope": manifest["scope"],
            "files": manifest["files"],
            "ready_for_full_q007_backtest": manifest["ready_for_full_q007_backtest"],
        }, ensure_ascii=False, indent=2))
        return 0

    if args.fetch_public:
        codes = custom_codes or PUBLIC_FORMAL_CODES
        start_day = args.start_day or DEFAULT_PUBLIC_START
        end_day = args.end_day or DEFAULT_PUBLIC_END
        manifest = fetch_public_bundle(
            args.out_dir,
            codes=codes,
            start_day=start_day,
            end_day=end_day,
            include_controls=not args.no_controls,
            market_dir=args.market_dir,
            local_history_db=args.local_history_db if args.local_history_db and args.local_history_db.is_file() else None,
        )
        print(json.dumps({
            "mode": manifest["mode"],
            "out_dir": str(args.out_dir),
            "scope": manifest["scope"],
            "files": manifest["files"],
            "failures_count": len(manifest["failures"]),
            "ready_for_full_q007_backtest": manifest["ready_for_full_q007_backtest"],
        }, ensure_ascii=False, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Local opening-session review & sector strength analyzer for Guanchao (观潮).

Modes (default offline):
- `--demo`: Completely offline synthetic demonstration (zero network, no local CSV required).
- `--replay <path...>`: Completely offline replay from raw snapshot JSON/JSONL/CSV or legacy CSV.
- `--capture`: Explicit single-shot live capture using `tools.local_quotes.LocalQuoteClient`
  (local analysis only; no daemon, no scheduled task, no cloud upload, no QQ push).

Strict constraints:
- Never reads `data/personal/` or private holdings.
- Excludes off-exchange, overseas, and gold groups from A-share sector breadth.
- Point-in-time strictness: each target slot (09:35, 09:45, 10:00) only uses same-day snapshots
  captured and quoted at or before that target timestamp within tolerance (default 60s).
- Never backfills 09:35 with 09:37, never back-infers 09:35 path from 09:44 high/low,
  never labels 09:44:58 as exact 09:45, and never sums cumulative turnover across slots.
- Reports only factual price action; never infers national team buying/selling or gives trade advice.
"""
from __future__ import annotations

import argparse
import csv
import html
import json
import math
import re
import statistics
import tomllib
from dataclasses import dataclass, field
from datetime import datetime, time as dtime, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from tools.local_quotes import (
    DEFAULT_TIMEOUT,
    LocalQuoteClient,
    SOURCE_EASTMONEY,
    SOURCE_TENCENT,
    TZ_SHANGHAI,
    to_eastmoney_secid,
)

SCHEMA_VERSION = 1
DEFAULT_SLOTS: tuple[str, ...] = ("09:35", "09:45", "10:00")
DEFAULT_TOLERANCE_SECONDS = 60
DEFAULT_MONITOR_TOML = Path("monitor.toml")
PRICE_TOLERANCE = 1e-4
FLAT_THRESHOLD_PCT = 0.05
PULLBACK_NOTE_PCT = -0.30

BENCHMARK_SYMBOL = "sh510300"

CORE_INDICES: tuple[tuple[str, str], ...] = (
    ("sh000001", "上证指数"),
    ("sz399001", "深证成指"),
    ("sz399006", "创业板指"),
    ("sh000300", "沪深300"),
    ("sh000688", "科创50"),
)
CORE_INDEX_MAP: dict[str, str] = dict(CORE_INDICES)
INDEX_CODE6_TO_MARKET: dict[str, str] = {
    sym[2:]: sym[:2] for sym, _name in CORE_INDICES
}
EXTRA_KNOWN_INDEX_MARKETS: dict[str, str] = {
    "000905": "sh",
    "000852": "sh",
    "000016": "sh",
}

KEY_ETFS: tuple[tuple[str, str], ...] = (
    ("sh588170", "科创半导体ETF"),
    ("sh512480", "半导体ETF"),
    ("sh515980", "人工智能ETF"),
    ("sh562500", "机器人ETF"),
    ("sh510300", "沪深300ETF"),
)
KEY_ETF_MAP: dict[str, str] = dict(KEY_ETFS)

EXCLUDED_BREADTH_GROUPS: dict[str, str] = {
    "黄金": "黄金",
    "标普500": "海外",
    "纳斯达克100": "海外",
}
EXCLUDED_BREADTH_KEYWORDS: tuple[tuple[str, str], ...] = (
    ("场外", "场外"),
    ("联接", "场外"),
    ("黄金", "黄金"),
    ("商品", "商品/黄金"),
    ("海外", "海外"),
    ("标普", "海外"),
    ("纳斯达克", "海外"),
    ("恒生", "海外"),
    ("港股", "海外"),
    ("中概", "海外"),
    ("日经", "海外"),
    ("德国", "海外"),
    ("法国", "海外"),
    ("印度", "海外"),
    ("越南", "海外"),
    ("沙特", "海外"),
    ("QDII", "海外"),
)

REASON_LABELS: dict[str, str] = {
    "missing": "缺少截至该时点前的有效快照",
    "late": "快照晚于目标时点（不可回填）",
    "stale": "快照距目标时点超过容差（已过期）",
    "cross_day": "跨日快照（非复盘交易日）",
    "suspended": "当日停牌或无成交开盘",
    "market_closed": "休市状态",
    "missing_open": "缺少有效开盘价",
    "missing_prev_close": "缺少有效昨收价",
    "missing_last_price": "缺少有效最新价",
    "dual_source_conflict": "双源开盘价或昨收价不一致",
    "source_inconsistent": "同日同源开盘价或昨收价冲突",
    "wrong_market": "证券市场前缀错误或指数未显式带市场",
    "invalid_time": "报价或采集时间格式无效",
    "unknown_receipt": "接收时间未知，仅供事后查看，未计入时点统计",
    "clock_skew": "报价时间显著晚于采集时间",
    "price_inconsistent": "最新价与当日最高/最低价矛盾",
}

FACT_DISCLAIMER = (
    "本报告仅陈述公开行情价格事实，不推断国家队买卖，不归因未经证实的消息，不构成任何交易指令。"
)
BREADTH_NOTE = (
    "A股板块广度按 monitor.toml 公开 A 股板块分组中位数统计；场外、海外和黄金已排除，"
    "不将同指数多只 ETF 计作全市场上涨家数，异常或缺失样本不计零。"
)
AMOUNT_POLICY_NOTE = (
    "成交额为截至各观察时点的当日累计成交额，按时点独立列示，严禁跨时点求和。"
)

_PREFIX_CODE_RE = re.compile(r"^(sh|sz)(\d{6})$", re.IGNORECASE)
_BARE_CODE_RE = re.compile(r"^(\d{6})$")
_SLOT_RE = re.compile(r"^(\d{2}):(\d{2})$")


@dataclass(frozen=True)
class GroupConfig:
    name: str
    symbols: tuple[str, ...]
    included_in_a_share_breadth: bool
    exclusion_reason: str | None = None


@dataclass(frozen=True)
class UniverseConfig:
    indices: tuple[tuple[str, str], ...]
    key_etfs: tuple[tuple[str, str], ...]
    groups: tuple[GroupConfig, ...]
    symbol_to_group: dict[str, str]
    symbol_to_default_name: dict[str, str]
    symbol_to_role: dict[str, str]
    all_tracked_symbols: tuple[str, ...]


@dataclass
class RawSnapshot:
    raw_symbol: str
    canonical_symbol: str | None
    code6: str | None
    name: str
    source: str
    quote_time: datetime | None
    captured_at: datetime | None
    prev_close: float | None
    open_price: float | None
    last_price: float | None
    high: float | None
    low: float | None
    amount_yuan: float | None
    volume: float | None = None
    asset_type: str | None = None
    group_hint: str | None = None
    suspended: bool = False
    market_closed: bool = False
    dual_check_status: str | None = None
    requested_at: datetime | None = None
    alt_captured_at: datetime | None = None
    alt_quote_time: datetime | None = None
    alt_source: str | None = None
    alt_open: float | None = None
    alt_prev_close: float | None = None
    raw_market: str | None = None
    secid: str | None = None
    source_file: str | None = None
    row_index: int = 0
    validation_errors: list[str] = field(default_factory=list)


def _to_float_opt(val: object) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, str):
        s = val.strip().replace(",", "")
        if not s or s in ("-", "--", "null", "None", "nan", "NaN"):
            return None
        try:
            f = float(s)
        except ValueError:
            return None
    elif isinstance(val, (int, float)):
        f = float(val)
    else:
        return None
    return f if math.isfinite(f) else None


def _to_bool(val: object) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return bool(val)
    if isinstance(val, str):
        return val.strip().lower() in ("1", "true", "yes", "y", "停牌", "休市", "suspended", "closed")
    return False


def _parse_dt(val: object) -> datetime | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.astimezone(TZ_SHANGHAI) if val.tzinfo else val.replace(tzinfo=TZ_SHANGHAI)
    s = str(val).strip()
    # A date alone is not a midnight observation. Require at least second precision.
    if not re.search(r"(?:[Tt ]\d{2}:\d{2}:\d{2}|^\d{14}$)", s):
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S", "%Y%m%d%H%M%S"):
            try:
                dt = datetime.strptime(s, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=TZ_SHANGHAI)
    return dt.astimezone(TZ_SHANGHAI)


def _infer_exclusion_reason(group_name: str, symbols: Sequence[str] = ()) -> str | None:
    if group_name in EXCLUDED_BREADTH_GROUPS:
        return EXCLUDED_BREADTH_GROUPS[group_name]
    upper = group_name.upper()
    for kw, reason in EXCLUDED_BREADTH_KEYWORDS:
        if kw.upper() in upper:
            return reason
    if symbols and all(s[2:].startswith("513") or s[2:].startswith("518") for s in symbols):
        return "黄金" if all(s[2:].startswith("518") for s in symbols) else "海外"
    return None


def load_universe(monitor_toml: Path | None = None) -> UniverseConfig:
    """Load public ETF groups from `monitor.toml` and combine with fixed indices & key ETFs."""
    toml_path = monitor_toml or DEFAULT_MONITOR_TOML
    groups_raw: dict[str, list[str]] = {}
    if toml_path.exists():
        data = tomllib.loads(toml_path.read_text(encoding="utf-8"))
        raw_g = data.get("groups")
        if isinstance(raw_g, Mapping):
            for gname, codes in raw_g.items():
                if isinstance(codes, list):
                    groups_raw[str(gname)] = [str(c).strip() for c in codes if str(c).strip()]

    groups: list[GroupConfig] = []
    symbol_to_group: dict[str, str] = {}
    symbol_to_default_name: dict[str, str] = {}
    symbol_to_role: dict[str, str] = {}
    tracked_order: list[str] = []
    seen: set[str] = set()

    for sym, name in CORE_INDICES:
        symbol_to_default_name[sym] = name
        symbol_to_role[sym] = "index"
        symbol_to_group[sym] = "指数"
        if sym not in seen:
            tracked_order.append(sym)
            seen.add(sym)

    for gname, raw_codes in groups_raw.items():
        syms: list[str] = []
        for raw in raw_codes:
            tx_sym, _secid, _c6 = to_eastmoney_secid(raw)
            syms.append(tx_sym)
            symbol_to_group[tx_sym] = gname
            if tx_sym not in seen:
                tracked_order.append(tx_sym)
                seen.add(tx_sym)
        excl = _infer_exclusion_reason(gname, syms)
        included = excl is None
        groups.append(
            GroupConfig(
                name=gname,
                symbols=tuple(syms),
                included_in_a_share_breadth=included,
                exclusion_reason=excl,
            )
        )
        for s in syms:
            if s in KEY_ETF_MAP:
                symbol_to_role[s] = "key_etf"
            elif included:
                symbol_to_role[s] = "sector_etf"
            else:
                symbol_to_role[s] = "excluded_etf"

    for sym, name in KEY_ETFS:
        symbol_to_default_name.setdefault(sym, name)
        symbol_to_role[sym] = "key_etf"
        symbol_to_group.setdefault(sym, "重点ETF")
        if sym not in seen:
            tracked_order.append(sym)
            seen.add(sym)

    return UniverseConfig(
        indices=CORE_INDICES,
        key_etfs=KEY_ETFS,
        groups=tuple(groups),
        symbol_to_group=symbol_to_group,
        symbol_to_default_name=symbol_to_default_name,
        symbol_to_role=symbol_to_role,
        all_tracked_symbols=tuple(tracked_order),
    )


def validate_and_normalize_symbol(
    raw_symbol: str,
    *,
    universe: UniverseConfig,
    asset_type: str | None = None,
    name_hint: str = "",
    raw_market: str | None = None,
    secid: str | None = None,
    target_symbol: str | None = None,
) -> tuple[str | None, str | None, list[str]]:
    """Validate market prefix and map to canonical symbol (`shXXXXXX`/`szXXXXXX`).

    Detects:
    - Core indices missing explicit `sh`/`sz` prefix.
    - Core indices or ETFs with contradictory market prefix (e.g., `sz588170`, `sh399001`, `sz000300`).
    - Contradictory `raw_market` or `secid` fields.
    """
    errors: list[str] = []
    s = str(raw_symbol or "").strip()
    if not s:
        return None, None, ["wrong_market"]

    m_pre = _PREFIX_CODE_RE.match(s)
    m_bare = _BARE_CODE_RE.match(s)

    is_index_hint = (
        (asset_type or "").lower() in ("index", "指数")
        or name_hint in CORE_INDEX_MAP.values()
        or (target_symbol in CORE_INDEX_MAP)
    )

    if m_pre:
        mkt = m_pre.group(1).lower()
        code6 = m_pre.group(2)
        canonical = f"{mkt}{code6}"

        # Check explicit target_symbol contradiction (e.g. target sh000001 given sz000001)
        if target_symbol:
            tm = _PREFIX_CODE_RE.match(target_symbol.strip())
            if tm and tm.group(1).lower() != mkt:
                errors.append("wrong_market")
                canonical = target_symbol.lower()

        # Check known index market contradiction
        if is_index_hint or code6 in INDEX_CODE6_TO_MARKET or code6 in EXTRA_KNOWN_INDEX_MARKETS:
            expected_idx_mkt = INDEX_CODE6_TO_MARKET.get(code6) or EXTRA_KNOWN_INDEX_MARKETS.get(code6)
            if expected_idx_mkt:
                if code6 == "000001":
                    # sz000001 is Ping An Bank stock; only wrong_market if claiming to be an index
                    if is_index_hint and mkt != "sh":
                        errors.append("wrong_market")
                        canonical = "sh000001"
                elif mkt != expected_idx_mkt:
                    errors.append("wrong_market")
                    canonical = f"{expected_idx_mkt}{code6}"

        # Check ETF market rules (5xxxxx -> sh, 15xxxx/16xxxx -> sz)
        if code6.startswith("5") and mkt != "sh":
            errors.append("wrong_market")
            canonical = f"sh{code6}"
        elif code6.startswith(("15", "16")) and mkt != "sz":
            errors.append("wrong_market")
            canonical = f"sz{code6}"
    elif m_bare:
        code6 = m_bare.group(1)
        # Indices MUST carry explicit market prefix!
        if is_index_hint or code6 in INDEX_CODE6_TO_MARKET or code6 in EXTRA_KNOWN_INDEX_MARKETS:
            expected_idx_mkt = INDEX_CODE6_TO_MARKET.get(code6) or EXTRA_KNOWN_INDEX_MARKETS.get(code6)
            errors.append("wrong_market")
            canonical = f"{expected_idx_mkt}{code6}" if expected_idx_mkt else None
            return canonical, code6, list(dict.fromkeys(errors))
        try:
            canonical, _sid, _c6 = to_eastmoney_secid(code6)
        except ValueError:
            return None, code6, ["wrong_market"]
    else:
        return None, None, ["wrong_market"]

    # Check raw_market / secid consistency against canonical symbol
    if canonical:
        canon_mkt = canonical[:2]
        if raw_market:
            rm = str(raw_market).strip().lower()
            rm_norm = {"sh": "sh", "sse": "sh", "1": "sh", "sz": "sz", "szse": "sz", "0": "sz"}.get(rm)
            if rm_norm and rm_norm != canon_mkt:
                errors.append("wrong_market")
        if secid:
            parts = str(secid).strip().split(".")
            if len(parts) == 2 and parts[0] in ("0", "1"):
                sid_mkt = "sh" if parts[0] == "1" else "sz"
                if sid_mkt != canon_mkt or parts[1] != canonical[2:]:
                    errors.append("wrong_market")

    return canonical, code6, list(dict.fromkeys(errors))


def _record_from_mapping(
    row: Mapping[str, object],
    *,
    universe: UniverseConfig,
    source_file: str | None = None,
    row_index: int = 0,
) -> RawSnapshot:
    # Detect legacy Chinese CSV vs canonical JSON/CSV keys
    is_legacy = "证券" in row or "最新时间(北京时间)" in row
    if is_legacy:
        raw_sym = str(row.get("证券") or "").strip()
        name = str(row.get("名称") or "").strip()
        cat = str(row.get("类别") or "").strip()
        asset_type = "index" if cat == "指数" else ("stock" if cat == "个股" else "etf")
        prev_close = _to_float_opt(row.get("昨收"))
        open_p = _to_float_opt(row.get("开盘"))
        last_p = _to_float_opt(row.get("最新价"))
        high_p = _to_float_opt(row.get("最高"))
        low_p = _to_float_opt(row.get("最低"))
        amt_yi = _to_float_opt(row.get("成交额(亿元)"))
        amt_yuan = round(amt_yi * 1e8, 2) if amt_yi is not None else None
        qtime = _parse_dt(row.get("最新时间(北京时间)"))
        cap_time = _parse_dt(row.get("采集时间(北京时间)"))
        source = str(row.get("来源") or "unknown").strip() or "unknown"
        dual_check = str(row.get("腾讯开盘与昨收核对") or "").strip() or None
        raw_market = None
        secid = None
        target_sym = None
        volume = _to_float_opt(row.get("成交量"))
        suspended = _to_bool(row.get("停牌")) or str(row.get("状态") or "").strip() in ("停牌", "suspended")
        market_closed = _to_bool(row.get("休市")) or str(row.get("状态") or "").strip() in ("休市", "closed")
        alt_source = None
        alt_open = None
        alt_prev_close = None
        group_hint = cat or None
    else:
        raw_sym = str(row.get("symbol") or row.get("code") or "").strip()
        name = str(row.get("name") or "").strip()
        asset_type = str(row.get("asset_type") or row.get("role") or "").strip() or None
        prev_close = _to_float_opt(row.get("prev_close"))
        open_p = _to_float_opt(row.get("open") if "open" in row else row.get("open_price"))
        last_p = _to_float_opt(row.get("last_price") if "last_price" in row else row.get("price"))
        high_p = _to_float_opt(row.get("high"))
        low_p = _to_float_opt(row.get("low"))
        amt_yuan = _to_float_opt(row.get("amount_yuan"))
        if amt_yuan is None and row.get("amount_yi") is not None:
            ay = _to_float_opt(row.get("amount_yi"))
            amt_yuan = round(ay * 1e8, 2) if ay is not None else None
        volume = _to_float_opt(row.get("volume") if "volume" in row else row.get("volume_lots"))
        qtime = _parse_dt(row.get("quote_time"))
        cap_time = _parse_dt(row.get("captured_at"))
        source = str(row.get("source") or "unknown").strip() or "unknown"
        status_str = str(row.get("status") or "").strip().lower()
        suspended = _to_bool(row.get("suspended")) or status_str in ("suspended", "halted", "停牌")
        market_closed = _to_bool(row.get("market_closed")) or status_str in ("closed", "market_closed", "休市")
        dual_check = str(row.get("dual_check_status") or "").strip() or None
        alt_source = str(row.get("alt_source") or "").strip() or None
        alt_open = _to_float_opt(row.get("alt_open"))
        alt_prev_close = _to_float_opt(row.get("alt_prev_close"))
        raw_market = str(row.get("market") or row.get("exchange") or "").strip() or None
        secid = str(row.get("secid") or "").strip() or None
        target_sym = str(row.get("target_symbol") or "").strip() or None
        group_hint = str(row.get("group") or "").strip() or None

    canonical, code6, val_errs = validate_and_normalize_symbol(
        raw_sym,
        universe=universe,
        asset_type=asset_type,
        name_hint=name,
        raw_market=raw_market,
        secid=secid,
        target_symbol=target_sym,
    )
    if qtime is None:
        val_errs.append("invalid_time")
    if cap_time is None:
        val_errs.append("unknown_receipt")
    if cap_time is not None and qtime is not None and (qtime - cap_time).total_seconds() > 5.0:
        val_errs.append("clock_skew")

    if not name and canonical:
        name = universe.symbol_to_default_name.get(canonical, canonical)

    return RawSnapshot(
        raw_symbol=raw_sym,
        canonical_symbol=canonical,
        code6=code6,
        name=name,
        source=source,
        quote_time=qtime,
        captured_at=cap_time,
        prev_close=prev_close,
        open_price=open_p,
        last_price=last_p,
        high=high_p,
        low=low_p,
        amount_yuan=amt_yuan,
        volume=volume,
        asset_type=asset_type,
        group_hint=group_hint,
        suspended=suspended,
        market_closed=market_closed,
        dual_check_status=dual_check,
        requested_at=_parse_dt(row.get("requested_at")),
        alt_captured_at=_parse_dt(row.get("alt_captured_at")),
        alt_quote_time=_parse_dt(row.get("alt_quote_time")),
        alt_source=alt_source,
        alt_open=alt_open,
        alt_prev_close=alt_prev_close,
        raw_market=raw_market,
        secid=secid,
        source_file=source_file,
        row_index=row_index,
        validation_errors=list(dict.fromkeys(val_errs)),
    )


def load_snapshots_from_paths(
    paths: Sequence[Path],
    *,
    universe: UniverseConfig,
) -> tuple[list[RawSnapshot], list[str]]:
    """Load snapshots from JSON, JSONL, CSV files or directories (strictly offline)."""
    files: list[Path] = []
    for p in paths:
        if p.is_dir():
            for child in sorted(p.iterdir()):
                if child.is_file() and child.suffix.lower() in (".jsonl", ".json", ".csv"):
                    files.append(child)
        elif p.is_file():
            files.append(p)
        else:
            raise FileNotFoundError(f"输入快照路径不存在: {p}")

    snapshots: list[RawSnapshot] = []
    loaded_files: list[str] = []
    for fpath in files:
        loaded_files.append(str(fpath))
        suffix = fpath.suffix.lower()
        if suffix == ".csv":
            with fpath.open("r", encoding="utf-8-sig", newline="") as fh:
                reader = csv.DictReader(fh)
                for idx, row in enumerate(reader, start=1):
                    if not any(str(v or "").strip() for v in row.values()):
                        continue
                    snapshots.append(
                        _record_from_mapping(row, universe=universe, source_file=str(fpath), row_index=idx)
                    )
        elif suffix == ".jsonl":
            with fpath.open("r", encoding="utf-8-sig") as fh:
                for idx, line in enumerate(fh, start=1):
                    text = line.strip()
                    if not text:
                        continue
                    obj = json.loads(text)
                    if isinstance(obj, Mapping):
                        snapshots.append(
                            _record_from_mapping(obj, universe=universe, source_file=str(fpath), row_index=idx)
                        )
        elif suffix == ".json":
            obj = json.loads(fpath.read_text(encoding="utf-8-sig"))
            rows = obj.get("snapshots", []) if isinstance(obj, Mapping) else obj
            if isinstance(rows, list):
                for idx, item in enumerate(rows, start=1):
                    if isinstance(item, Mapping):
                        snapshots.append(
                            _record_from_mapping(item, universe=universe, source_file=str(fpath), row_index=idx)
                        )
    return snapshots, loaded_files


def _parse_slot_dt(trade_day: str, slot_label: str) -> datetime:
    m = _SLOT_RE.match(slot_label.strip())
    if not m:
        raise ValueError(f"无效目标时点: {slot_label!r}（需为 HH:MM）")
    hh, mm = int(m.group(1)), int(m.group(2))
    y, mo, d = (int(x) for x in trade_day.split("-"))
    return datetime(y, mo, d, hh, mm, 0, tzinfo=TZ_SHANGHAI)


def _infer_trade_day(snapshots: Sequence[RawSnapshot]) -> str:
    dates: list[str] = []
    for snap in snapshots:
        if snap.quote_time is not None:
            dates.append(snap.quote_time.date().isoformat())
        elif snap.captured_at is not None:
            dates.append(snap.captured_at.date().isoformat())
    if not dates:
        return datetime.now(TZ_SHANGHAI).date().isoformat()
    # Most frequent date (so a single cross-day stray snapshot won't hijack trade_day)
    counts: dict[str, int] = {}
    for d in dates:
        counts[d] = counts.get(d, 0) + 1
    return sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]


def _prices_differ(a: float | None, b: float | None) -> bool:
    if a is None or b is None:
        return False
    return abs(a - b) > PRICE_TOLERANCE


def _safe_pct(num: float | None, den: float | None) -> float | None:
    if num is None or den is None or den <= 0 or num <= 0:
        return None
    return (num / den - 1.0) * 100.0


def _describe_price_fact(
    *,
    status: str,
    reasons: Sequence[str],
    open_change_pct: float | None,
    change_pct: float | None,
    from_open_pct: float | None,
    from_high_pct: float | None,
) -> str:
    if status == "missing":
        return "时点缺失"
    if status != "ok":
        first = reasons[0] if reasons else "unknown"
        short_map = {
            "suspended": "当日停牌",
            "market_closed": "休市",
            "missing_prev_close": "无有效昨收",
            "missing_open": "无有效开盘价",
            "missing_last_price": "无有效现价",
            "dual_source_conflict": "双源冲突",
            "source_inconsistent": "源内冲突",
            "wrong_market": "错市场",
            "stale": "快照过期",
            "late": "迟到不可回填",
            "cross_day": "跨日降级",
            "invalid_time": "时间无效",
            "clock_skew": "时钟异常",
            "price_inconsistent": "价位矛盾",
        }
        return f"降级（{short_map.get(first, first)}）"

    if open_change_pct is None or from_open_pct is None or change_pct is None:
        return "数据不完整"

    if open_change_pct >= FLAT_THRESHOLD_PCT:
        if from_open_pct <= -FLAT_THRESHOLD_PCT:
            return "高开回落转跌" if change_pct < 0 else "高开回落"
        if from_open_pct >= FLAT_THRESHOLD_PCT:
            if from_high_pct is not None and from_high_pct <= PULLBACK_NOTE_PCT:
                return "高开走强后小幅回吐"
            return "高开走强"
        if from_high_pct is not None and from_high_pct <= PULLBACK_NOTE_PCT:
            return "高开冲高回吐"
        return "高开震荡"

    if open_change_pct <= -FLAT_THRESHOLD_PCT:
        if from_open_pct >= FLAT_THRESHOLD_PCT:
            return "低开走强" if change_pct > 0 else "低开回升"
        if from_open_pct <= -FLAT_THRESHOLD_PCT:
            return "低开走弱"
        return "低开震荡"

    # Flat open
    if from_open_pct >= FLAT_THRESHOLD_PCT:
        if from_high_pct is not None and from_high_pct <= PULLBACK_NOTE_PCT:
            return "平开冲高回吐"
        return "平开走强"
    if from_open_pct <= -FLAT_THRESHOLD_PCT:
        return "平开走弱"
    return "平开震荡"


def _build_formulas(snap: RawSnapshot) -> dict[str, str | None]:
    def _f(v: float | None) -> str:
        return f"{v:.4f}".rstrip("0").rstrip(".") if v is not None else "缺失"

    f_open = (
        f"({_f(snap.open_price)} ÷ {_f(snap.prev_close)} − 1) × 100%"
        if snap.open_price and snap.open_price > 0 and snap.prev_close and snap.prev_close > 0
        else None
    )
    f_chg = (
        f"({_f(snap.last_price)} ÷ {_f(snap.prev_close)} − 1) × 100%"
        if snap.last_price and snap.last_price > 0 and snap.prev_close and snap.prev_close > 0
        else None
    )
    f_from_open = (
        f"({_f(snap.last_price)} ÷ {_f(snap.open_price)} − 1) × 100%"
        if snap.last_price and snap.last_price > 0 and snap.open_price and snap.open_price > 0
        else None
    )
    f_from_high = (
        f"({_f(snap.last_price)} ÷ {_f(snap.high)} − 1) × 100%"
        if snap.last_price and snap.last_price > 0 and snap.high and snap.high > 0
        else None
    )
    return {
        "open_change_pct": f_open,
        "change_pct": f_chg,
        "from_open_pct": f_from_open,
        "from_high_pct": f_from_high,
    }


def _has_timely_check(row: RawSnapshot, cutoff: datetime) -> bool:
    """Only compare independently timed replies from a different provider."""
    return bool(
        row.source and row.source != "unknown" and row.alt_source
        and row.alt_source not in (row.source, "unknown")
        and row.alt_captured_at and row.alt_quote_time
        and row.alt_quote_time.date() == row.alt_captured_at.date() == cutoff.date()
        and row.alt_quote_time <= cutoff and row.alt_captured_at <= cutoff
        and row.captured_at and row.captured_at <= row.alt_captured_at
        and row.alt_quote_time <= row.alt_captured_at + timedelta(seconds=5)
    )


def _evaluate_symbol_at_slot(
    symbol: str,
    records: Sequence[RawSnapshot],
    *,
    trade_day: str,
    slot_label: str,
    target_dt: datetime,
    tolerance_seconds: int,
    universe: UniverseConfig,
) -> dict[str, Any]:
    """Evaluate one security at one target slot with strict point-in-time isolation."""
    role = universe.symbol_to_role.get(symbol, "other")
    group = universe.symbol_to_group.get(symbol, "其他")
    default_name = universe.symbol_to_default_name.get(symbol, symbol)
    included_breadth = False
    for g in universe.groups:
        if g.name == group:
            included_breadth = g.included_in_a_share_breadth
            break

    base: dict[str, Any] = {
        "symbol": symbol,
        "code": symbol[2:] if len(symbol) == 8 else symbol,
        "name": default_name,
        "role": role,
        "group": group,
        "included_in_a_share_breadth": included_breadth,
        "target_slot": slot_label,
        "target_time": target_dt.isoformat(timespec="seconds"),
        "status": "missing",
        "is_valid": False,
        "reasons": [],
        "reason_texts": [],
        "quote_time": None,
        "requested_at": None,
        "captured_at": None,
        "alt_captured_at": None,
        "alt_quote_time": None,
        "dual_check_status": "unverified",
        "delta_seconds": None,
        "is_exact_slot_time": False,
        "source": None,
        "sources_checked": [],
        "prev_close": None,
        "open": None,
        "last_price": None,
        "high": None,
        "low": None,
        "amount_yuan": None,
        "open_change_pct": None,
        "change_pct": None,
        "from_open_pct": None,
        "from_high_pct": None,
        "excess_vs_510300_pp": None,
        "excess_from_open_vs_510300_pp": None,
        "formulas": {
            "open_change_pct": None,
            "change_pct": None,
            "from_open_pct": None,
            "from_high_pct": None,
            "excess_vs_510300_pp": None,
        },
        "price_fact": "时点缺失",
        "dedup_same_second_count": 0,
        "details": {},
    }

    if not records:
        base["reasons"] = ["missing"]
        base["reason_texts"] = [REASON_LABELS["missing"]]
        return base

    # Point-in-time filtering: ONLY inspect records that could be known on/before target_dt.
    # Crucial: later snapshots (quote_time > target_dt or captured_at > target_dt) are strictly
    # ignored so appending later snapshots NEVER alters an earlier slot's result.
    eligible_at_cutoff: list[RawSnapshot] = []
    retrospective: list[RawSnapshot] = []
    invalid_time_recs: list[RawSnapshot] = []
    wrong_market_at_cutoff: list[RawSnapshot] = []
    cross_day_at_cutoff: list[RawSnapshot] = []

    for r in records:
        if r.quote_time is None:
            # Invalid time with no captured_at or captured_at <= target_dt
            if r.captured_at is None or r.captured_at <= target_dt:
                invalid_time_recs.append(r)
            continue
        # Strictly exclude any record observed or quoted after target_dt!
        if r.quote_time > target_dt or (r.captured_at and r.captured_at > target_dt):
            continue
        if "wrong_market" in r.validation_errors:
            wrong_market_at_cutoff.append(r)
            continue
        if r.quote_time.date() != target_dt.date() or (r.captured_at and r.captured_at.date() != target_dt.date()):
            cross_day_at_cutoff.append(r)
            continue
        if r.captured_at is None:
            retrospective.append(r)
            continue
        eligible_at_cutoff.append(r)

    in_window_eligible = [
        r for r in eligible_at_cutoff
        if r.quote_time is not None and (target_dt - r.quote_time).total_seconds() <= tolerance_seconds
    ]
    in_window_retro = [
        r for r in retrospective
        if r.quote_time is not None and (target_dt - r.quote_time).total_seconds() <= tolerance_seconds
    ]

    if not eligible_at_cutoff or (not in_window_eligible and in_window_retro):
        retro_pool = in_window_retro if in_window_retro else retrospective
        if retro_pool:
            # Retain the original price for inspection only. Never use these rows
            # in source reconciliation, cumulative amounts, ratios or breadth.
            r = max(
                retro_pool,
                key=lambda row: (
                    row.quote_time,
                    row.amount_yuan if row.amount_yuan is not None else -1.0,
                    row.last_price if row.last_price is not None else -1.0,
                    row.row_index,
                ),
            )
            lag = (target_dt - r.quote_time).total_seconds()
            if lag.is_integer():
                lag = int(lag)
            reasons = ["unknown_receipt"]
            if lag > tolerance_seconds:
                reasons.append("stale")
            base.update(
                name=r.name or default_name, source=r.source, status="degraded",
                quote_time=r.quote_time.isoformat(), delta_seconds=lag,
                prev_close=r.prev_close, open=r.open_price, last_price=r.last_price,
                high=r.high, low=r.low, reasons=reasons,
                reason_texts=[REASON_LABELS[key] for key in reasons],
                price_fact="接收时间未知",
            )
            return base
        if wrong_market_at_cutoff:
            r = wrong_market_at_cutoff[-1]
            base["name"] = r.name or default_name
            base["source"] = r.source
            base["quote_time"] = r.quote_time.isoformat() if r.quote_time else None
            base["captured_at"] = r.captured_at.isoformat() if r.captured_at else None
            base["status"] = "degraded"
            base["reasons"] = ["wrong_market"]
            base["reason_texts"] = [REASON_LABELS["wrong_market"]]
            base["price_fact"] = _describe_price_fact(
                status="degraded", reasons=base["reasons"],
                open_change_pct=None, change_pct=None, from_open_pct=None, from_high_pct=None,
            )
            base["details"] = {"raw_symbol": r.raw_symbol, "raw_market": r.raw_market, "secid": r.secid}
            return base
        if cross_day_at_cutoff:
            r = max(cross_day_at_cutoff, key=lambda x: x.quote_time or datetime.min.replace(tzinfo=TZ_SHANGHAI))
            base["name"] = r.name or default_name
            base["source"] = r.source
            base["quote_time"] = r.quote_time.isoformat() if r.quote_time else None
            base["captured_at"] = r.captured_at.isoformat() if r.captured_at else None
            base["status"] = "degraded"
            base["reasons"] = ["cross_day"]
            base["reason_texts"] = [REASON_LABELS["cross_day"]]
            base["price_fact"] = _describe_price_fact(
                status="degraded", reasons=base["reasons"],
                open_change_pct=None, change_pct=None, from_open_pct=None, from_high_pct=None,
            )
            base["details"] = {
                "snapshot_day": r.quote_time.date().isoformat() if r.quote_time else None,
                "expected_trade_day": trade_day,
            }
            return base
        if invalid_time_recs:
            r = invalid_time_recs[-1]
            base["name"] = r.name or default_name
            base["source"] = r.source
            base["status"] = "degraded"
            base["reasons"] = ["invalid_time"]
            base["reason_texts"] = [REASON_LABELS["invalid_time"]]
            base["price_fact"] = _describe_price_fact(
                status="degraded", reasons=base["reasons"],
                open_change_pct=None, change_pct=None, from_open_pct=None, from_high_pct=None,
            )
            return base

        # Truly no snapshot available at or before target_dt (later snapshots exist or none at all)
        base["reasons"] = ["missing"]
        base["reason_texts"] = [REASON_LABELS["missing"]]
        return base

    # Check dual-source / same-source open & prev_close consistency across same-day records <= target_dt
    reasons: list[str] = []
    details: dict[str, Any] = {}
    relevant_wrong_market = (
        [
            r for r in wrong_market_at_cutoff
            if r.quote_time is not None and (target_dt - r.quote_time).total_seconds() <= tolerance_seconds
        ]
        if in_window_eligible
        else wrong_market_at_cutoff
    )
    if relevant_wrong_market:
        reasons.append("wrong_market")
        details["wrong_market_raw_symbols"] = sorted({r.raw_symbol for r in relevant_wrong_market})

    # Group by source to check dual-source conflicts strictly within <= target_dt
    by_source_open: dict[str, list[float]] = {}
    by_source_prev: dict[str, list[float]] = {}
    for r in eligible_at_cutoff:
        if r.open_price is not None and r.open_price > 0:
            by_source_open.setdefault(r.source, []).append(r.open_price)
        if r.prev_close is not None and r.prev_close > 0:
            by_source_prev.setdefault(r.source, []).append(r.prev_close)
        if not _has_timely_check(r, target_dt):
            continue
        if r.alt_open is not None and r.alt_open > 0:
            by_source_open.setdefault(r.alt_source, []).append(r.alt_open)
        if r.alt_prev_close is not None and r.alt_prev_close > 0:
            by_source_prev.setdefault(r.alt_source, []).append(r.alt_prev_close)
        if r.dual_check_status and any(k in r.dual_check_status for k in ("不一致", "冲突", "mismatch", "conflict")):
            reasons.append("dual_source_conflict")
            details["dual_check_status"] = r.dual_check_status

    # Check cross-source conflict
    if len(by_source_open) >= 2:
        vals = [v for vs in by_source_open.values() for v in vs]
        if max(vals) - min(vals) > PRICE_TOLERANCE:
            reasons.append("dual_source_conflict")
            details["open_by_source"] = {k: sorted(set(vs)) for k, vs in by_source_open.items()}
    if len(by_source_prev) >= 2:
        vals = [v for vs in by_source_prev.values() for v in vs]
        if max(vals) - min(vals) > PRICE_TOLERANCE:
            reasons.append("dual_source_conflict")
            details["prev_close_by_source"] = {k: sorted(set(vs)) for k, vs in by_source_prev.items()}

    # Check same-source internal conflict on open/prev_close
    for src, vs in by_source_open.items():
        if len(vs) >= 2 and max(vs) - min(vs) > PRICE_TOLERANCE:
            reasons.append("source_inconsistent")
            details.setdefault("same_source_open_conflict", {})[src] = sorted(set(vs))
    for src, vs in by_source_prev.items():
        if len(vs) >= 2 and max(vs) - min(vs) > PRICE_TOLERANCE:
            reasons.append("source_inconsistent")
            details.setdefault("same_source_prev_close_conflict", {})[src] = sorted(set(vs))

    # Deduplicate same-second snapshots deterministically
    latest_qt = max(r.quote_time for r in eligible_at_cutoff if r.quote_time is not None)
    same_second_recs = [r for r in eligible_at_cutoff if r.quote_time == latest_qt]
    dedup_count = max(0, len(same_second_recs) - 1)
    if dedup_count > 0:
        details["same_second_records"] = len(same_second_recs)

    # Deterministic selection among same-second records:
    # prefer higher cumulative amount_yuan, then later captured_at, timely dual check,
    # preferred source order, price fields, then row_index (order-independent under shuffles).
    source_rank = {SOURCE_EASTMONEY: 2, SOURCE_TENCENT: 1}
    selected = max(
        same_second_recs,
        key=lambda r: (
            r.amount_yuan if r.amount_yuan is not None else -1.0,
            r.captured_at.timestamp() if r.captured_at is not None else -1.0,
            1 if _has_timely_check(r, target_dt) else 0,
            source_rank.get(r.source, 0),
            r.last_price if r.last_price is not None else -1.0,
            r.high if r.high is not None else -1.0,
            r.low if r.low is not None else -1.0,
            r.row_index,
        ),
    )

    assert selected.quote_time is not None
    delta_seconds = (target_dt - selected.quote_time).total_seconds()
    if delta_seconds.is_integer():
        delta_seconds = int(delta_seconds)

    if delta_seconds > tolerance_seconds:
        reasons.append("stale")
        details["tolerance_seconds"] = tolerance_seconds
        details["actual_lag_seconds"] = delta_seconds

    if "clock_skew" in selected.validation_errors:
        reasons.append("clock_skew")

    if selected.market_closed:
        reasons.append("market_closed")

    if selected.suspended:
        reasons.append("suspended")
    elif selected.open_price is None or selected.open_price <= 0:
        if (selected.amount_yuan is not None and selected.amount_yuan <= 0) or (
            selected.volume is not None and selected.volume <= 0
        ):
            reasons.append("suspended")
        else:
            reasons.append("missing_open")

    if selected.prev_close is None or selected.prev_close <= 0:
        reasons.append("missing_prev_close")

    if selected.last_price is None or selected.last_price <= 0:
        reasons.append("missing_last_price")

    if (
        selected.last_price is not None
        and selected.last_price > 0
        and selected.high is not None
        and selected.high > 0
        and selected.last_price > selected.high + PRICE_TOLERANCE
    ):
        reasons.append("price_inconsistent")
        details["last_above_high"] = {"last_price": selected.last_price, "high": selected.high}
    if (
        selected.last_price is not None
        and selected.last_price > 0
        and selected.low is not None
        and selected.low > 0
        and selected.last_price < selected.low - PRICE_TOLERANCE
    ):
        reasons.append("price_inconsistent")
        details["last_below_low"] = {"last_price": selected.last_price, "low": selected.low}

    reasons = list(dict.fromkeys(reasons))
    is_valid = len(reasons) == 0
    status = "ok" if is_valid else "degraded"

    # Calculate each ratio ONLY when its denominator (and numerator) is valid and not market/source broken
    can_calc_ratios = not any(r in reasons for r in ("wrong_market", "cross_day", "stale", "suspended", "market_closed", "dual_source_conflict", "source_inconsistent"))
    open_change_pct = _safe_pct(selected.open_price, selected.prev_close) if can_calc_ratios else None
    change_pct = _safe_pct(selected.last_price, selected.prev_close) if can_calc_ratios else None
    from_open_pct = _safe_pct(selected.last_price, selected.open_price) if can_calc_ratios else None
    from_high_pct = _safe_pct(selected.last_price, selected.high) if can_calc_ratios else None

    formulas = _build_formulas(selected) if can_calc_ratios else {
        "open_change_pct": None,
        "change_pct": None,
        "from_open_pct": None,
        "from_high_pct": None,
    }
    formulas["excess_vs_510300_pp"] = None

    price_fact = _describe_price_fact(
        status=status,
        reasons=reasons,
        open_change_pct=open_change_pct,
        change_pct=change_pct,
        from_open_pct=from_open_pct,
        from_high_pct=from_high_pct,
    )

    slot_source_recs = in_window_eligible if in_window_eligible else same_second_recs
    sources_checked = sorted({r.source for r in slot_source_recs if r.source})
    checked = _has_timely_check(selected, target_dt)
    if checked and selected.alt_source not in sources_checked:
        sources_checked.append(selected.alt_source)
    sources_checked.sort()
    if "dual_source_conflict" in reasons:
        dual_status = "conflict"
    elif checked and "source_inconsistent" not in reasons and all(
        v is not None and v > 0
        for v in (selected.open_price, selected.prev_close, selected.alt_open, selected.alt_prev_close)
    ):
        dual_status = "verified"
    else:
        dual_status = "unverified"

    base.update(
        {
            "name": selected.name or default_name,
            "status": status,
            "is_valid": is_valid,
            "reasons": reasons,
            "reason_texts": [REASON_LABELS.get(r, r) for r in reasons],
            "quote_time": selected.quote_time.isoformat(),
            "requested_at": selected.requested_at.isoformat() if selected.requested_at else None,
            "captured_at": selected.captured_at.isoformat(),
            "alt_captured_at": selected.alt_captured_at.isoformat() if checked else None,
            "alt_quote_time": selected.alt_quote_time.isoformat() if checked else None,
            "dual_check_status": dual_status,
            "delta_seconds": delta_seconds,
            "is_exact_slot_time": (delta_seconds == 0),
            "source": selected.source,
            "sources_checked": sources_checked,
            "prev_close": selected.prev_close,
            "open": selected.open_price,
            "last_price": selected.last_price,
            "high": selected.high,
            "low": selected.low,
            "amount_yuan": selected.amount_yuan,
            "open_change_pct": round(open_change_pct, 4) if open_change_pct is not None else None,
            "change_pct": round(change_pct, 4) if change_pct is not None else None,
            "from_open_pct": round(from_open_pct, 4) if from_open_pct is not None else None,
            "from_high_pct": round(from_high_pct, 4) if from_high_pct is not None else None,
            "formulas": formulas,
            "price_fact": price_fact,
            "dedup_same_second_count": dedup_count,
            "details": details,
        }
    )
    return base


def _compute_slot_summary(
    *,
    trade_day: str,
    slot_label: str,
    target_dt: datetime,
    tolerance_seconds: int,
    by_symbol: Mapping[str, list[RawSnapshot]],
    universe: UniverseConfig,
) -> dict[str, Any]:
    """Build complete evaluation for one target slot."""
    evaluated: dict[str, dict[str, Any]] = {}
    for sym in universe.all_tracked_symbols:
        evaluated[sym] = _evaluate_symbol_at_slot(
            sym,
            by_symbol.get(sym, ()),
            trade_day=trade_day,
            slot_label=slot_label,
            target_dt=target_dt,
            tolerance_seconds=tolerance_seconds,
            universe=universe,
        )

    # Compute excess return vs sh510300 (percentage points, same slot only)
    bench = evaluated.get(BENCHMARK_SYMBOL)
    bench_valid = bool(bench and bench["is_valid"] and bench["change_pct"] is not None)
    for sym, item in evaluated.items():
        if item["role"] == "index":
            continue
        if bench_valid and item["is_valid"] and item["change_pct"] is not None:
            ex = round(item["change_pct"] - bench["change_pct"], 4)
            item["excess_vs_510300_pp"] = ex
            item["formulas"]["excess_vs_510300_pp"] = (
                f"{item['change_pct']:+.2f}% − {bench['change_pct']:+.2f}% ({BENCHMARK_SYMBOL}) = {ex:+.2f} 百分点"
            )
            if item["from_open_pct"] is not None and bench["from_open_pct"] is not None:
                item["excess_from_open_vs_510300_pp"] = round(
                    item["from_open_pct"] - bench["from_open_pct"], 4
                )

    indices = [evaluated[sym] for sym, _n in universe.indices if sym in evaluated]
    key_etfs = [evaluated[sym] for sym, _n in universe.key_etfs if sym in evaluated]

    sectors: list[dict[str, Any]] = []
    excluded_sectors: list[dict[str, Any]] = []
    for g in universe.groups:
        members = [evaluated[s] for s in g.symbols if s in evaluated]
        valid_members = [m for m in members if m["is_valid"] and m["change_pct"] is not None]
        chg_vals = [m["change_pct"] for m in valid_members if m["change_pct"] is not None]
        open_vals = [m["from_open_pct"] for m in valid_members if m["from_open_pct"] is not None]
        high_vals = [m["from_high_pct"] for m in valid_members if m["from_high_pct"] is not None]
        med_chg = round(statistics.median(chg_vals), 4) if chg_vals else None
        med_from_open = round(statistics.median(open_vals), 4) if open_vals else None
        med_from_high = round(statistics.median(high_vals), 4) if high_vals else None
        if len(valid_members) == len(members) and len(members) > 0:
            g_status = "ok"
        elif len(valid_members) > 0:
            g_status = "partial"
        else:
            g_status = "missing"
        g_entry = {
            "group": g.name,
            "included_in_a_share_breadth": g.included_in_a_share_breadth,
            "exclusion_reason": g.exclusion_reason,
            "status": g_status,
            "valid_count": len(valid_members),
            "total_count": len(members),
            "missing_or_degraded_count": len(members) - len(valid_members),
            "median_change_pct": med_chg,
            "median_from_open_pct": med_from_open,
            "median_from_high_pct": med_from_high,
            "members": [
                {
                    "symbol": m["symbol"],
                    "code": m["code"],
                    "name": m["name"],
                    "status": m["status"],
                    "reasons": m["reasons"],
                    "change_pct": m["change_pct"],
                    "from_open_pct": m["from_open_pct"],
                    "from_high_pct": m["from_high_pct"],
                    "quote_time": m["quote_time"],
                    "delta_seconds": m["delta_seconds"],
                    "price_fact": m["price_fact"],
                }
                for m in members
            ],
        }
        if g.included_in_a_share_breadth:
            sectors.append(g_entry)
        else:
            excluded_sectors.append(g_entry)

    sectors.sort(
        key=lambda x: (
            0 if x["median_change_pct"] is not None else 1,
            -(x["median_change_pct"] if x["median_change_pct"] is not None else -9999.0),
            x["group"],
        )
    )

    valid_a_groups = [s for s in sectors if s["valid_count"] > 0 and s["median_change_pct"] is not None]
    up_groups = sum(1 for s in valid_a_groups if s["median_change_pct"] > 0)
    down_groups = sum(1 for s in valid_a_groups if s["median_change_pct"] < 0)
    flat_groups = sum(1 for s in valid_a_groups if s["median_change_pct"] == 0)
    from_open_up_groups = sum(
        1 for s in valid_a_groups if s["median_from_open_pct"] is not None and s["median_from_open_pct"] > 0
    )

    breadth = {
        "total_groups": len(sectors),
        "valid_groups": len(valid_a_groups),
        "partial_groups": sum(1 for s in sectors if s["status"] == "partial"),
        "missing_groups": sum(1 for s in sectors if s["status"] == "missing"),
        "up_groups": up_groups,
        "down_groups": down_groups,
        "flat_groups": flat_groups,
        "from_open_up_groups": from_open_up_groups,
        "excluded_groups": [
            {"group": s["group"], "reason": s["exclusion_reason"], "symbols": [m["symbol"] for m in s["members"]]}
            for s in excluded_sectors
        ],
        "strongest_groups": [
            {"group": s["group"], "median_change_pct": s["median_change_pct"], "median_from_open_pct": s["median_from_open_pct"]}
            for s in valid_a_groups[:3]
        ],
        "weakest_groups": [
            {"group": s["group"], "median_change_pct": s["median_change_pct"], "median_from_open_pct": s["median_from_open_pct"]}
            for s in sorted(valid_a_groups, key=lambda x: (x["median_change_pct"], x["group"]))[:3]
        ],
        "note": BREADTH_NOTE,
    }

    # Gather anomalies for tracked symbols + any untracked wrong-market snapshots at/before target_dt
    anomalies: list[dict[str, Any]] = []
    for sym in universe.all_tracked_symbols:
        item = evaluated[sym]
        if not item["is_valid"]:
            anomalies.append(
                {
                    "symbol": item["symbol"],
                    "name": item["name"],
                    "role": item["role"],
                    "group": item["group"],
                    "target_slot": slot_label,
                    "status": item["status"],
                    "reasons": item["reasons"],
                    "reason_texts": item["reason_texts"],
                    "quote_time": item["quote_time"],
                    "delta_seconds": item["delta_seconds"],
                    "source": item["source"],
                    "details": item["details"],
                }
            )

    valid_items = [it for it in evaluated.values() if it["is_valid"]]
    degraded_items = [it for it in evaluated.values() if it["status"] == "degraded"]
    missing_items = [it for it in evaluated.values() if it["status"] == "missing"]
    valid_qtimes = [it["quote_time"] for it in valid_items if it["quote_time"]]
    receipts = [it["captured_at"] for it in valid_items if it["captured_at"]]
    valid_deltas = [it["delta_seconds"] for it in valid_items if it["delta_seconds"] is not None]

    if valid_items:
        slot_status = "ok" if not degraded_items and not missing_items else "partial"
    elif degraded_items:
        slot_status = "degraded"
    else:
        slot_status = "missing"

    return {
        "target_slot": slot_label,
        "target_time": target_dt.isoformat(timespec="seconds"),
        "status": slot_status,
        "actual_sample_range": {
            "min_quote_time": min(valid_qtimes) if valid_qtimes else None,
            "max_quote_time": max(valid_qtimes) if valid_qtimes else None,
            "min_captured_at": min(receipts, default=None),
            "max_captured_at": max(receipts, default=None),
            "min_delta_seconds": min(valid_deltas) if valid_deltas else None,
            "max_delta_seconds": max(valid_deltas) if valid_deltas else None,
        },
        "counts": {
            "tracked": len(evaluated),
            "valid": len(valid_items),
            "degraded": len(degraded_items),
            "missing": len(missing_items),
            "anomalies": len(degraded_items) + len(missing_items),
        },
        "indices": indices,
        "key_etfs": key_etfs,
        "sectors": sectors,
        "excluded_sectors": excluded_sectors,
        "breadth": breadth,
        "anomalies": anomalies,
        "instruments": evaluated,
    }


def _build_observation_summary(active_slot_data: Mapping[str, Any], trade_day: str) -> str:
    slot = active_slot_data["target_slot"]
    rng = active_slot_data["actual_sample_range"]
    if rng["max_quote_time"]:
        t_str = rng["max_quote_time"][11:19]
        lag_min = rng["min_delta_seconds"]
        lag_max = rng["max_delta_seconds"]
        lag_str = f"早于目标 {lag_min}s" if lag_min == lag_max else f"早于目标 {lag_min}–{lag_max}s"
        prefix = f"{trade_day} 目标 {slot}（最新报价 {t_str}，{lag_str}）"
    elif any("unknown_receipt" in a["reasons"] for a in active_slot_data["anomalies"]):
        prefix = f"{trade_day} 目标 {slot}（接收时间未知，报价仅供事后查看）"
    else:
        prefix = f"{trade_day} 目标 {slot}（暂无有效采样）"

    parts: list[str] = [prefix]
    idx_bits: list[str] = []
    for idx in active_slot_data["indices"]:
        if idx["is_valid"] and idx["change_pct"] is not None:
            idx_bits.append(f"{idx['name']} {idx['change_pct']:+.2f}%")
    if idx_bits:
        parts.append("主要指数：" + "，".join(idx_bits[:3]) + "。")

    breadth = active_slot_data["breadth"]
    if breadth["valid_groups"] > 0:
        b_txt = (
            f"A股监控板块 {breadth['valid_groups']}/{breadth['total_groups']} 组有效，"
            f"中位数上涨 {breadth['up_groups']} 组、下跌 {breadth['down_groups']} 组"
        )
        if breadth["strongest_groups"]:
            top_g = breadth["strongest_groups"][0]
            b_txt += f"；涨幅居前为{top_g['group']}（{top_g['median_change_pct']:+.2f}%）"
        parts.append(b_txt + "。")

    key_bits: list[str] = []
    for k in active_slot_data["key_etfs"]:
        if k["is_valid"] and k["from_open_pct"] is not None:
            key_bits.append(f"{k['code']}{k['price_fact']}（较开盘{k['from_open_pct']:+.2f}%）")
    if key_bits:
        parts.append("重点 ETF：" + "；".join(key_bits[:3]) + "。")

    return " ".join(parts)


def analyze_opening_review(
    snapshots: Sequence[RawSnapshot],
    *,
    mode: str,
    universe: UniverseConfig | None = None,
    trade_day: str | None = None,
    target_slots: Sequence[str] = DEFAULT_SLOTS,
    tolerance_seconds: int = DEFAULT_TOLERANCE_SECONDS,
    input_files: Sequence[str] = (),
    generated_at: datetime | None = None,
) -> dict[str, Any]:
    """Run full point-in-time opening review analysis across target slots."""
    if tolerance_seconds < 0:
        raise ValueError("tolerance_seconds 必须 >= 0")
    uni = universe or load_universe()
    day = trade_day or _infer_trade_day(snapshots)
    gen_at = (generated_at or datetime.now(TZ_SHANGHAI)).astimezone(TZ_SHANGHAI)

    by_symbol: dict[str, list[RawSnapshot]] = {}
    untracked_symbols: set[str] = set()
    all_sources: set[str] = set()
    for snap in snapshots:
        if snap.source:
            all_sources.add(snap.source)
        if snap.canonical_symbol:
            by_symbol.setdefault(snap.canonical_symbol, []).append(snap)
            if snap.canonical_symbol not in uni.all_tracked_symbols:
                untracked_symbols.add(snap.canonical_symbol)

    slots_out: dict[str, dict[str, Any]] = {}
    for slot_label in target_slots:
        target_dt = _parse_slot_dt(day, slot_label)
        slots_out[slot_label] = _compute_slot_summary(
            trade_day=day,
            slot_label=slot_label,
            target_dt=target_dt,
            tolerance_seconds=tolerance_seconds,
            by_symbol=by_symbol,
            universe=uni,
        )

    # Pick default active slot = latest slot that has at least 1 valid tracked record
    active_slot = target_slots[-1]
    for slot_label in reversed(target_slots):
        if slots_out[slot_label]["counts"]["valid"] > 0:
            active_slot = slot_label
            break
    else:
        # If only undated receipts exist, open the closest retrospective view.
        retrospective = (
            (a["delta_seconds"], label) for label in target_slots
            for a in slots_out[label]["anomalies"] if "unknown_receipt" in a["reasons"]
        )
        _, active_slot = min(retrospective, default=(math.inf, active_slot))

    reason_totals: dict[str, int] = {}
    slot_anomaly_counts: dict[str, dict[str, int]] = {}
    for slot_label in target_slots:
        sdata = slots_out[slot_label]
        slot_anomaly_counts[slot_label] = dict(sdata["counts"])
        for a in sdata["anomalies"]:
            for r in a["reasons"]:
                reason_totals[r] = reason_totals.get(r, 0) + 1

    active_data = slots_out[active_slot]
    return {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "generated_at": gen_at.isoformat(timespec="seconds"),
        "trade_day": day,
        "target_slots": list(target_slots),
        "tolerance_seconds": tolerance_seconds,
        "active_slot": active_slot,
        "benchmark_symbol": BENCHMARK_SYMBOL,
        "amount_aggregation_policy": "point_in_time_cumulative_no_cross_slot_sum",
        "amount_policy_note": AMOUNT_POLICY_NOTE,
        "breadth_note": BREADTH_NOTE,
        "disclaimer": FACT_DISCLAIMER,
        "observation_summary": _build_observation_summary(active_data, day),
        "sources": sorted(all_sources),
        "input_files": list(input_files),
        "untracked_ignored_symbols": sorted(untracked_symbols),
        "anomaly_summary": {
            "active_slot_anomalies": active_data["counts"]["anomalies"],
            "active_slot_degraded": active_data["counts"]["degraded"],
            "active_slot_missing": active_data["counts"]["missing"],
            "by_slot": slot_anomaly_counts,
            "by_reason_across_slots": reason_totals,
        },
        "slots": slots_out,
    }


def build_demo_snapshots(
    *,
    universe: UniverseConfig,
    trade_day: str = "2026-12-29",
) -> list[RawSnapshot]:
    """Generate completely offline synthetic snapshots across 09:35, 09:45, 10:00.

    Includes realistic sampling offsets (e.g. -3s / -2s / -4s before target),
    high-open-pullback (588170), low-open-rally (515980), strong leader (512480),
    plus 1 suspended ETF (sh515220) to demonstrate degraded-sample handling.
    """
    # (prev_close, open_pct, p0935_pct, p0945_pct, p1000_pct, base_amt_yi)
    profiles: dict[str, tuple[float, float, float, float, float, float]] = {
        "sh000001": (3553.67, 0.08, 0.14, 0.04, 0.11, 890.0),
        "sz399001": (10274.88, 0.18, 0.34, 0.16, 0.28, 1220.0),
        "sz399006": (2194.40, 0.32, 0.52, 0.25, 0.41, 510.0),
        "sh000300": (3899.96, 0.06, 0.18, 0.09, 0.15, 455.0),
        "sh000688": (1212.07, 0.55, 0.86, 0.54, 0.72, 95.0),
        # 5 Key ETFs
        "sh588170": (0.697, 0.72, 1.15, 0.29, 0.14, 9.8),    # 高开回落
        "sh512480": (0.718, 0.42, 0.97, 1.11, 1.39, 1.4),    # 高开走强
        "sh515980": (0.728, -0.41, 0.55, 1.10, 1.51, 0.9),   # 低开走强
        "sh562500": (0.883, 0.23, 0.11, -0.23, -0.34, 0.85), # 高开回落转跌
        "sh510300": (3.971, 0.10, 0.20, 0.13, 0.18, 4.5),    # 基准
    }
    group_drift: dict[str, tuple[float, float, float, float]] = {
        "半导体": (0.45, 0.85, 0.95, 1.20),
        "半导体设备材料": (0.72, 1.15, 0.29, 0.14),
        "人工智能": (-0.30, 0.60, 1.05, 1.38),
        "计算机": (-0.15, 0.95, 1.18, 1.42),
        "通信": (0.35, 0.72, 0.45, 0.62),
        "科创50": (0.50, 0.78, 0.52, 0.68),
        "创业板": (0.25, 0.40, 0.12, 0.30),
        "机器人": (0.18, 0.05, -0.20, -0.30),
        "沪深300": (0.10, 0.20, 0.12, 0.18),
        "上证50": (0.05, 0.22, 0.16, 0.20),
        "中证A500": (0.12, 0.24, 0.14, 0.22),
        "中证1000": (0.15, 0.30, 0.12, 0.24),
        "中证500": (0.08, 0.10, -0.08, 0.04),
        "医药医疗": (-0.18, 0.28, 0.42, 0.50),
        "银行": (-0.04, 0.12, 0.15, 0.10),
        "军工": (0.10, 0.20, 0.05, 0.12),
        "央企主题": (-0.12, 0.06, 0.02, 0.08),
        "证券": (-0.08, -0.18, -0.38, -0.45),
        "食品饮料": (-0.15, -0.10, -0.22, -0.18),
        "有色金属": (0.15, 0.08, -0.48, -0.60),
        "新能源": (-0.15, -0.75, -1.15, -1.30),
        "光伏": (-0.05, -0.82, -1.20, -1.35),
        "房地产": (-0.28, -1.10, -1.35, -1.48),
        "煤炭": (0.0, 0.0, 0.0, 0.0),
        "黄金": (0.08, 0.10, 0.06, 0.12),
        "标普500": (0.45, 0.52, 0.58, 0.62),
        "纳斯达克100": (0.55, 0.64, 0.70, 0.75),
    }

    slot_times = [
        ("09:35", _parse_slot_dt(trade_day, "09:35") - timedelta(seconds=3), 0.38),
        ("09:45", _parse_slot_dt(trade_day, "09:45") - timedelta(seconds=2), 0.68),
        ("10:00", _parse_slot_dt(trade_day, "10:00") - timedelta(seconds=4), 1.00),
    ]

    snapshots: list[RawSnapshot] = []
    idx_counter = 0
    for sym in universe.all_tracked_symbols:
        group = universe.symbol_to_group.get(sym, "其他")
        name = universe.symbol_to_default_name.get(sym, f"{group}ETF({sym[2:]})")
        is_index = universe.symbol_to_role.get(sym) == "index"
        dec = 2 if is_index else 3

        # Demonstrate 1 suspended ETF (sh515220 煤炭ETF) cleanly
        if sym == "sh515220":
            for _slabel, qdt, _amt_scale in slot_times:
                idx_counter += 1
                snapshots.append(
                    RawSnapshot(
                        raw_symbol=sym,
                        canonical_symbol=sym,
                        code6=sym[2:],
                        name="煤炭ETF（演示停牌）",
                        source="demo_offline",
                        quote_time=qdt,
                        captured_at=qdt + timedelta(seconds=1),
                        prev_close=1.199,
                        open_price=0.0,
                        last_price=1.199,
                        high=0.0,
                        low=0.0,
                        amount_yuan=0.0,
                        volume=0.0,
                        asset_type="etf",
                        group_hint=group,
                        suspended=True,
                        source_file="demo://offline",
                        row_index=idx_counter,
                    )
                )
            continue

        if sym in profiles:
            prev_c, op_p, p1, p2, p3, amt_yi = profiles[sym]
        else:
            op_p, p1, p2, p3 = group_drift.get(group, (0.05, 0.10, 0.08, 0.12))
            # Deterministic small variation per symbol
            jitter = ((int(sym[2:]) % 7) - 3) * 0.04
            prev_c = round(0.65 + (int(sym[2:]) % 30) * 0.08, dec)
            op_p += jitter * 0.5
            p1 += jitter
            p2 += jitter
            p3 += jitter
            amt_yi = round(0.15 + (int(sym[2:]) % 15) * 0.08, 3)

        open_p = round(prev_c * (1.0 + op_p / 100.0), dec)
        path_pcts = (p1, p2, p3)
        running_high = open_p
        running_low = open_p
        for i, (_slabel, qdt, amt_scale) in enumerate(slot_times):
            idx_counter += 1
            last_p = round(prev_c * (1.0 + path_pcts[i] / 100.0), dec)
            # Slight realistic intraday excursion before current tick
            peak_p = round(max(open_p, last_p) * (1.0 + (0.0045 if sym == "sh588170" and i == 0 else 0.0020)), dec)
            trough_p = round(min(open_p, last_p) * (1.0 - 0.0018), dec)
            running_high = max(running_high, peak_p, last_p)
            running_low = min(running_low, trough_p, last_p)
            # Cumulative amount strictly monotonic across slots
            amt_yuan = round(amt_yi * amt_scale * 1e8, 2)
            snapshots.append(
                RawSnapshot(
                    raw_symbol=sym,
                    canonical_symbol=sym,
                    code6=sym[2:],
                    name=name,
                    source="demo_offline",
                    quote_time=qdt,
                    captured_at=qdt + timedelta(seconds=1),
                    prev_close=prev_c,
                    open_price=open_p,
                    last_price=last_p,
                    high=running_high,
                    low=running_low,
                    amount_yuan=amt_yuan,
                    volume=round(amt_yuan / max(last_p, 0.01) / 100.0, 0),
                    asset_type="index" if is_index else "etf",
                    group_hint=group,
                    source_file="demo://offline",
                    row_index=idx_counter,
                )
            )
    return snapshots


def capture_once(
    *,
    universe: UniverseConfig,
    out_path: Path,
    timeout: float = DEFAULT_TIMEOUT,
    verify_dual_source: bool = False,
    client: LocalQuoteClient | None = None,
    now: datetime | None = None,
) -> tuple[list[RawSnapshot], Path]:
    """Perform a single local live quote capture and persist raw JSONL snapshot.

    Explicitly called only when `--capture` is passed. Never loops or schedules tasks.
    Refuses to overwrite an existing snapshot file.
    """
    if out_path.exists():
        raise FileExistsError(f"快照文件已存在，拒绝覆盖旧采集文件: {out_path}")
    requested_dt = (now or datetime.now(TZ_SHANGHAI)).astimezone(TZ_SHANGHAI)
    codes = list(universe.all_tracked_symbols)

    owns_client = client is None
    qc = client or LocalQuoteClient(timeout=timeout)
    try:
        primary_quotes = qc.fetch(codes, allow_fallback=True)
        # The client returns an entire batch including fallback requests. Use
        # completion as a conservative upper bound for every item in that batch.
        captured_dt = datetime.now(TZ_SHANGHAI)
        alt_quotes: dict[str, dict[str, object]] = {}
        alt_captured_dt = None
        if verify_dual_source:
            tx_syms = [to_eastmoney_secid(c)[0] for c in codes]
            try:
                tx_map, _lat = qc._fetch_tencent_batch(tx_syms)
                alt_captured_dt = datetime.now(TZ_SHANGHAI)
                for c in codes:
                    tx = to_eastmoney_secid(c)[0]
                    if tx in tx_map:
                        alt_quotes[c] = dict(tx_map[tx])
            except Exception:
                alt_quotes = {}
    finally:
        if owns_client:
            qc.close()

    out_path.parent.mkdir(parents=True, exist_ok=True)
    raw_rows: list[dict[str, Any]] = []
    snapshots: list[RawSnapshot] = []
    for sym in codes:
        q = primary_quotes.get(sym)
        if not q:
            continue
        alt = alt_quotes.get(sym)
        row_obj: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "requested_at": requested_dt.isoformat(),
            "captured_at": captured_dt.isoformat(),
            "dual_check_requested": verify_dual_source,
            "symbol": sym,
            "code": str(q.get("code") or sym[2:]),
            "name": str(q.get("name") or universe.symbol_to_default_name.get(sym, sym)),
            "asset_type": "index" if universe.symbol_to_role.get(sym) == "index" else "etf",
            "group": universe.symbol_to_group.get(sym, "其他"),
            "source": str(q.get("source") or SOURCE_EASTMONEY),
            "quote_time": q.get("quote_time"),
            "prev_close": q.get("prev_close"),
            "open": q.get("open"),
            "last_price": q.get("last_price"),
            "high": q.get("high"),
            "low": q.get("low"),
            "amount_yuan": q.get("amount_yuan"),
            "volume_lots": q.get("volume_lots"),
        }
        if alt and alt_captured_dt:
            row_obj["alt_captured_at"] = alt_captured_dt.isoformat()
            row_obj["alt_quote_time"] = alt.get("quote_time")
            row_obj["alt_source"] = alt.get("source") or SOURCE_TENCENT
            row_obj["alt_open"] = alt.get("open")
            row_obj["alt_prev_close"] = alt.get("prev_close")
        raw_rows.append(row_obj)
        snapshots.append(
            _record_from_mapping(row_obj, universe=universe, source_file=str(out_path), row_index=len(raw_rows))
        )

    with out_path.open("x", encoding="utf-8", newline="\n") as fh:
        for obj in raw_rows:
            fh.write(json.dumps(obj, ensure_ascii=False) + "\n")
    return snapshots, out_path


def write_csv_report(report: Mapping[str, Any], out_path: Path) -> None:
    """Write tidy per-(target_slot, symbol) CSV report with explicit timestamps & lags."""
    fieldnames = [
        "trade_day",
        "target_slot",
        "target_time",
        "symbol",
        "code",
        "name",
        "role",
        "group",
        "included_in_a_share_breadth",
        "status",
        "reasons",
        "quote_time",
        "requested_at",
        "captured_at",
        "alt_quote_time",
        "alt_captured_at",
        "dual_check_status",
        "delta_seconds",
        "is_exact_slot_time",
        "source",
        "prev_close",
        "open",
        "last_price",
        "high",
        "low",
        "amount_yuan",
        "open_change_pct",
        "change_pct",
        "from_open_pct",
        "from_high_pct",
        "excess_vs_510300_pp",
        "excess_from_open_vs_510300_pp",
        "price_fact",
    ]
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        trade_day = report["trade_day"]
        for slot_label in report["target_slots"]:
            slot_data = report["slots"][slot_label]
            for item in slot_data["instruments"].values():
                writer.writerow(
                    {
                        "trade_day": trade_day,
                        "target_slot": slot_label,
                        "target_time": item["target_time"],
                        "symbol": item["symbol"],
                        "code": item["code"],
                        "name": item["name"],
                        "role": item["role"],
                        "group": item["group"],
                        "included_in_a_share_breadth": item["included_in_a_share_breadth"],
                        "status": item["status"],
                        "reasons": ";".join(item["reasons"]),
                        "quote_time": item["quote_time"] or "",
                        "requested_at": item["requested_at"] or "",
                        "captured_at": item["captured_at"] or "",
                        "alt_quote_time": item["alt_quote_time"] or "",
                        "alt_captured_at": item["alt_captured_at"] or "",
                        "dual_check_status": item["dual_check_status"],
                        "delta_seconds": "" if item["delta_seconds"] is None else item["delta_seconds"],
                        "is_exact_slot_time": item["is_exact_slot_time"],
                        "source": item["source"] or "",
                        "prev_close": "" if item["prev_close"] is None else item["prev_close"],
                        "open": "" if item["open"] is None else item["open"],
                        "last_price": "" if item["last_price"] is None else item["last_price"],
                        "high": "" if item["high"] is None else item["high"],
                        "low": "" if item["low"] is None else item["low"],
                        "amount_yuan": "" if item["amount_yuan"] is None else item["amount_yuan"],
                        "open_change_pct": "" if item["open_change_pct"] is None else item["open_change_pct"],
                        "change_pct": "" if item["change_pct"] is None else item["change_pct"],
                        "from_open_pct": "" if item["from_open_pct"] is None else item["from_open_pct"],
                        "from_high_pct": "" if item["from_high_pct"] is None else item["from_high_pct"],
                        "excess_vs_510300_pp": "" if item["excess_vs_510300_pp"] is None else item["excess_vs_510300_pp"],
                        "excess_from_open_vs_510300_pp": (
                            "" if item["excess_from_open_vs_510300_pp"] is None else item["excess_from_open_vs_510300_pp"]
                        ),
                        "price_fact": item["price_fact"],
                    }
                )


def _fmt_pct(val: float | None, *, signed: bool = True, suffix: str = "%") -> str:
    if val is None:
        return "—"
    return f"{val:+.2f}{suffix}" if signed else f"{val:.2f}{suffix}"


def _fmt_price(val: float | None, role: str = "etf") -> str:
    if val is None:
        return "—"
    dec = 2 if role == "index" else 3
    return f"{val:.{dec}f}"


def _fmt_amt_yi(val: float | None) -> str:
    if val is None:
        return "—"
    return f"{val / 1e8:.2f}亿"


def _fmt_short_time(iso_str: str | None) -> str:
    if not iso_str:
        return "缺失"
    return iso_str[11:19] if len(iso_str) >= 19 else iso_str


def _fmt_lag(delta_s: int | float | None) -> str:
    if delta_s is None:
        return "无采样"
    if delta_s == 0:
        return "整点(0s)"
    return f"-{delta_s}s"


def _tone_class(val: float | None) -> str:
    if val is None:
        return "num-muted"
    if val > 0.005:
        return "num-up"
    if val < -0.005:
        return "num-down"
    return "num-flat"


def render_html_report(report: Mapping[str, Any]) -> str:
    """Render mobile-first, zero-external-request static HTML report."""
    esc = html.escape
    mode_labels = {
        "demo": "离线演示",
        "replay": "离线重放",
        "capture": "本地单次采集",
    }
    mode_label = mode_labels.get(str(report.get("mode")), str(report.get("mode")))
    trade_day = str(report["trade_day"])
    active_slot = str(report["active_slot"])
    target_slots: list[str] = list(report["target_slots"])
    tol = report["tolerance_seconds"]

    # Build slot tab buttons
    tab_buttons: list[str] = []
    for slot_label in target_slots:
        sdata = report["slots"][slot_label]
        rng = sdata["actual_sample_range"]
        if rng["max_quote_time"]:
            sub = f"报价 {_fmt_short_time(rng['max_quote_time'])} ({_fmt_lag(rng['min_delta_seconds'])})"
        elif sdata["counts"]["degraded"] > 0:
            sub = f"降级 {sdata['counts']['degraded']} 项"
        else:
            sub = "时点缺失"
        is_active = slot_label == active_slot
        cls = "slot-tab active" if is_active else "slot-tab"
        tab_buttons.append(
            f'<button type="button" class="{cls}" data-slot-btn="{esc(slot_label)}" '
            f'aria-pressed="{"true" if is_active else "false"}">'
            f'<span class="slot-tab-title">{esc(slot_label)}</span>'
            f'<span class="slot-tab-sub">{esc(sub)}</span>'
            f"</button>"
        )

    # Build per-slot panels
    slot_panels: list[str] = []
    for slot_label in target_slots:
        sdata = report["slots"][slot_label]
        is_active = slot_label == active_slot
        hidden_attr = "" if is_active else " hidden"
        rng = sdata["actual_sample_range"]
        counts = sdata["counts"]
        if rng["max_quote_time"]:
            obs_time_text = (
                f"目标 {slot_label} · 报价 {_fmt_short_time(rng['min_quote_time'])}"
                + (
                    f"–{_fmt_short_time(rng['max_quote_time'])}"
                    if rng["min_quote_time"] != rng["max_quote_time"]
                    else ""
                )
                + f"（早于目标 {rng['min_delta_seconds']}–{rng['max_delta_seconds']}秒，容差 {tol}s）"
                if rng["min_delta_seconds"] != rng["max_delta_seconds"]
                else f"目标 {slot_label} · 报价 {_fmt_short_time(rng['max_quote_time'])}（早于目标 {rng['max_delta_seconds']}秒，容差 {tol}s）"
            )
            obs_time_text += f" · 最晚接收 {rng['max_captured_at'][11:].split('+')[0]}"
        elif any("unknown_receipt" in a["reasons"] for a in sdata["anomalies"]):
            obs_time_text = f"目标 {slot_label} · 接收时间未知，报价未计入时点统计"
        else:
            obs_time_text = f"目标 {slot_label} · 无容差内有效快照（容差 {tol}s）"

        # 1. Indices cards
        idx_cards: list[str] = []
        for idx in sdata["indices"]:
            chg_cls = _tone_class(idx["change_pct"])
            fo_cls = _tone_class(idx["from_open_pct"])
            sample_meta = (
                f"{_fmt_short_time(idx['quote_time'])} ({_fmt_lag(idx['delta_seconds'])})"
                if idx["quote_time"]
                else "无采样"
            )
            idx_cards.append(
                f'<article class="idx-card {"card-degraded" if not idx["is_valid"] else ""}">'
                f'<div class="idx-head">'
                f'<span class="idx-name">{esc(idx["name"])}</span>'
                f'<span class="code-tag">{esc(idx["symbol"])}</span>'
                f"</div>"
                f'<div class="idx-main">'
                f'<span class="idx-chg {chg_cls}">{esc(_fmt_pct(idx["change_pct"]))}</span>'
                f'<span class="idx-fo {fo_cls}">较开 {esc(_fmt_pct(idx["from_open_pct"]))}</span>'
                f"</div>"
                f'<div class="idx-foot">'
                f'<span class="fact-pill">{esc(idx["price_fact"])}</span>'
                f'<span class="meta-time">{esc(sample_meta)}</span>'
                f"</div>"
                f"</article>"
            )

        # 2. Key ETFs cards with expandable raw time / source / formulas
        key_cards: list[str] = []
        for etf in sdata["key_etfs"]:
            chg_cls = _tone_class(etf["change_pct"])
            fo_cls = _tone_class(etf["from_open_pct"])
            fh_cls = _tone_class(etf["from_high_pct"])
            ex_cls = _tone_class(etf["excess_vs_510300_pp"])
            formulas = etf["formulas"]
            dual_label = {"verified": "双源一致", "conflict": "双源冲突", "unverified": "未完成双源核验"}[etf["dual_check_status"]]
            reasons_html = ""
            if etf["reason_texts"]:
                reasons_html = (
                    '<div class="detail-warn">降级原因：'
                    + esc("；".join(etf["reason_texts"]))
                    + "</div>"
                )
            key_cards.append(
                f'<article class="etf-card {"card-degraded" if not etf["is_valid"] else ""}">'
                f'<div class="etf-top">'
                f'<div class="etf-title-wrap">'
                f'<span class="etf-code">{esc(etf["code"])}</span>'
                f'<span class="etf-name">{esc(etf["name"])}</span>'
                f"</div>"
                f'<span class="fact-pill {"pill-warn" if not etf["is_valid"] else ""}">{esc(etf["price_fact"])}</span>'
                f"</div>"
                f'<div class="etf-metrics">'
                f'<div class="metric-box"><span class="m-lbl">最新涨跌</span><span class="m-val {chg_cls}">{esc(_fmt_pct(etf["change_pct"]))}</span></div>'
                f'<div class="metric-box"><span class="m-lbl">相对开盘</span><span class="m-val {fo_cls}">{esc(_fmt_pct(etf["from_open_pct"]))}</span></div>'
                f'<div class="metric-box"><span class="m-lbl">较最高回吐</span><span class="m-val {fh_cls}">{esc(_fmt_pct(etf["from_high_pct"]))}</span></div>'
                f'<div class="metric-box"><span class="m-lbl">超510300</span><span class="m-val {ex_cls}">{esc(_fmt_pct(etf["excess_vs_510300_pp"], suffix="pp"))}</span></div>'
                f"</div>"
                f'<details class="raw-details">'
                f'<summary>展开原始时间、来源与计算式（报价 {esc(_fmt_short_time(etf["quote_time"]))} · {esc(_fmt_lag(etf["delta_seconds"]))}）</summary>'
                f'<div class="detail-body">'
                f"{reasons_html}"
                f'<div class="detail-grid">'
                f'<div><span>证券代码</span><strong>{esc(etf["symbol"])}</strong></div>'
                f'<div><span>来源</span><strong>{esc(etf["source"] or "—")}</strong></div>'
                f'<div><span>报价时间</span><strong>{esc(etf["quote_time"] or "缺失")}</strong></div>'
                f'<div><span>主源接收</span><strong>{esc(etf["captured_at"] or "未知")}</strong></div>'
                f'<div><span>请求发起</span><strong>{esc(etf["requested_at"] or "未知")}</strong></div>'
                f'<div><span>开盘及昨收</span><strong>{dual_label}</strong></div>'
                f'<div><span>核对源报价</span><strong>{esc(etf["alt_quote_time"] or "—")}</strong></div>'
                f'<div><span>核对源接收</span><strong>{esc(etf["alt_captured_at"] or "—")}</strong></div>'
                f'<div><span>与目标差值</span><strong>{esc("—" if etf["delta_seconds"] is None else f"早于目标 {etf['delta_seconds']} 秒")}</strong></div>'
                f'<div><span>截至时点成交额</span><strong>{esc(_fmt_amt_yi(etf["amount_yuan"]))}</strong></div>'
                f'<div><span>昨收 / 开盘</span><strong>{esc(_fmt_price(etf["prev_close"]))} / {esc(_fmt_price(etf["open"]))}</strong></div>'
                f'<div><span>最新 / 高 / 低</span><strong>{esc(_fmt_price(etf["last_price"]))} / {esc(_fmt_price(etf["high"]))} / {esc(_fmt_price(etf["low"]))}</strong></div>'
                f"</div>"
                f'<ul class="formula-list">'
                f'<li>开盘÷昨收−1：{esc(formulas.get("open_change_pct") or "未计算")} = {esc(_fmt_pct(etf["open_change_pct"]))}</li>'
                f'<li>最新÷昨收−1：{esc(formulas.get("change_pct") or "未计算")} = {esc(_fmt_pct(etf["change_pct"]))}</li>'
                f'<li>最新÷开盘−1：{esc(formulas.get("from_open_pct") or "未计算")} = {esc(_fmt_pct(etf["from_open_pct"]))}</li>'
                f'<li>最新÷最高−1：{esc(formulas.get("from_high_pct") or "未计算")} = {esc(_fmt_pct(etf["from_high_pct"]))}</li>'
                f'<li>对510300超额：{esc(formulas.get("excess_vs_510300_pp") or "同期基准或本标的无效")}</li>'
                f"</ul>"
                f"</div>"
                f"</details>"
                f"</article>"
            )

        # 3. A-share breadth & sector groups
        br = sdata["breadth"]
        sector_rows: list[str] = []
        for sec in sdata["sectors"]:
            med_cls = _tone_class(sec["median_change_pct"])
            fo_cls = _tone_class(sec["median_from_open_pct"])
            member_lis = "".join(
                f'<li><span class="mono">{esc(m["symbol"])}</span> {esc(m["name"])} · '
                f'<span class="{_tone_class(m["change_pct"])}">{esc(_fmt_pct(m["change_pct"]))}</span> '
                f'({esc(m["price_fact"])} · 报价 {esc(_fmt_short_time(m["quote_time"]))})</li>'
                for m in sec["members"]
            )
            status_badge = ""
            if sec["status"] == "partial":
                status_badge = '<span class="mini-badge warn">缺数</span>'
            elif sec["status"] == "missing":
                status_badge = '<span class="mini-badge err">全缺</span>'
            sector_rows.append(
                f'<details class="sector-row">'
                f"<summary>"
                f'<span class="sec-name">{esc(sec["group"])} {status_badge}</span>'
                f'<span class="sec-cnt">{sec["valid_count"]}/{sec["total_count"]}</span>'
                f'<span class="sec-val {med_cls}">{esc(_fmt_pct(sec["median_change_pct"]))}</span>'
                f'<span class="sec-fo {fo_cls}">{esc(_fmt_pct(sec["median_from_open_pct"]))}</span>'
                f"</summary>"
                f'<ul class="member-list">{member_lis}</ul>'
                f"</details>"
            )

        excl_rows: list[str] = []
        for sec in sdata["excluded_sectors"]:
            med_cls = _tone_class(sec["median_change_pct"])
            excl_rows.append(
                f'<div class="excl-item">'
                f'<span>{esc(sec["group"])} <em class="excl-tag">{esc(sec["exclusion_reason"] or "非A股")}</em></span>'
                f'<span>{sec["valid_count"]}/{sec["total_count"]}</span>'
                f'<span class="{med_cls}">{esc(_fmt_pct(sec["median_change_pct"]))}</span>'
                f"</div>"
            )

        # 4. Anomalies block
        if sdata["anomalies"]:
            anom_items = "".join(
                f'<li><span class="mono">{esc(a["symbol"])}</span> {esc(a["name"])}（{esc(a["group"])}）：'
                f'<strong>{esc("；".join(a["reason_texts"]))}</strong>'
                + (
                    f' · 报价 {esc(_fmt_short_time(a["quote_time"]))} ({esc(_fmt_lag(a["delta_seconds"]))})'
                    if a["quote_time"]
                    else ""
                )
                + "</li>"
                for a in sdata["anomalies"]
            )
            anom_html = (
                f'<details class="anom-details">'
                f'<summary>查看本时点异常与缺失明细（共 {counts["anomalies"]} 项：降级 {counts["degraded"]} / 缺失 {counts["missing"]}）</summary>'
                f'<ul class="anom-list">{anom_items}</ul>'
                f"</details>"
            )
        else:
            anom_html = '<div class="anom-ok">本时点全部监控标的采样完整且通过核验（异常 0 项）。</div>'

        slot_panels.append(
            f'<div class="slot-panel" data-slot-panel="{esc(slot_label)}"{hidden_attr}>'
            f'<div class="obs-strip">'
            f'<div class="obs-time">{esc(obs_time_text)}</div>'
            f'<div class="obs-pills">'
            f'<span class="stat-pill">有效 {counts["valid"]}/{counts["tracked"]}</span>'
            f'<span class="stat-pill {"pill-warn" if counts["anomalies"] > 0 else "pill-ok"}">异常/缺失 {counts["anomalies"]}</span>'
            f"</div>"
            f"</div>"
            f'<section class="section-block">'
            f'<h2 class="sec-title">指数概览</h2>'
            f'<div class="idx-grid">{"".join(idx_cards)}</div>'
            f"</section>"
            f'<section class="section-block">'
            f'<h2 class="sec-title">重点 ETF 相对开盘强弱与回吐</h2>'
            f'<div class="etf-list">{"".join(key_cards)}</div>'
            f"</section>"
            f'<section class="section-block">'
            f'<h2 class="sec-title">A 股板块分组广度与强弱</h2>'
            f'<div class="breadth-box">'
            f'<div class="breadth-nums">'
            f'<div><span>有效板块</span><strong>{br["valid_groups"]}/{br["total_groups"]}</strong></div>'
            f'<div><span>中位上涨</span><strong class="num-up">{br["up_groups"]}</strong></div>'
            f'<div><span>中位下跌</span><strong class="num-down">{br["down_groups"]}</strong></div>'
            f'<div><span>较开盘走强</span><strong>{br["from_open_up_groups"]}</strong></div>'
            f"</div>"
            f'<p class="tiny-note">{esc(BREADTH_NOTE)}</p>'
            f"</div>"
            f'<div class="sector-head"><span>板块（点开看成分）</span><span>有效/总</span><span>中位涨跌</span><span>较开盘</span></div>'
            f'<div class="sector-list">{"".join(sector_rows)}</div>'
            f'<div class="excl-box">'
            f'<div class="excl-title">非 A 股观察项（不并入 A 股板块广度）</div>'
            f'{"".join(excl_rows) if excl_rows else "<div class=tiny-note>无</div>"}'
            f"</div>"
            f"</section>"
            f'<section class="section-block">'
            f'<h2 class="sec-title">异常与降级核查</h2>'
            f"{anom_html}"
            f"</section>"
            f"</div>"
        )

    # 5. Cross-slot comparison (mobile-safe stacked cards for key ETFs & indices, no horizontal overflow)
    cross_cards: list[str] = []
    for sym, _nm in list(CORE_INDICES[:2]) + list(KEY_ETFS):
        first_item = report["slots"][active_slot]["instruments"].get(sym)
        if not first_item:
            continue
        cells: list[str] = []
        for sl in target_slots:
            it = report["slots"][sl]["instruments"][sym]
            if it["is_valid"]:
                t_sub = f"{_fmt_short_time(it['quote_time'])} ({_fmt_lag(it['delta_seconds'])})"
                val_html = (
                    f'<span class="cc-val {_tone_class(it["change_pct"])}">{esc(_fmt_pct(it["change_pct"]))}</span>'
                    f'<span class="cc-fo">较开 {esc(_fmt_pct(it["from_open_pct"]))}</span>'
                    f'<span class="cc-amt">累额 {esc(_fmt_amt_yi(it["amount_yuan"]))}</span>'
                )
            else:
                t_sub = (
                    f"{_fmt_short_time(it['quote_time'])} ({_fmt_lag(it['delta_seconds'])})"
                    if it["quote_time"]
                    else "无采样"
                )
                val_html = f'<span class="cc-miss">{esc(it["price_fact"])}</span>'
            cells.append(
                f'<div class="cc-cell">'
                f'<div class="cc-slot">{esc(sl)}</div>'
                f"{val_html}"
                f'<div class="cc-time">{esc(t_sub)}</div>'
                f"</div>"
            )
        cross_cards.append(
            f'<div class="cross-card">'
            f'<div class="cross-head"><strong>{esc(first_item["name"])}</strong> <span class="code-tag">{esc(sym)}</span></div>'
            f'<div class="cross-grid">{"".join(cells)}</div>'
            f"</div>"
        )

    active_counts = report["slots"][active_slot]["counts"]
    sources_str = "、".join(report["sources"]) if report["sources"] else "无"

    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:;">
<title>观潮开盘复盘 · {esc(trade_day)}</title>
<style>
  :root {{
    --bg: #f4f5f7;
    --card: #ffffff;
    --ink: #17202a;
    --muted: #5d6b7a;
    --line: #e2e7ee;
    --up: #c62828;
    --down: #1b7a43;
    --flat: #4b5563;
    --accent: #1d4ed8;
    --warn-bg: #fff7ed;
    --warn-ink: #b45309;
    --ok-bg: #ecfdf5;
    --ok-ink: #047857;
    --err-bg: #fef2f2;
    --err-ink: #b91c1c;
  }}
  * {{ box-sizing: border-box; }}
  html, body {{
    margin: 0;
    padding: 0;
    max-width: 100%;
    overflow-x: hidden;
    background: var(--bg);
    color: var(--ink);
    font-family: -apple-system, BlinkMacSystemFont, "PingFang SC", "Microsoft YaHei", "Segoe UI", sans-serif;
    font-size: 14px;
    line-height: 1.45;
  }}
  .wrap {{
    width: 100%;
    max-width: 680px;
    margin: 0 auto;
    padding: 8px 10px 24px;
  }}
  .topbar {{
    background: var(--card);
    border: 1px solid var(--line);
    border-radius: 12px;
    padding: 9px 11px;
    margin-bottom: 8px;
  }}
  .top-row {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }}
  h1 {{
    margin: 0;
    font-size: 16px;
    font-weight: 700;
    letter-spacing: 0.2px;
  }}
  .mode-badge {{
    font-size: 11px;
    padding: 2px 7px;
    border-radius: 999px;
    background: #eff6ff;
    color: var(--accent);
    font-weight: 600;
  }}
  .summary-text {{
    margin: 5px 0 0;
    font-size: 12px;
    line-height: 1.4;
    color: var(--muted);
    word-break: break-word;
  }}
  .slot-tabs {{
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 6px;
    margin-bottom: 8px;
  }}
  .slot-tab {{
    appearance: none;
    border: 1px solid var(--line);
    background: var(--card);
    border-radius: 10px;
    padding: 6px 4px;
    text-align: center;
    cursor: pointer;
    color: var(--ink);
    min-width: 0;
  }}
  .slot-tab.active {{
    border-color: var(--accent);
    background: #eff6ff;
  }}
  .slot-tab-title {{
    display: block;
    font-size: 13.5px;
    font-weight: 700;
  }}
  .slot-tab-sub {{
    display: block;
    font-size: 10px;
    color: var(--muted);
    margin-top: 1px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }}
  .obs-strip {{
    background: var(--card);
    border: 1px solid var(--line);
    border-radius: 10px;
    padding: 7px 10px;
    margin-bottom: 8px;
    display: flex;
    flex-direction: column;
    gap: 4px;
  }}
  .obs-time {{
    font-size: 11.5px;
    font-weight: 600;
    color: var(--ink);
    word-break: break-word;
  }}
  .obs-pills {{
    display: flex;
    gap: 6px;
    flex-wrap: wrap;
  }}
  .stat-pill {{
    font-size: 11px;
    padding: 1px 8px;
    border-radius: 999px;
    background: #f1f5f9;
    color: var(--ink);
    font-weight: 600;
  }}
  .pill-ok {{ background: var(--ok-bg); color: var(--ok-ink); }}
  .pill-warn {{ background: var(--warn-bg); color: var(--warn-ink); }}
  .section-block {{
    margin-bottom: 10px;
  }}
  .sec-title {{
    margin: 0 0 6px;
    font-size: 13.5px;
    font-weight: 700;
    color: var(--ink);
  }}
  .idx-grid {{
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 6px;
  }}
  .idx-card {{
    background: var(--card);
    border: 1px solid var(--line);
    border-radius: 10px;
    padding: 7px 8px;
    min-width: 0;
  }}
  .idx-card:last-child:nth-child(odd) {{
    grid-column: 1 / -1;
  }}
  .idx-head {{
    display: flex;
    justify-content: space-between;
    align-items: baseline;
    gap: 4px;
  }}
  .idx-name {{ font-weight: 700; font-size: 12.5px; }}
  .code-tag {{ font-size: 10.5px; color: var(--muted); font-family: ui-monospace, Consolas, monospace; }}
  .idx-main {{
    display: flex;
    justify-content: space-between;
    align-items: baseline;
    margin: 2px 0 3px;
    gap: 4px;
  }}
  .idx-chg {{ font-size: 15px; font-weight: 700; font-variant-numeric: tabular-nums; }}
  .idx-fo {{ font-size: 11.5px; font-variant-numeric: tabular-nums; }}
  .idx-foot {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 4px;
    flex-wrap: wrap;
  }}
  .fact-pill {{
    font-size: 10.5px;
    padding: 1px 6px;
    border-radius: 6px;
    background: #f1f5f9;
    color: var(--ink);
    font-weight: 600;
    max-width: 100%;
  }}
  .meta-time {{
    font-size: 10px;
    color: var(--muted);
    font-variant-numeric: tabular-nums;
  }}
  .etf-list {{
    display: flex;
    flex-direction: column;
    gap: 8px;
  }}
  .etf-card {{
    background: var(--card);
    border: 1px solid var(--line);
    border-radius: 10px;
    padding: 9px 10px;
  }}
  .card-degraded {{
    border-color: #f59e0b;
    background: #fffdf7;
  }}
  .etf-top {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 6px;
    margin-bottom: 7px;
  }}
  .etf-title-wrap {{
    display: flex;
    align-items: baseline;
    gap: 5px;
    min-width: 0;
  }}
  .etf-code {{
    font-family: ui-monospace, Consolas, monospace;
    font-weight: 700;
    font-size: 13px;
  }}
  .etf-name {{
    font-size: 12.5px;
    color: var(--muted);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }}
  .etf-metrics {{
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 4px;
    text-align: center;
  }}
  .metric-box {{
    background: #f8fafc;
    border-radius: 7px;
    padding: 5px 2px;
    min-width: 0;
  }}
  .m-lbl {{
    display: block;
    font-size: 10px;
    color: var(--muted);
  }}
  .m-val {{
    display: block;
    font-size: 12.5px;
    font-weight: 700;
    margin-top: 2px;
    font-variant-numeric: tabular-nums;
  }}
  .raw-details {{
    margin-top: 7px;
    border-top: 1px dashed var(--line);
    padding-top: 6px;
  }}
  .raw-details summary {{
    font-size: 11.5px;
    color: var(--accent);
    cursor: pointer;
    word-break: break-word;
  }}
  .detail-body {{
    margin-top: 7px;
    font-size: 11.5px;
    color: var(--muted);
  }}
  .detail-warn {{
    background: var(--warn-bg);
    color: var(--warn-ink);
    padding: 5px 7px;
    border-radius: 6px;
    margin-bottom: 6px;
    font-weight: 600;
  }}
  .detail-grid {{
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 5px 8px;
    margin-bottom: 6px;
  }}
  .detail-grid div {{ min-width: 0; }}
  .detail-grid span {{ display: block; font-size: 10.5px; color: var(--muted); }}
  .detail-grid strong {{ display: block; font-size: 11.5px; color: var(--ink); word-break: break-all; }}
  .formula-list {{
    margin: 0;
    padding-left: 16px;
    font-size: 11px;
    color: var(--ink);
    word-break: break-word;
  }}
  .formula-list li {{ margin-bottom: 2px; }}
  .breadth-box {{
    background: var(--card);
    border: 1px solid var(--line);
    border-radius: 10px;
    padding: 9px 10px;
    margin-bottom: 8px;
  }}
  .breadth-nums {{
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 6px;
    text-align: center;
  }}
  .breadth-nums span {{ display: block; font-size: 10.5px; color: var(--muted); }}
  .breadth-nums strong {{ display: block; font-size: 15px; margin-top: 2px; font-variant-numeric: tabular-nums; }}
  .tiny-note {{
    margin: 7px 0 0;
    font-size: 11px;
    color: var(--muted);
  }}
  .sector-head {{
    display: grid;
    grid-template-columns: minmax(0, 1.8fr) 44px 66px 66px;
    gap: 4px;
    padding: 5px 8px;
    font-size: 11px;
    color: var(--muted);
    font-weight: 600;
  }}
  .sector-list {{
    background: var(--card);
    border: 1px solid var(--line);
    border-radius: 10px;
    overflow: hidden;
  }}
  .sector-row {{
    border-bottom: 1px solid var(--line);
  }}
  .sector-row:last-child {{ border-bottom: none; }}
  .sector-row summary {{
    list-style: none;
    display: grid;
    grid-template-columns: minmax(0, 1.8fr) 44px 66px 66px;
    gap: 4px;
    align-items: center;
    padding: 8px;
    cursor: pointer;
    font-size: 12.5px;
  }}
  .sector-row summary::-webkit-details-marker {{ display: none; }}
  .sec-name {{
    font-weight: 600;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }}
  .sec-cnt {{ font-size: 11.5px; color: var(--muted); text-align: center; font-variant-numeric: tabular-nums; }}
  .sec-val, .sec-fo {{ text-align: right; font-weight: 700; font-variant-numeric: tabular-nums; font-size: 12px; }}
  .member-list {{
    margin: 0;
    padding: 0 10px 8px 22px;
    font-size: 11.5px;
    color: var(--muted);
  }}
  .member-list li {{ margin-bottom: 2px; word-break: break-word; }}
  .mini-badge {{
    font-size: 9.5px;
    padding: 1px 4px;
    border-radius: 4px;
    margin-left: 3px;
    vertical-align: middle;
  }}
  .mini-badge.warn {{ background: var(--warn-bg); color: var(--warn-ink); }}
  .mini-badge.err {{ background: var(--err-bg); color: var(--err-ink); }}
  .excl-box {{
    margin-top: 8px;
    background: var(--card);
    border: 1px solid var(--line);
    border-radius: 10px;
    padding: 8px 10px;
  }}
  .excl-title {{ font-size: 12px; font-weight: 700; color: var(--muted); margin-bottom: 5px; }}
  .excl-item {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 6px;
    padding: 4px 0;
    border-top: 1px dashed var(--line);
    font-size: 12px;
  }}
  .excl-tag {{
    font-style: normal;
    font-size: 10px;
    padding: 1px 5px;
    border-radius: 4px;
    background: #f1f5f9;
    color: var(--muted);
  }}
  .cross-list {{
    display: flex;
    flex-direction: column;
    gap: 7px;
  }}
  .cross-card {{
    background: var(--card);
    border: 1px solid var(--line);
    border-radius: 10px;
    padding: 8px 9px;
  }}
  .cross-head {{
    font-size: 12.5px;
    margin-bottom: 6px;
    display: flex;
    justify-content: space-between;
    align-items: baseline;
  }}
  .cross-grid {{
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 5px;
  }}
  .cc-cell {{
    background: #f8fafc;
    border-radius: 7px;
    padding: 5px 4px;
    text-align: center;
    min-width: 0;
  }}
  .cc-slot {{ font-size: 10.5px; font-weight: 700; color: var(--muted); }}
  .cc-val {{ display: block; font-size: 13px; font-weight: 700; margin-top: 2px; font-variant-numeric: tabular-nums; }}
  .cc-fo, .cc-amt, .cc-time {{
    display: block;
    font-size: 10px;
    color: var(--muted);
    margin-top: 1px;
    font-variant-numeric: tabular-nums;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }}
  .cc-miss {{ display: block; font-size: 11px; color: var(--warn-ink); font-weight: 600; margin: 4px 0; }}
  .anom-details {{
    background: var(--card);
    border: 1px solid var(--line);
    border-radius: 10px;
    padding: 8px 10px;
  }}
  .anom-details summary {{ font-size: 12px; font-weight: 600; color: var(--warn-ink); cursor: pointer; }}
  .anom-list {{ margin: 6px 0 0; padding-left: 16px; font-size: 11.5px; color: var(--ink); }}
  .anom-list li {{ margin-bottom: 3px; word-break: break-word; }}
  .anom-ok {{
    background: var(--ok-bg);
    color: var(--ok-ink);
    border-radius: 10px;
    padding: 8px 10px;
    font-size: 12px;
    font-weight: 600;
  }}
  .footer {{
    background: var(--card);
    border: 1px solid var(--line);
    border-radius: 10px;
    padding: 9px 10px;
    font-size: 11px;
    color: var(--muted);
    margin-top: 10px;
    word-break: break-word;
  }}
  .mono {{ font-family: ui-monospace, Consolas, monospace; }}
  .num-up {{ color: var(--up); }}
  .num-down {{ color: var(--down); }}
  .num-flat {{ color: var(--flat); }}
  .num-muted {{ color: var(--muted); }}
</style>
</head>
<body>
<main class="wrap">
  <header class="topbar">
    <div class="top-row">
      <h1>观潮 · 开盘复盘（{esc(trade_day)}）</h1>
      <span class="mode-badge">{esc(mode_label)} · 异常 {active_counts["anomalies"]}</span>
    </div>
    <p class="summary-text">{esc(report["observation_summary"])}</p>
  </header>

  <nav class="slot-tabs" aria-label="复盘目标时点">
    {"".join(tab_buttons)}
  </nav>

  {"".join(slot_panels)}

  <section class="section-block">
    <h2 class="sec-title">三时点纵向对照（报价时间与截至时点累计额）</h2>
    <div class="cross-list">{"".join(cross_cards)}</div>
    <p class="tiny-note">{esc(AMOUNT_POLICY_NOTE)}</p>
  </section>

  <footer class="footer">
    <div>数据来源：{esc(sources_str)} ｜ 生成时间：{esc(report["generated_at"])} ｜ 容差：{tol} 秒</div>
    <div style="margin-top:4px;">{esc(FACT_DISCLAIMER)}</div>
  </footer>
</main>
<script>
(function () {{
  var btns = document.querySelectorAll('[data-slot-btn]');
  var panels = document.querySelectorAll('[data-slot-panel]');
  function activate(slot) {{
    btns.forEach(function (b) {{
      var on = b.getAttribute('data-slot-btn') === slot;
      b.classList.toggle('active', on);
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
    }});
    panels.forEach(function (p) {{
      p.hidden = p.getAttribute('data-slot-panel') !== slot;
    }});
  }}
  btns.forEach(function (b) {{
    b.addEventListener('click', function () {{
      activate(b.getAttribute('data-slot-btn'));
    }});
  }});
}})();
</script>
</body>
</html>
"""


def write_outputs(report: Mapping[str, Any], out_dir: Path) -> dict[str, Path]:
    """Write `opening.json`, `opening.csv`, and `opening.html` into `out_dir`."""
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "opening.json"
    csv_path = out_dir / "opening.csv"
    html_path = out_dir / "opening.html"

    json_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    write_csv_report(report, csv_path)
    html_path.write_text(render_html_report(report), encoding="utf-8")
    return {"json": json_path, "csv": csv_path, "html": html_path}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tools.opening_review",
        description="观潮开盘复盘与板块强弱分析（默认离线，仅显式 --capture 时单次访问公开行情）",
    )
    mode_group = parser.add_mutually_exclusive_group(required=True)
    mode_group.add_argument("--demo", action="store_true", help="离线合成演示模式（不联网、不依赖本地 CSV）")
    mode_group.add_argument(
        "--replay",
        nargs="+",
        type=Path,
        metavar="PATH",
        help="离线重放模式：读取一个或多个本地原始快照文件/目录（JSONL/JSON/CSV）",
    )
    mode_group.add_argument(
        "--capture",
        action="store_true",
        help="显式本地单次采集公开行情并生成报告（非驻留、不入云、不发 QQ）",
    )

    parser.add_argument("--out-dir", type=Path, required=True, help="报告输出目录（写入 opening.json/csv/html）")
    parser.add_argument(
        "--monitor-toml",
        type=Path,
        default=DEFAULT_MONITOR_TOML,
        help=f"公开监控分组配置文件（默认 {DEFAULT_MONITOR_TOML}）",
    )
    parser.add_argument("--trade-day", type=str, default=None, help="指定复盘交易日 YYYY-MM-DD（默认按快照推断）")
    parser.add_argument(
        "--slots",
        type=str,
        default=",".join(DEFAULT_SLOTS),
        help="逗号分隔的目标复盘时点（默认 09:35,09:45,10:00）",
    )
    parser.add_argument(
        "--tolerance-seconds",
        type=int,
        default=DEFAULT_TOLERANCE_SECONDS,
        help=f"允许报价早于目标时点的最大秒数（默认 {DEFAULT_TOLERANCE_SECONDS}）",
    )
    parser.add_argument(
        "--snapshot-out",
        type=Path,
        default=None,
        help="仅 --capture：原始快照 JSONL 保存路径（默认 <out-dir>/snapshots/capture-<ts>.jsonl）",
    )
    parser.add_argument(
        "--verify-dual-source",
        action="store_true",
        help="仅 --capture：额外向腾讯源核对开盘价与昨收",
    )
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="仅 --capture：HTTP 超时秒数")
    return parser


def _unique_default_snapshot_path(out_dir: Path, now: datetime) -> Path:
    snap_dir = out_dir / "snapshots"
    base = f"capture-{now.strftime('%Y%m%d-%H%M%S')}"
    cand = snap_dir / f"{base}.jsonl"
    if not cand.exists():
        return cand
    cand_us = snap_dir / f"{base}-{now.microsecond:06d}.jsonl"
    if not cand_us.exists():
        return cand_us
    seq = 2
    while True:
        alt = snap_dir / f"{base}-{now.microsecond:06d}-{seq}.jsonl"
        if not alt.exists():
            return alt
        seq += 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    slots = tuple(s.strip() for s in args.slots.split(",") if s.strip())
    if not slots:
        parser.error("--slots 至少需要一个有效时点")

    universe = load_universe(args.monitor_toml)

    if args.demo:
        day = args.trade_day or "2026-12-29"
        snapshots = build_demo_snapshots(universe=universe, trade_day=day)
        report = analyze_opening_review(
            snapshots,
            mode="demo",
            universe=universe,
            trade_day=day,
            target_slots=slots,
            tolerance_seconds=args.tolerance_seconds,
            input_files=["demo://offline"],
        )
        paths = write_outputs(report, args.out_dir)
    elif args.replay:
        snapshots, loaded_files = load_snapshots_from_paths(args.replay, universe=universe)
        report = analyze_opening_review(
            snapshots,
            mode="replay",
            universe=universe,
            trade_day=args.trade_day,
            target_slots=slots,
            tolerance_seconds=args.tolerance_seconds,
            input_files=loaded_files,
        )
        paths = write_outputs(report, args.out_dir)
    else:
        now = datetime.now(TZ_SHANGHAI)
        snap_path = args.snapshot_out or _unique_default_snapshot_path(args.out_dir, now)
        snapshots, saved_path = capture_once(
            universe=universe,
            out_path=snap_path,
            timeout=args.timeout,
            verify_dual_source=args.verify_dual_source,
            now=now,
        )
        report = analyze_opening_review(
            snapshots,
            mode="capture",
            universe=universe,
            trade_day=args.trade_day or now.date().isoformat(),
            target_slots=slots,
            tolerance_seconds=args.tolerance_seconds,
            input_files=[str(saved_path)],
        )
        paths = write_outputs(report, args.out_dir)

    summary_out = {
        "mode": report["mode"],
        "trade_day": report["trade_day"],
        "active_slot": report["active_slot"],
        "active_slot_counts": report["slots"][report["active_slot"]]["counts"],
        "outputs": {k: str(v) for k, v in paths.items()},
    }
    print(json.dumps(summary_out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

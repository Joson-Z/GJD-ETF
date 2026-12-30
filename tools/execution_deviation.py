"""Offline manual execution deviation tracker comparing paper-forward orders against real fills.

Designed for pre-live / tiny live-trial execution quality auditing (P0-03 hardened):
- Default ledger: git-ignored `data/execution_deviation.sqlite` (also supports append-only `.jsonl`).
- Strictly sanitized: never stores or echoes brokerage account IDs, total wealth, or credentials.
- Top-level metadata inheritance (`strategy_id`, `rule_version`, `batch_id`) when importing
  `plans-and-fills.json` or `replay*.json` (zero `UNKNOWN` strategy IDs).
- Full per-order identity & correlation key (`batch_id`, `rule_version`, `origin_order_key`,
  `fill_seq`, `import_key`) so same-day/same-strategy/same-code/same-side multi-orders NEVER collide.
- Exact 1-to-1 per-order matching & idempotent re-import (0 duplicates, preserves manual records).
- Explicitly distinguishes 4 deviation states in reporting: `unrecorded` (未补录), `missed` (明确漏单),
  `skipped_by_user` (主动放弃), and `partial` (部分成交), with query filters applied consistently
  to BOTH matched records AND unrecorded reference orders.
- CLI subcommands: `record`, `import-paper`, `import-actuals`, `report`.
"""
from __future__ import annotations

import argparse
import csv
import dataclasses
import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import statistics
import sys
import tempfile
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Mapping, Sequence

from etf_monitor.calendar import official_days
from etf_monitor.core import SHANGHAI, local_now

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LEDGER_PATH = ROOT / "data/execution_deviation.sqlite"
DEFAULT_SLOT_CAPITAL = 10_000.0
TRADING_DAYS_PER_YEAR = 242.0
LOW_SAMPLE_TRADING_DAYS = 20

# Match frozen `tools/quant_engine.py` strict execution fees
DEFAULT_PAPER_COMMISSION_RATE = 0.0001
DEFAULT_PAPER_MIN_COMMISSION = 0.10
STOCK_SELL_STAMP_TAX_RATE = 0.0005
DEFAULT_WRONG_PRICE_BPS = 50.0
VALID_SOURCE_MODES = frozenset({"readonly_ledger", "demo_synthetic"})
ZERO_LIVE_FILLS_BANNER = "尚无实盘成交，待导入"

VALID_SIDES = frozenset({"buy", "sell"})
VALID_ACTUAL_STATUSES = frozenset({"filled", "partial", "missed", "chased", "skipped_by_user"})
EXECUTED_STATUSES = frozenset({"filled", "partial", "chased"})
NON_EXECUTED_STATUSES = frozenset({"missed", "skipped_by_user"})
VALID_PAPER_ACTIONS = frozenset(
    {
        "buy",
        "sell",
        "open_buy",
        "limit_buy",
        "open_sell",
        "limit_sell",
        "stop_sell",
        "close_sell",
        "add",
        "reduce",
        "hold",
        "hold_flat",
        "hold_position",
    }
)
VALID_MATCH_STATUSES = frozenset({"matched", "unrecorded", "unmatched_actual", "recorded_no_ref"})
VALID_ALERT_LEVELS = frozenset({"green", "yellow", "red"})
VALID_ANOMALY_CODES = frozenset(
    {"missed", "partial", "chased", "limit_breach", "wrong_price", "unrecorded", "unmatched_actual"}
)
VALID_ALERT_FLAG_CODES = frozenset(
    {
        "HIGH_MEDIAN_SLIPPAGE",
        "HIGH_MISSED_ORDER_RATE",
        "HIGH_WEIGHTED_SLIPPAGE",
        "HIGH_PARTIAL_FILL_RATIO",
        "HIGH_CHASED_ORDER_RATE",
        "HIGH_ANNUALIZED_DRAG",
    }
)

_ISO_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_WEEK_ID_RE = re.compile(r"^\d{4}-W\d{2}$")
_CODE_RE = re.compile(r"^\d{6}$")
_STRATEGY_ID_RE = re.compile(r"^[A-Z0-9][A-Z0-9_-]{1,31}$")
_LONG_DIGITS_RE = re.compile(r"\d{8,}")
_FORBIDDEN_STRATEGY_TOKENS = frozenset(
    {
        "ACCOUNT",
        "ACCT",
        "TOKEN",
        "SECRET",
        "PASSWORD",
        "PASSWD",
        "PWD",
        "APIKEY",
        "COOKIE",
        "CREDENTIAL",
        "OPENID",
        "UNIONID",
        "QQ",
        "UIN",
        "CARD",
        "CARDNO",
        "CLIENT",
        "HOLDER",
        "USER",
        "NAME",
        "REALNAME",
        "WEALTH",
        "BALANCE",
        "EQUITY",
        "ASSETS",
        "PERSONAL",
        "PRIVATE",
        "PHONE",
        "MOBILE",
        "IDCARD",
        "EMAIL",
        "BANK",
        "BROKER",
        "FUND",
        "UNKNOWN",
    }
)
_FORBIDDEN_STRATEGY_SUBSTRINGS = (
    "ACCOUNT",
    "TOKEN",
    "SECRET",
    "PASSW",
    "APIKEY",
    "COOKIE",
    "CREDENTIAL",
    "OPENID",
    "UNIONID",
    "CARDNO",
    "CLIENT",
    "HOLDER",
    "REALNAME",
    "USERNAME",
    "WEALTH",
    "BALANCE",
    "EQUITY",
    "PERSONAL",
    "PRIVATE",
    "BROKER",
)
_ALLOWED_BANNER_PATTERNS = (
    re.compile(r"^尚无实盘成交，待导入$"),
    re.compile(r"^已有实盘对账记录 \d+ 笔，但尚无已成交记录（预警级别：(GREEN|YELLOW|RED)）$"),
    re.compile(r"^已对账实盘记录 \d+ 笔，其中已成交 \d+ 笔（预警级别：(GREEN|YELLOW|RED)）$"),
    re.compile(r"^离线合成演练：尚无对账记录（非实盘）$"),
    re.compile(r"^离线合成演练：已有模拟记录 \d+ 笔，无成交记录（非实盘）$"),
    re.compile(r"^离线合成演练：已有模拟记录 \d+ 笔，模拟成交 \d+ 笔（非实盘，预警级别：(GREEN|YELLOW|RED)）$"),
)

_SQLITE_MAGIC = b"SQLite format 3\x00"
_SQLITE_SIDECAR_SUFFIXES = ("-wal", "-shm", "-journal")
_REPORT_FORBIDDEN_SUFFIXES = (".sqlite", ".sqlite3", ".db", ".wal", ".shm", ".journal")
_PROTECTED_REPO_DBS = (
    ROOT / "data/paper_forward.sqlite",
    ROOT / "data/history.sqlite",
    ROOT / "data/monitor.sqlite",
    ROOT / "data/research.sqlite",
    ROOT / "data/fund-review.sqlite",
    ROOT / "data/q007-receipts.sqlite",
)
_PROTECTED_REPO_DIRS = (
    ROOT / "data/personal",
)

_ORDER_KIND_TO_ACTION: dict[str, str] = {
    "open_normal": "open_buy",
    "open_strong": "open_buy",
    "open_buy": "open_buy",
    "dip_tier1": "limit_buy",
    "dip_tier2": "limit_buy",
    "limit_buy": "limit_buy",
    "exit": "open_sell",
    "open_sell": "open_sell",
    "limit_sell": "limit_sell",
    "stop_sell": "stop_sell",
}

_PATH_PATTERNS = (
    re.compile(r"[A-Za-z]:\\[^\s\"'<>|,;]+"),
    re.compile(r"/(?:home|var|etc|tmp|pf|usr|opt|root|Users|mnt|srv|data)/[^\s\"'<>|,;]+"),
)
_SENSITIVE_NOTE_PATTERNS = (
    (
        re.compile(
            r"(?i)[\"']?(token|access_token|secret|secret_key|password|passwd|apikey|api_key|"
            r"openid|unionid|qq_id|uin|account_id|account_no|fund_account|client_id|card_no)"
            r"[\"']?\s*[:=]\s*[\"']?[^\s\"',}]+[\"']?"
        ),
        r"\1=[REDACTED]",
    ),
    (
        re.compile(
            r"(?:资金账号|股东代码|证券账号|交易账户|账户号|银行卡号|账号|卡号)\s*[:：=#]?\s*[A-Za-z0-9_-]{4,}"
        ),
        "[ACCOUNT_REDACTED]",
    ),
    (
        re.compile(
            r"(?:户名|姓名|客户姓名|真实姓名|持有人)\s*[:：=]?\s*[\u4e00-\u9fffA-Za-z·]{2,16}"
        ),
        "[NAME_REDACTED]",
    ),
    (
        re.compile(
            r"(?:总资产|总资金|净资产|全账户|可用余额|账户余额|总市值|个人持仓|持仓金额|持仓市值)\s*[:：=]?\s*[¥￥]?[\d,.]+(?:\s*(?:万|亿|元|rmb|cny))?",
            re.IGNORECASE,
        ),
        "[WEALTH_REDACTED]",
    ),
    (re.compile(r"(?<!\d)\d{8,}(?!\d)"), "[ID_REDACTED]"),
    (re.compile(r"(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._+/=-]+"), "[REDACTED]"),
)

_FORBIDDEN_WEEKLY_KEYS = frozenset(
    {
        "account_id",
        "account_no",
        "fund_account",
        "client_id",
        "client_name",
        "holder_name",
        "real_name",
        "user_name",
        "broker_credential",
        "broker_token",
        "token",
        "access_token",
        "secret",
        "password",
        "cookie",
        "total_wealth",
        "total_assets",
        "total_equity",
        "holding_amount",
        "position_value",
        "market_value",
        "cash",
        "balance",
        "note",
        "limit_price",
        "paper_price",
        "paper_fill_price",
        "actual_price",
        "paper_shares",
        "actual_shares",
        "paper_fee",
        "actual_fee",
        "slot_capital_rmb",
        "executed_paper_notional_rmb",
        "executed_actual_notional_rmb",
        "slippage_drag_rmb",
        "excess_fee_rmb",
    }
)
_FORBIDDEN_WEEKLY_KEY_SUFFIXES = (
    "_rmb",
    "_yuan",
    "_cash",
    "_shares",
    "_price",
    "_fee",
    "_amount",
    "_value",
    "_notional",
)
_WEEKLY_LEAK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "credential_kv",
        re.compile(
            r"(?i)[\"']?(token|access_token|secret|secret_key|password|passwd|apikey|api_key|"
            r"openid|unionid|qq_id|uin|account_id|account_no|fund_account|client_id|card_no|cookie)"
            r"[\"']?\s*[:=]\s*[\"']?[^\s\"',}]+[\"']?"
        ),
    ),
    (
        "account_phrase",
        re.compile(r"(?:资金账号|股东代码|证券账号|交易账户|账户号|银行卡号|账号|卡号)\s*[:：=#]?\s*[A-Za-z0-9_-]{4,}"),
    ),
    (
        "person_name_phrase",
        re.compile(r"(?:户名|姓名|客户姓名|真实姓名|持有人)\s*[:：=]\s*[\u4e00-\u9fffA-Za-z·]{2,16}"),
    ),
    (
        "wealth_or_holding_phrase",
        re.compile(
            r"(?:总资产|总资金|净资产|全账户|可用余额|账户余额|总市值|个人持仓|持仓金额|持仓市值)\s*[:：=]?\s*[¥￥]?[\d,.]+(?:\s*(?:万|亿|元|rmb|cny))?",
            re.IGNORECASE,
        ),
    ),
    ("long_numeric_id", re.compile(r"(?<!\d)\d{8,}(?!\d)")),
    ("auth_header", re.compile(r"(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._+/=-]+")),
    ("win_path", re.compile(r"[A-Za-z]:\\[^\s\"'<>|,;]+")),
    ("unix_path", re.compile(r"/(?:home|var|etc|tmp|pf|usr|opt|root|Users|mnt|srv|data)/[^\s\"'<>|,;]+")),
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS paper_reference_orders (
    import_key TEXT PRIMARY KEY,
    trade_day TEXT NOT NULL,
    batch_id TEXT NOT NULL DEFAULT '',
    strategy_id TEXT NOT NULL,
    rule_version INTEGER,
    code TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
    paper_action TEXT NOT NULL,
    origin_order_key TEXT NOT NULL DEFAULT '',
    fill_seq INTEGER NOT NULL DEFAULT 0,
    paper_price REAL NOT NULL,
    paper_shares INTEGER NOT NULL,
    paper_fee REAL,
    limit_price REAL,
    source_kind TEXT NOT NULL,
    imported_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_paper_ref_lookup
    ON paper_reference_orders(trade_day, strategy_id, code, side, batch_id, fill_seq);

CREATE TABLE IF NOT EXISTS execution_records (
    record_id TEXT PRIMARY KEY,
    trade_day TEXT NOT NULL,
    batch_id TEXT NOT NULL DEFAULT '',
    strategy_id TEXT NOT NULL,
    rule_version INTEGER,
    code TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
    paper_action TEXT NOT NULL,
    origin_order_key TEXT NOT NULL DEFAULT '',
    fill_seq INTEGER,
    ref_import_key TEXT NOT NULL DEFAULT '',
    paper_price REAL NOT NULL,
    paper_shares INTEGER NOT NULL,
    paper_fee REAL,
    limit_price REAL,
    actual_status TEXT NOT NULL CHECK (actual_status IN ('filled', 'partial', 'missed', 'chased', 'skipped_by_user')),
    actual_price REAL,
    actual_shares INTEGER NOT NULL,
    actual_fee REAL NOT NULL DEFAULT 0.0,
    note TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_exec_day_strategy
    ON execution_records(trade_day, strategy_id, code, batch_id);
"""


def _now_iso() -> str:
    return local_now().replace(tzinfo=SHANGHAI).isoformat(timespec="seconds")


def sanitize_note(raw: Any, *, max_len: int = 240) -> str:
    """Redact account IDs, total wealth phrases, secrets, and filesystem paths."""
    text = str(raw or "").strip()
    if not text:
        return ""
    line = " ".join(part.strip() for part in text.splitlines() if part.strip())
    for pat, repl in _SENSITIVE_NOTE_PATTERNS:
        line = pat.sub(repl, line)
    for pat in _PATH_PATTERNS:
        line = pat.sub("<path>", line)
    if len(line) > max_len:
        line = line[: max_len - 1] + "…"
    return line


def _is_etf_code(code: str) -> bool:
    return code.startswith(("51", "56", "58", "15", "16", "50"))


def estimate_paper_fee(amount_yuan: float, side: str, code: str) -> float:
    """Match frozen paper-forward strict fee model (1bp commission, 0.10 RMB min; stock sell 5bp tax)."""
    if amount_yuan <= 0 or not math.isfinite(amount_yuan):
        return 0.0
    comm = max(DEFAULT_PAPER_MIN_COMMISSION, amount_yuan * DEFAULT_PAPER_COMMISSION_RATE)
    stamp = amount_yuan * STOCK_SELL_STAMP_TAX_RATE if (side == "sell" and not _is_etf_code(code)) else 0.0
    return round(comm + stamp, 4)


def _validate_iso_day(raw: Any) -> str:
    if not isinstance(raw, str):
        raise ValueError("trade_day 格式无效")
    text = raw.strip()
    if not _ISO_DAY_RE.fullmatch(text):
        raise ValueError("trade_day 格式无效")
    try:
        date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError("trade_day 格式无效") from exc
    return text


def _is_valid_iso_day(raw: Any) -> bool:
    try:
        _validate_iso_day(raw)
        return True
    except ValueError:
        return False


def _is_valid_code(raw: Any) -> bool:
    return isinstance(raw, str) and bool(_CODE_RE.fullmatch(raw.strip()))


def _validate_code(raw: Any) -> str:
    if not isinstance(raw, str):
        raise ValueError("code 不符合 6 位证券代码格式")
    text = raw.strip()
    if not _CODE_RE.fullmatch(text):
        raise ValueError("code 不符合 6 位证券代码格式")
    return text


def _is_valid_strategy_id(raw: Any) -> bool:
    if not isinstance(raw, str):
        return False
    text = raw.strip()
    if not _STRATEGY_ID_RE.fullmatch(text):
        return False
    if _LONG_DIGITS_RE.search(text):
        return False
    tokens = [tok for tok in re.split(r"[_-]+", text) if tok]
    if any(tok in _FORBIDDEN_STRATEGY_TOKENS for tok in tokens):
        return False
    if any(sub in text for sub in _FORBIDDEN_STRATEGY_SUBSTRINGS):
        return False
    return True


def _validate_strategy_id(raw: Any) -> str:
    if not _is_valid_strategy_id(raw):
        raise ValueError("strategy_id 不符合受控协议格式")
    return str(raw).strip()


def _validate_side(raw: Any) -> str:
    if not isinstance(raw, str):
        raise ValueError("side 不在允许的协议枚举内")
    text = raw.strip().lower()
    if text not in VALID_SIDES:
        raise ValueError("side 不在允许的协议枚举内")
    return text


def _validate_paper_action(raw: Any) -> str:
    if not isinstance(raw, str):
        raise ValueError("paper_action 不在允许的协议枚举内")
    text = raw.strip()
    if text not in VALID_PAPER_ACTIONS:
        raise ValueError("paper_action 不在允许的协议枚举内")
    return text


def _validate_actual_status(raw: Any) -> str:
    if not isinstance(raw, str):
        raise ValueError("actual_status 不在允许的协议枚举内")
    text = raw.strip().lower()
    if text not in VALID_ACTUAL_STATUSES:
        raise ValueError("actual_status 不在允许的协议枚举内")
    return text


def _validate_source_mode(raw: Any) -> str:
    if not isinstance(raw, str):
        raise ValueError("source_mode 不在允许的协议枚举内")
    text = raw.strip()
    if text not in VALID_SOURCE_MODES:
        raise ValueError("source_mode 不在允许的协议枚举内")
    return text


def _safe_error_message(exc: BaseException, *, fallback: str = "校验失败") -> str:
    """Return a strictly sanitized error string that never echoes raw input payloads or paths."""
    if isinstance(exc, json.JSONDecodeError):
        return "JSON 格式解析失败"
    if isinstance(exc, FileNotFoundError):
        return "指定的输入文件不存在"
    if isinstance(exc, sqlite3.Error):
        return "数据库访问失败"
    if isinstance(exc, OSError):
        return "文件读写失败"
    if isinstance(exc, (ValueError, RuntimeError)):
        msg = sanitize_note(str(exc), max_len=160)
        return msg or fallback
    return fallback


def _norm_path_key(path: Path) -> str:
    return os.path.normcase(os.path.abspath(str(path)))


def _canonical_path_keys(path: Path) -> set[str]:
    p = Path(path)
    keys = {_norm_path_key(p.resolve(strict=False))}
    try:
        lexical = p.parent.resolve(strict=False) / p.name
        keys.add(_norm_path_key(lexical))
    except OSError:
        keys.add(_norm_path_key(p))
    return keys


def _expand_sqlite_family(path: Path) -> list[Path]:
    """Return base path plus SQLite sidecar paths (-wal/-shm/-journal), handling sidecar inputs too."""
    p = Path(path)
    candidates: list[Path] = []
    for base in (p, p.resolve(strict=False)):
        s = str(base)
        low = s.lower()
        stripped = base
        for sfx in _SQLITE_SIDECAR_SUFFIXES:
            if low.endswith(sfx):
                stripped = Path(s[: -len(sfx)])
                break
        candidates.append(base)
        candidates.append(stripped)
        for sfx in _SQLITE_SIDECAR_SUFFIXES:
            candidates.append(Path(str(stripped) + sfx))
            candidates.append(Path(str(base) + sfx))
    return candidates


def _is_sqlite_file_or_path(path: Path) -> bool:
    for candidate in (Path(path), Path(path).resolve(strict=False)):
        low = str(candidate).lower()
        if any(low.endswith(sfx) for sfx in _SQLITE_SIDECAR_SUFFIXES):
            return True
        if candidate.suffix.lower() in _REPORT_FORBIDDEN_SUFFIXES:
            return True
        try:
            if candidate.is_file():
                with candidate.open("rb") as fh:
                    if fh.read(len(_SQLITE_MAGIC)) == _SQLITE_MAGIC:
                        return True
        except OSError:
            pass
    return False


def _paths_same_target(a: Path, b: Path) -> bool:
    if _canonical_path_keys(a) & _canonical_path_keys(b):
        return True
    try:
        if a.exists() and b.exists() and os.path.samefile(a, b):
            return True
    except OSError:
        pass
    return False


def _is_under_dir(path: Path, directory: Path) -> bool:
    dir_keys = _canonical_path_keys(directory)
    for k in _canonical_path_keys(path):
        for dk in dir_keys:
            if k == dk or k.startswith(dk.rstrip("\\/") + os.sep):
                return True
    return False


def _is_protected_repo_path(path: Path, *, allow_default_ledger: bool = False) -> bool:
    for pdir in _PROTECTED_REPO_DIRS:
        if _is_under_dir(path, pdir):
            return True
    protected_dbs: list[Path] = list(_PROTECTED_REPO_DBS)
    if not allow_default_ledger:
        protected_dbs.append(DEFAULT_LEDGER_PATH)
    for pdb in protected_dbs:
        for fam in _expand_sqlite_family(pdb):
            if _paths_same_target(path, fam):
                return True
    return False


def validate_output_paths(
    *,
    output_paths: Mapping[str, Path],
    input_paths: Sequence[Path | str] = (),
    allow_sqlite_output: bool = False,
    out_dir: Path | None = None,
) -> dict[str, Path]:
    """Validate all output paths before opening/writing any file (anti-overwrite & SQLite guard)."""
    if out_dir is not None:
        od = Path(out_dir)
        if _is_protected_repo_path(od, allow_default_ledger=allow_sqlite_output):
            raise ValueError("输出目录命中受保护路径，已拒绝写入")
        if od.exists() and not od.is_dir():
            raise ValueError("输出目录参数指向已存在的普通文件，已拒绝写入")

    protected_inputs: list[Path] = []
    protected_keys: set[str] = set()
    for raw_in in input_paths:
        if raw_in is None:
            continue
        p_in = Path(raw_in)
        for fam in _expand_sqlite_family(p_in):
            protected_inputs.append(fam)
            protected_keys.update(_canonical_path_keys(fam))

    resolved_outputs: dict[str, Path] = {}
    seen_outputs: list[tuple[str, Path]] = []
    for label, raw_out in output_paths.items():
        p_out = Path(raw_out)
        if (p_out.exists() and p_out.is_dir()) or (
            p_out.is_symlink() and p_out.resolve(strict=False).exists() and p_out.resolve(strict=False).is_dir()
        ):
            raise ValueError(f"输出目标 ({label}) 指向目录，已拒绝写入")
        if _is_protected_repo_path(p_out, allow_default_ledger=allow_sqlite_output):
            raise ValueError(f"输出目标 ({label}) 命中受保护路径，已拒绝写入")
        if not allow_sqlite_output and _is_sqlite_file_or_path(p_out):
            raise ValueError(f"输出目标 ({label}) 指向 SQLite 数据库或附属文件，已拒绝写入")

        out_keys = _canonical_path_keys(p_out)
        if out_keys & protected_keys:
            raise ValueError(f"输出目标 ({label}) 与输入文件或 SQLite 附属文件重合，已拒绝自覆盖")
        for p_in in protected_inputs:
            if _paths_same_target(p_out, p_in):
                raise ValueError(f"输出目标 ({label}) 与输入文件或 SQLite 附属文件重合，已拒绝自覆盖")

        for prev_label, prev_path in seen_outputs:
            if _paths_same_target(p_out, prev_path):
                raise ValueError(f"输出目标 ({label}) 与 ({prev_label}) 指向同一路径，已拒绝重名覆盖")

        seen_outputs.append((label, p_out))
        resolved_outputs[label] = p_out
    return resolved_outputs


_STRICT_INT_RE = re.compile(r"^[+-]?\d+$")
_MAX_SQLITE_INT = (1 << 63) - 1
_MIN_SQLITE_INT = -(1 << 63)


def _validate_positive_float(val: Any, field: str) -> float:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"{field} 必须为正数")
    if isinstance(val, str) and not val.strip():
        raise ValueError(f"{field} 必须为正数")
    try:
        num = float(val)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} 必须为正数") from exc
    if not math.isfinite(num) or num <= 0:
        raise ValueError(f"{field} 必须为正数")
    return num


def _validate_non_negative_float(val: Any, field: str) -> float:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"{field} 不能为负或非有限值")
    if isinstance(val, str) and not val.strip():
        raise ValueError(f"{field} 不能为负或非有限值")
    try:
        num = float(val)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} 不能为负或非有限值") from exc
    if not math.isfinite(num) or num < 0:
        raise ValueError(f"{field} 不能为负或非有限值")
    return num


def _parse_strict_int(
    val: Any,
    field: str = "整数",
    *,
    min_value: int | None = None,
    max_value: int = _MAX_SQLITE_INT,
) -> int:
    """Strictly parse an integer without silently truncating floats or accepting bools/sci-notation."""
    if isinstance(val, bool) or val is None:
        raise ValueError(f"{field} 必须为严格整数")
    if isinstance(val, int):
        num = val
    elif isinstance(val, str):
        text = val.strip()
        if not text or not _STRICT_INT_RE.fullmatch(text):
            raise ValueError(f"{field} 必须为严格整数")
        num = int(text)
    else:
        raise ValueError(f"{field} 必须为严格整数")
    if num < _MIN_SQLITE_INT or num > max_value:
        raise ValueError(f"{field} 超出允许范围")
    if min_value is not None and num < min_value:
        raise ValueError(f"{field} 不能小于 {min_value}")
    return num


def _optional_int(val: Any, field: str = "整数", *, min_value: int | None = None) -> int | None:
    if val is None:
        return None
    if isinstance(val, str) and not val.strip():
        return None
    return _parse_strict_int(val, field, min_value=min_value)


@dataclass(frozen=True)
class PaperReferenceOrder:
    import_key: str
    trade_day: str
    strategy_id: str
    code: str
    side: str
    paper_action: str
    paper_price: float
    paper_shares: int
    paper_fee: float | None = None
    source_kind: str = "manual"
    imported_at: str = ""
    batch_id: str = ""
    rule_version: int | None = None
    origin_order_key: str = ""
    fill_seq: int = 0
    limit_price: float | None = None

    @property
    def paper_fill_price(self) -> float:
        return self.paper_price

    def validated(self) -> "PaperReferenceOrder":
        td = _validate_iso_day(self.trade_day)
        sid = _validate_strategy_id(self.strategy_id)
        cd = _validate_code(self.code)
        sd = _validate_side(self.side)
        act = _validate_paper_action(self.paper_action)
        p_price = _validate_positive_float(self.paper_price, "paper_price")
        p_shares = _parse_strict_int(self.paper_shares, "paper_shares", min_value=1)
        p_fee = None if self.paper_fee is None else _validate_non_negative_float(self.paper_fee, "paper_fee")
        l_price = None if self.limit_price is None else _validate_positive_float(self.limit_price, "limit_price")
        rv = _optional_int(self.rule_version, "rule_version", min_value=0)
        fseq = _parse_strict_int(self.fill_seq, "fill_seq", min_value=0)
        return PaperReferenceOrder(
            import_key=str(self.import_key or "").strip(),
            trade_day=td,
            batch_id=str(self.batch_id or "").strip(),
            strategy_id=sid,
            rule_version=rv,
            code=cd,
            side=sd,
            paper_action=act,
            origin_order_key=str(self.origin_order_key or "").strip(),
            fill_seq=fseq,
            paper_price=round(p_price, 6),
            paper_shares=p_shares,
            paper_fee=round(p_fee, 4) if p_fee is not None else None,
            source_kind=str(self.source_kind or "").strip(),
            imported_at=str(self.imported_at or "").strip(),
            limit_price=round(l_price, 6) if l_price is not None else None,
        )

    def identity_tuple(self) -> tuple[str, str, str, int | None, str, str, str, int]:
        return (
            self.trade_day,
            self.batch_id,
            self.strategy_id,
            self.rule_version,
            self.code,
            self.side,
            self.origin_order_key,
            self.fill_seq,
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "PaperReferenceOrder":
        pp = raw.get("paper_price") if raw.get("paper_price") is not None else raw.get("paper_fill_price")
        lp = raw.get("limit_price")
        code_raw = raw.get("code") if raw.get("code") is not None else raw.get("symbol")
        return cls(
            import_key=str(raw["import_key"]),
            trade_day=str(raw["trade_day"]),
            batch_id=str(raw.get("batch_id") or ""),
            strategy_id=str(raw["strategy_id"]),
            rule_version=_optional_int(raw.get("rule_version"), "rule_version", min_value=0),
            code=str(code_raw or ""),
            side=str(raw["side"]),
            paper_action=str(raw["paper_action"]),
            origin_order_key=str(raw.get("origin_order_key") or ""),
            fill_seq=0 if raw.get("fill_seq") in (None, "") else _parse_strict_int(raw["fill_seq"], "fill_seq", min_value=0),
            paper_price=_validate_positive_float(pp, "paper_price"),
            paper_shares=_parse_strict_int(raw["paper_shares"], "paper_shares", min_value=1),
            paper_fee=None if raw.get("paper_fee") in (None, "") else _validate_non_negative_float(raw["paper_fee"], "paper_fee"),
            source_kind=str(raw.get("source_kind") or ""),
            imported_at=str(raw.get("imported_at") or ""),
            limit_price=None if lp in (None, "") else _validate_positive_float(lp, "limit_price"),
        ).validated()


@dataclass(frozen=True)
class ExecutionRecord:
    trade_day: str
    strategy_id: str
    code: str
    side: str
    paper_action: str
    paper_price: float
    paper_shares: int
    actual_status: str
    actual_price: float | None
    actual_shares: int
    actual_fee: float = 0.0
    note: str = ""
    paper_fee: float | None = None
    record_id: str = ""
    created_at: str = ""
    batch_id: str = ""
    rule_version: int | None = None
    origin_order_key: str = ""
    fill_seq: int | None = None
    ref_import_key: str = ""
    limit_price: float | None = None

    @property
    def paper_fill_price(self) -> float:
        return self.paper_price

    def normalized(self) -> "ExecutionRecord":
        td = _validate_iso_day(self.trade_day)
        sid = _validate_strategy_id(self.strategy_id)
        code = _validate_code(self.code)
        side = _validate_side(self.side)
        action = _validate_paper_action(self.paper_action)
        p_price = _validate_positive_float(self.paper_price, "paper_price")
        p_shares = _parse_strict_int(self.paper_shares, "paper_shares", min_value=1)
        status = _validate_actual_status(self.actual_status)
        a_shares = _parse_strict_int(self.actual_shares, "actual_shares", min_value=0)
        a_fee = _validate_non_negative_float(self.actual_fee, "actual_fee")
        p_fee = (
            _validate_non_negative_float(self.paper_fee, "paper_fee")
            if self.paper_fee is not None
            else None
        )
        l_price = (
            _validate_positive_float(self.limit_price, "limit_price")
            if self.limit_price is not None
            else None
        )
        rv = _optional_int(self.rule_version, "rule_version", min_value=0)
        fseq = _optional_int(self.fill_seq, "fill_seq", min_value=0)

        if status in EXECUTED_STATUSES:
            if self.actual_price is None:
                raise ValueError(f"状态 {status} 必须提供 actual_price")
            a_price: float | None = _validate_positive_float(self.actual_price, "actual_price")
            if a_shares <= 0:
                raise ValueError(f"状态 {status} 的 actual_shares 必须 > 0")
            if status == "partial" and a_shares >= p_shares:
                raise ValueError(
                    f"partial 状态要求 actual_shares ({a_shares}) < paper_shares ({p_shares})"
                )
        else:
            if a_shares != 0:
                raise ValueError(f"状态 {status} 的 actual_shares 必须为 0")
            if isinstance(self.actual_price, bool) or self.actual_price not in (None, 0, 0.0, ""):
                raise ValueError(f"状态 {status} 不应填写成交价 actual_price")
            if a_fee != 0.0:
                raise ValueError(f"状态 {status} 的 actual_fee 必须为 0")
            a_price = None

        bid = str(self.batch_id or "").strip()
        ook = str(self.origin_order_key or "").strip()
        rik = str(self.ref_import_key or "").strip()
        clean_note = sanitize_note(self.note)
        created = str(self.created_at or "").strip() or _now_iso()
        rid = str(self.record_id or "").strip()
        if not rid:
            lp_part = "" if l_price is None else f"|lp={l_price:.6f}"
            seed = (
                f"{td}|{bid}|{sid}|{rv}|{code}|{side}|{action}|{ook}|{fseq}|{rik}|"
                f"{p_price:.6f}|{p_shares}|{status}|{a_price}|{a_shares}|{a_fee:.4f}|{created}|{clean_note}{lp_part}"
            )
            rid = "ed-" + hashlib.sha256(seed.encode("utf-8")).hexdigest()[:16]
        return ExecutionRecord(
            trade_day=td,
            batch_id=bid,
            strategy_id=sid,
            rule_version=rv,
            code=code,
            side=side,
            paper_action=action,
            origin_order_key=ook,
            fill_seq=fseq,
            ref_import_key=rik,
            paper_price=round(p_price, 6),
            paper_shares=p_shares,
            actual_status=status,
            actual_price=round(a_price, 6) if a_price is not None else None,
            actual_shares=a_shares,
            actual_fee=round(a_fee, 4),
            note=clean_note,
            paper_fee=round(p_fee, 4) if p_fee is not None else None,
            record_id=rid,
            created_at=created,
            limit_price=round(l_price, 6) if l_price is not None else None,
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ExecutionRecord":
        ap = raw.get("actual_price")
        pf = raw.get("paper_fee")
        af = raw.get("actual_fee", 0.0)
        pp = raw.get("paper_price") if raw.get("paper_price") is not None else raw.get("paper_fill_price")
        lp = raw.get("limit_price")
        code_raw = raw.get("code") if raw.get("code") is not None else raw.get("symbol")
        return cls(
            trade_day=str(raw["trade_day"]),
            batch_id=str(raw.get("batch_id") or ""),
            strategy_id=str(raw["strategy_id"]),
            rule_version=_optional_int(raw.get("rule_version"), "rule_version", min_value=0),
            code=str(code_raw or ""),
            side=str(raw["side"]),
            paper_action=str(raw["paper_action"]),
            origin_order_key=str(raw.get("origin_order_key") or ""),
            fill_seq=_optional_int(raw.get("fill_seq"), "fill_seq", min_value=0),
            ref_import_key=str(raw.get("ref_import_key") or ""),
            paper_price=_validate_positive_float(pp, "paper_price"),
            paper_shares=_parse_strict_int(raw["paper_shares"], "paper_shares", min_value=1),
            actual_status=str(raw["actual_status"]),
            actual_price=None if ap in (None, "") else (ap if isinstance(ap, bool) or ap in (0, 0.0) else _validate_positive_float(ap, "actual_price")),
            actual_shares=_parse_strict_int(raw.get("actual_shares", 0), "actual_shares", min_value=0),
            actual_fee=0.0 if af in (None, "") else _validate_non_negative_float(af, "actual_fee"),
            note=str(raw.get("note", "")),
            paper_fee=None if pf in (None, "") else _validate_non_negative_float(pf, "paper_fee"),
            record_id=str(raw.get("record_id", "")),
            created_at=str(raw.get("created_at", "")),
            limit_price=None if lp in (None, "") else _validate_positive_float(lp, "limit_price"),
        ).normalized()


@dataclass(frozen=True)
class DeviationThresholds:
    max_median_slippage_bps: float = 30.0
    max_weighted_slippage_bps: float = 30.0
    max_missed_order_rate: float = 0.15
    max_partial_fill_ratio: float = 0.25
    max_chased_order_rate: float = 0.20
    max_annualized_drag_bps: float = 200.0
    wrong_price_bps: float = DEFAULT_WRONG_PRICE_BPS


def _to_decimal_exact(val: Any, field: str) -> Decimal:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"{field} 必须为有限数值")
    if isinstance(val, Decimal):
        if not val.is_finite():
            raise ValueError(f"{field} 必须为有限数值")
        return val
    try:
        dec = Decimal(str(val).strip())
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"{field} 必须为有限数值") from exc
    if not dec.is_finite():
        raise ValueError(f"{field} 必须为有限数值")
    return dec


def _directional_slippage_bps_decimal(
    side: str, paper_price: float, actual_price: float | None
) -> Decimal | None:
    if actual_price is None or paper_price <= 0 or actual_price <= 0:
        return None
    sd = _validate_side(side)
    p = _to_decimal_exact(paper_price, "paper_price")
    a = _to_decimal_exact(actual_price, "actual_price")
    if sd == "buy":
        return ((a - p) / p) * Decimal("10000")
    return ((p - a) / p) * Decimal("10000")


def directional_slippage_bps(side: str, paper_price: float, actual_price: float | None) -> float | None:
    """Return directional slippage in bps (`+` = worse than paper, `-` = better than paper)."""
    dec = _directional_slippage_bps_decimal(side, paper_price, actual_price)
    return float(dec) if dec is not None else None


def _is_jsonl_path(path: Path) -> bool:
    return path.suffix.lower() == ".jsonl"


def _ensure_sqlite_columns(db: sqlite3.Connection) -> None:
    """Non-destructive migration adding P0-03 correlation & limit_price columns to older local SQLite ledgers."""
    migrations = {
        "paper_reference_orders": (
            ("batch_id", "TEXT NOT NULL DEFAULT ''"),
            ("rule_version", "INTEGER"),
            ("origin_order_key", "TEXT NOT NULL DEFAULT ''"),
            ("fill_seq", "INTEGER NOT NULL DEFAULT 0"),
            ("limit_price", "REAL"),
        ),
        "execution_records": (
            ("batch_id", "TEXT NOT NULL DEFAULT ''"),
            ("rule_version", "INTEGER"),
            ("origin_order_key", "TEXT NOT NULL DEFAULT ''"),
            ("fill_seq", "INTEGER"),
            ("ref_import_key", "TEXT NOT NULL DEFAULT ''"),
            ("limit_price", "REAL"),
        ),
    }
    for table, col_defs in migrations.items():
        existing = {row["name"] for row in db.execute(f"PRAGMA table_info({table})").fetchall()}
        if not existing:
            continue
        for col_name, col_type in col_defs:
            if col_name not in existing:
                db.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_type}")


_DEVIATION_LEDGER_TABLES = frozenset({"paper_reference_orders", "execution_records"})
_SIM_SOURCE_TOKENS = ("simulat", "synthetic", "sim-proto", "sim_proto", "demo", "模拟", "合成", "演示", "仿真")
_SIM_FLAG_KEYS = frozenset({"simulated", "is_simulated", "synthetic", "is_synthetic", "demo", "is_demo"})
_SIM_MODE_KEYS = frozenset({"mode", "source", "source_mode", "data_mode", "kind", "origin", "source_kind", "ledger_mode"})


def _assert_deviation_ledger_target(path: Path) -> None:
    """Identify an existing SQLite target BEFORE any write; refuse forward/foreign databases."""
    p = Path(path)
    if not p.exists():
        return
    if p.is_dir():
        raise ValueError("目标台账路径指向目录，已拒绝写入")
    try:
        if p.stat().st_size == 0:
            return
        with p.open("rb") as fh:
            head = fh.read(len(_SQLITE_MAGIC))
    except OSError as exc:
        raise ValueError("目标台账无法读取，已拒绝写入") from exc
    if head != _SQLITE_MAGIC:
        raise ValueError("目标文件不是 SQLite 偏差台账，已拒绝写入")
    try:
        with closing(sqlite3.connect(p.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)) as probe:
            names = {
                str(r[0])
                for r in probe.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
            }
    except sqlite3.Error as exc:
        raise ValueError("目标数据库无法识别为偏差台账，已拒绝写入") from exc
    if any(n.lower().startswith("forward_") for n in names):
        raise ValueError("目标数据库为前瞻/纸面前瞻台账，禁止作为偏差台账使用或写入")
    if names - _DEVIATION_LEDGER_TABLES:
        raise ValueError("目标数据库含非偏差台账数据表，已拒绝写入")


def _has_sim_token(value: Any) -> bool:
    low = str(value or "").lower()
    return any(tok in low for tok in _SIM_SOURCE_TOKENS)


def _flag_truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value == 1
    return str(value or "").strip().lower() in {"true", "1", "yes", "y", "on"}


def _json_has_sim_marker(obj: Any, *, depth: int = 0) -> bool:
    """Structured simulated-source detection on parsed JSON (flags, mode-like keys, demo batch ids)."""
    if depth > 8:
        return True
    if isinstance(obj, Mapping):
        for key, val in obj.items():
            k = str(key).strip().lower()
            if k in _SIM_FLAG_KEYS and _flag_truthy(val):
                return True
            if k in _SIM_MODE_KEYS and isinstance(val, str) and _has_sim_token(val):
                return True
            if k == "batch_id" and _is_demo_synthetic_batch(str(val or "")):
                return True
            if _json_has_sim_marker(val, depth=depth + 1):
                return True
        return False
    if isinstance(obj, list):
        return any(_json_has_sim_marker(v, depth=depth + 1) for v in obj)
    return False


def _json_text_has_sim_marker(raw: Any) -> bool:
    txt = str(raw or "")
    if not txt.strip():
        return False
    try:
        return _json_has_sim_marker(json.loads(txt))
    except (json.JSONDecodeError, ValueError):
        return _has_sim_token(txt)


def _sqlite_source_is_simulated(db: sqlite3.Connection) -> bool:
    """Verify from the input database itself whether it is a simulated/synthetic forward ledger."""
    tables = {str(r[0]) for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    if "forward_runs" in tables and any(
        _has_sim_token(r[0]) for r in db.execute("SELECT note FROM forward_runs").fetchall()
    ):
        return True
    if "forward_market_snapshots" in tables and any(
        _has_sim_token(r[0]) or _json_text_has_sim_marker(r[1])
        for r in db.execute("SELECT source_summary, metadata_json FROM forward_market_snapshots").fetchall()
    ):
        return True
    if "forward_batches" in tables and any(
        _json_text_has_sim_marker(r[0]) or _is_demo_synthetic_batch(str(r[1] or ""))
        for r in db.execute("SELECT rules_json, batch_id FROM forward_batches").fetchall()
    ):
        return True
    return False


def init_sqlite_ledger(path: Path) -> sqlite3.Connection:
    _assert_deviation_ledger_target(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=15)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode = WAL")
    db.executescript(SCHEMA_SQL)
    _ensure_sqlite_columns(db)
    return db


def append_record(ledger_path: Path, record: ExecutionRecord) -> ExecutionRecord:
    """Append a validated, sanitized ExecutionRecord to SQLite or JSONL ledger."""
    rec = record.normalized()

    def validate_claim() -> None:
        refs = load_paper_references(ledger_path)
        if refs or rec.ref_import_key or rec.origin_order_key or rec.fill_seq is not None:
            match_paper_references(refs, [*load_records(ledger_path), rec])

    if _is_jsonl_path(ledger_path):
        validate_claim()
        ledger_path.parent.mkdir(parents=True, exist_ok=True)
        with ledger_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec.to_dict(), ensure_ascii=False, sort_keys=True) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        return rec

    with closing(init_sqlite_ledger(ledger_path)) as db:
        with db:
            db.execute("BEGIN IMMEDIATE")
            validate_claim()
            db.execute(
                """INSERT INTO execution_records(
                    record_id, trade_day, batch_id, strategy_id, rule_version, code, side,
                    paper_action, origin_order_key, fill_seq, ref_import_key,
                    paper_price, paper_shares, paper_fee, limit_price, actual_status,
                    actual_price, actual_shares, actual_fee, note, created_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    rec.record_id,
                    rec.trade_day,
                    rec.batch_id,
                    rec.strategy_id,
                    rec.rule_version,
                    rec.code,
                    rec.side,
                    rec.paper_action,
                    rec.origin_order_key,
                    rec.fill_seq,
                    rec.ref_import_key,
                    rec.paper_price,
                    rec.paper_shares,
                    rec.paper_fee,
                    rec.limit_price,
                    rec.actual_status,
                    rec.actual_price,
                    rec.actual_shares,
                    rec.actual_fee,
                    rec.note,
                    rec.created_at,
                ),
            )
    return rec


def load_records(
    ledger_path: Path,
    *,
    strategy_id: str | None = None,
    code: str | None = None,
    from_day: str | None = None,
    to_day: str | None = None,
    batch_id: str | None = None,
) -> list[ExecutionRecord]:
    """Load execution records from SQLite or JSONL ledger with optional filters."""
    if not ledger_path.is_file():
        return []
    out: list[ExecutionRecord] = []
    if _is_jsonl_path(ledger_path):
        for lineno, line in enumerate(ledger_path.read_text(encoding="utf-8-sig").splitlines(), start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                raw = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError(f"JSONL 第 {lineno} 行解析失败") from exc
            if isinstance(raw, Mapping) and raw.get("_kind") == "paper_reference":
                continue
            out.append(ExecutionRecord.from_dict(raw))
    else:
        _assert_deviation_ledger_target(ledger_path)
        uri = ledger_path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
            db.row_factory = sqlite3.Row
            has_tbl = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='execution_records'"
            ).fetchone()
            if not has_tbl:
                return []
            cols = {row["name"] for row in db.execute("PRAGMA table_info(execution_records)").fetchall()}
            opt_cols = [
                ("batch_id", "'' AS batch_id"),
                ("rule_version", "NULL AS rule_version"),
                ("origin_order_key", "'' AS origin_order_key"),
                ("fill_seq", "NULL AS fill_seq"),
                ("ref_import_key", "'' AS ref_import_key"),
                ("limit_price", "NULL AS limit_price"),
            ]
            select_opt = ", ".join(c if c in cols else fallback for c, fallback in opt_cols)
            for row in db.execute(
                f"""SELECT record_id, trade_day, strategy_id, code, side, paper_action,
                           paper_price, paper_shares, paper_fee, actual_status,
                           actual_price, actual_shares, actual_fee, note, created_at,
                           {select_opt}
                    FROM execution_records
                    ORDER BY trade_day ASC, created_at ASC, record_id ASC"""
            ).fetchall():
                out.append(ExecutionRecord.from_dict(dict(row)))

    return [
        rec
        for rec in out
        if (not strategy_id or rec.strategy_id == strategy_id)
        and (not code or rec.code == code)
        and (not from_day or rec.trade_day >= from_day)
        and (not to_day or rec.trade_day <= to_day)
        and (not batch_id or rec.batch_id == batch_id)
    ]


def load_paper_references(
    ledger_path: Path,
    *,
    strategy_id: str | None = None,
    code: str | None = None,
    from_day: str | None = None,
    to_day: str | None = None,
    batch_id: str | None = None,
) -> list[PaperReferenceOrder]:
    """Load imported paper reference orders with the exact same query filters as `load_records`."""
    if not ledger_path.is_file():
        return []
    out: list[PaperReferenceOrder] = []
    if _is_jsonl_path(ledger_path):
        seen: set[str] = set()
        for lineno, line in enumerate(ledger_path.read_text(encoding="utf-8-sig").splitlines(), start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError(f"JSONL 第 {lineno} 行解析失败") from exc
            if isinstance(obj, Mapping) and obj.get("_kind") == "paper_reference":
                ref = PaperReferenceOrder.from_dict(obj)
                if ref.import_key not in seen:
                    seen.add(ref.import_key)
                    out.append(ref)
    else:
        _assert_deviation_ledger_target(ledger_path)
        uri = ledger_path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
            db.row_factory = sqlite3.Row
            has_tbl = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='paper_reference_orders'"
            ).fetchone()
            if not has_tbl:
                return []
            cols = {row["name"] for row in db.execute("PRAGMA table_info(paper_reference_orders)").fetchall()}
            opt_cols = [
                ("batch_id", "'' AS batch_id"),
                ("rule_version", "NULL AS rule_version"),
                ("origin_order_key", "'' AS origin_order_key"),
                ("fill_seq", "0 AS fill_seq"),
                ("limit_price", "NULL AS limit_price"),
            ]
            select_opt = ", ".join(c if c in cols else fallback for c, fallback in opt_cols)
            for row in db.execute(
                f"""SELECT import_key, trade_day, strategy_id, code, side, paper_action,
                           paper_price, paper_shares, paper_fee, source_kind, imported_at,
                           {select_opt}
                    FROM paper_reference_orders
                    ORDER BY trade_day ASC, strategy_id ASC, code ASC, side ASC, fill_seq ASC, import_key ASC"""
            ).fetchall():
                out.append(PaperReferenceOrder.from_dict(dict(row)))

    return [
        ref
        for ref in out
        if (not strategy_id or ref.strategy_id == strategy_id)
        and (not code or ref.code == code)
        and (not from_day or ref.trade_day >= from_day)
        and (not to_day or ref.trade_day <= to_day)
        and (not batch_id or ref.batch_id == batch_id)
    ]


def _make_import_key(
    *,
    batch_id: str,
    strategy_id: str,
    rule_version: int | None,
    trade_day: str,
    code: str,
    side: str,
    paper_action: str,
    origin_order_key: str,
    fill_seq: int,
) -> str:
    rv_str = "" if rule_version is None else str(rule_version)
    raw = f"{batch_id}|{strategy_id}|v{rv_str}|{trade_day}|{code}|{side}|{paper_action}|{origin_order_key}|#{fill_seq}"
    return "pref-" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:20]


def _extract_batch_from_storage_key(key: str) -> str:
    """Extract batch_id from non-legacy `paper_forward` storage key (`batch:YYYY-MM-DD:...`)."""
    text = str(key or "").strip()
    if not text:
        return ""
    if re.match(r"^\d{4}-\d{2}-\d{2}:", text):
        return "legacy"
    head, sep, rest = text.partition(":")
    if sep and re.match(r"^\d{4}-\d{2}-\d{2}:", rest):
        return head
    return ""


def _infer_action_from_note(side: str, note: str, order_kind: str = "") -> str:
    ok = str(order_kind or "").strip().lower()
    if ok in _ORDER_KIND_TO_ACTION:
        return _ORDER_KIND_TO_ACTION[ok]
    text = str(note or "")
    if "止损" in text or "stop" in text.lower():
        return "stop_sell"
    if "限价" in text or "低吸" in text or "伏击" in text or "止盈#" in text or "分档" in text or "常规档" in text:
        return "limit_buy" if side == "buy" else "limit_sell"
    return "open_buy" if side == "buy" else "open_sell"


def parse_paper_orders_from_source(
    source_path: Path,
    *,
    source_kind: str = "auto",
    strategy_id: str | None = None,
    code: str | None = None,
    from_day: str | None = None,
    to_day: str | None = None,
    batch_id: str | None = None,
) -> list[PaperReferenceOrder]:
    """Read-only parser extracting paper orders/fills with full per-order identity & top-level inheritance."""
    if not source_path.is_file():
        raise FileNotFoundError("找不到指定的纸面输入文件")

    suffix = source_path.suffix.lower()
    kind = source_kind
    if kind == "auto":
        if suffix in {".sqlite", ".db"}:
            kind = "sqlite_settlements"
        elif suffix == ".jsonl":
            kind = "jsonl"
        else:
            kind = "json"

    imported_at = _now_iso()
    orders: list[PaperReferenceOrder] = []
    seq_counters: dict[tuple[str, str, int | None, str, str, str, str], int] = {}

    def _next_seq(b_id: str, s_id: str, r_ver: int | None, t_day: str, cd: str, sd: str, ook: str) -> int:
        bucket = (b_id, s_id, r_ver, t_day, cd, sd, ook)
        cur = seq_counters.get(bucket, 0)
        seq_counters[bucket] = cur + 1
        return cur

    sim_source = False
    if kind in {"sqlite_settlements", "sqlite_plans"}:
        uri = source_path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
            db.row_factory = sqlite3.Row
            sim_source = _sqlite_source_is_simulated(db)
            if kind == "sqlite_settlements":
                has_plans_tbl = (
                    db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='forward_plans'").fetchone()
                    is not None
                )
                plan_limits: dict[tuple[str, str, str, int | None, str, str], list[tuple[str, float]]] = {}
                if has_plans_tbl:
                    p_cols = {r["name"] for r in db.execute("PRAGMA table_info(forward_plans)").fetchall()}
                    p_rv_expr = "rule_version" if "rule_version" in p_cols else "NULL AS rule_version"
                    for prow in db.execute(
                        f"SELECT plan_key, target_day, strategy_id, {p_rv_expr}, code, orders_json FROM forward_plans"
                    ).fetchall():
                        try:
                            p_orders = json.loads(str(prow["orders_json"] or "[]"))
                        except json.JSONDecodeError:
                            continue
                        if not isinstance(p_orders, list):
                            continue
                        p_bid = _extract_batch_from_storage_key(str(prow["plan_key"]))
                        p_rv = _optional_int(prow["rule_version"])
                        p_td = str(prow["target_day"])
                        p_sid = str(prow["strategy_id"])
                        p_cd = str(prow["code"])
                        for pod in p_orders:
                            if not isinstance(pod, Mapping):
                                continue
                            pact = str(pod.get("action") or "").strip()
                            if pact not in {"limit_buy", "limit_sell"} or pod.get("price") in (None, ""):
                                continue
                            try:
                                lp_val = _validate_positive_float(pod["price"], "limit_price")
                            except ValueError:
                                continue
                            reason = str(pod.get("reason") or "").strip()
                            plan_limits.setdefault((p_bid, p_td, p_sid, p_rv, p_cd, pact), []).append((reason, lp_val))

                cols = {r["name"] for r in db.execute("PRAGMA table_info(forward_settlements)").fetchall()}
                rv_expr = "rule_version" if "rule_version" in cols else "NULL AS rule_version"
                rows = db.execute(
                    f"""SELECT settle_key, target_day, strategy_id, {rv_expr}, code, fill_count, fills_json
                        FROM forward_settlements
                        ORDER BY target_day ASC, strategy_id ASC, code ASC, settle_key ASC"""
                ).fetchall()
                for row in rows:
                    fills = json.loads(str(row["fills_json"] or "[]"))
                    if not isinstance(fills, list) or len(fills) != row["fill_count"]:
                        raise ValueError("纸面成交笔数与明细不一致")
                    settle_key = str(row["settle_key"])
                    b_id = _extract_batch_from_storage_key(settle_key)
                    r_ver = _optional_int(row["rule_version"])
                    td = _validate_iso_day(str(row["target_day"]))
                    sid = _validate_strategy_id(str(row["strategy_id"]))
                    cd = _validate_code(str(row["code"]))
                    for fill in fills:
                        if not isinstance(fill, Mapping):
                            raise ValueError("纸面成交明细格式错误")
                        side = _validate_side(str(fill.get("side", "")))
                        shares = _parse_strict_int(fill.get("shares"), "shares", min_value=1)
                        price_raw = (
                            fill.get("paper_fill_price")
                            if fill.get("paper_fill_price") is not None
                            else fill.get("price")
                        )
                        price = _validate_positive_float(price_raw, "price")
                        raw_action = fill.get("action")
                        if raw_action is not None and str(raw_action).strip():
                            action = _validate_paper_action(str(raw_action))
                        else:
                            action = _validate_paper_action(
                                _infer_action_from_note(side, str(fill.get("note", "")), str(fill.get("order_kind", "")))
                            )
                        fee_val = fill.get("fee")
                        lp_raw = fill.get("limit_price")
                        limit_price: float | None = None
                        if lp_raw not in (None, ""):
                            limit_price = round(_validate_positive_float(lp_raw, "limit_price"), 6)
                        elif action in {"limit_buy", "limit_sell"}:
                            cands = plan_limits.get((b_id, td, sid, r_ver, cd, action), [])
                            if len(cands) == 1:
                                limit_price = round(cands[0][1], 6)
                            elif len(cands) > 1:
                                fill_note = str(fill.get("note") or "").strip()
                                matched_lps = [lp for reason, lp in cands if reason and reason == fill_note]
                                if len(matched_lps) == 1:
                                    limit_price = round(matched_lps[0], 6)
                        fseq = _next_seq(b_id, sid, r_ver, td, cd, side, settle_key)
                        orders.append(
                            PaperReferenceOrder(
                                import_key=_make_import_key(
                                    batch_id=b_id,
                                    strategy_id=sid,
                                    rule_version=r_ver,
                                    trade_day=td,
                                    code=cd,
                                    side=side,
                                    paper_action=action,
                                    origin_order_key=settle_key,
                                    fill_seq=fseq,
                                ),
                                trade_day=td,
                                batch_id=b_id,
                                strategy_id=sid,
                                rule_version=r_ver,
                                code=cd,
                                side=side,
                                paper_action=action,
                                origin_order_key=settle_key,
                                fill_seq=fseq,
                                paper_price=round(price, 6),
                                paper_shares=shares,
                                paper_fee=round(_validate_non_negative_float(fee_val, "fee"), 4) if fee_val is not None else None,
                                source_kind="sqlite_settlements",
                                imported_at=imported_at,
                                limit_price=limit_price,
                            ).validated()
                        )
            else:
                cols = {r["name"] for r in db.execute("PRAGMA table_info(forward_plans)").fetchall()}
                rv_expr = "rule_version" if "rule_version" in cols else "NULL AS rule_version"
                rows = db.execute(
                    f"""SELECT plan_key, target_day, strategy_id, {rv_expr}, code, signal_close, orders_json
                        FROM forward_plans
                        ORDER BY target_day ASC, strategy_id ASC, code ASC, plan_key ASC"""
                ).fetchall()
                for row in rows:
                    plan_orders = json.loads(str(row["orders_json"] or "[]"))
                    plan_key = str(row["plan_key"])
                    b_id = _extract_batch_from_storage_key(plan_key)
                    r_ver = _optional_int(row["rule_version"])
                    sig_c = row["signal_close"]
                    td = _validate_iso_day(str(row["target_day"]))
                    sid = _validate_strategy_id(str(row["strategy_id"]))
                    cd = _validate_code(str(row["code"]))
                    for od in plan_orders:
                        if not isinstance(od, Mapping):
                            continue
                        action = str(od.get("action") or "").strip()
                        if action in {"open_buy", "limit_buy"}:
                            side = "buy"
                        elif action in {"open_sell", "limit_sell", "stop_sell"}:
                            side = "sell"
                        else:
                            continue
                        explicit_limit = od.get("price") is not None and action in {"limit_buy", "limit_sell"}
                        price = (_validate_positive_float(sig_c, "signal_close") if od.get("price") is None
                                 else _validate_positive_float(od["price"], "price"))
                        limit_price = round(price, 6) if explicit_limit else None
                        if od.get("shares") is not None:
                            shares = _parse_strict_int(od["shares"], "shares", min_value=0)
                        elif od.get("budget_yuan") is not None:
                            budget = _validate_non_negative_float(od["budget_yuan"], "budget_yuan")
                            shares = int(budget // (price * 100.0)) * 100
                        else:
                            shares = 0
                        if shares <= 0:
                            continue
                        fseq = _next_seq(b_id, sid, r_ver, td, cd, side, plan_key)
                        orders.append(
                            PaperReferenceOrder(
                                import_key=_make_import_key(
                                    batch_id=b_id,
                                    strategy_id=sid,
                                    rule_version=r_ver,
                                    trade_day=td,
                                    code=cd,
                                    side=side,
                                    paper_action=action,
                                    origin_order_key=plan_key,
                                    fill_seq=fseq,
                                ),
                                trade_day=td,
                                batch_id=b_id,
                                strategy_id=sid,
                                rule_version=r_ver,
                                code=cd,
                                side=side,
                                paper_action=action,
                                origin_order_key=plan_key,
                                fill_seq=fseq,
                                paper_price=round(price, 6),
                                paper_shares=shares,
                                paper_fee=estimate_paper_fee(price * shares, side, cd),
                                source_kind="sqlite_plans",
                                imported_at=imported_at,
                                limit_price=limit_price,
                            ).validated()
                        )
    elif kind == "jsonl":
        for line in source_path.read_text(encoding="utf-8-sig").splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            item = json.loads(stripped)
            sim_source = sim_source or _json_has_sim_marker(item)
            _append_json_order_item(orders, item, "jsonl", imported_at, seq_counters)
    else:
        parsed = json.loads(source_path.read_text(encoding="utf-8-sig"))
        sim_source = _json_has_sim_marker(parsed)
        if isinstance(parsed, list):
            for item in parsed:
                _append_json_order_item(orders, item, "json_list", imported_at, seq_counters)
        elif isinstance(parsed, Mapping):
            # Inherit top-level metadata (`strategy_id`, `rule_version`, `batch_id`) for `plans-and-fills.json` & replay JSONs!
            top_strategy = str(parsed.get("strategy_id") or parsed.get("strategy") or "").strip()
            top_version = _optional_int(parsed.get("rule_version") if parsed.get("rule_version") is not None else parsed.get("version"))
            top_batch = str(parsed.get("batch_id") or parsed.get("kind") or "").strip()

            items: list[tuple[Mapping[str, Any], dict[str, Any]]] = []
            detected_kind = "json_dict"
            if isinstance(parsed.get("fills"), list):
                detected_kind = "replay_fills"
                defaults = {
                    "strategy_id": top_strategy,
                    "rule_version": top_version,
                    "batch_id": top_batch,
                }
                for fill in parsed["fills"]:
                    if isinstance(fill, Mapping):
                        items.append((fill, defaults))
            elif isinstance(parsed.get("orders"), list):
                detected_kind = "json_orders"
                defaults = {
                    "strategy_id": top_strategy,
                    "rule_version": top_version,
                    "batch_id": top_batch,
                }
                for od in parsed["orders"]:
                    if isinstance(od, Mapping):
                        items.append((od, defaults))
            elif isinstance(parsed.get("strategies"), Mapping):
                detected_kind = "replay_strategies"
                for sid, sdata in parsed["strategies"].items():
                    if not isinstance(sdata, Mapping):
                        continue
                    s_ver = _optional_int(sdata.get("rule_version") if sdata.get("rule_version") is not None else sdata.get("version"))
                    defaults = {
                        "strategy_id": str(sid).strip(),
                        "rule_version": s_ver if s_ver is not None else top_version,
                        "batch_id": str(sdata.get("batch_id") or top_batch).strip(),
                    }
                    for fill in sdata.get("fills") or []:
                        if isinstance(fill, Mapping):
                            items.append((fill, defaults))
            for item, defaults in items:
                _append_json_order_item(
                    orders, item, detected_kind, imported_at, seq_counters, defaults=defaults
                )
        else:
            raise ValueError("不支持的 JSON 顶层格式")

    if sim_source:
        # Source authenticity is verified from the input itself, never from a caller-declared mode
        orders = [dataclasses.replace(od, source_kind="demo_synthetic") for od in orders]

    return [
        od
        for od in orders
        if (not strategy_id or od.strategy_id == strategy_id)
        and (not code or od.code == code)
        and (not from_day or od.trade_day >= from_day)
        and (not to_day or od.trade_day <= to_day)
        and (not batch_id or od.batch_id == batch_id)
    ]


def _append_json_order_item(
    out: list[PaperReferenceOrder],
    item: Any,
    source_kind: str,
    imported_at: str,
    seq_counters: dict[tuple[str, str, int | None, str, str, str, str], int],
    *,
    defaults: Mapping[str, Any] | None = None,
) -> None:
    if not isinstance(item, Mapping):
        return
    dflt = defaults or {}
    td_raw = item.get("trade_day") or item.get("day") or item.get("target_day") or item.get("exec_day")
    if not td_raw:
        return
    td = _validate_iso_day(str(td_raw))
    sid_raw = item.get("strategy_id") or item.get("strategy") or dflt.get("strategy_id") or ""
    sid = _validate_strategy_id(str(sid_raw))
    rv_raw = item.get("rule_version") if item.get("rule_version") is not None else item.get("version")
    r_ver = _optional_int(rv_raw if rv_raw is not None else dflt.get("rule_version"))
    b_id = str(item.get("batch_id") or dflt.get("batch_id") or "").strip()

    code_raw = item.get("code") if item.get("code") is not None else item.get("symbol")
    cd = _validate_code(str(code_raw or ""))
    side = str(item.get("side") or "").strip().lower()
    order_kind = str(item.get("order_kind") or "").strip()
    action = str(item.get("paper_action") or item.get("action") or "").strip()
    if side not in VALID_SIDES:
        if "buy" in action.lower() or order_kind.startswith(("open_normal", "open_strong", "dip_")):
            side = "buy"
        elif "sell" in action.lower() or order_kind == "exit":
            side = "sell"
        else:
            return
    if not action:
        action = _infer_action_from_note(side, str(item.get("note") or item.get("reason") or ""), order_kind)
    action = _validate_paper_action(action)
    price_raw = (
        item.get("paper_price")
        if item.get("paper_price") is not None
        else (
            item.get("paper_fill_price")
            if item.get("paper_fill_price") is not None
            else (item.get("price") if item.get("price") is not None else item.get("fill_price"))
        )
    )
    price = 0.0 if price_raw in (None, "") else _validate_non_negative_float(price_raw, "paper_price")
    lp_raw = item.get("limit_price")
    limit_price = (
        round(_validate_positive_float(lp_raw, "limit_price"), 6)
        if lp_raw not in (None, "")
        else None
    )
    shares_raw = item.get("paper_shares") if item.get("paper_shares") is not None else (
        item.get("shares") if item.get("shares") is not None else item.get("qty")
    )
    shares = 0 if shares_raw in (None, "") else _parse_strict_int(shares_raw, "paper_shares", min_value=0)
    if price <= 0 or shares <= 0:
        return
    fee_raw = item.get("paper_fee") if item.get("paper_fee") is not None else item.get("fee")

    # Derive stable origin_order_key (preserving plan_key/settle_key/order_kind/signal_day)
    explicit_origin = str(
        item.get("origin_order_key") or item.get("plan_key") or item.get("settle_key") or item.get("plan_digest") or ""
    ).strip()
    if explicit_origin:
        origin_key = explicit_origin
    else:
        sig_day = str(item.get("signal_day") or td).strip()
        tag = order_kind or action
        origin_key = f"{sig_day}:{tag}"

    explicit_seq = _optional_int(item.get("fill_seq"))
    bucket = (b_id, sid, r_ver, td, cd, side, origin_key)
    if explicit_seq is not None:
        fseq = explicit_seq
        seq_counters[bucket] = max(seq_counters.get(bucket, 0), fseq + 1)
    else:
        fseq = seq_counters.get(bucket, 0)
        seq_counters[bucket] = fseq + 1

    out.append(
        PaperReferenceOrder(
            import_key=_make_import_key(
                batch_id=b_id,
                strategy_id=sid,
                rule_version=r_ver,
                trade_day=td,
                code=cd,
                side=side,
                paper_action=action,
                origin_order_key=origin_key,
                fill_seq=fseq,
            ),
            trade_day=td,
            batch_id=b_id,
            strategy_id=sid,
            rule_version=r_ver,
            code=cd,
            side=side,
            paper_action=action,
            origin_order_key=origin_key,
            fill_seq=fseq,
            paper_price=round(price, 6),
            paper_shares=shares,
            paper_fee=round(_validate_non_negative_float(fee_raw, "paper_fee"), 4) if fee_raw not in (None, "") else None,
            source_kind=source_kind,
            imported_at=imported_at,
            limit_price=limit_price,
        ).validated()
    )


def import_paper_orders(
    ledger_path: Path,
    source_path: Path,
    *,
    source_kind: str = "auto",
    strategy_id: str | None = None,
    code: str | None = None,
    from_day: str | None = None,
    to_day: str | None = None,
    batch_id: str | None = None,
) -> dict[str, int]:
    """Idempotently import paper reference orders into ledger (0 duplicates on re-import, preserves manual records)."""
    validate_output_paths(
        output_paths={"ledger": ledger_path},
        input_paths=(source_path,),
        allow_sqlite_output=True,
    )
    orders = parse_paper_orders_from_source(
        source_path,
        source_kind=source_kind,
        strategy_id=strategy_id,
        code=code,
        from_day=from_day,
        to_day=to_day,
        batch_id=batch_id,
    )
    if _is_jsonl_path(ledger_path):
        existing_keys: set[str] = set()
        if ledger_path.is_file():
            for line in ledger_path.read_text(encoding="utf-8-sig").splitlines():
                if not line.strip():
                    continue
                obj = json.loads(line)
                if isinstance(obj, Mapping) and obj.get("_kind") == "paper_reference":
                    existing_keys.add(str(obj.get("import_key", "")))
        ledger_path.parent.mkdir(parents=True, exist_ok=True)
        inserted = 0
        with ledger_path.open("a", encoding="utf-8") as fh:
            for od in orders:
                if od.import_key in existing_keys:
                    continue
                fh.write(json.dumps({"_kind": "paper_reference", **od.to_dict()}, ensure_ascii=False, sort_keys=True) + "\n")
                existing_keys.add(od.import_key)
                inserted += 1
        return {"parsed": len(orders), "inserted": inserted, "skipped_duplicate": len(orders) - inserted}

    inserted = 0
    with closing(init_sqlite_ledger(ledger_path)) as db:
        with db:
            for od in orders:
                cur = db.execute(
                    """INSERT OR IGNORE INTO paper_reference_orders(
                        import_key, trade_day, batch_id, strategy_id, rule_version,
                        code, side, paper_action, origin_order_key, fill_seq,
                        paper_price, paper_shares, paper_fee, limit_price, source_kind, imported_at
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        od.import_key,
                        od.trade_day,
                        od.batch_id,
                        od.strategy_id,
                        od.rule_version,
                        od.code,
                        od.side,
                        od.paper_action,
                        od.origin_order_key,
                        od.fill_seq,
                        od.paper_price,
                        od.paper_shares,
                        od.paper_fee,
                        od.limit_price,
                        od.source_kind,
                        od.imported_at,
                    ),
                )
                inserted += cur.rowcount
    return {"parsed": len(orders), "inserted": inserted, "skipped_duplicate": len(orders) - inserted}


def _record_identity_signature(rec: ExecutionRecord) -> tuple[Any, ...]:
    return (
        rec.trade_day,
        rec.batch_id,
        rec.strategy_id,
        rec.rule_version,
        rec.code,
        rec.side,
        rec.paper_action,
        rec.origin_order_key,
        rec.fill_seq,
        rec.ref_import_key,
        round(rec.paper_price, 6),
        rec.paper_shares,
        rec.actual_status,
        round(rec.actual_price, 6) if rec.actual_price is not None else None,
        rec.actual_shares,
        round(rec.actual_fee, 6),
    )


def _blank_to_none(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, str):
        s = val.strip()
        return s if s else None
    return val


def _load_raw_actual_rows(source: Path) -> list[dict[str, Any]]:
    if not source.is_file():
        raise FileNotFoundError("找不到指定的批量导入文件")
    suffix = source.suffix.lower()
    if suffix == ".csv":
        with source.open("r", encoding="utf-8-sig", newline="") as fh:
            reader = csv.DictReader(fh)
            if not reader.fieldnames:
                raise ValueError("CSV 缺少表头")
            return [{str(k).strip(): v for k, v in row.items() if k is not None} for row in reader]
    if suffix == ".json":
        payload = json.loads(source.read_text(encoding="utf-8-sig"))
        if isinstance(payload, list):
            rows = payload
        elif isinstance(payload, Mapping):
            rows = None
            for key in ("records", "actuals", "fills", "rows"):
                if isinstance(payload.get(key), list):
                    rows = payload[key]
                    break
            if rows is None:
                raise ValueError("JSON 需为数组或包含 records/actuals/fills/rows 数组")
        else:
            raise ValueError("JSON 顶层结构不支持")
        out: list[dict[str, Any]] = []
        for idx, item in enumerate(rows, 1):
            if not isinstance(item, Mapping):
                raise ValueError(f"第 {idx} 行不是对象")
            out.append({str(k).strip(): v for k, v in item.items()})
        return out
    if suffix == ".jsonl":
        out: list[dict[str, Any]] = []
        for idx, line in enumerate(source.read_text(encoding="utf-8-sig").splitlines(), 1):
            stripped = line.strip()
            if not stripped:
                continue
            item = json.loads(stripped)
            if not isinstance(item, Mapping):
                raise ValueError(f"第 {idx} 行不是对象")
            out.append({str(k).strip(): v for k, v in item.items()})
        return out
    raise ValueError("不支持的批量导入文件格式（仅支持 .csv / .json / .jsonl）")


def _lookup_reference_in_list(
    references: Sequence[PaperReferenceOrder],
    *,
    trade_day: str,
    strategy_id: str,
    code: str,
    side: str,
    paper_action: str | None = None,
    batch_id: str | None = None,
    rule_version: int | None = None,
    origin_order_key: str | None = None,
    fill_seq: int | None = None,
    ref_import_key: str | None = None,
    paper_price: float | None = None,
    paper_shares: int | None = None,
    raise_on_ambiguous: bool = False,
) -> PaperReferenceOrder | None:
    """In-memory reference lookup matching `lookup_paper_reference` semantics."""
    candidates = [
        r
        for r in references
        if r.trade_day == trade_day
        and r.strategy_id == strategy_id
        and r.code == code
        and r.side == side
        and (not paper_action or r.paper_action == paper_action)
        and (not batch_id or r.batch_id == batch_id)
        and (rule_version is None or r.rule_version == rule_version)
        and (not origin_order_key or r.origin_order_key == origin_order_key)
        and (fill_seq is None or r.fill_seq == fill_seq)
        and (not ref_import_key or r.import_key == ref_import_key)
        and (paper_price is None or math.isclose(r.paper_price, paper_price, abs_tol=1e-4))
        and (paper_shares is None or r.paper_shares == paper_shares)
    ]
    if not candidates:
        return None
    if len(candidates) > 1 and raise_on_ambiguous:
        desc = ", ".join(
            f"{c.import_key}({c.paper_action}/seq={c.fill_seq}/{c.paper_shares}@{c.paper_price})"
            for c in candidates[:5]
        )
        raise ValueError(
            f"同日存在 {len(candidates)} 条匹配纸面参考单，请用 --ref-key / --fill-seq / --origin-order-key / --paper-action 精确指定: {desc}"
        )
    if len(candidates) != 1:
        return None
    return candidates[0]


def validate_actual_records_against_references(
    source: Path,
    references: Sequence[PaperReferenceOrder],
    *,
    existing_records: Sequence[ExecutionRecord] = (),
) -> dict[str, Any]:
    """Validate CSV/JSON/JSONL actual records against an in-memory reference list (fail-closed)."""
    raw_rows = _load_raw_actual_rows(source)
    existing_sigs = {_record_identity_signature(r) for r in existing_records}
    existing_by_ref = {r.ref_import_key: r for r in existing_records if r.ref_import_key}

    to_insert: list[ExecutionRecord] = []
    batch_sigs: set[tuple[Any, ...]] = set()
    batch_refs: set[str] = set()
    skipped_duplicate = 0
    errors: list[dict[str, Any]] = []

    for row_num, row in enumerate(raw_rows, 1):
        try:
            trade_day = str(_blank_to_none(row.get("trade_day")) or "").strip()
            strategy_id = str(_blank_to_none(row.get("strategy_id")) or "").strip()
            code = str(_blank_to_none(row.get("code")) or _blank_to_none(row.get("symbol")) or "").strip()
            side = str(_blank_to_none(row.get("side")) or "").strip().lower()
            actual_status = str(_blank_to_none(row.get("actual_status")) or "").strip().lower()
            if not (trade_day and strategy_id and code and side and actual_status):
                raise ValueError("缺少必填字段（trade_day/strategy_id/code/side/actual_status）")
            trade_day = _validate_iso_day(trade_day)
            strategy_id = _validate_strategy_id(strategy_id)
            code = _validate_code(code)
            side = _validate_side(side)
            actual_status = _validate_actual_status(actual_status)

            batch_id = str(_blank_to_none(row.get("batch_id")) or "").strip()
            rv_raw = _blank_to_none(row.get("rule_version"))
            rule_version = _parse_strict_int(rv_raw, "rule_version", min_value=0) if rv_raw is not None else None
            origin_order_key = str(_blank_to_none(row.get("origin_order_key")) or "").strip()
            fseq_raw = _blank_to_none(row.get("fill_seq"))
            fill_seq = _parse_strict_int(fseq_raw, "fill_seq", min_value=0) if fseq_raw is not None else None
            ref_key = str(
                _blank_to_none(row.get("ref_import_key"))
                or _blank_to_none(row.get("ref_key"))
                or ""
            ).strip()

            paper_action = _blank_to_none(row.get("paper_action"))
            if paper_action is not None:
                paper_action = _validate_paper_action(str(paper_action))
            pp_raw = _blank_to_none(row.get("paper_price"))
            if pp_raw is None:
                pp_raw = _blank_to_none(row.get("paper_fill_price"))
            paper_price = _validate_positive_float(pp_raw, "paper_price") if pp_raw is not None else None
            lp_raw = _blank_to_none(row.get("limit_price"))
            limit_price = _validate_positive_float(lp_raw, "limit_price") if lp_raw is not None else None
            ps_raw = _blank_to_none(row.get("paper_shares"))
            paper_shares = _parse_strict_int(ps_raw, "paper_shares", min_value=1) if ps_raw is not None else None
            pf_raw = _blank_to_none(row.get("paper_fee"))
            paper_fee = _validate_non_negative_float(pf_raw, "paper_fee") if pf_raw is not None else None

            ap_raw = _blank_to_none(row.get("actual_price"))
            if ap_raw is None:
                actual_price = None
            elif actual_status in NON_EXECUTED_STATUSES:
                if isinstance(ap_raw, bool) or ap_raw not in (0, 0.0):
                    raise ValueError(f"状态 {actual_status} 不应填写成交价 actual_price")
                actual_price = ap_raw
            else:
                actual_price = _validate_positive_float(ap_raw, "actual_price")
            as_raw = _blank_to_none(row.get("actual_shares"))
            actual_shares = _parse_strict_int(as_raw, "actual_shares", min_value=0) if as_raw is not None else 0
            af_raw = _blank_to_none(row.get("actual_fee"))
            actual_fee = _validate_non_negative_float(af_raw, "actual_fee") if af_raw is not None else 0.0
            note = str(_blank_to_none(row.get("note")) or "")

            ref = _lookup_reference_in_list(
                references,
                trade_day=trade_day,
                strategy_id=strategy_id,
                code=code,
                side=side,
                paper_action=paper_action,
                batch_id=batch_id or None,
                rule_version=rule_version,
                origin_order_key=origin_order_key or None,
                fill_seq=fill_seq,
                ref_import_key=ref_key or None,
                paper_price=paper_price,
                paper_shares=paper_shares,
                raise_on_ambiguous=True,
            )
            if ref is None and (ref_key or origin_order_key or fill_seq is not None):
                raise ValueError("显式订单键与参考单不匹配")
            if ref is not None:
                paper_action = paper_action or ref.paper_action
                paper_price = paper_price if paper_price is not None else ref.paper_price
                paper_shares = paper_shares if paper_shares is not None else ref.paper_shares
                if paper_fee is None:
                    paper_fee = ref.paper_fee
                if limit_price is None:
                    limit_price = ref.limit_price
                batch_id = batch_id or ref.batch_id
                if rule_version is None:
                    rule_version = ref.rule_version
                origin_order_key = origin_order_key or ref.origin_order_key
                if fill_seq is None:
                    fill_seq = ref.fill_seq
                ref_key = ref_key or ref.import_key

            if paper_action is None or paper_price is None or paper_shares is None:
                raise ValueError("缺少 paper_action/paper_price/paper_shares，且台账中无匹配参考单")

            rec = ExecutionRecord(
                trade_day=trade_day,
                batch_id=batch_id,
                strategy_id=strategy_id,
                rule_version=rule_version,
                code=code,
                side=side,
                paper_action=paper_action,
                origin_order_key=origin_order_key,
                fill_seq=fill_seq,
                ref_import_key=ref_key,
                paper_price=paper_price,
                paper_shares=paper_shares,
                paper_fee=paper_fee,
                actual_status=actual_status,
                actual_price=actual_price,
                actual_shares=actual_shares,
                actual_fee=actual_fee,
                note=note,
                limit_price=limit_price,
            ).normalized()

            sig = _record_identity_signature(rec)
            if sig in existing_sigs or sig in batch_sigs:
                skipped_duplicate += 1
                continue
            if rec.ref_import_key and rec.ref_import_key in existing_by_ref:
                raise ValueError("该参考单已存在不同内容的实盘记录（冲突拒绝覆盖）")
            if rec.ref_import_key and rec.ref_import_key in batch_refs:
                raise ValueError("同一批次内重复认领了同一参考单")

            to_insert.append(rec)
            batch_sigs.add(sig)
            if rec.ref_import_key:
                batch_refs.add(rec.ref_import_key)
        except Exception as exc:
            errors.append({"row": row_num, "error": _safe_error_message(exc)})

    if not errors and to_insert and (
        references or any(r.ref_import_key or r.origin_order_key or r.fill_seq is not None for r in to_insert)
    ):
        try:
            match_paper_references(references, [*existing_records, *to_insert])
        except ValueError as exc:
            errors.append({"row": 0, "error": _safe_error_message(exc)})

    return {
        "parsed": len(raw_rows),
        "records": to_insert if not errors else [],
        "validated": len(to_insert),
        "skipped_duplicate": skipped_duplicate,
        "errors": errors,
        "ok": len(errors) == 0,
    }


def import_actual_records(
    ledger_path: Path,
    source: Path,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Validate and atomically batch-import manual execution records from CSV or JSON.

    Reuses exact 1-to-1 reference lookup, strict validation, and duplicate/conflict checks.
    Fails closed (writes 0 rows) if any row has validation, ambiguity, or conflict errors.
    """
    if not dry_run:
        validate_output_paths(
            output_paths={"ledger": ledger_path},
            input_paths=(source,),
            allow_sqlite_output=True,
        )
    existing_records = load_records(ledger_path)
    existing_refs = load_paper_references(ledger_path)
    check = validate_actual_records_against_references(
        source,
        existing_refs,
        existing_records=existing_records,
    )
    to_insert: list[ExecutionRecord] = check["records"]
    errors: list[dict[str, Any]] = check["errors"]
    skipped_duplicate: int = check["skipped_duplicate"]
    parsed_count: int = check["parsed"]
    validated_count: int = check["validated"]

    inserted = 0
    if not dry_run and not errors and to_insert:
        if _is_jsonl_path(ledger_path):
            payload = "".join(
                json.dumps(rec.to_dict(), ensure_ascii=False, sort_keys=True) + "\n"
                for rec in to_insert
            )
            ledger_path.parent.mkdir(parents=True, exist_ok=True)
            # Single-writer offline ledger. A short write or failed fsync must
            # leave the prior JSONL intact, including its reference records.
            with tempfile.NamedTemporaryFile(dir=ledger_path.parent, delete=False) as tmp:
                staged = Path(tmp.name)
            try:
                with staged.open("wb") as fh:
                    if ledger_path.is_file():
                        with ledger_path.open("rb") as old:
                            shutil.copyfileobj(old, fh)
                            if old.tell():
                                old.seek(-1, os.SEEK_END)
                                if old.read(1) != b"\n":
                                    fh.write(b"\n")
                    fh.write(payload.encode("utf-8"))
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(staged, ledger_path)
            finally:
                staged.unlink(missing_ok=True)
            inserted = len(to_insert)
        else:
            with closing(init_sqlite_ledger(ledger_path)) as db:
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    cur_refs = load_paper_references(ledger_path)
                    cur_recs = load_records(ledger_path)
                    if cur_refs or any(
                        r.ref_import_key or r.origin_order_key or r.fill_seq is not None for r in to_insert
                    ):
                        match_paper_references(cur_refs, [*cur_recs, *to_insert])
                    db.executemany(
                        """INSERT INTO execution_records(
                            record_id, trade_day, batch_id, strategy_id, rule_version, code, side,
                            paper_action, origin_order_key, fill_seq, ref_import_key,
                            paper_price, paper_shares, paper_fee, limit_price, actual_status,
                            actual_price, actual_shares, actual_fee, note, created_at
                        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        [
                            (
                                r.record_id, r.trade_day, r.batch_id, r.strategy_id, r.rule_version,
                                r.code, r.side, r.paper_action, r.origin_order_key, r.fill_seq,
                                r.ref_import_key, r.paper_price, r.paper_shares, r.paper_fee,
                                r.limit_price, r.actual_status, r.actual_price, r.actual_shares,
                                r.actual_fee, r.note, r.created_at,
                            )
                            for r in to_insert
                        ],
                    )
                    inserted = len(to_insert)

    return {
        "dry_run": dry_run,
        "parsed": parsed_count,
        "validated": validated_count,
        "inserted": inserted,
        "skipped_duplicate": skipped_duplicate,
        "errors": errors,
        "ok": len(errors) == 0,
    }


def match_paper_references(
    references: Sequence[PaperReferenceOrder],
    records: Sequence[ExecutionRecord],
) -> tuple[dict[str, ExecutionRecord], list[PaperReferenceOrder]]:
    """Exact 1-to-1 per-order matching between paper references and manual execution records.

    Returns (matched_by_import_key, unrecorded_references).
    Multiple orders on the same (trade_day, strategy_id, code, side) are consumed strictly 1-to-1
    using `ref_import_key` -> full identity `(batch_id, rule_version, origin_order_key, fill_seq)`
    -> legacy action/price/shares disambiguation, so orders NEVER collide or merge.
    """
    matched: dict[str, ExecutionRecord] = {}
    validated_refs = [ref.validated() for ref in references]
    if len({ref.import_key for ref in validated_refs}) != len(validated_refs):
        raise ValueError("参考单键重复")
    # Resolve against the original universe, never against a shrinking set.
    # Otherwise a second claim on A can silently consume B.
    for rec in records:
        explicit = bool(rec.ref_import_key or rec.origin_order_key or rec.fill_seq is not None)
        candidates = [
            ref for ref in validated_refs
            if (not rec.ref_import_key or ref.import_key == rec.ref_import_key)
            and ref.trade_day == rec.trade_day and ref.strategy_id == rec.strategy_id
            and ref.code == rec.code and ref.side == rec.side
            and ref.paper_action == rec.paper_action and ref.paper_shares == rec.paper_shares
            and math.isclose(ref.paper_price, rec.paper_price, abs_tol=1e-4)
            and (not rec.batch_id or ref.batch_id == rec.batch_id)
            and (rec.rule_version is None or ref.rule_version == rec.rule_version)
            and (not rec.origin_order_key or ref.origin_order_key == rec.origin_order_key)
            and (rec.fill_seq is None or ref.fill_seq == rec.fill_seq)
        ]
        if len(candidates) != 1:
            if explicit:
                raise ValueError("显式订单键不存在、存在歧义或与参考单不一致")
            continue
        key = candidates[0].import_key
        if key in matched:
            raise ValueError("同一参考单已被重复补录")
        matched[key] = rec

    unrecorded = [ref for ref in validated_refs if ref.import_key not in matched]
    return matched, unrecorded


def lookup_paper_reference(
    ledger_path: Path,
    *,
    trade_day: str,
    strategy_id: str,
    code: str,
    side: str,
    paper_action: str | None = None,
    batch_id: str | None = None,
    rule_version: int | None = None,
    origin_order_key: str | None = None,
    fill_seq: int | None = None,
    ref_import_key: str | None = None,
    paper_price: float | None = None,
    paper_shares: int | None = None,
    prefer_unmatched: bool = True,
    raise_on_ambiguous: bool = False,
) -> PaperReferenceOrder | None:
    """Look up a previously imported paper reference order using full correlation key."""
    refs = load_paper_references(ledger_path, strategy_id=strategy_id, code=code,
                                 from_day=trade_day, to_day=trade_day, batch_id=batch_id)
    candidates = [
        r
        for r in refs
        if r.trade_day == trade_day
        and r.strategy_id == strategy_id
        and r.code == code
        and r.side == side
        and (not paper_action or r.paper_action == paper_action)
        and (not batch_id or r.batch_id == batch_id)
        and (rule_version is None or r.rule_version == rule_version)
        and (not origin_order_key or r.origin_order_key == origin_order_key)
        and (fill_seq is None or r.fill_seq == fill_seq)
        and (not ref_import_key or r.import_key == ref_import_key)
        and (paper_price is None or math.isclose(r.paper_price, paper_price, abs_tol=1e-4))
        and (paper_shares is None or r.paper_shares == paper_shares)
    ]
    if not candidates:
        return None
    if len(candidates) > 1 and raise_on_ambiguous:
        desc = ", ".join(
            f"{c.import_key}({c.paper_action}/seq={c.fill_seq}/{c.paper_shares}@{c.paper_price})"
            for c in candidates[:5]
        )
        raise ValueError(
            f"同日存在 {len(candidates)} 条匹配纸面参考单，请用 --ref-key / --fill-seq / --origin-order-key / --paper-action 精确指定: {desc}"
        )
    if len(candidates) != 1:
        return None
    if prefer_unmatched:
        existing = load_records(ledger_path, strategy_id=strategy_id, code=code,
                                from_day=trade_day, to_day=trade_day, batch_id=batch_id)
        used, _ = match_paper_references(refs, existing)
        if candidates[0].import_key in used:
            if raise_on_ambiguous:
                raise ValueError("该参考单已补录")
            return None
    return candidates[0]


def count_unmatched_paper_references(
    ledger_path: Path,
    records: Sequence[ExecutionRecord],
    *,
    strategy_id: str | None = None,
    code: str | None = None,
    from_day: str | None = None,
    to_day: str | None = None,
    batch_id: str | None = None,
) -> int:
    """Count filtered imported paper reference orders not yet matched 1-to-1 by manual records."""
    refs = load_paper_references(
        ledger_path,
        strategy_id=strategy_id,
        code=code,
        from_day=from_day,
        to_day=to_day,
        batch_id=batch_id,
    )
    _, unrecorded = match_paper_references(refs, records)
    return len(unrecorded)


def _count_trading_days_inclusive(first_day: str, last_day: str) -> int:
    start = date.fromisoformat(first_day)
    end = date.fromisoformat(last_day)
    if end < start:
        return 1
    closed = official_days()
    count = 0
    cur = start
    while cur <= end:
        if cur.year in closed:
            if cur.weekday() < 5 and cur not in closed[cur.year]:
                count += 1
        elif cur.weekday() < 5:
            count += 1
        cur += timedelta(days=1)
    return max(1, count)


def _percentile(values: Sequence[float], pct: float) -> float:
    ordered = sorted(values)
    if not ordered:
        return 0.0
    if len(ordered) == 1:
        return ordered[0]
    pos = (len(ordered) - 1) * pct
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo)


def _iso_week_bounds(day_str: str) -> tuple[str, str, str]:
    """Return `(week_id, week_start, week_end)` in ISO week notation (Monday..Sunday)."""
    d = date.fromisoformat(day_str)
    iso_year, iso_week, _ = d.isocalendar()
    week_start = d - timedelta(days=d.weekday())
    week_end = week_start + timedelta(days=6)
    return f"{iso_year}-W{iso_week:02d}", week_start.isoformat(), week_end.isoformat()


def _classify_price_anomalies(
    rec: ExecutionRecord,
    slippage_bps: float | None,
    *,
    wrong_price_bps: float | Decimal = DEFAULT_WRONG_PRICE_BPS,
) -> tuple[bool, bool]:
    """Return `(is_limit_breach, is_wrong_price)` using exact Decimal arithmetic.

    - `is_limit_breach` strictly compares `actual_price` against `rec.limit_price` (NOT `paper_price`).
      When `rec.limit_price is None`, limit breach is NEVER inferred (`False`).
    - `is_wrong_price` uses exact Decimal cross-multiplication to judge the exact `wrong_price_bps`
      (e.g. 50 bps) buy/sell boundary without binary floating-point rounding drift.
    """
    is_limit_breach = False
    is_wrong_price = False
    if rec.actual_status in EXECUTED_STATUSES and rec.actual_price is not None:
        a_dec = _to_decimal_exact(rec.actual_price, "actual_price")
        p_dec = _to_decimal_exact(rec.paper_price, "paper_price")
        if rec.limit_price is not None and rec.paper_action != "stop_sell":
            l_dec = _to_decimal_exact(rec.limit_price, "limit_price")
            if rec.side == "buy" and a_dec > l_dec:
                is_limit_breach = True
            elif rec.side == "sell" and a_dec < l_dec:
                is_limit_breach = True
        thresh_dec = _to_decimal_exact(wrong_price_bps, "wrong_price_bps")
        if thresh_dec <= 0:
            raise ValueError("wrong_price_bps 必须为正数")
        if p_dec > 0 and (abs(a_dec - p_dec) * Decimal("10000") >= thresh_dec * p_dec):
            is_wrong_price = True
    elif slippage_bps is not None:
        thresh_dec = _to_decimal_exact(wrong_price_bps, "wrong_price_bps")
        if thresh_dec <= 0:
            raise ValueError("wrong_price_bps 必须为正数")
        if abs(_to_decimal_exact(slippage_bps, "slippage_bps")) >= thresh_dec:
            is_wrong_price = True
    return is_limit_breach, is_wrong_price


def _record_anomalies(
    rec: ExecutionRecord,
    slippage_bps: float | None,
    *,
    wrong_price_bps: float = DEFAULT_WRONG_PRICE_BPS,
) -> list[str]:
    anomalies: list[str] = []
    if rec.actual_status == "missed":
        anomalies.append("missed")
    elif rec.actual_status == "partial":
        anomalies.append("partial")
    elif rec.actual_status == "chased":
        anomalies.append("chased")
    is_limit_breach, is_wrong_price = _classify_price_anomalies(
        rec, slippage_bps, wrong_price_bps=wrong_price_bps
    )
    if is_limit_breach:
        anomalies.append("limit_breach")
    if is_wrong_price:
        anomalies.append("wrong_price")
    return anomalies


def audit_sanitized_output(
    payload: Mapping[str, Any],
    markdown_text: str = "",
) -> dict[str, Any]:
    """Audit weekly JSON payload and Markdown text for sensitive fields and protocol whitelist compliance."""
    findings: list[str] = []

    def _walk(obj: Any, path: str) -> None:
        if isinstance(obj, Mapping):
            for k, v in obj.items():
                key_str = str(k)
                low = key_str.lower()
                cur_path = f"{path}.{key_str}" if path else key_str
                is_allowed_cat = cur_path == "anomaly_breakdown.wrong_price"
                if not is_allowed_cat and (
                    low in _FORBIDDEN_WEEKLY_KEYS
                    or any(low.endswith(sfx) for sfx in _FORBIDDEN_WEEKLY_KEY_SUFFIXES)
                ):
                    findings.append(f"forbidden_key:{cur_path}")
                _walk(v, cur_path)
        elif isinstance(obj, (list, tuple)):
            for idx, item in enumerate(obj):
                _walk(item, f"{path}[{idx}]")

    _walk(payload, "")

    # Strict protocol enum & format whitelist checks (never echo raw invalid values in findings!)
    if "source_mode" in payload:
        if not isinstance(payload["source_mode"], str) or payload["source_mode"] not in VALID_SOURCE_MODES:
            findings.append("invalid_field:source_mode")
    if "status_banner" in payload:
        banner = payload["status_banner"]
        if not isinstance(banner, str) or not any(pat.fullmatch(banner) for pat in _ALLOWED_BANNER_PATTERNS):
            findings.append("invalid_field:status_banner")
    summary_obj = payload.get("summary")
    if isinstance(summary_obj, Mapping) and "alert_level" in summary_obj:
        if not isinstance(summary_obj["alert_level"], str) or summary_obj["alert_level"] not in VALID_ALERT_LEVELS:
            findings.append("invalid_field:summary.alert_level")
    week_range_obj = payload.get("week_range")
    if isinstance(week_range_obj, Mapping):
        for day_key in ("from_day", "to_day"):
            dv = week_range_obj.get(day_key)
            if dv not in (None, "") and not _is_valid_iso_day(dv):
                findings.append(f"invalid_field:week_range.{day_key}")
        weeks_list = week_range_obj.get("weeks")
        if isinstance(weeks_list, Sequence) and not isinstance(weeks_list, (str, bytes)):
            for idx, wk in enumerate(weeks_list):
                if not isinstance(wk, str) or not _WEEK_ID_RE.fullmatch(wk):
                    findings.append(f"invalid_field:week_range.weeks[{idx}]")
    by_strategy_obj = payload.get("by_strategy")
    if isinstance(by_strategy_obj, Mapping):
        for idx, sid in enumerate(by_strategy_obj.keys()):
            if not _is_valid_strategy_id(sid):
                findings.append(f"invalid_field:by_strategy[{idx}]")
    by_code_obj = payload.get("by_code")
    if isinstance(by_code_obj, Mapping):
        for idx, cd in enumerate(by_code_obj.keys()):
            if not _is_valid_code(cd):
                findings.append(f"invalid_field:by_code[{idx}]")
    by_week_obj = payload.get("by_week")
    if isinstance(by_week_obj, Mapping):
        for idx, wk in enumerate(by_week_obj.keys()):
            if not isinstance(wk, str) or not _WEEK_ID_RE.fullmatch(wk):
                findings.append(f"invalid_field:by_week[{idx}]")
    alert_flags_obj = payload.get("alert_flags")
    if isinstance(alert_flags_obj, Sequence) and not isinstance(alert_flags_obj, (str, bytes)):
        for idx, flag in enumerate(alert_flags_obj):
            if not isinstance(flag, Mapping):
                findings.append(f"invalid_field:alert_flags[{idx}]")
                continue
            if flag.get("code") not in VALID_ALERT_FLAG_CODES:
                findings.append(f"invalid_field:alert_flags[{idx}].code")
            if flag.get("severity") not in VALID_ALERT_LEVELS:
                findings.append(f"invalid_field:alert_flags[{idx}].severity")
    recon_obj = payload.get("reconciliation")
    if isinstance(recon_obj, Sequence) and not isinstance(recon_obj, (str, bytes)):
        allowed_recon_statuses = VALID_ACTUAL_STATUSES | {"unrecorded"}
        for idx, row in enumerate(recon_obj):
            if not isinstance(row, Mapping):
                findings.append(f"invalid_field:reconciliation[{idx}]")
                continue
            if not _is_valid_iso_day(row.get("trade_day")):
                findings.append(f"invalid_field:reconciliation[{idx}].trade_day")
            if not isinstance(row.get("week_id"), str) or not _WEEK_ID_RE.fullmatch(row["week_id"]):
                findings.append(f"invalid_field:reconciliation[{idx}].week_id")
            if not _is_valid_strategy_id(row.get("strategy_id")):
                findings.append(f"invalid_field:reconciliation[{idx}].strategy_id")
            if not _is_valid_code(row.get("code")):
                findings.append(f"invalid_field:reconciliation[{idx}].code")
            if row.get("side") not in VALID_SIDES:
                findings.append(f"invalid_field:reconciliation[{idx}].side")
            if row.get("paper_action") not in VALID_PAPER_ACTIONS:
                findings.append(f"invalid_field:reconciliation[{idx}].paper_action")
            if row.get("match_status") not in VALID_MATCH_STATUSES:
                findings.append(f"invalid_field:reconciliation[{idx}].match_status")
            if row.get("actual_status") not in allowed_recon_statuses:
                findings.append(f"invalid_field:reconciliation[{idx}].actual_status")
            anoms = row.get("anomalies")
            if not isinstance(anoms, Sequence) or isinstance(anoms, (str, bytes)) or any(
                not isinstance(a, str) or a not in VALID_ANOMALY_CODES for a in anoms
            ):
                findings.append(f"invalid_field:reconciliation[{idx}].anomalies")

    json_blob = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    for label, text in (("json", json_blob), ("markdown", markdown_text)):
        if not text:
            continue
        for rule_name, pat in _WEEKLY_LEAK_PATTERNS:
            if pat.search(text):
                findings.append(f"pattern:{label}:{rule_name}")

    return {"ok": len(findings) == 0, "findings": sorted(set(findings))}


def _summarize_group(
    rows: Sequence[dict[str, Any]],
    *,
    unrecorded_count: int = 0,
) -> dict[str, Any]:
    actionable = [r for r in rows if r["actual_status"] != "skipped_by_user"]
    executed = [r for r in actionable if r["actual_status"] in EXECUTED_STATUSES]
    slips = [float(r["slippage_bps"]) for r in executed if r["slippage_bps"] is not None]
    weights = [float(r["executed_paper_notional_rmb"]) for r in executed if r["slippage_bps"] is not None]
    total_w = sum(weights)
    weighted = (
        sum(s * w for s, w in zip(slips, weights)) / total_w
        if total_w > 0
        else None
    )
    act_n = len(actionable)
    missed_n = sum(1 for r in actionable if r["actual_status"] == "missed")
    partial_n = sum(1 for r in actionable if r["actual_status"] == "partial")
    chased_n = sum(1 for r in actionable if r["actual_status"] == "chased")
    skipped_n = sum(1 for r in rows if r["actual_status"] == "skipped_by_user")
    wrong_price_n = sum(1 for r in executed if r.get("is_wrong_price"))
    limit_breach_n = sum(1 for r in executed if r.get("is_limit_breach"))
    price_anomaly_n = sum(1 for r in executed if r.get("is_wrong_price") or r.get("is_limit_breach"))
    return {
        "total_records": len(rows),
        "actionable_count": act_n,
        "executed_count": len(executed),
        "missed_count": missed_n,
        "partial_count": partial_n,
        "chased_count": chased_n,
        "skipped_by_user_count": skipped_n,
        "unrecorded_count": unrecorded_count,
        "wrong_price_count": wrong_price_n,
        "limit_breach_count": limit_breach_n,
        "price_anomaly_count": price_anomaly_n,
        "fill_rate": round(len(executed) / act_n, 4) if act_n else 0.0,
        "missed_order_rate": round(missed_n / act_n, 4) if act_n else 0.0,
        "median_slippage_bps": round(statistics.median(slips), 2) if slips else None,
        "weighted_slippage_bps": round(weighted, 2) if weighted is not None else None,
        "slippage_drag_rmb": round(sum(float(r["slippage_drag_rmb"]) for r in executed), 4),
        "excess_fee_rmb": round(sum(float(r["excess_fee_rmb"]) for r in executed), 4),
    }


def compute_metrics(
    records: Sequence[ExecutionRecord],
    *,
    slot_capital: float = DEFAULT_SLOT_CAPITAL,
    span_trading_days: int | None = None,
    thresholds: DeviationThresholds = DeviationThresholds(),
    unmatched_paper_references: int | None = None,
    paper_references: Sequence[PaperReferenceOrder] | None = None,
) -> dict[str, Any]:
    """Compute directional slippage, execution rates, drag aggregation, 4-state breakdown, and alert flags."""
    if slot_capital <= 0 or not math.isfinite(slot_capital):
        raise ValueError("slot_capital 必须为正数")

    normalized = [r.normalized() for r in records]
    seen_record_ids: set[str] = set()
    for rec in normalized:
        if rec.record_id in seen_record_ids:
            raise ValueError("存在重复记录编号 record_id，拒绝静默覆盖明细")
        seen_record_ids.add(rec.record_id)
    evaluated_rows: list[dict[str, Any]] = []

    unrecorded_refs: list[PaperReferenceOrder] = []
    matched_ref_count = 0
    total_ref_count = 0
    if paper_references is not None:
        validated_refs = [ref.validated() for ref in paper_references]
        total_ref_count = len(validated_refs)
        matched_map, unrecorded_refs = match_paper_references(validated_refs, normalized)
        matched_ref_count = len(matched_map)
        unrecorded_count = len(unrecorded_refs)
    else:
        unrecorded_count = int(unmatched_paper_references or 0)

    for rec in normalized:
        slip = (
            directional_slippage_bps(rec.side, rec.paper_price, rec.actual_price)
            if rec.actual_status in EXECUTED_STATUSES
            else None
        )
        planned_notional = rec.paper_price * rec.paper_shares
        exec_paper_notional = rec.paper_price * rec.actual_shares if rec.actual_status in EXECUTED_STATUSES else 0.0
        exec_actual_notional = (
            (rec.actual_price or 0.0) * rec.actual_shares if rec.actual_status in EXECUTED_STATUSES else 0.0
        )
        if slip is not None:
            slippage_drag_rmb = exec_paper_notional * (slip / 10_000.0)
            if rec.paper_fee is not None:
                modeled_fee = rec.paper_fee * (rec.actual_shares / rec.paper_shares)
            else:
                modeled_fee = estimate_paper_fee(exec_paper_notional, rec.side, rec.code)
            excess_fee_rmb = rec.actual_fee - modeled_fee
            if rec.actual_status == "partial" or rec.actual_shares == rec.paper_shares:
                norm_slippage_rmb = slippage_drag_rmb
                norm_actual_fee = rec.actual_fee
                norm_paper_fee = modeled_fee
            else:
                scale = rec.paper_shares / rec.actual_shares
                norm_slippage_rmb = slippage_drag_rmb * scale
                norm_actual_fee = rec.actual_fee * scale
                norm_paper_fee = (
                    rec.paper_fee
                    if rec.paper_fee is not None
                    else estimate_paper_fee(planned_notional, rec.side, rec.code)
                )
            norm_excess_fee = norm_actual_fee - norm_paper_fee
        else:
            slippage_drag_rmb = 0.0
            modeled_fee = 0.0
            excess_fee_rmb = 0.0
            norm_slippage_rmb = 0.0
            norm_actual_fee = 0.0
            norm_paper_fee = 0.0
            norm_excess_fee = 0.0

        is_limit_breach, is_wrong_price = _classify_price_anomalies(
            rec, slip, wrong_price_bps=thresholds.wrong_price_bps
        )
        anomalies = _record_anomalies(rec, slip, wrong_price_bps=thresholds.wrong_price_bps)
        week_id, week_start, week_end = _iso_week_bounds(rec.trade_day)

        evaluated_rows.append(
            {
                **rec.to_dict(),
                "week_id": week_id,
                "week_start": week_start,
                "week_end": week_end,
                "slippage_bps": round(slip, 2) if slip is not None else None,
                "is_limit_breach": is_limit_breach,
                "is_wrong_price": is_wrong_price,
                "is_price_anomaly": is_limit_breach or is_wrong_price,
                "anomalies": anomalies,
                "planned_paper_notional_rmb": round(planned_notional, 2),
                "executed_paper_notional_rmb": round(exec_paper_notional, 2),
                "executed_actual_notional_rmb": round(exec_actual_notional, 2),
                "slippage_drag_rmb": round(slippage_drag_rmb, 4),
                "modeled_paper_fee_rmb": round(modeled_fee, 4),
                "excess_fee_rmb": round(excess_fee_rmb, 4),
                "norm_slippage_drag_rmb": round(norm_slippage_rmb, 4),
                "norm_actual_fee_rmb": round(norm_actual_fee, 4),
                "norm_paper_fee_rmb": round(norm_paper_fee, 4),
                "norm_excess_fee_rmb": round(norm_excess_fee, 4),
            }
        )

    total_n = len(evaluated_rows)
    skipped_rows = [r for r in evaluated_rows if r["actual_status"] == "skipped_by_user"]
    actionable = [r for r in evaluated_rows if r["actual_status"] != "skipped_by_user"]
    filled_rows = [r for r in actionable if r["actual_status"] == "filled"]
    partial_rows = [r for r in actionable if r["actual_status"] == "partial"]
    chased_rows = [r for r in actionable if r["actual_status"] == "chased"]
    missed_rows = [r for r in actionable if r["actual_status"] == "missed"]
    executed = [r for r in actionable if r["actual_status"] in EXECUTED_STATUSES]

    actionable_n = len(actionable)
    executed_n = len(executed)

    first_day = min((r.trade_day for r in normalized), default="")
    last_day = max((r.trade_day for r in normalized), default="")
    if span_trading_days is not None:
        if span_trading_days <= 0:
            raise ValueError("span_trading_days 必须为正整数")
        obs_days = int(span_trading_days)
    elif first_day and last_day:
        obs_days = _count_trading_days_inclusive(first_day, last_day)
    else:
        obs_days = 0
    ann_factor = (TRADING_DAYS_PER_YEAR / obs_days) if obs_days > 0 else 0.0
    low_sample_warn = 0 < obs_days < LOW_SAMPLE_TRADING_DAYS

    slips = [float(r["slippage_bps"]) for r in executed if r["slippage_bps"] is not None]
    weights = [float(r["executed_paper_notional_rmb"]) for r in executed if r["slippage_bps"] is not None]
    buy_slips = [float(r["slippage_bps"]) for r in executed if r["side"] == "buy" and r["slippage_bps"] is not None]
    sell_slips = [float(r["slippage_bps"]) for r in executed if r["side"] == "sell" and r["slippage_bps"] is not None]

    total_exec_paper_notional = sum(float(r["executed_paper_notional_rmb"]) for r in executed)
    total_exec_actual_notional = sum(float(r["executed_actual_notional_rmb"]) for r in executed)
    median_slip = statistics.median(slips) if slips else None
    mean_slip = statistics.mean(slips) if slips else None
    weighted_slip = (
        sum(s * w for s, w in zip(slips, weights)) / sum(weights)
        if slips and sum(weights) > 0
        else None
    )
    p90_slip = _percentile(slips, 0.90) if slips else None

    planned_shares_actionable = sum(int(r["paper_shares"]) for r in actionable)
    actual_shares_actionable = sum(int(r["actual_shares"]) for r in actionable)

    fill_rate = executed_n / actionable_n if actionable_n else 0.0
    full_fill_rate = (len(filled_rows) + len(chased_rows)) / actionable_n if actionable_n else 0.0
    share_fill_rate = actual_shares_actionable / planned_shares_actionable if planned_shares_actionable else 0.0
    missed_rate = len(missed_rows) / actionable_n if actionable_n else 0.0
    partial_ratio = len(partial_rows) / actionable_n if actionable_n else 0.0
    partial_among_exec = len(partial_rows) / executed_n if executed_n else 0.0
    avg_partial_comp = (
        statistics.mean(r["actual_shares"] / r["paper_shares"] for r in partial_rows)
        if partial_rows
        else None
    )
    chased_rate = len(chased_rows) / actionable_n if actionable_n else 0.0
    skipped_rate = len(skipped_rows) / total_n if total_n else 0.0
    unrecorded_rate = (
        unrecorded_count / total_ref_count if total_ref_count > 0 else 0.0
    )

    # Actual trade drag aggregation
    slip_drag_rmb = sum(float(r["slippage_drag_rmb"]) for r in executed)
    actual_fee_rmb = sum(float(r["actual_fee"]) for r in executed)
    modeled_fee_rmb = sum(float(r["modeled_paper_fee_rmb"]) for r in executed)
    excess_fee_rmb = actual_fee_rmb - modeled_fee_rmb
    cum_total_friction_rmb = slip_drag_rmb + actual_fee_rmb
    cum_excess_drag_rmb = slip_drag_rmb + excess_fee_rmb
    cum_excess_drag_bps_actual = (
        (cum_excess_drag_rmb / total_exec_paper_notional) * 10_000.0
        if total_exec_paper_notional > 0
        else 0.0
    )

    # Normalized 10,000-RMB slot aggregation
    distinct_slots = max(1, len({(r["strategy_id"], r["code"]) for r in actionable})) if actionable else 0
    norm_slip_sum = sum(float(r["norm_slippage_drag_rmb"]) for r in executed)
    norm_actual_fee_sum = sum(float(r["norm_actual_fee_rmb"]) for r in executed)
    norm_excess_fee_sum = sum(float(r["norm_excess_fee_rmb"]) for r in executed)
    norm_excess_sum = norm_slip_sum + norm_excess_fee_sum
    norm_total_friction_sum = norm_slip_sum + norm_actual_fee_sum

    if distinct_slots > 0:
        cum_slip_slot_rmb = norm_slip_sum / distinct_slots
        cum_excess_fee_slot_rmb = norm_excess_fee_sum / distinct_slots
        cum_excess_slot_rmb = norm_excess_sum / distinct_slots
        cum_excess_slot_bps = (cum_excess_slot_rmb / slot_capital) * 10_000.0
        ann_excess_slot_rmb = cum_excess_slot_rmb * ann_factor
        ann_excess_slot_bps = cum_excess_slot_bps * ann_factor
        cum_total_slot_rmb = norm_total_friction_sum / distinct_slots
        cum_total_slot_bps = (cum_total_slot_rmb / slot_capital) * 10_000.0
        ann_total_slot_bps = cum_total_slot_bps * ann_factor
    else:
        cum_slip_slot_rmb = cum_excess_fee_slot_rmb = cum_excess_slot_rmb = 0.0
        cum_excess_slot_bps = ann_excess_slot_rmb = ann_excess_slot_bps = 0.0
        cum_total_slot_rmb = cum_total_slot_bps = ann_total_slot_bps = 0.0

    # Alert threshold flags
    flags: list[dict[str, Any]] = []
    if median_slip is not None and median_slip > thresholds.max_median_slippage_bps:
        flags.append(
            {
                "code": "HIGH_MEDIAN_SLIPPAGE",
                "severity": "red",
                "metric": "median_slippage_bps",
                "value": round(median_slip, 2),
                "threshold": thresholds.max_median_slippage_bps,
                "message": f"中位方向滑点 {median_slip:.2f} bps 超过阈值 {thresholds.max_median_slippage_bps:.1f} bps",
            }
        )
    if actionable_n > 0 and missed_rate > thresholds.max_missed_order_rate:
        flags.append(
            {
                "code": "HIGH_MISSED_ORDER_RATE",
                "severity": "red",
                "metric": "missed_order_rate",
                "value": round(missed_rate, 4),
                "threshold": thresholds.max_missed_order_rate,
                "message": f"漏单率 {missed_rate:.1%} 超过阈值 {thresholds.max_missed_order_rate:.1%}",
            }
        )
    if weighted_slip is not None and weighted_slip > thresholds.max_weighted_slippage_bps:
        flags.append(
            {
                "code": "HIGH_WEIGHTED_SLIPPAGE",
                "severity": "yellow",
                "metric": "notional_weighted_slippage_bps",
                "value": round(weighted_slip, 2),
                "threshold": thresholds.max_weighted_slippage_bps,
                "message": f"金额加权滑点 {weighted_slip:.2f} bps 超过阈值 {thresholds.max_weighted_slippage_bps:.1f} bps",
            }
        )
    if actionable_n > 0 and partial_ratio > thresholds.max_partial_fill_ratio:
        flags.append(
            {
                "code": "HIGH_PARTIAL_FILL_RATIO",
                "severity": "yellow",
                "metric": "partial_fill_ratio",
                "value": round(partial_ratio, 4),
                "threshold": thresholds.max_partial_fill_ratio,
                "message": f"部分成交占比 {partial_ratio:.1%} 超过阈值 {thresholds.max_partial_fill_ratio:.1%}",
            }
        )
    if actionable_n > 0 and chased_rate > thresholds.max_chased_order_rate:
        flags.append(
            {
                "code": "HIGH_CHASED_ORDER_RATE",
                "severity": "yellow",
                "metric": "chased_order_rate",
                "value": round(chased_rate, 4),
                "threshold": thresholds.max_chased_order_rate,
                "message": f"追价成交占比 {chased_rate:.1%} 超过阈值 {thresholds.max_chased_order_rate:.1%}",
            }
        )
    if distinct_slots > 0 and ann_excess_slot_bps > thresholds.max_annualized_drag_bps:
        flags.append(
            {
                "code": "HIGH_ANNUALIZED_DRAG",
                "severity": "yellow",
                "metric": "annualized_excess_drag_bps_per_slot",
                "value": round(ann_excess_slot_bps, 2),
                "threshold": thresholds.max_annualized_drag_bps,
                "message": f"标准化单格年化超额摩擦 {ann_excess_slot_bps:.1f} bps 超过阈值 {thresholds.max_annualized_drag_bps:.1f} bps",
            }
        )

    if any(f["severity"] == "red" for f in flags):
        alert_level = "red"
    elif flags:
        alert_level = "yellow"
    else:
        alert_level = "green"

    all_strategy_keys = sorted(
        {r["strategy_id"] for r in evaluated_rows} | {ref.strategy_id for ref in unrecorded_refs}
    )
    by_strategy = {
        key: _summarize_group(
            [r for r in evaluated_rows if r["strategy_id"] == key],
            unrecorded_count=sum(1 for ref in unrecorded_refs if ref.strategy_id == key),
        )
        for key in all_strategy_keys
    }
    all_code_keys = sorted(
        {r["code"] for r in evaluated_rows} | {ref.code for ref in unrecorded_refs}
    )
    by_code = {
        key: _summarize_group(
            [r for r in evaluated_rows if r["code"] == key],
            unrecorded_count=sum(1 for ref in unrecorded_refs if ref.code == key),
        )
        for key in all_code_keys
    }
    all_action_keys = sorted(
        {r["paper_action"] for r in evaluated_rows} | {ref.paper_action for ref in unrecorded_refs}
    )
    by_action = {
        key: _summarize_group(
            [r for r in evaluated_rows if r["paper_action"] == key],
            unrecorded_count=sum(1 for ref in unrecorded_refs if ref.paper_action == key),
        )
        for key in all_action_keys
    }
    week_bounds_map: dict[str, tuple[str, str]] = {}
    for r in evaluated_rows:
        week_bounds_map[r["week_id"]] = (r["week_start"], r["week_end"])
    for ref in unrecorded_refs:
        wk, ws, we = _iso_week_bounds(ref.trade_day)
        week_bounds_map[wk] = (ws, we)
    by_week: dict[str, dict[str, Any]] = {}
    for wk in sorted(week_bounds_map.keys()):
        ws, we = week_bounds_map[wk]
        grp = _summarize_group(
            [r for r in evaluated_rows if r["week_id"] == wk],
            unrecorded_count=sum(1 for ref in unrecorded_refs if _iso_week_bounds(ref.trade_day)[0] == wk),
        )
        by_week[wk] = {"week_id": wk, "week_start": ws, "week_end": we, **grp}

    wrong_price_total = sum(1 for r in executed if r["is_wrong_price"])
    limit_breach_total = sum(1 for r in executed if r["is_limit_breach"])
    price_anomaly_total = sum(1 for r in executed if r["is_price_anomaly"])

    status_breakdown = {
        "filled": {"label": "完全成交", "count": len(filled_rows)},
        "chased": {"label": "追价成交", "count": len(chased_rows)},
        "partial": {"label": "部分成交", "count": len(partial_rows)},
        "missed": {"label": "明确漏单", "count": len(missed_rows)},
        "skipped_by_user": {"label": "主动放弃", "count": len(skipped_rows)},
        "unrecorded": {"label": "未补录", "count": unrecorded_count},
    }
    anomaly_breakdown = {
        "missed": {"label": "明确漏单", "count": len(missed_rows)},
        "partial": {"label": "部分成交", "count": len(partial_rows)},
        "chased": {"label": "追价成交", "count": len(chased_rows)},
        "wrong_price": {"label": "错价异常", "count": wrong_price_total},
        "limit_breach": {"label": "越限价异常", "count": limit_breach_total},
        "unrecorded": {"label": "未补录", "count": unrecorded_count},
    }

    return {
        "schema_version": 2,
        "summary": {
            "total_records": total_n,
            "actionable_count": actionable_n,
            "executed_count": executed_n,
            "filled_count": len(filled_rows),
            "partial_count": len(partial_rows),
            "chased_count": len(chased_rows),
            "missed_count": len(missed_rows),
            "skipped_by_user_count": len(skipped_rows),
            "wrong_price_count": wrong_price_total,
            "limit_breach_count": limit_breach_total,
            "price_anomaly_count": price_anomaly_total,
            "paper_reference_count": total_ref_count,
            "matched_paper_reference_count": matched_ref_count,
            "unrecorded_count": unrecorded_count,
            "unmatched_paper_references": unrecorded_count,
            "first_trade_day": first_day,
            "last_trade_day": last_day,
            "observed_trading_days": obs_days,
            "annualization_factor": round(ann_factor, 4),
            "annualization_low_sample_warning": low_sample_warn,
        },
        "status_breakdown": status_breakdown,
        "anomaly_breakdown": anomaly_breakdown,
        "slippage": {
            "unit": "bps",
            "sign_convention": "+ = worse than paper fill; - = better than paper fill",
            "count": len(slips),
            "median_bps": round(median_slip, 2) if median_slip is not None else None,
            "mean_bps": round(mean_slip, 2) if mean_slip is not None else None,
            "notional_weighted_bps": round(weighted_slip, 2) if weighted_slip is not None else None,
            "p90_bps": round(p90_slip, 2) if p90_slip is not None else None,
            "min_bps": round(min(slips), 2) if slips else None,
            "max_bps": round(max(slips), 2) if slips else None,
            "buy_count": len(buy_slips),
            "buy_median_bps": round(statistics.median(buy_slips), 2) if buy_slips else None,
            "buy_mean_bps": round(statistics.mean(buy_slips), 2) if buy_slips else None,
            "sell_count": len(sell_slips),
            "sell_median_bps": round(statistics.median(sell_slips), 2) if sell_slips else None,
            "sell_mean_bps": round(statistics.mean(sell_slips), 2) if sell_slips else None,
        },
        "execution_rates": {
            "fill_rate": round(fill_rate, 4),
            "full_fill_rate": round(full_fill_rate, 4),
            "share_fill_rate": round(share_fill_rate, 4),
            "missed_order_rate": round(missed_rate, 4),
            "partial_fill_ratio": round(partial_ratio, 4),
            "partial_among_executed_ratio": round(partial_among_exec, 4),
            "avg_partial_share_ratio": round(avg_partial_comp, 4) if avg_partial_comp is not None else None,
            "chased_order_rate": round(chased_rate, 4),
            "skipped_by_user_rate": round(skipped_rate, 4),
            "unrecorded_reference_rate": round(unrecorded_rate, 4),
        },
        "drag": {
            "actual_trade_basis": {
                "executed_paper_notional_rmb": round(total_exec_paper_notional, 2),
                "executed_actual_notional_rmb": round(total_exec_actual_notional, 2),
                "slippage_drag_rmb": round(slip_drag_rmb, 4),
                "actual_fee_rmb": round(actual_fee_rmb, 4),
                "modeled_paper_fee_rmb": round(modeled_fee_rmb, 4),
                "excess_fee_rmb": round(excess_fee_rmb, 4),
                "cumulative_total_friction_rmb": round(cum_total_friction_rmb, 4),
                "cumulative_excess_drag_rmb": round(cum_excess_drag_rmb, 4),
                "cumulative_excess_drag_bps": round(cum_excess_drag_bps_actual, 2),
                "annualized_excess_drag_rmb": round(cum_excess_drag_rmb * ann_factor, 2),
            },
            "normalized_slot_basis": {
                "slot_capital_rmb": round(slot_capital, 2),
                "distinct_slots": distinct_slots,
                "cumulative_slippage_drag_rmb_per_slot": round(cum_slip_slot_rmb, 4),
                "cumulative_excess_fee_rmb_per_slot": round(cum_excess_fee_slot_rmb, 4),
                "cumulative_excess_drag_rmb_per_slot": round(cum_excess_slot_rmb, 4),
                "cumulative_excess_drag_bps_per_slot": round(cum_excess_slot_bps, 2),
                "annualized_excess_drag_rmb_per_slot": round(ann_excess_slot_rmb, 2),
                "annualized_excess_drag_bps_per_slot": round(ann_excess_slot_bps, 2),
                "cumulative_total_friction_rmb_per_slot": round(cum_total_slot_rmb, 4),
                "cumulative_total_friction_bps_per_slot": round(cum_total_slot_bps, 2),
                "annualized_total_friction_bps_per_slot": round(ann_total_slot_bps, 2),
            },
        },
        "alerts": {
            "alert_level": alert_level,
            "thresholds": asdict(thresholds),
            "flags": flags,
        },
        "by_strategy": by_strategy,
        "by_code": by_code,
        "by_action": by_action,
        "by_week": by_week,
        "unrecorded_orders": [ref.to_dict() for ref in unrecorded_refs],
        "records": evaluated_rows,
    }


def _fmt_bps(val: float | None) -> str:
    return "—" if val is None else f"{val:+.2f} bps"


def _fmt_pct(val: float | None) -> str:
    return "—" if val is None else f"{val:.1%}"


def render_markdown_report(metrics: Mapping[str, Any]) -> str:
    """Render execution deviation summary in clean Chinese Markdown."""
    s = metrics["summary"]
    sb = metrics["status_breakdown"]
    sl = metrics["slippage"]
    er = metrics["execution_rates"]
    da = metrics["drag"]["actual_trade_basis"]
    ds = metrics["drag"]["normalized_slot_basis"]
    al = metrics["alerts"]

    lines = [
        f"# 观潮人工成交偏差统计报告（预警级别：`{al['alert_level'].upper()}`）",
        "",
        f"- 样本区间：`{s['first_trade_day'] or '—'}` 至 `{s['last_trade_day'] or '—'}`"
        f"（观测交易日 `{s['observed_trading_days']}` 天，年化系数 `{s['annualization_factor']:.2f}x`"
        f"{'，⚠️ 样本不足 20 日，年化值仅供参考' if s['annualization_low_sample_warning'] else ''}）",
        f"- 已录记录：`{s['total_records']}`（可执行 `{s['actionable_count']}`｜完全成交 `{s['filled_count']}`"
        f"｜追价成交 `{s['chased_count']}`｜部分成交 `{s['partial_count']}`｜明确漏单 `{s['missed_count']}`"
        f"｜主动放弃 `{s['skipped_by_user_count']}`）；纸面参考单未补录：`{s['unrecorded_count']}`",
        "",
        "## 1. 偏差状态四分类统计（严格区分未补录与漏单/放弃/部分成交）",
        "",
        "| 状态分类 | 状态码 | 笔数 | 口径说明 |",
        "|---|---|---:|---|",
        f"| 未补录 | `unrecorded` | {sb['unrecorded']['count']} | 已导入纸面参考单、尚未补录人工执行结果（不计入漏单率） |",
        f"| 明确漏单 | `missed` | {sb['missed']['count']} | 计划执行但未成交，计入漏单率 `missed_order_rate` |",
        f"| 主动放弃 | `skipped_by_user` | {sb['skipped_by_user']['count']} | 人工主动放弃信号，不计入可执行分母与漏单率 |",
        f"| 部分成交 | `partial` | {sb['partial']['count']} | 仅成交部分股数，计入 `partial_fill_ratio` 与已成交滑点 |",
        f"| 完全/追价成交 | `filled` / `chased` | {sb['filled']['count']} / {sb['chased']['count']} | 足额成交（含追价成交），计入成交率与滑点统计 |",
        "",
        "## 2. 核心执行质量指标",
        "",
        "| 维度 | 指标 | 数值 |",
        "|---|---|---:|",
        f"| 方向滑点（+为劣于纸面） | 中位滑点 / 均值滑点 | {_fmt_bps(sl['median_bps'])} / {_fmt_bps(sl['mean_bps'])} |",
        f"| 方向滑点 | 金额加权滑点 / P90 / 最差 | {_fmt_bps(sl['notional_weighted_bps'])} / {_fmt_bps(sl['p90_bps'])} / {_fmt_bps(sl['max_bps'])} |",
        f"| 分方向中位滑点 | 买入 ({sl['buy_count']}笔) / 卖出 ({sl['sell_count']}笔) | {_fmt_bps(sl['buy_median_bps'])} / {_fmt_bps(sl['sell_median_bps'])} |",
        f"| 成交率 | 订单成交率 / 完全成交率 / 份数成交率 | {_fmt_pct(er['fill_rate'])} / {_fmt_pct(er['full_fill_rate'])} / {_fmt_pct(er['share_fill_rate'])} |",
        f"| 偏差结构 | 漏单率 / 部分成交占比 / 追价占比 / 主动放弃率 | {_fmt_pct(er['missed_order_rate'])} / {_fmt_pct(er['partial_fill_ratio'])} / {_fmt_pct(er['chased_order_rate'])} / {_fmt_pct(er['skipped_by_user_rate'])} |",
        f"| 实际成交拖累 | 累计超额拖累（滑点+超额费） | {da['cumulative_excess_drag_rmb']:+.2f} 元（{_fmt_bps(da['cumulative_excess_drag_bps'])}） |",
        f"| 实际成交拆分 | 价格滑点 / 实付费用 / 纸面模拟费 | {da['slippage_drag_rmb']:+.2f} 元 / {da['actual_fee_rmb']:.2f} 元 / {da['modeled_paper_fee_rmb']:.2f} 元 |",
        f"| 标准化 {ds['slot_capital_rmb']:,.0f} 元单格 | 累计单格超额拖累（{ds['distinct_slots']} 格均值） | {ds['cumulative_excess_drag_rmb_per_slot']:+.2f} 元（{_fmt_bps(ds['cumulative_excess_drag_bps_per_slot'])}） |",
        f"| 标准化 {ds['slot_capital_rmb']:,.0f} 元单格 | 估算年化单格超额拖累 | {ds['annualized_excess_drag_rmb_per_slot']:+.2f} 元（{_fmt_bps(ds['annualized_excess_drag_bps_per_slot'])}） |",
        "",
        "## 3. 阈值告警检查",
        "",
    ]

    if not al["flags"]:
        lines.append("- ✅ 全部执行质量指标均在阈值内（中位滑点 ≤ 阈值且漏单率 ≤ 阈值）。")
    else:
        for flag in al["flags"]:
            icon = "🔴" if flag["severity"] == "red" else "🟡"
            lines.append(f"- {icon} `{flag['code']}`：{flag['message']}")

    if metrics["by_strategy"]:
        lines.extend(
            [
                "",
                "## 4. 按策略拆分",
                "",
                "| 策略 | 可执行 | 成交率 | 漏单率 | 部分成交 | 主动放弃 | 未补录 | 中位滑点 | 滑点拖累(元) |",
                "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
            ]
        )
        for sid, grp in metrics["by_strategy"].items():
            lines.append(
                f"| `{sid}` | {grp['actionable_count']} | {_fmt_pct(grp['fill_rate'])} "
                f"| {_fmt_pct(grp['missed_order_rate'])} | {grp['partial_count']} "
                f"| {grp['skipped_by_user_count']} | {grp['unrecorded_count']} "
                f"| {_fmt_bps(grp['median_slippage_bps'])} | {grp['slippage_drag_rmb']:+.2f} |"
            )

    if metrics["by_code"]:
        lines.extend(
            [
                "",
                "## 5. 按标的拆分",
                "",
                "| 代码 | 可执行 | 成交率 | 漏单率 | 未补录 | 中位滑点 | 滑点拖累(元) |",
                "|---|---:|---:|---:|---:|---:|---:|",
            ]
        )
        for cd, grp in metrics["by_code"].items():
            lines.append(
                f"| `{cd}` | {grp['actionable_count']} | {_fmt_pct(grp['fill_rate'])} "
                f"| {_fmt_pct(grp['missed_order_rate'])} | {grp['unrecorded_count']} "
                f"| {_fmt_bps(grp['median_slippage_bps'])} | {grp['slippage_drag_rmb']:+.2f} |"
            )

    lines.append("")
    lines.append("> 注：本台账严格脱敏，不包含券商账号或个人总资产；仅供小额实盘前/试运行期间核对纸面与人工成交偏差。")
    return "\n".join(lines) + "\n"


def _sanitize_weekly_group(
    grp: Mapping[str, Any],
    *,
    paper_reference_count: int = 0,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    act_n = int(grp["actionable_count"])
    out: dict[str, Any] = {}
    if extra:
        out.update(extra)
    out.update(
        {
            "paper_reference_count": int(paper_reference_count),
            "total_records": int(grp["total_records"]),
            "actionable_count": act_n,
            "executed_count": int(grp["executed_count"]),
            "missed_count": int(grp["missed_count"]),
            "partial_count": int(grp["partial_count"]),
            "chased_count": int(grp["chased_count"]),
            "skipped_by_user_count": int(grp["skipped_by_user_count"]),
            "unrecorded_count": int(grp["unrecorded_count"]),
            "wrong_price_count": int(grp["wrong_price_count"]),
            "limit_breach_count": int(grp["limit_breach_count"]),
            "price_anomaly_count": int(grp["price_anomaly_count"]),
            "fill_rate": grp["fill_rate"] if act_n > 0 else None,
            "missed_order_rate": grp["missed_order_rate"] if act_n > 0 else None,
            "median_slippage_bps": grp["median_slippage_bps"],
            "weighted_slippage_bps": grp["weighted_slippage_bps"],
        }
    )
    return out


def _is_demo_synthetic_batch(batch_id: str) -> bool:
    low = str(batch_id or "").strip().lower()
    return low in {"demo", "synthetic", "demo_synthetic"} or low.startswith(
        ("demo-", "demo_", "synthetic-", "synthetic_")
    )


def build_demo_weekly_dataset() -> tuple[list[PaperReferenceOrder], list[ExecutionRecord]]:
    """Build a deterministic 2-week synthetic dataset for offline weekly report demo."""
    raw_refs = [
        ("2027-01-04", "Q003_NAIVE_MA40_CAP", 3, "588170", "buy", "open_buy", 1.250, 3000, 0, None),
        ("2027-01-05", "Q004_LEFT_D_BATCH", 2, "512480", "buy", "limit_buy", 1.000, 2000, 0, 1.000),
        ("2027-01-06", "Q005_MOMENTUM_ROTATION", 1, "515980", "buy", "open_buy", 1.200, 2500, 0, None),
        ("2027-01-07", "Q004_LEFT_D_BATCH", 2, "512480", "sell", "limit_sell", 1.050, 2000, 0, 1.050),
        ("2027-01-08", "Q003_NAIVE_MA40_CAP", 3, "510300", "buy", "open_buy", 4.000, 1000, 0, None),
        ("2027-01-11", "Q003_NAIVE_MA40_CAP", 3, "588170", "sell", "open_sell", 1.280, 3000, 0, None),
        ("2027-01-12", "Q005_MOMENTUM_ROTATION", 1, "515980", "sell", "limit_sell", 1.240, 2500, 0, 1.240),
        ("2027-01-13", "Q004_LEFT_D_BATCH", 2, "588170", "buy", "limit_buy", 1.220, 2000, 0, 1.220),
    ]
    refs: list[PaperReferenceOrder] = []
    for td, sid, rv, cd, side, action, price, shares, seq, lp in raw_refs:
        ook = f"demo-2027:{td}:{sid}:v{rv}:{cd}"
        refs.append(
            PaperReferenceOrder(
                import_key=_make_import_key(
                    batch_id="demo-2027",
                    strategy_id=sid,
                    rule_version=rv,
                    trade_day=td,
                    code=cd,
                    side=side,
                    paper_action=action,
                    origin_order_key=ook,
                    fill_seq=seq,
                ),
                trade_day=td,
                batch_id="demo-2027",
                strategy_id=sid,
                rule_version=rv,
                code=cd,
                side=side,
                paper_action=action,
                origin_order_key=ook,
                fill_seq=seq,
                paper_price=price,
                paper_shares=shares,
                paper_fee=estimate_paper_fee(price * shares, side, cd),
                source_kind="demo_synthetic",
                imported_at="2027-01-15T20:00:00+08:00",
                limit_price=lp,
            ).validated()
        )

    specs: list[tuple[int, str, float | None, int, float]] = [
        (0, "filled", 1.251, 3000, 0.38),   # +8.0 bps normal
        (1, "chased", 1.007, 2000, 0.20),   # +70.0 bps -> limit_breach + wrong_price + chased
        (2, "partial", 1.201, 1500, 0.18),  # +8.33 bps partial
        (3, "filled", 1.051, 2000, 0.21),   # -9.52 bps favorable sell
        (4, "missed", None, 0, 0.0),        # missed
        (5, "filled", 1.278, 3000, 0.38),   # +15.63 bps normal sell
        (6, "skipped_by_user", None, 0, 0.0),  # skipped_by_user
        # index 7 left unrecorded
    ]
    recs: list[ExecutionRecord] = []
    for idx, status, ap, ash, afee in specs:
        ref = refs[idx]
        recs.append(
            ExecutionRecord(
                trade_day=ref.trade_day,
                batch_id=ref.batch_id,
                strategy_id=ref.strategy_id,
                rule_version=ref.rule_version,
                code=ref.code,
                side=ref.side,
                paper_action=ref.paper_action,
                origin_order_key=ref.origin_order_key,
                fill_seq=ref.fill_seq,
                ref_import_key=ref.import_key,
                paper_price=ref.paper_price,
                paper_shares=ref.paper_shares,
                paper_fee=ref.paper_fee,
                actual_status=status,
                actual_price=ap,
                actual_shares=ash,
                actual_fee=afee,
                created_at="2027-01-15T20:05:00+08:00",
                limit_price=ref.limit_price,
            ).normalized()
        )
    return refs, recs


def build_weekly_deviation_report(
    records: Sequence[ExecutionRecord],
    *,
    paper_references: Sequence[PaperReferenceOrder] | None = None,
    source_mode: str = "readonly_ledger",
    thresholds: DeviationThresholds = DeviationThresholds(),
    span_trading_days: int | None = None,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """Build a strictly sanitized weekly deviation report (no account/name/wealth/holding/credentials)."""
    source_mode = _validate_source_mode(source_mode)

    normalized = [r.normalized() for r in records]
    seen_record_ids: set[str] = set()
    for rec in normalized:
        if rec.record_id in seen_record_ids:
            raise ValueError("存在重复记录编号 record_id，拒绝静默覆盖明细")
        seen_record_ids.add(rec.record_id)

    refs = [ref.validated() for ref in paper_references] if paper_references is not None else []
    if source_mode == "readonly_ledger":
        if any(ref.source_kind == "demo_synthetic" or _is_demo_synthetic_batch(ref.batch_id) for ref in refs) or any(
            _is_demo_synthetic_batch(rec.batch_id) for rec in normalized
        ):
            raise ValueError("演示或合成数据禁止声明为 readonly_ledger")

    metrics = compute_metrics(
        normalized,
        thresholds=thresholds,
        span_trading_days=span_trading_days,
        paper_references=refs if paper_references is not None else None,
    )

    matched_by_ref: dict[str, ExecutionRecord] = {}
    unrecorded_refs: list[PaperReferenceOrder] = []
    if paper_references is not None:
        matched_by_ref, unrecorded_refs = match_paper_references(refs, normalized)
    matched_rec_ids = {rec.record_id for rec in matched_by_ref.values()}

    eval_by_rec_id: dict[str, dict[str, Any]] = {}
    for row in metrics["records"]:
        rid = str(row["record_id"])
        if rid in eval_by_rec_id:
            raise ValueError("存在重复记录编号 record_id，拒绝静默覆盖明细")
        eval_by_rec_id[rid] = row
    reconciliation: list[dict[str, Any]] = []
    unmatched_actual_count = 0

    for ref in refs:
        wk, _, _ = _iso_week_bounds(ref.trade_day)
        rec = matched_by_ref.get(ref.import_key)
        if rec is not None:
            ev = eval_by_rec_id[rec.record_id]
            reconciliation.append(
                {
                    "trade_day": ref.trade_day,
                    "week_id": wk,
                    "strategy_id": ref.strategy_id,
                    "code": ref.code,
                    "side": ref.side,
                    "paper_action": ref.paper_action,
                    "match_status": "matched",
                    "actual_status": rec.actual_status,
                    "slippage_bps": ev["slippage_bps"],
                    "anomalies": list(ev["anomalies"]),
                }
            )
        else:
            reconciliation.append(
                {
                    "trade_day": ref.trade_day,
                    "week_id": wk,
                    "strategy_id": ref.strategy_id,
                    "code": ref.code,
                    "side": ref.side,
                    "paper_action": ref.paper_action,
                    "match_status": "unrecorded",
                    "actual_status": "unrecorded",
                    "slippage_bps": None,
                    "anomalies": ["unrecorded"],
                }
            )

    for rec in normalized:
        if paper_references is not None and rec.record_id in matched_rec_ids:
            continue
        ev = eval_by_rec_id[rec.record_id]
        wk = ev["week_id"]
        is_unmatched = paper_references is not None
        if is_unmatched:
            unmatched_actual_count += 1
        anoms = list(ev["anomalies"])
        if is_unmatched:
            anoms.append("unmatched_actual")
        reconciliation.append(
            {
                "trade_day": rec.trade_day,
                "week_id": wk,
                "strategy_id": rec.strategy_id,
                "code": rec.code,
                "side": rec.side,
                "paper_action": rec.paper_action,
                "match_status": "unmatched_actual" if is_unmatched else "recorded_no_ref",
                "actual_status": rec.actual_status,
                "slippage_bps": ev["slippage_bps"],
                "anomalies": anoms,
            }
        )

    reconciliation.sort(key=lambda x: (x["trade_day"], x["strategy_id"], x["code"], x["side"], x["match_status"]))

    all_days = [r.trade_day for r in normalized] + [ref.trade_day for ref in refs]
    from_day = min(all_days) if all_days else ""
    to_day = max(all_days) if all_days else ""
    ref_count_by_week: dict[str, int] = {}
    ref_count_by_strategy: dict[str, int] = {}
    ref_count_by_code: dict[str, int] = {}
    for ref in refs:
        wk, _, _ = _iso_week_bounds(ref.trade_day)
        ref_count_by_week[wk] = ref_count_by_week.get(wk, 0) + 1
        ref_count_by_strategy[ref.strategy_id] = ref_count_by_strategy.get(ref.strategy_id, 0) + 1
        ref_count_by_code[ref.code] = ref_count_by_code.get(ref.code, 0) + 1

    by_week_sanitized: dict[str, dict[str, Any]] = {}
    for wk, grp in metrics["by_week"].items():
        by_week_sanitized[wk] = _sanitize_weekly_group(
            grp,
            paper_reference_count=ref_count_by_week.get(wk, 0),
            extra={"week_id": grp["week_id"], "week_start": grp["week_start"], "week_end": grp["week_end"]},
        )
    by_strategy_sanitized = {
        sid: _sanitize_weekly_group(grp, paper_reference_count=ref_count_by_strategy.get(sid, 0))
        for sid, grp in metrics["by_strategy"].items()
    }
    by_code_sanitized = {
        cd: _sanitize_weekly_group(grp, paper_reference_count=ref_count_by_code.get(cd, 0))
        for cd, grp in metrics["by_code"].items()
    }

    s = metrics["summary"]
    sl = metrics["slippage"]
    er = metrics["execution_rates"]
    al = metrics["alerts"]
    is_simulated = source_mode == "demo_synthetic"
    has_actual_records = s["total_records"] > 0
    has_executed_fills = s["executed_count"] > 0
    has_live_fills = (not is_simulated) and has_executed_fills
    actionable_n = s["actionable_count"]

    if is_simulated:
        if not has_actual_records:
            status_banner = "离线合成演练：尚无对账记录（非实盘）"
        elif not has_executed_fills:
            status_banner = f"离线合成演练：已有模拟记录 {s['total_records']} 笔，无成交记录（非实盘）"
        else:
            status_banner = (
                f"离线合成演练：已有模拟记录 {s['total_records']} 笔，模拟成交 {s['executed_count']} 笔"
                f"（非实盘，预警级别：{al['alert_level'].upper()}）"
            )
    else:
        if not has_actual_records:
            status_banner = ZERO_LIVE_FILLS_BANNER
        elif not has_executed_fills:
            status_banner = (
                f"已有实盘对账记录 {s['total_records']} 笔，但尚无已成交记录"
                f"（预警级别：{al['alert_level'].upper()}）"
            )
        else:
            status_banner = (
                f"已对账实盘记录 {s['total_records']} 笔，其中已成交 {s['executed_count']} 笔"
                f"（预警级别：{al['alert_level'].upper()}）"
            )

    anomaly_breakdown = {
        **metrics["anomaly_breakdown"],
        "unmatched_actual": {"label": "未匹配纸面参考单", "count": unmatched_actual_count},
    }

    report: dict[str, Any] = {
        "schema_version": 1,
        "report_kind": "weekly_deviation_sanitized",
        "source_mode": source_mode,
        "is_simulated": is_simulated,
        "generated_at": generated_at or _now_iso(),
        "sanitized": True,
        "has_actual_records": has_actual_records,
        "has_executed_fills": has_executed_fills,
        "has_live_fills": has_live_fills,
        "status_banner": status_banner,
        "week_range": {
            "from_day": from_day,
            "to_day": to_day,
            "weeks": sorted(by_week_sanitized.keys()),
            "observed_trading_days": s["observed_trading_days"],
        },
        "summary": {
            "paper_reference_count": s["paper_reference_count"],
            "matched_reference_count": s["matched_paper_reference_count"],
            "unrecorded_count": s["unrecorded_count"],
            "total_actual_records": s["total_records"],
            "actionable_count": actionable_n,
            "executed_count": s["executed_count"],
            "filled_count": s["filled_count"],
            "chased_count": s["chased_count"],
            "partial_count": s["partial_count"],
            "missed_count": s["missed_count"],
            "skipped_by_user_count": s["skipped_by_user_count"],
            "unmatched_actual_count": unmatched_actual_count,
            "fill_rate": er["fill_rate"] if actionable_n > 0 else None,
            "full_fill_rate": er["full_fill_rate"] if actionable_n > 0 else None,
            "missed_order_rate": er["missed_order_rate"] if actionable_n > 0 else None,
            "partial_fill_ratio": er["partial_fill_ratio"] if actionable_n > 0 else None,
            "chased_order_rate": er["chased_order_rate"] if actionable_n > 0 else None,
            "skipped_by_user_rate": er["skipped_by_user_rate"] if has_actual_records else None,
            "median_slippage_bps": sl["median_bps"],
            "mean_slippage_bps": sl["mean_bps"],
            "weighted_slippage_bps": sl["notional_weighted_bps"],
            "p90_slippage_bps": sl["p90_bps"],
            "max_slippage_bps": sl["max_bps"],
            "wrong_price_count": s["wrong_price_count"],
            "limit_breach_count": s["limit_breach_count"],
            "price_anomaly_count": s["price_anomaly_count"],
            "alert_level": al["alert_level"],
        },
        "anomaly_breakdown": anomaly_breakdown,
        "alert_flags": list(al["flags"]),
        "by_week": by_week_sanitized,
        "by_strategy": by_strategy_sanitized,
        "by_code": by_code_sanitized,
        "reconciliation": reconciliation,
    }

    audit = audit_sanitized_output(report)
    if not audit["ok"]:
        raise RuntimeError(f"周报脱敏自检失败: {audit['findings']}")
    return report


def render_weekly_markdown(weekly_report: Mapping[str, Any]) -> str:
    """Render sanitized weekly deviation report as clean Chinese Markdown."""
    pre_audit = audit_sanitized_output(weekly_report)
    if not pre_audit["ok"]:
        raise RuntimeError(f"周报脱敏自检失败: {pre_audit['findings']}")

    src_mode = _validate_source_mode(weekly_report["source_mode"])
    is_simulated = src_mode == "demo_synthetic"
    src_label = "离线合成演练" if is_simulated else "只读本地前瞻台账对照"
    wr = weekly_report["week_range"]
    s = weekly_report["summary"]
    ab = weekly_report["anomaly_breakdown"]
    flags = weekly_report["alert_flags"]
    weeks_str = "、".join(wr["weeks"]) if wr["weeks"] else "—"
    has_actual_records = bool(weekly_report.get("has_actual_records", int(s["total_actual_records"]) > 0))
    has_executed_fills = bool(weekly_report.get("has_executed_fills", int(s["executed_count"]) > 0))
    has_live_fills = bool(weekly_report["has_live_fills"])

    lines = [
        f"# 观潮周度成交偏差脱敏报告（预警级别：`{str(s['alert_level']).upper()}`）",
        "",
        f"- 来源模式：`{src_mode}`（{src_label}）",
        f"- 状态摘要：**{weekly_report['status_banner']}**",
        f"- 周区间：`{wr['from_day'] or '—'}` 至 `{wr['to_day'] or '—'}`（周次：`{weeks_str}`）",
        "- 脱敏口径：仅输出策略编号、标的代码、周区间、笔数、基点滑点、漏单率与异常分类；"
        "不含账户号、姓名、总资金、具体持仓金额或券商凭据。",
        "",
    ]

    if is_simulated:
        if not has_executed_fills:
            lines.extend(
                [
                    f"> **离线合成演练（非实盘）**。当前仅有模拟对账记录 `{s['total_actual_records']}` 笔、"
                    f"模拟成交 `0` 笔（纸面参考单 `{s['paper_reference_count']}` 笔，未补录 `{s['unrecorded_count']}` 笔），"
                    "不计入真实实盘成交。",
                    "",
                ]
            )
        else:
            lines.extend(
                [
                    f"> **离线合成演练（非实盘）**。本报告基于合成演练数据（模拟成交 `{s['executed_count']}` 笔），"
                    "不代表真实实盘成交（`has_live_fills=false`）。",
                    "",
                ]
            )
    elif not has_actual_records:
        lines.extend(
            [
                f"> **{ZERO_LIVE_FILLS_BANNER}**。当前已对照纸面参考单 `{s['paper_reference_count']}` 笔，"
                f"未补录 `{s['unrecorded_count']}` 笔；待导入实盘成交记录后生成滑点与漏单率统计。",
                "",
            ]
        )
    elif not has_live_fills:
        lines.extend(
            [
                f"> **尚无实盘已成交记录**。当前已有对账记录 `{s['total_actual_records']}` 笔（已成交 `0` 笔，"
                f"明确漏单 `{s['missed_count']}` 笔，主动放弃 `{s['skipped_by_user_count']}` 笔），不计为已成交。",
                "",
            ]
        )

    lines.extend(
        [
            "## 1. 核心偏差汇总",
            "",
            "| 指标 | 数值 |",
            "|---|---:|",
            f"| 纸面参考单笔数 / 已匹配 / 未补录 | {s['paper_reference_count']} / {s['matched_reference_count']} / {s['unrecorded_count']} |",
            f"| 对账记录笔数（可执行 / 已成交） | {s['total_actual_records']}（{s['actionable_count']} / {s['executed_count']}） |",
            f"| 成交率 / 漏单率 | {_fmt_pct(s['fill_rate'])} / {_fmt_pct(s['missed_order_rate'])} |",
            f"| 中位滑点 / 加权滑点 / P90 | {_fmt_bps(s['median_slippage_bps'])} / {_fmt_bps(s['weighted_slippage_bps'])} / {_fmt_bps(s['p90_slippage_bps'])} |",
            f"| 错价笔数 / 越限价笔数 / 价格异常合计 | {s['wrong_price_count']} / {s['limit_breach_count']} / {s['price_anomaly_count']} |",
            "",
            "## 2. 异常分类统计",
            "",
            "| 异常分类 | 代码 | 笔数 |",
            "|---|---|---:|",
        ]
    )
    for code_key in ("missed", "partial", "chased", "wrong_price", "limit_breach", "unrecorded", "unmatched_actual"):
        item = ab.get(code_key, {"label": code_key, "count": 0})
        lines.append(f"| {item['label']} | `{code_key}` | {item['count']} |")

    if weekly_report["by_week"]:
        lines.extend(
            [
                "",
                "## 3. 按周分段汇总",
                "",
                "| 周次 | 周区间 | 参考单 | 可执行 | 成交率 | 漏单率 | 中位滑点 | 错价/越限价 | 未补录 |",
                "|---|---|---:|---:|---:|---:|---:|---:|---:|",
            ]
        )
        for wk, grp in weekly_report["by_week"].items():
            lines.append(
                f"| `{wk}` | `{grp['week_start']} ~ {grp['week_end']}` | {grp['paper_reference_count']} "
                f"| {grp['actionable_count']} | {_fmt_pct(grp['fill_rate'])} | {_fmt_pct(grp['missed_order_rate'])} "
                f"| {_fmt_bps(grp['median_slippage_bps'])} | {grp['wrong_price_count']}/{grp['limit_breach_count']} "
                f"| {grp['unrecorded_count']} |"
            )

    if weekly_report["by_strategy"]:
        lines.extend(
            [
                "",
                "## 4. 按策略汇总",
                "",
                "| 策略编号 | 参考单 | 可执行 | 成交率 | 漏单率 | 中位滑点 | 错价/越限价 | 未补录 |",
                "|---|---:|---:|---:|---:|---:|---:|---:|",
            ]
        )
        for sid, grp in weekly_report["by_strategy"].items():
            lines.append(
                f"| `{sid}` | {grp['paper_reference_count']} | {grp['actionable_count']} "
                f"| {_fmt_pct(grp['fill_rate'])} | {_fmt_pct(grp['missed_order_rate'])} "
                f"| {_fmt_bps(grp['median_slippage_bps'])} | {grp['wrong_price_count']}/{grp['limit_breach_count']} "
                f"| {grp['unrecorded_count']} |"
            )

    if weekly_report["by_code"]:
        lines.extend(
            [
                "",
                "## 5. 按标的汇总",
                "",
                "| 标的代码 | 参考单 | 可执行 | 成交率 | 漏单率 | 中位滑点 | 错价/越限价 | 未补录 |",
                "|---|---:|---:|---:|---:|---:|---:|---:|",
            ]
        )
        for cd, grp in weekly_report["by_code"].items():
            lines.append(
                f"| `{cd}` | {grp['paper_reference_count']} | {grp['actionable_count']} "
                f"| {_fmt_pct(grp['fill_rate'])} | {_fmt_pct(grp['missed_order_rate'])} "
                f"| {_fmt_bps(grp['median_slippage_bps'])} | {grp['wrong_price_count']}/{grp['limit_breach_count']} "
                f"| {grp['unrecorded_count']} |"
            )

    if weekly_report["reconciliation"]:
        lines.extend(
            [
                "",
                "## 6. 逐笔脱敏对账明细",
                "",
                "| 交易日 | 周次 | 策略编号 | 标的 | 方向 | 指令 | 对账状态 | 实盘状态 | 滑点 | 异常分类 |",
                "|---|---|---|---|---|---|---|---|---:|---|",
            ]
        )
        for row in weekly_report["reconciliation"]:
            anom_txt = ", ".join(row["anomalies"]) if row["anomalies"] else "—"
            lines.append(
                f"| `{row['trade_day']}` | `{row['week_id']}` | `{row['strategy_id']}` | `{row['code']}` "
                f"| `{row['side']}` | `{row['paper_action']}` | `{row['match_status']}` | `{row['actual_status']}` "
                f"| {_fmt_bps(row['slippage_bps'])} | {anom_txt} |"
            )

    lines.extend(["", "## 7. 阈值告警检查", ""])
    if not flags:
        lines.append("- 当前无超阈值告警。")
    else:
        for flag in flags:
            lines.append(f"- [{str(flag['severity']).upper()}] `{flag['code']}`：{flag['message']}")

    md_text = "\n".join(lines) + "\n"
    audit = audit_sanitized_output(weekly_report, md_text)
    if not audit["ok"]:
        raise RuntimeError(f"周报 Markdown 脱敏自检失败: {audit['findings']}")
    return md_text


def _resolve_weekly_output_targets(
    *,
    out_dir: Path | None = None,
    out_json: Path | None = None,
    out_md: Path | None = None,
) -> dict[str, Path]:
    targets: dict[str, Path] = {}
    json_path = out_json if out_json is not None else (out_dir / "weekly_deviation.json" if out_dir is not None else None)
    md_path = out_md if out_md is not None else (out_dir / "weekly_deviation.md" if out_dir is not None else None)
    if json_path is not None:
        targets["json"] = Path(json_path)
    if md_path is not None:
        targets["markdown"] = Path(md_path)
    return targets


def export_weekly_report(
    weekly_report: Mapping[str, Any],
    *,
    out_dir: Path | None = None,
    out_json: Path | None = None,
    out_md: Path | None = None,
    input_paths: Sequence[Path | str] = (),
) -> dict[str, str]:
    """Atomically write sanitized `weekly_deviation.json` and `weekly_deviation.md` with anti-overwrite guards."""
    targets = _resolve_weekly_output_targets(out_dir=out_dir, out_json=out_json, out_md=out_md)
    validate_output_paths(
        output_paths=targets,
        input_paths=input_paths,
        allow_sqlite_output=False,
        out_dir=out_dir,
    )
    md_text = render_weekly_markdown(weekly_report)
    json_text = json.dumps(weekly_report, ensure_ascii=False, indent=2) + "\n"
    audit = audit_sanitized_output(weekly_report, md_text)
    if not audit["ok"]:
        raise RuntimeError("周报导出脱敏自检失败，已拒绝写出")

    written: dict[str, str] = {}
    if "json" in targets:
        _atomic_write(targets["json"], json_text)
        written["json"] = "weekly_deviation.json"
    if "markdown" in targets:
        _atomic_write(targets["markdown"], md_text)
        written["markdown"] = "weekly_deviation.md"
    return written


def _atomic_write(path: Path, text: str) -> None:
    target = Path(path)
    if target.exists() and target.is_dir():
        raise ValueError("输出目标指向目录，已拒绝写入")
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(target.parent),
            prefix=".weekly-deviation.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = Path(fh.name)
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


class _SanitizedArgumentParser(argparse.ArgumentParser):
    """ArgumentParser that never echoes raw user values or filesystem paths in error messages."""

    def error(self, message: str) -> None:  # type: ignore[override]
        cleaned = re.sub(r"invalid choice: '[^']*'", "invalid choice: <redacted>", message)
        cleaned = re.sub(r"invalid [A-Za-z0-9_]+ value: '[^']*'", "invalid value: <redacted>", cleaned)
        cleaned = sanitize_note(cleaned, max_len=160)
        self.exit(2, f"{self.prog}: error: {cleaned}\n")


def build_parser() -> argparse.ArgumentParser:
    parser = _SanitizedArgumentParser(description="观潮纸面信号 vs 人工实盘成交偏差离线台账")
    parser.add_argument(
        "--ledger",
        type=Path,
        default=DEFAULT_LEDGER_PATH,
        help="台账路径（默认 git-ignored data/execution_deviation.sqlite，亦支持 .jsonl）",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    rec = sub.add_parser("record", help="追加一条人工成交对照记录")
    rec.add_argument("--trade-day", required=True, help="交易日 YYYY-MM-DD")
    rec.add_argument("--strategy-id", required=True, help="策略 ID（如 Q003_NAIVE_MA40_CAP）")
    rec.add_argument("--code", required=True, help="证券代码（如 588170）")
    rec.add_argument("--side", required=True, choices=("buy", "sell"))
    rec.add_argument("--batch-id", default="", help="可选：前瞻验证批次 ID")
    rec.add_argument("--rule-version", type=int, default=None, help="可选：策略规则版本号")
    rec.add_argument("--origin-order-key", default="", help="可选：原始订单/结算键")
    rec.add_argument("--fill-seq", type=int, default=None, help="可选：同单成交序号（0起）")
    rec.add_argument("--ref-key", default="", help="可选：已导入纸面参考单的精确 import_key")
    rec.add_argument("--paper-action", default=None, help="纸面指令（缺省时可从已导入参考单回填）")
    rec.add_argument("--paper-price", type=float, default=None, help="纸面成交价（缺省时从参考单回填）")
    rec.add_argument("--limit-price", type=float, default=None, help="可选：委托限价（缺省时从参考单回填）")
    rec.add_argument("--paper-shares", type=int, default=None, help="纸面股数（缺省时从参考单回填）")
    rec.add_argument("--paper-fee", type=float, default=None, help="可选：纸面模拟费用")
    rec.add_argument(
        "--actual-status",
        required=True,
        choices=("filled", "partial", "missed", "chased", "skipped_by_user"),
    )
    rec.add_argument("--actual-price", type=float, default=None)
    rec.add_argument("--actual-shares", type=int, default=0)
    rec.add_argument("--actual-fee", type=float, default=0.0)
    rec.add_argument("--note", default="", help="脱敏备注（严禁填写账号或总资产）")

    imp = sub.add_parser("import-paper", help="只读导入纸面前瞻/回放订单作为对照参考")
    imp.add_argument("--source", type=Path, required=True, help="paper_forward.sqlite / replay JSON / JSONL 路径")
    imp.add_argument(
        "--source-kind",
        choices=("auto", "sqlite_settlements", "sqlite_plans", "json", "jsonl"),
        default="auto",
    )
    imp.add_argument("--batch-id", default=None)
    imp.add_argument("--strategy-id", default=None)
    imp.add_argument("--code", default=None)
    imp.add_argument("--from-day", default=None)
    imp.add_argument("--to-day", default=None)

    imp_act = sub.add_parser("import-actuals", help="从 CSV/JSON/JSONL 批量校验并幂等导入人工成交记录")
    imp_act.add_argument("--source", type=Path, required=True, help="包含人工成交记录的 .csv / .json / .jsonl 文件")
    imp_act.add_argument("--dry-run", action="store_true", help="仅校验匹配与重复/冲突，不写入台账")

    rep = sub.add_parser("report", help="统计滑点、成交率、拖累与阈值告警")
    rep.add_argument("--batch-id", default=None)
    rep.add_argument("--strategy-id", default=None)
    rep.add_argument("--code", default=None)
    rep.add_argument("--from-day", default=None)
    rep.add_argument("--to-day", default=None)
    rep.add_argument("--slot-capital", type=float, default=DEFAULT_SLOT_CAPITAL)
    rep.add_argument("--span-trading-days", type=int, default=None)
    rep.add_argument("--max-median-slippage-bps", type=float, default=30.0)
    rep.add_argument("--max-missed-rate", type=float, default=0.15)
    rep.add_argument("--format", choices=("markdown", "json"), default="markdown")
    rep.add_argument("--out", type=Path, default=None, help="可选：写出报告文件")

    wk = sub.add_parser("weekly-report", help="导出严格脱敏周报（weekly_deviation.json 与 weekly_deviation.md）")
    wk.add_argument("--paper-ledger", type=Path, default=None, help="可选：直接只读（?mode=ro）读取本地 paper_forward.sqlite")
    wk.add_argument(
        "--paper-source-kind",
        choices=("sqlite_settlements", "sqlite_plans"),
        default="sqlite_settlements",
        help="只读前瞻台账表口径（默认 sqlite_settlements）",
    )
    wk.add_argument("--actuals", type=Path, default=None, help="可选：直接对账的外部 CSV/JSON/JSONL 成交文件（不落盘）")
    wk.add_argument("--demo", action="store_true", help="运行内置离线合成双周演练（标记 demo_synthetic）")
    wk.add_argument(
        "--source-mode",
        choices=("auto", "readonly_ledger", "demo_synthetic"),
        default="auto",
        help="来源模式标记（默认 auto：--demo 为 demo_synthetic，其余为 readonly_ledger）",
    )
    wk.add_argument("--batch-id", default=None)
    wk.add_argument("--strategy-id", default=None)
    wk.add_argument("--code", default=None)
    wk.add_argument("--from-day", default=None)
    wk.add_argument("--to-day", default=None)
    wk.add_argument("--span-trading-days", type=int, default=None)
    wk.add_argument("--wrong-price-bps", type=float, default=DEFAULT_WRONG_PRICE_BPS)
    wk.add_argument("--max-median-slippage-bps", type=float, default=30.0)
    wk.add_argument("--max-missed-rate", type=float, default=0.15)
    wk.add_argument("--out-dir", type=Path, default=None, help="输出目录（写入 weekly_deviation.json 与 weekly_deviation.md）")
    wk.add_argument("--out-json", type=Path, default=None, help="可选：自定义 JSON 输出路径")
    wk.add_argument("--out-md", type=Path, default=None, help="可选：自定义 Markdown 输出路径")
    wk.add_argument("--format", choices=("markdown", "json", "summary"), default="markdown")
    return parser


def _normalize_cli_argv(argv: Sequence[str] | None) -> list[str]:
    items = list(sys.argv[1:] if argv is None else argv)
    if "--weekly-report" in items:
        idx = items.index("--weekly-report")
        items = [*items[:idx], "weekly-report", *items[idx + 1 :]]
    return items


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    raw_argv = _normalize_cli_argv(argv)
    explicit_ledger = any(tok == "--ledger" or tok.startswith("--ledger=") for tok in raw_argv)
    args = parser.parse_args(raw_argv)

    if args.command == "record":
        try:
            validate_output_paths(output_paths={"ledger": args.ledger}, allow_sqlite_output=True)
        except ValueError as exc:
            print(_safe_error_message(exc), file=sys.stderr)
            return 2

        paper_action = args.paper_action
        paper_price = args.paper_price
        limit_price = args.limit_price
        paper_shares = args.paper_shares
        paper_fee = args.paper_fee
        batch_id = args.batch_id
        rule_version = args.rule_version
        origin_order_key = args.origin_order_key
        fill_seq = args.fill_seq
        ref_key = args.ref_key

        try:
            ref = lookup_paper_reference(
                args.ledger,
                trade_day=args.trade_day,
                strategy_id=args.strategy_id,
                code=args.code,
                side=args.side,
                paper_action=paper_action,
                batch_id=batch_id or None,
                rule_version=rule_version,
                origin_order_key=origin_order_key or None,
                fill_seq=fill_seq,
                ref_import_key=ref_key or None,
                paper_price=paper_price,
                paper_shares=paper_shares,
                prefer_unmatched=True,
                raise_on_ambiguous=True,
            )
        except ValueError as exc:
            parser.error(_safe_error_message(exc))

        if ref is None and (ref_key or origin_order_key or fill_seq is not None):
            parser.error("显式订单键与参考单不匹配")
        if ref is not None:
            paper_action = paper_action or ref.paper_action
            paper_price = paper_price if paper_price is not None else ref.paper_price
            if limit_price is None:
                limit_price = ref.limit_price
            paper_shares = paper_shares if paper_shares is not None else ref.paper_shares
            if paper_fee is None:
                paper_fee = ref.paper_fee
            batch_id = batch_id or ref.batch_id
            if rule_version is None:
                rule_version = ref.rule_version
            origin_order_key = origin_order_key or ref.origin_order_key
            if fill_seq is None:
                fill_seq = ref.fill_seq
            ref_key = ref_key or ref.import_key

        if paper_action is None or paper_price is None or paper_shares is None:
            parser.error("缺少 paper_action/paper_price/paper_shares，且台账中无匹配的已导入参考单")
        rec = ExecutionRecord(
            trade_day=args.trade_day,
            batch_id=batch_id,
            strategy_id=args.strategy_id,
            rule_version=rule_version,
            code=args.code,
            side=args.side,
            paper_action=paper_action,
            origin_order_key=origin_order_key,
            fill_seq=fill_seq,
            ref_import_key=ref_key,
            paper_price=paper_price,
            paper_shares=paper_shares,
            paper_fee=paper_fee,
            actual_status=args.actual_status,
            actual_price=args.actual_price,
            actual_shares=args.actual_shares,
            actual_fee=args.actual_fee,
            note=args.note,
            limit_price=limit_price,
        )
        try:
            saved = append_record(args.ledger, rec)
        except (ValueError, OSError, sqlite3.Error) as exc:
            print(_safe_error_message(exc), file=sys.stderr)
            return 2
        slip = directional_slippage_bps(saved.side, saved.paper_price, saved.actual_price)
        print(
            json.dumps(
                {
                    "saved": True,
                    "record_id": saved.record_id,
                    "ref_import_key": saved.ref_import_key,
                    "trade_day": saved.trade_day,
                    "batch_id": saved.batch_id,
                    "strategy_id": saved.strategy_id,
                    "rule_version": saved.rule_version,
                    "code": saved.code,
                    "side": saved.side,
                    "origin_order_key": saved.origin_order_key,
                    "fill_seq": saved.fill_seq,
                    "actual_status": saved.actual_status,
                    "slippage_bps": round(slip, 2) if slip is not None else None,
                },
                ensure_ascii=False,
            )
        )
        return 0

    if args.command == "import-paper":
        try:
            stats = import_paper_orders(
                args.ledger,
                args.source,
                source_kind=args.source_kind,
                strategy_id=args.strategy_id,
                code=args.code,
                from_day=args.from_day,
                to_day=args.to_day,
                batch_id=args.batch_id,
            )
        except (ValueError, OSError, sqlite3.Error) as exc:
            print(_safe_error_message(exc), file=sys.stderr)
            return 2
        print(json.dumps(stats, ensure_ascii=False))
        return 0

    if args.command == "import-actuals":
        try:
            stats = import_actual_records(args.ledger, args.source, dry_run=args.dry_run)
        except (ValueError, OSError, sqlite3.Error) as exc:
            print(_safe_error_message(exc), file=sys.stderr)
            return 2
        print(json.dumps(stats, ensure_ascii=False))
        return 0 if stats["ok"] else 2

    if args.command == "report":
        if args.out is not None:
            try:
                validate_output_paths(
                    output_paths={"report": args.out},
                    input_paths=(args.ledger,),
                    allow_sqlite_output=False,
                )
            except ValueError as exc:
                print(_safe_error_message(exc), file=sys.stderr)
                return 2
        recs = load_records(
            args.ledger,
            strategy_id=args.strategy_id,
            code=args.code,
            from_day=args.from_day,
            to_day=args.to_day,
            batch_id=args.batch_id,
        )
        refs = load_paper_references(
            args.ledger,
            strategy_id=args.strategy_id,
            code=args.code,
            from_day=args.from_day,
            to_day=args.to_day,
            batch_id=args.batch_id,
        )
        thresholds = DeviationThresholds(
            max_median_slippage_bps=args.max_median_slippage_bps,
            max_missed_order_rate=args.max_missed_rate,
        )
        metrics = compute_metrics(
            recs,
            slot_capital=args.slot_capital,
            span_trading_days=args.span_trading_days,
            thresholds=thresholds,
            paper_references=refs,
        )
        rendered = (
            json.dumps(metrics, ensure_ascii=False, indent=2) + "\n"
            if args.format == "json"
            else render_markdown_report(metrics)
        )
        if args.out is not None:
            _atomic_write(args.out, rendered)
        print(rendered, end="")
        return 0

    if args.command == "weekly-report":
        input_paths: list[Path] = [args.ledger]
        if args.paper_ledger is not None:
            input_paths.append(args.paper_ledger)
        if args.actuals is not None:
            input_paths.append(args.actuals)
        out_targets = _resolve_weekly_output_targets(
            out_dir=args.out_dir,
            out_json=args.out_json,
            out_md=args.out_md,
        )
        try:
            validate_output_paths(
                output_paths=out_targets,
                input_paths=input_paths,
                allow_sqlite_output=False,
                out_dir=args.out_dir,
            )
            if args.strategy_id is not None:
                _validate_strategy_id(args.strategy_id)
            if args.code is not None:
                _validate_code(args.code)
            if args.from_day is not None:
                _validate_iso_day(args.from_day)
            if args.to_day is not None:
                _validate_iso_day(args.to_day)
            thresholds = DeviationThresholds(
                max_median_slippage_bps=args.max_median_slippage_bps,
                max_missed_order_rate=args.max_missed_rate,
                wrong_price_bps=args.wrong_price_bps,
            )
            if args.demo:
                if args.source_mode == "readonly_ledger":
                    raise ValueError("演示模式 --demo 禁止声明为 readonly_ledger")
                refs, recs = build_demo_weekly_dataset()
                source_mode = "demo_synthetic"
            else:
                source_mode = "readonly_ledger" if args.source_mode == "auto" else _validate_source_mode(args.source_mode)
                if args.paper_ledger is not None:
                    refs = parse_paper_orders_from_source(
                        args.paper_ledger,
                        source_kind=args.paper_source_kind,
                        strategy_id=args.strategy_id,
                        code=args.code,
                        from_day=args.from_day,
                        to_day=args.to_day,
                        batch_id=args.batch_id,
                    )
                else:
                    refs = load_paper_references(
                        args.ledger,
                        strategy_id=args.strategy_id,
                        code=args.code,
                        from_day=args.from_day,
                        to_day=args.to_day,
                        batch_id=args.batch_id,
                    )

                if args.actuals is not None:
                    base_recs = (
                        load_records(
                            args.ledger,
                            strategy_id=args.strategy_id,
                            code=args.code,
                            from_day=args.from_day,
                            to_day=args.to_day,
                            batch_id=args.batch_id,
                        )
                        if (args.paper_ledger is None or explicit_ledger)
                        else []
                    )
                    check = validate_actual_records_against_references(
                        args.actuals,
                        refs,
                        existing_records=base_recs,
                    )
                    if not check["ok"]:
                        print(json.dumps({"ok": False, "errors": check["errors"]}, ensure_ascii=False))
                        return 2
                    recs = [*base_recs, *check["records"]]
                else:
                    recs = (
                        load_records(
                            args.ledger,
                            strategy_id=args.strategy_id,
                            code=args.code,
                            from_day=args.from_day,
                            to_day=args.to_day,
                            batch_id=args.batch_id,
                        )
                        if (args.paper_ledger is None or explicit_ledger)
                        else []
                    )

            # Apply filters consistently when --demo or --actuals was used
            refs = [
                r
                for r in refs
                if (not args.strategy_id or r.strategy_id == args.strategy_id)
                and (not args.code or r.code == args.code)
                and (not args.from_day or r.trade_day >= args.from_day)
                and (not args.to_day or r.trade_day <= args.to_day)
                and (not args.batch_id or r.batch_id == args.batch_id)
            ]
            recs = [
                r
                for r in recs
                if (not args.strategy_id or r.strategy_id == args.strategy_id)
                and (not args.code or r.code == args.code)
                and (not args.from_day or r.trade_day >= args.from_day)
                and (not args.to_day or r.trade_day <= args.to_day)
                and (not args.batch_id or r.batch_id == args.batch_id)
            ]

            weekly = build_weekly_deviation_report(
                recs,
                paper_references=refs,
                source_mode=source_mode,
                thresholds=thresholds,
                span_trading_days=args.span_trading_days,
            )
            written = export_weekly_report(
                weekly,
                out_dir=args.out_dir,
                out_json=args.out_json,
                out_md=args.out_md,
                input_paths=input_paths,
            )
        except (ValueError, RuntimeError, OSError, sqlite3.Error) as exc:
            print(_safe_error_message(exc), file=sys.stderr)
            return 2

        if args.format == "json":
            print(json.dumps(weekly, ensure_ascii=False, indent=2))
        elif args.format == "summary":
            print(
                json.dumps(
                    {
                        "ok": True,
                        "source_mode": weekly["source_mode"],
                        "is_simulated": weekly["is_simulated"],
                        "has_actual_records": weekly["has_actual_records"],
                        "has_executed_fills": weekly["has_executed_fills"],
                        "has_live_fills": weekly["has_live_fills"],
                        "status_banner": weekly["status_banner"],
                        "summary": weekly["summary"],
                        "written": written,
                    },
                    ensure_ascii=False,
                )
            )
        else:
            print(render_weekly_markdown(weekly), end="")
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())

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
import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import statistics
import tempfile
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import date, timedelta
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

VALID_SIDES = frozenset({"buy", "sell"})
VALID_ACTUAL_STATUSES = frozenset({"filled", "partial", "missed", "chased", "skipped_by_user"})
EXECUTED_STATUSES = frozenset({"filled", "partial", "chased"})
NON_EXECUTED_STATUSES = frozenset({"missed", "skipped_by_user"})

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
            r"(?:总资产|总资金|净资产|全账户|可用余额|账户余额|总市值|个人持仓)\s*[:：=]?\s*[¥￥]?[\d,.]+(?:\s*(?:万|亿|元|rmb|cny))?",
            re.IGNORECASE,
        ),
        "[WEALTH_REDACTED]",
    ),
    (re.compile(r"(?<!\d)\d{8,}(?!\d)"), "[ID_REDACTED]"),
    (re.compile(r"(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._+/=-]+"), "[REDACTED]"),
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


def _validate_iso_day(raw: str) -> str:
    text = str(raw or "").strip()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        raise ValueError(f"无效交易日期: {raw}")
    date.fromisoformat(text)
    return text


def _validate_code(raw: str) -> str:
    text = str(raw or "").strip()
    if not re.fullmatch(r"\d{5,6}", text):
        raise ValueError(f"无效证券代码: {raw}")
    return text


_STRICT_INT_RE = re.compile(r"^[+-]?\d+$")
_MAX_SQLITE_INT = (1 << 63) - 1
_MIN_SQLITE_INT = -(1 << 63)


def _validate_positive_float(val: Any, field: str) -> float:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"{field} 必须为正数: {val}")
    if isinstance(val, str) and not val.strip():
        raise ValueError(f"{field} 必须为正数: {val}")
    try:
        num = float(val)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} 必须为正数: {val}") from exc
    if not math.isfinite(num) or num <= 0:
        raise ValueError(f"{field} 必须为正数: {val}")
    return num


def _validate_non_negative_float(val: Any, field: str) -> float:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"{field} 不能为负或非有限值: {val}")
    if isinstance(val, str) and not val.strip():
        raise ValueError(f"{field} 不能为负或非有限值: {val}")
    try:
        num = float(val)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} 不能为负或非有限值: {val}") from exc
    if not math.isfinite(num) or num < 0:
        raise ValueError(f"{field} 不能为负或非有限值: {val}")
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
        raise ValueError(f"{field} 必须为严格整数: {val}")
    if isinstance(val, int):
        num = val
    elif isinstance(val, str):
        text = val.strip()
        if not text or not _STRICT_INT_RE.fullmatch(text):
            raise ValueError(f"{field} 必须为严格整数: {val}")
        num = int(text)
    else:
        raise ValueError(f"{field} 必须为严格整数: {val}")
    if num < _MIN_SQLITE_INT or num > max_value:
        raise ValueError(f"{field} 超出允许范围: {val}")
    if min_value is not None and num < min_value:
        raise ValueError(f"{field} 不能小于 {min_value}: {val}")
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
        return cls(
            import_key=str(raw["import_key"]),
            trade_day=str(raw["trade_day"]),
            batch_id=str(raw.get("batch_id") or ""),
            strategy_id=str(raw["strategy_id"]),
            rule_version=_optional_int(raw.get("rule_version"), "rule_version", min_value=0),
            code=str(raw["code"]),
            side=str(raw["side"]),
            paper_action=str(raw["paper_action"]),
            origin_order_key=str(raw.get("origin_order_key") or ""),
            fill_seq=0 if raw.get("fill_seq") in (None, "") else _parse_strict_int(raw["fill_seq"], "fill_seq", min_value=0),
            paper_price=_validate_positive_float(raw["paper_price"], "paper_price"),
            paper_shares=_parse_strict_int(raw["paper_shares"], "paper_shares", min_value=1),
            paper_fee=None if raw.get("paper_fee") in (None, "") else _validate_non_negative_float(raw["paper_fee"], "paper_fee"),
            source_kind=str(raw.get("source_kind") or ""),
            imported_at=str(raw.get("imported_at") or ""),
        )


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

    def normalized(self) -> "ExecutionRecord":
        td = _validate_iso_day(self.trade_day)
        sid = str(self.strategy_id or "").strip()
        if not sid:
            raise ValueError("strategy_id 不能为空")
        code = _validate_code(self.code)
        side = str(self.side or "").strip().lower()
        if side not in VALID_SIDES:
            raise ValueError(f"side 必须为 buy 或 sell: {self.side}")
        action = str(self.paper_action or "").strip()
        if not action:
            raise ValueError("paper_action 不能为空")
        p_price = _validate_positive_float(self.paper_price, "paper_price")
        p_shares = _parse_strict_int(self.paper_shares, "paper_shares", min_value=1)
        status = str(self.actual_status or "").strip().lower()
        if status not in VALID_ACTUAL_STATUSES:
            raise ValueError(f"actual_status 无效: {self.actual_status}")
        a_shares = _parse_strict_int(self.actual_shares, "actual_shares", min_value=0)
        a_fee = _validate_non_negative_float(self.actual_fee, "actual_fee")
        p_fee = (
            _validate_non_negative_float(self.paper_fee, "paper_fee")
            if self.paper_fee is not None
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
            seed = (
                f"{td}|{bid}|{sid}|{rv}|{code}|{side}|{action}|{ook}|{fseq}|{rik}|"
                f"{p_price:.6f}|{p_shares}|{status}|{a_price}|{a_shares}|{a_fee:.4f}|{created}|{clean_note}"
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
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ExecutionRecord":
        ap = raw.get("actual_price")
        pf = raw.get("paper_fee")
        af = raw.get("actual_fee", 0.0)
        return cls(
            trade_day=str(raw["trade_day"]),
            batch_id=str(raw.get("batch_id") or ""),
            strategy_id=str(raw["strategy_id"]),
            rule_version=_optional_int(raw.get("rule_version"), "rule_version", min_value=0),
            code=str(raw["code"]),
            side=str(raw["side"]),
            paper_action=str(raw["paper_action"]),
            origin_order_key=str(raw.get("origin_order_key") or ""),
            fill_seq=_optional_int(raw.get("fill_seq"), "fill_seq", min_value=0),
            ref_import_key=str(raw.get("ref_import_key") or ""),
            paper_price=_validate_positive_float(raw["paper_price"], "paper_price"),
            paper_shares=_parse_strict_int(raw["paper_shares"], "paper_shares", min_value=1),
            actual_status=str(raw["actual_status"]),
            actual_price=None if ap in (None, "") else (ap if isinstance(ap, bool) or ap in (0, 0.0) else _validate_positive_float(ap, "actual_price")),
            actual_shares=_parse_strict_int(raw.get("actual_shares", 0), "actual_shares", min_value=0),
            actual_fee=0.0 if af in (None, "") else _validate_non_negative_float(af, "actual_fee"),
            note=str(raw.get("note", "")),
            paper_fee=None if pf in (None, "") else _validate_non_negative_float(pf, "paper_fee"),
            record_id=str(raw.get("record_id", "")),
            created_at=str(raw.get("created_at", "")),
        ).normalized()


@dataclass(frozen=True)
class DeviationThresholds:
    max_median_slippage_bps: float = 30.0
    max_weighted_slippage_bps: float = 30.0
    max_missed_order_rate: float = 0.15
    max_partial_fill_ratio: float = 0.25
    max_chased_order_rate: float = 0.20
    max_annualized_drag_bps: float = 200.0


def directional_slippage_bps(side: str, paper_price: float, actual_price: float | None) -> float | None:
    """Return directional slippage in bps (`+` = worse than paper, `-` = better than paper)."""
    if actual_price is None or paper_price <= 0 or actual_price <= 0:
        return None
    if side == "buy":
        return ((actual_price - paper_price) / paper_price) * 10_000.0
    if side == "sell":
        return ((paper_price - actual_price) / paper_price) * 10_000.0
    raise ValueError(f"未知方向: {side}")


def _is_jsonl_path(path: Path) -> bool:
    return path.suffix.lower() == ".jsonl"


def _ensure_sqlite_columns(db: sqlite3.Connection) -> None:
    """Non-destructive migration adding P0-03 correlation columns to older local SQLite ledgers."""
    migrations = {
        "paper_reference_orders": (
            ("batch_id", "TEXT NOT NULL DEFAULT ''"),
            ("rule_version", "INTEGER"),
            ("origin_order_key", "TEXT NOT NULL DEFAULT ''"),
            ("fill_seq", "INTEGER NOT NULL DEFAULT 0"),
        ),
        "execution_records": (
            ("batch_id", "TEXT NOT NULL DEFAULT ''"),
            ("rule_version", "INTEGER"),
            ("origin_order_key", "TEXT NOT NULL DEFAULT ''"),
            ("fill_seq", "INTEGER"),
            ("ref_import_key", "TEXT NOT NULL DEFAULT ''"),
        ),
    }
    for table, col_defs in migrations.items():
        existing = {row["name"] for row in db.execute(f"PRAGMA table_info({table})").fetchall()}
        if not existing:
            continue
        for col_name, col_type in col_defs:
            if col_name not in existing:
                db.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_type}")


def init_sqlite_ledger(path: Path) -> sqlite3.Connection:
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
                    paper_price, paper_shares, paper_fee, actual_status,
                    actual_price, actual_shares, actual_fee, note, created_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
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
        raise FileNotFoundError(f"找不到纸面输入文件: {source_path.name}")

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

    if kind in {"sqlite_settlements", "sqlite_plans"}:
        uri = source_path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
            db.row_factory = sqlite3.Row
            if kind == "sqlite_settlements":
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
                    td = str(row["target_day"])
                    sid = str(row["strategy_id"])
                    cd = str(row["code"])
                    for fill in fills:
                        if not isinstance(fill, Mapping):
                            raise ValueError("纸面成交明细格式错误")
                        side = str(fill.get("side", "")).lower()
                        if side not in VALID_SIDES:
                            raise ValueError("纸面成交方向无效")
                        shares = _parse_strict_int(fill.get("shares"), "shares", min_value=1)
                        price = _validate_positive_float(fill.get("price"), "price")
                        action = str(
                            fill.get("action")
                            or _infer_action_from_note(side, str(fill.get("note", "")), str(fill.get("order_kind", "")))
                        )
                        fee_val = fill.get("fee")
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
                            )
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
                    td = str(row["target_day"])
                    sid = str(row["strategy_id"])
                    cd = str(row["code"])
                    for od in plan_orders:
                        if not isinstance(od, Mapping):
                            continue
                        action = str(od.get("action") or "")
                        if action in {"open_buy", "limit_buy"}:
                            side = "buy"
                        elif action in {"open_sell", "limit_sell", "stop_sell"}:
                            side = "sell"
                        else:
                            continue
                        price = (_validate_positive_float(sig_c, "signal_close") if od.get("price") is None
                                 else _validate_positive_float(od["price"], "price"))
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
                            )
                        )
    elif kind == "jsonl":
        for line in source_path.read_text(encoding="utf-8-sig").splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            item = json.loads(stripped)
            _append_json_order_item(orders, item, "jsonl", imported_at, seq_counters)
    else:
        parsed = json.loads(source_path.read_text(encoding="utf-8-sig"))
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
    sid = str(
        item.get("strategy_id")
        or item.get("strategy")
        or dflt.get("strategy_id")
        or "UNKNOWN"
    ).strip()
    rv_raw = item.get("rule_version") if item.get("rule_version") is not None else item.get("version")
    r_ver = _optional_int(rv_raw if rv_raw is not None else dflt.get("rule_version"))
    b_id = str(item.get("batch_id") or dflt.get("batch_id") or "").strip()

    cd = _validate_code(str(item.get("code") or ""))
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
    price_raw = item.get("paper_price") if item.get("paper_price") is not None else (
        item.get("price") if item.get("price") is not None else item.get("fill_price")
    )
    price = 0.0 if price_raw in (None, "") else _validate_non_negative_float(price_raw, "paper_price")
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
        )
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
                        paper_price, paper_shares, paper_fee, source_kind, imported_at
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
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
        raise FileNotFoundError(f"找不到批量导入文件: {source.name}")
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
    raise ValueError(f"不支持的文件格式: {suffix or '无扩展名'}（仅支持 .csv / .json / .jsonl）")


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
    raw_rows = _load_raw_actual_rows(source)
    existing_records = load_records(ledger_path)
    existing_refs = load_paper_references(ledger_path)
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
            code = str(_blank_to_none(row.get("code")) or "").strip()
            side = str(_blank_to_none(row.get("side")) or "").strip().lower()
            actual_status = str(_blank_to_none(row.get("actual_status")) or "").strip().lower()
            if not (trade_day and strategy_id and code and side and actual_status):
                raise ValueError("缺少必填字段（trade_day/strategy_id/code/side/actual_status）")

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
                paper_action = str(paper_action).strip()
            pp_raw = _blank_to_none(row.get("paper_price"))
            paper_price = _validate_positive_float(pp_raw, "paper_price") if pp_raw is not None else None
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

            ref = lookup_paper_reference(
                ledger_path,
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
                prefer_unmatched=False,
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
            errors.append({"row": row_num, "error": sanitize_note(exc, max_len=160)})

    if not errors and to_insert and (
        existing_refs or any(r.ref_import_key or r.origin_order_key or r.fill_seq is not None for r in to_insert)
    ):
        try:
            match_paper_references(existing_refs, [*existing_records, *to_insert])
        except ValueError as exc:
            errors.append({"row": 0, "error": sanitize_note(exc, max_len=160)})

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
                            paper_price, paper_shares, paper_fee, actual_status,
                            actual_price, actual_shares, actual_fee, note, created_at
                        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        [
                            (
                                r.record_id, r.trade_day, r.batch_id, r.strategy_id, r.rule_version,
                                r.code, r.side, r.paper_action, r.origin_order_key, r.fill_seq,
                                r.ref_import_key, r.paper_price, r.paper_shares, r.paper_fee,
                                r.actual_status, r.actual_price, r.actual_shares, r.actual_fee,
                                r.note, r.created_at,
                            )
                            for r in to_insert
                        ],
                    )
                    inserted = len(to_insert)

    return {
        "dry_run": dry_run,
        "parsed": len(raw_rows),
        "validated": len(to_insert),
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
    if len({ref.import_key for ref in references}) != len(references):
        raise ValueError("参考单键重复")
    # Resolve against the original universe, never against a shrinking set.
    # Otherwise a second claim on A can silently consume B.
    for rec in records:
        explicit = bool(rec.ref_import_key or rec.origin_order_key or rec.fill_seq is not None)
        candidates = [
            ref for ref in references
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

    unrecorded = [ref for ref in references if ref.import_key not in matched]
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
    return {
        "total_records": len(rows),
        "actionable_count": act_n,
        "executed_count": len(executed),
        "missed_count": missed_n,
        "partial_count": partial_n,
        "chased_count": chased_n,
        "skipped_by_user_count": skipped_n,
        "unrecorded_count": unrecorded_count,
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
    evaluated_rows: list[dict[str, Any]] = []

    unrecorded_refs: list[PaperReferenceOrder] = []
    matched_ref_count = 0
    total_ref_count = 0
    if paper_references is not None:
        total_ref_count = len(paper_references)
        matched_map, unrecorded_refs = match_paper_references(paper_references, normalized)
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

        evaluated_rows.append(
            {
                **rec.to_dict(),
                "slippage_bps": round(slip, 2) if slip is not None else None,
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

    status_breakdown = {
        "filled": {"label": "完全成交", "count": len(filled_rows)},
        "chased": {"label": "追价成交", "count": len(chased_rows)},
        "partial": {"label": "部分成交", "count": len(partial_rows)},
        "missed": {"label": "明确漏单", "count": len(missed_rows)},
        "skipped_by_user": {"label": "主动放弃", "count": len(skipped_rows)},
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


def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(path.parent),
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = Path(fh.name)
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="观潮纸面信号 vs 人工实盘成交偏差离线台账")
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
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "record":
        paper_action = args.paper_action
        paper_price = args.paper_price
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
            parser.error(str(exc))

        if ref is None and (ref_key or origin_order_key or fill_seq is not None):
            parser.error("显式订单键与参考单不匹配")
        if ref is not None:
            paper_action = paper_action or ref.paper_action
            paper_price = paper_price if paper_price is not None else ref.paper_price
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
        )
        saved = append_record(args.ledger, rec)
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
        print(json.dumps(stats, ensure_ascii=False))
        return 0

    if args.command == "import-actuals":
        stats = import_actual_records(args.ledger, args.source, dry_run=args.dry_run)
        print(json.dumps(stats, ensure_ascii=False))
        return 0 if stats["ok"] else 2

    if args.command == "report":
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

    return 1


if __name__ == "__main__":
    raise SystemExit(main())

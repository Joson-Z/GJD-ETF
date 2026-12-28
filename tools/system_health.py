"""Unified trading-calendar-aware cloud health status aggregator for Guanchao.

Evaluates the 4 cloud services strictly offline and read-only:
1. `monitor_qq`    — QQ briefing & intraday price alert monitor (`monitor.sqlite` or snapshot)
2. `data_refresh`  — Historical data & mobile dashboard refresh (`refresh-status.json` / `status.json`)
3. `fund_review`   — Off-exchange fund exit-only review (`fund-review.sqlite` / `last-status`)
4. `paper_forward` — Five-strategy paper-forward validation (`paper-forward.json` / `paper_forward.sqlite`)

Design guarantees (P0-01 hardened):
- Pure read-only evaluation (`?mode=ro` for SQLite; zero network/SSH/QQ/deployment side effects).
- Uses official A-share trading calendar (`etf_monitor.calendar.official_days`) so weekends,
  official holidays (including 2025/2026/2027), and pre-schedule windows NEVER false-alarm.
- Strict fail-safe on missing/corrupt inputs, invalid field types, and uncovered calendar years:
  NEVER crashes with unhandled ValueError/TypeError; always returns `red` (`corrupt_input`).
- Enforces QQ channel verification (`channel == "qq"`) for `monitor_qq` push mode (PushPlus-only
  deliveries return `red` / `qq_unverified`).
- Enforces per-batch & aggregate completeness checks for `paper_forward` (0/0 empty batches or any
  lagging/partial batch return `red` / `incomplete_data`; cleanly distinguishes `first_day_waiting`,
  `not_due`, `idle_non_trading`, `complete`, `waiting`, `blocked`, `deadline_missed`, `corrupt_input`).
- Strict allowlist of safe public fields + structured `error_code` messages: NEVER passes raw
  underlying exception strings or JSON error blobs through to public JSON/Markdown/HTML outputs.
"""
from __future__ import annotations

import argparse
import html
import json
import os
import re
import sqlite3
import tempfile
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

from etf_monitor.calendar import CalendarUnavailable, archive_session, official_days
from etf_monitor.core import SHANGHAI, WINDOWS, local_now

SCHEMA_VERSION = 1

MONITOR_SLOTS: tuple[str, ...] = tuple(WINDOWS.keys())  # ("09:00", "11:00", "13:00", "14:30", "15:00")
DEFAULT_SLOT_GRACE_MINUTES = 15
DEFAULT_SENDING_STALE_SECONDS = 180
DEFAULT_FUND_SENDING_STALE_SECONDS = 300
DEFAULT_ALERT_STALE_SECONDS = 120
DEFAULT_REFRESH_GRACE_MINUTES = 35

REFRESH_MORNING_HHMM = (8, 30)
REFRESH_EVENING_HHMM = (20, 30)
FUND_EVENING_START_HHMM = (20, 15)
FUND_EVENING_END_HHMM = (23, 15)
FUND_MORNING_SLOT_HHMM = (8, 15)
FUND_MORNING_DEADLINE_HHMM = (8, 30)
PF_CLOSE_CUTOFF_HHMM = (15, 30)
PF_EVENING_START_HHMM = (21, 10)
PF_REMEDIATION_DEADLINE_HHMM = (9, 10)

STATUS_SEVERITY: dict[str, int] = {"green": 0, "yellow": 1, "red": 2}
STATUS_LABELS: dict[str, str] = {
    "green": "正常",
    "yellow": "等待/关注",
    "red": "异常阻断",
}

_SAFE_EXCEPTION_TYPES = frozenset(
    {
        "CalledProcessError",
        "TimeoutExpired",
        "RuntimeError",
        "ValueError",
        "OSError",
        "ConnectionError",
        "URLError",
        "FileNotFoundError",
        "PermissionError",
    }
)
_SAFE_BATCH_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,48}$")

_PATH_PATTERNS = (
    re.compile(r"[A-Za-z]:\\[^\s\"'<>|,;]+"),
    re.compile(r"/(?:home|var|etc|tmp|pf|usr|opt|root|Users|mnt|srv|data)/[^\s\"'<>|,;]+"),
)
_SECRET_PATTERNS = (
    # Match both plain key=val / key:val AND JSON-quoted "key": "val"
    (
        re.compile(
            r"(?i)[\"']?(token|access_token|secret|secret_key|password|passwd|apikey|api_key|"
            r"app_secret|app_id|proxy_token|pushplus_token|pushplus_secret_key|qq_app_secret|"
            r"qq_app_id|tushare_token|openid|unionid|qq_id|uin|cookie|authorization|"
            r"account_id|account_no|fund_account)[\"']?\s*[:=]\s*[\"']?[^\s\"',}]+[\"']?"
        ),
        r"\1=[REDACTED]",
    ),
    (re.compile(r"(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._+/=-]+"), "[REDACTED]"),
    (re.compile(r"eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"), "[REDACTED]"),
    (
        re.compile(r"(?:个人持仓|总资产|总资金|全账户|可用余额|资金账号|股东代码)\s*[:：=]?\s*[\d,.]+(?:万|亿|元)?"),
        "[REDACTED]",
    ),
)
_FORBIDDEN_DETAIL_KEYS = frozenset(
    {
        "token",
        "access_token",
        "secret",
        "secret_key",
        "password",
        "passwd",
        "apikey",
        "api_key",
        "openid",
        "unionid",
        "qq_id",
        "uin",
        "recipient",
        "short_code",
        "content",
        "body",
        "cookie",
        "authorization",
        "proxy_token",
        "app_secret",
        "qq_app_secret",
        "path",
        "db_path",
        "raw_error",
    }
)

# Strict public allowlist of detail keys per service (defense-in-depth)
_SERVICE_DETAIL_ALLOWLIST: dict[str, frozenset[str]] = {
    "monitor_qq": frozenset(
        {
            "source",
            "monitor_mode",
            "required_channel",
            "qq_verified",
            "alert_push_mode",
            "due_slots",
            "ok_slots",
            "waiting_slots",
            "failed_slots",
            "missing_slots",
            "non_qq_slots",
            "alert_in_window",
            "alert_heartbeat_at",
            "alert_calendar_ok",
            "alert_quote_ok",
            "bad_qq_alert_events",
        }
    ),
    "data_refresh": frozenset(
        {
            "refresh_state",
            "worker_state",
            "pending",
            "discrepancy",
            "error_type",
        }
    ),
    "fund_review": frozenset(
        {
            "has_db",
            "db_state_for_expected_day",
            "last_status",
            "deadline_at",
        }
    ),
    "paper_forward": frozenset(
        {
            "integrity_state",
            "due_day_reported",
            "expected_count",
            "settled_count",
            "next_plan_expected",
            "next_plan_actual",
            "stale",
            "batch_count",
            "batch_blocked",
            "batch_waiting",
            "batch_incomplete",
            "db_discrepancy",
            "deadline_at",
            "next_retry_at",
        }
    ),
}


def ensure_shanghai(dt: datetime | None = None) -> datetime:
    """Normalize naive or aware datetime to Asia/Shanghai timezone."""
    cur = dt if dt is not None else local_now()
    if cur.tzinfo is None:
        return cur.replace(tzinfo=SHANGHAI)
    return cur.astimezone(SHANGHAI)


def parse_timestamp(raw: Any) -> datetime | None:
    """Safely parse ISO timestamp into Asia/Shanghai timezone, returning None on invalid input."""
    if raw is None or isinstance(raw, (bool, int, float, list, dict)):
        return None
    text = str(raw).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return ensure_shanghai(dt)


def parse_iso_day(raw: Any) -> date | None:
    """Safely parse strict YYYY-MM-DD date string."""
    if raw is None or isinstance(raw, (bool, int, float, list, dict)):
        return None
    text = str(raw).strip()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _parse_nonneg_int(raw: Any, *, allow_none: bool = True, default: int = 0) -> tuple[int, bool]:
    """Strictly parse a non-negative integer; reject bool/float/dict/list/non-digit strings."""
    if raw is None:
        return (default, True) if allow_none else (0, False)
    if isinstance(raw, bool):
        return 0, False
    if isinstance(raw, int):
        return (raw, raw >= 0)
    if isinstance(raw, str):
        s = raw.strip()
        if re.fullmatch(r"\d+", s):
            return int(s), True
        return 0, False
    return 0, False


def _parse_optional_bool(raw: Any, *, default: bool = False) -> tuple[bool, bool]:
    """Strictly parse an optional boolean flag without silently coercing corrupt strings/objects."""
    if raw is None:
        return default, True
    if isinstance(raw, bool):
        return raw, True
    if isinstance(raw, int) and raw in (0, 1):
        return bool(raw), True
    return default, False


def _safe_batch_label(raw: Any) -> str:
    text = str(raw or "").strip()
    return text if _SAFE_BATCH_ID_RE.fullmatch(text) else "<batch>"


def _safe_exception_label(raw: Any) -> str:
    text = str(raw or "").strip()
    if text in _SAFE_EXCEPTION_TYPES:
        return text
    return "blocked_error" if text else ""


def sanitize_text(raw: Any, *, max_len: int = 240) -> str:
    """Strip paths, credentials (plain & JSON-quoted), personal wealth phrases, and newlines."""
    text = str(raw or "").strip()
    if not text:
        return ""
    line = text.splitlines()[0].strip()
    for pat, repl in _SECRET_PATTERNS:
        line = pat.sub(repl, line)
    for pat in _PATH_PATTERNS:
        line = pat.sub("<path>", line)
    if len(line) > max_len:
        line = line[: max_len - 1] + "…"
    return line


def sanitize_payload(value: Any) -> Any:
    """Recursively sanitize dicts/lists/strings and drop forbidden credential keys."""
    if isinstance(value, Mapping):
        clean: dict[str, Any] = {}
        for k, v in value.items():
            key = str(k)
            if key.lower() in _FORBIDDEN_DETAIL_KEYS:
                continue
            clean[key] = sanitize_payload(v)
        return clean
    if isinstance(value, (list, tuple)):
        return [sanitize_payload(item) for item in value]
    if isinstance(value, str):
        return sanitize_text(value)
    return value


def worst_status(*statuses: str) -> str:
    """Return the most severe traffic-light status among inputs."""
    best = "green"
    for st in statuses:
        if STATUS_SEVERITY.get(st, 2) > STATUS_SEVERITY[best]:
            best = st if st in STATUS_SEVERITY else "red"
    return best


def _combine(day: date, hhmm: tuple[int, int] | str) -> datetime:
    t = time.fromisoformat(hhmm) if isinstance(hhmm, str) else time(hhmm[0], hhmm[1])
    return datetime.combine(day, t, tzinfo=SHANGHAI)


def _format_iso(dt: datetime | None) -> str:
    return dt.isoformat(timespec="seconds") if dt is not None else ""


def _is_official_open(day: date, closed_by_year: Mapping[int, set[date]]) -> bool:
    if day.year not in closed_by_year:
        raise CalendarUnavailable(f"交易日历未覆盖 {day.year}")
    return day.weekday() < 5 and day not in closed_by_year[day.year]


def _previous_session(day: date, closed_by_year: Mapping[int, set[date]]) -> date:
    cur = day - timedelta(days=1)
    for _ in range(30):
        if _is_official_open(cur, closed_by_year):
            return cur
        cur -= timedelta(days=1)
    raise CalendarUnavailable(f"无法找到 {day.isoformat()} 之前的交易日")


def _next_session(day: date, closed_by_year: Mapping[int, set[date]]) -> date | None:
    cur = day + timedelta(days=1)
    for _ in range(30):
        if cur.year not in closed_by_year:
            return None
        if _is_official_open(cur, closed_by_year):
            return cur
        cur += timedelta(days=1)
    return None


@dataclass(frozen=True)
class CalendarContext:
    as_of: datetime
    available: bool
    is_trading_day: bool
    day_type: str  # "trading_day" | "weekend" | "holiday" | "calendar_unavailable"
    last_session_on_or_before: date | None
    prev_session: date | None
    next_session: date | None
    expected_trade_day: str
    error: str = ""

    def next_session_after(self, target_day: date) -> date | None:
        return _next_session(target_day, official_days())

    def prev_session_before(self, target_day: date) -> date | None:
        try:
            return _previous_session(target_day, official_days())
        except CalendarUnavailable:
            return None


def build_calendar_context(now: datetime | None = None) -> CalendarContext:
    """Resolve Beijing-time trading-day context from official exchange holiday tables."""
    cur = ensure_shanghai(now)
    today = cur.date()
    closed_by_year = official_days()
    if today.year not in closed_by_year:
        return CalendarContext(
            as_of=cur,
            available=False,
            is_trading_day=False,
            day_type="calendar_unavailable",
            last_session_on_or_before=None,
            prev_session=None,
            next_session=None,
            expected_trade_day="",
            error=f"交易日历未覆盖 {today.year} 年，请核对交易所休市公告",
        )
    try:
        is_weekend = today.weekday() >= 5
        is_holiday = (not is_weekend) and (today in closed_by_year[today.year])
        is_trading = (not is_weekend) and (not is_holiday)
        day_type = "trading_day" if is_trading else ("weekend" if is_weekend else "holiday")
        last_on_or_before = archive_session(today)
        prev_sess = _previous_session(today, closed_by_year)
        next_sess = _next_session(today, closed_by_year)
    except CalendarUnavailable:
        return CalendarContext(
            as_of=cur,
            available=False,
            is_trading_day=False,
            day_type="calendar_unavailable",
            last_session_on_or_before=None,
            prev_session=None,
            next_session=None,
            expected_trade_day="",
            error="交易日历覆盖不足，请核对交易所休市公告",
        )
    if is_trading and (cur.hour, cur.minute) >= (9, 0):
        expected_day = today.isoformat()
    else:
        expected_day = last_on_or_before.isoformat() if not is_trading else prev_sess.isoformat()
    return CalendarContext(
        as_of=cur,
        available=True,
        is_trading_day=is_trading,
        day_type=day_type,
        last_session_on_or_before=last_on_or_before,
        prev_session=prev_sess,
        next_session=next_sess,
        expected_trade_day=expected_day,
    )


def _open_readonly_sqlite(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise FileNotFoundError("sqlite_missing")
    uri = path.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    return conn


def _read_json_mapping(source: Path | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(source, Mapping):
        return dict(source)
    if not source.is_file():
        raise FileNotFoundError("json_missing")
    raw = source.read_text(encoding="utf-8-sig")
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError("json_not_object")
    return parsed


def _service_result(
    *,
    service_id: str,
    name: str,
    status: str,
    state: str,
    error_code: str,
    summary: str,
    expected_day: str,
    actual_day: str,
    last_updated: str,
    next_expected_at: str,
    details: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    clean_status = status if status in STATUS_SEVERITY else "red"
    allowed = _SERVICE_DETAIL_ALLOWLIST.get(service_id, frozenset())
    filtered_details = {
        str(k): v
        for k, v in (details or {}).items()
        if str(k) in allowed
    }
    return sanitize_payload(
        {
            "id": service_id,
            "name": name,
            "status": clean_status,
            "status_label": STATUS_LABELS[clean_status],
            "state": state,
            "error_code": error_code,
            "summary": sanitize_text(summary),
            "expected_day": expected_day,
            "actual_day": actual_day,
            "last_updated": last_updated,
            "next_expected_at": next_expected_at,
            "details": filtered_details,
        }
    )


def _in_alert_trading_window(cal: CalendarContext) -> bool:
    if not cal.available or not cal.is_trading_day:
        return False
    t = cal.as_of.time()
    return (time(9, 30) <= t <= time(11, 30, 30)) or (time(13, 0) <= t <= time(15, 0, 30))


def _load_monitor_data(
    monitor_db: Path | None,
    monitor_snapshot: Path | Mapping[str, Any] | None,
) -> tuple[dict[str, Any] | None, str | None, str, str]:
    """Load read-only monitor data from SQLite or JSON snapshot. Returns (data, state, error_code, msg)."""
    if monitor_db is not None:
        try:
            with closing(_open_readonly_sqlite(monitor_db)) as db:
                tables = {
                    row[0]
                    for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                }
                if not ({"reports", "deliveries"} & tables):
                    return None, "corrupt_input", "CORRUPT_INPUT", "数据损坏：监控库缺少核心表（reports / deliveries）"
                reports: list[dict[str, Any]] = []
                if "reports" in tables:
                    for r in db.execute(
                        "SELECT mode, day, slot, built_at FROM reports ORDER BY day DESC, slot DESC LIMIT 200"
                    ).fetchall():
                        reports.append(
                            {
                                "mode": str(r["mode"]),
                                "day": str(r["day"]),
                                "slot": str(r["slot"]),
                                "built_at": str(r["built_at"]),
                            }
                        )
                deliveries: list[dict[str, Any]] = []
                if "deliveries" in tables:
                    cols = {row["name"] for row in db.execute("PRAGMA table_info(deliveries)").fetchall()}
                    channel_expr = "channel" if "channel" in cols else "'pushplus' AS channel"
                    for r in db.execute(
                        f"SELECT day, slot, state, updated_at, {channel_expr} FROM deliveries "
                        "ORDER BY day DESC, updated_at DESC LIMIT 200"
                    ).fetchall():
                        deliveries.append(
                            {
                                "day": str(r["day"]),
                                "slot": str(r["slot"]),
                                "state": str(r["state"]),
                                "updated_at": str(r["updated_at"]),
                                "channel": str(r["channel"]),
                            }
                        )
                alert_runtime: dict[str, Any] | None = None
                if "alert_runtime" in tables:
                    row = db.execute(
                        "SELECT value, updated_at FROM alert_runtime WHERE key='status'"
                    ).fetchone()
                    if row is not None:
                        try:
                            parsed = json.loads(str(row["value"]))
                        except json.JSONDecodeError:
                            return None, "corrupt_input", "CORRUPT_INPUT", "数据损坏：监控库 alert_runtime 状态 JSON 损坏"
                        if not isinstance(parsed, dict):
                            return None, "corrupt_input", "CORRUPT_INPUT", "数据损坏：监控库 alert_runtime 状态非对象"
                        alert_runtime = {
                            "heartbeat_at": str(parsed.get("heartbeat_at") or row["updated_at"] or ""),
                            "checked_at": str(parsed.get("checked_at") or ""),
                            "monitoring_open": bool(parsed.get("monitoring_open", False)),
                            "calendar_ok": bool(parsed.get("calendar_ok", True)),
                            "quote_ok": bool(parsed.get("quote_ok", True)),
                        }
                alert_events: list[dict[str, Any]] = []
                if "alert_events" in tables:
                    for r in db.execute(
                        "SELECT delivery_mode, state, created_at, updated_at FROM alert_events "
                        "ORDER BY id DESC LIMIT 100"
                    ).fetchall():
                        alert_events.append(
                            {
                                "delivery_mode": str(r["delivery_mode"]),
                                "state": str(r["state"]),
                                "created_at": str(r["created_at"]),
                                "updated_at": str(r["updated_at"]),
                            }
                        )
                return (
                    {
                        "source": "monitor_sqlite",
                        "reports": reports,
                        "deliveries": deliveries,
                        "alert_runtime": alert_runtime,
                        "alert_events": alert_events,
                    },
                    None,
                    "OK",
                    "",
                )
        except FileNotFoundError:
            return None, "missing_input", "MISSING_INPUT", "未找到监控数据库文件"
        except (sqlite3.Error, OSError, ValueError, TypeError):
            return None, "corrupt_input", "CORRUPT_INPUT", "数据损坏：监控数据库无法读取或结构损坏"

    if monitor_snapshot is not None:
        try:
            snap = _read_json_mapping(monitor_snapshot)
        except FileNotFoundError:
            return None, "missing_input", "MISSING_INPUT", "未找到监控状态快照文件"
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            return None, "corrupt_input", "CORRUPT_INPUT", "数据损坏：监控状态快照格式损坏"

        # Strict type checks on snapshot lists/objects (never silently swallow corrupt containers)
        for key in ("reports", "deliveries", "alert_events"):
            val = snap.get(key)
            if val is not None and not isinstance(val, list):
                return None, "corrupt_input", "CORRUPT_INPUT", f"数据损坏：监控快照字段 {key} 类型无效"
        rt_val = snap.get("alert_runtime")
        if rt_val is not None and not isinstance(rt_val, Mapping):
            return None, "corrupt_input", "CORRUPT_INPUT", "数据损坏：监控快照 alert_runtime 类型无效"
        return (
            {
                "source": "monitor_snapshot",
                "monitor_mode": snap.get("monitor_mode"),
                "alert_push_mode": snap.get("alert_push_mode"),
                "alert_enabled": snap.get("alert_enabled"),
                "reports": list(snap.get("reports") or []),
                "deliveries": list(snap.get("deliveries") or []),
                "alert_runtime": dict(rt_val) if isinstance(rt_val, Mapping) else None,
                "alert_events": list(snap.get("alert_events") or []),
            },
            None,
            "OK",
            "",
        )
    return None, "missing_input", "MISSING_INPUT", "未配置监控数据源"


def evaluate_monitor_qq(
    *,
    now: datetime | None = None,
    cal: CalendarContext | None = None,
    monitor_db: Path | None = None,
    monitor_snapshot: Path | Mapping[str, Any] | None = None,
    monitor_mode: str = "auto",
    required_channel: str = "qq",
    alert_push_mode: str = "auto",
    alert_enabled: bool | None = None,
    slot_grace_minutes: int = DEFAULT_SLOT_GRACE_MINUTES,
    sending_stale_seconds: int = DEFAULT_SENDING_STALE_SECONDS,
    alert_stale_seconds: int = DEFAULT_ALERT_STALE_SECONDS,
) -> dict[str, Any]:
    """Evaluate `monitor_qq` (QQ briefings & price alerts), enforcing QQ channel verification."""
    ctx = cal or build_calendar_context(now)
    name = "QQ 简报与行情监控"
    if not ctx.available:
        return _service_result(
            service_id="monitor_qq",
            name=name,
            status="red",
            state="calendar_unavailable",
            error_code="CALENDAR_UNAVAILABLE",
            summary=ctx.error,
            expected_day="",
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    data, err_state, err_code, err_msg = _load_monitor_data(monitor_db, monitor_snapshot)
    if data is None:
        return _service_result(
            service_id="monitor_qq",
            name=name,
            status="red",
            state=err_state or "missing_input",
            error_code=err_code,
            summary=err_msg,
            expected_day=ctx.expected_trade_day,
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    today = ctx.as_of.date()
    grace = timedelta(minutes=max(1, slot_grace_minutes))
    if not ctx.is_trading_day:
        assert ctx.last_session_on_or_before is not None
        check_day = ctx.last_session_on_or_before.isoformat()
        due_slots = list(MONITOR_SLOTS)
        in_grace: set[str] = set()
        overdue: set[str] = set(MONITOR_SLOTS)
        is_idle = True
        next_expected = _format_iso(_combine(ctx.next_session, MONITOR_SLOTS[0])) if ctx.next_session else ""
    elif ctx.as_of < _combine(today, MONITOR_SLOTS[0]):
        assert ctx.prev_session is not None
        check_day = ctx.prev_session.isoformat()
        due_slots = list(MONITOR_SLOTS)
        in_grace = set()
        overdue = set(MONITOR_SLOTS)
        is_idle = True
        next_expected = _format_iso(_combine(today, MONITOR_SLOTS[0]))
    else:
        check_day = today.isoformat()
        due_slots = []
        in_grace = set()
        overdue = set()
        next_slot_dt: datetime | None = None
        for slot in MONITOR_SLOTS:
            slot_dt = _combine(today, slot)
            if ctx.as_of < slot_dt:
                if next_slot_dt is None:
                    next_slot_dt = slot_dt
                continue
            due_slots.append(slot)
            if ctx.as_of <= slot_dt + grace:
                in_grace.add(slot)
            else:
                overdue.add(slot)
        is_idle = False
        if next_slot_dt is not None:
            next_expected = _format_iso(next_slot_dt)
        elif ctx.next_session is not None:
            next_expected = _format_iso(_combine(ctx.next_session, MONITOR_SLOTS[0]))
        else:
            next_expected = ""

    raw_deliveries = [
        d for d in data["deliveries"]
        if isinstance(d, Mapping) and str(d.get("slot", "")) in MONITOR_SLOTS
    ]
    raw_reports = [
        r for r in data["reports"]
        if isinstance(r, Mapping) and str(r.get("slot", "")) in MONITOR_SLOTS
    ]

    eff_mode = monitor_mode
    if eff_mode == "auto":
        snap_mode = str(data.get("monitor_mode") or "").strip().lower()
        if snap_mode in {"push", "record"}:
            eff_mode = snap_mode
        elif raw_deliveries:
            eff_mode = "push"
        elif any(str(r.get("mode", "")) == "record" for r in raw_reports):
            eff_mode = "record"
        else:
            eff_mode = "push"

    eff_channel = str(required_channel or "qq").strip().lower()
    eff_alert_push = alert_push_mode
    if eff_alert_push == "auto":
        snap_apm = str(data.get("alert_push_mode") or "").strip().lower()
        eff_alert_push = snap_apm if snap_apm in {"record", "push", "disabled"} else "record"

    eff_alert_enabled = alert_enabled if alert_enabled is not None else data.get("alert_enabled")

    # Group deliveries by slot while keeping QQ vs non-QQ channels distinct!
    qq_deliveries_by_slot: dict[str, Mapping[str, Any]] = {}
    other_deliveries_by_slot: dict[str, Mapping[str, Any]] = {}
    for row in raw_deliveries:
        if str(row.get("day", "")) != check_day:
            continue
        slot = str(row["slot"])
        ch = str(row.get("channel") or "").strip().lower()
        if ch == eff_channel:
            if slot not in qq_deliveries_by_slot:
                qq_deliveries_by_slot[slot] = row
        else:
            if slot not in other_deliveries_by_slot:
                other_deliveries_by_slot[slot] = row

    reports_by_slot: dict[str, Mapping[str, Any]] = {}
    for row in raw_reports:
        if str(row.get("day", "")) == check_day and str(row.get("mode", eff_mode)) == eff_mode:
            slot = str(row["slot"])
            if slot not in reports_by_slot:
                reports_by_slot[slot] = row

    ok_slots: list[str] = []
    waiting_slots: list[str] = []
    failed_slots: list[str] = []
    missing_slots: list[str] = []
    non_qq_slots: list[str] = []
    issues: list[str] = []
    primary_error_code = "OK"

    for slot in due_slots:
        if eff_mode == "push":
            drow = qq_deliveries_by_slot.get(slot)
            if drow is None:
                if slot in other_deliveries_by_slot:
                    non_qq_slots.append(slot)
                elif slot in in_grace:
                    waiting_slots.append(slot)
                else:
                    missing_slots.append(slot)
                continue
            dstate = str(drow.get("state", "")).strip().lower()
            if dstate in {"accepted", "delivered"}:
                ok_slots.append(slot)
            elif dstate == "sending":
                ts = parse_timestamp(drow.get("updated_at"))
                if ts is not None and (ctx.as_of - ts).total_seconds() <= sending_stale_seconds:
                    waiting_slots.append(slot)
                else:
                    failed_slots.append(slot)
                    primary_error_code = "MONITOR_SENDING_STALE"
                    issues.append(f"{slot} 发送中超时未回执")
            else:
                failed_slots.append(slot)
                primary_error_code = "MONITOR_DELIVERY_FAILED"
                issues.append(f"{slot} QQ 投递状态异常")
        else:
            rrow = reports_by_slot.get(slot)
            if rrow is not None:
                ok_slots.append(slot)
            elif slot in in_grace:
                waiting_slots.append(slot)
            else:
                missing_slots.append(slot)

    # Latest observed day and timestamp strictly from verified channel (or record reports)
    if eff_mode == "push":
        verified_rows = [
            r for r in raw_deliveries
            if str(r.get("channel") or "").strip().lower() == eff_channel
        ]
    else:
        verified_rows = [r for r in raw_reports if str(r.get("mode", eff_mode)) == eff_mode]
    all_days = [str(r.get("day", "")) for r in verified_rows if parse_iso_day(r.get("day"))]
    actual_day = max(all_days) if all_days else ""
    timestamps = [
        parse_timestamp(r.get("updated_at") if eff_mode == "push" else r.get("built_at"))
        for r in verified_rows
    ]
    valid_ts = [ts for ts in timestamps if ts is not None]
    last_updated = _format_iso(max(valid_ts)) if valid_ts else ""

    qq_verified = (eff_mode != "push") or (
        not non_qq_slots and not missing_slots and not failed_slots
    )
    slot_status = "green"
    if non_qq_slots:
        slot_status = "red"
        qq_verified = False
        primary_error_code = "MONITOR_QQ_UNVERIFIED"
        issues.append(
            f"QQ 未验证：{check_day} 时点 {','.join(non_qq_slots)} 缺少 channel={eff_channel} 投递记录"
        )
    if failed_slots or missing_slots:
        slot_status = "red"
        if primary_error_code == "OK":
            primary_error_code = "MONITOR_SLOT_MISSED" if missing_slots else "MONITOR_DELIVERY_FAILED"
        if missing_slots:
            issues.append(f"{check_day} 缺失已过窗时点: {','.join(missing_slots)}")
    elif waiting_slots and slot_status == "green":
        slot_status = "yellow"
        primary_error_code = "MONITOR_SLOT_WAITING"

    # Evaluate price-alert subsystem (strictly respecting trading hours & ALERT_PUSH_MODE)
    alert_status = "green"
    alert_rt = data.get("alert_runtime")
    in_alert_window = _in_alert_trading_window(ctx)
    alert_hb_str = ""
    alert_calendar_ok = True
    alert_quote_ok = True

    if isinstance(alert_rt, Mapping):
        alert_hb = parse_timestamp(alert_rt.get("heartbeat_at") or alert_rt.get("checked_at"))
        alert_hb_str = _format_iso(alert_hb)
        alert_calendar_ok = bool(alert_rt.get("calendar_ok", True))
        alert_quote_ok = bool(alert_rt.get("quote_ok", True))
        if not alert_calendar_ok:
            alert_status = "red"
            if primary_error_code == "OK":
                primary_error_code = "CALENDAR_UNAVAILABLE"
            issues.append("价格预警交易日历不可用")
        elif in_alert_window:
            if alert_hb is None or (ctx.as_of - alert_hb).total_seconds() > alert_stale_seconds:
                alert_status = "red"
                if primary_error_code == "OK":
                    primary_error_code = "MONITOR_ALERT_HEARTBEAT_STALE"
                issues.append("盘中价格预警轮询心跳超时")
            elif not alert_quote_ok:
                alert_status = worst_status(alert_status, "yellow")
                if primary_error_code == "OK":
                    primary_error_code = "MONITOR_ALERT_QUOTE_DELAYED"
                issues.append("盘中预警实时行情延迟")
    elif eff_alert_enabled is True and in_alert_window:
        alert_status = "red"
        if primary_error_code == "OK":
            primary_error_code = "MONITOR_ALERT_HEARTBEAT_STALE"
        issues.append("盘中价格预警已启用但缺少心跳记录")

    # Check failed QQ-push alert events on check_day (record-only events never alarm)
    bad_alert_events = 0
    for ev in data.get("alert_events") or []:
        if not isinstance(ev, Mapping):
            continue
        if str(ev.get("delivery_mode", "")) != "qq":
            continue
        ev_ts = parse_timestamp(ev.get("updated_at") or ev.get("created_at"))
        if ev_ts is not None and ev_ts.date().isoformat() != check_day:
            continue
        ev_state = str(ev.get("state", "")).lower()
        if ev_state in {"rejected", "unknown"}:
            bad_alert_events += 1
        elif ev_state == "sending":
            if ev_ts is None or (ctx.as_of - ev_ts).total_seconds() > sending_stale_seconds:
                bad_alert_events += 1
    if bad_alert_events > 0:
        alert_status = "red"
        if primary_error_code == "OK":
            primary_error_code = "MONITOR_ALERT_EVENT_FAILED"
        issues.append(f"QQ 预警存在 {bad_alert_events} 条未确认/被拒事件")

    final_status = worst_status(slot_status, alert_status)
    if final_status == "green":
        if is_idle and not ctx.is_trading_day:
            state = "idle_non_trading"
            primary_error_code = "IDLE_NON_TRADING"
            summary = f"休市日无新简报；上一交易日 {check_day} 全部 {len(ok_slots)}/{len(due_slots)} 时点正常"
        elif is_idle:
            state = "pre_first_slot"
            primary_error_code = "PRE_FIRST_SLOT"
            summary = f"盘前 09:00 首报未到；上一交易日 {check_day} 全部 {len(ok_slots)}/{len(due_slots)} 时点正常"
        else:
            state = "ok"
            primary_error_code = "OK"
            summary = f"{check_day} 已到期 {len(ok_slots)}/{len(due_slots)} 时点正常（预警模式: {eff_alert_push}）"
    elif final_status == "yellow":
        state = "waiting" if waiting_slots else "degraded"
        if waiting_slots:
            summary = f"{check_day} 时点 {','.join(waiting_slots)} 处于宽限生成窗口内"
        else:
            summary = "；".join(issues) or "价格预警处于降级关注状态"
    else:
        state = "qq_unverified" if (non_qq_slots and not failed_slots and not missing_slots) else "failed"
        summary = "；".join(issues) or f"{check_day} 简报或预警存在异常"

    return _service_result(
        service_id="monitor_qq",
        name=name,
        status=final_status,
        state=state,
        error_code=primary_error_code,
        summary=summary,
        expected_day=check_day,
        actual_day=actual_day,
        last_updated=last_updated,
        next_expected_at=next_expected,
        details={
            "source": data["source"],
            "monitor_mode": eff_mode,
            "required_channel": eff_channel,
            "qq_verified": qq_verified,
            "alert_push_mode": eff_alert_push,
            "due_slots": due_slots,
            "ok_slots": ok_slots,
            "waiting_slots": waiting_slots,
            "failed_slots": failed_slots,
            "missing_slots": missing_slots,
            "non_qq_slots": non_qq_slots,
            "alert_in_window": in_alert_window,
            "alert_heartbeat_at": alert_hb_str,
            "alert_calendar_ok": alert_calendar_ok,
            "alert_quote_ok": alert_quote_ok,
            "bad_qq_alert_events": bad_alert_events,
        },
    )


def evaluate_data_refresh(
    *,
    now: datetime | None = None,
    cal: CalendarContext | None = None,
    refresh_status: Path | Mapping[str, Any] | None = None,
    worker_status: Path | Mapping[str, Any] | None = None,
    grace_minutes: int = DEFAULT_REFRESH_GRACE_MINUTES,
) -> dict[str, Any]:
    """Evaluate `data_refresh` (`refresh-status.json` / `status.json`) on 08:30 & 20:30 windows."""
    ctx = cal or build_calendar_context(now)
    name = "历史数据与页面刷新"
    if not ctx.available:
        return _service_result(
            service_id="data_refresh",
            name=name,
            status="red",
            state="calendar_unavailable",
            error_code="CALENDAR_UNAVAILABLE",
            summary=ctx.error,
            expected_day="",
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    if refresh_status is None and worker_status is None:
        return _service_result(
            service_id="data_refresh",
            name=name,
            status="red",
            state="missing_input",
            error_code="MISSING_INPUT",
            summary="未配置刷新状态文件（refresh-status.json / status.json）",
            expected_day=ctx.expected_trade_day,
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    pub_data: dict[str, Any] | None = None
    wrk_data: dict[str, Any] | None = None
    try:
        if refresh_status is not None:
            pub_data = _read_json_mapping(refresh_status)
        if worker_status is not None:
            wrk_data = _read_json_mapping(worker_status)
    except FileNotFoundError:
        return _service_result(
            service_id="data_refresh",
            name=name,
            status="red",
            state="missing_input",
            error_code="MISSING_INPUT",
            summary="刷新状态文件不存在",
            expected_day=ctx.expected_trade_day,
            actual_day="",
            last_updated="",
            next_expected_at="",
        )
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return _service_result(
            service_id="data_refresh",
            name=name,
            status="red",
            state="corrupt_input",
            error_code="CORRUPT_INPUT",
            summary="数据损坏：刷新状态 JSON 格式损坏或不可读",
            expected_day=ctx.expected_trade_day,
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    primary = pub_data if pub_data is not None else wrk_data
    assert primary is not None
    raw_state_val = primary.get("state")
    if not isinstance(raw_state_val, str):
        raw_state = ""
    else:
        raw_state = raw_state_val.strip().lower()
    raw_day = primary.get("day")
    raw_time = primary.get("time")

    if raw_state not in {"ok", "blocked"}:
        return _service_result(
            service_id="data_refresh",
            name=name,
            status="red",
            state="corrupt_input",
            error_code="CORRUPT_INPUT",
            summary="数据损坏：刷新状态字段无效",
            expected_day=ctx.expected_trade_day,
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    parsed_time = parse_timestamp(raw_time)
    if raw_time is not None and parsed_time is None:
        return _service_result(
            service_id="data_refresh",
            name=name,
            status="red",
            state="corrupt_input",
            error_code="CORRUPT_INPUT",
            summary="数据损坏：刷新状态时间戳格式无效",
            expected_day=ctx.expected_trade_day,
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    parsed_day: date | None = None
    today = ctx.as_of.date()
    if raw_day not in (None, ""):
        parsed_day = parse_iso_day(raw_day)
        if parsed_day is None:
            return _service_result(
                service_id="data_refresh",
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary="数据损坏：刷新状态数据日期格式无效",
                expected_day=ctx.expected_trade_day,
                actual_day="",
                last_updated=_format_iso(parsed_time),
                next_expected_at="",
            )
        if parsed_day > today:
            return _service_result(
                service_id="data_refresh",
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary=f"数据损坏：刷新状态数据日期 {parsed_day.isoformat()} 晚于当前日期",
                expected_day=ctx.expected_trade_day,
                actual_day=parsed_day.isoformat(),
                last_updated=_format_iso(parsed_time),
                next_expected_at="",
            )

    pending_flag, pending_ok = _parse_optional_bool((wrk_data or primary).get("pending"), default=False)
    if not pending_ok:
        return _service_result(
            service_id="data_refresh",
            name=name,
            status="red",
            state="corrupt_input",
            error_code="CORRUPT_INPUT",
            summary="数据损坏：刷新状态 pending 字段类型无效",
            expected_day=ctx.expected_trade_day,
            actual_day=parsed_day.isoformat() if parsed_day else "",
            last_updated=_format_iso(parsed_time),
            next_expected_at="",
        )

    worker_state = raw_state
    worker_day = parsed_day
    if wrk_data is not None:
        ws_raw = wrk_data.get("state")
        if not isinstance(ws_raw, str) or ws_raw.strip().lower() not in {"ok", "blocked"}:
            return _service_result(
                service_id="data_refresh",
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary="数据损坏：内部 status.json 状态字段无效",
                expected_day=ctx.expected_trade_day,
                actual_day=parsed_day.isoformat() if parsed_day else "",
                last_updated=_format_iso(parsed_time),
                next_expected_at="",
            )
        worker_state = ws_raw.strip().lower()
        if wrk_data.get("day") not in (None, ""):
            worker_day = parse_iso_day(wrk_data.get("day"))
            if worker_day is None:
                return _service_result(
                    service_id="data_refresh",
                    name=name,
                    status="red",
                    state="corrupt_input",
                    error_code="CORRUPT_INPUT",
                    summary="数据损坏：内部 status.json 日期格式无效",
                    expected_day=ctx.expected_trade_day,
                    actual_day=parsed_day.isoformat() if parsed_day else "",
                    last_updated=_format_iso(parsed_time),
                    next_expected_at="",
                )
        else:
            worker_day = None

    # Allowlist-only safe error type (NEVER echo arbitrary raw error strings!)
    worker_error_type = _safe_exception_label((wrk_data or primary).get("error"))
    discrepancy = (
        pub_data is not None
        and wrk_data is not None
        and (worker_state != raw_state or worker_day != parsed_day)
    )

    grace = timedelta(minutes=max(1, grace_minutes))
    actual_day_str = parsed_day.isoformat() if parsed_day else ""
    last_updated = _format_iso(parsed_time)

    if not ctx.is_trading_day:
        assert ctx.last_session_on_or_before is not None
        expected_day_date = ctx.last_session_on_or_before
        expected_day = expected_day_date.isoformat()
        next_expected = _format_iso(_combine(ctx.next_session, REFRESH_MORNING_HHMM)) if ctx.next_session else ""
        if raw_state == "blocked" or worker_state == "blocked":
            status, state, err_code = "red", "blocked", "REFRESH_BLOCKED"
            summary = "页面刷新受阻，请核查云端构建与发布日志"
        elif parsed_day is None or parsed_day < expected_day_date:
            status, state, err_code = "red", "stale", "REFRESH_STALE"
            summary = f"休市日核对发现页面滞后：当前 {actual_day_str or '空'}，应至少更新至 {expected_day}"
        elif pending_flag or discrepancy:
            status, state, err_code = "yellow", "pending", "REFRESH_PENDING"
            summary = f"休市日数据已至 {actual_day_str}，但存在待恢复发布或双状态文件不一致"
        else:
            status, state, err_code = "green", "idle_non_trading", "IDLE_NON_TRADING"
            summary = f"休市日无需刷新，页面与历史数据已截至上一交易日 {actual_day_str}"
    else:
        assert ctx.prev_session is not None
        prev_day_date = ctx.prev_session
        morning_start = _combine(today, REFRESH_MORNING_HHMM)
        morning_end = morning_start + grace
        evening_start = _combine(today, REFRESH_EVENING_HHMM)
        evening_end = evening_start + grace

        if ctx.as_of < evening_start:
            expected_day_date = prev_day_date
            expected_day = expected_day_date.isoformat()
            next_expected = _format_iso(morning_start if ctx.as_of < morning_start else evening_start)
            if raw_state == "blocked" or worker_state == "blocked":
                status, state, err_code = "red", "blocked", "REFRESH_BLOCKED"
                summary = "页面刷新受阻，请核查构建与快照日志"
            elif parsed_day is not None and parsed_day >= expected_day_date:
                if pending_flag or discrepancy:
                    status, state, err_code = "yellow", "pending", "REFRESH_PENDING"
                    summary = f"数据已至 {actual_day_str}，存在待恢复发布或状态不一致"
                else:
                    status, state, err_code = "green", "ok", "OK"
                    summary = f"数据与页面已刷新至 {actual_day_str}（晚间 20:30 刷新当日）"
            elif ctx.as_of <= morning_end:
                status, state, err_code = "yellow", "waiting", "REFRESH_WAITING"
                summary = f"处于 08:30 早间补采窗口前/内，等待刷新至 {expected_day}"
            else:
                status, state, err_code = "red", "stale", "REFRESH_STALE"
                summary = f"早间 08:30 补采窗口已过，页面仍滞后于 {expected_day}（当前 {actual_day_str or '空'}）"
        else:
            expected_day_date = today
            expected_day = expected_day_date.isoformat()
            next_expected = _format_iso(_combine(ctx.next_session, REFRESH_MORNING_HHMM)) if ctx.next_session else ""
            if raw_state == "blocked" or worker_state == "blocked":
                status, state, err_code = "red", "blocked", "REFRESH_BLOCKED"
                summary = "晚间刷新受阻，页面保留上一版本"
            elif parsed_day is not None and parsed_day >= expected_day_date:
                if pending_flag or discrepancy:
                    status, state, err_code = "yellow", "pending", "REFRESH_PENDING"
                    summary = f"当日数据已至 {actual_day_str}，存在待恢复发布标记"
                else:
                    status, state, err_code = "green", "ok", "OK"
                    summary = f"当日 {actual_day_str} 历史数据与手机页面已刷新完成"
            elif ctx.as_of <= evening_end and parsed_day is not None and parsed_day >= prev_day_date:
                status, state, err_code = "yellow", "waiting", "REFRESH_WAITING"
                summary = f"处于 20:30 晚间更新窗口内，等待发布 {expected_day}（当前 {actual_day_str}）"
            else:
                status, state, err_code = "red", "stale", "REFRESH_STALE"
                summary = f"晚间 20:30 刷新窗口已过，尚未更新至 {expected_day}（当前 {actual_day_str or '空'}）"

    return _service_result(
        service_id="data_refresh",
        name=name,
        status=status,
        state=state,
        error_code=err_code,
        summary=summary,
        expected_day=expected_day,
        actual_day=actual_day_str,
        last_updated=last_updated,
        next_expected_at=next_expected,
        details={
            "refresh_state": raw_state,
            "worker_state": worker_state,
            "pending": pending_flag,
            "discrepancy": discrepancy,
            "error_type": worker_error_type if (raw_state == "blocked" or worker_state == "blocked") else "",
        },
    )


def _parse_last_status_input(source: Path | str | Mapping[str, Any]) -> dict[str, Any]:
    """Parse `last-status` file/string/dict into normalized `{state, day, checked_at}`."""
    known = {
        "quiet",
        "accepted",
        "duplicate",
        "waiting",
        "outside_window",
        "disabled",
        "rejected",
        "unknown",
        "sending",
        "unavailable",
    }
    if isinstance(source, Mapping):
        st = str(source.get("state") or "").strip().lower()
        if st not in known:
            raise ValueError("last_status_unrecognized")
        return {
            "state": st,
            "day": str(source.get("day") or "").strip(),
            "checked_at": str(source.get("checked_at") or source.get("time") or "").strip(),
        }
    if isinstance(source, Path):
        if not source.is_file():
            raise FileNotFoundError("last_status_missing")
        text = source.read_text(encoding="utf-8-sig").strip()
    elif isinstance(source, str):
        text = source.strip()
    else:
        raise ValueError("last_status_invalid_type")
    if not text:
        raise ValueError("last_status_empty")
    if text.startswith("{"):
        parsed = json.loads(text)
        if not isinstance(parsed, dict):
            raise ValueError("last_status_invalid_json")
        st = str(parsed.get("state") or "").strip().lower()
        if st not in known:
            raise ValueError("last_status_unrecognized")
        return {
            "state": st,
            "day": str(parsed.get("day") or "").strip(),
            "checked_at": str(parsed.get("checked_at") or parsed.get("time") or "").strip(),
        }
    first = text.splitlines()[0].strip()
    lower = first.lower()
    if lower.startswith("fund-review unavailable"):
        return {"state": "unavailable", "day": "", "checked_at": ""}
    parts = first.split()
    if len(parts) >= 2 and parse_iso_day(parts[0]) is not None:
        tok = parts[1].lower()
        if tok not in known:
            raise ValueError("last_status_unrecognized")
        return {"state": tok, "day": parts[0], "checked_at": ""}
    token = parts[0].lower()
    if token not in known:
        raise ValueError("last_status_unrecognized")
    return {"state": token, "day": "", "checked_at": ""}


def _fund_deadline(nav_day: date) -> datetime:
    """Next-morning 08:30 cutoff following `nav_day` (matches `fund_review.py` 08:15 final check)."""
    return _combine(nav_day + timedelta(days=1), FUND_MORNING_DEADLINE_HHMM)


def evaluate_fund_review(
    *,
    now: datetime | None = None,
    cal: CalendarContext | None = None,
    fund_review_db: Path | None = None,
    last_status: Path | str | Mapping[str, Any] | None = None,
    sending_stale_seconds: int = DEFAULT_FUND_SENDING_STALE_SECONDS,
) -> dict[str, Any]:
    """Evaluate `fund_review` (`fund-review.sqlite` / `last-status`) against evening & 08:15 windows."""
    ctx = cal or build_calendar_context(now)
    name = "场外基金复核"
    if not ctx.available:
        return _service_result(
            service_id="fund_review",
            name=name,
            status="red",
            state="calendar_unavailable",
            error_code="CALENDAR_UNAVAILABLE",
            summary=ctx.error,
            expected_day="",
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    if fund_review_db is None and last_status is None:
        return _service_result(
            service_id="fund_review",
            name=name,
            status="red",
            state="missing_input",
            error_code="MISSING_INPUT",
            summary="未配置场外复核库（fund-review.sqlite）或 last-status",
            expected_day=ctx.expected_trade_day,
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    reviews_by_day: dict[str, dict[str, str]] = {}
    has_db = False
    if fund_review_db is not None:
        try:
            with closing(_open_readonly_sqlite(fund_review_db)) as db:
                has_table = db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='reviews'"
                ).fetchone()
                if not has_table:
                    return _service_result(
                        service_id="fund_review",
                        name=name,
                        status="red",
                        state="corrupt_input",
                        error_code="CORRUPT_INPUT",
                        summary="数据损坏：场外复核库缺少 reviews 表",
                        expected_day=ctx.expected_trade_day,
                        actual_day="",
                        last_updated="",
                        next_expected_at="",
                    )
                for row in db.execute(
                    "SELECT day, state, checked_at FROM reviews ORDER BY day DESC LIMIT 60"
                ).fetchall():
                    reviews_by_day[str(row["day"])] = {
                        "day": str(row["day"]),
                        "state": str(row["state"]).strip().lower(),
                        "checked_at": str(row["checked_at"]),
                    }
                has_db = True
        except FileNotFoundError:
            if last_status is None:
                return _service_result(
                    service_id="fund_review",
                    name=name,
                    status="red",
                    state="missing_input",
                    error_code="MISSING_INPUT",
                    summary="未找到场外复核库 fund-review.sqlite",
                    expected_day=ctx.expected_trade_day,
                    actual_day="",
                    last_updated="",
                    next_expected_at="",
                )
        except (sqlite3.Error, OSError, TypeError, ValueError):
            return _service_result(
                service_id="fund_review",
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary="数据损坏：场外复核库无法读取或文件损坏",
                expected_day=ctx.expected_trade_day,
                actual_day="",
                last_updated="",
                next_expected_at="",
            )

    last_stat_info: dict[str, Any] | None = None
    if last_status is not None:
        try:
            last_stat_info = _parse_last_status_input(last_status)
        except FileNotFoundError:
            if not has_db:
                return _service_result(
                    service_id="fund_review",
                    name=name,
                    status="red",
                    state="missing_input",
                    error_code="MISSING_INPUT",
                    summary="未找到场外复核 last-status 文件",
                    expected_day=ctx.expected_trade_day,
                    actual_day="",
                    last_updated="",
                    next_expected_at="",
                )
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            return _service_result(
                service_id="fund_review",
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary="数据损坏：场外复核 last-status 内容损坏或不可解析",
                expected_day=ctx.expected_trade_day,
                actual_day="",
                last_updated="",
                next_expected_at="",
            )

    today = ctx.as_of.date()
    latest_db_day = max(reviews_by_day) if reviews_by_day else ""
    latest_db_ts = (
        _format_iso(parse_timestamp(reviews_by_day[latest_db_day]["checked_at"]))
        if latest_db_day
        else ""
    )
    ls_state = str(last_stat_info["state"]) if last_stat_info else ""
    ls_day = str(last_stat_info.get("day") or "") if last_stat_info else ""
    ls_ts = _format_iso(parse_timestamp(last_stat_info.get("checked_at"))) if last_stat_info else ""

    if not ctx.is_trading_day:
        assert ctx.last_session_on_or_before is not None
        target_day_date = ctx.last_session_on_or_before
        target_day = target_day_date.isoformat()
        deadline = _fund_deadline(target_day_date)
        next_expected = _format_iso(_combine(ctx.next_session, FUND_EVENING_START_HHMM)) if ctx.next_session else ""
        rec = reviews_by_day.get(target_day)
        if rec is not None:
            rstate = rec["state"]
            checked_dt = parse_timestamp(rec["checked_at"])
            if rstate in {"quiet", "accepted"}:
                status, state, err_code = "green", "idle_non_trading", "IDLE_NON_TRADING"
                summary = f"休市日无新净值；上一交易日 {target_day} 复核完成（{rstate}）"
            elif rstate == "sending":
                if checked_dt is not None and (ctx.as_of - checked_dt).total_seconds() <= sending_stale_seconds:
                    status, state, err_code = "yellow", "sending", "FUND_WAITING"
                    summary = f"上一交易日 {target_day} 复核正在发送中"
                else:
                    status, state, err_code = "red", "stale_sending", "FUND_SENDING_STALE"
                    summary = f"上一交易日 {target_day} 复核遗留 sending 超时，须人工核实"
            else:
                status = "red"
                state = rstate if rstate in {"rejected", "unknown"} else "unknown"
                err_code = "FUND_REJECTED" if state == "rejected" else "FUND_UNKNOWN"
                summary = f"上一交易日 {target_day} 复核异常（{state}），不自动重发，须人工核实"
        elif not has_db and last_stat_info is not None:
            if ls_state in {"rejected", "unknown", "unavailable"}:
                status, state = "red", ls_state
                err_code = f"FUND_{ls_state.upper()}"
                summary = f"场外复核最近状态异常（{ls_state}），须人工核查"
            elif ls_state == "sending":
                status, state, err_code = "red", "stale_sending", "FUND_SENDING_STALE"
                summary = "场外复核停留在 sending 状态，须人工核实"
            elif ls_state == "disabled":
                status, state, err_code = "yellow", "disabled", "FUND_DISABLED"
                summary = "场外复核当前处于停用/未开启推送状态"
            else:
                status, state, err_code = "green", "idle_non_trading", "IDLE_NON_TRADING"
                summary = f"休市日无新净值（last-status={ls_state}）"
        else:
            if ctx.as_of <= deadline:
                status, state, err_code = "yellow", "waiting", "FUND_WAITING"
                summary = f"次日早间 08:15 复核窗口前/内，等待上一交易日 {target_day} 最终复核"
            else:
                status, state, err_code = "red", "missed", "FUND_MISSED"
                summary = f"已过 08:30 截止时间，缺少上一交易日 {target_day} 复核记录"
        actual_day = target_day if rec else (latest_db_day or ls_day)
        last_updated = _format_iso(parse_timestamp(rec["checked_at"])) if rec else (latest_db_ts or ls_ts)
    else:
        assert ctx.prev_session is not None
        evening_start = _combine(today, FUND_EVENING_START_HHMM)
        if ctx.as_of < evening_start:
            target_day_date = ctx.prev_session
            next_expected = _format_iso(evening_start)
        else:
            target_day_date = today
            next_evening = next(
                (
                    _combine(today, (hh, 15))
                    for hh in (20, 21, 22, 23)
                    if _combine(today, (hh, 15)) > ctx.as_of
                ),
                None,
            )
            next_expected = _format_iso(
                next_evening if next_evening is not None else _combine(today + timedelta(days=1), FUND_MORNING_SLOT_HHMM)
            )
        target_day = target_day_date.isoformat()
        deadline = _fund_deadline(target_day_date)
        rec = reviews_by_day.get(target_day)
        if rec is not None and rec["state"] in {"quiet", "accepted"} and target_day_date == today:
            next_expected = (
                _format_iso(_combine(ctx.next_session, FUND_EVENING_START_HHMM))
                if ctx.next_session
                else ""
            )

        if rec is not None:
            rstate = rec["state"]
            checked_dt = parse_timestamp(rec["checked_at"])
            if rstate in {"quiet", "accepted"}:
                status, state, err_code = "green", rstate, "OK"
                summary = f"{target_day} 场外基金复核已完成（{rstate}）"
            elif rstate == "sending":
                if checked_dt is not None and (ctx.as_of - checked_dt).total_seconds() <= sending_stale_seconds:
                    status, state, err_code = "yellow", "sending", "FUND_WAITING"
                    summary = f"{target_day} 场外基金复核正在发送中"
                else:
                    status, state, err_code = "red", "stale_sending", "FUND_SENDING_STALE"
                    summary = f"{target_day} 场外基金复核遗留 sending 超时，须人工核实"
            else:
                status = "red"
                state = rstate if rstate in {"rejected", "unknown"} else "unknown"
                err_code = "FUND_REJECTED" if state == "rejected" else "FUND_UNKNOWN"
                summary = f"{target_day} 场外基金复核失败或结果未知（{state}），严禁自动重发"
            actual_day = target_day
            last_updated = _format_iso(checked_dt)
        else:
            if ls_state in {"rejected", "unknown"}:
                status, state = "red", ls_state
                err_code = "FUND_REJECTED" if ls_state == "rejected" else "FUND_UNKNOWN"
                summary = f"{target_day} 场外复核状态为 {ls_state}，须人工核实"
            elif ls_state == "sending":
                status, state, err_code = "red", "stale_sending", "FUND_SENDING_STALE"
                summary = f"{target_day} 场外复核停留在 sending 状态，须人工核实"
            elif not has_db and ls_state in {"quiet", "accepted", "duplicate"} and (not ls_day or ls_day == target_day):
                status, state, err_code = "green", ls_state, "OK"
                summary = f"{target_day} 场外基金复核已完成（last-status={ls_state}）"
            elif ls_state == "disabled":
                status, state, err_code = "yellow", "disabled", "FUND_DISABLED"
                summary = "场外复核推送未启用（disabled）"
            elif ctx.as_of <= deadline:
                status, state, err_code = "yellow", "waiting", "FUND_WAITING"
                if ls_state == "unavailable":
                    err_code = "FUND_UNAVAILABLE"
                    summary = f"{target_day} 净值抓取暂时不可用，仍处于次日 08:30 截止前重试窗口"
                elif target_day_date == today:
                    summary = f"晚间 20:15–23:15 窗口内，等待 {target_day} 4 只场外基金净值到齐"
                else:
                    summary = f"次日早间 08:15 最终窗口内，等待 {target_day} 场外净值复核"
            else:
                status, state, err_code = "red", "missed", "FUND_MISSED"
                summary = f"已过次日 08:30 截止时间，缺少 {target_day} 场外复核记录"
            actual_day = latest_db_day or ls_day
            last_updated = latest_db_ts or ls_ts

    return _service_result(
        service_id="fund_review",
        name=name,
        status=status,
        state=state,
        error_code=err_code,
        summary=summary,
        expected_day=target_day,
        actual_day=actual_day,
        last_updated=last_updated,
        next_expected_at=next_expected,
        details={
            "has_db": has_db,
            "db_state_for_expected_day": reviews_by_day.get(target_day, {}).get("state", ""),
            "last_status": ls_state,
            "deadline_at": _format_iso(deadline),
        },
    )


def _load_paper_forward_from_db(db_path: Path) -> dict[str, Any]:
    with closing(_open_readonly_sqlite(db_path)) as db:
        tables = {
            row[0]
            for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        if "forward_reconciliations" not in tables:
            raise ValueError("missing_reconciliations_table")
        batch_ids: list[str] = []
        if "forward_batches" in tables:
            batch_ids = [
                str(r[0])
                for r in db.execute("SELECT batch_id FROM forward_batches ORDER BY created_at ASC").fetchall()
            ]
        if not batch_ids:
            batch_ids = [
                str(r[0])
                for r in db.execute(
                    "SELECT DISTINCT batch_id FROM forward_reconciliations ORDER BY batch_id ASC"
                ).fetchall()
            ]
        batch_reports: dict[str, dict[str, Any]] = {}
        missing_rec_batches: list[str] = []
        for bid in batch_ids:
            row = db.execute(
                """SELECT checked_at, due_day, status, exit_code, expected_count, settled_count,
                          trade_fill_count, next_plan_expected, next_plan_actual, latest_complete_day,
                          next_retry_at, retry_count
                   FROM forward_reconciliations WHERE batch_id=?
                   ORDER BY rowid DESC LIMIT 1""",
                (bid,),
            ).fetchone()
            if row is None:
                missing_rec_batches.append(bid)
                batch_reports[bid] = {
                    "batch_id": bid,
                    "checked_at": "",
                    "due_day": "",
                    "status": "blocked",
                    "exit_code": 78,
                    "expected_count": 0,
                    "settled_count": 0,
                    "next_plan_expected": 0,
                    "next_plan_actual": 0,
                    "latest_complete_day": "",
                    "next_retry_at": "",
                }
                continue
            batch_reports[bid] = {
                "batch_id": bid,
                "checked_at": str(row["checked_at"]),
                "due_day": str(row["due_day"]),
                "status": str(row["status"]).strip().lower(),
                "exit_code": int(row["exit_code"]),
                "expected_count": int(row["expected_count"]),
                "settled_count": int(row["settled_count"]),
                "trade_fill_count": int(row["trade_fill_count"]),
                "next_plan_expected": int(row["next_plan_expected"]),
                "next_plan_actual": int(row["next_plan_actual"]),
                "latest_complete_day": str(row["latest_complete_day"]),
                "next_retry_at": str(row["next_retry_at"]),
                "retry_count": int(row["retry_count"]),
            }
        if not batch_reports:
            return {
                "state": "complete",
                "integrity_state": "complete",
                "due_day": "",
                "latest_complete_day": "",
                "expected_count": 0,
                "settled_count": 0,
                "next_plan_expected": 0,
                "next_plan_actual": 0,
                "published_at": "",
                "batch_reports": {},
            }
        reps = list(batch_reports.values())
        if missing_rec_batches or any(r["status"] == "blocked" or r["exit_code"] == 78 for r in reps):
            comb_status = "blocked"
        elif any(r["status"] == "waiting" or r["exit_code"] == 75 for r in reps):
            comb_status = "waiting"
        elif all(r["status"] == "not_due" for r in reps):
            comb_status = "not_due"
        else:
            comb_status = "complete"
        latest_days = [r["latest_complete_day"] for r in reps if r["latest_complete_day"]]
        checked_times = [r["checked_at"] for r in reps if r["checked_at"]]
        return {
            "state": comb_status,
            "integrity_state": comb_status,
            "due_day": max((r["due_day"] for r in reps), default=""),
            "latest_complete_day": min(latest_days) if len(latest_days) == len(reps) and latest_days else "",
            "expected_count": sum(r["expected_count"] for r in reps),
            "settled_count": sum(r["settled_count"] for r in reps),
            "next_plan_expected": sum(r["next_plan_expected"] for r in reps),
            "next_plan_actual": sum(r["next_plan_actual"] for r in reps),
            "published_at": max(checked_times) if checked_times else "",
            "next_retry_at": next((r["next_retry_at"] for r in reps if r["next_retry_at"]), ""),
            "stale": comb_status in {"waiting", "blocked"},
            "batch_reports": batch_reports,
        }


def _evaluate_pf_batches(
    batches_raw: Any,
    *,
    today: date,
    expected_due_date: date,
    prev_before_due: date | None,
    past_deadline: bool,
    top_latest_date: date | None,
) -> tuple[dict[str, Any] | None, str | None]:
    """Strictly validate EVERY batch's status, counts, dates, and completeness.

    Returns (summary_dict, corrupt_reason). Never raises on malformed input.
    """
    if batches_raw is None:
        return {
            "present": False,
            "count": 0,
            "blocked": [],
            "waiting": [],
            "incomplete": [],
            "all_first_day_waiting": False,
        }, None
    if not isinstance(batches_raw, Mapping):
        return None, "批次报告字段类型无效"
    if len(batches_raw) == 0:
        return {
            "present": True,
            "count": 0,
            "blocked": [],
            "waiting": [],
            "incomplete": [],
            "all_first_day_waiting": False,
        }, None

    blocked: list[str] = []
    waiting: list[str] = []
    incomplete: list[str] = []
    valid_latest_dates: list[date] = []
    first_day_flags: list[bool] = []

    for raw_bid, rep in batches_raw.items():
        bid = _safe_batch_label(raw_bid)
        if not isinstance(rep, Mapping):
            return None, f"批次 {bid} 数据结构无效"

        bst_val = rep.get("status")
        bst = bst_val.strip().lower() if isinstance(bst_val, str) else ""
        if bst not in {"complete", "ok", "not_due", "waiting", "blocked", "error"}:
            return None, f"批次 {bid} 状态值无效"

        bcode_raw = rep.get("exit_code")
        bcode: int | None = None
        if bcode_raw is not None:
            bcode_parsed, ok_code = _parse_nonneg_int(bcode_raw, allow_none=False)
            if not ok_code:
                return None, f"批次 {bid} exit_code 类型无效"
            bcode = bcode_parsed

        # Strict integer checks on all 4 batch count fields
        b_exp, ok1 = _parse_nonneg_int(rep.get("expected_count"), allow_none=True, default=-1)
        b_set, ok2 = _parse_nonneg_int(rep.get("settled_count"), allow_none=True, default=-1)
        b_np_exp, ok3 = _parse_nonneg_int(rep.get("next_plan_expected"), allow_none=True, default=-1)
        b_np_act, ok4 = _parse_nonneg_int(rep.get("next_plan_actual"), allow_none=True, default=-1)
        if not (ok1 and ok2 and ok3 and ok4):
            return None, f"批次 {bid} 计数字段类型无效"

        has_count_fields = all(v >= 0 for v in (b_exp, b_set, b_np_exp, b_np_act))
        b_exp_val = max(0, b_exp)
        b_set_val = max(0, b_set)
        b_np_exp_val = max(0, b_np_exp)
        b_np_act_val = max(0, b_np_act)

        b_latest_raw = rep.get("latest_complete_day")
        b_latest: date | None = None
        if b_latest_raw not in (None, ""):
            b_latest = parse_iso_day(b_latest_raw)
            if b_latest is None or b_latest > today:
                return None, f"批次 {bid} latest_complete_day 无效"
            valid_latest_dates.append(b_latest)

        b_due_raw = rep.get("due_day")
        b_due: date | None = None
        if b_due_raw not in (None, ""):
            b_due = parse_iso_day(b_due_raw)
            if b_due is None or b_due > today:
                return None, f"批次 {bid} due_day 无效"

        # 1. Explicit blocked/error
        if bst in {"blocked", "error"} or (bcode is not None and bcode not in {0, 75}):
            blocked.append(bid)
            continue

        # 2. Explicit 0/0 empty batch (neither settlements nor plans expected!)
        if not has_count_fields or (b_exp_val == 0 and b_np_exp_val == 0):
            incomplete.append(bid)
            continue

        # 3. Partial settlements or partial plans (e.g., 12/25 settled or 10/25 plans) -> ALWAYS incomplete/RED!
        if has_count_fields:
            partial_settlement = (b_exp_val > 0 and 0 < b_set_val < b_exp_val) or (
                bst in {"complete", "ok", "not_due"} and b_exp_val > 0 and b_set_val < b_exp_val
            )
            partial_plans = (b_np_exp_val > 0 and 0 < b_np_act_val < b_np_exp_val) or (
                bst in {"complete", "ok", "not_due"} and b_np_exp_val > 0 and b_np_act_val < b_np_exp_val
            )
            if partial_settlement or partial_plans:
                incomplete.append(bid)
                continue

        # 4. Waiting status (partial counts were already caught in step 3; past_deadline escalates to deadline_missed)
        if bst == "waiting" or bcode == 75:
            if b_latest is not None and prev_before_due is not None and b_latest < prev_before_due:
                incomplete.append(bid)
            else:
                waiting.append(bid)
            continue

        # 5. Batch claims complete/ok/not_due: verify date completeness!
        if b_latest is None:
            incomplete.append(bid)
            continue
        if b_latest < expected_due_date:
            # If this batch already claims due_day == expected_due_date OR lags behind another batch/top_latest
            # OR lags >1 session behind expected_due_date OR deadline has passed -> RED incomplete!
            is_false_complete = (
                (b_due is not None and b_due >= expected_due_date)
                or (top_latest_date is not None and top_latest_date >= expected_due_date)
                or (prev_before_due is not None and b_latest < prev_before_due)
                or past_deadline
            )
            if is_false_complete:
                incomplete.append(bid)
            else:
                waiting.append(bid)
            continue

        # Batch is complete on expected_due_date; check if first-day waiting (0 settled, >0 plans)
        is_first_day = has_count_fields and b_exp_val == 0 and b_np_exp_val > 0 and b_np_act_val == b_np_exp_val
        first_day_flags.append(is_first_day)

    # Cross-batch date skew check: if some batches reached expected_due_date while others lagged -> RED!
    if valid_latest_dates and max(valid_latest_dates) >= expected_due_date and min(valid_latest_dates) < expected_due_date:
        for raw_bid, rep in batches_raw.items():
            bid = _safe_batch_label(raw_bid)
            if isinstance(rep, Mapping):
                bd = parse_iso_day(rep.get("latest_complete_day"))
                if bd is not None and bd < expected_due_date and bid not in incomplete and bid not in blocked:
                    incomplete.append(bid)

    return {
        "present": True,
        "count": len(batches_raw),
        "blocked": blocked,
        "waiting": waiting,
        "incomplete": incomplete,
        "all_first_day_waiting": bool(first_day_flags) and all(first_day_flags),
    }, None


def evaluate_paper_forward(
    *,
    now: datetime | None = None,
    cal: CalendarContext | None = None,
    paper_forward_json: Path | Mapping[str, Any] | None = None,
    paper_forward_db: Path | None = None,
    expected_batch_ids: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Evaluate `paper_forward` (`paper-forward.json` / `forward_reconciliations`) by trading calendar."""
    ctx = cal or build_calendar_context(now)
    name = "五策略前瞻验证"
    if not ctx.available:
        return _service_result(
            service_id="paper_forward",
            name=name,
            status="red",
            state="calendar_unavailable",
            error_code="CALENDAR_UNAVAILABLE",
            summary=ctx.error,
            expected_day="",
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    if paper_forward_json is None and paper_forward_db is None:
        return _service_result(
            service_id="paper_forward",
            name=name,
            status="red",
            state="missing_input",
            error_code="MISSING_INPUT",
            summary="未配置纸面前瞻状态文件（paper-forward.json）或台账库",
            expected_day=ctx.expected_trade_day,
            actual_day="",
            last_updated="",
            next_expected_at="",
        )

    payload: dict[str, Any] | None = None
    db_payload: dict[str, Any] | None = None
    if paper_forward_json is not None:
        try:
            payload = _read_json_mapping(paper_forward_json)
        except FileNotFoundError:
            return _service_result(
                service_id="paper_forward",
                name=name,
                status="red",
                state="missing_input",
                error_code="MISSING_INPUT",
                summary="未找到纸面前瞻状态文件 paper-forward.json",
                expected_day=ctx.expected_trade_day,
                actual_day="",
                last_updated="",
                next_expected_at="",
            )
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            return _service_result(
                service_id="paper_forward",
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary="数据损坏：纸面前瞻状态文件 paper-forward.json 格式损坏",
                expected_day=ctx.expected_trade_day,
                actual_day="",
                last_updated="",
                next_expected_at="",
            )

    if paper_forward_db is not None:
        try:
            db_payload = _load_paper_forward_from_db(paper_forward_db)
        except FileNotFoundError:
            if payload is None:
                return _service_result(
                    service_id="paper_forward",
                    name=name,
                    status="red",
                    state="missing_input",
                    error_code="MISSING_INPUT",
                    summary="未找到纸面前瞻台账库 paper_forward.sqlite",
                    expected_day=ctx.expected_trade_day,
                    actual_day="",
                    last_updated="",
                    next_expected_at="",
                )
        except (sqlite3.Error, OSError, ValueError, TypeError, json.JSONDecodeError):
            return _service_result(
                service_id="paper_forward",
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary="数据损坏：纸面前瞻台账库无法读取或缺少对账表",
                expected_day=ctx.expected_trade_day,
                actual_day="",
                last_updated="",
                next_expected_at="",
            )

    data = payload if payload is not None else db_payload
    assert data is not None

    today = ctx.as_of.date()
    if ctx.is_trading_day and (ctx.as_of.hour, ctx.as_of.minute) >= PF_CLOSE_CUTOFF_HHMM:
        expected_due_date = today
    elif ctx.is_trading_day:
        assert ctx.prev_session is not None
        expected_due_date = ctx.prev_session
    else:
        assert ctx.last_session_on_or_before is not None
        expected_due_date = ctx.last_session_on_or_before

    expected_due = expected_due_date.isoformat()
    next_after_due = ctx.next_session_after(expected_due_date)
    deadline = _combine(next_after_due, PF_REMEDIATION_DEADLINE_HHMM) if next_after_due else None
    prev_before_due = ctx.prev_session_before(expected_due_date)
    next_expected = (
        _format_iso(_combine(today, PF_EVENING_START_HHMM))
        if (ctx.is_trading_day and ctx.as_of < _combine(today, PF_EVENING_START_HHMM))
        else (_format_iso(_combine(ctx.next_session, PF_EVENING_START_HHMM)) if ctx.next_session else "")
    )

    raw_state_val = data.get("integrity_state") if data.get("integrity_state") is not None else data.get("state")
    raw_state = raw_state_val.strip().lower() if isinstance(raw_state_val, str) else ""
    if raw_state not in {"complete", "ok", "not_due", "waiting", "blocked", "error"}:
        return _service_result(
            service_id="paper_forward",
            name=name,
            status="red",
            state="corrupt_input",
            error_code="CORRUPT_INPUT",
            summary="数据损坏：纸面前瞻状态字段无效",
            expected_day=expected_due,
            actual_day="",
            last_updated="",
            next_expected_at=next_expected,
        )

    latest_raw = data.get("latest_complete_day")
    latest_complete_str = ""
    latest_complete_date: date | None = None
    if latest_raw not in (None, ""):
        latest_complete_date = parse_iso_day(latest_raw)
        if latest_complete_date is None:
            return _service_result(
                service_id="paper_forward",
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary="数据损坏：纸面前瞻 latest_complete_day 日期格式无效",
                expected_day=expected_due,
                actual_day="",
                last_updated="",
                next_expected_at=next_expected,
            )
        latest_complete_str = latest_complete_date.isoformat()
        if latest_complete_date > today:
            return _service_result(
                service_id="paper_forward",
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary=f"数据损坏：纸面前瞻完成日期 {latest_complete_str} 晚于当前日期",
                expected_day=expected_due,
                actual_day=latest_complete_str,
                last_updated="",
                next_expected_at=next_expected,
            )

    due_reported_raw = data.get("due_day")
    due_reported_str = ""
    if due_reported_raw not in (None, ""):
        due_rep_date = parse_iso_day(due_reported_raw)
        if due_rep_date is None:
            return _service_result(
                service_id="paper_forward",
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary="数据损坏：纸面前瞻 due_day 日期格式无效",
                expected_day=expected_due,
                actual_day=latest_complete_str,
                last_updated="",
                next_expected_at=next_expected,
            )
        due_reported_str = due_rep_date.isoformat()

    # Strict type-safe integer parsing (never crashes on string/dict/bool/None!)
    expected_count, ok_ec = _parse_nonneg_int(data.get("expected_count"), allow_none=True, default=0)
    settled_count, ok_sc = _parse_nonneg_int(data.get("settled_count"), allow_none=True, default=0)
    next_plan_expected, ok_npe = _parse_nonneg_int(data.get("next_plan_expected"), allow_none=True, default=0)
    next_plan_actual, ok_npa = _parse_nonneg_int(data.get("next_plan_actual"), allow_none=True, default=0)
    stale_flag, ok_stale = _parse_optional_bool(data.get("stale"), default=False)
    if not (ok_ec and ok_sc and ok_npe and ok_npa and ok_stale):
        return _service_result(
            service_id="paper_forward",
            name=name,
            status="red",
            state="corrupt_input",
            error_code="CORRUPT_INPUT",
            summary="数据损坏：纸面前瞻结算/计划计数字段类型无效",
            expected_day=expected_due,
            actual_day=latest_complete_str,
            last_updated="",
            next_expected_at=next_expected,
        )

    pub_raw = data.get("published_at") if data.get("published_at") is not None else data.get("generated_at")
    pub_ts = parse_timestamp(pub_raw)
    if pub_raw not in (None, "") and pub_ts is None:
        return _service_result(
            service_id="paper_forward",
            name=name,
            status="red",
            state="corrupt_input",
            error_code="CORRUPT_INPUT",
            summary="数据损坏：纸面前瞻发布时间戳格式无效",
            expected_day=expected_due,
            actual_day=latest_complete_str,
            last_updated="",
            next_expected_at=next_expected,
        )
    last_updated = _format_iso(pub_ts)
    retry_ts = parse_timestamp(data.get("next_retry_at"))
    next_retry_at = _format_iso(retry_ts)

    past_deadline = deadline is not None and ctx.as_of >= deadline

    # Strict per-batch validation
    batch_eval, batch_corrupt = _evaluate_pf_batches(
        data.get("batch_reports"),
        today=today,
        expected_due_date=expected_due_date,
        prev_before_due=prev_before_due,
        past_deadline=past_deadline,
        top_latest_date=latest_complete_date,
    )
    if batch_corrupt is not None or batch_eval is None:
        return _service_result(
            service_id="paper_forward",
            name=name,
            status="red",
            state="corrupt_input",
            error_code="CORRUPT_INPUT",
            summary=f"数据损坏：{batch_corrupt or '批次状态异常'}",
            expected_day=expected_due,
            actual_day=latest_complete_str,
            last_updated=last_updated,
            next_expected_at=next_expected,
        )

    batch_blocked: list[str] = list(batch_eval["blocked"])
    batch_waiting: list[str] = list(batch_eval["waiting"])
    batch_incomplete: list[str] = list(batch_eval["incomplete"])
    batch_count: int = int(batch_eval["count"])

    # Cross-check optional SQLite DB state (including its per-batch completeness!)
    db_discrepancy = False
    if payload is not None and db_payload is not None:
        db_st = str(db_payload.get("integrity_state") or "")
        if db_st in {"blocked", "error"} and raw_state not in {"blocked", "error"}:
            raw_state = "blocked"
            db_discrepancy = True
        elif db_st == "waiting" and raw_state in {"complete", "ok", "not_due"}:
            raw_state = "waiting"
            db_discrepancy = True
        db_batch_eval, db_batch_corrupt = _evaluate_pf_batches(
            db_payload.get("batch_reports"),
            today=today,
            expected_due_date=expected_due_date,
            prev_before_due=prev_before_due,
            past_deadline=past_deadline,
            top_latest_date=parse_iso_day(db_payload.get("latest_complete_day")),
        )
        if db_batch_corrupt is not None or (
            db_batch_eval is not None and (db_batch_eval["blocked"] or db_batch_eval["incomplete"])
        ):
            db_discrepancy = True
            if db_batch_eval is not None:
                for b in db_batch_eval["blocked"]:
                    if b not in batch_blocked:
                        batch_blocked.append(b)
                for b in db_batch_eval["incomplete"]:
                    if b not in batch_incomplete:
                        batch_incomplete.append(b)

    # A healthy subset is insufficient. Compare the complete set against each
    # independent witness and reconcile all four totals, including zero counts.
    reports = data.get("batch_reports") or {}
    keys = set(reports)
    counts = ("expected_count", "settled_count", "next_plan_expected", "next_plan_actual")
    invalid = any(not isinstance(k, str) or not k.strip() for k in keys)
    if expected_batch_ids is not None:
        invalid |= (isinstance(expected_batch_ids, (str, bytes))
                    or not isinstance(expected_batch_ids, Sequence)
                    or not all(isinstance(k, str) and k.strip() for k in expected_batch_ids)
                    or len(expected_batch_ids) != len(keys) or set(expected_batch_ids) != keys)
    for witness in (data.get("leaderboards", reports),
                    db_payload.get("batch_reports") if db_payload is not None else reports):
        if not isinstance(witness, Mapping) or set(witness) != keys:
            invalid = True
    if "primary_batch_id" in data:
        primary = data["primary_batch_id"]
        invalid |= not isinstance(primary, str) or primary not in keys
    for item in [data, *reports.values()]:
        if any(type(item.get(k)) is not int or item[k] < 0 for k in counts):
            invalid = True
        elif (item["settled_count"] > item["expected_count"]
              or item["next_plan_actual"] > item["next_plan_expected"]):
            invalid = True
    if not invalid:
        invalid = any(sum(rep[k] for rep in reports.values()) != data[k] for k in counts)
    if payload is not None and db_payload is not None and not invalid:
        invalid = any(rep[k] != db_payload["batch_reports"][bid].get(k)
                      for bid, rep in reports.items() for k in counts)
    public_state = data.get("state", raw_state)
    state_ok = {"complete", "ok", "not_due"}
    if not isinstance(public_state, str) or (
        public_state != raw_state and not (public_state in state_ok and raw_state in state_ok)
    ):
        invalid = True

    # Zero-batch / 0-of-0 completeness guard
    empty_batches_or_zero_counts = (
        batch_count == 0
        or (expected_count == 0 and next_plan_expected == 0)
    )
    is_valid_first_day_waiting = (
        raw_state == "not_due"
        and expected_count == 0
        and settled_count == 0
        and next_plan_expected > 0
        and next_plan_actual == next_plan_expected
        and batch_eval["all_first_day_waiting"]
        and not batch_blocked
        and not batch_incomplete
        and not batch_waiting
    )

    # IMPORTANT: Never echo raw `data["error"]` verbatim into public summary! Always use structured safe messages.
    if raw_state in {"blocked", "error"} or batch_blocked:
        status, state, err_code = "red", "blocked", "PF_BLOCKED"
        if db_discrepancy:
            err_code = "PF_DB_DISCREPANCY"
            summary = "纸面前瞻站点快照与台账库状态不一致，存在阻断批次"
        elif batch_blocked:
            summary = f"纸面前瞻对账阻断（受阻批次: {','.join(batch_blocked)}）"
        else:
            summary = "纸面前瞻对账阻断，保留上次完整快照，请核查对账日志"
    elif empty_batches_or_zero_counts:
        status, state, err_code = "red", "incomplete_data", "PF_INCOMPLETE_DATA"
        summary = "数据不完整：缺少有效批次或结算/次日计划记录（0/0）"
    elif batch_incomplete:
        status, state, err_code = "red", "incomplete_data", "PF_BATCH_LAGGING"
        summary = f"数据不完整：批次 {','.join(batch_incomplete)} 存在滞后或结算/计划未齐"
    elif invalid:
        status, state, err_code = "red", "incomplete_data", "PF_INCOMPLETE_DATA"
        summary = "批次集合、状态或结算与计划总数不一致"
    elif raw_state == "waiting" or batch_waiting:
        if past_deadline:
            status, state, err_code = "red", "deadline_missed", "PF_DEADLINE_MISSED"
            summary = f"已过次日 09:10 截止时间，{expected_due} 仍处于等待状态"
        else:
            status, state, err_code = "yellow", "waiting", "PF_WAITING"
            summary = f"等待 {expected_due} 结算与次日计划（次日 09:10 截止前重试）"
    else:
        # raw_state in {"complete", "ok", "not_due"}
        if latest_complete_date is not None and latest_complete_date >= expected_due_date:
            incomplete_counts = (settled_count != expected_count or next_plan_actual != next_plan_expected
                                 or (expected_count == 0 and not is_valid_first_day_waiting))
            if incomplete_counts:
                status, state, err_code = "red", "incomplete_data", "PF_INCOMPLETE_DATA"
                summary = (
                    f"数据不完整：{expected_due} 结算 {settled_count}/{expected_count}，"
                    f"次日计划 {next_plan_actual}/{next_plan_expected}"
                )
            elif stale_flag:
                if past_deadline:
                    status, state, err_code = "red", "incomplete_data", "PF_INCOMPLETE_DATA"
                    summary = f"已过截止时间，{expected_due} 快照仍标记陈旧"
                else:
                    status, state, err_code = "yellow", "waiting", "PF_WAITING"
                    summary = f"{expected_due} 快照标记陈旧，待复核刷新"
            elif is_valid_first_day_waiting:
                status, state, err_code = "green", "first_day_waiting", "FIRST_DAY_WAITING"
                summary = f"首日起跑待首次结算（已就绪至 {latest_complete_str}，首日计划 {next_plan_actual}/{next_plan_expected}）"
            elif not ctx.is_trading_day:
                status, state, err_code = "green", "idle_non_trading", "IDLE_NON_TRADING"
                summary = f"休市日无需结算；已完整对账至上一交易日 {latest_complete_str}"
            elif raw_state == "not_due":
                status, state, err_code = "green", "not_due", "OK"
                summary = f"收盘前未到结算时点；已完整对账至 {latest_complete_str}"
            else:
                status, state, err_code = "green", "complete", "OK"
                summary = (
                    f"已完整结算至 {latest_complete_str}"
                    f"（结算 {settled_count}/{expected_count}，次日计划 {next_plan_actual}/{next_plan_expected}）"
                )
        else:
            missed_earlier = (
                latest_complete_date is None
                or (prev_before_due is not None and latest_complete_date < prev_before_due)
            )
            if missed_earlier or past_deadline:
                status, state, err_code = "red", "deadline_missed", "PF_DEADLINE_MISSED"
                summary = f"缺失 {expected_due} 结算且已超截止时间（当前仅至 {latest_complete_str or '空'}）"
            else:
                status, state, err_code = "yellow", "waiting", "PF_WAITING"
                summary = f"收盘后待 {expected_due} 21:10 结算与对账（当前完整至 {latest_complete_str}）"

    return _service_result(
        service_id="paper_forward",
        name=name,
        status=status,
        state=state,
        error_code=err_code,
        summary=summary,
        expected_day=expected_due,
        actual_day=latest_complete_str,
        last_updated=last_updated,
        next_expected_at=next_expected,
        details={
            "integrity_state": raw_state,
            "due_day_reported": due_reported_str,
            "expected_count": expected_count,
            "settled_count": settled_count,
            "next_plan_expected": next_plan_expected,
            "next_plan_actual": next_plan_actual,
            "stale": stale_flag,
            "batch_count": batch_count,
            "batch_blocked": batch_blocked,
            "batch_waiting": batch_waiting,
            "batch_incomplete": batch_incomplete,
            "db_discrepancy": db_discrepancy,
            "deadline_at": _format_iso(deadline),
            "next_retry_at": next_retry_at,
        },
    )


def evaluate_system_health(
    *,
    now: datetime | None = None,
    monitor_db: Path | None = None,
    monitor_snapshot: Path | Mapping[str, Any] | None = None,
    monitor_mode: str = "auto",
    required_channel: str = "qq",
    alert_push_mode: str = "auto",
    alert_enabled: bool | None = None,
    refresh_status: Path | Mapping[str, Any] | None = None,
    worker_status: Path | Mapping[str, Any] | None = None,
    fund_review_db: Path | None = None,
    fund_review_status: Path | str | Mapping[str, Any] | None = None,
    paper_forward_json: Path | Mapping[str, Any] | None = None,
    paper_forward_db: Path | None = None,
    expected_batch_ids: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Evaluate all 4 Guanchao cloud services and return a unified sanitized health report."""
    cal = build_calendar_context(now)

    def _safe_eval(service_id: str, name: str, fn) -> dict[str, Any]:
        try:
            return fn()
        except Exception:
            return _service_result(
                service_id=service_id,
                name=name,
                status="red",
                state="corrupt_input",
                error_code="CORRUPT_INPUT",
                summary="数据损坏：服务状态解析异常",
                expected_day=cal.expected_trade_day,
                actual_day="",
                last_updated="",
                next_expected_at="",
            )

    services = [
        _safe_eval(
            "monitor_qq",
            "QQ 简报与行情监控",
            lambda: evaluate_monitor_qq(
                cal=cal,
                monitor_db=monitor_db,
                monitor_snapshot=monitor_snapshot,
                monitor_mode=monitor_mode,
                required_channel=required_channel,
                alert_push_mode=alert_push_mode,
                alert_enabled=alert_enabled,
            ),
        ),
        _safe_eval(
            "data_refresh",
            "历史数据与页面刷新",
            lambda: evaluate_data_refresh(
                cal=cal,
                refresh_status=refresh_status,
                worker_status=worker_status,
            ),
        ),
        _safe_eval(
            "fund_review",
            "场外基金复核",
            lambda: evaluate_fund_review(
                cal=cal,
                fund_review_db=fund_review_db,
                last_status=fund_review_status,
            ),
        ),
        _safe_eval(
            "paper_forward",
            "五策略前瞻验证",
            lambda: evaluate_paper_forward(
                cal=cal,
                paper_forward_json=paper_forward_json,
                paper_forward_db=paper_forward_db,
                expected_batch_ids=expected_batch_ids,
            ),
        ),
    ]
    overall = worst_status(*(svc["status"] for svc in services))
    counts = {
        "green": sum(1 for svc in services if svc["status"] == "green"),
        "yellow": sum(1 for svc in services if svc["status"] == "yellow"),
        "red": sum(1 for svc in services if svc["status"] == "red"),
    }
    return sanitize_payload(
        {
            "schema_version": SCHEMA_VERSION,
            "overall_status": overall,
            "overall_label": STATUS_LABELS[overall],
            "as_of": _format_iso(cal.as_of),
            "is_trading_day": cal.is_trading_day,
            "calendar_day_type": cal.day_type,
            "expected_trade_day": cal.expected_trade_day,
            "next_trade_day": cal.next_session.isoformat() if cal.next_session else "",
            "counts": counts,
            "services": services,
        }
    )


def render_status_card_html(report: Mapping[str, Any]) -> str:
    """Render a pure, escaped HTML status card fragment matching `tools/app.html` styles."""
    overall = str(report.get("overall_status") or "red")
    overall_label = html.escape(str(report.get("overall_label") or STATUS_LABELS.get(overall, "异常")))
    pill_cls = {"green": "pill", "yellow": "pill warn", "red": "pill err"}.get(overall, "pill err")
    as_of = html.escape(str(report.get("as_of") or "").replace("T", " ")[:16])
    day_type = str(report.get("calendar_day_type") or "")
    day_cn = {
        "trading_day": "交易日",
        "weekend": "周末休市",
        "holiday": "法定休市",
        "calendar_unavailable": "日历未覆盖",
    }.get(day_type, day_type)
    expected_day = html.escape(str(report.get("expected_trade_day") or "—"))

    rows_html: list[str] = []
    for svc in report.get("services") or []:
        if not isinstance(svc, Mapping):
            continue
        st = str(svc.get("status") or "red")
        dot = "🟢" if st == "green" else ("🟡" if st == "yellow" else "🔴")
        sname = html.escape(str(svc.get("name") or svc.get("id") or ""))
        summary = html.escape(str(svc.get("summary") or ""))
        actual_day = html.escape(str(svc.get("actual_day") or "—"))
        rows_html.append(
            f'<div class="row compact" data-service="{html.escape(str(svc.get("id") or ""))}" '
            f'data-status="{html.escape(st)}">'
            f'<span><b>{dot} {sname}</b><small>{summary}</small></span>'
            f'<span>{html.escape(STATUS_LABELS.get(st, st))}</span>'
            f'<small>{actual_day}</small></div>'
        )
    return (
        f'<article id="system-health-card" data-overall="{html.escape(overall)}">'
        f'<h2>系统运行状态 <span class="{pill_cls}">{overall_label}</span></h2>'
        f'<small>{as_of} · {html.escape(day_cn)} · 应核对交易日 {expected_day}</small>'
        f'<div class="row"><small>服务 / 摘要</small><small>状态</small><small>数据日</small></div>'
        f'{"".join(rows_html)}'
        f'<small>按沪深官方交易日历判定，休市日与未到时点不误报；不含任何个人持仓或凭据。</small>'
        f'</article>'
    )


def render_markdown(report: Mapping[str, Any]) -> str:
    """Render a concise Markdown summary table for terminal or review use."""
    lines = [
        f"# 观潮系统统一状态灯 · {report.get('overall_status', '').upper()}（{report.get('overall_label', '')}）",
        f"- 核验时刻：`{report.get('as_of', '')}`｜日历：`{report.get('calendar_day_type', '')}`"
        f"（`is_trading_day={report.get('is_trading_day')}`）｜应核对交易日：`{report.get('expected_trade_day', '')}`",
        "",
        "| 服务 | 状态灯 | 内部状态 | 错误码 | 应至日期 | 实际日期 | 说明 |",
        "|---|---|---|---|---|---|---|",
    ]
    for svc in report.get("services") or []:
        if not isinstance(svc, Mapping):
            continue
        lines.append(
            f"| {svc.get('name', '')} (`{svc.get('id', '')}`) | `{svc.get('status', '')}` "
            f"| `{svc.get('state', '')}` | `{svc.get('error_code', '')}` "
            f"| {svc.get('expected_day') or '—'} "
            f"| {svc.get('actual_day') or '—'} | {svc.get('summary', '')} |"
        )
    return "\n".join(lines) + "\n"


def atomic_write_text(path: Path, text: str) -> None:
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
    parser = argparse.ArgumentParser(description="观潮云端四服务统一健康状态灯（离线只读、交易日历感知）")
    parser.add_argument("--now", default=None, help="覆盖北京时间(ISO格式，仅测试/审计)")
    parser.add_argument("--monitor-db", type=Path, default=None, help="只读 monitor.sqlite 路径")
    parser.add_argument("--monitor-snapshot", type=Path, default=None, help="monitor 状态快照 JSON 路径")
    parser.add_argument("--monitor-mode", choices=("auto", "push", "record"), default="auto")
    parser.add_argument("--required-channel", choices=("qq", "pushplus"), default="qq")
    parser.add_argument("--alert-push-mode", choices=("auto", "record", "push", "disabled"), default="auto")
    alert_group = parser.add_mutually_exclusive_group()
    alert_group.add_argument("--alert-enabled", dest="alert_enabled", action="store_true", default=None)
    alert_group.add_argument("--no-alert-enabled", dest="alert_enabled", action="store_false")
    parser.add_argument("--refresh-status", type=Path, default=None, help="refresh-status.json 路径")
    parser.add_argument("--worker-status", type=Path, default=None, help="内部 status.json 路径（可选）")
    parser.add_argument("--fund-review-db", type=Path, default=None, help="只读 fund-review.sqlite 路径")
    parser.add_argument("--fund-review-status", type=Path, default=None, help="场外复核 last-status 文件路径")
    parser.add_argument("--paper-forward-json", type=Path, default=None, help="paper-forward.json 路径")
    parser.add_argument("--expected-batch-id", action="append", help="预期批次 ID，每个批次传一次")
    parser.add_argument("--paper-forward-db", type=Path, default=None, help="只读 paper_forward.sqlite 路径")
    parser.add_argument("--format", choices=("json", "markdown", "html"), default="json")
    parser.add_argument("--json-out", type=Path, default=None, help="可选：原子写出统一状态 JSON")
    parser.add_argument(
        "--exit-by-status",
        action="store_true",
        help="按状态灯返回退出码（green=0, yellow=1, red=2）",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    now_dt = parse_timestamp(args.now) if args.now else None
    if args.now and now_dt is None:
        parser.error(f"无效时间格式: {args.now}")

    report = evaluate_system_health(
        now=now_dt,
        monitor_db=args.monitor_db,
        monitor_snapshot=args.monitor_snapshot,
        monitor_mode=args.monitor_mode,
        required_channel=args.required_channel,
        alert_push_mode=args.alert_push_mode,
        alert_enabled=args.alert_enabled,
        refresh_status=args.refresh_status,
        worker_status=args.worker_status,
        fund_review_db=args.fund_review_db,
        fund_review_status=args.fund_review_status,
        paper_forward_json=args.paper_forward_json,
        paper_forward_db=args.paper_forward_db,
        expected_batch_ids=args.expected_batch_id,
    )

    if args.json_out is not None:
        atomic_write_text(args.json_out, json.dumps(report, ensure_ascii=False, indent=2) + "\n")

    if args.format == "markdown":
        print(render_markdown(report), end="")
    elif args.format == "html":
        print(render_status_card_html(report))
    else:
        print(json.dumps(report, ensure_ascii=False, indent=2))

    if args.exit_by_status:
        return STATUS_SEVERITY.get(str(report["overall_status"]), 2)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

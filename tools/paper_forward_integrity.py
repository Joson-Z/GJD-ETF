"""Integrity primitives for Guanchao paper-forward validation (P0).

Provides:
- Official A-share calendar helpers (due day, remediation deadline, witness deadline, retry schedule)
- Cross-platform single-writer file lock
- Immutable market snapshot container & digest
- Expected-key derivation and reconciliation report types
- Sanitized public error/message formatter & atomic JSON writer
- Deduplicated alert dispatcher (log-only default, pluggable mock/QQ hook)
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Protocol, Sequence
from zoneinfo import ZoneInfo

from etf_monitor.calendar import CalendarUnavailable, official_days
from etf_monitor.core import local_now
from tools.quant_engine import ASharePolicyContext
from tools.splits import OhlcvBar

TZ_SHANGHAI = ZoneInfo("Asia/Shanghai")

EXIT_COMPLETE = 0
EXIT_WAITING = 75
EXIT_BLOCKED = 78

CLOSE_CUTOFF_HHMM = (15, 30)
REMEDIATION_CUTOFF_HHMM = (9, 10)
WITNESS_CUTOFF_HHMM = (9, 25)
EVENING_START_HHMM = (21, 10)
EVENING_END_HHMM = (23, 10)
EVENING_RETRY_MINUTES = 10
MORNING_RETRY_SLOTS = ((8, 45), (9, 5))
WATCHDOG_EVENING_DEADLINE_HHMM = (21, 30)

# Rule-level data dependencies: whether the rule reads lagged ETF shares & broad-base policy context
RULE_REQUIRES_LAGGED_SHARES: dict[str, bool] = {
    "Q003_NAIVE_MA40_CAP": False,
    "Q001_TREND_CAP_SHIELD": True,
    "Q002_TREND_CAP_HUNTER_SHADOW": True,
    "Q004_LEFT_D_BATCH": False,
    "Q005_MOMENTUM_ROTATION": False,
}

_PATH_PATTERNS = (
    re.compile(r"[A-Za-z]:\\[^\s\"'<>|,;]+"),
    re.compile(r"/(?:home|var|etc|tmp|pf|usr|opt|root|Users)/[^\s\"'<>|,;]+"),
)
_SECRET_PATTERNS = (
    (re.compile(r"(?i)(token|secret|password|passwd|apikey|api_key|openid|qq_id|uin)\s*[:=]\s*\S+"), r"\1=[REDACTED]"),
    (re.compile(r"(?i)bearer\s+[A-Za-z0-9._-]+"), "Bearer [REDACTED]"),
)


class WriterLockBusyError(RuntimeError):
    """Raised when another writer process holds the ledger lock."""


def ensure_shanghai(dt: datetime | None = None) -> datetime:
    """Normalize a datetime to Asia/Shanghai timezone."""
    cur = dt or local_now()
    if cur.tzinfo is None:
        return cur.replace(tzinfo=TZ_SHANGHAI)
    return cur.astimezone(TZ_SHANGHAI)


def parse_shanghai_timestamp(raw: str) -> datetime:
    """Parse an ISO timestamp string into Asia/Shanghai timezone."""
    dt = datetime.fromisoformat(str(raw).strip())
    return ensure_shanghai(dt)


def is_official_session(day: date) -> bool:
    """Return True if `day` is an official A-share trading session; raise CalendarUnavailable if year missing."""
    closed = official_days()
    if day.year not in closed:
        raise CalendarUnavailable(f"交易日历未覆盖年份 {day.year}")
    return day.weekday() < 5 and day not in closed[day.year]


def previous_official_session(before_day: str) -> str:
    """Return the latest official trading day strictly before `before_day`."""
    d = date.fromisoformat(before_day)
    for _ in range(30):
        d -= timedelta(days=1)
        if is_official_session(d):
            return d.isoformat()
    raise CalendarUnavailable(f"无法找到 {before_day} 之前的交易日")


def next_official_session(after_day: str) -> str:
    """Return the earliest official trading day strictly after `after_day`."""
    d = date.fromisoformat(after_day)
    for _ in range(30):
        d += timedelta(days=1)
        if is_official_session(d):
            return d.isoformat()
    raise CalendarUnavailable(f"无法找到 {after_day} 之后的下一个交易日")


def open_sessions_between(after_day: str, through_day: str) -> list[str]:
    """Return official trading days strictly after `after_day` and <= `through_day`."""
    d_start = date.fromisoformat(after_day)
    d_end = date.fromisoformat(through_day)
    if d_end <= d_start:
        return []
    out: list[str] = []
    cur = d_start + timedelta(days=1)
    while cur <= d_end:
        if is_official_session(cur):
            out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def expected_due_day(now: datetime | None = None, *, close_cutoff: tuple[int, int] = CLOSE_CUTOFF_HHMM) -> str:
    """Return the latest official trading day T whose close should be settled as of `now` (Beijing time)."""
    cur = ensure_shanghai(now)
    d = cur.date()
    if is_official_session(d) and (cur.hour, cur.minute) >= close_cutoff:
        return d.isoformat()
    return previous_official_session(d.isoformat())


def remediation_deadline(due_day: str) -> datetime:
    """Return the remediation cutoff (09:10 Asia/Shanghai on the next trading day after `due_day`)."""
    nxt = date.fromisoformat(next_official_session(due_day))
    return datetime.combine(nxt, time(*REMEDIATION_CUTOFF_HHMM), tzinfo=TZ_SHANGHAI)


def plan_witness_deadline(target_day: str) -> datetime:
    """Return the latest valid witness timestamp (09:25 Asia/Shanghai on `target_day`, before 09:30 open)."""
    d = date.fromisoformat(target_day)
    is_official_session(d)
    return datetime.combine(d, time(*WITNESS_CUTOFF_HHMM), tzinfo=TZ_SHANGHAI)


def compute_next_retry_at(due_day: str, now: datetime | None = None) -> str:
    """Return ISO timestamp for next scheduled retry before remediation cutoff, or '' if expired."""
    cur = ensure_shanghai(now)
    deadline = remediation_deadline(due_day)
    if cur >= deadline:
        return ""
    due_d = date.fromisoformat(due_day)
    nxt_d = date.fromisoformat(next_official_session(due_day))

    candidates: list[datetime] = []
    slot = datetime.combine(due_d, time(*EVENING_START_HHMM), tzinfo=TZ_SHANGHAI)
    evening_end = datetime.combine(due_d, time(*EVENING_END_HHMM), tzinfo=TZ_SHANGHAI)
    while slot <= evening_end:
        candidates.append(slot)
        slot += timedelta(minutes=EVENING_RETRY_MINUTES)
    for hh, mm in MORNING_RETRY_SLOTS:
        candidates.append(datetime.combine(nxt_d, time(hh, mm), tzinfo=TZ_SHANGHAI))

    for cand in candidates:
        if cand > cur and cand < deadline:
            return cand.isoformat(timespec="seconds")
    return ""


def sanitize_public_text(raw: str, *, max_len: int = 240) -> str:
    """Strip filesystem paths, secrets, tracebacks, and identifiers before public JSON or log output."""
    text = str(raw or "").strip()
    if not text:
        return ""
    first_line = text.splitlines()[0].strip()
    for pat, repl in _SECRET_PATTERNS:
        first_line = pat.sub(repl, first_line)
    for pat in _PATH_PATTERNS:
        first_line = pat.sub("<path>", first_line)
    if len(first_line) > max_len:
        first_line = first_line[: max_len - 1] + "…"
    return first_line


def atomic_write_text(path: Path, content: str) -> None:
    """Atomically write UTF-8 text to `path` via temp file + fsync + os.replace."""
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
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
        if os.name == "posix":
            dir_fd = os.open(str(path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def atomic_write_json(path: Path, payload: dict[str, object]) -> None:
    """Atomically write canonical UTF-8 JSON to `path`."""
    text = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    atomic_write_text(path, text)


class SingleWriterLock:
    """Cross-platform non-blocking exclusive file lock to guarantee single writer per ledger."""

    def __init__(self, lock_path: Path):
        self.lock_path = lock_path
        self._fh = None

    def acquire(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fh = open(self.lock_path, "a+b")
        try:
            fh.seek(0)
            if os.name == "nt":
                import msvcrt

                try:
                    msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                except OSError as exc:
                    raise WriterLockBusyError("台账写入锁正被其他进程占用") from exc
            else:
                import fcntl

                try:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    raise WriterLockBusyError("台账写入锁正被其他进程占用") from exc
            self._fh = fh
        except Exception:
            fh.close()
            raise

    def release(self) -> None:
        fh = self._fh
        if fh is None:
            return
        self._fh = None
        try:
            fh.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()

    def __enter__(self) -> "SingleWriterLock":
        self.acquire()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


@dataclass(frozen=True, order=True)
class ExpectedKey:
    batch_id: str
    strategy_id: str
    rule_version: int
    code: str
    target_day: str

    def storage_key(self, *, legacy_format: bool) -> str:
        if legacy_format:
            return f"{self.target_day}:{self.strategy_id}:{self.code}"
        return f"{self.batch_id}:{self.target_day}:{self.strategy_id}:v{self.rule_version}:{self.code}"

    def canonical_label(self) -> str:
        return f"{self.batch_id}|{self.target_day}|{self.strategy_id}|v{self.rule_version}|{self.code}"


@dataclass(frozen=True)
class MarketSnapshot:
    snapshot_id: str
    as_of_day: str
    captured_at: str
    source_summary: str
    bars_by_code: dict[str, tuple[OhlcvBar, ...]]
    policy_ctx: ASharePolicyContext
    policy_cutoff_day: str
    shares_cutoff_day: str
    bars_digest: str
    per_code_meta: dict[str, dict[str, object]]
    suspended_by_day: dict[str, frozenset[str]]

    def bar_for(self, code: str, day: str) -> tuple[tuple[OhlcvBar, ...], OhlcvBar] | None:
        # A frozen close belongs in history for later signals, never in a matching window.
        if self.is_confirmed_suspended(code, day):
            return None
        bars = self.bars_by_code.get(code)
        if not bars:
            return None
        for idx, b in enumerate(bars):
            if b.timestamp == day:
                return bars[:idx], b
        return None

    def is_confirmed_suspended(self, code: str, day: str) -> bool:
        return code in self.suspended_by_day.get(day, frozenset())


def compute_snapshot_digest(
    bars_by_code: dict[str, tuple[OhlcvBar, ...]],
    policy_ctx: ASharePolicyContext,
    suspended_by_day: dict[str, frozenset[str]],
) -> str:
    payload: dict[str, object] = {
        "bars": {
            code: [
                [b.timestamp, b.open, b.high, b.low, b.close, b.volume, b.shares]
                for b in bars_by_code[code][-60:]
            ]
            for code in sorted(bars_by_code)
        },
        "policy": {
            "hard_days": list(policy_ctx.hard_policy_days[-30:]),
            "broad_sync": list(policy_ctx.broad_sync_days[-30:]),
            "broad_max": max(policy_ctx.broad_computable_days) if policy_ctx.broad_computable_days else "",
        },
        "suspended": {d: sorted(cs) for d, cs in sorted(suspended_by_day.items())},
    }
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


@dataclass(frozen=True)
class ReconciliationReport:
    status: str  # "complete" | "waiting" | "blocked" | "not_due"
    exit_code: int
    batch_id: str
    due_day: str
    latest_complete_day: str
    expected_count: int
    settled_count: int
    trade_fill_count: int
    next_plan_day: str
    next_plan_expected: int
    next_plan_actual: int
    missing_keys: tuple[str, ...]
    extra_keys: tuple[str, ...]
    issues: tuple[dict[str, object], ...]
    next_retry_at: str
    retry_count: int
    snapshot_id: str
    snapshot_digest: str
    checked_at: str
    recovery_steps: tuple[str, ...] = ()

    def to_public_dict(self) -> dict[str, object]:
        return {
            "status": self.status,
            "exit_code": self.exit_code,
            "batch_id": self.batch_id,
            "due_day": self.due_day,
            "latest_complete_day": self.latest_complete_day,
            "expected_count": self.expected_count,
            "settled_count": self.settled_count,
            "trade_fill_count": self.trade_fill_count,
            "next_plan_day": self.next_plan_day,
            "next_plan_expected": self.next_plan_expected,
            "next_plan_actual": self.next_plan_actual,
            "missing_keys": list(self.missing_keys),
            "extra_keys": list(self.extra_keys),
            "issues": [
                {
                    "code": str(item.get("code", "")),
                    "key": str(item.get("key", "")),
                    "message": sanitize_public_text(str(item.get("message", ""))),
                }
                for item in self.issues
            ],
            "next_retry_at": self.next_retry_at,
            "retry_count": self.retry_count,
            "snapshot_digest": self.snapshot_digest[:16] if self.snapshot_digest else "",
            "checked_at": self.checked_at,
            "recovery_steps": [sanitize_public_text(s) for s in self.recovery_steps],
        }


class AlertNotifier(Protocol):
    channel: str

    def notify(self, *, incident_key: str, event_kind: str, severity: str, summary: str) -> bool:
        ...


class LogOnlyNotifier:
    """Default notifier: records sanitized incident summaries without sending external QQ messages."""

    channel = "log"

    def __init__(self) -> None:
        self.messages: list[dict[str, str]] = []

    def notify(self, *, incident_key: str, event_kind: str, severity: str, summary: str) -> bool:
        self.messages.append(
            {
                "incident_key": incident_key,
                "event_kind": event_kind,
                "severity": severity,
                "summary": sanitize_public_text(summary),
            }
        )
        return True


def dispatch_dedup_alert(
    db: sqlite3.Connection,
    notifier: AlertNotifier,
    *,
    incident_key: str,
    event_kind: str,
    severity: str,
    summary: str,
    stamp: str,
) -> bool:
    """Emit at most one alert per `(incident_key, event_kind)` (first_alert / escalation / recovery)."""
    existing = db.execute(
        "SELECT 1 FROM forward_alerts WHERE incident_key=? AND event_kind=?",
        (incident_key, event_kind),
    ).fetchone()
    if existing is not None:
        return False
    clean_summary = sanitize_public_text(summary)
    delivered = bool(
        notifier.notify(
            incident_key=incident_key,
            event_kind=event_kind,
            severity=severity,
            summary=clean_summary,
        )
    )
    alert_id = hashlib.sha256(f"{incident_key}|{event_kind}|{stamp}".encode("utf-8")).hexdigest()[:20]
    with db:
        db.execute(
            """INSERT INTO forward_alerts(
                alert_id, incident_key, event_kind, severity, channel, delivered, summary, created_at
            ) VALUES(?,?,?,?,?,?,?,?)""",
            (alert_id, incident_key, event_kind, severity, notifier.channel, int(delivered), clean_summary, stamp),
        )
    return delivered

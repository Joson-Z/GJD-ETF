"""Read-only bundle checker for Guanchao paper-forward snapshots, progress cards & milestone reports.

One local CLI command answering three questions without mutating inputs or accessing cloud/personal data:
1. How many consecutive valid trading days has the `cmp-20261228` ledger actually completed?
2. Are the site leaderboard (`paper-forward.json`) and generated progress card (`progress.json`)
   aligned on the same batch, cutoff day, sample days, and metrics?
3. Do all due 20-trading-day milestone reports match independent recomputation (`validation_milestones.compare`)?

Safety & isolation guarantees:
- Opens SQLite strictly read-only (`?mode=ro`) and rejects WAL/journal/shm non-standalone DBs.
- Reads ONLY direct children of `--snapshot-dir`; rejects cross-directory symlinks/splicing.
- Rejects `--out-dir` inside `--snapshot-dir` or protected project paths.
- Never silently switches to demo mode when real snapshots are missing (marks "真实副本待验").
- Never labels 0 milestone reports as "收益复算已通过".
- Preserves verified common days when H00300 benchmark is missing or historical gaps occur.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import sys
import tempfile
from contextlib import closing
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

from etf_monitor.calendar import CalendarUnavailable
from tools import paper_forward as pf
from tools import paper_forward_benchmark as pfb
from tools import strategy_validation as sv
from tools import validation_milestones as vm
from tools import verify_first_day_settlement as vf
from tools.paper_forward_integrity import (
    ExpectedKey,
    atomic_write_json,
    atomic_write_text,
    ensure_shanghai,
    is_official_session,
    next_official_session,
    open_sessions_between,
    parse_shanghai_timestamp,
    plan_witness_deadline,
    sanitize_public_text,
)
from tools.paper_forward_leaderboard import build_batch_leaderboard
from tools.system_health import (
    PF_EVENING_START_HHMM,
    build_calendar_context,
    evaluate_paper_forward,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_VERSION = "1.0.0"
TARGET_BATCH_ID = sv.TARGET_BATCH_ID
TARGET_BASELINE_DAY = sv.TARGET_BASELINE_DAY
TARGET_FIRST_DAY = sv.TARGET_FIRST_PLANNED_DAY

LEDGER_FILENAME = "paper_forward.sqlite"
SITE_JSON_FILENAME = "paper-forward.json"
BENCHMARK_FILENAME = "paper_forward.H00300.json"
RECEIPT_FILENAME = "validation-snapshot.json"
CHECKED_PREFIX = "pf-checked-"
SNAPSHOT_FILES = (LEDGER_FILENAME, SITE_JSON_FILENAME, BENCHMARK_FILENAME)

REAL_SNAPSHOT_PENDING = "真实副本待验"
ZERO_REPORT_RECOMPUTE_LABEL = "零期报告（未达第20日，暂无到期阶段报告收益复算项）"
MISSING_BENCH_RECOMPUTE_LABEL = "H00300 缺失，保留已核实日数，阶段报告与正式比较待补"

FIELD_FIRST_DAY_REFERENCE: dict[str, Any] = {
    "source_doc": "ai-plan/观潮云端更新方案.md#前瞻日线与发布后补结",
    "due_day": TARGET_FIRST_DAY,
    "next_plan_day": "2026-12-29",
    "init_plan_sha256": vf.DOCUMENTED_INIT_PLAN_SHA256,
    "new_batch_id": TARGET_BATCH_ID,
    "new_batch_slots": 25,
    "new_batch_fills": 8,
    "new_batch_next_plans": 25,
    "new_batch_common_days": 1,
    "legacy_batch_slots": 15,
    "legacy_batch_fills": 5,
    "legacy_batch_next_plans": 15,
    "legacy_batch_common_days": 1,
    "milestone_reports": 0,
    "note": "首日成交笔数（8笔/5笔）为云端现场验收对照值，仅作对照展示，不硬编码为通用校验条件。",
}

_PROTECTED_OUT_ROOTS = (
    ROOT / "dist",
    ROOT / "deploy",
    ROOT / "etf_monitor",
    ROOT / "tools",
    ROOT / "data" / "personal",
    ROOT / "data" / "paper-forward-backups",
    ROOT / "data" / "paper_forward.sqlite",
    ROOT / "data" / "history.sqlite",
    ROOT / "data" / "research.sqlite",
)

_SQLITE_MAGIC = b"SQLite format 3\x00"
_GOOD_SITE_STATES = ("ok", "complete", "not_due")
VALID_PUBLISH_SLOTS = ("staging", "production")
MARKET_CLOSE_HHMM: tuple[int, int] = (15, 0)
EVENING_SETTLE_START_HHMM: tuple[int, int] = PF_EVENING_START_HHMM
EVENING_SETTLE_END_HHMM: tuple[int, int] = (23, 15)
MAX_CLOCK_SKEW_MINUTES = 5
_STRICT_TZ_TS_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:[Zz]|[+-]\d{2}:\d{2})$"
)


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _is_within(child: Path, parent: Path) -> bool:
    c = child.resolve()
    p = parent.resolve()
    return c == p or p in c.parents


def _assert_safe_out_dir(out_dir: Path, snapshot_dir: Path | None = None) -> Path:
    resolved = out_dir.resolve()
    for prot in _PROTECTED_OUT_ROOTS:
        if _is_within(resolved, prot):
            raise ValueError(f"输出目录落在受保护路径内: {resolved}")
    if snapshot_dir is not None:
        snap_resolved = snapshot_dir.resolve()
        if _is_within(resolved, snap_resolved):
            raise ValueError(f"输出目录不准落在输入快照目录内: out={resolved}, snapshot={snap_resolved}")
    return resolved


def _assert_safe_snapshot_dir(snapshot_dir: Path) -> Path:
    resolved = snapshot_dir.resolve()
    personal_dir = (ROOT / "data" / "personal").resolve()
    if _is_within(resolved, personal_dir):
        raise ValueError("禁止读取 data/personal 目录")
    return resolved


def _check_file_in_snapshot_dir(path: Path, snap_resolved: Path) -> tuple[bool, str]:
    if not path.exists() and not path.is_symlink():
        return True, ""
    if path.is_symlink():
        return False, f"拒绝跨目录符号链接输入: {path.name}"
    resolved = path.resolve()
    if resolved.parent != snap_resolved:
        return False, f"拒绝跨目录文件拼接: {path.name} 实际位于 {resolved.parent.name}"
    if not resolved.is_file():
        return False, f"输入目标不是普通文件: {path.name}"
    return True, ""


def _check_standalone_sqlite(ledger_path: Path) -> tuple[bool, str]:
    for suffix in ("-wal", "-journal", "-shm"):
        sidecar = Path(str(ledger_path) + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            return False, f"检测到非独立 SQLite 附属文件 {sidecar.name}，请使用一致性静态备份"
    try:
        with ledger_path.open("rb") as fh:
            header = fh.read(24)
    except OSError as exc:
        return False, f"无法读取 SQLite 文件头: {sanitize_public_text(str(exc))}"
    if len(header) < 20 or header[:16] != _SQLITE_MAGIC:
        return False, "文件不是有效的 SQLite 数据库"
    if header[18] == 2 or header[19] == 2:
        return False, "SQLite 文件头处于 WAL 模式(v2)，拒绝非独立库，请先执行 PRAGMA journal_mode=DELETE 导出一致性副本"
    return True, ""


def _read_json_obj(path: Path) -> tuple[dict[str, Any] | None, str]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        return None, f"{path.name} 解析失败: {sanitize_public_text(str(exc))}"
    if not isinstance(raw, dict):
        return None, f"{path.name} 顶层不是 JSON 对象"
    return raw, ""


_SIM_TEXT_TOKENS = (
    "simulat", "synthetic", "demo", "sim-proto", "sim_proto", "mock", "sandbox", "fake",
    "模拟", "合成", "演示", "仿真",
)
_SIM_STRICT_TOKENS = ("simulat", "synthetic", "sim-proto", "sim_proto", "模拟", "合成", "仿真")
_REAL_MODE_VALUES = frozenset({"readonly_local", "real", "production", "live"})
_MODE_KEYS = frozenset({"mode", "source", "source_mode", "data_mode", "kind", "origin", "environment", "env", "ledger_mode"})
_SIM_BOOL_KEYS = frozenset({"simulated", "is_simulated", "synthetic", "is_synthetic", "demo", "is_demo", "mock", "is_mock"})


def _is_truthy_flag(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value == 1
    return str(value or "").strip().lower() in {"true", "1", "yes", "y", "on"}


def _text_has_tokens(text: Any, tokens: Sequence[str]) -> bool:
    low = str(text or "").lower()
    return any(tok in low for tok in tokens)


def _structured_sim_marker(obj: Any, *, depth: int = 0, scan_strings: bool = True) -> bool:
    """Walk parsed JSON: any simulated flag / mode-like key with a simulated value / strict token string."""
    if depth > 8:
        return True  # fail closed on pathological nesting
    if isinstance(obj, Mapping):
        for key, val in obj.items():
            k = str(key).strip().lower()
            if k in _SIM_BOOL_KEYS and _is_truthy_flag(val):
                return True
            if k in _MODE_KEYS and isinstance(val, str):
                if _text_has_tokens(val, _SIM_TEXT_TOKENS):
                    return True
            if _structured_sim_marker(val, depth=depth + 1, scan_strings=scan_strings):
                return True
        return False
    if isinstance(obj, list):
        return any(_structured_sim_marker(v, depth=depth + 1, scan_strings=scan_strings) for v in obj)
    if isinstance(obj, str) and scan_strings:
        return _text_has_tokens(obj, _SIM_STRICT_TOKENS)
    return False


def _json_text_is_sim(raw: Any) -> bool:
    txt = str(raw or "")
    if not txt.strip():
        return False
    try:
        parsed = json.loads(txt)
    except (json.JSONDecodeError, ValueError):
        return _text_has_tokens(txt, _SIM_TEXT_TOKENS)  # unparseable: fail closed on raw text
    return _structured_sim_marker(parsed)


def _classify_doc_marker(doc: Mapping[str, Any] | None, *, source_keys: Sequence[str] = ()) -> str | None:
    """Return 'simulated' | 'real' | None for a site/benchmark JSON document (fail closed on unknown labels)."""
    if not isinstance(doc, Mapping):
        return None
    for key, val in doc.items():
        k = str(key).strip().lower()
        if k in _SIM_BOOL_KEYS and _is_truthy_flag(val):
            return "simulated"
        if k in _MODE_KEYS and k != "mode" and isinstance(val, str) and _text_has_tokens(val, _SIM_TEXT_TOKENS):
            return "simulated"
    for key in source_keys:
        if _text_has_tokens(doc.get(key), _SIM_TEXT_TOKENS):
            return "simulated"
    mode_raw = doc.get("mode")
    mode_s = str(mode_raw or "").strip().lower()
    if mode_s:
        return "real" if mode_s in _REAL_MODE_VALUES else "simulated"
    sim_flag = doc.get("simulated")
    if sim_flag is not None and not _is_truthy_flag(sim_flag):
        return "real"
    return None


def _detect_mode_markers(
    db: sqlite3.Connection,
    site_json: Mapping[str, Any] | None,
    bench_json: Mapping[str, Any] | None,
) -> dict[str, Any]:
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    ledger_sim = False
    ledger_reasons: list[str] = []

    if "forward_runs" in tables:
        for (note,) in db.execute("SELECT note FROM forward_runs").fetchall():
            if _text_has_tokens(note, _SIM_TEXT_TOKENS):
                ledger_sim = True
                ledger_reasons.append("forward_runs.note")
                break
    if "forward_market_snapshots" in tables:
        for (src, meta_j) in db.execute(
            "SELECT source_summary, metadata_json FROM forward_market_snapshots"
        ).fetchall():
            if _text_has_tokens(src, _SIM_TEXT_TOKENS) or _json_text_is_sim(meta_j):
                ledger_sim = True
                ledger_reasons.append("forward_market_snapshots")
                break
    if "forward_batches" in tables:
        for (rules_j,) in db.execute(
            "SELECT rules_json FROM forward_batches WHERE batch_id=?", (TARGET_BATCH_ID,)
        ).fetchall():
            if _json_text_is_sim(rules_j):
                ledger_sim = True
                ledger_reasons.append("forward_batches.sim-proto")
                break

    site_marker = _classify_doc_marker(site_json)
    bench_marker = _classify_doc_marker(bench_json, source_keys=("source",))
    conflicts: list[str] = []
    if ledger_sim and site_marker == "real":
        conflicts.append("台账带模拟标记，但 paper-forward.json 标为真实副本")
    if not ledger_sim and site_marker == "simulated":
        conflicts.append("台账为非模拟库，但 paper-forward.json 标为模拟验收")
    if not ledger_sim and bench_marker == "simulated":
        conflicts.append("台账为非模拟库，但 paper_forward.H00300.json 标为模拟验收")
    if ledger_sim and bench_marker == "real":
        conflicts.append("台账带模拟标记，但 paper_forward.H00300.json 标为真实副本")

    detected_mode = "simulated" if (ledger_sim or site_marker == "simulated" or bench_marker == "simulated") else "readonly_local"
    return {
        "detected_mode": detected_mode,
        "ledger_simulated": ledger_sim,
        "ledger_markers": ledger_reasons,
        "site_marker": site_marker,
        "benchmark_marker": bench_marker,
        "conflicts": conflicts,
    }


def _parse_strict_shanghai_timestamp(raw: Any) -> datetime | None:
    """Strictly parse a timezone-aware ISO-8601 timestamp into Asia/Shanghai.

    Rejects missing/empty values, date-only strings, naive timestamps without an explicit
    timezone offset (`Z` or `±HH:MM`), non-string values, and invalid calendar datetimes.
    """
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text or not _STRICT_TZ_TS_RE.fullmatch(text):
        return None
    norm = text[:-1] + "+00:00" if text[-1] in ("Z", "z") else text
    try:
        dt = datetime.fromisoformat(norm)
    except ValueError:
        return None
    if dt.tzinfo is None or dt.utcoffset() is None:
        return None
    return ensure_shanghai(dt)


def _parse_snapshot_clock(site_json: Mapping[str, Any] | None, fallback_day: str) -> tuple[datetime, str]:
    raw_ts = ""
    if isinstance(site_json, Mapping):
        for field in ("published_at", "generated_at", "last_complete_published_at"):
            val = site_json.get(field)
            if isinstance(val, str) and val.strip():
                raw_ts = val.strip()
                break
            if val not in (None, ""):
                raw_ts = str(val).strip()
                break
    if raw_ts:
        dt = _parse_strict_shanghai_timestamp(raw_ts)
        if dt is not None:
            return dt, raw_ts
    eff_day = fallback_day if fallback_day else TARGET_FIRST_DAY
    try:
        date.fromisoformat(eff_day)
    except ValueError:
        eff_day = TARGET_FIRST_DAY
    return parse_shanghai_timestamp(f"{eff_day}T22:00:00+08:00"), raw_ts


def _parse_optional_shanghai(raw: Any) -> datetime | None:
    return _parse_strict_shanghai_timestamp(raw)


def _evaluate_snapshot_deadline_freshness(
    *,
    check_dt: datetime,
    eff_as_of: str,
    last_trusted_day: str,
    raw_site_published_at: str,
    ledger_checked_at: str,
    bench_updated_at: str,
    bench_has_cutoff: bool,
    enforce_freshness: bool,
    bench_file_present: bool | None = None,
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    """Evaluate read-only trading-calendar deadline freshness & clock consistency.

    Always enforces intrinsic snapshot invariants (`site_before_settle`, `invalid_snapshot_clock`,
    `invalid_ledger_clock`, `invalid_benchmark_clock`, `reconciliation_before_close`,
    `non_trading_day_cutoff`, `benchmark_before_settle`).
    When `enforce_freshness=True` (mandatory for `readonly_local` real snapshots), also enforces
    wall-clock anti-staleness (`stale_trade_day_gap`), future-clock guard (`future_snapshot_clock`),
    and official calendar coverage (`calendar_unavailable`), while respecting non-trading-day
    holidays/weekends, next-morning remediation catch-up, and intraday pre-evening-settlement
    grace boundaries without false alarms.
    """
    issues: list[dict[str, str]] = []
    ctx = build_calendar_context(check_dt)
    settle_day_str = last_trusted_day or eff_as_of
    settle_day_date: date | None = None
    eff_as_of_date: date | None = None
    try:
        eff_as_of_date = date.fromisoformat(eff_as_of) if eff_as_of else None
    except ValueError:
        eff_as_of_date = None
    try:
        settle_day_date = date.fromisoformat(settle_day_str) if settle_day_str else None
    except ValueError:
        settle_day_date = None

    # 1. Verify cutoff / settlement day is an official A-share trading day
    for label, day_str, day_obj in (
        ("截止日 as_of_day", eff_as_of, eff_as_of_date),
        ("可信结算日 last_trusted_day", last_trusted_day, settle_day_date if last_trusted_day else None),
    ):
        if not day_str or day_str == TARGET_BASELINE_DAY or day_obj is None:
            continue
        try:
            if not is_official_session(day_obj):
                issues.append(
                    {
                        "code": "non_trading_day_cutoff",
                        "stage": "freshness",
                        "message": f"副本{label}={day_str} 不是沪深官方交易日，拒绝按有效交易日核验",
                    }
                )
        except CalendarUnavailable as exc:
            if enforce_freshness:
                issues.append(
                    {
                        "code": "calendar_unavailable",
                        "stage": "freshness",
                        "message": f"交易日历未覆盖 {day_str}，无法核验截止日有效性: {sanitize_public_text(str(exc))}",
                    }
                )

    # 2. Strict timezone-aware intrinsic timestamp & time-chain consistency
    site_pub_dt = _parse_strict_shanghai_timestamp(raw_site_published_at)
    ledger_dt = _parse_strict_shanghai_timestamp(ledger_checked_at)
    bench_dt = _parse_strict_shanghai_timestamp(bench_updated_at)
    has_settled_day = bool(settle_day_date is not None and settle_day_str > TARGET_BASELINE_DAY)
    eff_bench_file_present = (
        bool(bench_file_present)
        if bench_file_present is not None
        else bool(bench_has_cutoff or str(bench_updated_at or "").strip())
    )

    settle_close_dt = (
        datetime.combine(settle_day_date, time(*MARKET_CLOSE_HHMM), tzinfo=check_dt.tzinfo)
        if settle_day_date is not None
        else None
    )

    if site_pub_dt is None:
        issues.append(
            {
                "code": "invalid_snapshot_clock",
                "stage": "freshness",
                "message": (
                    "站点快照缺少有效含时区 published_at / generated_at 时间戳: "
                    f"{sanitize_public_text(str(raw_site_published_at)) or '<empty>'}"
                ),
            }
        )
    else:
        if has_settled_day and settle_close_dt is not None and site_pub_dt < settle_close_dt:
            issues.append(
                {
                    "code": "site_before_settle",
                    "stage": "freshness",
                    "message": (
                        f"站点快照时间戳 {raw_site_published_at} 早于最近收盘结算日 "
                        f"{settle_day_str} 15:00 收盘时刻"
                    ),
                }
            )
        if ledger_dt is not None and site_pub_dt < ledger_dt - timedelta(seconds=60):
            issues.append(
                {
                    "code": "site_before_settle",
                    "stage": "freshness",
                    "message": (
                        f"站点快照发布时间 {raw_site_published_at} 早于台账结算对账完成时间 "
                        f"{ledger_checked_at}"
                    ),
                }
            )

    if has_settled_day and ledger_dt is None:
        issues.append(
            {
                "code": "invalid_ledger_clock",
                "stage": "freshness",
                "message": (
                    "台账缺少有效含时区对账完成时间 checked_at，无时间凭据不能判为已核实: "
                    f"{sanitize_public_text(str(ledger_checked_at)) or '<empty>'}"
                ),
            }
        )
    elif has_settled_day and ledger_dt is not None and settle_close_dt is not None and ledger_dt < settle_close_dt:
        issues.append(
            {
                "code": "reconciliation_before_close",
                "stage": "freshness",
                "message": (
                    f"台账最近对账时间 {ledger_checked_at} 早于结算日 {settle_day_str} 15:00 收盘时刻"
                ),
            }
        )

    if eff_bench_file_present:
        if bench_dt is None:
            issues.append(
                {
                    "code": "invalid_benchmark_clock",
                    "stage": "freshness",
                    "message": (
                        "H00300 基准缺少有效含时区 updated_at 时间戳，无时间凭据不能判为已核实: "
                        f"{sanitize_public_text(str(bench_updated_at)) or '<empty>'}"
                    ),
                }
            )
        elif bench_has_cutoff and settle_close_dt is not None and bench_dt < settle_close_dt:
            issues.append(
                {
                    "code": "benchmark_before_settle",
                    "stage": "freshness",
                    "message": (
                        f"H00300 基准更新时间 {bench_updated_at} 早于结算日 {settle_day_str} 15:00 收盘时刻"
                    ),
                }
            )

    # 3. Determine expected settled trading day & grace window using official calendar
    expected_settled_day: date | None = None
    grace_window = "calendar_unavailable"
    grace_applied = False
    missed_trading_days: list[str] = []

    if not ctx.available:
        if enforce_freshness:
            issues.append(
                {
                    "code": "calendar_unavailable",
                    "stage": "freshness",
                    "message": ctx.error or "官方交易日历未覆盖当前检查日期，拒绝猜测休市日",
                }
            )
    else:
        today = check_dt.date()
        if not ctx.is_trading_day:
            expected_settled_day = ctx.last_session_on_or_before
            grace_window = f"non_trading_day_{ctx.day_type}"
            grace_applied = True
        else:
            evening_start = datetime.combine(today, time(*EVENING_SETTLE_START_HHMM), tzinfo=check_dt.tzinfo)
            evening_end = datetime.combine(today, time(*EVENING_SETTLE_END_HHMM), tzinfo=check_dt.tzinfo)
            if check_dt < evening_start:
                expected_settled_day = ctx.prev_session
                grace_window = "intraday_before_evening_window"
                grace_applied = True
            elif check_dt <= evening_end:
                expected_settled_day = ctx.prev_session
                grace_window = "in_evening_settlement_window"
                grace_applied = True
            else:
                expected_settled_day = today
                grace_window = "post_evening_settlement_window"
                grace_applied = False

        if expected_settled_day is not None and settle_day_date is not None and settle_day_date < expected_settled_day:
            try:
                missed_trading_days = open_sessions_between(settle_day_str, expected_settled_day.isoformat())
            except CalendarUnavailable as exc:
                if enforce_freshness:
                    issues.append(
                        {
                            "code": "calendar_unavailable",
                            "stage": "freshness",
                            "message": f"计算漏结交易日时交易日历覆盖不足: {sanitize_public_text(str(exc))}",
                        }
                    )

    # 4. Wall-clock anti-staleness & future-clock guards (enforced on real snapshots / explicit check)
    if enforce_freshness:
        skew_limit = check_dt + timedelta(minutes=MAX_CLOCK_SKEW_MINUTES)
        if (eff_as_of_date is not None and eff_as_of_date > check_dt.date()) or (
            settle_day_date is not None and settle_day_date > check_dt.date()
        ):
            issues.append(
                {
                    "code": "future_snapshot_clock",
                    "stage": "freshness",
                    "message": (
                        f"副本截止/结算日 {settle_day_str} 晚于检查日期 {check_dt.date().isoformat()}，"
                        "存在未来日期时钟异常"
                    ),
                }
            )
        elif settle_day_date is not None and settle_day_date == check_dt.date() and settle_close_dt is not None and check_dt < settle_close_dt:
            issues.append(
                {
                    "code": "future_snapshot_clock",
                    "stage": "freshness",
                    "message": (
                        f"当前检查时间 {check_dt.isoformat(timespec='seconds')} 尚未到达 {settle_day_str} "
                        "15:00 收盘时刻，真实副本不应包含当日收盘结算"
                    ),
                }
            )
        if site_pub_dt is not None and site_pub_dt > skew_limit:
            issues.append(
                {
                    "code": "future_snapshot_clock",
                    "stage": "freshness",
                    "message": (
                        f"站点快照时间戳 {raw_site_published_at} 晚于当前检查时间 "
                        f"{check_dt.isoformat(timespec='seconds')} 超过 {MAX_CLOCK_SKEW_MINUTES} 分钟"
                    ),
                }
            )
        if ledger_dt is not None and ledger_dt > skew_limit:
            issues.append(
                {
                    "code": "future_snapshot_clock",
                    "stage": "freshness",
                    "message": (
                        f"台账对账时间 {ledger_checked_at} 晚于当前检查时间 "
                        f"{check_dt.isoformat(timespec='seconds')} 超过 {MAX_CLOCK_SKEW_MINUTES} 分钟"
                    ),
                }
            )
        if bench_dt is not None and bench_dt > skew_limit:
            issues.append(
                {
                    "code": "future_snapshot_clock",
                    "stage": "freshness",
                    "message": (
                        f"H00300 基准更新时间 {bench_updated_at} 晚于当前检查时间 "
                        f"{check_dt.isoformat(timespec='seconds')} 超过 {MAX_CLOCK_SKEW_MINUTES} 分钟"
                    ),
                }
            )

        if missed_trading_days:
            preview_days = ", ".join(missed_trading_days[:5])
            suffix = " 等" if len(missed_trading_days) > 5 else ""
            issues.append(
                {
                    "code": "stale_trade_day_gap",
                    "stage": "freshness",
                    "message": (
                        f"副本已过期：最新结算日 {settle_day_str} 落后于目标应结交易日 "
                        f"{expected_settled_day.isoformat() if expected_settled_day else ''}，"
                        f"漏结 {len(missed_trading_days)} 个交易日（{preview_days}{suffix}），"
                        "绝不将过期真实副本判为最新通过"
                    ),
                }
            )

    summary = {
        "enforced": enforce_freshness,
        "check_time": check_dt.isoformat(timespec="seconds"),
        "calendar_available": ctx.available,
        "calendar_day_type": ctx.day_type,
        "is_trading_day": ctx.is_trading_day,
        "expected_settled_day": expected_settled_day.isoformat() if expected_settled_day else "",
        "snapshot_as_of_day": eff_as_of,
        "snapshot_last_trusted_day": last_trusted_day,
        "site_published_at": raw_site_published_at,
        "ledger_checked_at": ledger_checked_at,
        "benchmark_updated_at": bench_updated_at,
        "grace_window": grace_window,
        "grace_applied": grace_applied,
        "missed_trading_days_count": len(missed_trading_days),
        "missed_trading_days": missed_trading_days,
        "status": "ok" if not issues else "failed",
        "issue_codes": sorted({i["code"] for i in issues}),
    }
    return summary, issues


def _audit_reconciliations_and_snapshots(
    db: sqlite3.Connection,
    *,
    batch_row: Mapping[str, Any],
    as_of_day: str,
    expected_sessions: Sequence[str],
    contiguous_days: Sequence[str],
    check_dt: datetime,
    enforce_freshness: bool,
    site_pub_dt: datetime | None = None,
) -> dict[str, Any]:
    """Per-day reconciliation, 25-slot settlement unique key, market snapshot & time-chain audit."""
    batch_id = str(batch_row["batch_id"])
    started_day = str(batch_row["started_day"])
    is_legacy = bool(batch_row.get("is_legacy_key_format"))
    rules_raw = list(batch_row.get("rules") or [])
    codes = sorted(str(c) for c in (batch_row.get("codes") or []))
    expected_slots = len(rules_raw) * len(codes)

    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    issues: list[dict[str, str]] = []
    waiting_by_day: dict[str, int] = {}
    complete_by_day: dict[str, int] = {}
    latest_checked_at = ""
    latest_checked_dt: datetime | None = None
    skew_delta = timedelta(minutes=MAX_CLOCK_SKEW_MINUTES)
    skew_limit = check_dt + skew_delta
    expected_set = set(expected_sessions)

    def _add_issue(code: str, stage: str, message: str) -> None:
        if not any(x["code"] == code and x["message"] == message for x in issues):
            issues.append({"code": code, "stage": stage, "message": message})

    def _day_close_dt(day_str: str) -> datetime | None:
        try:
            d_obj = date.fromisoformat(day_str)
        except ValueError:
            return None
        return datetime.combine(d_obj, time(*MARKET_CLOSE_HHMM), tzinfo=check_dt.tzinfo)

    # 1. Load market snapshots
    all_snaps: dict[str, dict[str, Any]] = {}
    if "forward_market_snapshots" not in tables:
        _add_issue("missing_market_snapshot_table", "ledger_audit", "台账缺少 forward_market_snapshots 表，无法核验市场快照凭据")
    else:
        for row in db.execute(
            """SELECT snapshot_id, as_of_day, captured_at, policy_cutoff_day, shares_cutoff_day, metadata_json,
                      codes_json
               FROM forward_market_snapshots"""
        ).fetchall():
            meta: dict[str, Any] = {}
            try:
                parsed = json.loads(str(row[5] or "{}"))
                if isinstance(parsed, dict):
                    meta = parsed
            except json.JSONDecodeError:
                pass
            cap_raw = str(row[2] or "")
            try:
                parsed_codes = json.loads(str(row[6] or "[]"))
            except json.JSONDecodeError:
                parsed_codes = None
            all_snaps[str(row[0])] = {
                "codes": (
                    sorted(str(c) for c in parsed_codes) if isinstance(parsed_codes, list) else None
                ),
                "as_of_day": str(row[1]),
                "captured_at": cap_raw,
                "captured_dt": _parse_strict_shanghai_timestamp(cap_raw),
                "policy_cutoff_day": str(row[3] or ""),
                "shares_cutoff_day": str(row[4] or ""),
                "metadata": meta,
            }

    # 2. Independent per-day forward_settlements unique-key, 25-slot & settled_at check
    actual_fills_by_day: dict[str, int] = {}
    max_settled_dt_by_day: dict[str, datetime] = {}
    min_settled_dt_by_day: dict[str, datetime] = {}
    plan_created_dt_by_day: dict[str, list[datetime]] = {}
    s_cond = "settle_key GLOB ?" if is_legacy else "instr(settle_key, ?) = 1"
    s_param = sv.LEGACY_KEY_GLOB if is_legacy else f"{batch_id}:"
    for day in expected_sessions:
        day_close = _day_close_dt(day)
        expected_identities = {
            (
                ExpectedKey(batch_id, str(r["strategy_id"]), int(r["rule_version"]), code, day).storage_key(
                    legacy_format=is_legacy
                ),
                str(r["strategy_id"]),
                int(r["rule_version"]),
                code,
            )
            for r in rules_raw
            for code in codes
        }
        s_rows = db.execute(
            f"""SELECT settle_key, strategy_id, rule_version, code, fill_count, settled_at
                FROM forward_settlements
                WHERE {s_cond} AND target_day=?""",
            (s_param, day),
        ).fetchall()
        actual_keys = [str(r[0]) for r in s_rows]
        actual_identities = [(str(r[0]), str(r[1]), int(r[2]), str(r[3])) for r in s_rows]
        if len(actual_keys) != len(set(actual_keys)) or len(actual_identities) != len(set(actual_identities)):
            _add_issue(
                "settlement_slot_mismatch",
                "ledger_audit",
                f"交易日 {day} 批次 {batch_id} 存在重复结算键或重复策略格",
            )
        if set(actual_identities) != expected_identities or len(s_rows) != expected_slots:
            _add_issue(
                "settlement_slot_mismatch",
                "ledger_audit",
                f"交易日 {day} 批次 {batch_id} 实际结算唯一格数不匹配: 实际 {len(s_rows)}/{expected_slots}",
            )
        day_fills = 0
        for sk, _sid, _ver, _code, fcnt, sat in s_rows:
            day_fills += int(fcnt or 0)
            sat_str = str(sat or "")
            sat_dt = _parse_strict_shanghai_timestamp(sat_str)
            if sat_dt is None:
                _add_issue(
                    "invalid_ledger_clock",
                    "ledger_audit",
                    f"交易日 {day} 结算记录 {sk} 缺少有效含时区 settled_at 时间: {sanitize_public_text(sat_str) or '<empty>'}",
                )
            else:
                if day_close is not None and sat_dt < day_close:
                    _add_issue(
                        "reconciliation_before_close",
                        "ledger_audit",
                        f"交易日 {day} 结算记录 {sk} 的 settled_at={sat_str} 早于当日 15:00 收盘时刻",
                    )
                if enforce_freshness and sat_dt > skew_limit:
                    _add_issue(
                        "future_snapshot_clock",
                        "freshness",
                        f"交易日 {day} 结算记录 {sk} 的 settled_at={sat_str} 晚于当前检查时间",
                    )
                prev_max = max_settled_dt_by_day.get(day)
                if prev_max is None or sat_dt > prev_max:
                    max_settled_dt_by_day[day] = sat_dt
                prev_min = min_settled_dt_by_day.get(day)
                if prev_min is None or sat_dt < prev_min:
                    min_settled_dt_by_day[day] = sat_dt
        actual_fills_by_day[day] = day_fills

        # 2b. Next-session plans: exactly the 25 expected identities, signal_day == day, valid creation clock
        if "forward_plans" in tables:
            try:
                plan_target_day = next_official_session(day)
            except CalendarUnavailable:
                plan_target_day = ""
            if plan_target_day:
                p_cond = "plan_key GLOB ?" if is_legacy else "instr(plan_key, ?) = 1"
                p_rows = db.execute(
                    f"""SELECT plan_key, signal_day, strategy_id, rule_version, code, created_at
                        FROM forward_plans WHERE {p_cond} AND target_day=?""",
                    (s_param if is_legacy else f"{batch_id}:", plan_target_day),
                ).fetchall()
                plan_ids = [(str(r[2]), int(r[3]), str(r[4])) for r in p_rows]
                want_ids = {(str(r["strategy_id"]), int(r["rule_version"]), code) for r in rules_raw for code in codes}
                if len(plan_ids) != len(set(plan_ids)) or set(plan_ids) != want_ids or len(p_rows) != expected_slots:
                    _add_issue(
                        "next_plan_slot_mismatch",
                        "ledger_audit",
                        f"交易日 {day} 的次日({plan_target_day})计划格数或策略身份不匹配: 实际 {len(p_rows)}/{expected_slots}",
                    )
                for p_row in p_rows:
                    if str(p_row[1]) != day:
                        _add_issue(
                            "next_plan_signal_day_mismatch",
                            "ledger_audit",
                            f"交易日 {day} 的次日计划 signal_day={sanitize_public_text(str(p_row[1]))} 与结算日不符",
                        )
                    p_dt = _parse_strict_shanghai_timestamp(str(p_row[5] or ""))
                    if p_dt is None:
                        _add_issue(
                            "invalid_ledger_clock",
                            "ledger_audit",
                            f"交易日 {day} 次日计划缺少有效含时区 created_at",
                        )
                    else:
                        plan_created_dt_by_day.setdefault(day, []).append(p_dt)
                        if day_close is not None and day > started_day and p_dt < day_close:
                            _add_issue(
                                "reconciliation_before_close",
                                "ledger_audit",
                                f"交易日 {day} 的次日计划 created_at 早于当日 15:00 收盘时刻",
                            )
                        if enforce_freshness and p_dt > skew_limit:
                            _add_issue(
                                "future_snapshot_clock",
                                "freshness",
                                f"交易日 {day} 的次日计划 created_at 晚于当前检查时间",
                            )

    # 3. Validate forward_reconciliations rows & per-day completeness + time chain
    if "forward_reconciliations" not in tables:
        _add_issue("missing_reconciliation_table", "ledger_audit", "台账缺少 forward_reconciliations 对账表，无法核验每日完成凭据")
        return {
            "latest_checked_at": "",
            "waiting_rows_total": 0,
            "waiting_by_day": {},
            "days_with_waiting_then_complete": [],
            "waiting_days_counted_once": True,
            "verified_reconciliation_days": [],
            "issues": issues,
        }

    rows = db.execute(
        """SELECT rowid, reconcile_id, checked_at, due_day, status, exit_code,
                  expected_count, settled_count, trade_fill_count,
                  next_plan_expected, next_plan_actual, latest_complete_day,
                  snapshot_id, issues_json, next_retry_at, retry_count
           FROM forward_reconciliations
           WHERE batch_id=? AND due_day <= ?
           ORDER BY due_day ASC, rowid ASC""",
        (batch_id, as_of_day),
    ).fetchall()

    rows_by_day: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        (
            rowid,
            rec_id,
            checked_at,
            due_day,
            status,
            exit_code,
            exp_cnt,
            set_cnt,
            fill_cnt,
            np_exp,
            np_act,
            latest_comp,
            snap_id,
            issues_j,
            _next_retry,
            retry_cnt,
        ) = row
        d_s = str(due_day or "").strip()
        st_s = str(status or "").strip().lower()
        cat_s = str(checked_at or "").strip()
        cat_dt = _parse_strict_shanghai_timestamp(cat_s)
        day_close = _day_close_dt(d_s)

        if cat_dt is None:
            _add_issue(
                "invalid_ledger_clock",
                "ledger_audit",
                f"对账记录 {rec_id}({d_s}) 的 checked_at 时间无效或缺少时区: {sanitize_public_text(cat_s) or '<empty>'}",
            )
        else:
            if latest_checked_dt is None or cat_dt > latest_checked_dt:
                latest_checked_dt = cat_dt
                latest_checked_at = cat_s
            if d_s > started_day and day_close is not None and cat_dt < day_close:
                _add_issue(
                    "reconciliation_before_close",
                    "ledger_audit",
                    f"对账记录 {rec_id}({d_s}, status={st_s}) 的核验时间 {cat_s} 早于当日 15:00 收盘时刻",
                )
            if enforce_freshness and cat_dt > skew_limit:
                _add_issue(
                    "future_snapshot_clock",
                    "freshness",
                    f"对账记录 {rec_id}({d_s}) 的核验时间 {cat_s} 晚于当前检查时间",
                )

        if d_s > started_day and d_s not in expected_set:
            _add_issue(
                "invalid_reconciliation_day",
                "ledger_audit",
                f"对账记录 {rec_id} 的应结日 due_day={d_s} 不在连续官方交易日范围内",
            )

        if st_s == "waiting":
            waiting_by_day[d_s] = waiting_by_day.get(d_s, 0) + 1
        elif st_s == "complete":
            complete_by_day[d_s] = complete_by_day.get(d_s, 0) + 1
        elif st_s == "blocked":
            _add_issue(
                "reconciliation_blocked",
                "ledger_audit",
                f"交易日 {d_s} 存在 blocked 对账阻断记录 {rec_id}",
            )
        elif st_s != "not_due":
            _add_issue(
                "reconciliation_conflict",
                "ledger_audit",
                f"交易日 {d_s} 对账记录 {rec_id} 状态值非法: {sanitize_public_text(st_s)}",
            )

        snap_s = str(snap_id or "").strip()
        snap_dt: datetime | None = None
        if snap_s:
            snap = all_snaps.get(snap_s)
            if snap is None:
                _add_issue(
                    "missing_market_snapshot",
                    "ledger_audit",
                    f"对账 {rec_id}({d_s}) 引用了不存在的市场快照 {snap_s}",
                )
            else:
                snap_day = snap["as_of_day"]
                if snap_day > d_s:
                    _add_issue(
                        "future_market_snapshot_bound",
                        "ledger_audit",
                        f"禁止将未来市场快照绑定到过去结算: due_day={d_s} 引用了 as_of_day={snap_day} 的快照 {snap_s}",
                    )
                elif snap_day < d_s:
                    _add_issue(
                        "stale_market_snapshot_bound",
                        "ledger_audit",
                        f"对账 {rec_id}({d_s}) 绑定了过期市场快照 {snap_s} (as_of_day={snap_day})",
                    )
                for cutoff_field in ("policy_cutoff_day", "shares_cutoff_day"):
                    c_val = snap[cutoff_field]
                    if c_val and c_val > d_s:
                        _add_issue(
                            "future_market_snapshot_bound",
                            "ledger_audit",
                            f"快照 {snap_s}({d_s}) 的 {cutoff_field}={c_val} 晚于应结日 {d_s}",
                        )
                per_code = snap["metadata"].get("per_code")
                if isinstance(per_code, Mapping):
                    for code, info in per_code.items():
                        if isinstance(info, Mapping):
                            last_d = str(info.get("last_day") or "")
                            if last_d and last_d > d_s:
                                _add_issue(
                                    "future_market_snapshot_bound",
                                    "ledger_audit",
                                    f"快照 {snap_s}({d_s}) 含未来行情: {code} last_day={last_d}",
                                )

                snap_dt = snap["captured_dt"]
                if snap_dt is None:
                    _add_issue(
                        "invalid_snapshot_captured_at",
                        "ledger_audit",
                        f"市场快照 {snap_s}({d_s}) 缺少有效含时区 captured_at 时间: {sanitize_public_text(snap['captured_at']) or '<empty>'}",
                    )
                else:
                    if d_s > started_day and day_close is not None and snap_dt < day_close:
                        _add_issue(
                            "snapshot_captured_before_close",
                            "ledger_audit",
                            f"市场快照 {snap_s}({d_s}) 的 captured_at={snap['captured_at']} 早于当日 15:00 收盘时刻",
                        )
                    if cat_dt is not None and snap_dt > cat_dt + timedelta(seconds=60):
                        _add_issue(
                            "reconciliation_time_chain_invalid",
                            "ledger_audit",
                            f"市场快照 {snap_s}({d_s}) 捕获时间 {snap['captured_at']} 晚于引用它的对账时间 {cat_s}",
                        )
                    if site_pub_dt is not None and snap_dt > site_pub_dt + timedelta(seconds=60):
                        _add_issue(
                            "reconciliation_time_chain_invalid",
                            "ledger_audit",
                            f"市场快照 {snap_s}({d_s}) 捕获时间 {snap['captured_at']} 晚于站点快照发布时间",
                        )
                    if enforce_freshness and snap_dt > skew_limit:
                        _add_issue(
                            "future_snapshot_clock",
                            "freshness",
                            f"市场快照 {snap_s}({d_s}) 的 captured_at={snap['captured_at']} 晚于当前检查时间",
                        )

        rows_by_day.setdefault(d_s, []).append(
            {
                "rowid": int(rowid),
                "reconcile_id": str(rec_id),
                "checked_at": cat_s,
                "checked_dt": cat_dt,
                "due_day": d_s,
                "status": st_s,
                "exit_code": int(exit_code) if exit_code is not None else -1,
                "expected_count": int(exp_cnt) if exp_cnt is not None else -1,
                "settled_count": int(set_cnt) if set_cnt is not None else -1,
                "trade_fill_count": int(fill_cnt) if fill_cnt is not None else -1,
                "next_plan_expected": int(np_exp) if np_exp is not None else -1,
                "next_plan_actual": int(np_act) if np_act is not None else -1,
                "latest_complete_day": str(latest_comp or "").strip(),
                "snapshot_id": snap_s,
                "snapshot_captured_dt": snap_dt,
                "issues_json": str(issues_j or ""),
                "retry_count": int(retry_cnt) if retry_cnt is not None else 0,
            }
        )

    # 4. Day-by-day completeness, slot count, conflict & chronological catch-up chain verification
    verified_rec_days: list[str] = []
    prev_complete_dt: datetime | None = None
    prev_complete_day = ""
    prev_snap_dt: datetime | None = None
    prev_snap_day = ""

    for day in expected_sessions:
        day_rows = rows_by_day.get(day, [])
        if not day_rows:
            _add_issue(
                "missing_reconciliation_record",
                "ledger_audit",
                f"交易日 {day} 缺少批次 {batch_id} 的对账记录（forward_reconciliations），无完成凭据禁止判为通过",
            )
            continue

        comp_rows = [r for r in day_rows if r["status"] == "complete"]
        if not comp_rows:
            statuses = [r["status"] for r in day_rows]
            _add_issue(
                "missing_complete_reconciliation",
                "ledger_audit",
                f"交易日 {day} 缺少批次 {batch_id} 的 complete 完成对账记录（仅有 {statuses}）",
            )
            continue

        first_comp = comp_rows[0]
        first_comp_rowid = first_comp["rowid"]
        first_comp_dt: datetime | None = first_comp["checked_dt"]

        # Waiting retries are allowed ONLY before the day's completion (never after complete)
        for r in day_rows:
            if r["status"] == "waiting":
                if r["rowid"] > first_comp_rowid or (
                    r["checked_dt"] is not None
                    and first_comp_dt is not None
                    and r["checked_dt"] > first_comp_dt
                ):
                    _add_issue(
                        "reconciliation_conflict",
                        "ledger_audit",
                        f"交易日 {day} 在 complete 对账后仍出现 waiting 记录 {r['reconcile_id']}，存在状态冲突",
                    )

        day_has_valid_snapshot = False
        day_snap_dt: datetime | None = None
        day_ok = True
        exp_fills = actual_fills_by_day.get(day, 0)

        for r in comp_rows:
            rec_id = r["reconcile_id"]
            if r["exit_code"] != 0:
                day_ok = False
                _add_issue(
                    "reconciliation_incomplete",
                    "ledger_audit",
                    f"交易日 {day} 对账完成记录 {rec_id} exit_code={r['exit_code']} != 0",
                )
            if r["expected_count"] != expected_slots or r["settled_count"] != expected_slots:
                day_ok = False
                _add_issue(
                    "reconciliation_slot_count_mismatch",
                    "ledger_audit",
                    (
                        f"交易日 {day} 批次 {batch_id} 完成对账 {rec_id} 结算格数不完整: "
                        f"{r['settled_count']}/{r['expected_count']}（应为 {expected_slots}/{expected_slots}）"
                    ),
                )
            if r["latest_complete_day"] != day:
                day_ok = False
                _add_issue(
                    "reconciliation_cutoff_mismatch",
                    "ledger_audit",
                    f"交易日 {day} 完成对账 {rec_id} 的 latest_complete_day={r['latest_complete_day']} != {day}",
                )
            if r["trade_fill_count"] != exp_fills:
                day_ok = False
                _add_issue(
                    "reconciliation_fill_count_mismatch",
                    "ledger_audit",
                    f"交易日 {day} 完成对账 {rec_id} 成交笔数 {r['trade_fill_count']} 与实际结算 {exp_fills} 不一致",
                )
            if r["next_plan_expected"] != expected_slots or r["next_plan_actual"] != expected_slots:
                day_ok = False
                _add_issue(
                    "reconciliation_next_plan_mismatch",
                    "ledger_audit",
                    (
                        f"交易日 {day} 完成对账 {rec_id} 次日预挂计划格数不完整: "
                        f"{r['next_plan_actual']}/{r['next_plan_expected']}（应为 {expected_slots}/{expected_slots}）"
                    ),
                )
            try:
                parsed_issues = json.loads(r["issues_json"]) if r["issues_json"] else []
            except json.JSONDecodeError:
                parsed_issues = None
            if not isinstance(parsed_issues, list) or len(parsed_issues) > 0:
                day_ok = False
                _add_issue(
                    "reconciliation_has_issues",
                    "ledger_audit",
                    f"交易日 {day} 完成对账 {rec_id} 含有未清零异常 issues_json",
                )
            if r["snapshot_id"] and r["snapshot_id"] in all_snaps:
                snap_codes = all_snaps[r["snapshot_id"]].get("codes")
                if snap_codes is None or snap_codes != codes:
                    day_ok = False
                    _add_issue(
                        "snapshot_codes_mismatch",
                        "ledger_audit",
                        f"交易日 {day} 完成对账引用的行情快照标的集合与批次不一致",
                    )
                day_has_valid_snapshot = True
                if day_snap_dt is None and r["snapshot_captured_dt"] is not None:
                    day_snap_dt = r["snapshot_captured_dt"]

        if not day_has_valid_snapshot:
            day_ok = False
            _add_issue(
                "missing_market_snapshot",
                "ledger_audit",
                f"交易日 {day} 批次 {batch_id} 的完成对账缺少有效市场快照 snapshot_id 凭据，禁止判为已核实",
            )

        # Verify business-day & catch-up chronological time chain
        if first_comp_dt is not None:
            # First completion of day T must finish before next session's 09:25 pre-market witness deadline
            try:
                nxt_day = next_official_session(day)
                wit_deadline = plan_witness_deadline(nxt_day)
                if first_comp_dt >= wit_deadline:
                    day_ok = False
                    _add_issue(
                        "reconciliation_time_chain_invalid",
                        "ledger_audit",
                        (
                            f"交易日 {day} 首次完成对账时间 {first_comp['checked_at']} "
                            f"晚于次交易日 {nxt_day} 09:25 开盘前见证截止时间，违背补结时间链"
                        ),
                    )
            except CalendarUnavailable:
                if enforce_freshness:
                    _add_issue(
                        "calendar_unavailable",
                        "freshness",
                        f"交易日历未覆盖 {day} 之后交易日，无法校验次日补结截止时间链",
                    )

            for p_dt in plan_created_dt_by_day.get(day, []):
                if p_dt > first_comp_dt + skew_delta:
                    day_ok = False
                    _add_issue(
                        "reconciliation_time_chain_invalid",
                        "ledger_audit",
                        f"交易日 {day} 次日计划写入时间晚于首次完成对账时间 {first_comp['checked_at']}",
                    )
                    break
            day_min_settled = min_settled_dt_by_day.get(day)
            if day_snap_dt is not None and day_min_settled is not None and day_min_settled < day_snap_dt:
                day_ok = False
                _add_issue(
                    "settlement_before_snapshot",
                    "ledger_audit",
                    f"交易日 {day} 结算记录写入时间早于其引用的行情快照捕获时间，时间链倒挂",
                )
            day_max_settled = max_settled_dt_by_day.get(day)
            if day_max_settled is not None and day_max_settled > first_comp_dt + skew_delta:
                day_ok = False
                _add_issue(
                    "reconciliation_time_chain_invalid",
                    "ledger_audit",
                    f"交易日 {day} 结算写入时间晚于首次完成对账时间 {first_comp['checked_at']}",
                )

            if prev_complete_dt is not None and first_comp_dt < prev_complete_dt:
                day_ok = False
                _add_issue(
                    "reconciliation_time_chain_invalid",
                    "ledger_audit",
                    (
                        f"对账时间链倒挂：交易日 {day} 完成时间 {first_comp['checked_at']} "
                        f"早于前一交易日 {prev_complete_day} 完成时间"
                    ),
                )
            prev_complete_dt = first_comp_dt
            prev_complete_day = day

        if day_snap_dt is not None:
            if prev_snap_dt is not None and day_snap_dt < prev_snap_dt:
                day_ok = False
                _add_issue(
                    "reconciliation_time_chain_invalid",
                    "ledger_audit",
                    f"市场快照时间链倒挂：交易日 {day} 快照捕获时间早于前一交易日 {prev_snap_day}",
                )
            prev_snap_dt = day_snap_dt
            prev_snap_day = day

        if day_ok:
            verified_rec_days.append(day)

    days_with_waiting_then_complete = sorted(
        d for d in waiting_by_day if d in complete_by_day and d in set(contiguous_days)
    )
    return {
        "latest_checked_at": latest_checked_at,
        "waiting_rows_total": sum(waiting_by_day.values()),
        "waiting_by_day": waiting_by_day,
        "days_with_waiting_then_complete": days_with_waiting_then_complete,
        "waiting_days_counted_once": all(contiguous_days.count(d) == 1 for d in days_with_waiting_then_complete),
        "verified_reconciliation_days": verified_rec_days,
        "issues": issues,
    }


def _check_existing_reports_tamper(validation_dir: Path) -> list[dict[str, str]]:
    """Detect on-disk tampering or missing files of existing generated milestone reports before regeneration."""
    issues: list[dict[str, str]] = []
    reports_dir = validation_dir / "reports"
    if not reports_dir.is_dir():
        return issues
    val_resolved = validation_dir.resolve()
    index_path = reports_dir / "index.json"
    if index_path.is_file():
        idx_doc, idx_err = _read_json_obj(index_path)
        if idx_doc is None:
            issues.append({"code": "tampered_existing_report", "stage": "existing_reports", "message": idx_err})
        else:
            entries = idx_doc.get("entries")
            if isinstance(entries, list):
                for entry in entries:
                    if not isinstance(entry, Mapping) or entry.get("status") == "report_pending":
                        continue
                    for key_name in ("json_path", "md_path"):
                        rel_p = str(entry.get(key_name) or "").strip()
                        if not rel_p:
                            continue
                        target_p = (validation_dir / rel_p).resolve()
                        if val_resolved not in target_p.parents or not target_p.is_file():
                            issues.append(
                                {
                                    "code": "missing_existing_report",
                                    "stage": "existing_reports",
                                    "message": f"reports/index.json 引用的已生成阶段报告缺失: {rel_p}",
                                }
                            )
    for m_path in sorted(reports_dir.glob("m[0-9][0-9][0-9].json")):
        doc, err = _read_json_obj(m_path)
        if doc is None:
            issues.append({"code": "tampered_existing_report", "stage": "existing_reports", "message": err})
            continue
        for w_field in ("period_window", "cumulative_window"):
            w_obj = doc.get(w_field)
            if isinstance(w_obj, Mapping) and isinstance(w_obj.get("strategies"), list):
                seen_sids: set[str] = set()
                for s_row in w_obj["strategies"]:
                    sid = str(s_row.get("strategy_id") or "").strip() if isinstance(s_row, Mapping) else ""
                    if not sid or sid in seen_sids:
                        issues.append(
                            {
                                "code": "tampered_existing_report",
                                "stage": "existing_reports",
                                "message": f"已存在的阶段报告 {m_path.name}({w_field}) 存在空或重复策略编号: {sid or '<empty>'}",
                            }
                        )
                        break
                    seen_sids.add(sid)
        expected_digest = sv._report_digest(doc)
        if doc.get("report_digest") != expected_digest:
            issues.append(
                {
                    "code": "tampered_existing_report",
                    "stage": "existing_reports",
                    "message": f"已存在的阶段报告 {m_path.name} 内容与 report_digest 不符，疑似收益或字段被篡改",
                }
            )
            continue
        md_path = m_path.with_suffix(".md")
        if md_path.is_file() and not sv._markdown_matches(md_path, doc):
            issues.append(
                {
                    "code": "tampered_existing_report",
                    "stage": "existing_reports",
                    "message": f"已存在的阶段报告 {md_path.name} 与 JSON 内容不一致，疑似被篡改",
                }
            )
    return issues


def _check_site_leaderboard_alignment(
    db: sqlite3.Connection,
    batch_row: Mapping[str, Any],
    site_json: Mapping[str, Any],
    progress_doc: Mapping[str, Any],
    *,
    eff_as_of_day: str,
    last_trusted_day: str,
    verified_common_days: int,
    bench_all: Mapping[str, float],
    bench_source: str,
    benchmark_available: bool,
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    issues: list[dict[str, str]] = []
    site_due = str(site_json.get("due_day") or "")
    site_latest = str(site_json.get("latest_complete_day") or "")
    site_state = str(site_json.get("state") or "")
    site_int_state = str(site_json.get("integrity_state") or "")
    site_stale = site_json.get("stale")
    site_pub_at = str(site_json.get("published_at") or site_json.get("generated_at") or "")

    batch_reports = site_json.get("batch_reports")
    leaderboards = site_json.get("leaderboards")
    default_lb = site_json.get("leaderboard")

    cmp_rep = batch_reports.get(TARGET_BATCH_ID) if isinstance(batch_reports, Mapping) else None
    cmp_lb = leaderboards.get(TARGET_BATCH_ID) if isinstance(leaderboards, Mapping) else None

    if not isinstance(batch_reports, Mapping) or not isinstance(cmp_rep, Mapping):
        issues.append(
            {"code": "site_batch_missing", "stage": "site_alignment", "message": f"站点 JSON 缺少 {TARGET_BATCH_ID} 批次对账摘要"}
        )
    if not isinstance(leaderboards, Mapping) or not isinstance(cmp_lb, Mapping):
        issues.append(
            {"code": "site_leaderboard_missing", "stage": "site_alignment", "message": f"站点 JSON 缺少 {TARGET_BATCH_ID} 排行榜"}
        )
    if not isinstance(default_lb, Mapping):
        issues.append(
            {"code": "site_default_leaderboard_missing", "stage": "site_alignment", "message": "站点 JSON 缺少默认 leaderboard 对象"}
        )
    else:
        if default_lb.get("batch_id") != TARGET_BATCH_ID:
            issues.append(
                {
                    "code": "site_batch_mismatch",
                    "stage": "site_alignment",
                    "message": f"站点默认排行榜批次不符: actual={default_lb.get('batch_id')} != expected={TARGET_BATCH_ID}",
                }
            )
        elif isinstance(cmp_lb, Mapping) and default_lb != cmp_lb:
            issues.append(
                {"code": "site_batch_mismatch", "stage": "site_alignment", "message": "站点默认 leaderboard 与 leaderboards['cmp-20261228'] 不一致"}
            )

    if site_state not in _GOOD_SITE_STATES or site_int_state not in _GOOD_SITE_STATES:
        issues.append(
            {
                "code": "site_state_unhealthy",
                "stage": "site_alignment",
                "message": f"站点状态异常: state={site_state}, integrity_state={site_int_state}",
            }
        )
    if site_stale is not False:
        issues.append(
            {"code": "site_stale", "stage": "site_alignment", "message": f"站点 JSON 标记为过期或缺少 stale=false: stale={site_stale}"}
        )

    if site_due != eff_as_of_day:
        issues.append(
            {
                "code": "site_cutoff_mismatch",
                "stage": "site_alignment",
                "message": f"站点 due_day={site_due} 与核验截止日 {eff_as_of_day} 不一致",
            }
        )
    if site_latest != last_trusted_day:
        issues.append(
            {
                "code": "site_cutoff_mismatch",
                "stage": "site_alignment",
                "message": f"站点 latest_complete_day={site_latest} 与台账可信截止日 {last_trusted_day} 不一致",
            }
        )

    if isinstance(cmp_rep, Mapping):
        if cmp_rep.get("batch_id") != TARGET_BATCH_ID:
            issues.append(
                {"code": "site_batch_mismatch", "stage": "site_alignment", "message": f"站点 batch_reports[{TARGET_BATCH_ID}].batch_id 异常"}
            )
        if cmp_rep.get("latest_complete_day") != last_trusted_day or cmp_rep.get("due_day") != eff_as_of_day:
            issues.append(
                {
                    "code": "site_cutoff_mismatch",
                    "stage": "site_alignment",
                    "message": f"站点批次报告日期不符: due={cmp_rep.get('due_day')}, latest={cmp_rep.get('latest_complete_day')} vs 预期 {eff_as_of_day}/{last_trusted_day}",
                }
            )
        if verified_common_days > 0:
            exp_slots = int(progress_doc.get("expected_slots_per_day", 25))
            day_fills = int(
                db.execute(
                    "SELECT COALESCE(SUM(fill_count), 0) FROM forward_settlements WHERE instr(settle_key, ?)=1 AND target_day=?",
                    (f"{TARGET_BATCH_ID}:", last_trusted_day),
                ).fetchone()[0]
            )
            if cmp_rep.get("expected_count") != exp_slots or cmp_rep.get("settled_count") != exp_slots:
                issues.append(
                    {
                        "code": "site_slot_count_mismatch",
                        "stage": "site_alignment",
                        "message": f"站点 {TARGET_BATCH_ID} 结算格数不符: {cmp_rep.get('settled_count')}/{cmp_rep.get('expected_count')} vs {exp_slots}/{exp_slots}",
                    }
                )
            if "trade_fill_count" in cmp_rep and cmp_rep.get("trade_fill_count") != day_fills:
                issues.append(
                    {
                        "code": "site_fill_count_mismatch",
                        "stage": "site_alignment",
                        "message": f"站点 {TARGET_BATCH_ID} 当日成交笔数不符: site={cmp_rep.get('trade_fill_count')} vs ledger={day_fills}",
                    }
                )

    site_lb_days: int | None = None
    site_lb_latest = ""
    site_lb_batch = ""
    site_lb_frozen: bool | None = None
    site_bench_avail: bool | None = None
    site_bench_src = ""

    if isinstance(cmp_lb, Mapping):
        site_lb_batch = str(cmp_lb.get("batch_id") or "")
        site_lb_latest = str(cmp_lb.get("latest_complete_day") or "")
        site_lb_days = cmp_lb.get("common_days") if isinstance(cmp_lb.get("common_days"), int) else None
        site_lb_frozen = cmp_lb.get("frozen") if isinstance(cmp_lb.get("frozen"), bool) else None
        site_bench_avail = (
            cmp_lb.get("primary_benchmark_available")
            if isinstance(cmp_lb.get("primary_benchmark_available"), bool)
            else None
        )
        site_bench_src = str(cmp_lb.get("primary_benchmark_source") or "")

        if site_lb_batch != TARGET_BATCH_ID:
            issues.append(
                {"code": "site_batch_mismatch", "stage": "site_alignment", "message": f"站点榜单 batch_id={site_lb_batch} != {TARGET_BATCH_ID}"}
            )
        if site_lb_latest != last_trusted_day:
            issues.append(
                {
                    "code": "site_cutoff_mismatch",
                    "stage": "site_alignment",
                    "message": f"站点榜单 latest_complete_day={site_lb_latest} != 进度卡截止日 {last_trusted_day}",
                }
            )
        if site_lb_days != verified_common_days:
            issues.append(
                {
                    "code": "site_sample_days_mismatch",
                    "stage": "site_alignment",
                    "message": f"站点榜单 common_days={site_lb_days} != 台账已核实日数 {verified_common_days}",
                }
            )
        if benchmark_available:
            if site_lb_frozen is not False or cmp_lb.get("retained_snapshot"):
                issues.append(
                    {"code": "site_leaderboard_frozen", "stage": "site_alignment", "message": "基准齐全但站点榜单处于冻结或旧快照保留状态"}
                )
            if site_bench_avail is not True:
                issues.append(
                    {"code": "site_benchmark_unavailable", "stage": "site_alignment", "message": "站点榜单未标记 H00300 主基准可用"}
                )
            elif ("H00300" not in site_bench_src and "全收益" not in site_bench_src) or (
                any(bad in site_bench_src for bad in ("000300", "510300")) and "H00300" not in site_bench_src
            ):
                issues.append(
                    {
                        "code": "site_benchmark_proxy_violation",
                        "stage": "site_alignment",
                        "message": f"站点榜单主基准疑似非 H00300 全收益指数: {site_bench_src}",
                    }
                )
        else:
            if site_bench_avail is True:
                issues.append(
                    {"code": "site_benchmark_false_available", "stage": "site_alignment", "message": "本地缺少 H00300 但站点榜单标为基准可用"}
                )

        # Recompute fresh reference leaderboard strictly <= last_trusted_day for metric comparison
        bench_le = {d: v for d, v in bench_all.items() if d <= last_trusted_day}
        with closing(sv._build_isolated_cutoff_db(db, batch_row, last_trusted_day)) as iso_db:
            ref_lb = build_batch_leaderboard(
                iso_db,
                batch_row,
                due_day=last_trusted_day,
                latest_complete_day=last_trusted_day,
                csi300_tr_series=bench_le,
                csi300_tr_source=bench_source,
            )

        site_windows = cmp_lb.get("windows")
        if not isinstance(site_windows, Mapping):
            issues.append(
                {"code": "site_windows_missing", "stage": "site_alignment", "message": "站点榜单缺少 windows 指标块"}
            )
        else:
            # Verify `since_start` against progress.json AND freshly recomputed leaderboard
            windows_to_check = ["since_start"]
            if verified_common_days >= 20:
                windows_to_check.append("20d")
            if verified_common_days >= 60:
                windows_to_check.append("60d")

            prog_by_sid = {
                str(s["strategy_id"]): s for s in progress_doc.get("strategies", []) if isinstance(s, Mapping)
            }
            for w_key in windows_to_check:
                s_win = site_windows.get(w_key)
                r_win = ref_lb["windows"].get(w_key) if isinstance(ref_lb.get("windows"), Mapping) else None
                if not isinstance(s_win, Mapping) or not isinstance(r_win, Mapping):
                    issues.append(
                        {"code": "site_window_missing", "stage": "site_alignment", "message": f"站点榜单缺少窗口 {w_key}"}
                    )
                    continue
                if s_win.get("end_day") != r_win.get("end_day") or s_win.get("sample_days") != r_win.get("sample_days"):
                    issues.append(
                        {
                            "code": "site_window_range_mismatch",
                            "stage": "site_alignment",
                            "message": f"站点榜单窗口 {w_key} 日期或样本数不符: site=({s_win.get('end_day')},{s_win.get('sample_days')}) vs ref=({r_win.get('end_day')},{r_win.get('sample_days')})",
                        }
                    )
                if benchmark_available:
                    benchmarks = s_win.get("benchmarks")
                    benchmark = benchmarks.get("csi300_tr") if isinstance(benchmarks, Mapping) else None
                    if not isinstance(benchmark, Mapping) or "return_pct" not in benchmark:
                        issues.append({
                            "code": "site_benchmark_invalid", "stage": "site_alignment",
                            "message": f"站点榜单窗口 {w_key} 缺少有效 H00300 基准记录",
                        })
                        continue
                    s_bench = benchmark["return_pct"]
                    r_bench = ((r_win.get("benchmarks") or {}).get("csi300_tr") or {}).get("return_pct")
                    if s_bench != r_bench:
                        issues.append(
                            {
                                "code": "site_benchmark_return_mismatch",
                                "stage": "site_alignment",
                                "message": f"站点榜单窗口 {w_key} H00300 收益不符: site={s_bench} vs ref={r_bench}",
                            }
                        )
                # Validate the original sequence before indexing it: duplicate IDs
                # must not be lost when a dict is built from the published rows.
                rows = s_win.get("rows")
                if not isinstance(rows, list) or any(
                    not isinstance(row, Mapping)
                    or not isinstance(row.get("strategy_id"), str)
                    or not row["strategy_id"].strip()
                    for row in rows
                ):
                    issues.append({
                        "code": "site_strategy_row_invalid", "stage": "site_alignment",
                        "message": f"站点榜单窗口 {w_key} 的策略列表、行或编号无效",
                    })
                    continue
                s_rows = {}
                for row in rows:
                    sid = row["strategy_id"]
                    if sid in s_rows:
                        issues.append({
                            "code": "site_strategy_duplicate", "stage": "site_alignment",
                            "message": f"站点榜单窗口 {w_key} 重复策略编号 {sid}",
                        })
                        break
                    s_rows[sid] = row
                if len(s_rows) != len(rows):
                    continue
                r_rows = {str(r["strategy_id"]): r for r in r_win.get("rows", []) if isinstance(r, Mapping)}
                if set(s_rows.keys()) != set(r_rows.keys()) or len(s_rows) != 5:
                    issues.append(
                        {"code": "site_strategy_set_mismatch", "stage": "site_alignment", "message": f"站点榜单窗口 {w_key} 策略集合不符"}
                    )
                    continue
                for sid, r_row in sorted(r_rows.items()):
                    s_row = s_rows[sid]
                    for field in (
                        "version",
                        "return_pct",
                        "max_drawdown_pct",
                        "avg_position_pct",
                        "total_fees",
                        "turnover_pct",
                        "trade_count",
                    ):
                        if s_row.get(field) != r_row.get(field):
                            issues.append(
                                {
                                    "code": "site_metric_mismatch",
                                    "stage": "site_alignment",
                                    "message": f"站点榜单窗口 {w_key} {sid}.{field} 不符: site={s_row.get(field)} vs ref={r_row.get(field)}",
                                }
                            )
                    if benchmark_available and s_row.get("excess_pct") != r_row.get("excess_pct"):
                        issues.append(
                            {
                                "code": "site_metric_mismatch",
                                "stage": "site_alignment",
                                "message": f"站点榜单窗口 {w_key} {sid}.excess_pct 不符: site={s_row.get('excess_pct')} vs ref={r_row.get('excess_pct')}",
                            }
                        )
                    if w_key == "since_start" and sid in prog_by_sid:
                        ps = prog_by_sid[sid]
                        if s_row.get("return_pct") != ps.get("net_return_pct"):
                            issues.append(
                                {
                                    "code": "site_progress_mismatch",
                                    "stage": "site_alignment",
                                    "message": f"站点榜单与进度卡 {sid} 累计收益不一致: site={s_row.get('return_pct')} vs progress={ps.get('net_return_pct')}",
                                }
                            )
                        if benchmark_available and s_row.get("excess_pct") != ps.get("excess_pp"):
                            issues.append(
                                {
                                    "code": "site_progress_mismatch",
                                    "stage": "site_alignment",
                                    "message": f"站点榜单与进度卡 {sid} 超额收益不一致: site={s_row.get('excess_pct')} vs progress={ps.get('excess_pp')}",
                                }
                            )

    summary = {
        "batch_id": site_lb_batch or (str(default_lb.get("batch_id") or "") if isinstance(default_lb, Mapping) else ""),
        "due_day": site_due,
        "latest_complete_day": site_lb_latest or site_latest,
        "sample_days": site_lb_days,
        "published_at": site_pub_at,
        "state": site_state,
        "integrity_state": site_int_state,
        "stale": site_stale,
        "frozen": site_lb_frozen,
        "primary_benchmark_available": site_bench_avail,
        "primary_benchmark_source": site_bench_src,
        "status": "ok" if not issues else "failed",
    }
    return summary, issues


def _inspect_legacy_only_backup(
    db: sqlite3.Connection,
    site_json: Mapping[str, Any] | None,
    bench_present: bool,
) -> dict[str, Any]:
    tables = sorted(r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'"))
    runs: list[str] = []
    if "forward_runs" in tables:
        runs = [str(r[0]) for r in db.execute("SELECT run_id FROM forward_runs ORDER BY started_at ASC").fetchall()]
    max_state_day = ""
    if "forward_states" in tables:
        row = db.execute("SELECT MAX(as_of_day) FROM forward_states").fetchone()
        max_state_day = str(row[0] or "") if row else ""
    settle_count = 0
    if "forward_settlements" in tables:
        settle_count = int(db.execute("SELECT COUNT(*) FROM forward_settlements").fetchone()[0])
    batch_ids: list[str] = []
    if "forward_batches" in tables:
        batch_ids = [str(r[0]) for r in db.execute("SELECT batch_id FROM forward_batches ORDER BY batch_id ASC").fetchall()]
    site_gen = str(site_json.get("generated_at") or site_json.get("published_at") or "") if isinstance(site_json, Mapping) else ""
    return {
        "tables": tables,
        "run_ids": runs,
        "batch_ids": batch_ids,
        "max_state_day": max_state_day,
        "settlement_rows": settle_count,
        "site_generated_at": site_gen,
        "benchmark_file_present": bench_present,
    }


def _render_markdown(report: Mapping[str, Any]) -> str:
    lines: list[str] = []
    mode_label = str(report.get("mode_label") or "")
    real_status = str(report.get("real_snapshot_status") or REAL_SNAPSHOT_PENDING)
    summary = report.get("summary") if isinstance(report.get("summary"), Mapping) else {}
    three = report.get("three_sources") if isinstance(report.get("three_sources"), Mapping) else {}
    fresh = report.get("snapshot_freshness") if isinstance(report.get("snapshot_freshness"), Mapping) else {}
    recomp = report.get("recompute") if isinstance(report.get("recompute"), Mapping) else {}
    fday = report.get("first_day_check") if isinstance(report.get("first_day_check"), Mapping) else {}
    audit = report.get("ledger_audit") if isinstance(report.get("ledger_audit"), Mapping) else {}
    inputs = report.get("inputs") if isinstance(report.get("inputs"), Mapping) else {}

    lines.append("# 观潮 · 前瞻副本与手机进度卡联验报告")
    lines.append("")
    lines.append(
        f"> **核验结论**：`{'PASS' if report.get('ok') else 'FAIL'}`（{report.get('status_label')}）｜"
        f"**运行模式**：{mode_label}（`{report.get('mode')}`）｜**真实副本状态**：**{real_status}**"
    )
    lines.append("")
    lines.append("## 1. 核心摘要")
    lines.append("")
    lines.append(f"- **目标批次**：`{summary.get('batch_id', TARGET_BATCH_ID)}`（基期 `{summary.get('baseline_day', TARGET_BASELINE_DAY)}`）")
    lines.append(f"- **核验截止日 (as_of_day)**：`{summary.get('as_of_day') or '—'}`｜**已核实可信截止日**：`{summary.get('last_trusted_day') or '—'}`")
    lines.append(f"- **台账已验证有效共同交易日**：`{summary.get('verified_common_days', 0)}` 日（应核交易日 `{summary.get('expected_trading_days', 0)}` 日）")
    lines.append(f"- **阶段报告期数**：`{summary.get('report_count', 0)}` 期（到期节点 `{summary.get('due_report_milestones', [])}`，待补 `{summary.get('pending_report_milestones', [])}`）")
    lines.append(f"- **H00300 全收益基准**：`{'可用' if summary.get('benchmark_available') else '缺失（保留已核实日数，比较待补）'}`")
    lines.append(f"- **独立复算结论**：{recomp.get('label') or '未执行'}")
    lines.append(f"- **本地检查执行时间**：`{report.get('checked_at') or '—'}`")
    lines.append("")

    lines.append("## 2. 三源一致性对照（榜单 · 进度卡 · 独立复算）")
    lines.append("")
    lines.append("| 来源 | 批次 | 截止日 | 有效共同日数 | 报告期数 / 复算项 | 状态 |")
    lines.append("|---|---|---|---:|---|---|")
    for key, label in (
        ("site_leaderboard", "站点榜单 (paper-forward.json)"),
        ("validation_progress", "进度卡与报告 (strategy_validation)"),
        ("independent_recompute", "独立复算 (validation_milestones)"),
    ):
        src = three.get(key) if isinstance(three.get(key), Mapping) else {}
        lines.append(
            f"| {label} | `{src.get('batch_id') or '—'}` | `{src.get('cutoff_day') or '—'}` | "
            f"{src.get('sample_days') if src.get('sample_days') is not None else '—'} | "
            f"{src.get('report_detail') or '—'} | `{src.get('status') or '—'}` |"
        )
    lines.append("")

    lines.append("## 3. 快照时间、截止日防过期与新鲜度")
    lines.append("")
    lines.append(f"- **快照记录时间 (snapshot_time)**：`{fresh.get('snapshot_time') or '—'}`")
    lines.append(f"- **新鲜度评估锚点时间**：`{fresh.get('evaluated_at_snapshot_time') or '—'}`")
    lines.append(f"- **台账最近对账时间**：`{fresh.get('ledger_checked_at') or '—'}`｜**H00300 更新时间**：`{fresh.get('benchmark_updated_at') or '—'}`")
    h_snap = fresh.get("health_at_snapshot_time") if isinstance(fresh.get("health_at_snapshot_time"), Mapping) else {}
    lines.append(
        f"- **快照时刻状态灯**：`{h_snap.get('status') or '—'}`（state=`{h_snap.get('state') or '—'}`，{h_snap.get('summary') or '—'}）"
    )
    dchk = fresh.get("deadline_check") if isinstance(fresh.get("deadline_check"), Mapping) else {}
    if dchk:
        lines.append(
            f"- **截止日防过期核验**：`{dchk.get('status') or '—'}`（强制模式=`{'是' if dchk.get('enforced') else '否'}`，"
            f"日历日类型=`{dchk.get('calendar_day_type') or '—'}`，应结交易日=`{dchk.get('expected_settled_day') or '—'}`，"
            f"宽限窗口=`{dchk.get('grace_window') or '—'}`，漏结交易日数=`{dchk.get('missed_trading_days_count', 0)}`）"
        )
    lines.append(f"- **离线声明**：{fresh.get('note') or '离线快照回放，不代表当前实时在线状态。'}")
    lines.append("")

    lines.append("## 4. 输入摘要与原件未变核验")
    lines.append("")
    lines.append("| 文件 | 存在 | SHA-256 | 核验后原件未变 |")
    lines.append("|---|---|---|---|")
    for fname in (LEDGER_FILENAME, SITE_JSON_FILENAME, BENCHMARK_FILENAME):
        info = inputs.get(fname) if isinstance(inputs.get(fname), Mapping) else {}
        sha = str(info.get("sha256_before") or "")
        lines.append(
            f"| `{fname}` | {'是' if info.get('exists') else '否'} | `{sha if sha else '—'}` | "
            f"{'是' if info.get('unchanged') else ('否' if info.get('exists') else '—')} |"
        )
    lines.append("")

    w_sum = audit.get("waiting_retry_summary") if isinstance(audit.get("waiting_retry_summary"), Mapping) else {}
    lines.append("## 5. 同日等待重试与旧轨独立核对")
    lines.append("")
    if w_sum:
        lines.append(
            f"- **同日 `waiting` 记录总数**：`{w_sum.get('waiting_rows_total', 0)}`｜"
            f"**重试后成功且仅计一日的日期**：`{w_sum.get('days_with_waiting_then_complete', [])}`｜"
            f"**单日计数核验**：`{'通过' if w_sum.get('waiting_days_counted_once', True) else '失败'}`"
        )
        legacy = audit.get("legacy_track")
        if isinstance(legacy, Mapping):
            lines.append(
                f"- **旧三策略 15 格独立轨**：批次 `{legacy.get('batch_id')}`，已核实 `{legacy.get('verified_common_days')}` 日"
                f"（截至 `{legacy.get('last_trusted_day')}`，不并入五策略 25 格）"
            )
    else:
        lines.append("- 当前未进入五策略多日核验，无等待重试与旧轨独立对照数据。")
    lines.append("")

    lines.append("## 6. 首日专项验收")
    lines.append("")
    if fday.get("executed"):
        res = fday.get("result") if isinstance(fday.get("result"), Mapping) else {}
        lines.append(f"- **状态**：`{'PASS' if fday.get('ok') else 'FAIL'}`（due_day=`{res.get('due_day')}`，next_plan_day=`{res.get('next_plan_day')}`）")
        lines.append(f"- **首日初始计划摘要 SHA-256**：实际 `{fday.get('actual_due_plan_sha256') or '—'}`｜现场记录 `{FIELD_FIRST_DAY_REFERENCE['init_plan_sha256']}`")
        lines.append(
            f"- **现场记录对照（非通用硬编码）**：五策略 `25` 格 / `8` 笔成交 / 次日 `25` 条计划 / `1` 日；"
            f"旧批 `15` 格 / `5` 笔成交 / 次日 `15` 条计划 / `1` 日；阶段报告 `0` 期"
        )
    else:
        lines.append(f"- **未执行**：{fday.get('reason') or '仅首日样本调用首日专项验收'}")
    lines.append("")

    issues = list(report.get("issues") or [])
    ui_blk = report.get("ui_check") if isinstance(report.get("ui_check"), Mapping) else None
    if ui_blk is not None:
        lines.append("## 7. 手机预览与交互验收（Playwright）")
        lines.append("")
        if ui_blk.get("executed"):
            lines.append(
                f"- **状态**：`{'PASS' if ui_blk.get('ok') else 'FAIL'}`｜**视口**：`{ui_blk.get('viewports', [])}`｜"
                f"**模式**：`{ui_blk.get('mode_label') or ui_blk.get('mode')}`｜**输入原件未变**：`{ui_blk.get('all_inputs_unchanged')}`"
            )
            lines.append(
                f"- **正向检查**：`{len(ui_blk.get('checks') or [])}` 项｜**交互记录**：`{len(ui_blk.get('interactions') or [])}` 条｜"
                f"**反例检查**：`{len(ui_blk.get('negative_checks') or [])}` 项｜**外部请求**：`{len(ui_blk.get('external_requests') or [])}` 次"
            )
            lines.append(f"- **截图目录**：`{ui_blk.get('screenshots_dir') or '—'}`（共 `{len(ui_blk.get('screenshots') or [])}` 张）")
            if ui_blk.get("out_json_path"):
                lines.append(f"- **交互记录 JSON**：`{ui_blk.get('out_json_path')}`")
        else:
            lines.append(f"- **未执行**：{ui_blk.get('reason') or '未启用 --ui-check'}")
        lines.append("")

    lines.append(f"## {'8' if ui_blk is not None else '7'}. 异常与原因")
    lines.append("")
    if not issues:
        lines.append("- 无异常。")
    else:
        for it in issues:
            if isinstance(it, Mapping):
                lines.append(f"- `[{it.get('stage')}:{it.get('code')}]` {it.get('message')}")
            else:
                lines.append(f"- {it}")
    lines.append("")
    return "\n".join(lines)


def _write_outputs(out_dir: Path, report: Mapping[str, Any]) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "check.json"
    md_path = out_dir / "check.md"
    atomic_write_json(json_path, report)
    atomic_write_text(md_path, _render_markdown(report))
    return json_path, md_path


def _empty_three_sources() -> dict[str, dict[str, Any]]:
    return {
        "site_leaderboard": {"batch_id": "", "cutoff_day": "", "sample_days": None, "report_detail": "—", "status": "not_checked"},
        "validation_progress": {"batch_id": "", "cutoff_day": "", "sample_days": None, "report_detail": "—", "status": "not_checked"},
        "independent_recompute": {"batch_id": "", "cutoff_day": "", "sample_days": None, "report_detail": "—", "status": "not_checked"},
    }


def snapshot_receipt(snapshot: Path, report: Mapping[str, Any]) -> dict[str, Any]:
    """Pin the three actual input bytes after a successful full validation."""
    summary = report["summary"]
    if (report.get("ok") is not True or report.get("status") != "passed"
            or report.get("mode") not in ("readonly_local", "simulated")
            or summary.get("batch_id") != TARGET_BATCH_ID or summary.get("benchmark_available") is not True):
        raise ValueError("副本尚未通过完整联验，不能生成接收清单")
    hashes = {}
    for name in SNAPSHOT_FILES:
        info = report["inputs"][name]
        digest = _file_sha256(snapshot / name)
        if (not info.get("unchanged") or info["sha256_before"] != digest or info["sha256_after"] != digest):
            raise ValueError(f"联验后输入已改变: {name}")
        hashes[name] = digest
    receipt: dict[str, Any] = {
        "schema_version": "1.0.0",
        "batch_id": TARGET_BATCH_ID,
        "mode": report["mode"],
        "checked_at": report["checked_at"],
        "sha256": hashes,
    }
    if summary.get("as_of_day"):
        receipt["as_of_day"] = str(summary["as_of_day"])
    if summary.get("last_trusted_day"):
        receipt["last_trusted_day"] = str(summary["last_trusted_day"])
    return receipt


def _list_extra_snapshot_entries(snapshot: Path) -> list[str]:
    allowed = {*SNAPSHOT_FILES, RECEIPT_FILENAME}
    return sorted(p.name for p in snapshot.iterdir() if p.name not in allowed)


def _read_snapshot_receipt(
    snapshot: Path,
    inputs: Mapping[str, Any],
    *,
    require_receipt: bool = False,
) -> tuple[str | None, dict[str, Any] | None, bool]:
    """Read & verify optional/required `validation-snapshot.json`.

    Returns `(receipt_mode, receipt_doc, receipt_present)`.
    Older explicit local directories remain supported unless `pf-checked-*` or `require_receipt=True`.
    """
    is_strict_dir = snapshot.name.startswith(CHECKED_PREFIX)
    path = snapshot / RECEIPT_FILENAME
    present = path.exists() or path.is_symlink()
    if not present:
        if is_strict_dir or require_receipt:
            raise ValueError("严格副本缺少接收清单")
        return None, None, False
    ok, _ = _check_file_in_snapshot_dir(path, snapshot)
    if not ok or path.is_symlink() or not path.is_file():
        raise ValueError("接收清单必须为副本目录内的普通文件")
    if is_strict_dir:
        extra = _list_extra_snapshot_entries(snapshot)
        if extra:
            raise ValueError(f"严格副本目录包含未授权多余文件: {', '.join(extra)}")
    doc = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(doc, dict) or doc.get("schema_version") != "1.0.0"
            or doc.get("batch_id") != TARGET_BATCH_ID or doc.get("mode") not in ("readonly_local", "simulated")):
        raise ValueError("接收清单版本、批次或来源模式不匹配")
    expected = {name: inputs[name]["sha256_before"] for name in SNAPSHOT_FILES}
    sha_obj = doc.get("sha256")
    if (not isinstance(sha_obj, dict) or set(sha_obj.keys()) != set(SNAPSHOT_FILES)
            or not all(expected.values()) or sha_obj != expected):
        raise ValueError("接收清单与台账、榜单或基准的文件摘要不匹配")
    return str(doc["mode"]), doc, True


def _evaluate_health_at_snapshot_clock(
    *,
    ledger_path: Path,
    site_path: Path | None,
    snap_clock: datetime,
    expected_batch_ids: Sequence[str],
    eff_as_of: str,
    allow_cutoff_filter: bool,
) -> dict[str, Any]:
    """Evaluate `system_health.evaluate_paper_forward` against the snapshot clock.

    For real snapshots (and any run without explicit historical cutoff replay), always reads
    `ledger_path` directly without filtering. Only when replaying a historical `as_of_day`
    cutoff on a longer simulated ledger does it filter `forward_reconciliations` to `due_day <= eff_as_of`.
    """
    if allow_cutoff_filter:
        with closing(vf.open_readonly_sqlite(ledger_path)) as ro_db:
            tables = {r[0] for r in ro_db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            has_future = (
                "forward_reconciliations" in tables
                and ro_db.execute(
                    "SELECT 1 FROM forward_reconciliations WHERE due_day > ? LIMIT 1", (eff_as_of,)
                ).fetchone()
                is not None
            )
            if has_future:
                with tempfile.TemporaryDirectory(prefix="gc_health_cut_") as tmp_dir:
                    cut_db_path = Path(tmp_dir) / LEDGER_FILENAME
                    with closing(sqlite3.connect(cut_db_path)) as dst, dst:
                        for tbl in ("forward_batches", "forward_reconciliations"):
                            if tbl not in tables:
                                continue
                            ddl_row = ro_db.execute(
                                "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (tbl,)
                            ).fetchone()
                            if not ddl_row or not ddl_row[0]:
                                continue
                            dst.execute(str(ddl_row[0]))
                            if tbl == "forward_reconciliations":
                                data_rows = ro_db.execute(
                                    "SELECT * FROM forward_reconciliations WHERE due_day <= ? ORDER BY rowid ASC",
                                    (eff_as_of,),
                                ).fetchall()
                            else:
                                data_rows = ro_db.execute(f"SELECT * FROM {tbl} ORDER BY rowid ASC").fetchall()
                            if data_rows:
                                placeholders = ",".join("?" for _ in range(len(data_rows[0])))
                                dst.executemany(f"INSERT INTO {tbl} VALUES({placeholders})", data_rows)
                    return evaluate_paper_forward(
                        now=snap_clock,
                        paper_forward_json=site_path,
                        paper_forward_db=cut_db_path,
                        expected_batch_ids=expected_batch_ids,
                    )
    return evaluate_paper_forward(
        now=snap_clock,
        paper_forward_json=site_path,
        paper_forward_db=ledger_path,
        expected_batch_ids=expected_batch_ids,
    )


def check_validation_bundle(
    snapshot_dir: Path | None,
    out_dir: Path,
    *,
    as_of_day: str | None = None,
    requested_mode: str | None = None,
    now: datetime | None = None,
    enforce_freshness: bool | None = None,
    reject_extra_files: bool = False,
    require_receipt: bool = False,
    ui_check: bool = False,
    shots_dir: Path | None = None,
) -> dict[str, Any]:
    """Run full read-only bundle verification on an explicit snapshot directory."""
    if enforce_freshness is False and requested_mode == "readonly_local":
        raise ValueError("真实模式(readonly_local)强制执行防过期与时间链检查，禁止设置 enforce_freshness=False")

    now_dt = ensure_shanghai(now)
    now_iso = now_dt.isoformat(timespec="seconds")

    # Validate output directory BEFORE touching filesystem
    safe_out = _assert_safe_out_dir(Path(out_dir), Path(snapshot_dir) if snapshot_dir is not None else None)
    validation_dir = safe_out / "validation"

    if as_of_day is not None:
        try:
            norm = date.fromisoformat(as_of_day).isoformat()
            if norm != as_of_day:
                raise ValueError("非标准 YYYY-MM-DD")
        except ValueError as exc:
            raise ValueError(f"--as-of-day 格式无效: {as_of_day}") from exc

    def _finalize(report: dict[str, Any]) -> dict[str, Any]:
        check_json_p, check_md_p = _write_outputs(safe_out, report)
        report["check_json_path"] = str(check_json_p)
        report["check_md_path"] = str(check_md_p)
        return report

    # Case 0: Missing snapshot_dir -> explicitly report 真实副本待验, never auto-fallback to demo!
    if snapshot_dir is None or not Path(snapshot_dir).is_dir():
        issue_msg = (
            "未提供真实副本目录，真实副本待验（不自动切换为模拟验收）"
            if snapshot_dir is None
            else f"快照目录不存在: {snapshot_dir}，真实副本待验（不自动切换为模拟验收）"
        )
        return _finalize(
            {
                "schema_version": SCHEMA_VERSION,
                "ok": False,
                "status": "pending_real_snapshot",
                "status_label": REAL_SNAPSHOT_PENDING,
                "mode": requested_mode or "readonly_local",
                "mode_label": sv.SIMULATED_LABEL if requested_mode == "simulated" else sv.READONLY_LOCAL_LABEL,
                "real_snapshot_status": REAL_SNAPSHOT_PENDING,
                "checked_at": now_iso,
                "snapshot_dir": str(snapshot_dir) if snapshot_dir is not None else "",
                "out_dir": str(safe_out),
                "validation_dir": str(validation_dir),
                "inputs": {
                    name: {"exists": False, "sha256_before": "", "sha256_after": "", "unchanged": False}
                    for name in (LEDGER_FILENAME, SITE_JSON_FILENAME, BENCHMARK_FILENAME)
                },
                "snapshot_freshness": {
                    "is_live_online_check": False,
                    "snapshot_time": "",
                    "evaluated_at_snapshot_time": "",
                    "local_check_executed_at": now_iso,
                    "note": "未取得有效真实副本，真实副本待验，不代表当前在线状态。",
                },
                "summary": {
                    "batch_id": TARGET_BATCH_ID,
                    "baseline_day": TARGET_BASELINE_DAY,
                    "as_of_day": as_of_day or "",
                    "verified_common_days": 0,
                    "expected_trading_days": 0,
                    "last_trusted_day": "",
                    "report_count": 0,
                    "due_report_milestones": [],
                    "pending_report_milestones": [],
                    "benchmark_available": False,
                },
                "three_sources": _empty_three_sources(),
                "ledger_audit": {},
                "first_day_check": {"applicable": False, "executed": False, "ok": False, "reason": REAL_SNAPSHOT_PENDING},
                "recompute": {
                    "status": "not_run",
                    "label": "未执行（真实副本待验）",
                    "return_recompute_passed": False,
                    "nodes": [],
                    "comparisons": 0,
                    "matched": False,
                    "issues": [],
                },
                "issues": [{"code": "missing_real_snapshot", "stage": "input", "message": issue_msg}],
                "anomalies": [issue_msg],
            }
        )

    snap_resolved = _assert_safe_snapshot_dir(Path(snapshot_dir))
    ledger_path = snap_resolved / LEDGER_FILENAME
    site_path = snap_resolved / SITE_JSON_FILENAME
    bench_path = snap_resolved / BENCHMARK_FILENAME

    issues: list[dict[str, str]] = []
    inputs_meta: dict[str, dict[str, Any]] = {}

    # Strict single-directory & symlink check
    for fname, fpath in (
        (LEDGER_FILENAME, ledger_path),
        (SITE_JSON_FILENAME, site_path),
        (BENCHMARK_FILENAME, bench_path),
    ):
        ok_loc, err_loc = _check_file_in_snapshot_dir(fpath, snap_resolved)
        exists = fpath.is_file() and ok_loc
        sha = _file_sha256(fpath) if exists else ""
        inputs_meta[fname] = {
            "path": str(fpath),
            "exists": exists,
            "sha256_before": sha,
            "sha256_after": sha,
            "unchanged": exists,
        }
        if not ok_loc:
            issues.append({"code": "cross_directory_input", "stage": "input", "message": err_loc})

    if not inputs_meta[LEDGER_FILENAME]["exists"]:
        issues.append(
            {
                "code": "missing_ledger",
                "stage": "input",
                "message": f"快照目录缺少 {LEDGER_FILENAME}（禁止跨目录拼接其他目录的库），{REAL_SNAPSHOT_PENDING}",
            }
        )
    if not inputs_meta[SITE_JSON_FILENAME]["exists"]:
        issues.append(
            {
                "code": "missing_site_json",
                "stage": "input",
                "message": f"快照目录缺少 {SITE_JSON_FILENAME}（禁止跨目录拼接）",
            }
        )

    receipt_mode: str | None = None
    receipt_doc: dict[str, Any] | None = None
    receipt_present = (snap_resolved / RECEIPT_FILENAME).exists() or (snap_resolved / RECEIPT_FILENAME).is_symlink()
    if reject_extra_files or snap_resolved.name.startswith(CHECKED_PREFIX):
        extra_entries = _list_extra_snapshot_entries(snap_resolved)
        if extra_entries:
            issues.append(
                {
                    "code": "extra_snapshot_files",
                    "stage": "input",
                    "message": f"副本目录包含未授权额外文件或子目录: {', '.join(extra_entries)}",
                }
            )
    try:
        receipt_mode, receipt_doc, receipt_present = _read_snapshot_receipt(
            snap_resolved, inputs_meta, require_receipt=require_receipt
        )
    except (OSError, ValueError) as exc:
        issues.append({"code": "invalid_snapshot_receipt", "stage": "input", "message": str(exc)})

    # Check standalone SQLite (reject WAL / journal / shm)
    if inputs_meta[LEDGER_FILENAME]["exists"]:
        ok_sa, err_sa = _check_standalone_sqlite(ledger_path)
        if not ok_sa:
            issues.append({"code": "non_standalone_sqlite", "stage": "input", "message": err_sa})

    if issues:
        return _finalize(
            {
                "schema_version": SCHEMA_VERSION,
                "ok": False,
                "status": "input_rejected",
                "status_label": "输入隔离或完整性校验拒绝",
                "mode": requested_mode or "readonly_local",
                "mode_label": sv.SIMULATED_LABEL if requested_mode == "simulated" else sv.READONLY_LOCAL_LABEL,
                "real_snapshot_status": REAL_SNAPSHOT_PENDING,
                "checked_at": now_iso,
                "snapshot_dir": str(snap_resolved),
                "out_dir": str(safe_out),
                "validation_dir": str(validation_dir),
                "inputs": inputs_meta,
                "snapshot_freshness": {
                    "is_live_online_check": False,
                    "snapshot_time": "",
                    "evaluated_at_snapshot_time": "",
                    "local_check_executed_at": now_iso,
                    "note": "输入校验未通过，离线快照未进入联验。",
                },
                "summary": {
                    "batch_id": TARGET_BATCH_ID,
                    "baseline_day": TARGET_BASELINE_DAY,
                    "as_of_day": as_of_day or "",
                    "verified_common_days": 0,
                    "expected_trading_days": 0,
                    "last_trusted_day": "",
                    "report_count": 0,
                    "due_report_milestones": [],
                    "pending_report_milestones": [],
                    "benchmark_available": False,
                },
                "three_sources": _empty_three_sources(),
                "ledger_audit": {},
                "first_day_check": {"applicable": False, "executed": False, "ok": False, "reason": "输入校验未通过"},
                "recompute": {
                    "status": "not_run",
                    "label": "未执行（输入校验拒绝）",
                    "return_recompute_passed": False,
                    "nodes": [],
                    "comparisons": 0,
                    "matched": False,
                    "issues": [],
                },
                "issues": issues,
                "anomalies": [i["message"] for i in issues],
            }
        )

    # Parse site JSON & optional benchmark JSON
    site_json, site_err = _read_json_obj(site_path)
    if site_json is None:
        issues.append({"code": "corrupt_site_json", "stage": "input", "message": site_err})

    bench_json: dict[str, Any] | None = None
    bench_closes: dict[str, float] = {}
    bench_source = ""
    bench_updated_at = ""
    if inputs_meta[BENCHMARK_FILENAME]["exists"]:
        bench_json, b_err = _read_json_obj(bench_path)
        if bench_json is None:
            issues.append({"code": "corrupt_benchmark_json", "stage": "benchmark", "message": b_err})
        else:
            bench_updated_at = str(bench_json.get("updated_at") or "")
            try:
                bench_closes = pfb.read_cache(bench_path)
                bench_source = f"{sv.BENCHMARK_CODE}({sv.BENCHMARK_NAME})"
            except Exception as exc:
                issues.append(
                    {
                        "code": "invalid_benchmark_cache",
                        "stage": "benchmark",
                        "message": f"H00300 基准缓存无效: {sanitize_public_text(str(exc))}",
                    }
                )

    # Open SQLite strictly read-only
    with closing(vf.open_readonly_sqlite(ledger_path)) as db:
        db.execute("BEGIN")
        ic = str(db.execute("PRAGMA integrity_check").fetchone()[0])
        if ic != "ok":
            issues.append({"code": "sqlite_integrity_failed", "stage": "ledger_audit", "message": f"SQLite 完整性校验失败: {ic}"})

        mode_info = _detect_mode_markers(db, site_json, bench_json)
        if receipt_mode and receipt_mode != mode_info["detected_mode"]:
            issues.append({"code": "invalid_snapshot_receipt", "stage": "input",
                           "message": "接收清单的来源模式与独立检测结果不一致"})
        for conf in mode_info["conflicts"]:
            issues.append({"code": "mode_marker_conflict", "stage": "mode", "message": conf})

        detected_mode = str(mode_info["detected_mode"])
        if requested_mode == "readonly_local" and detected_mode == "simulated":
            issues.append(
                {"code": "simulated_marked_as_real", "stage": "mode", "message": "输入包含模拟验收标记，禁止按真实副本核验"}
            )
        elif requested_mode == "simulated" and detected_mode != "simulated":
            issues.append(
                {"code": "real_marked_as_simulated", "stage": "mode", "message": "输入不含模拟标记，与 --mode simulated 冲突"}
            )
        eff_mode = detected_mode
        eff_mode_label = sv.SIMULATED_LABEL if eff_mode == "simulated" else sv.READONLY_LOCAL_LABEL
        if enforce_freshness is False and eff_mode == "readonly_local":
            raise ValueError("真实模式(readonly_local)强制执行防过期与时间链检查，禁止设置 enforce_freshness=False")
        eff_enforce_freshness = True if eff_mode == "readonly_local" else bool(enforce_freshness)

        batch_row = sv._load_batch_row(db, TARGET_BATCH_ID)
        if batch_row is None:
            # Explicitly recognize old/legacy backup (e.g. data/paper-forward-backups/2026-12-24)
            legacy_diag = _inspect_legacy_only_backup(db, site_json, inputs_meta[BENCHMARK_FILENAME]["exists"])
            snap_clock, raw_snap_ts = _parse_snapshot_clock(site_json, legacy_diag["max_state_day"])
            old_day = legacy_diag["max_state_day"] or "未知"
            msg = (
                f"旧副本被识别：缺少五策略批次 {TARGET_BATCH_ID}（当前台账仅含旧版记录，截至 {old_day}，"
                f"表={legacy_diag['tables']}，H00300存在={legacy_diag['benchmark_file_present']}）；"
                f"请拉取新版一致性副本，{REAL_SNAPSHOT_PENDING}"
            )
            issues.append({"code": "legacy_snapshot_detected", "stage": "ledger_audit", "message": msg})

            # Re-verify input digests unchanged
            for fname, info in inputs_meta.items():
                if info["exists"]:
                    after = _file_sha256(Path(info["path"]))
                    info["sha256_after"] = after
                    info["unchanged"] = after == info["sha256_before"]

            return _finalize(
                {
                    "schema_version": SCHEMA_VERSION,
                    "ok": False,
                    "status": "legacy_snapshot_detected",
                    "status_label": f"旧副本被识别（截至 {old_day}，{REAL_SNAPSHOT_PENDING}）",
                    "mode": eff_mode,
                    "mode_label": eff_mode_label,
                    "real_snapshot_status": f"{REAL_SNAPSHOT_PENDING}（当前输入为 {old_day} 旧副本）",
                    "checked_at": now_iso,
                    "snapshot_dir": str(snap_resolved),
                    "out_dir": str(safe_out),
                    "validation_dir": str(validation_dir),
                    "inputs": inputs_meta,
                    "mode_markers": mode_info,
                    "snapshot_freshness": {
                        "is_live_online_check": False,
                        "snapshot_time": raw_snap_ts,
                        "benchmark_updated_at": bench_updated_at,
                        "ledger_checked_at": "",
                        "evaluated_at_snapshot_time": snap_clock.isoformat(timespec="seconds"),
                        "local_check_executed_at": now_iso,
                        "health_at_snapshot_time": {
                            "status": "red",
                            "state": "legacy_snapshot",
                            "error_code": "LEGACY_SNAPSHOT",
                            "summary": f"旧副本截至 {old_day}，不含 {TARGET_BATCH_ID}",
                        },
                        "note": "离线旧副本识别：仅基于旧快照记录时间展示，不代表当前在线状态，未自动切换为模拟验收。",
                    },
                    "summary": {
                        "batch_id": TARGET_BATCH_ID,
                        "baseline_day": TARGET_BASELINE_DAY,
                        "as_of_day": as_of_day or old_day,
                        "verified_common_days": 0,
                        "expected_trading_days": 0,
                        "last_trusted_day": "",
                        "report_count": 0,
                        "due_report_milestones": [],
                        "pending_report_milestones": [],
                        "benchmark_available": False,
                    },
                    "three_sources": {
                        "site_leaderboard": {
                            "batch_id": "",
                            "cutoff_day": old_day,
                            "sample_days": 0,
                            "report_detail": "无五策略榜单",
                            "status": "legacy_snapshot",
                        },
                        "validation_progress": {
                            "batch_id": TARGET_BATCH_ID,
                            "cutoff_day": "",
                            "sample_days": 0,
                            "report_detail": "未生成（缺五策略批次）",
                            "status": "legacy_snapshot",
                        },
                        "independent_recompute": {
                            "batch_id": TARGET_BATCH_ID,
                            "cutoff_day": "",
                            "sample_days": 0,
                            "report_detail": "未执行（旧副本）",
                            "status": "not_run",
                        },
                    },
                    "ledger_audit": {"legacy_snapshot_diagnostics": legacy_diag},
                    "first_day_check": {
                        "applicable": False,
                        "executed": False,
                        "ok": False,
                        "reason": f"旧副本（截至 {old_day}）不含 {TARGET_BATCH_ID}，不执行首日验收",
                    },
                    "recompute": {
                        "status": "not_run",
                        "label": "未执行（旧副本被识别，真实副本待验）",
                        "return_recompute_passed": False,
                        "nodes": [],
                        "comparisons": 0,
                        "matched": False,
                        "issues": [],
                    },
                    "issues": issues,
                    "anomalies": [i["message"] for i in issues],
                }
            )

        # Detect legacy track masquerading as target 5-strategy batch
        raw_rules = batch_row.get("rules") if isinstance(batch_row.get("rules"), list) else []
        rule_pairs = {
            (str(r.get("strategy_id") or ""), int(r.get("rule_version") or 0))
            for r in raw_rules
            if isinstance(r, Mapping)
        }
        legacy_pairs = {(sid, ver) for sid, ver, _role, _lbl in sv.LEGACY_EXPECTED_RULES}
        target_pairs = {(sid, ver) for sid, ver, _role, _lbl in sv.TARGET_PARTICIPANTS}
        started_day_val = str(batch_row.get("started_day") or "")
        is_legacy_fmt = bool(batch_row.get("is_legacy_key_format"))
        if is_legacy_fmt or rule_pairs == legacy_pairs or (
            started_day_val != TARGET_BASELINE_DAY and rule_pairs != target_pairs
        ):
            issues.append(
                {
                    "code": "legacy_masquerade_as_new_batch",
                    "stage": "ledger_audit",
                    "message": (
                        f"疑似旧轨冒充新批 {TARGET_BATCH_ID}：批次起跑基期={started_day_val or '未知'}，"
                        f"旧键格式={is_legacy_fmt}，策略规则数={len(rule_pairs)}，与五策略冻结清单不符"
                    ),
                }
            )

        # Determine effective as_of_day & detect cross-day splicing between ledger and site JSON
        row_max_settle = db.execute(
            "SELECT MAX(target_day) FROM forward_settlements WHERE instr(settle_key, ?)=1",
            (f"{TARGET_BATCH_ID}:",),
        ).fetchone()
        row_max_state = db.execute(
            "SELECT MAX(as_of_day) FROM forward_states WHERE instr(state_key, ?)=1",
            (f"{TARGET_BATCH_ID}:",),
        ).fetchone()
        ledger_latest_day = max(
            (str(x) for x in (row_max_settle[0] if row_max_settle else None, row_max_state[0] if row_max_state else None) if x),
            default="",
        )
        site_latest_day = str(site_json.get("latest_complete_day") or "").strip() if isinstance(site_json, Mapping) else ""
        site_due_day = str(site_json.get("due_day") or "").strip() if isinstance(site_json, Mapping) else ""

        if as_of_day is None and ledger_latest_day and site_latest_day and ledger_latest_day != site_latest_day:
            issues.append(
                {
                    "code": "cross_day_snapshot_splice",
                    "stage": "input",
                    "message": (
                        f"跨日混拼：台账 {TARGET_BATCH_ID} 最新结算日 {ledger_latest_day} "
                        f"与站点 {SITE_JSON_FILENAME} 最新完成日 {site_latest_day} 不一致"
                    ),
                }
            )
        if as_of_day is None and ledger_latest_day and site_due_day and ledger_latest_day != site_due_day:
            issues.append(
                {
                    "code": "cross_day_snapshot_splice",
                    "stage": "input",
                    "message": (
                        f"跨日混拼：台账 {TARGET_BATCH_ID} 最新结算日 {ledger_latest_day} "
                        f"与站点 {SITE_JSON_FILENAME} due_day {site_due_day} 不一致"
                    ),
                }
            )

        if as_of_day is not None:
            eff_as_of = as_of_day
        elif site_latest_day:
            eff_as_of = site_latest_day
        elif site_due_day:
            eff_as_of = site_due_day
        else:
            eff_as_of = ledger_latest_day or TARGET_BASELINE_DAY

        # Ledger integrity audit (consecutive days, keys, plans, settlements, preserves days before gap!)
        audit = sv.inspect_ledger_integrity(
            db, batch_row, as_of_day=eff_as_of, verify_target_manifest=True
        )
        contiguous_days: list[str] = list(audit["contiguous_days"])  # type: ignore[arg-type]
        verified_common_days = int(audit["verified_common_days"])
        last_trusted_day = str(audit["last_trusted_day"])
        expected_trading_days = len(audit["expected_sessions"])  # type: ignore[arg-type]

        for b in audit["blockers"]:  # type: ignore[union-attr]
            issues.append(
                {
                    "code": str(b.get("code", "ledger_blocker")),
                    "stage": "ledger_audit",
                    "message": str(b.get("reason", "")),
                }
            )

        snap_clock_prelim, raw_snap_ts_prelim = _parse_snapshot_clock(site_json, last_trusted_day or eff_as_of)
        site_pub_dt_prelim = _parse_strict_shanghai_timestamp(raw_snap_ts_prelim)
        rec_snap_audit = _audit_reconciliations_and_snapshots(
            db,
            batch_row=batch_row,
            as_of_day=eff_as_of,
            expected_sessions=list(audit["expected_sessions"]),  # type: ignore[arg-type]
            contiguous_days=contiguous_days,
            check_dt=now_dt,
            enforce_freshness=eff_enforce_freshness,
            site_pub_dt=site_pub_dt_prelim,
        )
        for it in rec_snap_audit["issues"]:
            if not any(x["code"] == it["code"] and x["message"] == it["message"] for x in issues):
                issues.append(it)

        legacy_track = sv._audit_legacy_track(db, eff_as_of)
        expected_batch_ids = [
            str(r[0]) for r in db.execute("SELECT batch_id FROM forward_batches ORDER BY batch_id ASC").fetchall()
        ]

        # Check existing generated reports for tampering BEFORE run_validation would overwrite them
        existing_tamper_issues = _check_existing_reports_tamper(validation_dir)
        issues.extend(existing_tamper_issues)

        # Generate / refresh isolated validation progress & 20-day reports via strategy_validation.run_validation
        # (Skip overwriting if existing reports were tampered so compare() can also catch exact metric diffs!)
        if existing_tamper_issues and (validation_dir / "progress.json").is_file():
            progress_doc, _ = _read_json_obj(validation_dir / "progress.json")
            index_doc, _ = _read_json_obj(validation_dir / "reports" / "index.json")
            sv_result = {
                "progress": progress_doc or {},
                "index": index_doc or {"entries": [], "report_count": 0},
                "written_reports": [],
                "skipped_reports": [],
                "revised_reports": [],
            }
        else:
            sv_result = sv.run_validation(
                ledger_path,
                validation_dir,
                batch_id=TARGET_BATCH_ID,
                benchmark_cache=bench_path if inputs_meta[BENCHMARK_FILENAME]["exists"] else None,
                as_of_day=eff_as_of,
                mode=eff_mode,
                generated_at=now_iso,
            )

        progress_doc = sv_result["progress"] if isinstance(sv_result.get("progress"), Mapping) else {}
        index_doc = sv_result["index"] if isinstance(sv_result.get("index"), Mapping) else {}
        bench_available_all = bool(progress_doc.get("benchmark_available"))
        due_milestones = list((progress_doc.get("milestones") or {}).get("due_report_milestones", []))  # type: ignore[union-attr]
        pending_milestones = list((progress_doc.get("milestones") or {}).get("pending_report_milestones", []))  # type: ignore[union-attr]
        report_entries = list(index_doc.get("entries") or [])
        completed_report_entries = [e for e in report_entries if isinstance(e, Mapping) and e.get("status") != "report_pending"]

        # Site leaderboard alignment check
        if site_json is not None:
            site_summary, site_issues = _check_site_leaderboard_alignment(
                db,
                batch_row,
                site_json,
                progress_doc,
                eff_as_of_day=eff_as_of,
                last_trusted_day=last_trusted_day,
                verified_common_days=verified_common_days,
                bench_all=bench_closes,
                bench_source=bench_source,
                benchmark_available=bench_available_all,
            )
            issues.extend(site_issues)
        else:
            site_summary = {
                "batch_id": "",
                "due_day": "",
                "latest_complete_day": "",
                "sample_days": None,
                "published_at": "",
                "state": "",
                "integrity_state": "",
                "stale": None,
                "frozen": None,
                "primary_benchmark_available": None,
                "primary_benchmark_source": "",
                "status": "failed",
            }

    # Independent recomputation via validation_milestones.compare
    recompute_block: dict[str, Any]
    try:
        cmp_res = vm.compare(
            ledger_path,
            bench_path,
            eff_as_of,
            validation_dir,
            demo=(eff_mode == "simulated"),
        )
        cmp_nodes = list(cmp_res.get("nodes") or [])
        cmp_count = int(cmp_res.get("comparisons") or 0)
        cmp_issues = list(cmp_res.get("issues") or [])
        cmp_matched = bool(cmp_res.get("matched"))
        cmp_common_days = int(cmp_res.get("common_days") or 0)

        if not bench_available_all:
            recompute_block = {
                "status": "pending_benchmark",
                "label": MISSING_BENCH_RECOMPUTE_LABEL,
                "return_recompute_passed": False,
                "common_days": cmp_common_days,
                "through": eff_as_of,
                "nodes": cmp_nodes,
                "comparisons": cmp_count,
                "matched": False,
                "issues": cmp_issues,
            }
        elif len(cmp_nodes) == 0:
            # CRITICAL: Zero reports MUST NEVER be reported as "收益复算已通过"
            recompute_block = {
                "status": "not_due_zero_reports" if cmp_matched else "failed",
                "label": ZERO_REPORT_RECOMPUTE_LABEL if cmp_matched else f"零期校验发现阻断（{'; '.join(cmp_issues)}）",
                "return_recompute_passed": False,
                "common_days": cmp_common_days,
                "through": eff_as_of,
                "nodes": [],
                "comparisons": 0,
                "matched": cmp_matched,
                "issues": cmp_issues,
            }
            if not cmp_matched:
                for ci in cmp_issues:
                    issues.append({"code": "recompute_failed", "stage": "recompute", "message": str(ci)})
        elif cmp_matched and cmp_count > 0:
            recompute_block = {
                "status": "passed",
                "label": f"收益复算已通过（{len(cmp_nodes)} 期报告，{cmp_count} 项指标一致）",
                "return_recompute_passed": True,
                "common_days": cmp_common_days,
                "through": eff_as_of,
                "nodes": cmp_nodes,
                "comparisons": cmp_count,
                "matched": True,
                "issues": [],
            }
        else:
            recompute_block = {
                "status": "failed",
                "label": f"收益复算未通过（{len(cmp_issues)} 项差异）",
                "return_recompute_passed": False,
                "common_days": cmp_common_days,
                "through": eff_as_of,
                "nodes": cmp_nodes,
                "comparisons": cmp_count,
                "matched": False,
                "issues": cmp_issues,
            }
            for ci in cmp_issues:
                issues.append({"code": "recompute_mismatch", "stage": "recompute", "message": str(ci)})
    except Exception as exc:
        err_txt = sanitize_public_text(str(exc))
        recompute_block = {
            "status": "error",
            "label": f"独立复算异常: {err_txt}",
            "return_recompute_passed": False,
            "common_days": verified_common_days,
            "through": eff_as_of,
            "nodes": [],
            "comparisons": 0,
            "matched": False,
            "issues": [err_txt],
        }
        issues.append({"code": "recompute_error", "stage": "recompute", "message": f"独立复算异常: {err_txt}"})

    # Receipt cutoff consistency check (when receipt pins as_of_day / last_trusted_day)
    if isinstance(receipt_doc, Mapping):
        rec_as_of = str(receipt_doc.get("as_of_day") or "").strip()
        rec_trusted = str(receipt_doc.get("last_trusted_day") or "").strip()
        if rec_as_of and rec_as_of != eff_as_of:
            issues.append(
                {
                    "code": "invalid_snapshot_receipt",
                    "stage": "input",
                    "message": f"接收清单 as_of_day={rec_as_of} 与副本实际截止日 {eff_as_of} 不一致",
                }
            )
        if rec_trusted and rec_trusted != last_trusted_day:
            issues.append(
                {
                    "code": "invalid_snapshot_receipt",
                    "stage": "input",
                    "message": f"接收清单 last_trusted_day={rec_trusted} 与台账可信截止日 {last_trusted_day} 不一致",
                }
            )

    # Snapshot-time freshness & read-only trading-calendar deadline anti-staleness check
    snap_clock, raw_snap_ts = _parse_snapshot_clock(site_json, last_trusted_day or eff_as_of)
    if isinstance(site_json, Mapping):
        for ts_field in ("published_at", "generated_at", "last_complete_published_at"):
            raw_val = site_json.get(ts_field)
            if raw_val not in (None, ""):
                parsed_sec = _parse_strict_shanghai_timestamp(raw_val)
                if parsed_sec is None:
                    issues.append(
                        {
                            "code": "invalid_snapshot_clock",
                            "stage": "freshness",
                            "message": f"站点快照字段 {ts_field} 缺少有效含时区时间戳: {sanitize_public_text(str(raw_val))}",
                        }
                    )
                elif eff_enforce_freshness and parsed_sec > now_dt + timedelta(minutes=MAX_CLOCK_SKEW_MINUTES):
                    issues.append(
                        {
                            "code": "future_snapshot_clock",
                            "stage": "freshness",
                            "message": f"站点快照字段 {ts_field}={raw_val} 晚于当前检查时间",
                        }
                    )
    deadline_check, deadline_issues = _evaluate_snapshot_deadline_freshness(
        check_dt=now_dt,
        eff_as_of=eff_as_of,
        last_trusted_day=last_trusted_day,
        raw_site_published_at=raw_snap_ts,
        ledger_checked_at=rec_snap_audit["latest_checked_at"],
        bench_updated_at=bench_updated_at,
        bench_has_cutoff=bool((last_trusted_day or eff_as_of) in bench_closes),
        enforce_freshness=eff_enforce_freshness,
        bench_file_present=bool(inputs_meta[BENCHMARK_FILENAME]["exists"]),
    )
    for it in deadline_issues:
        if not any(x["code"] == it["code"] and x["message"] == it["message"] for x in issues):
            issues.append(it)

    pf_health = _evaluate_health_at_snapshot_clock(
        ledger_path=ledger_path,
        site_path=site_path if site_json is not None else None,
        snap_clock=snap_clock,
        expected_batch_ids=expected_batch_ids or [TARGET_BATCH_ID],
        eff_as_of=eff_as_of,
        allow_cutoff_filter=(as_of_day is not None and eff_mode == "simulated"),
    )
    if str(pf_health.get("status") or "").lower() != "green":
        issues.append(
            {
                "code": "paper_forward_health_unhealthy",
                "stage": "system_health",
                "message": (
                    f"快照时刻系统健康状态非绿灯: status={pf_health.get('status')}, "
                    f"state={pf_health.get('state')}, error_code={pf_health.get('error_code')} "
                    f"({pf_health.get('summary')})"
                ),
            }
        )
    snapshot_freshness = {
        "is_live_online_check": False,
        "snapshot_time": raw_snap_ts,
        "benchmark_updated_at": bench_updated_at,
        "ledger_checked_at": rec_snap_audit["latest_checked_at"],
        "evaluated_at_snapshot_time": snap_clock.isoformat(timespec="seconds"),
        "local_check_executed_at": now_iso,
        "site_stale_flag": site_json.get("stale") if isinstance(site_json, Mapping) else None,
        "deadline_check": deadline_check,
        "health_at_snapshot_time": {
            "status": pf_health.get("status"),
            "state": pf_health.get("state"),
            "error_code": pf_health.get("error_code"),
            "summary": pf_health.get("summary"),
        },
        "note": "离线快照回放核验：新鲜度仅基于快照记录时间评估，不将本地模拟/检查时间显示为当前实时在线。",
    }

    # First-day special verification: ONLY invoked for first-day samples (2026-12-28)!
    is_first_day_sample = eff_as_of == TARGET_FIRST_DAY
    if is_first_day_sample and site_json is not None:
        exp_sha = vf.DOCUMENTED_INIT_PLAN_SHA256 if eff_mode == "readonly_local" else None
        try:
            fd_res = vf.verify_first_day_settlement(
                ledger_path=ledger_path,
                site_json_path=site_path,
                benchmark_cache=bench_path,
                due_day=TARGET_FIRST_DAY,
                expected_due_plan_sha256=exp_sha,
                now=snap_clock,
            )
            sp_chk = next((c for c in fd_res.get("checks", []) if c.get("name") == "settlements_and_plans"), {})
            actual_plan_sha = str((sp_chk.get("details") or {}).get("due_plan_sha256") or "")
            first_day_block: dict[str, Any] = {
                "applicable": True,
                "executed": True,
                "ok": bool(fd_res.get("ok")),
                "actual_due_plan_sha256": actual_plan_sha,
                "matches_documented_init_plan_sha256": actual_plan_sha == vf.DOCUMENTED_INIT_PLAN_SHA256,
                "field_reference": FIELD_FIRST_DAY_REFERENCE,
                "result": fd_res,
            }
            if not fd_res.get("ok"):
                for chk in fd_res.get("checks", []):
                    if not chk.get("ok"):
                        # If benchmark is missing, don't duplicate benchmark failure as a ledger failure
                        if chk.get("name") == "benchmark_h00300" and not bench_available_all:
                            continue
                        for iss in chk.get("issues") or [chk.get("summary")]:
                            issues.append(
                                {
                                    "code": f"first_day_{chk.get('name')}",
                                    "stage": "first_day_check",
                                    "message": str(iss),
                                }
                            )
        except Exception as exc:
            err_txt = sanitize_public_text(str(exc))
            first_day_block = {
                "applicable": True,
                "executed": True,
                "ok": False,
                "reason": err_txt,
                "field_reference": FIELD_FIRST_DAY_REFERENCE,
            }
            issues.append({"code": "first_day_error", "stage": "first_day_check", "message": err_txt})
    else:
        first_day_block = {
            "applicable": False,
            "executed": False,
            "ok": True,
            "reason": f"非首日样本（as_of_day={eff_as_of}，已核实 {verified_common_days} 日）；仅首日 {TARGET_FIRST_DAY} 样本调用首日专项验收，不以首日固定日数约束后续交易日",
            "field_reference": FIELD_FIRST_DAY_REFERENCE,
        }

    # Verify input files were NOT modified during verification
    for fname, info in inputs_meta.items():
        if info["exists"]:
            after = _file_sha256(Path(info["path"]))
            info["sha256_after"] = after
            info["unchanged"] = after == info["sha256_before"]
            if not info["unchanged"]:
                issues.append(
                    {"code": "input_mutated", "stage": "isolation", "message": f"严重异常：输入文件 {fname} 摘要在核验后发生变化"}
                )

    # Determine overall status cleanly (separating missing H00300 from hard integrity failures)
    hard_issues = [i for i in issues if i.get("code") != "benchmark_missing"]
    if not bench_available_all and verified_common_days > 0:
        if not any(i.get("code") == "benchmark_missing" for i in issues):
            issues.append(
                {
                    "code": "benchmark_missing",
                    "stage": "benchmark",
                    "message": f"缺少 {sv.BENCHMARK_CODE} 全收益基准，已保留 {verified_common_days} 个已核实共同交易日，正式比较与超额收益待补",
                }
            )

    if hard_issues:
        overall_ok = False
        status = "failed"
        status_label = f"核验未通过（{len(hard_issues)} 项异常）"
    elif not bench_available_all and verified_common_days > 0:
        overall_ok = False
        status = "partial_missing_benchmark"
        status_label = f"H00300 缺失·比较待补（已保留 {verified_common_days} 日进度）"
    else:
        overall_ok = True
        status = "passed"
        status_label = (
            f"联验通过（{verified_common_days} 日，{len(completed_report_entries)} 期报告）"
            if completed_report_entries
            else f"联验通过（{verified_common_days} 日，零期阶段报告）"
        )

    if eff_mode == "simulated":
        real_snapshot_status = REAL_SNAPSHOT_PENDING
    elif overall_ok:
        real_snapshot_status = "真实副本已核验"
    elif status == "partial_missing_benchmark":
        real_snapshot_status = "真实副本进度已核验（H00300 待补）"
    else:
        real_snapshot_status = "真实副本核验未通过"

    three_sources = {
        "site_leaderboard": {
            "batch_id": site_summary["batch_id"],
            "cutoff_day": site_summary["latest_complete_day"] or site_summary["due_day"],
            "sample_days": site_summary["sample_days"],
            "report_detail": (
                f"frozen={site_summary['frozen']}, H00300={'可用' if site_summary['primary_benchmark_available'] else '缺失'}"
            ),
            "status": site_summary["status"],
        },
        "validation_progress": {
            "batch_id": str(progress_doc.get("batch_id") or TARGET_BATCH_ID),
            "cutoff_day": str(progress_doc.get("data_cutoff_day") or last_trusted_day),
            "sample_days": int(progress_doc.get("verified_common_days") or 0),
            "report_detail": f"{len(completed_report_entries)} 期已成 / {len(due_milestones)} 期到期（待补 {len(pending_milestones)} 期）",
            "status": str(progress_doc.get("status") or "unknown"),
        },
        "independent_recompute": {
            "batch_id": TARGET_BATCH_ID,
            "cutoff_day": eff_as_of,
            "sample_days": recompute_block.get("common_days"),
            "report_detail": (
                f"{len(recompute_block['nodes'])} 期，{recompute_block['comparisons']} 项一致"
                if recompute_block["return_recompute_passed"]
                else recompute_block["label"]
            ),
            "status": recompute_block["status"],
        },
    }

    # Re-verify input files after optional UI check as well
    ui_block: dict[str, Any] | None = None
    if ui_check:
        if overall_ok and (validation_dir / "progress.json").is_file():
            from tools import check_strategy_validation_ui as sv_ui

            ui_shots = Path(shots_dir) if shots_dir is not None else (safe_out / "screenshots")
            ui_res = sv_ui.run_report_dir_check(
                validation_dir,
                shots_dir=ui_shots,
                site_json_path=site_path if site_json is not None else None,
                out_json_path=safe_out / "ui-check.json",
                tmp_root=safe_out / "tmp",
            )
            ui_block = {"executed": True, **ui_res}
            if not ui_res.get("ok"):
                overall_ok = False
                status = "failed"
                status_label = "手机预览验收未通过"
                for u_err in ui_res.get("errors") or ["手机预览验收失败"]:
                    issues.append({"code": "ui_check_failed", "stage": "ui_check", "message": str(u_err)})
        else:
            ui_block = {
                "executed": False,
                "ok": False,
                "reason": f"主核验未通过（status={status}），跳过手机预览验收，不以模拟数据替代",
            }

    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "ok": overall_ok,
        "status": status,
        "status_label": status_label,
        "mode": eff_mode,
        "mode_label": eff_mode_label,
        "real_snapshot_status": real_snapshot_status,
        "checked_at": now_iso,
        "snapshot_dir": str(snap_resolved),
        "out_dir": str(safe_out),
        "validation_dir": str(validation_dir),
        "inputs": inputs_meta,
        "receipt": {
            "present": receipt_present,
            "verified": bool(
                receipt_doc is not None
                and not any(i.get("code") == "invalid_snapshot_receipt" for i in issues)
            ),
            "mode": receipt_mode or "",
        },
        "mode_markers": mode_info,
        "snapshot_freshness": snapshot_freshness,
        "summary": {
            "batch_id": TARGET_BATCH_ID,
            "baseline_day": TARGET_BASELINE_DAY,
            "as_of_day": eff_as_of,
            "verified_common_days": verified_common_days,
            "expected_trading_days": expected_trading_days,
            "last_trusted_day": last_trusted_day,
            "report_count": len(completed_report_entries),
            "total_index_entries": len(report_entries),
            "due_report_milestones": due_milestones,
            "pending_report_milestones": pending_milestones,
            "benchmark_available": bench_available_all,
            "recompute_status": recompute_block["status"],
            "recompute_label": recompute_block["label"],
            "return_recompute_passed": recompute_block["return_recompute_passed"],
        },
        "three_sources": three_sources,
        "site_leaderboard": site_summary,
        "validation_run": {
            "written_reports": sv_result.get("written_reports", []),
            "skipped_reports": sv_result.get("skipped_reports", []),
            "revised_reports": sv_result.get("revised_reports", []),
            "progress_path": str(validation_dir / "progress.json"),
            "reports_index_path": str(validation_dir / "reports" / "index.json"),
        },
        "ledger_audit": {
            "verified_common_days": verified_common_days,
            "expected_trading_days": expected_trading_days,
            "last_trusted_day": last_trusted_day,
            "has_gap": verified_common_days < expected_trading_days,
            "blockers": audit["blockers"],
            "waiting_retry_summary": {
                "waiting_rows_total": rec_snap_audit["waiting_rows_total"],
                "waiting_by_day": rec_snap_audit["waiting_by_day"],
                "days_with_waiting_then_complete": rec_snap_audit["days_with_waiting_then_complete"],
                "waiting_days_counted_once": rec_snap_audit["waiting_days_counted_once"],
            },
            "legacy_track": legacy_track,
        },
        "first_day_check": first_day_block,
        "recompute": recompute_block,
        "issues": issues,
        "anomalies": [i["message"] for i in issues],
    }
    if ui_block is not None:
        report["ui_check"] = ui_block
    return _finalize(report)


def verify_bundle_for_publish(
    snapshot_dir: Path | None,
    out_dir: Path,
    *,
    slot: str = "production",
    as_of_day: str | None = None,
    now: datetime | None = None,
    require_receipt: bool = False,
) -> dict[str, Any]:
    """Single unified verification gate shared by validation CLI and publish pipeline.

    Eliminates duplicate gate thresholds by delegating 100% of checks to `check_validation_bundle`:
    - `production` slot forces `requested_mode="readonly_local"` and `enforce_freshness=True`.
    - Always sets `reject_extra_files=True` to reject unauthorized stray files in `snapshot_dir`.
    - Enforces receipt pinning whenever `validation-snapshot.json` exists (or `require_receipt=True`
      or `pf-checked-*` directory).
    - Emits `publish_binding` summarizing input digests, expected settled day, batch, mode, and status.
    """
    if slot not in VALID_PUBLISH_SLOTS:
        raise ValueError(f"不支持的发布槽位: {slot}（仅允许 {VALID_PUBLISH_SLOTS}）")

    requested_mode = "readonly_local" if slot == "production" else None
    enforce_freshness = True if slot == "production" else None
    report = check_validation_bundle(
        snapshot_dir,
        out_dir,
        as_of_day=as_of_day,
        requested_mode=requested_mode,
        now=now,
        enforce_freshness=enforce_freshness,
        reject_extra_files=True,
        require_receipt=require_receipt,
    )

    issues = list(report.get("issues") or [])
    issue_codes_set = {str(i.get("code") or "") for i in issues if isinstance(i, Mapping)}
    mode_markers = report.get("mode_markers") if isinstance(report.get("mode_markers"), Mapping) else {}
    is_sim = (
        report.get("mode") == "simulated"
        or mode_markers.get("detected_mode") == "simulated"
        or "simulated_marked_as_real" in issue_codes_set
    )
    if slot == "production" and is_sim and "simulated_in_production_slot" not in issue_codes_set:
        issues.append(
            {
                "code": "simulated_in_production_slot",
                "stage": "slot_guard",
                "message": "硬性拒绝：检测到 mode=simulated 模拟标记，严禁写入 production 线上槽位",
            }
        )
        report["issues"] = issues
        report["anomalies"] = [str(i.get("message") or "") for i in issues if isinstance(i, Mapping)]
        report["ok"] = False
        if report.get("status") == "passed":
            report["status"] = "failed"
            report["status_label"] = "核验未通过（模拟数据禁止进入 production 槽位）"

    summary = report.get("summary") if isinstance(report.get("summary"), Mapping) else {}
    fresh = report.get("snapshot_freshness") if isinstance(report.get("snapshot_freshness"), Mapping) else {}
    dchk = fresh.get("deadline_check") if isinstance(fresh.get("deadline_check"), Mapping) else {}
    inputs = report.get("inputs") if isinstance(report.get("inputs"), Mapping) else {}
    receipt_info = report.get("receipt") if isinstance(report.get("receipt"), Mapping) else {}

    report["publish_binding"] = {
        "ok": bool(report.get("ok")),
        "status": str(report.get("status") or ""),
        "slot": slot,
        "mode": str(report.get("mode") or ""),
        "batch_id": str(summary.get("batch_id") or TARGET_BATCH_ID),
        "as_of_day": str(summary.get("as_of_day") or ""),
        "last_trusted_day": str(summary.get("last_trusted_day") or ""),
        "expected_settled_day": str(dchk.get("expected_settled_day") or ""),
        "verified_common_days": int(summary.get("verified_common_days") or 0),
        "benchmark_available": bool(summary.get("benchmark_available")),
        "freshness_enforced": bool(dchk.get("enforced")),
        "input_sha256": {
            fname: str((inputs.get(fname) or {}).get("sha256_before") or "")
            for fname in SNAPSHOT_FILES
        },
        "inputs_unchanged": all(
            bool((inputs.get(fname) or {}).get("unchanged"))
            for fname in SNAPSHOT_FILES
            if bool((inputs.get(fname) or {}).get("exists"))
        ),
        "receipt_present": bool(receipt_info.get("present")),
        "receipt_verified": bool(receipt_info.get("verified")),
        "validation_dir": str(report.get("validation_dir") or ""),
        "issue_codes": sorted({str(i.get("code") or "") for i in report.get("issues") or [] if isinstance(i, Mapping)}),
    }
    if report.get("out_dir"):
        _write_outputs(Path(str(report["out_dir"])), report)
    return report


# =============================================================================
# Standalone Synthetic Snapshot Bundle Generator (Used by --demo & Tests!)
# =============================================================================

def build_synthetic_snapshot_bundle(
    bundle_dir: Path,
    *,
    days: int = 61,
    seed: int = 20261228,
    include_benchmark: bool = True,
    waiting_retries_on_day: int | None = 1,
    waiting_retry_count: int = 5,
    site_as_of_day: str | None = None,
    legacy_days: int | None = None,
) -> dict[str, Any]:
    """Create a complete, self-contained synthetic snapshot directory (SQLite + site JSON + H00300).

    Contains zero real/cloud/personal data and uses DELETE journal mode (no WAL sidecars).
    """
    bundle_dir.mkdir(parents=True, exist_ok=True)
    ledger_path = bundle_dir / LEDGER_FILENAME
    bench_path = bundle_dir / BENCHMARK_FILENAME
    site_path = bundle_dir / SITE_JSON_FILENAME

    built = sv.build_simulated_ledger(
        ledger_path,
        bench_path,
        days=days,
        seed=seed,
        batch_id=TARGET_BATCH_ID,
        baseline_day=TARGET_BASELINE_DAY,
        include_legacy_track=True,
    )
    sim_days: list[str] = list(built["sim_days"])  # type: ignore[arg-type]
    eff_due = site_as_of_day or (sim_days[-1] if sim_days else TARGET_BASELINE_DAY)
    next_day = next_official_session(eff_due)

    with closing(sqlite3.connect(ledger_path)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=DELETE")
        # Add optional waiting retries on specified day (1-based) BEFORE the complete row,
        # preserving chronological `rowid` order across ALL days in `forward_reconciliations`.
        if waiting_retries_on_day is not None and 1 <= waiting_retries_on_day <= len(sim_days):
            w_day = sim_days[waiting_retries_on_day - 1]
            snap_id = f"sim-snap-{w_day}"
            later_rows = [
                tuple(r)
                for r in db.execute(
                    """SELECT reconcile_id, checked_at, batch_id, due_day, status, exit_code,
                              expected_count, settled_count, trade_fill_count,
                              next_plan_expected, next_plan_actual, latest_complete_day,
                              snapshot_id, issues_json, next_retry_at, retry_count
                       FROM forward_reconciliations
                       WHERE batch_id=? AND due_day >= ?
                       ORDER BY due_day ASC, rowid ASC""",
                    (TARGET_BATCH_ID, w_day),
                ).fetchall()
            ]
            db.execute(
                "DELETE FROM forward_reconciliations WHERE batch_id=? AND due_day >= ?",
                (TARGET_BATCH_ID, w_day),
            )
            for idx in range(1, waiting_retry_count + 1):
                hh = 21
                mm = min(55, 10 + (idx - 1) * 3)
                db.execute(
                    "INSERT INTO forward_reconciliations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        f"sim-wait-{TARGET_BATCH_ID}-{w_day}-{idx:02d}",
                        f"{w_day}T{hh:02d}:{mm:02d}:00+08:00",
                        TARGET_BATCH_ID,
                        w_day,
                        "waiting",
                        20,
                        25,
                        0,
                        0,
                        25,
                        0,
                        TARGET_BASELINE_DAY if waiting_retries_on_day == 1 else sim_days[waiting_retries_on_day - 2],
                        snap_id,
                        json.dumps([{"code": "missing_bar", "key": "510300", "message": "模拟等待行情补齐"}], ensure_ascii=False),
                        f"{w_day}T{hh:02d}:{min(57, mm + 3):02d}:00+08:00",
                        idx,
                    ),
                )
            for row_tuple in later_rows:
                vals = list(row_tuple)
                if vals[3] == w_day and vals[4] == "complete":
                    vals[1] = f"{w_day}T21:58:00+08:00"
                    vals[15] = waiting_retry_count
                db.execute(
                    "INSERT INTO forward_reconciliations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    tuple(vals),
                )

        # Extend isolated legacy 15-slot track beyond day 10 when requested (default: match `days`)
        eff_legacy_days = days if legacy_days is None else max(0, min(days, legacy_days))
        if eff_legacy_days > 10:
            leg_orders = [{"action": "hold_flat", "shares": 0, "reason": "模拟旧轨零成交观望"}]
            leg_orders_json = json.dumps(leg_orders, ensure_ascii=False, sort_keys=True)
            for d_idx in range(11, eff_legacy_days + 1):
                day = sim_days[d_idx - 1]
                prev_day = sim_days[d_idx - 2]
                plan_created_at = f"{prev_day}T21:10:00+08:00"
                for sid, ver, role, _label in sv.LEGACY_EXPECTED_RULES:
                    for code in sv.TARGET_CODES:
                        lsk = f"{day}:{sid}:{code}"
                        row_bar = db.execute(
                            "SELECT bar_open, bar_high, bar_low, bar_close FROM forward_settlements WHERE target_day=? AND code=? LIMIT 1",
                            (day, code),
                        ).fetchone()
                        prev_bar = db.execute(
                            "SELECT bar_close FROM forward_settlements WHERE target_day=? AND code=? LIMIT 1",
                            (prev_day, code),
                        ).fetchone()
                        bar_open = float(row_bar[0]) if row_bar else 1.0
                        bar_high = float(row_bar[1]) if row_bar else 1.01
                        bar_low = float(row_bar[2]) if row_bar else 0.99
                        bar_close = float(row_bar[3]) if row_bar else 1.0
                        sig_close = float(prev_bar[0]) if prev_bar else bar_open
                        leg_digest = pf._recompute_plan_digest(prev_day, day, sid, code, sig_close, leg_orders_json)
                        db.execute(
                            "INSERT OR IGNORE INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (
                                lsk, day, sid, ver, role, code,
                                10000.0, 0, 10000.0, d_idx, 0, 10000.0, 0.0,
                                1, 0, 0, 0, 0.0,
                                json.dumps({"core_cost_yuan": 0.0, "core_buy_day": "", "core_peak": 0.0, "tactical_tranches": [], "used_tiers": [], "positive_wins": []}),
                                f"{day}T21:10:00+08:00",
                            ),
                        )
                        db.execute(
                            "INSERT OR IGNORE INTO forward_settlements VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (
                                lsk, prev_day, day, sid, ver, code, "legacy-proto",
                                bar_open, bar_high, bar_low, bar_close, 5e9, "[]", 0, 0.0, 10000.0, 0.0, "", f"{day}T21:10:00+08:00",
                            ),
                        )
                        db.execute(
                            "INSERT OR IGNORE INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (
                                lsk, prev_day, day, sid, ver, code, "legacy-proto",
                                sig_close, sig_close, sig_close, 0.02, 0, "legacy-sim", 1,
                                leg_orders_json, "模拟旧轨零成交观望", leg_digest, plan_created_at,
                            ),
                        )

        # Ensure next-day witnessed plans exist for eff_due -> next_day for both batches
        batches = vf._load_batches_ro(db)
        next_orders = json.dumps([{"action": "hold_flat", "shares": 0, "reason": "模拟次日预挂计划"}], ensure_ascii=False, sort_keys=True)
        for b in batches:
            bid = b["batch_id"]
            is_leg = bool(b["is_legacy"])
            proto = "legacy-proto" if is_leg else "sim-proto"
            for r in b["rules"]:
                sid = str(r["strategy_id"])
                ver = int(r["rule_version"])
                for code in b["codes"]:
                    pk = f"{next_day}:{sid}:{code}" if is_leg else f"{bid}:{next_day}:{sid}:v{ver}:{code}"
                    exists = db.execute("SELECT 1 FROM forward_plans WHERE plan_key=?", (pk,)).fetchone()
                    if not exists:
                        sig_row = db.execute(
                            "SELECT bar_close FROM forward_settlements WHERE target_day=? AND strategy_id=? AND code=? LIMIT 1",
                            (eff_due, sid, code),
                        ).fetchone()
                        sig_close = float(sig_row[0]) if sig_row else 1.0
                        digest = pf._recompute_plan_digest(eff_due, next_day, sid, code, sig_close, next_orders)
                        db.execute(
                            "INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (
                                pk,
                                eff_due,
                                next_day,
                                sid,
                                ver,
                                code,
                                proto,
                                sig_close,
                                sig_close,
                                sig_close,
                                0.02,
                                0,
                                "sim",
                                1,
                                next_orders,
                                "模拟次日预挂计划",
                                digest,
                                f"{eff_due}T21:11:00+08:00",
                            ),
                        )
            # Ensure legacy batch has per-day reconciliation records for all settled days
            if is_leg:
                for leg_day in sim_days[:eff_legacy_days]:
                    leg_settle_cnt = int(
                        db.execute(
                            "SELECT COUNT(*) FROM forward_settlements WHERE settle_key GLOB ? AND target_day=?",
                            (vf.LEGACY_KEY_GLOB, leg_day),
                        ).fetchone()[0]
                    )
                    if leg_settle_cnt == b["expected_slots"]:
                        leg_fills = int(
                            db.execute(
                                "SELECT COALESCE(SUM(fill_count), 0) FROM forward_settlements WHERE settle_key GLOB ? AND target_day=?",
                                (vf.LEGACY_KEY_GLOB, leg_day),
                            ).fetchone()[0]
                        )
                        db.execute(
                            "INSERT OR REPLACE INTO forward_reconciliations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (
                                f"sim-rec-{bid}-{leg_day}",
                                f"{leg_day}T21:58:00+08:00",
                                bid,
                                leg_day,
                                "complete",
                                0,
                                b["expected_slots"],
                                leg_settle_cnt,
                                leg_fills,
                                b["expected_slots"],
                                b["expected_slots"],
                                leg_day,
                                f"sim-snap-{leg_day}",
                                "[]",
                                "",
                                0,
                            ),
                        )

    if not include_benchmark and bench_path.exists():
        bench_path.unlink()

    write_synthetic_site_json(
        ledger_path,
        bench_path,
        site_path,
        eff_due=eff_due,
        include_benchmark=include_benchmark,
    )
    return {
        "bundle_dir": str(bundle_dir),
        "ledger_path": str(ledger_path),
        "site_path": str(site_path),
        "benchmark_path": str(bench_path),
        "sim_days": sim_days,
        "due_day": eff_due,
        "next_plan_day": next_day,
    }


def write_synthetic_site_json(
    ledger_path: Path,
    bench_path: Path,
    site_path: Path,
    *,
    eff_due: str,
    include_benchmark: bool = True,
) -> dict[str, Any]:
    """Export a consistent synthetic `paper-forward.json` for `eff_due` strictly read-only from `ledger_path`."""
    next_day = next_official_session(eff_due)
    bench_series = pfb.read_cache(bench_path) if (include_benchmark and bench_path.is_file()) else {}
    bench_le = {d: v for d, v in bench_series.items() if d <= eff_due}
    bench_src = pfb.SOURCE if bench_le else ""

    batch_reports: dict[str, dict[str, Any]] = {}
    leaderboards: dict[str, dict[str, Any]] = {}
    total_exp = 0
    total_settled = 0
    total_next = 0
    total_fills = 0
    primary_batch_id = TARGET_BATCH_ID

    slots_payload: list[dict[str, Any]] = []
    with closing(vf.open_readonly_sqlite(ledger_path)) as db:
        db.row_factory = sqlite3.Row
        batches = vf._load_batches_ro(db)
        for b in batches:
            bid = b["batch_id"]
            is_leg = bool(b["is_legacy"])
            if is_leg:
                primary_batch_id = bid
            b_row = sv._load_batch_row(db, bid)
            assert b_row is not None
            b_audit = sv.inspect_ledger_integrity(db, b_row, as_of_day=eff_due, verify_target_manifest=False)
            b_latest = str(b_audit["last_trusted_day"])
            cond, param = vf._batch_key_filter("settle_key", bid, is_leg)
            s_cnt = int(
                db.execute(
                    f"SELECT COUNT(*) FROM forward_settlements WHERE {cond} AND target_day=?", (param, eff_due)
                ).fetchone()[0]
            )
            f_cnt = int(
                db.execute(
                    f"SELECT COALESCE(SUM(fill_count), 0) FROM forward_settlements WHERE {cond} AND target_day=?",
                    (param, eff_due),
                ).fetchone()[0]
            )
            p_cond, p_param = vf._batch_key_filter("plan_key", bid, is_leg)
            np_cnt = int(
                db.execute(
                    f"SELECT COUNT(*) FROM forward_plans WHERE {p_cond} AND target_day=?", (p_param, next_day)
                ).fetchone()[0]
            )
            with closing(sv._build_isolated_cutoff_db(db, b_row, b_latest)) as iso_db:
                lb = build_batch_leaderboard(
                    iso_db,
                    b_row,
                    due_day=eff_due,
                    latest_complete_day=b_latest,
                    csi300_tr_series=bench_le if include_benchmark else {},
                    csi300_tr_source=bench_src if include_benchmark else "",
                )
            leaderboards[bid] = lb
            if bid == TARGET_BATCH_ID and b_latest:
                st_rows = db.execute(
                    """SELECT role, code, strategy_id, equity, active_days, max_drawdown_pct,
                              ma40_cross_down_count, ma40_cross_up_count, trade_count
                       FROM forward_states
                       WHERE instr(state_key, ?)=1 AND as_of_day=?
                       ORDER BY role ASC, strategy_id ASC, code ASC""",
                    (f"{TARGET_BATCH_ID}:", b_latest),
                ).fetchall()
                for sr in st_rows:
                    eq = float(sr["equity"])
                    role_raw = str(sr["role"])
                    role_ui = "primary" if role_raw.startswith("primary") else "shadow"
                    slots_payload.append(
                        {
                            "role": role_ui,
                            "code": str(sr["code"]),
                            "strategy": str(sr["strategy_id"]),
                            "active_days": int(sr["active_days"]),
                            "completed": int(sr["active_days"]) >= 120,
                            "ma40_cross_down": int(sr["ma40_cross_down_count"]),
                            "ma40_cross_up": int(sr["ma40_cross_up_count"]),
                            "return_pct": round((eq / 10000.0 - 1.0) * 100.0, 2),
                            "max_drawdown_pct": round(float(sr["max_drawdown_pct"]), 2),
                            "trade_count": int(sr["trade_count"]),
                        }
                    )
            batch_reports[bid] = {
                "batch_id": bid,
                "status": "complete" if s_cnt == b["expected_slots"] else "waiting",
                "exit_code": 0 if s_cnt == b["expected_slots"] else 20,
                "due_day": eff_due,
                "latest_complete_day": b_latest,
                "expected_count": b["expected_slots"],
                "settled_count": s_cnt,
                "trade_fill_count": f_cnt,
                "next_plan_day": next_day,
                "next_plan_expected": b["expected_slots"],
                "next_plan_actual": np_cnt,
            }
            total_exp += b["expected_slots"]
            total_settled += s_cnt
            total_next += np_cnt
            total_fills += f_cnt

    published_at = f"{eff_due}T22:00:00+08:00"
    site_payload: dict[str, Any] = {
        "mode": "simulated",
        "primary_batch_id": primary_batch_id,
        "generated_at": published_at,
        "published_at": published_at,
        "last_complete_published_at": published_at,
        "state": "complete",
        "integrity_state": "complete",
        "stale": False,
        "min_days": 120,
        "protocol_sha256": "sim-proto",
        "backtest_separate_note": "本地模拟验收合成台账，非真实前瞻数据，不与起跑前历史回测混排。",
        "due_day": eff_due,
        "latest_complete_day": eff_due,
        "next_plan_day": next_day,
        "expected_count": total_exp,
        "settled_count": total_settled,
        "trade_fill_count": total_fills,
        "next_plan_expected": total_exp,
        "next_plan_actual": total_next,
        "slots": slots_payload,
        "pending_orders": [],
        "recent_settlements": [],
        "batch_reports": batch_reports,
        "leaderboards": leaderboards,
        "leaderboard": leaderboards.get(TARGET_BATCH_ID),
    }
    atomic_write_json(site_path, site_payload)
    return site_payload


def run_demo(
    out_dir: Path,
    *,
    days: int = 61,
    as_of_day: str | None = None,
    ui_check: bool = False,
    shots_dir: Path | None = None,
) -> dict[str, Any]:
    """Run standalone synthetic demo into an isolated output directory."""
    safe_out = _assert_safe_out_dir(Path(out_dir))
    demo_snap_dir = safe_out / "demo_snapshot"
    demo_result_dir = safe_out / "result"
    built = build_synthetic_snapshot_bundle(
        demo_snap_dir,
        days=days,
        include_benchmark=True,
        waiting_retries_on_day=1,
        waiting_retry_count=5,
        site_as_of_day=as_of_day,
    )
    eff_as_of = as_of_day or str(built["due_day"])
    report = check_validation_bundle(
        demo_snap_dir,
        demo_result_dir,
        as_of_day=eff_as_of,
        requested_mode="simulated",
        ui_check=ui_check,
        shots_dir=shots_dir,
    )
    # Also write top-level check.json & check.md directly under out_dir for convenient access
    atomic_write_json(safe_out / "check.json", report)
    atomic_write_text(safe_out / "check.md", _render_markdown(report))
    report["top_check_json_path"] = str(safe_out / "check.json")
    report["top_check_md_path"] = str(safe_out / "check.md")
    return report


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="tools.check_validation_bundle",
        description="观潮前瞻副本、站点榜单与手机进度卡只读联验 CLI",
    )
    p.add_argument("--snapshot-dir", type=Path, default=None, help="显式指定同一份备份目录（含 paper_forward.sqlite 等）")
    p.add_argument("--as-of-day", default=None, help="核验截止交易日 YYYY-MM-DD（默认取快照最新完成日）")
    p.add_argument("--out-dir", type=Path, required=True, help="隔离输出目录（不可落在输入目录内）")
    p.add_argument("--demo", action="store_true", help="运行独立合成演示，不读取真实备份")
    p.add_argument("--demo-days", type=int, default=61, help="--demo 模式下合成有效共同交易日数（默认 61，覆盖 3 期报告）")
    p.add_argument("--mode", choices=("readonly_local", "simulated"), default=None, help="可选：显式校验真实/模拟标记")
    p.add_argument("--check-time", default=None, help="可选：指定北京时间核验时刻 ISO 字符串（用于离线防过期复现）")
    p.add_argument("--enforce-freshness", action="store_true", help="可选：在模拟模式下也强制执行截止日防过期与未来时钟检查")
    p.add_argument("--ui-check", action="store_true", help="可选：用同一份核验报告目录与站点 JSON 串联手机预览验收（360/390px）")
    p.add_argument("--shots-dir", type=Path, default=None, help="配合 --ui-check 指定截图输出目录（默认 <out-dir>/screenshots）")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.demo and args.snapshot_dir is not None:
        parser.error("--demo 与 --snapshot-dir 互斥，禁止混用模拟与本地副本")
    check_now: datetime | None = None
    if args.check_time:
        check_now = _parse_strict_shanghai_timestamp(args.check_time)
        if check_now is None:
            print(
                json.dumps(
                    {"ok": False, "error": f"--check-time 必须为含时区的有效 ISO 时间: {args.check_time}"},
                    ensure_ascii=False,
                    indent=2,
                ),
                file=sys.stderr,
            )
            return 2
    try:
        if args.demo:
            report = run_demo(
                args.out_dir,
                days=args.demo_days,
                as_of_day=args.as_of_day,
                ui_check=args.ui_check,
                shots_dir=args.shots_dir,
            )
        else:
            report = check_validation_bundle(
                args.snapshot_dir,
                args.out_dir,
                as_of_day=args.as_of_day,
                requested_mode=args.mode,
                now=check_now,
                enforce_freshness=True if args.enforce_freshness else None,
                ui_check=args.ui_check,
                shots_dir=args.shots_dir,
            )
    except ValueError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False, indent=2), file=sys.stderr)
        return 2

    cli_payload: dict[str, Any] = {
        "ok": report["ok"],
        "status": report["status"],
        "status_label": report["status_label"],
        "mode": report["mode"],
        "real_snapshot_status": report["real_snapshot_status"],
        "summary": report["summary"],
        "check_json_path": report.get("top_check_json_path") or report.get("check_json_path"),
        "check_md_path": report.get("top_check_md_path") or report.get("check_md_path"),
        "issues_count": len(report.get("issues") or []),
    }
    if isinstance(report.get("ui_check"), Mapping):
        ui_c = report["ui_check"]
        cli_payload["ui_check"] = {
            "executed": bool(ui_c.get("executed")),
            "ok": bool(ui_c.get("ok")),
            "screenshots_count": len(ui_c.get("screenshots") or []),
            "screenshots_dir": ui_c.get("screenshots_dir", ""),
            "out_json_path": ui_c.get("out_json_path", ""),
        }
    print(json.dumps(cli_payload, ensure_ascii=False, indent=2))
    return 0 if report["ok"] else 2


if __name__ == "__main__":
    raise SystemExit(main())

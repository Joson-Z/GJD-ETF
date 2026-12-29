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
import sqlite3
import sys
from contextlib import closing
from datetime import date, datetime
from pathlib import Path
from typing import Any, Mapping, Sequence

from etf_monitor.calendar import CalendarUnavailable
from tools import paper_forward as pf
from tools import paper_forward_benchmark as pfb
from tools import strategy_validation as sv
from tools import validation_milestones as vm
from tools import verify_first_day_settlement as vf
from tools.paper_forward_integrity import (
    atomic_write_json,
    atomic_write_text,
    ensure_shanghai,
    is_official_session,
    next_official_session,
    parse_shanghai_timestamp,
    sanitize_public_text,
)
from tools.paper_forward_leaderboard import build_batch_leaderboard
from tools.system_health import evaluate_paper_forward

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
            txt = str(note or "")
            if "SIMULATED" in txt.upper() or "模拟验收" in txt or "合成台账" in txt:
                ledger_sim = True
                ledger_reasons.append("forward_runs.note")
                break
    if "forward_market_snapshots" in tables:
        for (src, meta_j) in db.execute(
            "SELECT source_summary, metadata_json FROM forward_market_snapshots LIMIT 50"
        ).fetchall():
            if "SIMULATED" in str(src or "").upper() or '"mode": "simulated"' in str(meta_j or "").lower():
                ledger_sim = True
                ledger_reasons.append("forward_market_snapshots")
                break
    if "forward_batches" in tables:
        for (rules_j,) in db.execute(
            "SELECT rules_json FROM forward_batches WHERE batch_id=?", (TARGET_BATCH_ID,)
        ).fetchall():
            if '"sim-proto"' in str(rules_j or ""):
                ledger_sim = True
                ledger_reasons.append("forward_batches.sim-proto")
                break

    site_marker: str | None = None
    if isinstance(site_json, Mapping):
        sm = str(site_json.get("mode") or "").strip().lower()
        if sm in ("simulated", "demo") or site_json.get("simulated") is True:
            site_marker = "simulated"
        elif sm in ("readonly_local", "real", "production", "live") or site_json.get("simulated") is False:
            site_marker = "real"

    bench_marker: str | None = None
    if isinstance(bench_json, Mapping):
        bm = str(bench_json.get("mode") or "").strip().lower()
        bsrc = str(bench_json.get("source") or "")
        if bm in ("simulated", "demo") or "SIMULATED" in bsrc.upper():
            bench_marker = "simulated"
        elif bm in ("readonly_local", "real", "production", "live"):
            bench_marker = "real"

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


def _parse_snapshot_clock(site_json: Mapping[str, Any] | None, fallback_day: str) -> tuple[datetime, str]:
    raw_ts = ""
    if isinstance(site_json, Mapping):
        raw_ts = str(
            site_json.get("published_at")
            or site_json.get("generated_at")
            or site_json.get("last_complete_published_at")
            or ""
        ).strip()
    if raw_ts:
        try:
            dt = parse_shanghai_timestamp(raw_ts)
            return dt, raw_ts
        except ValueError:
            pass
    eff_day = fallback_day if fallback_day else TARGET_FIRST_DAY
    try:
        date.fromisoformat(eff_day)
    except ValueError:
        eff_day = TARGET_FIRST_DAY
    return parse_shanghai_timestamp(f"{eff_day}T22:00:00+08:00"), raw_ts


def _audit_reconciliations_and_snapshots(
    db: sqlite3.Connection,
    *,
    batch_id: str,
    as_of_day: str,
    contiguous_days: Sequence[str],
) -> dict[str, Any]:
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    issues: list[dict[str, str]] = []
    waiting_by_day: dict[str, int] = {}
    complete_by_day: dict[str, int] = {}
    latest_checked_at = ""

    all_snaps: dict[str, dict[str, Any]] = {}
    if "forward_market_snapshots" in tables:
        for row in db.execute(
            """SELECT snapshot_id, as_of_day, captured_at, policy_cutoff_day, shares_cutoff_day, metadata_json
               FROM forward_market_snapshots"""
        ).fetchall():
            meta: dict[str, Any] = {}
            try:
                parsed = json.loads(str(row[5] or "{}"))
                if isinstance(parsed, dict):
                    meta = parsed
            except json.JSONDecodeError:
                pass
            all_snaps[str(row[0])] = {
                "as_of_day": str(row[1]),
                "captured_at": str(row[2]),
                "policy_cutoff_day": str(row[3] or ""),
                "shares_cutoff_day": str(row[4] or ""),
                "metadata": meta,
            }

    if "forward_reconciliations" in tables:
        rows = db.execute(
            """SELECT reconcile_id, checked_at, due_day, status, snapshot_id, settled_count, expected_count
               FROM forward_reconciliations
               WHERE batch_id=? AND due_day <= ?
               ORDER BY due_day ASC, checked_at ASC, rowid ASC""",
            (batch_id, as_of_day),
        ).fetchall()
        for rec_id, checked_at, due_day, status, snap_id, _sc, _ec in rows:
            d_s = str(due_day)
            st_s = str(status)
            cat_s = str(checked_at or "")
            if cat_s > latest_checked_at:
                latest_checked_at = cat_s
            if st_s == "waiting":
                waiting_by_day[d_s] = waiting_by_day.get(d_s, 0) + 1
            elif st_s == "complete":
                complete_by_day[d_s] = complete_by_day.get(d_s, 0) + 1

            snap_s = str(snap_id or "").strip()
            if snap_s:
                snap = all_snaps.get(snap_s)
                if snap is None:
                    issues.append(
                        {
                            "code": "missing_market_snapshot",
                            "stage": "ledger_audit",
                            "message": f"对账 {rec_id}({d_s}) 引用了不存在的市场快照 {snap_s}",
                        }
                    )
                else:
                    snap_day = snap["as_of_day"]
                    if snap_day > d_s:
                        issues.append(
                            {
                                "code": "future_market_snapshot_bound",
                                "stage": "ledger_audit",
                                "message": f"禁止将未来市场快照绑定到过去结算: due_day={d_s} 引用了 as_of_day={snap_day} 的快照 {snap_s}",
                            }
                        )
                    elif snap_day < d_s:
                        issues.append(
                            {
                                "code": "stale_market_snapshot_bound",
                                "stage": "ledger_audit",
                                "message": f"对账 {rec_id}({d_s}) 绑定了过期市场快照 {snap_s} (as_of_day={snap_day})",
                            }
                        )
                    for cutoff_field in ("policy_cutoff_day", "shares_cutoff_day"):
                        c_val = snap[cutoff_field]
                        if c_val and c_val > d_s:
                            issues.append(
                                {
                                    "code": "future_market_snapshot_bound",
                                    "stage": "ledger_audit",
                                    "message": f"快照 {snap_s}({d_s}) 的 {cutoff_field}={c_val} 晚于应结日 {d_s}",
                                }
                            )
                    per_code = snap["metadata"].get("per_code")
                    if isinstance(per_code, Mapping):
                        for code, info in per_code.items():
                            if isinstance(info, Mapping):
                                last_d = str(info.get("last_day") or "")
                                if last_d and last_d > d_s:
                                    issues.append(
                                        {
                                            "code": "future_market_snapshot_bound",
                                            "stage": "ledger_audit",
                                            "message": f"快照 {snap_s}({d_s}) 含未来行情: {code} last_day={last_d}",
                                        }
                                    )

    days_with_waiting_then_complete = sorted(
        d for d in waiting_by_day if d in complete_by_day and d in set(contiguous_days)
    )
    return {
        "latest_checked_at": latest_checked_at,
        "waiting_rows_total": sum(waiting_by_day.values()),
        "waiting_by_day": waiting_by_day,
        "days_with_waiting_then_complete": days_with_waiting_then_complete,
        "waiting_days_counted_once": all(contiguous_days.count(d) == 1 for d in days_with_waiting_then_complete),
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

    lines.append("## 3. 快照时间与新鲜度（离线回放）")
    lines.append("")
    lines.append(f"- **快照记录时间 (snapshot_time)**：`{fresh.get('snapshot_time') or '—'}`")
    lines.append(f"- **新鲜度评估锚点时间**：`{fresh.get('evaluated_at_snapshot_time') or '—'}`")
    lines.append(f"- **台账最近对账时间**：`{fresh.get('ledger_checked_at') or '—'}`｜**H00300 更新时间**：`{fresh.get('benchmark_updated_at') or '—'}`")
    h_snap = fresh.get("health_at_snapshot_time") if isinstance(fresh.get("health_at_snapshot_time"), Mapping) else {}
    lines.append(
        f"- **快照时刻状态灯**：`{h_snap.get('status') or '—'}`（state=`{h_snap.get('state') or '—'}`，{h_snap.get('summary') or '—'}）"
    )
    lines.append(f"- **离线声明**：{fresh.get('note') or '离线快照回放，不代表当前实时在线状态。'}")
    lines.append("")

    lines.append("## 4. 输入摘要与原件未变核验")
    lines.append("")
    lines.append("| 文件 | 存在 | SHA-256 (前16位) | 核验后原件未变 |")
    lines.append("|---|---|---|---|")
    for fname in (LEDGER_FILENAME, SITE_JSON_FILENAME, BENCHMARK_FILENAME):
        info = inputs.get(fname) if isinstance(inputs.get(fname), Mapping) else {}
        sha = str(info.get("sha256_before") or "")
        lines.append(
            f"| `{fname}` | {'是' if info.get('exists') else '否'} | `{sha[:16] if sha else '—'}` | "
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
    return {
        "schema_version": "1.0.0", "batch_id": TARGET_BATCH_ID, "mode": report["mode"],
        "checked_at": report["checked_at"], "sha256": hashes,
    }


def _read_snapshot_receipt(snapshot: Path, inputs: Mapping[str, Any]) -> str | None:
    """Older explicit local directories remain supported. Strict pulls require a receipt."""
    path = snapshot / RECEIPT_FILENAME
    if not path.exists() and not path.is_symlink():
        if snapshot.name.startswith(CHECKED_PREFIX):
            raise ValueError("严格副本缺少接收清单")
        return None
    ok, _ = _check_file_in_snapshot_dir(path, snapshot)
    if not ok or path.is_symlink() or not path.is_file():
        raise ValueError("接收清单必须为副本目录内的普通文件")
    doc = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(doc, dict) or doc.get("schema_version") != "1.0.0"
            or doc.get("batch_id") != TARGET_BATCH_ID or doc.get("mode") not in ("readonly_local", "simulated")):
        raise ValueError("接收清单版本、批次或来源模式不匹配")
    expected = {name: inputs[name]["sha256_before"] for name in SNAPSHOT_FILES}
    if not all(expected.values()) or doc.get("sha256") != expected:
        raise ValueError("接收清单与台账、榜单或基准的文件摘要不匹配")
    return doc["mode"]


def check_validation_bundle(
    snapshot_dir: Path | None,
    out_dir: Path,
    *,
    as_of_day: str | None = None,
    requested_mode: str | None = None,
    now: datetime | None = None,
    ui_check: bool = False,
    shots_dir: Path | None = None,
) -> dict[str, Any]:
    """Run full read-only bundle verification on an explicit snapshot directory."""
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

    try:
        receipt_mode = _read_snapshot_receipt(snap_resolved, inputs_meta)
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

        # Determine effective as_of_day
        if as_of_day is not None:
            eff_as_of = as_of_day
        elif isinstance(site_json, Mapping) and str(site_json.get("latest_complete_day") or "").strip():
            eff_as_of = str(site_json["latest_complete_day"]).strip()
        elif isinstance(site_json, Mapping) and str(site_json.get("due_day") or "").strip():
            eff_as_of = str(site_json["due_day"]).strip()
        else:
            row_max = db.execute(
                "SELECT MAX(as_of_day) FROM forward_states WHERE instr(state_key, ?)=1",
                (f"{TARGET_BATCH_ID}:",),
            ).fetchone()
            eff_as_of = str(row_max[0] or TARGET_BASELINE_DAY)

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

        rec_snap_audit = _audit_reconciliations_and_snapshots(
            db, batch_id=TARGET_BATCH_ID, as_of_day=eff_as_of, contiguous_days=contiguous_days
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

    # Snapshot-time freshness (strictly evaluated at snapshot timestamp, NOT claiming live online!)
    snap_clock, raw_snap_ts = _parse_snapshot_clock(site_json, last_trusted_day or eff_as_of)
    pf_health = evaluate_paper_forward(
        now=snap_clock,
        paper_forward_json=site_path if site_json is not None else None,
        paper_forward_db=ledger_path,
        expected_batch_ids=expected_batch_ids or [TARGET_BATCH_ID],
    )
    snapshot_freshness = {
        "is_live_online_check": False,
        "snapshot_time": raw_snap_ts,
        "benchmark_updated_at": bench_updated_at,
        "ledger_checked_at": rec_snap_audit["latest_checked_at"],
        "evaluated_at_snapshot_time": snap_clock.isoformat(timespec="seconds"),
        "local_check_executed_at": now_iso,
        "site_stale_flag": site_json.get("stale") if isinstance(site_json, Mapping) else None,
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
                                f"{eff_due}T21:30:00+08:00",
                            ),
                        )
            # Ensure legacy batch also has a reconciliation row on eff_due when it is settled through eff_due
            if is_leg:
                leg_settle_cnt = int(
                    db.execute(
                        "SELECT COUNT(*) FROM forward_settlements WHERE settle_key GLOB ? AND target_day=?",
                        (vf.LEGACY_KEY_GLOB, eff_due),
                    ).fetchone()[0]
                )
                if leg_settle_cnt == b["expected_slots"]:
                    leg_fills = int(
                        db.execute(
                            "SELECT COALESCE(SUM(fill_count), 0) FROM forward_settlements WHERE settle_key GLOB ? AND target_day=?",
                            (vf.LEGACY_KEY_GLOB, eff_due),
                        ).fetchone()[0]
                    )
                    db.execute(
                        "INSERT OR REPLACE INTO forward_reconciliations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            f"sim-rec-{bid}-{eff_due}",
                            f"{eff_due}T21:58:00+08:00",
                            bid,
                            eff_due,
                            "complete",
                            0,
                            b["expected_slots"],
                            leg_settle_cnt,
                            leg_fills,
                            b["expected_slots"],
                            b["expected_slots"],
                            eff_due,
                            f"sim-snap-{eff_due}",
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
    p.add_argument("--ui-check", action="store_true", help="可选：用同一份核验报告目录与站点 JSON 串联手机预览验收（360/390px）")
    p.add_argument("--shots-dir", type=Path, default=None, help="配合 --ui-check 指定截图输出目录（默认 <out-dir>/screenshots）")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.demo and args.snapshot_dir is not None:
        parser.error("--demo 与 --snapshot-dir 互斥，禁止混用模拟与本地副本")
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

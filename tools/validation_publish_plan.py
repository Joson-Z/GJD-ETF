"""Local read-only publish rehearsal & contract verifier for five-strategy validation.

Offline dry-run tool for batch `cmp-20261228` that exercises the full
"read-only derive -> unified bundle gate verification -> atomic directory switch -> one-click rollback"
lifecycle inside isolated local directories without touching production, `dist/`,
frozen strategy modules, original databases, or `data/personal/`.

Core guarantees:
1. Single unified publish gate: directly invokes `check_validation_bundle.verify_bundle_for_publish`
   (zero duplicate gate logic), enforcing real-mode anti-staleness, reconciliation completeness
   (25/25 & system health), snapshot receipt integrity, extra-file rejection, source-mode guards,
   and independent recomputation (`validation_milestones.compare`), bound to the exact same input
   SHA-256 digests, expected settled day, and target batch (`cmp-20261228`).
2. Strict site-to-slot isolation: a `site_dir` is permanently bound to its slot (`staging` or
   `production`); `production` slot hard-rejects `mode=simulated` on both publish and rollback,
   and never mixes slots within the same site directory.
3. Transactional state commit & crash recovery: acquires a single-writer file lock
   (`.publish.lock`), writes & fully verifies the immutable `releases/<release_id>` directory and
   `.current-next-*` staging copy BEFORE committing `release-state.json` and swapping `current/`.
   If writing `release-state.json` fails (e.g., `OSError`), `current/` is never switched and
   remains strictly consistent with `release-state.json`. Interrupted transactions are
   deterministically repaired by `recover_site_state`.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping, Sequence

from tools import check_validation_bundle as cvb
from tools import strategy_validation as sv
from tools import verify_first_day_settlement as vf
from tools.paper_forward_integrity import (
    SingleWriterLock,
    WriterLockBusyError,
    atomic_write_json,
    atomic_write_text,
    ensure_shanghai,
    sanitize_public_text,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_VERSION = "1.0.0"
TARGET_BATCH_ID = sv.TARGET_BATCH_ID
VALID_SLOTS = ("staging", "production")

LEDGER_FILENAME = cvb.LEDGER_FILENAME
SITE_JSON_FILENAME = cvb.SITE_JSON_FILENAME
BENCHMARK_FILENAME = cvb.BENCHMARK_FILENAME
RECEIPT_FILENAME = cvb.RECEIPT_FILENAME
SNAPSHOT_FILES = cvb.SNAPSHOT_FILES
ALLOWED_SNAPSHOT_FILENAMES = frozenset((*SNAPSHOT_FILES, RECEIPT_FILENAME))

MANIFEST_FILENAME = "manifest.json"
RELEASE_STATE_FILENAME = "release-state.json"
SITE_LOCK_FILENAME = ".publish.lock"
TX_JOURNAL_FILENAME = ".tx-journal.json"
ZERO_REPORT_RECOMPUTE_LABEL = cvb.ZERO_REPORT_RECOMPUTE_LABEL
MISSING_BENCH_GATE_LABEL = "H00300 基准缺失或无效，门禁拦截并保留上一版已发布快照"
UNIFIED_GATE_ENTRYPOINT = "tools.check_validation_bundle.verify_bundle_for_publish"

_PROTECTED_DIRS = (
    ROOT / "dist",
    ROOT / "deploy",
    ROOT / "etf_monitor",
    ROOT / "tools",
    ROOT / "tests",
    ROOT / "ai-plan",
    ROOT / "ai-docs",
    ROOT / "data" / "personal",
    ROOT / "data" / "paper-forward-backups",
    ROOT / "data" / "paper_forward.sqlite",
    ROOT / "data" / "history.sqlite",
    ROOT / "data" / "research.sqlite",
)


class SiteLockBusyError(WriterLockBusyError):
    """Raised when another writer holds the site publish/rollback lock."""


def _is_within(child: Path, parent: Path) -> bool:
    c = child.resolve()
    p = parent.resolve()
    return c == p or p in c.parents


def _assert_safe_dir(path: Path, *, label: str, snapshot_dir: Path | None = None) -> Path:
    resolved = path.resolve()
    for prot in _PROTECTED_DIRS:
        if _is_within(resolved, prot):
            raise ValueError(f"{label} 落在受保护路径内，拒绝写入: {resolved}")
    if snapshot_dir is not None and _is_within(resolved, snapshot_dir):
        raise ValueError(f"{label} 不允许落在输入快照目录内: {resolved}")
    return resolved


def _assert_safe_snapshot_dir(snapshot_dir: Path) -> Path:
    resolved = snapshot_dir.resolve()
    if _is_within(resolved, ROOT / "data" / "personal"):
        raise ValueError("禁止读取 data/personal 目录")
    return resolved


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _has_symlink_under(root_dir: Path) -> list[str]:
    if not root_dir.exists():
        return []
    bad: list[str] = []
    if root_dir.is_symlink():
        return [root_dir.name]
    for p in sorted(root_dir.rglob("*")):
        if p.is_symlink():
            bad.append(p.relative_to(root_dir).as_posix())
    return bad


def _directory_file_digests(root_dir: Path, *, exclude_names: Sequence[str] = ()) -> dict[str, str]:
    if not root_dir.is_dir():
        return {}
    excluded = set(exclude_names)
    out: dict[str, str] = {}
    for p in sorted(root_dir.rglob("*")):
        if p.is_symlink() or not p.is_file():
            continue
        rel = p.relative_to(root_dir).as_posix()
        if rel in excluded or p.name in excluded:
            continue
        out[rel] = _file_sha256(p)
    return out


def _read_json_obj(path: Path) -> tuple[dict[str, Any] | None, str]:
    return cvb._read_json_obj(path)


def _strip_volatile_timestamp(obj: Any) -> Any:
    if isinstance(obj, Mapping):
        return {
            str(k): _strip_volatile_timestamp(v)
            for k, v in obj.items()
            if k not in ("generated_at", "updated_at")
        }
    if isinstance(obj, list):
        return [_strip_volatile_timestamp(v) for v in obj]
    return obj


@contextmanager
def _site_write_lock(site_resolved: Path, *, already_locked: bool = False) -> Iterator[None]:
    if already_locked:
        yield
        return
    lock = SingleWriterLock(site_resolved / SITE_LOCK_FILENAME)
    try:
        lock.acquire()
    except WriterLockBusyError as exc:
        raise SiteLockBusyError("站点发布锁正被其他进程占用，拒绝并发切换或回退") from exc
    try:
        yield
    finally:
        lock.release()


def _next_release_id(site_dir: Path, *, as_of_day: str, common_days: int, slot: str) -> str:
    releases_root = site_dir / "releases"
    day_compact = as_of_day.replace("-", "") or "unknown"
    prefix = f"rel-{slot}-{day_compact}-d{common_days:03d}"
    seq = 1
    while (releases_root / f"{prefix}-{seq:02d}").exists():
        seq += 1
    return f"{prefix}-{seq:02d}"


def _read_existing_site_slot(site_resolved: Path) -> tuple[str | None, str]:
    """Return bound slot from release-state.json / current/manifest.json (or None if unbound)."""
    state_slot: str | None = None
    manifest_slot: str | None = None
    state_path = site_resolved / RELEASE_STATE_FILENAME
    if state_path.is_file():
        state_doc, state_err = _read_json_obj(state_path)
        if state_doc is None:
            return None, f"站点状态文件损坏: {state_err}"
        raw_slot = str(state_doc.get("slot") or "").strip()
        if raw_slot:
            state_slot = raw_slot
    cur_manifest_path = site_resolved / "current" / MANIFEST_FILENAME
    if cur_manifest_path.is_file():
        m_doc, m_err = _read_json_obj(cur_manifest_path)
        if m_doc is None:
            return state_slot, f"站点当前清单损坏: {m_err}"
        raw_m_slot = str(m_doc.get("slot") or "").strip()
        if raw_m_slot:
            manifest_slot = raw_m_slot
    if state_slot and manifest_slot and state_slot != manifest_slot:
        return state_slot, f"站点状态槽位({state_slot})与 current 清单槽位({manifest_slot})不一致"
    bound = state_slot or manifest_slot
    if bound is not None and bound not in VALID_SLOTS:
        return bound, f"站点已绑定非法槽位: {bound}"
    return bound, ""


def _inspect_snapshot_inputs(snapshot_dir: Path) -> tuple[dict[str, dict[str, Any]], list[dict[str, str]]]:
    snap_resolved = _assert_safe_snapshot_dir(snapshot_dir)
    issues: list[dict[str, str]] = []
    inputs_meta: dict[str, dict[str, Any]] = {}

    if not snap_resolved.is_dir():
        issues.append(
            {
                "code": "snapshot_dir_missing",
                "stage": "input",
                "message": f"输入快照目录不存在: {snap_resolved}",
            }
        )
        return inputs_meta, issues

    for fname in SNAPSHOT_FILES:
        fpath = snap_resolved / fname
        ok_loc, loc_err = cvb._check_file_in_snapshot_dir(fpath, snap_resolved)
        exists = fpath.is_file() and ok_loc
        sha_before = _file_sha256(fpath) if exists else ""
        inputs_meta[fname] = {
            "path": str(fpath),
            "exists": exists,
            "sha256_before": sha_before,
            "sha256_after": sha_before,
            "unchanged": True,
        }
        if not ok_loc:
            issues.append({"code": "unsafe_input_path", "stage": "input", "message": loc_err})
        elif not exists:
            code = "benchmark_missing" if fname == BENCHMARK_FILENAME else "missing_input_file"
            issues.append({"code": code, "stage": "input", "message": f"缺少必要输入文件: {fname}"})

    ledger_path = snap_resolved / LEDGER_FILENAME
    if inputs_meta.get(LEDGER_FILENAME, {}).get("exists"):
        ok_sq, sq_err = cvb._check_standalone_sqlite(ledger_path)
        if not ok_sq:
            issues.append({"code": "non_standalone_sqlite", "stage": "input", "message": sq_err})

    sidecars = {f"{LEDGER_FILENAME}-wal", f"{LEDGER_FILENAME}-journal", f"{LEDGER_FILENAME}-shm"}
    for entry in sorted(snap_resolved.iterdir(), key=lambda p: p.name):
        name = entry.name
        if name in sidecars:
            continue
        if name in ALLOWED_SNAPSHOT_FILENAMES:
            if entry.is_symlink() or not entry.is_file():
                issues.append(
                    {
                        "code": "unsafe_input_path",
                        "stage": "input",
                        "message": f"输入快照项不是普通文件或包含符号链接: {name}",
                    }
                )
            continue
        issues.append(
            {
                "code": "extra_snapshot_files",
                "stage": "input",
                "message": f"快照目录包含未授权额外文件或目录: {name}",
            }
        )

    return inputs_meta, issues


def stage_candidate(
    snapshot_dir: Path,
    stage_dir: Path,
    *,
    as_of_day: str | None = None,
    candidate_name: str | None = None,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """Read snapshot strictly read-only and build candidate progress + reports in an isolated dir."""
    snap_resolved = _assert_safe_snapshot_dir(snapshot_dir)
    stage_resolved = _assert_safe_dir(stage_dir, label="stage_dir", snapshot_dir=snap_resolved)
    now_iso = generated_at or ensure_shanghai().isoformat(timespec="seconds")

    inputs_meta, input_issues = _inspect_snapshot_inputs(snap_resolved)
    candidates_root = stage_resolved / "candidates"
    candidates_root.mkdir(parents=True, exist_ok=True)

    if candidate_name:
        cand_dir = candidates_root / candidate_name
    else:
        seq = 1
        while (candidates_root / f"cand-{seq:03d}").exists():
            seq += 1
        cand_dir = candidates_root / f"cand-{seq:03d}"
    if cand_dir.exists():
        shutil.rmtree(cand_dir)
    cand_dir.mkdir(parents=True, exist_ok=True)

    ledger_path = snap_resolved / LEDGER_FILENAME
    site_path = snap_resolved / SITE_JSON_FILENAME
    bench_path = snap_resolved / BENCHMARK_FILENAME

    site_json: dict[str, Any] | None = None
    bench_json: dict[str, Any] | None = None
    if inputs_meta.get(SITE_JSON_FILENAME, {}).get("exists"):
        site_json, site_err = _read_json_obj(site_path)
        if site_err:
            input_issues.append({"code": "invalid_site_json", "stage": "input", "message": site_err})
    if inputs_meta.get(BENCHMARK_FILENAME, {}).get("exists"):
        bench_json, bench_err = _read_json_obj(bench_path)
        if bench_err:
            input_issues.append({"code": "invalid_benchmark_json", "stage": "input", "message": bench_err})

    if not inputs_meta.get(LEDGER_FILENAME, {}).get("exists") or any(
        it["code"] == "non_standalone_sqlite" for it in input_issues
    ):
        return {
            "ok": False,
            "candidate_dir": str(cand_dir),
            "inputs": inputs_meta,
            "issues": input_issues,
            "detected_mode": "unknown",
            "as_of_day": as_of_day or "",
            "sv_result": None,
        }

    try:
        with closing(vf.open_readonly_sqlite(ledger_path)) as db:
            db.execute("BEGIN")
            mode_info = cvb._detect_mode_markers(db, site_json, bench_json)
            eff_mode = str(mode_info["detected_mode"])
            batch_row = sv._load_batch_row(db, TARGET_BATCH_ID)
            if batch_row is None:
                input_issues.append(
                    {
                        "code": "batch_missing",
                        "stage": "ledger_audit",
                        "message": f"台账缺少目标批次 {TARGET_BATCH_ID}",
                    }
                )
                return {
                    "ok": False,
                    "candidate_dir": str(cand_dir),
                    "inputs": inputs_meta,
                    "issues": input_issues,
                    "mode_markers": mode_info,
                    "detected_mode": eff_mode,
                    "as_of_day": as_of_day or "",
                    "sv_result": None,
                }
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
                eff_as_of = str(row_max[0] or sv.TARGET_BASELINE_DAY)

        sv_result = sv.run_validation(
            ledger_path,
            cand_dir,
            batch_id=TARGET_BATCH_ID,
            benchmark_cache=bench_path if inputs_meta.get(BENCHMARK_FILENAME, {}).get("exists") else None,
            as_of_day=eff_as_of,
            mode=eff_mode,
            generated_at=now_iso,
        )
    except (OSError, ValueError, sqlite3.Error) as exc:
        input_issues.append(
            {
                "code": "stage_failed",
                "stage": "stage",
                "message": f"只读候选构建失败: {sanitize_public_text(str(exc))}",
            }
        )
        return {
            "ok": False,
            "candidate_dir": str(cand_dir),
            "inputs": inputs_meta,
            "issues": input_issues,
            "detected_mode": "unknown",
            "as_of_day": as_of_day or "",
            "sv_result": None,
        }

    return {
        "ok": True,
        "candidate_dir": str(cand_dir),
        "inputs": inputs_meta,
        "issues": input_issues,
        "mode_markers": mode_info,
        "detected_mode": eff_mode,
        "as_of_day": eff_as_of,
        "sv_result": sv_result,
    }


def _verify_candidate_against_verified_dir(
    cand_resolved: Path,
    verified_val_dir: Path,
    *,
    slot: str,
    expected_mode: str,
    expected_as_of: str,
    expected_last_trusted: str,
    expected_common_days: int,
    expected_ledger_sha: str,
    expected_bench_sha: str,
) -> list[dict[str, str]]:
    """Verify staged candidate matches A's verified validation output with zero extra/tampered files."""
    issues: list[dict[str, str]] = []

    if not cand_resolved.is_dir():
        return [
            {
                "code": "candidate_dir_missing",
                "stage": "candidate",
                "message": "候选目录不存在",
            }
        ]

    bad_links = _has_symlink_under(cand_resolved)
    for rel in bad_links:
        issues.append(
            {
                "code": "unsafe_candidate_path",
                "stage": "candidate",
                "message": f"候选目录禁止包含符号链接: {rel}",
            }
        )

    # Always run tamper verification on candidate reports first
    issues.extend(cvb._check_existing_reports_tamper(cand_resolved))

    cand_files = _directory_file_digests(cand_resolved)
    if verified_val_dir.is_dir() and (verified_val_dir / "progress.json").is_file():
        verified_files = _directory_file_digests(verified_val_dir)
        extra_files = sorted(set(cand_files.keys()) - set(verified_files.keys()))
        missing_files = sorted(set(verified_files.keys()) - set(cand_files.keys()))
        for rel in extra_files:
            issues.append(
                {
                    "code": "extra_candidate_file",
                    "stage": "candidate",
                    "message": f"候选目录包含未授权额外文件: {rel}",
                }
            )
        for rel in missing_files:
            issues.append(
                {
                    "code": "missing_candidate_file",
                    "stage": "candidate",
                    "message": f"候选目录缺少联验产物文件: {rel}",
                }
            )
    else:
        verified_files = {}

    prog_path = cand_resolved / "progress.json"
    idx_path = cand_resolved / "reports" / "index.json"
    cand_prog, prog_err = _read_json_obj(prog_path) if prog_path.is_file() else (None, "候选目录缺少 progress.json")
    if prog_err:
        issues.append({"code": "missing_or_corrupt_progress", "stage": "candidate", "message": prog_err})
    cand_idx, idx_err = _read_json_obj(idx_path) if idx_path.is_file() else (None, "候选目录缺少 reports/index.json")
    if idx_err:
        issues.append({"code": "missing_or_corrupt_index", "stage": "candidate", "message": idx_err})

    if isinstance(cand_prog, Mapping):
        cand_mode = str(cand_prog.get("mode") or "")
        if slot == "production" and cand_mode != "readonly_local":
            issues.append(
                {
                    "code": "simulated_in_production_slot",
                    "stage": "slot_guard",
                    "message": f"候选 progress.json mode={cand_mode or '<empty>'} 不允许写入 production 槽位",
                }
            )
        if expected_mode in ("readonly_local", "simulated") and cand_mode != expected_mode:
            issues.append(
                {
                    "code": "candidate_mode_mismatch",
                    "stage": "consistency",
                    "message": f"候选 progress.json mode={cand_mode} 与联验模式 {expected_mode} 不一致",
                }
            )
        if cand_prog.get("batch_id") != TARGET_BATCH_ID:
            issues.append(
                {
                    "code": "progress_batch_mismatch",
                    "stage": "consistency",
                    "message": f"候选 progress.json batch_id={cand_prog.get('batch_id')} != {TARGET_BATCH_ID}",
                }
            )
        if expected_as_of and cand_prog.get("as_of_day") != expected_as_of:
            issues.append(
                {
                    "code": "progress_cutoff_mismatch",
                    "stage": "consistency",
                    "message": f"候选 progress.json as_of_day={cand_prog.get('as_of_day')} != {expected_as_of}",
                }
            )
        if expected_last_trusted and cand_prog.get("last_trusted_day") != expected_last_trusted:
            issues.append(
                {
                    "code": "progress_cutoff_mismatch",
                    "stage": "consistency",
                    "message": f"候选 progress.json last_trusted_day={cand_prog.get('last_trusted_day')} != {expected_last_trusted}",
                }
            )
        if cand_prog.get("verified_common_days") != expected_common_days:
            issues.append(
                {
                    "code": "progress_days_mismatch",
                    "stage": "consistency",
                    "message": (
                        f"候选 progress.json verified_common_days={cand_prog.get('verified_common_days')} "
                        f"!= {expected_common_days}"
                    ),
                }
            )
        if cand_prog.get("blockers"):
            issues.append(
                {
                    "code": "progress_has_blockers",
                    "stage": "consistency",
                    "message": f"候选 progress.json 存在阻断项（{len(cand_prog.get('blockers') or [])} 条）",
                }
            )
        src_files = cand_prog.get("source_files")
        if isinstance(src_files, Mapping):
            if expected_ledger_sha and src_files.get("ledger_sha256") != expected_ledger_sha:
                issues.append(
                    {
                        "code": "ledger_digest_mismatch",
                        "stage": "consistency",
                        "message": "候选 progress.json 的 ledger_sha256 与同次输入台账摘要不一致",
                    }
                )
            if expected_bench_sha and src_files.get("benchmark_sha256") != expected_bench_sha:
                issues.append(
                    {
                        "code": "benchmark_digest_mismatch",
                        "stage": "consistency",
                        "message": "候选 progress.json 的 benchmark_sha256 与同次输入 H00300 摘要不一致",
                    }
                )
        else:
            issues.append(
                {
                    "code": "missing_source_files_meta",
                    "stage": "consistency",
                    "message": "候选 progress.json 缺少 source_files 摘要字段",
                }
            )

        ver_prog_path = verified_val_dir / "progress.json"
        if ver_prog_path.is_file():
            ver_prog, _ = _read_json_obj(ver_prog_path)
            if isinstance(ver_prog, Mapping) and _strip_volatile_timestamp(cand_prog) != _strip_volatile_timestamp(ver_prog):
                issues.append(
                    {
                        "code": "candidate_progress_mismatch",
                        "stage": "candidate",
                        "message": "候选 progress.json 内容与统一联验基准产物不一致",
                    }
                )

    if isinstance(cand_idx, Mapping):
        idx_mode = str(cand_idx.get("mode") or "")
        if slot == "production" and idx_mode != "readonly_local":
            issues.append(
                {
                    "code": "simulated_in_production_slot",
                    "stage": "slot_guard",
                    "message": f"候选 reports/index.json mode={idx_mode or '<empty>'} 不允许写入 production 槽位",
                }
            )
        if expected_mode in ("readonly_local", "simulated") and idx_mode != expected_mode:
            issues.append(
                {
                    "code": "index_mode_mismatch",
                    "stage": "consistency",
                    "message": f"候选 reports/index.json mode={idx_mode} 与联验模式 {expected_mode} 不一致",
                }
            )
        if cand_idx.get("batch_id") != TARGET_BATCH_ID:
            issues.append(
                {
                    "code": "index_batch_mismatch",
                    "stage": "consistency",
                    "message": f"候选 reports/index.json batch_id={cand_idx.get('batch_id')} != {TARGET_BATCH_ID}",
                }
            )
        ver_idx_path = verified_val_dir / "reports" / "index.json"
        if ver_idx_path.is_file():
            ver_idx, _ = _read_json_obj(ver_idx_path)
            if isinstance(ver_idx, Mapping) and _strip_volatile_timestamp(cand_idx) != _strip_volatile_timestamp(ver_idx):
                issues.append(
                    {
                        "code": "candidate_index_mismatch",
                        "stage": "candidate",
                        "message": "候选 reports/index.json 内容与统一联验基准产物不一致",
                    }
                )

        entries = cand_idx.get("entries") if isinstance(cand_idx.get("entries"), list) else []
        for entry in entries:
            if not isinstance(entry, Mapping):
                continue
            if entry.get("status") == "report_pending":
                issues.append(
                    {
                        "code": "report_pending",
                        "stage": "candidate",
                        "message": f"第 {entry.get('milestone_day')} 日阶段报告处于待补状态（report_pending）",
                    }
                )
                continue
            rel_json = str(entry.get("json_path") or "")
            rel_md = str(entry.get("md_path") or "")
            c_jp = (cand_resolved / rel_json).resolve()
            c_mp = (cand_resolved / rel_md).resolve()
            if not (c_jp.is_file() and c_mp.is_file()):
                issues.append(
                    {
                        "code": "report_file_missing",
                        "stage": "candidate",
                        "message": f"候选阶段报告文件缺失: {rel_json} / {rel_md}",
                    }
                )
                continue
            c_doc, c_err = _read_json_obj(c_jp)
            if c_doc is None:
                issues.append({"code": "corrupt_report", "stage": "candidate", "message": c_err})
                continue
            v_jp = (verified_val_dir / rel_json).resolve()
            if v_jp.is_file():
                v_doc, _ = _read_json_obj(v_jp)
                if isinstance(v_doc, Mapping) and (
                    c_doc.get("report_digest") != v_doc.get("report_digest")
                    or _strip_volatile_timestamp(c_doc) != _strip_volatile_timestamp(v_doc)
                ):
                    issues.append(
                        {
                            "code": "candidate_report_mismatch",
                            "stage": "candidate",
                            "message": f"候选阶段报告 {rel_json} 与统一联验基准产物不一致",
                        }
                    )
            if not sv._markdown_matches(c_mp, c_doc):
                issues.append(
                    {
                        "code": "candidate_report_mismatch",
                        "stage": "candidate",
                        "message": f"候选阶段报告 {rel_md} 与 JSON 内容不一致",
                    }
                )

    return issues


def verify_candidate_gates(
    snapshot_dir: Path,
    candidate_dir: Path,
    *,
    slot: str = "staging",
    as_of_day: str | None = None,
    input_digests_before: Mapping[str, Mapping[str, Any]] | None = None,
    now: datetime | None = None,
    gate_out_dir: Path | None = None,
    site_dir: Path | None = None,
    require_receipt: bool = False,
) -> dict[str, Any]:
    """Run unified publish gates via `check_validation_bundle.verify_bundle_for_publish`."""
    if slot not in VALID_SLOTS:
        raise ValueError(f"不支持的发布槽位: {slot}（仅允许 {VALID_SLOTS}）")
    snap_resolved = _assert_safe_snapshot_dir(snapshot_dir)
    cand_resolved = candidate_dir.resolve()
    now_dt = ensure_shanghai(now)

    inputs_meta, pre_issues = _inspect_snapshot_inputs(snap_resolved)
    issues: list[dict[str, str]] = list(pre_issues)

    # Site-to-slot binding check: refuse mixing slots in the same site_dir
    if site_dir is not None:
        site_resolved = _assert_safe_dir(site_dir, label="site_dir", snapshot_dir=snap_resolved)
        bound_slot, slot_err = _read_existing_site_slot(site_resolved)
        if slot_err:
            issues.append({"code": "site_state_corrupt", "stage": "slot_guard", "message": slot_err})
        elif bound_slot is not None and bound_slot != slot:
            issues.append(
                {
                    "code": "site_slot_mismatch",
                    "stage": "slot_guard",
                    "message": (
                        f"站点目录已绑定槽位 {bound_slot}，禁止混用为 {slot} 槽位，"
                        "请使用隔离的站点目录"
                    ),
                }
            )

    if input_digests_before is not None:
        for fname, prev_info in input_digests_before.items():
            if fname in inputs_meta and prev_info.get("exists"):
                before_sha = str(prev_info.get("sha256_before") or "")
                after_sha = str(inputs_meta[fname].get("sha256_before") or "")
                inputs_meta[fname]["sha256_before"] = before_sha
                inputs_meta[fname]["sha256_after"] = after_sha
                inputs_meta[fname]["unchanged"] = before_sha == after_sha
                if before_sha != after_sha:
                    issues.append(
                        {
                            "code": "input_mutated",
                            "stage": "readonly_guard",
                            "message": f"输入文件在只读构建期间发生摘要变化: {fname}",
                        }
                    )

    tmp_ctx: tempfile.TemporaryDirectory[str] | None = None
    if gate_out_dir is not None:
        a_out_dir = _assert_safe_dir(gate_out_dir, label="gate_out_dir", snapshot_dir=snap_resolved)
    else:
        tmp_ctx = tempfile.TemporaryDirectory(prefix="vpp-gate-")
        a_out_dir = Path(tmp_ctx.name) / "bundle-check"

    try:
        # Derived `validation/` artifacts from a previous run must never leak into this one
        # (reused output dirs otherwise carry stale updated_at / entries and block cross-day publishes).
        stale_val = a_out_dir / "validation"
        if stale_val.is_symlink():
            stale_val.unlink()
        elif stale_val.exists():
            shutil.rmtree(stale_val)
        a_report = cvb.verify_bundle_for_publish(
            snap_resolved,
            a_out_dir,
            slot=slot,
            as_of_day=as_of_day,
            now=now_dt,
            require_receipt=require_receipt,
        )

        binding = dict(a_report.get("publish_binding") or {})
        a_summary = a_report.get("summary") if isinstance(a_report.get("summary"), Mapping) else {}
        a_inputs = a_report.get("inputs") if isinstance(a_report.get("inputs"), Mapping) else {}
        a_mode = str(binding.get("mode") or a_report.get("mode") or "unknown")
        a_batch_id = str(binding.get("batch_id") or a_summary.get("batch_id") or "")
        a_as_of = str(binding.get("as_of_day") or a_summary.get("as_of_day") or as_of_day or "")
        a_trusted = str(binding.get("last_trusted_day") or a_summary.get("last_trusted_day") or "")
        a_common_days = int(binding.get("verified_common_days") if binding.get("verified_common_days") is not None else (a_summary.get("verified_common_days") or 0))
        a_bench_ok = bool(binding.get("benchmark_available") if "benchmark_available" in binding else a_summary.get("benchmark_available"))
        expected_settled_day = str(
            binding.get("expected_settled_day")
            or ((a_report.get("snapshot_freshness") or {}).get("deadline_check") or {}).get("expected_settled_day")
            or ""
        )
        a_recompute = dict(a_report.get("recompute") or {
            "status": "not_run",
            "label": "联验未执行独立复算",
            "return_recompute_passed": False,
            "nodes": [],
            "comparisons": 0,
            "matched": False,
            "issues": [],
        })

        # Inherit every issue from A's unified gate report directly
        for item in a_report.get("issues") or []:
            if isinstance(item, Mapping):
                issues.append(
                    {
                        "code": str(item.get("code", "bundle_check_issue")),
                        "stage": str(item.get("stage", "bundle_check")),
                        "message": str(item.get("message", "")),
                    }
                )
            else:
                issues.append({"code": "bundle_check_issue", "stage": "bundle_check", "message": str(item)})

        if not a_report.get("ok") or binding.get("ok") is False:
            if not any(i.get("stage") != "slot_guard" for i in issues):
                issues.append(
                    {
                        "code": "bundle_check_failed",
                        "stage": "bundle_check",
                        "message": str(a_report.get("status_label") or "统一联验门禁未通过"),
                    }
                )

        # Enforce hard slot/mode and batch/freshness binding invariants
        if a_batch_id != TARGET_BATCH_ID:
            issues.append(
                {
                    "code": "batch_mismatch",
                    "stage": "binding",
                    "message": f"统一联验批次不符: actual={a_batch_id} != {TARGET_BATCH_ID}",
                }
            )
        if slot == "production":
            if a_mode != "readonly_local":
                issues.append(
                    {
                        "code": "simulated_in_production_slot",
                        "stage": "slot_guard",
                        "message": "硬性拒绝：非只读真实模式（或模拟标记）严禁写入 production 线上槽位",
                    }
                )
            if binding and binding.get("freshness_enforced") is not True:
                issues.append(
                    {
                        "code": "freshness_not_enforced",
                        "stage": "binding",
                        "message": "production 槽位必须强制执行防过期与时间链检查",
                    }
                )
        if not a_bench_ok:
            issues.append(
                {
                    "code": "benchmark_missing",
                    "stage": "benchmark",
                    "message": MISSING_BENCH_GATE_LABEL,
                }
            )

        # Bind input SHA-256 digests across pre-stage, A verification, and post-check disk state
        bound_input_sha: dict[str, str] = {}
        binding_sha_map = binding.get("input_sha256") if isinstance(binding.get("input_sha256"), Mapping) else {}
        for fname in SNAPSHOT_FILES:
            fpath = snap_resolved / fname
            info = inputs_meta.get(fname, {"path": str(fpath), "exists": False, "sha256_before": "", "sha256_after": "", "unchanged": False})
            a_info = a_inputs.get(fname) if isinstance(a_inputs.get(fname), Mapping) else {}
            if info.get("exists") and fpath.is_file():
                sha_now = _file_sha256(fpath)
                sha_before = str(info.get("sha256_before") or "")
                a_before = str(a_info.get("sha256_before") or binding_sha_map.get(fname) or "")
                a_after = str(a_info.get("sha256_after") or "")
                info["sha256_after"] = sha_now
                unchanged = (sha_before == sha_now) and (not a_before or a_before == sha_before) and (not a_after or a_after == sha_before)
                info["unchanged"] = unchanged
                bound_input_sha[fname] = sha_before
                if not unchanged:
                    issues.append(
                        {
                            "code": "input_mutated",
                            "stage": "readonly_guard",
                            "message": f"输入文件在联验前后摘要不一致: {fname}",
                        }
                    )
            else:
                bound_input_sha[fname] = ""
            inputs_meta[fname] = info

        if binding and binding.get("inputs_unchanged") is False:
            issues.append(
                {
                    "code": "input_mutated",
                    "stage": "readonly_guard",
                    "message": "统一联验报告输入文件存在变动",
                }
            )

        # Verify staged candidate directory matches A's verified validation output
        val_dir_str = str(binding.get("validation_dir") or a_report.get("validation_dir") or "")
        verified_val_dir = Path(val_dir_str) if val_dir_str else (a_out_dir / "validation")
        cand_issues = _verify_candidate_against_verified_dir(
            cand_resolved,
            verified_val_dir,
            slot=slot,
            expected_mode=a_mode,
            expected_as_of=a_as_of,
            expected_last_trusted=a_trusted,
            expected_common_days=a_common_days,
            expected_ledger_sha=bound_input_sha.get(LEDGER_FILENAME, ""),
            expected_bench_sha=bound_input_sha.get(BENCHMARK_FILENAME, ""),
        )
        issues.extend(cand_issues)

        return _build_gate_report(
            slot=slot,
            mode=a_mode,
            as_of_day=a_as_of,
            last_trusted_day=a_trusted,
            verified_common_days=a_common_days,
            benchmark_available=a_bench_ok,
            inputs=inputs_meta,
            recompute=a_recompute,
            issues=issues,
            expected_settled_day=expected_settled_day,
            bundle_check_ok=bool(a_report.get("ok")),
            bundle_check_status=str(a_report.get("status") or ""),
            input_sha256=bound_input_sha,
            publish_binding=binding,
        )
    finally:
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def _build_gate_report(
    *,
    slot: str,
    mode: str,
    as_of_day: str,
    last_trusted_day: str,
    verified_common_days: int,
    benchmark_available: bool,
    inputs: Mapping[str, Any],
    recompute: Mapping[str, Any],
    issues: Sequence[Mapping[str, str]],
    expected_settled_day: str = "",
    bundle_check_ok: bool = False,
    bundle_check_status: str = "",
    input_sha256: Mapping[str, str] | None = None,
    publish_binding: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    dedup_issues: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for it in issues:
        key = (str(it.get("code", "")), str(it.get("message", "")))
        if key not in seen:
            seen.add(key)
            dedup_issues.append(
                {
                    "code": key[0],
                    "stage": str(it.get("stage", "gate")),
                    "message": key[1],
                }
            )
    return {
        "passed": len(dedup_issues) == 0,
        "unified_gate_entrypoint": UNIFIED_GATE_ENTRYPOINT,
        "bundle_check_ok": bundle_check_ok,
        "bundle_check_status": bundle_check_status,
        "slot": slot,
        "mode": mode,
        "batch_id": TARGET_BATCH_ID,
        "as_of_day": as_of_day,
        "last_trusted_day": last_trusted_day,
        "expected_settled_day": expected_settled_day,
        "verified_common_days": verified_common_days,
        "benchmark_available": benchmark_available,
        "input_sha256": dict(input_sha256 or {}),
        "publish_binding": dict(publish_binding or {}),
        "recompute": dict(recompute),
        "inputs": dict(inputs),
        "issues": dedup_issues,
        "issue_codes": sorted({i["code"] for i in dedup_issues}),
    }


def _validate_release_dir(
    release_dir: Path,
    *,
    expected_release_id: str | None = None,
    expected_slot: str | None = None,
    expected_batch_id: str = TARGET_BATCH_ID,
) -> tuple[dict[str, Any] | None, dict[str, str], str]:
    """Validate an immutable release directory completely: batch, slot, mode, manifest, full file set."""
    if not release_dir.is_dir() or release_dir.is_symlink():
        return None, {}, f"目标版本目录缺失或为符号链接: {release_dir.name}"
    if _has_symlink_under(release_dir):
        return None, {}, f"目标版本目录内含非法符号链接: {release_dir.name}"

    manifest_path = release_dir / MANIFEST_FILENAME
    if not manifest_path.is_file() or manifest_path.is_symlink():
        return None, {}, f"目标版本缺少清单 manifest.json: {release_dir.name}"
    manifest, m_err = _read_json_obj(manifest_path)
    if manifest is None:
        return None, {}, m_err

    if manifest.get("schema_version") != SCHEMA_VERSION:
        return None, {}, f"目标版本清单 schema_version 不匹配: {manifest.get('schema_version')}"
    rel_id = str(manifest.get("release_id") or "")
    if not rel_id or (expected_release_id is not None and rel_id != expected_release_id):
        return None, {}, f"目标版本清单 release_id={rel_id} 与预期 {expected_release_id} 不一致"
    if manifest.get("batch_id") != expected_batch_id:
        return None, {}, f"目标版本批次不匹配: {manifest.get('batch_id')} != {expected_batch_id}"

    m_slot = str(manifest.get("slot") or "")
    if m_slot not in VALID_SLOTS:
        return None, {}, f"目标版本清单槽位非法: {m_slot}"
    if expected_slot is not None and m_slot != expected_slot:
        return None, {}, f"目标版本槽位 {m_slot} 与站点槽位 {expected_slot} 不一致，拒绝跨槽位切换或回退"

    m_mode = str(manifest.get("mode") or "")
    if m_mode not in ("readonly_local", "simulated"):
        return None, {}, f"目标版本来源模式非法: {m_mode}"
    if m_slot == "production" and m_mode != "readonly_local":
        return None, {}, f"production 槽位禁止切入或回退到非真实模式版本: mode={m_mode}"

    expected_files = manifest.get("files")
    if not isinstance(expected_files, Mapping) or not expected_files:
        return None, {}, f"目标版本清单缺少有效 files 摘要表: {rel_id}"
    expected_digests = {str(k): str(v) for k, v in expected_files.items()}
    actual_digests = _directory_file_digests(release_dir, exclude_names=(MANIFEST_FILENAME,))
    if actual_digests != expected_digests:
        return None, {}, f"目标不可变版本 {rel_id} 文件全集或摘要校验失败"

    if "progress.json" not in expected_digests or "reports/index.json" not in expected_digests:
        return None, {}, f"目标版本 {rel_id} 缺少 progress.json 或 reports/index.json"

    prog_doc, p_err = _read_json_obj(release_dir / "progress.json")
    if prog_doc is None:
        return None, {}, f"目标版本 progress.json 损坏: {p_err}"
    idx_doc, i_err = _read_json_obj(release_dir / "reports" / "index.json")
    if idx_doc is None:
        return None, {}, f"目标版本 reports/index.json 损坏: {i_err}"

    if prog_doc.get("batch_id") != expected_batch_id or idx_doc.get("batch_id") != expected_batch_id:
        return None, {}, f"目标版本 {rel_id} 内 progress/index 批次与 {expected_batch_id} 不一致"
    if str(prog_doc.get("mode") or "") != m_mode or str(idx_doc.get("mode") or "") != m_mode:
        return None, {}, f"目标版本 {rel_id} 内 progress/index 模式与清单 mode={m_mode} 不一致"
    if m_slot == "production" and (
        str(prog_doc.get("mode") or "") != "readonly_local"
        or str(idx_doc.get("mode") or "") != "readonly_local"
    ):
        return None, {}, f"production 槽位目标版本 {rel_id} 含模拟模式标记，拒绝使用"
    if str(prog_doc.get("as_of_day") or "") != str(manifest.get("as_of_day") or ""):
        return None, {}, f"目标版本 {rel_id} progress.json as_of_day 与清单不一致"
    if str(prog_doc.get("last_trusted_day") or "") != str(manifest.get("last_trusted_day") or ""):
        return None, {}, f"目标版本 {rel_id} progress.json last_trusted_day 与清单不一致"
    if prog_doc.get("verified_common_days") != manifest.get("verified_common_days"):
        return None, {}, f"目标版本 {rel_id} progress.json verified_common_days 与清单不一致"

    # Verify exact expected file set derived from reports/index.json (no stray extra files!)
    allowed_rel_files = {"progress.json", "reports/index.json"}
    entries = idx_doc.get("entries") if isinstance(idx_doc.get("entries"), list) else []
    for entry in entries:
        if not isinstance(entry, Mapping):
            return None, {}, f"目标版本 {rel_id} reports/index.json 条目格式无效"
        if entry.get("status") == "report_pending":
            return None, {}, f"目标版本 {rel_id} 含未完成报告 report_pending"
        jp = str(entry.get("json_path") or "").strip()
        mp = str(entry.get("md_path") or "").strip()
        if not jp or not mp:
            return None, {}, f"目标版本 {rel_id} 报告索引路径缺失"
        allowed_rel_files.add(jp)
        allowed_rel_files.add(mp)
    if set(expected_digests.keys()) != allowed_rel_files:
        return None, {}, f"目标版本 {rel_id} 文件集合与索引清单不匹配（存在缺失或额外文件）"

    tamper = cvb._check_existing_reports_tamper(release_dir)
    if tamper:
        return None, {}, f"目标版本 {rel_id} 报告完整性校验失败: {tamper[0]['message']}"

    return manifest, actual_digests, ""


def _prepare_current_next(site_resolved: Path, source_release_dir: Path, tag: str) -> Path:
    """Copy immutable release into `.current-next-<tag>` and verify byte-for-byte identity."""
    next_tmp = site_resolved / f".current-next-{tag}"
    if next_tmp.exists():
        shutil.rmtree(next_tmp)
    shutil.copytree(source_release_dir, next_tmp)
    src_digests = _directory_file_digests(source_release_dir)
    dst_digests = _directory_file_digests(next_tmp)
    if src_digests != dst_digests:
        shutil.rmtree(next_tmp, ignore_errors=True)
        raise RuntimeError("待切换临时目录与不可变版本目录摘要不一致，已中止切换")
    return next_tmp


def _swap_current_directory(site_resolved: Path, source_release_dir: Path, tag: str) -> None:
    """Two-phase atomic directory swap of `site_dir/current` with rollback on failure."""
    next_tmp = _prepare_current_next(site_resolved, source_release_dir, tag)
    _swap_prepared_current(site_resolved, next_tmp, tag, keep_prev=False)


def _swap_prepared_current(
    site_resolved: Path,
    next_tmp: Path,
    tag: str,
    *,
    keep_prev: bool = False,
) -> Path | None:
    """Atomically swap `site_dir/current` with already-verified `next_tmp`."""
    current_dir = site_resolved / "current"
    prev_tmp = site_resolved / f".current-prev-{tag}"
    if prev_tmp.exists():
        shutil.rmtree(prev_tmp)

    had_current = current_dir.exists()
    try:
        if had_current:
            os.replace(current_dir, prev_tmp)
        os.replace(next_tmp, current_dir)
    except Exception:
        if had_current and not current_dir.exists() and prev_tmp.exists():
            try:
                os.replace(prev_tmp, current_dir)
            except OSError:
                pass
        if next_tmp.exists():
            shutil.rmtree(next_tmp, ignore_errors=True)
        raise

    if not keep_prev and prev_tmp.exists():
        shutil.rmtree(prev_tmp, ignore_errors=True)
        return None
    return prev_tmp if had_current and prev_tmp.exists() else None


def _cleanup_site_temp_artifacts(site_resolved: Path) -> bool:
    """Remove leftover `.current-next-*`, `.current-prev-*`, `.tx-journal.json`, and `releases/.*.tmp`."""
    cleaned = False
    for pattern in (".current-next-*", ".current-prev-*"):
        for leftover in site_resolved.glob(pattern):
            if leftover.is_dir():
                shutil.rmtree(leftover, ignore_errors=True)
            else:
                try:
                    leftover.unlink()
                except OSError:
                    pass
            cleaned = True
    releases_root = site_resolved / "releases"
    if releases_root.is_dir():
        for rel_tmp in releases_root.glob(".*.tmp"):
            if rel_tmp.is_dir():
                shutil.rmtree(rel_tmp, ignore_errors=True)
            else:
                try:
                    rel_tmp.unlink()
                except OSError:
                    pass
            cleaned = True
    journal = site_resolved / TX_JOURNAL_FILENAME
    if journal.exists():
        try:
            journal.unlink()
        except OSError:
            pass
        cleaned = True
    return cleaned


def _commit_state_and_swap(
    site_resolved: Path,
    *,
    next_tmp: Path,
    tag: str,
    state_path: Path,
    old_state: Mapping[str, Any] | None,
    new_state: Mapping[str, Any],
    expected_files: Mapping[str, str],
    tx_meta: Mapping[str, Any],
) -> None:
    """Commit `release-state.json` and swap `current/` atomically with full rollback on error.

    Order guarantees:
    1. `next_tmp` is already copied & verified byte-identical to the immutable release.
    2. Write `.tx-journal.json` intent record.
    3. Commit `release-state.json` BEFORE mutating `current/`: if state commit fails (e.g., OSError),
       `current/` is NEVER touched and readers never observe an uncommitted release.
    4. Swap `current/` atomically; if swap or post-swap verification fails, restore `current/` and
       roll back `release-state.json` to `old_state`.
    5. Remove `.current-prev-*` and `.tx-journal.json` after both state and `current/` match.
    """
    journal_path = site_resolved / TX_JOURNAL_FILENAME
    state_committed = False
    prev_tmp: Path | None = None
    expected_prev_tmp = site_resolved / f".current-prev-{tag}"
    try:
        atomic_write_json(journal_path, dict(tx_meta))
        atomic_write_json(state_path, dict(new_state))
        state_committed = True

        prev_tmp = _swap_prepared_current(site_resolved, next_tmp, tag, keep_prev=True)

        current_dir = site_resolved / "current"
        cur_manifest, cur_m_err = _read_json_obj(current_dir / MANIFEST_FILENAME)
        if cur_manifest is None:
            raise RuntimeError(f"切换后 current/manifest.json 不可读: {cur_m_err}")
        if cur_manifest.get("release_id") != new_state["current_release_id"]:
            raise RuntimeError("切换后 current/manifest.json release_id 与状态文件不一致")
        current_digests = _directory_file_digests(current_dir, exclude_names=(MANIFEST_FILENAME,))
        if current_digests != dict(expected_files):
            raise RuntimeError("切换后 current 目录文件摘要与发布清单不一致")
    except Exception:
        rollback_ok = True
        if state_committed:
            # Restore current/ from prev_tmp if we had swapped or half-swapped
            current_dir = site_resolved / "current"
            active_prev = prev_tmp if (prev_tmp is not None and prev_tmp.exists()) else (
                expected_prev_tmp if expected_prev_tmp.exists() else None
            )
            if active_prev is not None and active_prev.exists():
                aborted_tmp = site_resolved / f".current-aborted-{tag}"
                if aborted_tmp.exists():
                    shutil.rmtree(aborted_tmp, ignore_errors=True)
                try:
                    if current_dir.exists():
                        os.replace(current_dir, aborted_tmp)
                    os.replace(active_prev, current_dir)
                except OSError:
                    rollback_ok = False
                finally:
                    if aborted_tmp.exists():
                        shutil.rmtree(aborted_tmp, ignore_errors=True)
            elif old_state is None and current_dir.exists():
                shutil.rmtree(current_dir, ignore_errors=True)
            elif old_state is not None and not current_dir.exists():
                rollback_ok = False

            # Roll back release-state.json to old_state
            try:
                if old_state is not None:
                    atomic_write_json(state_path, dict(old_state))
                elif state_path.exists():
                    state_path.unlink()
            except OSError:
                rollback_ok = False

        if next_tmp.exists():
            shutil.rmtree(next_tmp, ignore_errors=True)
        if rollback_ok:
            if expected_prev_tmp.exists():
                shutil.rmtree(expected_prev_tmp, ignore_errors=True)
            if journal_path.exists():
                try:
                    journal_path.unlink()
                except OSError:
                    pass
        raise
    else:
        if prev_tmp is not None and prev_tmp.exists():
            shutil.rmtree(prev_tmp, ignore_errors=True)
        if journal_path.exists():
            try:
                journal_path.unlink()
            except OSError:
                pass


def recover_site_state(site_dir: Path, *, _already_locked: bool = False) -> dict[str, Any]:
    """Detect and deterministically repair interrupted publish/rollback transactions on restart."""
    site_resolved = _assert_safe_dir(site_dir, label="site_dir")
    if not site_resolved.exists():
        return {
            "ok": True,
            "consistent": True,
            "recovered": False,
            "action": "empty_site",
            "current_release_id": "",
            "slot": "",
        }

    with _site_write_lock(site_resolved, already_locked=_already_locked):
        state_path = site_resolved / RELEASE_STATE_FILENAME
        current_dir = site_resolved / "current"
        journal_path = site_resolved / TX_JOURNAL_FILENAME
        journal_doc, _ = _read_json_obj(journal_path) if journal_path.is_file() else (None, "")

        state: dict[str, Any] | None
        state_err = ""
        rebuilt_state = False
        had_uncommitted_current = False
        if not state_path.is_file():
            # State file missing. NEVER delete a verifiable `current/`: first try to re-adopt it
            # (or a preserved `.current-prev-*`) from the immutable release it points to.
            journal_from = str(journal_doc.get("from_release_id") or "") if isinstance(journal_doc, Mapping) else ""
            adopt_id = ""
            if current_dir.exists():
                cur_m, _ = (
                    _read_json_obj(current_dir / MANIFEST_FILENAME)
                    if (current_dir / MANIFEST_FILENAME).is_file() and not current_dir.is_symlink()
                    else (None, "")
                )
                adopt_id = str(cur_m.get("release_id") or "") if isinstance(cur_m, Mapping) else ""
                if not adopt_id or Path(adopt_id).name != adopt_id:
                    adopt_id = ""
                    releases_root = site_resolved / "releases"
                    has_valid_release = releases_root.is_dir() and any(
                        _validate_release_dir(p, expected_release_id=p.name)[0] is not None
                        for p in releases_root.iterdir()
                        if p.is_dir() and not p.name.startswith(".")
                    )
                    if has_valid_release:
                        return {
                            "ok": False,
                            "consistent": False,
                            "recovered": False,
                            "error": "release-state.json 缺失且 current 无法识别所属版本，已保留现状拒绝删除",
                        }
                    # No committed release exists at all: `current/` is an uncommitted initial publish
                    shutil.rmtree(current_dir, ignore_errors=True)
                    had_uncommitted_current = True
            else:
                for prev_dir in sorted(site_resolved.glob(".current-prev-*")):
                    prev_m, _ = (
                        _read_json_obj(prev_dir / MANIFEST_FILENAME)
                        if (prev_dir / MANIFEST_FILENAME).is_file() and not prev_dir.is_symlink()
                        else (None, "")
                    )
                    cand_id = str(prev_m.get("release_id") or "") if isinstance(prev_m, Mapping) else ""
                    if cand_id and Path(cand_id).name == cand_id:
                        adopt_id = cand_id
                        break
            if adopt_id:
                adopt_manifest, _adopt_digests, adopt_err = _validate_release_dir(
                    site_resolved / "releases" / adopt_id, expected_release_id=adopt_id
                )
                if adopt_manifest is None:
                    return {
                        "ok": False,
                        "consistent": False,
                        "recovered": False,
                        "error": f"release-state.json 缺失且无法依据版本 {adopt_id} 重建: {adopt_err}",
                    }
                stamp = str(adopt_manifest.get("published_at") or "")
                state = {
                    "schema_version": SCHEMA_VERSION,
                    "slot": adopt_manifest["slot"],
                    "mode": adopt_manifest["mode"],
                    "batch_id": adopt_manifest["batch_id"],
                    "current_release_id": adopt_id,
                    "previous_release_id": journal_from if journal_from != adopt_id else "",
                    "updated_at": stamp,
                    "history": [
                        {
                            "action": "recover_state",
                            "release_id": adopt_id,
                            "slot": adopt_manifest["slot"],
                            "mode": adopt_manifest["mode"],
                            "batch_id": adopt_manifest["batch_id"],
                            "at": stamp,
                        }
                    ],
                }
                atomic_write_json(state_path, state)
                rebuilt_state = True
            else:
                # Nothing to adopt: interrupted initial publish before any state/current existed
                had_uncommitted = journal_path.exists() or had_uncommitted_current
                cleaned = _cleanup_site_temp_artifacts(site_resolved) or had_uncommitted
                return {
                    "ok": True,
                    "consistent": True,
                    "recovered": cleaned,
                    "action": "cleaned_uncommitted_initial_publish" if cleaned else "empty_site",
                    "current_release_id": "",
                    "slot": "",
                }
        else:
            state, state_err = _read_json_obj(state_path)
        if state is None:
            # If state file is unreadable but journal captured old_state, attempt recovery
            if isinstance(journal_doc, Mapping) and isinstance(journal_doc.get("old_state"), Mapping):
                state = dict(journal_doc["old_state"])
                atomic_write_json(state_path, state)
            else:
                return {
                    "ok": False,
                    "consistent": False,
                    "recovered": False,
                    "error": f"release-state.json 损坏且无法恢复: {state_err}",
                }

        site_slot = str(state.get("slot") or "")
        target_id = str(state.get("current_release_id") or "")
        if site_slot not in VALID_SLOTS or not target_id:
            return {
                "ok": False,
                "consistent": False,
                "recovered": False,
                "error": f"release-state.json 缺少有效 slot 或 current_release_id: slot={site_slot}, id={target_id}",
            }

        target_dir = site_resolved / "releases" / target_id
        manifest, expected_digests, v_err = _validate_release_dir(
            target_dir,
            expected_release_id=target_id,
            expected_slot=site_slot,
            expected_batch_id=TARGET_BATCH_ID,
        )
        if manifest is None:
            # Fallback to journal old_state if committed target release is missing/corrupt
            if isinstance(journal_doc, Mapping) and isinstance(journal_doc.get("old_state"), Mapping):
                old_st = dict(journal_doc["old_state"])
                old_id = str(old_st.get("current_release_id") or "")
                old_slot = str(old_st.get("slot") or site_slot)
                old_dir = site_resolved / "releases" / old_id
                old_manifest, old_digests, old_err = _validate_release_dir(
                    old_dir,
                    expected_release_id=old_id,
                    expected_slot=old_slot,
                    expected_batch_id=TARGET_BATCH_ID,
                )
                if old_manifest is not None:
                    atomic_write_json(state_path, old_st)
                    next_tmp = _prepare_current_next(site_resolved, old_dir, f"rec-{old_id}")
                    _swap_prepared_current(site_resolved, next_tmp, f"rec-{old_id}", keep_prev=False)
                    _cleanup_site_temp_artifacts(site_resolved)
                    return {
                        "ok": True,
                        "consistent": True,
                        "recovered": True,
                        "action": "rolled_back_to_journal_old_state",
                        "current_release_id": old_id,
                        "slot": old_slot,
                    }
                return {
                    "ok": False,
                    "consistent": False,
                    "recovered": False,
                    "error": f"目标版本({v_err})与日志旧版本({old_err})均校验失败",
                }
            return {
                "ok": False,
                "consistent": False,
                "recovered": False,
                "error": f"状态指向的版本 {target_id} 校验失败: {v_err}",
            }

        if str(state.get("mode") or manifest.get("mode")) != manifest.get("mode") or str(
            state.get("batch_id") or manifest.get("batch_id")
        ) != manifest.get("batch_id"):
            return {
                "ok": False,
                "consistent": False,
                "recovered": False,
                "error": f"release-state.json 的 mode/batch 与版本 {target_id} 清单不一致，已保留现状",
            }

        # Check whether current/ already matches releases/<target_id> byte-for-byte
        cur_ok = False
        if current_dir.is_dir() and not current_dir.is_symlink() and not _has_symlink_under(current_dir):
            cur_manifest_path = current_dir / MANIFEST_FILENAME
            if cur_manifest_path.is_file():
                cur_m, _ = _read_json_obj(cur_manifest_path)
                if (
                    isinstance(cur_m, Mapping)
                    and cur_m.get("release_id") == target_id
                    and cur_m.get("slot") == site_slot
                    and cur_m.get("mode") == manifest.get("mode")
                    and _directory_file_digests(current_dir) == _directory_file_digests(target_dir)
                ):
                    cur_ok = True

        if cur_ok:
            cleaned = _cleanup_site_temp_artifacts(site_resolved)
            return {
                "ok": True,
                "consistent": True,
                "recovered": cleaned,
                "action": "rebuilt_state_from_current" if rebuilt_state else ("cleaned_leftovers" if cleaned else "already_consistent"),
                "current_release_id": target_id,
                "slot": site_slot,
            }

        # Re-materialize current/ atomically from the verified immutable release
        next_tmp = _prepare_current_next(site_resolved, target_dir, f"rec-{target_id}")
        _swap_prepared_current(site_resolved, next_tmp, f"rec-{target_id}", keep_prev=False)
        _cleanup_site_temp_artifacts(site_resolved)
        post_digests = _directory_file_digests(current_dir, exclude_names=(MANIFEST_FILENAME,))
        if post_digests != expected_digests:
            return {
                "ok": False,
                "consistent": False,
                "recovered": False,
                "error": "恢复后 current 目录摘要与目标不可变版本不一致",
            }
        return {
            "ok": True,
            "consistent": True,
            "recovered": True,
            "action": "reconciled_current_to_state",
            "current_release_id": target_id,
            "slot": site_slot,
        }


def atomic_switch_site(
    candidate_dir: Path,
    site_dir: Path,
    *,
    gate_result: Mapping[str, Any],
    release_id: str | None = None,
    published_at: str | None = None,
    _already_locked: bool = False,
) -> dict[str, Any]:
    """Atomically promote a gate-passed candidate into `site_dir/releases/<id>` and `site_dir/current`."""
    if not gate_result.get("passed"):
        raise ValueError("门禁未通过，禁止执行原子目录切换")
    target_slot = str(gate_result.get("slot") or "")
    target_mode = str(gate_result.get("mode") or "")
    target_batch = str(gate_result.get("batch_id") or "")
    if target_slot not in VALID_SLOTS:
        raise ValueError(f"非法发布槽位: {target_slot}")
    if target_batch != TARGET_BATCH_ID:
        raise ValueError(f"批次不匹配，禁止发布: {target_batch} != {TARGET_BATCH_ID}")
    if target_slot == "production" and target_mode != "readonly_local":
        raise ValueError(f"production 槽位严禁发布非真实模式产物: mode={target_mode}")

    site_resolved = _assert_safe_dir(site_dir, label="site_dir")
    cand_resolved = candidate_dir.resolve()
    now_iso = published_at or ensure_shanghai().isoformat(timespec="seconds")

    site_resolved.mkdir(parents=True, exist_ok=True)
    with _site_write_lock(site_resolved, already_locked=_already_locked):
        rec = recover_site_state(site_resolved, _already_locked=True)
        if not rec.get("ok"):
            raise RuntimeError(f"站点状态不一致且无法自动恢复: {rec.get('error')}")

        bound_slot, slot_err = _read_existing_site_slot(site_resolved)
        if slot_err:
            raise ValueError(slot_err)
        if bound_slot is not None and bound_slot != target_slot:
            raise ValueError(f"站点已绑定槽位 {bound_slot}，禁止切换为 {target_slot} 槽位")

        releases_root = site_resolved / "releases"
        releases_root.mkdir(parents=True, exist_ok=True)

        rel_id = release_id or _next_release_id(
            site_resolved,
            as_of_day=str(gate_result.get("as_of_day") or ""),
            common_days=int(gate_result.get("verified_common_days") or 0),
            slot=target_slot,
        )
        release_dir = releases_root / rel_id
        if release_dir.exists():
            raise ValueError(f"发布版本号已存在，拒绝覆盖不可变版本: {rel_id}")

        # Copy candidate into immutable release staging dir inside site_dir/releases
        rel_tmp = releases_root / f".{rel_id}.tmp"
        if rel_tmp.exists():
            shutil.rmtree(rel_tmp)
        shutil.copytree(cand_resolved, rel_tmp)

        file_digests = _directory_file_digests(rel_tmp, exclude_names=(MANIFEST_FILENAME,))
        manifest: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "release_id": rel_id,
            "published_at": now_iso,
            "slot": target_slot,
            "mode": target_mode,
            "batch_id": target_batch,
            "as_of_day": gate_result["as_of_day"],
            "last_trusted_day": gate_result["last_trusted_day"],
            "expected_settled_day": gate_result.get("expected_settled_day", ""),
            "verified_common_days": gate_result["verified_common_days"],
            "input_sha256": dict(gate_result.get("input_sha256") or {}),
            "recompute_status": gate_result["recompute"]["status"],
            "return_recompute_passed": gate_result["recompute"]["return_recompute_passed"],
            "files": file_digests,
        }
        atomic_write_json(rel_tmp / MANIFEST_FILENAME, manifest)

        # Full pre-promotion validation of manifest, batch, mode, slot, and complete file set
        v_manifest, v_digests, v_err = _validate_release_dir(
            rel_tmp,
            expected_release_id=rel_id,
            expected_slot=target_slot,
            expected_batch_id=TARGET_BATCH_ID,
        )
        if v_manifest is None:
            shutil.rmtree(rel_tmp, ignore_errors=True)
            raise ValueError(f"候选版本目录校验失败，中止切换: {v_err}")

        os.replace(rel_tmp, release_dir)

        state_path = site_resolved / RELEASE_STATE_FILENAME
        old_state, _ = _read_json_obj(state_path) if state_path.is_file() else (None, "")
        prev_release_id = str(old_state.get("current_release_id") or "") if isinstance(old_state, Mapping) else ""
        history = list(old_state.get("history") or []) if isinstance(old_state, Mapping) else []

        history.append(
            {
                "action": "publish",
                "release_id": rel_id,
                "previous_release_id": prev_release_id,
                "batch_id": target_batch,
                "as_of_day": gate_result["as_of_day"],
                "verified_common_days": gate_result["verified_common_days"],
                "slot": target_slot,
                "mode": target_mode,
                "at": now_iso,
            }
        )
        new_state: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "slot": target_slot,
            "mode": target_mode,
            "batch_id": target_batch,
            "current_release_id": rel_id,
            "previous_release_id": prev_release_id,
            "updated_at": now_iso,
            "history": history,
        }
        tx_meta: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "action": "publish",
            "slot": target_slot,
            "mode": target_mode,
            "from_release_id": prev_release_id,
            "to_release_id": rel_id,
            "old_state": dict(old_state) if isinstance(old_state, Mapping) else None,
            "at": now_iso,
        }

        next_tmp = _prepare_current_next(site_resolved, release_dir, rel_id)
        try:
            _commit_state_and_swap(
                site_resolved,
                next_tmp=next_tmp,
                tag=rel_id,
                state_path=state_path,
                old_state=old_state,
                new_state=new_state,
                expected_files=v_digests,
                tx_meta=tx_meta,
            )
        except Exception:
            # Clean up uncommitted release_dir if state_path does not point to rel_id
            post_state, _ = _read_json_obj(state_path) if state_path.is_file() else (None, "")
            if not isinstance(post_state, Mapping) or post_state.get("current_release_id") != rel_id:
                shutil.rmtree(release_dir, ignore_errors=True)
            raise

        return {
            "switched": True,
            "slot": target_slot,
            "mode": target_mode,
            "batch_id": target_batch,
            "release_id": rel_id,
            "previous_release_id": prev_release_id,
            "release_dir": str(release_dir),
            "current_dir": str(site_resolved / "current"),
            "file_count": len(v_digests),
            "file_digests": v_digests,
        }


def rollback_site(
    site_dir: Path,
    *,
    target_release_id: str | None = None,
    expected_slot: str | None = None,
    rolled_back_at: str | None = None,
) -> dict[str, Any]:
    """One-click verified rollback of `site_dir/current` to a previous immutable release in the same slot."""
    site_resolved = _assert_safe_dir(site_dir, label="site_dir")
    state_path = site_resolved / RELEASE_STATE_FILENAME
    now_iso = rolled_back_at or ensure_shanghai().isoformat(timespec="seconds")

    if not site_resolved.exists():
        return {"ok": False, "error": "站点目录不存在，无法执行回退"}

    with _site_write_lock(site_resolved):
        rec = recover_site_state(site_resolved, _already_locked=True)
        if not rec.get("ok"):
            return {"ok": False, "error": f"站点状态异常且无法恢复: {rec.get('error')}"}

        if not state_path.is_file():
            return {"ok": False, "error": "缺少 release-state.json，无法执行回退"}
        state, err = _read_json_obj(state_path)
        if state is None:
            return {"ok": False, "error": err}

        site_slot = str(state.get("slot") or "")
        if site_slot not in VALID_SLOTS:
            return {"ok": False, "error": f"release-state.json 槽位无效: {site_slot}"}
        if expected_slot is not None and expected_slot != site_slot:
            return {"ok": False, "error": f"回退槽位不匹配: expected={expected_slot}, site={site_slot}"}

        cur_id = str(state.get("current_release_id") or "")
        target_id = target_release_id or str(state.get("previous_release_id") or "")
        if not target_id:
            return {"ok": False, "error": "没有可回退的上一版本记录"}

        releases_root = (site_resolved / "releases").resolve()
        target_dir = (releases_root / target_id).resolve()
        if target_dir.parent != releases_root:
            return {"ok": False, "error": f"非法回退目标版本路径: {target_id}"}

        manifest, expected_digests, v_err = _validate_release_dir(
            target_dir,
            expected_release_id=target_id,
            expected_slot=site_slot,
            expected_batch_id=TARGET_BATCH_ID,
        )
        if manifest is None:
            return {"ok": False, "error": v_err}

        history = list(state.get("history") or [])
        history.append(
            {
                "action": "rollback",
                "from_release_id": cur_id,
                "to_release_id": target_id,
                "slot": site_slot,
                "mode": manifest["mode"],
                "batch_id": manifest["batch_id"],
                "at": now_iso,
            }
        )
        new_state: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "slot": site_slot,
            "mode": manifest["mode"],
            "batch_id": manifest["batch_id"],
            "current_release_id": target_id,
            "previous_release_id": cur_id,
            "updated_at": now_iso,
            "history": history,
        }
        tx_meta: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "action": "rollback",
            "slot": site_slot,
            "mode": manifest["mode"],
            "from_release_id": cur_id,
            "to_release_id": target_id,
            "old_state": dict(state),
            "at": now_iso,
        }

        tag = f"rb-{target_id}"
        next_tmp = _prepare_current_next(site_resolved, target_dir, tag)
        _commit_state_and_swap(
            site_resolved,
            next_tmp=next_tmp,
            tag=tag,
            state_path=state_path,
            old_state=state,
            new_state=new_state,
            expected_files=expected_digests,
            tx_meta=tx_meta,
        )

        post_current_digests = _directory_file_digests(site_resolved / "current", exclude_names=(MANIFEST_FILENAME,))
        byte_identical = post_current_digests == expected_digests
        return {
            "ok": byte_identical,
            "slot": site_slot,
            "mode": manifest["mode"],
            "batch_id": manifest["batch_id"],
            "from_release_id": cur_id,
            "to_release_id": target_id,
            "byte_identical": byte_identical,
            "file_count": len(post_current_digests),
            "file_digests": post_current_digests,
        }


def publish_snapshot(
    snapshot_dir: Path,
    *,
    stage_dir: Path,
    site_dir: Path,
    out_dir: Path,
    slot: str = "staging",
    as_of_day: str | None = None,
    release_id: str | None = None,
    now: datetime | None = None,
    require_receipt: bool = False,
    after_stage_hook: Callable[[Path], None] | None = None,
) -> dict[str, Any]:
    """Full publish pipeline: read-only stage -> unified A gate check -> atomic switch (or reject & preserve)."""
    snap_resolved = _assert_safe_snapshot_dir(snapshot_dir)
    stage_resolved = _assert_safe_dir(stage_dir, label="stage_dir", snapshot_dir=snap_resolved)
    site_resolved = _assert_safe_dir(site_dir, label="site_dir", snapshot_dir=snap_resolved)
    out_resolved = _assert_safe_dir(out_dir, label="out_dir", snapshot_dir=snap_resolved)
    out_resolved.mkdir(parents=True, exist_ok=True)
    site_resolved.mkdir(parents=True, exist_ok=True)

    now_dt = ensure_shanghai(now)
    now_iso = now_dt.isoformat(timespec="seconds")

    with _site_write_lock(site_resolved):
        rec = recover_site_state(site_resolved, _already_locked=True)
        if not rec.get("ok"):
            raise RuntimeError(f"站点状态不一致且无法自动恢复: {rec.get('error')}")

        current_before = _directory_file_digests(site_resolved / "current", exclude_names=(MANIFEST_FILENAME,))
        state_before_raw = (
            (site_resolved / RELEASE_STATE_FILENAME).read_text(encoding="utf-8")
            if (site_resolved / RELEASE_STATE_FILENAME).is_file()
            else ""
        )

        staged = stage_candidate(
            snap_resolved,
            stage_resolved,
            as_of_day=as_of_day,
            generated_at=now_iso,
        )
        cand_dir = Path(staged["candidate_dir"])

        if after_stage_hook is not None and cand_dir.is_dir():
            after_stage_hook(cand_dir)

        gate = verify_candidate_gates(
            snap_resolved,
            cand_dir,
            slot=slot,
            as_of_day=as_of_day,
            input_digests_before=staged["inputs"],
            now=now_dt,
            gate_out_dir=out_resolved / "bundle-check",
            site_dir=site_resolved,
            require_receipt=require_receipt,
        )

        switch_res: dict[str, Any]
        if gate["passed"]:
            switch_res = atomic_switch_site(
                cand_dir,
                site_resolved,
                gate_result=gate,
                release_id=release_id,
                published_at=now_iso,
                _already_locked=True,
            )
            preserved_prior = False
        else:
            rejected_root = stage_resolved / "rejected"
            rejected_root.mkdir(parents=True, exist_ok=True)
            rej_target = rejected_root / cand_dir.name
            if rej_target.exists():
                shutil.rmtree(rej_target)
            if cand_dir.exists():
                shutil.move(str(cand_dir), str(rej_target))
            current_after = _directory_file_digests(site_resolved / "current", exclude_names=(MANIFEST_FILENAME,))
            state_after_raw = (
                (site_resolved / RELEASE_STATE_FILENAME).read_text(encoding="utf-8")
                if (site_resolved / RELEASE_STATE_FILENAME).is_file()
                else ""
            )
            preserved_prior = (current_before == current_after) and (state_before_raw == state_after_raw)
            switch_res = {
                "switched": False,
                "rejected_dir": str(rej_target),
                "preserved_prior_snapshot": preserved_prior,
            }

        result: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "ok": bool(gate["passed"] and switch_res.get("switched")),
            "slot": slot,
            "snapshot_dir": str(snap_resolved),
            "stage_dir": str(stage_resolved),
            "site_dir": str(site_resolved),
            "out_dir": str(out_resolved),
            "gate": gate,
            "publish": switch_res,
        }
        atomic_write_json(out_resolved / "publish-result.json", result)
        return result


def _render_demo_markdown(summary: Mapping[str, Any]) -> str:
    lines = [
        "# 五策略进度卡本地离线预演与契约核验报告",
        "",
        f"- 批次：`{TARGET_BATCH_ID}`",
        f"- 统一联验门禁入口：`{UNIFIED_GATE_ENTRYPOINT}`",
        f"- 演练结论：`{'全部通过' if summary['ok'] else '存在失败项'}`",
        f"- 隔离目录：`{summary['out_dir']}`",
        "- 边界声明：全程离线合成三件套（`mode=simulated`），未访问云端、未修改生产目录或 `dist/`、未读取 `data/personal/`。",
        "",
        "## 演练场景结果",
        "",
        "| 场景 | 目标槽位 | 有效共同日 | 独立复算状态 | 预期结果 | 实际结论 |",
        "|---|---|---:|---|---|---|",
    ]
    for step in summary["steps"]:
        lines.append(
            f"| {step['label']} | `{step['slot']}` | {step['common_days']} | "
            f"{step['recompute_status']} | {step['expected']} | {'通过' if step['ok'] else '失败'} |"
        )
    lines.extend(
        [
            "",
            "## 关键门禁验证摘要",
            "",
            f"- 正常原子发布（第 1/5/20/60 日）：`{summary['checks']['milestones_ok']}`",
            f"- 零期（第 1/5 日）不宣称收益复算已通过：`{summary['checks']['zero_report_honest']}`",
            f"- 模拟标记写入 `production` 槽位被硬拒且旧版字节不变：`{summary['checks']['simulated_production_blocked']}`",
            f"- 缺少 H00300 基准降级保留旧版字节不变：`{summary['checks']['missing_benchmark_preserved']}`",
            f"- 损坏阶段报告被拦截且旧版字节不变：`{summary['checks']['corrupt_report_preserved']}`",
            f"- 一键回退恢复至上一版且逐文件字节一致：`{summary['checks']['rollback_byte_identical']}`",
            "",
        ]
    )
    return "\n".join(lines)


def run_demo_rehearsal(
    *,
    stage_dir: Path,
    site_dir: Path,
    out_dir: Path,
) -> dict[str, Any]:
    """Run complete offline rehearsal covering days 1/5/20/60, negative gates, and rollback."""
    stage_resolved = _assert_safe_dir(stage_dir, label="stage_dir")
    site_resolved = _assert_safe_dir(site_dir, label="site_dir")
    out_resolved = _assert_safe_dir(out_dir, label="out_dir")
    out_resolved.mkdir(parents=True, exist_ok=True)
    snap_root = stage_resolved / "demo-snapshots"
    snap_root.mkdir(parents=True, exist_ok=True)

    steps: list[dict[str, Any]] = []
    release_digests: dict[int, dict[str, str]] = {}
    release_ids: dict[int, str] = {}

    # 1. Normal atomic publish for days 1, 5, 20, 60 in staging slot
    milestones_ok = True
    zero_report_honest = True
    for days in (1, 5, 20, 60):
        b_dir = snap_root / f"bundle-d{days:03d}"
        if b_dir.exists():
            shutil.rmtree(b_dir)
        cvb.build_synthetic_snapshot_bundle(b_dir, days=days, seed=20261228, include_benchmark=True)
        res = publish_snapshot(
            b_dir,
            stage_dir=stage_resolved,
            site_dir=site_resolved,
            out_dir=out_resolved / f"step-d{days:03d}",
            slot="staging",
        )
        recomp = res["gate"]["recompute"]
        if days < 20:
            honest = (recomp["status"] == "not_due_zero_reports") and (recomp["return_recompute_passed"] is False)
            zero_report_honest = zero_report_honest and honest
        else:
            honest = (recomp["status"] == "passed") and (recomp["return_recompute_passed"] is True)
        step_ok = bool(res["ok"] and honest and res["gate"]["verified_common_days"] == days)
        milestones_ok = milestones_ok and step_ok
        if res["publish"].get("switched"):
            release_digests[days] = dict(res["publish"]["file_digests"])
            release_ids[days] = str(res["publish"]["release_id"])
        steps.append(
            {
                "name": f"publish_d{days:03d}",
                "label": f"第 {days} 日正常原子发布",
                "slot": "staging",
                "common_days": days,
                "recompute_status": recomp["status"],
                "expected": "通过并原子切换",
                "ok": step_ok,
                "release_id": res["publish"].get("release_id", ""),
            }
        )

    # 2. Negative gate: simulated data targeting production slot MUST be hard-rejected
    b60_dir = snap_root / "bundle-d060"
    res_prod = publish_snapshot(
        b60_dir,
        stage_dir=stage_resolved,
        site_dir=site_resolved,
        out_dir=out_resolved / "step-neg-prod-slot",
        slot="production",
    )
    sim_prod_blocked = (
        not res_prod["ok"]
        and "simulated_in_production_slot" in res_prod["gate"]["issue_codes"]
        and bool(res_prod["publish"].get("preserved_prior_snapshot"))
    )
    steps.append(
        {
            "name": "reject_simulated_production",
            "label": "模拟标记写入 production 槽位",
            "slot": "production",
            "common_days": 60,
            "recompute_status": res_prod["gate"]["recompute"]["status"],
            "expected": "硬拒且保留第 60 日旧版",
            "ok": sim_prod_blocked,
            "issue_codes": res_prod["gate"]["issue_codes"],
        }
    )

    # 3. Negative gate: missing H00300 benchmark MUST fail gate and preserve d060
    b_nobench = snap_root / "bundle-d060-nobench"
    if b_nobench.exists():
        shutil.rmtree(b_nobench)
    cvb.build_synthetic_snapshot_bundle(b_nobench, days=60, seed=20261228, include_benchmark=False)
    res_nobench = publish_snapshot(
        b_nobench,
        stage_dir=stage_resolved,
        site_dir=site_resolved,
        out_dir=out_resolved / "step-neg-missing-h00300",
        slot="staging",
    )
    nobench_preserved = (
        not res_nobench["ok"]
        and ("benchmark_missing" in res_nobench["gate"]["issue_codes"] or "benchmark_unavailable" in res_nobench["gate"]["issue_codes"])
        and bool(res_nobench["publish"].get("preserved_prior_snapshot"))
    )
    steps.append(
        {
            "name": "reject_missing_h00300",
            "label": "缺少 H00300 基准降级演练",
            "slot": "staging",
            "common_days": 60,
            "recompute_status": res_nobench["gate"]["recompute"]["status"],
            "expected": "拦截并保留第 60 日旧版",
            "ok": nobench_preserved,
            "issue_codes": res_nobench["gate"]["issue_codes"],
        }
    )

    # 4. Negative gate: corrupted milestone report MUST fail gate and preserve d060
    def _corrupt_m020(cand_dir: Path) -> None:
        m20 = cand_dir / "reports" / "m020.json"
        if m20.is_file():
            doc = json.loads(m20.read_text(encoding="utf-8"))
            doc["period_window"]["strategies"][0]["net_return_pct"] = 999.99
            m20.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")

    res_corrupt = publish_snapshot(
        b60_dir,
        stage_dir=stage_resolved,
        site_dir=site_resolved,
        out_dir=out_resolved / "step-neg-corrupt-report",
        slot="staging",
        after_stage_hook=_corrupt_m020,
    )
    corrupt_preserved = (
        not res_corrupt["ok"]
        and "tampered_existing_report" in res_corrupt["gate"]["issue_codes"]
        and bool(res_corrupt["publish"].get("preserved_prior_snapshot"))
    )
    steps.append(
        {
            "name": "reject_corrupt_report",
            "label": "损坏阶段报告（m020 篡改）拦截",
            "slot": "staging",
            "common_days": 60,
            "recompute_status": res_corrupt["gate"]["recompute"]["status"],
            "expected": "拦截并保留第 60 日旧版",
            "ok": corrupt_preserved,
            "issue_codes": res_corrupt["gate"]["issue_codes"],
        }
    )

    # 5. One-click rollback from d060 back to d020 and verify byte-for-byte identity
    rb_res = rollback_site(site_resolved)
    rollback_ok = (
        bool(rb_res.get("ok"))
        and bool(rb_res.get("byte_identical"))
        and rb_res.get("to_release_id") == release_ids.get(20)
        and rb_res.get("file_digests") == release_digests.get(20)
    )
    steps.append(
        {
            "name": "one_click_rollback",
            "label": "一键回退（第 60 日 -> 第 20 日）",
            "slot": "staging",
            "common_days": 20,
            "recompute_status": "restored_verified",
            "expected": "逐文件字节恢复一致",
            "ok": rollback_ok,
            "from_release_id": rb_res.get("from_release_id", ""),
            "to_release_id": rb_res.get("to_release_id", ""),
        }
    )

    checks = {
        "milestones_ok": milestones_ok,
        "zero_report_honest": zero_report_honest,
        "simulated_production_blocked": sim_prod_blocked,
        "missing_benchmark_preserved": nobench_preserved,
        "corrupt_report_preserved": corrupt_preserved,
        "rollback_byte_identical": rollback_ok,
    }
    overall_ok = all(checks.values())
    summary: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "ok": overall_ok,
        "batch_id": TARGET_BATCH_ID,
        "mode": "simulated",
        "stage_dir": str(stage_resolved),
        "site_dir": str(site_resolved),
        "out_dir": str(out_resolved),
        "checks": checks,
        "steps": steps,
    }
    atomic_write_json(out_resolved / "publish-plan-report.json", summary)
    atomic_write_text(out_resolved / "publish-plan-report.md", _render_demo_markdown(summary))
    return summary


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tools.validation_publish_plan",
        description="五策略进度卡与阶段报告本地离线预演、统一门禁核验与原子切换/回退演练工具",
    )
    parser.add_argument("--demo", action="store_true", help="运行完整离线合成预演（1/5/20/60 日 + 负向门禁 + 一键回退）")
    parser.add_argument("--snapshot-dir", type=Path, default=None, help="输入只读三件套快照目录（非 --demo 时必填）")
    parser.add_argument("--stage-dir", type=Path, required=True, help="隔离候选构建目录")
    parser.add_argument("--site-dir", type=Path, required=True, help="隔离静态发布目录（含 releases/current/release-state.json）")
    parser.add_argument("--out-dir", type=Path, required=True, help="隔离演练报告输出目录")
    parser.add_argument("--slot", choices=VALID_SLOTS, default="staging", help="目标发布槽位（默认 staging；production 槽位硬拒模拟数据）")
    parser.add_argument("--as-of-day", default=None, help="可选核验截止日 YYYY-MM-DD")
    parser.add_argument("--require-receipt", action="store_true", help="强制要求输入快照含有效 validation-snapshot.json 接收清单")
    parser.add_argument("--rollback", action="store_true", help="对 --site-dir 执行一键回退")
    parser.add_argument("--recover", action="store_true", help="对 --site-dir 执行中断后状态一致性核查与恢复")
    parser.add_argument("--to-release", default=None, help="配合 --rollback 指定目标版本 ID")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.recover:
        res = recover_site_state(args.site_dir)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1
    if args.rollback:
        res = rollback_site(args.site_dir, target_release_id=args.to_release)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1
    if args.demo:
        res = run_demo_rehearsal(
            stage_dir=args.stage_dir,
            site_dir=args.site_dir,
            out_dir=args.out_dir,
        )
        print(
            json.dumps(
                {
                    "ok": res["ok"],
                    "batch_id": res["batch_id"],
                    "checks": res["checks"],
                    "report_json": str(Path(res["out_dir"]) / "publish-plan-report.json"),
                    "report_md": str(Path(res["out_dir"]) / "publish-plan-report.md"),
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0 if res["ok"] else 1
    if args.snapshot_dir is None:
        parser.error("非 --demo / --rollback / --recover 模式下必须提供 --snapshot-dir")
    res = publish_snapshot(
        args.snapshot_dir,
        stage_dir=args.stage_dir,
        site_dir=args.site_dir,
        out_dir=args.out_dir,
        slot=args.slot,
        as_of_day=args.as_of_day,
        require_receipt=args.require_receipt,
    )
    print(
        json.dumps(
            {
                "ok": res["ok"],
                "slot": res["slot"],
                "gate_passed": res["gate"]["passed"],
                "issue_codes": res["gate"]["issue_codes"],
                "recompute_status": res["gate"]["recompute"]["status"],
                "switched": res["publish"].get("switched", False),
                "release_id": res["publish"].get("release_id", ""),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0 if res["ok"] else 2


if __name__ == "__main__":
    raise SystemExit(main())

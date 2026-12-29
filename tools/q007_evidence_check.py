"""Independent Q007 trading-calendar & point-in-time (PIT) data visibility auditor.

Strictly read-only on all input directories (`--market-dir`, `--fund-dir`, `--calendar-dir`).
Separates:
1. Package & manifest integrity (mode isolation, SHA-256, row counts, required files, schema v1).
2. Independent exchange trading calendar coverage (never inferring sessions from bars, weekdays,
   or State Council adjusted workdays; keeping unverified years/dates explicit).
3. Static 8-item asset data contract via `tools.q007_asset_study.validate_asset_data_contract`.
4. Point-in-time (PIT) version visibility at explicit timezone-aware cutoffs (never backfilling
   `available_at`, never letting later revisions alter past snapshots, flagging future timestamps,
   date-only/naive announcements, same-timestamp conflicts, and unknown corporate action coverage).

Diagnostic only: `ready_for_full_q007_backtest` is ALWAYS `False`.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import re
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit
from typing import Any, Mapping, Sequence

from etf_monitor.calendar import OFFICIAL as OFFICIAL_CALENDAR_TABLE
from etf_monitor.calendar import official_days
from tools import q007_asset_study as q
from tools.q007_market_collect import NON_PROOF_TIME_BASES

ROOT = Path(__file__).resolve().parents[1]
TZ_BEIJING = timezone(timedelta(hours=8))

SCHEMA_VERSION = 1
VALID_MODES = frozenset({"fixture", "public", "local_snapshot"})
VALID_EXCHANGES = frozenset({"SSE", "SZSE"})
VALID_ACTION_TYPES = frozenset({"dividend", "split"})
VALID_ACTION_STATUSES = frozenset({"events_found", "confirmed_none", "unknown"})
VALID_TIME_KINDS = frozenset({"exact_publication", "observed_only", "date_only", "unknown", "conflict"})
TIME_EVIDENCE_REQUIRED_FIELDS = (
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
DAILY_FIELDS = ("ohlcv", "amount", "shares", "unit_nav", "cum_nav")
DAILY_FIELD_TO_DATASET = {
    "ohlcv": "daily",
    "amount": "daily",
    "shares": "units",
    "unit_nav": "nav",
    "cum_nav": "nav",
}
DAILY_FIELD_TO_FILENAME = {
    "ohlcv": "daily.jsonl",
    "amount": "daily.jsonl",
    "shares": "units.jsonl",
    "unit_nav": "nav.jsonl",
    "cum_nav": "nav.jsonl",
}
ALL_EIGHT_FIELDS = (
    "ohlcv",
    "amount",
    "shares",
    "unit_nav",
    "cum_nav",
    "dividends",
    "splits",
    "official_listing_date",
)

_DATASET_ALIASES: dict[str, str] = {
    "daily": "daily",
    "daily.jsonl": "daily",
    "market_daily": "daily",
    "units": "units",
    "units.jsonl": "units",
    "market_units": "units",
    "shares": "units",
    "nav": "nav",
    "nav.jsonl": "nav",
    "fund_nav": "nav",
    "metadata": "metadata",
    "metadata.jsonl": "metadata",
    "fund_metadata": "metadata",
    "listing": "metadata",
    "actions": "actions",
    "actions.jsonl": "actions",
    "fund_actions": "actions",
    "action": "actions",
    "corporate_actions": "actions",
    "action_coverage": "action_coverage",
    "action_coverage.jsonl": "action_coverage",
    "fund_action_coverage": "action_coverage",
    "sessions": "sessions",
    "sessions.jsonl": "sessions",
    "calendar": "sessions",
}


def _canonicalize_dataset_field(
    dataset_raw: object,
    field_raw: object,
    action_type_raw: object = None,
) -> tuple[str | None, str | None, str | None]:
    """Strictly canonicalize `(dataset, field)` pairs without ever cross-mapping distinct fields."""
    if not isinstance(dataset_raw, str) or not dataset_raw.strip():
        return None, None, "invalid_dataset"
    if not isinstance(field_raw, str) or not field_raw.strip():
        return None, None, "invalid_field"
    ds = _DATASET_ALIASES.get(dataset_raw.strip().lower())
    if ds is None:
        return None, None, f"unknown_dataset:{dataset_raw.strip()}"
    fld = field_raw.strip().lower()
    act = action_type_raw.strip().lower() if isinstance(action_type_raw, str) and action_type_raw.strip() else None
    if act is not None and act not in VALID_ACTION_TYPES:
        return None, None, f"invalid_action_type:{act}"

    if ds == "daily":
        if fld in ("ohlcv", "amount"):
            return ds, fld, None
        return None, None, f"incompatible_field_for_daily:{fld}"
    if ds == "units":
        if fld in ("shares", "units"):
            return ds, "shares", None
        return None, None, f"incompatible_field_for_units:{fld}"
    if ds == "nav":
        if fld in ("unit_nav", "cum_nav"):
            return ds, fld, None
        return None, None, f"incompatible_field_for_nav:{fld}"
    if ds == "metadata":
        if fld in ("official_listing_date", "listing_date", "metadata"):
            return ds, "official_listing_date", None
        return None, None, f"incompatible_field_for_metadata:{fld}"
    if ds in ("actions", "action_coverage"):
        if fld in ("dividends", "dividend"):
            if act is not None and act != "dividend":
                return None, None, "field_action_type_mismatch"
            return ds, "dividends", None
        if fld in ("splits", "split"):
            if act is not None and act != "split":
                return None, None, "field_action_type_mismatch"
            return ds, "splits", None
        if fld in ("actions", "action", "action_coverage") and act in VALID_ACTION_TYPES:
            return ds, ("dividends" if act == "dividend" else "splits"), None
        return None, None, f"incompatible_field_for_{ds}:{fld}"
    if ds == "sessions":
        if fld in ("is_open", "calendar", "sessions"):
            return ds, "is_open", None
        return None, None, f"incompatible_field_for_sessions:{fld}"
    return None, None, "invalid_dataset_or_field"

PACKAGE_REQUIRED_FILES: dict[str, tuple[str, ...]] = {
    "market": ("daily.jsonl", "units.jsonl"),
    "fund": ("metadata.jsonl", "nav.jsonl", "actions.jsonl", "action_coverage.jsonl"),
    "calendar": ("sessions.jsonl",),
}

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CODE_RE = re.compile(r"^\d{6}$")
_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

DEFAULT_REVIEW_MANIFEST = ROOT / "data" / "q007-research" / "review-20261229" / "manifest.json"

# Annual and Spring Festival notices, both issued by SSE.
SSE_NOTICE_IDS = {
    2022: ("20211220_5662606", "20220120_5688118"),
    2023: ("20221227_5714458", "20230113_5715141"),
    2024: ("20231226_5733939", "20240131_5735213"),
    2025: ("20241223_10767108", "20250123_10770570"),
    2026: ("20251222_10802507", "20260205_10808618"),
}


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def is_valid_iso_date(value: object) -> bool:
    if not isinstance(value, str) or not _DATE_ONLY_RE.match(value):
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def is_valid_code(value: object) -> bool:
    return isinstance(value, str) and bool(_CODE_RE.match(value))


def is_valid_sha256(value: object) -> bool:
    return isinstance(value, str) and bool(_SHA256_RE.match(value))


def is_positive_number(value: object) -> bool:
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def parse_aware_timestamp(value: object) -> tuple[datetime | None, str | None]:
    """Parse an ISO-8601 timestamp strictly requiring both time and timezone offset.

    Returns `(datetime_utc, error_code)`. Never guesses midnight or Beijing timezone.
    """
    if value is None:
        return None, "unknown_available_at"
    if not isinstance(value, str) or not value.strip():
        return None, "invalid_timestamp_type"
    text = value.strip()
    if _DATE_ONLY_RE.match(text):
        return None, "announcement_date_without_time"
    if "T" not in text and " " not in text:
        return None, "invalid_timestamp_format"
    try:
        iso_text = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
        dt = datetime.fromisoformat(iso_text)
    except ValueError:
        return None, "unparseable_timestamp"
    if dt.utcoffset() is None:
        return None, "naive_timestamp_without_tz"
    return dt.astimezone(timezone.utc), None


def _atomic_write_text(path: Path, text: str, *, encoding: str = "utf-8") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(text.encode(encoding))
    tmp.replace(path)


def write_jsonl(path: Path, rows: Sequence[Mapping[str, object]]) -> dict[str, object]:
    lines = [json.dumps(row, ensure_ascii=False, allow_nan=False) for row in rows]
    content = ("\n".join(lines) + "\n") if lines else ""
    _atomic_write_text(path, content, encoding="utf-8")
    return {
        "path": path.name,
        "rows": len(rows),
        "sha256": sha256_bytes(content.encode("utf-8")),
    }


def write_manifest(
    out_dir: Path,
    *,
    mode: str,
    scope: Mapping[str, object],
    files: Sequence[Mapping[str, object]],
    failures: Sequence[Mapping[str, object]],
    extra: Mapping[str, object] | None = None,
) -> dict[str, object]:
    payload: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "scope": dict(scope),
        "files": [dict(item) for item in files],
        "failures": [dict(item) for item in failures],
    }
    if extra:
        payload.update(extra)
    text = json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    _atomic_write_text(out_dir / "manifest.json", text, encoding="utf-8")
    return payload


def _count_jsonl_rows(path: Path) -> int:
    count = 0
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                count += 1
    return count


def _read_jsonl(path: Path, package_name: str) -> tuple[list[dict[str, Any]], list[dict[str, object]]]:
    rows: list[dict[str, Any]] = []
    errors: list[dict[str, object]] = []
    with path.open("r", encoding="utf-8") as fh:
        for idx, line in enumerate(fh, start=1):
            raw = line.strip()
            if not raw:
                continue
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError as exc:
                errors.append({
                    "package": package_name,
                    "file": path.name,
                    "line": idx,
                    "code": "malformed_jsonl_row",
                    "detail": f"JSON parse error at line {idx}: {exc.msg}",
                })
                continue
            if not isinstance(obj, dict):
                errors.append({
                    "package": package_name,
                    "file": path.name,
                    "line": idx,
                    "code": "non_object_jsonl_row",
                    "detail": f"Expected JSON object at line {idx}",
                })
                continue
            obj_with_meta = dict(obj)
            obj_with_meta["_line"] = idx
            rows.append(obj_with_meta)
    return rows, errors


@dataclass
class PackageLoadResult:
    package: str
    directory: Path
    manifest: dict[str, Any] | None
    mode: str | None
    scope: dict[str, Any]
    files: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    integrity_errors: list[dict[str, object]] = field(default_factory=list)
    declared_failures: list[dict[str, object]] = field(default_factory=list)


def _verify_raw_evidence(pkg: PackageLoadResult, errors: list[dict[str, object]]) -> dict[str, Any]:
    """Verify public rows against the archived bytes, independently of the JSONL manifest."""
    if pkg.mode != "public":
        return {"status": "not_applicable", "mode": pkg.mode, "row_errors": {}}
    root = pkg.directory.resolve()
    hashes: dict[str, str | None] = {}
    files: dict[str, dict[str, Any]] = {}
    row_errors: dict[tuple[str, int], str] = {}
    checked = failed = 0

    def verify(rel: object, declared: object) -> str | None:
        problem = None
        if not isinstance(rel, str) or not rel.startswith("raw/") or ".." in Path(rel).parts:
            problem = "invalid_raw_evidence_path"
        else:
            if rel not in hashes:
                try:
                    path = (root / rel).resolve(strict=True)
                    if path.is_relative_to(root / "raw") and path.is_file():
                        hashes[rel] = sha256_file(path)
                    else:
                        hashes[rel] = None
                except (OSError, RuntimeError, ValueError):
                    hashes[rel] = None
            actual = hashes[rel]
            info = files.setdefault(rel, {"sha256": actual, "exists": actual is not None,
                                          "rows": 0, "matched_rows": 0})
            info["rows"] += 1
            if actual is None:
                problem = "raw_evidence_unavailable"
            elif actual != declared:
                problem = "raw_evidence_digest_mismatch"
            else:
                info["matched_rows"] += 1
        return problem

    for name, rows in pkg.files.items():
        if name == "time-evidence.jsonl":
            continue
        for row in rows:
            checked += 1
            rel = row.get("evidence_path")
            # run-01 SZSE rows carry their month in the official API URL and no path.
            if rel is None and name == "sessions.jsonl" and row.get("source") == "szse_official_monthList_api":
                month = str(row.get("day"))[:7]
                if row.get("source_url") == SZSE_MONTH_LIST_URL.format(month=month):
                    rel = f"raw/szse-{month}.json"
            declared = row.get("evidence_sha256")
            problem = verify(rel, declared)
            if not problem and row.get("source") == "sse_official_annual_notice":
                aux = row.get("supplement")
                if isinstance(aux, Mapping):
                    rel = aux.get("evidence_path")
                    problem = verify(rel, aux.get("evidence_sha256"))
                else:
                    problem = "missing_supplement"
            if not problem and "confirmation_documents" in row:
                documents = row["confirmation_documents"]
                if not isinstance(documents, list) or not all(isinstance(d, Mapping) for d in documents):
                    problem = "invalid_confirmation_documents"
                else:
                    for doc in documents:
                        rel = doc.get("evidence_path")
                        problem = verify(rel, doc.get("evidence_sha256"))
                        if problem:
                            break
            if problem:
                failed += 1
                line_no = row.get("_line")
                if isinstance(line_no, int):
                    row_errors[(name, line_no)] = problem
                errors.append({"package": pkg.package, "file": name, "line": line_no,
                               "entity": row.get("code") or row.get("exchange"), "day": row.get("day"),
                               "code": problem, "detail": f"{name}:{line_no} -> {rel}"})
    return {"status": "verified" if checked and not failed else "unverified",
            "checked_rows": checked, "unverified_rows": failed, "files": files, "row_errors": row_errors}


def verify_and_load_package(package: str, directory: Path) -> PackageLoadResult:
    """Strictly verify a B/C/D package manifest, file hashes, row counts, and load JSONL files."""
    result = PackageLoadResult(
        package=package,
        directory=directory,
        manifest=None,
        mode=None,
        scope={},
    )
    manifest_path = directory / "manifest.json"
    if not directory.is_dir():
        result.integrity_errors.append({
            "package": package,
            "code": "missing_package_dir",
            "detail": f"Package directory does not exist: {directory}",
        })
        return result
    if not manifest_path.is_file():
        result.integrity_errors.append({
            "package": package,
            "file": "manifest.json",
            "code": "missing_manifest",
            "detail": f"Missing manifest.json in {directory}",
        })
        return result

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        result.integrity_errors.append({
            "package": package,
            "file": "manifest.json",
            "code": "invalid_manifest_json",
            "detail": f"Unable to parse manifest.json: {exc}",
        })
        return result

    if not isinstance(manifest, dict):
        result.integrity_errors.append({
            "package": package,
            "file": "manifest.json",
            "code": "invalid_manifest_type",
            "detail": "manifest.json root must be a JSON object",
        })
        return result

    result.manifest = manifest
    if type(manifest.get("schema_version")) is not int or manifest.get("schema_version") != SCHEMA_VERSION:
        result.integrity_errors.append({
            "package": package,
            "file": "manifest.json",
            "code": "invalid_manifest_schema_version",
            "detail": f"Expected schema_version={SCHEMA_VERSION}, got {manifest.get('schema_version')!r}",
        })

    mode = manifest.get("mode")
    if mode not in VALID_MODES:
        result.integrity_errors.append({
            "package": package,
            "file": "manifest.json",
            "code": "invalid_manifest_mode",
            "detail": f"Expected mode in {sorted(VALID_MODES)}, got {mode!r}",
        })
    else:
        result.mode = str(mode)

    scope = manifest.get("scope")
    if not isinstance(scope, dict):
        result.integrity_errors.append({
            "package": package,
            "file": "manifest.json",
            "code": "invalid_manifest_scope",
            "detail": "manifest.scope must be an object with codes, start_day, end_day",
        })
    else:
        result.scope = dict(scope)
        for key in ("codes", "start_day", "end_day"):
            if key not in scope:
                result.integrity_errors.append({
                    "package": package,
                    "file": "manifest.json",
                    "code": "missing_manifest_scope_field",
                    "detail": f"manifest.scope missing required field '{key}'",
                })
        if "codes" in scope and not isinstance(scope["codes"], list):
            result.integrity_errors.append({
                "package": package,
                "file": "manifest.json",
                "code": "invalid_manifest_scope_codes",
                "detail": "manifest.scope.codes must be a list",
            })
        elif package == "calendar" and scope.get("codes"):
            result.integrity_errors.append({
                "package": package,
                "file": "manifest.json",
                "code": "calendar_scope_codes_non_empty",
                "detail": "Calendar manifest scope.codes must be an empty list []",
            })

    failures = manifest.get("failures")
    if not isinstance(failures, list):
        result.integrity_errors.append({
            "package": package,
            "file": "manifest.json",
            "code": "invalid_manifest_failures",
            "detail": "manifest.failures must be a list",
        })
    else:
        result.declared_failures = [dict(f) for f in failures if isinstance(f, dict)]

    files_list = manifest.get("files")
    if not isinstance(files_list, list):
        result.integrity_errors.append({
            "package": package,
            "file": "manifest.json",
            "code": "invalid_manifest_files",
            "detail": "manifest.files must be a list",
        })
        return result

    dir_resolved = directory.resolve()
    declared_by_name: dict[str, dict[str, Any]] = {}
    for entry in files_list:
        if not isinstance(entry, dict):
            result.integrity_errors.append({
                "package": package,
                "file": "manifest.json",
                "code": "invalid_manifest_file_entry",
                "detail": "Each item in manifest.files must be an object",
            })
            continue
        rel_path = entry.get("path")
        expected_rows = entry.get("rows")
        expected_sha = entry.get("sha256")
        if not isinstance(rel_path, str) or not rel_path.strip():
            result.integrity_errors.append({
                "package": package,
                "file": "manifest.json",
                "code": "invalid_file_entry_path",
                "detail": f"Invalid file path in manifest.files: {rel_path!r}",
            })
            continue
        norm_rel = rel_path.replace("\\", "/")
        target = (directory / rel_path).resolve()
        try:
            target.relative_to(dir_resolved)
        except ValueError:
            result.integrity_errors.append({
                "package": package,
                "file": norm_rel,
                "code": "path_traversal_rejected",
                "detail": f"Manifest path escapes package dir: {rel_path}",
            })
            continue
        declared_by_name[Path(norm_rel).name] = entry
        if not target.is_file():
            result.integrity_errors.append({
                "package": package,
                "file": norm_rel,
                "code": "missing_file",
                "detail": f"Declared file does not exist: {norm_rel}",
            })
            continue

        actual_sha = sha256_file(target)
        if not is_valid_sha256(expected_sha) or actual_sha != expected_sha:
            result.integrity_errors.append({
                "package": package,
                "file": norm_rel,
                "code": "sha256_mismatch",
                "detail": f"{norm_rel} sha256 mismatch: expected={expected_sha!r}, actual={actual_sha}",
            })

        if norm_rel.endswith(".jsonl"):
            actual_rows = _count_jsonl_rows(target)
            if type(expected_rows) is not int or expected_rows != actual_rows:
                result.integrity_errors.append({
                    "package": package,
                    "file": norm_rel,
                    "code": "row_count_mismatch",
                    "detail": f"{norm_rel} row count mismatch: expected={expected_rows!r}, actual={actual_rows}",
                })
            rows, parse_errors = _read_jsonl(target, package)
            result.integrity_errors.extend(parse_errors)
            result.files[Path(norm_rel).name] = rows

    for req_name in PACKAGE_REQUIRED_FILES.get(package, ()):
        if req_name not in declared_by_name:
            result.integrity_errors.append({
                "package": package,
                "file": req_name,
                "code": "missing_required_file",
                "detail": f"Required file '{req_name}' not declared in {package}/manifest.json",
            })
            if (directory / req_name).is_file() and req_name not in result.files:
                # Do not silently trust undeclared files; leave unloaded.
                pass

    return result


def load_cutoffs(cutoffs_path: Path) -> tuple[dict[str, tuple[datetime, str]], list[dict[str, Any]], list[dict[str, object]]]:
    """Load `cutoffs.jsonl` requiring ISO `day` and timezone-aware `cutoff_at`."""
    cutoffs: dict[str, tuple[datetime, str]] = {}
    raw_rows: list[dict[str, Any]] = []
    errors: list[dict[str, object]] = []
    if not cutoffs_path.is_file():
        errors.append({
            "package": "cutoffs",
            "file": str(cutoffs_path.name),
            "code": "missing_cutoffs_file",
            "detail": f"Cutoffs file does not exist: {cutoffs_path}",
        })
        return cutoffs, raw_rows, errors

    rows, parse_errors = _read_jsonl(cutoffs_path, "cutoffs")
    errors.extend(parse_errors)
    for row in rows:
        line_no = row.get("_line")
        day = row.get("day")
        cutoff_raw = row.get("cutoff_at")
        if not is_valid_iso_date(day):
            errors.append({
                "package": "cutoffs",
                "file": cutoffs_path.name,
                "line": line_no,
                "code": "invalid_cutoff_day",
                "detail": f"Invalid day in cutoffs line {line_no}: {day!r}",
            })
            continue
        dt_utc, err = parse_aware_timestamp(cutoff_raw)
        if err or dt_utc is None:
            errors.append({
                "package": "cutoffs",
                "file": cutoffs_path.name,
                "line": line_no,
                "code": "invalid_cutoff_timestamp",
                "detail": f"Invalid cutoff_at for {day} (line {line_no}): {err} ({cutoff_raw!r})",
            })
            continue
        if day in cutoffs and cutoffs[day][0] != dt_utc:
            errors.append({
                "package": "cutoffs",
                "file": cutoffs_path.name,
                "line": line_no,
                "code": "duplicate_conflicting_cutoff",
                "detail": f"Conflicting cutoff_at values for {day}",
            })
            continue
        cutoffs[day] = (dt_utc, str(cutoff_raw))
        clean = {k: v for k, v in row.items() if not k.startswith("_")}
        raw_rows.append(clean)
    return cutoffs, raw_rows, errors


@dataclass
class TimeEvidenceRecord:
    package_label: str
    line: int
    dataset: str | None
    raw_dataset: str
    code: str
    day: str
    field: str | None
    raw_field: str
    version_sha256: str
    action_type: str | None
    announcement_id: str | None
    start_day: str | None
    end_day: str | None
    source_url: str
    evidence_path: str
    evidence_sha256: str
    retrieved_at: str
    retrieved_utc: datetime | None
    published_at: Any
    published_utc: datetime | None
    published_err: str | None
    date_only_date: str | None
    observed_at: Any
    observed_utc: datetime | None
    time_kind: str
    reason: str
    raw_ok: bool
    raw_error: str | None
    schema_errors: list[str] = field(default_factory=list)


@dataclass
class TimeEvidencePackageResult:
    label: str
    directory: Path
    manifest: dict[str, Any] | None
    mode: str | None
    scope: dict[str, Any]
    records: list[TimeEvidenceRecord] = field(default_factory=list)
    raw_files: dict[str, dict[str, Any]] = field(default_factory=dict)
    raw_status: str = "unverified"
    checked_rows: int = 0
    unverified_rows: int = 0
    integrity_errors: list[dict[str, object]] = field(default_factory=list)
    declared_failures: list[dict[str, object]] = field(default_factory=list)


@dataclass
class TimeEvidenceResolution:
    matched: bool
    status: str  # exact_publication | observed_only | date_only | unknown | conflict | raw_error | invalid | future_after_retrieved | invalid_exact_timestamp | unmatched
    time_kind: str | None = None
    category: str | None = None
    reason: str = ""
    published_at: str | None = None
    published_utc: datetime | None = None
    observed_utc: datetime | None = None
    retrieved_utc: datetime | None = None
    evidence_path: str | None = None
    evidence_sha256: str | None = None
    matched_count: int = 0
    duplicate_count: int = 0
    misbound_version_mismatch: bool = False


def verify_and_load_time_evidence_package(
    directory: Path,
    *,
    label: str | None = None,
) -> TimeEvidencePackageResult:
    """Strictly verify a standalone `time-evidence.jsonl` package (manifest + raw files + schema)."""
    pkg_label = label or directory.name
    result = TimeEvidencePackageResult(
        label=pkg_label,
        directory=directory,
        manifest=None,
        mode=None,
        scope={},
    )
    pkg_tag = f"time_evidence:{pkg_label}"
    manifest_path = directory / "manifest.json"
    if not directory.is_dir():
        result.integrity_errors.append({
            "package": pkg_tag,
            "code": "missing_package_dir",
            "detail": f"Time-evidence directory does not exist: {directory}",
        })
        return result
    if not manifest_path.is_file():
        result.integrity_errors.append({
            "package": pkg_tag,
            "file": "manifest.json",
            "code": "missing_manifest",
            "detail": f"Missing manifest.json in {directory}",
        })
        return result

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        result.integrity_errors.append({
            "package": pkg_tag,
            "file": "manifest.json",
            "code": "invalid_manifest_json",
            "detail": f"Unable to parse manifest.json: {exc}",
        })
        return result

    if not isinstance(manifest, dict):
        result.integrity_errors.append({
            "package": pkg_tag,
            "file": "manifest.json",
            "code": "invalid_manifest_type",
            "detail": "manifest.json root must be a JSON object",
        })
        return result

    result.manifest = manifest
    if type(manifest.get("schema_version")) is not int or manifest.get("schema_version") != SCHEMA_VERSION:
        result.integrity_errors.append({
            "package": pkg_tag,
            "file": "manifest.json",
            "code": "invalid_manifest_schema_version",
            "detail": f"Expected schema_version={SCHEMA_VERSION}, got {manifest.get('schema_version')!r}",
        })

    mode = manifest.get("mode")
    if mode not in VALID_MODES:
        result.integrity_errors.append({
            "package": pkg_tag,
            "file": "manifest.json",
            "code": "invalid_manifest_mode",
            "detail": f"Expected mode in {sorted(VALID_MODES)}, got {mode!r}",
        })
    else:
        result.mode = str(mode)

    scope = manifest.get("scope")
    if not isinstance(scope, dict):
        result.integrity_errors.append({
            "package": pkg_tag,
            "file": "manifest.json",
            "code": "invalid_manifest_scope",
            "detail": "manifest.scope must be an object with codes, start_day, end_day",
        })
    else:
        result.scope = dict(scope)
        for key in ("codes", "start_day", "end_day"):
            if key not in scope:
                result.integrity_errors.append({
                    "package": pkg_tag,
                    "file": "manifest.json",
                    "code": "missing_manifest_scope_field",
                    "detail": f"manifest.scope missing required field '{key}'",
                })

    failures = manifest.get("failures")
    if not isinstance(failures, list):
        result.integrity_errors.append({
            "package": pkg_tag,
            "file": "manifest.json",
            "code": "invalid_manifest_failures",
            "detail": "manifest.failures must be a list",
        })
    else:
        result.declared_failures = [dict(f) for f in failures if isinstance(f, dict)]

    files_list = manifest.get("files")
    if not isinstance(files_list, list):
        result.integrity_errors.append({
            "package": pkg_tag,
            "file": "manifest.json",
            "code": "invalid_manifest_files",
            "detail": "manifest.files must be a list",
        })
        return result

    dir_resolved = directory.resolve()
    te_rows: list[dict[str, Any]] | None = None
    for entry in files_list:
        if not isinstance(entry, dict):
            result.integrity_errors.append({
                "package": pkg_tag,
                "file": "manifest.json",
                "code": "invalid_manifest_file_entry",
                "detail": "Each item in manifest.files must be an object",
            })
            continue
        rel_path = entry.get("path")
        expected_rows = entry.get("rows")
        expected_sha = entry.get("sha256")
        if not isinstance(rel_path, str) or not rel_path.strip():
            result.integrity_errors.append({
                "package": pkg_tag,
                "file": "manifest.json",
                "code": "invalid_file_entry_path",
                "detail": f"Invalid file path in manifest.files: {rel_path!r}",
            })
            continue
        norm_rel = rel_path.replace("\\", "/")
        target = (directory / rel_path).resolve()
        try:
            target.relative_to(dir_resolved)
        except ValueError:
            result.integrity_errors.append({
                "package": pkg_tag,
                "file": norm_rel,
                "code": "path_traversal_rejected",
                "detail": f"Manifest path escapes package dir: {rel_path}",
            })
            continue
        if not target.is_file():
            result.integrity_errors.append({
                "package": pkg_tag,
                "file": norm_rel,
                "code": "missing_file",
                "detail": f"Declared file does not exist: {norm_rel}",
            })
            continue
        actual_sha = sha256_file(target)
        if not is_valid_sha256(expected_sha) or actual_sha != expected_sha:
            result.integrity_errors.append({
                "package": pkg_tag,
                "file": norm_rel,
                "code": "sha256_mismatch",
                "detail": f"{norm_rel} sha256 mismatch: expected={expected_sha!r}, actual={actual_sha}",
            })
        if norm_rel.endswith(".jsonl"):
            actual_rows = _count_jsonl_rows(target)
            if type(expected_rows) is not int or expected_rows != actual_rows:
                result.integrity_errors.append({
                    "package": pkg_tag,
                    "file": norm_rel,
                    "code": "row_count_mismatch",
                    "detail": f"{norm_rel} row count mismatch: expected={expected_rows!r}, actual={actual_rows}",
                })
            if Path(norm_rel).name == "time-evidence.jsonl":
                rows, parse_errors = _read_jsonl(target, pkg_tag)
                result.integrity_errors.extend(parse_errors)
                te_rows = rows

    if te_rows is None:
        result.integrity_errors.append({
            "package": pkg_tag,
            "file": "time-evidence.jsonl",
            "code": "missing_required_file",
            "detail": f"Required file 'time-evidence.jsonl' not declared in {directory}/manifest.json",
        })
        return result

    hashes_cache: dict[str, str | None] = {}
    raw_root = dir_resolved / "raw"
    checked = failed = 0

    for row in te_rows:
        line_no = int(row.get("_line") or 0)
        checked += 1
        schema_errs: list[str] = []
        missing_keys = [k for k in TIME_EVIDENCE_REQUIRED_FIELDS if k not in row]
        if missing_keys:
            schema_errs.append(f"missing_fields:{','.join(missing_keys)}")

        raw_ds = str(row.get("dataset") or "")
        raw_fld = str(row.get("field") or "")
        act_raw = row.get("action_type")
        ds, fld, ds_err = _canonicalize_dataset_field(row.get("dataset"), row.get("field"), act_raw)
        if ds_err:
            schema_errs.append(ds_err)

        act_norm = (
            act_raw.strip().lower()
            if isinstance(act_raw, str) and act_raw.strip().lower() in VALID_ACTION_TYPES
            else None
        )
        code_val = row.get("code")
        if ds == "sessions":
            if code_val not in VALID_EXCHANGES:
                schema_errs.append("invalid_exchange_code")
        elif not is_valid_code(code_val):
            schema_errs.append("invalid_code")

        day_val = row.get("day")
        if not is_valid_iso_date(day_val):
            schema_errs.append("invalid_day")

        ver_sha = row.get("version_sha256")
        if not is_valid_sha256(ver_sha):
            schema_errs.append("invalid_version_sha256")

        src_url = row.get("source_url")
        if not isinstance(src_url, str) or not src_url.strip():
            schema_errs.append("missing_source_url")
        elif result.mode is not None and result.mode != "fixture" and src_url.strip().lower().startswith("fixture://"):
            schema_errs.append("fixture_source_in_non_fixture_mode")
            result.integrity_errors.append({
                "package": pkg_tag,
                "file": "time-evidence.jsonl",
                "line": line_no,
                "code": "fixture_source_in_non_fixture_mode",
                "detail": f"fixture:// source_url used in mode={result.mode} at time-evidence.jsonl:{line_no}",
            })

        ev_sha = row.get("evidence_sha256")
        if not is_valid_sha256(ev_sha):
            schema_errs.append("invalid_evidence_sha256")

        ret_raw = row.get("retrieved_at")
        ret_utc, ret_err = parse_aware_timestamp(ret_raw)
        if ret_err or ret_utc is None:
            schema_errs.append(f"invalid_retrieved_at:{ret_err}")

        obs_raw = row.get("observed_at")
        obs_utc: datetime | None = None
        if obs_raw is not None:
            obs_utc, obs_err = parse_aware_timestamp(obs_raw)
            if obs_err:
                schema_errs.append(f"invalid_observed_at:{obs_err}")

        tk_raw = row.get("time_kind")
        if not isinstance(tk_raw, str) or tk_raw not in VALID_TIME_KINDS:
            schema_errs.append(f"invalid_time_kind:{tk_raw!r}")
            tk = str(tk_raw or "")
        else:
            tk = tk_raw

        reason_val = row.get("reason")
        if not isinstance(reason_val, str) or not reason_val.strip():
            schema_errs.append("missing_reason")

        pub_raw = row.get("published_at")
        pub_utc: datetime | None = None
        pub_err: str | None = None
        date_only_date: str | None = None
        if tk == "exact_publication":
            pub_utc, pub_err = parse_aware_timestamp(pub_raw)
            if str(row.get("proof_basis") or "").strip().lower() in NON_PROOF_TIME_BASES:
                schema_errs.append("non_publication_basis")
            if pub_utc is not None and obs_utc is not None and obs_utc < pub_utc:
                schema_errs.append("observed_before_publication")
        elif tk == "date_only":
            if isinstance(pub_raw, str) and len(pub_raw.strip()) >= 10 and is_valid_iso_date(pub_raw.strip()[:10]):
                date_only_date = pub_raw.strip()[:10]

        ann_id: str | None = None
        for ak in ("announcement_id", "notice_id", "event_id", "announcement_title"):
            av = row.get(ak)
            if isinstance(av, str) and av.strip():
                ann_id = av.strip()
                break
        te_start_day = str(row["start_day"]).strip() if isinstance(row.get("start_day"), str) and row["start_day"].strip() else None
        te_end_day = str(row["end_day"]).strip() if isinstance(row.get("end_day"), str) and row["end_day"].strip() else None
        if ds == "actions" and (not act_norm or not ann_id):
            schema_errs.append("missing_action_identity")
        if ds == "action_coverage" and (
            not act_norm or not is_valid_iso_date(te_start_day) or not is_valid_iso_date(te_end_day)
            or te_end_day != day_val or te_start_day > te_end_day
        ):
            schema_errs.append("invalid_action_window")
        if obs_utc is not None and ret_utc is not None and obs_utc > ret_utc:
            schema_errs.append("observation_after_retrieval")

        # Verify archived raw evidence inside the time-evidence package (in BOTH public & fixture modes)
        ev_path_raw = row.get("evidence_path")
        raw_ok = False
        raw_error: str | None = None
        ev_path_norm = ev_path_raw.replace("\\", "/") if isinstance(ev_path_raw, str) else ""
        if not isinstance(ev_path_raw, str) or not ev_path_norm.startswith("raw/") or ".." in Path(ev_path_norm).parts:
            raw_error = "invalid_raw_evidence_path"
        else:
            if ev_path_norm not in hashes_cache:
                try:
                    resolved = (dir_resolved / ev_path_norm).resolve(strict=True)
                    if resolved.is_relative_to(raw_root) and resolved.is_file():
                        hashes_cache[ev_path_norm] = sha256_file(resolved)
                    else:
                        hashes_cache[ev_path_norm] = None
                except (OSError, RuntimeError, ValueError):
                    hashes_cache[ev_path_norm] = None
            actual_raw_sha = hashes_cache[ev_path_norm]
            info = result.raw_files.setdefault(
                ev_path_norm,
                {"sha256": actual_raw_sha, "exists": actual_raw_sha is not None, "rows": 0, "matched_rows": 0},
            )
            info["rows"] += 1
            if actual_raw_sha is None:
                raw_error = "raw_evidence_unavailable"
            elif not is_valid_sha256(ev_sha) or actual_raw_sha != ev_sha:
                raw_error = "raw_evidence_digest_mismatch"
            else:
                raw_ok = True
                info["matched_rows"] += 1

        if raw_error is not None:
            failed += 1
            result.integrity_errors.append({
                "package": pkg_tag,
                "file": "time-evidence.jsonl",
                "line": line_no,
                "entity": code_val,
                "day": day_val,
                "code": raw_error,
                "detail": f"time-evidence.jsonl:{line_no} -> {ev_path_raw!r}",
            })

        if schema_errs:
            result.integrity_errors.append({
                "package": pkg_tag,
                "file": "time-evidence.jsonl",
                "line": line_no,
                "entity": code_val,
                "day": day_val,
                "code": "invalid_time_evidence_row",
                "detail": ",".join(schema_errs),
            })

        result.records.append(
            TimeEvidenceRecord(
                package_label=pkg_label,
                line=line_no,
                dataset=ds,
                raw_dataset=raw_ds,
                code=str(code_val or ""),
                day=str(day_val or ""),
                field=fld,
                raw_field=raw_fld,
                version_sha256=str(ver_sha or ""),
                action_type=act_norm,
                announcement_id=ann_id,
                start_day=te_start_day,
                end_day=te_end_day,
                source_url=str(src_url or ""),
                evidence_path=ev_path_norm,
                evidence_sha256=str(ev_sha or ""),
                retrieved_at=str(ret_raw or ""),
                retrieved_utc=ret_utc,
                published_at=pub_raw,
                published_utc=pub_utc,
                published_err=pub_err,
                date_only_date=date_only_date,
                observed_at=obs_raw,
                observed_utc=obs_utc,
                time_kind=tk,
                reason=str(reason_val or ""),
                raw_ok=raw_ok,
                raw_error=raw_error,
                schema_errors=schema_errs,
            )
        )

    result.checked_rows = checked
    result.unverified_rows = failed
    result.raw_status = "verified" if (checked > 0 and failed == 0) else ("empty" if checked == 0 else "unverified")
    return result


class TimeEvidenceIndex:
    """Strict business-key + `version_sha256` join index for `time-evidence.jsonl` packages.

    NEVER backfills by `(code, day)` alone; tracks unmatched and misbound records explicitly.
    """

    def __init__(self, packages: Sequence[TimeEvidencePackageResult]) -> None:
        self.packages = list(packages)
        self.all_records: list[TimeEvidenceRecord] = []
        self._by_exact: dict[tuple[str, str, str, str, str], list[TimeEvidenceRecord]] = defaultdict(list)
        self._by_bizkey: dict[tuple[str, str, str, str], list[TimeEvidenceRecord]] = defaultdict(list)
        self._matched_ids: set[tuple[str, int]] = set()
        self._misbound_reasons: dict[tuple[str, int], set[str]] = defaultdict(set)
        self._duplicate_ids: set[tuple[str, int]] = set()
        self._exact_bound_ids: set[tuple[str, int]] = set()
        self._conflict_ids: set[tuple[str, int]] = set()
        self._misbound_by_code_field: dict[tuple[str, str], set[tuple[str, int]]] = defaultdict(set)

        for pkg in self.packages:
            for rec in pkg.records:
                self.all_records.append(rec)
                if rec.dataset and rec.field and rec.code and rec.day:
                    self._by_bizkey[(rec.dataset, rec.code, rec.day, rec.field)].append(rec)
                    if is_valid_sha256(rec.version_sha256):
                        self._by_exact[(rec.dataset, rec.code, rec.day, rec.field, rec.version_sha256)].append(rec)

    @property
    def active(self) -> bool:
        return bool(self.packages)

    def resolve_for_row(
        self,
        dataset: str,
        code: str,
        day: str,
        field_name: str,
        version_sha256: object,
        *,
        action_type: str | None = None,
        announcement_id: str | None = None,
        announcement_title: str | None = None,
        source_url: str | None = None,
        start_day: str | None = None,
        end_day: str | None = None,
    ) -> TimeEvidenceResolution:
        ver = str(version_sha256 or "")
        candidates = self._by_exact.get((dataset, code, day, field_name, ver), []) if is_valid_sha256(ver) else []
        matched: list[TimeEvidenceRecord] = []
        for rec in candidates:
            if rec.action_type is not None and action_type is not None and rec.action_type != action_type:
                self._misbound_reasons[(rec.package_label, rec.line)].add("action_type_mismatch")
                self._misbound_by_code_field[(code, field_name)].add((rec.package_label, rec.line))
                continue
            if rec.start_day is not None and start_day is not None and rec.start_day != start_day:
                self._misbound_reasons[(rec.package_label, rec.line)].add("start_day_mismatch")
                self._misbound_by_code_field[(code, field_name)].add((rec.package_label, rec.line))
                continue
            if rec.end_day is not None and end_day is not None and rec.end_day != end_day:
                self._misbound_reasons[(rec.package_label, rec.line)].add("end_day_mismatch")
                self._misbound_by_code_field[(code, field_name)].add((rec.package_label, rec.line))
                continue
            if rec.announcement_id is not None:
                # An explicit identifier takes precedence. Never match a substring
                # of a date, a query parameter, or a different PDF filename.
                if announcement_id:
                    id_ok = rec.announcement_id == announcement_id
                else:
                    try:
                        filename = Path(urlsplit(source_url or "").path).stem
                    except ValueError:
                        filename = ""
                    id_ok = rec.announcement_id in (announcement_title, filename)
                if not id_ok:
                    self._misbound_reasons[(rec.package_label, rec.line)].add("announcement_id_mismatch")
                    self._misbound_by_code_field[(code, field_name)].add((rec.package_label, rec.line))
                    continue
            matched.append(rec)

        if not matched:
            # Check if business key had records with a DIFFERENT version_sha256 (misbinding anti-example)
            biz_recs = self._by_bizkey.get((dataset, code, day, field_name), [])
            misbound = False
            for brec in biz_recs:
                if brec.version_sha256 != ver:
                    misbound = True
                    self._misbound_reasons[(brec.package_label, brec.line)].add("version_sha256_mismatch")
                    self._misbound_by_code_field[(code, field_name)].add((brec.package_label, brec.line))
            return TimeEvidenceResolution(
                matched=False,
                status="unmatched",
                misbound_version_mismatch=misbound,
            )

        for rec in matched:
            self._matched_ids.add((rec.package_label, rec.line))

        # Deduplicate identical evidence rows deterministically (equivalent UTC instants count as identical)
        seen_sigs: set[tuple[Any, ...]] = set()
        dup_count = 0
        sorted_matched = sorted(
            matched,
            key=lambda r: (
                r.time_kind,
                r.published_utc.isoformat() if r.published_utc else "",
                str(r.published_at or ""),
                r.evidence_sha256,
                r.evidence_path,
                r.package_label,
                r.line,
            ),
        )
        for rec in sorted_matched:
            sig = (
                rec.time_kind,
                rec.published_utc.isoformat() if rec.published_utc else str(rec.published_at or ""),
                rec.observed_utc.isoformat() if rec.observed_utc else str(rec.observed_at or ""),
                rec.evidence_sha256,
                rec.raw_ok,
                rec.raw_error,
            )
            if sig in seen_sigs:
                dup_count += 1
                self._duplicate_ids.add((rec.package_label, rec.line))
            else:
                seen_sigs.add(sig)

        # 1. Raw evidence failures
        exact_recs = [r for r in sorted_matched if r.time_kind == "exact_publication"]
        bad_raw = [r for r in sorted_matched if not r.raw_ok]
        if any(not r.raw_ok for r in exact_recs) or len(bad_raw) == len(sorted_matched):
            first_bad = next((r for r in exact_recs if not r.raw_ok), bad_raw[0])
            cat = (
                "raw_evidence_mismatch"
                if first_bad.raw_error == "raw_evidence_digest_mismatch"
                else "missing_raw_evidence"
            )
            return TimeEvidenceResolution(
                matched=True,
                status="raw_error",
                time_kind=first_bad.time_kind,
                category=cat,
                reason=f"time_evidence:{first_bad.raw_error}:{first_bad.evidence_path}",
                evidence_path=first_bad.evidence_path,
                evidence_sha256=first_bad.evidence_sha256,
                matched_count=len(sorted_matched),
                duplicate_count=dup_count,
            )

        # 2. Schema errors on matched rows
        bad_schema = [r for r in sorted_matched if r.schema_errors]
        if bad_schema:
            return TimeEvidenceResolution(
                matched=True,
                status="invalid",
                time_kind=bad_schema[0].time_kind,
                category="insufficient_provenance",
                reason=f"invalid_time_evidence:{','.join(bad_schema[0].schema_errors)}",
                matched_count=len(sorted_matched),
                duplicate_count=dup_count,
            )

        # 3. Explicit conflict records
        if any(r.time_kind == "conflict" for r in sorted_matched):
            c_rec = next(r for r in sorted_matched if r.time_kind == "conflict")
            for r in sorted_matched:
                self._conflict_ids.add((r.package_label, r.line))
            return TimeEvidenceResolution(
                matched=True,
                status="conflict",
                time_kind="conflict",
                category="time_evidence_conflict",
                reason=f"time_evidence:conflict:{c_rec.reason}",
                evidence_path=c_rec.evidence_path,
                evidence_sha256=c_rec.evidence_sha256,
                matched_count=len(sorted_matched),
                duplicate_count=dup_count,
            )

        # 4. Exact publication records
        if exact_recs:
            invalid_ts = [r for r in exact_recs if r.published_err or r.published_utc is None]
            if invalid_ts:
                bad = invalid_ts[0]
                return TimeEvidenceResolution(
                    matched=True,
                    status="invalid_exact_timestamp",
                    time_kind="exact_publication",
                    category="announcement_without_time_or_tz",
                    reason=f"time_evidence:invalid_published_at:{bad.published_err}",
                    evidence_path=bad.evidence_path,
                    evidence_sha256=bad.evidence_sha256,
                    matched_count=len(sorted_matched),
                    duplicate_count=dup_count,
                )
            distinct_utc = sorted({r.published_utc for r in exact_recs if r.published_utc is not None})
            if len(distinct_utc) > 1:
                for r in exact_recs:
                    self._conflict_ids.add((r.package_label, r.line))
                return TimeEvidenceResolution(
                    matched=True,
                    status="conflict",
                    time_kind="conflict",
                    category="time_evidence_conflict",
                    reason=f"conflicting_exact_publication_timestamps({distinct_utc[0].isoformat()}!={distinct_utc[-1].isoformat()})",
                    matched_count=len(sorted_matched),
                    duplicate_count=dup_count,
                )
            pub_utc = distinct_utc[0]
            pub_bj_day = pub_utc.astimezone(TZ_BEIJING).date().isoformat()
            for r in sorted_matched:
                if r.time_kind == "date_only" and r.date_only_date and r.date_only_date != pub_bj_day:
                    self._conflict_ids.add((r.package_label, r.line))
                    return TimeEvidenceResolution(
                        matched=True,
                        status="conflict",
                        time_kind="conflict",
                        category="time_evidence_conflict",
                        reason=f"exact_publication_conflicts_with_date_only({pub_bj_day}!={r.date_only_date})",
                        matched_count=len(sorted_matched),
                        duplicate_count=dup_count,
                    )
                if r.time_kind == "observed_only" and r.observed_utc is not None and r.observed_utc < pub_utc:
                    self._conflict_ids.add((r.package_label, r.line))
                    return TimeEvidenceResolution(
                        matched=True,
                        status="conflict",
                        time_kind="conflict",
                        category="time_evidence_conflict",
                        reason=f"observed_at_before_published_at({r.observed_utc.isoformat()}<{pub_utc.isoformat()})",
                        matched_count=len(sorted_matched),
                        duplicate_count=dup_count,
                    )
            future_ret = [r for r in exact_recs if r.retrieved_utc is not None and pub_utc > r.retrieved_utc]
            if future_ret:
                frec = future_ret[0]
                return TimeEvidenceResolution(
                    matched=True,
                    status="future_after_retrieved",
                    time_kind="exact_publication",
                    category="future_available_at",
                    reason=f"time_evidence:published_at_after_retrieved_at({frec.published_at}>{frec.retrieved_at})",
                    published_at=str(frec.published_at),
                    published_utc=pub_utc,
                    retrieved_utc=frec.retrieved_utc,
                    evidence_path=frec.evidence_path,
                    evidence_sha256=frec.evidence_sha256,
                    matched_count=len(sorted_matched),
                    duplicate_count=dup_count,
                )
            chosen = exact_recs[0]
            for r in exact_recs:
                self._exact_bound_ids.add((r.package_label, r.line))
            return TimeEvidenceResolution(
                matched=True,
                status="exact_publication",
                time_kind="exact_publication",
                category="ok",
                reason=chosen.reason,
                published_at=str(chosen.published_at),
                published_utc=pub_utc,
                observed_utc=chosen.observed_utc,
                retrieved_utc=chosen.retrieved_utc,
                evidence_path=chosen.evidence_path,
                evidence_sha256=chosen.evidence_sha256,
                matched_count=len(sorted_matched),
                duplicate_count=dup_count,
            )

        # 5. Non-exact records (date_only / observed_only / unknown) -> NEVER populate historical available_at
        for kind, cat in (
            ("date_only", "announcement_without_time_or_tz"),
            ("observed_only", "unknown_available_at"),
            ("unknown", "unknown_available_at"),
        ):
            k_recs = [r for r in sorted_matched if r.time_kind == kind]
            if k_recs:
                chosen = k_recs[0]
                return TimeEvidenceResolution(
                    matched=True,
                    status=kind,
                    time_kind=kind,
                    category=cat,
                    reason=f"time_evidence:{kind}:{chosen.reason}",
                    observed_utc=chosen.observed_utc,
                    retrieved_utc=chosen.retrieved_utc,
                    evidence_path=chosen.evidence_path,
                    evidence_sha256=chosen.evidence_sha256,
                    matched_count=len(sorted_matched),
                    duplicate_count=dup_count,
                )

        return TimeEvidenceResolution(matched=True, status="unknown", time_kind="unknown", category="unknown_available_at")

    def misbound_count_for(self, code: str, field_name: str) -> int:
        return len(self._misbound_by_code_field.get((code, field_name), set()))

    def build_summary(self) -> dict[str, Any]:
        by_kind: dict[str, int] = defaultdict(int)
        by_ds_field: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        unmatched_rows: list[dict[str, object]] = []
        misbound_version_rows = 0
        raw_error_rows = 0
        schema_error_rows = 0

        for rec in sorted(
            self.all_records,
            key=lambda r: (r.dataset or r.raw_dataset, r.code, r.day, r.field or r.raw_field, r.version_sha256, r.package_label, r.line),
        ):
            rid = (rec.package_label, rec.line)
            by_kind[rec.time_kind or "invalid"] += 1
            ds_key = f"{rec.dataset or rec.raw_dataset}.{rec.field or rec.raw_field}"
            by_ds_field[ds_key]["total"] += 1
            by_ds_field[ds_key][rec.time_kind or "invalid"] += 1
            if not rec.raw_ok:
                raw_error_rows += 1
            if rec.schema_errors:
                schema_error_rows += 1
            if rid in self._matched_ids:
                by_ds_field[ds_key]["matched"] += 1
                if rid in self._exact_bound_ids:
                    by_ds_field[ds_key]["exact_bound"] += 1
            else:
                reasons = sorted(self._misbound_reasons.get(rid, set()))
                if not reasons:
                    reasons = ["business_key_not_found"]
                if "version_sha256_mismatch" in reasons:
                    misbound_version_rows += 1
                unmatched_rows.append({
                    "package": rec.package_label,
                    "line": rec.line,
                    "dataset": rec.dataset or rec.raw_dataset,
                    "code": rec.code,
                    "day": rec.day,
                    "field": rec.field or rec.raw_field,
                    "version_sha256": rec.version_sha256,
                    "time_kind": rec.time_kind,
                    "reason": ",".join(reasons),
                })

        return {
            "enabled": self.active,
            "packages": [
                {
                    "label": p.label,
                    "directory": str(p.directory),
                    "mode": p.mode,
                    "rows": len(p.records),
                    "raw_status": p.raw_status,
                    "checked_rows": p.checked_rows,
                    "unverified_rows": p.unverified_rows,
                    "integrity_errors": len(p.integrity_errors),
                    "declared_failures": len(p.declared_failures),
                }
                for p in self.packages
            ],
            "total_rows": len(self.all_records),
            "matched_rows": len(self._matched_ids),
            "exact_publication_bound_rows": len(self._exact_bound_ids),
            "unmatched_rows": len(unmatched_rows),
            "misbound_version_sha256_rows": misbound_version_rows,
            "duplicate_rows": len(self._duplicate_ids),
            "conflict_rows": len(self._conflict_ids),
            "raw_error_rows": raw_error_rows,
            "schema_error_rows": schema_error_rows,
            "by_time_kind": dict(sorted(by_kind.items())),
            "by_dataset_field": {k: dict(sorted(v.items())) for k, v in sorted(by_ds_field.items())},
            "unmatched_samples": unmatched_rows[:50],
        }


_STRUCTURAL_PROV_BLOCKERS = frozenset({
    "invalid_schema_version",
    "missing_source",
    "missing_source_url",
    "fixture_source_in_non_fixture_mode",
    "missing_or_invalid_evidence_sha256",
})


def _apply_time_evidence_to_provenance(
    row: Mapping[str, Any],
    base_prov: ProvenanceCheck,
    te_res: TimeEvidenceResolution | None,
    *,
    observation_day: str | None = None,
    row_raw_error: str | None = None,
) -> tuple[ProvenanceCheck, str | None]:
    """Combine base row provenance with strictly-bound `time-evidence.jsonl` resolution."""
    base_avail_str = str(row.get("available_at")) if row.get("available_at") is not None else None
    if row_raw_error is not None:
        cat = "raw_evidence_mismatch" if row_raw_error == "raw_evidence_digest_mismatch" else "missing_raw_evidence"
        return (
            ProvenanceCheck(
                ok=False,
                available_utc=None,
                retrieved_utc=base_prov.retrieved_utc,
                issues=[cat, row_raw_error, *base_prov.issues],
            ),
            None,
        )

    if te_res is None or not te_res.matched:
        if te_res is not None and te_res.misbound_version_mismatch and not base_prov.ok:
            return (
                ProvenanceCheck(
                    ok=False,
                    available_utc=base_prov.available_utc,
                    retrieved_utc=base_prov.retrieved_utc,
                    issues=[*base_prov.issues, "misbound_time_evidence_version_sha256_mismatch"],
                ),
                base_avail_str,
            )
        return base_prov, base_avail_str

    structural_issues = [
        iss for iss in base_prov.issues
        if iss in _STRUCTURAL_PROV_BLOCKERS or iss.startswith("invalid_retrieved_at:")
    ]

    if te_res.status == "raw_error":
        return (
            ProvenanceCheck(
                ok=False,
                available_utc=None,
                retrieved_utc=base_prov.retrieved_utc,
                issues=[te_res.category or "missing_raw_evidence", te_res.reason, *structural_issues],
            ),
            None,
        )
    if te_res.status == "conflict":
        return (
            ProvenanceCheck(
                ok=False,
                available_utc=None,
                retrieved_utc=base_prov.retrieved_utc,
                issues=["time_evidence_conflict", te_res.reason, *structural_issues],
            ),
            None,
        )
    if te_res.status == "invalid":
        return (
            ProvenanceCheck(
                ok=False,
                available_utc=None,
                retrieved_utc=base_prov.retrieved_utc,
                issues=["invalid_time_evidence", te_res.reason, *structural_issues],
            ),
            None,
        )
    if te_res.status == "future_after_retrieved":
        return (
            ProvenanceCheck(
                ok=False,
                available_utc=te_res.published_utc,
                retrieved_utc=te_res.retrieved_utc or base_prov.retrieved_utc,
                issues=["future_available_at_after_retrieved", te_res.reason, *structural_issues],
            ),
            te_res.published_at,
        )
    if te_res.status in ("invalid_exact_timestamp", "date_only"):
        return (
            ProvenanceCheck(
                ok=False,
                available_utc=None,
                retrieved_utc=base_prov.retrieved_utc,
                issues=["announcement_date_without_time", te_res.reason, *structural_issues],
            ),
            None,
        )
    if te_res.status in ("observed_only", "unknown"):
        if base_prov.ok and base_prov.available_utc is not None:
            if te_res.status == "observed_only" and te_res.observed_utc is not None and te_res.observed_utc < base_prov.available_utc:
                return (
                    ProvenanceCheck(
                        ok=False,
                        available_utc=None,
                        retrieved_utc=base_prov.retrieved_utc,
                        issues=["time_evidence_conflict", "observed_at_before_row_available_at", *structural_issues],
                    ),
                    None,
                )
            return base_prov, base_avail_str
        return (
            ProvenanceCheck(
                ok=False,
                available_utc=None,
                retrieved_utc=base_prov.retrieved_utc,
                issues=["unknown_available_at", te_res.reason, *structural_issues],
            ),
            None,
        )

    # te_res.status == "exact_publication"
    if base_prov.available_utc is not None and te_res.published_utc is not None and base_prov.available_utc != te_res.published_utc:
        return (
            ProvenanceCheck(
                ok=False,
                available_utc=None,
                retrieved_utc=base_prov.retrieved_utc,
                issues=[
                    "time_evidence_conflict",
                    f"time_evidence_conflicts_with_row_available_at({te_res.published_utc.isoformat()}!={base_prov.available_utc.isoformat()})",
                    *structural_issues,
                ],
            ),
            None,
        )

    issues = list(structural_issues)
    # The original version and the publication evidence are fetched separately.
    # A later evidence download must not mask a contradictory original timestamp.
    if (base_prov.retrieved_utc is not None and te_res.published_utc is not None
            and te_res.published_utc > base_prov.retrieved_utc):
        issues.append("future_available_at_after_retrieved")
    if observation_day is not None and is_valid_iso_date(observation_day) and te_res.published_utc is not None:
        local_day = te_res.published_utc.astimezone(TZ_BEIJING).date().isoformat()
        if local_day < observation_day:
            issues.append("available_before_observation_day")
    if row.get("revised_at") is not None:
        rev_utc, rev_err = parse_aware_timestamp(row.get("revised_at"))
        if rev_err or rev_utc is None:
            issues.append(f"invalid_revised_at:{rev_err}")
        elif te_res.published_utc is not None and rev_utc > te_res.published_utc:
            issues.append("revised_at_after_available_at")

    return (
        ProvenanceCheck(
            ok=(len(issues) == 0 and te_res.published_utc is not None),
            available_utc=te_res.published_utc,
            retrieved_utc=te_res.retrieved_utc or base_prov.retrieved_utc,
            issues=issues,
        ),
        te_res.published_at,
    )


@dataclass
class ProvenanceCheck:
    ok: bool
    available_utc: datetime | None
    retrieved_utc: datetime | None
    issues: list[str]


def check_row_provenance(
    row: Mapping[str, Any],
    *,
    mode: str | None,
    observation_day: str | None = None,
) -> ProvenanceCheck:
    """Validate common JSONL provenance & temporal fields without ever guessing missing timestamps."""
    issues: list[str] = []
    if type(row.get("schema_version")) is not int or row.get("schema_version") != SCHEMA_VERSION:
        issues.append("invalid_schema_version")

    source = row.get("source")
    source_url = row.get("source_url")
    if not isinstance(source, str) or not source.strip():
        issues.append("missing_source")
    if not isinstance(source_url, str) or not source_url.strip():
        issues.append("missing_source_url")

    if mode is not None and mode != "fixture":
        if (isinstance(source_url, str) and source_url.strip().lower().startswith("fixture://")) or (
            isinstance(source, str) and source.strip().lower().startswith("fixture://")
        ):
            issues.append("fixture_source_in_non_fixture_mode")

    if not is_valid_sha256(row.get("evidence_sha256")):
        issues.append("missing_or_invalid_evidence_sha256")

    retrieved_utc, ret_err = parse_aware_timestamp(row.get("retrieved_at"))
    if ret_err or retrieved_utc is None:
        issues.append(f"invalid_retrieved_at:{ret_err}")

    avail_utc, avail_err = parse_aware_timestamp(row.get("available_at"))
    if avail_err or avail_utc is None:
        issues.append(avail_err or "unknown_available_at")
    else:
        if retrieved_utc is not None and avail_utc > retrieved_utc:
            issues.append("future_available_at_after_retrieved")
        if observation_day is not None and is_valid_iso_date(observation_day):
            local_day = avail_utc.astimezone(TZ_BEIJING).date().isoformat()
            if local_day < observation_day:
                issues.append("available_before_observation_day")

    if row.get("revised_at") is not None:
        rev_utc, rev_err = parse_aware_timestamp(row.get("revised_at"))
        if rev_err or rev_utc is None:
            issues.append(f"invalid_revised_at:{rev_err}")
        elif avail_utc is not None and rev_utc > avail_utc:
            issues.append("revised_at_after_available_at")

    return ProvenanceCheck(
        ok=(len(issues) == 0),
        available_utc=avail_utc,
        retrieved_utc=retrieved_utc,
        issues=issues,
    )


def _date_range(start_day: str, end_day: str) -> list[str]:
    d0 = date.fromisoformat(start_day)
    d1 = date.fromisoformat(end_day)
    if d1 < d0:
        return []
    return [(d0 + timedelta(days=i)).isoformat() for i in range((d1 - d0).days + 1)]


def _extract_field_value(field_name: str, row: Mapping[str, Any]) -> tuple[Any, list[str]]:
    """Validate and extract the canonical comparable value for a single daily field."""
    errs: list[str] = []
    if field_name == "ohlcv":
        vals = {}
        for k in ("open", "high", "low", "close", "volume"):
            v = row.get(k)
            if not is_positive_number(v):
                errs.append(f"invalid_{k}")
            else:
                vals[k] = float(v)
        if not errs:
            if not (vals["low"] <= min(vals["open"], vals["close"]) <= max(vals["open"], vals["close"]) <= vals["high"]):
                errs.append("invalid_ohlc_ordering")
        if errs:
            return None, errs
        return (vals["open"], vals["high"], vals["low"], vals["close"], vals["volume"]), []

    if field_name == "amount":
        amt = row.get("amount")
        if not is_positive_number(amt):
            return None, ["missing_or_invalid_amount"]
        # Sanity check unit alignment when OHLCV is also present (catches 100x lots / 10000x wan-yuan errors).
        if all(is_positive_number(row.get(k)) for k in ("low", "high", "volume")):
            vwap = float(amt) / float(row["volume"])
            low = float(row["low"])
            high = float(row["high"])
            if vwap < low * 0.8 or vwap > high * 1.2:
                return None, ["unit_mismatch_amount_vs_price_volume"]
        return float(amt), []

    if field_name == "shares":
        sh = row.get("shares")
        if not is_positive_number(sh):
            return None, ["missing_or_invalid_shares"]
        return float(sh), []

    if field_name == "unit_nav":
        nv = row.get("unit_nav")
        if not is_positive_number(nv):
            return None, ["missing_or_invalid_unit_nav"]
        return float(nv), []

    if field_name == "cum_nav":
        cnv = row.get("cum_nav")
        if not is_positive_number(cnv):
            return None, ["missing_or_invalid_cum_nav"]
        return float(cnv), []

    raise ValueError(f"Unsupported daily field: {field_name}")


def _values_equal(field_name: str, a: Any, b: Any) -> bool:
    if field_name == "ohlcv":
        return all(math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-12) for x, y in zip(a, b))
    return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-12)


@dataclass
class PitResolution:
    pit_ok: bool
    observed_valid_value: bool
    category: str
    reason: str
    selected_value: Any
    selected_available_at: str | None
    selected_evidence_sha256: str | None
    observed_versions: int
    visible_versions: int
    later_revisions: int
    superseded_versions: int
    earliest_available_at: str | None
    latest_available_at: str | None
    conflict_values: list[Any] = field(default_factory=list)
    time_evidence_matched: bool = False
    time_evidence_kind: str | None = None
    misbound_time_evidence: bool = False
    pit_ok_without_time_evidence: bool | None = None


def resolve_pit_versions(
    field_name: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    day: str,
    cutoff_utc: datetime | None,
    mode: str | None,
    dataset: str | None = None,
    code: str | None = None,
    time_evidence_index: TimeEvidenceIndex | None = None,
    row_raw_errors: Mapping[tuple[str, int], str] | None = None,
    input_filename: str | None = None,
) -> PitResolution:
    """Resolve what version of `(code, day, field_name)` was verifiably visible at `cutoff_utc`.

    Core invariants:
    - Future or post-cutoff revisions NEVER alter the result at an earlier `cutoff_utc`.
    - Different values with the exact same latest visible `available_at` fail with `same_timestamp_conflict`.
    - Unknown, date-only, naive, or future-after-retrieved timestamps are never accepted.
    - When `time_evidence_index` is supplied, binds strictly by `(dataset, code, day, field, version_sha256)`.
    - Input order never alters the selected value, timestamp, or diagnostic outcome.
    """
    if not rows:
        return PitResolution(
            pit_ok=False,
            observed_valid_value=False,
            category="missing_observation",
            reason="no_rows_for_business_key",
            selected_value=None,
            selected_available_at=None,
            selected_evidence_sha256=None,
            observed_versions=0,
            visible_versions=0,
            later_revisions=0,
            superseded_versions=0,
            earliest_available_at=None,
            latest_available_at=None,
            pit_ok_without_time_evidence=False,
        )

    valid_value_entries: list[tuple[Any, Mapping[str, Any], ProvenanceCheck, str | None, TimeEvidenceResolution | None]] = []
    base_entries: list[tuple[Any, Mapping[str, Any], ProvenanceCheck]] = []
    value_errors: list[str] = []
    any_te_matched = False
    te_kinds_seen: list[str] = []
    any_misbound = False

    for row in rows:
        val, v_errs = _extract_field_value(field_name, row)
        if v_errs:
            value_errors.extend(v_errs)
            continue
        base_prov = check_row_provenance(row, mode=mode, observation_day=day)
        base_entries.append((val, row, base_prov))
        line_no = row.get("_line")
        raw_err = (
            row_raw_errors.get((input_filename, int(line_no)))
            if row_raw_errors and input_filename and isinstance(line_no, int)
            else None
        )
        te_res: TimeEvidenceResolution | None = None
        if time_evidence_index is not None and time_evidence_index.active and dataset and code:
            te_res = time_evidence_index.resolve_for_row(
                dataset,
                code,
                day,
                field_name,
                row.get("evidence_sha256"),
            )
            if te_res.matched:
                any_te_matched = True
                if te_res.time_kind:
                    te_kinds_seen.append(te_res.time_kind)
            if te_res.misbound_version_mismatch:
                any_misbound = True
        eff_prov, eff_avail_str = _apply_time_evidence_to_provenance(
            row,
            base_prov,
            te_res,
            observation_day=day,
            row_raw_error=raw_err,
        )
        valid_value_entries.append((val, row, eff_prov, eff_avail_str, te_res))

    # Determine whether base rows alone (without time-evidence) would have passed PIT
    pit_ok_base: bool | None = None
    if time_evidence_index is not None and time_evidence_index.active:
        if cutoff_utc is None or not base_entries:
            pit_ok_base = False
        else:
            base_vis = [e for e in base_entries if e[2].ok and e[2].available_utc is not None and e[2].available_utc <= cutoff_utc]
            if not base_vis:
                pit_ok_base = False
            else:
                b_max = max(e[2].available_utc for e in base_vis if e[2].available_utc is not None)
                b_latest = [e for e in base_vis if e[2].available_utc == b_max]
                b_distinct: list[Any] = []
                for bv, _, _ in b_latest:
                    if not any(_values_equal(field_name, bv, ex) for ex in b_distinct):
                        b_distinct.append(bv)
                pit_ok_base = (len(b_distinct) == 1)

    primary_te_kind = sorted(set(te_kinds_seen))[0] if te_kinds_seen else None
    if "exact_publication" in te_kinds_seen:
        primary_te_kind = "exact_publication"
    elif "conflict" in te_kinds_seen:
        primary_te_kind = "conflict"

    if not valid_value_entries:
        return PitResolution(
            pit_ok=False,
            observed_valid_value=False,
            category="invalid_or_null_field_value",
            reason=",".join(sorted(set(value_errors))) or "invalid_field_value",
            selected_value=None,
            selected_available_at=None,
            selected_evidence_sha256=None,
            observed_versions=len(rows),
            visible_versions=0,
            later_revisions=0,
            superseded_versions=0,
            earliest_available_at=None,
            latest_available_at=None,
            time_evidence_matched=any_te_matched,
            time_evidence_kind=primary_te_kind,
            misbound_time_evidence=any_misbound,
            pit_ok_without_time_evidence=False,
        )

    avail_stamps = [
        (prov.available_utc, str(eff_avail_str))
        for _, _, prov, eff_avail_str, _ in valid_value_entries
        if prov.available_utc is not None and eff_avail_str is not None
    ]
    earliest_avail = min(avail_stamps, key=lambda x: (x[0], x[1]))[1] if avail_stamps else None
    latest_avail = max(avail_stamps, key=lambda x: (x[0], x[1]))[1] if avail_stamps else None

    if cutoff_utc is None:
        return PitResolution(
            pit_ok=False,
            observed_valid_value=True,
            category="missing_cutoff",
            reason="no_cutoff_specified_for_day",
            selected_value=None,
            selected_available_at=None,
            selected_evidence_sha256=None,
            observed_versions=len(valid_value_entries),
            visible_versions=0,
            later_revisions=0,
            superseded_versions=0,
            earliest_available_at=earliest_avail,
            latest_available_at=latest_avail,
            time_evidence_matched=any_te_matched,
            time_evidence_kind=primary_te_kind,
            misbound_time_evidence=any_misbound,
            pit_ok_without_time_evidence=pit_ok_base,
        )

    visible: list[tuple[Any, Mapping[str, Any], ProvenanceCheck, str | None, TimeEvidenceResolution | None]] = []
    late: list[tuple[Any, Mapping[str, Any], ProvenanceCheck, str | None, TimeEvidenceResolution | None]] = []
    bad_prov: list[tuple[Any, Mapping[str, Any], ProvenanceCheck, str | None, TimeEvidenceResolution | None]] = []

    for entry in valid_value_entries:
        _, _, prov, _, _ = entry
        if not prov.ok or prov.available_utc is None:
            bad_prov.append(entry)
        elif prov.available_utc <= cutoff_utc:
            visible.append(entry)
        else:
            late.append(entry)

    if not visible:
        # Diagnose primary reason clearly (raw tampering/missing & time-evidence conflicts first)
        all_bad_issues = [issue for _, _, p, _, _ in bad_prov for issue in p.issues]
        has_raw_mismatch = "raw_evidence_mismatch" in all_bad_issues or "raw_evidence_digest_mismatch" in all_bad_issues
        has_missing_raw = "missing_raw_evidence" in all_bad_issues or "raw_evidence_unavailable" in all_bad_issues or "invalid_raw_evidence_path" in all_bad_issues
        has_te_conflict = "time_evidence_conflict" in all_bad_issues
        has_future_after_ret = "future_available_at_after_retrieved" in all_bad_issues
        has_future_after_cutoff = any(
            p.available_utc is not None and p.available_utc > cutoff_utc
            for _, _, p, _, _ in valid_value_entries
        )
        if has_raw_mismatch:
            category = "raw_evidence_mismatch"
            reason = ",".join(sorted(set(all_bad_issues)))
        elif has_missing_raw:
            category = "missing_raw_evidence"
            reason = ",".join(sorted(set(all_bad_issues)))
        elif has_te_conflict:
            category = "time_evidence_conflict"
            reason = ",".join(sorted(set(all_bad_issues)))
        elif has_future_after_ret or (late and any(p.available_utc.year > cutoff_utc.year for _, _, p, _, _ in late if p.available_utc)):
            category = "future_available_at"
            reasons = []
            if has_future_after_ret:
                reasons.append("available_at_after_retrieved_at")
            if has_future_after_cutoff:
                reasons.append("available_at_after_cutoff")
            reason = ";".join(reasons)
        elif late:
            category = "late_after_cutoff"
            reason = f"earliest_valid_available_at_after_cutoff({min(p.available_utc for _, _, p, _, _ in late if p.available_utc).isoformat()}>{cutoff_utc.isoformat()})"
        elif "announcement_date_without_time" in all_bad_issues or "naive_timestamp_without_tz" in all_bad_issues:
            category = "announcement_without_time_or_tz"
            reason = ",".join(sorted(set(all_bad_issues)))
        elif "unknown_available_at" in all_bad_issues:
            # Check unversioned value conflicts among unknown-time rows too
            uniq_vals = []
            for v, _, _, _, _ in bad_prov:
                if not any(_values_equal(field_name, v, u) for u in uniq_vals):
                    uniq_vals.append(v)
            if len(uniq_vals) > 1:
                category = "same_timestamp_conflict"
                reason = "unversioned_conflicting_values_with_unknown_available_at"
            else:
                category = "unknown_available_at"
                reason = ",".join(sorted(set(all_bad_issues)))
        else:
            category = "insufficient_provenance"
            reason = ",".join(sorted(set(all_bad_issues))) or "unverified_provenance"

        return PitResolution(
            pit_ok=False,
            observed_valid_value=True,
            category=category,
            reason=reason,
            selected_value=None,
            selected_available_at=None,
            selected_evidence_sha256=None,
            observed_versions=len(valid_value_entries),
            visible_versions=0,
            later_revisions=len(late),
            superseded_versions=0,
            earliest_available_at=earliest_avail,
            latest_available_at=latest_avail,
            time_evidence_matched=any_te_matched,
            time_evidence_kind=primary_te_kind,
            misbound_time_evidence=any_misbound,
            pit_ok_without_time_evidence=pit_ok_base,
        )

    max_avail = max(p.available_utc for _, _, p, _, _ in visible if p.available_utc is not None)
    latest_visible = sorted(
        (e for e in visible if e[2].available_utc == max_avail),
        key=lambda e: (
            str(e[1].get("evidence_sha256") or ""),
            str(e[3] or ""),
            str(e[1].get("source_url") or ""),
        ),
    )
    distinct_latest: list[Any] = []
    for val, _, _, _, _ in latest_visible:
        if not any(_values_equal(field_name, val, existing) for existing in distinct_latest):
            distinct_latest.append(val)

    if len(distinct_latest) > 1:
        return PitResolution(
            pit_ok=False,
            observed_valid_value=True,
            category="same_timestamp_conflict",
            reason=f"conflicting_values_at_same_available_at({max_avail.isoformat()})",
            selected_value=None,
            selected_available_at=str(latest_visible[0][3]),
            selected_evidence_sha256=None,
            observed_versions=len(valid_value_entries),
            visible_versions=len(visible),
            later_revisions=len(late),
            superseded_versions=len(visible) - len(latest_visible),
            earliest_available_at=earliest_avail,
            latest_available_at=latest_avail,
            conflict_values=distinct_latest,
            time_evidence_matched=any_te_matched,
            time_evidence_kind=primary_te_kind,
            misbound_time_evidence=any_misbound,
            pit_ok_without_time_evidence=pit_ok_base,
        )

    chosen_val, chosen_row, _, chosen_avail_str, _ = latest_visible[0]
    return PitResolution(
        pit_ok=True,
        observed_valid_value=True,
        category="ok",
        reason="visible_at_cutoff",
        selected_value=chosen_val,
        selected_available_at=str(chosen_avail_str),
        selected_evidence_sha256=str(chosen_row.get("evidence_sha256")),
        observed_versions=len(valid_value_entries),
        visible_versions=len(visible),
        later_revisions=len(late),
        superseded_versions=len(visible) - len(latest_visible),
        earliest_available_at=earliest_avail,
        latest_available_at=latest_avail,
        time_evidence_matched=any_te_matched,
        time_evidence_kind=primary_te_kind,
        misbound_time_evidence=any_misbound,
        pit_ok_without_time_evidence=pit_ok_base,
    )


def _compare_calendar_with_official(sessions_by_exchange: Mapping[str, Mapping[str, bool]]) -> dict[str, object]:
    """Compare verified calendar dates in 2025-2026+ against `etf_monitor.calendar.official_days`."""
    official = official_days()
    checked_years = sorted(official.keys())
    comparisons: dict[str, dict[str, object]] = {}
    for exch, day_map in sorted(sessions_by_exchange.items()):
        mismatches: list[dict[str, object]] = []
        matched = 0
        for day_str, is_open in sorted(day_map.items()):
            d = date.fromisoformat(day_str)
            if d.year not in official:
                continue
            expected_open = (d.weekday() < 5) and (d not in official[d.year])
            if is_open != expected_open:
                mismatches.append({
                    "day": day_str,
                    "calendar_is_open": is_open,
                    "official_is_open": expected_open,
                })
            else:
                matched += 1
        comparisons[exch] = {
            "official_years_available": checked_years,
            "compared_days": matched + len(mismatches),
            "matched_days": matched,
            "mismatches": mismatches,
        }
    return comparisons


def _analyze_review_manifest(review_manifest_path: Path | None) -> dict[str, object]:
    """Dynamically compare `review-20261229/manifest.json` against `etf_monitor.calendar.official_days`.

    Never hardcodes 242 / 236 / 239 as conclusions; computes them dynamically from the files.
    """
    if review_manifest_path is None or not review_manifest_path.is_file():
        return {"present": False, "path": str(review_manifest_path) if review_manifest_path else None}

    raw = json.loads(review_manifest_path.read_text(encoding="utf-8"))
    official = official_days()

    def count_official_open(start_s: str, end_s: str) -> dict[str, object]:
        d0 = date.fromisoformat(start_s)
        d1 = date.fromisoformat(end_s)
        checked_years: list[int] = []
        unverified_years: list[int] = []
        open_days: list[str] = []
        for yr in range(d0.year, d1.year + 1):
            if yr not in official:
                unverified_years.append(yr)
                continue
            checked_years.append(yr)
            first = max(d0, date(yr, 1, 1))
            last = min(d1, date(yr, 12, 31))
            cur = first
            while cur <= last:
                if cur.weekday() < 5 and cur not in official[yr]:
                    open_days.append(cur.isoformat())
                cur += timedelta(days=1)
        return {
            "checked_years": checked_years,
            "unverified_years": unverified_years,
            "computed_open_sessions": len(open_days),
        }

    cal_diag = raw.get("calendar_diagnostics", {})
    hist = cal_diag.get("historical", {})
    stress = cal_diag.get("stress", {})

    hist_recomputed = (
        count_official_open(hist["from"], hist["through"])
        if is_valid_iso_date(hist.get("from")) and is_valid_iso_date(hist.get("through"))
        else {}
    )
    stress_recomputed = (
        count_official_open(stress["from"], stress["through"])
        if is_valid_iso_date(stress.get("from")) and is_valid_iso_date(stress.get("through"))
        else {}
    )

    expected_hist_sha = q.EXPECTED_INPUT_SHA256.get("history.sqlite")
    actual_hist_sha = raw.get("source_sha256")
    return {
        "present": True,
        "path": str(review_manifest_path),
        "matches_registered_history": bool(raw.get("matches_registered_history", False)),
        "expected_registered_history_sha256": expected_hist_sha,
        "review_source_sha256": actual_hist_sha,
        "preregistered_input_hash_mismatch": (actual_hist_sha != expected_hist_sha),
        "review_through": raw.get("through"),
        "historical": {
            "from": hist.get("from"),
            "through": hist.get("through"),
            "manifest_expected_sessions": hist.get("expected_sessions_in_checked_years"),
            "manifest_reference_sessions": hist.get("reference_sessions"),
            "manifest_checked_years": hist.get("checked_years"),
            "manifest_unverified_years": hist.get("unverified_years"),
            "recomputed_from_official_calendar": hist_recomputed,
            "matches_recomputed": hist.get("expected_sessions_in_checked_years")
            == hist_recomputed.get("computed_open_sessions"),
        },
        "stress": {
            "from": stress.get("from"),
            "through": stress.get("through"),
            "manifest_expected_sessions": stress.get("expected_sessions_in_checked_years"),
            "manifest_reference_sessions": stress.get("reference_sessions"),
            "manifest_missing_reference_dates": stress.get("missing_reference_dates"),
            "recomputed_from_official_calendar": stress_recomputed,
            "matches_recomputed": stress.get("expected_sessions_in_checked_years")
            == stress_recomputed.get("computed_open_sessions"),
        },
    }


def _apply_delay_nav_overlay(
    nav_rows: list[dict[str, Any]],
    delay_specs: Sequence[str],
) -> tuple[list[dict[str, Any]], list[dict[str, object]]]:
    """Non-destructively overlay delayed `available_at` onto in-memory nav rows for scenario testing."""
    if not delay_specs:
        return nav_rows, []
    applied: list[dict[str, object]] = []
    cloned = [dict(r) for r in nav_rows]
    for spec in delay_specs:
        parts = spec.split(":", 2)
        if len(parts) != 3:
            raise ValueError(f"Invalid --delay-nav spec (expected CODE:DAY:AVAILABLE_AT): {spec!r}")
        code, day, new_avail = parts
        dt_utc, err = parse_aware_timestamp(new_avail)
        if err or dt_utc is None:
            raise ValueError(f"Invalid timestamp in --delay-nav {spec!r}: {err}")
        matched = 0
        for row in cloned:
            if row.get("code") == code and row.get("day") == day:
                old_avail = row.get("available_at")
                row["available_at"] = new_avail
                # Ensure retrieved_at is not earlier than overlaid available_at for clean late-delivery simulation
                ret_utc, _ = parse_aware_timestamp(row.get("retrieved_at"))
                if ret_utc is not None and dt_utc > ret_utc:
                    row["retrieved_at"] = new_avail
                matched += 1
                applied.append({
                    "code": code,
                    "day": day,
                    "original_available_at": old_avail,
                    "overlaid_available_at": new_avail,
                })
        if matched == 0:
            applied.append({
                "code": code,
                "day": day,
                "original_available_at": None,
                "overlaid_available_at": new_avail,
                "warning": "no_matching_nav_row_found",
            })
    return cloned, applied


def run_evidence_check(
    *,
    market_dir: Path,
    fund_dir: Path,
    calendar_dir: Path,
    cutoffs_path: Path,
    out_dir: Path,
    codes: Sequence[str] | None = None,
    start_day: str | None = None,
    end_day: str | None = None,
    review_manifest_path: Path | None = DEFAULT_REVIEW_MANIFEST,
    delay_nav_specs: Sequence[str] = (),
    time_evidence_dirs: Sequence[Path] = (),
) -> dict[str, Any]:
    """Run complete independent calendar + static contract + PIT visibility audit.

    Strictly read-only on `market_dir`, `fund_dir`, `calendar_dir`, `cutoffs_path`,
    `time_evidence_dirs`, and `review_manifest_path`. Writes outputs ONLY to `out_dir`.
    """
    out_dir.mkdir(parents=True, exist_ok=True)

    pkg_market = verify_and_load_package("market", market_dir)
    pkg_fund = verify_and_load_package("fund", fund_dir)
    pkg_calendar = verify_and_load_package("calendar", calendar_dir)
    cutoffs_map, raw_cutoffs, cutoff_errors = load_cutoffs(cutoffs_path)

    # Load optional standalone time-evidence packages (plus embedded time-evidence.jsonl if declared)
    te_pkgs: list[TimeEvidencePackageResult] = []
    seen_te_dirs: set[Path] = set()
    for idx_te, te_dir in enumerate(time_evidence_dirs):
        resolved_te = te_dir.resolve() if te_dir.exists() else te_dir
        if resolved_te in seen_te_dirs:
            continue
        seen_te_dirs.add(resolved_te)
        parent_tag = te_dir.parent.name if te_dir.parent.name else "pkg"
        label = f"{parent_tag}/{te_dir.name}" if te_dir.name else f"te_{idx_te}"
        if any(p.label == label for p in te_pkgs):
            label = f"{label}_{idx_te}"
        te_pkgs.append(verify_and_load_time_evidence_package(te_dir, label=label))

    for base_pkg in (pkg_market, pkg_fund, pkg_calendar):
        if "time-evidence.jsonl" in base_pkg.files:
            resolved_base = base_pkg.directory.resolve()
            if resolved_base not in seen_te_dirs:
                seen_te_dirs.add(resolved_base)
                te_pkgs.append(verify_and_load_time_evidence_package(base_pkg.directory, label=f"embedded:{base_pkg.package}"))

    te_index = TimeEvidenceIndex(te_pkgs)

    _RAW_ERR_CODES = frozenset({
        "invalid_raw_evidence_path",
        "raw_evidence_unavailable",
        "raw_evidence_digest_mismatch",
    })
    te_manifest_errors: list[dict[str, object]] = []
    te_raw_errors: list[dict[str, object]] = []
    for tp in te_pkgs:
        for err in tp.integrity_errors:
            if err.get("code") in _RAW_ERR_CODES:
                te_raw_errors.append(err)
            else:
                te_manifest_errors.append(err)

    integrity_errors: list[dict[str, object]] = [
        *pkg_market.integrity_errors,
        *pkg_fund.integrity_errors,
        *pkg_calendar.integrity_errors,
        *cutoff_errors,
        *te_manifest_errors,
    ]

    package_modes: dict[str, str | None] = {
        "market": pkg_market.mode,
        "fund": pkg_fund.mode,
        "calendar": pkg_calendar.mode,
    }
    for tp in te_pkgs:
        package_modes[f"time_evidence:{tp.label}"] = tp.mode
    valid_present_modes = {m for m in package_modes.values() if m is not None}
    if len(valid_present_modes) > 1:
        integrity_errors.append({
            "package": "cross_package",
            "code": "mixed_modes",
            "detail": f"Cannot mix modes across packages: {package_modes}",
        })
    effective_mode = next(iter(valid_present_modes)) if len(valid_present_modes) == 1 else "mixed_or_invalid"

    # Pre-check base raw evidence separately so per-row raw errors feed into PIT counts
    # without conflating manifest_integrity_passed with raw file tampering.
    raw_check_errors: list[dict[str, object]] = []
    raw_evidence_full = {
        pkg.package: _verify_raw_evidence(pkg, raw_check_errors)
        for pkg in (pkg_market, pkg_fund, pkg_calendar)
    }
    pkg_row_raw_errors: dict[str, dict[tuple[str, int], str]] = {}
    raw_evidence: dict[str, dict[str, Any]] = {}
    for pkg_name, res_dict in raw_evidence_full.items():
        pkg_row_raw_errors[pkg_name] = dict(res_dict.get("row_errors") or {})
        raw_evidence[pkg_name] = {k: v for k, v in res_dict.items() if k != "row_errors"}
    for tp in te_pkgs:
        raw_evidence[f"time_evidence:{tp.label}"] = {
            "status": tp.raw_status,
            "checked_rows": tp.checked_rows,
            "unverified_rows": tp.unverified_rows,
            "files": tp.raw_files,
        }

    # Determine audit window [audit_start, audit_end]
    candidate_starts = [
        s for s in (
            start_day,
            pkg_market.scope.get("start_day"),
            pkg_fund.scope.get("start_day"),
            pkg_calendar.scope.get("start_day"),
            min(cutoffs_map.keys()) if cutoffs_map else None,
        )
        if is_valid_iso_date(s)
    ]
    candidate_ends = [
        s for s in (
            end_day,
            pkg_market.scope.get("end_day"),
            pkg_fund.scope.get("end_day"),
            pkg_calendar.scope.get("end_day"),
            max(cutoffs_map.keys()) if cutoffs_map else None,
        )
        if is_valid_iso_date(s)
    ]
    if start_day and is_valid_iso_date(start_day):
        audit_start = start_day
    elif is_valid_iso_date(pkg_market.scope.get("start_day")):
        audit_start = str(pkg_market.scope["start_day"])
    elif is_valid_iso_date(pkg_fund.scope.get("start_day")):
        audit_start = str(pkg_fund.scope["start_day"])
    elif cutoffs_map:
        audit_start = min(cutoffs_map.keys())
    elif candidate_starts:
        audit_start = min(candidate_starts)
    else:
        audit_start = ""

    if end_day and is_valid_iso_date(end_day):
        audit_end = end_day
    elif is_valid_iso_date(pkg_market.scope.get("end_day")):
        audit_end = str(pkg_market.scope["end_day"])
    elif is_valid_iso_date(pkg_fund.scope.get("end_day")):
        audit_end = str(pkg_fund.scope["end_day"])
    elif cutoffs_map:
        audit_end = max(cutoffs_map.keys())
    elif candidate_ends:
        audit_end = max(candidate_ends)
    else:
        audit_end = ""

    all_window_calendar_days = (
        _date_range(audit_start, audit_end)
        if is_valid_iso_date(audit_start) and is_valid_iso_date(audit_end)
        else []
    )

    # Parse & validate calendar sessions.jsonl
    calendar_rows = pkg_calendar.files.get("sessions.jsonl", [])
    sessions_by_exchange: dict[str, dict[str, bool]] = defaultdict(dict)
    calendar_issues: list[dict[str, object]] = []
    calendar_pit_dates: dict[str, list[str]] = {}
    calendar_seen_values: dict[tuple[str, str], list[tuple[bool, Mapping[str, Any], ProvenanceCheck]]] = defaultdict(list)

    structural_cal_blockers = {
        "invalid_schema_version",
        "missing_source",
        "missing_source_url",
        "fixture_source_in_non_fixture_mode",
        "missing_or_invalid_evidence_sha256",
        "future_available_at_after_retrieved",
    }

    for row in calendar_rows:
        line_no = row.get("_line")
        if "code" in row and row.get("code") is not None:
            calendar_issues.append({
                "file": "sessions.jsonl",
                "line": line_no,
                "code": "calendar_row_has_code_field",
                "detail": f"Exchange calendar row must not carry 'code': {row.get('code')!r}",
            })
        exch = row.get("exchange")
        day = row.get("day")
        is_open = row.get("is_open")
        if exch not in VALID_EXCHANGES or not is_valid_iso_date(day) or type(is_open) is not bool:
            calendar_issues.append({
                "file": "sessions.jsonl",
                "line": line_no,
                "code": "invalid_calendar_row",
                "detail": f"Invalid sessions.jsonl row at line {line_no}: exchange={exch!r}, day={day!r}, is_open={is_open!r}",
            })
            continue
        base_prov = check_row_provenance(row, mode=pkg_calendar.mode, observation_day=None)
        if "fixture_source_in_non_fixture_mode" in base_prov.issues:
            integrity_errors.append({
                "package": "calendar",
                "file": "sessions.jsonl",
                "line": line_no,
                "code": "fixture_source_in_non_fixture_mode",
                "detail": f"fixture:// source used in mode={pkg_calendar.mode} at line {line_no}",
            })
        cal_te_res: TimeEvidenceResolution | None = None
        if te_index.active:
            cal_te_res = te_index.resolve_for_row("sessions", str(exch), str(day), "is_open", row.get("evidence_sha256"))
        cal_raw_err = pkg_row_raw_errors["calendar"].get(("sessions.jsonl", int(line_no))) if isinstance(line_no, int) else None
        prov, _ = _apply_time_evidence_to_provenance(
            row,
            base_prov,
            cal_te_res,
            observation_day=None,
            row_raw_error=cal_raw_err,
        )
        has_structural_blocker = any(
            iss in structural_cal_blockers or iss.startswith("invalid_retrieved_at:")
            for iss in prov.issues
        )
        if has_structural_blocker:
            calendar_issues.append({
                "file": "sessions.jsonl",
                "line": line_no,
                "exchange": exch,
                "day": day,
                "code": "calendar_row_unverified_provenance",
                "detail": ",".join(prov.issues),
            })
            continue
        calendar_seen_values[(exch, day)].append((is_open, row, prov))

    # Keep the latest documentary state separate from the decision-time version.
    # Unknown timestamps can support a structural gap count, never a PIT pass.
    retrospective: dict[str, dict[str, bool]] = defaultdict(dict)
    pit_sessions: dict[str, dict[str, bool]] = defaultdict(dict)
    outside_unverified: dict[str, list[str]] = defaultdict(list)
    cal_issue_counts_by_exchange: dict[str, dict[str, int]] = {ex: defaultdict(int) for ex in VALID_EXCHANGES}
    for (exch, day), entries in sorted(calendar_seen_values.items()):
        timed = [e for e in entries if e[2].ok and e[2].available_utc is not None]
        latest = max((e[2].available_utc for e in timed), default=None)
        retrospective_flags = {e[0] for e in timed if e[2].available_utc == latest} if timed else {e[0] for e in entries}
        if len(retrospective_flags) == 1:
            retrospective[exch][day] = next(iter(retrospective_flags))
        if not audit_start <= day <= audit_end:
            if not timed or len(retrospective_flags) != 1:
                outside_unverified[exch].append(day)
            continue
        cutoff = cutoffs_map.get(day)
        eligible = [e for e in timed if cutoff and e[2].available_utc <= cutoff[0]]
        stamp = max((e[2].available_utc for e in eligible), default=None)
        flags = {e[0] for e in eligible if e[2].available_utc == stamp}
        if len(flags) == 1:
            sessions_by_exchange[exch][day] = pit_sessions[exch][day] = next(iter(flags))
            continue
        if len(flags) > 1:
            issue = "calendar_same_timestamp_conflict"
        elif cutoff is None:
            issue = "calendar_missing_cutoff"
        elif timed:
            issue = "calendar_available_after_cutoff"
        else:
            issue = "calendar_available_at_unverified"
        cal_issue_counts_by_exchange[exch][issue] += 1
        calendar_issues.append({"file": "sessions.jsonl", "exchange": exch, "day": day,
                                "code": issue, "cutoff_at": cutoff[1] if cutoff else None,
                                "versions": len(entries)})
        # A later timestamped version cannot replace even a structural-only
        # observation in a historical gap denominator.
        untimed_flags = {e[0] for e in entries if e[2].available_utc is None}
        if not eligible and len(untimed_flags) == 1:
            sessions_by_exchange[exch][day] = next(iter(untimed_flags))

    # Check SSE vs SZSE cross-exchange discrepancies
    cross_exchange_diffs: list[dict[str, object]] = []
    if "SSE" in sessions_by_exchange and "SZSE" in sessions_by_exchange:
        common_days = sorted(set(sessions_by_exchange["SSE"]) & set(sessions_by_exchange["SZSE"]))
        for d in common_days:
            if sessions_by_exchange["SSE"][d] != sessions_by_exchange["SZSE"][d]:
                cross_exchange_diffs.append({
                    "day": d,
                    "SSE": sessions_by_exchange["SSE"][d],
                    "SZSE": sessions_by_exchange["SZSE"][d],
                })

    official_comparison = _compare_calendar_with_official(sessions_by_exchange)

    # Load market & fund rows (with optional non-destructive --delay-nav scenario overlay)
    daily_rows = pkg_market.files.get("daily.jsonl", [])
    units_rows = pkg_market.files.get("units.jsonl", [])
    metadata_rows = pkg_fund.files.get("metadata.jsonl", [])
    raw_nav_rows = pkg_fund.files.get("nav.jsonl", [])
    nav_rows, applied_nav_delays = _apply_delay_nav_overlay(raw_nav_rows, delay_nav_specs)
    action_rows = pkg_fund.files.get("actions.jsonl", [])
    action_cov_rows = pkg_fund.files.get("action_coverage.jsonl", [])

    # Scan all loaded rows for mode/fixture:// violations and schema violations at package level
    for pkg_name, pkg_mode, fname, rows in (
        ("market", pkg_market.mode, "daily.jsonl", daily_rows),
        ("market", pkg_market.mode, "units.jsonl", units_rows),
        ("fund", pkg_fund.mode, "metadata.jsonl", metadata_rows),
        ("fund", pkg_fund.mode, "nav.jsonl", nav_rows),
        ("fund", pkg_fund.mode, "actions.jsonl", action_rows),
        ("fund", pkg_fund.mode, "action_coverage.jsonl", action_cov_rows),
    ):
        for r in rows:
            if pkg_mode is not None and pkg_mode != "fixture":
                su = str(r.get("source_url") or "").strip().lower()
                src = str(r.get("source") or "").strip().lower()
                if su.startswith("fixture://") or src.startswith("fixture://"):
                    integrity_errors.append({
                        "package": pkg_name,
                        "file": fname,
                        "line": r.get("_line"),
                        "code": "fixture_source_in_non_fixture_mode",
                        "detail": f"fixture:// source used in mode={pkg_mode} ({fname}:{r.get('_line')})",
                    })

    # Group rows by code / business keys
    daily_by_code_day: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    units_by_code_day: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    nav_by_code_day: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    meta_by_code: dict[str, list[dict[str, Any]]] = defaultdict(list)
    actions_by_code_type: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    cov_by_code_type: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)

    observed_codes: set[str] = set()
    for r in daily_rows:
        c, d = r.get("code"), r.get("day")
        if is_valid_code(c) and is_valid_iso_date(d):
            daily_by_code_day[c][d].append(r)
            observed_codes.add(c)
    for r in units_rows:
        c, d = r.get("code"), r.get("day")
        if is_valid_code(c) and is_valid_iso_date(d):
            units_by_code_day[c][d].append(r)
            observed_codes.add(c)
    for r in nav_rows:
        c, d = r.get("code"), r.get("day")
        if is_valid_code(c) and is_valid_iso_date(d):
            nav_by_code_day[c][d].append(r)
            observed_codes.add(c)
    for r in metadata_rows:
        c = r.get("code")
        if is_valid_code(c):
            meta_by_code[c].append(r)
            observed_codes.add(c)
    for r in action_rows:
        c, at = r.get("code"), r.get("action_type")
        if is_valid_code(c) and at in VALID_ACTION_TYPES:
            actions_by_code_type[(c, at)].append(r)
            observed_codes.add(c)
    for r in action_cov_rows:
        c, at = r.get("code"), r.get("action_type")
        if is_valid_code(c) and at in VALID_ACTION_TYPES:
            cov_by_code_type[(c, at)].append(r)
            observed_codes.add(c)

    scope_codes: set[str] = set()
    for sc_list in (pkg_market.scope.get("codes"), pkg_fund.scope.get("codes")):
        if isinstance(sc_list, list):
            for c in sc_list:
                if is_valid_code(c):
                    scope_codes.add(c)

    if codes is not None:
        target_codes = sorted({c.strip() for c in codes if c.strip()})
    else:
        target_codes = sorted(scope_codes | observed_codes)

    manifest_integrity_passed = not integrity_errors
    integrity_errors.extend(raw_check_errors)
    integrity_errors.extend(te_raw_errors)
    integrity_passed = not integrity_errors
    for exch in VALID_EXCHANGES:
        calendar_pit_dates[exch] = [d for d in all_window_calendar_days if d not in pit_sessions[exch]]

    calendar_visibility_summary: dict[str, dict[str, object]] = {}
    for exch in sorted(VALID_EXCHANGES):
        struct_days = sum(1 for d in all_window_calendar_days if d in sessions_by_exchange.get(exch, {}))
        pit_ok_days = sum(1 for d in all_window_calendar_days if d in pit_sessions.get(exch, {}))
        pit_unver_days = len(calendar_pit_dates.get(exch, []))
        calendar_visibility_summary[exch] = {
            "window_calendar_days": len(all_window_calendar_days),
            "structural_verified_days": struct_days,
            "pit_verified_days": pit_ok_days,
            "pit_unverified_days": pit_unver_days,
            "issue_counts": dict(sorted(cal_issue_counts_by_exchange[exch].items())),
            "blocks_all_eight_pit_pass": bool(pit_unver_days > 0),
        }

    coverage_csv_rows: list[dict[str, object]] = []
    missing_days_rows: list[dict[str, object]] = []
    asset_reports: dict[str, dict[str, Any]] = {}
    asset_contracts_for_q007: dict[str, dict[str, object]] = {}

    for code in target_codes:
        m_rows = meta_by_code.get(code, [])
        # Resolve official_listing_date & exchange:
        # Separate structural listing evidence (source/source_url/evidence_sha256 + valid date/exchange)
        # from PIT availability (so future/unknown available_at on metadata still audits daily rows while
        # failing listing PIT visibility, whereas missing listing evidence marks the asset pending).
        listing_issues: list[str] = []
        listing_date: str | None = None
        exchange: str = "UNKNOWN"
        listing_verified = False
        listing_pit_ok = False
        listing_pit_ok_base = False
        listing_pit_category = "ok"
        listing_selected_avail: str | None = None
        listing_selected_sha: str | None = None
        listing_te_matched = 0
        listing_te_exact = 0

        if not m_rows:
            listing_issues.append("missing_metadata")
            listing_pit_category = "pending_listing_evidence"
        else:
            struct_meta: list[tuple[Mapping[str, Any], ProvenanceCheck, str | None, ProvenanceCheck]] = []
            for mr in m_rows:
                ex = mr.get("exchange")
                ld = mr.get("official_listing_date")
                idx_name = mr.get("index_name")
                row_errs: list[str] = []
                if ex not in VALID_EXCHANGES:
                    row_errs.append("invalid_exchange")
                if not is_valid_iso_date(ld):
                    row_errs.append("missing_or_invalid_official_listing_date")
                if not isinstance(idx_name, str) or not idx_name.strip():
                    row_errs.append("missing_index_name")
                base_prov = check_row_provenance(mr, mode=pkg_fund.mode, observation_day=None)
                line_no = mr.get("_line")
                meta_raw_err = pkg_row_raw_errors["fund"].get(("metadata.jsonl", int(line_no))) if isinstance(line_no, int) else None
                meta_te_res: TimeEvidenceResolution | None = None
                if te_index.active and is_valid_iso_date(ld):
                    meta_te_res = te_index.resolve_for_row(
                        "metadata",
                        code,
                        str(ld),
                        "official_listing_date",
                        mr.get("evidence_sha256"),
                        announcement_id=mr.get("announcement_id") if isinstance(mr.get("announcement_id"), str) else None,
                        announcement_title=mr.get("announcement_title") if isinstance(mr.get("announcement_title"), str) else None,
                        source_url=mr.get("source_url") if isinstance(mr.get("source_url"), str) else None,
                    )
                    if meta_te_res.matched:
                        listing_te_matched += 1
                        if meta_te_res.status == "exact_publication":
                            listing_te_exact += 1
                prov, eff_avail_str = _apply_time_evidence_to_provenance(
                    mr,
                    base_prov,
                    meta_te_res,
                    observation_day=None,
                    row_raw_error=meta_raw_err,
                )
                for iss in base_prov.issues:
                    if iss in _STRUCTURAL_PROV_BLOCKERS:
                        row_errs.append(iss)
                if row_errs:
                    listing_issues.extend(row_errs)
                else:
                    struct_meta.append((mr, prov, eff_avail_str, base_prov))

            if struct_meta:
                # Prefer versions with valid parsed available_at; check same-timestamp conflicts
                timed_meta = [(mr, p, av, bp) for mr, p, av, bp in struct_meta if p.available_utc is not None]
                if timed_meta:
                    max_av = max(p.available_utc for _, p, _, _ in timed_meta if p.available_utc is not None)
                    latest_meta = sorted(
                        ((mr, p, av, bp) for mr, p, av, bp in timed_meta if p.available_utc == max_av),
                        key=lambda x: (str(x[0].get("evidence_sha256") or ""), str(x[2] or "")),
                    )
                else:
                    latest_meta = sorted(
                        struct_meta,
                        key=lambda x: (str(x[0].get("evidence_sha256") or ""), str(x[2] or "")),
                    )
                distinct_ld = {(mr["exchange"], mr["official_listing_date"]) for mr, _, _, _ in latest_meta}
                if len(distinct_ld) > 1:
                    listing_issues.append("same_timestamp_conflict_metadata")
                    listing_pit_category = "same_timestamp_conflict"
                else:
                    chosen_mr, chosen_prov, chosen_avail_str, chosen_base_prov = latest_meta[0]
                    exchange = str(chosen_mr["exchange"])
                    listing_date = str(chosen_mr["official_listing_date"])
                    listing_selected_avail = chosen_avail_str
                    listing_selected_sha = str(chosen_mr.get("evidence_sha256"))
                    listing_verified = True
                    listing_pit_ok_base = chosen_base_prov.ok and chosen_base_prov.available_utc is not None
                    if not chosen_prov.ok:
                        listing_issues.extend(chosen_prov.issues)
                        if any(x in chosen_prov.issues for x in ("raw_evidence_mismatch", "raw_evidence_digest_mismatch")):
                            listing_pit_category = "raw_evidence_mismatch"
                        elif any(x in chosen_prov.issues for x in ("missing_raw_evidence", "raw_evidence_unavailable", "invalid_raw_evidence_path")):
                            listing_pit_category = "missing_raw_evidence"
                        elif "time_evidence_conflict" in chosen_prov.issues:
                            listing_pit_category = "time_evidence_conflict"
                        elif "future_available_at_after_retrieved" in chosen_prov.issues:
                            listing_pit_category = "future_available_at"
                        elif any(
                            x in chosen_prov.issues
                            for x in ("announcement_date_without_time", "naive_timestamp_without_tz")
                        ):
                            listing_pit_category = "announcement_without_time_or_tz"
                        elif "unknown_available_at" in chosen_prov.issues:
                            listing_pit_category = "unknown_available_at"
                        else:
                            listing_pit_category = "insufficient_provenance"
                    else:
                        listing_pit_ok = True  # refined once expected_days & cutoffs are known
            else:
                listing_pit_category = "pending_listing_evidence"

        # Determine verified open days and unverified calendar dates for this exchange
        exch_cal = sessions_by_exchange.get(exchange, {}) if exchange in VALID_EXCHANGES else {}
        unverified_cal_dates = [d for d in all_window_calendar_days if d not in exch_cal]
        verified_open_days = [d for d in all_window_calendar_days if exch_cal.get(d) is True]

        for ud in unverified_cal_dates:
            missing_days_rows.append({
                "code": code,
                "exchange": exchange,
                "day": ud,
                "field": "calendar",
                "cutoff_at": cutoffs_map[ud][1] if ud in cutoffs_map else "",
                "category": "unverified_calendar_date",
                "observed_versions": 0,
                "earliest_available_at": "",
                "latest_available_at": "",
                "reason": (
                    f"exchange_unknown_pending_listing_metadata"
                    if exchange == "UNKNOWN"
                    else f"date_absent_from_verified_{exchange}_calendar"
                ),
            })

        if listing_verified and listing_date is not None:
            pre_listing_days = [d for d in verified_open_days if d < listing_date]
            expected_days = [d for d in verified_open_days if d >= listing_date]
            # Refine listing_pit_ok against earliest expected day's cutoff
            ref_day = expected_days[0] if expected_days else (min(cutoffs_map.keys()) if cutoffs_map else None)
            if listing_pit_ok_base and ref_day is not None:
                if ref_day not in cutoffs_map:
                    listing_pit_ok_base = False
                else:
                    base_meta_utc, _ = parse_aware_timestamp(chosen_mr.get("available_at"))
                    if base_meta_utc is None or base_meta_utc > cutoffs_map[ref_day][0]:
                        listing_pit_ok_base = False
            if listing_pit_ok and ref_day is not None:
                if ref_day not in cutoffs_map:
                    listing_pit_ok = False
                    listing_pit_category = "missing_cutoff"
                    listing_issues.append("missing_cutoff_for_first_expected_day")
                else:
                    meta_avail_utc, _ = parse_aware_timestamp(listing_selected_avail)
                    if meta_avail_utc is None or meta_avail_utc > cutoffs_map[ref_day][0]:
                        listing_pit_ok = False
                        if meta_avail_utc is not None and meta_avail_utc.year > cutoffs_map[ref_day][0].year:
                            listing_pit_category = "future_available_at"
                        else:
                            listing_pit_category = "late_after_cutoff"
                        listing_issues.append("listing_metadata_not_visible_at_first_expected_cutoff")
            if not listing_pit_ok:
                missing_days_rows.append({
                    "code": code,
                    "exchange": exchange,
                    "day": ref_day or audit_start or "",
                    "field": "official_listing_date",
                    "cutoff_at": cutoffs_map[ref_day][1] if (ref_day and ref_day in cutoffs_map) else "",
                    "category": listing_pit_category,
                    "observed_versions": len(m_rows),
                    "earliest_available_at": listing_selected_avail or "",
                    "latest_available_at": listing_selected_avail or "",
                    "reason": ",".join(sorted(set(listing_issues))) or "listing_pit_unverified",
                })
        else:
            pre_listing_days = []
            expected_days = []
            listing_pit_ok = False
            listing_pit_ok_base = False
            missing_days_rows.append({
                "code": code,
                "exchange": exchange,
                "day": audit_start or "",
                "field": "official_listing_date",
                "cutoff_at": cutoffs_map[audit_start][1] if audit_start in cutoffs_map else "",
                "category": listing_pit_category,
                "observed_versions": len(m_rows),
                "earliest_available_at": "",
                "latest_available_at": "",
                "reason": ",".join(sorted(set(listing_issues))) or "missing_listing_evidence",
            })

        # Check pre-listing bar data violation
        all_bar_days = sorted(daily_by_code_day.get(code, {}).keys())
        first_bar_day = all_bar_days[0] if all_bar_days else None
        pre_listing_bar_days: list[str] = []
        if listing_verified and listing_date is not None:
            pre_listing_bar_days = [d for d in all_bar_days if d < listing_date]
            for pb_day in pre_listing_bar_days:
                missing_days_rows.append({
                    "code": code,
                    "exchange": exchange,
                    "day": pb_day,
                    "field": "ohlcv",
                    "cutoff_at": cutoffs_map[pb_day][1] if pb_day in cutoffs_map else "",
                    "category": "pre_listing_bar_data",
                    "observed_versions": len(daily_by_code_day[code][pb_day]),
                    "earliest_available_at": "",
                    "latest_available_at": "",
                    "reason": f"bar_day_before_official_listing_date({pb_day}<{listing_date})",
                })

        # Evaluate the 5 daily fields across expected_days
        daily_field_sources = {
            "ohlcv": (daily_by_code_day.get(code, {}), pkg_market.mode, "market"),
            "amount": (daily_by_code_day.get(code, {}), pkg_market.mode, "market"),
            "shares": (units_by_code_day.get(code, {}), pkg_market.mode, "market"),
            "unit_nav": (nav_by_code_day.get(code, {}), pkg_fund.mode, "fund"),
            "cum_nav": (nav_by_code_day.get(code, {}), pkg_fund.mode, "fund"),
        }

        field_summaries: dict[str, dict[str, Any]] = {}
        pit_selected_snapshots: dict[str, dict[str, dict[str, object]]] = defaultdict(dict)
        daily_static_ok: dict[str, bool] = {}
        daily_pit_ok: dict[str, bool] = {}
        observed_amounts: list[float] = []
        shares_eq_volume_days = 0
        shares_vs_volume_checked = 0

        for fname in DAILY_FIELDS:
            src_map, src_mode, src_pkg_name = daily_field_sources[fname]
            obs_count = 0
            pit_count = 0
            pit_base_count = 0
            missing_obs_count = 0
            insuff_ev_count = 0
            unknown_time_count = 0
            future_count = 0
            late_count = 0
            conflict_count = 0
            missing_raw_count = 0
            later_rev_days = 0
            te_matched_days = 0
            te_exact_days = 0
            changed_days_by_te: list[str] = []
            day_details: list[dict[str, object]] = []

            if not listing_verified:
                # Pending listing evidence: cannot assert coverage
                obs_pending = sum(1 for d in verified_open_days if d in src_map)
                field_summaries[fname] = {
                    "expected_days": 0,
                    "pre_listing_excluded_days": 0,
                    "observed_count": obs_pending,
                    "structural_coverage_ratio": 0.0,
                    "pit_available_count": 0,
                    "pit_available_without_time_evidence": 0,
                    "pit_delta_from_time_evidence": 0,
                    "missing_days_count": 0,
                    "insufficient_evidence_count": 0,
                    "unknown_time_count": 0,
                    "future_data_count": 0,
                    "late_after_cutoff_count": 0,
                    "conflict_count": 0,
                    "missing_raw_count": 0,
                    "misbound_evidence_count": te_index.misbound_count_for(code, fname),
                    "time_evidence_matched_count": 0,
                    "time_evidence_exact_count": 0,
                    "later_revision_days": 0,
                    "pass_ratio": 0.0,
                    "status": "pending_listing_evidence",
                }
                daily_static_ok[fname] = False
                daily_pit_ok[fname] = False
                coverage_csv_rows.append({
                    "code": code,
                    "exchange": exchange,
                    "field": fname,
                    "official_listing_date": "",
                    "listing_verified": False,
                    "observed_count": obs_pending,
                    "expected_days": 0,
                    "pre_listing_excluded_days": 0,
                    "pit_available_count": 0,
                    "missing_days_count": 0,
                    "insufficient_evidence_count": 0,
                    "pass_ratio": 0.0,
                    "status": "pending_listing_evidence",
                    "structural_coverage_ratio": 0.0,
                    "unknown_time_count": 0,
                    "late_after_cutoff_count": 0,
                    "conflict_count": 0,
                    "missing_raw_count": 0,
                    "time_evidence_matched_count": 0,
                })
                continue

            for day in expected_days:
                cutoff_entry = cutoffs_map.get(day)
                cutoff_utc = cutoff_entry[0] if cutoff_entry else None
                cutoff_str = cutoff_entry[1] if cutoff_entry else ""
                res = resolve_pit_versions(
                    fname,
                    src_map.get(day, []),
                    day=day,
                    cutoff_utc=cutoff_utc,
                    mode=src_mode,
                    dataset=DAILY_FIELD_TO_DATASET[fname],
                    code=code,
                    time_evidence_index=te_index if te_index.active else None,
                    row_raw_errors=pkg_row_raw_errors.get(src_pkg_name),
                    input_filename=DAILY_FIELD_TO_FILENAME[fname],
                )
                if res.time_evidence_matched:
                    te_matched_days += 1
                    if res.time_evidence_kind == "exact_publication":
                        te_exact_days += 1
                if res.pit_ok_without_time_evidence:
                    pit_base_count += 1
                if te_index.active and bool(res.pit_ok) != bool(res.pit_ok_without_time_evidence):
                    changed_days_by_te.append(day)

                if res.observed_valid_value:
                    obs_count += 1
                    if fname == "amount":
                        if res.pit_ok and res.selected_value is not None:
                            observed_amounts.append(float(res.selected_value))
                        else:
                            for r in sorted(src_map.get(day, []), key=lambda x: str(x.get("evidence_sha256") or "")):
                                v, ve = _extract_field_value("amount", r)
                                if not ve and v is not None:
                                    observed_amounts.append(float(v))
                                    break
                if res.pit_ok:
                    pit_count += 1
                    pit_selected_snapshots[fname][day] = {
                        "cutoff_at": cutoff_str,
                        "value": res.selected_value,
                        "available_at": res.selected_available_at,
                        "evidence_sha256": res.selected_evidence_sha256,
                        "later_revisions": res.later_revisions,
                        "superseded_versions": res.superseded_versions,
                    }
                    if res.later_revisions > 0:
                        later_rev_days += 1
                else:
                    if res.category == "missing_observation":
                        missing_obs_count += 1
                    else:
                        insuff_ev_count += 1
                    if res.category in ("unknown_available_at", "announcement_without_time_or_tz"):
                        unknown_time_count += 1
                    elif res.category == "future_available_at":
                        future_count += 1
                    elif res.category == "late_after_cutoff":
                        late_count += 1
                    elif res.category in ("same_timestamp_conflict", "time_evidence_conflict"):
                        conflict_count += 1
                    elif res.category in ("missing_raw_evidence", "raw_evidence_mismatch"):
                        missing_raw_count += 1
                    missing_days_rows.append({
                        "code": code,
                        "exchange": exchange,
                        "day": day,
                        "field": fname,
                        "cutoff_at": cutoff_str,
                        "category": res.category,
                        "observed_versions": res.observed_versions,
                        "earliest_available_at": res.earliest_available_at or "",
                        "latest_available_at": res.latest_available_at or "",
                        "reason": res.reason,
                    })
                day_details.append({
                    "day": day,
                    "cutoff_at": cutoff_str,
                    "pit_ok": res.pit_ok,
                    "category": res.category,
                    "reason": res.reason,
                    "observed_versions": res.observed_versions,
                    "visible_versions": res.visible_versions,
                    "later_revisions": res.later_revisions,
                    "selected_available_at": res.selected_available_at,
                    "time_evidence_matched": res.time_evidence_matched,
                    "time_evidence_kind": res.time_evidence_kind,
                })

            exp_n = len(expected_days)
            struct_ratio = round(obs_count / exp_n, 6) if exp_n > 0 else 0.0
            pass_ratio = round(pit_count / exp_n, 6) if exp_n > 0 else 0.0
            static_complete = exp_n > 0 and obs_count == exp_n
            pit_complete = exp_n > 0 and pit_count == exp_n and len(unverified_cal_dates) == 0
            daily_static_ok[fname] = static_complete
            daily_pit_ok[fname] = pit_complete

            if exp_n == 0:
                status = "no_expected_sessions_in_window"
            elif pit_complete and integrity_passed:
                status = "pit_verified"
            elif static_complete and not pit_complete:
                status = "static_present_pit_failed"
            else:
                status = "incomplete"

            pit_delta = (pit_count - pit_base_count) if te_index.active else 0
            field_summaries[fname] = {
                "expected_days": exp_n,
                "pre_listing_excluded_days": len(pre_listing_days),
                "observed_count": obs_count,
                "structural_coverage_ratio": struct_ratio,
                "pit_available_count": pit_count,
                "pit_available_without_time_evidence": pit_base_count if te_index.active else pit_count,
                "pit_delta_from_time_evidence": pit_delta,
                "changed_days_from_time_evidence": changed_days_by_te,
                "missing_days_count": missing_obs_count,
                "insufficient_evidence_count": insuff_ev_count,
                "unknown_time_count": unknown_time_count,
                "future_data_count": future_count,
                "late_after_cutoff_count": late_count,
                "conflict_count": conflict_count,
                "missing_raw_count": missing_raw_count,
                "misbound_evidence_count": te_index.misbound_count_for(code, fname),
                "time_evidence_matched_count": te_matched_days,
                "time_evidence_exact_count": te_exact_days,
                "later_revision_days": later_rev_days,
                "pass_ratio": pass_ratio,
                "status": status,
                "days": day_details,
            }
            coverage_csv_rows.append({
                "code": code,
                "exchange": exchange,
                "field": fname,
                "official_listing_date": listing_date or "",
                "listing_verified": listing_verified,
                "observed_count": obs_count,
                "expected_days": exp_n,
                "pre_listing_excluded_days": len(pre_listing_days),
                "pit_available_count": pit_count,
                "missing_days_count": missing_obs_count,
                "insufficient_evidence_count": insuff_ev_count,
                "pass_ratio": pass_ratio,
                "status": status,
                "structural_coverage_ratio": struct_ratio,
                "unknown_time_count": unknown_time_count,
                "late_after_cutoff_count": late_count,
                "conflict_count": conflict_count,
                "missing_raw_count": missing_raw_count,
                "time_evidence_matched_count": te_matched_days,
            })

        # Sanity warning: check if shares identically equals daily.volume across >= 3 days
        for day in expected_days:
            d_snap = pit_selected_snapshots["ohlcv"].get(day)
            s_snap = pit_selected_snapshots["shares"].get(day)
            if d_snap and s_snap:
                shares_vs_volume_checked += 1
                vol = d_snap["value"][4]
                sh = s_snap["value"]
                if math.isclose(float(vol), float(sh), rel_tol=1e-9):
                    shares_eq_volume_days += 1
        shares_volume_warning = (shares_vs_volume_checked >= 3 and shares_eq_volume_days == shares_vs_volume_checked)

        # Evaluate dividends & splits (action_coverage.jsonl + actions.jsonl)
        action_static_ok: dict[str, bool] = {}
        action_pit_ok: dict[str, bool] = {}

        for action_type, field_label in (("dividend", "dividends"), ("split", "splits")):
            cov_rows = cov_by_code_type.get((code, action_type), [])
            ev_rows = actions_by_code_type.get((code, action_type), [])
            action_reasons: list[str] = []
            coverage_status = "unknown"
            pit_ok = False
            pit_ok_base = False
            static_ok = False
            act_te_matched = 0
            act_te_exact = 0

            if not listing_verified:
                action_reasons.append("pending_listing_evidence")
            elif not expected_days:
                action_reasons.append("no_expected_sessions_in_window")
            else:
                req_start = expected_days[0]
                req_end = expected_days[-1]
                end_cutoff = cutoffs_map.get(req_end)
                end_cutoff_utc = end_cutoff[0] if end_cutoff else None

                # Filter coverage rows spanning [req_start, req_end]
                static_cov_entries: list[tuple[Mapping[str, Any], ProvenanceCheck]] = []
                valid_cov_entries: list[tuple[Mapping[str, Any], ProvenanceCheck]] = []
                valid_cov_base_entries: list[tuple[Mapping[str, Any], ProvenanceCheck]] = []
                unknown_cov_found = False
                for cr in cov_rows:
                    st = cr.get("status")
                    sd = cr.get("start_day")
                    ed = cr.get("end_day")
                    if st not in VALID_ACTION_STATUSES or not is_valid_iso_date(sd) or not is_valid_iso_date(ed) or sd > ed:
                        action_reasons.append("invalid_action_coverage_row")
                        continue
                    if sd <= req_start and ed >= req_end:
                        if st == "unknown":
                            unknown_cov_found = True
                            action_reasons.append("action_coverage_status_unknown")
                            continue
                        base_prov = check_row_provenance(cr, mode=pkg_fund.mode, observation_day=None)
                        line_no = cr.get("_line")
                        cr_raw_err = pkg_row_raw_errors["fund"].get(("action_coverage.jsonl", int(line_no))) if isinstance(line_no, int) else None
                        cr_te_res: TimeEvidenceResolution | None = None
                        if te_index.active:
                            cr_te_res = te_index.resolve_for_row(
                                "action_coverage",
                                code,
                                str(ed),
                                field_label,
                                cr.get("evidence_sha256"),
                                action_type=action_type,
                                start_day=str(sd),
                                end_day=str(ed),
                            )
                            if cr_te_res.matched:
                                act_te_matched += 1
                                if cr_te_res.status == "exact_publication":
                                    act_te_exact += 1
                        prov, _ = _apply_time_evidence_to_provenance(
                            cr,
                            base_prov,
                            cr_te_res,
                            observation_day=None,
                            row_raw_error=cr_raw_err,
                        )
                        if not any(i in _STRUCTURAL_PROV_BLOCKERS for i in base_prov.issues):
                            static_cov_entries.append((cr, prov))
                        if base_prov.ok and end_cutoff_utc is not None and base_prov.available_utc is not None and base_prov.available_utc <= end_cutoff_utc:
                            valid_cov_base_entries.append((cr, base_prov))
                        if not prov.ok:
                            action_reasons.extend(prov.issues)
                            continue
                        if end_cutoff_utc is None:
                            action_reasons.append("missing_cutoff_for_action_coverage")
                            continue
                        if prov.available_utc is not None and prov.available_utc > end_cutoff_utc:
                            if prov.available_utc.year > end_cutoff_utc.year:
                                action_reasons.append("future_available_at_action_coverage")
                            else:
                                action_reasons.append("action_coverage_available_after_cutoff")
                            continue
                        valid_cov_entries.append((cr, prov))

                if not cov_rows:
                    action_reasons.append("missing_action_coverage_attestation_default_unknown")
                elif not valid_cov_entries and not static_cov_entries:
                    if not unknown_cov_found and not action_reasons:
                        action_reasons.append("action_coverage_does_not_span_required_window")

                # Validate matching events inside [req_start, req_end] (and any pre-listing events)
                events_in_window: list[dict[str, Any]] = []
                events_pit_valid = True
                events_pit_base_valid = True
                events_static_valid = True
                for er in ev_rows:
                    ex_day = er.get("ex_day")
                    if not is_valid_iso_date(ex_day):
                        events_static_valid = False
                        events_pit_valid = False
                        events_pit_base_valid = False
                        action_reasons.append("invalid_action_ex_day")
                        continue
                    if listing_date and ex_day < listing_date:
                        events_static_valid = False
                        events_pit_valid = False
                        events_pit_base_valid = False
                        action_reasons.append(f"action_before_listing({ex_day}<{listing_date})")
                        continue
                    if not (req_start <= ex_day <= req_end):
                        continue
                    events_in_window.append(er)
                    # Check type-specific fields & nullness of inapplicable field
                    if action_type == "dividend":
                        if not is_positive_number(er.get("cash_per_share")):
                            events_static_valid = False
                            events_pit_valid = False
                            events_pit_base_valid = False
                            action_reasons.append(f"invalid_cash_per_share({ex_day})")
                        if er.get("split_ratio") is not None:
                            events_static_valid = False
                            events_pit_valid = False
                            events_pit_base_valid = False
                            action_reasons.append(f"dividend_row_non_null_split_ratio({ex_day})")
                    else:
                        if not is_positive_number(er.get("split_ratio")):
                            events_static_valid = False
                            events_pit_valid = False
                            events_pit_base_valid = False
                            action_reasons.append(f"invalid_split_ratio({ex_day})")
                        if er.get("cash_per_share") is not None:
                            events_static_valid = False
                            events_pit_valid = False
                            events_pit_base_valid = False
                            action_reasons.append(f"split_row_non_null_cash_per_share({ex_day})")

                    base_prov = check_row_provenance(er, mode=pkg_fund.mode, observation_day=None)
                    ev_cut = cutoffs_map.get(ex_day) or end_cutoff
                    if not base_prov.ok or ev_cut is None or base_prov.available_utc is None or base_prov.available_utc > ev_cut[0]:
                        events_pit_base_valid = False

                    line_no = er.get("_line")
                    er_raw_err = pkg_row_raw_errors["fund"].get(("actions.jsonl", int(line_no))) if isinstance(line_no, int) else None
                    er_te_res: TimeEvidenceResolution | None = None
                    if te_index.active:
                        er_te_res = te_index.resolve_for_row(
                            "actions",
                            code,
                            str(ex_day),
                            field_label,
                            er.get("evidence_sha256"),
                            action_type=action_type,
                            announcement_id=er.get("announcement_id") if isinstance(er.get("announcement_id"), str) else None,
                            announcement_title=er.get("announcement_title") if isinstance(er.get("announcement_title"), str) else None,
                            source_url=er.get("source_url") if isinstance(er.get("source_url"), str) else None,
                        )
                        if er_te_res.matched:
                            act_te_matched += 1
                            if er_te_res.status == "exact_publication":
                                act_te_exact += 1
                    prov, _ = _apply_time_evidence_to_provenance(
                        er,
                        base_prov,
                        er_te_res,
                        observation_day=None,
                        row_raw_error=er_raw_err,
                    )
                    if not prov.ok:
                        events_pit_valid = False
                        action_reasons.extend(prov.issues)
                    else:
                        if ev_cut is None:
                            events_pit_valid = False
                            action_reasons.append(f"missing_cutoff_for_action({ex_day})")
                        elif prov.available_utc is not None and prov.available_utc > ev_cut[0]:
                            events_pit_valid = False
                            if prov.available_utc.year > ev_cut[0].year:
                                action_reasons.append(f"future_available_at_action({ex_day})")
                            else:
                                action_reasons.append(f"action_available_after_cutoff({ex_day})")

                # Static check from static_cov_entries (if confirmed_none/events_found structurally present)
                if static_cov_entries:
                    static_statuses = {str(cr["status"]) for cr, _ in static_cov_entries}
                    if len(static_statuses) == 1:
                        st_only = next(iter(static_statuses))
                        if st_only == "confirmed_none" and not events_in_window and events_static_valid:
                            static_ok = True
                        elif st_only == "events_found" and events_in_window and events_static_valid:
                            static_ok = True

                if valid_cov_base_entries:
                    b_max = max(p.available_utc for _, p in valid_cov_base_entries if p.available_utc is not None)
                    b_statuses = {str(cr["status"]) for cr, p in valid_cov_base_entries if p.available_utc == b_max}
                    if len(b_statuses) == 1:
                        b_st = next(iter(b_statuses))
                        if ((b_st == "confirmed_none" and not events_in_window) or (b_st == "events_found" and events_in_window)) and events_static_valid and events_pit_base_valid:
                            pit_ok_base = True

                if valid_cov_entries:
                    max_av = max(p.available_utc for _, p in valid_cov_entries if p.available_utc is not None)
                    latest_cov = [cr for cr, p in valid_cov_entries if p.available_utc == max_av]
                    statuses = {str(cr["status"]) for cr in latest_cov}
                    if len(statuses) > 1:
                        action_reasons.append("same_timestamp_conflict_action_coverage")
                        static_ok = False
                    else:
                        coverage_status = next(iter(statuses))
                        if coverage_status == "confirmed_none" and events_in_window:
                            action_reasons.append("confirmed_none_conflicts_with_events_in_window")
                            static_ok = False
                        elif coverage_status == "events_found" and not events_in_window:
                            action_reasons.append("events_found_without_matching_events_in_window")
                            static_ok = False
                        elif events_static_valid:
                            static_ok = True
                            if events_pit_valid:
                                pit_ok = True

            action_static_ok[field_label] = static_ok
            action_pit_ok[field_label] = pit_ok
            act_unknown_cnt = 0
            act_late_cnt = 0
            act_conflict_cnt = 0
            act_missing_raw_cnt = 0
            if not pit_ok and listing_verified:
                cat = "action_coverage_unknown"
                if any(r in ("raw_evidence_mismatch", "raw_evidence_digest_mismatch") for r in action_reasons):
                    cat = "raw_evidence_mismatch"
                    act_missing_raw_cnt = 1
                elif any(r in ("missing_raw_evidence", "raw_evidence_unavailable", "invalid_raw_evidence_path") for r in action_reasons):
                    cat = "missing_raw_evidence"
                    act_missing_raw_cnt = 1
                elif any("time_evidence_conflict" in r or "conflict" in r for r in action_reasons):
                    cat = "time_evidence_conflict" if any("time_evidence_conflict" in r for r in action_reasons) else "same_timestamp_conflict"
                    act_conflict_cnt = 1
                elif any("future_available_at" in r for r in action_reasons):
                    cat = "future_available_at"
                elif any("after_cutoff" in r for r in action_reasons):
                    cat = "late_after_cutoff"
                    act_late_cnt = 1
                elif any("announcement_date_without_time" in r or "naive_timestamp" in r for r in action_reasons):
                    cat = "announcement_without_time_or_tz"
                    act_unknown_cnt = 1
                else:
                    act_unknown_cnt = 1 if cov_rows else 0
                missing_days_rows.append({
                    "code": code,
                    "exchange": exchange,
                    "day": expected_days[-1] if expected_days else (audit_end or ""),
                    "field": field_label,
                    "cutoff_at": cutoffs_map[expected_days[-1]][1] if expected_days and expected_days[-1] in cutoffs_map else "",
                    "category": cat,
                    "observed_versions": len(cov_rows),
                    "earliest_available_at": "",
                    "latest_available_at": "",
                    "reason": ",".join(sorted(set(action_reasons))) or "action_unverified",
                })

            act_struct_ratio = 1.0 if (listing_verified and static_ok) else 0.0
            act_pit_delta = (1 if pit_ok else 0) - (1 if pit_ok_base else 0) if te_index.active else 0
            field_summaries[field_label] = {
                "expected_days": 1 if listing_verified else 0,
                "pre_listing_excluded_days": len(pre_listing_days),
                "observed_count": 1 if (listing_verified and coverage_status in ("events_found", "confirmed_none")) else 0,
                "structural_coverage_ratio": act_struct_ratio,
                "pit_available_count": 1 if pit_ok else 0,
                "pit_available_without_time_evidence": (1 if pit_ok_base else 0) if te_index.active else (1 if pit_ok else 0),
                "pit_delta_from_time_evidence": act_pit_delta,
                "missing_days_count": 0 if cov_rows else (1 if listing_verified else 0),
                "insufficient_evidence_count": 0 if pit_ok else (1 if (listing_verified and cov_rows) else 0),
                "unknown_time_count": act_unknown_cnt,
                "late_after_cutoff_count": act_late_cnt,
                "conflict_count": act_conflict_cnt,
                "missing_raw_count": act_missing_raw_cnt,
                "misbound_evidence_count": te_index.misbound_count_for(code, field_label),
                "time_evidence_matched_count": act_te_matched,
                "time_evidence_exact_count": act_te_exact,
                "coverage_status": coverage_status,
                "events_in_window": len([e for e in ev_rows if expected_days and is_valid_iso_date(e.get("ex_day")) and expected_days[0] <= e["ex_day"] <= expected_days[-1]]),
                "reasons": sorted(set(action_reasons)),
                "pass_ratio": 1.0 if pit_ok else 0.0,
                "status": "pit_verified" if (pit_ok and integrity_passed) else ("pending_listing_evidence" if not listing_verified else coverage_status),
            }
            coverage_csv_rows.append({
                "code": code,
                "exchange": exchange,
                "field": field_label,
                "official_listing_date": listing_date or "",
                "listing_verified": listing_verified,
                "observed_count": field_summaries[field_label]["observed_count"],
                "expected_days": field_summaries[field_label]["expected_days"],
                "pre_listing_excluded_days": len(pre_listing_days),
                "pit_available_count": field_summaries[field_label]["pit_available_count"],
                "missing_days_count": field_summaries[field_label]["missing_days_count"],
                "insufficient_evidence_count": field_summaries[field_label]["insufficient_evidence_count"],
                "pass_ratio": field_summaries[field_label]["pass_ratio"],
                "status": field_summaries[field_label]["status"],
                "structural_coverage_ratio": act_struct_ratio,
                "unknown_time_count": act_unknown_cnt,
                "late_after_cutoff_count": act_late_cnt,
                "conflict_count": act_conflict_cnt,
                "missing_raw_count": act_missing_raw_cnt,
                "time_evidence_matched_count": act_te_matched,
            })

        # Listing date summary row in coverage.csv
        list_unknown_cnt = 1 if (not listing_pit_ok and listing_pit_category in ("unknown_available_at", "announcement_without_time_or_tz")) else 0
        list_late_cnt = 1 if (not listing_pit_ok and listing_pit_category == "late_after_cutoff") else 0
        list_conflict_cnt = 1 if (not listing_pit_ok and listing_pit_category in ("same_timestamp_conflict", "time_evidence_conflict")) else 0
        list_missing_raw_cnt = 1 if (not listing_pit_ok and listing_pit_category in ("missing_raw_evidence", "raw_evidence_mismatch")) else 0
        list_pit_delta = (1 if listing_pit_ok else 0) - (1 if listing_pit_ok_base else 0) if te_index.active else 0
        field_summaries["official_listing_date"] = {
            "expected_days": 1,
            "pre_listing_excluded_days": len(pre_listing_days),
            "observed_count": 1 if listing_verified else 0,
            "structural_coverage_ratio": 1.0 if listing_verified else 0.0,
            "pit_available_count": 1 if listing_pit_ok else 0,
            "pit_available_without_time_evidence": (1 if listing_pit_ok_base else 0) if te_index.active else (1 if listing_pit_ok else 0),
            "pit_delta_from_time_evidence": list_pit_delta,
            "missing_days_count": 0 if m_rows else 1,
            "insufficient_evidence_count": 0 if listing_pit_ok else (1 if m_rows else 0),
            "unknown_time_count": list_unknown_cnt,
            "late_after_cutoff_count": list_late_cnt,
            "conflict_count": list_conflict_cnt,
            "missing_raw_count": list_missing_raw_cnt,
            "misbound_evidence_count": te_index.misbound_count_for(code, "official_listing_date"),
            "time_evidence_matched_count": listing_te_matched,
            "time_evidence_exact_count": listing_te_exact,
            "official_listing_date": listing_date,
            "available_at": listing_selected_avail,
            "evidence_sha256": listing_selected_sha,
            "reasons": sorted(set(listing_issues)),
            "pass_ratio": 1.0 if listing_pit_ok else 0.0,
            "status": "pit_verified" if (listing_pit_ok and integrity_passed) else "pending_listing_evidence",
        }
        coverage_csv_rows.append({
            "code": code,
            "exchange": exchange,
            "field": "official_listing_date",
            "official_listing_date": listing_date or "",
            "listing_verified": listing_verified,
            "observed_count": 1 if listing_verified else 0,
            "expected_days": 1,
            "pre_listing_excluded_days": len(pre_listing_days),
            "pit_available_count": 1 if listing_pit_ok else 0,
            "missing_days_count": 0 if m_rows else 1,
            "insufficient_evidence_count": 0 if listing_pit_ok else (1 if m_rows else 0),
            "pass_ratio": 1.0 if listing_pit_ok else 0.0,
            "status": field_summaries["official_listing_date"]["status"],
            "structural_coverage_ratio": 1.0 if listing_verified else 0.0,
            "unknown_time_count": list_unknown_cnt,
            "late_after_cutoff_count": list_late_cnt,
            "conflict_count": list_conflict_cnt,
            "missing_raw_count": list_missing_raw_cnt,
            "time_evidence_matched_count": listing_te_matched,
        })

        # Map JSONL exchange format -> q007_asset_study.validate_asset_data_contract dict
        pit_missing_dates = calendar_pit_dates.get(exchange, all_window_calendar_days)
        calendar_pit_ok_for_exchange = not pit_missing_dates
        all_eight_pit_ok = (
            integrity_passed
            and calendar_pit_ok_for_exchange
            and listing_verified
            and listing_pit_ok
            and len(unverified_cal_dates) == 0
            and len(pre_listing_bar_days) == 0
            and all(daily_pit_ok.get(f, False) for f in DAILY_FIELDS)
            and action_pit_ok.get("dividends", False)
            and action_pit_ok.get("splits", False)
        )
        effective_ohlcv_sessions = field_summaries["ohlcv"]["observed_count"] if listing_verified else 0
        missing_ohlcv_after_listing = (
            (len(expected_days) - effective_ohlcv_sessions) if listing_verified else len(verified_open_days)
        )
        avg_turnover = (sum(observed_amounts) / len(observed_amounts)) if observed_amounts else None

        mapped_contract: dict[str, object] = {
            "has_ohlcv": bool(daily_static_ok.get("ohlcv", False)),
            "has_amount": bool(daily_static_ok.get("amount", False)),
            "has_shares": bool(daily_static_ok.get("shares", False)),
            "has_unit_nav": bool(daily_static_ok.get("unit_nav", False)),
            "has_cum_nav": bool(daily_static_ok.get("cum_nav", False)),
            "has_dividends": bool(action_static_ok.get("dividends", False)),
            "has_splits": bool(action_static_ok.get("splits", False)),
            "official_listing_date": listing_date if listing_verified else None,
            "first_bar_day": first_bar_day,
            "effective_sessions": effective_ohlcv_sessions,
            "missing_sessions_after_listing": missing_ohlcv_after_listing,
            "avg_daily_turnover_yuan": avg_turnover,
            "point_in_time_verified": all_eight_pit_ok,
        }
        static_contract_failures = q.validate_asset_data_contract(code, mapped_contract)
        asset_contracts_for_q007[code] = mapped_contract

        # Per-asset explanation of what time-evidence changed and what conditions remain unmet
        changed_fields: dict[str, dict[str, object]] = {}
        remaining_unmet: list[str] = []
        if not integrity_passed:
            remaining_unmet.append(f"integrity_failed({len(integrity_errors)})")
        if not calendar_pit_ok_for_exchange:
            remaining_unmet.append(f"calendar_pit_unverified({len(pit_missing_dates)}d)")
        if not listing_verified:
            remaining_unmet.append("missing_official_listing_evidence")
        elif not listing_pit_ok:
            remaining_unmet.append(f"official_listing_date:{listing_pit_category}")
        if unverified_cal_dates:
            remaining_unmet.append(f"unverified_calendar_dates({len(unverified_cal_dates)}d)")
        if pre_listing_bar_days:
            remaining_unmet.append(f"pre_listing_bar_data({len(pre_listing_bar_days)}d)")
        for fname in ALL_EIGHT_FIELDS:
            fs = field_summaries[fname]
            delta = int(fs.get("pit_delta_from_time_evidence", 0))
            if delta != 0 or fs.get("time_evidence_matched_count", 0) > 0:
                changed_fields[fname] = {
                    "pit_before": fs.get("pit_available_without_time_evidence", 0),
                    "pit_after": fs.get("pit_available_count", 0),
                    "delta": delta,
                    "expected": fs.get("expected_days", 0),
                    "time_evidence_matched": fs.get("time_evidence_matched_count", 0),
                    "time_evidence_exact": fs.get("time_evidence_exact_count", 0),
                }
            if listing_verified and fname != "official_listing_date":
                if fs["pit_available_count"] < fs["expected_days"]:
                    parts: list[str] = []
                    if fs["missing_days_count"]:
                        parts.append(f"missing={fs['missing_days_count']}")
                    if fs.get("unknown_time_count"):
                        parts.append(f"unknown_time={fs['unknown_time_count']}")
                    if fs.get("late_after_cutoff_count"):
                        parts.append(f"late={fs['late_after_cutoff_count']}")
                    if fs.get("future_data_count"):
                        parts.append(f"future={fs['future_data_count']}")
                    if fs.get("conflict_count"):
                        parts.append(f"conflict={fs['conflict_count']}")
                    if fs.get("missing_raw_count"):
                        parts.append(f"missing_raw={fs['missing_raw_count']}")
                    detail = ",".join(parts) if parts else fs["status"]
                    remaining_unmet.append(f"{fname}({detail})")

        asset_reports[code] = {
            "code": code,
            "exchange": exchange,
            "official_listing_date": listing_date,
            "listing_verified": listing_verified,
            "expected_sessions": len(expected_days),
            "pre_listing_excluded_sessions": len(pre_listing_days),
            "unverified_calendar_dates": unverified_cal_dates,
            "calendar_pit_unverified_dates": pit_missing_dates,
            "pre_listing_bar_days": pre_listing_bar_days,
            "shares_volume_identical_warning": shares_volume_warning,
            "mapped_contract": mapped_contract,
            "validate_asset_data_contract_failures": static_contract_failures,
            "window_pit_all_eight_passed": all_eight_pit_ok,
            "time_evidence_impact": {
                "changed_fields": changed_fields,
                "remaining_unmet_conditions": remaining_unmet,
            },
            "fields": field_summaries,
            "pit_snapshots": dict(pit_selected_snapshots),
        }

    # Reuse validate_q007_universe_coverage (fail_closed=False for diagnostic reporting)
    universe_gate = q.validate_q007_universe_coverage(
        target_codes,
        asset_contracts=asset_contracts_for_q007,
        fail_closed=False,
    )

    review_comparison = _analyze_review_manifest(review_manifest_path)
    time_evidence_audit = te_index.build_summary()

    # Write output files into out_dir
    out_files: list[dict[str, object]] = []
    if effective_mode == "public" or bool(te_pkgs):
        # Bind normalized business keys and input line numbers to archived files.
        # This is a locator, not a second parser of the upstream financial figures.
        loc_path = out_dir / "raw-locations.csv"
        located = 0
        with loc_path.open("w", encoding="utf-8-sig", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(["package", "input", "line", "entity", "day", "end_day", "action_type",
                             "path", "exists", "digest_matches", "source_location"])
            if effective_mode == "public":
                for pkg in (pkg_market, pkg_fund, pkg_calendar):
                    evidence = raw_evidence[pkg.package]["files"]
                    for name, rows in pkg.files.items():
                        if name == "time-evidence.jsonl":
                            continue
                        for row in rows:
                            confirmations = row.get("confirmation_documents")
                            if not isinstance(confirmations, list):
                                confirmations = []
                            for ref in (row, row.get("supplement"), *confirmations):
                                if not isinstance(ref, Mapping):
                                    continue
                                rel = ref.get("evidence_path")
                                if rel is None and ref.get("source") == "szse_official_monthList_api":
                                    rel = f"raw/szse-{str(row.get('day'))[:7]}.json"
                                item = evidence.get(str(rel), {})
                                exists = bool(item.get("exists"))
                                writer.writerow([pkg.package, name, row.get("_line"), row.get("code") or row.get("exchange"),
                                                 row.get("day") or row.get("ex_day") or row.get("start_day"),
                                                 row.get("end_day"), row.get("action_type"), rel, exists,
                                                 exists and item["sha256"] == ref.get("evidence_sha256"),
                                                 ref.get("evidence_location")])
                                located += 1
            for tp in te_pkgs:
                for rec in tp.records:
                    item = tp.raw_files.get(rec.evidence_path, {})
                    exists = bool(item.get("exists"))
                    ver_tag = rec.version_sha256[:12] if rec.version_sha256 else ""
                    writer.writerow([
                        f"time_evidence:{tp.label}",
                        "time-evidence.jsonl",
                        rec.line,
                        rec.code,
                        rec.day,
                        "",
                        rec.action_type,
                        rec.evidence_path,
                        exists,
                        bool(rec.raw_ok),
                        f"{rec.dataset or rec.raw_dataset}.{rec.field or rec.raw_field}@{ver_tag}:{rec.time_kind}",
                    ])
                    located += 1
        out_files.append({"path": loc_path.name, "rows": located, "sha256": sha256_file(loc_path)})

    # 1. sessions.jsonl (snapshot of input calendar rows, stripped of internal _line key)
    clean_sessions = [{k: v for k, v in r.items() if not k.startswith("_")} for r in calendar_rows]
    out_files.append(write_jsonl(out_dir / "sessions.jsonl", clean_sessions))

    # 2. cutoffs.jsonl
    out_files.append(write_jsonl(out_dir / "cutoffs.jsonl", raw_cutoffs))

    # 3. coverage.csv
    cov_fieldnames = [
        "code",
        "exchange",
        "field",
        "official_listing_date",
        "listing_verified",
        "observed_count",
        "expected_days",
        "pre_listing_excluded_days",
        "pit_available_count",
        "missing_days_count",
        "insufficient_evidence_count",
        "pass_ratio",
        "status",
        "structural_coverage_ratio",
        "unknown_time_count",
        "late_after_cutoff_count",
        "conflict_count",
        "missing_raw_count",
        "time_evidence_matched_count",
    ]
    cov_path = out_dir / "coverage.csv"
    with cov_path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=cov_fieldnames)
        writer.writeheader()
        writer.writerows(coverage_csv_rows)
    out_files.append({
        "path": cov_path.name,
        "rows": len(coverage_csv_rows),
        "sha256": sha256_file(cov_path),
    })

    # 4. missing-days.csv
    miss_fieldnames = [
        "code",
        "exchange",
        "day",
        "field",
        "cutoff_at",
        "category",
        "observed_versions",
        "earliest_available_at",
        "latest_available_at",
        "reason",
    ]
    miss_path = out_dir / "missing-days.csv"
    with miss_path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=miss_fieldnames)
        writer.writeheader()
        writer.writerows(missing_days_rows)
    out_files.append({
        "path": miss_path.name,
        "rows": len(missing_days_rows),
        "sha256": sha256_file(miss_path),
    })

    # 5. visibility.json
    diag_breakdown = {
        "total_observed_field_units": sum(int(r["observed_count"]) for r in coverage_csv_rows),
        "total_expected_field_units": sum(int(r["expected_days"]) for r in coverage_csv_rows),
        "total_pit_available_field_units": sum(int(r["pit_available_count"]) for r in coverage_csv_rows),
        "total_missing_observation_units": sum(int(r["missing_days_count"]) for r in coverage_csv_rows),
        "total_unknown_time_units": sum(int(r["unknown_time_count"]) for r in coverage_csv_rows),
        "total_late_after_cutoff_units": sum(int(r["late_after_cutoff_count"]) for r in coverage_csv_rows),
        "total_conflict_units": sum(int(r["conflict_count"]) for r in coverage_csv_rows),
        "total_missing_raw_units": sum(int(r["missing_raw_count"]) for r in coverage_csv_rows),
    }
    visibility_report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "diagnostic_only": True,
        "ready_for_full_q007_backtest": False,
        "backtest_admission_note": (
            "本工具仅做交易日历、静态契约与时点可见性诊断，不签发 Q007 完整回测准入；"
            "即使夹具全绿，ready_for_full_q007_backtest 亦强制保持 false。"
        ),
        "mode": effective_mode,
        "package_modes": package_modes,
        "integrity_passed": integrity_passed,
        "integrity_errors": integrity_errors,
        "manifest_integrity_passed": manifest_integrity_passed,
        "raw_evidence": raw_evidence,
        "time_evidence_audit": time_evidence_audit,
        "scope": {
            "codes": target_codes,
            "start_day": audit_start,
            "end_day": audit_end,
            "calendar_days_in_window": len(all_window_calendar_days),
            "cutoff_days": len(cutoffs_map),
        },
        "scenario_overlays": {
            "delay_nav": applied_nav_delays,
        },
        "calendar_audit": {
            "verified_exchanges": sorted(sessions_by_exchange.keys()),
            "verified_days_per_exchange": {ex: len(m) for ex, m in sorted(sessions_by_exchange.items())},
            "open_days_per_exchange": {
                ex: sum(1 for v in m.values() if v) for ex, m in sorted(sessions_by_exchange.items())
            },
            "cross_exchange_discrepancies": cross_exchange_diffs,
            "official_calendar_comparison": official_comparison,
            "calendar_issues": calendar_issues,
            "calendar_visibility_summary": calendar_visibility_summary,
            "pit_sessions": pit_sessions,
            "retrospective_sessions": retrospective,
            "out_of_window_unverified_dates": outside_unverified,
        },
        "declared_upstream_failures": {
            "market": pkg_market.declared_failures,
            "fund": pkg_fund.declared_failures,
            "calendar": pkg_calendar.declared_failures,
            **{f"time_evidence:{tp.label}": tp.declared_failures for tp in te_pkgs},
        },
        "review_20261229_comparison": review_comparison,
        "universe_coverage_diagnostic": {
            "missing_buckets": universe_gate["missing_buckets"],
            "present_buckets": universe_gate["present_buckets"],
            "contract_failed_codes": universe_gate["contract_failed_codes"],
            "rejected_non_formal_codes": universe_gate["rejected_non_formal_codes"],
            "static_gate_ready_ignored_for_admission": universe_gate["ready_for_full_q007_backtest"],
        },
        "assets": asset_reports,
        "summary": {
            "total_codes": len(target_codes),
            "codes_passing_window_pit_all_eight": sorted(
                c for c, rep in asset_reports.items() if rep["window_pit_all_eight_passed"]
            ),
            "codes_failing_window_pit": sorted(
                c for c, rep in asset_reports.items() if not rep["window_pit_all_eight_passed"]
            ),
            "total_missing_or_pit_gap_rows": len(missing_days_rows),
            "diagnostic_breakdown": diag_breakdown,
            "calendar_pit_blocks_any_exchange": any(
                bool(v["blocks_all_eight_pit_pass"]) for v in calendar_visibility_summary.values()
            ),
        },
    }
    vis_text = json.dumps(visibility_report, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    vis_path = out_dir / "visibility.json"
    _atomic_write_text(vis_path, vis_text, encoding="utf-8")
    out_files.append({
        "path": vis_path.name,
        "rows": len(target_codes),
        "sha256": sha256_bytes(vis_text.encode("utf-8")),
    })

    # 6. audit.md
    audit_md = _render_audit_markdown(visibility_report, coverage_csv_rows, missing_days_rows)
    audit_path = out_dir / "audit.md"
    _atomic_write_text(audit_path, audit_md, encoding="utf-8")
    out_files.append({
        "path": audit_path.name,
        "rows": len(audit_md.splitlines()),
        "sha256": sha256_bytes(audit_md.encode("utf-8")),
    })

    # 7. manifest.json
    manifest_failures: list[dict[str, object]] = []
    for err in integrity_errors:
        manifest_failures.append({
            "code": str(err.get("package", "")),
            "start_day": audit_start,
            "end_day": audit_end,
            "reason": f"{err.get('code')}: {err.get('detail')}",
        })
    for row in missing_days_rows:
        manifest_failures.append({
            "code": str(row["code"]),
            "start_day": str(row["day"]),
            "end_day": str(row["day"]),
            "reason": f"{row['field']}:{row['category']}:{row['reason']}",
        })

    out_manifest = write_manifest(
        out_dir,
        mode=effective_mode if effective_mode in VALID_MODES else "fixture",
        scope={
            "codes": target_codes,
            "start_day": audit_start,
            "end_day": audit_end,
        },
        files=out_files,
        failures=manifest_failures,
        extra={
            "actual_package_modes": package_modes,
            "integrity_passed": integrity_passed,
            "manifest_integrity_passed": manifest_integrity_passed,
            "raw_evidence_status": {k: v["status"] for k, v in raw_evidence.items()},
            "time_evidence_enabled": te_index.active,
            "diagnostic_only": True,
            "ready_for_full_q007_backtest": False,
        },
    )
    visibility_report["output_manifest"] = out_manifest
    return visibility_report


def _render_audit_markdown(
    report: Mapping[str, Any],
    coverage_rows: Sequence[Mapping[str, object]],
    missing_rows: Sequence[Mapping[str, object]],
) -> str:
    lines: list[str] = [
        "# Q007 独立交易日历与时点可见性核验报告",
        "",
        f"- 模式：`{report['mode']}`（各包模式：`{report['package_modes']}`）",
        f"- 核验区间：`{report['scope']['start_day']}` 至 `{report['scope']['end_day']}`，标的：`{report['scope']['codes']}`",
        f"- 包完整性校验：`{'通过' if report['integrity_passed'] else '失败'}`（错误数：{len(report['integrity_errors'])}）",
        f"- 诊断结论：`ready_for_full_q007_backtest = false`（仅用于诊断，不签发回测准入）",
        "",
    ]

    for package, check in report["raw_evidence"].items():
        lines.append(f"- {package} 原件核对 `{check['status']}`，已查 {check.get('checked_rows', 0)} 行，"
                     f"未核实 {check.get('unverified_rows', 0)} 行。")
    lines.append("")
    lines.append("交易日缺口按档案和截止时可用版本统计。原件摘要匹配仅确认文件对应，历史时点仍须单独核验。")
    lines.append("")
    if report["scenario_overlays"]["delay_nav"]:
        lines.append("## 情景覆盖（只读内存叠加）")
        lines.append("")
        for item in report["scenario_overlays"]["delay_nav"]:
            lines.append(
                f"- `{item['code']}` {item['day']} 净值 `available_at`："
                f"`{item.get('original_available_at')}` → `{item['overlaid_available_at']}`"
            )
        lines.append("")

    if report["integrity_errors"]:
        lines.append("## 完整性与模式错误")
        lines.append("")
        for err in report["integrity_errors"]:
            lines.append(f"- `{err.get('package')}` / `{err.get('code')}`: {err.get('detail')}")
        lines.append("")

    te_audit = report.get("time_evidence_audit", {})
    if te_audit.get("enabled"):
        lines.append("## 新增时间证据（`time-evidence.jsonl`）连接核验")
        lines.append("")
        lines.append(
            f"- 载入包数：{len(te_audit.get('packages', []))}；总记录数：{te_audit.get('total_rows', 0)}；"
            f"业务键+版本摘要命中：{te_audit.get('matched_rows', 0)}；精确公开绑定：{te_audit.get('exact_publication_bound_rows', 0)}；"
            f"未命中：{te_audit.get('unmatched_rows', 0)}（其中版本摘要错绑：{te_audit.get('misbound_version_sha256_rows', 0)}）；"
            f"重复记录：{te_audit.get('duplicate_rows', 0)}；冲突：{te_audit.get('conflict_rows', 0)}；"
            f"缺原件/摘要不符：{te_audit.get('raw_error_rows', 0)}。"
        )
        lines.append(f"- 按 `time_kind` 分布：`{te_audit.get('by_time_kind', {})}`")
        lines.append("")

    cal_vis = report.get("calendar_audit", {}).get("calendar_visibility_summary", {})
    if cal_vis:
        lines.append("## 日历本身可见时间诊断（单列）")
        lines.append("")
        lines.append("| 交易所 | 窗口自然日 | 结构已核日 | 时点已核日 | 时点未核日 | 阻断八项时点通过 | 原因统计 |")
        lines.append("|---|---:|---:|---:|---:|---|---|")
        for exch, cinfo in sorted(cal_vis.items()):
            lines.append(
                f"| {exch} | {cinfo['window_calendar_days']} | {cinfo['structural_verified_days']} | "
                f"{cinfo['pit_verified_days']} | {cinfo['pit_unverified_days']} | "
                f"{cinfo['blocks_all_eight_pit_pass']} | `{cinfo['issue_counts']}` |"
            )
        lines.append("")

    lines.append("## 八项字段覆盖与时点可用性")
    lines.append("")
    lines.append("| 标的 | 交易所 | 字段 | 上市日 | 实际观测 | 应有日期 | 结构覆盖 | 时点可用 | 可证实时点覆盖 | 缺失 | 发布未知 | 迟到 | 冲突 | 缺原文 | 状态 |")
    lines.append("|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for r in coverage_rows:
        lines.append(
            f"| {r['code']} | {r['exchange']} | {r['field']} | {r['official_listing_date'] or '-'} | "
            f"{r['observed_count']} | {r['expected_days']} | {float(r.get('structural_coverage_ratio', 0.0)):.2%} | "
            f"{r['pit_available_count']} | {float(r['pass_ratio']):.2%} | {r['missing_days_count']} | "
            f"{r.get('unknown_time_count', 0)} | {r.get('late_after_cutoff_count', 0)} | "
            f"{r.get('conflict_count', 0)} | {r.get('missing_raw_count', 0)} | {r['status']} |"
        )
    lines.append("")

    lines.append("## 逐只标的：新增证据变化与仍未满足条件")
    lines.append("")
    for code, asset in sorted(report["assets"].items()):
        imp = asset.get("time_evidence_impact", {})
        changed = imp.get("changed_fields", {})
        unmet = imp.get("remaining_unmet_conditions", [])
        changed_str = (
            ", ".join(
                f"{k}({v['pit_before']}→{v['pit_after']}/{v['expected']}, matched={v['time_evidence_matched']}, exact={v['time_evidence_exact']})"
                for k, v in sorted(changed.items())
            )
            if changed
            else "无"
        )
        unmet_str = "；".join(unmet) if unmet else "无"
        lines.append(f"- `{code}`（八项时点通过=`{asset['window_pit_all_eight_passed']}`）：新增证据字段变化 = {changed_str}；仍未满足 = {unmet_str}")
    lines.append("")

    lines.append("## 复用 `validate_asset_data_contract` 静态契约映射结果")
    lines.append("")
    for code, asset in sorted(report["assets"].items()):
        fails = asset["validate_asset_data_contract_failures"]
        lines.append(
            f"- `{code}`（窗口八项时点通过=`{asset['window_pit_all_eight_passed']}`）："
            f"正式契约未通过项 = `{fails if fails else '无'}`"
        )
    lines.append("")

    rev = report.get("review_20261229_comparison", {})
    if rev.get("present"):
        lines.append("## 对照 `review-20261229` 清单与预注册摘要核对")
        lines.append("")
        lines.append(
            f"- 预注册历史库摘要一致：`{rev['matches_registered_history']}`"
            f"（预注册期望 `{rev['expected_registered_history_sha256']}`，"
            f"本地快照 `{rev['review_source_sha256']}`）"
        )
        hist = rev.get("historical", {})
        stress = rev.get("stress", {})
        lines.append(
            f"- 历史段（{hist.get('from')}..{hist.get('through')}）："
            f"已核实年份 `{hist.get('manifest_checked_years')}`，"
            f"未核实年份 `{hist.get('manifest_unverified_years')}`；"
            f"官方日历重算 `{hist.get('recomputed_from_official_calendar', {}).get('computed_open_sessions')}` 日，"
            f"原参考序列 `{hist.get('manifest_reference_sessions')}` 日。"
        )
        lines.append(
            f"- 压力段（{stress.get('from')}..{stress.get('through')}）："
            f"官方日历重算 `{stress.get('recomputed_from_official_calendar', {}).get('computed_open_sessions')}` 日，"
            f"原参考序列 `{stress.get('manifest_reference_sessions')}` 日，"
            f"缺失日期 `{stress.get('manifest_missing_reference_dates')}`。"
        )
        lines.append("")

    lines.append("## 缺口与时点异常明细（前 50 条）")
    lines.append("")
    if not missing_rows:
        lines.append("无缺口或时点异常。")
    else:
        lines.append("| 标的 | 日期 | 字段 | 截点 | 类别 | 原因 |")
        lines.append("|---|---|---|---|---|---|")
        for row in missing_rows[:50]:
            lines.append(
                f"| {row['code']} | {row['day']} | {row['field']} | {row['cutoff_at'] or '-'} | "
                f"{row['category']} | {row['reason']} |"
            )
        if len(missing_rows) > 50:
            lines.append(f"\n共 {len(missing_rows)} 条，完整明细见 `missing-days.csv`。")
    lines.append("")
    return "\n".join(lines)


SZSE_MONTH_LIST_URL = "https://www.szse.cn/api/report/exchange/onepersistenthour/monthList?month={month}"


def parse_szse_month_list_payload(payload: Mapping[str, Any], *, expected_month: str | None = None) -> list[tuple[str, bool]]:
    """Parse official SZSE `monthList` JSON response into sorted `(YYYY-MM-DD, is_open)` pairs.

    Strict validation: requires `jyrq` ISO date and `jybz` in {'0', '1'}; never infers missing days.
    """
    items = payload.get("data")
    if not isinstance(items, list):
        raise ValueError("SZSE monthList payload missing 'data' list")
    out: list[tuple[str, bool]] = []
    for item in items:
        if not isinstance(item, Mapping):
            continue
        day_s = item.get("jyrq")
        flag = item.get("jybz")
        if not is_valid_iso_date(day_s) or str(flag) not in ("0", "1"):
            raise ValueError(f"Invalid SZSE calendar row: {item!r}")
        if expected_month and not str(day_s).startswith(expected_month + "-"):
            continue
        out.append((str(day_s), str(flag) == "1"))
    out.sort(key=lambda x: x[0])
    return out


def parse_sse_notices(annual: bytes, spring: bytes, year: int) -> dict[str, bool]:
    """Require a complete annual schedule plus an agreeing Spring Festival notice."""
    def text(body: bytes) -> str:
        return re.sub(r"<[^>]+>|\s|&nbsp;", "", body.decode("utf-8"))

    def as_date(groups: Sequence[str]) -> date:
        yr, month, day = groups
        return date(int(yr or year), int(month), int(day))

    annual_text, spring_text = text(annual), text(spring)
    if f"上海证券交易所{year}年" not in annual_text or f"{year}年春节休市安排" not in spring_text:
        raise ValueError("Unexpected SSE notice title or year")
    part = r"(?:(\d{4})年)?(\d{1,2})月(\d{1,2})日（星期[一二三四五六日]）"
    interval = re.compile(part + r"(?:至" + part + r")?休市，" + part + r"起照常开市")
    supplements = interval.findall(spring_text)
    dates: set[date] = set()
    labels: list[str] = []
    resumes: list[date] = []
    for match in re.finditer(r"（[一二三四五六七]）([^：]{2,12})：" + interval.pattern, annual_text):
        label, *values = match.groups("")
        labels.extend(label.split("、"))
        first = as_date(values[:3])
        last = as_date(values[3:6]) if values[4] else first
        resume = as_date(values[6:])
        if last.year != year or first > last or (last - first).days > 10 or not 1 <= (resume - last).days <= 3:
            raise ValueError("Invalid SSE holiday interval")
        if label == "春节" and supplements != [tuple(values)]:
            raise ValueError("SSE Spring Festival notice differs from annual schedule")
        resumes.append(resume)
        dates.update(first + timedelta(days=n) for n in range((last - first).days + 1))
    if sorted(labels) != sorted(["元旦", "春节", "清明节", "劳动节", "端午节", "中秋节", "国庆节"]):
        raise ValueError("Incomplete SSE holiday notice")
    days = _date_range(f"{year}-01-01", f"{year}-12-31")
    sessions = {s: date.fromisoformat(s).weekday() < 5 and date.fromisoformat(s) not in dates for s in days}
    if not all(sessions.get(d.isoformat()) for d in resumes):
        raise ValueError("Unexpected SSE reopening date")
    return sessions


def _collect_sse_year(year: int, raw_dir: Path, timeout: float, pause: float,
                      szse: Mapping[str, bool]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    if year not in SSE_NOTICE_IDS:
        raise ValueError("Missing SSE notice URL")
    docs = []
    for role, notice in zip(("annual", "spring"), SSE_NOTICE_IDS[year]):
        url = f"https://www.sse.com.cn/disclosure/announcement/general/c/c_{notice}.shtml"
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}),
                                    timeout=timeout) as response:
            content = response.read()
        path = raw_dir / f"sse-{year}-{role}.shtml"
        path.write_bytes(content)
        docs.append((content, {"source_url": url, "evidence_path": f"raw/{path.name}",
                               "retrieved_at": datetime.now(TZ_BEIJING).isoformat(),
                               "evidence_sha256": sha256_bytes(content)}))
        if pause > 0:
            time.sleep(pause)
    sessions = parse_sse_notices(docs[0][0], docs[1][0], year)
    differences = [day for day, value in sessions.items() if szse.get(day) != value]
    if differences:
        raise ValueError(f"SSE/SZSE discrepancy or unverified dates: {differences[:8]}")
    rows = [{"schema_version": SCHEMA_VERSION, "exchange": "SSE", "day": day, "is_open": value,
             "source": "sse_official_annual_notice", "available_at": None,
             **docs[0][1], "supplement": docs[1][1]} for day, value in sessions.items()]
    return rows, {"year": year, "exchange": "SSE", "verified": True,
                  "annual": docs[0][1], "spring": docs[1][1], "days_verified": len(rows),
                  "open_sessions": sum(sessions.values()), "szse_mismatches": differences,
                  "available_at_policy": "null_no_verified_publication_time"}


def build_official_calendar_package(
    out_dir: Path,
    *,
    years: Sequence[int] = (2022, 2023, 2024, 2025, 2026),
    mode: str = "local_snapshot",
    fetch_public: bool = False,
    timeout: float = 10.0,
    rate_limit_seconds: float = 0.12,
) -> dict[str, Any]:
    """Build standalone exchange calendar package (`sessions.jsonl`, `manifest.json`, `sources.json`).

    - When `fetch_public=True`, queries SZSE's official unauthenticated `monthList` endpoint for
      every month in `years` (rate-limited, archiving raw JSON with SHA-256), and cross-checks
      2025-2026 against `etf_monitor.calendar.official_days()`.
    - Years/exchanges without verified official evidence are NEVER inferred from weekdays, bars,
      or State Council adjusted workdays, and are explicitly listed in `unverified_exchange_years`
      and `failures`.
    """
    if mode not in VALID_MODES:
        raise ValueError(f"Invalid calendar mode: {mode}")
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = out_dir / "raw"
    official = official_days()
    retrieved_at = datetime.now(TZ_BEIJING).replace(microsecond=0).isoformat()
    cal_module_sha = sha256_file(ROOT / "etf_monitor" / "calendar.py")

    session_rows: list[dict[str, object]] = []
    sources_manifest: list[dict[str, object]] = []
    failures: list[dict[str, object]] = []
    verified_exchange_years: dict[str, list[int]] = {"SSE": [], "SZSE": []}
    unverified_exchange_years: dict[str, list[int]] = {"SSE": [], "SZSE": []}
    official_cross_checks: dict[str, object] = {}

    for yr in sorted(set(years)):
        # 1. SZSE: try official monthList API when fetch_public=True
        szse_fetched_days: list[tuple[str, bool, str, str]] = []  # (day, is_open, url, sha)
        szse_month_failures: list[str] = []
        if fetch_public:
            raw_dir.mkdir(parents=True, exist_ok=True)
            for m in range(1, 13):
                ym = f"{yr}-{m:02d}"
                url = SZSE_MONTH_LIST_URL.format(month=ym)
                try:
                    req = urllib.request.Request(
                        url,
                        headers={"User-Agent": "Mozilla/5.0", "Referer": "https://www.szse.cn/"},
                    )
                    with urllib.request.urlopen(req, timeout=timeout) as resp:
                        body = resp.read()
                    body_sha = sha256_bytes(body)
                    parsed = parse_szse_month_list_payload(json.loads(body.decode("utf-8")), expected_month=ym)
                    if not parsed:
                        raise ValueError(f"Empty SZSE monthList for {ym}")
                    (raw_dir / f"szse-{ym}.json").write_bytes(body)
                    for day_s, is_op in parsed:
                        szse_fetched_days.append((day_s, is_op, url, body_sha))
                    if rate_limit_seconds > 0:
                        time.sleep(rate_limit_seconds)
                except (urllib.error.URLError, TimeoutError, OSError, ValueError, json.JSONDecodeError) as exc:
                    szse_month_failures.append(f"{ym}:{type(exc).__name__}")
                    failures.append({
                        "code": "",
                        "start_day": f"{ym}-01",
                        "end_day": f"{ym}-28",
                        "reason": f"SZSE_monthList_fetch_failed:{type(exc).__name__}",
                    })

        # Verify SZSE year completeness (365/366 days) if fetched.
        # Strictly NEVER fabricate available_at: SZSE monthList API & local calendar.py lack exact publication HH:MM,
        # so available_at MUST remain None (null in JSONL) per the master contract.
        expected_yr_days = (date(yr, 12, 31) - date(yr, 1, 1)).days + 1
        if mode == "public":
            # In public mode, ONLY emit rows directly fetched & archived from public exchange endpoints.
            if (fetch_public and len(szse_fetched_days) == expected_yr_days and not szse_month_failures
                    and len({r[0] for r in szse_fetched_days}) == expected_yr_days):
                verified_exchange_years["SZSE"].append(yr)
                mismatches = []
                if yr in official:
                    closed = official[yr]
                    for day_s, is_op, _, _ in szse_fetched_days:
                        d_obj = date.fromisoformat(day_s)
                        local_op = (d_obj.weekday() < 5) and (d_obj not in closed)
                        if is_op != local_op:
                            mismatches.append({"day": day_s, "szse_api": is_op, "local_official": local_op})
                    official_cross_checks[f"SZSE-{yr}"] = {
                        "compared_days": expected_yr_days,
                        "mismatches": mismatches,
                        "open_sessions": sum(1 for _, op, _, _ in szse_fetched_days if op),
                    }
                for day_s, is_op, url, bsha in szse_fetched_days:
                    session_rows.append({
                        "schema_version": SCHEMA_VERSION,
                        "exchange": "SZSE",
                        "day": day_s,
                        "is_open": is_op,
                        "source": "szse_official_monthList_api",
                        "source_url": url,
                        "retrieved_at": retrieved_at,
                        "available_at": None,
                        "evidence_sha256": bsha,
                        "evidence_path": f"raw/szse-{day_s[:7]}.json",
                    })
                sources_manifest.append({
                    "year": yr,
                    "exchange": "SZSE",
                    "verified": True,
                    "source": "szse_official_monthList_api",
                    "source_url": SZSE_MONTH_LIST_URL.format(month=f"{yr}-01..12"),
                    "days_verified": len(szse_fetched_days),
                    "open_sessions": sum(1 for _, op, _, _ in szse_fetched_days if op),
                    "available_at_policy": "null_no_publication_timestamp_in_api",
                    "official_cross_check_mismatches": len(mismatches),
                })
            else:
                unverified_exchange_years["SZSE"].append(yr)
                sources_manifest.append({
                    "year": yr,
                    "exchange": "SZSE",
                    "verified": False,
                    "reason": "SZSE_public_not_fetched_no_local_fallback_in_public_mode",
                    "month_failures": szse_month_failures,
                })
                failures.append({
                    "code": "",
                    "start_day": f"{yr}-01-01",
                    "end_day": f"{yr}-12-31",
                    "reason": "SZSE_public_unverified_not_fetched",
                })

            try:
                if not fetch_public:
                    raise ValueError("Public fetching disabled")
                sse_rows, source = _collect_sse_year(
                    yr, raw_dir, timeout, rate_limit_seconds,
                    {s: op for s, op, _, _ in szse_fetched_days}
                    if yr in verified_exchange_years["SZSE"] else {},
                )
                if yr in official:
                    off = _compare_calendar_with_official({"SSE": {r["day"]: r["is_open"] for r in sse_rows}})
                    official_cross_checks[f"SSE-{yr}"] = off["SSE"]
                verified_exchange_years["SSE"].append(yr)
                sources_manifest.append(source)
                session_rows.extend(sse_rows)
            except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
                reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
                unverified_exchange_years["SSE"].append(yr)
                sources_manifest.append({"year": yr, "exchange": "SSE", "verified": False, "reason": reason})
                failures.append({"code": "", "start_day": f"{yr}-01-01", "end_day": f"{yr}-12-31",
                                 "reason": f"SSE_public_unverified:{reason}"})
        else:
            # local_snapshot (or fixture) mode: emit verified 2025-2026 from local official_days() only,
            # keeping 2022-2024 unverified and available_at=None (never backfilled).
            for exch in ("SSE", "SZSE"):
                if yr in official:
                    closed = official[yr]
                    verified_exchange_years[exch].append(yr)
                    src_label = "etf_monitor.calendar.official_days"
                    src_url = "local://etf_monitor/calendar.py#OFFICIAL"
                    d = date(yr, 1, 1)
                    d_end = date(yr, 12, 31)
                    open_cnt = 0
                    while d <= d_end:
                        is_op = (d.weekday() < 5) and (d not in closed)
                        if is_op:
                            open_cnt += 1
                        session_rows.append({
                            "schema_version": SCHEMA_VERSION,
                            "exchange": exch,
                            "day": d.isoformat(),
                            "is_open": is_op,
                            "source": src_label,
                            "source_url": src_url,
                            "retrieved_at": retrieved_at,
                            "available_at": None,
                            "evidence_sha256": cal_module_sha,
                        })
                        d += timedelta(days=1)
                    sources_manifest.append({
                        "year": yr,
                        "exchange": exch,
                        "verified": True,
                        "source": src_label,
                        "source_url": src_url,
                        "evidence_sha256": cal_module_sha,
                        "available_at_policy": "null_no_publication_timestamp_in_local_table",
                        "open_sessions": open_cnt,
                        "official_holiday_spec": list(OFFICIAL_CALENDAR_TABLE.get(yr, ())),
                    })
                else:
                    unverified_exchange_years[exch].append(yr)
                    sources_manifest.append({
                        "year": yr,
                        "exchange": exch,
                        "verified": False,
                        "reason": f"{exch}_unverified_calendar_year_missing_in_local_official_table",
                    })
                    failures.append({
                        "code": "",
                        "start_day": f"{yr}-01-01",
                        "end_day": f"{yr}-12-31",
                        "reason": f"{exch}_unverified_calendar_year_missing_official_schedule",
                    })

    verified_years = sorted(set(verified_exchange_years["SSE"]) & set(verified_exchange_years["SZSE"]))
    unverified_years = sorted(set(years) - set(verified_years))

    files: list[dict[str, object]] = [write_jsonl(out_dir / "sessions.jsonl", session_rows)]
    sources_text = json.dumps(
        {
            "schema_version": SCHEMA_VERSION,
            "mode": mode,
            "verified_years_both_exchanges": verified_years,
            "unverified_years_any_exchange": unverified_years,
            "verified_exchange_years": verified_exchange_years,
            "unverified_exchange_years": unverified_exchange_years,
            "official_cross_checks": official_cross_checks,
            "sources": sources_manifest,
        },
        ensure_ascii=False,
        indent=2,
        allow_nan=False,
    ) + "\n"
    _atomic_write_text(out_dir / "sources.json", sources_text, encoding="utf-8")
    files.append({
        "path": "sources.json",
        "rows": len(sources_manifest),
        "sha256": sha256_bytes(sources_text.encode("utf-8")),
    })

    start_s = f"{min(years)}-01-01" if years else ""
    end_s = f"{max(years)}-12-31" if years else ""
    manifest = write_manifest(
        out_dir,
        mode=mode,
        scope={"codes": [], "start_day": start_s, "end_day": end_s},
        files=files,
        failures=failures,
        extra={
            "verified_years": verified_years,
            "unverified_years": unverified_years,
            "verified_exchange_years": verified_exchange_years,
            "unverified_exchange_years": unverified_exchange_years,
        },
    )
    return {
        "out_dir": str(out_dir),
        "mode": mode,
        "verified_years": verified_years,
        "unverified_years": unverified_years,
        "verified_exchange_years": verified_exchange_years,
        "unverified_exchange_years": unverified_exchange_years,
        "official_cross_checks": official_cross_checks,
        "session_rows": len(session_rows),
        "manifest": manifest,
    }


def create_minimal_fixture_inputs(
    base_dir: Path,
    *,
    delay_one_nav_to_next_day: bool = False,
) -> dict[str, Path]:
    """Create minimal self-contained B/C/D fixture inputs for 512890 & 511360 (2026-12-21..2026-12-25).

    Follows the shared UTF-8 JSONL contract from the master order strictly.
    """
    market_dir = base_dir / "market"
    fund_dir = base_dir / "fund"
    cal_dir = base_dir / "calendar"
    for d in (market_dir, fund_dir, cal_dir):
        d.mkdir(parents=True, exist_ok=True)

    days = ["2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25"]
    codes = ["512890", "511360"]
    retrieved_at = "2026-12-26T09:00:00+08:00"

    def ev_hash(tag: str) -> str:
        return sha256_bytes(f"fixture-evidence:{tag}".encode("utf-8"))

    # Market: daily.jsonl & units.jsonl
    daily_rows: list[dict[str, object]] = []
    units_rows: list[dict[str, object]] = []
    base_prices = {"512890": 1.120, "511360": 111.200}
    base_volumes = {"512890": 120_000_000, "511360": 1_500_000}
    base_shares = {"512890": 8_500_000_000, "511360": 260_000_000}

    for idx, day in enumerate(days):
        for code in codes:
            px = round(base_prices[code] * (1.0 + 0.002 * idx), 4)
            vol = base_volumes[code] + idx * 10_000
            amt = round(px * vol, 2)
            daily_rows.append({
                "schema_version": SCHEMA_VERSION,
                "code": code,
                "day": day,
                "open": round(px * 0.998, 4),
                "high": round(px * 1.005, 4),
                "low": round(px * 0.995, 4),
                "close": px,
                "volume": vol,
                "amount": amt,
                "source": "fixture_sse_market",
                "source_url": f"fixture://market/daily/{code}/{day}",
                "retrieved_at": retrieved_at,
                "available_at": f"{day}T16:30:00+08:00",
                "evidence_sha256": ev_hash(f"daily:{code}:{day}"),
            })
            units_rows.append({
                "schema_version": SCHEMA_VERSION,
                "code": code,
                "day": day,
                "shares": base_shares[code] + idx * 5_000_000,
                "source": "fixture_sse_units",
                "source_url": f"fixture://market/units/{code}/{day}",
                "retrieved_at": retrieved_at,
                "available_at": f"{day}T20:15:00+08:00",
                "evidence_sha256": ev_hash(f"units:{code}:{day}"),
            })

    market_files = [
        write_jsonl(market_dir / "daily.jsonl", daily_rows),
        write_jsonl(market_dir / "units.jsonl", units_rows),
    ]
    write_manifest(
        market_dir,
        mode="fixture",
        scope={"codes": codes, "start_day": days[0], "end_day": days[-1]},
        files=market_files,
        failures=[],
    )

    # Fund: metadata.jsonl, nav.jsonl, actions.jsonl, action_coverage.jsonl
    metadata_rows = [
        {
            "schema_version": SCHEMA_VERSION,
            "code": "512890",
            "exchange": "SSE",
            "official_listing_date": "2019-01-18",
            "index_name": "中证红利低波动指数",
            "source": "fixture_sse_listing",
            "source_url": "fixture://fund/metadata/512890",
            "retrieved_at": retrieved_at,
            "available_at": "2019-01-17T18:00:00+08:00",
            "evidence_sha256": ev_hash("meta:512890"),
        },
        {
            "schema_version": SCHEMA_VERSION,
            "code": "511360",
            "exchange": "SSE",
            "official_listing_date": "2020-09-25",
            "index_name": "中证短融指数",
            "source": "fixture_sse_listing",
            "source_url": "fixture://fund/metadata/511360",
            "retrieved_at": retrieved_at,
            "available_at": "2020-09-24T18:00:00+08:00",
            "evidence_sha256": ev_hash("meta:511360"),
        },
    ]

    nav_rows: list[dict[str, object]] = []
    for idx, day in enumerate(days):
        for code in codes:
            u_nav = round(base_prices[code] * (1.0 + 0.002 * idx), 4)
            c_nav = round(u_nav * (1.28 if code == "512890" else 1.12), 4)
            avail = f"{day}T20:30:00+08:00"
            if delay_one_nav_to_next_day and code == "512890" and day == "2026-12-23":
                avail = "2026-12-24T09:00:00+08:00"
            nav_rows.append({
                "schema_version": SCHEMA_VERSION,
                "code": code,
                "day": day,
                "unit_nav": u_nav,
                "cum_nav": c_nav,
                "source": "fixture_fund_nav",
                "source_url": f"fixture://fund/nav/{code}/{day}",
                "retrieved_at": retrieved_at,
                "available_at": avail,
                "evidence_sha256": ev_hash(f"nav:{code}:{day}:{avail}"),
            })

    actions_rows: list[dict[str, object]] = []
    action_cov_rows: list[dict[str, object]] = []
    for code in codes:
        for action_type in ("dividend", "split"):
            action_cov_rows.append({
                "schema_version": SCHEMA_VERSION,
                "code": code,
                "action_type": action_type,
                "start_day": days[0],
                "end_day": days[-1],
                "status": "confirmed_none",
                "source": "fixture_exchange_announcements",
                "source_url": f"fixture://fund/action_coverage/{code}/{action_type}",
                "retrieved_at": retrieved_at,
                "available_at": f"{days[-1]}T20:00:00+08:00",
                "evidence_sha256": ev_hash(f"cov:{code}:{action_type}"),
            })

    fund_files = [
        write_jsonl(fund_dir / "metadata.jsonl", metadata_rows),
        write_jsonl(fund_dir / "nav.jsonl", nav_rows),
        write_jsonl(fund_dir / "actions.jsonl", actions_rows),
        write_jsonl(fund_dir / "action_coverage.jsonl", action_cov_rows),
    ]
    write_manifest(
        fund_dir,
        mode="fixture",
        scope={"codes": codes, "start_day": days[0], "end_day": days[-1]},
        files=fund_files,
        failures=[],
    )

    # Calendar: sessions.jsonl (SSE & SZSE for 2026-12-21..2026-12-25)
    session_rows: list[dict[str, object]] = []
    for exch in ("SSE", "SZSE"):
        for day in days:
            session_rows.append({
                "schema_version": SCHEMA_VERSION,
                "exchange": exch,
                "day": day,
                "is_open": True,
                "source": "fixture_official_calendar",
                "source_url": f"fixture://calendar/{exch}/2026",
                "retrieved_at": retrieved_at,
                "available_at": "2025-12-26T18:00:00+08:00",
                "evidence_sha256": ev_hash(f"cal:{exch}:2026"),
            })
    cal_files = [write_jsonl(cal_dir / "sessions.jsonl", session_rows)]
    write_manifest(
        cal_dir,
        mode="fixture",
        scope={"codes": [], "start_day": days[0], "end_day": days[-1]},
        files=cal_files,
        failures=[],
    )

    # Cutoffs: 21:10+08:00 Beijing time (interface-test cutoff per master order)
    cutoffs_path = base_dir / "cutoffs.jsonl"
    cutoffs_rows = [
        {
            "day": day,
            "cutoff_at": f"{day}T21:10:00+08:00",
            "scenario": "fixture_interface_test",
        }
        for day in days
    ]
    write_jsonl(cutoffs_path, cutoffs_rows)

    return {
        "market_dir": market_dir,
        "fund_dir": fund_dir,
        "calendar_dir": cal_dir,
        "cutoffs_path": cutoffs_path,
    }


def run_demo(out_dir: Path, *, review_manifest_path: Path | None = DEFAULT_REVIEW_MANIFEST) -> dict[str, Any]:
    """Generate self-contained minimal B/C/D fixture + delayed-NAV scenario and audit both."""
    inputs_dir = out_dir / "inputs"
    normal_inputs = create_minimal_fixture_inputs(inputs_dir, delay_one_nav_to_next_day=False)
    normal_report = run_evidence_check(
        market_dir=normal_inputs["market_dir"],
        fund_dir=normal_inputs["fund_dir"],
        calendar_dir=normal_inputs["calendar_dir"],
        cutoffs_path=normal_inputs["cutoffs_path"],
        out_dir=out_dir,
        review_manifest_path=review_manifest_path,
    )

    delayed_dir = out_dir / "delayed-nav"
    delayed_inputs = create_minimal_fixture_inputs(delayed_dir / "inputs", delay_one_nav_to_next_day=True)
    delayed_report = run_evidence_check(
        market_dir=delayed_inputs["market_dir"],
        fund_dir=delayed_inputs["fund_dir"],
        calendar_dir=delayed_inputs["calendar_dir"],
        cutoffs_path=delayed_inputs["cutoffs_path"],
        out_dir=delayed_dir,
        review_manifest_path=review_manifest_path,
    )

    return {
        "normal": normal_report,
        "delayed_nav": delayed_report,
    }


def create_minimal_time_evidence_fixture(base_dir: Path) -> dict[str, Path]:
    """Create a minimal fixture where base packages have `available_at=null` and standalone
    `time-evidence.jsonl` packages (with archived `raw/` bytes) supply exact publication timestamps.
    """
    inp = create_minimal_fixture_inputs(base_dir, delay_one_nav_to_next_day=False)
    te_market_dir = base_dir / "time-evidence-market"
    te_fund_dir = base_dir / "time-evidence-fund"
    for d in (te_market_dir, te_fund_dir):
        (d / "raw").mkdir(parents=True, exist_ok=True)

    retrieved_at = "2026-12-26T09:00:00+08:00"
    market_te_rows: list[dict[str, object]] = []
    fund_te_rows: list[dict[str, object]] = []

    def _archive_raw(pkg_dir: Path, rel_name: str, payload: Mapping[str, object]) -> tuple[str, str]:
        raw_bytes = (json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        p = pkg_dir / "raw" / rel_name
        p.write_bytes(raw_bytes)
        return f"raw/{rel_name}", sha256_bytes(raw_bytes)

    # Strip available_at from market daily/units and emit exact_publication time-evidence
    for fname, ds, field_list in (
        ("daily.jsonl", "daily", ("ohlcv", "amount")),
        ("units.jsonl", "units", ("shares",)),
    ):
        p = inp["market_dir"] / fname
        rows = [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]
        updated = []
        for r in rows:
            pub = r["available_at"]
            ver_sha = r["evidence_sha256"]
            updated.append({**r, "available_at": None})
            for fld in field_list:
                ev_path, ev_sha = _archive_raw(
                    te_market_dir,
                    f"{ds}_{fld}_{r['code']}_{r['day']}.json",
                    {"dataset": ds, "code": r["code"], "day": r["day"], "field": fld, "version_sha256": ver_sha, "published_at": pub},
                )
                market_te_rows.append({
                    "dataset": ds,
                    "code": r["code"],
                    "day": r["day"],
                    "field": fld,
                    "version_sha256": ver_sha,
                    "source_url": f"fixture://time-evidence/{ds}/{fld}/{r['code']}/{r['day']}",
                    "evidence_path": ev_path,
                    "evidence_sha256": ev_sha,
                    "retrieved_at": retrieved_at,
                    "published_at": pub,
                    "observed_at": retrieved_at,
                    "time_kind": "exact_publication",
                    "reason": "fixture_verified_publication_timestamp",
                })
        write_jsonl(p, updated)
    m_manifest = json.loads((inp["market_dir"] / "manifest.json").read_text(encoding="utf-8"))
    write_manifest(
        inp["market_dir"],
        mode="fixture",
        scope=m_manifest["scope"],
        files=[
            {"path": "daily.jsonl", "rows": _count_jsonl_rows(inp["market_dir"] / "daily.jsonl"), "sha256": sha256_file(inp["market_dir"] / "daily.jsonl")},
            {"path": "units.jsonl", "rows": _count_jsonl_rows(inp["market_dir"] / "units.jsonl"), "sha256": sha256_file(inp["market_dir"] / "units.jsonl")},
        ],
        failures=[],
    )
    write_manifest(
        te_market_dir,
        mode="fixture",
        scope=m_manifest["scope"],
        files=[write_jsonl(te_market_dir / "time-evidence.jsonl", market_te_rows)],
        failures=[],
    )

    # Strip available_at from fund metadata/nav/action_coverage and emit exact_publication time-evidence
    for fname in ("metadata.jsonl", "nav.jsonl", "action_coverage.jsonl"):
        p = inp["fund_dir"] / fname
        rows = [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]
        updated = []
        for r in rows:
            pub = r["available_at"]
            ver_sha = r["evidence_sha256"]
            updated.append({**r, "available_at": None})
            if fname == "metadata.jsonl":
                items = [("metadata", r["official_listing_date"], "official_listing_date", None)]
            elif fname == "nav.jsonl":
                items = [("nav", r["day"], "unit_nav", None), ("nav", r["day"], "cum_nav", None)]
            else:
                at = r["action_type"]
                items = [("action_coverage", r["end_day"], "dividends" if at == "dividend" else "splits", at)]
            for ds, day_s, fld, act_type in items:
                ev_path, ev_sha = _archive_raw(
                    te_fund_dir,
                    f"{ds}_{fld}_{r['code']}_{day_s}.json",
                    {"dataset": ds, "code": r["code"], "day": day_s, "field": fld, "version_sha256": ver_sha, "published_at": pub},
                )
                te_row: dict[str, object] = {
                    "dataset": ds,
                    "code": r["code"],
                    "day": day_s,
                    "field": fld,
                    "version_sha256": ver_sha,
                    "source_url": f"fixture://time-evidence/{ds}/{fld}/{r['code']}/{day_s}",
                    "evidence_path": ev_path,
                    "evidence_sha256": ev_sha,
                    "retrieved_at": retrieved_at,
                    "published_at": pub,
                    "observed_at": retrieved_at,
                    "time_kind": "exact_publication",
                    "reason": "fixture_verified_publication_timestamp",
                }
                if act_type is not None:
                    te_row["action_type"] = act_type
                if ds == "action_coverage":
                    te_row.update(start_day=r["start_day"], end_day=r["end_day"])
                fund_te_rows.append(te_row)
        write_jsonl(p, updated)

    f_manifest = json.loads((inp["fund_dir"] / "manifest.json").read_text(encoding="utf-8"))
    write_manifest(
        inp["fund_dir"],
        mode="fixture",
        scope=f_manifest["scope"],
        files=[
            {"path": fn, "rows": _count_jsonl_rows(inp["fund_dir"] / fn), "sha256": sha256_file(inp["fund_dir"] / fn)}
            for fn in ("metadata.jsonl", "nav.jsonl", "actions.jsonl", "action_coverage.jsonl")
        ],
        failures=[],
    )
    write_manifest(
        te_fund_dir,
        mode="fixture",
        scope=f_manifest["scope"],
        files=[write_jsonl(te_fund_dir / "time-evidence.jsonl", fund_te_rows)],
        failures=[],
    )

    return {
        **inp,
        "time_evidence_market_dir": te_market_dir,
        "time_evidence_fund_dir": te_fund_dir,
    }


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Q007 independent trading calendar & point-in-time data visibility auditor."
    )
    parser.add_argument("--market-dir", type=Path, help="Input directory from Swarm B (daily.jsonl, units.jsonl, manifest.json)")
    parser.add_argument("--fund-dir", type=Path, help="Input directory from Swarm D (metadata/nav/actions/action_coverage + manifest.json)")
    parser.add_argument("--calendar-dir", type=Path, help="Input directory containing sessions.jsonl & manifest.json")
    parser.add_argument("--cutoffs", type=Path, help="Path to cutoffs.jsonl (day + timezone-aware cutoff_at)")
    parser.add_argument(
        "--time-evidence-dir",
        action="append",
        type=Path,
        default=[],
        help="Optional read-only package dir containing time-evidence.jsonl, manifest.json, and raw/ (repeatable)",
    )
    parser.add_argument("--out-dir", type=Path, required=True, help="Output directory for audit artifacts")
    parser.add_argument("--demo", action="store_true", help="Generate minimal B/C/D fixture & delayed-NAV scenario and run audit")
    parser.add_argument("--codes", type=str, default=None, help="Optional comma-separated 6-digit ETF codes to audit")
    parser.add_argument("--start-day", type=str, default=None, help="Optional start date YYYY-MM-DD")
    parser.add_argument("--end-day", type=str, default=None, help="Optional end date YYYY-MM-DD")
    parser.add_argument(
        "--review-manifest",
        type=str,
        default=str(DEFAULT_REVIEW_MANIFEST),
        help="Path to review-20261229/manifest.json for dynamic comparison (pass 'none' to disable)",
    )
    parser.add_argument(
        "--delay-nav",
        action="append",
        default=[],
        help="Non-destructive scenario overlay CODE:DAY:AVAILABLE_AT (e.g. 512890:2026-12-23:2026-12-24T09:00:00+08:00)",
    )
    parser.add_argument("--build-calendar", action="store_true", help="Build standalone calendar package in --out-dir")
    parser.add_argument("--calendar-mode", type=str, default="local_snapshot", choices=sorted(VALID_MODES))
    parser.add_argument("--years", type=str, default="2022,2023,2024,2025,2026", help="Comma-separated years for --build-calendar")
    parser.add_argument("--fetch-public", action="store_true", help="Read-only fetch of public SSE/SZSE holiday notices during --build-calendar")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    review_path = None if str(args.review_manifest).lower() == "none" else Path(args.review_manifest)

    if args.build_calendar:
        years = [int(y.strip()) for y in args.years.split(",") if y.strip()]
        summary = build_official_calendar_package(
            args.out_dir,
            years=years,
            mode=args.calendar_mode,
            fetch_public=args.fetch_public,
        )
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0

    if args.demo:
        res = run_demo(args.out_dir, review_manifest_path=review_path)
        compact = {
            "mode": res["normal"]["mode"],
            "ready_for_full_q007_backtest": res["normal"]["ready_for_full_q007_backtest"],
            "normal_summary": res["normal"]["summary"],
            "delayed_nav_summary": res["delayed_nav"]["summary"],
            "out_dir": str(args.out_dir),
        }
        print(json.dumps(compact, ensure_ascii=False, indent=2))
        return 0 if (res["normal"]["integrity_passed"] and res["delayed_nav"]["integrity_passed"]) else 2

    missing_flags = [
        name
        for name, val in (
            ("--market-dir", args.market_dir),
            ("--fund-dir", args.fund_dir),
            ("--calendar-dir", args.calendar_dir),
            ("--cutoffs", args.cutoffs),
        )
        if val is None
    ]
    if missing_flags:
        print(f"Missing required arguments: {', '.join(missing_flags)} (or pass --demo / --build-calendar)", file=sys.stderr)
        return 2

    codes_list = [c.strip() for c in args.codes.split(",") if c.strip()] if args.codes else None
    report = run_evidence_check(
        market_dir=args.market_dir,
        fund_dir=args.fund_dir,
        calendar_dir=args.calendar_dir,
        cutoffs_path=args.cutoffs,
        out_dir=args.out_dir,
        codes=codes_list,
        start_day=args.start_day,
        end_day=args.end_day,
        review_manifest_path=review_path,
        delay_nav_specs=args.delay_nav,
        time_evidence_dirs=args.time_evidence_dir,
    )
    compact = {
        "mode": report["mode"],
        "integrity_passed": report["integrity_passed"],
        "integrity_errors_count": len(report["integrity_errors"]),
        "ready_for_full_q007_backtest": report["ready_for_full_q007_backtest"],
        "summary": report["summary"],
        "out_dir": str(args.out_dir),
    }
    print(json.dumps(compact, ensure_ascii=False, indent=2))
    return 0 if report["integrity_passed"] else 2


if __name__ == "__main__":
    raise SystemExit(main())

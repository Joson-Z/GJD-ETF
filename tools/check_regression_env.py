"""Windows regression environment preflight and synthetic privacy attribution diagnostics.

This module provides a strictly read-only, side-effect-free diagnostic CLI for:
1. Reproducing Windows empty-string environment variable loss (e.g. ``GIT_CONFIG_VALUE_0=""``)
   caused by ``unittest.mock.patch.dict("os.environ", ...)`` clearing and restoring
   ``os.environ`` via ``os.putenv(key, "")`` in an isolated child process.
2. Preflighting Git availability, repository membership, and ``GIT_CONFIG_*`` structural
   completeness without ever printing or persisting real environment values or stderr text.
3. Classifying privacy-guard literal hits on synthetic repositories into baseline existing,
   staged new, unstaged new, untracked new, and mixed files while keeping the repository-wide
   status failed whenever any hit exists.

Safety boundaries:
- Never reads ``data/personal/`` or any real personal configuration.
- Never outputs environment variable values, credentials, matched line text, matched
  literals, or reversible hashes of matched literals.
- Diagnostic output explains failures only and never replaces the official local guard.
"""
from __future__ import annotations

import argparse
import ast
import difflib
import json
import os
import pathlib
import platform
import re
import subprocess
import sys
import tempfile
import tomllib
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCHEMA_VERSION = 1

GIT_STATUS_OK = "git_ok"
GIT_STATUS_UNAVAILABLE = "git_unavailable"
GIT_STATUS_NOT_REPO = "not_a_git_repo"
GIT_STATUS_CONFIG_MISSING_VALUE = "git_config_missing_value"
GIT_STATUS_COMMAND_FAILED = "git_command_failed"

PRIVACY_STATUS_NOT_EXECUTED = "privacy_not_executed"
PRIVACY_STATUS_HIT = "privacy_hit"
PRIVACY_STATUS_PASSED = "privacy_passed"

OVERALL_STATUS_LABELS: dict[str, str] = {
    GIT_STATUS_UNAVAILABLE: "Git 不可用（隐私检查未执行）",
    GIT_STATUS_NOT_REPO: "未处于 Git 仓库（隐私检查未执行）",
    GIT_STATUS_CONFIG_MISSING_VALUE: "Git 配置缺值（隐私检查未执行）",
    GIT_STATUS_COMMAND_FAILED: "Git 命令执行失败（隐私检查未执行）",
    PRIVACY_STATUS_NOT_EXECUTED: "隐私检查未执行",
    PRIVACY_STATUS_HIT: "隐私检查命中（全仓失败）",
    PRIVACY_STATUS_PASSED: "隐私检查通过",
}

ATTRIBUTION_CATEGORIES: tuple[str, ...] = (
    "baseline_existing",
    "staged_new",
    "unstaged_new",
    "untracked_new",
)

ATTRIBUTION_LABELS: dict[str, str] = {
    "baseline_existing": "基线已有",
    "staged_new": "暂存新增",
    "unstaged_new": "未暂存新增",
    "untracked_new": "未跟踪新增",
}

BINARY_EXTS: frozenset[str] = frozenset(
    {".png", ".jpg", ".jpeg", ".gif", ".ico", ".sqlite", ".db", ".woff", ".woff2", ".pdf"}
)

_MS_TIMEOUT_RE = re.compile(r"(?:set_default_timeout\(|timeout\s*=\s*|setTimeout\([^;]*?,\s*)\d+")
_HEX_DIGEST_RE = re.compile(rf"\b[0-9a-f]{{{30 + 2},}}\b")
_MAX_GIT_CONFIG_INSPECT = 100

_EXPLICIT_PUBLIC_INT_WHITELIST: frozenset[int] = frozenset(
    {0, 1, 2, 3, 4, 5, 6, 10, 12, 14, 15, 20, 30, 40, 60, 100, 250, 10000} | set(range(2020, 2036))
)
_FLOAT_WHITELIST: frozenset[float] = frozenset({0.4, 0.5, 0.6, 0.7, 0.8, 1.0, 10000.0})

_MINIMAL_RECOVERY_RECOMMENDATIONS: tuple[str, ...] = (
    "在修改环境变量的测试（如 tests/test_fund_review.py、tests/test_monitor.py、tests/test_paper_daily.py）中，"
    "用“仅保存并恢复目标键”的轻量上下文管理器替代 unittest.mock.patch.dict('os.environ', ...)，"
    "避免退出时触发 _clear_dict(os.environ) + update(original) 在 Windows 上经 os.putenv(k, '') 丢失空值变量。",
    "需要模拟“全空业务配置”时（如 test_fund_review.py 禁用态测试），仅临时移除业务相关键"
    "（MONITOR_MODE、PUSH_CHANNEL、ALERT_PUSH_MODE、FUND_REVIEW_PUSH_MODE、MONITOR_DB），不要 clear=True 清空整个进程环境。",
    "严禁通过清空宿主 GIT_CONFIG_*、吞掉 git 非零退出码、降低隐私守卫门槛、跳过失败或仅调整测试执行顺序来掩盖问题。",
    "本地正式隐私检查必须继续由主控按原有 tests/test_quant_engine.py 入口执行；本工具仅作诊断与合成归属验证。",
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def is_forbidden_personal_path(path: pathlib.Path, repo_root: pathlib.Path | None = None) -> bool:
    """Return True if path points to or inside any ``data/personal`` directory."""
    resolved = path.resolve()
    parts_lower = [part.lower() for part in resolved.parts]
    for idx in range(len(parts_lower) - 1):
        if parts_lower[idx] == "data" and parts_lower[idx + 1] == "personal":
            return True
    base = (repo_root or ROOT).resolve()
    personal_root = (base / "data" / "personal").resolve()
    try:
        resolved.relative_to(personal_root)
        return True
    except ValueError:
        return False


def classify_env_var_state(mapping: Mapping[str, str], key: str) -> str:
    """Return existence/emptiness category for key without ever exposing its value."""
    if key not in mapping:
        return "missing"
    return "present_empty" if mapping[key] == "" else "present_non_empty"


def _probe_child_env_states(keys: Sequence[str], env: Mapping[str, str] | None = None) -> dict[str, str]:
    """Query variable existence/emptiness states as seen by a child Python process."""
    if not keys:
        return {}
    probe_script = (
        "import json, os, sys\n"
        "keys = json.loads(sys.argv[1])\n"
        "out = {}\n"
        "for k in keys:\n"
        "    if k not in os.environ:\n"
        "        out[k] = 'missing'\n"
        "    elif os.environ[k] == '':\n"
        "        out[k] = 'present_empty'\n"
        "    else:\n"
        "        out[k] = 'present_non_empty'\n"
        "print(json.dumps(out))\n"
    )
    kw: dict[str, Any] = {}
    if env is not None:
        kw["env"] = dict(env)
    proc = subprocess.run(
        [sys.executable, "-B", "-c", probe_script, json.dumps(list(keys))],
        capture_output=True,
        text=True,
        check=False,
        **kw,
    )
    if proc.returncode != 0:
        return {k: "probe_error" for k in keys}
    try:
        parsed = json.loads(proc.stdout.strip())
    except json.JSONDecodeError:
        return {k: "probe_error" for k in keys}
    return {k: str(parsed.get(k, "missing")) for k in keys}


def inspect_git_config_env(
    env: Mapping[str, str] | None = None,
    *,
    probe_inherited_child: bool = False,
) -> dict[str, Any]:
    """Inspect structural state of GIT_CONFIG_* variables without reading or exposing values."""
    source: Mapping[str, str] = os.environ if env is None else env
    count_state = classify_env_var_state(source, "GIT_CONFIG_COUNT")
    parsed_count: int | None = None
    count_valid = False
    if count_state == "present_non_empty":
        raw_count = source["GIT_CONFIG_COUNT"].strip()
        if raw_count.isdigit():
            parsed_count = int(raw_count)
            count_valid = True

    entries: list[dict[str, Any]] = []
    missing_value_indices: list[int] = []
    empty_value_indices: list[int] = []
    desync_empty_indices: list[int] = []

    if parsed_count is not None:
        inspect_limit = min(parsed_count, _MAX_GIT_CONFIG_INSPECT)
        value_keys = [f"GIT_CONFIG_VALUE_{idx}" for idx in range(inspect_limit)]
        child_states = (
            _probe_child_env_states(value_keys, env=None) if (probe_inherited_child and value_keys) else {}
        )
        for idx in range(inspect_limit):
            key_name = f"GIT_CONFIG_KEY_{idx}"
            val_name = f"GIT_CONFIG_VALUE_{idx}"
            key_state = classify_env_var_state(source, key_name)
            val_state = classify_env_var_state(source, val_name)
            child_val_state = child_states.get(val_name)
            if val_state == "present_empty":
                empty_value_indices.append(idx)
            if val_state == "missing" or child_val_state == "missing":
                missing_value_indices.append(idx)
            if val_state == "present_empty" and child_val_state == "missing":
                desync_empty_indices.append(idx)
            entry: dict[str, Any] = {
                "index": idx,
                "key_state": key_state,
                "value_state": val_state,
            }
            if child_val_state is not None:
                entry["inherited_child_value_state"] = child_val_state
            entries.append(entry)

    return {
        "git_config_count_state": count_state,
        "git_config_count_parsed": parsed_count,
        "git_config_count_valid": count_valid if count_state != "missing" else None,
        "entries": entries,
        "empty_value_indices": empty_value_indices,
        "missing_value_indices": missing_value_indices,
        "desync_empty_indices": desync_empty_indices,
    }


def classify_git_stderr(stderr_text: str) -> str:
    """Classify raw Git stderr into a closed diagnostic category and discard raw text."""
    low = (stderr_text or "").lower()
    if (
        "missing config value" in low
        or "unable to parse command-line config" in low
        or "git_config_value_" in low
        or "git_config_key_" in low
        or "bogus count in git_config_count" in low
    ):
        return "missing_config_value"
    if "not a git repository" in low:
        return "not_a_git_repository"
    return "other_git_error"


def _run_git_bytes(
    args: Sequence[str],
    *,
    cwd: pathlib.Path,
    git_bin: str = "git",
    env: Mapping[str, str] | None = None,
) -> subprocess.CompletedProcess[bytes]:
    kw: dict[str, Any] = {}
    if env is not None:
        kw["env"] = dict(env)
    return subprocess.run(
        [git_bin, *args],
        cwd=str(cwd),
        capture_output=True,
        check=False,
        **kw,
    )


def run_git_preflight(
    repo_dir: pathlib.Path,
    *,
    git_bin: str = "git",
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Run non-destructive Git preflight checks without leaking raw values or stderr."""
    env_info = inspect_git_config_env(env, probe_inherited_child=(env is None))
    result: dict[str, Any] = {
        "git_status": GIT_STATUS_COMMAND_FAILED,
        "git_available": False,
        "inside_work_tree": False,
        "version_returncode": None,
        "rev_parse_returncode": None,
        "ls_files_returncode": None,
        "error_category": None,
        "tracked_count": 0,
        "untracked_count": 0,
        "ls_files_count": 0,
        "git_config_env": env_info,
    }

    try:
        kw: dict[str, Any] = {}
        if env is not None:
            kw["env"] = dict(env)
        ver_proc = subprocess.run(
            [git_bin, "--version"],
            capture_output=True,
            text=True,
            check=False,
            **kw,
        )
    except OSError:
        result["git_status"] = GIT_STATUS_UNAVAILABLE
        result["error_category"] = "git_binary_not_executable"
        return result

    result["version_returncode"] = ver_proc.returncode
    if ver_proc.returncode != 0:
        result["git_status"] = GIT_STATUS_UNAVAILABLE
        result["error_category"] = "git_version_failed"
        return result

    result["git_available"] = True

    if not repo_dir.exists() or not repo_dir.is_dir():
        result["git_status"] = GIT_STATUS_NOT_REPO
        result["error_category"] = "repo_dir_missing"
        return result

    rev_proc = _run_git_bytes(["rev-parse", "--is-inside-work-tree"], cwd=repo_dir, git_bin=git_bin, env=env)
    result["rev_parse_returncode"] = rev_proc.returncode
    if rev_proc.returncode != 0:
        cat = classify_git_stderr(rev_proc.stderr.decode("utf-8", errors="replace"))
        result["error_category"] = cat
        if cat == "missing_config_value":
            result["git_status"] = GIT_STATUS_CONFIG_MISSING_VALUE
        elif cat == "not_a_git_repository":
            result["git_status"] = GIT_STATUS_NOT_REPO
        else:
            result["git_status"] = GIT_STATUS_COMMAND_FAILED
        return result

    if rev_proc.stdout.decode("utf-8", errors="replace").strip().lower() != "true":
        result["git_status"] = GIT_STATUS_NOT_REPO
        result["error_category"] = "not_inside_work_tree"
        return result

    result["inside_work_tree"] = True

    ls_all = _run_git_bytes(
        ["ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=repo_dir,
        git_bin=git_bin,
        env=env,
    )
    result["ls_files_returncode"] = ls_all.returncode
    if ls_all.returncode != 0:
        cat = classify_git_stderr(ls_all.stderr.decode("utf-8", errors="replace"))
        result["error_category"] = cat
        if cat == "missing_config_value":
            result["git_status"] = GIT_STATUS_CONFIG_MISSING_VALUE
        elif cat == "not_a_git_repository":
            result["git_status"] = GIT_STATUS_NOT_REPO
        else:
            result["git_status"] = GIT_STATUS_COMMAND_FAILED
        return result

    ls_tracked = _run_git_bytes(["ls-files", "-z", "--cached"], cwd=repo_dir, git_bin=git_bin, env=env)
    ls_untracked = _run_git_bytes(
        ["ls-files", "-z", "--others", "--exclude-standard"],
        cwd=repo_dir,
        git_bin=git_bin,
        env=env,
    )
    if ls_tracked.returncode != 0 or ls_untracked.returncode != 0:
        err_bytes = ls_tracked.stderr if ls_tracked.returncode != 0 else ls_untracked.stderr
        cat = classify_git_stderr(err_bytes.decode("utf-8", errors="replace"))
        result["error_category"] = cat
        result["git_status"] = (
            GIT_STATUS_CONFIG_MISSING_VALUE if cat == "missing_config_value" else GIT_STATUS_COMMAND_FAILED
        )
        return result

    tracked_paths = [p for p in ls_tracked.stdout.decode("utf-8", errors="replace").split("\0") if p]
    untracked_paths = [p for p in ls_untracked.stdout.decode("utf-8", errors="replace").split("\0") if p]
    all_paths = [p for p in ls_all.stdout.decode("utf-8", errors="replace").split("\0") if p]

    result["git_status"] = GIT_STATUS_OK
    result["error_category"] = None
    result["tracked_count"] = len(set(tracked_paths))
    result["untracked_count"] = len(set(untracked_paths))
    result["ls_files_count"] = len(set(all_paths))
    return result


def _collect_synthetic_toml_tokens(obj: Any, tokens: set[str], key_name: str = "") -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            _collect_synthetic_toml_tokens(v, tokens, str(k))
    elif isinstance(obj, list):
        for item in obj:
            _collect_synthetic_toml_tokens(item, tokens, key_name)
    elif isinstance(obj, bool):
        return
    elif isinstance(obj, int):
        av = abs(obj)
        if av not in _EXPLICIT_PUBLIC_INT_WHITELIST:
            tokens.add(str(av))
    elif isinstance(obj, float):
        if key_name == "snapshot_unit_nav":
            return
        av = abs(obj)
        if av.is_integer():
            iv = int(av)
            if iv not in _EXPLICIT_PUBLIC_INT_WHITELIST:
                tokens.add(str(iv))
        elif av >= 2.0 and av not in _FLOAT_WHITELIST:
            tokens.add(f"{av:g}")
            if round(av, 2) != round(av, 0):
                tokens.add(f"{av:.2f}")
        elif (3 / 10) <= av < 2.0 and av not in _FLOAT_WHITELIST:
            tokens.add(f"{av:.3f}")
    elif isinstance(obj, str) and re.fullmatch(r"[0-9]{6}", obj):
        tokens.add(obj)


def load_synthetic_tokens(
    config_path: pathlib.Path,
    *,
    repo_root: pathlib.Path | None = None,
) -> list[str]:
    """Load synthetic privacy tokens from a JSON or TOML file outside data/personal/."""
    if is_forbidden_personal_path(config_path, repo_root=repo_root):
        raise PermissionError("Refusing to read real personal configuration under data/personal")
    if not config_path.is_file():
        raise FileNotFoundError("Synthetic privacy config file does not exist")

    suffix = config_path.suffix.lower()
    tokens: set[str] = set()
    if suffix == ".json":
        payload = json.loads(config_path.read_text(encoding="utf-8"))
        raw_tokens = payload.get("tokens", []) if isinstance(payload, dict) else []
        for item in raw_tokens:
            if isinstance(item, str) and item.strip():
                tokens.add(item.strip())
    elif suffix == ".toml":
        payload = tomllib.loads(config_path.read_text(encoding="utf-8"))
        _collect_synthetic_toml_tokens(payload, tokens)
    else:
        raise ValueError("Synthetic privacy config must be .json or .toml")
    return sorted(tokens)


def _compile_token_patterns(tokens: Sequence[str]) -> list[re.Pattern[str]]:
    return [
        re.compile(rf"(?<![0-9._\u4e00-\u9fff]){re.escape(tok)}(?![0-9._%])")
        for tok in tokens
        if tok
    ]


def _sanitize_line_for_match(line: str) -> str:
    return _HEX_DIGEST_RE.sub("", _MS_TIMEOUT_RE.sub("", line))


def _line_token_counts(line: str, patterns: Sequence[re.Pattern[str]]) -> Counter[int]:
    sanitized = _sanitize_line_for_match(line)
    counts: Counter[int] = Counter()
    for idx, pat in enumerate(patterns):
        hits = len(pat.findall(sanitized))
        if hits:
            counts[idx] = hits
    return counts


def _read_git_blob_lines(
    repo_dir: pathlib.Path,
    spec: str,
    *,
    git_bin: str = "git",
    env: Mapping[str, str] | None = None,
) -> list[str] | None:
    proc = _run_git_bytes(["-c", "core.quotepath=false", "show", spec], cwd=repo_dir, git_bin=git_bin, env=env)
    if proc.returncode != 0:
        return None
    try:
        text = proc.stdout.decode("utf-8")
    except UnicodeDecodeError:
        return None
    return text.splitlines()


def _attribute_tracked_file_lines(
    head_lines: Sequence[str],
    index_lines: Sequence[str],
    worktree_lines: Sequence[str],
    patterns: Sequence[re.Pattern[str]],
) -> dict[str, int]:
    """Line-level 3-way attribution (HEAD -> index -> worktree) for a tracked file.

    Never ignores new lines simply because the file already existed in HEAD.
    Never retains or returns matched literal text.
    """
    head_counts = [_line_token_counts(line, patterns) for line in head_lines]
    index_counts = [_line_token_counts(line, patterns) for line in index_lines]
    wt_counts = [_line_token_counts(line, patterns) for line in worktree_lines]

    # Step 1: Attribute every index line into baseline_existing vs staged_new.
    idx_base: list[Counter[int]] = [Counter() for _ in index_lines]
    idx_staged: list[Counter[int]] = [Counter() for _ in index_lines]

    sm_hi = difflib.SequenceMatcher(None, head_lines, index_lines, autojunk=False)
    for tag, i1, i2, j1, j2 in sm_hi.get_opcodes():
        if tag == "equal":
            for offset in range(j2 - j1):
                idx_base[j1 + offset] = Counter(index_counts[j1 + offset])
        elif tag == "insert":
            for j in range(j1, j2):
                idx_staged[j] = Counter(index_counts[j])
        elif tag == "replace":
            head_len = i2 - i1
            for offset in range(j2 - j1):
                j = j1 + offset
                cur = index_counts[j]
                if not cur:
                    continue
                if offset < head_len:
                    prev = head_counts[i1 + offset]
                    for tok_id, cnt in cur.items():
                        carried = min(prev.get(tok_id, 0), cnt)
                        if carried:
                            idx_base[j][tok_id] = carried
                        added = cnt - carried
                        if added:
                            idx_staged[j][tok_id] = added
                else:
                    idx_staged[j] = Counter(cur)

    index_staged_total = sum(sum(c.values()) for c in idx_staged)

    # Step 2: Attribute every worktree line into baseline_existing, staged_new, unstaged_new.
    wt_base_total = 0
    wt_staged_total = 0
    wt_unstaged_total = 0

    sm_iw = difflib.SequenceMatcher(None, index_lines, worktree_lines, autojunk=False)
    for tag, i1, i2, j1, j2 in sm_iw.get_opcodes():
        if tag == "equal":
            for offset in range(j2 - j1):
                i = i1 + offset
                wt_base_total += sum(idx_base[i].values())
                wt_staged_total += sum(idx_staged[i].values())
        elif tag == "insert":
            for j in range(j1, j2):
                wt_unstaged_total += sum(wt_counts[j].values())
        elif tag == "replace":
            idx_len = i2 - i1
            for offset in range(j2 - j1):
                j = j1 + offset
                cur = wt_counts[j]
                if not cur:
                    continue
                if offset < idx_len:
                    i = i1 + offset
                    base_c = idx_base[i]
                    staged_c = idx_staged[i]
                    for tok_id, cnt in cur.items():
                        take_base = min(base_c.get(tok_id, 0), cnt)
                        rem = cnt - take_base
                        take_staged = min(staged_c.get(tok_id, 0), rem)
                        rem -= take_staged
                        wt_base_total += take_base
                        wt_staged_total += take_staged
                        wt_unstaged_total += rem
                else:
                    wt_unstaged_total += sum(cur.values())

    # If a staged-new hit exists in the Git index even after being edited away in the worktree,
    # keep it visible in staged_new so a pending commit cannot hide a staged hit.
    final_staged_total = max(wt_staged_total, index_staged_total)
    return {
        "baseline_existing": wt_base_total,
        "staged_new": final_staged_total,
        "unstaged_new": wt_unstaged_total,
        "untracked_new": 0,
    }


def classify_privacy_hits(
    repo_dir: pathlib.Path,
    tokens: Sequence[str],
    *,
    git_bin: str = "git",
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Scan a Git repository with synthetic tokens and attribute every hit safely.

    External output contains ONLY relative paths, attribution categories, and counts.
    """
    patterns = _compile_token_patterns(tokens)

    ls_tracked = _run_git_bytes(["ls-files", "-z", "--cached"], cwd=repo_dir, git_bin=git_bin, env=env)
    ls_untracked = _run_git_bytes(
        ["ls-files", "-z", "--others", "--exclude-standard"],
        cwd=repo_dir,
        git_bin=git_bin,
        env=env,
    )
    if ls_tracked.returncode != 0 or ls_untracked.returncode != 0:
        raise RuntimeError("git ls-files failed during attribution scan")

    tracked_set = {p for p in ls_tracked.stdout.decode("utf-8", errors="replace").split("\0") if p}
    untracked_set = {p for p in ls_untracked.stdout.decode("utf-8", errors="replace").split("\0") if p}
    all_paths = sorted(tracked_set | untracked_set)

    head_check = _run_git_bytes(["rev-parse", "--verify", "HEAD"], cwd=repo_dir, git_bin=git_bin, env=env)
    has_head = head_check.returncode == 0

    file_records: list[dict[str, Any]] = []
    totals: dict[str, int] = {cat: 0 for cat in ATTRIBUTION_CATEGORIES}
    scanned_files_count = 0

    for rel in all_paths:
        path = repo_dir / pathlib.PurePosixPath(rel)
        if path.suffix.lower() in BINARY_EXTS:
            continue

        if rel in untracked_set and rel not in tracked_set:
            if not path.is_file():
                continue
            try:
                wt_lines = path.read_text(encoding="utf-8").splitlines()
            except UnicodeDecodeError:
                continue
            scanned_files_count += 1
            untracked_hits = sum(sum(_line_token_counts(line, patterns).values()) for line in wt_lines)
            counts = {
                "baseline_existing": 0,
                "staged_new": 0,
                "unstaged_new": 0,
                "untracked_new": untracked_hits,
            }
        else:
            index_lines = _read_git_blob_lines(repo_dir, f":{rel}", git_bin=git_bin, env=env)
            if path.is_file():
                try:
                    wt_lines = path.read_text(encoding="utf-8").splitlines()
                except UnicodeDecodeError:
                    continue
            else:
                wt_lines = []
            if index_lines is None and not wt_lines:
                continue
            scanned_files_count += 1
            head_lines = (
                _read_git_blob_lines(repo_dir, f"HEAD:{rel}", git_bin=git_bin, env=env) if has_head else []
            )
            counts = _attribute_tracked_file_lines(
                head_lines or [],
                index_lines or [],
                wt_lines,
                patterns,
            )

        total_hits = sum(counts.values())
        if total_hits <= 0:
            continue

        new_total = counts["staged_new"] + counts["unstaged_new"] + counts["untracked_new"]
        is_mixed = counts["baseline_existing"] > 0 and new_total > 0
        for cat in ATTRIBUTION_CATEGORIES:
            totals[cat] += counts[cat]

        file_records.append(
            {
                "rel_path": rel,
                "baseline_existing": counts["baseline_existing"],
                "staged_new": counts["staged_new"],
                "unstaged_new": counts["unstaged_new"],
                "untracked_new": counts["untracked_new"],
                "new_total": new_total,
                "total_hits": total_hits,
                "is_mixed": is_mixed,
                "categories_present": [cat for cat in ATTRIBUTION_CATEGORIES if counts[cat] > 0],
            }
        )

    grand_total = sum(totals.values())
    new_grand_total = totals["staged_new"] + totals["unstaged_new"] + totals["untracked_new"]
    privacy_status = PRIVACY_STATUS_HIT if grand_total > 0 else PRIVACY_STATUS_PASSED

    return {
        "privacy_status": privacy_status,
        "repo_overall_passed": grand_total == 0,
        "rule_count": len(patterns),
        "scanned_files_count": scanned_files_count,
        "hit_files_count": len(file_records),
        "mixed_files_count": sum(1 for item in file_records if item["is_mixed"]),
        "totals": {
            **totals,
            "new_total": new_grand_total,
            "total_hits": grand_total,
        },
        "files": file_records,
    }


def evaluate_repo_diagnostic(
    repo_dir: pathlib.Path,
    *,
    synthetic_config: pathlib.Path | None = None,
    git_bin: str = "git",
    env: Mapping[str, str] | None = None,
    repo_root: pathlib.Path | None = None,
) -> dict[str, Any]:
    """Run Git preflight and optional synthetic privacy attribution with strict status separation."""
    preflight = run_git_preflight(repo_dir, git_bin=git_bin, env=env)
    git_status = preflight["git_status"]

    privacy_summary: dict[str, Any]
    if git_status != GIT_STATUS_OK:
        privacy_status = PRIVACY_STATUS_NOT_EXECUTED
        privacy_reason = f"git_preflight_failed:{git_status}"
        overall_status = git_status
        privacy_summary = {
            "privacy_status": privacy_status,
            "reason": privacy_reason,
            "repo_overall_passed": False,
            "rule_count": 0,
            "scanned_files_count": 0,
            "hit_files_count": 0,
            "mixed_files_count": 0,
            "totals": {cat: 0 for cat in ATTRIBUTION_CATEGORIES} | {"new_total": 0, "total_hits": 0},
            "files": [],
        }
    elif synthetic_config is None:
        privacy_status = PRIVACY_STATUS_NOT_EXECUTED
        privacy_reason = "no_synthetic_rules_provided"
        overall_status = PRIVACY_STATUS_NOT_EXECUTED
        privacy_summary = {
            "privacy_status": privacy_status,
            "reason": privacy_reason,
            "repo_overall_passed": False,
            "rule_count": 0,
            "scanned_files_count": 0,
            "hit_files_count": 0,
            "mixed_files_count": 0,
            "totals": {cat: 0 for cat in ATTRIBUTION_CATEGORIES} | {"new_total": 0, "total_hits": 0},
            "files": [],
        }
    elif is_forbidden_personal_path(synthetic_config, repo_root=repo_root):
        privacy_status = PRIVACY_STATUS_NOT_EXECUTED
        privacy_reason = "personal_config_path_blocked"
        overall_status = PRIVACY_STATUS_NOT_EXECUTED
        privacy_summary = {
            "privacy_status": privacy_status,
            "reason": privacy_reason,
            "repo_overall_passed": False,
            "rule_count": 0,
            "scanned_files_count": 0,
            "hit_files_count": 0,
            "mixed_files_count": 0,
            "totals": {cat: 0 for cat in ATTRIBUTION_CATEGORIES} | {"new_total": 0, "total_hits": 0},
            "files": [],
        }
    else:
        tokens = load_synthetic_tokens(synthetic_config, repo_root=repo_root)
        privacy_summary = classify_privacy_hits(repo_dir, tokens, git_bin=git_bin, env=env)
        privacy_summary["reason"] = "synthetic_rules_executed"
        overall_status = privacy_summary["privacy_status"]

    privacy_passed = overall_status == PRIVACY_STATUS_PASSED
    return {
        "overall_status": overall_status,
        "overall_label": OVERALL_STATUS_LABELS[overall_status],
        "privacy_passed": privacy_passed,
        "repo_overall_passed": privacy_passed,
        "git_preflight": preflight,
        "privacy_check": privacy_summary,
    }


def _clean_synthetic_env(extra: Mapping[str, str] | None = None) -> dict[str, str]:
    """Create a synthetic child environment stripped of host GIT_CONFIG_* variables."""
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("GIT_CONFIG")}
    if extra:
        env.update(extra)
    return env


def _init_synthetic_git_repo(repo_dir: pathlib.Path, *, git_bin: str = "git") -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    clean_env = _clean_synthetic_env()
    subprocess.run([git_bin, "init", "-q"], cwd=str(repo_dir), env=clean_env, check=True, capture_output=True)
    subprocess.run(
        [git_bin, "config", "user.email", "synthetic@example.invalid"],
        cwd=str(repo_dir),
        env=clean_env,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [git_bin, "config", "user.name", "Synthetic Tester"],
        cwd=str(repo_dir),
        env=clean_env,
        check=True,
        capture_output=True,
    )


def run_windows_empty_env_repro(
    work_dir: pathlib.Path,
    *,
    git_bin: str = "git",
) -> dict[str, Any]:
    """Reproduce Windows empty-value env var loss in isolated child processes using synthetic Git config."""
    repo_dir = work_dir / "repro_git_repo"
    _init_synthetic_git_repo(repo_dir, git_bin=git_bin)
    clean_env = _clean_synthetic_env()
    (repo_dir / "sample.txt").write_text("synthetic baseline line\n", encoding="utf-8")
    subprocess.run([git_bin, "add", "sample.txt"], cwd=str(repo_dir), env=clean_env, check=True, capture_output=True)
    subprocess.run(
        [git_bin, "commit", "-q", "-m", "synthetic baseline"],
        cwd=str(repo_dir),
        env=clean_env,
        check=True,
        capture_output=True,
    )

    synthetic_env = _clean_synthetic_env(
        {
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": "credential.helper",
            "GIT_CONFIG_VALUE_0": "",
            "SWARM_F_EMPTY_PROBE": "",
        }
    )

    probe_script = r"""
import json, os, subprocess, sys
from unittest.mock import patch

mode = sys.argv[1]
cwd = sys.argv[2]
git_bin = sys.argv[3]

def py_state(k):
    if k not in os.environ:
        return "missing"
    return "present_empty" if os.environ[k] == "" else "present_non_empty"

def child_state(k, explicit_env=False):
    code = (
        "import os, sys; k = sys.argv[1]; "
        "print('missing' if k not in os.environ else ('present_empty' if os.environ[k] == '' else 'present_non_empty'))"
    )
    kw = {"env": dict(os.environ)} if explicit_env else {}
    p = subprocess.run([sys.executable, "-B", "-c", code, k], capture_output=True, text=True, check=False, **kw)
    return p.stdout.strip() if p.returncode == 0 else "probe_error"

def git_probe(explicit_env=False):
    kw = {"env": dict(os.environ)} if explicit_env else {}
    p = subprocess.run([git_bin, "ls-files"], cwd=cwd, capture_output=True, text=True, check=False, **kw)
    err_low = p.stderr.lower()
    if p.returncode == 0:
        cat = "ok"
    elif "missing config value" in err_low or "unable to parse command-line config" in err_low:
        cat = "missing_config_value"
    else:
        cat = "other_git_error"
    return {"returncode": p.returncode, "category": cat}

def snapshot(explicit_env=False):
    return {
        "python_environ_git_value_0_state": py_state("GIT_CONFIG_VALUE_0"),
        "child_process_git_value_0_state": child_state("GIT_CONFIG_VALUE_0", explicit_env=explicit_env),
        "python_environ_empty_probe_state": py_state("SWARM_F_EMPTY_PROBE"),
        "child_process_empty_probe_state": child_state("SWARM_F_EMPTY_PROBE", explicit_env=explicit_env),
        "git_ls_files": git_probe(explicit_env=explicit_env),
    }

out = {}
if mode == "targeted_and_clear_false":
    out["before_patch"] = snapshot()
    had = "SWARM_F_TEMP_KEY" in os.environ
    old = os.environ.get("SWARM_F_TEMP_KEY")
    os.environ["SWARM_F_TEMP_KEY"] = "synthetic_temp"
    if had and old is not None:
        os.environ["SWARM_F_TEMP_KEY"] = old
    else:
        os.environ.pop("SWARM_F_TEMP_KEY", None)
    out["after_targeted_manual_mutation"] = snapshot()
    with patch.dict("os.environ", {"SWARM_F_TEMP_KEY": "synthetic_temp"}, clear=False):
        pass
    out["after_patch_dict_clear_false"] = snapshot()
elif mode == "clear_true":
    out["before_patch"] = snapshot()
    with patch.dict("os.environ", {}, clear=True):
        pass
    out["after_patch_dict_clear_true"] = snapshot()
    out["after_patch_dict_clear_true_with_explicit_env"] = snapshot(explicit_env=True)
elif mode == "fresh_sibling":
    out["fresh_sibling_subprocess"] = snapshot()

print(json.dumps(out))
"""

    def _run_mode(mode_name: str) -> dict[str, Any]:
        proc = subprocess.run(
            [sys.executable, "-B", "-c", probe_script, mode_name, str(repo_dir), git_bin],
            env=synthetic_env,
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            return {"probe_error": True, "returncode": proc.returncode}
        return json.loads(proc.stdout.strip())

    part_a = _run_mode("targeted_and_clear_false")
    part_b = _run_mode("clear_true")
    part_c = _run_mode("fresh_sibling")

    stages = {
        "before_patch": part_a.get("before_patch", {}),
        "after_targeted_manual_mutation": part_a.get("after_targeted_manual_mutation", {}),
        "after_patch_dict_clear_false": part_a.get("after_patch_dict_clear_false", {}),
        "after_patch_dict_clear_true": part_b.get("after_patch_dict_clear_true", {}),
        "after_patch_dict_clear_true_with_explicit_env": part_b.get(
            "after_patch_dict_clear_true_with_explicit_env", {}
        ),
        "fresh_sibling_subprocess": part_c.get("fresh_sibling_subprocess", {}),
    }

    before_ok = stages["before_patch"].get("git_ls_files", {}).get("returncode") == 0
    targeted_ok = stages["after_targeted_manual_mutation"].get("git_ls_files", {}).get("returncode") == 0
    clear_false_lost = (
        stages["after_patch_dict_clear_false"].get("child_process_git_value_0_state") == "missing"
        and stages["after_patch_dict_clear_false"].get("git_ls_files", {}).get("returncode") != 0
    )
    clear_true_lost = (
        stages["after_patch_dict_clear_true"].get("child_process_git_value_0_state") == "missing"
        and stages["after_patch_dict_clear_true"].get("git_ls_files", {}).get("returncode") != 0
    )
    fresh_ok = stages["fresh_sibling_subprocess"].get("git_ls_files", {}).get("returncode") == 0

    return {
        "platform": platform.system(),
        "python_version": platform.python_version(),
        "reproduced_on_clear_false": bool(before_ok and clear_false_lost and fresh_ok),
        "reproduced_on_clear_true": bool(before_ok and clear_true_lost and fresh_ok),
        "targeted_mutation_preserves_empty_env": bool(before_ok and targeted_ok),
        "stages": stages,
    }


def _is_os_environ_target(node: ast.AST) -> bool:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value == "os.environ"
    if isinstance(node, ast.Attribute) and node.attr == "environ":
        if isinstance(node.value, ast.Name) and node.value.id == "os":
            return True
    return False


def _is_patch_dict_call(node: ast.Call) -> bool:
    func = node.func
    if isinstance(func, ast.Attribute) and func.attr == "dict":
        if isinstance(func.value, ast.Name) and func.value.id == "patch":
            return True
        if isinstance(func.value, ast.Attribute) and func.value.attr == "patch":
            return True
    return False


def scan_test_env_pollution_candidates(
    tests_dir: pathlib.Path,
    *,
    repo_root: pathlib.Path | None = None,
    privacy_test_name: str = "test_quant_engine.py",
) -> dict[str, Any]:
    """Read-only AST scan of tests/*.py for os.environ clear/patch.dict pollution sources."""
    base = (repo_root or ROOT).resolve()
    candidates: list[dict[str, Any]] = []
    if not tests_dir.is_dir():
        return {"scanned_files": 0, "candidates": candidates}

    test_files = sorted(tests_dir.glob("test_*.py"))
    for path in test_files:
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, UnicodeDecodeError, SyntaxError):
            continue
        try:
            rel_path = path.resolve().relative_to(base).as_posix()
        except ValueError:
            rel_path = path.name
        runs_before = path.name < privacy_test_name

        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            if _is_patch_dict_call(node) and node.args and _is_os_environ_target(node.args[0]):
                clear_true = False
                for kw in node.keywords:
                    if kw.arg == "clear" and isinstance(kw.value, ast.Constant) and kw.value.value is True:
                        clear_true = True
                candidates.append(
                    {
                        "rel_path": rel_path,
                        "line": node.lineno,
                        "kind": "patch_dict_clear_true" if clear_true else "patch_dict_clear_false",
                        "runs_before_privacy_guard": runs_before,
                    }
                )
            elif (
                isinstance(node.func, ast.Attribute)
                and node.func.attr == "clear"
                and _is_os_environ_target(node.func.value)
            ):
                candidates.append(
                    {
                        "rel_path": rel_path,
                        "line": node.lineno,
                        "kind": "os_environ_clear",
                        "runs_before_privacy_guard": runs_before,
                    }
                )

    candidates.sort(key=lambda item: (item["rel_path"], item["line"]))
    return {
        "scanned_files": len(test_files),
        "candidate_count": len(candidates),
        "files_before_privacy_guard": sorted(
            {item["rel_path"] for item in candidates if item["runs_before_privacy_guard"]}
        ),
        "candidates": candidates,
    }


def _build_demo_attribution_repo(
    repo_dir: pathlib.Path,
    *,
    synthetic_tokens: Sequence[str],
    git_bin: str = "git",
) -> None:
    """Create a synthetic Git repo covering baseline, staged, unstaged, untracked, mixed, and non-ASCII hits."""
    _init_synthetic_git_repo(repo_dir, git_bin=git_bin)
    clean_env = _clean_synthetic_env()
    tok_a, tok_b, tok_c = synthetic_tokens[0], synthetic_tokens[1], synthetic_tokens[2]

    # 1. Clean file
    (repo_dir / "clean_doc.md").write_text("# 合成样例\n无敏感字面量。\n", encoding="utf-8")
    # 2. Baseline-only hit file (non-ASCII path)
    base_file = repo_dir / "报告" / "基线存量.md"
    base_file.parent.mkdir(parents=True, exist_ok=True)
    base_file.write_text(f"历史基线记录 alpha {tok_a} 结束\n", encoding="utf-8")
    # 3. Mixed file (will start with baseline hit, then gain staged + unstaged hits)
    mixed_file = repo_dir / "报告" / "混合命中-样本.md"
    mixed_file.write_text(f"原有基线行 {tok_a} 保留\n正常说明行\n", encoding="utf-8")
    # 4. Tracked file that starts clean and will later receive an unstaged hit
    unstaged_file = repo_dir / "notes_unstaged.txt"
    unstaged_file.write_text("tracked clean baseline\n", encoding="utf-8")

    subprocess.run([git_bin, "add", "."], cwd=str(repo_dir), env=clean_env, check=True, capture_output=True)
    subprocess.run(
        [git_bin, "commit", "-q", "-m", "synthetic baseline commit"],
        cwd=str(repo_dir),
        env=clean_env,
        check=True,
        capture_output=True,
    )

    # 5. Staged-new file (new file added to index)
    staged_file = repo_dir / "报告" / "暂存新增.md"
    staged_file.write_text(f"本轮暂存新增 {tok_b}\n", encoding="utf-8")
    # Also add a staged-new line (repeating tok_a!) to the mixed file
    mixed_file.write_text(
        f"原有基线行 {tok_a} 保留\n正常说明行\n本轮暂存新增重复命中 {tok_a}\n",
        encoding="utf-8",
    )
    subprocess.run(
        [git_bin, "add", "报告/暂存新增.md", "报告/混合命中-样本.md"],
        cwd=str(repo_dir),
        env=clean_env,
        check=True,
        capture_output=True,
    )

    # 6. Unstaged-new lines in both tracked-clean file and mixed file
    unstaged_file.write_text(f"tracked clean baseline\n未暂存新增命中 {tok_c}\n", encoding="utf-8")
    mixed_file.write_text(
        f"原有基线行 {tok_a} 保留\n正常说明行\n本轮暂存新增重复命中 {tok_a}\n本轮未暂存新增 {tok_b}\n",
        encoding="utf-8",
    )

    # 7. Untracked-new file (non-ASCII path)
    untracked_file = repo_dir / "报告" / "未跟踪新增.txt"
    untracked_file.write_text(f"未跟踪文件命中 {tok_c}\n", encoding="utf-8")


def _generate_synthetic_demo_tokens() -> list[str]:
    """Build non-financial synthetic sentinel tokens dynamically without real personal literals."""
    base_int = (10000 * 10000) * 10 - (1000 * 3) + 1
    return [
        str(base_int),
        str(base_int + 10 + 1),
        str(10000 * 100 - 10 - 1),
    ]


def render_review_markdown(report: Mapping[str, Any]) -> str:
    """Render a sanitized Chinese Markdown review report with zero raw secret or env leakage."""
    lines: list[str] = [
        "# Windows 回归稳定性与隐私检查诊断报告",
        "",
        f"- 生成时间（UTC）：`{report.get('generated_at', '')}`",
        f"- 模式：`{report.get('mode', '')}`",
        f"- 运行平台：`{report.get('platform', '')}` / Python `{report.get('python_version', '')}`",
        "- 安全红线：本工具严禁读取 `data/personal/`，不输出任何环境变量真实值、凭据、命中行原文或字面量；仅作原因诊断，不能替代原守卫。",
        "",
    ]

    if "windows_empty_env_repro" in report:
        repro = report["windows_empty_env_repro"]
        lines.extend(
            [
                "## 1. Windows 空配置值丢失复现（独立子进程 + 合成 Git 环境）",
                "",
                f"- `patch.dict('os.environ', ..., clear=False)` 复现丢失：`{repro.get('reproduced_on_clear_false')}`",
                f"- `patch.dict('os.environ', {{}}, clear=True)` 复现丢失：`{repro.get('reproduced_on_clear_true')}`",
                f"- 仅目标键保存/恢复保留空值：`{repro.get('targeted_mutation_preserves_empty_env')}`",
                "",
                "| 阶段 | Python `os.environ` 状态 | 子进程继承状态 | `git ls-files` 退出码 | 结果类别 |",
                "|---|---|---|---|---|",
            ]
        )
        stage_labels = {
            "before_patch": "进入前（初始合成环境）",
            "after_targeted_manual_mutation": "目标键手工修改并恢复后",
            "after_patch_dict_clear_false": "`patch.dict(clear=False)` 退出后",
            "after_patch_dict_clear_true": "`patch.dict(clear=True)` 退出后",
            "after_patch_dict_clear_true_with_explicit_env": "`clear=True` 退出后显式传 `env=dict(os.environ)`",
            "fresh_sibling_subprocess": "全新独立子进程",
        }
        stages = repro.get("stages", {})
        for key, label in stage_labels.items():
            st = stages.get(key, {})
            git_res = st.get("git_ls_files", {})
            lines.append(
                f"| {label} | `{st.get('python_environ_git_value_0_state', 'n/a')}` "
                f"| `{st.get('child_process_git_value_0_state', 'n/a')}` "
                f"| `{git_res.get('returncode', 'n/a')}` "
                f"| `{git_res.get('category', 'n/a')}` |"
            )
        lines.append("")

    if "pollution_candidates" in report:
        poll = report["pollution_candidates"]
        lines.extend(
            [
                "## 2. 测试环境污染源静态定位（只读 AST 扫描）",
                "",
                f"- 已扫描测试文件数：`{poll.get('scanned_files', 0)}`",
                f"- 命中的 `patch.dict('os.environ', ...)` / `clear()` 位置数：`{poll.get('candidate_count', 0)}`",
                f"- 在默认发现顺序中早于 `test_quant_engine.py` 执行的候选文件：`{', '.join(poll.get('files_before_privacy_guard', [])) or '无'}`",
                "",
            ]
        )
        cands = poll.get("candidates", [])
        if cands:
            lines.extend(
                [
                    "| 文件路径 | 行位置 | 类型 | 早于隐私守卫执行 |",
                    "|---|---|---|---|",
                ]
            )
            for item in cands:
                lines.append(
                    f"| `{item['rel_path']}` | 第{item['line']}行 | `{item['kind']}` "
                    f"| `{'是' if item['runs_before_privacy_guard'] else '否'}` |"
                )
            lines.append("")

    scenarios = report.get("scenarios")
    if isinstance(scenarios, Mapping):
        lines.extend(
            [
                "## 3. 预检与状态区分矩阵（合成场景）",
                "",
                "| 场景 | Git 预检状态 | 隐私检查状态 | 总状态 | 隐私判定通过 | 全仓通过 |",
                "|---|---|---|---|---|---|",
            ]
        )
        for name, sc in scenarios.items():
            gp = sc.get("git_preflight", {})
            pc = sc.get("privacy_check", {})
            lines.append(
                f"| `{name}` | `{gp.get('git_status')}` | `{pc.get('privacy_status')}` "
                f"| `{sc.get('overall_status')}`（{sc.get('overall_label')}） "
                f"| `{sc.get('privacy_passed')}` | `{sc.get('repo_overall_passed')}` |"
            )
        lines.append("")

        mixed_sc = scenarios.get("attribution_mixed_hits", {})
        mixed_files = mixed_sc.get("privacy_check", {}).get("files", [])
        mixed_totals = mixed_sc.get("privacy_check", {}).get("totals", {})
        if mixed_files:
            lines.extend(
                [
                    "## 4. 合成仓库告警归属分类明细（仅相对路径、分类与计数）",
                    "",
                    f"- 总览判定：`{mixed_sc.get('overall_status')}` / `repo_overall_passed={mixed_sc.get('repo_overall_passed')}`",
                    f"- 命中汇总：基线已有 `{mixed_totals.get('baseline_existing', 0)}`、"
                    f"暂存新增 `{mixed_totals.get('staged_new', 0)}`、"
                    f"未暂存新增 `{mixed_totals.get('unstaged_new', 0)}`、"
                    f"未跟踪新增 `{mixed_totals.get('untracked_new', 0)}`、"
                    f"本轮新增合计 `{mixed_totals.get('new_total', 0)}`、"
                    f"全仓合计 `{mixed_totals.get('total_hits', 0)}`",
                    "",
                    "| 相对路径 | 基线已有 | 暂存新增 | 未暂存新增 | 未跟踪新增 | 混合命中 | 合计 |",
                    "|---|---|---|---|---|---|---|",
                ]
            )
            for rec in mixed_files:
                lines.append(
                    f"| `{rec['rel_path']}` | {rec['baseline_existing']} | {rec['staged_new']} "
                    f"| {rec['unstaged_new']} | {rec['untracked_new']} "
                    f"| `{'是' if rec['is_mixed'] else '否'}` | {rec['total_hits']} |"
                )
            lines.append("")
    elif "diagnostic" in report:
        diag = report["diagnostic"]
        gp = diag.get("git_preflight", {})
        pc = diag.get("privacy_check", {})
        lines.extend(
            [
                "## 诊断结论",
                "",
                f"- 总状态：`{diag.get('overall_status')}`（{diag.get('overall_label')}）",
                f"- Git 预检：`{gp.get('git_status')}`（`ls-files` 退出码：`{gp.get('ls_files_returncode')}`）",
                f"- 隐私检查：`{pc.get('privacy_status')}`（原因：`{pc.get('reason')}`）",
                f"- `privacy_passed`：`{diag.get('privacy_passed')}`",
                f"- `repo_overall_passed`：`{diag.get('repo_overall_passed')}`",
                "",
            ]
        )
        files = pc.get("files", [])
        if files:
            lines.extend(
                [
                    "| 相对路径 | 基线已有 | 暂存新增 | 未暂存新增 | 未跟踪新增 | 混合命中 | 合计 |",
                    "|---|---|---|---|---|---|---|",
                ]
            )
            for rec in files:
                lines.append(
                    f"| `{rec['rel_path']}` | {rec['baseline_existing']} | {rec['staged_new']} "
                    f"| {rec['unstaged_new']} | {rec['untracked_new']} "
                    f"| `{'是' if rec['is_mixed'] else '否'}` | {rec['total_hits']} |"
                )
            lines.append("")

    lines.extend(["## 最小修复与测试隔离建议", ""])
    for idx, rec_text in enumerate(report.get("recommendations", _MINIMAL_RECOVERY_RECOMMENDATIONS), start=1):
        lines.append(f"{idx}. {rec_text}")
    lines.append("")
    return "\n".join(lines)


def write_report_bundle(out_dir: pathlib.Path, report: Mapping[str, Any]) -> tuple[pathlib.Path, pathlib.Path]:
    """Write git_preflight.json and review.md atomically to out_dir."""
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "git_preflight.json"
    md_path = out_dir / "review.md"

    json_tmp = out_dir / "git_preflight.json.tmp"
    json_tmp.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    json_tmp.replace(json_path)

    md_tmp = out_dir / "review.md.tmp"
    md_tmp.write_text(render_review_markdown(report), encoding="utf-8")
    md_tmp.replace(md_path)
    return json_path, md_path


def run_demo(
    out_dir: pathlib.Path,
    *,
    tests_dir: pathlib.Path | None = None,
    tmp_root: pathlib.Path | None = None,
    git_bin: str = "git",
) -> dict[str, Any]:
    """Run full synthetic demonstration suite in an isolated temporary directory."""
    out_dir.mkdir(parents=True, exist_ok=True)
    scratch_parent = tmp_root or out_dir
    scratch_parent.mkdir(parents=True, exist_ok=True)
    synthetic_tokens = _generate_synthetic_demo_tokens()

    with tempfile.TemporaryDirectory(prefix="swarm_f_demo_", dir=str(scratch_parent)) as td:
        work = pathlib.Path(td)
        tokens_file = work / "synthetic_tokens.json"
        tokens_file.write_text(json.dumps({"tokens": synthetic_tokens}), encoding="utf-8")

        repro = run_windows_empty_env_repro(work, git_bin=git_bin)
        pollution = scan_test_env_pollution_candidates(tests_dir or (ROOT / "tests"), repo_root=ROOT)

        # Clean synthetic repo
        clean_repo = work / "clean_repo"
        _init_synthetic_git_repo(clean_repo, git_bin=git_bin)
        (clean_repo / "readme.txt").write_text("clean synthetic content\n", encoding="utf-8")
        clean_env = _clean_synthetic_env()
        subprocess.run([git_bin, "add", "readme.txt"], cwd=str(clean_repo), env=clean_env, check=True, capture_output=True)
        subprocess.run(
            [git_bin, "commit", "-q", "-m", "clean init"],
            cwd=str(clean_repo),
            env=clean_env,
            check=True,
            capture_output=True,
        )

        # Non-git directory
        non_git_dir = work / "not_a_repo"
        non_git_dir.mkdir(parents=True, exist_ok=True)
        (non_git_dir / "plain.txt").write_text("plain file\n", encoding="utf-8")

        # Baseline-only hit repo (proves repo_overall_passed remains False even with 0 new hits)
        baseline_only_repo = work / "baseline_only_repo"
        _init_synthetic_git_repo(baseline_only_repo, git_bin=git_bin)
        (baseline_only_repo / "历史文档.md").write_text(f"存量命中 {synthetic_tokens[0]}\n", encoding="utf-8")
        subprocess.run(
            [git_bin, "add", "历史文档.md"], cwd=str(baseline_only_repo), env=clean_env, check=True, capture_output=True
        )
        subprocess.run(
            [git_bin, "commit", "-q", "-m", "baseline hit"],
            cwd=str(baseline_only_repo),
            env=clean_env,
            check=True,
            capture_output=True,
        )

        # Mixed attribution repo
        mixed_repo = work / "mixed_repo"
        _build_demo_attribution_repo(mixed_repo, synthetic_tokens=synthetic_tokens, git_bin=git_bin)

        empty_cfg_env = _clean_synthetic_env(
            {
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": "credential.helper",
                "GIT_CONFIG_VALUE_0": "",
            }
        )
        missing_cfg_env = _clean_synthetic_env(
            {
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": "credential.helper",
            }
        )
        non_git_env = _clean_synthetic_env(
            {
                "GIT_CEILING_DIRECTORIES": str(work.resolve()),
            }
        )

        fake_personal_path = work / "data" / "personal" / "synthetic_blocked.toml"
        scenarios = {
            "normal_git_passed": evaluate_repo_diagnostic(
                clean_repo, synthetic_config=tokens_file, git_bin=git_bin, env=clean_env, repo_root=work
            ),
            "empty_config_value_ok": evaluate_repo_diagnostic(
                clean_repo, synthetic_config=tokens_file, git_bin=git_bin, env=empty_cfg_env, repo_root=work
            ),
            "missing_config_value": evaluate_repo_diagnostic(
                clean_repo, synthetic_config=tokens_file, git_bin=git_bin, env=missing_cfg_env, repo_root=work
            ),
            "git_unavailable": evaluate_repo_diagnostic(
                clean_repo,
                synthetic_config=tokens_file,
                git_bin="__nonexistent_git_binary_swarm_f__",
                env=clean_env,
                repo_root=work,
            ),
            "not_a_git_repo": evaluate_repo_diagnostic(
                non_git_dir, synthetic_config=tokens_file, git_bin=git_bin, env=non_git_env, repo_root=work
            ),
            "privacy_not_executed": evaluate_repo_diagnostic(
                clean_repo, synthetic_config=None, git_bin=git_bin, env=clean_env, repo_root=work
            ),
            "personal_path_blocked": evaluate_repo_diagnostic(
                clean_repo, synthetic_config=fake_personal_path, git_bin=git_bin, env=clean_env, repo_root=work
            ),
            "baseline_only_still_fails_repo": evaluate_repo_diagnostic(
                baseline_only_repo, synthetic_config=tokens_file, git_bin=git_bin, env=clean_env, repo_root=work
            ),
            "attribution_mixed_hits": evaluate_repo_diagnostic(
                mixed_repo, synthetic_config=tokens_file, git_bin=git_bin, env=clean_env, repo_root=work
            ),
        }

    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "mode": "demo_synthetic",
        "generated_at": _utc_now_iso(),
        "platform": platform.system(),
        "python_version": platform.python_version(),
        "windows_empty_env_repro": repro,
        "pollution_candidates": pollution,
        "scenarios": scenarios,
        "recommendations": list(_MINIMAL_RECOVERY_RECOMMENDATIONS),
    }
    write_report_bundle(out_dir, report)
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Windows regression environment preflight and synthetic privacy attribution diagnostics."
    )
    parser.add_argument("--demo", action="store_true", help="Run full isolated synthetic diagnostic suite.")
    parser.add_argument(
        "--out-dir",
        type=pathlib.Path,
        required=True,
        help="Output directory for git_preflight.json and review.md.",
    )
    parser.add_argument(
        "--repo",
        type=pathlib.Path,
        default=ROOT,
        help="Target repository directory in non-demo mode (default: repo root).",
    )
    parser.add_argument(
        "--synthetic-config",
        type=pathlib.Path,
        default=None,
        help="Optional synthetic JSON/TOML privacy config (paths under data/personal/ are strictly refused).",
    )
    parser.add_argument(
        "--git-bin",
        default="git",
        help="Git executable path or name (default: git).",
    )
    parser.add_argument(
        "--tmp-dir",
        type=pathlib.Path,
        default=None,
        help="Optional parent directory for temporary synthetic workspaces.",
    )
    parser.add_argument(
        "--run-repro",
        action="store_true",
        help="Also run isolated Windows empty-config-value subprocess reproduction in non-demo mode.",
    )
    parser.add_argument(
        "--scan-tests-dir",
        type=pathlib.Path,
        default=None,
        help="Optional tests directory for read-only AST env-pollution scan in non-demo mode.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.demo:
        report = run_demo(args.out_dir, tmp_root=args.tmp_dir, git_bin=args.git_bin)
        summary = {
            "mode": report["mode"],
            "reproduced_on_clear_false": report["windows_empty_env_repro"]["reproduced_on_clear_false"],
            "reproduced_on_clear_true": report["windows_empty_env_repro"]["reproduced_on_clear_true"],
            "scenario_statuses": {
                name: sc["overall_status"] for name, sc in report["scenarios"].items()
            },
            "out_dir": args.out_dir.as_posix(),
        }
        print(json.dumps(summary, ensure_ascii=False))
        return 0

    diag = evaluate_repo_diagnostic(
        args.repo,
        synthetic_config=args.synthetic_config,
        git_bin=args.git_bin,
        env=None,
        repo_root=ROOT,
    )
    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "mode": "preflight_diagnostic",
        "generated_at": _utc_now_iso(),
        "platform": platform.system(),
        "python_version": platform.python_version(),
        "diagnostic": diag,
        "recommendations": list(_MINIMAL_RECOVERY_RECOMMENDATIONS),
    }
    if args.run_repro:
        scratch_parent = args.tmp_dir or args.out_dir
        scratch_parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="swarm_f_repro_", dir=str(scratch_parent)) as td:
            report["windows_empty_env_repro"] = run_windows_empty_env_repro(
                pathlib.Path(td), git_bin=args.git_bin
            )
    if args.scan_tests_dir is not None:
        report["pollution_candidates"] = scan_test_env_pollution_candidates(
            args.scan_tests_dir, repo_root=ROOT
        )
    write_report_bundle(args.out_dir, report)
    summary = {
        "mode": report["mode"],
        "overall_status": diag["overall_status"],
        "privacy_passed": diag["privacy_passed"],
        "out_dir": args.out_dir.as_posix(),
    }
    print(json.dumps(summary, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

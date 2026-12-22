"""One-click verification entry point for Round 4 (python -B -m tools.verify_equipment_turn).

Also exports reusable verification utilities (unittest output parser, full-log warning
collector, protected SHA-256 snapshot/diff) shared with Round 5 (tools.verify_equipment_volume).
Runs each stage in an isolated subprocess, verifies SHA-256 integrity of protected
files before/after (reading research.sqlite only as raw bytes), writes
<out_dir>/verification.json, and prints a concise <=20-line summary.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

OWN_ARTIFACTS = (
    'index.html',
    'events.csv',
    'summary.json',
    'README.md',
    'audit.json',
    'verification.json',
)

ROUND4_PROTECTED_FILES = (
    'data/history.sqlite',
    'data/research.sqlite',
    'dist/guanchao-app.html',
    'dist/guanchao-analysis.html',
)

ROUND4_PROTECTED_DIRS = (
    'dist/588170-review',
    'dist/588170-validation',
    'dist/588170-rebound',
)

_RAN_RE = re.compile(r'Ran\s+(\d+)\s+tests?\s+in\s+[\d.]+s')
_STATUS_DETAIL_RE = re.compile(r'^(OK|FAILED)(?:\s*\(([^)]*)\))?\s*$', re.MULTILINE)
_WARNING_LOC_RE = re.compile(r'^(.+?:\d+):\s+([A-Za-z_]\w*Warning):\s*(.*)$')
_WARNING_BARE_RE = re.compile(r'^([A-Za-z_]\w*Warning):\s*(.*)$')


def file_sha256(path: Path) -> str | None:
    if not path.exists() or not path.is_file():
        return None
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(65536), b''):
            h.update(chunk)
    return h.hexdigest()


def snapshot_protected(
    repo_root: Path,
    protected_files: tuple[str, ...] | list[str],
    protected_dirs: tuple[str, ...] | list[str],
) -> dict[str, str | None]:
    out: dict[str, str | None] = {}
    for rel in protected_files:
        out[rel] = file_sha256(repo_root / rel)
    for folder in protected_dirs:
        p = repo_root / folder
        if not p.exists() or not p.is_dir():
            out[f'{folder}/*'] = None
        else:
            files = sorted(f for f in p.rglob('*') if f.is_file())
            if not files:
                out[f'{folder}/*'] = None
            else:
                for f in files:
                    out[f.relative_to(repo_root).as_posix()] = file_sha256(f)
    return out


def compare_protected_snapshots(
    before: dict[str, str | None],
    after: dict[str, str | None],
) -> dict:
    all_paths = sorted(set(before.keys()) | set(after.keys()))
    unchanged: list[str] = []
    changed: list[str] = []
    added: list[str] = []
    removed: list[str] = []
    missing_both: list[str] = []
    details: dict[str, str] = {}

    for rel in all_paths:
        b = before.get(rel)
        a = after.get(rel)
        if b is None and a is None:
            missing_both.append(rel)
            details[rel] = 'UNVERIFIED_MISSING'
        elif b is None and a is not None:
            added.append(rel)
            details[rel] = 'ADDED'
        elif b is not None and a is None:
            removed.append(rel)
            details[rel] = 'REMOVED'
        elif b != a:
            changed.append(rel)
            details[rel] = 'CHANGED'
        else:
            unchanged.append(rel)
            details[rel] = 'UNCHANGED'

    if changed or added or removed:
        status = 'FAIL'
    elif missing_both:
        status = 'UNVERIFIED'
    else:
        status = 'PASS'

    return {
        'status': status,
        'ok': status == 'PASS',
        'verified_unchanged_count': len(unchanged),
        'unchanged': unchanged,
        'changed': changed,
        'added': added,
        'removed': removed,
        'missing_both': missing_both,
        'details': details,
    }


def collect_warnings(stdout: str, stderr: str) -> list[dict]:
    """Parse Python warnings from full stdout+stderr without counting tracemalloc hints."""
    combined = '\n'.join(part for part in (stdout or '', stderr or '') if part)
    counts: dict[tuple[str, str, str], int] = {}
    order: list[tuple[str, str, str]] = []

    for raw_line in combined.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if 'Enable tracemalloc to get the object allocation traceback' in line:
            continue

        m = _WARNING_LOC_RE.match(line)
        if m:
            loc, cat, msg = m.group(1).strip(), m.group(2).strip(), m.group(3).strip()
        else:
            m2 = _WARNING_BARE_RE.match(line)
            if not m2:
                continue
            loc, cat, msg = '', m2.group(1).strip(), m2.group(2).strip()

        key = (cat, msg, loc)
        if key not in counts:
            counts[key] = 0
            order.append(key)
        counts[key] += 1

    return [
        {
            'category': cat,
            'message': msg,
            'location': loc,
            'count': counts[(cat, msg, loc)],
        }
        for (cat, msg, loc) in order
    ]


def parse_unittest_output(stdout: str, stderr: str, returncode: int) -> dict:
    """Parse unittest full stdout+stderr for ran/failures/errors/skipped counts."""
    combined = '\n'.join(part for part in (stdout or '', stderr or '') if part)
    ran_matches = _RAN_RE.findall(combined)
    ran = int(ran_matches[-1]) if ran_matches else None

    failures = 0
    errors = 0
    skipped = 0
    expected_failures = 0
    unexpected_successes = 0
    status_matches = _STATUS_DETAIL_RE.findall(combined)
    parsed_status = status_matches[-1][0] if status_matches else None
    detail_str = status_matches[-1][1] if status_matches else ''

    if detail_str:
        for item in detail_str.split(','):
            kv = item.strip().split('=')
            if len(kv) != 2:
                continue
            k = kv[0].strip().lower()
            try:
                v = int(kv[1].strip())
            except ValueError:
                continue
            if k == 'failures':
                failures = v
            elif k == 'errors':
                errors = v
            elif k == 'skipped':
                skipped = v
            elif k == 'expected failures':
                expected_failures = v
            elif k == 'unexpected successes':
                unexpected_successes = v

    parsed_ok = (ran is not None) and (parsed_status is not None)
    passed = (
        returncode == 0
        and parsed_ok
        and ran is not None
        and ran > 0
        and failures == 0
        and errors == 0
        and skipped == 0
        and parsed_status == 'OK'
    )

    fail_reasons = []
    if returncode != 0:
        fail_reasons.append(f'exit={returncode}')
    if not parsed_ok:
        fail_reasons.append('无法解析测试总数')
    elif ran == 0:
        fail_reasons.append('运行测试数为 0')
    if failures > 0:
        fail_reasons.append(f'failures={failures}')
    if errors > 0:
        fail_reasons.append(f'errors={errors}')
    if skipped > 0:
        fail_reasons.append(f'skipped={skipped}')

    return {
        'passed': passed,
        'parsed_ok': parsed_ok,
        'ran': ran,
        'failures': failures,
        'errors': errors,
        'skipped': skipped,
        'expected_failures': expected_failures,
        'unexpected_successes': unexpected_successes,
        'returncode': returncode,
        'reason': '; '.join(fail_reasons),
    }


def run_step(cmd: list[str], cwd: Path) -> dict:
    env = os.environ.copy()
    env['PYTHONIOENCODING'] = 'utf-8'
    proc = subprocess.run(
        cmd,
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        encoding='utf-8',
        errors='replace',
    )
    full_out = (proc.stdout or '').strip()
    full_err = (proc.stderr or '').strip()
    warns = collect_warnings(full_out, full_err)
    warn_total = sum(w['count'] for w in warns)
    return {
        'cmd': ' '.join(cmd),
        'returncode': proc.returncode,
        'full_stdout': full_out,
        'full_stderr': full_err,
        'stdout': full_out[-1500:],
        'stderr': full_err[-1500:],
        'warnings': warns,
        'warning_count': warn_total,
    }


def short_err(step: dict) -> str:
    txt = step.get('stderr') or step.get('stdout') or ''
    lines = [ln.strip() for ln in txt.splitlines() if ln.strip()]
    return lines[-1][:200] if lines else ''


def clean_own_artifacts(target_dir: Path, names: tuple[str, ...] = OWN_ARTIFACTS) -> None:
    if not target_dir.exists() or not target_dir.is_dir():
        return
    for name in names:
        p = target_dir / name
        if p.exists() and p.is_file():
            try:
                p.unlink()
            except OSError:
                pass


def build_unittest_stage(step: dict) -> dict:
    parsed = parse_unittest_output(step['full_stdout'], step['full_stderr'], step['returncode'])
    status = 'PASS' if parsed['passed'] else 'FAIL'
    return {
        'status': status,
        'mandatory': True,
        'returncode': step['returncode'],
        'cmd': step['cmd'],
        'ran': parsed['ran'],
        'failures': parsed['failures'],
        'errors': parsed['errors'],
        'skipped': parsed['skipped'],
        'parsed_ok': parsed['parsed_ok'],
        'warning_count': step['warning_count'],
        'warnings': step['warnings'],
        'error': '' if status == 'PASS' else (parsed['reason'] or short_err(step)),
        'summary_line': short_err(step),
    }


def run_verification(
    repo_root: Path = ROOT,
    out_dir: Path | None = None,
    db_path: Path | None = None,
    protected_files: tuple[str, ...] | list[str] | None = None,
    protected_dirs: tuple[str, ...] | list[str] | None = None,
) -> tuple[int, dict]:
    default_out = repo_root / 'dist/588170-turn'
    target_dir = (out_dir if out_dir.is_absolute() else (repo_root / out_dir)) if out_dir else default_out
    target_db = (db_path if db_path.is_absolute() else (repo_root / db_path)) if db_path else (repo_root / 'data/history.sqlite')
    py = sys.executable

    p_files = list(protected_files) if protected_files is not None else list(ROUND4_PROTECTED_FILES)
    p_dirs = list(protected_dirs) if protected_dirs is not None else list(ROUND4_PROTECTED_DIRS)
    # When running in an isolated recheck dir, also protect the original dist/588170-turn/
    if target_dir.resolve() != default_out.resolve() and 'dist/588170-turn' not in p_dirs:
        p_dirs.append('dist/588170-turn')

    before_hashes = snapshot_protected(repo_root, p_files, p_dirs)

    # Only clear our own artifact files inside target_dir; never touch unrelated files
    clean_own_artifacts(target_dir, OWN_ARTIFACTS)

    stages: dict[str, dict] = {}
    stage_warnings: dict[str, list[dict]] = {}
    notes: list[str] = []

    # 1. Generate + Round 3 baseline check
    if db_path is None and out_dir is None:
        gen_cmd = [py, '-B', '-m', 'tools.equipment_turn']
    else:
        gen_cmd = [
            py, '-B', '-c',
            (
                'from pathlib import Path; '
                'from tools.equipment_turn import generate_turn_artifacts; '
                f'generate_turn_artifacts(db_path=Path({str(target_db)!r}), out_dir=Path({str(target_dir)!r}), repo_root=Path({str(repo_root)!r}))'
            ),
        ]
    st_gen = run_step(gen_cmd, repo_root)
    gen_ok = (st_gen['returncode'] == 0) and (target_dir / 'summary.json').exists() and (target_dir / 'events.csv').exists()
    stages['generate'] = {
        'status': 'PASS' if gen_ok else 'FAIL',
        'mandatory': True,
        'returncode': st_gen['returncode'],
        'cmd': st_gen['cmd'],
        'warning_count': st_gen['warning_count'],
        'warnings': st_gen['warnings'],
        'error': '' if gen_ok else short_err(st_gen),
    }
    if st_gen['warnings']:
        stage_warnings['generate'] = st_gen['warnings']

    summary = {}
    if gen_ok:
        summary = json.loads((target_dir / 'summary.json').read_text(encoding='utf-8'))
        baseline_ok = bool(summary.get('baseline', {}).get('ok'))
        stages['round3_baseline'] = {
            'status': 'PASS' if baseline_ok else 'FAIL',
            'mandatory': True,
            'returncode': 0 if baseline_ok else 1,
            'baseline_status': summary.get('baseline', {}).get('status'),
            'diffs': summary.get('baseline', {}).get('diffs', {}),
            'warning_count': 0,
            'warnings': [],
        }
    else:
        stages['round3_baseline'] = {'status': 'SKIP', 'mandatory': True, 'returncode': None, 'reason': '前置生成失败', 'warning_count': 0, 'warnings': []}

    # 2. Independent stdlib audit
    audit_diffs = None
    if gen_ok:
        st_aud = run_step(
            [py, '-B', '-m', 'tools.audit_equipment_turn', '--db', str(target_db), '--out-dir', str(target_dir)],
            repo_root,
        )
        aud_json_path = target_dir / 'audit.json'
        if aud_json_path.exists():
            aud_data = json.loads(aud_json_path.read_text(encoding='utf-8'))
            audit_diffs = aud_data.get('diff_count')
        aud_ok = (st_aud['returncode'] == 0) and (audit_diffs == 0)
        stages['independent_audit'] = {
            'status': 'PASS' if aud_ok else 'FAIL',
            'mandatory': True,
            'returncode': st_aud['returncode'],
            'diff_count': audit_diffs,
            'cmd': st_aud['cmd'],
            'warning_count': st_aud['warning_count'],
            'warnings': st_aud['warnings'],
            'error': '' if aud_ok else short_err(st_aud),
        }
        if st_aud['warnings']:
            stage_warnings['independent_audit'] = st_aud['warnings']
    else:
        stages['independent_audit'] = {'status': 'SKIP', 'mandatory': True, 'returncode': None, 'reason': '前置生成失败', 'warning_count': 0, 'warnings': []}

    # 3. Targeted Round 4 unit tests
    st_t4 = run_step([py, '-B', '-m', 'unittest', 'discover', '-s', 'tests', '-p', 'test_equipment_turn.py'], repo_root)
    stages['turn_unittest'] = build_unittest_stage(st_t4)
    if st_t4['warnings']:
        stage_warnings['turn_unittest'] = st_t4['warnings']

    # 4. Full unit test suite
    st_all = run_step([py, '-B', '-m', 'unittest', 'discover', '-s', 'tests'], repo_root)
    stages['all_unittest'] = build_unittest_stage(st_all)
    if st_all['warnings']:
        stage_warnings['all_unittest'] = st_all['warnings']

    # 5. tools.verify_trial
    if (repo_root / 'tools/verify_trial.py').exists():
        st_vt = run_step([py, '-B', '-m', 'tools.verify_trial'], repo_root)
        stages['verify_trial'] = {
            'status': 'PASS' if st_vt['returncode'] == 0 else 'FAIL',
            'mandatory': True,
            'returncode': st_vt['returncode'],
            'cmd': st_vt['cmd'],
            'warning_count': st_vt['warning_count'],
            'warnings': st_vt['warnings'],
            'error': '' if st_vt['returncode'] == 0 else short_err(st_vt),
        }
        if st_vt['warnings']:
            stage_warnings['verify_trial'] = st_vt['warnings']
    else:
        stages['verify_trial'] = {'status': 'SKIP', 'mandatory': True, 'returncode': None, 'reason': '未找到 tools/verify_trial.py', 'warning_count': 0, 'warnings': []}

    # 6. Browser UI check
    if gen_ok and (target_dir / 'index.html').exists():
        st_ui = run_step(
            [py, '-B', '-m', 'tools.check_equipment_turn_ui', '--html', str(target_dir / 'index.html')],
            repo_root,
        )
        if st_ui['returncode'] == 0:
            ui_status = 'PASS'
        elif st_ui['returncode'] == 2:
            ui_status = 'SKIP'
            notes.append('浏览器验收未执行（Playwright/Edge 不可用）')
        else:
            ui_status = 'FAIL'
        stages['ui_check'] = {
            'status': ui_status,
            'mandatory': True,
            'returncode': st_ui['returncode'],
            'cmd': st_ui['cmd'],
            'warning_count': st_ui['warning_count'],
            'warnings': st_ui['warnings'],
            'error': '' if ui_status == 'PASS' else short_err(st_ui),
            'stdout': st_ui['stdout'],
        }
        if st_ui['warnings']:
            stage_warnings['ui_check'] = st_ui['warnings']
    else:
        stages['ui_check'] = {'status': 'SKIP', 'mandatory': True, 'returncode': None, 'reason': '前置生成失败', 'warning_count': 0, 'warnings': []}

    # 7. Protected files SHA-256 verification (union of paths; missing_both != unchanged)
    after_hashes = snapshot_protected(repo_root, p_files, p_dirs)
    prot_cmp = compare_protected_snapshots(before_hashes, after_hashes)
    prot_err = ''
    if prot_cmp['status'] == 'FAIL':
        parts = []
        if prot_cmp['changed']:
            parts.append(f"变化:{','.join(prot_cmp['changed'])}")
        if prot_cmp['added']:
            parts.append(f"新增:{','.join(prot_cmp['added'])}")
        if prot_cmp['removed']:
            parts.append(f"消失:{','.join(prot_cmp['removed'])}")
        prot_err = '; '.join(parts)
    elif prot_cmp['status'] == 'UNVERIFIED':
        prot_err = f"前后均缺失未核验:{','.join(prot_cmp['missing_both'])}"

    stages['protected_sha256'] = {
        'status': prot_cmp['status'],
        'mandatory': True,
        'returncode': 0 if prot_cmp['ok'] else 1,
        'verified_unchanged_count': prot_cmp['verified_unchanged_count'],
        'changed': prot_cmp['changed'],
        'added': prot_cmp['added'],
        'removed': prot_cmp['removed'],
        'missing_both': prot_cmp['missing_both'],
        'details': prot_cmp['details'],
        'warning_count': 0,
        'warnings': [],
        'error': prot_err,
    }

    total_warnings = sum(int(s.get('warning_count', 0)) for s in stages.values())
    all_pass = all(s['status'] == 'PASS' for s in stages.values() if s.get('mandatory', True))
    unverified_stages = [k for k, s in stages.items() if s['status'] in ('SKIP', 'UNVERIFIED')]
    failed_stages = [k for k, s in stages.items() if s['status'] == 'FAIL']

    if all_pass and total_warnings > 0:
        overall = 'PASS_WITH_WARNINGS'
        display_status = '通过，存在警告'
    elif all_pass:
        overall = 'PASS'
        display_status = '通过'
    elif failed_stages:
        overall = 'FAIL'
        display_status = '失败'
    else:
        overall = 'INCOMPLETE'
        display_status = '未完整核验'

    rel = summary.get('comparisons', {}).get('rel_turn', {})
    pool = summary.get('pool', {})
    verification = {
        'overall': overall,
        'display_status': display_status,
        'all_mandatory_passed': all_pass,
        'failed_stages': failed_stages,
        'unverified_stages': unverified_stages,
        'total_warnings': total_warnings,
        'warnings_by_stage': stage_warnings,
        'notes': notes,
        'tests': {
            'targeted': {
                'stage': 'turn_unittest',
                'ran': stages['turn_unittest']['ran'],
                'failures': stages['turn_unittest']['failures'],
                'errors': stages['turn_unittest']['errors'],
                'skipped': stages['turn_unittest']['skipped'],
                'returncode': stages['turn_unittest']['returncode'],
            },
            'full': {
                'stage': 'all_unittest',
                'ran': stages['all_unittest']['ran'],
                'failures': stages['all_unittest']['failures'],
                'errors': stages['all_unittest']['errors'],
                'skipped': stages['all_unittest']['skipped'],
                'returncode': stages['all_unittest']['returncode'],
            },
        },
        'metrics': {
            'raw_triggers': pool.get('raw_triggers'),
            'selected_events': pool.get('selected_events'),
            'main_pos_paired': rel.get('pos', {}).get('industry_paired_valid'),
            'main_ctrl_paired': rel.get('ctrl', {}).get('industry_paired_valid'),
            'main_rel_spread': rel.get('rel_industry_spread'),
            'audit_diff_count': audit_diffs,
        },
        'stages': stages,
        'protected_hashes_before': before_hashes,
        'protected_hashes_after': after_hashes,
        'out_dir': str(target_dir),
    }

    target_dir.mkdir(parents=True, exist_ok=True)
    (target_dir / 'verification.json').write_text(
        json.dumps(verification, ensure_ascii=False, indent=2, allow_nan=False) + '\n',
        encoding='utf-8',
    )
    return (0 if all_pass else 1), verification


def format_console_summary(title: str, v: dict, report_path: Path) -> list[str]:
    m = v['metrics']
    t_tgt = v['tests']['targeted']
    t_all = v['tests']['full']
    prot = v['stages']['protected_sha256']
    lines = [f"=== {title}: {v['overall']} ({v['display_status']}) ==="]
    for name, st in v['stages'].items():
        w_cnt = int(st.get('warning_count', 0))
        w_tag = f" [warn={w_cnt}]" if w_cnt else ''
        rc_tag = f" rc={st.get('returncode')}" if st.get('returncode') is not None else ''
        extra = st.get('error') or st.get('reason') or ''
        if name in ('turn_unittest', 'volume_unittest', 'all_unittest'):
            cnt_tag = f" ran={st.get('ran')},fail={st.get('failures')},err={st.get('errors')},skip={st.get('skipped')}"
        else:
            cnt_tag = ''
        lines.append(f"  [{st['status']}] {name}{rc_tag}{cnt_tag}{w_tag}" + (f" - {extra}" if extra else ''))
    lines.append(
        f"Tests: targeted={t_tgt['ran']} (rc={t_tgt['returncode']}) | full={t_all['ran']} (rc={t_all['returncode']}) | Warnings: {v['total_warnings']}"
    )
    lines.append(
        f"Protected: {prot['status']} (ok={prot['verified_unchanged_count']}, chg={len(prot['changed'])}, add={len(prot['added'])}, del={len(prot['removed'])}, miss={len(prot['missing_both'])})"
    )
    lines.append(
        f"Samples: raw={m['raw_triggers']}, selected={m['selected_events']}, "
        f"main_paired={m['main_pos_paired']} vs {m['main_ctrl_paired']}, "
        f"main_spread={m['main_rel_spread']} | Audit diffs={m['audit_diff_count']}"
    )
    lines.append(
        f"Failed: {v['failed_stages'] or 'none'} | Unverified: {v['unverified_stages'] or 'none'} | Report: {report_path}"
    )
    return lines


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='One-click Round 4 verification entry point')
    parser.add_argument('--out-dir', type=Path, default=None)
    parser.add_argument('--db', type=Path, default=None)
    args = parser.parse_args(argv)

    code, v = run_verification(repo_root=ROOT, out_dir=args.out_dir, db_path=args.db)
    report_path = Path(v['out_dir']) / 'verification.json'
    for ln in format_console_summary('Round 4 Verification', v, report_path):
        print(ln)
    return code


if __name__ == '__main__':
    sys.exit(main())

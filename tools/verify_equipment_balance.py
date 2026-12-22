"""One-click verification entry point for Round 6 (python -B -m tools.verify_equipment_balance).

Reuses the shared test-count parser, full-log warning collector, and protected SHA-256
comparison helpers from tools.verify_equipment_turn. Protects all 4 core files plus
all 5 prior round output directories (including dist/588170-volume/), writes
<out_dir>/verification.json, and prints a <=20-line console summary.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from tools.verify_equipment_turn import (
    ROUND4_PROTECTED_DIRS,
    ROUND4_PROTECTED_FILES,
    build_unittest_stage,
    clean_own_artifacts,
    compare_protected_snapshots,
    run_step,
    short_err,
    snapshot_protected,
)

ROOT = Path(__file__).resolve().parents[1]

ROUND6_PROTECTED_FILES = ROUND4_PROTECTED_FILES
ROUND6_PROTECTED_DIRS = ROUND4_PROTECTED_DIRS + ('dist/588170-turn', 'dist/588170-volume')
ROUND6_OWN_ARTIFACTS = (
    'index.html', 'events.csv', 'pairs.csv', 'influence.csv',
    'summary.json', 'README.md', 'audit.json', 'verification.json',
)


def _fmt_pts(v) -> str:
    return '—' if v is None else f'{v:+.2f}'


def format_balance_console_summary(v: dict, report_path: Path) -> list[str]:
    m = v.get('metrics', {})
    t = v.get('tests', {})
    st = v.get('stages', {})
    t6, tall = t.get('targeted', {}), t.get('full', {})

    lines = [
        f"=== Round 6 Verification: {v.get('overall')} ({v.get('display_status')}) ===",
        f"Samples: pos={m.get('pos_candidates')} ctrl={m.get('ctrl_candidates')} | "
        f"Pairs: matched={m.get('matched_pairs')} computable={m.get('computable_pairs')} (cross_year={m.get('cross_year_pairs')})",
        f"Paired Y diff: {_fmt_pts(m.get('paired_y_diff_median'))} pts | "
        f"Unmatched full-sample spread: {_fmt_pts(m.get('unmatched_full_sample_spread'))} pts | "
        f"LOO range: {_fmt_pts(m.get('loo_min_spread'))}..{_fmt_pts(m.get('loo_max_spread'))} pts",
        f"Audit diffs: {m.get('audit_diff_count')} | "
        f"Tests: targeted={t6.get('ran')} (fail={t6.get('failures')}, err={t6.get('errors')}) "
        f"full={tall.get('ran')} (fail={tall.get('failures')}, err={tall.get('errors')})",
        f"Warnings: {v.get('total_warnings', 0)} | "
        f"Protected unchanged: {st.get('protected_sha256', {}).get('verified_unchanged_count', 0)} "
        f"({st.get('protected_sha256', {}).get('status')})",
    ]
    stage_bits = [f"{k}={s.get('status')}" for k, s in st.items()]
    lines.append('Stages: ' + ' | '.join(stage_bits[:4]))
    if len(stage_bits) > 4:
        lines.append('Stages: ' + ' | '.join(stage_bits[4:]))
    if v.get('failed_stages'):
        lines.append('Failed: ' + ', '.join(v['failed_stages']))
    if v.get('unverified_stages'):
        lines.append('Unverified: ' + ', '.join(v['unverified_stages']))
    for note in v.get('notes', [])[:2]:
        lines.append(f'Note: {note}')
    lines.append(f'Report: {report_path}')
    return lines[:20]


def run_verification(
    repo_root: Path = ROOT,
    out_dir: Path | None = None,
    db_path: Path | None = None,
    protected_files: tuple[str, ...] | list[str] | None = None,
    protected_dirs: tuple[str, ...] | list[str] | None = None,
    skip_baseline: bool = False,
) -> tuple[int, dict]:
    default_out = repo_root / 'dist/588170-balance'
    target_dir = (out_dir if out_dir.is_absolute() else (repo_root / out_dir)) if out_dir else default_out
    target_db = (db_path if db_path.is_absolute() else (repo_root / db_path)) if db_path else (repo_root / 'data/history.sqlite')
    py = sys.executable

    p_files = list(protected_files) if protected_files is not None else list(ROUND6_PROTECTED_FILES)
    p_dirs = list(protected_dirs) if protected_dirs is not None else list(ROUND6_PROTECTED_DIRS)

    before_hashes = snapshot_protected(repo_root, p_files, p_dirs)
    clean_own_artifacts(target_dir, ROUND6_OWN_ARTIFACTS)

    stages: dict[str, dict] = {}
    stage_warnings: dict[str, list[dict]] = {}
    notes: list[str] = []

    # 1. Generate + Round 5 frozen baseline check
    if db_path is None and out_dir is None and not skip_baseline:
        gen_cmd = [py, '-B', '-m', 'tools.equipment_balance']
    else:
        gen_cmd = [
            py, '-B', '-c',
            (
                'from pathlib import Path; '
                'from tools.equipment_balance import generate_balance_artifacts; '
                f'generate_balance_artifacts(db_path=Path({str(target_db)!r}), out_dir=Path({str(target_dir)!r}), '
                f'repo_root=Path({str(repo_root)!r}), skip_baseline={bool(skip_baseline)!r})'
            ),
        ]
    st_gen = run_step(gen_cmd, repo_root)
    gen_ok = (
        st_gen['returncode'] == 0
        and (target_dir / 'summary.json').exists()
        and (target_dir / 'events.csv').exists()
        and (target_dir / 'pairs.csv').exists()
        and (target_dir / 'influence.csv').exists()
    )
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
        stages['round5_baseline'] = {
            'status': 'PASS' if baseline_ok else 'FAIL',
            'mandatory': True,
            'returncode': 0 if baseline_ok else 1,
            'baseline_status': summary.get('baseline', {}).get('status'),
            'diffs': summary.get('baseline', {}).get('diffs', []),
            'warning_count': 0,
            'warnings': [],
        }
    else:
        stages['round5_baseline'] = {'status': 'SKIP', 'mandatory': True, 'returncode': None, 'reason': '前置生成失败', 'warning_count': 0, 'warnings': []}

    # 2. Pure-stdlib independent audit
    audit_diffs = None
    if gen_ok:
        st_aud = run_step(
            [py, '-B', '-m', 'tools.audit_equipment_balance', '--db', str(target_db), '--out-dir', str(target_dir)],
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

    # 3. Targeted Round 6 unit tests
    st_t6 = run_step([py, '-B', '-m', 'unittest', 'discover', '-s', 'tests', '-p', 'test_equipment_balance.py'], repo_root)
    stages['balance_unittest'] = build_unittest_stage(st_t6)
    if st_t6['warnings']:
        stage_warnings['balance_unittest'] = st_t6['warnings']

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
            [py, '-B', '-m', 'tools.check_equipment_balance_ui', '--html', str(target_dir / 'index.html')],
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

    # 7. Protected SHA-256 verification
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

    mt = summary.get('matching', {})
    loo = summary.get('influence', {}).get('leave_one_out', {})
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
                'stage': 'balance_unittest',
                'ran': stages['balance_unittest']['ran'],
                'failures': stages['balance_unittest']['failures'],
                'errors': stages['balance_unittest']['errors'],
                'skipped': stages['balance_unittest']['skipped'],
                'returncode': stages['balance_unittest']['returncode'],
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
            'pos_candidates': mt.get('pos_candidate_count'),
            'ctrl_candidates': mt.get('ctrl_candidate_count'),
            'matched_pairs': mt.get('matched_pairs_count'),
            'computable_pairs': mt.get('computable_pairs_count'),
            'cross_year_pairs': mt.get('cross_year_pairs_count'),
            'paired_y_diff_median': mt.get('paired_y_diff_median'),
            'unmatched_full_sample_spread': mt.get('unmatched_full_sample_spread'),
            'loo_min_spread': loo.get('min_spread'),
            'loo_max_spread': loo.get('max_spread'),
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


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='One-click Round 6 verification entry point')
    parser.add_argument('--out-dir', type=Path, default=None)
    parser.add_argument('--db', type=Path, default=None)
    args = parser.parse_args(argv)

    code, v = run_verification(repo_root=ROOT, out_dir=args.out_dir, db_path=args.db)
    report_path = Path(v['out_dir']) / 'verification.json'
    for ln in format_balance_console_summary(v, report_path):
        print(ln)
    return code


if __name__ == '__main__':
    sys.exit(main())

"""Unit tests for Round 6 (tools.equipment_balance, audit_equipment_balance, verify_equipment_balance)."""
from __future__ import annotations

import copy
import datetime as dt
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from tools.audit_equipment_balance import run_audit
from tools.equipment_balance import (
    INSUFFICIENT_PAIR_NOTE,
    generate_balance_artifacts,
    render_html_from_result,
    render_readme,
    run_balance_study,
)
from tools.verify_equipment_balance import format_balance_console_summary


def _gen_weekdays(start: str, count: int) -> list[str]:
    d = dt.date.fromisoformat(start)
    out = []
    while len(out) < count:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(days=1)
    return out


def _make_base_data(n: int = 120, start: str = '2025-04-08') -> dict:
    days = _gen_weekdays(start, n)
    return {
        'db_path': ':memory:',
        'db_sha256': 'synthetic_sha',
        'days': days,
        'hs300': [100.0] * n,
        'close_588170': [100.0] * n,
        'vol_588170': [1000.0] * n,
        'close_512480': [100.0] * n,
        'close_159995': [100.0] * n,
    }


def _inject_event(
    data: dict,
    idx: int,
    d_pct: float,
    u_pct: float,
    vol_up: bool,
    focus_5d: float = 2.0,
    ind_5d: float = 0.0,
) -> None:
    """Inject a clean trigger at `idx` with exact D=d_pct (peak=100), U=u_pct, and T+2..T+7 outcome.

    Does not overwrite earlier events; callers should space independent events >= 10 days apart
    (unless testing uncompleted controls where idx2 = idx1 + 6).
    """
    c588 = data['close_588170']
    v588 = data['vol_588170']
    c512 = data['close_512480']
    c159 = data['close_159995']

    # Base array is 100.0; only set T-1 = 100.0 if it wasn't lowered by an adjacent event
    if c588[idx - 1] == 100.0:
        c588[idx - 1] = 100.0
    c_t = round(100.0 - d_pct, 8)
    # Avoid >21% single-day drop from 100.0 when d_pct > 20 by stepping down at T-1
    if d_pct > 20.0:
        c588[idx - 1] = 92.0
    c588[idx] = c_t
    c_t1 = round(c_t * (1.0 + u_pct / 100.0), 8)
    c588[idx + 1] = c_t1
    for k in range(idx - 4, idx + 1):
        v588[k] = 1000.0
    v588[idx + 1] = 2000.0 if vol_up else 800.0

    # Set T+2..T+7 cleanly (within 21% daily jump)
    base_t2 = c_t1
    c588[idx + 2] = base_t2
    for step in range(3, 8):
        if idx + step < len(c588):
            frac = (step - 2) / 5.0
            c588[idx + step] = round(base_t2 * (1.0 + (focus_5d / 100.0) * frac), 8)
    # Smoothly step back toward 100.0 at idx+8 so future 20-day windows have no >21% jump
    if idx + 8 < len(c588) and c588[idx + 7] < 85.0:
        c588[idx + 8] = round((c588[idx + 7] + 100.0) / 2.0, 8)

    if idx + 7 < len(c512):
        c512[idx + 2] = 100.0
        c159[idx + 2] = 100.0
        for step in range(3, 8):
            frac = (step - 2) / 5.0
            val = round(100.0 * (1.0 + (ind_5d / 100.0) * frac), 8)
            c512[idx + step] = val
            c159[idx + step] = val


def _write_sqlite(path: Path, data: dict) -> None:
    con = sqlite3.connect(str(path))
    try:
        con.execute('CREATE TABLE daily (symbol TEXT, day TEXT, close REAL, volume REAL)')
        rows = []
        for i, d in enumerate(data['days']):
            rows.append(('sh000300', d, data['hs300'][i], 1000.0))
            rows.append(('sh588170', d, data['close_588170'][i], data['vol_588170'][i]))
            rows.append(('sh512480', d, data['close_512480'][i], 1000.0))
            rows.append(('sz159995', d, data['close_159995'][i], 1000.0))
        con.executemany('INSERT INTO daily VALUES (?,?,?,?)', rows)
        con.commit()
    finally:
        con.close()


class TestEquipmentBalance(unittest.TestCase):
    def test_positive_d_sign_and_exact_boundary(self):
        # Exact boundary |ΔD|==2, |ΔU|==1 matched; slightly over (2.01) excluded
        data = _make_base_data(120)
        _inject_event(data, 25, d_pct=12.0, u_pct=2.0, vol_up=False, focus_5d=1.0, ind_5d=0.0)
        # Exactly |ΔD|=2.0 and |ΔU|=1.0 -> MUST match
        _inject_event(data, 45, d_pct=14.0, u_pct=3.0, vol_up=True, focus_5d=5.0, ind_5d=0.0)
        # Fresh ctrl at 70, pos at 90 with |ΔD|=2.01 -> MUST NOT match
        _inject_event(data, 70, d_pct=12.0, u_pct=2.0, vol_up=False, focus_5d=1.0, ind_5d=0.0)
        _inject_event(data, 90, d_pct=14.01, u_pct=3.0, vol_up=True, focus_5d=5.0, ind_5d=0.0)

        res = run_balance_study(data, baseline={'ok': True, 'status': 'ok', 'diffs': []})
        pairs = res['matching']['pairs']
        self.assertEqual(len(pairs), 2)
        self.assertTrue(pairs[0]['pos_D_pct'] > 0)
        self.assertEqual(pairs[0]['match_status'], '配对可算')
        self.assertEqual(pairs[0]['ctrl_day'], data['days'][25])
        self.assertAlmostEqual(pairs[0]['abs_delta_D'], 2.0, places=7)
        self.assertAlmostEqual(pairs[0]['abs_delta_U'], 1.0, places=7)
        self.assertEqual(pairs[1]['match_status'], '无法匹配')

    def test_tie_breaking_d_then_u_then_most_recent(self):
        # Three historical controls:
        # c1 (idx 25): |ΔD|=1, |ΔU|=0.5
        # c2 (idx 40): |ΔD|=1, |ΔU|=0.5 (more recent than c1 -> beats c1)
        # c3 (idx 55): |ΔD|=1, |ΔU|=0.2 (smaller |ΔU| -> beats c2)
        data = _make_base_data(130)
        _inject_event(data, 25, d_pct=13.0, u_pct=2.5, vol_up=False, focus_5d=1.0)
        _inject_event(data, 40, d_pct=13.0, u_pct=2.5, vol_up=False, focus_5d=2.0)
        _inject_event(data, 55, d_pct=13.0, u_pct=2.2, vol_up=False, focus_5d=3.0)
        # Pos1 at 75 (D=14, U=2.0) -> picks c3 (smaller |ΔU|=0.2)
        _inject_event(data, 75, d_pct=14.0, u_pct=2.0, vol_up=True, focus_5d=6.0)
        # Pos2 at 95 (D=14, U=2.0) -> c3 used; c1 & c2 tie on |ΔD|=1, |ΔU|=0.5 -> picks c2 (most recent)
        _inject_event(data, 95, d_pct=14.0, u_pct=2.0, vol_up=True, focus_5d=6.0)

        res = run_balance_study(data, baseline={'ok': True, 'status': 'ok', 'diffs': []})
        pairs = res['matching']['pairs']
        self.assertEqual(pairs[0]['ctrl_day'], data['days'][55])
        self.assertEqual(pairs[1]['ctrl_day'], data['days'][40])

    def test_reject_uncompleted_ctrl_and_non_reusable_and_cross_year(self):
        # Span 2025 -> 2026 with ample room
        data = _make_base_data(260, start='2025-04-08')
        idx_2025 = 25
        idx_2026 = next(i for i, d in enumerate(data['days']) if d.startswith('2026-01-')) + 15
        self.assertTrue(data['days'][idx_2025].startswith('2025-'))
        self.assertTrue(data['days'][idx_2026].startswith('2026-'))

        _inject_event(data, idx_2025, d_pct=15.0, u_pct=2.0, vol_up=False, focus_5d=1.0)
        _inject_event(data, idx_2026, d_pct=15.0, u_pct=2.0, vol_up=True, focus_5d=4.0)
        # Second pos at idx_2026 + 15: idx_2025 is already used -> MUST NOT reuse!
        _inject_event(data, idx_2026 + 15, d_pct=15.0, u_pct=2.0, vol_up=True, focus_5d=4.0)

        res = run_balance_study(data, baseline={'ok': True, 'status': 'ok', 'diffs': []})
        pairs = res['matching']['pairs']
        self.assertEqual(pairs[0]['ctrl_day'], data['days'][idx_2025])
        self.assertTrue(pairs[0]['cross_year'])
        self.assertEqual(pairs[1]['match_status'], '无法匹配')
        self.assertIn('不可复用', pairs[1]['unmatched_reason'])
        self.assertEqual(res['matching']['cross_year_pairs_count'], 1)

    def test_ctrl_t7_equals_current_t_is_accepted_and_t7_after_t_rejected(self):
        # Verify exact T+7 <= T boundary directly on compute_coverage_and_matching
        from tools.equipment_balance import compute_coverage_and_matching
        from fractions import Fraction

        def _mk_ev(idx: int, day: str, grp: str):
            return {
                'idx': idx, 'day': day, 't7_day': f't7_{idx+7}', 'year': day[:4], 'quarter': '2025Q2',
                'selected': True, 'dedup_status': '入选', 'blocked_by_day': '',
                'close_t_minus_1': 100.0, 'close_t': 85.0, 'close_t1': 86.7, 'peak_20': 100.0,
                'D_frac': Fraction(15), 'D_pct': 15.0, 'U_frac': Fraction(2), 'U_pct': 2.0, 't_ret': -3.0,
                'vol_med5': 1000.0, 'vol_t1': 2000.0, 'vol_status': '放量', 't1_dir': '上涨',
                'cand_group': grp, 'outcome_status': '有效',
                'focus_5d_ret': 2.0, 'industry_5d_ret': 0.0, 'rel_industry_5d': 2.0,
                'any_time_tol_count': None, 'hist_completed_tol_count': None,
                'match_status': '', 'matched_ctrl_day': '', 'unmatched_reason': '',
            }

        # c1 at idx=10 -> T+7=17 > pos idx=16 -> MUST BE REJECTED
        # c2 at idx=9  -> T+7=16 == pos idx=16 -> MUST BE ACCEPTED
        evs = [
            _mk_ev(9, '2025-05-01', '未放量上涨'),
            _mk_ev(10, '2025-05-02', '未放量上涨'),
            _mk_ev(16, '2025-05-12', '放量上涨'),
        ]
        _, mt, _ = compute_coverage_and_matching(evs)
        self.assertEqual(mt['pairs'][0]['hist_completed_count'], 1)
        self.assertEqual(mt['pairs'][0]['ctrl_day'], '2025-05-01')

    def test_lock_pair_before_outcomes_no_swap(self):
        # c1 (idx 25): exact match (|ΔD|=0, |ΔU|=0) BUT its industry price at T+5 is missing -> missing outcome
        # c2 (idx 45): slightly worse match (|ΔD|=1, |ΔU|=0) with valid outcome
        # Pos (idx 65): MUST lock c1 as '配对但收益缺失' and NOT swap to c2!
        data = _make_base_data(100)
        _inject_event(data, 25, d_pct=15.0, u_pct=2.0, vol_up=False, focus_5d=1.0)
        data['close_512480'][25 + 5] = None  # break industry outcome for c1
        _inject_event(data, 45, d_pct=14.0, u_pct=2.0, vol_up=False, focus_5d=1.0)
        _inject_event(data, 65, d_pct=15.0, u_pct=2.0, vol_up=True, focus_5d=5.0)

        res = run_balance_study(data, baseline={'ok': True, 'status': 'ok', 'diffs': []})
        p = res['matching']['pairs'][0]
        self.assertEqual(p['ctrl_day'], data['days'][25])
        self.assertEqual(p['match_status'], '配对但收益缺失')
        self.assertIsNone(p['pair_y_diff'])
        self.assertEqual(res['matching']['matched_pairs_count'], 1)
        self.assertEqual(res['matching']['computable_pairs_count'], 0)

    def test_mutating_future_prices_never_changes_labels_or_pairs(self):
        data1 = _make_base_data(100)
        _inject_event(data1, 25, d_pct=14.0, u_pct=2.0, vol_up=False, focus_5d=1.0, ind_5d=0.0)
        _inject_event(data1, 55, d_pct=15.0, u_pct=2.5, vol_up=True, focus_5d=4.0, ind_5d=0.0)
        data2 = copy.deepcopy(data1)
        # Mutate prices strictly after pos T+1 (idx 57..99)
        for k in range(57, 100):
            data2['close_588170'][k] = data2['close_588170'][k] * 1.05
            data2['close_512480'][k] = 105.0

        r1 = run_balance_study(data1, baseline={'ok': True, 'status': 'ok', 'diffs': []})
        r2 = run_balance_study(data2, baseline={'ok': True, 'status': 'ok', 'diffs': []})
        p1, p2 = r1['matching']['pairs'][0], r2['matching']['pairs'][0]
        self.assertEqual(p1['pos_day'], p2['pos_day'])
        self.assertEqual(p1['ctrl_day'], p2['ctrl_day'])
        self.assertEqual(p1['abs_delta_D'], p2['abs_delta_D'])
        self.assertEqual(p1['abs_delta_U'], p2['abs_delta_U'])

    def test_zero_pairs_single_sided_stratum_and_loqo_empty_group(self):
        # Put pos in >=20% (2025Q2) and ctrl in [10%,15%) (2025Q3) -> 0 pairs, single-sided strata,
        # and dropping either quarter leaves an empty group in LOQO!
        data = _make_base_data(120, start='2025-04-08')
        _inject_event(data, 25, d_pct=21.0, u_pct=3.0, vol_up=True, focus_5d=5.0, ind_5d=0.0)
        q3_idx = next(i for i, d in enumerate(data['days']) if d >= '2025-07-15')
        _inject_event(data, q3_idx, d_pct=11.0, u_pct=1.0, vol_up=False, focus_5d=1.0, ind_5d=0.0)

        res = run_balance_study(data, baseline={'ok': True, 'status': 'ok', 'diffs': []})
        mt = res['matching']
        self.assertEqual(mt['computable_pairs_count'], 0)
        self.assertIsNone(mt['paired_y_diff_median'])
        self.assertTrue(mt['insufficient'])
        self.assertEqual(mt['judgement_note'], INSUFFICIENT_PAIR_NOTE)

        st = res['drawdown_strata']
        self.assertTrue(st['counts_conserved'])
        b0, b1, b2 = st['bins']
        self.assertEqual((b0['pos_n'], b0['ctrl_n']), (0, 1))
        self.assertIsNone(b0['pos_y_median'])
        self.assertIsNotNone(b0['ctrl_y_median'])
        self.assertIsNone(b0['y_spread'])
        self.assertEqual((b2['pos_n'], b2['ctrl_n']), (1, 0))
        self.assertIsNotNone(b2['pos_y_median'])
        self.assertIsNone(b2['ctrl_y_median'])

        loqo = res['influence']['leave_one_quarter_out']
        self.assertEqual(loqo['total_drops'], 2)
        self.assertEqual(loqo['computable_count'], 0)
        self.assertEqual(loqo['uncomputable_count'], 2)

        readme = render_readme(res)
        self.assertIn(INSUFFICIENT_PAIR_NOTE, readme)
        self.assertIn('—', readme)

    def test_tied_most_influential_keys_all_reported(self):
        # Two pos events with symmetric Y (1.0 and 5.0 -> med 3.0) and two ctrl events with identical Y (0.0)
        # Dropping pos1 gives spread 5.0 (|delta|=2.0); dropping pos2 gives spread 1.0 (|delta|=2.0) -> TIE!
        data = _make_base_data(130)
        _inject_event(data, 25, d_pct=14.0, u_pct=2.0, vol_up=False, focus_5d=0.0, ind_5d=0.0)
        _inject_event(data, 45, d_pct=14.0, u_pct=2.0, vol_up=False, focus_5d=0.0, ind_5d=0.0)
        _inject_event(data, 65, d_pct=14.0, u_pct=2.0, vol_up=True, focus_5d=1.0, ind_5d=0.0)
        _inject_event(data, 85, d_pct=14.0, u_pct=2.0, vol_up=True, focus_5d=5.0, ind_5d=0.0)

        res = run_balance_study(data, baseline={'ok': True, 'status': 'ok', 'diffs': []})
        loo = res['influence']['leave_one_out']
        self.assertEqual(loo['most_influential_keys'], [data['days'][65], data['days'][85]])

    def test_baseline_failure_hides_directional_summaries(self):
        data = _make_base_data(90)
        _inject_event(data, 25, d_pct=14.0, u_pct=2.0, vol_up=False, focus_5d=1.0)
        _inject_event(data, 50, d_pct=15.0, u_pct=2.0, vol_up=True, focus_5d=4.0)
        bad_base = {
            'ok': False, 'status': '第五轮基线存在差异', 'allow_directional_conclusion': False,
            'diffs': [{'day': '2026-08-03', 'field': 'r5_csv.rel_industry_5d_pts', 'expected': 2.05, 'actual': 9.99, 'reason': '不一致'}],
        }
        res = run_balance_study(data, baseline=bad_base)
        readme = render_readme(res)
        self.assertIn('第五轮基线核验未通过', readme)
        self.assertNotIn('逐对相对行业收益差中位数', readme)
        html = render_html_from_result(res)
        self.assertIn('"ok": false', html)

    def test_auditor_passes_clean_and_rejects_tampered_csv_and_json(self):
        data = _make_base_data(110)
        _inject_event(data, 25, d_pct=14.0, u_pct=2.0, vol_up=False, focus_5d=1.0, ind_5d=0.0)
        _inject_event(data, 55, d_pct=15.0, u_pct=2.5, vol_up=True, focus_5d=5.0, ind_5d=1.0)
        _inject_event(data, 80, d_pct=18.0, u_pct=3.0, vol_up=True, focus_5d=3.0, ind_5d=0.0)

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            db_file = td_path / 'history.sqlite'
            out_dir = td_path / 'out'
            _write_sqlite(db_file, data)
            generate_balance_artifacts(db_path=db_file, out_dir=out_dir, repo_root=td_path, skip_baseline=True)

            code, rep = run_audit(db_file, out_dir)
            self.assertEqual(code, 0, rep)
            self.assertEqual(rep['diff_count'], 0)

            p_path = out_dir / 'pairs.csv'
            orig_p = p_path.read_text(encoding='utf-8-sig')
            p_path.write_text(orig_p.replace('配对可算', '无法匹配', 1), encoding='utf-8-sig')
            code2, rep2 = run_audit(db_file, out_dir)
            self.assertNotEqual(code2, 0)
            self.assertTrue(any(d['file'] == 'pairs.csv' for d in rep2['diffs']))
            p_path.write_text(orig_p, encoding='utf-8-sig')

            s_path = out_dir / 'summary.json'
            sj = json.loads(s_path.read_text(encoding='utf-8'))
            sj['matching']['computable_pairs_count'] = 99
            s_path.write_text(json.dumps(sj, ensure_ascii=False), encoding='utf-8')
            code3, rep3 = run_audit(db_file, out_dir)
            self.assertNotEqual(code3, 0)
            self.assertTrue(any(d['file'] == 'summary.json' and d['field'] == 'computable_pairs_count' for d in rep3['diffs']))

    def test_console_summary_within_20_lines(self):
        mock_v = {
            'overall': 'PASS', 'display_status': '通过', 'total_warnings': 0,
            'failed_stages': [], 'unverified_stages': [], 'notes': [],
            'metrics': {
                'pos_candidates': 5, 'ctrl_candidates': 7, 'matched_pairs': 1, 'computable_pairs': 1,
                'cross_year_pairs': 0, 'paired_y_diff_median': 1.23, 'unmatched_full_sample_spread': 3.49,
                'loo_min_spread': 1.0, 'loo_max_spread': 4.0, 'audit_diff_count': 0,
            },
            'tests': {
                'targeted': {'ran': 11, 'failures': 0, 'errors': 0},
                'full': {'ran': 159, 'failures': 0, 'errors': 0},
            },
            'stages': {
                'generate': {'status': 'PASS'}, 'round5_baseline': {'status': 'PASS'},
                'independent_audit': {'status': 'PASS'}, 'balance_unittest': {'status': 'PASS'},
                'all_unittest': {'status': 'PASS'}, 'verify_trial': {'status': 'PASS'},
                'ui_check': {'status': 'PASS'}, 'protected_sha256': {'status': 'PASS', 'verified_unchanged_count': 25},
            },
        }
        lines = format_balance_console_summary(mock_v, Path('dist/588170-balance/verification.json'))
        self.assertLessEqual(len(lines), 20)
        self.assertTrue(any('Pairs:' in ln for ln in lines))
        self.assertTrue(any('LOO range:' in ln for ln in lines))


if __name__ == '__main__':
    unittest.main()

"""Synthetic unit tests for Round 3 (tools.equipment_rebound)."""
from __future__ import annotations

import csv
import datetime as dt
import sqlite3
import tempfile
import unittest
from pathlib import Path

from tools.equipment_rebound import (
    SMALL_SAMPLE_NOTE,
    analyze_part_a,
    analyze_part_d,
    classify_deep_drawdown,
    generate_rebound_artifacts,
    run_rebound_contrast,
    run_rebound_study,
    run_two_condition_matching,
    verify_round3_baselines,
)
from tools.equipment_validation import file_sha256, render_events_csv, run_validation


def _make_weekdays(start: str, count: int) -> list[str]:
    d = dt.date.fromisoformat(start)
    out = []
    while len(out) < count:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(days=1)
    return out


def _make_flat_data(start: str, n: int, price: float = 1.0, shares: float = 100.0):
    days = _make_weekdays(start, n)
    hs300 = [3000.0] * n
    rows = {
        '588170': [[price, 1000.0, shares] for _ in range(n)],
        '512480': [[price, 1000.0, shares] for _ in range(n)],
        '159995': [[price, 1000.0, shares] for _ in range(n)],
        '510300': [[price, 1000.0, shares] for _ in range(n)],
        '515980': [[price, 1000.0, shares] for _ in range(n)],
    }
    return days, hs300, rows


class TestEquipmentRebound(unittest.TestCase):
    def test_round2_csv_uses_exported_headers_and_only_included_dates(self):
        days, hs, rows = _make_flat_data('2026-01-05', 40)
        for i in range(20, 40):
            rows['588170'][i][0] = .89 if i == 20 else .88
            rows['588170'][i][2] = 100 + i
        content = render_events_csv(run_validation(days, hs, rows))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'events.csv'
            path.write_text(content, encoding='utf8')
            check = verify_round3_baselines(days, hs, rows, path)['actual']['validation_csv']
            self.assertEqual(check['csv_dates'], [days[20]])
            self.assertTrue(check['matched'])
            path.write_text(content.replace('入选', '被占用'), encoding='utf8')
            bad = verify_round3_baselines(days, hs, rows, path)
            self.assertIn('validation_csv_dates', bad['diffs']['dd_10'])

    def test_exact_10_and_15_drawdown_and_missing_day_and_21_jump(self):
        # Use 1.4 as peak so 10% = 1.26, 15% = 1.19 (tests exact Decimal boundary)
        days, hs300, rows = _make_flat_data('2026-01-05', 45, price=1.4, shares=100.0)
        f = rows['588170']
        # i=20: drop to 1.2601 -> D < 10%, should NOT trigger
        f[20][0] = 1.2601
        f[20][2] = 110.0
        # i=21: drop to exact 1.26 (D == 10.0%), shares 110 -> 120 (expanded)
        f[21][0] = 1.26
        f[21][2] = 120.0
        # i=22: drop to exact 1.19 (D == 15.0%), shares 120 -> 120 (flat -> not_expanded)
        f[22][0] = 1.19
        f[22][2] = 120.0
        # i=23: drop to 1.18, shares missing -> excluded_share
        f[23][0] = 1.18
        f[23][2] = None
        # i=24: drop to 1.17, shares non-positive -> excluded_share
        f[24][0] = 1.17
        f[24][2] = 0.0

        # i=30: exact 21% jump allowed: 1.40 -> 1.106 (-21.0% exactly)
        f[29][0] = 1.40
        f[29][2] = 100.0
        f[30][0] = 1.106
        f[30][2] = 110.0

        # i=32: >21% jump rejected: 1.40 -> 1.105 (-21.07%)
        f[31][0] = 1.40
        f[31][2] = 100.0
        f[32][0] = 1.105
        f[32][2] = 110.0

        # Missing day inside 20-day lookback invalidates triggers
        f[35] = None
        f[36][0] = 1.20
        f[36][2] = 120.0

        triggers, excl = classify_deep_drawdown(days, f)
        trig_map = {t['idx']: t for t in triggers}
        excl_map = {e['idx']: e for e in excl}

        self.assertNotIn(20, trig_map)
        self.assertIn(21, trig_map)
        self.assertEqual(trig_map[21]['group'], 'expanded')
        self.assertEqual(trig_map[21]['dd_bucket'], '[10%,15%)')

        self.assertIn(22, trig_map)
        self.assertEqual(trig_map[22]['group'], 'not_expanded')
        self.assertEqual(trig_map[22]['share_sub'], '持平')
        self.assertEqual(trig_map[22]['dd_bucket'], '>=15%')

        self.assertIn(23, excl_map)
        self.assertIn(24, excl_map)
        self.assertEqual(len(excl), 2)

        self.assertIn(30, trig_map)
        self.assertNotIn(32, trig_map)
        self.assertNotIn(36, trig_map)

    def test_cross_year_lock_t6_t7_and_lock_before_future(self):
        # Start in Dec 2025 so lock crosses into Jan 2026
        days, hs300, rows = _make_flat_data('2025-12-01', 45, price=1.0, shares=100.0)
        f = rows['588170']
        for idx, p, s in (
            (20, 0.88, 110.0),  # T=20: locks 21..25 under lag=1, 21..26 under lag=2
            (22, 0.87, 120.0),  # inside lock across New Year
            (26, 0.86, 130.0),  # T+6: eligible under lag=1, locked under lag=2
            (27, 0.85, 140.0),  # T+7: eligible under lag=2
        ):
            f[idx][0] = p
            f[idx][2] = s
            if idx - 1 not in (20, 22, 26, 27):
                f[idx - 1][0] = 0.95
                f[idx - 1][2] = s - 5.0

        triggers, _ = classify_deep_drawdown(days, f)
        res_l1 = run_rebound_contrast(days, hs300, rows, triggers, dedup='independent', lag=1)
        res_l2 = run_rebound_contrast(days, hs300, rows, triggers, dedup='independent', lag=2)

        by_idx_l1 = {r['idx']: r for r in res_l1['expanded_records']}
        by_idx_l2 = {r['idx']: r for r in res_l2['expanded_records']}

        self.assertEqual(by_idx_l1[20]['status'], '入选')
        self.assertEqual(by_idx_l1[22]['status'], '被占用')
        self.assertEqual(by_idx_l1[22]['blocked_by_day'], days[20])
        self.assertEqual(by_idx_l1[26]['status'], '入选')  # T+6 eligible under lag=1

        self.assertEqual(by_idx_l2[20]['status'], '入选')
        self.assertEqual(by_idx_l2[26]['status'], '被占用')  # T+6 locked under lag=2!
        self.assertEqual(by_idx_l2[27]['status'], '入选')  # T+7 eligible under lag=2!

        # Lock-before-future: invalid future window (tail incomplete) STILL locks 21..25, never backfills
        days2, hs300_2, rows2 = _make_flat_data('2025-12-01', 26, price=1.0, shares=100.0)
        f2 = rows2['588170']
        f2[20][0], f2[20][2] = 0.88, 110.0  # end_idx=26 >= 26 -> 尾部未完成
        f2[21][0], f2[21][2] = 0.87, 120.0
        trigs2, _ = classify_deep_drawdown(days2, f2)
        res_tail = run_rebound_contrast(days2, hs300_2, rows2, trigs2, dedup='independent', lag=1)
        m2 = {r['idx']: r for r in res_tail['expanded_records']}
        self.assertEqual(m2[20]['status'], '尾部未完成')
        self.assertEqual(m2[21]['status'], '被占用')

        # Lock-before-future: >21% jump in future window (e.g. 2026-07-03 -> 07-06) intercepted & still locks
        days3, hs300_3, rows3 = _make_flat_data('2026-06-01', 35, price=1.0, shares=100.0)
        f3 = rows3['588170']
        f3[20][0], f3[20][2] = 0.88, 110.0
        f3[21][0], f3[21][2] = 0.87, 120.0
        f3[23][0] = 0.60  # -31% jump inside T=20's holding window
        trigs3, _ = classify_deep_drawdown(days3, f3)
        res_jump = run_rebound_contrast(days3, hs300_3, rows3, trigs3, dedup='independent', lag=1)
        m3 = {r['idx']: r for r in res_jump['expanded_records']}
        self.assertEqual(m3[20]['status'], '缺数或异常')
        self.assertEqual(m3[21]['status'], '被占用')

    def test_missing_one_industry_etf_and_2x2_grid_conservation(self):
        # 75 days so 6 events spaced by 8 days never collide on entry/end indices
        days, hs300, rows = _make_flat_data('2026-01-05', 75, price=1.0, shares=100.0)
        specs = [
            (20, 1.10, 1.04, 1.06),  # focus +10%, ind +5%, rel +5% -> up & beat
            (28, 1.04, 1.08, 1.10),  # focus +4%, ind +9%, rel -5% -> up & lag
            (36, 1.05, 1.05, 1.05),  # focus +5%, ind +5%, rel 0% -> up & lag (tie!)
            (44, 1.00, 0.95, 0.97),  # focus 0%, ind -4%, rel +4% -> not_up & beat (flat!)
            (52, 0.92, 0.98, 1.00),  # focus -8%, ind -1%, rel -7% -> not_up & lag
            (60, 1.06, None, 1.02),  # 512480 missing at end -> industry_ret None, rel_159995 = +4%
        ]
        dd10_inc = []
        for idx, f_end, p512_end, p159_end in specs:
            rows['588170'][idx][0] = 0.88
            rows['588170'][idx + 1][0] = 1.00
            rows['588170'][idx + 6][0] = f_end
            rows['512480'][idx + 1][0] = 1.00
            rows['512480'][idx + 6] = [p512_end, 1000.0, 100.0] if p512_end is not None else None
            rows['159995'][idx + 1][0] = 1.00
            rows['159995'][idx + 6][0] = p159_end
            dd10_inc.append({'idx': idx, 'day': days[idx], 'included': True})

        pa = analyze_part_a(days, hs300, rows, dd10_inc)
        self.assertEqual(pa['focus_valid'], 6)
        self.assertEqual(pa['industry_paired_valid'], 5)
        self.assertEqual(pa['industry_missing'], 1)
        g = pa['grid']
        self.assertEqual(g['up_and_beat'], 1)
        self.assertEqual(g['up_and_lag'], 2)
        self.assertEqual(g['not_up_and_beat'], 1)
        self.assertEqual(g['not_up_and_lag'], 1)
        self.assertEqual(sum(g.values()), pa['industry_paired_valid'])
        self.assertEqual(pa['focus_flat'], 1)
        self.assertEqual(pa['rel_tie'], 1)
        last_ev = pa['events'][-1]
        self.assertIsNone(last_ev['industry_ret'])
        self.assertIsNone(last_ev['rel_industry'])
        self.assertAlmostEqual(last_ev['rel_159995'], 4.0, places=6)

    def test_matching_tolerance_tiebreak_no_reuse_and_no_lookahead(self):
        def _mk(idx, day, dd, drop, f_ret, rel_ind, status='入选'):
            return {
                'idx': idx,
                'end_idx': idx + 6,
                'day': day,
                'end_day': f'{day}+6',
                'dd_depth': dd,
                't_drop': drop,
                'status': status,
                'included': status == '入选',
                'focus_ret': f_ret,
                'industry_ret': (f_ret - rel_ind) if (f_ret is not None and rel_ind is not None) else None,
                'rel_industry': rel_ind,
            }

        ctrls = [
            _mk(5, '2025-12-10', 12.5, 2.2, 1.0, 0.5),
            _mk(10, '2026-01-20', 12.0, 2.0, 2.0, 1.0),
            _mk(20, '2026-02-05', 12.0, 2.0, 5.0, 3.0),
            _mk(32, '2026-02-24', 12.5, 2.2, 9.0, 9.0),
        ]
        cases = [
            _mk(8, '2026-01-16', 12.5, 2.2, 4.0, 2.0),
            _mk(30, '2026-02-20', 12.5, 2.2, 7.0, 5.0),
            _mk(36, '2026-03-02', 12.5, 2.2, 6.0, 4.0),
            _mk(42, '2026-03-10', 12.5, 2.2, 8.0, 6.0),
            _mk(48, '2026-03-18', 12.5, 2.2, 3.0, 1.0),
            _mk(54, '2026-03-26', 18.0, 2.2, 3.0, 1.0),
        ]

        res1 = run_two_condition_matching(cases, ctrls)
        # Exactly 2 pp depth and 1 pp drop, despite binary float subtraction.
        edge = run_two_condition_matching(
            [dict(_mk(30, '2026-02-20', 100*(1-.88), 100*(1-.98), 1., 1.),
                  close_t=2156, peak_20=2450, close_prev=2200)],
            [dict(_mk(10, '2026-01-20', 100*(1-.90), 100*(1-.99), 1., 1.),
                  close_t=891, peak_20=990, close_prev=900)])
        self.assertEqual(edge['matched_count'], 1)
        pmap1 = {p['case_day']: p for p in res1['pairs']}

        self.assertEqual(pmap1['2026-01-16']['failure_reason'], '找不到同年已完结对照')
        self.assertEqual(pmap1['2026-02-20']['ctrl_day'], '2026-02-05')
        self.assertAlmostEqual(pmap1['2026-02-20']['pair_ind_diff'], 5.0 - 3.0, places=8)
        self.assertEqual(pmap1['2026-03-02']['ctrl_day'], '2026-01-20')
        self.assertEqual(pmap1['2026-03-10']['ctrl_day'], '2026-02-24')
        self.assertEqual(pmap1['2026-03-18']['failure_reason'], '已被使用')
        self.assertEqual(pmap1['2026-03-26']['failure_reason'], '超出限差')

        # Anti-look-ahead: mutating future returns / invalidating outcome NEVER changes selected ctrl_day!
        cases_mut = [dict(x) for x in cases]
        ctrls_mut = [dict(x) for x in ctrls]
        cases_mut[1]['focus_ret'] = None
        cases_mut[1]['rel_industry'] = None
        cases_mut[1]['status'] = '尾部未完成'
        ctrls_mut[2]['focus_ret'] = -99.0
        ctrls_mut[2]['rel_industry'] = -50.0

        res2 = run_two_condition_matching(cases_mut, ctrls_mut)
        self.assertEqual(
            [p['ctrl_day'] for p in res1['pairs']],
            [p['ctrl_day'] for p in res2['pairs']],
        )
        pmap2 = {p['case_day']: p for p in res2['pairs']}
        self.assertTrue(pmap2['2026-02-20']['matched'])
        self.assertFalse(pmap2['2026-02-20']['ind_valid'])
        self.assertIn('结果缺失', pmap2['2026-02-20']['failure_reason'])

    def test_fixed_date_vs_rededup_and_diff_before_round_and_zero_sample(self):
        # 1. Zero sample check
        days0, hs0, rows0 = _make_flat_data('2026-01-05', 30, price=1.0, shares=100.0)
        trigs0, _ = classify_deep_drawdown(days0, rows0['588170'])
        self.assertEqual(len(trigs0), 0)
        res0 = run_rebound_contrast(days0, hs0, rows0, trigs0)
        self.assertIsNone(res0['rel_industry_spread'])
        self.assertTrue(res0['insufficient'])
        self.assertEqual(res0['insufficient_note'], SMALL_SAMPLE_NOTE)

        # 2. Diff-before-round + fixed-date vs re-dedup + prior_industry no post-T leakage
        days, hs300, rows = _make_flat_data('2026-01-05', 45, price=1.0, shares=100.0)
        f = rows['588170']
        f[20][0], f[20][2] = 0.89, 110.0
        f[21][0], f[21][2] = 0.90, 110.0
        f[25][0], f[25][2] = 0.95, 110.0
        f[26][0], f[26][2] = 0.88, 120.0
        f[37][0], f[37][2] = 0.95, 120.0
        f[38][0], f[38][2] = 0.88, 130.0

        rows['512480'][26][0] = 1.0044
        rows['159995'][26][0] = 1.0045
        rows['512480'][20][0] = 1.02
        rows['159995'][20][0] = 1.02

        trigs, _ = classify_deep_drawdown(days, f)
        pb_p = run_rebound_contrast(days, hs300, rows, trigs, dedup='independent', lag=1)
        pd = analyze_part_d(days, hs300, rows, trigs, pb_p)

        dd_sum = sum(s['expanded']['focus_valid'] for s in pd['splits']['drawdown_depth'])
        self.assertEqual(dd_sum, pb_p['expanded']['focus_valid'])

        rec20 = next(r for r in pb_p['expanded_records'] if r['idx'] == 20)
        self.assertEqual(rec20['prior_ind_bucket'], '走强(>0%)')

        dc_e = pd['delay']['date_changes']['expanded']
        self.assertIn(days[26], dc_e['dropped_days'])
        self.assertIn(days[38], dc_e['tail_loss_days'])

        expected_f = 100.0 * (0.88 / 0.90 - 1.0)
        expected_ind = (0.44 + 0.45) / 2.0
        self.assertAlmostEqual(rec20['rel_industry'], expected_f - expected_ind, places=8)

    def test_csv_bom_no_double_blank_lines_readonly_sha256_and_manual_recalc(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / 'data').mkdir()
            (root / 'dist').mkdir()
            db_path = root / 'data/history.sqlite'
            res_db = root / 'data/research.sqlite'
            app_html = root / 'dist/guanchao-app.html'
            res_db.write_bytes(b'dummy-research-db-bytes')
            app_html.write_text('<html>official</html>', encoding='utf-8')

            days = _make_weekdays('2025-04-08', 48)
            con = sqlite3.connect(db_path)
            con.execute('CREATE TABLE daily (symbol TEXT, day TEXT, close REAL, volume REAL)')
            con.execute('CREATE TABLE units (code TEXT, day TEXT, shares REAL)')
            con.execute('CREATE TABLE unit_nav (code TEXT, day TEXT, nav REAL)')
            for i, d in enumerate(days):
                con.execute('INSERT INTO daily VALUES (?,?,?,?)', ('sh000300', d, 3500.0 + i, 1000.0))
                p588, s588 = 1.0, 100.0
                if i == 20:
                    p588, s588 = 0.88, 90.0
                elif i == 26:
                    p588, s588 = 1.05, 90.0
                elif i == 28:
                    p588, s588 = 0.924, 120.0
                elif i == 27:
                    p588, s588 = 1.05, 100.0
                elif i == 29:
                    p588, s588 = 1.00, 120.0
                elif i == 34:
                    p588, s588 = 0.90, 120.0
                elif i == 38:
                    p588, s588 = 0.88, None
                con.execute('INSERT INTO daily VALUES (?,?,?,?)', ('sh588170', d, p588, 1000.0))
                con.execute('INSERT INTO units VALUES (?,?,?)', ('588170', d, s588))
                for sym, code in (('sh512480', '512480'), ('sz159995', '159995'), ('sh510300', '510300'), ('sh515980', '515980')):
                    con.execute('INSERT INTO daily VALUES (?,?,?,?)', (sym, d, 1.0, 1000.0))
                    con.execute('INSERT INTO units VALUES (?,?,?)', (code, d, 100.0))
            con.commit()
            con.close()

            h_hist_before = file_sha256(db_path)
            h_res_before = file_sha256(res_db)

            out_dir = root / 'dist/588170-rebound'
            out = generate_rebound_artifacts(
                db_path=db_path,
                out_dir=out_dir,
                repo_root=root,
                validation_csv_path=root / 'dist/588170-validation/events.csv',
            )
            self.assertTrue(out['hashes_unchanged'])
            self.assertEqual(file_sha256(db_path), h_hist_before)
            self.assertEqual(file_sha256(res_db), h_res_before)

            pb_p = out['result']['part_b']['primary']
            self.assertEqual(out['result']['part_b']['excluded_share_count'], 1)
            r_up = next(r for r in pb_p['not_expanded_records'] if r['idx'] == 20)
            r_dn = next(r for r in pb_p['expanded_records'] if r['idx'] == 28)
            self.assertAlmostEqual(r_up['focus_ret'], 5.0, places=6)
            self.assertAlmostEqual(r_dn['focus_ret'], -10.0, places=6)
            valid_pairs = [p for p in out['result']['part_c']['pairs'] if p['ind_valid']]
            self.assertEqual(len(valid_pairs), 1)
            self.assertAlmostEqual(valid_pairs[0]['pair_ind_diff'], -15.0, places=6)

            for fname in ('events.csv', 'pairs.csv'):
                raw = (out_dir / fname).read_bytes()
                self.assertTrue(raw.startswith(b'\xef\xbb\xbf'), f'{fname} missing UTF-8 BOM')
                self.assertNotIn(b'\r\n\r\n', raw)
                self.assertNotIn(b'\n\n', raw)
                rows_csv = list(csv.DictReader(raw.decode('utf-8-sig').splitlines()))
                self.assertGreaterEqual(len(rows_csv), 1)

            html_txt = (out_dir / 'index.html').read_text(encoding='utf-8')
            self.assertNotIn('http://', html_txt)
            self.assertNotIn('https://', html_txt)
            self.assertNotIn('__REBOUND_DATA__', html_txt)
            readme_txt = (out_dir / 'README.md').read_text(encoding='utf-8')
            self.assertIn('缺失', readme_txt)
            self.assertIn(h_res_before, readme_txt)


if __name__ == '__main__':
    unittest.main()

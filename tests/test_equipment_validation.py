import sqlite3
import tempfile
import unittest
from pathlib import Path

from tools.equipment_validation import (
    classify_up_market_down_etf,
    file_sha256,
    generate_validation_bundle,
    match_similar_drop,
    run_drawdown_sensitivity,
    run_industry_period,
    run_two_group_contrast,
    slice_window,
)


def _series(n, close=100.0, vol=1000.0, shares=1000.0):
    return [[close, vol, shares] for _ in range(n)]


def _days_seq(n, year=2025, month=4):
    out = []
    y, m, d = year, month, 1
    for _ in range(n):
        out.append(f'{y:04d}-{m:02d}-{d:02d}')
        d += 1
        if d > 28:
            d = 1
            m += 1
            if m > 12:
                m = 1
                y += 1
    return out


class EquipmentValidationTests(unittest.TestCase):
    def test_spread_and_matching_use_unrounded_inputs(self):
        days, series = _days_seq(20), _series(20)
        labels, subs = [None] * 20, [None] * 20
        labels[1], labels[10] = False, True
        subs[1], subs[10] = '持平', '扩份'
        series[1][0], series[10][0] = 99.001, 97.999
        series[7][0], series[16][0] = 100.004, 100.006
        result = run_two_group_contrast(days, [100] * 20, series, labels, subs)
        # Rounded group returns differ by 0.01 pp, but the actual gap is 0.002 pp.
        self.assertEqual(result['median_spread_pct'], 0.0)
        # The true drop gap is 1.002 pp, outside the caliper even if it displays as 1.
        matched = match_similar_drop(result['expanded_records'], result['not_expanded_records'])
        self.assertEqual(matched['matched_count'], 0)

    def test_round_only_after_median_of_pair_differences(self):
        def event(i, ret):
            return dict(idx=i, end_idx=i + 6, day=_days_seq(28)[i],
                        etf_chg=-1, start=None, end=None, ret=ret, included=True)
        matched = match_similar_drop([event(8, .004), event(23, .0059)],
                                     [event(1, 0), event(16, 0)])
        self.assertEqual(matched['matched_count'], 2)
        self.assertEqual(matched['pair_diff_median'], 0.0)

    def test_missing_and_flat_shares_classification(self):
        days = _days_seq(6)
        hs300 = [100.0, 101.0, 102.0, 103.0, 104.0, 105.0]
        etf = [
            [100.0, 10, 1000.0],
            [99.0, 10, 1010.0],   # expanded (+)
            [98.0, 10, 1010.0],   # flat (0) -> not_expanded
            [97.0, 10, 1005.0],   # shrink (-) -> not_expanded
            [96.0, 10, None],     # missing share -> excluded
            [95.0, 10, 1020.0],   # prev share missing -> excluded
        ]
        labels, subs, excl = classify_up_market_down_etf(days, hs300, etf)
        self.assertEqual(labels, [None, True, False, False, None, None])
        self.assertEqual(subs, [None, '扩份', '持平', '缩份', None, None])
        self.assertEqual(excl, 2)

    def test_t_plus_6_boundary_and_lock_before_future(self):
        days = _days_seq(20)
        hs300 = [100.0 + i for i in range(20)]
        etf = _series(20)
        labels = [None] * 20
        subs = [None] * 20
        for idx in (2, 7, 8):
            labels[idx] = True
            subs[idx] = '扩份'
        res = run_two_group_contrast(days, hs300, etf, labels, subs, horizon=5, lag=1, dedup='independent', lock_before_future=True)
        self.assertEqual([r['idx'] for r in res['expanded_records'] if r['included']], [2, 8])
        self.assertEqual(res['expanded_records'][1]['status'], '被占用')
        self.assertEqual(res['expanded_records'][1]['blocked_by_day'], days[2])

        etf2 = _series(20)
        etf2[4] = None
        labels2 = [None] * 20
        subs2 = [None] * 20
        labels2[2] = labels2[5] = True
        subs2[2] = subs2[5] = '扩份'
        locked = run_two_group_contrast(days, hs300, etf2, labels2, subs2, horizon=5, lag=1, dedup='independent', lock_before_future=True)
        self.assertEqual(locked['expanded']['valid'], 0)
        self.assertEqual(locked['expanded']['invalid_or_jump'], 1)
        self.assertEqual(locked['expanded']['occupied'], 1)

    def test_same_day_multi_fund_overlap_and_early_period_truncation(self):
        days = _days_seq(12, year=2025, month=3)
        hs300 = [100.0 + i for i in range(12)]
        s1 = _series(12)
        s2 = _series(12)
        for j in range(2, 12):
            s1[j][2] = 1010.0
            s2[j][2] = 1010.0
        s1[2][0] = 99.0
        s2[2][0] = 99.0
        for j in range(8, 12):
            s1[j][2] = 1020.0
        s1[8][0] = 98.0
        edays, ehs, erows = slice_window(days, hs300, {'512480': s1, '159995': s2}, days[0], days[10])
        out = run_industry_period(edays, ehs, erows)
        self.assertEqual(out['overlap_stats']['expanded']['both_days'], 1)
        self.assertEqual(out['overlap_stats']['expanded']['union_days'], 2)
        self.assertEqual(out['funds']['512480']['expanded']['tail_incomplete'], 1)
        self.assertEqual(out['funds']['512480']['expanded']['valid'], 1)

    def test_missing_industry_peer_keeps_focus_record_and_manual_recalc(self):
        days = _days_seq(25)
        hs300 = [100.0 + i for i in range(25)]
        focus = _series(25)
        for j in range(1, 8):
            focus[j][2] = 1010.0
        for j in range(8, 15):
            focus[j][2] = 1020.0
        for j in range(15, 25):
            focus[j][2] = 1030.0
        focus[1][0] = 99.0
        focus[2][0] = 100.0
        focus[4][0] = 112.0
        focus[5][0] = 100.8
        focus[6][0] = 105.0
        focus[7][0] = 110.0
        focus[8][0] = 108.0
        focus[9][0] = 100.0
        focus[14][0] = 90.0
        focus[15][0] = 89.0
        focus[18][0] = 130.0

        p512 = _series(25)
        p512[5] = None
        p159 = _series(25)
        p159[7][0] = 104.0
        p512[14][0] = 95.0
        p159[14][0] = 97.0

        labels, subs, _ = classify_up_market_down_etf(days, hs300, focus)
        res = run_two_group_contrast(
            days, hs300, focus, labels, subs, horizon=5, lag=1,
            dedup='independent', lock_before_future=True, peers={'512480': p512, '159995': p159},
        )
        recs = res['expanded_records']
        self.assertEqual(len(recs), 3)
        self.assertTrue(recs[0]['included'])
        self.assertAlmostEqual(recs[0]['ret'], 10.0, places=4)
        self.assertAlmostEqual(recs[0]['mdd'], -10.0, places=4)
        self.assertIsNone(recs[0]['ex_512480'])
        self.assertAlmostEqual(recs[0]['ex_159995'], 6.0, places=4)
        self.assertIsNone(recs[0]['ex_eq_industry'])
        self.assertTrue(recs[1]['included'])
        self.assertAlmostEqual(recs[1]['ret'], -10.0, places=4)
        self.assertAlmostEqual(recs[1]['ex_eq_industry'], -6.0, places=4)
        self.assertFalse(recs[2]['included'])
        self.assertEqual(recs[2]['status'], '缺数或异常')
        self.assertIn('异常跳价(>21%)', recs[2]['reason'])

    def test_match_similar_drop_no_future_no_reuse_tie_break(self):
        ctrls = [
            {'idx': 5, 'end_idx': 11, 'day': '2025-05-06', 'etf_chg': -2.0, 'start': '2025-05-07', 'end': '2025-05-12', 'ret': 1.0, 'included': True},
            {'idx': 12, 'end_idx': 18, 'day': '2025-05-13', 'etf_chg': -2.0, 'start': '2025-05-14', 'end': '2025-05-19', 'ret': -1.0, 'included': True},
            {'idx': 17, 'end_idx': 23, 'day': '2025-05-18', 'etf_chg': -2.0, 'start': '2025-05-19', 'end': '2025-05-24', 'ret': 9.0, 'included': True},
        ]
        cases = [
            {'idx': 20, 'end_idx': 26, 'day': '2025-05-21', 'etf_chg': -2.0, 'start': '2025-05-22', 'end': '2025-05-27', 'ret': -3.0, 'included': True},
            {'idx': 22, 'end_idx': 28, 'day': '2025-05-23', 'etf_chg': -2.0, 'start': '2025-05-24', 'end': '2025-05-29', 'ret': 2.0, 'included': True},
            {'idx': 25, 'end_idx': 31, 'day': '2025-05-26', 'etf_chg': -5.0, 'start': '2025-05-27', 'end': '2025-06-01', 'ret': 0.5, 'included': True},
        ]
        mp = match_similar_drop(cases, ctrls, max_gap=1.0)
        self.assertEqual(mp['matched_count'], 2)
        self.assertEqual(mp['unmatched_count'], 1)
        self.assertEqual(mp['pairs'][0]['ctrl_day'], '2025-05-13')
        self.assertEqual(mp['pairs'][1]['ctrl_day'], '2025-05-06')
        self.assertFalse(mp['pairs'][2]['matched'])

    def test_drawdown_boundaries_and_leave_one_quarter_out(self):
        days = _days_seq(120, year=2025, month=4)
        hs300 = [100.0] * 120
        focus = _series(120, close=100.0, vol=1000.0, shares=1000.0)
        for j in range(22, 40):
            focus[j][2] = 1010.0
        for j in range(40, 95):
            focus[j][2] = 1020.0
        for j in range(95, 120):
            focus[j][2] = 1030.0
        focus[21][0] = 96.0
        focus[22][0] = 95.0
        focus[39][0] = 91.0
        focus[40][0] = 90.0
        focus[46][0] = 105.0
        focus[94][0] = 86.0
        focus[95][0] = 85.0
        focus[96][0] = 100.0
        focus[101][0] = 96.0

        rows = {'588170': focus, '510300': _series(120), '515980': _series(120)}
        dd = run_drawdown_sensitivity(days, hs300, rows)
        self.assertEqual(dd['exclusive']['[5%,10%)']['valid'], 1)
        self.assertEqual(dd['exclusive']['[10%,15%)']['valid'], 1)
        self.assertEqual(dd['exclusive']['>=15%']['valid'], 1)
        self.assertEqual(dd['nested']['>=10%']['valid'], 2)
        self.assertEqual(len(dd['quarters']), 2)
        self.assertFalse(dd['loqo_sign_stable'])

    def test_zero_samples_and_readonly_bundle_integrity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / 'history.sqlite'
            conn = sqlite3.connect(db_path)
            conn.executescript(
                'CREATE TABLE daily(symbol TEXT, day TEXT, close REAL, volume REAL);'
                'CREATE TABLE units(code TEXT, day TEXT, shares REAL);'
                'CREATE TABLE unit_nav(code TEXT, day TEXT, nav REAL);'
            )
            days = [f'2025-04-{8 + i:02d}' for i in range(15)]
            for d in days:
                conn.execute('INSERT INTO daily VALUES(?,?,?,?)', ('sh000300', d, 3500.0, 1e6))
                for sym, code in (('sh588170', '588170'), ('sh512480', '512480'), ('sz159995', '159995'), ('sh510300', '510300'), ('sh515980', '515980')):
                    conn.execute('INSERT INTO daily VALUES(?,?,?,?)', (sym, d, 1.0, 1000.0))
                    conn.execute('INSERT INTO units VALUES(?,?,?)', (code, d, 1000.0))
            conn.commit()
            conn.close()

            before = file_sha256(db_path)
            out_dir = root / 'out'
            info = generate_validation_bundle(out_dir=out_dir, db_path=db_path)
            after = file_sha256(db_path)
            self.assertEqual(before, after)
            self.assertTrue(info['digests_unchanged'])
            self.assertIsNone(info['primary_spread_pct'])
            for fname in ('index.html', 'events.csv', 'pairs.csv', 'README.md'):
                self.assertTrue((out_dir / fname).exists())
            raw_events = (out_dir / 'events.csv').read_bytes()
            self.assertTrue(raw_events.startswith(b'\xef\xbb\xbf'))
            self.assertNotIn(b'\r\r\n', raw_events)


if __name__ == '__main__':
    unittest.main()

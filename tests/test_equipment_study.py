import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from tools.equipment_study import (
    condition_labels,
    evaluate_rule,
    load_study_data,
    max_drawdown,
    render_dashboard_preview,
    render_markdown_report,
    render_samples_csv,
    render_standalone_html,
    run_study,
    volume_status,
)
from tools.outlook_sync import payload as outlook_payload


def _make_series(n, close=100.0, vol=1000.0, shares=1000.0):
    return [[close, vol, shares] for _ in range(n)]


def _days(n):
    return [f'2025-01-{i + 1:02d}' if i < 31 else f'2025-02-{i - 30:02d}' for i in range(n)]


class EquipmentStudyTests(unittest.TestCase):
    def test_shared_dedup_preemption_and_blocker_trace(self):
        days = _days(15)
        focus = _make_series(15)
        focus[2] = [99.0, 1000.0, 1010.0]
        focus[3] = [98.0, 1000.0, 1020.0]
        focus[9] = [105.0, 1000.0, 1020.0]
        rows = {'588170': focus, '510300': _make_series(15), '515980': _make_series(15)}
        labels = condition_labels(days, focus, [100.0] * 15)[0]['consec_2']
        self.assertEqual((labels[2], labels[3]), (False, True))

        sh = evaluate_rule(days, rows, labels, horizon=5, lag=1, dedup='shared')
        ind = evaluate_rule(days, rows, labels, horizon=5, lag=1, dedup='independent')
        self.assertEqual(sh['case']['valid'], 0)
        self.assertEqual(sh['other']['valid'], 1)
        self.assertEqual(sh['case_records'][0]['blocked_by_day'], days[2])
        self.assertEqual(sh['case_records'][0]['blocked_by_group'], '其他组')
        self.assertEqual(ind['case']['valid'], 1)

    def test_three_consecutive_days_trigger_twice(self):
        days = _days(16)
        focus = _make_series(16)
        focus[2] = [99.0, 1000.0, 1010.0]
        focus[3] = [98.0, 1000.0, 1020.0]
        focus[4] = [97.0, 1000.0, 1030.0]
        rows = {'588170': focus, '510300': _make_series(16), '515980': _make_series(16)}
        lmap = condition_labels(days, focus, [100.0] * 16)[0]
        self.assertEqual([i for i, v in enumerate(lmap['consec_2']) if v is True], [3, 4])
        self.assertEqual([i for i, v in enumerate(lmap['consec_3']) if v is True], [4])
        ov = evaluate_rule(days, rows, lmap['consec_2'], horizon=5, lag=1, dedup='overlap')
        ind = evaluate_rule(days, rows, lmap['consec_2'], horizon=5, lag=1, dedup='independent')
        self.assertEqual(ov['case']['valid'], 2)
        self.assertEqual(ind['case']['valid'], 1)
        self.assertEqual(ind['case_records'][1]['blocked_by_day'], days[3])

    def test_window_boundary_exact_exit_reentry(self):
        days = _days(18)
        focus = _make_series(18)
        labels = [None] * 18
        labels[2] = True
        labels[7] = True
        labels[8] = True
        rows = {'588170': focus, '510300': _make_series(18), '515980': _make_series(18)}
        res = evaluate_rule(days, rows, labels, horizon=5, lag=1, dedup='independent')
        self.assertEqual([r['idx'] for r in res['case_records'] if r['included']], [2, 8])
        self.assertEqual(res['case_records'][1]['blocked_by_day'], days[2])

    def test_missing_day_breaks_continuity_and_excludes_window(self):
        days = _days(15)
        focus = _make_series(15)
        focus[2] = [99.0, 1000.0, 1010.0]
        focus[3] = None
        focus[4] = [98.0, 1000.0, 1020.0]
        lmap = condition_labels(days, focus, [100.0] * 15)[0]
        self.assertIsNone(lmap['consec_2'][4])

        focus2 = _make_series(15)
        focus2[2] = [99.0, 1000.0, 1010.0]
        focus2[3] = [98.0, 1000.0, 1020.0]
        focus2[6] = None
        rows = {'588170': focus2, '510300': _make_series(15), '515980': _make_series(15)}
        lbl = condition_labels(days, focus2, [100.0] * 15)[0]['consec_2']
        res = evaluate_rule(days, rows, lbl, horizon=5, lag=1, dedup='independent')
        self.assertEqual(res['case']['valid'], 0)
        self.assertIn('缺价或停牌', res['case_records'][0]['reason'])

    def test_price_jump_over_21_excluded_not_zero(self):
        days = _days(15)
        focus = _make_series(15)
        focus[2] = [99.0, 1000.0, 1010.0]
        focus[3] = [98.0, 1000.0, 1020.0]
        focus[6] = [130.0, 1000.0, 1020.0]
        rows = {'588170': focus, '510300': _make_series(15), '515980': _make_series(15)}
        lbl = condition_labels(days, focus, [100.0] * 15)[0]['consec_2']
        res = evaluate_rule(days, rows, lbl, horizon=5, lag=1, dedup='overlap')
        self.assertEqual(res['case']['triggered'], 1)
        self.assertEqual(res['case']['valid'], 0)
        self.assertIsNone(res['case']['median_ret'])
        self.assertIn('异常跳价(>21%)', res['case_records'][0]['reason'])

    def test_incomplete_tail_window_excluded(self):
        days = _days(10)
        focus = _make_series(10)
        focus[7] = [99.0, 1000.0, 1010.0]
        focus[8] = [98.0, 1000.0, 1020.0]
        rows = {'588170': focus, '510300': _make_series(10), '515980': _make_series(10)}
        lbl = condition_labels(days, focus, [100.0] * 10)[0]['consec_2']
        res = evaluate_rule(days, rows, lbl, horizon=5, lag=1, dedup='overlap')
        self.assertEqual(res['case']['valid'], 0)
        self.assertIn('尾部未走满', res['case_records'][0]['reason'])

    def test_lag2_entry_comparison(self):
        days = _days(15)
        focus = _make_series(15)
        focus[2] = [99.0, 1000.0, 1010.0]
        focus[3] = [98.0, 1000.0, 1020.0]
        focus[4] = [100.0, 1000.0, 1020.0]
        focus[5] = [110.0, 1000.0, 1020.0]
        focus[9] = [110.0, 1000.0, 1020.0]
        focus[10] = [121.0, 1000.0, 1020.0]
        rows = {'588170': focus, '510300': _make_series(15), '515980': _make_series(15)}
        lbl = condition_labels(days, focus, [100.0] * 15)[0]['consec_2']
        r1 = evaluate_rule(days, rows, lbl, horizon=5, lag=1, dedup='independent')
        r2 = evaluate_rule(days, rows, lbl, horizon=5, lag=2, dedup='independent')
        self.assertEqual(r1['case_records'][0]['start'], days[4])
        self.assertEqual(r2['case_records'][0]['start'], days[5])
        self.assertEqual(r2['case_records'][0]['end'], days[10])
        self.assertEqual(r1['case']['median_ret'], 10.0)
        self.assertEqual(r2['case']['median_ret'], 10.0)

    def test_lock_before_future_and_rebound_no_backfill(self):
        days = _days(18)
        focus = _make_series(18)
        labels = [None] * 18
        labels[2] = True
        labels[5] = True
        focus[4] = None
        rows = {'588170': focus, '510300': _make_series(18), '515980': _make_series(18)}
        orig = evaluate_rule(days, rows, labels, horizon=5, lag=1, dedup='independent', lock_before_future=False)
        locked = evaluate_rule(days, rows, labels, horizon=5, lag=1, dedup='independent', lock_before_future=True)
        self.assertEqual(orig['case']['valid'], 1)
        self.assertTrue(orig['case_records'][1]['included'])
        self.assertEqual(locked['case']['valid'], 0)
        self.assertEqual(locked['case_records'][1]['blocked_by_day'], days[2])

        focus_r = _make_series(12)
        focus_r[2] = [99.0, 1000.0, 1010.0]
        focus_r[3] = [98.0, 1000.0, 1020.0]
        focus_r[4] = [99.5, 1000.0, 1020.0]
        lmap = condition_labels(days[:12], focus_r, [100.0] * 12)[0]
        self.assertIsNone(lmap['first_rebound_after_consec2'][3])
        self.assertTrue(lmap['first_rebound_after_consec2'][4])

    def test_max_drawdown_median_and_worst(self):
        series = [[100], [110], [99], [105]]
        self.assertAlmostEqual(max_drawdown(series, 0, 3), -10.0, places=6)

    def test_missing_benchmark_keeps_focus_record(self):
        days = _days(15)
        focus = _make_series(15)
        focus[2] = [99.0, 1000.0, 1010.0]
        focus[3] = [98.0, 1000.0, 1020.0]
        focus[9] = [108.0, 1000.0, 1020.0]
        b300 = _make_series(15)
        b300[6] = None
        bai = _make_series(15)
        bai[9] = [102.0, 1000.0, 1000.0]
        hs300 = [100.0] * 15
        hs300[7] = None
        rows = {'588170': focus, '510300': b300, '515980': bai}
        lbl = condition_labels(days, focus, hs300)[0]['consec_2']
        res = evaluate_rule(days, rows, lbl, horizon=5, lag=1, dedup='independent', hs300=hs300)
        self.assertEqual(res['case']['valid'], 1)
        self.assertEqual(res['case']['excess_hs300_n'], 0)
        self.assertEqual(res['case']['excess_510300_n'], 0)
        self.assertEqual(res['case']['excess_515980_n'], 1)
        self.assertAlmostEqual(res['case']['excess_515980'], 6.0, places=2)

    def test_zero_samples_safe(self):
        days = _days(12)
        focus = _make_series(12)
        rows = {'588170': focus, '510300': _make_series(12), '515980': _make_series(12)}
        study = run_study(days, [100.0] * 12, rows)
        s = study['sampling']['independent']['5']['case']
        self.assertEqual(s['triggered'], 0)
        self.assertEqual(s['valid'], 0)
        self.assertIsNone(s['median_ret'])
        self.assertTrue(s['small_sample'])

    def test_volume_median_classifications(self):
        base = [[100, v, 100] for v in (10, 20, 30, 40, 50)]
        self.assertEqual(volume_status(base, 3)[0], '历史不足')
        self.assertEqual(volume_status(base + [[100, 31, 100]], 5)[0], '放量')
        self.assertEqual(volume_status(base + [[100, 29, 100]], 5)[0], '缩量')
        self.assertEqual(volume_status(base + [[100, 30, 100]], 5)[0], '量平')
        self.assertEqual(volume_status(base + [[100, None, 100]], 5)[0], '当日量缺失')
        missing_prior = [[100, None, 100]] + base[1:] + [[100, 40, 100]]
        self.assertEqual(volume_status(missing_prior, 5)[0], '前5日量缺失')

    def test_readonly_sqlite_and_artifacts_and_payload_parity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / 'history.sqlite'
            conn = sqlite3.connect(db_path)
            conn.executescript(
                'CREATE TABLE daily(symbol TEXT, day TEXT, close REAL, volume REAL);'
                'CREATE TABLE units(code TEXT, day TEXT, shares REAL);'
            )
            days = _days(15)
            for i, d in enumerate(days):
                conn.execute('INSERT INTO daily VALUES(?,?,?,?)', ('sh000300', d, 3500.0 + i, 1e6))
                price = 100.0 - (1 if i == 2 else 2 if i == 3 else 0)
                shares = 1000.0 + (10 if i == 2 else 20 if i >= 3 else 0)
                conn.execute('INSERT INTO daily VALUES(?,?,?,?)', ('sh588170', d, price, 1000.0))
                conn.execute('INSERT INTO units VALUES(?,?,?)', ('588170', d, shares))
                conn.execute('INSERT INTO daily VALUES(?,?,?,?)', ('sh510300', d, 4.0, 1000.0))
                conn.execute('INSERT INTO daily VALUES(?,?,?,?)', ('sh515980', d, 1.0, 1000.0))
            conn.commit()
            conn.close()

            ldays, hs300, rows = load_study_data(db_path=db_path)
            self.assertEqual(len(ldays), 15)
            study = run_study(ldays, hs300, rows)
            html_out = render_standalone_html(study)
            csv_out = render_samples_csv(study)
            md_out = render_markdown_report(study)
            self.assertIn('588170', html_out)
            self.assertIn('触发日', csv_out)
            self.assertIn('共同去重', md_out)

            app_tpl = root / 'app.html'
            app_tpl.write_text('<!doctype html><script>const B=@BUNDLE;</script>', encoding='utf8')
            old_bundle = {
                'days': ldays,
                'series': {'沪深300': {'flow_1': [1.0]}},
                'outlook': {
                    'version': 1,
                    'day': ldays[-1],
                    'start': ldays[0],
                    'focus': {'code': '588170'},
                    'policy': None,
                    'broad': {
                        'groups': [[1, 1, 0.5], [1, 0, -0.5], [0, 0, None], [0, 0, None]],
                        'baseline': [2, 1, 0.0],
                    },
                },
                'analysis': {'equipment': {'groups': [], 'events': [], 'volume': [], 'excluded': 0}},
                'pages': {'daily': 'ok'},
            }
            old_html = root / 'guanchao-app.html'
            old_html.write_text(
                '<!doctype html><script>const B=' + json.dumps(old_bundle) + ';</script>',
                encoding='utf8',
            )
            out_preview = root / 'preview.html'
            info = render_dashboard_preview(app_tpl, old_html, out_preview, db_path=db_path)
            self.assertTrue(info['payload_match'])
            self.assertEqual(
                outlook_payload(old_html.read_text('utf8')),
                outlook_payload(out_preview.read_text('utf8')),
            )
            del old_bundle['analysis']
            original = '<script>const B=' + json.dumps(old_bundle) + ';</script>'
            old_html.write_text(original, encoding='utf8')
            render_dashboard_preview(app_tpl, old_html, out_preview, db_path=db_path)
            preview = out_preview.read_text('utf8')
            rebuilt = json.JSONDecoder().raw_decode(preview.split('const B=', 1)[1])[0]
            self.assertEqual(set(rebuilt['analysis']), {'equipment', 'holders', 'policy'})
            self.assertIn('study', rebuilt['analysis']['equipment'])
            self.assertEqual(outlook_payload(original), outlook_payload(preview))


if __name__ == '__main__':
    unittest.main()

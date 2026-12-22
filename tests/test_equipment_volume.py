"""Synthetic unit tests for Round 5 (tools.equipment_volume & tools.audit_equipment_volume).

Never touches production DB or launches full verification recursively.
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from tools.audit_equipment_volume import run_audit
from tools.equipment_volume import (
    _round4_jump_diffs,
    render_readme,
    SMALL_SAMPLE_NOTE,
    detect_fund_events,
    generate_volume_artifacts,
    run_volume_study,
)


def _weekdays(start: str, n: int) -> list[str]:
    d = dt.date.fromisoformat(start)
    out = []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(days=1)
    return out


def _make_interval(start: str, n: int, include_588: bool = True, price: float = 1.0, vol: float = 1000.0, shares: float = 100.0):
    days = _weekdays(start, n)
    iv = {
        'start_day': days[0],
        'end_day': days[-1],
        'days': days,
        'hs300': [3500.0] * n,
        'close': {'512480': [price] * n, '159995': [price] * n},
        'volume': {'512480': [vol] * n, '159995': [vol] * n},
    }
    if include_588:
        iv['close']['588170'] = [price] * n
        iv['volume']['588170'] = [vol] * n
        iv['shares_588170'] = [shares] * n
    return iv


def _write_synth_db(db_path: Path, early_iv: dict, common_iv: dict) -> None:
    con = sqlite3.connect(db_path)
    con.execute('CREATE TABLE daily (symbol TEXT, day TEXT, close REAL, volume REAL)')
    con.execute('CREATE TABLE units (code TEXT, day TEXT, shares REAL)')
    for iv, has_588 in ((early_iv, False), (common_iv, True)):
        for i, d in enumerate(iv['days']):
            con.execute('INSERT INTO daily VALUES (?,?,?,?)', ('sh000300', d, iv['hs300'][i], 1000.0))
            for code, sym in (('512480', 'sh512480'), ('159995', 'sz159995')):
                if iv['close'][code][i] is not None or iv['volume'][code][i] is not None:
                    con.execute('INSERT INTO daily VALUES (?,?,?,?)', (sym, d, iv['close'][code][i], iv['volume'][code][i]))
            if has_588:
                if iv['close']['588170'][i] is not None or iv['volume']['588170'][i] is not None:
                    con.execute('INSERT INTO daily VALUES (?,?,?,?)', ('sh588170', d, iv['close']['588170'][i], iv['volume']['588170'][i]))
                if iv['shares_588170'][i] is not None:
                    con.execute('INSERT INTO units VALUES (?,?,?)', ('588170', d, iv['shares_588170'][i]))
    con.commit()
    con.close()


class TestEquipmentVolume(unittest.TestCase):
    def test_frozen_jump_is_selected_once_with_specific_cause_and_no_return(self):
        event = dict(day='2026-07-02', selected=True, outcome_status='缺数或异常',
                     outcome_reason='设备T至T+7窗口相邻涨跌超21%',
                     focus_5d_ret=None, rel_industry_5d=None)
        self.assertEqual(_round4_jump_diffs([event]), [])
        for rows in ([], [event, event]):
            self.assertEqual(_round4_jump_diffs(rows)[0]['field'], 'jump_event_count')
        for key, bad in [('selected', False), ('outcome_status', '有效'),
                         ('outcome_reason', '设备缺价'), ('outcome_reason', ''),
                         ('focus_5d_ret', 0), ('rel_industry_5d', -1)]:
            with self.subTest(key=key, bad=bad):
                diff = _round4_jump_diffs([{**event, key: bad}])
                self.assertEqual(diff[0]['field'], key)
        del event['focus_5d_ret']
        self.assertEqual(_round4_jump_diffs([event])[0]['actual'], '字段缺失')

    def test_frozen_csv_requires_correct_exclusion_even_if_memory_is_valid(self):
        row = dict(day='2026-07-02', selected='1', dedup_status='入选', outcome_status='缺数或异常',
                   outcome_reason='设备T至T+7窗口相邻涨跌超21%',
                   focus_5d_ret_pct='', rel_industry_5d_pct='')
        self.assertEqual(_round4_jump_diffs([row], from_csv=True), [])
        for key, bad in [('dedup_status', '被占用'), ('selected', '0'),
                         ('outcome_reason', '设备缺价'), ('focus_5d_ret_pct', '0'),
                         ('rel_industry_5d_pct', '1.20')]:
            with self.subTest(key=key):
                diff = _round4_jump_diffs([{**row, key: bad}], from_csv=True)
                self.assertEqual(diff[0]['field'], 'r4_csv.' + key)

    def test_exact_10_and_21_boundaries_cross_year_t7_and_no_backfill(self):
        # Peak=1.4 -> exact 10%=1.26, exact -21%=1.106
        iv = _make_interval('2025-12-01', 45, price=1.4)
        c = iv['close']['588170']
        c[20] = 1.2601  # <10% -> not triggered
        c[21] = 1.26    # exact 10% (2025-12-30), locks 22..27 across New Year; T+7=28
        c[22] = 1.30
        c[23] = 1.20    # occupied across New Year
        c[26] = 1.30
        c[27] = 1.18    # T+6 still locked
        c[28] = 1.15    # T+7 eligible

        evs = {e['idx']: e for e in detect_fund_events(iv, '588170', 'common', True, True)}
        self.assertNotIn(20, evs)
        self.assertTrue(evs[21]['selected'])
        self.assertFalse(evs[23]['selected'])
        self.assertEqual(evs[23]['blocked_by_day'], iv['days'][21])
        self.assertFalse(evs[27]['selected'])
        self.assertTrue(evs[28]['selected'])

        # Exact 21% allowed vs >21% excluded
        iv2 = _make_interval('2026-01-05', 35, price=1.4)
        iv2['close']['588170'][20] = 1.106  # exact -21%
        iv2['close']['588170'][29] = 1.4
        iv2['close']['588170'][30] = 1.105  # -21.07% -> excluded
        evs2 = {e['idx']: e for e in detect_fund_events(iv2, '588170', 'common', True, True)}
        self.assertIn(20, evs2)
        self.assertNotIn(30, evs2)

        # Lock-before-future: tail-incomplete still locks T+1..T+6, no backfill
        iv3 = _make_interval('2026-01-05', 27, price=1.0)
        iv3['close']['588170'][20] = 0.88
        iv3['close']['588170'][21] = 0.87
        evs3 = {e['idx']: e for e in detect_fund_events(iv3, '588170', 'common', True, True)}
        self.assertTrue(evs3[20]['selected'])
        self.assertEqual(evs3[20]['outcome_status'], '尾部未完成')
        self.assertFalse(evs3[21]['selected'])

    def test_volume_flat_missing_price_flat_recover_exact_vs_1tick_shares_and_industry_missing(self):
        iv = _make_interval('2025-05-01', 80, price=1.0, vol=1000.0, shares=100.0)
        c = iv['close']['588170']
        v = iv['volume']['588170']
        s = iv['shares_588170']

        # Event 1 (idx=20): exact recovery (c[21]==c[19]==1.0), vol expand, shares missing, 512480 missing at T+7
        c[20] = 0.88
        c[21] = 1.000   # exact recover c[19]=1.000
        v[21] = 1500.0
        s[20] = None
        c[22] = 0.95
        c[27] = 1.045   # +10%
        iv['close']['512480'][27] = None  # missing 1 industry ETF

        # Event 2 (idx=30): 1 tick short of recovery (c[31]=0.999 < c[29]=1.000), vol expand
        c[30] = 0.88
        c[31] = 0.999   # 1 tick short -> 未完全收复
        v[31] = 1600.0
        c[32] = 0.95
        c[37] = 0.96

        # Event 3 (idx=40): price flat (c[41]==c[40]), vol flat (v[41]==median 1000) -> excluded from up/down!
        c[40] = 0.88
        c[41] = 0.88
        v[41] = 1000.0

        # Event 4 (idx=50): missing volume in T-4..T -> vol_status='缺失'
        c[50] = 0.88
        v[48] = None
        c[51] = 0.92

        evs = {e['idx']: e for e in detect_fund_events(iv, '588170', 'common', True, True)}
        self.assertEqual(evs[20]['recover_status'], '完全收复')
        self.assertEqual(evs[20]['comp_sub2_group'], '正组')
        self.assertEqual(evs[20]['share_status'], '缺失')
        self.assertAlmostEqual(evs[20]['target_5d_ret'], 10.0, places=6)
        self.assertIsNone(evs[20]['industry_5d_ret'])
        self.assertIsNone(evs[20]['rel_industry_5d'])

        self.assertEqual(evs[30]['recover_status'], '未完全收复')
        self.assertEqual(evs[30]['comp_sub2_group'], '对照组')

        self.assertEqual(evs[40]['t1_dir'], '平盘')
        self.assertTrue(evs[40]['vol_flat'])
        self.assertEqual(evs[40]['vol_status'], '未放量')
        self.assertEqual(evs[40]['comp_main_group'], '')
        self.assertEqual(evs[40]['comp_sub1_group'], '')
        self.assertEqual(evs[40]['comp_ctrl_group'], '')

        self.assertEqual(evs[50]['vol_status'], '缺失')

    def test_cross_interval_truncation_same_day_overlap_zero_samples_2x2_missing_cell_and_diff_before_round(self):
        # Zero samples + strict JSON
        empty_data = {
            'db_sha256': 'test',
            'early': _make_interval('2024-01-02', 25, include_588=False),
            'common': _make_interval('2025-04-08', 25, include_588=True),
        }
        r0 = run_volume_study(empty_data)
        self.assertEqual(r0['pool_588170']['raw_triggers'], 0)
        self.assertIsNone(r0['comparisons']['vol_up_vs_novol_up']['rel_industry_spread'])
        self.assertEqual(r0['comparisons']['vol_up_vs_novol_up']['insufficient_note'], SMALL_SAMPLE_NOTE)
        self.assertIsNone(r0['vol_share_2x2']['did_spread'])
        json.dumps(r0, allow_nan=False)

        # Cross-interval truncation: early ends 2025-04-07, common starts 2025-04-08
        # Put a trigger at early's end (tail incomplete) and early days of common (<19) -> MUST NOT borrow across boundary!
        early = _make_interval('2025-02-03', 35, include_588=False, price=1.0, vol=1000.0)
        # Same-day overlap for 512480 & 159995 at idx=20 in early
        early['close']['512480'][20] = 0.88
        early['close']['512480'][21] = 0.91
        early['volume']['512480'][21] = 1500.0
        early['close']['159995'][20] = 0.88
        early['close']['159995'][21] = 0.91
        early['volume']['159995'][21] = 1500.0
        # Trigger near end of early (idx=32, T+7=39>=35 -> tail incomplete even though common follows!)
        early['close']['512480'][32] = 0.85

        common = _make_interval('2025-04-08', 50, include_588=True, price=1.0, vol=1000.0, shares=100.0)
        # Drop on day 5 of common (idx=5 < 19): MUST NOT borrow early lookback!
        common['close']['588170'][5] = 0.89
        common['close']['512480'][5] = 0.89

        # Two valid events in common:
        # idx=20: 扩份 & 放量 (rel = +3.33333333 - 0.445 = +2.88833333)
        common['close']['588170'][20] = 0.88
        common['shares_588170'][20] = 120.0
        common['close']['588170'][21] = 0.91
        common['volume']['588170'][21] = 1500.0
        common['close']['588170'][22] = 0.90
        common['close']['588170'][27] = 0.93
        common['close']['512480'][27] = 1.0044
        common['close']['159995'][27] = 1.0045
        # idx=30: 未扩份 & 未放量 (only 2 of 4 cells populated -> did_spread MUST be None!)
        common['close']['588170'][30] = 0.88
        common['shares_588170'][30] = 90.0
        common['close']['588170'][31] = 0.91
        common['volume']['588170'][31] = 800.0
        common['close']['588170'][32] = 0.90
        common['close']['588170'][36] = 0.90
        common['close']['588170'][37] = 0.90

        res = run_volume_study({'db_sha256': 'x', 'early': early, 'common': common})
        # Common idx=5 not triggered (no lookback borrow)
        self.assertNotIn(common['days'][5], [e['day'] for e in res['events_588170']])
        # Early idx=32 tail incomplete (no outcome borrow)
        e512_32 = next(e for e in res['all_events'] if e['fund'] == '512480' and e['interval'] == 'early' and e['idx'] == 32)
        self.assertEqual(e512_32['outcome_status'], '尾部未完成')
        # Same-day overlap recorded in intersection=1, union=1
        ov_e = res['industry_history']['date_overlap']['early']['main_comp_hs300_valid']
        self.assertEqual(ov_e['intersection_count'], 1)
        self.assertEqual(ov_e['union_count'], 1)
        # Missing cells in 2x2 -> did_spread is None
        self.assertFalse(res['vol_share_2x2']['all_four_non_empty'])
        self.assertIsNone(res['vol_share_2x2']['did_spread'])
        # Diff before rounding precision check
        exp_rel = 100.0 * (0.93 / 0.90 - 1.0) - (0.44 + 0.45) / 2.0
        self.assertAlmostEqual(res['comparisons']['vol_up_vs_novol_up']['rel_industry_spread_raw'], exp_rel, places=8)

    def test_anti_leakage_mutating_t2_plus_never_alters_labels_or_lock(self):
        iv1 = _make_interval('2025-05-01', 45, include_588=True, price=1.0, vol=1000.0, shares=100.0)
        iv1['close']['588170'][20] = 0.88
        iv1['shares_588170'][20] = 120.0
        iv1['close']['588170'][21] = 0.92
        iv1['volume']['588170'][21] = 1500.0
        iv1['close']['588170'][23] = 0.85  # occupied by 20

        iv2 = {
            'start_day': iv1['start_day'],
            'end_day': iv1['end_day'],
            'days': list(iv1['days']),
            'hs300': list(iv1['hs300']),
            'close': {k: list(v) for k, v in iv1['close'].items()},
            'volume': {k: list(v) for k, v in iv1['volume'].items()},
            'shares_588170': list(iv1['shares_588170']),
        }
        for k in range(22, 45):
            iv2['close']['588170'][k] = 0.50 if k == 24 else 1.25
            iv2['volume']['588170'][k] = 999999.0
            iv2['shares_588170'][k] = 1.0

        e1 = next(e for e in detect_fund_events(iv1, '588170', 'common', True, True) if e['idx'] == 20)
        e2 = next(e for e in detect_fund_events(iv2, '588170', 'common', True, True) if e['idx'] == 20)
        for fld in (
            'selected', 'dedup_status', 'blocked_by_day',
            'vol_status', 'vol_flat', 't1_dir', 'recover_status', 'share_status', 'share_flat',
            'comp_main_group', 'comp_sub1_group', 'comp_sub2_group', 'comp_ctrl_group', 'joint_2x2_cell',
        ):
            self.assertEqual(e1[fld], e2[fld], f'Field {fld} leaked T+2+ data!')

    def test_independent_audit_passes_clean_and_rejects_csv_and_joint_tampering(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db_path = root / 'history.sqlite'
            out_dir = root / 'out'
            early = _make_interval('2024-06-03', 40, include_588=False, price=1.0, vol=1000.0)
            early['close']['512480'][20] = 0.88
            early['close']['512480'][21] = 0.91
            early['volume']['512480'][21] = 1500.0
            early['close']['512480'][27] = 0.98

            common = _make_interval('2025-04-08', 45, include_588=True, price=1.0, vol=1000.0, shares=100.0)
            common['close']['588170'][20] = 0.88
            common['shares_588170'][20] = 120.0
            common['close']['588170'][21] = 0.91
            common['volume']['588170'][21] = 1500.0
            common['close']['588170'][22] = 0.90
            common['close']['588170'][27] = 0.99
            common['close']['588170'][30] = 0.88
            common['shares_588170'][30] = 90.0
            common['close']['588170'][31] = 0.91
            common['volume']['588170'][31] = 800.0
            common['close']['588170'][32] = 0.90
            common['close']['588170'][37] = 0.86

            _write_synth_db(db_path, early, common)
            result = generate_volume_artifacts(db_path=db_path, out_dir=out_dir, skip_baseline=True)
            self.assertFalse(result['baseline']['ok'])
            self.assertNotIn('主比较首屏摘要', (out_dir / 'README.md').read_text('utf8'))
            failed = dict(result, baseline=dict(ok=False, status='差异', diffs=[
                dict(day='2026-07-02', field='outcome_reason', actual='缺价', expected='跳价')]))
            self.assertIn('outcome_reason', render_readme(failed))
            self.assertNotIn('主比较首屏摘要', render_readme(failed))

            clean = run_audit(db_path, out_dir)
            self.assertTrue(clean['ok'], f'Clean audit failed: {clean["diffs"]}')
            self.assertEqual(clean['diff_count'], 0)

            csv_path = out_dir / 'events.csv'
            sum_path = out_dir / 'summary.json'
            orig_csv = csv_path.read_bytes()
            orig_sum = sum_path.read_bytes()

            def _tamper_csv(mutator, desc: str):
                rows = list(csv.DictReader(orig_csv.decode('utf-8-sig').splitlines()))
                fields = list(rows[0].keys())
                mutator(rows)
                lines = [','.join(fields)] + [','.join(r[f] for f in fields) for r in rows]
                csv_path.write_bytes(('\ufeff' + '\n'.join(lines) + '\n').encode('utf-8'))
                bad = run_audit(db_path, out_dir)
                self.assertFalse(bad['ok'], f'Auditor failed to reject tampered {desc}')
                csv_path.write_bytes(orig_csv)

            # 1) Tamper date
            _tamper_csv(lambda rs: rs[0].__setitem__('day', '2025-05-01'), 'date')
            # 2) Tamper volume/price label
            _tamper_csv(lambda rs: rs[0].__setitem__('vol_status', '未放量'), 'vol_status')
            # 3) Tamper return
            _tamper_csv(lambda rs: rs[0].__setitem__('target_5d_ret_pct', '88.88000000'), 'return')

            # 4) Tamper 2x2 joint table in summary.json
            sdata = json.loads(orig_sum.decode('utf-8'))
            sdata['vol_share_2x2']['cells']['扩份_放量']['count'] = 999
            sum_path.write_text(json.dumps(sdata, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
            bad_j = run_audit(db_path, out_dir)
            self.assertFalse(bad_j['ok'], 'Auditor failed to reject tampered 2x2 joint table')
            sum_path.write_bytes(orig_sum)


if __name__ == '__main__':
    unittest.main()

"""Synthetic unit tests for Round 4 (tools.equipment_turn & tools.audit_equipment_turn)."""
from __future__ import annotations

import csv
import datetime as dt
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from tools.audit_equipment_turn import run_audit
from tools.equipment_turn import (
    SMALL_SAMPLE_NOTE,
    detect_triggers_and_dedup,
    generate_turn_artifacts,
    run_turn_study,
)


def _weekdays(start: str, n: int) -> list[str]:
    d = dt.date.fromisoformat(start)
    out = []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(days=1)
    return out


def _flat_turn_data(start: str, n: int, price: float = 1.0, vol: float = 1000.0, shares: float = 100.0):
    return {
        'days': _weekdays(start, n),
        'hs300': [3500.0] * n,
        'close_588170': [price] * n,
        'vol_588170': [vol] * n,
        'shares_588170': [shares] * n,
        'close_512480': [price] * n,
        'close_159995': [price] * n,
    }


def _write_synth_db(db_path: Path, data: dict) -> None:
    con = sqlite3.connect(db_path)
    con.execute('CREATE TABLE daily (symbol TEXT, day TEXT, close REAL, volume REAL)')
    con.execute('CREATE TABLE units (code TEXT, day TEXT, shares REAL)')
    con.execute('CREATE TABLE unit_nav (code TEXT, day TEXT, nav REAL)')
    for i, d in enumerate(data['days']):
        con.execute('INSERT INTO daily VALUES (?,?,?,?)', ('sh000300', d, data['hs300'][i], 1000.0))
        if data['close_588170'][i] is not None or data['vol_588170'][i] is not None:
            con.execute('INSERT INTO daily VALUES (?,?,?,?)', ('sh588170', d, data['close_588170'][i], data['vol_588170'][i]))
        if data['close_512480'][i] is not None:
            con.execute('INSERT INTO daily VALUES (?,?,?,?)', ('sh512480', d, data['close_512480'][i], 1000.0))
        if data['close_159995'][i] is not None:
            con.execute('INSERT INTO daily VALUES (?,?,?,?)', ('sz159995', d, data['close_159995'][i], 1000.0))
        if data['shares_588170'][i] is not None:
            con.execute('INSERT INTO units VALUES (?,?,?)', ('588170', d, data['shares_588170'][i]))
    con.commit()
    con.close()


class TestEquipmentTurn(unittest.TestCase):
    def test_exact_10_and_21_boundaries_and_cross_year_t7_and_lock_before_future(self):
        # Peak=1.4 -> exact 10% = 1.26, exact -21% from 1.4 = 1.106
        data = _flat_turn_data('2025-12-01', 45, price=1.4)
        c = data['close_588170']
        c[20] = 1.2601  # D < 10% -> not triggered
        c[21] = 1.26    # exact 10% (2025-12-30), locks 22..27 across New Year; T+7 = 28!
        c[23] = 1.20    # inside lock across New Year -> occupied
        c[27] = 1.18    # T+6 -> STILL locked!
        c[28] = 1.15    # T+7 (2026-01-08) -> eligible again!
        # Keep non-trigger preceding days clean above 10% drawdown where needed
        c[22] = 1.30
        c[26] = 1.30

        evs = detect_triggers_and_dedup(data)
        by_idx = {e['idx']: e for e in evs}
        self.assertNotIn(20, by_idx)
        self.assertTrue(by_idx[21]['selected'])
        self.assertFalse(by_idx[23]['selected'])
        self.assertEqual(by_idx[23]['blocked_by_day'], data['days'][21])
        self.assertFalse(by_idx[27]['selected'])  # T+6 still locked
        self.assertTrue(by_idx[28]['selected'])   # T+7 eligible across New Year

        # Exact 21% allowed vs >21% rejected
        d2 = _flat_turn_data('2026-01-05', 35, price=1.4)
        d2['close_588170'][20] = 1.106  # exact -21.0% -> allowed
        d2['close_588170'][29] = 1.4
        d2['close_588170'][30] = 1.105  # -21.07% -> rejected
        ev2 = {e['idx']: e for e in detect_triggers_and_dedup(d2)}
        self.assertIn(20, ev2)
        self.assertNotIn(30, ev2)

        # Lock-before-future: tail-incomplete T still locks T+1..T+6, never backfills
        d3 = _flat_turn_data('2026-01-05', 27, price=1.0)
        d3['close_588170'][20] = 0.88  # end_idx=27 >= 27 -> 尾部未完成, STILL locks 21..26!
        d3['close_588170'][21] = 0.87
        ev3 = {e['idx']: e for e in detect_triggers_and_dedup(d3)}
        self.assertTrue(ev3[20]['selected'])
        self.assertEqual(ev3[20]['outcome_status'], '尾部未完成')
        self.assertFalse(ev3[21]['selected'])

    def test_volume_flat_missing_shares_missing_industry_and_rel_turn_focus_down(self):
        data = _flat_turn_data('2026-01-05', 55, price=1.0, vol=1000.0, shares=100.0)
        c588 = data['close_588170']
        c512 = data['close_512480']
        c159 = data['close_159995']
        v588 = data['vol_588170']
        s588 = data['shares_588170']

        # Event 1 at i=20:
        # - shares missing at T -> share_expand='起点缺失', price event STILL kept!
        # - vol[T+1] == median(vol[16..20]) == 1000.0 -> vol_expand='对照组' & vol_flat=True
        # - T: 588 drops -12% (1.0->0.88), ind flat 0% -> R(T)=-12% <= 0 (start ok)
        # - T+1: 588 drops -1% (0.88->0.8712), ind drops -4% (1.0->0.96) -> R(T+1)=+3% > 0 -> 正组 AND pos_t1_focus_down=True!
        # - Outcome T+2..T+7: 512480 missing at T+7 -> focus_valid kept, industry_5d_ret=None!
        c588[20] = 0.88
        s588[20] = None
        c588[21] = 0.8712
        c512[21] = 0.96
        c159[21] = 0.96
        v588[21] = 1000.0  # exact flat vs median 1000.0
        c588[22] = 0.90
        c588[27] = 0.99  # focus +10%
        c512[27] = None  # missing 1 industry ETF at end

        # Event 2 at i=32: missing volume in T-4..T -> vol_expand='起点缺失'
        c588[32] = 0.88
        v588[30] = None
        c588[33] = 0.92
        c588[34] = 0.92
        c588[39] = 0.95

        res = run_turn_study(data)
        by_idx = {e['idx']: e for e in res['events']}
        e20 = by_idx[20]
        self.assertTrue(e20['selected'])
        self.assertEqual(e20['share_exp_label'], '起点缺失')
        self.assertEqual(e20['vol_exp_label'], '对照组')
        self.assertTrue(e20['vol_flat'])
        self.assertEqual(e20['rel_turn_label'], '正组')
        self.assertTrue(e20['rel_turn_pos_t1_down'])
        self.assertEqual(e20['outcome_status'], '有效')
        self.assertAlmostEqual(e20['focus_5d_ret'], 10.0, places=6)
        self.assertIsNone(e20['industry_5d_ret'])
        self.assertIsNone(e20['rel_industry_5d'])

        e32 = by_idx[32]
        self.assertEqual(e32['vol_exp_label'], '起点缺失')
        self.assertEqual(res['comparisons']['rel_turn']['pos_t1_focus_down_count'], 1)
        self.assertEqual(res['comparisons']['vol_expand']['vol_flat_count'], 1)

    def test_zero_samples_median_precision_and_common_date_comparability(self):
        # Zero samples
        d0 = _flat_turn_data('2026-01-05', 30, price=1.0)
        r0 = run_turn_study(d0)
        self.assertEqual(r0['pool']['raw_triggers'], 0)
        self.assertIsNone(r0['comparisons']['rel_turn']['rel_industry_spread'])
        self.assertTrue(r0['comparisons']['rel_turn']['insufficient'])
        self.assertEqual(r0['comparisons']['rel_turn']['insufficient_note'], SMALL_SAMPLE_NOTE)
        # Ensure strict JSON without NaN
        json.dumps(r0, allow_nan=False)

        # Common-date comparability + diff-before-round precision
        data = _flat_turn_data('2026-01-05', 55, price=1.0, vol=1000.0, shares=100.0)
        # Event A (i=20): rel_turn='正组', share_expand='正组', valid industry outcome
        data['close_588170'][20] = 0.89
        data['shares_588170'][20] = 110.0
        data['close_588170'][21] = 0.91  # R(T+1)>0
        data['close_588170'][22] = 0.90
        data['close_588170'][27] = 0.93  # focus +3.33333333%
        data['close_512480'][27] = 1.0044
        data['close_159995'][27] = 1.0045

        # Event B (i=30): rel_turn='对照组', share_expand='对照组', valid industry outcome
        data['close_588170'][30] = 0.89
        data['shares_588170'][30] = 100.0  # shrink vs 110
        data['close_588170'][31] = 0.88    # R(T+1)<0
        data['close_588170'][32] = 0.90
        data['close_588170'][36] = 0.90
        data['close_588170'][37] = 0.90    # focus 0%

        res = run_turn_study(data)
        cb = res['comparability_vs_share']['rel_turn']
        self.assertEqual(cb['common_count'], 2)
        exp_a_rel = 100.0 * (0.93 / 0.90 - 1.0) - (0.44 + 0.45) / 2.0
        self.assertAlmostEqual(cb['indicator_on_common']['rel_spread_raw'], exp_a_rel - 0.0, places=8)

    def test_anti_leakage_mutating_t2_and_later_never_changes_labels_or_dedup(self):
        data1 = _flat_turn_data('2026-01-05', 40, price=1.0, vol=1000.0, shares=100.0)
        data1['close_588170'][20] = 0.88
        data1['close_588170'][21] = 0.91
        data1['vol_588170'][21] = 1500.0
        data1['shares_588170'][20] = 120.0
        data1['close_588170'][23] = 0.86  # occupied by 20

        # Mutate T+2 (idx=22) and later aggressively (prices, volumes, shares)
        data2 = {k: list(v) for k, v in data1.items()}
        for k in range(22, 40):
            data2['close_588170'][k] = 0.50 if k == 24 else 1.25
            data2['close_512480'][k] = 0.80
            data2['close_159995'][k] = 1.30
            data2['vol_588170'][k] = 999999.0
            data2['shares_588170'][k] = 1.0

        ev1 = next(e for e in detect_triggers_and_dedup(data1) if e['idx'] == 20)
        ev2 = next(e for e in detect_triggers_and_dedup(data2) if e['idx'] == 20)
        for field in (
            'selected', 'dedup_status', 'blocked_by_day',
            'dd_depth', 'r_t', 'i_t', 'r_t1', 'i_t1', 'vol_med5', 'vol_t1',
            'rel_turn_label', 'ind_stab_label', 'vol_exp_label', 'share_exp_label',
        ):
            self.assertEqual(ev1[field], ev2[field], f'Field {field} leaked T+2+ data!')

    def test_independent_audit_passes_clean_and_rejects_tampering(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db_path = root / 'history.sqlite'
            out_dir = root / 'out'
            data = _flat_turn_data('2025-04-08', 45, price=1.0, vol=1000.0, shares=100.0)
            data['close_588170'][20] = 0.88
            data['shares_588170'][20] = 120.0
            data['close_588170'][21] = 0.91
            data['vol_588170'][21] = 1500.0
            data['close_588170'][22] = 0.90
            data['close_588170'][27] = 0.99
            data['close_588170'][30] = 0.88
            data['shares_588170'][30] = 90.0
            data['close_588170'][31] = 0.87
            data['close_588170'][32] = 0.90
            data['close_588170'][37] = 0.85
            _write_synth_db(db_path, data)

            generate_turn_artifacts(db_path=db_path, out_dir=out_dir, skip_baseline=True)
            rep = run_audit(db_path, out_dir)
            self.assertTrue(rep['ok'], f'Clean audit failed: {rep["diffs"]}')
            self.assertEqual(rep['diff_count'], 0)

            csv_path = out_dir / 'events.csv'
            orig_bytes = csv_path.read_bytes()

            def _tamper_and_check(mutator, desc: str):
                rows = list(csv.DictReader(orig_bytes.decode('utf-8-sig').splitlines()))
                fields = list(rows[0].keys())
                mutator(rows)
                lines = [','.join(fields)]
                for r in rows:
                    lines.append(','.join(r[f] for f in fields))
                csv_path.write_bytes(('\ufeff' + '\n'.join(lines) + '\n').encode('utf-8'))
                bad = run_audit(db_path, out_dir)
                self.assertFalse(bad['ok'], f'Auditor failed to catch tampered {desc}')
                self.assertGreaterEqual(bad['diff_count'], 1)
                csv_path.write_bytes(orig_bytes)

            # 1) Tamper one return value
            _tamper_and_check(lambda rs: rs[0].__setitem__('focus_5d_ret_pct', '99.99000000'), 'return')
            # 2) Tamper one group label
            _tamper_and_check(lambda rs: rs[0].__setitem__('rel_turn_label', '对照组'), 'label')
            # 3) Tamper one date
            _tamper_and_check(lambda rs: rs[0].__setitem__('day', '2025-05-01'), 'date')


if __name__ == '__main__':
    unittest.main()

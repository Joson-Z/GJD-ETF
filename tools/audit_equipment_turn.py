"""Standalone independent auditor for Round 4 (588170 turn study).

Uses ONLY Python standard library. Imports ZERO project calculation modules.
Rebuilds axis, triggers, shared dedup, 4 labels, outcomes, medians, spreads,
comparability intersections, overlap sensitivity, and year splits directly from
read-only SQLite and cross-checks events.csv and summary.json.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sqlite3
import sys
from collections import defaultdict
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from statistics import median

FIXED_START = '2025-04-08'
FIXED_END = '2026-12-17'
FLOAT_TOL = 1e-7
MIN_SAMPLE = 20


def _ok_pos(v) -> bool:
    if v is None or isinstance(v, bool):
        return False
    try:
        x = float(v)
    except (TypeError, ValueError):
        return False
    return math.isfinite(x) and x > 0.0


def _jump_gt_21(a: float, b: float) -> bool:
    da = Decimal(str(a))
    db = Decimal(str(b))
    return abs(db - da) * Decimal(100) > da * Decimal(21)


def _dd_ge_10(cur: float, peak: float) -> bool:
    return Decimal(str(cur)) * Decimal(100) <= Decimal(str(peak)) * Decimal(90)


def _win_ok(arr: list, s: int, e: int) -> bool:
    if s < 0 or e >= len(arr):
        return False
    for k in range(s, e + 1):
        if not _ok_pos(arr[k]):
            return False
        if k > s and _jump_gt_21(arr[k - 1], arr[k]):
            return False
    return True


def _dret(arr: list, i: int):
    if i < 1 or i >= len(arr):
        return None
    if not (_ok_pos(arr[i - 1]) and _ok_pos(arr[i])):
        return None
    if _jump_gt_21(arr[i - 1], arr[i]):
        return None
    return 100.0 * (float(arr[i]) / float(arr[i - 1]) - 1.0)


def _wret(arr: list, s: int, e: int):
    if not _win_ok(arr, s, e):
        return None
    return 100.0 * (float(arr[e]) / float(arr[s]) - 1.0)


def _mdd(arr: list, s: int, e: int):
    if not _win_ok(arr, s, e):
        return None
    pk = float(arr[s])
    worst = 0.0
    for k in range(s, e + 1):
        p = float(arr[k])
        if p > pk:
            pk = p
        dd = 100.0 * (p / pk - 1.0)
        if dd < worst:
            worst = dd
    return worst


def _med(vals):
    xs = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    return float(median(xs)) if xs else None


def _r2(v):
    return round(float(v), 2) if v is not None else None


def _load_db(db_path: Path):
    uri = db_path.resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute('BEGIN DEFERRED')
        try:
            idx_rows = db.execute(
                "SELECT day FROM daily WHERE symbol='sh000300' AND day>=? AND day<=? ORDER BY day ASC",
                (FIXED_START, FIXED_END),
            ).fetchall()
            days = [r[0] for r in idx_rows]

            def _fetch(sym: str):
                if not days:
                    return [], []
                m = {
                    d: (float(c) if _ok_pos(c) else None, float(v) if _ok_pos(v) else None)
                    for d, c, v in db.execute(
                        'SELECT day, close, volume FROM daily WHERE symbol=? AND day>=? AND day<=?',
                        (sym, days[0], days[-1]),
                    )
                }
                return [m[d][0] if d in m else None for d in days], [m[d][1] if d in m else None for d in days]

            c588, v588 = _fetch('sh588170')
            c512, _ = _fetch('sh512480')
            c159, _ = _fetch('sz159995')
            if days:
                um = {
                    d: (float(s) if _ok_pos(s) else None)
                    for d, s in db.execute(
                        "SELECT day, shares FROM units WHERE code='588170' AND day>=? AND day<=?",
                        (days[0], days[-1]),
                    )
                }
                s588 = [um.get(d) for d in days]
            else:
                s588 = []
        finally:
            db.rollback()
    return days, c588, v588, s588, c512, c159


def _recompute_all(db_path: Path):
    days, c588, v588, s588, c512, c159 = _load_db(db_path)
    n = len(days)

    raw_idx = []
    for i in range(19, n):
        if not _win_ok(c588, i - 19, i):
            continue
        if not (c588[i] < c588[i - 1]):
            continue
        pk = max(c588[k] for k in range(i - 19, i + 1))
        if not _dd_ge_10(c588[i], pk):
            continue
        raw_idx.append(i)

    rows = []
    lock_until = -1
    lock_by = ''
    for i in raw_idx:
        if i < lock_until:
            sel = False
            blk = lock_by
        else:
            sel = True
            blk = ''
            lock_until = i + 7
            lock_by = days[i]

        pk = max(c588[k] for k in range(i - 19, i + 1))
        dd = 100.0 * (1.0 - c588[i] / pk)
        rt588 = _dret(c588, i)
        rt512 = _dret(c512, i)
        rt159 = _dret(c159, i)
        it = (rt512 + rt159) / 2.0 if (rt512 is not None and rt159 is not None) else None
        rt = (rt588 - it) if (rt588 is not None and it is not None) else None

        has_t1 = (i + 1) < n
        r1_588 = _dret(c588, i + 1) if has_t1 else None
        r1_512 = _dret(c512, i + 1) if has_t1 else None
        r1_159 = _dret(c159, i + 1) if has_t1 else None
        it1 = (r1_512 + r1_159) / 2.0 if (r1_512 is not None and r1_159 is not None) else None
        rt1 = (r1_588 - it1) if (r1_588 is not None and it1 is not None) else None

        v_ok = i >= 4 and all(_ok_pos(v588[k]) for k in range(i - 4, i + 1))
        vmed = float(median(v588[i - 4:i + 1])) if v_ok else None
        vt1 = v588[i + 1] if (has_t1 and _ok_pos(v588[i + 1])) else None
        sp = s588[i - 1] if _ok_pos(s588[i - 1]) else None
        st = s588[i] if _ok_pos(s588[i]) else None

        if rt is None:
            l_rel = '起点缺失'
        elif rt > 0.0:
            l_rel = '起点不符'
        elif not has_t1 or rt1 is None:
            l_rel = '确认缺失'
        elif rt1 > 0.0:
            l_rel = '正组'
        else:
            l_rel = '对照组'

        if it is None:
            l_ind = '起点缺失'
        elif it >= 0.0:
            l_ind = '起点不符'
        elif not has_t1 or it1 is None:
            l_ind = '确认缺失'
        elif it1 >= 0.0:
            l_ind = '正组'
        else:
            l_ind = '对照组'

        if not v_ok:
            l_vol, vflat = '起点缺失', False
        elif not has_t1 or vt1 is None:
            l_vol, vflat = '确认缺失', False
        elif vt1 > vmed:
            l_vol, vflat = '正组', False
        else:
            l_vol, vflat = '对照组', (vt1 == vmed)

        if sp is None or st is None:
            l_shr, sflat = '起点缺失', False
        elif st > sp:
            l_shr, sflat = '正组', False
        else:
            l_shr, sflat = '对照组', (st == sp)

        ent, end = i + 2, i + 7
        if end >= n:
            ost = '尾部未完成'
            fret = fmdd = r512 = r159 = iret = rel5 = None
        elif not _win_ok(c588, i, end):
            ost = '缺数或异常'
            fret = fmdd = r512 = r159 = iret = rel5 = None
        else:
            ost = '有效'
            fret = 100.0 * (c588[end] / c588[ent] - 1.0)
            fmdd = _mdd(c588, ent, end)
            r512 = _wret(c512, ent, end)
            r159 = _wret(c159, ent, end)
            iret = (r512 + r159) / 2.0 if (r512 is not None and r159 is not None) else None
            rel5 = (fret - iret) if iret is not None else None

        rows.append({
            'day': days[i],
            'year': days[i][:4],
            'dedup_status': '入选' if sel else '被占用',
            'selected': '1' if sel else '0',
            'blocked_by_day': blk,
            'close_prev': c588[i - 1],
            'close_t': c588[i],
            'peak_20': pk,
            'dd_depth_pct': dd,
            't_ret_588_pct': rt588,
            't_ret_512_pct': rt512,
            't_ret_159_pct': rt159,
            'i_t_pct': it,
            'r_t_pct': rt,
            't1_day': days[i + 1] if has_t1 else '',
            't1_ret_588_pct': r1_588,
            't1_ret_512_pct': r1_512,
            't1_ret_159_pct': r1_159,
            'i_t1_pct': it1,
            'r_t1_pct': rt1,
            'vol_t': v588[i] if _ok_pos(v588[i]) else None,
            'vol_med5': vmed,
            'vol_t1': vt1,
            'vol_flat': '1' if vflat else '0',
            'shares_prev': sp,
            'shares_t': st,
            'share_flat': '1' if sflat else '0',
            'rel_turn_label': l_rel,
            'rel_turn_pos_t1_down': '1' if (l_rel == '正组' and r1_588 is not None and r1_588 < 0.0) else '0',
            'ind_stab_label': l_ind,
            'vol_exp_label': l_vol,
            'share_exp_label': l_shr,
            'entry_day': days[ent] if ent < n else '',
            'end_day': days[end] if end < n else '',
            'outcome_status': ost,
            'focus_entry_close': c588[ent] if ent < n else None,
            'focus_end_close': c588[end] if end < n else None,
            'focus_5d_ret_pct': fret,
            'focus_5d_mdd_pct': fmdd,
            'etf512480_entry_close': c512[ent] if ent < n else None,
            'etf512480_end_close': c512[end] if end < n else None,
            'etf512480_5d_ret_pct': r512,
            'etf159995_entry_close': c159[ent] if ent < n else None,
            'etf159995_end_close': c159[end] if end < n else None,
            'etf159995_5d_ret_pct': r159,
            'industry_5d_ret_pct': iret,
            'rel_industry_5d_pct': rel5,
        })
    return days, rows


def _agg_comp(pool: list[dict], field: str):
    pos = [r for r in pool if r[field] == '正组']
    ctrl = [r for r in pool if r[field] == '对照组']

    def _grp(g):
        val = [r for r in g if r['outcome_status'] == '有效']
        prd = [r for r in val if r['rel_industry_5d_pct'] is not None]
        fmed = _med([r['focus_5d_ret_pct'] for r in val])
        rmed = _med([r['rel_industry_5d_pct'] for r in prd])
        mdds = [r['focus_5d_mdd_pct'] for r in val if r['focus_5d_mdd_pct'] is not None]
        return {
            'assigned': len(g),
            'focus_valid': len(val),
            'industry_paired_valid': len(prd),
            'up_count': sum(1 for r in val if r['focus_5d_ret_pct'] > 0.0),
            'beat_industry_count': sum(1 for r in prd if r['rel_industry_5d_pct'] > 0.0),
            'up_and_beat_count': sum(1 for r in prd if r['focus_5d_ret_pct'] > 0.0 and r['rel_industry_5d_pct'] > 0.0),
            'focus_median_raw': fmed,
            'rel_industry_median_raw': rmed,
            'mdd_median_raw': _med(mdds),
            'mdd_worst_raw': min(mdds) if mdds else None,
        }

    p = _grp(pos)
    q = _grp(ctrl)
    spr = (
        p['rel_industry_median_raw'] - q['rel_industry_median_raw']
        if (p['rel_industry_median_raw'] is not None and q['rel_industry_median_raw'] is not None)
        else None
    )
    return {
        'start_mismatch': sum(1 for r in pool if r[field] == '起点不符'),
        'start_missing': sum(1 for r in pool if r[field] == '起点缺失'),
        'confirm_missing': sum(1 for r in pool if r[field] == '确认缺失'),
        'pos': p,
        'ctrl': q,
        'rel_industry_spread_raw': spr,
    }


def _cmp_float(actual_str: str, expected_val, field: str, day: str, diffs: list):
    if expected_val is None:
        if actual_str != '':
            diffs.append({'day': day, 'field': field, 'actual': actual_str, 'expected': ''})
        return
    if actual_str == '':
        diffs.append({'day': day, 'field': field, 'actual': '', 'expected': expected_val})
        return
    try:
        av = float(actual_str)
    except ValueError:
        diffs.append({'day': day, 'field': field, 'actual': actual_str, 'expected': expected_val})
        return
    if not math.isfinite(av) or abs(av - float(expected_val)) > FLOAT_TOL:
        diffs.append({'day': day, 'field': field, 'actual': av, 'expected': expected_val})


def _cmp_json_num(actual_val, expected_val, path: str, diffs: list):
    if expected_val is None:
        if actual_val is not None:
            diffs.append({'day': 'SUMMARY', 'field': path, 'actual': actual_val, 'expected': None})
        return
    if actual_val is None:
        diffs.append({'day': 'SUMMARY', 'field': path, 'actual': None, 'expected': expected_val})
        return
    if abs(float(actual_val) - float(expected_val)) > FLOAT_TOL:
        diffs.append({'day': 'SUMMARY', 'field': path, 'actual': actual_val, 'expected': expected_val})


STR_FIELDS = [
    'day', 'year', 'dedup_status', 'selected', 'blocked_by_day',
    't1_day', 'vol_flat', 'share_flat',
    'rel_turn_label', 'rel_turn_pos_t1_down', 'ind_stab_label', 'vol_exp_label', 'share_exp_label',
    'entry_day', 'end_day', 'outcome_status',
]

NUM_FIELDS = [
    'close_prev', 'close_t', 'peak_20', 'dd_depth_pct',
    't_ret_588_pct', 't_ret_512_pct', 't_ret_159_pct', 'i_t_pct', 'r_t_pct',
    't1_ret_588_pct', 't1_ret_512_pct', 't1_ret_159_pct', 'i_t1_pct', 'r_t1_pct',
    'vol_t', 'vol_med5', 'vol_t1', 'shares_prev', 'shares_t',
    'focus_entry_close', 'focus_end_close', 'focus_5d_ret_pct', 'focus_5d_mdd_pct',
    'etf512480_entry_close', 'etf512480_end_close', 'etf512480_5d_ret_pct',
    'etf159995_entry_close', 'etf159995_end_close', 'etf159995_5d_ret_pct',
    'industry_5d_ret_pct', 'rel_industry_5d_pct',
]


def run_audit(db_path: Path, out_dir: Path) -> dict:
    days, exp_rows = _recompute_all(db_path)
    diffs = []

    csv_path = out_dir / 'events.csv'
    sum_path = out_dir / 'summary.json'
    if not csv_path.exists():
        diffs.append({'day': 'FILE', 'field': 'events.csv', 'actual': 'MISSING', 'expected': 'EXISTS'})
    if not sum_path.exists():
        diffs.append({'day': 'FILE', 'field': 'summary.json', 'actual': 'MISSING', 'expected': 'EXISTS'})

    if not diffs:
        raw_bytes = csv_path.read_bytes()
        if not raw_bytes.startswith(b'\xef\xbb\xbf'):
            diffs.append({'day': 'FILE', 'field': 'events.csv:bom', 'actual': 'no_bom', 'expected': 'utf-8-sig'})
        if b'\r\n\r\n' in raw_bytes or b'\n\n' in raw_bytes:
            diffs.append({'day': 'FILE', 'field': 'events.csv:newlines', 'actual': 'double_blank', 'expected': 'single_lf'})

        act_rows = list(csv.DictReader(raw_bytes.decode('utf-8-sig').splitlines()))
        act_days = [r['day'] for r in act_rows]
        exp_days = [r['day'] for r in exp_rows]

        if len(act_days) != len(set(act_days)):
            diffs.append({'day': 'CSV', 'field': 'duplicate_days', 'actual': len(act_days), 'expected': len(set(act_days))})
        if act_days != exp_days:
            diffs.append({'day': 'CSV', 'field': 'date_sequence', 'actual': act_days, 'expected': exp_days})
        else:
            for a, e in zip(act_rows, exp_rows):
                d = e['day']
                for f in STR_FIELDS:
                    if a.get(f, '') != e[f]:
                        diffs.append({'day': d, 'field': f, 'actual': a.get(f, ''), 'expected': e[f]})
                for f in NUM_FIELDS:
                    _cmp_float(a.get(f, ''), e[f], f, d, diffs)

        summary = json.loads(sum_path.read_text(encoding='utf-8'))
        sel = [r for r in exp_rows if r['selected'] == '1']
        if summary.get('meta', {}).get('trading_days') != len(days):
            diffs.append({'day': 'SUMMARY', 'field': 'meta.trading_days', 'actual': summary.get('meta', {}).get('trading_days'), 'expected': len(days)})
        if summary.get('pool', {}).get('raw_triggers') != len(exp_rows):
            diffs.append({'day': 'SUMMARY', 'field': 'pool.raw_triggers', 'actual': summary.get('pool', {}).get('raw_triggers'), 'expected': len(exp_rows)})
        if summary.get('pool', {}).get('selected_events') != len(sel):
            diffs.append({'day': 'SUMMARY', 'field': 'pool.selected_events', 'actual': summary.get('pool', {}).get('selected_events'), 'expected': len(sel)})

        for key, fld in (
            ('rel_turn', 'rel_turn_label'),
            ('ind_stabilize', 'ind_stab_label'),
            ('vol_expand', 'vol_exp_label'),
            ('share_expand', 'share_exp_label'),
        ):
            exp_c = _agg_comp(sel, fld)
            act_c = summary.get('comparisons', {}).get(key, {})
            for cnt_k in ('start_mismatch', 'start_missing', 'confirm_missing'):
                if act_c.get(cnt_k) != exp_c[cnt_k]:
                    diffs.append({'day': 'SUMMARY', 'field': f'comparisons.{key}.{cnt_k}', 'actual': act_c.get(cnt_k), 'expected': exp_c[cnt_k]})
            _cmp_json_num(act_c.get('rel_industry_spread_raw'), exp_c['rel_industry_spread_raw'], f'comparisons.{key}.rel_industry_spread_raw', diffs)
            for grp in ('pos', 'ctrl'):
                for ck in ('assigned', 'focus_valid', 'industry_paired_valid', 'up_count', 'beat_industry_count', 'up_and_beat_count'):
                    if act_c.get(grp, {}).get(ck) != exp_c[grp][ck]:
                        diffs.append({'day': 'SUMMARY', 'field': f'comparisons.{key}.{grp}.{ck}', 'actual': act_c.get(grp, {}).get(ck), 'expected': exp_c[grp][ck]})
                for nk in ('focus_median_raw', 'rel_industry_median_raw', 'mdd_median_raw', 'mdd_worst_raw'):
                    _cmp_json_num(act_c.get(grp, {}).get(nk), exp_c[grp][nk], f'comparisons.{key}.{grp}.{nk}', diffs)

        for key, fld in (('rel_turn', 'rel_turn_label'), ('ind_stabilize', 'ind_stab_label'), ('vol_expand', 'vol_exp_label')):
            common = [
                r for r in sel
                if r[fld] in ('正组', '对照组')
                and r['share_exp_label'] in ('正组', '对照组')
                and r['outcome_status'] == '有效'
                and r['rel_industry_5d_pct'] is not None
            ]
            act_cb = summary.get('comparability_vs_share', {}).get(key, {})
            if act_cb.get('common_days') != [r['day'] for r in common]:
                diffs.append({'day': 'SUMMARY', 'field': f'comparability.{key}.common_days', 'actual': act_cb.get('common_days'), 'expected': [r['day'] for r in common]})
            exp_ic = _agg_comp(common, fld)
            exp_sc = _agg_comp(common, 'share_exp_label')
            _cmp_json_num(act_cb.get('indicator_on_common', {}).get('rel_spread_raw'), exp_ic['rel_industry_spread_raw'], f'comparability.{key}.indicator_spread', diffs)
            _cmp_json_num(act_cb.get('share_on_common', {}).get('rel_spread_raw'), exp_sc['rel_industry_spread_raw'], f'comparability.{key}.share_spread', diffs)

        exp_ov = _agg_comp(exp_rows, 'rel_turn_label')
        act_ov = summary.get('main_overlap_sensitivity', {})
        _cmp_json_num(act_ov.get('rel_industry_spread_raw'), exp_ov['rel_industry_spread_raw'], 'main_overlap_sensitivity.rel_industry_spread_raw', diffs)

        years_present = sorted({r['year'] for r in sel} | {'2025', '2026'})
        for y in years_present:
            exp_y = _agg_comp([r for r in sel if r['year'] == y], 'rel_turn_label')
            act_y = summary.get('main_year_splits', {}).get(y, {})
            _cmp_json_num(act_y.get('rel_industry_spread_raw'), exp_y['rel_industry_spread_raw'], f'main_year_splits.{y}.rel_industry_spread_raw', diffs)

    audit_report = {
        'ok': len(diffs) == 0,
        'diff_count': len(diffs),
        'checked_trading_days': len(days),
        'checked_raw_triggers': len(exp_rows),
        'checked_selected_events': sum(1 for r in exp_rows if r['selected'] == '1'),
        'diffs': diffs,
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / 'audit.json').write_text(
        json.dumps(audit_report, ensure_ascii=False, indent=2, allow_nan=False) + '\n',
        encoding='utf-8',
    )
    return audit_report


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='Standalone Round 4 independent auditor')
    root = Path(__file__).resolve().parents[1]
    parser.add_argument('--db', type=Path, default=root / 'data/history.sqlite')
    parser.add_argument('--out-dir', type=Path, default=root / 'dist/588170-turn')
    args = parser.parse_args(argv)

    report = run_audit(args.db, args.out_dir)
    if report['ok']:
        print(
            f"AUDIT PASS: 0 diffs | days={report['checked_trading_days']} "
            f"| raw={report['checked_raw_triggers']} | selected={report['checked_selected_events']}"
        )
        return 0
    print(f"AUDIT FAIL: {report['diff_count']} diffs (showing first 10):")
    for d in report['diffs'][:10]:
        print(f"  - [{d['day']}] {d['field']}: actual={d['actual']!r} expected={d['expected']!r}")
    return 1


if __name__ == '__main__':
    sys.exit(main())

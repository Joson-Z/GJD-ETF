"""Pure-stdlib independent auditor for Round 6 (dist/588170-balance).

Zero imports from project calculation modules. Reads history.sqlite directly via
SQLite URI mode=ro in a single read transaction, independently recomputes all
588170 events, exact Fraction D/U tolerances & tie-breaks, historical-only
non-reusable pairs, LOO/LOQO influence, and fixed D strata, then verifies
events.csv, pairs.csv, influence.csv, and summary.json within 1e-7 (keeping
missing strictly distinct from 0). Writes <out_dir>/audit.json and exits
non-zero on any mismatch.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sqlite3
import statistics
import sys
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXED_START = '2025-04-08'
FIXED_END = '2026-12-17'
TOL_D = Fraction(2)
TOL_U = Fraction(1)
TOL = 1e-7


def _ok_pos(v) -> bool:
    if v is None:
        return False
    try:
        f = float(v)
    except (TypeError, ValueError):
        return False
    return math.isfinite(f) and f > 0.0


def _fr(v) -> Fraction:
    return Fraction(Decimal(str(v)))


def _jump_gt_21(a: float, b: float) -> bool:
    if not (_ok_pos(a) and _ok_pos(b)):
        return True
    pa, pb = _fr(a), _fr(b)
    return abs(pb - pa) * 100 > pa * 21


def _win_issue(arr: list, s: int, e: int) -> str | None:
    if s < 0 or e >= len(arr):
        return '尾部未完成'
    for i in range(s, e + 1):
        if not _ok_pos(arr[i]):
            return '价格缺失'
        if i > s and _jump_gt_21(arr[i - 1], arr[i]):
            return '异常跳变(>21%)'
    return None


def _wret(arr: list, s: int, e: int):
    if _win_issue(arr, s, e) is not None:
        return None
    return (float(arr[e]) / float(arr[s]) - 1.0) * 100.0


def _med(vals: list):
    xs = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    return float(statistics.median(xs)) if xs else None


def _r2(v):
    return None if v is None else round(float(v), 2)


def _quarter(day: str) -> str:
    return f'{day[:4]}Q{(int(day[5:7]) - 1) // 3 + 1}'


def _load_raw(db_path: Path) -> dict:
    uri = f'file:{db_path.resolve().as_posix()}?mode=ro'
    con = sqlite3.connect(uri, uri=True)
    try:
        con.execute('BEGIN')
        cur = con.cursor()
        cur.execute(
            'SELECT day, close FROM daily WHERE symbol=? AND day>=? AND day<=? ORDER BY day ASC',
            ('sh000300', FIXED_START, FIXED_END),
        )
        days = [r[0] for r in cur.fetchall()]
        cm = {'588170': {}, '512480': {}, '159995': {}}
        vm = {}
        s2c = {'sh588170': '588170', 'sh512480': '512480', 'sz159995': '159995'}
        cur.execute(
            'SELECT symbol, day, close, volume FROM daily WHERE symbol IN (?,?,?) AND day>=? AND day<=?',
            ('sh588170', 'sh512480', 'sz159995', FIXED_START, FIXED_END),
        )
        for sym, d, c, v in cur.fetchall():
            code = s2c[sym]
            cm[code][d] = c
            if code == '588170':
                vm[d] = v
        con.rollback()
    finally:
        con.close()
    return {
        'days': days,
        'c588': [cm['588170'].get(d) for d in days],
        'v588': [vm.get(d) for d in days],
        'c512': [cm['512480'].get(d) for d in days],
        'c159': [cm['159995'].get(d) for d in days],
    }


def _recompute(raw: dict) -> dict:
    days, c588, v588, c512, c159 = raw['days'], raw['c588'], raw['v588'], raw['c512'], raw['c159']
    n = len(days)

    hits = []
    for i in range(19, n):
        if _win_issue(c588, i - 19, i) is not None:
            continue
        if _fr(c588[i]) >= _fr(c588[i - 1]):
            continue
        pk = max(float(c588[k]) for k in range(i - 19, i + 1))
        df = Fraction(100) * (1 - _fr(c588[i]) / _fr(pk))
        if df < Fraction(10):
            continue
        hits.append((i, pk, df))

    events = []
    lock_until, lock_day = -1, ''
    for idx, pk, df in hits:
        if idx > lock_until:
            sel, blk = True, ''
            lock_until, lock_day = idx + 6, days[idx]
        else:
            sel, blk = False, lock_day

        c_tm1, c_t = float(c588[idx - 1]), float(c588[idx])
        t_ret = (c_t / c_tm1 - 1.0) * 100.0
        t1 = idx + 1
        c_t1 = float(c588[t1]) if (t1 < n and _ok_pos(c588[t1])) else None
        uf, u_pct, t1_dir = None, None, '缺失'
        if t1 < n and _ok_pos(c588[t1]) and not _jump_gt_21(c_t, float(c588[t1])):
            uf = Fraction(100) * (_fr(c588[t1]) / _fr(c_t) - 1)
            u_pct = float(uf)
            if _fr(c588[t1]) > _fr(c588[idx]):
                t1_dir = '上涨'
            elif _fr(c588[t1]) < _fr(c588[idx]):
                t1_dir = '下跌'
            else:
                t1_dir = '平盘'

        vmed, vt1, vstat = None, (float(v588[t1]) if (t1 < n and _ok_pos(v588[t1])) else None), '缺失'
        if idx >= 4 and t1 < n:
            wv = [v588[k] for k in range(idx - 4, idx + 1)]
            if all(_ok_pos(x) for x in wv) and _ok_pos(v588[t1]):
                vmed = float(statistics.median([float(x) for x in wv]))
                vstat = '放量' if float(v588[t1]) > vmed else '未放量'

        if t1_dir == '上涨' and vstat == '放量':
            cg = '放量上涨'
        elif t1_dir == '上涨' and vstat == '未放量':
            cg = '未放量上涨'
        else:
            cg = ''

        t2, t7 = idx + 2, idx + 7
        t7_day = days[t7] if t7 < n else ''
        if t7 >= n:
            ostat = '尾部未完成'
        else:
            iss = _win_issue(c588, idx, t7)
            ostat = '有效' if iss is None else iss

        f5 = _wret(c588, t2, t7) if ostat == '有效' else None
        i5, rel = None, None
        if t7 < n:
            r1, r2 = _wret(c512, t2, t7), _wret(c159, t2, t7)
            if r1 is not None and r2 is not None:
                i5 = (r1 + r2) / 2.0
                if f5 is not None:
                    rel = f5 - i5

        events.append({
            'idx': idx, 'day': days[idx], 't7_day': t7_day, 'year': days[idx][:4],
            'quarter': _quarter(days[idx]), 'selected': sel,
            'dedup_status': '入选' if sel else '被占用', 'blocked_by_day': blk,
            'D_frac': df, 'D_pct': float(df), 'U_frac': uf, 'U_pct': u_pct, 't_ret': t_ret,
            'vol_status': vstat, 't1_dir': t1_dir, 'cand_group': cg,
            'outcome_status': ostat, 'focus_5d_ret': f5, 'industry_5d_ret': i5, 'rel_industry_5d': rel,
            'any_time_tol_count': None, 'hist_completed_tol_count': None,
            'match_status': '', 'matched_ctrl_day': '',
        })

    sel_evs = [e for e in events if e['selected']]
    pos_c = [e for e in sel_evs if e['cand_group'] == '放量上涨']
    ctrl_c = [e for e in sel_evs if e['cand_group'] == '未放量上涨']

    for e in pos_c:
        any_t = [c for c in ctrl_c if abs(e['D_frac'] - c['D_frac']) <= TOL_D and abs(e['U_frac'] - c['U_frac']) <= TOL_U]
        hist_t = [c for c in any_t if c['idx'] + 7 <= e['idx']]
        e['any_time_tol_count'] = len(any_t)
        e['hist_completed_tol_count'] = len(hist_t)

    used: set[int] = set()
    pairs = []
    for e in pos_c:
        hc = [c for c in ctrl_c if c['idx'] + 7 <= e['idx']]
        wt = [c for c in hc if abs(e['D_frac'] - c['D_frac']) <= TOL_D and abs(e['U_frac'] - c['U_frac']) <= TOL_U]
        au = [c for c in wt if c['idx'] in used]
        av = [c for c in wt if c['idx'] not in used]
        if av:
            ch = min(av, key=lambda c: (abs(e['D_frac'] - c['D_frac']), abs(e['U_frac'] - c['U_frac']), -c['idx']))
            used.add(ch['idx'])
            py, cy = e['rel_industry_5d'], ch['rel_industry_5d']
            pf, cf = e['focus_5d_ret'], ch['focus_5d_ret']
            ydiff = (py - cy) if (py is not None and cy is not None) else None
            fdiff = (pf - cf) if (pf is not None and cf is not None) else None
            ms = '配对可算' if ydiff is not None else '配对但收益缺失'
            e['match_status'] = ms
            e['matched_ctrl_day'] = ch['day']
            pairs.append({
                'pos_day': e['day'], 'pos_D_pct': e['D_pct'], 'pos_U_pct': e['U_pct'], 'pos_t_ret': e['t_ret'],
                'total_ctrl_candidates': len(ctrl_c), 'hist_completed_count': len(hc),
                'within_tol_count': len(wt), 'already_used_count': len(au),
                'match_status': ms, 'ctrl_day': ch['day'], 'ctrl_t7_day': ch['t7_day'],
                'cross_year': e['year'] != ch['year'],
                'abs_delta_D': float(abs(e['D_frac'] - ch['D_frac'])),
                'abs_delta_U': float(abs(e['U_frac'] - ch['U_frac'])),
                't_ret_diff': e['t_ret'] - ch['t_ret'],
                'pos_y': py, 'ctrl_y': cy, 'pair_y_diff': ydiff,
                'pos_focus_5d': pf, 'ctrl_focus_5d': cf, 'pair_focus_diff': fdiff,
            })
        else:
            e['match_status'] = '无法匹配'
            e['matched_ctrl_day'] = ''
            pairs.append({
                'pos_day': e['day'], 'pos_D_pct': e['D_pct'], 'pos_U_pct': e['U_pct'], 'pos_t_ret': e['t_ret'],
                'total_ctrl_candidates': len(ctrl_c), 'hist_completed_count': len(hc),
                'within_tol_count': len(wt), 'already_used_count': len(au),
                'match_status': '无法匹配', 'ctrl_day': '', 'ctrl_t7_day': '', 'cross_year': False,
                'abs_delta_D': None, 'abs_delta_U': None, 't_ret_diff': None,
                'pos_y': e['rel_industry_5d'], 'ctrl_y': None, 'pair_y_diff': None,
                'pos_focus_5d': e['focus_5d_ret'], 'ctrl_focus_5d': None, 'pair_focus_diff': None,
            })

    pool = [e for e in sel_evs if e['cand_group'] in ('放量上涨', '未放量上涨') and e['rel_industry_5d'] is not None]
    p_all = [e for e in pool if e['cand_group'] == '放量上涨']
    c_all = [e for e in pool if e['cand_group'] == '未放量上涨']
    opm, ocm = _med([e['rel_industry_5d'] for e in p_all]), _med([e['rel_industry_5d'] for e in c_all])
    osp = (opm - ocm) if (opm is not None and ocm is not None) else None

    def _sgn(v: float) -> int:
        return 1 if v > 0 else (-1 if v < 0 else 0)

    def _drop(mode: str, items: list):
        out = []
        for k, grp, fn in items:
            rem = [e for e in pool if fn(e)]
            rp = [e['rel_industry_5d'] for e in rem if e['cand_group'] == '放量上涨']
            rc = [e['rel_industry_5d'] for e in rem if e['cand_group'] == '未放量上涨']
            comp = bool(rp and rc)
            sp = (_med(rp) - _med(rc)) if comp else None
            dl = (sp - osp) if (comp and osp is not None) else None
            fl = (_sgn(sp) != _sgn(osp)) if (comp and osp is not None) else None
            out.append({
                'mode': mode, 'dropped_key': k, 'dropped_group': grp,
                'pos_n': len(rp), 'ctrl_n': len(rc), 'computable': comp,
                'spread_raw': sp, 'delta_raw': dl, 'sign_flipped': fl,
            })
        comp_r = [r for r in out if r['computable']]
        sps = [r['spread_raw'] for r in comp_r]
        dls = [abs(r['delta_raw']) for r in comp_r if r['delta_raw'] is not None]
        mx = max(dls) if dls else None
        most = [r['dropped_key'] for r in comp_r if r['delta_raw'] is not None and abs(abs(r['delta_raw']) - mx) <= 1e-12] if mx is not None else []
        return {
            'total_drops': len(out), 'computable_count': len(comp_r),
            'uncomputable_count': len(out) - len(comp_r),
            'same_sign_count': sum(1 for r in comp_r if r['sign_flipped'] is False),
            'sign_flipped_count': sum(1 for r in comp_r if r['sign_flipped'] is True),
            'min_spread_raw': min(sps) if sps else None,
            'max_spread_raw': max(sps) if sps else None,
            'most_influential_keys': most,
        }, out

    loo_s, loo_r = _drop('event', [(e['day'], e['cand_group'], (lambda x, d=e['day']: x['day'] != d)) for e in pool])
    loqo_s, loqo_r = _drop('quarter', [(q, '季度', (lambda x, qq=q: x['quarter'] != qq)) for q in sorted(set(e['quarter'] for e in pool))])

    strata = []
    for lbl, fn in (
        ('[10%,15%)', lambda d: Fraction(10) <= d < Fraction(15)),
        ('[15%,20%)', lambda d: Fraction(15) <= d < Fraction(20)),
        ('>=20%', lambda d: d >= Fraction(20)),
    ):
        sp_e = [e for e in p_all if fn(e['D_frac'])]
        sc_e = [e for e in c_all if fn(e['D_frac'])]
        py, cy = _med([e['rel_industry_5d'] for e in sp_e]), _med([e['rel_industry_5d'] for e in sc_e])
        strata.append({
            'bin': lbl, 'pos_n': len(sp_e), 'ctrl_n': len(sc_e),
            'pos_y_median_raw': py, 'ctrl_y_median_raw': cy,
            'y_spread_raw': (py - cy) if (py is not None and cy is not None) else None,
        })

    comp_pairs = [p for p in pairs if p['match_status'] == '配对可算']
    return {
        'events': events,
        'pairs': pairs,
        'infl_rows': loo_r + loqo_r,
        'pool_counts': {
            'raw_triggers': len(events), 'selected_events': len(sel_evs),
            'occupied_events': len(events) - len(sel_evs),
            'pos_candidates': len(pos_c), 'ctrl_candidates': len(ctrl_c),
        },
        'matching_summary': {
            'matched_pairs_count': sum(1 for p in pairs if p['match_status'] != '无法匹配'),
            'computable_pairs_count': len(comp_pairs),
            'cross_year_pairs_count': sum(1 for p in pairs if p['cross_year']),
            'paired_y_diff_median_raw': _med([p['pair_y_diff'] for p in comp_pairs]),
            'paired_focus_diff_median_raw': _med([p['pair_focus_diff'] for p in comp_pairs if p['pair_focus_diff'] is not None]),
            'unmatched_full_sample_pos_n': len(p_all),
            'unmatched_full_sample_ctrl_n': len(c_all),
            'unmatched_full_sample_spread_raw': osp,
        },
        'loo_summary': loo_s,
        'loqo_summary': loqo_s,
        'strata': strata,
    }


def _parse_opt_float(s: str):
    t = (s or '').strip()
    if t == '':
        return None
    try:
        v = float(t)
    except ValueError:
        return 'PARSE_ERR:' + t
    return v if math.isfinite(v) else 'NONFINITE:' + t


def run_audit(db_path: Path, out_dir: Path) -> tuple[int, dict]:
    diffs: list[dict] = []

    def add_diff(fname: str, key: str, field: str, expected, actual):
        diffs.append({'file': fname, 'key': key, 'field': field, 'expected': expected, 'actual': actual})

    def cmp_exact(fname: str, key: str, field: str, exp, act):
        if exp != act:
            add_diff(fname, key, field, exp, act)

    def cmp_float(fname: str, key: str, field: str, exp, act):
        if exp is None:
            if act is not None:
                add_diff(fname, key, field, None, act)
            return
        if act is None or isinstance(act, str):
            add_diff(fname, key, field, exp, act)
            return
        if abs(float(exp) - float(act)) > TOL:
            add_diff(fname, key, field, exp, act)

    req_files = ('events.csv', 'pairs.csv', 'influence.csv', 'summary.json')
    missing = [f for f in req_files if not (out_dir / f).exists()]
    if missing:
        rep = {'status': 'FAIL', 'diff_count': len(missing), 'diffs': [{'file': f, 'key': '', 'field': 'exists', 'expected': True, 'actual': False} for f in missing]}
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / 'audit.json').write_text(json.dumps(rep, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        return 1, rep

    exp = _recompute(_load_raw(db_path))

    # 1. events.csv
    with (out_dir / 'events.csv').open('r', encoding='utf-8-sig', newline='') as f:
        ev_csv = list(csv.DictReader(f))
    if len(ev_csv) != len(exp['events']):
        add_diff('events.csv', 'row_count', 'len', len(exp['events']), len(ev_csv))
    else:
        for r, e in zip(ev_csv, exp['events']):
            k = e['day']
            for fld in ('day', 't7_day', 'quarter', 'dedup_status', 'blocked_by_day', 'vol_status', 't1_dir', 'cand_group', 'outcome_status', 'match_status', 'matched_ctrl_day'):
                cmp_exact('events.csv', k, fld, e[fld], r.get(fld, ''))
            for cfld, efld in (
                ('D_pct', 'D_pct'), ('U_pct', 'U_pct'), ('t_ret_pct', 't_ret'),
                ('focus_5d_ret_pct', 'focus_5d_ret'), ('industry_5d_ret_pct', 'industry_5d_ret'),
                ('rel_industry_5d_pts', 'rel_industry_5d'),
            ):
                cmp_float('events.csv', k, cfld, e[efld], _parse_opt_float(r.get(cfld, '')))
            for cfld in ('any_time_tol_count', 'hist_completed_tol_count'):
                ev_str = '' if e[cfld] is None else str(e[cfld])
                cmp_exact('events.csv', k, cfld, ev_str, (r.get(cfld) or '').strip())

    # 2. pairs.csv
    with (out_dir / 'pairs.csv').open('r', encoding='utf-8-sig', newline='') as f:
        pr_csv = list(csv.DictReader(f))
    if len(pr_csv) != len(exp['pairs']):
        add_diff('pairs.csv', 'row_count', 'len', len(exp['pairs']), len(pr_csv))
    else:
        for r, p in zip(pr_csv, exp['pairs']):
            k = p['pos_day']
            for fld in ('pos_day', 'match_status', 'ctrl_day', 'ctrl_t7_day'):
                cmp_exact('pairs.csv', k, fld, p[fld], r.get(fld, ''))
            for fld in ('total_ctrl_candidates', 'hist_completed_count', 'within_tol_count', 'already_used_count'):
                cmp_exact('pairs.csv', k, fld, str(p[fld]), (r.get(fld) or '').strip())
            cmp_exact('pairs.csv', k, 'cross_year', '1' if p['cross_year'] else '0', (r.get('cross_year') or '').strip())
            for cfld, pfld in (
                ('pos_D_pct', 'pos_D_pct'), ('pos_U_pct', 'pos_U_pct'), ('pos_t_ret_pct', 'pos_t_ret'),
                ('abs_delta_D_pts', 'abs_delta_D'), ('abs_delta_U_pts', 'abs_delta_U'), ('t_ret_diff_pts', 't_ret_diff'),
                ('pos_y_pts', 'pos_y'), ('ctrl_y_pts', 'ctrl_y'), ('pair_y_diff_pts', 'pair_y_diff'),
                ('pos_focus_5d_pct', 'pos_focus_5d'), ('ctrl_focus_5d_pct', 'ctrl_focus_5d'), ('pair_focus_diff_pts', 'pair_focus_diff'),
            ):
                cmp_float('pairs.csv', k, cfld, p[pfld], _parse_opt_float(r.get(cfld, '')))

    # 3. influence.csv
    with (out_dir / 'influence.csv').open('r', encoding='utf-8-sig', newline='') as f:
        inf_csv = list(csv.DictReader(f))
    if len(inf_csv) != len(exp['infl_rows']):
        add_diff('influence.csv', 'row_count', 'len', len(exp['infl_rows']), len(inf_csv))
    else:
        for r, ir in zip(inf_csv, exp['infl_rows']):
            k = f"{ir['mode']}:{ir['dropped_key']}"
            for fld in ('mode', 'dropped_key', 'dropped_group'):
                cmp_exact('influence.csv', k, fld, ir[fld], r.get(fld, ''))
            cmp_exact('influence.csv', k, 'pos_n', str(ir['pos_n']), (r.get('pos_n') or '').strip())
            cmp_exact('influence.csv', k, 'ctrl_n', str(ir['ctrl_n']), (r.get('ctrl_n') or '').strip())
            cmp_exact('influence.csv', k, 'computable', '1' if ir['computable'] else '0', (r.get('computable') or '').strip())
            exp_sf = '' if ir['sign_flipped'] is None else ('1' if ir['sign_flipped'] else '0')
            cmp_exact('influence.csv', k, 'sign_flipped', exp_sf, (r.get('sign_flipped') or '').strip())
            cmp_float('influence.csv', k, 'spread_pts', ir['spread_raw'], _parse_opt_float(r.get('spread_pts', '')))
            cmp_float('influence.csv', k, 'delta_from_orig_pts', ir['delta_raw'], _parse_opt_float(r.get('delta_from_orig_pts', '')))

    # 4. summary.json
    sj = json.loads((out_dir / 'summary.json').read_text(encoding='utf-8'))
    for fld, val in exp['pool_counts'].items():
        cmp_exact('summary.json', 'pool', fld, val, sj.get('pool', {}).get(fld))

    ms_act = sj.get('matching', {})
    for fld in ('matched_pairs_count', 'computable_pairs_count', 'cross_year_pairs_count', 'unmatched_full_sample_pos_n', 'unmatched_full_sample_ctrl_n'):
        cmp_exact('summary.json', 'matching', fld, exp['matching_summary'][fld], ms_act.get(fld))
    for fld in ('paired_y_diff_median_raw', 'paired_focus_diff_median_raw', 'unmatched_full_sample_spread_raw'):
        cmp_float('summary.json', 'matching', fld, exp['matching_summary'][fld], ms_act.get(fld))

    for sec_key, exp_s in (('leave_one_out', exp['loo_summary']), ('leave_one_quarter_out', exp['loqo_summary'])):
        act_s = sj.get('influence', {}).get(sec_key, {})
        for fld in ('total_drops', 'computable_count', 'uncomputable_count', 'same_sign_count', 'sign_flipped_count', 'most_influential_keys'):
            cmp_exact('summary.json', sec_key, fld, exp_s[fld], act_s.get(fld))
        for fld in ('min_spread_raw', 'max_spread_raw'):
            cmp_float('summary.json', sec_key, fld, exp_s[fld], act_s.get(fld))

    act_bins = sj.get('drawdown_strata', {}).get('bins', [])
    if len(act_bins) != len(exp['strata']):
        add_diff('summary.json', 'drawdown_strata', 'len(bins)', len(exp['strata']), len(act_bins))
    else:
        for eb, ab in zip(exp['strata'], act_bins):
            k = eb['bin']
            cmp_exact('summary.json', k, 'bin', eb['bin'], ab.get('bin'))
            cmp_exact('summary.json', k, 'pos_n', eb['pos_n'], ab.get('pos_n'))
            cmp_exact('summary.json', k, 'ctrl_n', eb['ctrl_n'], ab.get('ctrl_n'))
            for fld in ('pos_y_median_raw', 'ctrl_y_median_raw', 'y_spread_raw'):
                cmp_float('summary.json', k, fld, eb[fld], ab.get(fld))

    rep = {
        'status': 'PASS' if not diffs else 'FAIL',
        'db_path': str(db_path),
        'out_dir': str(out_dir),
        'checked_events': len(exp['events']),
        'checked_pairs': len(exp['pairs']),
        'checked_influence': len(exp['infl_rows']),
        'diff_count': len(diffs),
        'diffs': diffs[:100],
    }
    (out_dir / 'audit.json').write_text(json.dumps(rep, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return (0 if not diffs else 1), rep


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='Pure-stdlib independent auditor for Round 6')
    parser.add_argument('--db', type=Path, default=ROOT / 'data/history.sqlite')
    parser.add_argument('--out-dir', type=Path, default=ROOT / 'dist/588170-balance')
    args = parser.parse_args(argv)

    code, rep = run_audit(args.db, args.out_dir)
    if code == 0:
        print(
            f"AUDIT PASS: events={rep['checked_events']} pairs={rep['checked_pairs']} "
            f"influence={rep['checked_influence']} diffs=0"
        )
    else:
        first = rep['diffs'][0] if rep['diffs'] else {}
        print(
            f"AUDIT FAIL: diffs={rep['diff_count']} first={first.get('file')}:{first.get('key')}.{first.get('field')} "
            f"expected={first.get('expected')} actual={first.get('actual')}"
        )
    return code


if __name__ == '__main__':
    sys.exit(main())

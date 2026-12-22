"""Pure-stdlib independent auditor for Round 5 (dist/588170-volume).

Zero imports from project calculation modules. Reads history.sqlite directly via
SQLite URI mode=ro, independently recomputes all triggers, dedup locks, labels,
returns, drawdowns, 4 comparisons, 2x3 matrix, 2x2 joint table, by_year, overlap
sensitivity, cross-product HS300 comparisons, and industry date intersection/union.
Compares exact counts/dates and floats within 1e-7, keeping missing distinct from 0.
Writes <out_dir>/audit.json and exits non-zero on any mismatch.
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
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TOL = 1e-7
EARLY_START, EARLY_END = '2021-12-13', '2025-04-07'
COMMON_START, COMMON_END = '2025-04-08', '2026-12-17'


def _ok_pos(v) -> bool:
    if v is None:
        return False
    try:
        f = float(v)
    except (TypeError, ValueError):
        return False
    return math.isfinite(f) and f > 0.0


def _jump_gt_21(a: float, b: float) -> bool:
    if not (_ok_pos(a) and _ok_pos(b)):
        return True
    da, db = Decimal(str(a)), Decimal(str(b))
    return abs(db - da) * Decimal(100) > da * Decimal(21)


def _dd_ge_10(cur: float, peak: float) -> bool:
    return (Decimal(str(peak)) - Decimal(str(cur))) * Decimal(10) >= Decimal(str(peak))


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


def _mdd(arr: list, s: int, e: int):
    if _win_issue(arr, s, e) is not None:
        return None
    pk = float(arr[s])
    worst = 0.0
    for i in range(s, e + 1):
        c = float(arr[i])
        if c > pk:
            pk = c
        dd = (c / pk - 1.0) * 100.0
        if dd < worst:
            worst = dd
    return worst


def _med(vals: list):
    xs = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    return float(statistics.median(xs)) if xs else None


def _r2(v):
    return None if v is None else round(float(v), 2)


def _load_raw(db_path: Path) -> dict:
    uri = f'file:{db_path.resolve().as_posix()}?mode=ro'
    con = sqlite3.connect(uri, uri=True)
    try:
        con.execute('BEGIN')
        cur = con.cursor()
        cur.execute(
            'SELECT day, close FROM daily WHERE symbol=? AND day>=? AND day<=? ORDER BY day ASC',
            ('sh000300', EARLY_START, COMMON_END),
        )
        rows = cur.fetchall()
        all_days = [r[0] for r in rows]
        hs = {r[0]: r[1] for r in rows}

        cm = {'588170': {}, '512480': {}, '159995': {}}
        vm = {'588170': {}, '512480': {}, '159995': {}}
        s2c = {'sh588170': '588170', 'sh512480': '512480', 'sz159995': '159995'}
        cur.execute(
            'SELECT symbol, day, close, volume FROM daily WHERE symbol IN (?,?,?) AND day>=? AND day<=?',
            ('sh588170', 'sh512480', 'sz159995', EARLY_START, COMMON_END),
        )
        for sym, d, c, v in cur.fetchall():
            code = s2c[sym]
            cm[code][d] = c
            vm[code][d] = v

        cur.execute(
            'SELECT day, shares FROM units WHERE code=? AND day>=? AND day<=?',
            ('588170', COMMON_START, COMMON_END),
        )
        sh = {r[0]: r[1] for r in cur.fetchall()}
        con.rollback()
    finally:
        con.close()

    def _sl(sd: str, ed: str, with_588: bool) -> dict:
        ds = [d for d in all_days if sd <= d <= ed]
        o = {
            'days': ds,
            'hs300': [hs.get(d) for d in ds],
            'c': {'512480': [cm['512480'].get(d) for d in ds], '159995': [cm['159995'].get(d) for d in ds]},
            'v': {'512480': [vm['512480'].get(d) for d in ds], '159995': [vm['159995'].get(d) for d in ds]},
        }
        if with_588:
            o['c']['588170'] = [cm['588170'].get(d) for d in ds]
            o['v']['588170'] = [vm['588170'].get(d) for d in ds]
            o['sh588'] = [sh.get(d) for d in ds]
        return o

    return {'early': _sl(EARLY_START, EARLY_END, False), 'common': _sl(COMMON_START, COMMON_END, True)}


def _recompute_fund(iv: dict, code: str, iv_key: str, with_ind: bool, with_sh: bool) -> list[dict]:
    ds = iv['days']
    cs = iv['c'][code]
    vs = iv['v'][code]
    hs = iv['hs300']
    c512 = iv['c'].get('512480', [])
    c159 = iv['c'].get('159995', [])
    shs = iv.get('sh588', []) if with_sh else []
    n = len(ds)

    out = []
    lock_until = -1
    lock_day = ''
    for i in range(19, n):
        if _win_issue(cs, i - 19, i) is not None:
            continue
        if float(cs[i]) >= float(cs[i - 1]):
            continue
        pk = max(float(cs[k]) for k in range(i - 19, i + 1))
        if not _dd_ge_10(float(cs[i]), pk):
            continue

        if i > lock_until:
            sel = True
            blk = ''
            lock_until = i + 6
            lock_day = ds[i]
        else:
            sel = False
            blk = lock_day

        ctm1, ct = float(cs[i - 1]), float(cs[i])
        dd = (ct / pk - 1.0) * 100.0
        t_ret = (ct / ctm1 - 1.0) * 100.0

        t1 = i + 1
        ct1 = float(cs[t1]) if (t1 < n and _ok_pos(cs[t1])) else None
        t1_ret = None
        t1_dir = '缺失'
        if t1 < n and _ok_pos(cs[t1]) and not _jump_gt_21(ct, float(cs[t1])):
            t1_ret = (float(cs[t1]) / ct - 1.0) * 100.0
            dt0, dt1 = Decimal(str(cs[i])), Decimal(str(cs[t1]))
            t1_dir = '上涨' if dt1 > dt0 else ('下跌' if dt1 < dt0 else '平盘')

        rec = ('完全收复' if Decimal(str(cs[t1])) >= Decimal(str(cs[i - 1])) else '未完全收复') if t1_dir in ('上涨', '下跌', '平盘') else '缺失'

        vmed = None
        vt1 = float(vs[t1]) if (t1 < n and _ok_pos(vs[t1])) else None
        vstat = '缺失'
        vflat = False
        if i >= 4 and t1 < n:
            wv = [vs[k] for k in range(i - 4, i + 1)]
            if all(_ok_pos(x) for x in wv) and _ok_pos(vs[t1]):
                vmed = float(statistics.median([float(x) for x in wv]))
                fv = float(vs[t1])
                if fv > vmed:
                    vstat = '放量'
                elif fv == vmed:
                    vstat = '未放量'
                    vflat = True
                else:
                    vstat = '未放量'

        shm1 = float(shs[i - 1]) if (with_sh and i >= 1 and _ok_pos(shs[i - 1])) else None
        sht = float(shs[i]) if (with_sh and _ok_pos(shs[i])) else None
        sstat = '缺失'
        sflat = False
        if with_sh and shm1 is not None and sht is not None:
            if sht > shm1:
                sstat = '扩份'
            elif sht == shm1:
                sstat = '未扩份'
                sflat = True
            else:
                sstat = '未扩份'

        t2, t7 = i + 2, i + 7
        ost = '尾部未完成' if t7 >= n else (_win_issue(cs, i, t7) or '有效')
        t5 = _wret(cs, t2, t7) if ost == '有效' else None
        tmdd = _mdd(cs, t2, t7) if ost == '有效' else None

        ind5, rel_ind = None, None
        if with_ind and t7 < n:
            r512 = _wret(c512, t2, t7)
            r159 = _wret(c159, t2, t7)
            if r512 is not None and r159 is not None:
                ind5 = (r512 + r159) / 2.0
                if t5 is not None:
                    rel_ind = t5 - ind5

        hs5, rel_hs = None, None
        if t7 < n:
            rhs = _wret(hs, t2, t7)
            if rhs is not None:
                hs5 = rhs
                if t5 is not None:
                    rel_hs = t5 - hs5

        cm = '正组' if (t1_dir == '上涨' and vstat == '放量') else ('对照组' if (t1_dir == '上涨' and vstat == '未放量') else '')
        cs1 = '正组' if (vstat == '放量' and t1_dir == '上涨') else ('对照组' if (vstat == '放量' and t1_dir == '下跌') else '')
        cs2 = '正组' if (vstat == '放量' and t1_dir == '上涨' and rec == '完全收复') else ('对照组' if (vstat == '放量' and t1_dir == '上涨' and rec == '未完全收复') else '')
        cc = '正组' if (t1_dir == '下跌' and vstat == '放量') else ('对照组' if (t1_dir == '下跌' and vstat == '未放量') else '')
        jc = f'{sstat}_{vstat}' if (with_sh and vstat in ('放量', '未放量') and sstat in ('扩份', '未扩份')) else ''

        out.append({
            'fund': code, 'interval': iv_key, 'day': ds[i], 'year': ds[i][:4],
            'selected': sel, 'dedup_status': '入选' if sel else '被占用', 'blocked_by_day': blk,
            'dd_depth': dd, 't_ret': t_ret, 't1_ret': t1_ret,
            'vol_med5': vmed, 'vol_t1': vt1, 'vol_status': vstat, 'vol_flat': vflat,
            't1_dir': t1_dir, 'recover_status': rec, 'share_status': sstat, 'share_flat': sflat,
            'outcome_status': ost,
            'target_5d_ret': t5, 'target_mdd_5d': tmdd,
            'industry_5d_ret': ind5, 'rel_industry_5d': rel_ind,
            'hs300_5d_ret': hs5, 'rel_hs300_5d': rel_hs,
            'comp_main_group': cm, 'comp_sub1_group': cs1, 'comp_sub2_group': cs2, 'comp_ctrl_group': cc,
            'joint_2x2_cell': jc,
        })
    return out


def _agg_ind_comp(pool: list[dict], field: str) -> dict:
    def _g(rows):
        fr = [r for r in rows if r['target_5d_ret'] is not None]
        pr = [r for r in rows if r['rel_industry_5d'] is not None]
        fm = _med([r['target_5d_ret'] for r in fr])
        rm = _med([r['rel_industry_5d'] for r in pr])
        mdds = [r['target_mdd_5d'] for r in fr if r['target_mdd_5d'] is not None]
        return {
            'triggered': len(rows),
            'focus_valid': len(fr),
            'industry_paired_valid': len(pr),
            'up_count': sum(1 for r in fr if r['target_5d_ret'] > 0.0),
            'beat_industry_count': sum(1 for r in pr if r['rel_industry_5d'] > 0.0),
            'up_and_beat_count': sum(1 for r in pr if r['target_5d_ret'] > 0.0 and r['rel_industry_5d'] > 0.0),
            'focus_median_raw': fm, 'focus_median': _r2(fm),
            'rel_industry_median_raw': rm, 'rel_industry_median': _r2(rm),
            'mdd_median': _r2(_med(mdds)), 'mdd_worst': _r2(min(mdds) if mdds else None),
        }

    p = _g([r for r in pool if r[field] == '正组'])
    c = _g([r for r in pool if r[field] == '对照组'])
    rsp = (p['rel_industry_median_raw'] - c['rel_industry_median_raw']) if (p['rel_industry_median_raw'] is not None and c['rel_industry_median_raw'] is not None) else None
    fsp = (p['focus_median_raw'] - c['focus_median_raw']) if (p['focus_median_raw'] is not None and c['focus_median_raw'] is not None) else None
    return {'pos': p, 'ctrl': c, 'rel_industry_spread': _r2(rsp), 'focus_spread': _r2(fsp)}


def _agg_hs_comp(pool: list[dict]) -> dict:
    def _g(rows):
        fr = [r for r in rows if r['target_5d_ret'] is not None]
        pr = [r for r in rows if r['rel_hs300_5d'] is not None]
        fm = _med([r['target_5d_ret'] for r in fr])
        rm = _med([r['rel_hs300_5d'] for r in pr])
        return {
            'focus_valid': len(fr), 'hs300_paired_valid': len(pr),
            'focus_median_raw': fm, 'focus_median': _r2(fm),
            'rel_hs300_median_raw': rm, 'rel_hs300_median': _r2(rm),
            'valid_days': [r['day'] for r in pr],
        }
    p = _g([r for r in pool if r['comp_main_group'] == '正组'])
    c = _g([r for r in pool if r['comp_main_group'] == '对照组'])
    rsp = (p['rel_hs300_median_raw'] - c['rel_hs300_median_raw']) if (p['rel_hs300_median_raw'] is not None and c['rel_hs300_median_raw'] is not None) else None
    return {'pos': p, 'ctrl': c, 'rel_hs300_spread': _r2(rsp)}


def _cmp_f(actual_str: str, exp, path: str, diffs: list):
    s = (actual_str or '').strip()
    if exp is None:
        if s != '':
            diffs.append({'path': path, 'expected': None, 'actual': s})
        return
    if s == '':
        diffs.append({'path': path, 'expected': exp, 'actual': ''})
        return
    try:
        af = float(s)
    except ValueError:
        diffs.append({'path': path, 'expected': exp, 'actual': s})
        return
    if abs(af - float(exp)) > TOL:
        diffs.append({'path': path, 'expected': exp, 'actual': af})


def _cmp_j(actual, exp, path: str, diffs: list):
    if exp is None:
        if actual is not None:
            diffs.append({'path': path, 'expected': None, 'actual': actual})
        return
    if actual is None:
        diffs.append({'path': path, 'expected': exp, 'actual': None})
        return
    if isinstance(exp, (int, float)) and not isinstance(exp, bool):
        if isinstance(actual, bool) or not isinstance(actual, (int, float)):
            diffs.append({'path': path, 'expected': exp, 'actual': actual})
            return
        if abs(float(actual) - float(exp)) > TOL:
            diffs.append({'path': path, 'expected': exp, 'actual': actual})
        return
    if actual != exp:
        diffs.append({'path': path, 'expected': exp, 'actual': actual})


def run_audit(db_path: Path, out_dir: Path) -> dict:
    diffs: list[dict] = []
    csv_path = out_dir / 'events.csv'
    sum_path = out_dir / 'summary.json'
    if not csv_path.exists() or not sum_path.exists():
        rep = {'ok': False, 'diff_count': 1, 'diffs': [{'path': 'files', 'expected': 'events.csv & summary.json', 'actual': 'missing'}]}
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / 'audit.json').write_text(json.dumps(rep, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        return rep

    raw = _load_raw(db_path)
    e588 = _recompute_fund(raw['common'], '588170', 'common', True, True)
    e512e = _recompute_fund(raw['early'], '512480', 'early', False, False)
    e512c = _recompute_fund(raw['common'], '512480', 'common', False, False)
    e159e = _recompute_fund(raw['early'], '159995', 'early', False, False)
    e159c = _recompute_fund(raw['common'], '159995', 'common', False, False)
    exp_all = e588 + e512e + e512c + e159e + e159c

    with csv_path.open('r', encoding='utf-8-sig', newline='') as f:
        csv_rows = list(csv.DictReader(f))

    if len(csv_rows) != len(exp_all):
        diffs.append({'path': 'events.csv.len', 'expected': len(exp_all), 'actual': len(csv_rows)})
    else:
        for idx, (row, exp) in enumerate(zip(csv_rows, exp_all)):
            tag = f"csv[{idx}]({exp['fund']}/{exp['interval']}/{exp['day']})"
            for k in (
                'fund', 'interval', 'day', 'dedup_status', 'blocked_by_day',
                'vol_status', 't1_dir', 'recover_status', 'share_status', 'outcome_status',
                'comp_main_group', 'comp_sub1_group', 'comp_sub2_group', 'comp_ctrl_group', 'joint_2x2_cell',
            ):
                if row.get(k, '') != exp[k]:
                    diffs.append({'path': f'{tag}.{k}', 'expected': exp[k], 'actual': row.get(k, '')})
            if row.get('vol_flat') != ('1' if exp['vol_flat'] else '0'):
                diffs.append({'path': f'{tag}.vol_flat', 'expected': '1' if exp['vol_flat'] else '0', 'actual': row.get('vol_flat')})
            if row.get('share_flat') != ('1' if exp['share_flat'] else '0'):
                diffs.append({'path': f'{tag}.share_flat', 'expected': '1' if exp['share_flat'] else '0', 'actual': row.get('share_flat')})
            for csv_k, exp_k in (
                ('dd_depth_pct', 'dd_depth'), ('t_ret_pct', 't_ret'), ('t1_ret_pct', 't1_ret'),
                ('vol_med5', 'vol_med5'), ('vol_t1', 'vol_t1'),
                ('target_5d_ret_pct', 'target_5d_ret'), ('target_mdd_5d_pct', 'target_mdd_5d'),
                ('industry_5d_ret_pct', 'industry_5d_ret'), ('rel_industry_5d_pts', 'rel_industry_5d'),
                ('hs300_5d_ret_pct', 'hs300_5d_ret'), ('rel_hs300_5d_pts', 'rel_hs300_5d'),
            ):
                _cmp_f(row.get(csv_k, ''), exp[exp_k], f'{tag}.{csv_k}', diffs)

    summ = json.loads(sum_path.read_text(encoding='utf-8'))
    sel588 = [e for e in e588 if e['selected']]

    # Pool & 2x3 matrix
    _cmp_j(summ['pool_588170']['raw_triggers'], len(e588), 'pool_588170.raw_triggers', diffs)
    _cmp_j(summ['pool_588170']['selected_events'], len(sel588), 'pool_588170.selected_events', diffs)
    _cmp_j(summ['pool_588170']['occupied_events'], len(e588) - len(sel588), 'pool_588170.occupied_events', diffs)
    for vs in ('放量', '未放量'):
        for dr in ('上涨', '平盘', '下跌'):
            sub = [e for e in sel588 if e['vol_status'] == vs and e['t1_dir'] == dr]
            _cmp_j(summ['matrix_2x3']['cells'][vs][dr]['selected'], len(sub), f'matrix_2x3.{vs}.{dr}.selected', diffs)

    # 4 comparisons
    for key, fld in (
        ('vol_up_vs_novol_up', 'comp_main_group'),
        ('vol_up_vs_vol_down', 'comp_sub1_group'),
        ('vol_up_recover_vs_unrecover', 'comp_sub2_group'),
        ('vol_down_vs_novol_down', 'comp_ctrl_group'),
    ):
        ec = _agg_ind_comp(sel588, fld)
        ac = summ['comparisons'][key]
        _cmp_j(ac['rel_industry_spread'], ec['rel_industry_spread'], f'comparisons.{key}.rel_industry_spread', diffs)
        _cmp_j(ac['focus_spread'], ec['focus_spread'], f'comparisons.{key}.focus_spread', diffs)
        for side in ('pos', 'ctrl'):
            for f in ('triggered', 'focus_valid', 'industry_paired_valid', 'up_count', 'beat_industry_count', 'up_and_beat_count', 'focus_median', 'rel_industry_median', 'mdd_median', 'mdd_worst'):
                _cmp_j(ac[side][f], ec[side][f], f'comparisons.{key}.{side}.{f}', diffs)

    # 2x2 joint table
    jpool = [e for e in sel588 if e['vol_status'] in ('放量', '未放量') and e['share_status'] in ('扩份', '未扩份') and e['rel_industry_5d'] is not None]
    _cmp_j(summ['vol_share_2x2']['common_valid_count'], len(jpool), 'vol_share_2x2.common_valid_count', diffs)
    jmeds = {}
    jcnts = {}
    for sh in ('扩份', '未扩份'):
        for vo in ('放量', '未放量'):
            k = f'{sh}_{vo}'
            sub = [e for e in jpool if e['share_status'] == sh and e['vol_status'] == vo]
            jcnts[k] = len(sub)
            jmeds[k] = _med([e['rel_industry_5d'] for e in sub])
            _cmp_j(summ['vol_share_2x2']['cells'][k]['count'], jcnts[k], f'vol_share_2x2.{k}.count', diffs)
            _cmp_j(summ['vol_share_2x2']['cells'][k]['rel_industry_median'], _r2(jmeds[k]), f'vol_share_2x2.{k}.rel_industry_median', diffs)
    spe = (jmeds['扩份_放量'] - jmeds['扩份_未放量']) if (jmeds['扩份_放量'] is not None and jmeds['扩份_未放量'] is not None) else None
    spn = (jmeds['未扩份_放量'] - jmeds['未扩份_未放量']) if (jmeds['未扩份_放量'] is not None and jmeds['未扩份_未放量'] is not None) else None
    did = (spe - spn) if (all(c > 0 for c in jcnts.values()) and spe is not None and spn is not None) else None
    _cmp_j(summ['vol_share_2x2']['vol_spread_in_expand'], _r2(spe), 'vol_share_2x2.vol_spread_in_expand', diffs)
    _cmp_j(summ['vol_share_2x2']['vol_spread_in_noexpand'], _r2(spn), 'vol_share_2x2.vol_spread_in_noexpand', diffs)
    _cmp_j(summ['vol_share_2x2']['did_spread'], _r2(did), 'vol_share_2x2.did_spread', diffs)

    # By year & overlap sensitivity
    for yr in ('2025', '2026'):
        ey = _agg_ind_comp([e for e in sel588 if e['year'] == yr], 'comp_main_group')
        _cmp_j(summ['by_year'][yr]['rel_industry_spread'], ey['rel_industry_spread'], f'by_year.{yr}.rel_industry_spread', diffs)
        _cmp_j(summ['by_year'][yr]['pos']['industry_paired_valid'], ey['pos']['industry_paired_valid'], f'by_year.{yr}.pos.paired', diffs)
        _cmp_j(summ['by_year'][yr]['ctrl']['industry_paired_valid'], ey['ctrl']['industry_paired_valid'], f'by_year.{yr}.ctrl.paired', diffs)

    eov = _agg_ind_comp(e588, 'comp_main_group')
    _cmp_j(summ['overlap_sensitivity']['rel_industry_spread'], eov['rel_industry_spread'], 'overlap_sensitivity.rel_industry_spread', diffs)
    _cmp_j(summ['overlap_sensitivity']['pos']['industry_paired_valid'], eov['pos']['industry_paired_valid'], 'overlap_sensitivity.pos.paired', diffs)
    _cmp_j(summ['overlap_sensitivity']['ctrl']['industry_paired_valid'], eov['ctrl']['industry_paired_valid'], 'overlap_sensitivity.ctrl.paired', diffs)

    # Cross-product HS300 & industry date intersection/union
    prod_map = {
        '588170_common': [e for e in e588 if e['selected']],
        '512480_early': [e for e in e512e if e['selected']],
        '512480_common': [e for e in e512c if e['selected']],
        '159995_early': [e for e in e159e if e['selected']],
        '159995_common': [e for e in e159c if e['selected']],
    }
    hs_res = {}
    for pk, sel_list in prod_map.items():
        ehs = _agg_hs_comp(sel_list)
        hs_res[pk] = ehs
        ap = summ['industry_history']['products'][pk]
        _cmp_j(ap['selected_events'], len(sel_list), f'industry_history.{pk}.selected_events', diffs)
        _cmp_j(ap['main_hs300']['rel_hs300_spread'], ehs['rel_hs300_spread'], f'industry_history.{pk}.rel_hs300_spread', diffs)
        _cmp_j(ap['main_hs300']['pos']['hs300_paired_valid'], ehs['pos']['hs300_paired_valid'], f'industry_history.{pk}.pos.hs300_paired', diffs)
        _cmp_j(ap['main_hs300']['ctrl']['hs300_paired_valid'], ehs['ctrl']['hs300_paired_valid'], f'industry_history.{pk}.ctrl.hs300_paired', diffs)

    for iv_k in ('early', 'common'):
        d512 = {e['day'] for e in prod_map[f'512480_{iv_k}'] if e['rel_hs300_5d'] is not None}
        d159 = {e['day'] for e in prod_map[f'159995_{iv_k}'] if e['rel_hs300_5d'] is not None}
        ov_act = summ['industry_history']['date_overlap'][iv_k]['selected_hs300_valid']
        _cmp_j(ov_act['intersection_days'], sorted(d512 & d159), f'date_overlap.{iv_k}.selected.intersection', diffs)
        _cmp_j(ov_act['union_days'], sorted(d512 | d159), f'date_overlap.{iv_k}.selected.union', diffs)

        m512 = set(hs_res[f'512480_{iv_k}']['pos']['valid_days']) | set(hs_res[f'512480_{iv_k}']['ctrl']['valid_days'])
        m159 = set(hs_res[f'159995_{iv_k}']['pos']['valid_days']) | set(hs_res[f'159995_{iv_k}']['ctrl']['valid_days'])
        ov_m = summ['industry_history']['date_overlap'][iv_k]['main_comp_hs300_valid']
        _cmp_j(ov_m['intersection_days'], sorted(m512 & m159), f'date_overlap.{iv_k}.main.intersection', diffs)
        _cmp_j(ov_m['union_days'], sorted(m512 | m159), f'date_overlap.{iv_k}.main.union', diffs)

    rep = {
        'ok': len(diffs) == 0,
        'diff_count': len(diffs),
        'checked_csv_rows': len(exp_all),
        'diffs': diffs[:100],
    }
    (out_dir / 'audit.json').write_text(
        json.dumps(rep, ensure_ascii=False, indent=2, allow_nan=False) + '\n',
        encoding='utf-8',
    )
    return rep


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='Pure-stdlib independent auditor for Round 5')
    parser.add_argument('--db', type=Path, default=ROOT / 'data/history.sqlite')
    parser.add_argument('--out-dir', type=Path, default=ROOT / 'dist/588170-volume')
    args = parser.parse_args(argv)

    rep = run_audit(args.db, args.out_dir)
    if rep['ok']:
        print(f"AUDIT PASS: 0 diffs across {rep['checked_csv_rows']} rows & summary.json")
        return 0
    print(f"AUDIT FAIL: {rep['diff_count']} diffs (first 5):")
    for d in rep['diffs'][:5]:
        print(f"  - {d}")
    return 1


if __name__ == '__main__':
    sys.exit(main())

"""Round 2 validation: 588170 share-expansion contrast, industry controls, drawdown robustness.

Read-only SQLite (mode=ro), exploratory retrospective review only, no trading signals.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path
from statistics import median

from tools.equipment_study import (
    FIXED_END,
    FIXED_START,
    MIN_SAMPLE,
    _jump_exceeds,
    _pct_change,
    _round2,
    _valid_price,
    evaluate_rule,
    index_comparable,
    max_drawdown,
    run_study,
    window_issue,
)
from tools.observations import direction
from tools.outlook_research import FOCUS, comparable
from tools.paths import DIST, ROOT

EARLY_START = '2021-12-13'
EARLY_END = '2025-04-07'
INDUSTRY_CODES = ('512480', '159995')
ALL_CODES = (FOCUS, '510300', '515980', *INDUSTRY_CODES)

ROUND1_EXPECTED = {
    'consec_2': {'triggered': 50, 'valid': 28, 'up': 14, 'median_ret': -0.03},
    'hs300_up': {'triggered': 50, 'valid': 31, 'up': 11, 'median_ret': -1.19, 'by_year': {'2025': 14, '2026': 17}},
    'dd_10': {'triggered': 36, 'valid': 16, 'up': 11, 'median_ret': 2.76, 'by_year': {'2025': 4, '2026': 12}},
}


def file_sha256(path: Path) -> str | None:
    if not path.exists():
        return None
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(65536), b''):
            h.update(chunk)
    return h.hexdigest()


def load_validation_data(db_path=None, start_day=None, end_day=None):
    """Load sh000300 axis and ETF rows in a single read-only SQLite transaction."""
    path = Path(db_path) if db_path else (ROOT / 'data/history.sqlite')
    uri = path.resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute('BEGIN DEFERRED')
        try:
            clauses = ["symbol='sh000300'"]
            params = []
            if start_day:
                clauses.append('day>=?')
                params.append(start_day)
            if end_day:
                clauses.append('day<=?')
                params.append(end_day)
            sql = f"SELECT day, close FROM daily WHERE {' AND '.join(clauses)} ORDER BY day ASC"
            idx_rows = db.execute(sql, params).fetchall()
            days = [r[0] for r in idx_rows]
            hs300 = [float(r[1]) if _valid_price(r[1]) else None for r in idx_rows]
            rows = {}
            if days:
                d0, d1 = days[0], days[-1]
                for code in ALL_CODES:
                    symbol = ('sh' if code.startswith('5') else 'sz') + code
                    raw = {
                        d: [close, vol, shares]
                        for d, close, vol, shares in db.execute(
                            """SELECT d.day, d.close, d.volume, u.shares
                               FROM daily d
                               LEFT JOIN units u ON u.day = d.day AND u.code = ?
                               WHERE d.symbol = ? AND d.day BETWEEN ? AND ?""",
                            (code, symbol, d0, d1),
                        )
                    }
                    rows[code] = [raw.get(d) for d in days]
            else:
                for code in ALL_CODES:
                    rows[code] = []

            nav_counts = {}
            has_nav = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='unit_nav'"
            ).fetchone()
            for code in (FOCUS, *INDUSTRY_CODES):
                if has_nav:
                    cnt = db.execute(
                        'SELECT COUNT(*) FROM unit_nav WHERE code=? AND nav>0', (code,)
                    ).fetchone()[0]
                    nav_counts[code] = int(cnt)
                else:
                    nav_counts[code] = 0
        finally:
            db.rollback()
    return days, hs300, rows, nav_counts


def slice_window(days, hs300, rows, start_day, end_day):
    """Slice aligned series strictly to [start_day, end_day] without leakage."""
    indices = [i for i, d in enumerate(days) if start_day <= d <= end_day]
    if not indices:
        return [], [], {c: [] for c in rows}
    s, e = indices[0], indices[-1] + 1
    return days[s:e], hs300[s:e], {c: v[s:e] for c, v in rows.items()}


def verify_round1_baseline(days, hs300, rows):
    """Reproduce Round 1 three baseline rows using original functions and rules."""
    study = run_study(days, hs300, rows)
    actual = {}
    diffs = {}
    axis = [days[0] if days else None, days[-1] if days else None, len(days)]
    expected_axis = [FIXED_START, FIXED_END, 414]
    if axis != expected_axis:
        diffs['calendar'] = {'expected': expected_axis, 'actual': axis}
    for key in ('consec_2', 'hs300_up', 'dd_10'):
        h5 = study['conditions'][key]['horizons']['5']
        recs = [r for r in study['conditions'][key]['records_5d'] if r['included']]
        by_year = defaultdict(int)
        for r in recs:
            by_year[str(r['day'])[:4]] += 1
        actual[key] = {
            'triggered': h5['triggered'],
            'valid': h5['valid'],
            'up': h5['up'],
            'median_ret': h5['median_ret'],
            'by_year': dict(sorted(by_year.items())),
        }
        exp = ROUND1_EXPECTED[key]
        for field, exp_val in exp.items():
            if actual[key].get(field) != exp_val:
                diffs.setdefault(key, {})[field] = {
                    'expected': exp_val,
                    'actual': actual[key].get(field),
                }
    return {
        'ok': not diffs,
        'cutoff_day': days[-1] if days else None,
        'trading_days': len(days),
        'actual': actual,
        'diffs': diffs,
        'study': study,
    }


def _dd20_pct(series, i):
    """Drawdown (%) below 20-day rolling peak close inclusive of day i (negative or 0)."""
    if not comparable(series, i - 19, i):
        return None
    peak = max(r[0] for r in series[i - 19:i + 1])
    return 100.0 * (series[i][0] / peak - 1.0)


def classify_up_market_down_etf(days, hs300, series):
    """Classify days where hs300 rose and ETF fell into expanded vs not_expanded.

    Missing shares, non-positive price/shares, or >21% jump are excluded from both groups.
    """
    n = len(days)
    labels = [None] * n
    sub_types = [None] * n
    excluded_trigger = 0
    for i in range(1, n):
        ha, hb = hs300[i - 1], hs300[i]
        if not (_valid_price(ha) and _valid_price(hb) and not _jump_exceeds(ha, hb)):
            continue
        if not (hb > ha):
            continue
        ra, rb = series[i - 1], series[i]
        price_ok = (
            ra is not None and rb is not None
            and _valid_price(ra[0]) and _valid_price(rb[0])
            and not _jump_exceeds(ra[0], rb[0])
        )
        if not price_ok:
            if ra is not None and rb is not None and _valid_price(ra[0]) and _valid_price(rb[0]) and rb[0] < ra[0]:
                excluded_trigger += 1
            continue
        if not (rb[0] < ra[0]):
            continue
        sa, sb = ra[2], rb[2]
        if not (_valid_price(sa) and _valid_price(sb)):
            excluded_trigger += 1
            continue
        if sb > sa:
            labels[i] = True
            sub_types[i] = '扩份'
        elif sb == sa:
            labels[i] = False
            sub_types[i] = '持平'
        else:
            labels[i] = False
            sub_types[i] = '缩份'
    return labels, sub_types, excluded_trigger


def _summarize_validation_records(records):
    valid = [r for r in records if r['included']]
    occupied = sum(1 for r in records if r['status'] == '被占用')
    tail_inc = sum(1 for r in records if r['status'] == '尾部未完成')
    invalid = sum(1 for r in records if r['status'] == '缺数或异常')
    rets = [r['ret'] for r in valid]
    mdds = [r['mdd'] for r in valid]
    ex300 = [r['ex_hs300'] for r in valid if r['ex_hs300'] is not None]
    n_valid = len(valid)
    n_up = sum(1 for x in rets if x > 0)
    return {
        'triggered': len(records),
        'occupied': occupied,
        'invalid_or_jump': invalid,
        'tail_incomplete': tail_inc,
        'valid': n_valid,
        'up': n_up,
        'up_rate': round(100.0 * n_up / n_valid, 1) if n_valid else None,
        'median_ret': _round2(median(rets)) if rets else None,
        'mdd_median': _round2(median(mdds)) if mdds else None,
        'mdd_worst': _round2(min(mdds)) if mdds else None,
        'excess_hs300': _round2(median(ex300)) if ex300 else None,
        'excess_hs300_n': len(ex300),
        'small_sample': n_valid < MIN_SAMPLE,
    }


def _build_event_record(days, hs300, series, i, entry, end, group_name, share_sub):
    prev_p = series[i - 1][0] if i >= 1 and series[i - 1] else None
    cur_p = series[i][0] if series[i] else None
    prev_s = series[i - 1][2] if i >= 1 and series[i - 1] else None
    cur_s = series[i][2] if series[i] else None
    etf_chg = _pct_change(prev_p, cur_p)
    share_chg = _pct_change(prev_s, cur_s)
    hs_chg = _pct_change(hs300[i - 1], hs300[i]) if i >= 1 else None
    dd20 = _dd20_pct(series, i)
    return {
        'idx': i,
        'entry_idx': entry,
        'end_idx': end,
        'day': days[i],
        'group': group_name,
        'share_sub': share_sub,
        'close_t': round(cur_p, 4) if _valid_price(cur_p) else None,
        'close_prev': round(prev_p, 4) if _valid_price(prev_p) else None,
        'etf_chg': etf_chg,
        'shares_t': round(cur_s, 2) if _valid_price(cur_s) else None,
        'shares_prev': round(prev_s, 2) if _valid_price(prev_s) else None,
        'share_chg': _round2(share_chg),
        'hs300_chg': hs_chg,
        'dd20': dd20,
        'start': days[entry] if entry < len(days) else None,
        'end': days[end] if end < len(days) else None,
        'included': False,
        'status': '',
        'reason': '',
        'blocked_by_day': None,
        'blocked_by_group': None,
        'ret': None,
        'mdd': None,
        'ex_hs300': None,
        'r512480': None,
        'r159995': None,
        'ex_512480': None,
        'ex_159995': None,
        'ex_eq_industry': None,
    }


def _populate_outcome(rec, hs300, series, entry, end, peers=None):
    ret = 100.0 * (series[end][0] / series[entry][0] - 1.0)
    mdd = max_drawdown(series, entry, end)
    ex300 = None
    if index_comparable(hs300, entry, end):
        ex300 = ret - 100.0 * (hs300[end] / hs300[entry] - 1.0)
    rec.update(
        included=True,
        status='入选',
        reason='入选',
        ret=ret,
        mdd=mdd,
        ex_hs300=ex300,
    )
    if peers:
        r512 = None
        if '512480' in peers and comparable(peers['512480'], entry, end):
            s = peers['512480']
            r512 = 100.0 * (s[end][0] / s[entry][0] - 1.0)
            rec['r512480'] = r512
            rec['ex_512480'] = ret - r512
        r159 = None
        if '159995' in peers and comparable(peers['159995'], entry, end):
            s = peers['159995']
            r159 = 100.0 * (s[end][0] / s[entry][0] - 1.0)
            rec['r159995'] = r159
            rec['ex_159995'] = ret - r159
        if r512 is not None and r159 is not None:
            rec['ex_eq_industry'] = ret - 0.5 * (r512 + r159)


def run_two_group_contrast(
    days,
    hs300,
    series,
    labels,
    sub_types,
    horizon=5,
    lag=1,
    dedup='independent',
    lock_before_future=True,
    peers=None,
):
    """Run expanded vs not_expanded contrast with explicit lock-before-future clock."""
    exp_records = []
    non_records = []

    def classify_issue(issue):
        return '尾部未完成' if issue == '尾部未走满' else '缺数或异常'

    if dedup == 'shared':
        last_exit = -1
        occupier = None
        for i, flag in enumerate(labels):
            if flag is None:
                continue
            gname = '扩份组' if flag else '未扩份组'
            entry, end = i + lag, i + lag + horizon
            rec = _build_event_record(days, hs300, series, i, entry, end, gname, sub_types[i])
            target = exp_records if flag else non_records
            if i < last_exit:
                rec['status'] = '被占用'
                rec['reason'] = f"被 {occupier[0]}({occupier[1]}) 窗口占用至 {occupier[2]}"
                rec['blocked_by_day'] = occupier[0]
                rec['blocked_by_group'] = occupier[1]
                target.append(rec)
                continue
            issue = window_issue(series, i, end, days)
            if lock_before_future:
                last_exit = end
                occupier = (days[i], gname, days[end] if end < len(days) else f'T+{lag + horizon}')
            if issue is not None:
                rec['status'] = classify_issue(issue)
                rec['reason'] = f'先锁窗后不可用: {issue}' if lock_before_future else f'排除: {issue}'
                target.append(rec)
                continue
            _populate_outcome(rec, hs300, series, entry, end, peers=peers)
            target.append(rec)
            if not lock_before_future:
                last_exit = end
                occupier = (days[i], gname, days[end])
    else:
        for flag, gname, target in ((True, '扩份组', exp_records), (False, '未扩份组', non_records)):
            last_exit = -1
            occupier = None
            for i, val in enumerate(labels):
                if val is not flag:
                    continue
                entry, end = i + lag, i + lag + horizon
                rec = _build_event_record(days, hs300, series, i, entry, end, gname, sub_types[i])
                if dedup == 'independent' and i < last_exit:
                    rec['status'] = '被占用'
                    rec['reason'] = f"被 {occupier[0]}({occupier[1]}) 窗口占用至 {occupier[2]}"
                    rec['blocked_by_day'] = occupier[0]
                    rec['blocked_by_group'] = occupier[1]
                    target.append(rec)
                    continue
                issue = window_issue(series, i, end, days)
                if dedup == 'independent' and lock_before_future:
                    last_exit = end
                    occupier = (days[i], gname, days[end] if end < len(days) else f'T+{lag + horizon}')
                if issue is not None:
                    rec['status'] = classify_issue(issue)
                    rec['reason'] = f'先锁窗后不可用: {issue}' if (dedup == 'independent' and lock_before_future) else f'排除: {issue}'
                    target.append(rec)
                    continue
                _populate_outcome(rec, hs300, series, entry, end, peers=peers)
                target.append(rec)
                if dedup == 'independent' and not lock_before_future:
                    last_exit = end
                    occupier = (days[i], gname, days[end])

    exp_sum = _summarize_validation_records(exp_records)
    non_sum = _summarize_validation_records(non_records)
    valid_exp = [r for r in exp_records if r['included']]
    valid_non = [r for r in non_records if r['included']]
    # Keep unrounded returns through subtraction and median calculation.
    spread = (
        _round2(median(r['ret'] for r in valid_exp) - median(r['ret'] for r in valid_non))
        if valid_exp and valid_non else None
    )
    overlap_pairs = 0
    for a in valid_exp:
        for b in valid_non:
            if a['entry_idx'] < b['end_idx'] and b['entry_idx'] < a['end_idx']:
                overlap_pairs += 1

    return {
        'expanded': exp_sum,
        'not_expanded': non_sum,
        'median_spread_pct': spread,
        'cross_group_overlap_pairs': overlap_pairs,
        'expanded_records': exp_records,
        'not_expanded_records': non_records,
    }


def _starting_point_medians(records):
    valid = [r for r in records if r['included']]
    etfs = [r['etf_chg'] for r in valid if r['etf_chg'] is not None]
    hs = [r['hs300_chg'] for r in valid if r['hs300_chg'] is not None]
    dds = [r['dd20'] for r in valid if r['dd20'] is not None]
    return {
        'n': len(valid),
        'etf_chg_med': _round2(median(etfs)) if etfs else None,
        'hs300_chg_med': _round2(median(hs)) if hs else None,
        'dd20_med': _round2(median(dds)) if dds else None,
    }


def match_similar_drop(expanded_records, not_expanded_records, max_gap=1.0):
    """Pre-specified 1-to-1 matching on T-day ETF drop without future leakage or reuse."""
    valid_cases = [r for r in expanded_records if r['included']]
    valid_ctrls = [r for r in not_expanded_records if r['included']]
    used = set()
    pairs = []

    for c in valid_cases:
        year = str(c['day'])[:4]
        eligible_time = [
            ctrl for ctrl in valid_ctrls
            if ctrl['idx'] not in used
            and str(ctrl['day'])[:4] == year
            and ctrl['idx'] < c['idx']
            and ctrl['end_idx'] <= c['idx']
            and ctrl['etf_chg'] is not None
            and c['etf_chg'] is not None
        ]
        within_gap = [
            ctrl for ctrl in eligible_time
            if abs(ctrl['etf_chg'] - c['etf_chg']) <= max_gap + 1e-12
        ]
        if not within_gap:
            reason = '无同年更早且已完结的未复用对照' if not eligible_time else f'同年已完结对照跌幅差均超过 {max_gap:g} 个百分点'
            pairs.append({
                'case_day': c['day'],
                'case_etf_chg': c['etf_chg'],
                'case_start': c['start'],
                'case_end': c['end'],
                'case_ret': c['ret'],
                'matched': False,
                'unmatched_reason': reason,
                'ctrl_day': None,
                'ctrl_etf_chg': None,
                'drop_gap': None,
                'ctrl_start': None,
                'ctrl_end': None,
                'ctrl_ret': None,
                'diff_ret': None,
            })
            continue
        chosen = min(within_gap, key=lambda x: (round(abs(x['etf_chg'] - c['etf_chg']), 9), -x['idx']))
        used.add(chosen['idx'])
        pairs.append({
            'case_day': c['day'],
            'case_etf_chg': c['etf_chg'],
            'case_start': c['start'],
            'case_end': c['end'],
            'case_ret': c['ret'],
            'matched': True,
            'unmatched_reason': '',
            'ctrl_day': chosen['day'],
            'ctrl_etf_chg': chosen['etf_chg'],
            'drop_gap': abs(chosen['etf_chg'] - c['etf_chg']),
            'ctrl_start': chosen['start'],
            'ctrl_end': chosen['end'],
            'ctrl_ret': chosen['ret'],
            'diff_ret': c['ret'] - chosen['ret'],
        })

    matched_rows = [p for p in pairs if p['matched']]
    return {
        'total_cases': len(valid_cases),
        'matched_count': len(matched_rows),
        'unmatched_count': len(pairs) - len(matched_rows),
        'insufficient': len(matched_rows) < MIN_SAMPLE,
        'case_median_ret': _round2(median([p['case_ret'] for p in matched_rows])) if matched_rows else None,
        'ctrl_median_ret': _round2(median([p['ctrl_ret'] for p in matched_rows])) if matched_rows else None,
        'pair_diff_median': _round2(median([p['diff_ret'] for p in matched_rows])) if matched_rows else None,
        'pairs': pairs,
    }


def summarize_same_day_industry(records):
    valid = [r for r in records if r['included']]
    f_rets = [r['ret'] for r in valid]
    r512 = [r['r512480'] for r in valid if r['r512480'] is not None]
    r159 = [r['r159995'] for r in valid if r['r159995'] is not None]
    ex512 = [r['ex_512480'] for r in valid if r['ex_512480'] is not None]
    ex159 = [r['ex_159995'] for r in valid if r['ex_159995'] is not None]
    ex_eq = [r['ex_eq_industry'] for r in valid if r['ex_eq_industry'] is not None]
    return {
        'focus_n': len(valid),
        'focus_median': _round2(median(f_rets)) if f_rets else None,
        'r512480_n': len(r512),
        'r512480_median': _round2(median(r512)) if r512 else None,
        'r159995_n': len(r159),
        'r159995_median': _round2(median(r159)) if r159 else None,
        'excess_512480': _round2(median(ex512)) if ex512 else None,
        'excess_159995': _round2(median(ex159)) if ex159 else None,
        'excess_eq_mean': _round2(median(ex_eq)) if ex_eq else None,
        'excess_eq_mean_n': len(ex_eq),
    }


def run_industry_period(days, hs300, rows):
    """Run 512480 and 159995 independently on the exact same period without crossing boundary."""
    funds = {}
    trigger_days = {'expanded': {}, 'not_expanded': {}}
    for code in INDUSTRY_CODES:
        series = rows[code]
        labels, subs, excl = classify_up_market_down_etf(days, hs300, series)
        res = run_two_group_contrast(
            days, hs300, series, labels, subs,
            horizon=5, lag=1, dedup='independent', lock_before_future=True,
        )
        funds[code] = {
            'expanded': res['expanded'],
            'not_expanded': res['not_expanded'],
            'median_spread_pct': res['median_spread_pct'],
            'cross_group_overlap_pairs': res['cross_group_overlap_pairs'],
            'excluded_trigger': excl,
            'expanded_records': res['expanded_records'],
            'not_expanded_records': res['not_expanded_records'],
        }
        trigger_days['expanded'][code] = {days[i] for i, v in enumerate(labels) if v is True}
        trigger_days['not_expanded'][code] = {days[i] for i, v in enumerate(labels) if v is False}

    overlap_stats = {}
    for g in ('expanded', 'not_expanded'):
        a = trigger_days[g]['512480']
        b = trigger_days[g]['159995']
        overlap_stats[g] = {
            'days_512480': len(a),
            'days_159995': len(b),
            'both_days': len(a & b),
            'union_days': len(a | b),
        }
    return {'funds': funds, 'overlap_stats': overlap_stats}


def _quarter_of(day_str):
    y = str(day_str)[:4]
    m = int(str(day_str)[5:7])
    return f'{y}-Q{(m - 1) // 3 + 1}'


def _sign(val):
    if val is None:
        return None
    if val > 0:
        return 1
    if val < 0:
        return -1
    return 0


def run_drawdown_sensitivity(days, hs300, rows):
    """Nested (>=5%, >=10%, >=15%) and mutually exclusive ([5,10), [10,15), >=15%) drawdown study."""
    focus = rows[FOCUS]
    n = len(days)
    dirs = [None] + [direction(focus[i - 1], focus[i]) for i in range(1, n)]

    nested_labels = {'≥5%': [None] * n, '≥10%': [None] * n, '≥15%': [None] * n}
    excl_labels = {'[5%,10%)': [None] * n, '[10%,15%)': [None] * n, '>=15%': [None] * n}

    for i in range(n):
        if dirs[i] != '-+':
            continue
        if not comparable(focus, i - 19, i):
            continue
        peak = max(r[0] for r in focus[i - 19:i + 1])
        p = focus[i][0]
        ge5 = 100 * p <= 95 * peak
        ge10 = 100 * p <= 90 * peak
        ge15 = 100 * p <= 85 * peak
        nested_labels['≥5%'][i] = ge5
        nested_labels['≥10%'][i] = ge10
        nested_labels['≥15%'][i] = ge15
        excl_labels['[5%,10%)'][i] = ge5 and not ge10
        excl_labels['[10%,15%)'][i] = ge10 and not ge15
        excl_labels['>=15%'][i] = ge15

    nested = {}
    dd10_records = []
    for key, out_key in (('≥5%', '>=5%'), ('≥10%', '>=10%'), ('≥15%', '>=15%')):
        res = evaluate_rule(
            days, rows, nested_labels[key], horizon=5, lag=1,
            dedup='independent', lock_before_future=False, hs300=hs300,
        )
        nested[out_key] = res['case']
        if out_key == '>=10%':
            for r in res['case_records']:
                idx = r['idx']
                dd10_records.append({
                    'idx': idx,
                    'day': r['day'],
                    'group': '回撤≥10%',
                    'share_sub': '扩份',
                    'close_t': focus[idx][0],
                    'close_prev': focus[idx - 1][0],
                    'shares_t': focus[idx][2],
                    'shares_prev': focus[idx - 1][2],
                    'etf_chg': r['price_chg'],
                    'share_chg': r['share_chg'],
                    'hs300_chg': _round2(_pct_change(hs300[idx - 1], hs300[idx])) if idx >= 1 else None,
                    'dd20': _round2(_dd20_pct(focus, idx)),
                    'start': r['start'],
                    'end': r['end'],
                    'included': r['included'],
                    'status': '入选' if r['included'] else ('被占用' if r['blocked_by_day'] else '排除'),
                    'reason': r['reason'],
                    'blocked_by_day': r['blocked_by_day'],
                    'ret': (100 * (focus[idx + 6][0] / focus[idx + 1][0] - 1)
                            if r['included'] else None),
                    'mdd': r['mdd'],
                    'ex_hs300': r['ex_hs300'],
                })

    exclusive = {}
    for key in ('[5%,10%)', '[10%,15%)', '>=15%'):
        res = evaluate_rule(
            days, rows, excl_labels[key], horizon=5, lag=1,
            dedup='independent', lock_before_future=False, hs300=hs300,
        )
        exclusive[key] = res['case']

    valid_dd10 = [r for r in dd10_records if r['included']]
    base_med = median(r['ret'] for r in valid_dd10) if valid_dd10 else None
    base_sign = _sign(base_med)

    by_year = defaultdict(list)
    by_q = defaultdict(list)
    for r in valid_dd10:
        by_year[str(r['day'])[:4]].append(r['ret'])
        by_q[_quarter_of(r['day'])].append(r['ret'])

    years_out = [
        {
            'year': y,
            'count': len(vals),
            'up': sum(1 for x in vals if x > 0),
            'median_ret': _round2(median(vals)),
        }
        for y, vals in sorted(by_year.items())
    ]

    quarters_out = []
    for q, vals in sorted(by_q.items()):
        rem = [r['ret'] for r in valid_dd10 if _quarter_of(r['day']) != q]
        loqo_med = median(rem) if rem else None
        quarters_out.append({
            'quarter': q,
            'count': len(vals),
            'up': sum(1 for x in vals if x > 0),
            'median_ret': _round2(median(vals)),
            'loqo_remaining': len(rem),
            'loqo_median_ret': _round2(loqo_med),
            'sign_kept': (_sign(loqo_med) == base_sign) if (loqo_med is not None and base_sign is not None) else False,
        })

    loqo_sign_stable = bool(quarters_out) and all(q['sign_kept'] for q in quarters_out)
    counterexamples = [r for r in valid_dd10 if r['ret'] < 0]
    return {
        'nested': nested,
        'exclusive': exclusive,
        'by_year': years_out,
        'quarters': quarters_out,
        'loqo_sign_stable': loqo_sign_stable,
        'dd10_records': dd10_records,
        'counterexamples': counterexamples,
    }


def run_validation(days, hs300, rows, nav_counts=None):
    """Execute complete Round 2 validation from aligned full-history arrays."""
    f_days, f_hs300, f_rows = slice_window(days, hs300, rows, FIXED_START, FIXED_END)
    e_days, e_hs300, e_rows = slice_window(days, hs300, rows, EARLY_START, EARLY_END)

    baseline = verify_round1_baseline(f_days, f_hs300, f_rows)
    focus = f_rows[FOCUS]
    labels, subs, excl_trigger = classify_up_market_down_etf(f_days, f_hs300, focus)
    peers = {c: f_rows[c] for c in INDUSTRY_CODES if c in f_rows}

    modes = {
        'primary': run_two_group_contrast(
            f_days, f_hs300, focus, labels, subs,
            horizon=5, lag=1, dedup='independent', lock_before_future=True, peers=peers,
        ),
        'shared': run_two_group_contrast(
            f_days, f_hs300, focus, labels, subs,
            horizon=5, lag=1, dedup='shared', lock_before_future=True, peers=peers,
        ),
        'overlap': run_two_group_contrast(
            f_days, f_hs300, focus, labels, subs,
            horizon=5, lag=1, dedup='overlap', lock_before_future=False, peers=peers,
        ),
        'lag2': run_two_group_contrast(
            f_days, f_hs300, focus, labels, subs,
            horizon=5, lag=2, dedup='independent', lock_before_future=True, peers=peers,
        ),
    }

    primary = modes['primary']
    starting_points = {
        'expanded': _starting_point_medians(primary['expanded_records']),
        'not_expanded': _starting_point_medians(primary['not_expanded_records']),
    }
    matched_drop = match_similar_drop(primary['expanded_records'], primary['not_expanded_records'], max_gap=1.0)

    same_day_ind = {
        'expanded': summarize_same_day_industry(primary['expanded_records']),
        'not_expanded': summarize_same_day_industry(primary['not_expanded_records']),
    }
    industry_periods = {
        'early': run_industry_period(e_days, e_hs300, e_rows),
        'common': run_industry_period(f_days, f_hs300, f_rows),
    }
    drawdown = run_drawdown_sensitivity(f_days, f_hs300, f_rows)

    return {
        'meta': {
            'fixed_start': FIXED_START,
            'fixed_end': FIXED_END,
            'fixed_days': len(f_days),
            'early_start': EARLY_START,
            'early_end': EARLY_END,
            'early_days': len(e_days),
            'nav_counts': nav_counts or {},
        },
        'baseline': {k: v for k, v in baseline.items() if k != 'study'},
        'main': {
            'share_subcounts': {
                'expanded': sum(1 for x in subs if x == '扩份'),
                'flat': sum(1 for x in subs if x == '持平'),
                'shrink': sum(1 for x in subs if x == '缩份'),
                'excluded_trigger': excl_trigger,
            },
            'modes': modes,
            'starting_points': starting_points,
            'matched_drop': matched_drop,
        },
        'industry': {
            'same_day': same_day_ind,
            'periods': industry_periods,
        },
        'drawdown': drawdown,
    }


def _csv_number(value):
    return round(value, 8) if value is not None else None


def render_events_csv(result):
    """Render UTF-8 BOM CSV of all validation events without double CRLF on Windows."""
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator='\n')
    writer.writerow([
        '标的', '区间', '条件', '取样方式', '触发日', '状态', '排除或占用原因', '占用来源',
        '起算日', '终点日', 'T日收盘', 'T-1日收盘', 'T日涨跌%', 'T日份额', 'T-1日份额',
        'T日份额变化%', '份额细分', 'T日沪深300涨跌%', 'T日近20日回撤%', '5日收益%',
        '滚动最大回撤%', '超额沪深300(点)', '同期512480收益%', '同期159995收益%',
        '超额512480(点)', '超额159995(点)', '超额等权行业(点)',
    ])

    def emit(code, period, mode_name, recs):
        for r in recs:
            writer.writerow([
                code, period, r.get('group', ''), mode_name, r['day'], r.get('status', ''),
                r.get('reason', ''), r.get('blocked_by_day') or '',
                r.get('start') or '', r.get('end') or '',
                r.get('close_t'), r.get('close_prev'), _csv_number(r.get('etf_chg')),
                r.get('shares_t'), r.get('shares_prev'), r.get('share_chg'),
                r.get('share_sub') or '', _csv_number(r.get('hs300_chg')), _csv_number(r.get('dd20')),
                _csv_number(r.get('ret')), _csv_number(r.get('mdd')), _csv_number(r.get('ex_hs300')),
                _csv_number(r.get('r512480')), _csv_number(r.get('r159995')),
                _csv_number(r.get('ex_512480')), _csv_number(r.get('ex_159995')),
                _csv_number(r.get('ex_eq_industry')),
            ])

    for mk, m in result['main']['modes'].items():
        emit(FOCUS, 'common', mk, m['expanded_records'])
        emit(FOCUS, 'common', mk, m['not_expanded_records'])

    for pkey in ('early', 'common'):
        for code in INDUSTRY_CODES:
            f = result['industry']['periods'][pkey]['funds'][code]
            emit(code, pkey, 'primary', f['expanded_records'])
            emit(code, pkey, 'primary', f['not_expanded_records'])

    emit(FOCUS, 'common', 'round1_independent', result['drawdown']['dd10_records'])
    return '\ufeff' + buf.getvalue()


def render_pairs_csv(result):
    """Render UTF-8 BOM CSV of matched-drop pairs without double CRLF on Windows."""
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator='\n')
    writer.writerow([
        '扩份触发日', '扩份T日涨跌%', '扩份起算日', '扩份终点日', '扩份5日收益%',
        '匹配状态', '未匹配原因', '对照未扩份日', '对照T日涨跌%', '跌幅差(点)',
        '对照起算日', '对照终点日', '对照5日收益%', '配对收益差(扩份减对照,点)',
    ])
    for p in result['main']['matched_drop']['pairs']:
        writer.writerow([
            p['case_day'], _csv_number(p['case_etf_chg']), p['case_start'] or '', p['case_end'] or '', _csv_number(p['case_ret']),
            '匹配成功' if p['matched'] else '未匹配', p['unmatched_reason'],
            p['ctrl_day'] or '', _csv_number(p['ctrl_etf_chg']), _csv_number(p['drop_gap']),
            p['ctrl_start'] or '', p['ctrl_end'] or '', _csv_number(p['ctrl_ret']), _csv_number(p['diff_ret']),
        ])
    return '\ufeff' + buf.getvalue()


def render_validation_html(result, template_path=None):
    tpl = Path(template_path) if template_path else (Path(__file__).resolve().parent / 'equipment_validation.html')
    blob = (
        json.dumps(result, ensure_ascii=False, allow_nan=False, separators=(',', ':'))
        .replace('<', r'\u003c')
        .replace('\u2028', r'\u2028')
        .replace('\u2029', r'\u2029')
    )
    return tpl.read_text('utf8').replace('@DATA', blob)


def render_validation_readme(result, digests=None):
    b = result['baseline']
    m = result['main']['modes']['primary']
    mp = result['main']['matched_drop']
    sd = result['industry']['same_day']
    dd = result['drawdown']

    def _f(v, u=''):
        return '—' if v is None else f'{v:+.2f}{u}'

    lines = [
        '# 观潮｜588170 行业对照与稳健性验证报告（第二轮）',
        '',
        f"- **数据区间**：588170 固定区间 `{result['meta']['fixed_start']}` 至 `{result['meta']['fixed_end']}`（{result['meta']['fixed_days']} 日）；行业早期区间 `{result['meta']['early_start']}` 至 `{result['meta']['early_end']}`（{result['meta']['early_days']} 日）。",
        f"- **数据口径**：SQLite 只读事务（`mode=ro`），基准为沪深 300 指数 `sh000300`，未复权，单日绝对跳变 >21% 排除；`unit_nav` 有效记录数 `{result['meta']['nav_counts']}`。",
        '- **性质边界**：两项问题均源自第一轮已看过的历史样本，属于探索性复核，非独立样本外验证；不构成交易信号、因果推断或买方主体认定。',
        '',
        '## 一、第一轮基线复现校验',
        '',
        f"- 回归状态：**`{'通过' if b['ok'] else '未通过（停止给出方向性结论）'}`**（数据截止日 `{b['cutoff_day']}`）",
    ]
    if not b['ok']:
        lines.append(f"- 差异明细：`{json.dumps(b['diffs'], ensure_ascii=False)}`")
    else:
        lines.extend([
            '',
            '主对照按 T+1 收盘到 T+6 收盘计算收益，即（终点收盘价 ÷ 起算收盘价 − 1）× 100%。'
            '两组收益各取中位数后相减。配对和行业比较则先逐笔相减，再取中位数。差值单位为百分点，计算后再保留两位小数。',
            '',
            '| 取样方法 | 扩份有效数 | 未扩份有效数 | 中位数差（百分点） |',
            '|---|---:|---:|---:|',
        ])
        for key, title in [('primary', '各组分别去重'), ('shared', '共同去重'),
                           ('overlap', '允许重叠'), ('lag2', 'T+2 到 T+7，重新去重')]:
            mode = result['main']['modes'][key]
            lines.append(f"| {title} | {mode['expanded']['valid']} | {mode['not_expanded']['valid']} | {_f(mode['median_spread_pct'])} |")
        st = result['main']['starting_points']
        lag = result['main']['modes']['lag2']['median_spread_pct']
        reversed_sign = lag is not None and m['median_spread_pct'] is not None and lag * m['median_spread_pct'] < 0
        lines.extend([
            '',
            ('延后一日起算后，组间差值方向反转。' if reversed_sign else '')
            + '重新去重会同时改变持有窗口和入选样本，无法单独识别起算日的影响。',
            '',
            f"在主对照中，扩份组和未扩份组触发日的近 20 日回撤中位数分别为 {_f(st['expanded']['dd20_med'], '%')} 和 {_f(st['not_expanded']['dd20_med'], '%')}。"
            '按单日跌幅配对并未控制此前的回撤深度。',
        ])

    lines.extend([
        '',
        '## 二、主对照：大盘上涨且 588170 下跌时，扩份 vs 未扩份（主视图：各组先锁后审，T+1 至 T+6）',
        '',
        '| 分组 | 触发 | 占用 | 缺数/异常 | 尾未满 | 有效 | 上涨(比例) | 收益中位 | 回撤中位/最差 | 超额沪深300(n) |',
        '|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|',
        f"| 扩份组 | {m['expanded']['triggered']} | {m['expanded']['occupied']} | {m['expanded']['invalid_or_jump']} | {m['expanded']['tail_incomplete']} | {m['expanded']['valid']} | {m['expanded']['up']}/{m['expanded']['valid']} ({m['expanded']['up_rate']}%) | {_f(m['expanded']['median_ret'],'%')} | {_f(m['expanded']['mdd_median'],'%')} / {_f(m['expanded']['mdd_worst'],'%')} | {_f(m['expanded']['excess_hs300'],'点')} ({m['expanded']['excess_hs300_n']}) |",
        f"| 未扩份组 | {m['not_expanded']['triggered']} | {m['not_expanded']['occupied']} | {m['not_expanded']['invalid_or_jump']} | {m['not_expanded']['tail_incomplete']} | {m['not_expanded']['valid']} | {m['not_expanded']['up']}/{m['not_expanded']['valid']} ({m['not_expanded']['up_rate']}%) | {_f(m['not_expanded']['median_ret'],'%')} | {_f(m['not_expanded']['mdd_median'],'%')} / {_f(m['not_expanded']['mdd_worst'],'%')} | {_f(m['not_expanded']['excess_hs300'],'点')} ({m['not_expanded']['excess_hs300_n']}) |",
        '',
        f"- **扩份组减未扩份组收益中位数差**：`{_f(m['median_spread_pct'], ' 个百分点')}`；跨组收益窗口重叠对数：`{m['cross_group_overlap_pairs']}`。",
        f"- **未扩份组细分**：持平 `{result['main']['share_subcounts']['flat']}` 次、缩份 `{result['main']['share_subcounts']['shrink']}` 次；因缺份额/跳价未归组 `{result['main']['share_subcounts']['excluded_trigger']}` 次。",
        f"- **相近跌幅配对（同年、更早、已完结、跌幅差 ≤1pct、不复用）**：成功 `{mp['matched_count']}` 对、未匹配 `{mp['unmatched_count']}` 次，配对收益差中位数 `{_f(mp['pair_diff_median'], ' 点')}`{'（配对不足 20 对，不足以判断）' if mp['insufficient'] else ''}。",
        '',
        '## 三、行业对照摘要（512480 半导体、159995 芯片）',
        '',
        f"- 588170 主视图扩份日相对等权行业差中位数：`{_f(sd['expanded']['excess_eq_mean'], ' 点')}`（n={sd['expanded']['excess_eq_mean_n']}）；未扩份日：`{_f(sd['not_expanded']['excess_eq_mean'], ' 点')}`（n={sd['not_expanded']['excess_eq_mean_n']}）。",
        '- 两只半导体 ETF 在早期区间（2021-12-13 至 2025-04-07，窗口不越界）与共同区间（2025-04-08 至 2026-12-17）的独立运行结果、同日重合数与去重日期数见 `index.html` 与 `events.csv`。',
        '',
        '## 四、深度回撤敏感性摘要（588170 价跌扩份日）',
        '',
        f"- 嵌套阈值：`≥5%` {_f(dd['nested']['>=5%']['median_ret'],'%')} (n={dd['nested']['>=5%']['valid']})、`≥10%` {_f(dd['nested']['>=10%']['median_ret'],'%')} (n={dd['nested']['>=10%']['valid']})、`≥15%` {_f(dd['nested']['>=15%']['median_ret'],'%')} (n={dd['nested']['>=15%']['valid']})。",
        f"- 互斥区间：`[5%,10%)` {_f(dd['exclusive']['[5%,10%)']['median_ret'],'%')} (n={dd['exclusive']['[5%,10%)']['valid']})、`[10%,15%)` {_f(dd['exclusive']['[10%,15%)']['median_ret'],'%')} (n={dd['exclusive']['[10%,15%)']['valid']})、`≥15%` {_f(dd['exclusive']['>=15%']['median_ret'],'%')} (n={dd['exclusive']['>=15%']['valid']})。",
        f"- 原 `≥10%` 逐季剔除检验：共 `{len(dd['quarters'])}` 个季度有事件，逐季剔除后中位数符号是否全部保持：`{'是' if dd['loqo_sign_stable'] else '否'}`；下跌反例共 `{len(dd['counterexamples'])}` 次。",
        '',
        '## 五、证据限制与尚未验证事项',
        '',
        '1. 无真实历史份额公告时戳，无法证明 `T+1` 或 `T+2` 收盘时当时已能取得交易所份额。',
        '2. 净值记录覆盖情况见数据口径。未复权价格不能当作分红再投收益。',
        '3. 本轮所有检验均基于第一轮已看过的历史样本，属于探索性复核，需未来新样本前瞻观察。',
        '',
        '## 六、本地复现命令',
        '',
        '```powershell',
        "$env:PYTHONPATH='.deps'",
        "$env:PYTHONIOENCODING='utf-8'",
        'python -B -m tools.equipment_validation',
        'python -B -m unittest discover -s tests',
        'python -B -m tools.verify_trial',
        '```',
    ])
    if digests:
        lines.extend([
            '',
            '## 七、只读文件摘要核对',
            '',
            f"- 本次历史库的 SHA-256 为 `{digests['history_sha256']}`。",
            f"- 核对结果：`{'全部一致' if digests['unchanged'] else '发现变化'}`",
        ])
    return '\n'.join(lines) + '\n'


def generate_validation_bundle(out_dir=None, db_path=None, template_path=None):
    """Run validation read-only and emit dist/588170-validation/ artifacts."""
    out = Path(out_dir) if out_dir else (DIST / '588170-validation')
    out.mkdir(parents=True, exist_ok=True)

    watch_files = [
        Path(db_path) if db_path else (ROOT / 'data/history.sqlite'),
        ROOT / 'data/research.sqlite',
        DIST / 'guanchao-app.html',
    ]
    before = {str(p): file_sha256(p) for p in watch_files}

    days, hs300, rows, nav_counts = load_validation_data(db_path=db_path, start_day=EARLY_START, end_day=FIXED_END)
    result = run_validation(days, hs300, rows, nav_counts=nav_counts)

    (out / 'index.html').write_text(
        render_validation_html(result, template_path=template_path), encoding='utf8', newline='\n'
    )
    (out / 'events.csv').write_text(render_events_csv(result), encoding='utf8', newline='')
    (out / 'pairs.csv').write_text(render_pairs_csv(result), encoding='utf8', newline='')

    after = {str(p): file_sha256(p) for p in watch_files}
    digests = {'unchanged': before == after, 'before': before, 'after': after,
               'history_sha256': before[str(watch_files[0])]}
    (out / 'README.md').write_text(
        render_validation_readme(result, digests=digests), encoding='utf8', newline='\n'
    )
    if not digests['unchanged']:
        raise RuntimeError('Read-only source file digest changed during validation run')

    return {
        'out_dir': str(out),
        'baseline_ok': result['baseline']['ok'],
        'baseline_diffs': result['baseline']['diffs'],
        'digests_unchanged': digests['unchanged'],
        'primary_spread_pct': result['main']['modes']['primary']['median_spread_pct'],
        'matched_pairs': result['main']['matched_drop']['matched_count'],
        'loqo_sign_stable': result['drawdown']['loqo_sign_stable'],
    }


if __name__ == '__main__':
    print(json.dumps(generate_validation_bundle(), ensure_ascii=False, indent=2))

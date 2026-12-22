"""Round 3 exploratory study: 588170 deep-drawdown rebound, industry relative return,
two-condition matching, and entry-lag decomposition.

Read-only SQLite (mode=ro), retrospective exploratory description only, no trading signals.
"""
from __future__ import annotations

import csv
import io
import json
from collections import defaultdict
from decimal import Decimal
from fractions import Fraction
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
    index_comparable,
    max_drawdown,
    run_study,
    window_issue,
)
from tools.equipment_validation import (
    INDUSTRY_CODES,
    file_sha256,
    load_validation_data,
    run_drawdown_sensitivity,
    run_validation,
)
from tools.outlook_research import FOCUS, comparable
from tools.paths import DIST, ROOT

ROUND3_BASELINE_EXPECTED = {
    'calendar': [FIXED_START, FIXED_END, 414],
    'dd_10': {
        'triggered': 36,
        'valid': 16,
        'up': 11,
        'median_ret': 2.76,
        'by_year': {'2025': 4, '2026': 12},
        'neg_example_day': '2026-10-16',
        'neg_example_ret': -11.77,
    },
    'dd_15': {
        'valid': 7,
        'median_ret': -0.78,
    },
    'r2_t1': {
        'expanded_valid': 31,
        'not_expanded_valid': 10,
        'median_spread_pct': -1.80,
    },
    'r2_t2': {
        'expanded_valid': 27,
        'not_expanded_valid': 10,
        'median_spread_pct': 0.20,
    },
}

SMALL_SAMPLE_NOTE = '样本不足，无法判断是否稳定'


def _fmt8(val) -> str:
    """Format numeric value to 8 decimal places without premature upstream rounding."""
    if val is None:
        return ''
    return f'{float(val):.8f}'


def _dec(val) -> Decimal:
    return Decimal(str(val))


def _is_dd_ge(close_t: float, peak_20: float, threshold_pct: int) -> bool:
    """Exact decimal boundary check: D = 100 * (1 - close_t / peak_20) >= threshold_pct."""
    return _dec(close_t) * Decimal(100) <= _dec(peak_20) * Decimal(100 - threshold_pct)


def _window_return(series, entry: int, end: int):
    """Return unrounded 5d return (%) if series[entry..end] has no missing/invalid/jump."""
    if series is None or entry < 0 or end >= len(series):
        return None
    if window_issue(series, entry, end) is not None:
        return None
    p0 = series[entry][0]
    p1 = series[end][0]
    return 100.0 * (p1 / p0 - 1.0)


def _hs300_return(hs300, entry: int, end: int):
    """Return unrounded index return (%) if hs300[entry..end] is valid and jump-free."""
    if hs300 is None or entry < 0 or end >= len(hs300):
        return None
    if not index_comparable(hs300, entry, end):
        return None
    return 100.0 * (hs300[end] / hs300[entry] - 1.0)


def _prior_5d_industry(rows, idx: int):
    """Compute pre-trigger T-5 to T close returns for 512480, 159995, and their equal-weight mean."""
    if idx < 5:
        return None, None, None
    r512 = _window_return(rows.get('512480'), idx - 5, idx)
    r159 = _window_return(rows.get('159995'), idx - 5, idx)
    ind = (r512 + r159) / 2.0 if (r512 is not None and r159 is not None) else None
    return r512, r159, ind


def _quadrant_label(focus_ret, rel_ind):
    if focus_ret is None or rel_ind is None:
        return '行业缺失'
    if focus_ret > 0 and rel_ind > 0:
        return '上涨且跑赢'
    if focus_ret > 0 and rel_ind <= 0:
        return '上涨但落后'
    if focus_ret <= 0 and rel_ind > 0:
        return '未涨但跑赢'
    return '未涨且落后'


def _median_raw(vals):
    return float(median(vals)) if vals else None


def _count_cross_group_overlaps(exp_records, not_records):
    """Count pairs of valid events across groups whose [entry_idx, end_idx] windows overlap."""
    e_valid = [r for r in exp_records if r['included']]
    n_valid = [r for r in not_records if r['included']]
    cnt = 0
    for a in e_valid:
        for b in n_valid:
            if max(a['entry_idx'], b['entry_idx']) < min(a['end_idx'], b['end_idx']):
                cnt += 1
    return cnt


def verify_round3_baselines(days, hs300, rows, validation_csv_path=None):
    """Verify Round 1 dd_10/dd_15 and Round 2 T+1/T+2 regression baselines using original code."""
    study = run_study(days, hs300, rows)
    drawdown = run_drawdown_sensitivity(days, hs300, rows)
    val = run_validation(days, hs300, rows)

    diffs = {}
    axis = [days[0] if days else None, days[-1] if days else None, len(days)]
    if axis != ROUND3_BASELINE_EXPECTED['calendar']:
        diffs['calendar'] = {'expected': ROUND3_BASELINE_EXPECTED['calendar'], 'actual': axis}

    # 1. Round 1 dd_10
    dd10_h5 = study['conditions']['dd_10']['horizons']['5']
    dd10_all = study['conditions']['dd_10']['records_5d']
    dd10_inc = [r for r in dd10_all if r['included']]
    by_year = defaultdict(int)
    for r in dd10_inc:
        by_year[str(r['day'])[:4]] += 1
    dd10_dates_study = [r['day'] for r in dd10_inc]
    dd10_dates_drawdown = [r['day'] for r in drawdown['dd10_records'] if r['included']]

    neg_day = ROUND3_BASELINE_EXPECTED['dd_10']['neg_example_day']
    neg_rec = next((r for r in dd10_inc if r['day'] == neg_day), None)
    neg_ret_2dp = None
    if neg_rec is not None:
        idx = neg_rec['idx']
        raw_neg = _window_return(rows[FOCUS], idx + 1, idx + 6)
        neg_ret_2dp = _round2(raw_neg)

    actual_dd10 = {
        'triggered': dd10_h5['triggered'],
        'valid': dd10_h5['valid'],
        'up': dd10_h5['up'],
        'median_ret': dd10_h5['median_ret'],
        'by_year': dict(sorted(by_year.items())),
        'neg_example_present': neg_rec is not None,
        'neg_example_ret': neg_ret_2dp,
        'dates': dd10_dates_study,
        'drawdown_dates_match': dd10_dates_study == dd10_dates_drawdown,
    }
    exp10 = ROUND3_BASELINE_EXPECTED['dd_10']
    for k in ('triggered', 'valid', 'up', 'median_ret', 'by_year'):
        if actual_dd10[k] != exp10[k]:
            diffs.setdefault('dd_10', {})[k] = {'expected': exp10[k], 'actual': actual_dd10[k]}
    if not actual_dd10['drawdown_dates_match']:
        diffs.setdefault('dd_10', {})['drawdown_dates'] = {
            'expected': dd10_dates_study,
            'actual': dd10_dates_drawdown,
        }
    if neg_rec is None or neg_ret_2dp is None or abs(neg_ret_2dp - exp10['neg_example_ret']) > 0.01:
        diffs.setdefault('dd_10', {})['neg_example'] = {
            'expected': {'day': neg_day, 'ret': exp10['neg_example_ret']},
            'actual': {'day': neg_day, 'present': neg_rec is not None, 'ret': neg_ret_2dp},
        }

    # Optional cross-check with local dist/588170-validation/events.csv
    csv_check = {'present': False, 'matched': None, 'csv_dates': [], 'diff_dates': []}
    if validation_csv_path is not None:
        p = Path(validation_csv_path)
        if p.exists():
            csv_check['present'] = True
            csv_dates = []
            with p.open('r', encoding='utf-8-sig', newline='') as f:
                reader = csv.DictReader(f)
                required = {'标的', '取样方式', '状态', '触发日'}
                missing = required.difference(reader.fieldnames or ())
                if missing:
                    diffs.setdefault('dd_10', {})['missing_csv_columns'] = sorted(missing)
                else:
                    for row in reader:
                        if (row['标的'] == FOCUS and row['取样方式'] == 'round1_independent'
                                and row['状态'] == '入选'):
                            csv_dates.append(row['触发日'])
            csv_check['csv_dates'] = csv_dates
            csv_check['matched'] = (csv_dates == dd10_dates_study)
            if not csv_check['matched']:
                csv_check['diff_dates'] = sorted(set(csv_dates) ^ set(dd10_dates_study))
                diffs.setdefault('dd_10', {})['validation_csv_dates'] = {
                    'expected': dd10_dates_study,
                    'actual': csv_dates,
                }

    # 2. dd_15 (independent dedup)
    dd15_stats = drawdown['nested']['>=15%']
    actual_dd15 = {'valid': dd15_stats['valid'], 'median_ret': dd15_stats['median_ret']}
    for k in ('valid', 'median_ret'):
        if actual_dd15[k] != ROUND3_BASELINE_EXPECTED['dd_15'][k]:
            diffs.setdefault('dd_15', {})[k] = {
                'expected': ROUND3_BASELINE_EXPECTED['dd_15'][k],
                'actual': actual_dd15[k],
            }

    # 3. Round 2 T+1 and T+2 regression
    r2_p = val['main']['modes']['primary']
    actual_r2_t1 = {
        'expanded_valid': r2_p['expanded']['valid'],
        'not_expanded_valid': r2_p['not_expanded']['valid'],
        'median_spread_pct': r2_p['median_spread_pct'],
    }
    for k, ev in ROUND3_BASELINE_EXPECTED['r2_t1'].items():
        if actual_r2_t1[k] != ev:
            diffs.setdefault('r2_t1', {})[k] = {'expected': ev, 'actual': actual_r2_t1[k]}

    r2_l2 = val['main']['modes']['lag2']
    actual_r2_t2 = {
        'expanded_valid': r2_l2['expanded']['valid'],
        'not_expanded_valid': r2_l2['not_expanded']['valid'],
        'median_spread_pct': r2_l2['median_spread_pct'],
    }
    for k, ev in ROUND3_BASELINE_EXPECTED['r2_t2'].items():
        if actual_r2_t2[k] != ev:
            diffs.setdefault('r2_t2', {})[k] = {'expected': ev, 'actual': actual_r2_t2[k]}

    return {
        'ok': not diffs,
        'cutoff_day': days[-1] if days else None,
        'trading_days': len(days),
        'actual': {
            'calendar': axis,
            'dd_10': actual_dd10,
            'dd_15': actual_dd15,
            'r2_t1': actual_r2_t1,
            'r2_t2': actual_r2_t2,
            'validation_csv': csv_check,
        },
        'diffs': diffs,
        'dd10_all_records': dd10_all,
        'dd10_inc_records': dd10_inc,
    }


def analyze_part_a(days, hs300, rows, dd10_inc_records):
    """Part A: Event-by-event industry decomposition on the frozen Round 1 dd_10 dates."""
    focus = rows[FOCUS]
    s512 = rows.get('512480')
    s159 = rows.get('159995')

    events = []
    for rec in dd10_inc_records:
        idx = rec['idx']
        entry = idx + 1
        end = idx + 6
        peak_20 = max(focus[k][0] for k in range(idx - 19, idx + 1)) if idx >= 19 and comparable(focus, idx - 19, idx) else None
        close_prev = focus[idx - 1][0] if idx >= 1 and focus[idx - 1] else None
        close_t = focus[idx][0] if focus[idx] else None
        shares_prev = focus[idx - 1][2] if idx >= 1 and focus[idx - 1] else None
        shares_t = focus[idx][2] if focus[idx] else None
        dd_depth = 100.0 * (1.0 - close_t / peak_20) if (peak_20 and close_t) else None
        etf_chg = _pct_change(close_prev, close_t)
        share_chg = _pct_change(shares_prev, shares_t)
        p512, p159, p_ind = _prior_5d_industry(rows, idx)

        f_ret = _window_return(focus, entry, end)
        f_mdd = max_drawdown(focus, entry, end) if f_ret is not None else None
        r512 = _window_return(s512, entry, end)
        r159 = _window_return(s159, entry, end)
        r300 = _hs300_return(hs300, entry, end)
        ind_ret = (r512 + r159) / 2.0 if (r512 is not None and r159 is not None) else None
        rel_ind = (f_ret - ind_ret) if (f_ret is not None and ind_ret is not None) else None
        rel_512 = (f_ret - r512) if (f_ret is not None and r512 is not None) else None
        rel_159 = (f_ret - r159) if (f_ret is not None and r159 is not None) else None
        rel_300 = (f_ret - r300) if (f_ret is not None and r300 is not None) else None

        events.append({
            'idx': idx,
            'day': days[idx],
            'year': days[idx][:4],
            'entry_idx': entry,
            'end_idx': end,
            'entry_day': days[entry],
            'end_day': days[end],
            'close_prev': close_prev,
            'close_t': close_t,
            'etf_chg': etf_chg,
            'peak_20': peak_20,
            'dd_depth': dd_depth,
            'dd_bucket': '>=15%' if (peak_20 and close_t and _is_dd_ge(close_t, peak_20, 15)) else '[10%,15%)',
            'shares_prev': shares_prev,
            'shares_t': shares_t,
            'share_chg': share_chg,
            'prior_5d_512480': p512,
            'prior_5d_159995': p159,
            'prior_5d_ind': p_ind,
            'focus_entry_close': focus[entry][0] if focus[entry] else None,
            'focus_end_close': focus[end][0] if focus[end] else None,
            'focus_ret': f_ret,
            'focus_mdd': f_mdd,
            'etf512480_entry_close': s512[entry][0] if s512 and s512[entry] else None,
            'etf512480_end_close': s512[end][0] if s512 and s512[end] else None,
            'etf512480_ret': r512,
            'etf159995_entry_close': s159[entry][0] if s159 and s159[entry] else None,
            'etf159995_end_close': s159[end][0] if s159 and s159[end] else None,
            'etf159995_ret': r159,
            'hs300_entry_close': hs300[entry] if hs300 else None,
            'hs300_end_close': hs300[end] if hs300 else None,
            'hs300_ret': r300,
            'industry_ret': ind_ret,
            'rel_industry': rel_ind,
            'rel_512480': rel_512,
            'rel_159995': rel_159,
            'rel_hs300': rel_300,
            'quadrant': _quadrant_label(f_ret, rel_ind),
        })

    f_rets = [e['focus_ret'] for e in events if e['focus_ret'] is not None]
    r512s = [e['etf512480_ret'] for e in events if e['etf512480_ret'] is not None]
    r159s = [e['etf159995_ret'] for e in events if e['etf159995_ret'] is not None]
    r300s = [e['hs300_ret'] for e in events if e['hs300_ret'] is not None]
    ind_rets = [e['industry_ret'] for e in events if e['industry_ret'] is not None]
    rel_inds = [e['rel_industry'] for e in events if e['rel_industry'] is not None]
    rel_512s = [e['rel_512480'] for e in events if e['rel_512480'] is not None]
    rel_159s = [e['rel_159995'] for e in events if e['rel_159995'] is not None]
    rel_300s = [e['rel_hs300'] for e in events if e['rel_hs300'] is not None]

    paired = [e for e in events if e['focus_ret'] is not None and e['rel_industry'] is not None]
    grid = {
        'up_and_beat': sum(1 for e in paired if e['focus_ret'] > 0 and e['rel_industry'] > 0),
        'up_and_lag': sum(1 for e in paired if e['focus_ret'] > 0 and e['rel_industry'] <= 0),
        'not_up_and_beat': sum(1 for e in paired if e['focus_ret'] <= 0 and e['rel_industry'] > 0),
        'not_up_and_lag': sum(1 for e in paired if e['focus_ret'] <= 0 and e['rel_industry'] <= 0),
    }
    focus_flat = sum(1 for e in events if e['focus_ret'] == 0)
    rel_tie = sum(1 for e in paired if e['rel_industry'] == 0)
    missing_ind = len(events) - len(paired)

    down_counterexamples = [e for e in events if e['focus_ret'] is not None and e['focus_ret'] <= 0]
    up_but_lag = [e for e in paired if e['focus_ret'] > 0 and e['rel_industry'] <= 0]

    return {
        'total_events': len(events),
        'focus_valid': len(f_rets),
        'industry_paired_valid': len(paired),
        'industry_missing': missing_ind,
        'focus_up': sum(1 for x in f_rets if x > 0),
        'focus_flat': focus_flat,
        'beat_industry': sum(1 for x in rel_inds if x > 0),
        'rel_tie': rel_tie,
        'grid': grid,
        'focus_median_raw': _median_raw(f_rets),
        'focus_median': _round2(_median_raw(f_rets)),
        'etf512480_median_raw': _median_raw(r512s),
        'etf512480_median': _round2(_median_raw(r512s)),
        'etf159995_median_raw': _median_raw(r159s),
        'etf159995_median': _round2(_median_raw(r159s)),
        'hs300_median_raw': _median_raw(r300s),
        'hs300_median': _round2(_median_raw(r300s)),
        'industry_median_raw': _median_raw(ind_rets),
        'industry_median': _round2(_median_raw(ind_rets)),
        'rel_industry_median_raw': _median_raw(rel_inds),
        'rel_industry_median': _round2(_median_raw(rel_inds)),
        'rel_512480_median_raw': _median_raw(rel_512s),
        'rel_512480_median': _round2(_median_raw(rel_512s)),
        'rel_512480_n': len(rel_512s),
        'rel_159995_median_raw': _median_raw(rel_159s),
        'rel_159995_median': _round2(_median_raw(rel_159s)),
        'rel_159995_n': len(rel_159s),
        'rel_hs300_median_raw': _median_raw(rel_300s),
        'rel_hs300_median': _round2(_median_raw(rel_300s)),
        'rel_hs300_n': len(rel_300s),
        'down_counterexamples': down_counterexamples,
        'up_but_lag_events': up_but_lag,
        'events': events,
    }


def classify_deep_drawdown(days, focus):
    """Classify deep-drawdown (D >= 10%) & T-day down days into expanded vs not_expanded.

    No HS300-up or 2-day-streak filter. Exact Decimal boundary for 10% and 15%.
    Missing or non-positive shares are excluded and recorded separately.
    """
    n = len(days)
    triggers = []
    excluded_share = []
    for i in range(19, n):
        if not comparable(focus, i - 19, i):
            continue
        p_prev = focus[i - 1][0]
        p_cur = focus[i][0]
        if not (p_cur < p_prev):
            continue
        peak_20 = max(focus[k][0] for k in range(i - 19, i + 1))
        if not _is_dd_ge(p_cur, peak_20, 10):
            continue
        dd_depth = 100.0 * (1.0 - p_cur / peak_20)
        dd_bucket = '>=15%' if _is_dd_ge(p_cur, peak_20, 15) else '[10%,15%)'
        etf_chg = 100.0 * (p_cur / p_prev - 1.0)
        t_drop = -etf_chg  # positive percentage drop on T day

        s_prev = focus[i - 1][2]
        s_cur = focus[i][2]
        base_info = {
            'idx': i,
            'day': days[i],
            'year': days[i][:4],
            'close_prev': p_prev,
            'close_t': p_cur,
            'etf_chg': etf_chg,
            't_drop': t_drop,
            'peak_20': peak_20,
            'dd_depth': dd_depth,
            'dd_bucket': dd_bucket,
            'shares_prev': s_prev,
            'shares_t': s_cur,
            'share_chg': _pct_change(s_prev, s_cur),
        }
        if not (_valid_price(s_prev) and _valid_price(s_cur)):
            base_info['group'] = 'excluded_share'
            base_info['share_sub'] = '缺失或非正'
            base_info['reason'] = '份额缺失或非正'
            excluded_share.append(base_info)
            continue

        if s_cur > s_prev:
            base_info['group'] = 'expanded'
            base_info['share_sub'] = '扩份'
        elif s_cur == s_prev:
            base_info['group'] = 'not_expanded'
            base_info['share_sub'] = '持平'
        else:
            base_info['group'] = 'not_expanded'
            base_info['share_sub'] = '缩份'
        triggers.append(base_info)

    return triggers, excluded_share


def _evaluate_window_for_trigger(days, hs300, rows, trig, lag: int = 1, horizon: int = 5):
    """Evaluate focus, industry, and HS300 outcomes for a trigger at [i+lag, i+lag+horizon]."""
    focus = rows[FOCUS]
    s512 = rows.get('512480')
    s159 = rows.get('159995')
    n = len(days)
    idx = trig['idx']
    entry = idx + lag
    end = entry + horizon

    p512, p159, p_ind = _prior_5d_industry(rows, idx)
    if p_ind is None:
        prior_bucket = '缺失'
    elif p_ind > 0:
        prior_bucket = '走强(>0%)'
    else:
        prior_bucket = '走弱或持平(<=0%)'

    rec = dict(trig)
    rec.update({
        'entry_idx': entry,
        'end_idx': end,
        'entry_day': days[entry] if entry < n else '',
        'end_day': days[end] if end < n else '',
        'prior_5d_512480': p512,
        'prior_5d_159995': p159,
        'prior_5d_ind': p_ind,
        'prior_ind_bucket': prior_bucket,
        'included': False,
        'status': '',
        'blocked_by_day': '',
        'reason': '',
        'focus_entry_close': focus[entry][0] if entry < n and focus[entry] else None,
        'focus_end_close': focus[end][0] if end < n and focus[end] else None,
        'focus_ret': None,
        'focus_mdd': None,
        'etf512480_entry_close': s512[entry][0] if s512 and entry < n and s512[entry] else None,
        'etf512480_end_close': s512[end][0] if s512 and end < n and s512[end] else None,
        'etf512480_ret': None,
        'etf159995_entry_close': s159[entry][0] if s159 and entry < n and s159[entry] else None,
        'etf159995_end_close': s159[end][0] if s159 and end < n and s159[end] else None,
        'etf159995_ret': None,
        'hs300_entry_close': hs300[entry] if hs300 and entry < n else None,
        'hs300_end_close': hs300[end] if hs300 and end < n else None,
        'hs300_ret': None,
        'industry_ret': None,
        'rel_industry': None,
        'rel_512480': None,
        'rel_159995': None,
        'rel_hs300': None,
        'quadrant': '',
    })

    if end >= n:
        rec['status'] = '尾部未完成'
        rec['reason'] = '尾部交易日不足'
        return rec

    f_issue = window_issue(focus, idx, end)
    if f_issue is not None:
        rec['status'] = '缺数或异常'
        rec['reason'] = f_issue
        return rec

    f_ret = 100.0 * (focus[end][0] / focus[entry][0] - 1.0)
    f_mdd = max_drawdown(focus, entry, end)
    r512 = _window_return(s512, entry, end)
    r159 = _window_return(s159, entry, end)
    r300 = _hs300_return(hs300, entry, end)
    ind_ret = (r512 + r159) / 2.0 if (r512 is not None and r159 is not None) else None
    rel_ind = (f_ret - ind_ret) if ind_ret is not None else None
    rel_512 = (f_ret - r512) if r512 is not None else None
    rel_159 = (f_ret - r159) if r159 is not None else None
    rel_300 = (f_ret - r300) if r300 is not None else None

    rec.update({
        'included': True,
        'status': '入选',
        'focus_ret': f_ret,
        'focus_mdd': f_mdd,
        'etf512480_ret': r512,
        'etf159995_ret': r159,
        'hs300_ret': r300,
        'industry_ret': ind_ret,
        'rel_industry': rel_ind,
        'rel_512480': rel_512,
        'rel_159995': rel_159,
        'rel_hs300': rel_300,
        'quadrant': _quadrant_label(f_ret, rel_ind),
    })
    return rec


def _summarize_rebound_group(records):
    """Compute full Part B / Part D summary metrics for a list of trigger records."""
    valid = [r for r in records if r['included']]
    selected = [r for r in records if r['status'] != '被占用']
    occupied = sum(1 for r in records if r['status'] == '被占用')
    invalid = sum(1 for r in records if r['status'] == '缺数或异常')
    tail_inc = sum(1 for r in records if r['status'] == '尾部未完成')

    f_rets = [r['focus_ret'] for r in valid if r['focus_ret'] is not None]
    mdds = [r['focus_mdd'] for r in valid if r['focus_mdd'] is not None]
    paired = [r for r in valid if r['rel_industry'] is not None]
    rel_inds = [r['rel_industry'] for r in paired]
    ind_rets = [r['industry_ret'] for r in paired]

    t_drops = [r['etf_chg'] for r in valid if r['etf_chg'] is not None]
    dd_depths = [r['dd_depth'] for r in valid if r['dd_depth'] is not None]
    prior_inds = [r['prior_5d_ind'] for r in valid if r['prior_5d_ind'] is not None]

    sub_counts = defaultdict(int)
    sub_valid_counts = defaultdict(int)
    for r in records:
        sub_counts[r['share_sub']] += 1
        if r['included']:
            sub_valid_counts[r['share_sub']] += 1

    f_med_raw = _median_raw(f_rets)
    rel_med_raw = _median_raw(rel_inds)
    ind_med_raw = _median_raw(ind_rets)
    mdd_med_raw = _median_raw(mdds)
    mdd_worst_raw = min(mdds) if mdds else None

    return {
        'triggered': len(records),
        'selected_before_future': len(selected),
        'occupied': occupied,
        'invalid_or_jump': invalid,
        'tail_incomplete': tail_inc,
        'focus_valid': len(valid),
        'industry_paired_valid': len(paired),
        'up_count': sum(1 for x in f_rets if x > 0),
        'focus_flat_count': sum(1 for x in f_rets if x == 0),
        'beat_industry_count': sum(1 for x in rel_inds if x > 0),
        'rel_tie_count': sum(1 for x in rel_inds if x == 0),
        'focus_median_raw': f_med_raw,
        'focus_median_ret': _round2(f_med_raw),
        'industry_median_raw': ind_med_raw,
        'industry_median_ret': _round2(ind_med_raw),
        'rel_industry_median_raw': rel_med_raw,
        'rel_industry_median': _round2(rel_med_raw),
        'mdd_median_raw': mdd_med_raw,
        'mdd_median': _round2(mdd_med_raw),
        'mdd_worst_raw': mdd_worst_raw,
        'mdd_worst': _round2(mdd_worst_raw),
        't_chg_median_raw': _median_raw(t_drops),
        't_chg_median': _round2(_median_raw(t_drops)),
        'dd_depth_median_raw': _median_raw(dd_depths),
        'dd_depth_median': _round2(_median_raw(dd_depths)),
        'prior_5d_ind_median_raw': _median_raw(prior_inds),
        'prior_5d_ind_median': _round2(_median_raw(prior_inds)),
        'prior_5d_ind_n': len(prior_inds),
        'share_sub_triggered': dict(sub_counts),
        'share_sub_valid': dict(sub_valid_counts),
        'small_sample': len(paired) < MIN_SAMPLE,
    }


def run_rebound_contrast(days, hs300, rows, triggers, dedup: str = 'independent', lag: int = 1, horizon: int = 5):
    """Run lock-before-future contrast for expanded vs not_expanded triggers.

    dedup='independent': separate lock clock per group.
    dedup='shared': single lock clock shared across both groups.
    """
    exp_records = []
    not_records = []
    if dedup == 'independent':
        locks = {'expanded': (-1, ''), 'not_expanded': (-1, '')}
    elif dedup == 'shared':
        shared_lock = [-1, '']
    else:
        raise ValueError(f'Unknown dedup mode: {dedup}')

    for trig in triggers:
        g = trig['group']
        idx = trig['idx']
        if dedup == 'independent':
            locked_until, locked_by = locks[g]
        else:
            locked_until, locked_by = shared_lock[0], shared_lock[1]

        if idx < locked_until:
            rec = _evaluate_window_for_trigger(days, hs300, rows, trig, lag=lag, horizon=horizon)
            rec.update({
                'included': False,
                'status': '被占用',
                'blocked_by_day': locked_by,
                'reason': f'被 {locked_by} 锁窗占用',
                'focus_ret': None,
                'focus_mdd': None,
                'etf512480_ret': None,
                'etf159995_ret': None,
                'hs300_ret': None,
                'industry_ret': None,
                'rel_industry': None,
                'rel_512480': None,
                'rel_159995': None,
                'rel_hs300': None,
                'quadrant': '',
            })
        else:
            new_until = idx + lag + horizon
            if dedup == 'independent':
                locks[g] = (new_until, trig['day'])
            else:
                shared_lock[0] = new_until
                shared_lock[1] = trig['day']
            rec = _evaluate_window_for_trigger(days, hs300, rows, trig, lag=lag, horizon=horizon)

        if g == 'expanded':
            exp_records.append(rec)
        else:
            not_records.append(rec)

    exp_sum = _summarize_rebound_group(exp_records)
    not_sum = _summarize_rebound_group(not_records)

    rel_spread_raw = None
    if exp_sum['rel_industry_median_raw'] is not None and not_sum['rel_industry_median_raw'] is not None:
        rel_spread_raw = exp_sum['rel_industry_median_raw'] - not_sum['rel_industry_median_raw']

    abs_spread_raw = None
    if exp_sum['focus_median_raw'] is not None and not_sum['focus_median_raw'] is not None:
        abs_spread_raw = exp_sum['focus_median_raw'] - not_sum['focus_median_raw']

    insufficient = (
        exp_sum['industry_paired_valid'] < MIN_SAMPLE
        or not_sum['industry_paired_valid'] < MIN_SAMPLE
    )

    return {
        'dedup': dedup,
        'lag': lag,
        'horizon': horizon,
        'expanded': exp_sum,
        'not_expanded': not_sum,
        'rel_industry_spread_raw': rel_spread_raw,
        'rel_industry_spread': _round2(rel_spread_raw),
        'focus_spread_raw': abs_spread_raw,
        'focus_spread': _round2(abs_spread_raw),
        'insufficient': insufficient,
        'insufficient_note': SMALL_SAMPLE_NOTE if insufficient else '',
        'cross_group_overlap_pairs': _count_cross_group_overlaps(exp_records, not_records),
        'expanded_records': exp_records,
        'not_expanded_records': not_records,
    }


def compare_vs_orig16(orig16_events, part_b_exp_records, dd10_all_records):
    """Compare Part B primary expanded valid dates against frozen Part A 16 dates."""
    orig_map = {e['day']: e for e in orig16_events}
    orig_all_map = {r['day']: r for r in dd10_all_records}
    b_map = {r['day']: r for r in part_b_exp_records}
    b_valid_days = {r['day'] for r in part_b_exp_records if r['included']}
    orig_days = set(orig_map.keys())

    added = []
    for d in sorted(b_valid_days - orig_days):
        r_orig = orig_all_map.get(d)
        if r_orig is None:
            reason = '原口径未触发（如原算法未命中或边界差异）'
        elif r_orig.get('blocked_by_day'):
            reason = f"原口径先审未来被 {r_orig['blocked_by_day']} 占用；先锁后审下因前序锁窗位置变化得以入选"
        else:
            reason = f"原口径排除（{r_orig.get('reason', '')}）"
        added.append({'day': d, 'reason': reason})

    dropped = []
    for d in sorted(orig_days - b_valid_days):
        r_b = b_map.get(d)
        if r_b is None:
            reason = '新口径未触发'
        elif r_b['status'] == '被占用':
            blocker = b_map.get(r_b['blocked_by_day'])
            b_status = blocker['status'] if blocker else ''
            reason = f"先锁后审被 {r_b['blocked_by_day']}（{b_status}）锁窗占用；原口径因先审未来跳过无效窗口才选中"
        else:
            reason = f"新口径状态：{r_b['status']}（{r_b['reason']}）"
        dropped.append({'day': d, 'reason': reason})

    return {
        'orig16_count': len(orig_days),
        'part_b_valid_count': len(b_valid_days),
        'intersection_days': sorted(orig_days & b_valid_days),
        'intersection_count': len(orig_days & b_valid_days),
        'added': added,
        'dropped': dropped,
    }


def _matching_distances(case, ctrl):
    # Compare exact ratios so an inclusive limit or a tie survives float conversion.
    def depth(record, ref, fallback):
        if record.get(ref) and record.get('close_t'):
            return 100 * (1 - Fraction(str(record['close_t'])) / Fraction(str(record[ref])))
        return Fraction(str(record[fallback]))

    return tuple(abs(depth(case, ref, key) - depth(ctrl, ref, key))
                 for ref, key in (('peak_20', 'dd_depth'), ('close_prev', 't_drop')))


def run_two_condition_matching(exp_records, not_records, max_dd_gap: float = 2.0, max_drop_gap: float = 1.0):
    """Part C: Single pre-specified 2-condition matching (no look-ahead, no reuse, no relaxation).

    Iterates Part B lock-before-future SELECTED expanded triggers chronologically.
    Never inspects future outcomes of either case or control during match selection.
    Locks matched control immediately, then checks outcomes without replacement.
    """
    selected_cases = sorted(
        [r for r in exp_records if r['status'] != '被占用'],
        key=lambda r: r['idx'],
    )
    selected_ctrls = sorted(
        [r for r in not_records if r['status'] != '被占用'],
        key=lambda r: r['idx'],
    )

    used_ctrl_days = set()
    pairs = []

    for c in selected_cases:
        c_year = c['day'][:4]
        same_year_completed = [
            ctrl for ctrl in selected_ctrls
            if ctrl['day'][:4] == c_year
            and ctrl['idx'] < c['idx']
            and ctrl['end_idx'] <= c['idx']
        ]
        if not same_year_completed:
            pairs.append({
                'case_day': c['day'],
                'year': c_year,
                'case_dd_depth': c['dd_depth'],
                'case_t_drop': c['t_drop'],
                'case_status': c['status'],
                'matched': False,
                'abs_valid': False,
                'ind_valid': False,
                'failure_reason': '找不到同年已完结对照',
                'ctrl_day': '',
                'ctrl_dd_depth': None,
                'ctrl_t_drop': None,
                'ctrl_end_day': '',
                'ctrl_status': '',
                'dd_gap': None,
                'drop_gap': None,
                'case_focus_ret': c['focus_ret'],
                'case_industry_ret': c['industry_ret'],
                'case_rel_industry': c['rel_industry'],
                'ctrl_focus_ret': None,
                'ctrl_industry_ret': None,
                'ctrl_rel_industry': None,
                'pair_abs_diff': None,
                'pair_ind_diff': None,
            })
            continue

        gaps = {ctrl['day']: _matching_distances(c, ctrl) for ctrl in same_year_completed}
        within_tol = [
            ctrl for ctrl in same_year_completed
            if gaps[ctrl['day']][0] <= Fraction(str(max_dd_gap))
            and gaps[ctrl['day']][1] <= Fraction(str(max_drop_gap))
        ]
        if not within_tol:
            pairs.append({
                'case_day': c['day'],
                'year': c_year,
                'case_dd_depth': c['dd_depth'],
                'case_t_drop': c['t_drop'],
                'case_status': c['status'],
                'matched': False,
                'abs_valid': False,
                'ind_valid': False,
                'failure_reason': '超出限差',
                'ctrl_day': '',
                'ctrl_dd_depth': None,
                'ctrl_t_drop': None,
                'ctrl_end_day': '',
                'ctrl_status': '',
                'dd_gap': None,
                'drop_gap': None,
                'case_focus_ret': c['focus_ret'],
                'case_industry_ret': c['industry_ret'],
                'case_rel_industry': c['rel_industry'],
                'ctrl_focus_ret': None,
                'ctrl_industry_ret': None,
                'ctrl_rel_industry': None,
                'pair_abs_diff': None,
                'pair_ind_diff': None,
            })
            continue

        unused = [ctrl for ctrl in within_tol if ctrl['day'] not in used_ctrl_days]
        if not unused:
            pairs.append({
                'case_day': c['day'],
                'year': c_year,
                'case_dd_depth': c['dd_depth'],
                'case_t_drop': c['t_drop'],
                'case_status': c['status'],
                'matched': False,
                'abs_valid': False,
                'ind_valid': False,
                'failure_reason': '已被使用',
                'ctrl_day': '',
                'ctrl_dd_depth': None,
                'ctrl_t_drop': None,
                'ctrl_end_day': '',
                'ctrl_status': '',
                'dd_gap': None,
                'drop_gap': None,
                'case_focus_ret': c['focus_ret'],
                'case_industry_ret': c['industry_ret'],
                'case_rel_industry': c['rel_industry'],
                'ctrl_focus_ret': None,
                'ctrl_industry_ret': None,
                'ctrl_rel_industry': None,
                'pair_abs_diff': None,
                'pair_ind_diff': None,
            })
            continue

        unused.sort(key=lambda ctrl: (*gaps[ctrl['day']], -ctrl['idx']))
        chosen = unused[0]
        used_ctrl_days.add(chosen['day'])

        dd_gap = abs(chosen['dd_depth'] - c['dd_depth'])
        drop_gap = abs(chosen['t_drop'] - c['t_drop'])
        abs_valid = (c['focus_ret'] is not None and chosen['focus_ret'] is not None)
        ind_valid = (c['rel_industry'] is not None and chosen['rel_industry'] is not None)
        pair_abs_diff = (c['focus_ret'] - chosen['focus_ret']) if abs_valid else None
        pair_ind_diff = (c['rel_industry'] - chosen['rel_industry']) if ind_valid else None

        missing_parts = []
        if c['focus_ret'] is None:
            missing_parts.append(f"扩份日设备结果缺失({c['status']})")
        elif c['rel_industry'] is None:
            missing_parts.append('扩份日行业结果缺失')
        if chosen['focus_ret'] is None:
            missing_parts.append(f"对照日设备结果缺失({chosen['status']})")
        elif chosen['rel_industry'] is None:
            missing_parts.append('对照日行业结果缺失')
        fail_reason = ('结果缺失：' + '；'.join(missing_parts)) if missing_parts else ''

        pairs.append({
            'case_day': c['day'],
            'year': c_year,
            'case_dd_depth': c['dd_depth'],
            'case_t_drop': c['t_drop'],
            'case_status': c['status'],
            'matched': True,
            'abs_valid': abs_valid,
            'ind_valid': ind_valid,
            'failure_reason': fail_reason,
            'ctrl_day': chosen['day'],
            'ctrl_dd_depth': chosen['dd_depth'],
            'ctrl_t_drop': chosen['t_drop'],
            'ctrl_end_day': chosen['end_day'],
            'ctrl_status': chosen['status'],
            'dd_gap': dd_gap,
            'drop_gap': drop_gap,
            'case_focus_ret': c['focus_ret'],
            'case_industry_ret': c['industry_ret'],
            'case_rel_industry': c['rel_industry'],
            'ctrl_focus_ret': chosen['focus_ret'],
            'ctrl_industry_ret': chosen['industry_ret'],
            'ctrl_rel_industry': chosen['rel_industry'],
            'pair_abs_diff': pair_abs_diff,
            'pair_ind_diff': pair_ind_diff,
        })

    matched_rows = [p for p in pairs if p['matched']]
    abs_rows = [p for p in pairs if p['abs_valid']]
    ind_rows = [p for p in pairs if p['ind_valid']]
    reason_counts = defaultdict(int)
    for p in pairs:
        if p['failure_reason']:
            key = p['failure_reason'].split('：')[0]
            reason_counts[key] += 1

    pair_abs_med_raw = _median_raw([p['pair_abs_diff'] for p in abs_rows])
    pair_ind_med_raw = _median_raw([p['pair_ind_diff'] for p in ind_rows])
    insufficient = len(ind_rows) < MIN_SAMPLE

    return {
        'max_dd_gap': max_dd_gap,
        'max_drop_gap': max_drop_gap,
        'candidate_expanded': len(selected_cases),
        'candidate_not_expanded': len(selected_ctrls),
        'matched_count': len(matched_rows),
        'abs_valid_pairs': len(abs_rows),
        'ind_valid_pairs': len(ind_rows),
        'unmatched_count': len(selected_cases) - len(matched_rows),
        'reason_counts': dict(reason_counts),
        'pair_abs_diff_median_raw': pair_abs_med_raw,
        'pair_abs_diff_median': _round2(pair_abs_med_raw),
        'pair_ind_diff_median_raw': pair_ind_med_raw,
        'pair_ind_diff_median': _round2(pair_ind_med_raw),
        'insufficient': insufficient,
        'insufficient_note': SMALL_SAMPLE_NOTE if insufficient else '',
        'pairs': pairs,
    }


def _summarize_slice(exp_sub, not_sub, label, note=''):
    e = _summarize_rebound_group(exp_sub)
    n = _summarize_rebound_group(not_sub)
    spread_raw = None
    if e['rel_industry_median_raw'] is not None and n['rel_industry_median_raw'] is not None:
        spread_raw = e['rel_industry_median_raw'] - n['rel_industry_median_raw']
    insuff = (e['industry_paired_valid'] < MIN_SAMPLE or n['industry_paired_valid'] < MIN_SAMPLE)
    return {
        'label': label,
        'note': note,
        'expanded': e,
        'not_expanded': n,
        'rel_industry_spread_raw': spread_raw,
        'rel_industry_spread': _round2(spread_raw),
        'insufficient': insuff,
        'insufficient_note': SMALL_SAMPLE_NOTE if insuff else '',
    }


def analyze_part_d(days, hs300, rows, triggers, part_b_primary):
    """Part D: Single-dimension splits on Part B primary selected events + 2-step lag test."""
    exp_sel = [r for r in part_b_primary['expanded_records'] if r['status'] != '被占用']
    not_sel = [r for r in part_b_primary['not_expanded_records'] if r['status'] != '被占用']

    prior_slices = []
    for bucket, label in (
        ('走强(>0%)', '行业此前走强 (>0%)'),
        ('走弱或持平(<=0%)', '行业此前走弱或持平 (≤0%)'),
        ('缺失', '前期行业缺失'),
    ):
        prior_slices.append(_summarize_slice(
            [r for r in exp_sel if r['prior_ind_bucket'] == bucket],
            [r for r in not_sel if r['prior_ind_bucket'] == bucket],
            label=label,
        ))

    dd_slices = []
    for bucket, label in (
        ('[10%,15%)', '回撤 [10%, 15%)'),
        ('>=15%', '回撤 ≥15%'),
    ):
        dd_slices.append(_summarize_slice(
            [r for r in exp_sel if r['dd_bucket'] == bucket],
            [r for r in not_sel if r['dd_bucket'] == bucket],
            label=label,
        ))

    years_present = sorted({r['year'] for r in exp_sel + not_sel} | {'2025', '2026'})
    year_slices = []
    for y in years_present:
        note = '2025 年数据自 2025-04-08 起，覆盖不完整' if y == '2025' else ''
        year_slices.append(_summarize_slice(
            [r for r in exp_sel if r['year'] == y],
            [r for r in not_sel if r['year'] == y],
            label=f'{y} 年',
            note=note,
        ))

    fixed_lag_groups = {}
    lag2_eval_by_day = {}
    for g_key, recs in (
        ('expanded', part_b_primary['expanded_records']),
        ('not_expanded', part_b_primary['not_expanded_records']),
    ):
        t1_paired_days = []
        common_t1_rel = []
        common_t2_rel = []
        common_t1_focus = []
        common_t2_focus = []
        common_days = []
        dropped_for_t2 = []

        for r in recs:
            if r['status'] == '被占用':
                continue
            r_l2 = _evaluate_window_for_trigger(days, hs300, rows, r, lag=2, horizon=5)
            lag2_eval_by_day[(g_key, r['day'])] = r_l2
            if r['included'] and r['rel_industry'] is not None:
                t1_paired_days.append(r['day'])
                if r_l2['included'] and r_l2['rel_industry'] is not None:
                    common_days.append(r['day'])
                    common_t1_rel.append(r['rel_industry'])
                    common_t2_rel.append(r_l2['rel_industry'])
                    common_t1_focus.append(r['focus_ret'])
                    common_t2_focus.append(r_l2['focus_ret'])
                else:
                    dropped_for_t2.append({
                        'day': r['day'],
                        'reason': r_l2['reason'] or ('行业结果缺失' if r_l2['included'] else r_l2['status']),
                    })

        fixed_lag_groups[g_key] = {
            't1_paired_n': len(t1_paired_days),
            'common_n': len(common_days),
            'dropped_count': len(dropped_for_t2),
            'dropped': dropped_for_t2,
            'common_days': common_days,
            't1_focus_median_raw': _median_raw(common_t1_focus),
            't1_focus_median': _round2(_median_raw(common_t1_focus)),
            't2_focus_median_raw': _median_raw(common_t2_focus),
            't2_focus_median': _round2(_median_raw(common_t2_focus)),
            't1_rel_median_raw': _median_raw(common_t1_rel),
            't1_rel_median': _round2(_median_raw(common_t1_rel)),
            't2_rel_median_raw': _median_raw(common_t2_rel),
            't2_rel_median': _round2(_median_raw(common_t2_rel)),
        }

    fe, fn = fixed_lag_groups['expanded'], fixed_lag_groups['not_expanded']
    fixed_t1_spread_raw = (
        fe['t1_rel_median_raw'] - fn['t1_rel_median_raw']
        if (fe['t1_rel_median_raw'] is not None and fn['t1_rel_median_raw'] is not None)
        else None
    )
    fixed_t2_spread_raw = (
        fe['t2_rel_median_raw'] - fn['t2_rel_median_raw']
        if (fe['t2_rel_median_raw'] is not None and fn['t2_rel_median_raw'] is not None)
        else None
    )
    fixed_shift_raw = (
        fixed_t2_spread_raw - fixed_t1_spread_raw
        if (fixed_t1_spread_raw is not None and fixed_t2_spread_raw is not None)
        else None
    )
    fixed_insuff = (fe['common_n'] < MIN_SAMPLE or fn['common_n'] < MIN_SAMPLE)

    rededup_lag2 = run_rebound_contrast(
        days, hs300, rows, triggers, dedup='independent', lag=2, horizon=5,
    )

    date_changes = {}
    for g_key, rec_key in (('expanded', 'expanded_records'), ('not_expanded', 'not_expanded_records')):
        t1_valid = {r['day'] for r in part_b_primary[rec_key] if r['included']}
        t2_map = {r['day']: r for r in rededup_lag2[rec_key]}
        t2_valid = {r['day'] for r in rededup_lag2[rec_key] if r['included']}
        tail_losses = sorted(
            d for d in (t1_valid - t2_valid)
            if t2_map.get(d, {}).get('status') == '尾部未完成'
        )
        date_changes[g_key] = {
            't1_valid_n': len(t1_valid),
            't2_valid_n': len(t2_valid),
            'intersection_days': sorted(t1_valid & t2_valid),
            'intersection_n': len(t1_valid & t2_valid),
            'added_days': sorted(t2_valid - t1_valid),
            'dropped_days': sorted(t1_valid - t2_valid),
            'tail_loss_days': tail_losses,
        }

    total_lag_diff_raw = (
        rededup_lag2['rel_industry_spread_raw'] - part_b_primary['rel_industry_spread_raw']
        if (rededup_lag2['rel_industry_spread_raw'] is not None and part_b_primary['rel_industry_spread_raw'] is not None)
        else None
    )

    return {
        'splits': {
            'prior_industry': prior_slices,
            'drawdown_depth': dd_slices,
            'year': year_slices,
        },
        'delay': {
            'fixed_dates': {
                'expanded': fe,
                'not_expanded': fn,
                't1_rel_spread_raw': fixed_t1_spread_raw,
                't1_rel_spread': _round2(fixed_t1_spread_raw),
                't2_rel_spread_raw': fixed_t2_spread_raw,
                't2_rel_spread': _round2(fixed_t2_spread_raw),
                'window_shift_diff_raw': fixed_shift_raw,
                'window_shift_diff': _round2(fixed_shift_raw),
                'insufficient': fixed_insuff,
                'insufficient_note': SMALL_SAMPLE_NOTE if fixed_insuff else '',
            },
            'rededup_lag2': rededup_lag2,
            'date_changes': date_changes,
            'total_lag_diff_raw': total_lag_diff_raw,
            'total_lag_diff': _round2(total_lag_diff_raw),
            'lag2_eval_by_day': lag2_eval_by_day,
        },
    }


def run_rebound_study(days, hs300, rows, nav_counts=None, validation_csv_path=None):
    """Execute full Round 3 exploratory study on aligned fixed-window arrays."""
    baseline = verify_round3_baselines(days, hs300, rows, validation_csv_path=validation_csv_path)
    part_a = analyze_part_a(days, hs300, rows, baseline['dd10_inc_records'])

    triggers, excluded_share = classify_deep_drawdown(days, rows[FOCUS])
    part_b_primary = run_rebound_contrast(days, hs300, rows, triggers, dedup='independent', lag=1, horizon=5)
    part_b_shared = run_rebound_contrast(days, hs300, rows, triggers, dedup='shared', lag=1, horizon=5)
    orig16_diff = compare_vs_orig16(
        part_a['events'], part_b_primary['expanded_records'], baseline['dd10_all_records']
    )

    part_c = run_two_condition_matching(
        part_b_primary['expanded_records'],
        part_b_primary['not_expanded_records'],
        max_dd_gap=2.0,
        max_drop_gap=1.0,
    )
    part_d = analyze_part_d(days, hs300, rows, triggers, part_b_primary)

    return {
        'meta': {
            'fixed_start': FIXED_START,
            'fixed_end': FIXED_END,
            'trading_days': len(days),
            'first_day': days[0] if days else None,
            'last_day': days[-1] if days else None,
            'focus': FOCUS,
            'industry_codes': list(INDUSTRY_CODES),
            'nav_counts': nav_counts or {},
            'price_basis': '未复权收盘价（不可解释为分红再投资收益）',
            'share_timestamp_note': '历史表仅含按日口径份额，缺少盘中真实披露时戳',
        },
        'baseline': {k: v for k, v in baseline.items() if k not in ('dd10_all_records', 'dd10_inc_records')},
        'part_a': part_a,
        'part_b': {
            'excluded_share_count': len(excluded_share),
            'excluded_share_records': excluded_share,
            'primary': part_b_primary,
            'shared': part_b_shared,
            'vs_orig16': orig16_diff,
        },
        'part_c': part_c,
        'part_d': {
            'splits': part_d['splits'],
            'delay': {k: v for k, v in part_d['delay'].items() if k != 'lag2_eval_by_day'},
        },
        '_lag2_eval_by_day': part_d['delay']['lag2_eval_by_day'],
    }


EVENT_CSV_FIELDS = [
    'scope', 'dedup_mode', 'group', 'share_sub', 'day', 'year',
    'status', 'included', 'blocked_by_day', 'reason',
    'close_prev', 'close_t', 'etf_chg_pct', 'peak_20', 'dd_depth_pct', 'dd_bucket',
    'shares_prev', 'shares_t', 'share_chg_pct',
    'prior_5d_512480_pct', 'prior_5d_159995_pct', 'prior_5d_ind_pct', 'prior_ind_bucket',
    'entry_day', 'end_day',
    'focus_entry_close', 'focus_end_close', 'focus_ret_pct', 'focus_mdd_pct',
    'etf512480_entry_close', 'etf512480_end_close', 'etf512480_ret_pct',
    'etf159995_entry_close', 'etf159995_end_close', 'etf159995_ret_pct',
    'hs300_entry_close', 'hs300_end_close', 'hs300_ret_pct',
    'industry_ret_pct', 'rel_industry_pct', 'rel_512480_pct', 'rel_159995_pct', 'rel_hs300_pct',
    'quadrant',
    'lag2_entry_day', 'lag2_end_day', 'lag2_focus_ret_pct', 'lag2_industry_ret_pct', 'lag2_rel_industry_pct',
]

PAIR_CSV_FIELDS = [
    'case_day', 'year', 'case_dd_depth_pct', 'case_t_drop_pct', 'case_status',
    'matched', 'abs_valid', 'ind_valid', 'failure_reason',
    'ctrl_day', 'ctrl_dd_depth_pct', 'ctrl_t_drop_pct', 'ctrl_end_day', 'ctrl_status',
    'dd_gap_pct', 'drop_gap_pct',
    'case_focus_ret_pct', 'case_industry_ret_pct', 'case_rel_industry_pct',
    'ctrl_focus_ret_pct', 'ctrl_industry_ret_pct', 'ctrl_rel_industry_pct',
    'pair_abs_diff_pct', 'pair_ind_diff_pct',
]


def _event_to_csv_row(scope, dedup_mode, group_label, r, lag2_rec=None):
    return {
        'scope': scope,
        'dedup_mode': dedup_mode,
        'group': group_label,
        'share_sub': r.get('share_sub', '扩份'),
        'day': r['day'],
        'year': r['year'],
        'status': r.get('status', '入选'),
        'included': '1' if r.get('included', True) else '0',
        'blocked_by_day': r.get('blocked_by_day', ''),
        'reason': r.get('reason', ''),
        'close_prev': _fmt8(r.get('close_prev')),
        'close_t': _fmt8(r.get('close_t')),
        'etf_chg_pct': _fmt8(r.get('etf_chg')),
        'peak_20': _fmt8(r.get('peak_20')),
        'dd_depth_pct': _fmt8(r.get('dd_depth')),
        'dd_bucket': r.get('dd_bucket', ''),
        'shares_prev': _fmt8(r.get('shares_prev')),
        'shares_t': _fmt8(r.get('shares_t')),
        'share_chg_pct': _fmt8(r.get('share_chg')),
        'prior_5d_512480_pct': _fmt8(r.get('prior_5d_512480')),
        'prior_5d_159995_pct': _fmt8(r.get('prior_5d_159995')),
        'prior_5d_ind_pct': _fmt8(r.get('prior_5d_ind')),
        'prior_ind_bucket': r.get('prior_ind_bucket', ''),
        'entry_day': r.get('entry_day', ''),
        'end_day': r.get('end_day', ''),
        'focus_entry_close': _fmt8(r.get('focus_entry_close')),
        'focus_end_close': _fmt8(r.get('focus_end_close')),
        'focus_ret_pct': _fmt8(r.get('focus_ret')),
        'focus_mdd_pct': _fmt8(r.get('focus_mdd')),
        'etf512480_entry_close': _fmt8(r.get('etf512480_entry_close')),
        'etf512480_end_close': _fmt8(r.get('etf512480_end_close')),
        'etf512480_ret_pct': _fmt8(r.get('etf512480_ret')),
        'etf159995_entry_close': _fmt8(r.get('etf159995_entry_close')),
        'etf159995_end_close': _fmt8(r.get('etf159995_end_close')),
        'etf159995_ret_pct': _fmt8(r.get('etf159995_ret')),
        'hs300_entry_close': _fmt8(r.get('hs300_entry_close')),
        'hs300_end_close': _fmt8(r.get('hs300_end_close')),
        'hs300_ret_pct': _fmt8(r.get('hs300_ret')),
        'industry_ret_pct': _fmt8(r.get('industry_ret')),
        'rel_industry_pct': _fmt8(r.get('rel_industry')),
        'rel_512480_pct': _fmt8(r.get('rel_512480')),
        'rel_159995_pct': _fmt8(r.get('rel_159995')),
        'rel_hs300_pct': _fmt8(r.get('rel_hs300')),
        'quadrant': r.get('quadrant', ''),
        'lag2_entry_day': lag2_rec['entry_day'] if lag2_rec else '',
        'lag2_end_day': lag2_rec['end_day'] if lag2_rec else '',
        'lag2_focus_ret_pct': _fmt8(lag2_rec['focus_ret']) if lag2_rec else '',
        'lag2_industry_ret_pct': _fmt8(lag2_rec['industry_ret']) if lag2_rec else '',
        'lag2_rel_industry_pct': _fmt8(lag2_rec['rel_industry']) if lag2_rec else '',
    }


def write_events_csv(path: Path, result: dict) -> None:
    lag2_map = result.get('_lag2_eval_by_day', {})
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=EVENT_CSV_FIELDS, lineterminator='\n')
    writer.writeheader()

    for r in result['part_a']['events']:
        writer.writerow(_event_to_csv_row('partA_orig16', 'orig16_check_then_dedup', '原16次(扩份)', r))

    for g_key, g_label in (('expanded', '扩份'), ('not_expanded', '未扩份')):
        for r in result['part_b']['primary'][f'{g_key}_records']:
            l2 = lag2_map.get((g_key, r['day']))
            writer.writerow(_event_to_csv_row(
                f'partB_primary_{g_key}', 'independent_lock_before_future', g_label, r, lag2_rec=l2,
            ))

    for g_key, g_label in (('expanded', '扩份'), ('not_expanded', '未扩份')):
        for r in result['part_b']['shared'][f'{g_key}_records']:
            writer.writerow(_event_to_csv_row(
                f'partB_shared_{g_key}', 'shared_lock_before_future', g_label, r,
            ))

    for r in result['part_b']['excluded_share_records']:
        row = dict(r)
        row['status'] = '份额无效'
        row['included'] = False
        writer.writerow(_event_to_csv_row('partB_excluded_share', 'excluded_share', '排除(份额无效)', row))

    for g_key, g_label in (('expanded', '扩份'), ('not_expanded', '未扩份')):
        for r in result['part_d']['delay']['rededup_lag2'][f'{g_key}_records']:
            writer.writerow(_event_to_csv_row(
                f'partD_rededup_lag2_{g_key}', 'independent_lock_before_future_lag2', g_label, r,
            ))

    path.write_bytes(('\ufeff' + buf.getvalue()).encode('utf-8'))


def write_pairs_csv(path: Path, result: dict) -> None:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=PAIR_CSV_FIELDS, lineterminator='\n')
    writer.writeheader()
    for p in result['part_c']['pairs']:
        writer.writerow({
            'case_day': p['case_day'],
            'year': p['year'],
            'case_dd_depth_pct': _fmt8(p['case_dd_depth']),
            'case_t_drop_pct': _fmt8(p['case_t_drop']),
            'case_status': p['case_status'],
            'matched': '1' if p['matched'] else '0',
            'abs_valid': '1' if p['abs_valid'] else '0',
            'ind_valid': '1' if p['ind_valid'] else '0',
            'failure_reason': p['failure_reason'],
            'ctrl_day': p['ctrl_day'],
            'ctrl_dd_depth_pct': _fmt8(p['ctrl_dd_depth']),
            'ctrl_t_drop_pct': _fmt8(p['ctrl_t_drop']),
            'ctrl_end_day': p['ctrl_end_day'],
            'ctrl_status': p['ctrl_status'],
            'dd_gap_pct': _fmt8(p['dd_gap']),
            'drop_gap_pct': _fmt8(p['drop_gap']),
            'case_focus_ret_pct': _fmt8(p['case_focus_ret']),
            'case_industry_ret_pct': _fmt8(p['case_industry_ret']),
            'case_rel_industry_pct': _fmt8(p['case_rel_industry']),
            'ctrl_focus_ret_pct': _fmt8(p['ctrl_focus_ret']),
            'ctrl_industry_ret_pct': _fmt8(p['ctrl_industry_ret']),
            'ctrl_rel_industry_pct': _fmt8(p['ctrl_rel_industry']),
            'pair_abs_diff_pct': _fmt8(p['pair_abs_diff']),
            'pair_ind_diff_pct': _fmt8(p['pair_ind_diff']),
        })
    path.write_bytes(('\ufeff' + buf.getvalue()).encode('utf-8'))


def _fmt_pct(val) -> str:
    if val is None:
        return '—'
    return f'{val:+.2f}%'


def _fmt_pts(val) -> str:
    if val is None:
        return '—'
    return f'{val:+.2f} 个百分点'


def _snapshot_protected_hashes(repo_root: Path) -> dict[str, str | None]:
    """Compute SHA-256 of protected files (raw bytes only; never queries research.sqlite)."""
    targets = [
        'data/history.sqlite',
        'data/research.sqlite',
        'dist/guanchao-app.html',
        'dist/guanchao-analysis.html',
    ]
    hashes: dict[str, str | None] = {}
    for rel in targets:
        hashes[rel] = file_sha256(repo_root / rel)

    for folder in ('dist/588170-review', 'dist/588170-validation'):
        p = repo_root / folder
        if not p.exists():
            hashes[f'{folder}/*'] = None
        else:
            files = sorted(f for f in p.rglob('*') if f.is_file())
            if not files:
                hashes[f'{folder}/*'] = None
            else:
                for f in files:
                    rel = f.relative_to(repo_root).as_posix()
                    hashes[rel] = file_sha256(f)
    return hashes


def render_readme(result: dict, before_hashes: dict, after_hashes: dict) -> str:
    meta = result['meta']
    base = result['baseline']
    pa = result['part_a']
    pb = result['part_b']
    pbm = pb['primary']
    pbs = pb['shared']
    pc = result['part_c']
    pd = result['part_d']

    lines = [
        '# 588170 深度回撤与行业反弹研究（第三轮）',
        '',
        '> **定位与边界**：本报告为已看过历史样本的探索性事后描述，**不构成买卖建议、预测概率或交易信号**。行业参照仅衡量同期相对表现，无法识别扩份的因果效应、资金身份或可交易性；历史表仅含按日份额口径，缺少盘中真实份额披露时戳；所有收益基于未复权收盘价，不可解释为分红再投资收益。',
        '',
    ]

    if base['ok']:
        exp, other = pbm['expanded'], pbm['not_expanded']
        lines += [
            '## 先看两组的起点和结果',
            '',
            '| 组别 | 设备有效数 | 设备 5 日收益中位数 | 行业配对数 | 逐笔减行业后的中位数 |',
            '|---|---:|---:|---:|---:|',
            *[f"| {label} | {g['focus_valid']} | {_fmt_pct(g['focus_median_ret'])} | "
              f"{g['industry_paired_valid']} | {_fmt_pts(g['rel_industry_median'])} |"
              for label, g in [('扩份', exp), ('未扩份', other)]],
            '',
            f"两组触发日的涨跌幅中位数分别为 {_fmt_pct(exp['t_chg_median'])} 和 {_fmt_pct(other['t_chg_median'])}。"
            f"同时限制回撤深度和当日跌幅后，能比较行业相对收益的有 {pc['ind_valid_pairs']} 对。"
            + pc['insufficient_note'],
            '',
        ]
    else:
        lines += [
            '## ⚠️ 旧口径基线验收未通过（已停止方向性结论）',
            '',
            f"- 数据截止日：`{base['cutoff_day']}`，交易日数：`{base['trading_days']}`",
            f"- 差异明细：`{json.dumps(base['diffs'], ensure_ascii=False)}`",
            '',
        ]

    lines += [
        '## 1. 数据版本与口径公式',
        '',
        f"- **固定区间**：`{meta['fixed_start']}` 至 `{meta['fixed_end']}`（`sh000300` 交易日轴共 `{meta['trading_days']}` 天）",
        f"- **研究标的**：设备 `{meta['focus']}`；行业参照 `512480`、`159995`（等权算术平均）；大盘参照 `sh000300`",
        f"- **净值表核查 (`unit_nav`)**：`{meta['nav_counts']}`；统一沿用未复权收盘价",
        '- **核心公式**：',
        '  - 5 日收益：$100 \\times (\\text{终点收盘价} / \\text{起算收盘价} - 1)$，主口径为 $T+1$ 收盘至 $T+6$ 收盘。',
        '  - 20 日回撤深度：$D = 100 \\times (1 - \\text{Close}_T / \\max(\\text{Close}_{T-19..T}))$（连续 20 个有效交易日含 $T$，相邻绝对涨跌 $\\le 21\\%$）。',
        '  - 行业等权收益：仅当 `512480` 与 `159995` 在同期窗口均有效时取算术平均；任一缺失只减少行业配对数，不删除设备记录，不以单只替代。',
        '  - 行业相对收益：逐笔先算 $\\text{设备收益} - \\text{行业等权收益}$，再汇总中位数；主指标为「扩份组行业相对收益中位数 − 未扩份组行业相对收益中位数」（百分点）。',
        '  - 精度约定：计算全程不提前舍入；CSV 导出派生值保留 8 位小数；页面与本报告显示 2 位小数，零样本显示 `—`。',
        '',
        '## 2. 旧口径基线复现核查',
        '',
        f"- **基线总状态**：{'通过' if base['ok'] else '未通过（见上方差异）'}",
        f"- **原 16 次 (`dd_10`)**：触发 `{base['actual']['dd_10']['triggered']}`，有效 `{base['actual']['dd_10']['valid']}`，上涨 `{base['actual']['dd_10']['up']}`，5 日中位数 `{_fmt_pct(base['actual']['dd_10']['median_ret'])}`，按年 `{base['actual']['dd_10']['by_year']}`；负例 `2026-10-16` 5 日收益 `{_fmt_pct(base['actual']['dd_10']['neg_example_ret'])}`",
        f"- **深度回撤 ≥15% (`dd_15`)**：有效 `{base['actual']['dd_15']['valid']}`，5 日中位数 `{_fmt_pct(base['actual']['dd_15']['median_ret'])}`",
        f"- **第二轮回归（大盘涨设备跌）**：T+1 有效 `{base['actual']['r2_t1']['expanded_valid']}` vs `{base['actual']['r2_t1']['not_expanded_valid']}`，差 `{_fmt_pts(base['actual']['r2_t1']['median_spread_pct'])}`；T+2 重新去重有效 `{base['actual']['r2_t2']['expanded_valid']}` vs `{base['actual']['r2_t2']['not_expanded_valid']}`，差 `{_fmt_pts(base['actual']['r2_t2']['median_spread_pct'])}`",
        '',
        '## 3. 三个核心问题实算结果',
        '',
        '### 问题 1：原 16 次深度回撤逐笔拆解（Part A）',
        '',
        f"- 有效设备样本 `{pa['focus_valid']}` 次，行业双只均有效配对 `{pa['industry_paired_valid']}` 次（行业缺失 `{pa['industry_missing']}` 次）。",
        f"- **四格计数（严格大于 0 计上涨/跑赢）**：上涨且跑赢 `{pa['grid']['up_and_beat']}`｜上涨但落后 `{pa['grid']['up_and_lag']}`｜未涨但跑赢 `{pa['grid']['not_up_and_beat']}`｜未涨且落后 `{pa['grid']['not_up_and_lag']}`（平盘 `{pa['focus_flat']}` 次，打平 `{pa['rel_tie']}` 次）。",
        f"- **中位数汇总**：设备 `{_fmt_pct(pa['focus_median'])}`｜行业等权 `{_fmt_pct(pa['industry_median'])}`｜相对行业 `{_fmt_pts(pa['rel_industry_median'])}`（对 512480：`{_fmt_pts(pa['rel_512480_median'])}`，对 159995：`{_fmt_pts(pa['rel_159995_median'])}`，对沪深 300：`{_fmt_pts(pa['rel_hs300_median'])}`）。",
        f"- **下跌反例（共 {len(pa['down_counterexamples'])} 次）**：" + (
            '、'.join(f"{e['day']}（设备 {_fmt_pct(_round2(e['focus_ret']))}，相对行业 {_fmt_pts(_round2(e['rel_industry']))}）" for e in pa['down_counterexamples'])
            if pa['down_counterexamples'] else '无'
        ),
        f"- **上涨却未跑赢行业（共 {len(pa['up_but_lag_events'])} 次）**：" + (
            '、'.join(f"{e['day']}（设备 {_fmt_pct(_round2(e['focus_ret']))}，行业 {_fmt_pct(_round2(e['industry_ret']))}，差 {_fmt_pts(_round2(e['rel_industry']))}）" for e in pa['up_but_lag_events'])
            if pa['up_but_lag_events'] else '无'
        ),
        '',
        '### 问题 2：重建深度回撤对照与双条件配对（Part B & Part C）',
        '',
        f"- **Part B 主视图（独立先锁后审，T+1）**：扩份有效设备 `{pbm['expanded']['focus_valid']}` / 行业配对 `{pbm['expanded']['industry_paired_valid']}`（相对行业中位 `{_fmt_pts(pbm['expanded']['rel_industry_median'])}`）；未扩份有效设备 `{pbm['not_expanded']['focus_valid']}` / 行业配对 `{pbm['not_expanded']['industry_paired_valid']}`（持平/缩份触发分布 `{pbm['not_expanded']['share_sub_triggered']}`，相对行业中位 `{_fmt_pts(pbm['not_expanded']['rel_industry_median'])}`）。**主差值（扩份 − 未扩份）**：`{_fmt_pts(pbm['rel_industry_spread'])}`{('（' + pbm['insufficient_note'] + '）') if pbm['insufficient'] else ''}。跨组收益窗重叠对数：`{pbm['cross_group_overlap_pairs']}`；因份额缺失或非正排除：`{pb['excluded_share_count']}` 次。",
        f"- **起点可比性（有效样本中位数）**：扩份组 T 日涨跌 `{_fmt_pct(pbm['expanded']['t_chg_median'])}`、回撤 D `{_fmt_pct(pbm['expanded']['dd_depth_median'])}`、前期 5 日行业 `{_fmt_pct(pbm['expanded']['prior_5d_ind_median'])}`；未扩份组 T 日涨跌 `{_fmt_pct(pbm['not_expanded']['t_chg_median'])}`、回撤 D `{_fmt_pct(pbm['not_expanded']['dd_depth_median'])}`、前期 5 日行业 `{_fmt_pct(pbm['not_expanded']['prior_5d_ind_median'])}`。",
        f"- **与原 16 次的样本变化**：交集 `{pb['vs_orig16']['intersection_count']}` 次；新增 `{len(pb['vs_orig16']['added'])}` 次；消失 `{len(pb['vs_orig16']['dropped'])}` 次。",
        f"- **共同去重对照**：扩份行业配对 `{pbs['expanded']['industry_paired_valid']}`（`{_fmt_pts(pbs['expanded']['rel_industry_median'])}`）vs 未扩份 `{pbs['not_expanded']['industry_paired_valid']}`（`{_fmt_pts(pbs['not_expanded']['rel_industry_median'])}`），差值 `{_fmt_pts(pbs['rel_industry_spread'])}`。",
        f"- **Part C 双条件配对（同年、更早且已完结、|ΔD|≤2点、|Δ跌幅|≤1点，无未来信息）**：候选扩份 `{pc['candidate_expanded']}`，匹配 `{pc['matched_count']}`，可算绝对收益差 `{pc['abs_valid_pairs']}` 对（逐对差中位 `{_fmt_pts(pc['pair_abs_diff_median'])}`），**可算行业相对收益差 `{pc['ind_valid_pairs']}` 对（逐对差中位 `{_fmt_pts(pc['pair_ind_diff_median'])}`）**，未匹配 `{pc['unmatched_count']}`。{pc['insufficient_note']}",
        '',
        '### 问题 3：单维拆分与两步起算延迟检验（Part D）',
        '',
        '- **单维拆分（仅在 Part B 主视图已选事件上切分，不重新选样）**：',
    ]

    for dim_title, slices in (
        ('触发前 5 日行业强弱', pd['splits']['prior_industry']),
        ('回撤深度', pd['splits']['drawdown_depth']),
        ('触发年份', pd['splits']['year']),
    ):
        lines.append(f'  - **{dim_title}**：')
        for s in slices:
            e, n = s['expanded'], s['not_expanded']
            note_str = f"（{s['note']}）" if s['note'] else ''
            insuff_str = f"｜{s['insufficient_note']}" if s['insufficient'] else ''
            lines.append(
                f"    - {s['label']}{note_str}：扩份配对 `{e['industry_paired_valid']}`（相对 `{_fmt_pts(e['rel_industry_median'])}`）vs 未扩份配对 `{n['industry_paired_valid']}`（相对 `{_fmt_pts(n['rel_industry_median'])}`），差 `{_fmt_pts(s['rel_industry_spread'])}`{insuff_str}"
            )

    fd = pd['delay']['fixed_dates']
    r2 = pd['delay']['rededup_lag2']
    dc_e = pd['delay']['date_changes']['expanded']
    dc_n = pd['delay']['date_changes']['not_expanded']
    lines += [
        '- **两步延迟检验**：',
        f"  - 第一步（固定 Part B T+1 日期、限定双窗口均有行业结果）：扩份共同样本 `{fd['expanded']['common_n']}`（掉样 `{fd['expanded']['dropped_count']}`），未扩份共同样本 `{fd['not_expanded']['common_n']}`（掉样 `{fd['not_expanded']['dropped_count']}`）；T+1 主差 `{_fmt_pts(fd['t1_rel_spread'])}` → T+2 主差 `{_fmt_pts(fd['t2_rel_spread'])}`（纯窗口平移变化 `{_fmt_pts(fd['window_shift_diff'])}`）。",
        f"  - 第二步（从原始触发日按 T+2 独立锁窗重新去重）：扩份行业配对 `{r2['expanded']['industry_paired_valid']}` vs 未扩份 `{r2['not_expanded']['industry_paired_valid']}`，主差 `{_fmt_pts(r2['rel_industry_spread'])}`；扩份日期交集 `{dc_e['intersection_n']}` / 新增 `{len(dc_e['added_days'])}` / 消失 `{len(dc_e['dropped_days'])}` / 尾部损失 `{len(dc_e['tail_loss_days'])}`；未扩份交集 `{dc_n['intersection_n']}` / 新增 `{len(dc_n['added_days'])}` / 消失 `{len(dc_n['dropped_days'])}` / 尾部损失 `{len(dc_n['tail_loss_days'])}`。",
        '',
        '## 4. 只读保护与受保护文件 SHA-256 核对',
        '',
        '| 文件路径 | 运行前 SHA-256 | 运行后 SHA-256 | 一致性 |',
        '|---|---|---|---|',
    ]

    if not base['ok']:
        start = lines.index('## 3. 三个核心问题实算结果')
        end = lines.index('## 4. 只读保护与受保护文件 SHA-256 核对')
        lines[start:end] = ['## 3. 基线未通过，暂不展示研究结论', '']
    all_keys = sorted(set(before_hashes.keys()) | set(after_hashes.keys()))
    for k in all_keys:
        bh = before_hashes.get(k)
        ah = after_hashes.get(k)
        if bh is None and ah is None:
            lines.append(f'| `{k}` | 缺失 | 缺失 | 缺失 |')
        else:
            status = '一致' if bh == ah else '⚠️ 不一致'
            lines.append(f'| `{k}` | `{bh or "缺失"}` | `{ah or "缺失"}` | {status} |')

    lines.append('')
    return '\n'.join(lines)


def generate_rebound_artifacts(
    db_path=None,
    out_dir=None,
    template_path=None,
    repo_root=None,
    validation_csv_path=None,
):
    """Run Round 3 study from read-only SQLite and write offline HTML, CSVs, and README."""
    r_root = Path(repo_root) if repo_root else ROOT
    before_hashes = _snapshot_protected_hashes(r_root)

    days, hs300, rows, nav_counts = load_validation_data(
        db_path=db_path, start_day=FIXED_START, end_day=FIXED_END,
    )
    v_csv = validation_csv_path if validation_csv_path is not None else (r_root / 'dist/588170-validation/events.csv')
    result = run_rebound_study(days, hs300, rows, nav_counts=nav_counts, validation_csv_path=v_csv)

    target_dir = Path(out_dir) if out_dir else (DIST / '588170-rebound')
    target_dir.mkdir(parents=True, exist_ok=True)

    write_events_csv(target_dir / 'events.csv', result)
    write_pairs_csv(target_dir / 'pairs.csv', result)

    tpl_path = Path(template_path) if template_path else (Path(__file__).resolve().parent / 'equipment_rebound.html')
    template_html = tpl_path.read_text(encoding='utf-8')
    payload = {k: v for k, v in result.items() if not k.startswith('_')}
    payload_json = json.dumps(payload, ensure_ascii=False).replace('</', '<\\/')
    html = template_html.replace('__REBOUND_DATA__', payload_json)
    (target_dir / 'index.html').write_text(html, encoding='utf-8')

    after_hashes = _snapshot_protected_hashes(r_root)
    readme_text = render_readme(result, before_hashes, after_hashes)
    (target_dir / 'README.md').write_text(readme_text, encoding='utf-8')

    return {
        'result': payload,
        'out_dir': str(target_dir),
        'before_hashes': before_hashes,
        'after_hashes': after_hashes,
        'hashes_unchanged': before_hashes == after_hashes,
    }


def main():
    out = generate_rebound_artifacts()
    res = out['result']
    base = res['baseline']
    pa = res['part_a']
    pbm = res['part_b']['primary']
    pc = res['part_c']
    print(f"Output dir: {out['out_dir']}")
    print(f"Baseline OK: {base['ok']} | Cutoff: {base['cutoff_day']} ({base['trading_days']} days)")
    if not out['hashes_unchanged']:
        raise SystemExit('Protected SHA-256 changed')
    if not base['ok']:
        raise SystemExit(json.dumps(base['diffs'], ensure_ascii=False))
    print(
        f"Part A (orig16): focus_valid={pa['focus_valid']}, paired={pa['industry_paired_valid']}, "
        f"up_and_beat={pa['grid']['up_and_beat']}, up_and_lag={pa['grid']['up_and_lag']}, "
        f"rel_med={pa['rel_industry_median']}"
    )
    print(
        f"Part B (primary): exp_paired={pbm['expanded']['industry_paired_valid']} "
        f"(rel={pbm['expanded']['rel_industry_median']}), "
        f"not_paired={pbm['not_expanded']['industry_paired_valid']} "
        f"(rel={pbm['not_expanded']['rel_industry_median']}), "
        f"spread={pbm['rel_industry_spread']}"
    )
    print(
        f"Part C (matching): cand={pc['candidate_expanded']}, matched={pc['matched_count']}, "
        f"ind_valid={pc['ind_valid_pairs']}, pair_ind_med={pc['pair_ind_diff_median']}"
    )
    print(f"Protected SHA-256 unchanged: {out['hashes_unchanged']}")


if __name__ == '__main__':
    main()

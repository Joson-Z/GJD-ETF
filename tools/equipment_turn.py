"""Round 4 exploratory study: 588170 post-deep-drawdown next-day turning signs
(relative strength turn, industry stabilization, volume expansion, share expansion reference).

Read-only SQLite (mode=ro), single shared dedup clock (T+1..T+6 locked, T+7 eligible),
T+1 confirmation, T+2..T+7 outcome window, retrospective exploratory description only.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import sqlite3
from collections import defaultdict
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from statistics import median

from tools.paths import DIST, ROOT

FIXED_START = '2025-04-08'
FIXED_END = '2026-12-17'
EXPECTED_AXIS_LEN = 414
FOCUS = '588170'
INDUSTRY_CODES = ('512480', '159995')
MIN_SAMPLE = 20
SMALL_SAMPLE_NOTE = '样本不足，无法判断是否稳定'

ROUND3_FROZEN_EXPECTED = {
    'part_a_valid': 16,
    'part_a_up': 11,
    'part_a_up_and_beat': 6,
    'part_b_exp_paired': 16,
    'part_b_exp_rel_med': 0.83,
    'part_b_not_paired': 11,
    'part_b_not_rel_med': 2.02,
    'part_c_ind_valid_pairs': 3,
    'part_d_prior_strong_n': 1,
    'part_d_fixed_t2_spread': -1.12,
}


def file_sha256(path: Path) -> str | None:
    if not path.exists():
        return None
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(65536), b''):
            h.update(chunk)
    return h.hexdigest()


def _valid_pos(val) -> bool:
    if val is None or isinstance(val, bool):
        return False
    try:
        x = float(val)
    except (TypeError, ValueError):
        return False
    return math.isfinite(x) and x > 0.0


def _dec(val) -> Decimal:
    return Decimal(str(val))


def _jump_exceeds(prev_val: float, cur_val: float) -> bool:
    """True iff |cur/prev - 1| > 21% (exact 21% is NOT excluded)."""
    a = _dec(prev_val)
    b = _dec(cur_val)
    return abs(b - a) * Decimal(100) > a * Decimal(21)


def _is_dd_ge_10(close_t: float, peak_20: float) -> bool:
    """Exact decimal boundary check: D = 100 * (1 - close_t / peak_20) >= 10%."""
    return _dec(close_t) * Decimal(100) <= _dec(peak_20) * Decimal(90)


def _round2(val):
    if val is None:
        return None
    x = float(val)
    if not math.isfinite(x):
        return None
    return round(x, 2)


def _fmt8(val) -> str:
    if val is None:
        return ''
    x = float(val)
    if not math.isfinite(x):
        return ''
    return f'{x:.8f}'


def _median_raw(vals):
    clean = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    return float(median(clean)) if clean else None


def _price_window_issue(prices: list, start: int, end: int) -> str | None:
    """Check prices[start..end] inclusive for missing/non-positive/non-finite or >21% jump."""
    if start < 0 or end >= len(prices):
        return '区间越界'
    for k in range(start, end + 1):
        if not _valid_pos(prices[k]):
            return '价格缺失或非正'
        if k > start and _jump_exceeds(prices[k - 1], prices[k]):
            return '相邻涨跌超21%'
    return None


def _daily_ret(prices: list, idx: int):
    if idx < 1 or idx >= len(prices):
        return None
    a, b = prices[idx - 1], prices[idx]
    if not (_valid_pos(a) and _valid_pos(b)):
        return None
    if _jump_exceeds(a, b):
        return None
    return 100.0 * (float(b) / float(a) - 1.0)


def _window_ret(prices: list, start: int, end: int):
    if _price_window_issue(prices, start, end) is not None:
        return None
    return 100.0 * (float(prices[end]) / float(prices[start]) - 1.0)


def _rolling_mdd(prices: list, start: int, end: int):
    if _price_window_issue(prices, start, end) is not None:
        return None
    peak = float(prices[start])
    worst = 0.0
    for k in range(start, end + 1):
        p = float(prices[k])
        if p > peak:
            peak = p
        dd = 100.0 * (p / peak - 1.0)
        if dd < worst:
            worst = dd
    return worst


def load_turn_data(db_path=None, start_day: str = FIXED_START, end_day: str = FIXED_END):
    """Load sh000300 calendar axis and aligned ETF series in a single read-only SQLite transaction."""
    path = Path(db_path) if db_path else (ROOT / 'data/history.sqlite')
    uri = path.resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute('BEGIN DEFERRED')
        try:
            idx_rows = db.execute(
                """SELECT day, close FROM daily
                   WHERE symbol='sh000300' AND day >= ? AND day <= ?
                   ORDER BY day ASC""",
                (start_day, end_day),
            ).fetchall()
            days = [r[0] for r in idx_rows]
            hs300 = [float(r[1]) if _valid_pos(r[1]) else None for r in idx_rows]

            def _load_daily(symbol: str):
                if not days:
                    return [], []
                raw = {
                    d: (float(c) if _valid_pos(c) else None, float(v) if _valid_pos(v) else None)
                    for d, c, v in db.execute(
                        """SELECT day, close, volume FROM daily
                           WHERE symbol=? AND day >= ? AND day <= ?""",
                        (symbol, days[0], days[-1]),
                    )
                }
                closes = [raw[d][0] if d in raw else None for d in days]
                vols = [raw[d][1] if d in raw else None for d in days]
                return closes, vols

            c588, v588 = _load_daily('sh588170')
            c512, _ = _load_daily('sh512480')
            c159, _ = _load_daily('sz159995')

            if days:
                raw_u = {
                    d: (float(s) if _valid_pos(s) else None)
                    for d, s in db.execute(
                        """SELECT day, shares FROM units
                           WHERE code='588170' AND day >= ? AND day <= ?""",
                        (days[0], days[-1]),
                    )
                }
                s588 = [raw_u.get(d) for d in days]
            else:
                s588 = []
        finally:
            db.rollback()

    return {
        'days': days,
        'hs300': hs300,
        'close_588170': c588,
        'vol_588170': v588,
        'shares_588170': s588,
        'close_512480': c512,
        'close_159995': c159,
    }


def verify_round3_frozen_baseline(db_path=None, repo_root=None):
    """Verify Round 3 frozen metrics in memory via run_rebound_study without writing files."""
    try:
        from tools.equipment_rebound import run_rebound_study
        from tools.equipment_validation import load_validation_data
    except ImportError as exc:
        return {
            'status': 'unverified',
            'ok': False,
            'reason': f'缺少第三轮源码：{exc}',
            'actual': {},
            'diffs': {'import': str(exc)},
        }

    r_root = Path(repo_root) if repo_root else ROOT
    days, hs300, rows, nav_counts = load_validation_data(
        db_path=db_path, start_day=FIXED_START, end_day=FIXED_END,
    )
    v_csv = r_root / 'dist/588170-validation/events.csv'
    r3 = run_rebound_study(days, hs300, rows, nav_counts=nav_counts, validation_csv_path=v_csv)

    pa = r3['part_a']
    pbm = r3['part_b']['primary']
    pc = r3['part_c']
    pd = r3['part_d']
    prior_strong = next(
        (s for s in pd['splits']['prior_industry'] if '走强' in s['label']),
        None,
    )
    prior_strong_n = (
        prior_strong['expanded']['focus_valid'] + prior_strong['not_expanded']['focus_valid']
        if prior_strong else None
    )

    actual = {
        'r3_internal_baseline_ok': r3['baseline']['ok'],
        'part_a_valid': pa['focus_valid'],
        'part_a_up': pa['focus_up'],
        'part_a_up_and_beat': pa['grid']['up_and_beat'],
        'part_b_exp_paired': pbm['expanded']['industry_paired_valid'],
        'part_b_exp_rel_med': pbm['expanded']['rel_industry_median'],
        'part_b_not_paired': pbm['not_expanded']['industry_paired_valid'],
        'part_b_not_rel_med': pbm['not_expanded']['rel_industry_median'],
        'part_c_ind_valid_pairs': pc['ind_valid_pairs'],
        'part_d_prior_strong_n': prior_strong_n,
        'part_d_fixed_t2_spread': pd['delay']['fixed_dates']['t2_rel_spread'],
    }

    diffs = {}
    if not r3['baseline']['ok']:
        diffs['r3_internal_baseline'] = r3['baseline']['diffs']
    for k, exp_v in ROUND3_FROZEN_EXPECTED.items():
        if actual.get(k) != exp_v:
            diffs[k] = {'expected': exp_v, 'actual': actual.get(k)}

    return {
        'status': 'verified' if not diffs else 'failed',
        'ok': not diffs,
        'cutoff_day': days[-1] if days else None,
        'trading_days': len(days),
        'actual': actual,
        'diffs': diffs,
    }


def _build_event_row(data: dict, idx: int, selected: bool, blocked_by_day: str):
    """Build complete row for a raw T-day trigger.

    Anti-leakage guarantee:
    - All confirmation labels depend strictly on indices <= idx + 1.
    - Outcome returns depend strictly on indices idx + 2 .. idx + 7 (and focus continuity idx .. idx + 7).
    """
    days = data['days']
    c588 = data['close_588170']
    v588 = data['vol_588170']
    s588 = data['shares_588170']
    c512 = data['close_512480']
    c159 = data['close_159995']
    n = len(days)

    peak_20 = max(c588[k] for k in range(idx - 19, idx + 1))
    close_prev = c588[idx - 1]
    close_t = c588[idx]
    dd_depth = 100.0 * (1.0 - close_t / peak_20)
    t_ret_588 = _daily_ret(c588, idx)
    t_ret_512 = _daily_ret(c512, idx)
    t_ret_159 = _daily_ret(c159, idx)
    i_t = (t_ret_512 + t_ret_159) / 2.0 if (t_ret_512 is not None and t_ret_159 is not None) else None
    r_t = (t_ret_588 - i_t) if (t_ret_588 is not None and i_t is not None) else None

    has_t1 = (idx + 1) < n
    t1_day = days[idx + 1] if has_t1 else ''
    t1_ret_588 = _daily_ret(c588, idx + 1) if has_t1 else None
    t1_ret_512 = _daily_ret(c512, idx + 1) if has_t1 else None
    t1_ret_159 = _daily_ret(c159, idx + 1) if has_t1 else None
    i_t1 = (t1_ret_512 + t1_ret_159) / 2.0 if (t1_ret_512 is not None and t1_ret_159 is not None) else None
    r_t1 = (t1_ret_588 - i_t1) if (t1_ret_588 is not None and i_t1 is not None) else None

    vol_window_ok = idx >= 4 and all(_valid_pos(v588[k]) for k in range(idx - 4, idx + 1))
    vol_med5 = float(median(v588[idx - 4:idx + 1])) if vol_window_ok else None
    vol_t = v588[idx] if _valid_pos(v588[idx]) else None
    vol_t1 = v588[idx + 1] if (has_t1 and _valid_pos(v588[idx + 1])) else None

    shares_prev = s588[idx - 1] if _valid_pos(s588[idx - 1]) else None
    shares_t = s588[idx] if _valid_pos(s588[idx]) else None

    if r_t is None:
        rel_turn_label = '起点缺失'
    elif r_t > 0.0:
        rel_turn_label = '起点不符'
    elif not has_t1 or r_t1 is None:
        rel_turn_label = '确认缺失'
    elif r_t1 > 0.0:
        rel_turn_label = '正组'
    else:
        rel_turn_label = '对照组'
    rel_turn_pos_t1_down = (rel_turn_label == '正组' and t1_ret_588 is not None and t1_ret_588 < 0.0)

    if i_t is None:
        ind_stab_label = '起点缺失'
    elif i_t >= 0.0:
        ind_stab_label = '起点不符'
    elif not has_t1 or i_t1 is None:
        ind_stab_label = '确认缺失'
    elif i_t1 >= 0.0:
        ind_stab_label = '正组'
    else:
        ind_stab_label = '对照组'

    if not vol_window_ok:
        vol_exp_label = '起点缺失'
        vol_flat = False
    elif not has_t1 or vol_t1 is None:
        vol_exp_label = '确认缺失'
        vol_flat = False
    elif vol_t1 > vol_med5:
        vol_exp_label = '正组'
        vol_flat = False
    else:
        vol_exp_label = '对照组'
        vol_flat = (vol_t1 == vol_med5)

    if shares_prev is None or shares_t is None:
        share_exp_label = '起点缺失'
        share_flat = False
    elif shares_t > shares_prev:
        share_exp_label = '正组'
        share_flat = False
    else:
        share_exp_label = '对照组'
        share_flat = (shares_t == shares_prev)

    entry_idx = idx + 2
    end_idx = idx + 7
    entry_day = days[entry_idx] if entry_idx < n else ''
    end_day = days[end_idx] if end_idx < n else ''

    focus_entry = c588[entry_idx] if entry_idx < n else None
    focus_end = c588[end_idx] if end_idx < n else None
    p512_entry = c512[entry_idx] if entry_idx < n else None
    p512_end = c512[end_idx] if end_idx < n else None
    p159_entry = c159[entry_idx] if entry_idx < n else None
    p159_end = c159[end_idx] if end_idx < n else None

    if end_idx >= n:
        outcome_status = '尾部未完成'
        outcome_reason = '尾部交易日不足(T+7越界)'
        focus_ret = None
        focus_mdd = None
        r512_5d = None
        r159_5d = None
        ind_5d = None
        rel_ind_5d = None
    else:
        f_issue = _price_window_issue(c588, idx, end_idx)
        if f_issue is not None:
            outcome_status = '缺数或异常'
            outcome_reason = f'设备T至T+7窗口{f_issue}'
            focus_ret = None
            focus_mdd = None
            r512_5d = None
            r159_5d = None
            ind_5d = None
            rel_ind_5d = None
        else:
            outcome_status = '有效'
            outcome_reason = ''
            focus_ret = 100.0 * (focus_end / focus_entry - 1.0)
            focus_mdd = _rolling_mdd(c588, entry_idx, end_idx)
            r512_5d = _window_ret(c512, entry_idx, end_idx)
            r159_5d = _window_ret(c159, entry_idx, end_idx)
            ind_5d = (r512_5d + r159_5d) / 2.0 if (r512_5d is not None and r159_5d is not None) else None
            rel_ind_5d = (focus_ret - ind_5d) if ind_5d is not None else None

    return {
        'idx': idx,
        'day': days[idx],
        'year': days[idx][:4],
        'selected': selected,
        'dedup_status': '入选' if selected else '被占用',
        'blocked_by_day': blocked_by_day,
        'close_prev': close_prev,
        'close_t': close_t,
        'peak_20': peak_20,
        'dd_depth': dd_depth,
        't_ret_588': t_ret_588,
        't_ret_512': t_ret_512,
        't_ret_159': t_ret_159,
        'i_t': i_t,
        'r_t': r_t,
        't1_day': t1_day,
        't1_ret_588': t1_ret_588,
        't1_ret_512': t1_ret_512,
        't1_ret_159': t1_ret_159,
        'i_t1': i_t1,
        'r_t1': r_t1,
        'vol_t': vol_t,
        'vol_med5': vol_med5,
        'vol_t1': vol_t1,
        'vol_flat': vol_flat,
        'shares_prev': shares_prev,
        'shares_t': shares_t,
        'share_flat': share_flat,
        'rel_turn_label': rel_turn_label,
        'rel_turn_pos_t1_down': rel_turn_pos_t1_down,
        'ind_stab_label': ind_stab_label,
        'vol_exp_label': vol_exp_label,
        'share_exp_label': share_exp_label,
        'entry_day': entry_day,
        'end_day': end_day,
        'outcome_status': outcome_status,
        'outcome_reason': outcome_reason,
        'focus_entry_close': focus_entry,
        'focus_end_close': focus_end,
        'focus_5d_ret': focus_ret,
        'focus_5d_mdd': focus_mdd,
        'etf512480_entry_close': p512_entry,
        'etf512480_end_close': p512_end,
        'etf512480_5d_ret': r512_5d,
        'etf159995_entry_close': p159_entry,
        'etf159995_end_close': p159_end,
        'etf159995_5d_ret': r159_5d,
        'industry_5d_ret': ind_5d,
        'rel_industry_5d': rel_ind_5d,
    }


def detect_triggers_and_dedup(data: dict) -> list[dict]:
    """Find all raw deep-drawdown triggers and apply single shared lock-before-future dedup.

    Selecting T locks T+1..T+6; T+7 is eligible again. Never resets at New Year.
    """
    days = data['days']
    c588 = data['close_588170']
    n = len(days)

    raw_indices = []
    for i in range(19, n):
        if _price_window_issue(c588, i - 19, i) is not None:
            continue
        if not (c588[i] < c588[i - 1]):
            continue
        peak_20 = max(c588[k] for k in range(i - 19, i + 1))
        if not _is_dd_ge_10(c588[i], peak_20):
            continue
        raw_indices.append(i)

    events = []
    locked_until = -1
    locked_by = ''
    for idx in raw_indices:
        if idx < locked_until:
            events.append(_build_event_row(data, idx, selected=False, blocked_by_day=locked_by))
        else:
            locked_until = idx + 7
            locked_by = days[idx]
            events.append(_build_event_row(data, idx, selected=True, blocked_by_day=''))
    return events


def _summarize_group(rows: list[dict]) -> dict:
    tail_inc = sum(1 for r in rows if r['outcome_status'] == '尾部未完成')
    invalid = sum(1 for r in rows if r['outcome_status'] == '缺数或异常')
    valid = [r for r in rows if r['outcome_status'] == '有效']
    paired = [r for r in valid if r['rel_industry_5d'] is not None]
    ind_missing = len(valid) - len(paired)

    f_rets = [r['focus_5d_ret'] for r in valid]
    rel_rets = [r['rel_industry_5d'] for r in paired]
    mdds = [r['focus_5d_mdd'] for r in valid if r['focus_5d_mdd'] is not None]

    dd_vals = [r['dd_depth'] for r in valid]
    t_chgs = [r['t_ret_588'] for r in valid]
    t1_chgs = [r['t1_ret_588'] for r in valid if r['t1_ret_588'] is not None]

    by_year = defaultdict(int)
    for r in valid:
        by_year[r['year']] += 1

    up_count = sum(1 for r in valid if r['focus_5d_ret'] > 0.0)
    beat_count = sum(1 for r in paired if r['rel_industry_5d'] > 0.0)
    up_and_beat = sum(1 for r in paired if r['focus_5d_ret'] > 0.0 and r['rel_industry_5d'] > 0.0)

    counterexamples = [
        {
            'day': r['day'],
            'entry_day': r['entry_day'],
            'end_day': r['end_day'],
            'focus_5d_ret': r['focus_5d_ret'],
            'industry_5d_ret': r['industry_5d_ret'],
            'rel_industry_5d': r['rel_industry_5d'],
            'dd_depth': r['dd_depth'],
        }
        for r in valid
        if r['focus_5d_ret'] <= 0.0
    ]

    f_med = _median_raw(f_rets)
    rel_med = _median_raw(rel_rets)
    mdd_med = _median_raw(mdds)
    mdd_worst = min(mdds) if mdds else None

    return {
        'assigned': len(rows),
        'tail_incomplete': tail_inc,
        'invalid_or_jump': invalid,
        'focus_valid': len(valid),
        'industry_paired_valid': len(paired),
        'industry_missing': ind_missing,
        'up_count': up_count,
        'beat_industry_count': beat_count,
        'up_and_beat_count': up_and_beat,
        'focus_median_raw': f_med,
        'focus_median_ret': _round2(f_med),
        'rel_industry_median_raw': rel_med,
        'rel_industry_median': _round2(rel_med),
        'mdd_median_raw': mdd_med,
        'mdd_median': _round2(mdd_med),
        'mdd_worst_raw': mdd_worst,
        'mdd_worst': _round2(mdd_worst),
        'dd_depth_median_raw': _median_raw(dd_vals),
        'dd_depth_median': _round2(_median_raw(dd_vals)),
        't_chg_median_raw': _median_raw(t_chgs),
        't_chg_median': _round2(_median_raw(t_chgs)),
        't1_chg_median_raw': _median_raw(t1_chgs),
        't1_chg_median': _round2(_median_raw(t1_chgs)),
        'by_year': dict(sorted(by_year.items())),
        'counterexamples': counterexamples,
        'small_sample': len(paired) < MIN_SAMPLE,
    }


def summarize_comparison(pool: list[dict], label_field: str, extra_flags: dict | None = None) -> dict:
    start_mismatch = [r for r in pool if r[label_field] == '起点不符']
    start_missing = [r for r in pool if r[label_field] == '起点缺失']
    confirm_missing = [r for r in pool if r[label_field] == '确认缺失']
    pos_rows = [r for r in pool if r[label_field] == '正组']
    ctrl_rows = [r for r in pool if r[label_field] == '对照组']

    pos_sum = _summarize_group(pos_rows)
    ctrl_sum = _summarize_group(ctrl_rows)

    rel_spread_raw = (
        pos_sum['rel_industry_median_raw'] - ctrl_sum['rel_industry_median_raw']
        if (pos_sum['rel_industry_median_raw'] is not None and ctrl_sum['rel_industry_median_raw'] is not None)
        else None
    )
    focus_spread_raw = (
        pos_sum['focus_median_raw'] - ctrl_sum['focus_median_raw']
        if (pos_sum['focus_median_raw'] is not None and ctrl_sum['focus_median_raw'] is not None)
        else None
    )
    insuff = (
        pos_sum['industry_paired_valid'] < MIN_SAMPLE
        or ctrl_sum['industry_paired_valid'] < MIN_SAMPLE
    )

    out = {
        'pool_size': len(pool),
        'start_mismatch': len(start_mismatch),
        'start_missing': len(start_missing),
        'confirm_missing': len(confirm_missing),
        'indicator_missing_total': len(start_missing) + len(confirm_missing),
        'pos': pos_sum,
        'ctrl': ctrl_sum,
        'rel_industry_spread_raw': rel_spread_raw,
        'rel_industry_spread': _round2(rel_spread_raw),
        'focus_spread_raw': focus_spread_raw,
        'focus_spread': _round2(focus_spread_raw),
        'insufficient': insuff,
        'insufficient_note': SMALL_SAMPLE_NOTE if insuff else '',
    }
    if extra_flags:
        out.update(extra_flags)
    return out


def compute_comparability_vs_share(selected_events: list[dict], indicator_key: str, label_field: str) -> dict:
    """Recompute both indicator and share_expand on exact common dates where both labels & industry outcome are valid."""
    common = []
    losses = []
    for r in selected_events:
        ind_ok = r[label_field] in ('正组', '对照组')
        shr_ok = r['share_exp_label'] in ('正组', '对照组')
        out_ok = (r['outcome_status'] == '有效' and r['rel_industry_5d'] is not None)
        if ind_ok and shr_ok and out_ok:
            common.append(r)
        else:
            reasons = []
            if not ind_ok:
                reasons.append(f'{indicator_key}:{r[label_field]}')
            if not shr_ok:
                reasons.append(f"share_expand:{r['share_exp_label']}")
            if not out_ok:
                reasons.append(r['outcome_reason'] or ('行业5日缺失' if r['outcome_status'] == '有效' else r['outcome_status']))
            losses.append({'day': r['day'], 'reason': '；'.join(reasons)})

    ind_sum = summarize_comparison(common, label_field)
    shr_sum = summarize_comparison(common, 'share_exp_label')
    return {
        'indicator': indicator_key,
        'common_count': len(common),
        'common_days': [r['day'] for r in common],
        'loss_count': len(losses),
        'losses': losses,
        'indicator_on_common': {
            'pos_n': ind_sum['pos']['industry_paired_valid'],
            'ctrl_n': ind_sum['ctrl']['industry_paired_valid'],
            'pos_rel_med_raw': ind_sum['pos']['rel_industry_median_raw'],
            'pos_rel_med': ind_sum['pos']['rel_industry_median'],
            'ctrl_rel_med_raw': ind_sum['ctrl']['rel_industry_median_raw'],
            'ctrl_rel_med': ind_sum['ctrl']['rel_industry_median'],
            'rel_spread_raw': ind_sum['rel_industry_spread_raw'],
            'rel_spread': ind_sum['rel_industry_spread'],
            'insufficient': ind_sum['insufficient'],
            'insufficient_note': ind_sum['insufficient_note'],
        },
        'share_on_common': {
            'pos_n': shr_sum['pos']['industry_paired_valid'],
            'ctrl_n': shr_sum['ctrl']['industry_paired_valid'],
            'pos_rel_med_raw': shr_sum['pos']['rel_industry_median_raw'],
            'pos_rel_med': shr_sum['pos']['rel_industry_median'],
            'ctrl_rel_med_raw': shr_sum['ctrl']['rel_industry_median_raw'],
            'ctrl_rel_med': shr_sum['ctrl']['rel_industry_median'],
            'rel_spread_raw': shr_sum['rel_industry_spread_raw'],
            'rel_spread': shr_sum['rel_industry_spread'],
            'insufficient': shr_sum['insufficient'],
            'insufficient_note': shr_sum['insufficient_note'],
        },
    }


def run_turn_study(data: dict, baseline: dict | None = None) -> dict:
    """Execute complete Round 4 exploratory study on aligned fixed-window data."""
    all_events = detect_triggers_and_dedup(data)
    selected = [e for e in all_events if e['selected']]
    occupied = [e for e in all_events if not e['selected']]

    comparisons = {
        'rel_turn': summarize_comparison(
            selected, 'rel_turn_label',
            extra_flags={
                'title': '主问题：设备相对强弱反转',
                'pos_t1_focus_down_count': sum(1 for r in selected if r['rel_turn_pos_t1_down']),
            },
        ),
        'ind_stabilize': summarize_comparison(
            selected, 'ind_stab_label',
            extra_flags={'title': '次问题 1：半导体行业止跌'},
        ),
        'vol_expand': summarize_comparison(
            selected, 'vol_exp_label',
            extra_flags={
                'title': '次问题 2：设备成交量放大',
                'vol_flat_count': sum(1 for r in selected if r['vol_flat']),
            },
        ),
        'share_expand': summarize_comparison(
            selected, 'share_exp_label',
            extra_flags={
                'title': '参照：T 日扩份',
                'share_flat_count': sum(1 for r in selected if r['share_flat']),
            },
        ),
    }

    comparability = {
        'rel_turn': compute_comparability_vs_share(selected, 'rel_turn', 'rel_turn_label'),
        'ind_stabilize': compute_comparability_vs_share(selected, 'ind_stabilize', 'ind_stab_label'),
        'vol_expand': compute_comparability_vs_share(selected, 'vol_expand', 'vol_exp_label'),
    }

    overlap_sensitivity = summarize_comparison(
        all_events, 'rel_turn_label',
        extra_flags={
            'title': '主问题允许重叠敏感性对照（相关样本）',
            'correlated_sample': True,
            'pos_t1_focus_down_count': sum(1 for r in all_events if r['rel_turn_pos_t1_down']),
        },
    )

    years_present = sorted({r['year'] for r in selected} | {'2025', '2026'})
    year_splits = {}
    for y in years_present:
        y_pool = [r for r in selected if r['year'] == y]
        note = '2025 年数据自 2025-04-08 起，覆盖不完整' if y == '2025' else ''
        year_splits[y] = summarize_comparison(
            y_pool, 'rel_turn_label',
            extra_flags={
                'year': y,
                'note': note,
                'pos_t1_focus_down_count': sum(1 for r in y_pool if r['rel_turn_pos_t1_down']),
            },
        )

    days = data['days']
    return {
        'meta': {
            'fixed_start': FIXED_START,
            'fixed_end': FIXED_END,
            'trading_days': len(days),
            'first_day': days[0] if days else None,
            'last_day': days[-1] if days else None,
            'focus': FOCUS,
            'industry_codes': list(INDUSTRY_CODES),
            'price_basis': '未复权收盘价（不可解释为分红再投资收益）',
            'timestamp_note': '历史表仅含按日份额与行情，缺少真实盘中披露时戳',
        },
        'baseline': baseline if baseline is not None else {'status': 'unverified', 'ok': False, 'actual': {}, 'diffs': {}},
        'pool': {
            'raw_triggers': len(all_events),
            'selected_events': len(selected),
            'occupied_events': len(occupied),
            'selected_days': [e['day'] for e in selected],
            'occupied_details': [{'day': e['day'], 'blocked_by_day': e['blocked_by_day']} for e in occupied],
        },
        'comparisons': comparisons,
        'comparability_vs_share': comparability,
        'main_overlap_sensitivity': overlap_sensitivity,
        'main_year_splits': year_splits,
        'events': all_events,
    }


EVENT_CSV_FIELDS = [
    'day', 'year', 'dedup_status', 'selected', 'blocked_by_day',
    'close_prev', 'close_t', 'peak_20', 'dd_depth_pct',
    't_ret_588_pct', 't_ret_512_pct', 't_ret_159_pct', 'i_t_pct', 'r_t_pct',
    't1_day', 't1_ret_588_pct', 't1_ret_512_pct', 't1_ret_159_pct', 'i_t1_pct', 'r_t1_pct',
    'vol_t', 'vol_med5', 'vol_t1', 'vol_flat',
    'shares_prev', 'shares_t', 'share_flat',
    'rel_turn_label', 'rel_turn_pos_t1_down',
    'ind_stab_label', 'vol_exp_label', 'share_exp_label',
    'entry_day', 'end_day', 'outcome_status', 'outcome_reason',
    'focus_entry_close', 'focus_end_close', 'focus_5d_ret_pct', 'focus_5d_mdd_pct',
    'etf512480_entry_close', 'etf512480_end_close', 'etf512480_5d_ret_pct',
    'etf159995_entry_close', 'etf159995_end_close', 'etf159995_5d_ret_pct',
    'industry_5d_ret_pct', 'rel_industry_5d_pct',
]


def write_events_csv(path: Path, events: list[dict]) -> None:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=EVENT_CSV_FIELDS, lineterminator='\n')
    writer.writeheader()
    for e in events:
        writer.writerow({
            'day': e['day'],
            'year': e['year'],
            'dedup_status': e['dedup_status'],
            'selected': '1' if e['selected'] else '0',
            'blocked_by_day': e['blocked_by_day'],
            'close_prev': _fmt8(e['close_prev']),
            'close_t': _fmt8(e['close_t']),
            'peak_20': _fmt8(e['peak_20']),
            'dd_depth_pct': _fmt8(e['dd_depth']),
            't_ret_588_pct': _fmt8(e['t_ret_588']),
            't_ret_512_pct': _fmt8(e['t_ret_512']),
            't_ret_159_pct': _fmt8(e['t_ret_159']),
            'i_t_pct': _fmt8(e['i_t']),
            'r_t_pct': _fmt8(e['r_t']),
            't1_day': e['t1_day'],
            't1_ret_588_pct': _fmt8(e['t1_ret_588']),
            't1_ret_512_pct': _fmt8(e['t1_ret_512']),
            't1_ret_159_pct': _fmt8(e['t1_ret_159']),
            'i_t1_pct': _fmt8(e['i_t1']),
            'r_t1_pct': _fmt8(e['r_t1']),
            'vol_t': _fmt8(e['vol_t']),
            'vol_med5': _fmt8(e['vol_med5']),
            'vol_t1': _fmt8(e['vol_t1']),
            'vol_flat': '1' if e['vol_flat'] else '0',
            'shares_prev': _fmt8(e['shares_prev']),
            'shares_t': _fmt8(e['shares_t']),
            'share_flat': '1' if e['share_flat'] else '0',
            'rel_turn_label': e['rel_turn_label'],
            'rel_turn_pos_t1_down': '1' if e['rel_turn_pos_t1_down'] else '0',
            'ind_stab_label': e['ind_stab_label'],
            'vol_exp_label': e['vol_exp_label'],
            'share_exp_label': e['share_exp_label'],
            'entry_day': e['entry_day'],
            'end_day': e['end_day'],
            'outcome_status': e['outcome_status'],
            'outcome_reason': e['outcome_reason'],
            'focus_entry_close': _fmt8(e['focus_entry_close']),
            'focus_end_close': _fmt8(e['focus_end_close']),
            'focus_5d_ret_pct': _fmt8(e['focus_5d_ret']),
            'focus_5d_mdd_pct': _fmt8(e['focus_5d_mdd']),
            'etf512480_entry_close': _fmt8(e['etf512480_entry_close']),
            'etf512480_end_close': _fmt8(e['etf512480_end_close']),
            'etf512480_5d_ret_pct': _fmt8(e['etf512480_5d_ret']),
            'etf159995_entry_close': _fmt8(e['etf159995_entry_close']),
            'etf159995_end_close': _fmt8(e['etf159995_end_close']),
            'etf159995_5d_ret_pct': _fmt8(e['etf159995_5d_ret']),
            'industry_5d_ret_pct': _fmt8(e['industry_5d_ret']),
            'rel_industry_5d_pct': _fmt8(e['rel_industry_5d']),
        })
    path.write_bytes(('\ufeff' + buf.getvalue()).encode('utf-8'))


def _fmt_pct(val) -> str:
    return '—' if val is None else f'{float(val):+.2f}%'


def _fmt_pts(val) -> str:
    return '—' if val is None else f'{float(val):+.2f} 点'


def render_readme(result: dict) -> str:
    meta = result['meta']
    base = result['baseline']
    pool = result['pool']
    comps = result['comparisons']
    rel = comps['rel_turn']
    stopped = not base['ok']

    lines = [
        '# 588170 深度回撤后次日迹象研究（第四轮）',
        '',
        '> **定位与边界**：所有数字均为已看过历史样本的探索性样本内描述，**严禁生成买卖建议、交易信号或预测概率**。未复权收盘价不代表分红再投资收益；缺少盘中真实披露时戳；无法推断资金身份、收益因果或实盘可得性。',
        '',
    ]
    if stopped:
        lines += [
            f"## ⚠️ 第三轮冻结基线状态：`{base['status']}`（已禁用方向性结论）",
            '',
            f"- 差异明细：`{json.dumps(base.get('diffs', {}), ensure_ascii=False)}`",
            '',
        ]

    lines += [
        '## 1. 数据窗口与统一去重口径',
        '',
        f"- **固定区间**：`{meta['fixed_start']}` 至 `{meta['fixed_end']}`（`sh000300` 共 `{meta['trading_days']}` 个交易日）",
        '- **T 日触发**：588170 收盘低于前收，含 T 连续 20 个有效交易日回撤 $D \\ge 10\\%$（相邻绝对跳变 $\\le 21\\%$，不要求扩份/大盘/放量）。',
        f"- **全体共用一次去重**：选中 T 锁住 T+1 至 T+6，T+7 可再触发（跨年不重置，先锁窗后审未来，不补选）。共原始触发 `{pool['raw_triggers']}` 次，入选事件池 `{pool['selected_events']}` 次，被占用 `{pool['occupied_events']}` 次。",
        '- **确认与结果窗口**：T+1 收盘确认，T+2 收盘起算，T+7 收盘结束（将 T+1 确认涨幅排除在结果窗口之外）。行业 5 日收益为 512480 与 159995 各自完整区间收益的算术平均，先逐笔做差再取中位数。',
        '',
        '## 2. 四个预先固定的单项比较',
        '',
        '| 比较项 | 起点不符 | 指标缺失 | 正组(设备/行业配对) | 对照(设备/行业配对) | 正组相对行业中位 | 对照相对行业中位 | 差值(正−对照) | 样本提示 |',
        '|---|---:|---:|---|---|---:|---:|---:|---|',
    ]
    for k in ('rel_turn', 'ind_stabilize', 'vol_expand', 'share_expand'):
        c = comps[k]
        p, q = c['pos'], c['ctrl']
        lines.append(
            f"| {c['title']} | {c['start_mismatch']} | {c['indicator_missing_total']} "
            f"| {p['focus_valid']}/{p['industry_paired_valid']} | {q['focus_valid']}/{q['industry_paired_valid']} "
            f"| {'—' if stopped else _fmt_pts(p['rel_industry_median'])} "
            f"| {'—' if stopped else _fmt_pts(q['rel_industry_median'])} "
            f"| {'—' if stopped else _fmt_pts(c['rel_industry_spread'])} "
            f"| {c['insufficient_note'] or '≥20（仍属样本内描述）'} |"
        )

    lines += [
        '',
        f"- 主问题正组中 T+1 设备自身仍下跌次数：`{rel['pos_t1_focus_down_count']}`；设备放量对照组中量平次数：`{comps['vol_expand']['vol_flat_count']}`；扩份参照对照组中份额持平次数：`{comps['share_expand']['share_flat_count']}`。",
        '',
        '## 3. 与扩份参照的共同日期可比性检查',
        '',
    ]
    for k in ('rel_turn', 'ind_stabilize', 'vol_expand'):
        cb = result['comparability_vs_share'][k]
        ic = cb['indicator_on_common']
        sc = cb['share_on_common']
        lines.append(
            f"- **{comps[k]['title']} vs 扩份**：共同有效日期 `{cb['common_count']}` 个（损失 `{cb['loss_count']}` 个）；"
            f"该指标正/对照 `{ic['pos_n']}/{ic['ctrl_n']}` 差 `{'—' if stopped else _fmt_pts(ic['rel_spread'])}`；"
            f"同批日期扩份正/对照 `{sc['pos_n']}/{sc['ctrl_n']}` 差 `{'—' if stopped else _fmt_pts(sc['rel_spread'])}`。"
        )

    ov = result['main_overlap_sensitivity']
    lines += [
        '',
        '## 4. 主问题敏感性对照与分年切片',
        '',
        f"- **允许重叠敏感性对照（相关样本，全部 `{ov['pool_size']}` 次原始触发）**：正组配对 `{ov['pos']['industry_paired_valid']}` vs 对照 `{ov['ctrl']['industry_paired_valid']}`，相对行业中位数差 `{'—' if stopped else _fmt_pts(ov['rel_industry_spread'])}`。",
    ]
    for y, ys in sorted(result['main_year_splits'].items()):
        note_s = f"（{ys['note']}）" if ys.get('note') else ''
        lines.append(
            f"- **{y} 年主视图切片{note_s}**：正组配对 `{ys['pos']['industry_paired_valid']}` vs 对照 `{ys['ctrl']['industry_paired_valid']}`，差 `{'—' if stopped else _fmt_pts(ys['rel_industry_spread'])}`{('｜' + ys['insufficient_note']) if ys['insufficient'] else ''}。"
        )

    pos_ce = rel['pos']['counterexamples']
    lines += [
        '',
        '## 5. 主问题正组下跌反例',
        '',
        ('、'.join(f"{x['day']}（设备 {_fmt_pct(_round2(x['focus_5d_ret']))}，相对行业 {_fmt_pts(_round2(x['rel_industry_5d']))}）" for x in pos_ce) if pos_ce else '无'),
        '',
    ]
    return '\n'.join(lines)


def generate_turn_artifacts(
    db_path=None,
    out_dir=None,
    template_path=None,
    repo_root=None,
    skip_baseline: bool = False,
):
    """Run Round 4 study and write index.html, events.csv, summary.json, and README.md."""
    r_root = Path(repo_root) if repo_root else ROOT
    data = load_turn_data(db_path=db_path, start_day=FIXED_START, end_day=FIXED_END)
    if skip_baseline:
        baseline = {'status': 'unverified', 'ok': False, 'actual': {}, 'diffs': {'skipped': True}}
    else:
        baseline = verify_round3_frozen_baseline(db_path=db_path, repo_root=r_root)

    result = run_turn_study(data, baseline=baseline)

    target_dir = Path(out_dir) if out_dir else (DIST / '588170-turn')
    target_dir.mkdir(parents=True, exist_ok=True)

    write_events_csv(target_dir / 'events.csv', result['events'])

    summary_payload = {k: v for k, v in result.items() if k != 'events'}
    summary_json = json.dumps(summary_payload, ensure_ascii=False, indent=2, allow_nan=False)
    (target_dir / 'summary.json').write_text(summary_json + '\n', encoding='utf-8')

    tpl_path = Path(template_path) if template_path else (Path(__file__).resolve().parent / 'equipment_turn.html')
    template_html = tpl_path.read_text(encoding='utf-8')
    page_json = json.dumps(result, ensure_ascii=False, allow_nan=False).replace('</', '<\\/')
    html = template_html.replace('__TURN_DATA__', page_json)
    (target_dir / 'index.html').write_text(html, encoding='utf-8')

    (target_dir / 'README.md').write_text(render_readme(result), encoding='utf-8')
    return {
        'out_dir': str(target_dir),
        'result': result,
        'baseline_ok': baseline['ok'],
    }


def main():
    out = generate_turn_artifacts()
    res = out['result']
    rel = res['comparisons']['rel_turn']
    print(f"Output dir: {out['out_dir']}")
    print(f"Round3 Baseline: {res['baseline']['status']} (ok={res['baseline']['ok']})")
    print(f"Pool: raw={res['pool']['raw_triggers']}, selected={res['pool']['selected_events']}, occupied={res['pool']['occupied_events']}")
    print(
        f"Main (rel_turn): pos_paired={rel['pos']['industry_paired_valid']}, "
        f"ctrl_paired={rel['ctrl']['industry_paired_valid']}, "
        f"spread={rel['rel_industry_spread']}"
    )


if __name__ == '__main__':
    main()

"""Round 6 study: 588170 volume expansion vs drawdown depth & next-day rebound magnitude.

Read-only SQLite access (`mode=ro`, single read transaction) over the fixed 414-day
2025-04-08..2026-12-17 sh000300 calendar. Strictly enforces:
- Positive drawdown depth D = 100 * (1 - close[T] / peak_20)
- Exact Fraction arithmetic for |delta D| <= 2, |delta U| <= 1, boundaries, and tie-breaks
- Historical-only non-reusable matching (ctrl T+7 <= current T; lock pair before outcomes)
- Leave-one-out, leave-one-quarter-out, and fixed D stratification on Round 5 valid pool
- Round 5 frozen baseline + dist/588170-volume/events.csv cross-check (hides directional
  summaries on failure)
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import math
import sqlite3
import statistics
import sys
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = ROOT / 'data/history.sqlite'
DEFAULT_OUT = ROOT / 'dist/588170-balance'
TEMPLATE_HTML = Path(__file__).resolve().with_name('equipment_balance.html')

FIXED_START = '2025-04-08'
FIXED_END = '2026-12-17'

TOL_D = Fraction(2)
TOL_U = Fraction(1)
TOL_FLOAT = 1e-7

INSUFFICIENT_PAIR_NOTE = '可比样本不足，无法判断放量是否有稳定的额外解释力'
SPOTLIGHT_DAYS = ('2026-08-03', '2026-10-27')

ROUND5_BASELINE = {
    'common_days_count': 414,
    'raw_triggers': 57,
    'selected_events': 19,
    'occupied_events': 38,
    'industry_paired_valid': 18,
    'pos_paired': 5,
    'ctrl_paired': 7,
    'pos_dd_med_pos': 19.47,
    'ctrl_dd_med_pos': 11.16,
    'pos_t_ret_med': -4.55,
    'ctrl_t_ret_med': -2.89,
    'pos_t1_ret_med': 3.38,
    'ctrl_t1_ret_med': 1.84,
    'pos_focus_med': 2.76,
    'ctrl_focus_med': 0.51,
    'pos_rel_med': 2.05,
    'ctrl_rel_med': -1.44,
    'pos_up_and_beat': 2,
    'ctrl_up_and_beat': 3,
    'main_rel_spread': 3.49,
    'overlap_rel_spread': 0.56,
    'y2025_rel_spread': -0.04,
    'y2026_rel_spread': 4.98,
}


def file_sha256(path: Path) -> str | None:
    if not path.exists() or not path.is_file():
        return None
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(65536), b''):
            h.update(chunk)
    return h.hexdigest()


def _valid_pos(val) -> bool:
    if val is None:
        return False
    try:
        f = float(val)
    except (TypeError, ValueError):
        return False
    return math.isfinite(f) and f > 0.0


def _frac(val) -> Fraction:
    return Fraction(Decimal(str(val)))


def _jump_exceeds(prev_val: float, cur_val: float) -> bool:
    if not (_valid_pos(prev_val) and _valid_pos(cur_val)):
        return True
    p, c = _frac(prev_val), _frac(cur_val)
    return abs(c - p) * 100 > p * 21


def _dd_frac(close_t: float, peak_20: float) -> Fraction:
    return Fraction(100) * (1 - _frac(close_t) / _frac(peak_20))


def _u_frac(close_t: float, close_t1: float) -> Fraction:
    return Fraction(100) * (_frac(close_t1) / _frac(close_t) - 1)


def _round2(val):
    if val is None:
        return None
    f = float(val)
    if not math.isfinite(f):
        return None
    return round(f, 2)


def _fmt8(val) -> str:
    if val is None:
        return ''
    f = float(val)
    if not math.isfinite(f):
        return ''
    return f'{f:.8f}'


def _median_raw(vals: list[float]):
    clean = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    return float(statistics.median(clean)) if clean else None


def _price_window_issue(prices: list, start: int, end: int) -> str | None:
    if start < 0 or end >= len(prices):
        return '尾部未完成'
    for i in range(start, end + 1):
        if not _valid_pos(prices[i]):
            return '价格缺失'
        if i > start and _jump_exceeds(prices[i - 1], prices[i]):
            return '异常跳变(>21%)'
    return None


def _window_ret(prices: list, start: int, end: int):
    if _price_window_issue(prices, start, end) is not None:
        return None
    return (float(prices[end]) / float(prices[start]) - 1.0) * 100.0


def _day_quarter(day: str) -> str:
    m = int(day[5:7])
    q = (m - 1) // 3 + 1
    return f'{day[:4]}Q{q}'


def load_balance_data(db_path: Path | None = None) -> dict:
    """Read fixed 2025-04-08..2026-12-17 sh000300 calendar & aligned ETFs in single RO transaction."""
    db = Path(db_path) if db_path else DEFAULT_DB
    uri = f'file:{db.resolve().as_posix()}?mode=ro'
    con = sqlite3.connect(uri, uri=True)
    try:
        con.execute('BEGIN')
        cur = con.cursor()
        cur.execute(
            'SELECT day, close FROM daily WHERE symbol = ? AND day >= ? AND day <= ? ORDER BY day ASC',
            ('sh000300', FIXED_START, FIXED_END),
        )
        axis_rows = cur.fetchall()
        days = [r[0] for r in axis_rows]
        hs300 = [r[1] for r in axis_rows]

        close_maps = {'588170': {}, '512480': {}, '159995': {}}
        vol_588 = {}
        s2c = {'sh588170': '588170', 'sh512480': '512480', 'sz159995': '159995'}
        cur.execute(
            'SELECT symbol, day, close, volume FROM daily '
            'WHERE symbol IN (?, ?, ?) AND day >= ? AND day <= ?',
            ('sh588170', 'sh512480', 'sz159995', FIXED_START, FIXED_END),
        )
        for sym, day, close, vol in cur.fetchall():
            code = s2c[sym]
            close_maps[code][day] = close
            if code == '588170':
                vol_588[day] = vol
        con.rollback()
    finally:
        con.close()

    return {
        'db_path': str(db),
        'db_sha256': file_sha256(db),
        'days': days,
        'hs300': hs300,
        'close_588170': [close_maps['588170'].get(d) for d in days],
        'vol_588170': [vol_588.get(d) for d in days],
        'close_512480': [close_maps['512480'].get(d) for d in days],
        'close_159995': [close_maps['159995'].get(d) for d in days],
    }


def verify_round5_frozen_baseline(db_path: Path | None = None, repo_root: Path | None = None) -> dict:
    """Verify Round 5 in-memory results AND cross-check dist/588170-volume/events.csv (mandatory)."""
    root = Path(repo_root) if repo_root else ROOT
    db = Path(db_path) if db_path else (root / 'data/history.sqlite')
    diffs: list[dict] = []

    try:
        from tools.equipment_volume import load_volume_data, run_volume_study
        r5_data = load_volume_data(db_path=db)
        r5_res = run_volume_study(r5_data)
    except Exception as exc:
        return {
            'ok': False,
            'status': '第五轮基线运行失败',
            'allow_directional_conclusion': False,
            'csv_cross_checked': False,
            'diffs': [{'day': '', 'field': 'runtime', 'expected': 'ok', 'actual': str(exc), 'reason': '无法在内存中复现第五轮基线'}],
        }

    def _chk(field: str, actual, expected, day: str = ''):
        if actual != expected:
            diffs.append({
                'day': day,
                'field': field,
                'expected': expected,
                'actual': actual,
                'reason': f'第五轮基线不一致: {field}',
            })

    pool = r5_res['pool_588170']
    mc = r5_res['comparisons']['vol_up_vs_novol_up']
    pos, ctrl = mc['pos'], mc['ctrl']

    _chk('common_days_count', r5_res['meta']['common_days_count'], ROUND5_BASELINE['common_days_count'])
    _chk('raw_triggers', pool['raw_triggers'], ROUND5_BASELINE['raw_triggers'])
    _chk('selected_events', pool['selected_events'], ROUND5_BASELINE['selected_events'])
    _chk('occupied_events', pool['occupied_events'], ROUND5_BASELINE['occupied_events'])
    _chk('industry_paired_valid', pool['industry_paired_valid'], ROUND5_BASELINE['industry_paired_valid'])

    _chk('pos.industry_paired_valid', pos['industry_paired_valid'], ROUND5_BASELINE['pos_paired'])
    _chk('ctrl.industry_paired_valid', ctrl['industry_paired_valid'], ROUND5_BASELINE['ctrl_paired'])
    _chk('pos.t_dd_median_pos', abs(pos['t_dd_median']) if pos['t_dd_median'] is not None else None, ROUND5_BASELINE['pos_dd_med_pos'])
    _chk('ctrl.t_dd_median_pos', abs(ctrl['t_dd_median']) if ctrl['t_dd_median'] is not None else None, ROUND5_BASELINE['ctrl_dd_med_pos'])
    _chk('pos.t_ret_median', pos['t_ret_median'], ROUND5_BASELINE['pos_t_ret_med'])
    _chk('ctrl.t_ret_median', ctrl['t_ret_median'], ROUND5_BASELINE['ctrl_t_ret_med'])
    _chk('pos.t1_ret_median', pos['t1_ret_median'], ROUND5_BASELINE['pos_t1_ret_med'])
    _chk('ctrl.t1_ret_median', ctrl['t1_ret_median'], ROUND5_BASELINE['ctrl_t1_ret_med'])
    _chk('pos.focus_median', pos['focus_median'], ROUND5_BASELINE['pos_focus_med'])
    _chk('ctrl.focus_median', ctrl['focus_median'], ROUND5_BASELINE['ctrl_focus_med'])
    _chk('pos.rel_industry_median', pos['rel_industry_median'], ROUND5_BASELINE['pos_rel_med'])
    _chk('ctrl.rel_industry_median', ctrl['rel_industry_median'], ROUND5_BASELINE['ctrl_rel_med'])
    _chk('pos.up_and_beat_count', pos['up_and_beat_count'], ROUND5_BASELINE['pos_up_and_beat'])
    _chk('ctrl.up_and_beat_count', ctrl['up_and_beat_count'], ROUND5_BASELINE['ctrl_up_and_beat'])
    _chk('main.rel_industry_spread', mc['rel_industry_spread'], ROUND5_BASELINE['main_rel_spread'])
    _chk('overlap.rel_industry_spread', r5_res['overlap_sensitivity']['rel_industry_spread'], ROUND5_BASELINE['overlap_rel_spread'])
    _chk('by_year.2025.rel_industry_spread', r5_res['by_year']['2025']['rel_industry_spread'], ROUND5_BASELINE['y2025_rel_spread'])
    _chk('by_year.2026.rel_industry_spread', r5_res['by_year']['2026']['rel_industry_spread'], ROUND5_BASELINE['y2026_rel_spread'])

    r5_csv = root / 'dist/588170-volume/events.csv'
    csv_checked = False
    if not r5_csv.exists():
        diffs.append({
            'day': '',
            'field': 'r5_csv',
            'expected': str(r5_csv),
            'actual': 'missing',
            'reason': '缺少第五轮原产物 dist/588170-volume/events.csv，无法完成基线核对',
        })
    else:
        csv_checked = True
        with r5_csv.open('r', encoding='utf-8-sig', newline='') as f:
            csv_588 = [r for r in csv.DictReader(f) if r.get('fund') == '588170' and r.get('interval') == 'common']
        mem_588 = r5_res['events_588170']
        if len(csv_588) != len(mem_588):
            diffs.append({
                'day': '',
                'field': 'r5_csv.row_count',
                'expected': len(mem_588),
                'actual': len(csv_588),
                'reason': '第五轮 CSV 588170 行数与内存复现不一致',
            })
        else:
            for row, ev in zip(csv_588, mem_588):
                d = ev['day']
                for fk in ('day', 'dedup_status', 'blocked_by_day', 'comp_main_group', 'outcome_status'):
                    if row.get(fk, '') != ev[fk]:
                        diffs.append({'day': d, 'field': f'r5_csv.{fk}', 'expected': ev[fk], 'actual': row.get(fk, ''), 'reason': '第五轮 CSV 字段不一致'})
                rel_s = (row.get('rel_industry_5d_pts') or '').strip()
                if ev['rel_industry_5d'] is None:
                    if rel_s != '':
                        diffs.append({'day': d, 'field': 'r5_csv.rel_industry_5d_pts', 'expected': None, 'actual': rel_s, 'reason': '第五轮 CSV 缺失结果不一致'})
                else:
                    try:
                        af = float(rel_s)
                    except ValueError:
                        diffs.append({'day': d, 'field': 'r5_csv.rel_industry_5d_pts', 'expected': ev['rel_industry_5d'], 'actual': rel_s, 'reason': '第五轮 CSV 数值异常'})
                    else:
                        if abs(af - float(ev['rel_industry_5d'])) > TOL_FLOAT:
                            diffs.append({'day': d, 'field': 'r5_csv.rel_industry_5d_pts', 'expected': ev['rel_industry_5d'], 'actual': af, 'reason': '第五轮 CSV 相对行业收益不一致'})

    ok = len(diffs) == 0
    return {
        'ok': ok,
        'status': '一致' if ok else '第五轮基线存在差异',
        'allow_directional_conclusion': ok,
        'csv_cross_checked': csv_checked,
        'expected': ROUND5_BASELINE,
        'diffs': diffs[:100],
    }


def detect_balance_events(data: dict) -> list[dict]:
    """Detect 588170 deep-drawdown events, apply shared single dedup clock, compute T+1 signals & T+2..T+7 outcomes."""
    days = data['days']
    c588 = data['close_588170']
    v588 = data['vol_588170']
    c512 = data['close_512480']
    c159 = data['close_159995']
    n = len(days)

    raw_hits: list[tuple[int, float, Fraction]] = []
    for i in range(19, n):
        if _price_window_issue(c588, i - 19, i) is not None:
            continue
        if _frac(c588[i]) >= _frac(c588[i - 1]):
            continue
        peak_20 = max(float(c588[k]) for k in range(i - 19, i + 1))
        d_f = _dd_frac(float(c588[i]), peak_20)
        if d_f < Fraction(10):
            continue
        raw_hits.append((i, peak_20, d_f))

    events: list[dict] = []
    lock_until = -1
    lock_day = ''
    for idx, peak_20, d_f in raw_hits:
        if idx > lock_until:
            selected = True
            blocked_by = ''
            lock_until = idx + 6
            lock_day = days[idx]
        else:
            selected = False
            blocked_by = lock_day

        c_tm1 = float(c588[idx - 1])
        c_t = float(c588[idx])
        t_ret = (c_t / c_tm1 - 1.0) * 100.0
        d_pct = float(d_f)

        # T+1 close confirmation (strictly <= T+1)
        t1_idx = idx + 1
        c_t1 = float(c588[t1_idx]) if (t1_idx < n and _valid_pos(c588[t1_idx])) else None
        u_f = None
        u_pct = None
        t1_dir = '缺失'
        if t1_idx < n and _valid_pos(c588[t1_idx]) and not _jump_exceeds(c_t, float(c588[t1_idx])):
            u_f = _u_frac(c_t, float(c588[t1_idx]))
            u_pct = float(u_f)
            if _frac(c588[t1_idx]) > _frac(c588[idx]):
                t1_dir = '上涨'
            elif _frac(c588[t1_idx]) < _frac(c588[idx]):
                t1_dir = '下跌'
            else:
                t1_dir = '平盘'

        vol_med5 = None
        vol_t1 = float(v588[t1_idx]) if (t1_idx < n and _valid_pos(v588[t1_idx])) else None
        vol_status = '缺失'
        if idx >= 4 and t1_idx < n:
            wvols = [v588[k] for k in range(idx - 4, idx + 1)]
            if all(_valid_pos(v) for v in wvols) and _valid_pos(v588[t1_idx]):
                vol_med5 = float(statistics.median([float(v) for v in wvols]))
                vol_status = '放量' if float(v588[t1_idx]) > vol_med5 else '未放量'

        if t1_dir == '上涨' and vol_status == '放量':
            cand_group = '放量上涨'
        elif t1_dir == '上涨' and vol_status == '未放量':
            cand_group = '未放量上涨'
        else:
            cand_group = ''

        # Outcome window: T+2 close to T+7 close (checked AFTER T+1 signals)
        t2_idx, t7_idx = idx + 2, idx + 7
        t7_day = days[t7_idx] if t7_idx < n else ''
        if t7_idx >= n:
            outcome_status = '尾部未完成'
        else:
            issue = _price_window_issue(c588, idx, t7_idx)
            outcome_status = '有效' if issue is None else issue

        focus_5d = _window_ret(c588, t2_idx, t7_idx) if outcome_status == '有效' else None
        ind_5d = None
        rel_ind = None
        if t7_idx < n:
            r512 = _window_ret(c512, t2_idx, t7_idx)
            r159 = _window_ret(c159, t2_idx, t7_idx)
            if r512 is not None and r159 is not None:
                ind_5d = (r512 + r159) / 2.0
                if focus_5d is not None:
                    rel_ind = focus_5d - ind_5d

        events.append({
            'idx': idx,
            'day': days[idx],
            't7_day': t7_day,
            'year': days[idx][:4],
            'quarter': _day_quarter(days[idx]),
            'selected': selected,
            'dedup_status': '入选' if selected else '被占用',
            'blocked_by_day': blocked_by,
            'close_t_minus_1': c_tm1,
            'close_t': c_t,
            'close_t1': c_t1,
            'peak_20': peak_20,
            'D_frac': d_f,
            'D_pct': d_pct,
            'U_frac': u_f,
            'U_pct': u_pct,
            't_ret': t_ret,
            'vol_med5': vol_med5,
            'vol_t1': vol_t1,
            'vol_status': vol_status,
            't1_dir': t1_dir,
            'cand_group': cand_group,
            'outcome_status': outcome_status,
            'focus_5d_ret': focus_5d,
            'industry_5d_ret': ind_5d,
            'rel_industry_5d': rel_ind,
            # Populated by coverage & matching stages
            'any_time_tol_count': None,
            'hist_completed_tol_count': None,
            'match_status': '',
            'matched_ctrl_day': '',
            'unmatched_reason': '',
        })
    return events


def _range_stats(vals: list[float]) -> dict:
    clean = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    if not clean:
        return {'count': 0, 'min': None, 'median': None, 'max': None, 'min_raw': None, 'max_raw': None}
    return {
        'count': len(clean),
        'min': _round2(min(clean)),
        'median': _round2(statistics.median(clean)),
        'max': _round2(max(clean)),
        'min_raw': min(clean),
        'max_raw': max(clean),
    }


def _range_overlap(pos_s: dict, ctrl_s: dict) -> dict:
    if pos_s['count'] == 0 or ctrl_s['count'] == 0:
        return {'has_overlap': False, 'low': None, 'high': None}
    lo = max(pos_s['min_raw'], ctrl_s['min_raw'])
    hi = min(pos_s['max_raw'], ctrl_s['max_raw'])
    if lo > hi:
        return {'has_overlap': False, 'low': None, 'high': None}
    return {'has_overlap': True, 'low': _round2(lo), 'high': _round2(hi)}


def compute_coverage_and_matching(events: list[dict]) -> tuple[dict, dict, list[dict]]:
    """Section A (descriptive coverage) + Section B (historical-only non-reusable matching)."""
    sel = [e for e in events if e['selected']]
    pos_cands = [e for e in sel if e['cand_group'] == '放量上涨']
    ctrl_cands = [e for e in sel if e['cand_group'] == '未放量上涨']

    # Section A: descriptive range & overlap (<= T+1 only)
    features = {}
    for key, fld in (('D_pct', 'D_pct'), ('U_pct', 'U_pct'), ('t_ret', 't_ret')):
        ps = _range_stats([e[fld] for e in pos_cands])
        cs = _range_stats([e[fld] for e in ctrl_cands])
        features[key] = {'pos': ps, 'ctrl': cs, 'overlap': _range_overlap(ps, cs)}

    per_pos_coverage = []
    for e in pos_cands:
        any_tol = [
            c for c in ctrl_cands
            if abs(e['D_frac'] - c['D_frac']) <= TOL_D and abs(e['U_frac'] - c['U_frac']) <= TOL_U
        ]
        hist_tol = [c for c in any_tol if c['idx'] + 7 <= e['idx']]
        e['any_time_tol_count'] = len(any_tol)
        e['hist_completed_tol_count'] = len(hist_tol)
        per_pos_coverage.append({
            'day': e['day'],
            'D_pct': _round2(e['D_pct']),
            'U_pct': _round2(e['U_pct']),
            't_ret': _round2(e['t_ret']),
            'any_time_tol_count': len(any_tol),
            'any_time_tol_days': [c['day'] for c in any_tol],
            'hist_completed_tol_count': len(hist_tol),
            'hist_completed_tol_days': [c['day'] for c in hist_tol],
        })

    coverage = {
        'pos_candidate_count': len(pos_cands),
        'ctrl_candidate_count': len(ctrl_cands),
        'features': features,
        'per_pos': per_pos_coverage,
        'note': '全样本覆盖仅用于描述性检查，不用于分配配对，也不作为历史可用性证据',
    }

    # Section B: Historical-only matching (ctrl T+7 <= current T; exact Fraction; non-reusable; lock before outcomes)
    used_ctrl_indices: set[int] = set()
    pair_rows: list[dict] = []

    for e in pos_cands:
        hist_completed = [c for c in ctrl_cands if c['idx'] + 7 <= e['idx']]
        within_tol = [
            c for c in hist_completed
            if abs(e['D_frac'] - c['D_frac']) <= TOL_D and abs(e['U_frac'] - c['U_frac']) <= TOL_U
        ]
        already_used = [c for c in within_tol if c['idx'] in used_ctrl_indices]
        avail = [c for c in within_tol if c['idx'] not in used_ctrl_indices]

        if avail:
            # Exact Fraction tie-break: smallest |ΔD|, then smallest |ΔU|, then most recent date (-idx)
            chosen = min(
                avail,
                key=lambda c: (abs(e['D_frac'] - c['D_frac']), abs(e['U_frac'] - c['U_frac']), -c['idx']),
            )
            used_ctrl_indices.add(chosen['idx'])
            cross_year = (e['year'] != chosen['year'])
            abs_d = float(abs(e['D_frac'] - chosen['D_frac']))
            abs_u = float(abs(e['U_frac'] - chosen['U_frac']))
            t_ret_diff = e['t_ret'] - chosen['t_ret']

            # Lock pair FIRST, only now inspect outcomes (no swap if missing!)
            pos_y, ctrl_y = e['rel_industry_5d'], chosen['rel_industry_5d']
            pos_f, ctrl_f = e['focus_5d_ret'], chosen['focus_5d_ret']
            pair_y_diff = (pos_y - ctrl_y) if (pos_y is not None and ctrl_y is not None) else None
            pair_f_diff = (pos_f - ctrl_f) if (pos_f is not None and ctrl_f is not None) else None

            if pair_y_diff is not None:
                mstatus = '配对可算'
                ureason = ''
            else:
                mstatus = '配对但收益缺失'
                miss_parts = []
                if pos_y is None:
                    miss_parts.append(f"放量日({e['day']})缺少有效行业收益")
                if ctrl_y is None:
                    miss_parts.append(f"对照日({chosen['day']})缺少有效行业收益")
                ureason = '；'.join(miss_parts) + '（锁定后不换人）'

            e['match_status'] = mstatus
            e['matched_ctrl_day'] = chosen['day']
            e['unmatched_reason'] = ureason

            pair_rows.append({
                'pos_day': e['day'],
                'pos_D_pct': e['D_pct'],
                'pos_U_pct': e['U_pct'],
                'pos_t_ret': e['t_ret'],
                'total_ctrl_candidates': len(ctrl_cands),
                'hist_completed_count': len(hist_completed),
                'within_tol_count': len(within_tol),
                'already_used_count': len(already_used),
                'matched': True,
                'computable': pair_y_diff is not None,
                'match_status': mstatus,
                'ctrl_day': chosen['day'],
                'ctrl_t7_day': chosen['t7_day'],
                'cross_year': cross_year,
                'abs_delta_D': abs_d,
                'abs_delta_U': abs_u,
                't_ret_diff': t_ret_diff,
                'pos_y': pos_y,
                'ctrl_y': ctrl_y,
                'pair_y_diff': pair_y_diff,
                'pos_focus_5d': pos_f,
                'ctrl_focus_5d': ctrl_f,
                'pair_focus_diff': pair_f_diff,
                'unmatched_reason': ureason,
            })
        else:
            if len(hist_completed) == 0:
                ureason = '无已完结历史对照(对照T+7须≤当前T)'
            elif len(within_tol) == 0:
                ureason = '历史已完结对照均超出限差(|ΔD|>2或|ΔU|>1)'
            else:
                ureason = '符合限差的历史对照均已被更早事件占用(不可复用)'

            e['match_status'] = '无法匹配'
            e['matched_ctrl_day'] = ''
            e['unmatched_reason'] = ureason

            pair_rows.append({
                'pos_day': e['day'],
                'pos_D_pct': e['D_pct'],
                'pos_U_pct': e['U_pct'],
                'pos_t_ret': e['t_ret'],
                'total_ctrl_candidates': len(ctrl_cands),
                'hist_completed_count': len(hist_completed),
                'within_tol_count': len(within_tol),
                'already_used_count': len(already_used),
                'matched': False,
                'computable': False,
                'match_status': '无法匹配',
                'ctrl_day': '',
                'ctrl_t7_day': '',
                'cross_year': False,
                'abs_delta_D': None,
                'abs_delta_U': None,
                't_ret_diff': None,
                'pos_y': e['rel_industry_5d'],
                'ctrl_y': None,
                'pair_y_diff': None,
                'pos_focus_5d': e['focus_5d_ret'],
                'ctrl_focus_5d': None,
                'pair_focus_diff': None,
                'unmatched_reason': ureason,
            })

    matched_list = [p for p in pair_rows if p['matched']]
    comp_list = [p for p in pair_rows if p['computable']]
    pair_y_med_raw = _median_raw([p['pair_y_diff'] for p in comp_list])
    pair_f_med_raw = _median_raw([p['pair_focus_diff'] for p in comp_list if p['pair_focus_diff'] is not None])
    insufficient = len(comp_list) < 20

    # Unmatched full-sample group median spread (kept strictly separate from paired diff!)
    pos_valid_y = [e['rel_industry_5d'] for e in pos_cands if e['rel_industry_5d'] is not None]
    ctrl_valid_y = [e['rel_industry_5d'] for e in ctrl_cands if e['rel_industry_5d'] is not None]
    full_pos_med = _median_raw(pos_valid_y)
    full_ctrl_med = _median_raw(ctrl_valid_y)
    full_spread_raw = (full_pos_med - full_ctrl_med) if (full_pos_med is not None and full_ctrl_med is not None) else None

    matching = {
        'pos_candidate_count': len(pos_cands),
        'ctrl_candidate_count': len(ctrl_cands),
        'matched_pairs_count': len(matched_list),
        'computable_pairs_count': len(comp_list),
        'unmatched_count': len(pos_cands) - len(matched_list),
        'cross_year_pairs_count': sum(1 for p in matched_list if p['cross_year']),
        'paired_y_diff_median_raw': pair_y_med_raw,
        'paired_y_diff_median': _round2(pair_y_med_raw),
        'paired_focus_diff_median_raw': pair_f_med_raw,
        'paired_focus_diff_median': _round2(pair_f_med_raw),
        'unmatched_full_sample_pos_n': len(pos_valid_y),
        'unmatched_full_sample_ctrl_n': len(ctrl_valid_y),
        'unmatched_full_sample_spread_raw': full_spread_raw,
        'unmatched_full_sample_spread': _round2(full_spread_raw),
        'insufficient': insufficient,
        'judgement_note': INSUFFICIENT_PAIR_NOTE if insufficient else '可比配对数达到 20 对门槛',
        'pairs': pair_rows,
    }
    return coverage, matching, pair_rows


def compute_influence_and_strata(events: list[dict]) -> tuple[dict, dict, list[dict]]:
    """Section C: Leave-one-out, leave-one-quarter-out, and fixed D stratification on Round 5 valid main pool."""
    pool = [
        e for e in events
        if e['selected'] and e['cand_group'] in ('放量上涨', '未放量上涨') and e['rel_industry_5d'] is not None
    ]
    pos_all = [e for e in pool if e['cand_group'] == '放量上涨']
    ctrl_all = [e for e in pool if e['cand_group'] == '未放量上涨']

    orig_pos_med = _median_raw([e['rel_industry_5d'] for e in pos_all])
    orig_ctrl_med = _median_raw([e['rel_industry_5d'] for e in ctrl_all])
    orig_spread_raw = (orig_pos_med - orig_ctrl_med) if (orig_pos_med is not None and orig_ctrl_med is not None) else None

    def _sign(v: float) -> int:
        return 1 if v > 0 else (-1 if v < 0 else 0)

    def _run_drop(mode: str, keys: list[tuple[str, str, callable]]) -> tuple[dict, list[dict]]:
        rows = []
        for drop_key, drop_grp, keep_fn in keys:
            rem = [e for e in pool if keep_fn(e)]
            rp = [e['rel_industry_5d'] for e in rem if e['cand_group'] == '放量上涨']
            rc = [e['rel_industry_5d'] for e in rem if e['cand_group'] == '未放量上涨']
            comp = (len(rp) > 0 and len(rc) > 0)
            if comp:
                sp_raw = _median_raw(rp) - _median_raw(rc)
                delta_raw = (sp_raw - orig_spread_raw) if orig_spread_raw is not None else None
                flipped = (_sign(sp_raw) != _sign(orig_spread_raw)) if orig_spread_raw is not None else None
            else:
                sp_raw = None
                delta_raw = None
                flipped = None
            rows.append({
                'mode': mode,
                'dropped_key': drop_key,
                'dropped_group': drop_grp,
                'pos_n': len(rp),
                'ctrl_n': len(rc),
                'computable': comp,
                'spread_raw': sp_raw,
                'spread': _round2(sp_raw),
                'delta_from_orig_raw': delta_raw,
                'delta_from_orig': _round2(delta_raw),
                'sign_flipped': flipped,
            })

        comp_rows = [r for r in rows if r['computable']]
        spreads = [r['spread_raw'] for r in comp_rows]
        deltas = [abs(r['delta_from_orig_raw']) for r in comp_rows if r['delta_from_orig_raw'] is not None]
        max_abs = max(deltas) if deltas else None
        most_infl = (
            [r['dropped_key'] for r in comp_rows if r['delta_from_orig_raw'] is not None and abs(abs(r['delta_from_orig_raw']) - max_abs) <= 1e-12]
            if max_abs is not None else []
        )
        same_sign = sum(1 for r in comp_rows if r['sign_flipped'] is False)
        flipped_cnt = sum(1 for r in comp_rows if r['sign_flipped'] is True)
        summary = {
            'orig_pos_n': len(pos_all),
            'orig_ctrl_n': len(ctrl_all),
            'orig_spread_raw': orig_spread_raw,
            'orig_spread': _round2(orig_spread_raw),
            'total_drops': len(rows),
            'computable_count': len(comp_rows),
            'uncomputable_count': len(rows) - len(comp_rows),
            'same_sign_count': same_sign,
            'sign_flipped_count': flipped_cnt,
            'min_spread_raw': min(spreads) if spreads else None,
            'min_spread': _round2(min(spreads)) if spreads else None,
            'max_spread_raw': max(spreads) if spreads else None,
            'max_spread': _round2(max(spreads)) if spreads else None,
            'max_abs_delta_raw': max_abs,
            'max_abs_delta': _round2(max_abs),
            'most_influential_keys': most_infl,
            'rows': rows,
        }
        return summary, rows

    ev_keys = [(e['day'], e['cand_group'], (lambda x, d=e['day']: x['day'] != d)) for e in pool]
    loo_sum, loo_rows = _run_drop('event', ev_keys)

    quarters = sorted(set(e['quarter'] for e in pool))
    q_keys = [(q, '季度', (lambda x, qq=q: x['quarter'] != qq)) for q in quarters]
    loqo_sum, loqo_rows = _run_drop('quarter', q_keys)

    # Fixed D stratification: [10%,15%), [15%,20%), >=20%
    bins_spec = (
        ('[10%,15%)', lambda d: Fraction(10) <= d < Fraction(15)),
        ('[15%,20%)', lambda d: Fraction(15) <= d < Fraction(20)),
        ('>=20%', lambda d: d >= Fraction(20)),
    )
    strata_rows = []
    for label, pred in bins_spec:
        sub_p = [e for e in pos_all if pred(e['D_frac'])]
        sub_c = [e for e in ctrl_all if pred(e['D_frac'])]
        py = _median_raw([e['rel_industry_5d'] for e in sub_p])
        cy = _median_raw([e['rel_industry_5d'] for e in sub_c])
        sp_y = (py - cy) if (py is not None and cy is not None) else None
        pu = _median_raw([e['U_pct'] for e in sub_p])
        cu = _median_raw([e['U_pct'] for e in sub_c])
        sp_u = (pu - cu) if (pu is not None and cu is not None) else None
        pt = _median_raw([e['t_ret'] for e in sub_p])
        ct = _median_raw([e['t_ret'] for e in sub_c])
        sp_t = (pt - ct) if (pt is not None and ct is not None) else None
        strata_rows.append({
            'bin': label,
            'pos_n': len(sub_p),
            'ctrl_n': len(sub_c),
            'single_sided': (len(sub_p) == 0) != (len(sub_c) == 0),
            'pos_y_median_raw': py,
            'pos_y_median': _round2(py),
            'ctrl_y_median_raw': cy,
            'ctrl_y_median': _round2(cy),
            'y_spread_raw': sp_y,
            'y_spread': _round2(sp_y),
            'pos_u_median': _round2(pu),
            'ctrl_u_median': _round2(cu),
            'u_diff': _round2(sp_u),
            'pos_t_ret_median': _round2(pt),
            'ctrl_t_ret_median': _round2(ct),
            't_ret_diff': _round2(sp_t),
            'pos_days': [e['day'] for e in sub_p],
            'ctrl_days': [e['day'] for e in sub_c],
        })

    strata = {
        'bins': strata_rows,
        'pos_sum': sum(b['pos_n'] for b in strata_rows),
        'ctrl_sum': sum(b['ctrl_n'] for b in strata_rows),
        'counts_conserved': (
            sum(b['pos_n'] for b in strata_rows) == len(pos_all)
            and sum(b['ctrl_n'] for b in strata_rows) == len(ctrl_all)
        ),
    }

    influence = {'leave_one_out': loo_sum, 'leave_one_quarter_out': loqo_sum}
    return influence, strata, (loo_rows + loqo_rows)


def _serialize_event(e: dict) -> dict:
    return {k: v for k, v in e.items() if k not in ('D_frac', 'U_frac')}


def run_balance_study(data: dict, baseline: dict | None = None) -> dict:
    events = detect_balance_events(data)
    coverage, matching, pair_rows = compute_coverage_and_matching(events)
    influence, strata, infl_rows = compute_influence_and_strata(events)

    spotlight = []
    by_day = {e['day']: e for e in events if e['selected']}
    for sd in SPOTLIGHT_DAYS:
        ev = by_day.get(sd)
        if ev:
            spotlight.append({
                'day': sd,
                'cand_group': ev['cand_group'],
                'D_pct': _round2(ev['D_pct']),
                'U_pct': _round2(ev['U_pct']),
                't_ret': _round2(ev['t_ret']),
                'any_time_tol_count': ev['any_time_tol_count'],
                'hist_completed_tol_count': ev['hist_completed_tol_count'],
                'match_status': ev['match_status'],
                'matched_ctrl_day': ev['matched_ctrl_day'],
                'unmatched_reason': ev['unmatched_reason'],
                'rel_industry_5d': _round2(ev['rel_industry_5d']),
            })

    sel = [e for e in events if e['selected']]
    return {
        'meta': {
            'generated_at': dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'db_sha256': data.get('db_sha256'),
            'fixed_range': [FIXED_START, FIXED_END],
            'trading_days': len(data['days']),
            'tolerance_D_pts': 2.0,
            'tolerance_U_pts': 1.0,
            'd_sign_note': '本轮回撤深度 D 为正数：100 × (1 − T收盘 / 20日最高收盘)',
            'exploratory_disclaimer': '本轮为已看过样本的事后探索，不构成因果证据、独立样本外验证、预测概率或交易建议',
        },
        'baseline': baseline if baseline is not None else {'ok': False, 'status': '未执行', 'allow_directional_conclusion': False, 'diffs': []},
        'pool': {
            'raw_triggers': len(events),
            'selected_events': len(sel),
            'occupied_events': len(events) - len(sel),
            'pos_candidates': coverage['pos_candidate_count'],
            'ctrl_candidates': coverage['ctrl_candidate_count'],
        },
        'coverage': coverage,
        'matching': matching,
        'spotlight': spotlight,
        'influence': influence,
        'drawdown_strata': strata,
        'events': [_serialize_event(e) for e in events],
        'pair_rows': pair_rows,
        'influence_rows': infl_rows,
    }


def _write_csv(path: Path, columns: list[str], rows: list[list[str]]) -> None:
    lines = [','.join(columns)] + [','.join(r) for r in rows]
    path.write_bytes(('\ufeff' + '\n'.join(lines) + '\n').encode('utf-8'))


def write_all_csvs(out_dir: Path, result: dict) -> None:
    ev_cols = [
        'day', 't7_day', 'quarter', 'dedup_status', 'blocked_by_day',
        'close_t_minus_1', 'close_t', 'close_t1', 'peak_20',
        'D_pct', 'U_pct', 't_ret_pct', 'vol_med5', 'vol_t1',
        'vol_status', 't1_dir', 'cand_group', 'outcome_status',
        'focus_5d_ret_pct', 'industry_5d_ret_pct', 'rel_industry_5d_pts',
        'any_time_tol_count', 'hist_completed_tol_count',
        'match_status', 'matched_ctrl_day', 'unmatched_reason',
    ]
    ev_rows = [
        [
            e['day'], e['t7_day'], e['quarter'], e['dedup_status'], e['blocked_by_day'],
            _fmt8(e['close_t_minus_1']), _fmt8(e['close_t']), _fmt8(e['close_t1']), _fmt8(e['peak_20']),
            _fmt8(e['D_pct']), _fmt8(e['U_pct']), _fmt8(e['t_ret']), _fmt8(e['vol_med5']), _fmt8(e['vol_t1']),
            e['vol_status'], e['t1_dir'], e['cand_group'], e['outcome_status'],
            _fmt8(e['focus_5d_ret']), _fmt8(e['industry_5d_ret']), _fmt8(e['rel_industry_5d']),
            '' if e['any_time_tol_count'] is None else str(e['any_time_tol_count']),
            '' if e['hist_completed_tol_count'] is None else str(e['hist_completed_tol_count']),
            e['match_status'], e['matched_ctrl_day'], e['unmatched_reason'].replace(',', '；'),
        ]
        for e in result['events']
    ]
    _write_csv(out_dir / 'events.csv', ev_cols, ev_rows)

    pair_cols = [
        'pos_day', 'pos_D_pct', 'pos_U_pct', 'pos_t_ret_pct',
        'total_ctrl_candidates', 'hist_completed_count', 'within_tol_count', 'already_used_count',
        'match_status', 'ctrl_day', 'ctrl_t7_day', 'cross_year',
        'abs_delta_D_pts', 'abs_delta_U_pts', 't_ret_diff_pts',
        'pos_y_pts', 'ctrl_y_pts', 'pair_y_diff_pts',
        'pos_focus_5d_pct', 'ctrl_focus_5d_pct', 'pair_focus_diff_pts', 'unmatched_reason',
    ]
    pair_rows = [
        [
            p['pos_day'], _fmt8(p['pos_D_pct']), _fmt8(p['pos_U_pct']), _fmt8(p['pos_t_ret']),
            str(p['total_ctrl_candidates']), str(p['hist_completed_count']),
            str(p['within_tol_count']), str(p['already_used_count']),
            p['match_status'], p['ctrl_day'], p['ctrl_t7_day'], '1' if p['cross_year'] else '0',
            _fmt8(p['abs_delta_D']), _fmt8(p['abs_delta_U']), _fmt8(p['t_ret_diff']),
            _fmt8(p['pos_y']), _fmt8(p['ctrl_y']), _fmt8(p['pair_y_diff']),
            _fmt8(p['pos_focus_5d']), _fmt8(p['ctrl_focus_5d']), _fmt8(p['pair_focus_diff']),
            p['unmatched_reason'].replace(',', '；'),
        ]
        for p in result['pair_rows']
    ]
    _write_csv(out_dir / 'pairs.csv', pair_cols, pair_rows)

    infl_cols = [
        'mode', 'dropped_key', 'dropped_group', 'pos_n', 'ctrl_n',
        'computable', 'spread_pts', 'delta_from_orig_pts', 'sign_flipped',
    ]
    infl_rows = [
        [
            r['mode'], r['dropped_key'], r['dropped_group'], str(r['pos_n']), str(r['ctrl_n']),
            '1' if r['computable'] else '0', _fmt8(r['spread_raw']), _fmt8(r['delta_from_orig_raw']),
            '' if r['sign_flipped'] is None else ('1' if r['sign_flipped'] else '0'),
        ]
        for r in result['influence_rows']
    ]
    _write_csv(out_dir / 'influence.csv', infl_cols, infl_rows)


def _fmt_pts(val) -> str:
    return '—' if val is None else f'{val:+.2f} 个百分点'


def render_readme(result: dict) -> str:
    m = result['meta']
    b = result['baseline']
    if not b.get('ok'):
        lines = [
            '# 观潮 · 第六轮研究诊断报告（第五轮基线核验未通过）',
            '',
            f"- 数据库 SHA-256：`{m['db_sha256']}`",
            f"- 核验状态：**{b.get('status')}**（已按规则隐藏全部方向性摘要与研究结论）",
            '',
            '## 基线差异诊断',
        ]
        for d in b.get('diffs', []):
            lines.append(f"- {d.get('day') or '全局'} `{d.get('field')}`：预期 `{d.get('expected')}`，实际 `{d.get('actual')}`（{d.get('reason')}）")
        return '\n'.join(lines) + '\n'

    mt = result['matching']
    loo = result['influence']['leave_one_out']
    loqo = result['influence']['leave_one_quarter_out']
    st = result['drawdown_strata']

    lines = [
        '# 观潮 · 第六轮研究报告｜588170 放量上涨与超跌程度可比性检验',
        '',
        f"> {m['exploratory_disclaimer']}。",
        '',
        '## 1. 可比性首屏结论',
        f"- 数据库 SHA-256：`{m['db_sha256']}`；固定区间 `{m['fixed_range'][0]}` 至 `{m['fixed_range'][1]}`（{m['trading_days']} 日）",
        f"- 候选样本（截至 T+1）：放量上涨 **{mt['pos_candidate_count']}** 次，未放量上涨 **{mt['ctrl_candidate_count']}** 次",
        f"- 历史严格配对（对照 T+7 ≤ 当前 T，|ΔD| ≤ 2、|ΔU| ≤ 1，不复用）：匹配 **{mt['matched_pairs_count']}** 对，可算收益 **{mt['computable_pairs_count']}** 对（跨年 {mt['cross_year_pairs_count']} 对）",
        f"- 可判断程度：**{mt['judgement_note']}**",
        f"- 逐对相对行业收益差中位数：**{_fmt_pts(mt['paired_y_diff_median'])}**（逐对设备差：{_fmt_pts(mt['paired_focus_diff_median'])}）",
        f"- 未匹配全样本原组差（严格区分于逐对差）：{_fmt_pts(mt['unmatched_full_sample_spread'])}（{mt['unmatched_full_sample_pos_n']} vs {mt['unmatched_full_sample_ctrl_n']}）",
        '',
        '## 2. 逐笔历史配对明细',
        '| 放量日 | D(%) | U(%) | 历史已完结 | 限差内 | 状态 | 对照日 | 逐对相对行业差 | 说明 |',
        '|---|---:|---:|---:|---:|---|---|---:|---|',
    ]
    for p in mt['pairs']:
        lines.append(
            f"| {p['pos_day']} | {p['pos_D_pct']:.2f} | {p['pos_U_pct']:+.2f} | {p['hist_completed_count']} | {p['within_tol_count']} "
            f"| {p['match_status']} | {p['ctrl_day'] or '—'} | {_fmt_pts(_round2(p['pair_y_diff']))} | {p['unmatched_reason'] or ('跨年配对' if p['cross_year'] else '—')} |"
        )

    lines += [
        '',
        '## 3. 少数样本影响（逐笔与逐季剔除）',
        f"- 逐笔剔除：可算 {loo['computable_count']}/{loo['total_drops']} 次，差值范围 {_fmt_pts(loo['min_spread'])} 至 {_fmt_pts(loo['max_spread'])}，同号 {loo['same_sign_count']} 次、变号 {loo['sign_flipped_count']} 次；影响最大日期：{', '.join(loo['most_influential_keys']) or '—'}（变化 {_fmt_pts(loo['max_abs_delta'])}）",
        f"- 逐季剔除：可算 {loqo['computable_count']}/{loqo['total_drops']} 次（不可算 {loqo['uncomputable_count']} 次不计入分母），差值范围 {_fmt_pts(loqo['min_spread'])} 至 {_fmt_pts(loqo['max_spread'])}，同号 {loqo['same_sign_count']} 次、变号 {loqo['sign_flipped_count']} 次",
        '',
        '## 4. 固定回撤深度分层（仅拆分第五轮有效主样本）',
        '| D 区间 | 放量人数 | 未放量人数 | 放量 Y 中位 | 未放量 Y 中位 | 差值 | 剩余 U 差 / T日涨跌差 |',
        '|---|---:|---:|---:|---:|---:|---|',
    ]
    for b_row in st['bins']:
        lines.append(
            f"| {b_row['bin']} | {b_row['pos_n']} | {b_row['ctrl_n']} | {_fmt_pts(b_row['pos_y_median'])} "
            f"| {_fmt_pts(b_row['ctrl_y_median'])} | {_fmt_pts(b_row['y_spread'])} "
            f"| {_fmt_pts(b_row['u_diff'])} / {_fmt_pts(b_row['t_ret_diff'])} |"
        )
    lines += [
        f"- 分层计数守恒校验：放量合计 {st['pos_sum']}、未放量合计 {st['ctrl_sum']}（守恒：{'是' if st['counts_conserved'] else '否'}）",
        '',
        '## 5. 局限与声明',
        '- 样本少、同号次数不能替代可比性与样本外检验。完整核验见同目录 `audit.json` 与 `verification.json`。',
    ]
    return '\n'.join(lines) + '\n'


def render_html_from_result(result: dict) -> str:
    tpl = TEMPLATE_HTML.read_text(encoding='utf-8')
    payload = {k: v for k, v in result.items() if k not in ('pair_rows', 'influence_rows')}
    embedded = json.dumps(payload, ensure_ascii=False, allow_nan=False).replace('</', '<\\/')
    return tpl.replace('__BALANCE_DATA_JSON__', embedded)


def generate_balance_artifacts(
    db_path: Path | None = None,
    out_dir: Path | None = None,
    repo_root: Path | None = None,
    skip_baseline: bool = False,
) -> dict:
    root = Path(repo_root) if repo_root else ROOT
    db = Path(db_path) if db_path else (root / 'data/history.sqlite')
    out = Path(out_dir) if out_dir else (root / 'dist/588170-balance')
    out.mkdir(parents=True, exist_ok=True)

    data = load_balance_data(db_path=db)
    baseline = (
        {'ok': True, 'status': '测试模式跳过', 'allow_directional_conclusion': True, 'csv_cross_checked': False, 'diffs': []}
        if skip_baseline
        else verify_round5_frozen_baseline(db_path=db, repo_root=root)
    )
    result = run_balance_study(data, baseline=baseline)

    write_all_csvs(out, result)
    summary_payload = {k: v for k, v in result.items() if k not in ('events', 'pair_rows', 'influence_rows')}
    (out / 'summary.json').write_text(
        json.dumps(summary_payload, ensure_ascii=False, indent=2, allow_nan=False) + '\n',
        encoding='utf-8',
    )
    (out / 'README.md').write_text(render_readme(result), encoding='utf-8')
    (out / 'index.html').write_text(render_html_from_result(result), encoding='utf-8')
    return result


def main(argv=None) -> int:
    generate_balance_artifacts()
    return 0


if __name__ == '__main__':
    sys.exit(main())

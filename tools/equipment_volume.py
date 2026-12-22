"""Round 5 study: 588170 post-drawdown volume-price behavior & longer semiconductor history.

Read-only SQLite access (`mode=ro`, single read transaction). Strictly enforces:
- Fixed intervals: early (2021-12-13..2025-04-07) and common (2025-04-08..2026-12-17)
- Zero cross-interval borrowing of lookback, volume, or outcome windows
- Independent per-fund/per-interval single dedup clock (T+1..T+6 locked, T+7 re-entry)
- Exact Decimal 10% drawdown and 21% jump boundaries; unadjusted closes
- T+1 close confirmation -> T+2 close entry -> T+7 close exit (5 trading days)
- Diff before rounding; strict JSON (allow_nan=False); UTF-8 BOM CSV with 8dp precision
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
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = ROOT / 'data/history.sqlite'
DEFAULT_OUT = ROOT / 'dist/588170-volume'
TEMPLATE_HTML = Path(__file__).resolve().with_name('equipment_volume.html')

EARLY_START = '2021-12-13'
EARLY_END = '2025-04-07'
COMMON_START = '2025-04-08'
COMMON_END = '2026-12-17'

SMALL_SAMPLE_NOTE = '样本不足，无法判断是否稳定'
JOINT_CAVEAT = '该描述不能证明因果或独立预测贡献'
INDUSTRY_CAVEAT = '两只行业 ETF 高度相关，不直接累加样本，亦不将行业历史等同于 588170 设备 ETF 历史'

ROUND4_BASELINE = {
    'days_count': 414,
    'raw_triggers': 57,
    'selected_events': 19,
    'occupied_events': 38,
    'jump_day': '2026-07-02',
    'vol_pos_paired': 8,
    'vol_ctrl_paired': 10,
    'vol_pos_rel_med': 1.42,
    'vol_ctrl_rel_med': -0.11,
    'vol_rel_spread': 1.52,
    'rel_pos_paired': 5,
    'rel_ctrl_paired': 9,
    'rel_spread': -1.84,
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


def _dec(val) -> Decimal:
    return Decimal(str(val))


def _jump_exceeds(prev_val: float, cur_val: float) -> bool:
    if not (_valid_pos(prev_val) and _valid_pos(cur_val)):
        return True
    p, c = _dec(prev_val), _dec(cur_val)
    return abs(c - p) * Decimal(100) > p * Decimal(21)


def _is_dd_ge_10(close_t: float, peak_20: float) -> bool:
    if not (_valid_pos(close_t) and _valid_pos(peak_20)):
        return False
    return (_dec(peak_20) - _dec(close_t)) * Decimal(10) >= _dec(peak_20)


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


def _daily_ret(prices: list, idx: int):
    if idx <= 0 or idx >= len(prices):
        return None
    if not (_valid_pos(prices[idx - 1]) and _valid_pos(prices[idx])):
        return None
    if _jump_exceeds(prices[idx - 1], prices[idx]):
        return None
    return (float(prices[idx]) / float(prices[idx - 1]) - 1.0) * 100.0


def _window_ret(prices: list, start: int, end: int):
    if _price_window_issue(prices, start, end) is not None:
        return None
    return (float(prices[end]) / float(prices[start]) - 1.0) * 100.0


def _rolling_mdd(prices: list, start: int, end: int):
    if _price_window_issue(prices, start, end) is not None:
        return None
    peak = float(prices[start])
    worst = 0.0
    for i in range(start, end + 1):
        c = float(prices[i])
        if c > peak:
            peak = c
        dd = (c / peak - 1.0) * 100.0
        if dd < worst:
            worst = dd
    return worst


def load_volume_data(db_path: Path | None = None) -> dict:
    """Single read-only transaction reading history.sqlite, strictly sliced into early & common."""
    db = Path(db_path) if db_path else DEFAULT_DB
    uri = f'file:{db.resolve().as_posix()}?mode=ro'
    con = sqlite3.connect(uri, uri=True)
    try:
        con.execute('BEGIN')
        cur = con.cursor()
        cur.execute(
            'SELECT day, close FROM daily WHERE symbol = ? AND day >= ? AND day <= ? ORDER BY day ASC',
            ('sh000300', EARLY_START, COMMON_END),
        )
        axis_rows = cur.fetchall()
        all_days = [r[0] for r in axis_rows]
        hs300_map = {r[0]: r[1] for r in axis_rows}

        close_maps = {'588170': {}, '512480': {}, '159995': {}}
        vol_maps = {'588170': {}, '512480': {}, '159995': {}}
        sym_to_code = {'sh588170': '588170', 'sh512480': '512480', 'sz159995': '159995'}
        cur.execute(
            'SELECT symbol, day, close, volume FROM daily '
            'WHERE symbol IN (?, ?, ?) AND day >= ? AND day <= ?',
            ('sh588170', 'sh512480', 'sz159995', EARLY_START, COMMON_END),
        )
        for sym, day, close, vol in cur.fetchall():
            code = sym_to_code[sym]
            close_maps[code][day] = close
            vol_maps[code][day] = vol

        cur.execute(
            'SELECT day, shares FROM units WHERE code = ? AND day >= ? AND day <= ?',
            ('588170', COMMON_START, COMMON_END),
        )
        shares_588170_map = {r[0]: r[1] for r in cur.fetchall()}
        con.rollback()
    finally:
        con.close()

    def _slice_interval(start_d: str, end_d: str, include_588170: bool) -> dict:
        days = [d for d in all_days if start_d <= d <= end_d]
        out = {
            'start_day': start_d,
            'end_day': end_d,
            'days': days,
            'hs300': [hs300_map.get(d) for d in days],
            'close': {
                '512480': [close_maps['512480'].get(d) for d in days],
                '159995': [close_maps['159995'].get(d) for d in days],
            },
            'volume': {
                '512480': [vol_maps['512480'].get(d) for d in days],
                '159995': [vol_maps['159995'].get(d) for d in days],
            },
        }
        if include_588170:
            out['close']['588170'] = [close_maps['588170'].get(d) for d in days]
            out['volume']['588170'] = [vol_maps['588170'].get(d) for d in days]
            out['shares_588170'] = [shares_588170_map.get(d) for d in days]
        return out

    return {
        'db_path': str(db),
        'db_sha256': file_sha256(db),
        'early': _slice_interval(EARLY_START, EARLY_END, include_588170=False),
        'common': _slice_interval(COMMON_START, COMMON_END, include_588170=True),
    }


def _round4_jump_diffs(events, *, from_csv=False):
    """Round 4 stores the exclusion category and specific cause separately."""
    day = ROUND4_BASELINE['jump_day']
    rows = [event for event in events if event.get('day') == day]
    prefix = 'r4_csv.' if from_csv else ''
    diffs = []

    def mismatch(field, expected, actual):
        diffs.append(dict(day=day, field=prefix + field, expected=expected, actual=actual,
                          reason='第四轮异常跳价排除记录不一致'))

    if len(rows) != 1:
        mismatch('jump_event_count', 1, len(rows))
        return diffs
    row = rows[0]
    expected = {
        'selected': '1' if from_csv else True,
        'outcome_status': '缺数或异常',
        'outcome_reason': '设备T至T+7窗口相邻涨跌超21%',
    }
    if from_csv:
        expected.update(dedup_status='入选', focus_5d_ret_pct='', rel_industry_5d_pct='')
    else:
        expected.update(focus_5d_ret=None, rel_industry_5d=None)
    for key, value in expected.items():
        if key not in row or row[key] != value:
            mismatch(key, value, row.get(key, '字段缺失'))
    return diffs


def verify_round4_frozen_baseline(db_path: Path | None = None, repo_root: Path | None = None) -> dict:
    """Verify Round 4 frozen baseline in memory + cross-check dist/588170-turn/events.csv if present."""
    root = Path(repo_root) if repo_root else ROOT
    db = Path(db_path) if db_path else (root / 'data/history.sqlite')
    diffs: list[dict] = []

    try:
        from tools.equipment_turn import load_turn_data, run_turn_study
        r4_data = load_turn_data(db_path=db)
        r4_res = run_turn_study(r4_data)
    except Exception as exc:
        return {
            'ok': False,
            'status': '基线运行失败',
            'allow_directional_conclusion': False,
            'diffs': [{'field': 'runtime', 'expected': 'ok', 'actual': str(exc), 'reason': '无法在内存中复现第四轮基线'}],
        }

    def _chk(field: str, actual, expected, day: str = ''):
        if actual != expected:
            diffs.append({
                'day': day,
                'field': field,
                'expected': expected,
                'actual': actual,
                'reason': f'第四轮基线不一致: {field}',
            })

    pool = r4_res['pool']
    vol_c = r4_res['comparisons']['vol_expand']
    rel_c = r4_res['comparisons']['rel_turn']

    _chk('days_count', r4_res['meta']['trading_days'], ROUND4_BASELINE['days_count'])
    _chk('raw_triggers', pool['raw_triggers'], ROUND4_BASELINE['raw_triggers'])
    _chk('selected_events', pool['selected_events'], ROUND4_BASELINE['selected_events'])
    _chk('occupied_events', pool['occupied_events'], ROUND4_BASELINE['occupied_events'])

    ev_jump = next((e for e in r4_res['events'] if e['day'] == ROUND4_BASELINE['jump_day']), None)
    diffs.extend(_round4_jump_diffs(r4_res['events']))

    _chk('vol_expand.pos.industry_paired_valid', vol_c['pos']['industry_paired_valid'], ROUND4_BASELINE['vol_pos_paired'])
    _chk('vol_expand.ctrl.industry_paired_valid', vol_c['ctrl']['industry_paired_valid'], ROUND4_BASELINE['vol_ctrl_paired'])
    _chk('vol_expand.pos.rel_industry_median', vol_c['pos']['rel_industry_median'], ROUND4_BASELINE['vol_pos_rel_med'])
    _chk('vol_expand.ctrl.rel_industry_median', vol_c['ctrl']['rel_industry_median'], ROUND4_BASELINE['vol_ctrl_rel_med'])
    _chk('vol_expand.rel_industry_spread', vol_c['rel_industry_spread'], ROUND4_BASELINE['vol_rel_spread'])
    _chk('rel_turn.pos.industry_paired_valid', rel_c['pos']['industry_paired_valid'], ROUND4_BASELINE['rel_pos_paired'])
    _chk('rel_turn.ctrl.industry_paired_valid', rel_c['ctrl']['industry_paired_valid'], ROUND4_BASELINE['rel_ctrl_paired'])
    _chk('rel_turn.rel_industry_spread', rel_c['rel_industry_spread'], ROUND4_BASELINE['rel_spread'])

    csv_checked = False
    r4_csv = root / 'dist/588170-turn/events.csv'
    if r4_csv.exists():
        csv_checked = True
        with r4_csv.open('r', encoding='utf-8-sig', newline='') as f:
            csv_rows = list(csv.DictReader(f))
        diffs.extend(_round4_jump_diffs(csv_rows, from_csv=True))
        mem_all = [e['day'] for e in r4_res['events']]
        mem_sel = [e['day'] for e in r4_res['events'] if e['selected']]
        mem_occ = [e['day'] for e in r4_res['events'] if not e['selected']]
        csv_all = [r['day'] for r in csv_rows]
        csv_sel = [r['day'] for r in csv_rows if r.get('dedup_status') == '入选']
        csv_occ = [r['day'] for r in csv_rows if r.get('dedup_status') == '被占用']
        if csv_all != mem_all:
            diffs.append({'day': '', 'field': 'r4_csv.trigger_days', 'expected': len(mem_all), 'actual': len(csv_all), 'reason': '原第四轮 CSV 触发日期与内存复现不一致'})
        if csv_sel != mem_sel:
            diffs.append({'day': '', 'field': 'r4_csv.selected_days', 'expected': len(mem_sel), 'actual': len(csv_sel), 'reason': '原第四轮 CSV 入选日期与内存复现不一致'})
        if csv_occ != mem_occ:
            diffs.append({'day': '', 'field': 'r4_csv.occupied_days', 'expected': len(mem_occ), 'actual': len(csv_occ), 'reason': '原第四轮 CSV 被占用日期与内存复现不一致'})

    ok = len(diffs) == 0
    return {
        'ok': ok,
        'status': '一致' if ok else '基线存在差异',
        'allow_directional_conclusion': ok,
        'csv_cross_checked': csv_checked,
        'expected': ROUND4_BASELINE,
        'actual': {
            'days_count': r4_res['meta']['trading_days'],
            'raw_triggers': pool['raw_triggers'],
            'selected_events': pool['selected_events'],
            'occupied_events': pool['occupied_events'],
            'jump_day_status': ev_jump.get('outcome_status') if ev_jump else None,
            'vol_pos_paired': vol_c['pos']['industry_paired_valid'],
            'vol_ctrl_paired': vol_c['ctrl']['industry_paired_valid'],
            'vol_pos_rel_med': vol_c['pos']['rel_industry_median'],
            'vol_ctrl_rel_med': vol_c['ctrl']['rel_industry_median'],
            'vol_rel_spread': vol_c['rel_industry_spread'],
            'rel_pos_paired': rel_c['pos']['industry_paired_valid'],
            'rel_ctrl_paired': rel_c['ctrl']['industry_paired_valid'],
            'rel_spread': rel_c['rel_industry_spread'],
        },
        'diffs': diffs,
    }


def compute_interval_coverage(interval_data: dict, funds: list[str]) -> dict:
    axis_days = len(interval_data['days'])
    cov = {
        'start_day': interval_data['start_day'],
        'end_day': interval_data['end_day'],
        'axis_days': axis_days,
        'funds': {},
    }
    for code in funds:
        closes = interval_data['close'].get(code, [])
        vols = interval_data['volume'].get(code, [])
        vc = sum(1 for v in closes if _valid_pos(v))
        vv = sum(1 for v in vols if _valid_pos(v))
        cov['funds'][code] = {
            'axis_days': axis_days,
            'valid_close_days': vc,
            'missing_close_days': axis_days - vc,
            'valid_volume_days': vv,
            'missing_volume_days': axis_days - vv,
        }
    return cov


def detect_fund_events(
    interval_data: dict,
    fund_code: str,
    interval_key: str,
    include_industry_bench: bool = False,
    include_shares: bool = False,
) -> list[dict]:
    """Detect triggers, apply single dedup clock, compute T+1 signals & T+2..T+7 outcomes."""
    days = interval_data['days']
    closes = interval_data['close'][fund_code]
    vols = interval_data['volume'][fund_code]
    hs300 = interval_data['hs300']
    c512 = interval_data['close'].get('512480', [])
    c159 = interval_data['close'].get('159995', [])
    shares = interval_data.get('shares_588170', []) if include_shares else []
    n = len(days)

    raw_indices: list[tuple[int, float]] = []
    for i in range(19, n):
        if _price_window_issue(closes, i - 19, i) is not None:
            continue
        if float(closes[i]) >= float(closes[i - 1]):
            continue
        peak_20 = max(float(closes[k]) for k in range(i - 19, i + 1))
        if not _is_dd_ge_10(float(closes[i]), peak_20):
            continue
        raw_indices.append((i, peak_20))

    events: list[dict] = []
    lock_until = -1
    lock_day = ''
    for idx, peak_20 in raw_indices:
        if idx > lock_until:
            selected = True
            blocked_by = ''
            lock_until = idx + 6
            lock_day = days[idx]
        else:
            selected = False
            blocked_by = lock_day

        c_tm1 = float(closes[idx - 1])
        c_t = float(closes[idx])
        dd_depth = (c_t / peak_20 - 1.0) * 100.0
        t_ret = (c_t / c_tm1 - 1.0) * 100.0

        # T+1 close confirmation (strictly <= T+1)
        t1_idx = idx + 1
        c_t1 = float(closes[t1_idx]) if (t1_idx < n and _valid_pos(closes[t1_idx])) else None
        t1_ret = None
        t1_dir = '缺失'
        t1_issue = ''
        if t1_idx >= n:
            t1_issue = 'T+1尾部未完成'
        elif not _valid_pos(closes[t1_idx]):
            t1_issue = 'T+1价格缺失'
        elif _jump_exceeds(c_t, float(closes[t1_idx])):
            t1_issue = 'T+1异常跳变(>21%)'
        else:
            t1_ret = (float(closes[t1_idx]) / c_t - 1.0) * 100.0
            d_t = _dec(closes[idx])
            d_t1 = _dec(closes[t1_idx])
            if d_t1 > d_t:
                t1_dir = '上涨'
            elif d_t1 < d_t:
                t1_dir = '下跌'
            else:
                t1_dir = '平盘'

        # Recover T-day drop: close[T+1] >= close[T-1]
        if t1_dir in ('上涨', '下跌', '平盘'):
            recover_status = '完全收复' if _dec(closes[t1_idx]) >= _dec(closes[idx - 1]) else '未完全收复'
        else:
            recover_status = '缺失'

        # Volume expansion: 6 volumes T-4..T and T+1 must all be positive & finite
        vol_med5 = None
        vol_t1 = float(vols[t1_idx]) if (t1_idx < n and _valid_pos(vols[t1_idx])) else None
        vol_status = '缺失'
        vol_flat = False
        if idx >= 4 and t1_idx < n:
            win_vols = [vols[k] for k in range(idx - 4, idx + 1)]
            if all(_valid_pos(v) for v in win_vols) and _valid_pos(vols[t1_idx]):
                vol_med5 = float(statistics.median([float(v) for v in win_vols]))
                vt1 = float(vols[t1_idx])
                if vt1 > vol_med5:
                    vol_status = '放量'
                elif vt1 == vol_med5:
                    vol_status = '未放量'
                    vol_flat = True
                else:
                    vol_status = '未放量'

        # Shares (T vs T-1, only for 588170)
        sh_tm1 = float(shares[idx - 1]) if (include_shares and idx >= 1 and _valid_pos(shares[idx - 1])) else None
        sh_t = float(shares[idx]) if (include_shares and _valid_pos(shares[idx])) else None
        share_status = '缺失'
        share_flat = False
        if include_shares and sh_tm1 is not None and sh_t is not None:
            if sh_t > sh_tm1:
                share_status = '扩份'
            elif sh_t == sh_tm1:
                share_status = '未扩份'
                share_flat = True
            else:
                share_status = '未扩份'

        # Outcome window: T+2 close to T+7 close (target continuity checked T..T+7)
        t2_idx = idx + 2
        t7_idx = idx + 7
        c_t2 = float(closes[t2_idx]) if (t2_idx < n and _valid_pos(closes[t2_idx])) else None
        c_t7 = float(closes[t7_idx]) if (t7_idx < n and _valid_pos(closes[t7_idx])) else None

        if t7_idx >= n:
            outcome_status = '尾部未完成'
        else:
            issue = _price_window_issue(closes, idx, t7_idx)
            outcome_status = '有效' if issue is None else issue

        target_5d_ret = None
        target_mdd_5d = None
        if outcome_status == '有效':
            target_5d_ret = _window_ret(closes, t2_idx, t7_idx)
            target_mdd_5d = _rolling_mdd(closes, t2_idx, t7_idx)

        # Industry benchmark (512480 & 159995, ONLY for 588170)
        industry_5d_ret = None
        rel_industry_5d = None
        ind_issue = ''
        if include_industry_bench and t7_idx < n:
            r512 = _window_ret(c512, t2_idx, t7_idx)
            r159 = _window_ret(c159, t2_idx, t7_idx)
            if r512 is not None and r159 is not None:
                industry_5d_ret = (r512 + r159) / 2.0
                if target_5d_ret is not None:
                    rel_industry_5d = target_5d_ret - industry_5d_ret
            else:
                ind_issue = '行业基准缺失或跳变'

        # HS300 benchmark (for all funds/intervals)
        hs300_5d_ret = None
        rel_hs300_5d = None
        if t7_idx < n:
            rhs = _window_ret(hs300, t2_idx, t7_idx)
            if rhs is not None:
                hs300_5d_ret = rhs
                if target_5d_ret is not None:
                    rel_hs300_5d = target_5d_ret - hs300_5d_ret

        # Preset comparison labels
        if t1_dir == '上涨' and vol_status == '放量':
            comp_main = '正组'
        elif t1_dir == '上涨' and vol_status == '未放量':
            comp_main = '对照组'
        else:
            comp_main = ''

        if vol_status == '放量' and t1_dir == '上涨':
            comp_sub1 = '正组'
        elif vol_status == '放量' and t1_dir == '下跌':
            comp_sub1 = '对照组'
        else:
            comp_sub1 = ''

        if vol_status == '放量' and t1_dir == '上涨' and recover_status == '完全收复':
            comp_sub2 = '正组'
        elif vol_status == '放量' and t1_dir == '上涨' and recover_status == '未完全收复':
            comp_sub2 = '对照组'
        else:
            comp_sub2 = ''

        if t1_dir == '下跌' and vol_status == '放量':
            comp_ctrl = '正组'
        elif t1_dir == '下跌' and vol_status == '未放量':
            comp_ctrl = '对照组'
        else:
            comp_ctrl = ''

        if include_shares and vol_status in ('放量', '未放量') and share_status in ('扩份', '未扩份'):
            joint_cell = f'{share_status}_{vol_status}'
        else:
            joint_cell = ''

        excl_parts = []
        if not selected:
            excl_parts.append(f'被{blocked_by}占用')
        if outcome_status != '有效':
            excl_parts.append(outcome_status)
        if t1_issue:
            excl_parts.append(t1_issue)
        if ind_issue:
            excl_parts.append(ind_issue)

        events.append({
            'fund': fund_code,
            'interval': interval_key,
            'idx': idx,
            'day': days[idx],
            'year': days[idx][:4],
            'selected': selected,
            'dedup_status': '入选' if selected else '被占用',
            'blocked_by_day': blocked_by,
            'close_t_minus_1': c_tm1,
            'close_t': c_t,
            'close_t1': c_t1,
            'close_t2': c_t2,
            'close_t7': c_t7,
            'peak_20': peak_20,
            'dd_depth': dd_depth,
            't_ret': t_ret,
            't1_ret': t1_ret,
            'vol_med5': vol_med5,
            'vol_t1': vol_t1,
            'shares_t_minus_1': sh_tm1,
            'shares_t': sh_t,
            'vol_status': vol_status,
            'vol_flat': vol_flat,
            't1_dir': t1_dir,
            'recover_status': recover_status,
            'share_status': share_status,
            'share_flat': share_flat,
            'outcome_status': outcome_status,
            'exclude_reason': '; '.join(excl_parts),
            'target_5d_ret': target_5d_ret,
            'target_mdd_5d': target_mdd_5d,
            'industry_5d_ret': industry_5d_ret,
            'rel_industry_5d': rel_industry_5d,
            'hs300_5d_ret': hs300_5d_ret,
            'rel_hs300_5d': rel_hs300_5d,
            'comp_main_group': comp_main,
            'comp_sub1_group': comp_sub1,
            'comp_sub2_group': comp_sub2,
            'comp_ctrl_group': comp_ctrl,
            'joint_2x2_cell': joint_cell,
        })

    return events


def _summarize_group_industry(rows: list[dict]) -> dict:
    focus_rows = [r for r in rows if r['target_5d_ret'] is not None]
    paired_rows = [r for r in rows if r['rel_industry_5d'] is not None]

    focus_vals = [r['target_5d_ret'] for r in focus_rows]
    rel_vals = [r['rel_industry_5d'] for r in paired_rows]
    mdd_vals = [r['target_mdd_5d'] for r in focus_rows if r['target_mdd_5d'] is not None]

    focus_med_raw = _median_raw(focus_vals)
    rel_med_raw = _median_raw(rel_vals)
    mdd_med_raw = _median_raw(mdd_vals)
    mdd_worst_raw = min(mdd_vals) if mdd_vals else None

    t_dd_med_raw = _median_raw([r['dd_depth'] for r in rows])
    t_ret_med_raw = _median_raw([r['t_ret'] for r in rows])
    t1_ret_med_raw = _median_raw([r['t1_ret'] for r in rows if r['t1_ret'] is not None])

    return {
        'triggered': len(rows),
        'focus_valid': len(focus_rows),
        'industry_paired_valid': len(paired_rows),
        'up_count': sum(1 for r in focus_rows if r['target_5d_ret'] > 0.0),
        'beat_industry_count': sum(1 for r in paired_rows if r['rel_industry_5d'] > 0.0),
        'up_and_beat_count': sum(1 for r in paired_rows if r['target_5d_ret'] > 0.0 and r['rel_industry_5d'] > 0.0),
        'focus_median_raw': focus_med_raw,
        'focus_median': _round2(focus_med_raw),
        'rel_industry_median_raw': rel_med_raw,
        'rel_industry_median': _round2(rel_med_raw),
        'mdd_median_raw': mdd_med_raw,
        'mdd_median': _round2(mdd_med_raw),
        'mdd_worst_raw': mdd_worst_raw,
        'mdd_worst': _round2(mdd_worst_raw),
        't_dd_median_raw': t_dd_med_raw,
        't_dd_median': _round2(t_dd_med_raw),
        't_ret_median_raw': t_ret_med_raw,
        't_ret_median': _round2(t_ret_med_raw),
        't1_ret_median_raw': t1_ret_med_raw,
        't1_ret_median': _round2(t1_ret_med_raw),
        'days': [r['day'] for r in rows],
    }


def _extract_counterexamples(pos_rows: list[dict]) -> list[dict]:
    out = []
    for r in pos_rows:
        if r['target_5d_ret'] is None:
            continue
        is_loss = r['target_5d_ret'] < 0.0
        is_up_lag = (r['target_5d_ret'] > 0.0) and (r['rel_industry_5d'] is not None) and (r['rel_industry_5d'] <= 0.0)
        if is_loss or is_up_lag:
            out.append({
                'day': r['day'],
                'type': '正组亏损' if is_loss else '上涨但未跑赢行业',
                'target_5d_ret': _round2(r['target_5d_ret']),
                'rel_industry_5d': _round2(r['rel_industry_5d']),
                'target_mdd_5d': _round2(r['target_mdd_5d']),
                't_ret': _round2(r['t_ret']),
                't1_ret': _round2(r['t1_ret']),
            })
    return out


def summarize_industry_comparison(
    pool: list[dict],
    label_field: str,
    title: str,
    pos_name: str,
    ctrl_name: str,
    condition: str,
) -> dict:
    pos_rows = [r for r in pool if r[label_field] == '正组']
    ctrl_rows = [r for r in pool if r[label_field] == '对照组']
    pos_s = _summarize_group_industry(pos_rows)
    ctrl_s = _summarize_group_industry(ctrl_rows)

    rel_spread_raw = (
        pos_s['rel_industry_median_raw'] - ctrl_s['rel_industry_median_raw']
        if (pos_s['rel_industry_median_raw'] is not None and ctrl_s['rel_industry_median_raw'] is not None)
        else None
    )
    focus_spread_raw = (
        pos_s['focus_median_raw'] - ctrl_s['focus_median_raw']
        if (pos_s['focus_median_raw'] is not None and ctrl_s['focus_median_raw'] is not None)
        else None
    )
    insufficient = (pos_s['industry_paired_valid'] < 20) or (ctrl_s['industry_paired_valid'] < 20)

    return {
        'title': title,
        'condition': condition,
        'pos_name': pos_name,
        'ctrl_name': ctrl_name,
        'pos': pos_s,
        'ctrl': ctrl_s,
        'rel_industry_spread_raw': rel_spread_raw,
        'rel_industry_spread': _round2(rel_spread_raw),
        'focus_spread_raw': focus_spread_raw,
        'focus_spread': _round2(focus_spread_raw),
        'insufficient': insufficient,
        'insufficient_note': SMALL_SAMPLE_NOTE if insufficient else '',
        'counterexamples': _extract_counterexamples(pos_rows),
    }


def _summarize_group_hs300(rows: list[dict]) -> dict:
    focus_rows = [r for r in rows if r['target_5d_ret'] is not None]
    paired_rows = [r for r in rows if r['rel_hs300_5d'] is not None]
    focus_med_raw = _median_raw([r['target_5d_ret'] for r in focus_rows])
    rel_med_raw = _median_raw([r['rel_hs300_5d'] for r in paired_rows])
    mdd_vals = [r['target_mdd_5d'] for r in focus_rows if r['target_mdd_5d'] is not None]
    mdd_med_raw = _median_raw(mdd_vals)
    return {
        'triggered': len(rows),
        'focus_valid': len(focus_rows),
        'hs300_paired_valid': len(paired_rows),
        'up_count': sum(1 for r in focus_rows if r['target_5d_ret'] > 0.0),
        'beat_hs300_count': sum(1 for r in paired_rows if r['rel_hs300_5d'] > 0.0),
        'focus_median_raw': focus_med_raw,
        'focus_median': _round2(focus_med_raw),
        'rel_hs300_median_raw': rel_med_raw,
        'rel_hs300_median': _round2(rel_med_raw),
        'mdd_median_raw': mdd_med_raw,
        'mdd_median': _round2(mdd_med_raw),
        'days': [r['day'] for r in rows],
        'hs300_valid_days': [r['day'] for r in paired_rows],
    }


def summarize_hs300_main(pool: list[dict]) -> dict:
    pos_rows = [r for r in pool if r['comp_main_group'] == '正组']
    ctrl_rows = [r for r in pool if r['comp_main_group'] == '对照组']
    pos_s = _summarize_group_hs300(pos_rows)
    ctrl_s = _summarize_group_hs300(ctrl_rows)
    rel_spread_raw = (
        pos_s['rel_hs300_median_raw'] - ctrl_s['rel_hs300_median_raw']
        if (pos_s['rel_hs300_median_raw'] is not None and ctrl_s['rel_hs300_median_raw'] is not None)
        else None
    )
    focus_spread_raw = (
        pos_s['focus_median_raw'] - ctrl_s['focus_median_raw']
        if (pos_s['focus_median_raw'] is not None and ctrl_s['focus_median_raw'] is not None)
        else None
    )
    insufficient = (pos_s['hs300_paired_valid'] < 20) or (ctrl_s['hs300_paired_valid'] < 20)
    return {
        'pos': pos_s,
        'ctrl': ctrl_s,
        'rel_hs300_spread_raw': rel_spread_raw,
        'rel_hs300_spread': _round2(rel_spread_raw),
        'focus_spread_raw': focus_spread_raw,
        'focus_spread': _round2(focus_spread_raw),
        'insufficient': insufficient,
        'insufficient_note': SMALL_SAMPLE_NOTE if insufficient else '',
    }


def build_matrix_2x3(events: list[dict]) -> dict:
    selected = [e for e in events if e['selected']]
    occupied = [e for e in events if not e['selected']]
    cells = {}
    for vs in ('放量', '未放量'):
        cells[vs] = {}
        for dr in ('上涨', '平盘', '下跌'):
            sub = [e for e in selected if e['vol_status'] == vs and e['t1_dir'] == dr]
            cells[vs][dr] = {
                'selected': len(sub),
                'focus_valid': sum(1 for e in sub if e['target_5d_ret'] is not None),
                'industry_paired_valid': sum(1 for e in sub if e['rel_industry_5d'] is not None),
                'days': [e['day'] for e in sub],
            }
    signal_missing = [e for e in selected if e['vol_status'] == '缺失' or e['t1_dir'] == '缺失']
    invalid_outcome = [e for e in selected if e['outcome_status'] != '有效']
    return {
        'cells': cells,
        'signal_missing_count': len(signal_missing),
        'signal_missing_days': [e['day'] for e in signal_missing],
        'occupied_count': len(occupied),
        'invalid_outcome_count': len(invalid_outcome),
        'invalid_outcome_days': [e['day'] for e in invalid_outcome],
        'vol_flat_count': sum(1 for e in selected if e['vol_flat']),
        't1_flat_count': sum(1 for e in selected if e['t1_dir'] == '平盘'),
        'share_flat_count': sum(1 for e in selected if e['share_flat']),
    }


def build_vol_share_2x2(selected_events: list[dict]) -> dict:
    pool = [
        e for e in selected_events
        if e['vol_status'] in ('放量', '未放量')
        and e['share_status'] in ('扩份', '未扩份')
        and e['rel_industry_5d'] is not None
    ]
    cells = {}
    for sh in ('扩份', '未扩份'):
        for vo in ('放量', '未放量'):
            key = f'{sh}_{vo}'
            sub = [e for e in pool if e['share_status'] == sh and e['vol_status'] == vo]
            rel_med_raw = _median_raw([e['rel_industry_5d'] for e in sub])
            foc_med_raw = _median_raw([e['target_5d_ret'] for e in sub])
            cells[key] = {
                'share_status': sh,
                'vol_status': vo,
                'count': len(sub),
                'rel_industry_median_raw': rel_med_raw,
                'rel_industry_median': _round2(rel_med_raw),
                'focus_median_raw': foc_med_raw,
                'focus_median': _round2(foc_med_raw),
                'days': [e['day'] for e in sub],
            }

    def _diff(a_key: str, b_key: str):
        a = cells[a_key]['rel_industry_median_raw']
        b = cells[b_key]['rel_industry_median_raw']
        return (a - b) if (a is not None and b is not None) else None

    sp_exp_raw = _diff('扩份_放量', '扩份_未放量')
    sp_noexp_raw = _diff('未扩份_放量', '未扩份_未放量')
    all_four = all(cells[k]['count'] > 0 for k in cells)
    did_raw = (sp_exp_raw - sp_noexp_raw) if (all_four and sp_exp_raw is not None and sp_noexp_raw is not None) else None
    insufficient = any(cells[k]['count'] < 20 for k in cells)

    return {
        'common_valid_count': len(pool),
        'cells': cells,
        'all_four_non_empty': all_four,
        'vol_spread_in_expand_raw': sp_exp_raw,
        'vol_spread_in_expand': _round2(sp_exp_raw),
        'vol_spread_in_noexpand_raw': sp_noexp_raw,
        'vol_spread_in_noexpand': _round2(sp_noexp_raw),
        'did_spread_raw': did_raw,
        'did_spread': _round2(did_raw),
        'insufficient': insufficient,
        'insufficient_note': SMALL_SAMPLE_NOTE if insufficient else '',
        'caveat': JOINT_CAVEAT,
    }


def _date_overlap(days_a: list[str], days_b: list[str]) -> dict:
    sa, sb = set(days_a), set(days_b)
    inter = sorted(sa & sb)
    union = sorted(sa | sb)
    return {
        'count_512480': len(sa),
        'count_159995': len(sb),
        'intersection_count': len(inter),
        'union_count': len(union),
        'intersection_days': inter,
        'union_days': union,
    }


def run_volume_study(data: dict, baseline: dict | None = None) -> dict:
    common_data = data['common']
    early_data = data['early']

    ev_588_common = detect_fund_events(
        common_data, '588170', 'common', include_industry_bench=True, include_shares=True,
    )
    ev_512_early = detect_fund_events(early_data, '512480', 'early')
    ev_512_common = detect_fund_events(common_data, '512480', 'common')
    ev_159_early = detect_fund_events(early_data, '159995', 'early')
    ev_159_common = detect_fund_events(common_data, '159995', 'common')

    sel_588 = [e for e in ev_588_common if e['selected']]
    occ_588 = [e for e in ev_588_common if not e['selected']]

    comparisons = {
        'vol_up_vs_novol_up': summarize_industry_comparison(
            sel_588, 'comp_main_group', '主比较：放量上涨 vs 未放量上涨',
            '放量上涨', '未放量上涨', 'T+1 收盘上涨',
        ),
        'vol_up_vs_vol_down': summarize_industry_comparison(
            sel_588, 'comp_sub1_group', '次比较一：放量上涨 vs 放量下跌',
            '放量上涨', '放量下跌', 'T+1 放量（排除平盘）',
        ),
        'vol_up_recover_vs_unrecover': summarize_industry_comparison(
            sel_588, 'comp_sub2_group', '次比较二：放量上涨完全收复 vs 未完全收复',
            '放量上涨且完全收复T日跌幅', '放量上涨但未完全收复', 'T+1 放量且上涨',
        ),
        'vol_down_vs_novol_down': summarize_industry_comparison(
            sel_588, 'comp_ctrl_group', '对照检查：放量下跌 vs 未放量下跌',
            '放量下跌', '未放量下跌', 'T+1 收盘下跌',
        ),
    }

    by_year = {
        '2025': summarize_industry_comparison(
            [e for e in sel_588 if e['year'] == '2025'], 'comp_main_group',
            '2025 年（2025-04-08 起，不完整年份）', '放量上涨', '未放量上涨', 'T+1 上涨（2025）',
        ),
        '2026': summarize_industry_comparison(
            [e for e in sel_588 if e['year'] == '2026'], 'comp_main_group',
            '2026 年（截至 2026-12-17）', '放量上涨', '未放量上涨', 'T+1 上涨（2026）',
        ),
    }

    overlap_sensitivity = summarize_industry_comparison(
        ev_588_common, 'comp_main_group',
        '允许重叠敏感性检验（全量原始触发，事件存在相关性）', '放量上涨', '未放量上涨', 'T+1 上涨（含被占用事件）',
    )
    overlap_sensitivity['correlation_note'] = '允许 7 日窗口重叠导致相邻事件高度相关，仅作稳健性参考，不替代去重主结果'

    def _prod_summary(evs: list[dict], fund: str, interval_key: str) -> dict:
        sel = [e for e in evs if e['selected']]
        return {
            'fund': fund,
            'interval': interval_key,
            'raw_triggers': len(evs),
            'selected_events': len(sel),
            'occupied_events': len(evs) - len(sel),
            'selected_hs300_valid_days': [e['day'] for e in sel if e['rel_hs300_5d'] is not None],
            'main_hs300': summarize_hs300_main(sel),
        }

    products = {
        '588170_common': _prod_summary(ev_588_common, '588170', 'common'),
        '512480_early': _prod_summary(ev_512_early, '512480', 'early'),
        '512480_common': _prod_summary(ev_512_common, '512480', 'common'),
        '159995_early': _prod_summary(ev_159_early, '159995', 'early'),
        '159995_common': _prod_summary(ev_159_common, '159995', 'common'),
    }

    def _main_valid_days(prod: dict) -> list[str]:
        m = prod['main_hs300']
        return sorted(set(m['pos']['hs300_valid_days']) | set(m['ctrl']['hs300_valid_days']))

    industry_overlap = {
        'early': {
            'selected_hs300_valid': _date_overlap(
                products['512480_early']['selected_hs300_valid_days'],
                products['159995_early']['selected_hs300_valid_days'],
            ),
            'main_comp_hs300_valid': _date_overlap(
                _main_valid_days(products['512480_early']),
                _main_valid_days(products['159995_early']),
            ),
        },
        'common': {
            'selected_hs300_valid': _date_overlap(
                products['512480_common']['selected_hs300_valid_days'],
                products['159995_common']['selected_hs300_valid_days'],
            ),
            'main_comp_hs300_valid': _date_overlap(
                _main_valid_days(products['512480_common']),
                _main_valid_days(products['159995_common']),
            ),
        },
    }

    all_events = ev_588_common + ev_512_early + ev_512_common + ev_159_early + ev_159_common

    return {
        'meta': {
            'generated_at': dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'db_sha256': data.get('db_sha256'),
            'early_range': [EARLY_START, EARLY_END],
            'common_range': [COMMON_START, COMMON_END],
            'early_days_count': len(early_data['days']),
            'common_days_count': len(common_data['days']),
            'holding_window': 'T+2收盘 -> T+7收盘 (5个交易日)',
            'signal_time': 'T+1收盘确认（量价），T日收盘（份额）',
            'unadjusted_note': '未复权收盘价；相邻涨跌幅超过21%自动排除（精确等于21%不排除）；不猜测跳价原因',
        },
        'baseline': baseline if baseline is not None else {'ok': False, 'status': '未执行', 'allow_directional_conclusion': False, 'diffs': []},
        'pool_588170': {
            'raw_triggers': len(ev_588_common),
            'selected_events': len(sel_588),
            'occupied_events': len(occ_588),
            'focus_valid': sum(1 for e in sel_588 if e['target_5d_ret'] is not None),
            'industry_paired_valid': sum(1 for e in sel_588 if e['rel_industry_5d'] is not None),
        },
        'matrix_2x3': build_matrix_2x3(ev_588_common),
        'comparisons': comparisons,
        'vol_share_2x2': build_vol_share_2x2(sel_588),
        'by_year': by_year,
        'overlap_sensitivity': overlap_sensitivity,
        'industry_history': {
            'coverage': {
                'early': compute_interval_coverage(early_data, ['512480', '159995']),
                'common': compute_interval_coverage(common_data, ['588170', '512480', '159995']),
            },
            'products': products,
            'date_overlap': industry_overlap,
            'caveat': INDUSTRY_CAVEAT,
        },
        'events_588170': ev_588_common,
        'all_events': all_events,
    }


CSV_COLUMNS = [
    'fund', 'interval', 'day', 'dedup_status', 'blocked_by_day',
    'close_t_minus_1', 'close_t', 'close_t1', 'close_t2', 'close_t7',
    'dd_depth_pct', 't_ret_pct', 't1_ret_pct',
    'vol_med5', 'vol_t1', 'shares_t_minus_1', 'shares_t',
    'vol_status', 'vol_flat', 't1_dir', 'recover_status', 'share_status', 'share_flat',
    'outcome_status', 'exclude_reason',
    'target_5d_ret_pct', 'target_mdd_5d_pct',
    'industry_5d_ret_pct', 'rel_industry_5d_pts',
    'hs300_5d_ret_pct', 'rel_hs300_5d_pts',
    'comp_main_group', 'comp_sub1_group', 'comp_sub2_group', 'comp_ctrl_group',
    'joint_2x2_cell',
]


def write_events_csv(path: Path, events: list[dict]) -> None:
    lines = [','.join(CSV_COLUMNS)]
    for e in events:
        row = [
            e['fund'], e['interval'], e['day'], e['dedup_status'], e['blocked_by_day'],
            _fmt8(e['close_t_minus_1']), _fmt8(e['close_t']), _fmt8(e['close_t1']),
            _fmt8(e['close_t2']), _fmt8(e['close_t7']),
            _fmt8(e['dd_depth']), _fmt8(e['t_ret']), _fmt8(e['t1_ret']),
            _fmt8(e['vol_med5']), _fmt8(e['vol_t1']),
            _fmt8(e['shares_t_minus_1']), _fmt8(e['shares_t']),
            e['vol_status'], '1' if e['vol_flat'] else '0',
            e['t1_dir'], e['recover_status'], e['share_status'], '1' if e['share_flat'] else '0',
            e['outcome_status'], e['exclude_reason'].replace(',', '；'),
            _fmt8(e['target_5d_ret']), _fmt8(e['target_mdd_5d']),
            _fmt8(e['industry_5d_ret']), _fmt8(e['rel_industry_5d']),
            _fmt8(e['hs300_5d_ret']), _fmt8(e['rel_hs300_5d']),
            e['comp_main_group'], e['comp_sub1_group'], e['comp_sub2_group'], e['comp_ctrl_group'],
            e['joint_2x2_cell'],
        ]
        lines.append(','.join(row))
    path.write_bytes(('\ufeff' + '\n'.join(lines) + '\n').encode('utf-8'))


def _fmt_pct(val) -> str:
    return '—' if val is None else f'{val:+.2f}%'


def _fmt_pts(val) -> str:
    return '—' if val is None else f'{val:+.2f} 个百分点'


def render_readme(result: dict) -> str:
    m = result['meta']
    b = result['baseline']
    p = result['pool_588170']
    main_c = result['comparisons']['vol_up_vs_novol_up']
    j2 = result['vol_share_2x2']
    ih = result['industry_history']

    lines = [
        '# 观潮 · 第五轮研究报告｜588170 深度回撤后的量价表现与行业历史对照',
        '',
        '## 1. 数据版本与口径',
        f"- 数据库 SHA-256：`{m['db_sha256']}`",
        f"- 早期区间：`{m['early_range'][0]}` 至 `{m['early_range'][1]}`（{m['early_days_count']} 个交易日，仅 512480 / 159995）",
        f"- 共同区间：`{m['common_range'][0]}` 至 `{m['common_range'][1]}`（{m['common_days_count']} 个交易日）",
        f"- 信号与结果窗口：{m['signal_time']}；持有窗口 {m['holding_window']}",
        f"- 价格过滤：{m['unadjusted_note']}",
        f"- 第四轮冻结基线核验：**{b.get('status')}**",
        '',
    ]
    if not (b.get('ok') and b.get('allow_directional_conclusion')):
        lines.append('## 基线待核验，暂不展示研究结论')
        for diff in b.get('diffs', []):
            lines.append(f"- {diff.get('day') or '全局'} `{diff.get('field')}` 预期 "
                         f"`{diff.get('expected')!r}`，实际 `{diff.get('actual')!r}`。{diff.get('reason', '')}")
        lines.append('请核对 summary.json 中的 baseline 和 events.csv 中的事件明细。')
        return '\n'.join(lines) + '\n'
    lines += [
        '## 2. 主比较首屏摘要（T+1 上涨：放量上涨 vs 未放量上涨）',
        f"- 588170 样本池：原始触发 {p['raw_triggers']} 次，入选 {p['selected_events']} 次，被占用 {p['occupied_events']} 次，行业有效配对 {p['industry_paired_valid']} 次",
        f"- 放量上涨有效配对数：**{main_c['pos']['industry_paired_valid']}**，相对行业中位数 {_fmt_pts(main_c['pos']['rel_industry_median'])}",
        f"- 未放量上涨有效配对数：**{main_c['ctrl']['industry_paired_valid']}**，相对行业中位数 {_fmt_pts(main_c['ctrl']['rel_industry_median'])}",
        f"- 组间差（正组减对照组，先算后舍入）：**{_fmt_pts(main_c['rel_industry_spread'])}**",
        f"- 样本限制：{main_c['insufficient_note'] or '样本充足'}",
        '',
        '## 3. 四项预设比较汇总',
        '| 比较项 | 正组配对数 | 对照组配对数 | 正组相对行业中位 | 对照组相对行业中位 | 差值（百分点） | 备注 |',
        '|---|---:|---:|---:|---:|---:|---|',
    ]
    for key in ('vol_up_vs_novol_up', 'vol_up_vs_vol_down', 'vol_up_recover_vs_unrecover', 'vol_down_vs_novol_down'):
        c = result['comparisons'][key]
        lines.append(
            f"| {c['title']} | {c['pos']['industry_paired_valid']} | {c['ctrl']['industry_paired_valid']} "
            f"| {_fmt_pts(c['pos']['rel_industry_median'])} | {_fmt_pts(c['ctrl']['rel_industry_median'])} "
            f"| {_fmt_pts(c['rel_industry_spread'])} | {c['insufficient_note'] or '—'} |"
        )

    lines += [
        '',
        '## 4. 放量 × 扩份 2×2 联合表（不要求次日收涨）',
        f"- 同批有效样本数：{j2['common_valid_count']}；扩份内放量差：{_fmt_pts(j2['vol_spread_in_expand'])}；未扩份内放量差：{_fmt_pts(j2['vol_spread_in_noexpand'])}；两项差值之差：{_fmt_pts(j2['did_spread'])}",
        f"- 声明：{j2['caveat']}",
        '',
        '## 5. 跨产品与较长行业历史（相对沪深 300 `sh000300`）',
        '| 产品与区间 | 入选数 | 放量上涨(配对) | 未放量上涨(配对) | 相对沪深300差值 |',
        '|---|---:|---:|---:|---:|',
    ]
    for pk in ('588170_common', '512480_early', '512480_common', '159995_early', '159995_common'):
        pr = ih['products'][pk]
        mh = pr['main_hs300']
        lines.append(
            f"| {pk} | {pr['selected_events']} | {mh['pos']['hs300_paired_valid']} | {mh['ctrl']['hs300_paired_valid']} | {_fmt_pts(mh['rel_hs300_spread'])} |"
        )
    lines += [
        f"- 行业说明：{ih['caveat']}",
        '',
        '## 6. 正组反例（主比较）',
    ]
    if main_c['counterexamples']:
        for ce in main_c['counterexamples']:
            lines.append(
                f"- {ce['day']}（{ce['type']}）：设备 5 日 {_fmt_pct(ce['target_5d_ret'])}，相对行业 {_fmt_pts(ce['rel_industry_5d'])}，持有最大回撤 {_fmt_pct(ce['target_mdd_5d'])}"
            )
    else:
        lines.append('- 无')

    lines += [
        '',
        '## 7. 局限与未验项',
        '- 本研究为历史样本统计，样本量偏少时统计波动大，不构成投资建议。',
        '- 浏览器渲染验收与一键全量核验结果请以同目录 `verification.json` 与 `audit.json` 为准。',
    ]
    return '\n'.join(lines) + '\n'


def generate_volume_artifacts(
    db_path: Path | None = None,
    out_dir: Path | None = None,
    repo_root: Path | None = None,
    skip_baseline: bool = False,
) -> dict:
    root = Path(repo_root) if repo_root else ROOT
    db = Path(db_path) if db_path else (root / 'data/history.sqlite')
    out = Path(out_dir) if out_dir else (root / 'dist/588170-volume')
    out.mkdir(parents=True, exist_ok=True)

    data = load_volume_data(db_path=db)
    baseline = (
        {'ok': False, 'status': '测试模式跳过', 'allow_directional_conclusion': False, 'diffs': []}
        if skip_baseline
        else verify_round4_frozen_baseline(db_path=db, repo_root=root)
    )
    result = run_volume_study(data, baseline=baseline)

    write_events_csv(out / 'events.csv', result['all_events'])

    summary_payload = {k: v for k, v in result.items() if k not in ('events_588170', 'all_events')}
    (out / 'summary.json').write_text(
        json.dumps(summary_payload, ensure_ascii=False, indent=2, allow_nan=False) + '\n',
        encoding='utf-8',
    )
    (out / 'README.md').write_text(render_readme(result), encoding='utf-8')

    tpl = TEMPLATE_HTML.read_text(encoding='utf-8')
    embedded = json.dumps(
        {**summary_payload, 'events_588170': result['events_588170']},
        ensure_ascii=False,
        allow_nan=False,
    ).replace('</', '<\\/')
    html_out = tpl.replace('__VOLUME_DATA_JSON__', embedded)
    (out / 'index.html').write_text(html_out, encoding='utf-8')
    return result


def main(argv=None) -> int:
    generate_volume_artifacts()
    return 0


if __name__ == '__main__':
    sys.exit(main())

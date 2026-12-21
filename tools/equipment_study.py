"""588170 retrospective sample study. Read-only SQLite, no trading signals."""
from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import sqlite3
from contextlib import closing
from pathlib import Path
from statistics import median

from tools.observations import direction
from tools.outlook_research import FOCUS, comparable, contrast, flags
from tools.outlook_sync import payload as outlook_payload
from tools.paths import DIST, ROOT

FIXED_START = '2025-04-08'
FIXED_END = '2026-12-17'
HORIZONS = (1, 3, 5, 10, 20)
MIN_SAMPLE = 20
BENCH_CODES = ('510300', '515980')
EXPECTED_FIXED = {
    'period': [FIXED_START, FIXED_END, 414],
    'triggers': 50,
    'shared_case': [4, 2, -1.13],
    'shared_other': [43, 24, 0.79],
    'independent_case': [28, 14, -0.03],
    'overlap_case': [48, 26, 0.24],
    'shared_dates': ['2025-04-24', '2025-09-04', '2026-03-09', '2026-10-16'],
}
CONDITIONS = (
    ('consec_2', '连续2日价跌扩份'),
    ('consec_3', '连续3日价跌扩份'),
    ('consec_5', '连续5日价跌扩份'),
    ('dd_5', '价跌扩份且近20日回撤≥5%'),
    ('dd_10', '价跌扩份且近20日回撤≥10%'),
    ('dd_15', '价跌扩份且近20日回撤≥15%'),
    ('vol_high', '价跌扩份且高于前5日量中位'),
    ('vol_low', '价跌扩份且低于前5日量中位'),
    ('hs300_up', '价跌扩份且沪深300指数上涨'),
    ('first_rebound_after_consec2', '连跌扩份≥2日后当日首次收涨'),
)


def _round2(value):
    return round(value, 2) if value is not None else None


def _valid_price(value):
    return value is not None and value > 0 and math.isfinite(value)


def _jump_exceeds(a, b):
    return abs(b / a - 1) > 0.21


def load_study_data(db_path=None, start_day=None, end_day=None):
    """Read-only load aligned strictly to sh000300 trading days."""
    path = Path(db_path) if db_path else (ROOT / 'data/history.sqlite')
    uri = path.resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute('BEGIN')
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
            for code in (FOCUS, *BENCH_CODES):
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
            for code in (FOCUS, *BENCH_CODES):
                rows[code] = []
    return days, hs300, rows


def window_issue(series, start_idx, end_idx, days=None):
    """Return None if series[start_idx..end_idx] is comparable, else explicit reason."""
    if start_idx < 0 or end_idx >= len(series):
        return '尾部未走满'
    for j in range(start_idx, end_idx + 1):
        row = series[j]
        if not row or not _valid_price(row[0]):
            return '缺价或停牌'
        if j > start_idx and _jump_exceeds(series[j - 1][0], row[0]):
            day_tag = f'({days[j]})' if days and j < len(days) else ''
            return f'异常跳价(>21%){day_tag}'
    return None


def index_comparable(closes, start_idx, end_idx):
    if not closes or start_idx < 0 or end_idx >= len(closes):
        return False
    for j in range(start_idx, end_idx + 1):
        if not _valid_price(closes[j]):
            return False
        if j > start_idx and _jump_exceeds(closes[j - 1], closes[j]):
            return False
    return True


def max_drawdown(series, start_idx, end_idx):
    """Max drawdown (%) from rolling highest close starting at start_idx."""
    peak = series[start_idx][0]
    worst = 0.0
    for j in range(start_idx, end_idx + 1):
        price = series[j][0]
        if price > peak:
            peak = price
        dd = 100.0 * (price / peak - 1.0)
        if dd < worst:
            worst = dd
    return worst


def volume_status(series, i):
    """Classify day-i volume vs prior 5-day median without conflating ties/missing."""
    if i < 5:
        return '历史不足', None
    row = series[i]
    if not row or row[1] is None or row[1] <= 0 or not math.isfinite(row[1]):
        return '当日量缺失', None
    prior = [r[1] for r in series[i - 5:i] if r and r[1] is not None and r[1] > 0 and math.isfinite(r[1])]
    if len(prior) < 5:
        return '前5日量缺失', None
    med = median(prior)
    ratio = row[1] / med
    if row[1] > med:
        return '放量', ratio
    if row[1] < med:
        return '缩量', ratio
    return '量平', ratio


def hs300_up_flag(hs300, i):
    if not hs300 or i < 1 or i >= len(hs300):
        return None
    a, b = hs300[i - 1], hs300[i]
    if not _valid_price(a) or not _valid_price(b) or _jump_exceeds(a, b):
        return None
    return b > a


def condition_labels(days, focus, hs300=None):
    """Return dict[key -> list[True/False/None]] for all pre-specified conditions."""
    n = len(days)
    dirs = [None] + [direction(focus[i - 1], focus[i]) for i in range(1, n)]
    vol_info = [volume_status(focus, i) for i in range(n)]
    out = {k: [None] * n for k, _ in CONDITIONS}

    for i in range(n):
        d = dirs[i]
        if d == '-+':
            for key, length in (('consec_2', 2), ('consec_3', 3), ('consec_5', 5)):
                if i >= length:
                    win = dirs[i - length + 1:i + 1]
                    if all(x is not None for x in win):
                        out[key][i] = all(x == '-+' for x in win)
            if comparable(focus, i - 19, i):
                peak = max(r[0] for r in focus[i - 19:i + 1])
                for key, limit in (('dd_5', 5), ('dd_10', 10), ('dd_15', 15)):
                    out[key][i] = (100 * focus[i][0] <= (100 - limit) * peak)
            vstat, _ = vol_info[i]
            if vstat in ('放量', '缩量', '量平'):
                out['vol_high'][i] = (vstat == '放量')
                out['vol_low'][i] = (vstat == '缩量')
            up = hs300_up_flag(hs300, i)
            if up is not None:
                out['hs300_up'][i] = up

        # First positive close day after >=2 consecutive down-expansion days.
        # Event day is the rebound day i itself (never backfilled to i-1).
        if i >= 3 and dirs[i - 2] == '-+' and dirs[i - 1] == '-+':
            prev_row, cur_row = focus[i - 1], focus[i]
            if (prev_row and cur_row and _valid_price(prev_row[0]) and _valid_price(cur_row[0])
                    and not _jump_exceeds(prev_row[0], cur_row[0])):
                out['first_rebound_after_consec2'][i] = (cur_row[0] > prev_row[0])

    return out, dirs, vol_info


def _pct_change(a, b):
    if _valid_price(a) and _valid_price(b):
        return 100.0 * (b / a - 1.0)
    return None


def _summarize_records(records):
    valid = [r for r in records if r['included']]
    rets = [r['ret'] for r in valid]
    mdds = [r['mdd'] for r in valid]
    ex_hs300 = [r['ex_hs300'] for r in valid if r['ex_hs300'] is not None]
    ex_510300 = [r['ex_510300'] for r in valid if r['ex_510300'] is not None]
    ex_515980 = [r['ex_515980'] for r in valid if r['ex_515980'] is not None]
    n_valid = len(valid)
    n_up = sum(1 for x in rets if x > 0)
    return {
        'triggered': len(records),
        'valid': n_valid,
        'up': n_up,
        'up_rate': round(100.0 * n_up / n_valid, 1) if n_valid else None,
        'median_ret': _round2(median(rets)) if rets else None,
        'mdd_median': _round2(median(mdds)) if mdds else None,
        'mdd_worst': _round2(min(mdds)) if mdds else None,
        'excess_hs300': _round2(median(ex_hs300)) if ex_hs300 else None,
        'excess_hs300_n': len(ex_hs300),
        'excess_510300': _round2(median(ex_510300)) if ex_510300 else None,
        'excess_510300_n': len(ex_510300),
        'excess_515980': _round2(median(ex_515980)) if ex_515980 else None,
        'excess_515980_n': len(ex_515980),
        'small_sample': n_valid < MIN_SAMPLE,
    }


def evaluate_rule(
    days,
    rows,
    labels,
    horizon=5,
    lag=1,
    dedup='independent',
    lock_before_future=False,
    hs300=None,
    vol_info=None,
):
    """Evaluate a rule under shared / independent / overlap dedup, with full audit trace."""
    focus = rows[FOCUS]
    if vol_info is None:
        vol_info = [volume_status(focus, i) for i in range(len(days))]

    last_exit = -1
    occupier = None
    case_records = []
    other_records = []

    for i, matched in enumerate(labels):
        if matched is None:
            continue
        is_case = bool(matched)
        if dedup != 'shared' and not is_case:
            continue

        entry = i + lag
        end = i + lag + horizon
        vstat, vratio = vol_info[i]
        price_chg = _pct_change(focus[i - 1][0], focus[i][0]) if i >= 1 and focus[i - 1] and focus[i] else None
        share_chg = (
            _pct_change(focus[i - 1][2], focus[i][2])
            if i >= 1 and focus[i - 1] and focus[i] and focus[i - 1][2] and focus[i][2]
            else None
        )
        rec = {
            'idx': i,
            'day': days[i],
            'group': '目标组' if is_case else '其他组',
            'price_chg': _round2(price_chg),
            'share_chg': _round2(share_chg),
            'vol_status': vstat,
            'vol_ratio': round(vratio, 2) if vratio is not None else None,
            'start': days[entry] if entry < len(days) else None,
            'end': days[end] if end < len(days) else None,
            'included': False,
            'reason': '',
            'blocked_by_day': None,
            'blocked_by_group': None,
            'ret': None,
            'mdd': None,
            'ex_hs300': None,
            'ex_510300': None,
            'ex_515980': None,
        }

        if dedup in ('shared', 'independent') and i < last_exit:
            rec['reason'] = f"被 {occupier[0]}({occupier[1]}) 窗口占用至 {occupier[2]}"
            rec['blocked_by_day'] = occupier[0]
            rec['blocked_by_group'] = occupier[1]
            (case_records if is_case else other_records).append(rec)
            continue

        issue = window_issue(focus, i, end, days)
        if lock_before_future and dedup in ('shared', 'independent'):
            last_exit = end
            exit_label = days[end] if end < len(days) else f'T+{lag + horizon}'
            occupier = (days[i], rec['group'], exit_label)

        if issue is not None:
            rec['reason'] = f'锁定后未来窗口不可用: {issue}' if lock_before_future else f'排除: {issue}'
            (case_records if is_case else other_records).append(rec)
            continue

        ret = 100.0 * (focus[end][0] / focus[entry][0] - 1.0)
        mdd = max_drawdown(focus, entry, end)
        ex_hs300 = None
        if index_comparable(hs300, entry, end):
            ex_hs300 = ret - 100.0 * (hs300[end] / hs300[entry] - 1.0)
        ex_510300 = None
        if '510300' in rows and comparable(rows['510300'], entry, end):
            s = rows['510300']
            ex_510300 = ret - 100.0 * (s[end][0] / s[entry][0] - 1.0)
        ex_515980 = None
        if '515980' in rows and comparable(rows['515980'], entry, end):
            s = rows['515980']
            ex_515980 = ret - 100.0 * (s[end][0] / s[entry][0] - 1.0)

        rec.update(
            included=True,
            reason='入选',
            ret=round(ret, 4),
            mdd=round(mdd, 4),
            ex_hs300=round(ex_hs300, 4) if ex_hs300 is not None else None,
            ex_510300=round(ex_510300, 4) if ex_510300 is not None else None,
            ex_515980=round(ex_515980, 4) if ex_515980 is not None else None,
        )
        (case_records if is_case else other_records).append(rec)
        if not lock_before_future and dedup in ('shared', 'independent'):
            last_exit = end
            occupier = (days[i], rec['group'], days[end])

    return {
        'case': _summarize_records(case_records),
        'other': _summarize_records(other_records) if dedup == 'shared' else None,
        'case_records': case_records,
        'other_records': other_records,
    }


def run_study(days, hs300, rows):
    """Execute complete multi-mode, multi-horizon, multi-condition study."""
    focus = rows[FOCUS]
    focus_start = next((days[i] for i, r in enumerate(focus) if r is not None), days[0] if days else None)
    labels_map, dirs, vol_info = condition_labels(days, focus, hs300)
    consec2 = labels_map['consec_2']

    orig_labels = [flags(focus, i)[0] for i in range(len(days))]
    orig_contrast = contrast(focus, orig_labels, 5, 1)

    sampling = {}
    for mode_key, dedup, lock_flag in (
        ('shared', 'shared', False),
        ('independent', 'independent', False),
        ('overlap', 'overlap', False),
        ('lock_first_independent', 'independent', True),
        ('lock_first_shared', 'shared', True),
    ):
        by_h = {}
        for h in HORIZONS:
            res = evaluate_rule(
                days, rows, consec2, horizon=h, lag=1,
                dedup=dedup, lock_before_future=lock_flag, hs300=hs300, vol_info=vol_info,
            )
            by_h[str(h)] = {
                'case': res['case'],
                'other': res['other'],
                'records': res['case_records'],
            }
        lag2 = evaluate_rule(
            days, rows, consec2, horizon=5, lag=2,
            dedup=dedup, lock_before_future=lock_flag, hs300=hs300, vol_info=vol_info,
        )
        by_h['5_lag2'] = {
            'case': lag2['case'],
            'other': lag2['other'],
            'records': lag2['case_records'],
        }
        sampling[mode_key] = by_h

    conditions = {}
    for key, title in CONDITIONS:
        lbl = labels_map[key]
        by_h = {}
        for h in HORIZONS:
            res = evaluate_rule(
                days, rows, lbl, horizon=h, lag=1,
                dedup='independent', lock_before_future=False, hs300=hs300, vol_info=vol_info,
            )
            by_h[str(h)] = res['case']
        lag2 = evaluate_rule(
            days, rows, lbl, horizon=5, lag=2,
            dedup='independent', lock_before_future=False, hs300=hs300, vol_info=vol_info,
        )
        by_h['5_lag2'] = lag2['case']
        res5 = evaluate_rule(
            days, rows, lbl, horizon=5, lag=1,
            dedup='independent', lock_before_future=False, hs300=hs300, vol_info=vol_info,
        )
        conditions[key] = {
            'name': title,
            'horizons': by_h,
            'records_5d': res5['case_records'],
        }

    vol_breakdown = {}
    for i, d in enumerate(dirs):
        if d == '-+':
            vstat, _ = vol_info[i]
            vol_breakdown[vstat] = vol_breakdown.get(vstat, 0) + 1

    sh_map = {r['day']: r for r in sampling['shared']['5']['records']}
    ind_map = {r['day']: r for r in sampling['independent']['5']['records']}
    ov_map = {r['day']: r for r in sampling['overlap']['5']['records']}
    lk_map = {r['day']: r for r in sampling['lock_first_independent']['5']['records']}
    audit_5d = []
    for r in sampling['overlap']['5']['records']:
        d = r['day']
        audit_5d.append({
            'day': d,
            'price_chg': r['price_chg'],
            'share_chg': r['share_chg'],
            'vol_status': r['vol_status'],
            'vol_ratio': r['vol_ratio'],
            'start': r['start'],
            'end': r['end'],
            'ret': _round2(r['ret']),
            'mdd': _round2(r['mdd']),
            'ex_hs300': _round2(r['ex_hs300']),
            'ex_510300': _round2(r['ex_510300']),
            'ex_515980': _round2(r['ex_515980']),
            'overlap_status': ov_map[d]['reason'],
            'independent_status': ind_map[d]['reason'],
            'shared_status': sh_map[d]['reason'],
            'lock_first_status': lk_map[d]['reason'],
            'shared_blocked_by': (
                f"{sh_map[d]['blocked_by_day']}({sh_map[d]['blocked_by_group']})"
                if sh_map[d]['blocked_by_day'] else ''
            ),
            'independent_blocked_by': (
                f"{ind_map[d]['blocked_by_day']}({ind_map[d]['blocked_by_group']})"
                if ind_map[d]['blocked_by_day'] else ''
            ),
        })

    return {
        'start': focus_start,
        'calendar_start': days[0] if days else None,
        'end': days[-1] if days else None,
        'trading_days': len(days),
        'down_expansion_days': sum(1 for x in dirs if x == '-+'),
        'consec2_triggers': sum(1 for x in consec2 if x is True),
        'orig_contrast_5d': {
            'case': orig_contrast['case'],
            'other': orig_contrast['other'],
            'case_dates': [days[i] for i, _, _, m in orig_contrast['events'] if m],
        },
        'sampling': sampling,
        'conditions': conditions,
        'vol_breakdown': vol_breakdown,
        'audit_5d': audit_5d,
    }


def verify_fixed_window(study):
    """Check reproduced numbers against the task spec's fixed-window baseline."""
    sh5 = study['sampling']['shared']['5']
    ind5 = study['sampling']['independent']['5']
    ov5 = study['sampling']['overlap']['5']

    def triple(s):
        return [s['valid'], s['up'], s['median_ret']]

    actual = {
        'period': [study['calendar_start'], study['end'], study['trading_days']],
        'triggers': study['consec2_triggers'],
        'shared_case': triple(sh5['case']),
        'shared_other': triple(sh5['other']),
        'independent_case': triple(ind5['case']),
        'overlap_case': triple(ov5['case']),
        'shared_dates': [r['day'] for r in sh5['records'] if r['included']],
    }
    diffs = {}
    for k, exp in EXPECTED_FIXED.items():
        if actual[k] != exp:
            diffs[k] = {'expected': exp, 'actual': actual[k]}
    return {'ok': not diffs, 'actual': actual, 'diffs': diffs}


def build_dashboard_summary(days, rows, hs300=None):
    """Compact JSON payload embedded into core_analysis.equipment for app.html."""
    study = run_study(days, hs300, rows)
    modes = {}
    for key in ('independent', 'shared', 'overlap', 'lock_first_independent'):
        modes[key] = {
            h: {
                'case': study['sampling'][key][h]['case'],
                'other': study['sampling'][key][h]['other'],
            }
            for h in ('1', '3', '5', '10', '20', '5_lag2')
        }
    conds = [
        {
            'key': key,
            'name': study['conditions'][key]['name'],
            'horizons': study['conditions'][key]['horizons'],
        }
        for key, _ in CONDITIONS
    ]
    return {
        'start': study['start'],
        'end': study['end'],
        'trading_days': study['trading_days'],
        'consec2_triggers': study['consec2_triggers'],
        'vol_breakdown': study['vol_breakdown'],
        'modes': modes,
        'conditions': conds,
        'audit_5d': study['audit_5d'],
    }


def render_samples_csv(study):
    """Render UTF-8 CSV (with BOM) of all 5-day consec_2 triggers."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([
        '触发日', '当日涨跌%', '当日份额变化%', '成交量状态', '量比',
        '起算日(T+1)', '终点日(T+6)', '588170收益%', '期间最大回撤%',
        '超额沪深300(点)', '超额510300(点)', '超额515980(点)',
        '允许重叠状态', '单独去重状态', '共同去重状态', '先锁窗后审未来状态',
        '共同去重占用来源', '单独去重占用来源',
    ])
    for r in study['audit_5d']:
        writer.writerow([
            r['day'], r['price_chg'], r['share_chg'], r['vol_status'], r['vol_ratio'],
            r['start'] or '', r['end'] or '', r['ret'], r['mdd'],
            r['ex_hs300'], r['ex_510300'], r['ex_515980'],
            r['overlap_status'], r['independent_status'], r['shared_status'],
            r['lock_first_status'], r['shared_blocked_by'], r['independent_blocked_by'],
        ])
    return '\ufeff' + buf.getvalue()


def sampling_note(study):
    valid = [r for r in study['audit_5d'] if r['overlap_status']=='入选']
    blocked = [r for r in valid if r['shared_blocked_by']]
    other = sum(r['shared_blocked_by'].endswith('(其他组)') for r in blocked)
    common = sum(r['shared_status']==r['independent_status']=='入选' for r in valid)
    return (f"在 {len(valid)} 个完整可比窗口中，共同去重时有 {other} 次被其他组占用，"
            f"{len(blocked)-other} 次被更早的连续组占用。"
            f"两种去重方法共同选中的日期有 {common} 个。"
            "事件日为 T，从 T+1 收盘算到 T+6 收盘。已入选事件会排除 T+1 至 T+5 的新触发，T+6 可再次入选。")


def render_standalone_html(fixed_study, latest_study=None, regression=None):
    """Build self-contained responsive offline HTML page (360/412/1024px safe)."""
    def pack(st):
        return {
            'sampling_note': sampling_note(st),
            'start': st['start'],
            'end': st['end'],
            'trading_days': st['trading_days'],
            'down_expansion_days': st['down_expansion_days'],
            'consec2_triggers': st['consec2_triggers'],
            'vol_breakdown': st['vol_breakdown'],
            'sampling': {
                k: {h: {'case': v['case'], 'other': v['other']} for h, v in hs.items()}
                for k, hs in st['sampling'].items()
            },
            'conditions': [
                {'key': k, 'name': st['conditions'][k]['name'], 'horizons': st['conditions'][k]['horizons']}
                for k, _ in CONDITIONS
            ],
            'audit_5d': st['audit_5d'],
        }

    data_obj = {
        'fixed': pack(fixed_study),
        'latest': pack(latest_study) if latest_study is not None else None,
        'regression': regression,
    }
    blob = (
        json.dumps(data_obj, ensure_ascii=False, allow_nan=False, separators=(',', ':'))
        .replace('<', r'\u003c')
        .replace('\u2028', r'\u2028')
        .replace('\u2029', r'\u2029')
    )
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>观潮 · 588170 历史样本独立复盘</title>
<style>
*{{box-sizing:border-box}}
body{{margin:0;background:#f3f6f4;color:#143836;font:14px/1.6 system-ui,"Microsoft YaHei",sans-serif;font-variant-numeric:tabular-nums;overflow-x:hidden}}
.wrap{{max-width:1000px;margin:0 auto;padding:14px 12px 36px}}
.hero{{background:linear-gradient(135deg,#0f3c3b,#1f645e);color:#fff;border-radius:16px;padding:18px;margin-bottom:14px}}
.hero h1{{margin:0 0 6px;font-size:20px;line-height:1.35}}
.hero small{{color:#c7e5de;display:block}}
.card{{background:#fff;border-radius:14px;padding:14px;margin-bottom:14px;box-shadow:0 2px 6px rgba(16,52,48,.05)}}
h2{{margin:0 0 8px;font-size:16px}}
.note{{font-size:12.5px;color:#526b69;margin:6px 0}}
.warn{{background:#fff4e0;color:#6c3e00;border-left:3px solid #d48806;padding:8px 10px;border-radius:6px;font-size:12.5px;margin:8px 0}}
.bar{{display:flex;flex-wrap:wrap;gap:6px;margin:8px 0 10px}}
.bar button{{border:1px solid #c6dcd6;background:#f7fbfa;color:#143836;border-radius:8px;padding:6px 10px;font-size:13px;cursor:pointer;min-height:36px}}
.bar button.on{{background:#124c47;color:#fff;border-color:#124c47}}
.tbl-wrap{{width:100%;overflow-x:auto;-webkit-overflow-scrolling:touch}}
table{{width:100%;border-collapse:collapse;font-size:13px;min-width:560px}}
th,td{{padding:7px 6px;border-bottom:1px solid #e6efec;text-align:right;white-space:nowrap}}
th:first-child,td:first-child{{text-align:left}}
th{{color:#4f6b68;font-weight:600;background:#f8fbfa}}
.pos{{color:#be4531;font-weight:600}}
.neg{{color:#0b755d;font-weight:600}}
.badge{{display:inline-block;padding:2px 6px;border-radius:5px;font-size:11.5px;background:#e8f3f0;color:#115f52}}
.badge.low{{background:#fff1d6;color:#7a4500}}
details{{border-top:1px solid #e5eeeb;padding-top:6px;margin-top:8px}}
summary{{cursor:pointer;font-weight:600;padding:4px 0}}
.sample-item{{border-top:1px solid #edf3f1;padding:8px 0;font-size:13px}}
.sample-top{{display:flex;flex-wrap:wrap;justify-content:space-between;gap:6px;font-weight:600}}
.sample-sub{{font-size:12px;color:#526b69;margin-top:2px;word-break:break-word}}
@media(max-width:440px){{.wrap{{padding:10px 8px 28px}}.card{{padding:12px}}table{{font-size:12px}}}}
</style>
</head>
<body>
<div class="wrap">
  <div class="hero">
    <h1>588170 半导体设备 ETF · 历史样本独立复盘</h1>
    <small id="meta"></small>
    <small>纯事后历史描述，不生成交易信号；未复权，ETF 扩份无法证明特定机构买入。</small>
  </div>
  <div id="dataset-bar" class="bar"></div>
  <div id="summary-card" class="card"></div>
  <div id="horizon-card" class="card"></div>
  <div id="cond-card" class="card"></div>
  <div id="audit-card" class="card"></div>
</div>
<script>
const DATA = {blob};
let dsKey = 'fixed', modeKey = 'independent', hKey = '5', auditFilter = 'all';
const esc = s => String(s ?? '').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');
const fmt = (v, u='') => v == null ? '—' : (v > 0 ? '+' : '') + Number(v).toFixed(2) + u;
const cls = v => v == null ? '' : (v > 0 ? 'pos' : v < 0 ? 'neg' : '');
const modeNames = {{
  independent: '单独去重（主视图）',
  shared: '共同去重（原口径）',
  overlap: '允许重叠（全量）',
  lock_first_independent: '先锁窗后审未来（单独去重）',
  lock_first_shared: '先锁窗后审未来（共同去重）'
}};
const hLabels = [['1','1日'],['3','3日'],['5','5日'],['10','10日'],['20','20日'],['5_lag2','T+2起5日']];

function cur() {{ return DATA[dsKey] || DATA.fixed; }}

function render() {{
  const d = cur();
  document.getElementById('meta').textContent =
    `区间 ${{d.start}} 至 ${{d.end}}（${{d.trading_days}} 个交易日）· 下跌扩份 ${{d.down_expansion_days}} 日 · 连续2日触发 ${{d.consec2_triggers}} 次`;

  const dsBar = document.getElementById('dataset-bar');
  if (DATA.latest) {{
    dsBar.innerHTML =
      `<button class="${{dsKey==='fixed'?'on':''}}" onclick="dsKey='fixed';render()">固定核验区间 (${{DATA.fixed.start}}~${{DATA.fixed.end}})</button>` +
      `<button class="${{dsKey==='latest'?'on':''}}" onclick="dsKey='latest';render()">截至最新完整日 (${{DATA.latest.start}}~${{DATA.latest.end}})</button>`;
  }} else {{
    dsBar.innerHTML = '';
  }}

  const s5 = (k) => d.sampling[k]['5'].case;
  const shOther = d.sampling.shared['5'].other;
  const rows3 = [
    ['共同去重 · 连续组（原口径）', s5('shared')],
    ['共同去重 · 其他下跌扩份组', shOther],
    ['单独去重 · 连续组（新主视图）', s5('independent')],
    ['允许重叠 · 连续组（全部有效）', s5('overlap')],
    ['先锁窗后审未来 · 单独去重', s5('lock_first_independent')]
  ];
  document.getElementById('summary-card').innerHTML =
    `<h2>一、${{d.consec2_triggers}} 个触发日，为什么共同去重只保留 ${{s5('shared').valid}} 次？</h2>
     <p>单独去重保留 ${{s5('independent').valid}} 次，5 日收益中位数 <b>${{fmt(s5('independent').median_ret,'%')}}</b>，最差回撤 ${{fmt(s5('independent').mdd_worst,'%')}}。</p>
     <p class="note">${{esc(d.sampling_note)}} 表内超额以百分点计，可横向滑动查看。</p>
     <div class="tbl-wrap"><table>
       <thead><tr><th>口径</th><th>触发</th><th>有效</th><th>上涨(比例)</th><th>收益中位</th><th>回撤中位/最差</th><th>超额沪深300(配对)</th></tr></thead>
       <tbody>${{rows3.map(([name,s]) => `<tr>
         <td>${{esc(name)}} ${{s.small_sample?'<span class="badge low">样本&lt;20</span>':''}}</td>
         <td>${{s.triggered}}</td><td>${{s.valid}}</td>
         <td>${{s.valid?`${{s.up}}/${{s.valid}} (${{s.up_rate}}%)`:'—'}}</td>
         <td class="${{cls(s.median_ret)}}">${{fmt(s.median_ret,'%')}}</td>
         <td>${{fmt(s.mdd_median,'%')}} / ${{fmt(s.mdd_worst,'%')}}</td>
         <td class="${{cls(s.excess_hs300)}}">${{fmt(s.excess_hs300,'点')}} (${{s.excess_hs300_n}})</td>
       </tr>`).join('')}}</tbody>
     </table></div>
     <div class="warn">注意：单独去重仅保证所选持有窗口不重叠，不保证宏观行情下的统计独立性；样本超过 20 次亦不能宣称具有预测力。T+2 迟滞对照仅检验晚一天入场的敏感性，在缺乏历史份额精确披露时间前，不能证明 T+2 当时已能取得份额。</div>`;

  const hRows = hLabels.map(([hk, hl]) => {{
    const s = d.sampling[modeKey][hk].case;
    return `<tr>
      <td>${{hl}} ${{s.small_sample?'<span class="badge low">样本&lt;20</span>':''}}</td>
      <td>${{s.triggered}}</td><td>${{s.valid}}</td>
      <td>${{s.valid?`${{s.up}}/${{s.valid}} (${{s.up_rate}}%)`:'—'}}</td>
      <td class="${{cls(s.median_ret)}}">${{fmt(s.median_ret,'%')}}</td>
      <td>${{fmt(s.mdd_median,'%')}} / ${{fmt(s.mdd_worst,'%')}}</td>
      <td class="${{cls(s.excess_hs300)}}">${{fmt(s.excess_hs300,'点')}} (${{s.excess_hs300_n}})</td>
      <td class="${{cls(s.excess_510300)}}">${{fmt(s.excess_510300,'点')}} (${{s.excess_510300_n}})</td>
      <td class="${{cls(s.excess_515980)}}">${{fmt(s.excess_515980,'点')}} (${{s.excess_515980_n}})</td>
    </tr>`;
  }}).join('');
  document.getElementById('horizon-card').innerHTML =
    `<h2>二、多期限表现与时滞对照（连续2日价跌扩份）</h2>
     <div class="bar">${{Object.entries(modeNames).map(([k,n]) =>
       `<button class="${{modeKey===k?'on':''}}" onclick="modeKey='${{k}}';render()">${{esc(n)}}</button>`).join('')}}</div>
     <div class="tbl-wrap"><table>
       <thead><tr><th>期限</th><th>触发</th><th>有效</th><th>上涨(比例)</th><th>收益中位</th><th>回撤中位/最差</th><th>超额沪深300</th><th>超额510300</th><th>超额515980</th></tr></thead>
       <tbody>${{hRows}}</tbody>
     </table></div>`;

  const vb = Object.entries(d.vol_breakdown || {{}}).map(([k,v]) => `${{k}} ${{v}} 日`).join(' · ');
  document.getElementById('cond-card').innerHTML =
    `<h2>三、预先固定条件分别报告（单独去重，不可相加）</h2>
     <div class="bar">${{hLabels.map(([hk,hl]) =>
       `<button class="${{hKey===hk?'on':''}}" onclick="hKey='${{hk}}';render()">${{hl}}</button>`).join('')}}</div>
     <p class="note">全部下跌扩份日成交量状态分布：${{esc(vb || '无')}}（量平、缺失、历史不足已单独区分，不混入放量/缩量）。</p>
     <div class="tbl-wrap"><table>
       <thead><tr><th>预固定条件</th><th>触发</th><th>有效</th><th>上涨(比例)</th><th>收益中位</th><th>回撤中位/最差</th><th>超额沪深300(配对)</th><th>超额510300</th><th>超额515980</th></tr></thead>
       <tbody>${{d.conditions.map(c => {{
         const s = c.horizons[hKey];
         return `<tr>
           <td>${{esc(c.name)}} ${{s.small_sample?'<span class="badge low">样本&lt;20</span>':''}}</td>
           <td>${{s.triggered}}</td><td>${{s.valid}}</td>
           <td>${{s.valid?`${{s.up}}/${{s.valid}} (${{s.up_rate}}%)`:'—'}}</td>
           <td class="${{cls(s.median_ret)}}">${{fmt(s.median_ret,'%')}}</td>
           <td>${{fmt(s.mdd_median,'%')}} / ${{fmt(s.mdd_worst,'%')}}</td>
           <td class="${{cls(s.excess_hs300)}}">${{fmt(s.excess_hs300,'点')}} (${{s.excess_hs300_n}})</td>
           <td class="${{cls(s.excess_510300)}}">${{fmt(s.excess_510300,'点')}} (${{s.excess_510300_n}})</td>
           <td class="${{cls(s.excess_515980)}}">${{fmt(s.excess_515980,'点')}} (${{s.excess_515980_n}})</td>
         </tr>`;
       }}).join('')}}</tbody>
     </table></div>`;

  const filtered = d.audit_5d.filter(r => {{
    if (auditFilter === 'shared') return r.shared_status === '入选';
    if (auditFilter === 'independent') return r.independent_status === '入选';
    if (auditFilter === 'excluded') return r.overlap_status !== '入选';
    return true;
  }});
  document.getElementById('audit-card').innerHTML =
    `<h2>四、逐笔样本明细与反例核查（连续2日 · 5日窗口，共 ${{d.audit_5d.length}} 个触发日）</h2>
     <div class="bar">
       <button class="${{auditFilter==='all'?'on':''}}" onclick="auditFilter='all';render()">全部 (${{d.audit_5d.length}})</button>
       <button class="${{auditFilter==='shared'?'on':''}}" onclick="auditFilter='shared';render()">共同去重入选</button>
       <button class="${{auditFilter==='independent'?'on':''}}" onclick="auditFilter='independent';render()">单独去重入选</button>
       <button class="${{auditFilter==='excluded'?'on':''}}" onclick="auditFilter='excluded';render()">窗口异常/未走满</button>
     </div>
     <details open><summary>展开/收起明细（当前显示 ${{filtered.length}} 条）</summary>
       ${{filtered.map(r => `<div class="sample-item">
         <div class="sample-top">
           <span>${{r.day}} · 价 ${{fmt(r.price_chg,'%')}} · 份 ${{fmt(r.share_chg,'%')}} · ${{esc(r.vol_status)}}${{r.vol_ratio!=null?`(${{r.vol_ratio}}x)`:''}}</span>
           <span class="${{cls(r.ret)}}">5日 ${{fmt(r.ret,'%')}}</span>
         </div>
         <div class="sample-sub">
           窗口 ${{r.start||'待补'}} → ${{r.end||'待补'}} ｜ 回撤 ${{fmt(r.mdd,'%')}} ｜ 超额300 ${{fmt(r.ex_hs300,'点')}} ｜ 超额510300 ${{fmt(r.ex_510300,'点')}} ｜ 超额AI ${{fmt(r.ex_515980,'点')}}<br>
           允许重叠：${{esc(r.overlap_status)}} ｜ 单独去重：${{esc(r.independent_status)}} ｜ 共同去重：${{esc(r.shared_status)}} ｜ 先锁窗：${{esc(r.lock_first_status)}}
         </div>
       </div>`).join('')}}
     </details>`;
}}
render();
</script>
</body>
</html>"""


def render_markdown_report(fixed_study, latest_study=None, regression=None, payload_match=None):
    """Generate Chinese research report README.md for dist/588170-review/."""
    sh5 = fixed_study['sampling']['shared']['5']
    ind5 = fixed_study['sampling']['independent']['5']
    ov5 = fixed_study['sampling']['overlap']['5']
    lk5 = fixed_study['sampling']['lock_first_independent']['5']
    lag2 = fixed_study['sampling']['independent']['5_lag2']

    def row_str(label, s):
        up_txt = f"{s['up']}/{s['valid']} ({s['up_rate']}%)" if s['valid'] else '0/0'
        ret_txt = f"{s['median_ret']:+.2f}%" if s['median_ret'] is not None else '—'
        mdd_txt = f"{s['mdd_median']:+.2f}% / {s['mdd_worst']:+.2f}%" if s['mdd_median'] is not None else '—'
        ex_txt = f"{s['excess_hs300']:+.2f}点 (n={s['excess_hs300_n']})" if s['excess_hs300'] is not None else '—'
        flag = ' ⚠样本<20' if s['small_sample'] else ''
        return f"| {label}{flag} | {s['triggered']} | {s['valid']} | {up_txt} | {ret_txt} | {mdd_txt} | {ex_txt} |"

    lines = [
        '# 观潮｜588170 半导体设备 ETF 历史样本研究说明',
        '',
        f"- **固定核验区间**：`{fixed_study['start']}` 至 `{fixed_study['end']}`（共 `{fixed_study['trading_days']}` 个沪深 300 交易日）",
        '- **数据口径**：只读打开 `data/history.sqlite`（`mode=ro`），沪深 300 指数使用 `sh000300`，未复权，单日绝对跳变 >21% 排除。',
        '- **性质边界**：全部结果为事后历史描述，不构成交易信号；ETF 份额增加不能证明特定机构或国家队买入。',
        '',
        '## 一、三种取样口径复现与差异原因（5 日，T+1 收盘起算）',
        '',
        '| 口径 | 触发 | 有效 | 上涨(比例) | 收益中位数 | 回撤中位/最差 | 超额沪深300(配对) |',
        '|---|---:|---:|---:|---:|---:|---:|',
        row_str('共同去重 · 连续2日（原口径）', sh5['case']),
        row_str('共同去重 · 其他下跌扩份日', sh5['other']),
        row_str('单独去重 · 连续2日（新主视图）', ind5['case']),
        row_str('允许重叠 · 连续2日（全部有效）', ov5['case']),
        row_str('先锁窗后审未来 · 单独去重', lk5['case']),
        row_str('T+2 收盘起算 · 单独去重（时滞对照）', lag2['case']),
        '',
        '**共同去重如何改变样本？**',
        sampling_note(fixed_study),
        '',
        '## 二、先锁窗后审未来与时滞对照说明',
        '',
        '- **先锁窗后审未来**：在触发日即锁定窗口并推进 `last_exit`，若后续窗口缺价、跳价或未走满，直接标记排除而不由后一日替补，用以检验原算法“先判未来可比性再更新时钟”是否引入替换偏差。',
        '- **T+2 收盘起算**：仅作晚一日入场的敏感性对照；在缺乏历史份额精确披露时间戳前，延迟一天并不代表当时必然已能取得交易所份额数据。',
        '',
        '## 三、未来扩展到同类 ETF 的方法论控制要点',
        '',
        '1. **共同市场冲击**：多只半导体/科技 ETF 在同一天高度同步触发，不能把同日 N 只基金当成 N 个独立样本，应按交易日做截面聚类或组合等权聚合。',
        '2. **基金间高度相关**：同赛道 ETF 持仓高度重合，直接拼接会虚增有效样本量、低估方差；跨基金汇总需使用按日聚类标准误或分层稳健检验。',
        '3. **存续偏差**：仅纳入当前仍在上市且流动性高的 ETF 会遗漏历史上清盘或规模萎缩的同类产品，扩展时需记录上市日期与存续状态并做分阶段检验。',
        '4. **披露时滞与复权口径**：不同交易所/数据商的份额披露时点可能存在差异，跨基金比较需统一复权与分红/折算核验规则，避免未复权跳价污染收益。',
        '',
        '## 四、本地复现命令',
        '',
        '```powershell',
        "$env:PYTHONPATH='.deps'",
        "$env:PYTHONIOENCODING='utf-8'",
        'python -B -m tools.equipment_study',
        'python -B -m unittest discover -s tests',
        'python -B -m tools.verify_trial',
        '```',
    ]
    if latest_study is not None:
        l_ind = latest_study['sampling']['independent']['5']['case']
        lines.extend([
            '',
            f"## 五、截至最新完整日（`{latest_study['start']}` 至 `{latest_study['end']}`，共 {latest_study['trading_days']} 日）",
            '',
            f"- 连续 2 日触发 `{latest_study['consec2_triggers']}` 次，单独去重 5 日有效 `{l_ind['valid']}` 次，上涨 `{l_ind['up']}` 次，收益中位数 `{l_ind['median_ret']}%`。",
        ])
    if regression is not None:
        lines.append(f"\n- 固定区间回归校验：`{'通过' if regression['ok'] else '存在差异: ' + json.dumps(regression['diffs'], ensure_ascii=False)}`")
    if payload_match is not None:
        lines.append(f"- `tools.outlook_sync.payload` 字节一致性：`{'一致' if payload_match else '不一致'}`")
    return '\n'.join(lines) + '\n'


def render_dashboard_preview(app_html_path, existing_bundle_html_path, out_path, db_path=None):
    """Re-render offline dashboard preview using existing const B= JSON without altering outlook."""
    old_html = Path(existing_bundle_html_path).read_text('utf-8-sig')
    old_payload = outlook_payload(old_html)
    bundle = json.JSONDecoder().raw_decode(old_html.split('const B=', 1)[1])[0]
    end_day = bundle['days'][-1]
    days, hs300, rows = load_study_data(db_path=db_path, end_day=end_day)
    if not days or days[-1] != end_day:
        raise ValueError(f"bundle end day {end_day} != sqlite end day {days[-1] if days else None}")
    if 'analysis' not in bundle:
        # Older published bundles predate all three research panels.
        from tools.core_analysis import build
        bundle['analysis'] = build(days, hs300, bundle.get('news', []), rows)
    else:
        bundle['analysis']['equipment']['study'] = build_dashboard_summary(days, rows, hs300=hs300)
    encoded = (
        json.dumps(bundle, ensure_ascii=False, allow_nan=False, separators=(',', ':'))
        .replace('<', r'\u003c')
        .replace('\u2028', r'\u2028')
        .replace('\u2029', r'\u2029')
    )
    new_html = Path(app_html_path).read_text('utf-8-sig').replace('@BUNDLE', encoded)
    new_payload = outlook_payload(new_html)
    if new_payload != old_payload:
        raise ValueError('outlook_sync.payload bytes changed')
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix('.tmp')
    tmp.write_text(new_html, encoding='utf8')
    tmp.replace(out_path)
    return {
        'payload_match': True,
        'digest': hashlib.sha256(new_payload).hexdigest(),
        'end_day': end_day,
    }


def generate_review_bundle(out_dir=None, db_path=None):
    """Generate dist/588170-review/ artifacts read-only from data/history.sqlite."""
    out = Path(out_dir) if out_dir else (DIST / '588170-review')
    out.mkdir(parents=True, exist_ok=True)

    f_days, f_hs300, f_rows = load_study_data(db_path=db_path, start_day=FIXED_START, end_day=FIXED_END)
    fixed_study = run_study(f_days, f_hs300, f_rows)
    regression = verify_fixed_window(fixed_study)

    all_days, all_hs300, all_rows = load_study_data(db_path=db_path, start_day=FIXED_START)
    latest_study = None
    if all_days and all_days[-1] > FIXED_END:
        latest_study = run_study(all_days, all_hs300, all_rows)

    preview_info = None
    existing_app = DIST / 'guanchao-app.html'
    if existing_app.exists() and (ROOT / 'tools/app.html').exists():
        preview_info = render_dashboard_preview(
            ROOT / 'tools/app.html',
            existing_app,
            out / 'guanchao-preview.html',
            db_path=db_path,
        )

    (out / 'index.html').write_text(
        render_standalone_html(fixed_study, latest_study=latest_study, regression=regression),
        encoding='utf8',
    )
    # csv.writer already emits CRLF. A second Windows translation inserts blank rows.
    (out / 'samples.csv').write_text(render_samples_csv(fixed_study), encoding='utf8', newline='')
    if latest_study is not None:
        (out / 'samples-latest.csv').write_text(render_samples_csv(latest_study), encoding='utf8', newline='')
    (out / 'README.md').write_text(
        render_markdown_report(
            fixed_study,
            latest_study=latest_study,
            regression=regression,
            payload_match=preview_info['payload_match'] if preview_info else None,
        ),
        encoding='utf8',
    )
    return {
        'out_dir': str(out),
        'regression': regression,
        'latest_end': latest_study['end'] if latest_study else None,
        'preview': preview_info,
    }


if __name__ == '__main__':
    result = generate_review_bundle()
    print(json.dumps(result, ensure_ascii=False, indent=2))

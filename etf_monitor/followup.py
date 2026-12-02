"""Read-only follow-up views; only live closing reports record observations."""
from datetime import date, datetime
from statistics import mean

from .core import CLOSE, at, session_ends
from .watch import HOLDINGS


SCHEMA = """
CREATE TABLE IF NOT EXISTS watch_candidates (
    group_name TEXT NOT NULL, code TEXT NOT NULL, first_day TEXT NOT NULL,
    price REAL NOT NULL, drawdown REAL NOT NULL, benchmark REAL,
    PRIMARY KEY(group_name, first_day)
);
CREATE TABLE IF NOT EXISTS anomaly_signals (
    group_name TEXT NOT NULL, ended TEXT NOT NULL, codes TEXT NOT NULL,
    PRIMARY KEY(group_name, ended)
);
"""


def initialize(db):
    db.executescript(SCHEMA)


def prices(db, settings, start, end):
    rows = db.execute(
        "SELECT code, ended, close FROM bars WHERE provider IN (?,?) "
        "AND ended>=? AND ended<=? ORDER BY provider=?",
        (settings.provider, settings.fallback_provider, start.isoformat(), end.isoformat(), settings.provider),
    )
    return {(r['code'], r['ended']): r['close'] for r in rows}


def movement(values, codes, begin, end):
    pairs = [(values.get((code, begin.isoformat())), values.get((code, end.isoformat()))) for code in codes]
    if any(not a or not b for a, b in pairs):
        return None
    return mean(b / a - 1 for a, b in pairs)


def anomaly_lines(db, settings, day, slot, spikes, calendar):
    end = max(t for t in session_ends(day) if t <= at(day, slot))
    signals = {(s.group, s.ended): settings.groups[s.group] for s in spikes}
    previous = calendar.previous(day, 1)[0]
    for row in db.execute("SELECT * FROM anomaly_signals WHERE ended=?", (at(previous, CLOSE).isoformat(),)):
        signals[(row['group_name'], datetime.fromisoformat(row['ended']))] = tuple(row['codes'].split(','))
    if not signals:
        return []
    values = prices(db, settings, at(previous, '09:30'), end)
    lines = ['异动后续走势｜异动结束价起算，组内等权；持仓方向为代理指标']
    for (group, began), codes in signals.items():
        target = at(day, '09:35') if began.date() < day else end
        label = f"{group} {began:%m-%d %H:%M}"
        if began == end:
            lines.append(f'• {label}｜最后五分钟，待下一交易日 09:35 确认')
            continue
        change = movement(values, codes, began, target)
        result = '待确认（起止行情缺线）' if change is None else f'{change:+.2%}'
        lines.append(f'• {label} → {target:%m-%d %H:%M}｜{result}')
        related = ('半导体设备材料', '人工智能') if group == '科创50' else tuple(g for g in HOLDINGS if g == group)
        for related_group in related:
            if related_group not in settings.groups:
                continue
            change = movement(values, settings.groups[related_group], began, target)
            result = '待确认（起止行情缺线）' if change is None else f'{change:+.2%}'
            lines.append(f'  同期 {related_group}｜{result}')
    return lines


def record_close(db, settings, day, history, spikes):
    """Idempotent entry snapshots. Never called by previews or historical replays."""
    for spike in spikes:
        db.execute('INSERT OR IGNORE INTO anomaly_signals VALUES (?,?,?)',
                   (spike.group, spike.ended.isoformat(), ','.join(settings.groups[spike.group])))
    days = sorted(history)
    if len(days) != settings.history_days:
        return
    values = prices(db, settings, at(days[0], CLOSE), at(day, CLOSE))
    benchmark_code = settings.groups.get('沪深300', (None,))[0]
    benchmark = values.get((benchmark_code, at(day, CLOSE).isoformat()))
    candidates = []
    for group, codes in settings.groups.items():
        code = codes[0]
        past = [values.get((code, at(d, CLOSE).isoformat())) for d in days]
        current = values.get((code, at(day, CLOSE).isoformat()))
        if not current or not all(past):
            continue
        drawdown = current / max(past) - 1
        if drawdown <= -0.05:
            candidates.append((drawdown, group, code, current))
    for drawdown, group, code, current in sorted(candidates)[:3]:
        # One first-entry record per group; subsequent reports never reset its baseline.
        if not db.execute('SELECT 1 FROM watch_candidates WHERE group_name=?', (group,)).fetchone():
            db.execute('INSERT INTO watch_candidates VALUES (?,?,?,?,?,?)',
                       (group, code, day.isoformat(), current, drawdown, benchmark))


def candidate_lines(db, settings, day, calendar, slot=CLOSE):
    rows = db.execute('SELECT * FROM watch_candidates WHERE first_day<? ORDER BY first_day DESC, group_name LIMIT 6',
                      (day.isoformat(),)).fetchall()
    if not rows:
        return []
    lines = ['回撤候选连续跟踪｜首次入选收盘起算；未复权，分红/拆分需核对']
    benchmark_code = settings.groups.get('沪深300', (None,))[0]
    for row in rows:
        first = date.fromisoformat(row['first_day'])
        cursor = first
        sessions = []
        from datetime import timedelta
        while len(sessions) < 5 and cursor < day:
            cursor += timedelta(days=1)
            if calendar.is_open(cursor):
                sessions.append(cursor)
        values = prices(db, settings, at(first, CLOSE), at(day, CLOSE))
        parts = []
        for horizon in (1, 3, 5):
            if len(sessions) < horizon or at(sessions[horizon - 1], CLOSE) > at(day, slot):
                parts.append(f'{horizon}日 待到期')
                continue
            target = at(sessions[horizon - 1], CLOSE).isoformat()
            price = values.get((row['code'], target))
            benchmark = values.get((benchmark_code, target))
            if not price:
                parts.append(f'{horizon}日 待确认（缺收盘线）')
                continue
            change = price / row['price'] - 1
            relative = (f"，较沪深300 {change - (benchmark / row['benchmark'] - 1):+.2%}"
                        if benchmark and row['benchmark'] else '，宽基缺线')
            parts.append(f'{horizon}日 {change:+.2%}{relative}')
        lines.append(f"• {row['group_name']}｜首次 {first} 回撤 {row['drawdown']:.2%}｜" + '；'.join(parts))
    return lines

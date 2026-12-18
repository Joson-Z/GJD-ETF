"""Descriptive, pre-defined contrasts. Only completed returns, no trade signals."""
from collections import defaultdict
from statistics import median

from tools.observations import direction, stats

BROAD = ('510300', '510500', '512100')
FOCUS = '588170'
RULES = ('连续2日', '连续3日', '连续5日', '扩份≥1%', '扩份≥2%', '扩份≥3%',
         '回撤≥5%', '回撤≥10%', '回撤≥15%')


def comparable(rows, i, end):
    """Guard unadjusted prices against gaps and possible capital changes."""
    if i < 0 or end >= len(rows):
        return False
    for j in range(i, end + 1):
        r = rows[j]
        if not r or not r[0] or r[0] <= 0:
            return False
        if j > i and abs(r[0]/rows[j-1][0]-1) > .21:
            return False
    return True


def breadth(rows):
    """Equal direction count, not a weighted index. Reserve last session for display."""
    series = [rows[c] for c in BROAD]
    by_down = defaultdict(list)
    all_days = []
    for i in range(1, len(series[0])-2):
        if not all(comparable(r, i-1, i) for r in series) or not comparable(series[0], i, i+1):
            continue
        count = sum(r[i][0] < r[i-1][0] for r in series)
        change = 100*(series[0][i+1][0]/series[0][i][0]-1)
        by_down[count].append(change)
        all_days.append(change)
    return dict(groups=[stats(by_down[n]) for n in range(4)], baseline=stats(all_days))


def flags(rows, i):
    """None = not in comparison universe. False = other eligible down/expansion day."""
    if i < 1 or direction(rows[i-1], rows[i]) != '-+':
        return [None]*len(RULES)
    out = []
    for length in (2, 3, 5):
        window = [direction(rows[j-1], rows[j]) for j in range(i-length+1, i+1)] if i >= length else []
        out.append(all(x == '-+' for x in window) if window and all(window) else None)
    out.extend(100*rows[i][2] >= (100+limit)*rows[i-1][2] for limit in (1, 2, 3))
    if comparable(rows, i-19, i):
        peak = max(r[0] for r in rows[i-19:i+1])
        out.extend(100*rows[i][0] <= (100-limit)*peak for limit in (5, 10, 15))
    else:
        out.extend([None]*3)
    return out


def contrast(rows, labels, horizon=5, lag=1):
    """A single chronological clock de-overlaps both groups within each contrast."""
    samples = [[], []]
    last_exit = -1
    events = []
    for i, matched in enumerate(labels):
        if matched is None or i < last_exit:
            continue
        entry, end = i+lag, i+lag+horizon
        if not comparable(rows, i, end):
            continue
        value = 100*(rows[end][0]/rows[entry][0]-1)
        samples[int(matched)].append(value)
        events.append((i, entry, end, bool(matched)))
        last_exit = end
    return dict(case=stats(samples[1]), other=stats(samples[0]), events=events)


def depth(rows):
    features = [flags(rows, i) for i in range(len(rows))]
    output = []
    for j, name in enumerate(RULES):
        labels = [v[j] for v in features]
        trials = []
        for horizon, lag in ((5, 1), (1, 1), (10, 1), (20, 1), (5, 2)):
            result = contrast(rows, labels, horizon, lag)
            trials.append([result['case'], result['other']])
        output.append(dict(name=name, now=labels[-1], trials=trials))
    return output


def snapshot(days, rows, news):
    """Only public, allow-listed aggregates leave the workstation."""
    if not all(c in rows for c in (*BROAD, FOCUS)) or len(days) < 22:
        return None
    notes = [r for r in news if r['topic'] in ('资本市场工具', '稳市与汇金')
             and r['day'] <= days[-1]]
    note = max(notes, key=lambda r: r['day'], default=None)
    policy = {k: note[k] for k in ('day', 'source', 'title', 'stage')} if note else None
    focus = rows[FOCUS]
    shares = [r[2] if r else None for r in focus[-3:]]
    rates = [round(100*(b/a-1), 3) if a and b else None for a,b in zip(shares,shares[1:])]
    return dict(version=1, day=days[-1], start=days[0], broad=breadth(rows), policy=policy,
                focus=dict(code=FOCUS, rates=rates, last=direction(*focus[-2:]),
                           study=depth(focus)))

"""Historical ETF research, based on archived daily observations."""
from bisect import bisect_left, bisect_right
from math import dist
from statistics import median


def change(series, start, end):
    if start < 0 or end >= len(series) or not series[start] or series[end] is None:
        return None
    return 100 * (series[end] / series[start] - 1)


def ranks(values, i):
    sample = values[i-120:i]
    if i < 120 or values[i] is None or None in sample:
        return None
    return sum(x < values[i] for x in sample) / 120


def research(days, data, events, rules=None):
    if rules is None:
        from tools.research_archive import config
        rules = config()
    streak = rules['R001']['declines']
    sync = []
    for i in range(1, len(days)):
        gains = [change(row['u'], i-1, i) for row in data.values()]
        if None not in gains and sum(g>0 for g in gains) >= rules['R002']['min_groups']:
            sync.append(i)
    for row in data.values():
        p, u = row['p'], row['u']
        features, signals, declines = {}, [], []
        daily = [change(u, i-1, i) for i in range(len(days))]
        week = [change(p, i-5, i) for i in range(len(days))]
        flows = [change(u, i-5, i) for i in range(len(days))]
        draw = [100*(v/max(p[max(0,i-19):i+1])-1) for i,v in enumerate(p)]
        for i in range(121,len(days)):
            rank = ranks(daily,i)
            if rank is not None and all(p[j]<p[j-1] for j in range(i-streak+1,i+1)):
                declines.append(i)
                if daily[i] > 0 and rank >= rules['R001']['percentile']:
                    signals.append(i)
            v = [ranks(s,i) for s in (week,flows,draw)]
            if i>=139 and None not in v:
                features[i] = v
        last = len(days)-1
        def record(i):
            return [days[i],daily[i],week[i],flows[i],draw[i],change(p,i,i+5)]
        def closest(extreme):
            if last not in features:
                return []
            candidates = [i for i in features if i <= last-20 and
                          (not extreme or (draw[i]<=-5 and features[i][2]<=.05))]
            chosen = []
            for i in sorted(candidates,key=lambda i:dist(features[i],features[last])):
                if all(abs(i-j)>=20 for j in chosen):
                    chosen.append(i)
                    if len(chosen)==3:
                        break
            return [record(i) for i in chosen]
        def sample(indices):
            values = [change(p,i,i+5) for i in indices if i+5<len(p)]
            return [len(values),median(values) if values else None]
        policies = []
        for d,title,url,kind in events:
            if kind != '政策与工具':
                continue
            before = bisect_left(days,d)-1
            after = bisect_right(days,d)-1
            policies.append([d,title,url,change(u,before-5,before),change(u,after,after+5)])
        row['study'] = dict(current=record(last), abnormal=[record(i) for i in reversed(signals)],
                            declines=len(declines), sync=[record(i) for i in reversed(sync)],
                            similar=closest(False), extreme=closest(True), policies=policies,
                            stats=[sample(s) for s in (signals,declines,sync,range(121,last))])

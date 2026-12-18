"""Align publication dates with the existing market calendar, without imputing blanks."""
from bisect import bisect_left, bisect_right
from hashlib import sha256
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def event_id(url):
    return sha256(url.encode()).hexdigest()[:16]


def intervals(days, day, length):
    left, right = bisect_left(days,day), bisect_right(days,day)
    return [(left-length,left), (left,right), (right,right+length)]


def summary(row, start, stop):
    if start<1 or stop>len(row['p']) or start>=stop:
        return None
    price = 100*(row['p'][stop-1]/row['p'][start-1]-1)
    amounts = row['flow'][start:stop]
    if None in amounts or None in row['u'][start-1:stop]:
        return [price,None,None]
    return [price,row['u'][stop-1]-row['u'][start-1],sum(amounts)]


def build(days,data,values,events):
    groups={n:dict(p=row['p'],u=row['u'],codes=row['c'],flow=values[n]['flow_1'])
            for n,row in data.items()}
    records=[]
    for e in events:
        periods={}
        for h in (5,10,20):
            bounds=intervals(days,e['day'],h)
            periods[h]=dict(bounds=bounds,stats={n:[summary(row,*b) for b in bounds]
                                                  for n,row in groups.items()})
        records.append(dict(e,id=event_id(e['url']),periods=periods))
    payload=json.dumps(dict(days=days,groups=groups,events=records),allow_nan=False).replace('<',r'\u003c')
    template=(ROOT/'tools/timeline.html').read_text(encoding='utf-8-sig')
    tmp=ROOT/'guanchao-timeline.tmp'
    tmp.write_text(template.replace('@DATA',payload),encoding='utf8')
    tmp.replace(ROOT/'guanchao-timeline.html')

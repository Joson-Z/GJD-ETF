"""Retrospective dashboard panels. No observations or signals are recorded."""
from bisect import bisect_right
from datetime import date
from statistics import median

from etf_monitor.ledger import holding_lines
from tools.equipment_study import build_dashboard_summary
from tools.observations import stats
from tools.outlook_research import FOCUS, comparable, contrast, flags


def policy_windows(days, prices, news):
    # One event per publication date. Keep mixed stages separate.
    events = {}
    for r in news:
        if (r['topic'] not in ('资本市场工具','稳市与汇金')
                or not days[0] <= r['day'] <= days[-1]):
            continue
        stage = r['stage']
        label = ('工具实施与结果' if stage in ('启动实施','推进实施','操作结果')
                 else '招标' if stage=='招标' else '政策发布' if stage=='政策发布'
                 else '会议与解读' if stage in ('会议部署','政策解读') else '其他动态')
        events.setdefault(r['day'],set()).add(label)
    result = []
    for day,labels in sorted(events.items()):
        i = bisect_right(days,day)
        label = next(iter(labels)) if len(labels)==1 else '同日多阶段'
        values = []
        for h in (1,5,10,20):
            if i+h>=len(days) or not all(p and p>0 for p in prices[i:i+h+1]):
                values.append(None)
            else:
                values.append(round(100*(prices[i+h]/prices[i]-1),4))
        result.append(dict(day=day,label=label,start=days[i] if i<len(days) else None,values=values))
    return result


def equipment(days, rows, hs300=None):
    focus = rows[FOCUS]
    labels = [flags(focus,i)[0] for i in range(len(days))]
    # Use the same deduplication as the frozen brief, before benchmark exclusions.
    events = contrast(focus,labels,5,1)['events']
    pairs = []
    for i,start,end,match in events:
        if not all(comparable(rows[c],start,end) for c in ('510300','515980')):
            continue
        def move(code):
            s=rows[code]
            return 100*(s[end][0]/s[start][0]-1)
        ret=move(FOCUS)
        volumes=[r[1] for r in focus[i-5:i] if r and r[1] and r[1]>0] if i>=5 else []
        ratio=focus[i][1]/median(volumes) if len(volumes)==5 and focus[i][1] else None
        pairs.append(dict(day=days[i],start=days[start],end=days[end],match=match,ratio=ratio,
                          values=[ret,ret-move('510300'),ret-move('515980')]))
    groups=[]
    for match in (True,False):
        group=[p for p in pairs if p['match']==match]
        groups.append([stats([p['values'][i] for p in group]) for i in range(3)])
    volume=[stats([p['values'][0] for p in pairs if p['ratio'] is not None and
                   (p['ratio']>=1)==high]) for high in (True,False)]
    return dict(groups=groups,events=pairs,volume=volume,excluded=len(events)-len(pairs),
                study=build_dashboard_summary(days,rows,hs300=hs300))


def build(days, prices, news, rows):
    return dict(holders=holding_lines(date.fromisoformat(days[-1])),
                policy=policy_windows(days,prices,news),equipment=equipment(days,rows,hs300=prices))

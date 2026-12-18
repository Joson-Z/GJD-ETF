"""Retrospective ETF subscription estimates, separate from frozen research rules."""
import sqlite3
from contextlib import closing
from statistics import median
from tools.unit_nav import ROOT, SAMPLES


def delta(before, after, previous_nav, nav, note, known):
    if not before or not after or known or any(s in note for s in ('拆分','折算','合并')):
        return None
    if not previous_nav or not nav or abs(nav/previous_nav-1) > .15:
        return None
    return (after-before)*nav/1e8, (after/before-1)*100


def window(series, length):
    result=[]
    for i in range(len(series)):
        sample=series[max(0,i-length+1):i+1]
        result.append(sum(sample) if len(sample)==length and None not in sample else None)
    return result


def behavior(money, amounts, bases, disclosed, down):
    positive = sum(max(0,x) for x in money) if None not in money else 0
    top = 100 * (max(money) / positive) if positive else None
    total = sum(max(0,x) for x in amounts) if disclosed and None not in amounts else 0
    share = 100 * (positive / total) if total else None
    scale = sum(bases) if None not in bases else 0
    strength = 100 * sum(money) / scale if down and scale and None not in money else None
    return top,share,strength


def runs(flows):
    length = amount = None
    for v in flows:
        if v is None:
            length = amount = None
        elif v <= 0:
            length = amount = 0
        elif length is not None:
            length += 1
            amount += v
        yield length,amount


def positive_groups(series):
    return [None if None in v else sum(x>0 for x in v) for v in zip(*series)]


def calculate(days, samples, units, nav, *, prices=None, metrics=None):
    flows, gaps, named, control = [], [], [], []
    for i,d in enumerate(days):
        rates={'named':[], 'control':[]}
        money, amounts, bases = [], [], []
        for s in samples:
            c=s['code']
            prev=days[i-1] if i else ''
            v,note=nav.get((c,d),(None,''))
            result=delta(units.get((c,prev)),units.get((c,d)),nav.get((c,prev),(None,''))[0],
                         v,note, d in s.get('unit_changes',[])) if prev>=s['listed'] else None
            amounts.append(result[0] if result else None)
            if s['role']=='named':
                bases.append(units[c,prev]*nav[c,prev][0]/1e8 if result else None)
                money.append(result[0] if result else None)
            rates[s['role']].append(result[1] if result and d>s['evidence_date'] else None)
        flows.append(sum(money) if money and None not in money else None)
        a,b=rates['named'],rates['control']
        ok=a and b and None not in a+b
        if metrics is not None:
            metrics.append(behavior(money, amounts, bases, ok, i>0 and prices[i]<prices[i-1]))
        named.append(median(a) if ok else None)
        control.append(median(b) if ok else None)
        gaps.append(named[-1]-control[-1] if ok else None)
    return flows,named,control,gaps


def extend(days,data,catalog,values,cut=None):
    with closing(sqlite3.connect((ROOT/'data/history.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
        db.execute('BEGIN')
        if cut is not None:
            from tools.journal import watermark
            if watermark(db)!=cut:
                raise RuntimeError('版本变化，请重新构建')
        units={(c,d):v for c,d,v in db.execute('SELECT code,day,shares FROM units')}
        nav={}
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='unit_nav'").fetchone():
            nav={(c,d):(v,t) for c,d,v,t in db.execute('SELECT code,day,nav,note FROM unit_nav')}
    for name,out in values.items():
        samples=[s for s in SAMPLES if s['index']==name]
        if set(data[name]['c'])!={s['code'] for s in samples if s['role']=='named'}:
            raise ValueError('固定样本与份额登记不一致')
        metrics=[]
        amounts,a,b,gap=calculate(days,samples,units,nav,prices=data[name]['p'],metrics=metrics)
        out['flow_top'],out['flow_named_share'],out['flow_down']=map(list,zip(*metrics))
        out['flow_run'],out['flow_run_amount']=map(list,zip(*runs(amounts)))
        for h in (1,5,10,20):
            key=f'flow_{h}'
            catalog[key]=[f'{h} 日估算净申购','资金',f'各固定样本每日份额增量 × 同日单位净值，合计最近 {h} 个交易日。缺数或折算窗口留空。','候选','亿元']
            out[key]=window(amounts,h)
        for k,t,v in [('named_rate','历史披露组',a),('control_rate','对照组',b)]:
            catalog[k]=[t+'日扩份率','资金','同指数各样本日份额变化率的中位数，仅在两组均已披露且完整时计算。','候选','%']
            out[k]=v
        catalog['rate_gap']=['两组扩份率差','资金','历史披露组中位数减对照组中位数，正值表示前者更高。','候选','个百分点']
        out['rate_gap']=gap
    counts=positive_groups([o['flow_1'] for o in values.values()])
    for out in values.values():
        out['flow_sync']=counts
    for key,label,formula,unit in [
        ('flow_top','单只正申购集中度','固定样本最大正净申购额 ÷ 固定样本全部正净申购额。无正值时留空。','%'),
        ('flow_named_share','历史披露组正申购占比','披露组正净申购额 ÷ 披露组与对照组正净申购额之和。要求全部证据日期已过，且分母大于零。','%'),
        ('flow_down','下跌日净申购强度','仅指数下跌日计算。固定样本当日估算净申购额 ÷ 前一日样本总份额对应的净资产。负值表示净赎回。','%'),
        ('flow_run','连续净申购天数','固定样本合计净申购额连续为正的交易日数。非正时归零，缺数后起点未知则留空。','天'),
        ('flow_run_amount','连续净申购金额','本轮连续净申购期间的累计估算金额，起点未知留空。','亿元'),
        ('flow_sync','同步净申购组数','三个宽基固定样本中当日估算净申购金额为正的组数。缺一组留空。','组')]:
        catalog[key]=[label,'资金',formula,'候选',unit]
    return {n:[s['code'] for s in SAMPLES if s['index']==n and s['role']=='control'] for n in data}

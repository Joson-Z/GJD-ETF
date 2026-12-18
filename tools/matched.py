"""Retrospective R003 E2 matching. Select pairs without comparing their outcomes."""
from statistics import median
from hashlib import sha256
import sqlite3
from contextlib import closing
from pathlib import Path
import zlib
from tools.protocol import manifest,encoded,ROOT
from tools.journal import protect
from tools.r003 import classify,pct,RULE
from tools.study import change

LIMITS=(2,1,.5)


def select_pairs(days,hits,controls,h):
    # A market trigger cannot serve as another index's control on the same day.
    hit_days={i for _,i in hits}
    eligible=[x for x in controls if x[1] not in hit_days]
    edges=[]
    for (name,i),a in hits.items():
        for other,j in eligible:
            if name!=other or days[i][:4]!=days[j][:4] or abs(i-j)<h:
                continue
            diff=[abs(x-y)/limit for x,y,limit in zip(a,controls[(other,j)],LIMITS)]
            if max(diff)<=1:
                edges.append((sum(t*t for t in diff),i,j,name))
    occupied=set()
    pairs=[]
    for _,i,j,name in sorted(edges):
        if i in occupied or j in occupied:
            continue
        pairs.append((name,i,j))
        for t in (i,j):
            occupied.update(range(t-h+1,t+h))
    return pairs


def evaluate(days,data,values,h,strict=False,delay=1,rule=RULE):
    hits,controls={},{}
    for name,row in data.items():
        v=values[name]
        for i,_,high,focused,hit in classify(v,rule):
            if i+delay+h>=len(days):
                continue
            if not hit and strict and not (high and not focused and v['flow_sync'][i]>=rule['min_groups']):
                continue
            fields=tuple(v[k][i] for k in ('draw_20','price_1','vol_20'))
            if None not in fields:
                (hits if hit else controls)[name,i]=fields
    selected=select_pairs(days,hits,controls,h)
    pairs=[]
    for n,i,j in selected:
        p=data[n]['p']
        a,b=(change(p,t+delay,t+delay+h) for t in (i,j))
        pairs.append([n,days[i],days[j],a,b,a-b,hits[n,i],controls[n,j]])
    # Diagnostic after matching only. Never screen on future triggers.
    hit_dates={i for _,i in hits}
    overlap=sum(any(abs(j-t)<h for t in hit_dates) for _,_,j in selected)
    count=len(pairs)
    def balance(k):
        return sum(abs(pair[6][k]-pair[7][k]) for pair in pairs)/count if count else None
    return dict(overlap=overlap,h=h,strict=strict,delay=delay,threshold=rule['largest_share_pct'],pairs=pairs,
                days=len({i for n,i in hits}),unmatched=len(hits)-count,controls=len(controls),
                balance=[balance(k) for k in range(3)],effect=median(r[5] for r in pairs) if pairs else None)


def display(results,stamp,tag):
    html="""<!doctype html><html lang=zh-CN><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
    <title>观潮 · 配对复盘</title><style>body{max-width:700px;margin:auto;background:#edf3ef;padding:14px;color:#133d37;font:16px/1.65 system-ui}
    header,article{background:white;border-radius:16px;margin-bottom:12px;padding:16px}header{background:#103e39;color:white}
    h1{font-size:22px}h2{font-size:18px}small{display:block;color:#526961}a,summary{padding:10px 0;color:#007064;cursor:pointer}
    section{border-top:1px solid #dae6dc;padding:8px 0}</style>"""
    html+=f'<header>观潮 / R003 · E2 探索<h1>相近跌幅下，集中申购有差别吗？</h1>截至 {stamp} · 未启用前瞻信号</header>'
    html+="""<article>按同指数、同年匹配。20 日回撤、当天涨跌、20 日波动率差分别不超过 2、1、0.5 个百分点。优先选择距离最近的配对，三组共用时间轴，同轮两侧收益区间均不重叠。每个触发日最多保留一组。
    <p>普通对照为未触发日，集中度对照另要求高强度且同步，但集中度不足。排除任何组触发当日。报告每对触发减对照的中位数，未配对按指数记录计。少量配对可能不具代表性。</p>
    <small>原有历史已看过，无法还原当时全部数据可见时间。T+1、T+2 指从归属日后第一个、第二个交易日收盘起算。不同诊断的配对可能不同，不宜比较后择优。</small></article>"""
    for r in results:
        label='集中度对照' if r['strict'] else '普通对照'
        effect='无匹配' if r['effect'] is None else f"{r['effect']:+.2f} 个百分点"
        html+=f"""<article><b>{r['h']} 日 · {label} · T+{r['delay']} · {r['threshold']}%</b>
        <h2>{effect}</h2>{r['days']} 个到期触发日 · {len(r['pairs'])} 对 · {r['unmatched']} 条未配对"""
        if r['pairs']:
            html+=f"""<small>其中 {r['overlap']} 个对照窗口与未配入的到期触发窗口相交。仅作诊断，未据此剔除未来信号。</small>"""
            html+='<small>平均绝对差（回撤 / 涨跌 / 波动，百分点） '+ ' / '.join(f'{v:.2f}' for v in r['balance'])+'</small>'
            html+='<details><summary>逐对核对日期与表现</summary>'
            for n,a,b,x,y,*_ in r['pairs']:
                html+=f'<section>{n} · 触发 {a}　{pct(x)}<small>对照 {b}　{pct(y)}</small></section>'
            html+='</details>'
        html+='</article>'
    return html+f'<small>实验快照 {tag[:12]}</small><a href="guanchao-research.html">返回研究中心</a></html>'


def build(days,data,values,base,cut):
    results=[evaluate(days,data,values,h,strict) for strict in (False,True) for h in RULE['horizons']]
    results.append(evaluate(days,data,values,20,delay=2))
    for t in (60,80):
        results.append(evaluate(days,data,values,20,rule={**RULE,'largest_share_pct':t}))
    bundle=manifest()
    payload=encoded(dict(results=results,base=base,cut=cut,bundle=bundle,
                         covariates={n:{k:v[k] for k in ('price_1','vol_20')} for n,v in values.items()}))
    digest=sha256(payload).hexdigest()
    with closing(sqlite3.connect(ROOT/'data/research.sqlite')) as db,db:
        db.execute("""CREATE TABLE IF NOT EXISTS paired_trials(hash TEXT PRIMARY KEY,
                   recorded TEXT DEFAULT CURRENT_TIMESTAMP,base TEXT,cut INTEGER,payload BLOB)""")
        protect(db,'paired_trials','hash')
        if not db.execute('SELECT 1 FROM paired_trials WHERE hash=?',(digest,)).fetchone():
            db.execute("INSERT INTO paired_trials(hash,base,cut,payload) VALUES(?,?,?,?)",
                       (digest,base,cut,zlib.compress(payload)))
    tmp=ROOT/'guanchao-matched.tmp'
    tmp.write_text(display(results,days[-1],digest),encoding='utf8')
    tmp.replace(ROOT/'guanchao-matched.html')

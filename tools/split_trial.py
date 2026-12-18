"""Historical sensitivity check. Never register prospective observations."""
from contextlib import closing
from hashlib import sha256
from html import escape
from pathlib import Path
from statistics import median
import sqlite3
import json
import zlib

from tools.study import change, ranks
from tools.unit_nav import ROOT, SAMPLES


def flags(days, codes, nav):
    known = {s['code']:s.get('unit_changes',[]) for s in SAMPLES}
    result = {}
    for i in range(1,len(days)):
        for c in codes:
            now,note = nav.get((c,days[i]),(None,''))
            prev = nav.get((c,days[i-1]),(None,''))[0]
            if days[i] in known.get(c,[]) or any(k in note for k in ('拆分','合并','折算')):
                why = '折算标记'
            elif not prev or not now:
                why = '净值缺失'
            elif abs(now/prev-1) > .15:
                why = '净值跳变超过 15%，待核实'
            else:
                continue
            result.setdefault(i,[]).append(c+' '+why)
    return result


def evaluate(days,data,rules,blocked):
    result = {}
    breadth = [0]*len(days)
    unavailable = set()
    for name,row in data.items():
        p,u = row['p'],row['u']
        valid,signals,declines = [],[],[]
        for i in range(1,len(days)):
            value = change(u,i-1,i)
            if i in blocked[name] or value is None:
                unavailable.add(i)
                continue
            breadth[i] += int(value>0)
            valid.append(value)
            rank = ranks(valid,len(valid)-1)
            streak = rules['R001']['declines']
            if rank is not None and all(p[j]<p[j-1] for j in range(i-streak+1,i+1)):
                declines.append(i)
                if value>0 and rank>=rules['R001']['percentile']:
                    signals.append(i)
        result[name] = [signals,declines]
    sync = [i for i,count in enumerate(breadth)
            if i not in unavailable and count>=rules['R002']['min_groups']]
    for group in result.values():
        group.append(sync)
    return result


def summary(prices, indices):
    vals = [change(prices,i,i+5) for i in indices if i+5<len(prices)]
    return len(indices),len(vals),median(vals) if vals else None


def compare(days,data,rules,nav):
    blocked = {n:flags(days,row['c'],nav) for n,row in data.items()}
    raw = evaluate(days,data,rules,{n:{} for n in data})
    revised = evaluate(days,data,rules,blocked)
    rows = {}
    for n,row in data.items():
        for k,key in ((0,'abnormal'),(2,'sync')):
            if [days[i] for i in reversed(raw[n][k])] != [x[0] for x in row['study'][key]]:
                raise ValueError(f'原始信号未复现 {n} {key}')
        rows[n]=[]
        for old,new in zip(raw[n],revised[n]):
            removed,added = sorted(set(old)-set(new)),sorted(set(new)-set(old))
            rows[n].append(dict(old=summary(row['p'],old),new=summary(row['p'],new),
                                removed=[days[i] for i in removed],added=[days[i] for i in added],
                                retained=[days[i] for i in new]))
    exclusions = [[days[i],n,why,change(data[n]['u'],i-1,i)]
                  for n,group in blocked.items() for i,why in group.items()]
    return dict(rows=rows,exclusions=sorted(exclusions),rules=rules,through=days[-1])


def display(report,digest):
    def fmt(s):
        total,done,m=s
        return f'{total} 次 · {done} 已到期 · '+('—' if m is None else f'{m:+.2f}%')
    html="""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>观潮 · 折算影响</title><style>
    body{max-width:720px;margin:auto;background:#eef3f0;color:#123a38;font:16px/1.65 system-ui;padding:14px}
    article,header{padding:16px;background:white;margin-bottom:14px;border-radius:16px}
    header{background:#103f3c;color:white}h1{font-size:22px}h2{font-size:19px}
    small{display:block;color:#526b68}summary,a{display:block;padding:10px 0;cursor:pointer;color:#07695f}
    summary{display:list-item}section{padding:10px 0;border-top:1px solid #d7e3df}strong{display:block}
    </style><header>观潮 / 历史敏感性检验<h1>剔除折算日后，信号变了吗？</h1>"""
    html+=f'截至 {report["through"]} · 独立实验，不影响前瞻登记</header>'
    html+='<p>每行依次为触发次数、已有完整后续行情的次数、随后 5 日指数涨跌幅中位数。连跌对照含异常日。</p>'
    for name,rows in report['rows'].items():
        html+=f'<article><h2>{escape(name)}</h2>'
        for label,r in zip(('R001 连跌异常扩份','全部连跌对照','R002 多组同步扩份'),rows):
            html+=f'<section><strong>{label}</strong>原版　{fmt(r["old"])}<br>修正　{fmt(r["new"])}'
            if r['removed'] or r['added']:
                html+='<small>移除 '+('、'.join(r['removed']) or '无')+'<br>新增 '+('、'.join(r['added']) or '无')+'</small>'
            else:
                html+='<small>日期完全一致</small>'
            html+='</section>'
        html+='</article>'
    html+='<article><h2>排除记录 · 组内原始总份额变化</h2>'
    for d,n,why,change_pct in report['exclusions']:
        value='—' if change_pct is None else f'{change_pct:+.2f}%'
        html+=f'<section>{d}　{escape(n)}　{value}<small>{escape(" / ".join(why))}</small></section>'
    a,b=report['rules']['R001'],report['rules']['R002']
    html+=f"""</article><article>R001 v{a['version']} · 连跌至少 {a['declines']} 日，正扩份且严格超过此前 120 个有效观察日中至少 {a['percentile']:.1%} 的记录。
    R002 v{b['version']} · 同步扩份至少 {b['min_groups']} 组。
    <p>修正版跳过已知折算、净值跳变超过 15% 或净值缺失的组日；同步信号要求三组齐全。连跌按连续交易日判断，前期缺数会延后分位计算。未重建复权份额，折算后样本权重仍可能改变。</p>
    <small>重叠窗口不独立。历史统计无法确认申购人或预测收益。实验快照 {digest[:12]}</small></article>
    <a href="guanchao-research.html">返回研究中心 →</a></html>"""
    return html


def build(days,data,rules,payload):
    with closing(sqlite3.connect((ROOT/'data/history.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='unit_nav'").fetchone():
            return
        nav={(c,d):(v,t) for c,d,v,t in db.execute('SELECT code,day,nav,note FROM unit_nav')}
    report=compare(days,data,rules,nav)
    base=sha256((ROOT/'tools/study.py').read_bytes()+payload.encode()).hexdigest()
    source=Path(__file__).read_bytes()
    blob=json.dumps(report,sort_keys=True,allow_nan=False).encode()
    digest=sha256(base.encode()+source+blob).hexdigest()
    with closing(sqlite3.connect(ROOT/'data/research.sqlite')) as db,db:
        db.execute('CREATE TABLE IF NOT EXISTS split_trials(hash TEXT PRIMARY KEY,base TEXT,report BLOB,formula BLOB)')
        db.execute('INSERT OR IGNORE INTO split_trials VALUES(?,?,?,?)',(digest,base,zlib.compress(blob),source))
    tmp=ROOT/'guanchao-splits.tmp'
    tmp.write_text(display(report,digest),encoding='utf8')
    tmp.replace(ROOT/'guanchao-splits.html')

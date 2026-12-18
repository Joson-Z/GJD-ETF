"""R003 exploratory study. Run python -m tools.r003."""
from pathlib import Path
import hashlib
import json
import sqlite3
import tomllib
import zlib
from contextlib import closing
from statistics import median
from tools.study import change

ROOT = Path(__file__).resolve().parents[1]
RULE = tomllib.loads((ROOT/'r003.toml').read_text('utf-8-sig'))


def classify(v, rule=RULE):
    history, rows = [], []
    n = rule['history_down_days']
    for i,x in enumerate(v['flow_down']):
        if x is None:
            continue
        if len(history)>=n:
            rank=100*sum(a<x for a in history[-n:])/n
            draw,top,sync=(v[k][i] for k in ('draw_20','flow_top','flow_sync'))
            if draw is not None and draw<=-rule['drawdown_pct'] and sync is not None:
                high=x>0 and rank>=rule['rank_pct']
                focused=high and top is not None and top>=rule['largest_share_pct']
                hit=focused and sync>=rule['min_groups']
                rows.append((i,rank,high,focused,hit))
        history.append(x)
    return rows


def score(p, indices, horizon):
    sample=[change(p,i+1,i+1+horizon) for i in indices if i+1+horizon<len(p)]
    return [len(sample),median(sample) if sample else None]


def spaced(indices, gap):
    kept=[]
    for i in indices:
        if not kept or i-kept[-1]>=gap:
            kept.append(i)
    return kept


def evaluate(days,p,v):
    rows=classify(v)
    hits=[i for i,_,_,_,hit in rows if hit]
    other=[i for i,_,_,_,hit in rows if not hit]
    results=[]
    for h in RULE['horizons']:
        results.append([h,score(p,hits,h),score(p,other,h),score(p,spaced(hits,h),h)])
    records=[]
    for i,rank,_,_,hit in rows:
        if hit:
            records.append([days[i],v['draw_20'][i],v['flow_down'][i],rank,v['flow_top'][i],
                            v['flow_sync'][i],[change(p,i+1,i+1+h) for h in RULE['horizons']]])
    return dict(counts=[len(rows),sum(r[2] for r in rows),sum(r[3] for r in rows),len(hits)],
                results=results,records=records,other=[days[i] for i in other])


def pct(x):
    if x is None:
        return '—'
    if 0 < abs(x) < .005:
        return '略低于 0%' if x < 0 else '略高于 0%'
    return f'{x:+.2f}%'


def cell(pair):
    return f'<td>{pct(pair[1])}<small>{pair[0]} 次</small></td>'


def render(report, digest):
    r=report['rule']
    html=f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>观潮 · R003</title><style>body{{margin:auto;max-width:720px;padding:12px;background:#edf3ef;color:#143936;font:16px/1.65 system-ui}}
    article,header{{background:white;border-radius:16px;padding:14px;margin-bottom:12px}}header{{background:#123f3c;color:white}}
    h1{{font-size:22px}}h2{{font-size:18px}}small{{display:block;color:#536961}}table{{width:100%;text-align:center;font-size:14px}}td,section{{border-top:1px solid #e1eae8;padding:8px 0}}
    a,summary{{display:block;color:#07695f;padding:12px 0;cursor:pointer}}summary{{display:list-item}}</style>
    <header>R003 · {r['version']} / 探索性回测<h1>市场下跌时，申购是否集中？</h1>{report['start']} 至 {report['end']} · 未启用前瞻信号</header>
    <article>指数当日下跌，距近 20 日最高收盘回撤至少 {r['drawdown_pct']}%。固定样本估算净申购占前日规模的比例为正，并严格高于此前 {r['history_down_days']} 个有效下跌日中至少 {r['rank_pct']}% 的记录。单只占正申购至少 {r['largest_share_pct']}%，至少 {r['min_groups']} 组宽基净申购。
    <p>以下是从次交易日收盘起算的指数涨跌幅中位数。对照为同指数满足回撤、下跌及数据条件但未触发的日期。去重列按各期限保留首个信号，跳过持有期重叠的后续信号。</p>
    <small>样本数仅计到期数据。各组日期可能重合。净值和份额缺少历史首次可见时间，次日只是观察基准。无法确认申购者，也不能据此推断因果。</small></article>"""
    records = [rec for group in report['groups'].values() for rec in group['records']]
    html+=f"""<article><b>审查结论 · 仅供历史探索</b>
    <p>{len(records)} 条触发记录覆盖 {len({r[0] for r in records})} 个不同日期。当前固定样本依据事后披露选取，早期不能假定已知。次日收盘时能否获得全部数据也未经证实。</p>
    <small>触发组和对照组的观察窗口可能重叠。只有一只 ETF 正申购时集中度即为 100%。去重列只处理触发组内部，不可据此认定两组差异有效。</small></article>"""
    for name,row in report['groups'].items():
        counts=' → '.join(map(str,row['counts']))
        html+=f'<article><h2>{name}</h2>回撤 → 高强度 → 集中 → 同步<b style="display:block">{counts}</b><table><tr><th>期限</th><th>触发</th><th>对照</th><th>触发去重</th></tr>'
        for h,a,b,c in row['results']:
            html+=f'<tr><td>{h} 日</td>{cell(a)}{cell(b)}{cell(c)}</tr>'
        html+='</table><details><summary>逐日核对触发记录</summary>'
        for d,draw,flow,rank,top,sync,ret in reversed(row['records']):
            html+=f'<section>{d} · 回撤 {draw:.2f}%<small>强度 {flow:.3f}% · 分位 {rank:.1f}% · 集中度 {top:.1f}% · {sync} 组同步</small>'
            html+='　'.join(f'{h}日 {pct(x)}' for h,x in zip(r['horizons'],ret))+'</section>'
        html+='</details></article>'
    return html+f'<small>快照 {digest[:12]} · 固定样本事后研究 · 提前确定的探索参数仍需独立验证。</small><a href="guanchao-research.html">返回研究中心</a></html>'


def build(days,data,values,cut=None):
    inputs={name:dict(p=row['p'],codes=row['c'],v={k:values[name][k] for k in
            ('draw_20','flow_down','flow_top','flow_sync')}) for name,row in data.items()}
    groups={n:evaluate(days,row['p'],row['v']) for n,row in inputs.items()}
    report=dict(start=days[0],end=days[-1],rule=RULE,groups=groups)
    blob=json.dumps(dict(report=report,days=days,inputs=inputs),sort_keys=True,allow_nan=False).encode()
    source=Path(__file__).read_bytes()
    digest=hashlib.sha256(source+blob).hexdigest()
    with closing(sqlite3.connect(ROOT/'data/research.sqlite')) as db,db:
        db.execute('CREATE TABLE IF NOT EXISTS r003_trials(hash TEXT PRIMARY KEY,version TEXT,payload BLOB,formula BLOB)')
        from tools.journal import protect
        protect(db,'r003_trials','hash')
        if not db.execute('SELECT 1 FROM r003_trials WHERE hash=?',(digest,)).fetchone():
            db.execute('INSERT INTO r003_trials VALUES(?,?,?,?)',(digest,RULE['version'],zlib.compress(blob),source))
    tmp=ROOT/'guanchao-r003.tmp'
    tmp.write_text(render(report,digest),encoding='utf8')
    tmp.replace(ROOT/'guanchao-r003.html')
    from tools.matched import build as paired
    paired(days,data,values,digest,cut)
    return groups


if __name__=='__main__':
    from tools.trends import build as rebuild
    rebuild()

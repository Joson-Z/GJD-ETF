"""Compare adjacent PBC quarterly releases, retaining text and publication dates."""
import json
import re
import sqlite3
from contextlib import closing
from difflib import SequenceMatcher
from html import escape
from tools.timeline import ROOT, intervals, summary, event_id
from tools.journal import watermark

TERMS=('维护资本市场稳定','互换便利','股票回购增持再贷款','适度宽松','流动性合理充裕',
       '流动性充裕','加强逆周期调节','加大逆周期调节力度','加大逆周期和跨周期调节力度',
       '适时调整货币政策工具','择机降准降息','加大货币政策调控强度')
TOPICS={'资本市场支持':r'资本市场|股票回购增持|证券、基金、保险公司互换便利',
        '流动性':r'保持流动性|流动性合理充裕',
        '逆周期调节':r'逆周期|跨周期',
        '货币政策取向':r'实施.{0,10}货币政策|稳健的货币政策|适度宽松的货币政策',
        '利率与准备金':r'降准|降息|存款准备金率|政策利率'}


def quarter(title):
    m=re.fullmatch(r'中国人民银行货币政策委员会召开(20\d\d)年第([一二三四])季度例会',title.strip())
    return int(m[1])*4+'一二三四'.index(m[2]) if m else None


def passages(body,pattern):
    return '。'.join(s.strip() for s in re.split('[。；\n]',body) if re.search(pattern,s))


def highlight(a,b):
    out=['','']
    for op,i,j,k,l in SequenceMatcher(None,a,b,autojunk=False).get_opcodes():
        for side,value in enumerate((a[i:j],b[k:l])):
            text=escape(value)
            out[side]+=text if op=='equal' or not text else '<mark>'+text+'</mark>'
    return out


def changes(prev,cur,seen):
    def status(t):
        if t in cur:
            if t in prev:
                return '沿用'
            return '再次出现' if t in seen else '样本内首次出现'
        return '本期未见'
    return {t:status(t) for t in TERMS if t in prev or t in cur}


def compare(releases):
    results=[]
    seen=set()
    for q in sorted(releases):
        cur=releases[q]
        prev=releases.get(q-1)
        if prev:
            sections=[]
            for topic,pattern in TOPICS.items():
                a,b=(passages(r['body'],pattern) for r in (prev,cur))
                if a or b:
                    sections.append((topic,a,b))
            results.append(dict(current=cur['url'],previous=prev['url'],quarter=q,
                                terms=changes(prev['body'],cur['body'],seen),sections=sections))
        seen.update(t for t in TERMS if t in cur['body'])
    return results


def money(days,series,day):
    bounds=intervals(days,day,5)
    rows=[]
    for name,row in series.items():
        a,b,c=(summary(row,*r) for r in bounds)
        def fmt(record):
            return '—' if not record or record[2] is None else f'{record[2]:+.2f}'
        rows.append(f'<tr><td>{name}</td><td>{fmt(a)}</td><td>{fmt(b)}</td><td>{fmt(c)}</td></tr>')
    return ''.join(rows)


def build(days,data,values,events,cut):
    indexed={r['url']:r for r in events}
    releases={}
    with closing(sqlite3.connect((ROOT/'data/history.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
        db.execute('BEGIN')
        if watermark(db)!=cut:
            raise ValueError('资料已变化，请重建')
        for url,body in db.execute('select url,body from documents'):
            e=indexed.get(url)
            if e and e['source']=='央行' and (q:=quarter(e['title'])) is not None:
                if q in releases:
                    raise ValueError('同季度有多份例会文件，需核对')
                releases[q]=dict(e,body=body)
    results=compare(releases)
    series={n:dict(p=r['p'],u=r['u'],flow=values[n]['flow_1']) for n,r in data.items()}
    with closing(sqlite3.connect(ROOT/'data/research.sqlite')) as db,db:
        db.execute("""CREATE TABLE IF NOT EXISTS wording(cut INTEGER,version TEXT,quarter INTEGER,
            details TEXT,PRIMARY KEY(cut,version,quarter))""")
        db.executemany('INSERT OR IGNORE INTO wording VALUES(?,?,?,?)',
                       [(cut,'W1',r['quarter'],json.dumps(r)) for r in results])
    template=(ROOT/'tools/wording.html').read_text(encoding='utf-8-sig')
    options=[]
    pages=[]
    for r in reversed(results):
        q=r['quarter']
        e,p=indexed[r['current']],indexed[r['previous']]
        key=event_id(e['url'])
        options.append(f'<option value="{key}">{q//4} 年第 {q%4+1} 季度 · {e["day"]} 发布</option>')
        html=f'<section id="{key}"><article><small>发布日　{p["day"]} → {e["day"]}</small><h2>重点措辞</h2>'
        for label in ('样本内首次出现','再次出现','本期未见','沿用'):
            terms=[t for t,s in r['terms'].items() if s==label]
            if terms:
                html+=f'<p><b>{label}</b>　'+ '、'.join(terms)+'</p>'
        if r['terms'].get('互换便利')=='本期未见':
            later=[x for x in events if x['day']>e['day'] and x['topic']=='资本市场工具'
                   and ('SFISF' in x['title'] or '证券、基金、保险公司互换便利' in x['title']) and x['stage']=='操作结果']
            if later:
                x=min(later,key=lambda x:x['day'])
                html+=f'''<aside>事后核对 · 当季未提及互换便利，但央行在 {x['day']} 发布了该工具的操作结果。<a href="guanchao-timeline.html#{event_id(x['url'])}">查看后续公告与资金走势 →</a></aside>'''
        if '加大货币政策调控强度' in r['terms'] and r['terms']['加大货币政策调控强度']=='样本内首次出现':
            html+='<aside>力度表述 · 本期首次明确提到加大货币政策调控强度。是否已经降准或降息，需要另看实施公告。</aside>'
        if '加大逆周期和跨周期调节力度' in releases[q-1]['body'] and '加大逆周期调节力度' in releases[q]['body']:
            html+='<aside>用词变化 · 本期仍有“加大”一词，这一句删去了“和跨周期”。不能仅凭句子缩短判断政策力度减弱。</aside>'
        html+=f'<footer><a href="{escape(p["url"])}">上期原文 ↗</a><a href="{escape(e["url"])}">本期原文 ↗</a></footer></article>'
        for topic,a,b in sorted(r['sections'],key=lambda item:item[1]==item[2]):
            old,new=highlight(a,b)
            state='文字有变化' if a!=b else '相同'
            if not a or not b:
                state='本期未匹配' if not b else '上期未匹配'
            html+=f'<article><details {"open" if a!=b else ""}><summary>{topic} · {state}</summary><small>上期</small>{old or "未匹配相关句子"}<hr><small>本期</small>{new or "未匹配相关句子"}</details></article>'
        html+=f"""<article><h2>固定样本估算净申购 · 亿元</h2>
        <table><tr><th>指数</th><th>前 5 日</th><th>当日</th><th>后 5 日</th></tr>{money(days,series,e['day'])}</table>
        <small>发布日单列。前后各取 5 个交易日，休市、数据不足或折算等情况显示 —。资金变化无法确认买方，也不能归因于例会。</small>
        <a href="guanchao-timeline.html#{key}">查看同期指数与资金走势 →</a></article></section>"""
        pages.append(html)
    stages=[]
    for e in events:
        if e['topic']=='资本市场工具':
            stages.append(f'<p><small>{e["day"]} · {e["stage"]}</small><a href="guanchao-timeline.html#{event_id(e["url"])}">{escape(e["title"])}</a></p>')
    page=template.replace('@N',str(len(releases))).replace('@OPTIONS',''.join(options)).replace('@PAGES',''.join(pages)).replace('@STAGES',''.join(stages))
    tmp=ROOT/'guanchao-wording.tmp'
    tmp.write_text(page,encoding='utf8')
    tmp.replace(ROOT/'guanchao-wording.html')

"""Retrospective policy index. Separate direct self-disclosures from policy tools."""
import json
import re
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta
from html import escape
from urllib.parse import urlsplit

from etf_monitor.notices import Article,extract_events
from tools.journal import ROOT,watermark

ISSUER={'gov':'中国政府网','pbc':'央行','huijin':'中央汇金'}
TOPICS=[
    ('稳市与汇金',r'中央汇金|平准基金|稳市|稳定资本市场'),
    ('资本市场工具',r'股票回购增持再贷款|证券、基金、保险公司互换便利|SFISF|支持资本市场两项'),
    ('市场制度',r'资本市场高质量发展|资本市场财务造假|中长期资金入市'),
    ('货币政策',r'存款准备金率|货币政策委员会|货币政策执行报告|降准'),
    ('重要会议',r'国务院常务会议|中央经济工作会议|中央政治局会议')]


def classify(url,d,title,src,body,seen):
    if urlsplit(url).scheme not in ('https','http') or src not in ISSUER:
        return
    labels=[]
    if src=='huijin':
        if urlsplit(url).hostname!='www.huijin-inv.cn':
            return
        art=Article(url,'中央汇金',title,d,datetime.fromisoformat(seen),body)
        events=extract_events(art)
        qa='答记者问' in title or '问答' in title
        labels=list(dict.fromkeys(e.status for e in events))
        done=any(x.startswith('已') for x in labels) and not qa
        topic='机构披露'
        stage='答记者问' if qa else '已披露操作' if done else '计划' if labels else '待核实'
        excerpt=events[0].evidence if events else body[:125]
    else:
        done=False
        topic=next((t for t,pattern in TOPICS if re.search(pattern,title)),None)
        if topic in (None,'重要会议') and re.search('中央汇金|平准基金',body):
            topic='稳市与汇金'
        if not topic:
            return
        if re.search('答记者问|新闻发布会|解读',title):
            stage='政策解读'
        elif '操作结果' in title:
            stage='操作结果'
        elif '招标公告' in title:
            stage='招标'
        elif '加力实施' in title:
            stage='推进实施'
        elif re.search('即日起正式启动|正式启动',title):
            stage='启动实施'
        elif re.search('决定|设立|关于.*意见|印发',title):
            stage='政策发布'
        elif re.search('会议|座谈会',title):
            stage='会议部署'
        else:
            stage='动态与报告'
        parts=[p.strip() for p in re.split('[。\n]',body) if p.strip()]
        pattern=dict(TOPICS)[topic]
        excerpt=next((p for p in parts if re.search(pattern,p)),body)
    return dict(day=d,title=title,url=url,source=ISSUER[src],topic=topic,stage=stage,
                labels=labels,confirmed=done,seen=seen,excerpt=excerpt[:160])


def density(rows,day,window):
    lo=str(date.fromisoformat(day)-timedelta(days=window-1))
    return len({r['url'] for r in rows if r['topic']!='机构披露' and lo<=r['day']<=day})


def build(days,data,expected=None):
    with closing(sqlite3.connect((ROOT/'data/history.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
        db.execute('BEGIN')
        cut=watermark(db)
        if expected is not None and cut!=expected:
            raise RuntimeError('政策版本已更新，请重建')
        rows=[r for x in db.execute('SELECT url,day,title,source,body,seen FROM articles JOIN documents USING(url) ORDER BY day DESC,url')
              if (r:=classify(*x))]
        coverage=[]
        if db.execute("select 1 from sqlite_master where name='notice_coverage'").fetchone():
            coverage=[v for v, in db.execute("select problem from notice_coverage where problem!='' order by source")]
    end=max(days[-1],max((r['day'] for r in rows),default=days[-1]))
    for r in rows:
        r['density']=[density(rows,r['day'],h) for h in (7,30)]
    with closing(sqlite3.connect(ROOT/'data/research.sqlite')) as db,db:
        db.execute("""CREATE TABLE IF NOT EXISTS policy_index(cut INTEGER,version TEXT,url TEXT,
            day TEXT,topic TEXT,stage TEXT,confirmed INTEGER,details TEXT,PRIMARY KEY(cut,version,url))""")
        db.executemany('INSERT OR IGNORE INTO policy_index VALUES(?,?,?,?,?,?,?,?)',
                       [(cut,'P2',r['url'],r['day'],r['topic'],r['stage'],r['confirmed'],json.dumps(r)) for r in rows])
    html=(ROOT/'tools/policy_center.html').read_text(encoding='utf-8-sig')
    html=html.replace('@END',end).replace('@COUNT',str(len(rows))).replace('@DIRECT',str(sum(r['confirmed'] for r in rows)))
    html=html.replace('@ERROR',escape('、'.join(coverage) or '请核对目录完整性'))
    cards=[]
    from tools.timeline import event_id
    for r in rows:
        badge=' / '.join(r['labels'])
        day=r['day']
        tags=r['source']+' · '+r['topic']+' · '+r['stage']
        line='该日无对应交易记录'
        if day in days:
            i=days.index(day)
            if i:
                line='　'.join(f'{n} {100*(v["p"][i]/v["p"][i-1]-1):+.2f}%' for n,v in data.items())
        cards.append(f"""<article data-direct="{int(r['confirmed'])}" data-topic="{r['topic']}">
        <small>{day} · {tags}</small><h2>{escape(r['title'])}</h2>
        <b>{escape(badge)}</b><p>{escape(r['excerpt'])}</p>
        <a href="guanchao-timeline.html#{event_id(r['url'])}">查看资金与指数时间轴 →</a>
        <details><summary>查看同日市场与数据来源</summary>{line}
        <small>截至发布日近 7 / 30 个自然日入选政策材料 {r['density'][0]} / {r['density'][1]} 篇<br>
        本地正文采集 {escape(r['seen'][:19])}</small>
        <a href="{escape(r['url'])}">核对官方原文 ↗</a></details></article>""")
    tmp=ROOT/'guanchao-policy.tmp'
    tmp.write_text(html.replace('@CARDS',''.join(cards)),encoding='utf8')
    tmp.replace(ROOT/'guanchao-policy.html')
    return rows

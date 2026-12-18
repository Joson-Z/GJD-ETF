"""Build portable linked history view."""
import json
import re
import sqlite3
import tomllib
from pathlib import Path
from bisect import bisect_right
from tools.study import research
from tools.research_archive import config, render
from tools.index_case import SYMBOLS

ROOT = Path(__file__).resolve().parents[1]


def returns(days, prices, published):
    base = bisect_right(days, published) - 1
    return [round(100*(prices[base+h]/prices[base]-1), 2)
            if base >= 0 and base+h < len(days) else None for h in (1,5,20,60)]


def build(observe=False):
    db = sqlite3.connect((ROOT/'data/history.sqlite').as_uri()+'?mode=ro', uri=True)
    db.execute('BEGIN')
    from tools.journal import watermark
    cut = watermark(db)
    groups = tomllib.loads((ROOT/'monitor.toml').read_text(encoding='utf8'))['groups']
    days = [r[0] for r in db.execute("select day from daily where symbol='sh000300' order by day")]
    data = {}
    for name,symbol in SYMBOLS.items():
        quotes = dict(db.execute('select day,close from daily where symbol=?',(symbol,)))
        prices = [quotes[d] for d in days]
        funds = {c:dict(db.execute('select day,shares from units where code=?',(c,))) for c in groups[name]}
        units = [round(sum(f[d] for f in funds.values())/1e8,5)
                 if all(d in f for f in funds.values()) else None for d in days]
        data[name] = dict(p=prices,u=units,c=list(funds))
    events = []
    for d,title,url in db.execute('select day,title,url from articles where source!=?', ('huijin',)):
        if re.search('中央汇金|资本市场高质量发展|支持资本市场|股票回购增持再贷款|证券、基金、保险公司互换便利|下调金融机构存款准备金率|国务院常务会议.*高质量发展综合督查',title):
            events.append([d,title,url,'政策与工具'])
    for r in json.loads((ROOT/'etf_monitor/holder_reports.json').read_text(encoding='utf8')):
        events.append([r['published'],r['code']+' 持有人报告 · 截至 '+r['period'],r['source'],'沪深300 持仓披露'])
    events = [e for e in sorted(events,reverse=True) if days[0]<=e[0]<=days[-1] and e[2].startswith('https://')]
    for row in data.values():
        row['ret']=[returns(days,row['p'],e[0]) for e in events]
    db.close()
    rules = config()
    from datetime import datetime,timezone,timedelta
    now=datetime.now(timezone(timedelta(hours=8)))
    if observe and now.hour>=16 and days[-1]==str(now.date()):
        from tools.protocol import check_pool
        check_pool(data,days[-1])
    research(days,data,events,rules)
    page = (ROOT/'tools/trends.html').read_text(encoding='utf-8-sig')
    payload = json.dumps(dict(days=days,data=data,events=events,rules=rules),allow_nan=False).replace('<',r'\u003c')
    from tools.features import build as build_features
    values=build_features(days,data,cut)
    from tools.policy_center import build as build_policy
    policies=build_policy(days,data,cut)
    from tools.timeline import build as timeline
    timeline(days,data,values,policies)
    from tools.wording import build as wording
    wording(days,data,values,policies,cut)
    render(days,data,rules,payload,observe,cut)
    from tools.split_trial import build as split_trial
    split_trial(days,data,rules,payload)
    tmp = ROOT/'guanchao-trends.tmp'
    tmp.write_text(page.replace('@DATA',payload),encoding='utf8')
    tmp.replace(ROOT/'guanchao-trends.html')
    study = (ROOT/'tools/study.html').read_text(encoding='utf-8-sig')
    tmp.write_text(study.replace('@DATA',payload),encoding='utf8')
    tmp.replace(ROOT/'guanchao-study.html')
    from tools.dashboard import dashboard
    dashboard(days,data,values,policies)
    print(len(days),len(events),[(k,v['u'].count(None)) for k,v in data.items()])


if __name__=='__main__':
    build()

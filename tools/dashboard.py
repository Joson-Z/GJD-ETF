"""Single-file offline dashboard; no CDN, no connection to the production DB."""
import json
import sqlite3
import tomllib
from contextlib import closing
from pathlib import Path
from tools.timeline import event_id
from tools.core_analysis import build as core_analysis
from tools.observations import divergence, season_table
from tools.outlook_research import BROAD, FOCUS, snapshot
from tools.paths import DIST, ROOT, write_dist
PAGES = {
    'policy':'政策目录', 'wording':'例会措辞', 'timeline':'政策与资金', 'history':'历史资料库',
    'features':'特征管理', 'trends':'五年走势', 'daily':'盘中复盘', 'case':'历史专题',
    'research':'研究档案', 'study':'规则研究', 'splits':'折算检验', 'r003':'集中申购实验',
    'matched':'配对与敏感性', 'close':'收盘时点', 'review':'补采复盘'
}


def watch_series(days, research=None):
    groups=tomllib.loads((ROOT/'monitor.toml').read_text('utf8'))['groups']
    result={}
    with closing(sqlite3.connect((ROOT/'data/history.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
        for group,codes in groups.items():
            for code in codes:
                symbol=('sh' if code.startswith('5') else 'sz')+code
                rows={d:[price,volume,units] for d,price,volume,units in db.execute(
                    """SELECT d.day,d.close,d.volume,u.shares FROM daily d
                    LEFT JOIN units u ON u.day=d.day AND u.code=?
                    WHERE d.symbol=? AND d.day BETWEEN ? AND ?""",(code,symbol,days[0],days[-1]))}
                aligned=[rows.get(d) for d in days]
                if research is not None and code in (*BROAD, FOCUS, '515980'):
                    research[code]=aligned
                result[code]=dict(group=group,rows=aligned[-60:],signals=divergence(aligned),
                                  start=min(rows,default=None))
    return result


def dashboard(days, data, values, policies):
    pages={}
    for key in PAGES:
        name='guanchao.html' if key=='case' else f'guanchao-{key}.html'
        path=DIST/name
        if path.exists():
            pages[key]=path.read_text('utf-8-sig')
    daily=None
    intraday={}
    if 'daily' in pages:
        batch=json.JSONDecoder().raw_decode(pages['daily'].split('const data=',1)[1])[0]
        daily=batch['days'][0]
        for name,series in batch['series'].items():
            prices=series[daily]['p']
            intraday[name]=[prices[-1],max(prices)-prices[-1]]
    series={}
    for name in reversed(list(data)):
        v=values[name]
        series[name]={k:v[k][-60:] for k in ('price_1','flow_1','flow_5','flow_run','flow_down','rate_gap')}
        series[name].update(price=data[name]['p'][-60:],codes=data[name]['c'])
    news=[dict(day=r['day'],title=r['title'],source=r['source'],stage=r['stage'],
               topic=r['topic'],confirmed=r['confirmed'],id=event_id(r['url']))
          for r in policies]
    research={}
    watch=watch_series(days,research)
    obj=dict(days=days[-60:],series=series,news=news,daily=daily,count=len(days),
             analysis=core_analysis(days,data['沪深300']['p'],news,research),
             watch=watch,intraday=intraday,seasons=season_table(days[-1]),
             outlook=snapshot(days,research,news),
             fields=len(next(iter(values.values()))),pages=pages,titles=PAGES,
             csv=(ROOT/'data/features.csv').read_text(encoding='utf8'))
    payload=json.dumps(obj,ensure_ascii=False,allow_nan=False,separators=(',',':')).replace('<',r'\u003c').replace('\u2028',r'\u2028').replace('\u2029',r'\u2029')
    html=(ROOT/'tools/app.html').read_text('utf-8-sig').replace('@BUNDLE',payload)
    write_dist('guanchao-app.html',html)

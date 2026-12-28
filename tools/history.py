"""Free public archives. Run python -m tools.history daily|sh|sz|policy."""
from tools.journal import install
import json, sqlite3, sys, time, tomllib
from datetime import date, timedelta
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import local
from math import isfinite
import requests
from etf_monitor.market import Sina
from etf_monitor import policy
from tools.index_case import SYMBOLS

ROOT = Path(__file__).resolve().parents[1]
INCREMENTAL = False
START, END = '2021-12-13', '2026-12-13'
codes = {r['code'] for r in json.loads((ROOT/'etf_monitor/unit_samples.json').read_text('utf8'))}
codes.update(c for g in tomllib.loads((ROOT/'monitor.toml').read_text('utf8'))['groups'].values() for c in g)
tls = local()


def request(url, **kwargs):
    if not hasattr(tls,'s'):
        tls.s = requests.Session()
    r = tls.s.get(url, timeout=18, **kwargs)
    r.raise_for_status()
    return r


def daily(symbol):
    rows = request(Sina.url, params=dict(symbol=symbol,scale=240,ma='no',datalen=90 if INCREMENTAL else 1500)).json()['result']['data']
    return [(symbol,r['day'],*[float(r[k]) for k in ('open','high','low','close','volume')])
            for r in rows if START <= r['day'] <= END and float(r['close'])>0]


def sh(day):
    params = {'isPagination':'true','pageHelp.pageSize':10000,'pageHelp.pageNo':1,
              'pageHelp.beginPage':1,'pageHelp.cacheSize':1,'pageHelp.endPage':1,
              'sqlId':'COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L','STAT_DATE':day}
    rows = request('https://query.sse.com.cn/commonQuery.do',params=params,
                   headers={'Referer':'https://www.sse.com.cn/','User-Agent':'Mozilla/5.0'}).json()['result']
    return [(r['SEC_CODE'],day,round(float(r['TOT_VOL'])*10000)) for r in rows
            if r['SEC_CODE'] in codes and r['STAT_DATE']==day and r['TOT_VOL'] is not None]


def sz(period):
    import akshare as ak
    lo,hi = period
    frame = ak.fund_scale_daily_szse(lo.replace('-',''),hi.replace('-',''),'ETF')
    return [(str(c),str(d),round(v)) for d,c,v in frame[['日期','基金代码','基金份额']].dropna().itertuples(index=False,name=None)
            if str(c) in codes and lo<=str(d)<=hi and isfinite(v)]


def safe(job):
    func,arg = job
    time.sleep(.22)
    try:
        rows = func(arg)
        if rows:
            return rows
        print('empty',arg,flush=True)
    except Exception as e:
        print(arg,str(e)[:130],flush=True)
    return []


def main(mode):
    db = sqlite3.connect(ROOT/'data/history.sqlite',timeout=45)
    db.executescript('''
    CREATE TABLE IF NOT EXISTS daily(symbol,day,open,high,low,close,volume,PRIMARY KEY(symbol,day));
    CREATE TABLE IF NOT EXISTS units(code,day,shares INTEGER CHECK(shares>=0),PRIMARY KEY(code,day));
    CREATE TABLE IF NOT EXISTS articles(url PRIMARY KEY,day,title,source);
    ''')
    install(db)
    if mode=='daily':
        jobs = list(SYMBOLS.values())+sorted(('sh' if c.startswith('5') else 'sz')+c for c in codes)
        sql = 'INSERT OR REPLACE INTO daily VALUES(?,?,?,?,?,?,?)'
    elif mode=='sh':
        jobs = [d for d, in db.execute("""select day from daily where symbol='sh000300'
            except select day from units where code='510300' order by day desc""")]
        if INCREMENTAL:
            jobs = sorted(set(jobs) | {d for d, in db.execute("select day from daily where symbol='sh000300' and day>=?",(START,))})
        jobs = jobs[::2]+jobs[1::2][::-1]
        sql = 'INSERT OR REPLACE INTO units VALUES(?,?,?)'
    elif mode=='sz':
        jobs = []
        lo = date.fromisoformat(START)
        while str(lo)<=END:
            hi = min(lo+timedelta(days=59),date.fromisoformat(END))
            jobs.append((str(lo),str(hi)))
            lo = hi+timedelta(days=1)
        sql = 'INSERT OR REPLACE INTO units VALUES(?,?,?)'
    elif mode=='check':
        return crosscheck(db)
    elif mode=='policy':
        return policies(db)
    else:
        raise ValueError(mode)
    print(mode,len(jobs),flush=True)
    with ThreadPoolExecutor(3 if mode=='sh' else 2) as pool:
        for i,rows in enumerate(pool.map(safe,[(globals()[mode],j) for j in jobs])):
            with db:
                db.executemany(sql,rows)
            if i%50==0:
                print(i,db.total_changes,flush=True)
    print('done',mode,db.total_changes)


def policies(db):
    import re
    from bs4 import BeautifulSoup
    from urllib.parse import urljoin
    db.execute("CREATE TABLE IF NOT EXISTS documents(url PRIMARY KEY,body,seen)")
    install(db)
    def store(rows,source):
        with db:
            db.executemany("INSERT OR REPLACE INTO articles VALUES(?,?,?,?)",
                           [(u,d[:10],t,source) for u,t,d in rows if d and START<=d[:10]<=END])
    for u in (policy.GOV_POLICY,policy.GOV_NEWS):
        try:
            store(policy.read_listing(u,date.fromisoformat(START),500)[0],'gov')
        except Exception as exc:
            print(str(exc)[:120])
    def page(i):
        u=policy.PBC_NEWS.replace('index.html',f'11040-{i}.html') if i>1 else policy.PBC_NEWS
        soup=BeautifulSoup(request(u).content,'html.parser')
        return [(urljoin(u,a['href']),a.get_text(strip=True),policy.parse_date(a.parent.parent.get_text(' ',strip=True)))
                for a in soup.select('.newslist_style a[href]')]
    with ThreadPoolExecutor(2) as pool:
        for start in range(1,201,10):
            batch=list(pool.map(safe,[(page,i) for i in range(start,start+10)]))
            rows=[r for group in batch for r in group]
            store(rows,'pbc')
            if any(d and d[:10]<START for _,_,d in rows) or not rows:
                break
    pattern=re.compile('资本市场|证券市场|股票市场|中长期资金|股市|中央汇金|稳市|平准基金|互换便利|增持再贷款|降准|存款准备金率|货币政策委员会|货币政策执行报告|国务院常务会议|金融稳定|中长期资金入市|金融市场运行情况|中央经济工作会议|中央政治局会议|金融支持经济|金融支持高质量发展|推动资本市场|基金公司|证券公司|股票回购')
    urls=[(u,t,d) for u,t,d in db.execute('SELECT url,title,day FROM articles WHERE url NOT IN (SELECT url FROM documents)') if pattern.search(t)]
    def body(row):
        u,t,d=row
        article=policy.official_article(u,t,d)
        return [(u,'\n'.join(article['body']),article['seen'])]
    with ThreadPoolExecutor(2) as pool:
        for rows in pool.map(safe,[(body,item) for item in urls]):
            with db:
                db.executemany('INSERT OR REPLACE INTO documents VALUES(?,?,?)',rows)
    if INCREMENTAL:
        from tools.policy_notices import collect
        collect(db,date.fromisoformat(START),date.fromisoformat(END))
    print('policy',db.total_changes)


def crosscheck(db):
    db.execute("CREATE TABLE IF NOT EXISTS verification(symbol,year,matched,extra,PRIMARY KEY(symbol,year))")
    gaps = db.execute("""SELECT DISTINCT CASE substr(code,1,1) WHEN '5' THEN 'sh' ELSE 'sz' END || code,
        substr(units.day,1,4) FROM units LEFT JOIN daily ON substr(symbol,3)=code AND units.day=daily.day
        WHERE close IS NULL""").fetchall()
    for symbol,year in gaps:
        time.sleep(.3)
        try:
            data=request('https://web.ifzq.gtimg.cn/appstock/app/fqkline/get',
                params={'param':f'{symbol},day,{year}-01-01,{year}-12-31,640,'}).json()['data'][symbol]['day']
            prior=dict(db.execute("SELECT day,close FROM daily WHERE symbol=?",(symbol,)))
            matched=[r for r in data if r[0] in prior and abs(float(r[2])-prior[r[0]])<.0001]
            extra=[r for r in data if START<=r[0]<=END and r[0] not in prior]
            with db:
                db.execute("INSERT OR REPLACE INTO verification VALUES(?,?,?,?)",(symbol,year,len(matched),json.dumps(extra)))
            print(symbol,year,len(matched),len(extra))
        except Exception as e:
            print(symbol,year,str(e)[:100])


class UnitsPending(RuntimeError):
    """Target session still lacks ETF shares. Never publish this candidate."""


def positive_units(db, day):
    return {r[0] for r in db.execute(
        "select code from units where day=? and typeof(shares)='integer' and shares>0", (day,))}


def check_latest(db, end):
    """Avoid reporting success when all daily requests returned stale data."""
    from etf_monitor.calendar import archive_session
    latest = str(archive_session(date.fromisoformat(end)))
    quotes = {r[0] for r in db.execute("select symbol from daily where day=?", (latest,))}
    shares = positive_units(db, latest)
    missing = set(SYMBOLS.values()) - quotes
    funds = tomllib.loads((ROOT/'monitor.toml').read_text('utf8'))['groups']
    required = {code for name in SYMBOLS for code in funds[name]}
    missing_units = required - shares
    if missing:
        raise RuntimeError(f"{latest} 指数缺失 {sorted(missing)}，宽基份额缺失 {sorted(missing_units)}")
    if missing_units:
        raise UnitsPending(f"{latest} 指数缺失 []，宽基份额缺失 {sorted(missing_units)}")
    return latest


def repair_session(db, day):
    """Retry only missing rows of a known session after a partial batch response."""
    symbols = set(SYMBOLS.values()) | {('sh' if c.startswith('5') else 'sz')+c for c in codes}
    missing = symbols - {s for s, in db.execute('select symbol from daily where day=? and close>0',(day,))}
    for symbol in sorted(missing):
        rows = [row for row in safe((daily,symbol)) if row[:2] == (symbol,day)]
        with db:
            db.executemany('INSERT OR REPLACE INTO daily VALUES(?,?,?,?,?,?,?)',rows)
    absent = codes - positive_units(db, day)
    if missing or absent:
        print('单日补采',day,'行情',sorted(missing),'份额',sorted(absent),flush=True)
    for market, job in [('5',(sh,day)), ('1',(sz,(day,day)))]:
        wanted = {c for c in absent if c.startswith(market)}
        if wanted:
            rows = [row for row in safe(job) if row[0] in wanted and row[1] == day
                    and type(row[2]) is int and row[2] > 0]
            with db:
                db.executemany("""INSERT INTO units VALUES(?,?,?)
                    ON CONFLICT(code,day) DO UPDATE SET shares=excluded.shares
                    WHERE typeof(units.shares)!='integer' OR units.shares<=0""",rows)


def update(previous=False, end_day=None):
    global START, END, INCREMENTAL
    from etf_monitor.core import local_now
    from tools.trends import build
    now = local_now()
    cutoff = now.date() if now.hour>=16 and not previous else now.date()-timedelta(days=1)
    if end_day and date.fromisoformat(end_day) > cutoff:
        raise ValueError('采集目标超过可用日期')
    END = end_day or str(cutoff)
    db=sqlite3.connect(ROOT/'data/history.sqlite')
    latest=db.execute("select max(day) from daily where symbol='sh000300'").fetchone()[0]
    if latest > END:
        raise RuntimeError("已有较新行情，请使用 update，避免混用日期")
    START=str(date.fromisoformat(latest)-timedelta(days=7))
    INCREMENTAL=(date.fromisoformat(END)-date.fromisoformat(START)).days<85
    for mode in ('daily','sh','sz','policy'):
        main(mode)
    if end_day:
        repair_session(db,end_day)
    missing=db.execute("""select count(*) from daily d where day>=? and symbol not like 'sh0%'
        and not exists(select 1 from units u where u.day=d.day and u.code=substr(d.symbol,3)
        and typeof(u.shares)='integer' and u.shares>0)""",(START,)).fetchone()[0]
    print('through',db.execute("select max(day) from daily where symbol='sh000300'").fetchone()[0], 'missing shares',missing)
    from tools.unit_nav import refresh
    refresh()
    try:
        day=check_latest(db, END)
    except Exception:
        db.close()
        raise
    expected={('sh' if c.startswith('5') else 'sz')+c for c in codes}
    absent=expected-{r[0] for r in db.execute("select symbol from daily where day=? and close>0",(day,))}
    from tools.unit_nav import SAMPLES
    missing_nav = {s['code'] for s in SAMPLES} - {r[0] for r in db.execute(
        'SELECT code FROM unit_nav WHERE day=? AND nav>0',(day,))}
    print('coverage',day,'daily',len(expected)+len(SYMBOLS)-len(absent),
          'units',db.execute('select count(*) from units where day=?',(day,)).fetchone()[0],
          'nav',len(SAMPLES)-len(missing_nav),flush=True)
    missing_today = codes - positive_units(db, day)
    db.close()
    if missing_today and not absent:
        raise UnitsPending(f"{day} ETF份额待补 {sorted(missing_today)}")
    if absent or missing or missing_nav:
        raise RuntimeError(f"{day} 日线缺失 {sorted(absent)}，份额缺失 {missing} 条，净值未到 {sorted(missing_nav)}，保留原页面")
    import tools.history_report
    build(observe=not previous)


if __name__=='__main__':
    if sys.argv[1] in ('update','previous'):
        update(previous=sys.argv[1]=='previous')
    else:
        main(sys.argv[1])

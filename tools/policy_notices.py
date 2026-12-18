"""Official ETF notices. Store separately from monetary policy classifications."""
from datetime import date
from etf_monitor import notices
from tools.journal import ROOT, install
from contextlib import closing
import sqlite3
import sys


def collect(db,start,end):
    install(db)
    db.execute("""CREATE TABLE IF NOT EXISTS notice_coverage(
        source TEXT, checked TEXT, problem TEXT, PRIMARY KEY(source))""")
    known={u for u, in db.execute("SELECT url FROM articles WHERE source='huijin'")}
    for year in range(start.year,end.year+1):
        lo=max(start,date(year,1,1))
        hi=min(end,date(year,12,31))
        src=next(s for s in notices.sources(hi,lo) if s.issuer=='中央汇金')
        items,errors=notices.scan_source(src,lo,hi,known,4)
        for item in items:
            try:
                a=notices.read_article(src,item.url,item.title,item.published,item.observed)
                if not a.published:
                    errors.append('缺发布日期')
                    continue
                if not str(lo)<=a.published[:10]<=str(hi) or not notices.ETF.search(a.body):
                    continue
                with db:
                    db.execute('INSERT OR IGNORE INTO articles VALUES(?,?,?,?)',
                               (a.url,a.published[:10],a.title,'huijin'))
                    db.execute('INSERT OR IGNORE INTO documents VALUES(?,?,?)',
                               (a.url,a.body,a.first_seen.isoformat()))
                print(a.published,a.url,[(e.subject,e.status) for e in notices.extract_events(a)])
            except Exception as exc:
                errors.append(type(exc).__name__)
        with db:
            db.execute("INSERT OR REPLACE INTO notice_coverage VALUES(?,?,?)",
                       (src.name,notices.local_now().isoformat(),'、'.join(errors)))
        print(year,errors)


if __name__=='__main__':
    with closing(sqlite3.connect(ROOT/'data/history.sqlite')) as db:
        collect(db,date(2021,12,13),notices.local_now().date())

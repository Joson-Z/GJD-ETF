"""Collect unit NAV for the 10 comparison ETFs without executing remote scripts."""
import json
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from math import isfinite
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SAMPLES = json.loads((ROOT/'etf_monitor/unit_samples.json').read_text('utf8'))
CN = timezone(timedelta(hours=8))


def parse(text,code):
    if not re.search(r"""\bfS_code\s*=\s*["']"""+code+r"""["']""",text):
        raise ValueError("code mismatch")
    trend=json.JSONDecoder().raw_decode(re.split(r'\bData_netWorthTrend\s*=\s*',text,maxsplit=1)[1])[0]
    found={}
    for item in trend:
        d=str(datetime.fromtimestamp(item['x']/1000,CN).date())
        v=float(item['y'])
        if not isfinite(v) or v<=0 or d in found:
            raise ValueError(d)
        found[d]=(v,item.get('unitMoney') or '')
    return found


def refresh():
    import requests
    db=sqlite3.connect(ROOT/'data/history.sqlite',timeout=30)
    db.execute("""CREATE TABLE IF NOT EXISTS unit_nav(code TEXT,day TEXT,nav REAL,note TEXT,
        first_seen TEXT,source TEXT,PRIMARY KEY(code,day))""")
    from tools.journal import install
    install(db)
    lo,hi=db.execute("select min(day),max(day) from daily where symbol='sh000300'").fetchone()
    for sample in SAMPLES:
        code=sample['code']
        url=f'https://fund.eastmoney.com/pingzhongdata/{code}.js'
        try:
            response=requests.get(url,timeout=15)
            response.raise_for_status()
            found=parse(response.content.decode('utf8'),code)
            stamp=datetime.now(CN).isoformat()
            rows=[(code,d,v,note,stamp,url) for d,(v,note) in found.items() if lo<=d<=hi]
            with db:
                db.executemany("""INSERT INTO unit_nav VALUES(?,?,?,?,?,?) ON CONFLICT(code,day) DO UPDATE SET nav=excluded.nav,note=excluded.note,source=excluded.source WHERE nav IS NOT excluded.nav OR note IS NOT excluded.note OR source IS NOT excluded.source""",rows)
            print(code,len(rows),max(found),flush=True)
        except (requests.RequestException,ValueError,KeyError,IndexError,TypeError) as exc:
            print(code,str(exc)[:100],flush=True)
        time.sleep(.3)
    db.close()


if __name__=='__main__':
    refresh()

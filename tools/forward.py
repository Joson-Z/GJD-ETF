"""Forward-only shadow observations; historical rebuilds never register signals."""
from contextlib import closing
from datetime import date, timedelta
from html import escape
import sqlite3
from etf_monitor.calendar import official_days


def sessions(day):
    closed = official_days()
    dates = []
    d = date.fromisoformat(day)
    while len(dates) < 6:
        d += timedelta(days=1)
        if d.year not in closed:
            break
        if d.weekday() < 5 and d not in closed[d.year]:
            dates.append(str(d))
    return dates


def track(path, days, data, rules, digest, now=None, cut=None):
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS observations(
            day TEXT, name TEXT, rule TEXT, version INTEGER, seen TEXT, snapshot TEXT,
            hit INTEGER, entry_day TEXT, entry REAL, end_day TEXT, final REAL, settled TEXT,
            PRIMARY KEY(day,name,rule))""")
        db.execute("""CREATE TABLE IF NOT EXISTS observation_inputs(
            day TEXT PRIMARY KEY,cut INTEGER,stamp TEXT,snapshot TEXT)""")
        from tools.journal import protect
        protect(db,'observation_inputs','day')
        if now and now.hour >= 16 and str(now.date()) == days[-1]:
            stamp = now.isoformat(timespec='seconds')
            if len(days)<122 or any(None in row['u'][-122:] for row in data.values()):
                raise ValueError('份额窗口不完整，暂停登记')
            if cut is not None:
                db.execute("INSERT OR IGNORE INTO observation_inputs VALUES(?,?,?,?)",
                           (days[-1],cut,stamp,digest))
            for name,row in data.items():
                for rule,key in [('R001','abnormal'),('R002','sync')]:
                    hit = any(r[0]==days[-1] for r in row['study'][key])
                    db.execute("""INSERT OR IGNORE INTO observations
                        (day,name,rule,version,seen,snapshot,hit) VALUES(?,?,?,?,?,?,?)""",
                        (days[-1],name,rule,rules[rule]['version'],stamp,digest,hit))
            index = {d:i for i,d in enumerate(days)}
            for rid,d,name,entry in db.execute(
                    'SELECT rowid,day,name,entry FROM observations WHERE final IS NULL').fetchall():
                dates = sessions(d)
                if not dates or dates[0] not in index:
                    continue
                prices = data[name]['p']
                if entry is None:
                    db.execute('UPDATE observations SET entry_day=?,entry=? WHERE rowid=?',
                               (dates[0],prices[index[dates[0]]],rid))
                if len(dates)==6 and dates[-1] in index:
                    db.execute('UPDATE observations SET end_day=?,final=?,settled=? WHERE rowid=?',
                               (dates[-1],prices[index[dates[-1]]],stamp,rid))
        n,last = db.execute('SELECT count(distinct day),max(day) FROM observations').fetchone()
        rows = db.execute("""SELECT day,name,rule,version,entry_day,entry,end_day,final
            FROM observations WHERE hit=1 ORDER BY day DESC,name,rule""").fetchall()
    done = sum(r[-1] is not None for r in rows)
    html = f'<article><b>前瞻观察 · 试运行</b>已登记 {n} 天 · 信号 {len(rows)} 条 · 已到期 {done} 条'
    html += f'<small>最近登记 {last or "暂无"}。按指数和规则分别计数，三组同步触发会记三条。未触发也留档。</small>'
    html += '<p>只登记当日收盘后首次完整观察。次交易日收盘起算，再过 5 个交易日核对。与下方历史回测起点不同，不能直接比较。</p>'
    for d,name,rule,v,start,entry,end,final in rows[:20]:
        status = '待取得次日收盘' if entry is None else f'{start} 起算 · 待验证'
        if final is not None:
            status = f'{start} → {end}　{100*(final/entry-1):+.2f}%'
        html += f'<section>{d} · {escape(name)} · {rule} v{v}<small>{status}</small></section>'
    return html + '</article>'

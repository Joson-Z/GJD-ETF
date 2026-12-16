"""Exchange-reported units for the three ETFs with verified Huijin holdings."""
import json
import logging
from datetime import date
from math import isfinite

from .calendar import TradingCalendar
from .core import local_now

CODES = ("510300", "510310", "159919")
NAMES = ("华泰柏瑞", "易方达", "嘉实")
PREFIX = "etf-units:"


def load(db):
    return {tuple(row[0][len(PREFIX):].split(":")): json.loads(row[1])
            for row in db.execute("SELECT key,value FROM metadata WHERE key LIKE 'etf-units:%'")}


def collect(db, settings, now):
    import akshare as ak
    calendar = TradingCalendar(db, settings)
    prior = calendar.previous(now.date(), 1)[0]
    ends = [prior]
    if now.hour >= 15 and calendar.is_open(now.date()):
        ends.append(now.date())
    needed = set(ends)
    for end in ends:
        history = calendar.previous(end, 20)
        needed.update(history[i] for i in (0, 4, 19))
    cached = load(db)
    errors = []
    for day in sorted(needed, reverse=True):
        stamp = day.strftime("%Y%m%d")
        for exchange, codes in (("沪", CODES[:2]), ("深", CODES[2:])):
            if all((day.isoformat(), code) in cached for code in codes):
                continue
            try:
                if exchange == "沪":
                    frame = ak.fund_etf_scale_sse(stamp).rename(columns={"统计日期": "日期"})
                else:
                    frame = ak.fund_scale_daily_szse(stamp, stamp, symbol="ETF")
                for dt, code, units in frame[["日期", "基金代码", "基金份额"]].dropna().itertuples(index=False, name=None):
                    if str(dt)[:10] != day.isoformat() or str(code) not in codes:
                        continue
                    value = float(units)
                    if not isfinite(value) or value <= 0:
                        continue
                    key = PREFIX + day.isoformat() + ":" + str(code)
                    with db:
                        db.execute("INSERT OR IGNORE INTO metadata VALUES (?,?)",
                                   (key, json.dumps([int(round(value)), local_now().isoformat()])))
            except Exception as exc:
                errors.append(f"{exchange} {day} {type(exc).__name__}")
    if errors:
        logging.getLogger(__name__).warning("ETF份额采集受限 %s", "、".join(errors))
    return errors


def lines(db, calendar, cutoff):
    records = {(day, code): value for (day, code), (value, seen) in load(db).items()
               if seen <= cutoff.isoformat() and day <= cutoff.date().isoformat()}
    if not records:
        return ["历史重仓ETF份额观察", "截至本期尚无已采集份额。"]
    end = max(day for day, _ in records)
    previous = calendar.previous(date.fromisoformat(end), 20)
    output = ["历史重仓ETF份额观察", f"截至 {end}｜1日 / 5日 / 20日变化（亿份）｜申赎方未知"]
    for code, name in zip(CODES, NAMES):
        changes = []
        latest = records.get((end, code))
        for horizon in (1, 5, 20):
            start = records.get((previous[horizon-1].isoformat(), code))
            changes.append(f"{(latest-start)/1e8:+.3f}" if latest and start else "缺数")
        output.append(f"• {name} {code}｜" + " / ".join(changes))
    return output

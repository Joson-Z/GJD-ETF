"""Download public bars and build a self-contained rolling dashboard."""
from datetime import date, timedelta
import json
import math
from statistics import median
import tomllib

from etf_monitor.calendar import archive_session
from etf_monitor.market import Sina, requests
from tools.index_case import SYMBOLS, TIMES
from tools.guanchao import ROOT

CLOCK = [t[11:] for t in TIMES[1:]]


def fetch(symbol):
    response = requests.get(Sina.url, params=dict(symbol=symbol, scale=5, ma="no", datalen=1023), timeout=15)
    response.raise_for_status()
    return response.json()["result"]["data"]


def sessions(rows, key, end_day=None):
    out = {}
    for row in rows:
        day, time = row["day"].split()
        if (end_day and day > end_day) or time not in CLOCK:
            continue
        points = out.setdefault(day, {})
        value = float(row[key])
        if time in points or not math.isfinite(value) or value < 0 or (key == "close" and not value):
            raise ValueError(row["day"])
        points[time] = value
    return {day: [points[t] for t in CLOCK] for day, points in out.items() if len(points) == 48}


def analyze(series, amounts, cfg):
    result = {}
    for day in sorted(series):
        d = date.fromisoformat(day)
        if archive_session(d) != d:
            continue
        history = []
        for _ in range(cfg["history_days"]):
            d = archive_session(d - timedelta(days=1))
            history.append(str(d))
        if history[0] not in series or day not in amounts:
            continue
        past = [amounts[h] for h in history if h in amounts]
        if len(past) < cfg["min_samples"]:
            continue
        base = series[history[0]][-1]
        prices = [round((p / base - 1)*100, 4) for p in series[day]]
        events = []
        for i, value in enumerate(amounts[day]):
            samples = [p[i] for p in past if p[i] > 0]
            if len(samples) < cfg["min_samples"]:
                break
            ratio = value / median(samples)
            if ratio >= cfg["threshold"]:
                events.append([i, round(ratio, 3), round(value / 1e8, 3), len(samples)])
        else:
            result[day] = dict(p=prices, e=events, n=len(past))
    return result


def refresh(end_day=None):
    cfg = tomllib.loads((ROOT / 'monitor.toml').read_text(encoding='utf8'))
    data = {}
    for name, symbol in SYMBOLS.items():
        index = sessions(fetch(symbol), 'close', end_day)
        codes = cfg['groups'][name]
        funds = [sessions(fetch(('sz' if c.startswith('1') else 'sh') + c), 'amount', end_day) for c in codes]
        amounts = {d: list(map(sum, zip(*(f[d] for f in funds)))) for d in set.intersection(*map(set, funds))}
        data[name] = analyze(index, amounts, cfg['market'])
        print(symbol, len(data[name]), max(data[name], default=None))
    days = sorted(set.intersection(*map(set, data.values())), reverse=True)
    if not days:
        raise ValueError("No complete sessions")
    if end_day and days[0] != end_day:
        raise ValueError(f"盘中复盘最新 {days[0]}，目标 {end_day}，保留原页面")
    payload = dict(days=days, series=data, times=[t[:5] for t in CLOCK], threshold=cfg['market']['threshold'])
    from tools.paths import write_dist
    template = ROOT / 'tools/guanchao_daily.html'
    write_dist('guanchao-daily.html', template.read_text(encoding='utf-8-sig').replace('@DATA', json.dumps(payload, allow_nan=False)))


if __name__ == '__main__':
    refresh()

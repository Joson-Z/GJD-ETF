"""Refresh the November 27 index panel. Run python -m tools.index_case."""
from datetime import datetime, timedelta
import json
import math
from pathlib import Path

FILE = Path(__file__).with_name("index_case.json")
SYMBOLS = {"中证1000": "sh000852", "中证500": "sh000905", "沪深300": "sh000300"}
TIMES = ["2026-11-26 15:00:00"] + [
    (datetime(2026, 11, 27, hour, minute) + timedelta(minutes=5*i)).isoformat(" ")
    for hour, minute in [(9, 30), (13, 0)] for i in range(1, 25)]


def extract(rows):
    points = {}
    for row in rows:
        t = row["day"]
        if t in TIMES:
            value = float(row["close"])
            if not math.isfinite(value) or value <= 0 or t in points:
                raise ValueError(t)
            points[t] = value
    if len(points) != len(TIMES):
        raise ValueError("Incomplete index session")
    return [points[t] for t in TIMES]


if __name__ == "__main__":
    import requests
    from etf_monitor.market import Sina
    data = {}
    for symbol in SYMBOLS.values():
        response = requests.get(Sina.url, params=dict(symbol=symbol, scale=5, ma="no", datalen=1023), timeout=12)
        response.raise_for_status()
        data[symbol] = extract(response.json()["result"]["data"])
        print(symbol, len(data[symbol]), data[symbol][0], data[symbol][-1])
    FILE.write_text(json.dumps(data, indent=2), encoding="utf8")

def chart(events):
    data = json.loads(FILE.read_text(encoding="utf8"))
    limit = math.ceil(max(abs(v / series[0] - 1) * 100 for series in data.values() for v in series))
    tabs, plots = [], []

    def x(i):
        return 36 + (i - 1) * 6 + (32 if i > 24 else 0)

    for number, (name, symbol) in enumerate(SYMBOLS.items()):
        series = data[symbol]
        pct = [(v / series[0] - 1) * 100 for v in series]
        def y(i):
            return 150 - 115 * pct[i] / limit
        tabs.append(f'<input type="radio" name="index" id="ix{number}" {"checked" if not number else ""}><label for="ix{number}">{name}</label>')
        svg = [f'<svg viewBox="0 0 366 200" role="img" aria-label="{name}较昨收涨跌幅">',
               '<rect x="178" width="30" height="175" fill="#f9edd6"/>',
               '<text x="193" y="15" text-anchor="middle">12:25 政策</text>']
        for level in (0, limit/2, limit):
            h = 150 - 115*level/limit
            svg.append(f'<path d="M32 {h}H356" stroke="#d3dfdb"/><text x="0" y="{h+4}">{level:g}%</text>')
        for start in (1, 25):
            points = " ".join(f"{x(i)},{y(i):.2f}" for i in range(start,start+24))
            svg.append(f'<polyline points="{points}" stroke="#007269" fill="none" stroke-width="2.5"/>')
        for i in (1,24,25,48):
            svg.append(f'<text x="{x(i)}" y="190" text-anchor="middle">{TIMES[i][11:16]}</text>')
        rows = []
        for group, window, _, multiple, _, _ in events:
            if group != name:
                continue
            i = TIMES.index("2026-11-27 " + window[-5:] + ":00")
            change = (series[i]/series[i-1]-1)*100
            svg.append(f'<circle cx="{x(i)}" cy="{y(i):.2f}" r="5" fill="#b76212" stroke="white"/>')
            rows.append(f'<p>● {window}　ETF 放量 {multiple} 倍<br>指数 {series[i-1]:.2f} → {series[i]:.2f}（{change:+.2f}%）</p>')
        svg.append('</svg>')
        plots.append(f'<article class="ix{number}"><strong>{name}　收盘 {pct[-1]:+.2f}%</strong>'
                     + ''.join(svg) + (''.join(rows) or '<p>回放榜单未列出该组异动。</p>') + '</article>')
    return ''.join(tabs + plots)

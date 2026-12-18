"""Local read-only policy dashboard. Run with python -m tools.guanchao_server."""
import argparse
import sqlite3
from contextlib import closing
from datetime import date, datetime
from html import escape
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from etf_monitor import policy
from etf_monitor.core import Settings, local_now
from tools.guanchao import ROOT, comparisons, policy_axis


def render(path, day, cutoff):
    if cutoff.tzinfo or day > cutoff.date():
        raise ValueError("invalid time range")
    settings = Settings.load(ROOT / "monitor.toml", path)
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        report = escape(policy.preview(db, settings, cutoff, event_day=day))
    template = Path(__file__).with_name("guanchao.html").read_text(encoding="utf8")
    head = template.split("<header>")[0].replace("2026.11.27 历史复盘", "证据查询")
    controls = template[template.index('<input id="d1"'):template.index('@panels')]
    summary, _, archive = report.partition("稳市证据归档")
    lines = summary.split("\n\n")[2].splitlines()
    cards = "".join(f"<article>{line}</article>" for line in lines if line != "稳市踪迹")
    chart = ""
    if "日｜" in archive and "实名中位" in archive:
        chart = f"""<h2>份额变化率中位数</h2>
        <p>历史组曾披露实名持仓，对照组未核实。中线为零，左减右增。不同周期单独缩放。</p>
        {controls}{comparisons(archive)}"""
    return head + f"""<header><small>观潮 / 本地数据库 · 北京时间</small>
    <h1>政策与国家队观察</h1>仅显示截止时已公开且已采集的记录。</header>
    <article><form>事件日期<input aria-label="事件日期" type="date" name="day" value="{day}" required>
    查询截止<input aria-label="截止时间" type="datetime-local" name="until" step="1" value="{cutoff.isoformat(timespec='seconds')}" required>
    <button>查看当时的证据</button></form></article>
    <p>来源覆盖可能不完整。无记录不能排除机构操作。份额可能回退至最近可用日，申赎方未知。</p>
    {cards}{policy_axis(archive)}{chart}<details><summary>核对原始记录与采集时间</summary>
    <div style="white-space:pre-wrap">{report}</div></details></html>"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        if url.path != "/":
            return self.send_error(404)
        query = parse_qs(url.query)
        try:
            until = datetime.fromisoformat(query["until"][0]) if "until" in query else local_now()
            day = date.fromisoformat(query["day"][0]) if "day" in query else until.date()
            body = render(self.server.database, day, until).encode()
        except ValueError:
            return self.send_error(400, "Check date and Beijing cutoff")
        except sqlite3.Error:
            return self.send_error(503, "Database unavailable")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    with HTTPServer(("127.0.0.1", 8787), Handler) as server:
        server.database = args.db.resolve(strict=True)
        server.serve_forever()

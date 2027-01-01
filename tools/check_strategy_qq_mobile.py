"""Offline typography check for simulation messages. Never loads QQ delivery settings."""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from contextlib import closing
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "data/dashboard-test-deps"), str(ROOT / "tools"), str(ROOT)]
import strategy_brief as brief
import strategy_qq as qq

DEFAULT = ROOT / "data/_scratch/strategy-qq-mobile"
SCREEN = (320, 360, 390)
FONTS = (16, 18)


def scenarios():
    """Generated quotes, plans and fills for layout only. All claims live in memory."""
    ma = {"588170": 1.000, "512480": 1.034, "515980": 1.371, "562500": 1.000, "510300": 4.202}
    plans = {(i, c): {"orders_json": '[{"action":"hold_flat"}]', "ma40": ma[c]}
             for i in range(5) for c in brief.CODES}
    for i, c, action, price in [
            (0, "588170", "stop_sell", 0.983), (1, "588170", "limit_buy", 0.995),
            (2, "510300", "hold_position", None), (3, "562500", "limit_buy", 1.001),
            (4, "510300", "open_buy", None)]:
        plans[i, c]["orders_json"] = json.dumps([dict(action=action, price=price)])
    now = datetime(2026, 12, 31, 9, 0, tzinfo=brief.BJ)
    states = {k: dict(equity=1) for k in plans}
    settled = {k: dict(end_equity=1 + (k[0]-2)*.0015, fill_count=0, fills_json="[]") for k in plans}
    for i, c, side, price in [(0, "588170", "sell", 0.983), (4, "510300", "buy", 4.216)]:
        settled[i, c].update(fill_count=1, fills_json=json.dumps([dict(side=side, price=price, shares=100)]))
    for name, h, m in [("plan", 9, 0), ("watch", 10, 5), ("intraday", 11, 0),
                       ("close", 14, 30), ("final", 21, 11), ("warning", 23, 1)]:
        stamp = now.replace(hour=h, minute=m)
        quotes = {}
        for code, last in zip(brief.CODES, [9890, 0, 13620, 10050, 42210]):
            if last:
                quotes[code] = SimpleNamespace(last_price=last, high_price=last+100,
                                               low_price=last-80 if code != "562500" else last-10,
                                               status="trading", volume=100,
                                               quote_time=stamp.replace(tzinfo=None))
        with closing(sqlite3.connect(":memory:")) as db, \
                patch.object(qq, "read_batch", return_value=(plans, (settled, states))) as batch, \
                patch.object(qq, "make_quote_provider") as provider:
            qq.init(db)
            provider.return_value.fetch_snapshots.return_value = quotes
            if name == "warning":
                batch.side_effect = ValueError()
            msg = qq.produce(db, None, stamp, now)
            assert msg is not None, name
            yield name, msg["title"]+"\n\n"+msg["body"]


def check_simulated(path, samples=None):
    """Only exercise formatting on a historical UI fixture. No delivery eligibility inferred."""
    assert path.name == "sim_paper_forward.sqlite" and path.is_file()
    counts = {"days": 0, "messages": 0, "max_width": 0, "max_length": 0}
    with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro&immutable=1", uri=True)) as db:
        db.row_factory = sqlite3.Row
        days = db.execute("""SELECT target_day FROM forward_settlements
            WHERE settle_key LIKE ? GROUP BY target_day HAVING count(*)=25 ORDER BY target_day""",
                          (brief.BATCH+":%",)).fetchall()
        for (day,) in days:
            def select(table, date_key, key, day):
                data = db.execute(f"SELECT * FROM forward_{table} WHERE {date_key}=? AND {key} LIKE ?",
                                  (day, brief.BATCH+":%")).fetchall()
                actual = {(row["strategy_id"], row["code"]): row for row in data}
                return {(i, c): actual[sid, c] for i, (sid, _, _) in enumerate(brief.RULES) for c in brief.CODES}
            plans = select("plans", "target_day", "plan_key", day)
            settled = select("settlements", "target_day", "settle_key", day)
            prior = next(iter(plans.values()))["signal_day"]
            states = select("states", "as_of_day", "state_key", prior)
            now = datetime.fromisoformat(day+"T14:30:00+08:00")
            quotes = {}
            for code in brief.CODES:
                row = settled[0, code]
                quotes[code] = SimpleNamespace(status="trading", quote_time=now.replace(tzinfo=None),
                    volume=100, last_price=round(row["bar_close"]*10000),
                    high_price=round(row["bar_high"]*10000), low_price=round(row["bar_low"]*10000))
            watch, events = brief.observe(plans, quotes, now)
            texts = {"09:00": brief.plan_text(plans), "14:30": watch,
                     "final": brief.settlement_text(plans, (settled, states))}
            if events:
                texts["watch"] = brief.watch_text(list(events.values()))
            for kind, body in texts.items():
                message = qq.mobile_body(body, kind)
                width = max(map(brief.width, message.splitlines()))
                assert width <= brief.WIDTH and "部分明细省略" not in message, (kind, width)
                if samples is not None:
                    samples.update(message.splitlines())
                counts["max_width"] = max(counts["max_width"], width)
                counts["max_length"] = max(counts["max_length"], len(message))
                counts["messages"] += 1
            counts["days"] += 1
    assert counts["days"]
    return counts


HTML = """<!doctype html><html lang=zh-CN><meta charset=utf-8>
<meta name=viewport content="width=device-width,initial-scale=1">
<style>
*{box-sizing:border-box}
body{margin:0;background:#eef1f6;font:16px/1.45 "Microsoft YaHei UI",sans-serif;color:#14223b}
header{padding:16px 0;text-align:center;font-size:14px;color:#4d617d}
main{display:flex;align-items:flex-start;gap:9px;padding:0 22px 24px 12px}
i{width:32px;border-radius:50%;background:#15645b;color:white;text-align:center;font:17px/32px sans-serif}
article{flex:1;min-width:0}
small{display:block;font-size:12px;margin-bottom:5px;color:#49627f}
section{display:inline-block;max-width:100%;border-radius:2px 13px 13px 13px;padding:11px 12px;
background:white;box-shadow:0 1px 2px #0b1b3320;white-space:pre-wrap;overflow-wrap:anywhere}
span{display:block;min-height:1.45em}
</style><header>手机阅读预览 · 模拟样例</header>
<main><i>潮</i><article><small>观潮 · 五策略</small><section></section></article></main></html>"""


def render(folder, more_lines=()):
    from playwright.sync_api import sync_playwright

    folder.mkdir(parents=True, exist_ok=True)
    samples = dict(scenarios())
    if more_lines:
        samples["fixture"] = "\n".join(sorted(more_lines))
    failures, errors, checks = [], [], 0
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel="msedge", headless=True)
        try:
            page = browser.new_page(viewport={"width": 360, "height": 810},
                                    is_mobile=True, has_touch=True, offline=True)
            page.on("pageerror", lambda ex: errors.append(type(ex).__name__))
            page.set_content(HTML)
            for width in SCREEN:
                page.set_viewport_size({"width": width, "height": 844 if width == 390 else 810})
                for font in FONTS:
                    for name, message in samples.items():
                        result = page.evaluate(r"""([message,font])=>{
                          const box=document.querySelector('section');
                          box.style.fontSize=font+'px';
                          box.replaceChildren(...message.split('\n').map(text=>{
                            const s=document.createElement('span');s.textContent=text;return s
                          }));
                          const line=parseFloat(getComputedStyle(box).lineHeight);
                          const extra=[...box.children].filter(s=>s.clientHeight>line*1.4);
                          return {wrap:extra.map(s=>s.textContent), overflow:
                            document.documentElement.scrollWidth>innerWidth || box.scrollWidth>box.clientWidth};
                        }""", [message, font])
                        checks += 1
                        if result["wrap"] or result["overflow"]:
                            failures.append((width, font, name, result))
                        if name != "fixture" and (width, font) in ((360, 16), (320, 18)):
                            page.screenshot(path=str(folder/f"{name}-{width}-{font}.png"), full_page=True)
        finally:
            browser.close()
    print(json.dumps({"layouts":checks, "failed":len(failures), "page_errors":len(errors),
                      "sample":failures[:3]}, ensure_ascii=False))
    assert not errors and not failures


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", type=Path)
    parser.add_argument("--folder", type=Path, default=DEFAULT)
    parser.add_argument("--text-only", action="store_true")
    args = parser.parse_args()
    lines = set()
    if args.fixture:
        print(json.dumps(check_simulated(args.fixture, lines)))
        print(json.dumps({"unique_lines": len(lines)}))
    if args.text_only:
        for name, msg in scenarios():
            print(name, max(map(brief.width, msg.splitlines())), len(msg))
    else:
        render(args.folder, lines)

"""Offline Edge acceptance. Route all HTTP in memory, never hit a live service."""
import json
import sqlite3
import sys
import tempfile
from contextlib import closing
from copy import deepcopy
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "data/dashboard-test-deps")]
from playwright.sync_api import sync_playwright
from tools import market_radar as radar
from tools import market_radar_store as store

DAY = "2026-12-30"
NOW = datetime.fromisoformat(DAY + "T18:00:00+08:00")
OUT = store.DEFAULT / "ui_evidence"


def template():
    original = (ROOT / "dist/guanchao-app.html").read_text("utf8")
    bundle = original.split("const B=", 1)[1].split(";\nconst $=", 1)[0]
    json.loads(bundle)
    return (ROOT / "tools/app.html").read_text("utf-8-sig").replace("@BUNDLE", bundle)


def fixtures(tmp):
    db = store.DEFAULT / store.NAME
    normal, ready = radar.build_radar_payload(db, as_of=DAY, now_dt=NOW)
    assert ready == 14 and normal["units_ready_count"] == 14
    clone = tmp / store.NAME
    with store.reader(db) as src, closing(sqlite3.connect(clone)) as dest:
        src.backup(dest)
        dest.execute("DELETE FROM daily_adjusted WHERE code='518880' AND day=?", (DAY,))
        dest.commit()
    degraded, ready = radar.build_radar_payload(clone, as_of=DAY, now_dt=NOW)
    assert ready == 13
    pending = deepcopy(normal)
    pending.update(units_ready_count=0, units_trade_day="2026-12-29")
    for x in pending["items"]:
        x.update(units_state="pending", shares=None, share_delta=None, flow_estimate_yuan=None, flow_method=None)
    return dict(normal=normal, degraded=degraded, pending=pending,
                stale=dict(normal, stale=True, stale_reason="已超过 26 小时"),
                missing=None, corrupt="{", offline=None)


def run():
    OUT.mkdir(exist_ok=True, parents=True)
    html = template()
    with tempfile.TemporaryDirectory(dir=store.DEFAULT) as folder, sync_playwright() as pw:
        tmp = Path(folder)
        cases = fixtures(tmp)
        local = tmp / "index.html"
        local.write_text(html, "utf8")
        browser = pw.chromium.launch(channel="msedge", headless=True)
        for width, height in [(360, 810), (390, 844), (1024, 810)]:
            page = browser.new_page(viewport=dict(width=width, height=height),
                                    is_mobile=width < 500, has_touch=width < 500)
            page.set_default_timeout(7000)
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))

            def intercept(route):
                u = route.request.url
                if u.startswith("file:"):
                    return route.continue_()
                if u == "https://radar.invalid/":
                    return route.fulfill(content_type="text/html; charset=utf-8", body=html)
                if u == "https://radar.invalid/market-radar.json" and payload is not None:
                    return route.fulfill(content_type="application/json", body=payload if isinstance(
                        payload, str) else json.dumps(payload, ensure_ascii=False))
                route.fulfill(status=404)

            page.route("**/*", intercept)
            for case, payload in cases.items():
                page.goto(local.as_uri() if case == "offline" else "https://radar.invalid/")
                slot = page.locator("#radar-slot")
                slot.locator("article").wait_for()
                assert page.locator("#pf-slot + #radar-slot").count() == 1
                assert page.locator('a[href="#0/alerts"]').count()
                if case in ("missing", "corrupt", "offline"):
                    assert "全市场雷达暂不可用" in slot.inner_text()
                else:
                    slot.locator("summary").click()
                    text = slot.inner_text()
                    assert DAY in text and payload["units_trade_day"] in text
                    assert all(s["label"] in text for s in payload["styles"])
                    assert payload["disclaimer"] in text
                    rows = slot.locator(".entry")
                    assert rows.count() == 14
                    if case == "normal":
                        for i, n in enumerate([5, 20, 60]):
                            slot.locator("button").nth(i).click()
                            key = f"rank_{n}d"
                            order = sorted(payload["items"], key=lambda x: x[key] or 99)
                            assert all(x["code"] in row for x, row in zip(order, rows.all_inner_texts()))
                            assert payload["risk_preference"]["horizons"][f"{n}d"]["leader_label"] in text
                            assert slot.evaluate("e=>e.scrollWidth<=e.clientWidth")
                        assert "4/12" in text and "5/12" in text
                    if case == "pending":
                        assert all(row.endswith("待补") for row in rows.all_inner_texts())
                    if case == "degraded":
                        assert "518880" in slot.locator(".absent").inner_text()
                        assert "风险偏好暂停" in text and "13/14" in text
                    if case == "stale":
                        assert "行情陈旧" in text and payload["stale_reason"] in text
                assert page.evaluate("""[document.documentElement,...document.querySelectorAll(
                    '#view,main,#radar-slot,#radar-slot .row')].every(e=>e.scrollWidth<=e.clientWidth)"""), (width, case)
                # Expand the scroll container only for a complete card capture after viewport checks.
                page.add_style_tag(content="#shell{height:auto;display:block}#view{overflow:visible}")
                slot.screenshot(path=str(OUT / f"{width}-{case}.png"))
                assert not errors, (width, case, errors)
                print(width, case, "ok", flush=True)
            page.close()
        browser.close()


if __name__ == "__main__":
    run()

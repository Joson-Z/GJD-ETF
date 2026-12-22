"""Local Playwright mobile UI acceptance test for price alerts (offline mock quotes & QQ)."""
from __future__ import annotations

import json
import sys
import tempfile
import threading
import time
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
DEPS = ROOT / "data/dashboard-test-deps"
if DEPS.exists() and str(DEPS) not in sys.path:
    sys.path.insert(0, str(DEPS))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from playwright.sync_api import sync_playwright

from etf_monitor import alerts, alerts_api, quotes
from etf_monitor.core import Settings, connect


def build_minimal_html() -> str:
    days = [f"2026-12-{d:02d}" for d in range(1, 23)]
    bundle = {
        "days": days,
        "series": {
            "沪深300": {
                "price": [4000 + i for i in range(len(days))],
                "price_1": [0.1] * len(days),
                "flow_1": [1.0] * len(days),
                "flow_5": [2.0] * len(days),
                "flow_run": [1] * len(days),
                "flow_down": [0] * len(days),
                "rate_gap": [0.0] * len(days),
                "codes": ["510300"],
            },
        },
        "news": [],
        "daily": None,
        "count": len(days),
        "analysis": {"policy": [], "holders": [], "equipment": {"groups": [[[0, 0, 0]] * 3, [[0, 0, 0]] * 3], "excluded": 0, "volume": [[0, 0, 0], [0, 0, 0]], "events": []}},
        "watch": {
            "588170": {
                "group": "半导体设备材料",
                "rows": [[0.76, 1000, 1000] for _ in days],
                "signals": {"last": "-+", "history": {"-+": [[[0, 0, 0], [0, 0, 0]]] * 4, "--": [[[0, 0, 0], [0, 0, 0]]] * 4, "++": [[[0, 0, 0], [0, 0, 0]]] * 4, "+-": [[[0, 0, 0], [0, 0, 0]]] * 4}},
                "start": days[0],
            }
        },
        "intraday": {},
        "seasons": {},
        "outlook": None,
        "fields": 1,
        "pages": {},
        "titles": {},
        "csv": "",
    }
    payload = json.dumps(bundle, ensure_ascii=False, separators=(",", ":"))
    return (ROOT / "tools/app.html").read_text(encoding="utf-8-sig").replace("@BUNDLE", payload)


class FakeProvider:
    name = "fake"

    def __init__(self, now: datetime):
        self.now = now

    def fetch_snapshots(self, codes, *, now=None):
        t = now or self.now
        out = {}
        for c in codes:
            meta = quotes.classify_security(c)
            if c == "588170":
                out[c] = quotes.QuoteSnapshot(
                    code="588170", market="sh", name="科创半导体 ETF 华夏", kind="etf", decimals=3,
                    last_price=7550, prev_close=7600, quote_time=t, sample_time=t, status="trading", source="fake",
                )
            elif c == "002366":
                out[c] = quotes.QuoteSnapshot(
                    code="002366", market="sz", name="融发核电", kind="stock", decimals=2,
                    last_price=58000, prev_close=57800, quote_time=t, sample_time=t, status="trading", source="fake",
                )
        return out


def run_check(out_dir: Path) -> dict[str, object]:
    out_dir.mkdir(parents=True, exist_ok=True)
    now = datetime(2026, 12, 22, 14, 46, 10)
    html = build_minimal_html()
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "monitor.sqlite"
        settings = Settings(
            db_path=db_path, groups={"半导体设备材料": ("588170",)}, provider="sina",
            workers=2, threshold=2.0, history_days=20, min_samples=10, settle_seconds=8,
            notice_days=30, notice_pages=2, extra_closed=frozenset(), extra_open=frozenset(),
        )
        provider = FakeProvider(now)
        token = "local-ui-proxy-token"
        state = {"enabled": True, "delivery_mode": "record"}

        def make_ctx():
            cfg = alerts.AlertConfig(
                enabled=state["enabled"],
                push_mode="push" if state["delivery_mode"] == "qq" else "record",
                poll_seconds=10,
                api_bind="127.0.0.1:0",
                proxy_token=token,
                allowed_origins=(),
            )
            return alerts_api.AlertsAPIContext(
                settings, cfg, provider, qq_bound_fn=lambda: True,
                delivery_mode=state["delivery_mode"], now_fn=lambda: now,
            )

        with connect(db_path) as db:
            alerts.initialize(db)
            alerts.set_runtime(db, "status", {
                "checked_at": now.isoformat(),
                "heartbeat_at": (now - timedelta(seconds=4)).isoformat(),
                "monitoring_open": True,
                "calendar_ok": True,
                "quote_ok": False,
                "quote_reason": "588170:行情延迟(35s)",
                "code_states": {
                    "588170": {"state": "delayed", "reason": "行情延迟(35s)"},
                    "002366": {"state": "ok", "reason": ""},
                },
            }, now=now)

        class CombinedHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(self, fmt, *args): pass

            def _delegate_api(self, method: str):
                self.headers.replace_header("X-Internal-Proxy-Token", token) if "X-Internal-Proxy-Token" in self.headers else self.headers.add_header("X-Internal-Proxy-Token", token)
                cls = alerts_api.make_handler(make_ctx())
                # Bind method from AlertsHandler onto self dynamically
                cls._send_json.__get__(self, cls)
                self._send_json = cls._send_json.__get__(self)
                self._drain_body = cls._drain_body.__get__(self)
                self._check_proxy_auth = cls._check_proxy_auth.__get__(self)
                self._check_write_security = cls._check_write_security.__get__(self)
                self._read_json = cls._read_json.__get__(self)
                self._service_status = cls._service_status.__get__(self)
                self._handle_list = cls._handle_list.__get__(self)
                self._handle_lookup = cls._handle_lookup.__get__(self)
                self._handle_create = cls._handle_create.__get__(self)
                self._handle_update = cls._handle_update.__get__(self)
                self._handle_delete = cls._handle_delete.__get__(self)
                getattr(cls, f"do_{method}")(self)

            def do_GET(self):
                path = urlsplit(self.path).path
                if path.startswith("/guanchao/api/alerts"):
                    self._delegate_api("GET")
                    return
                if path in ("/guanchao", "/guanchao/"):
                    body = html.encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(body)
                    self.close_connection = True
                    return
                if path == "/guanchao/refresh-status.json":
                    body = json.dumps({"state": "ok", "time": now.isoformat() + "+08:00", "day": "2026-12-22"}).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(body)
                    self.close_connection = True
                    return
                self.send_error(404)

            def do_POST(self): self._delegate_api("POST")
            def do_PATCH(self): self._delegate_api("PATCH")
            def do_DELETE(self): self._delegate_api("DELETE")

        server = ThreadingHTTPServer(("127.0.0.1", 0), CombinedHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{server.server_port}/guanchao/"
        screenshots: list[str] = []
        errors: list[str] = []

        try:
            with sync_playwright() as pw:
                browser = pw.chromium.launch(channel="msedge", headless=True)
                page = browser.new_page(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
                page.set_default_timeout(5000)
                page.on("pageerror", lambda e: errors.append(str(e)))

                # 1. Open home and navigate to Price Alerts
                page.goto(base_url)
                page.locator('a[href="#0/alerts"]').click()
                page.locator("#alCode").wait_for()
                assert page.locator("#view").evaluate("e => e.scrollWidth <= e.clientWidth"), "mobile overflow"
                assert "仅记录模式" in page.inner_text("main")
                assert "QQ 提醒已启用" not in page.inner_text("main")

                # 2. Feeder fund 024418 hint -> user confirms switch to 588170
                page.fill("#alCode", "024418")
                page.click("#alLookup")
                page.locator('button[data-accept-etf="588170"]').wait_for()
                page.click('button[data-accept-etf="588170"]')
                page.wait_for_function("document.querySelector('#alLookupBox').innerText.includes('科创半导体 ETF 华夏')")

                # 3. Code-change invalidation (P1-2): edit code -> preview clears, save blocked
                page.fill("#alCode", "002366")
                assert "科创半导体 ETF 华夏" not in page.inner_text("#alLookupBox")
                page.fill("#alPrice", "5.84")
                page.click("#alSave")
                assert "代码未核验或已变更" in page.inner_text("main")

                # 4. Re-lookup 002366 & verify precision guard (5.845 rejected without rounding)
                page.click("#alLookup")
                page.wait_for_function("document.querySelector('#alLookupBox').innerText.includes('融发核电')")
                page.fill("#alPrice", "5.845")
                assert "最多保留 2 位小数" in page.inner_text("#alPreview")
                page.click("#alSave")
                assert "最多保留 2 位小数" in page.inner_text("main")
                # Fix to valid 5.84 and save
                page.fill("#alPrice", "5.84")
                page.click("#alSave")
                page.wait_for_function("document.querySelector('main').innerText.includes('已保存规则（1）')")

                # 5. Click preset 588170 <= 0.750 and save -> verify per-code status (588170 delayed, 002366 monitoring)
                page.click('button[data-preset="588170,lte,0.750,回落提醒"]')
                page.wait_for_function("document.querySelector('#alPreview').innerText.includes('保存前确认')")
                page.click("#alSave")
                page.wait_for_function("document.querySelector('main').innerText.includes('已保存规则（2）')")
                body_text = page.inner_text("main")
                assert "行情延迟" in body_text and "监控中" in body_text
                shot1 = out_dir / "alerts-mobile-rules-status.png"
                page.screenshot(path=str(shot1), full_page=True)
                screenshots.append(str(shot1))

                # 6. Pause, resume, edit price -> recount notice, then delete
                page.locator('button[data-act="pause"]').first.click()
                page.wait_for_function("document.querySelector('main').innerText.includes('已暂停')")
                page.locator('button[data-act="resume"]').first.click()
                page.wait_for_function("!document.querySelector('main').innerText.includes('已暂停')")
                page.locator('button[data-edit]').first.click()
                page.fill("#alPrice", "0.745")
                page.click("#alSave")
                page.wait_for_function("document.querySelector('main').innerText.includes('重新计次')")

                # 7. Disabled mode (ALERT_ENABLED=0) -> read-only banner, write controls disabled, no stale '监控中' or '行情延迟'
                state["enabled"] = False
                page.click("#alRefresh")
                page.wait_for_function("document.querySelector('main').innerText.includes('预警监控已停用（只读）')")
                dis_text = page.inner_text("main")
                assert "已停用" in dis_text and "监控中" not in dis_text and "行情延迟或异常" not in dis_text
                assert page.locator("#alSave").is_disabled()
                assert page.locator('button[data-del]').count() == 0
                page.locator("#view").evaluate("e => e.scrollTop = 0")
                shot2 = out_dir / "alerts-mobile-readonly-rollback.png"
                page.screenshot(path=str(shot2))
                screenshots.append(str(shot2))

                # 8. Re-enable and verify delete works
                state["enabled"] = True
                page.click("#alRefresh")
                page.wait_for_function("document.querySelectorAll('button[data-del]').length === 2")
                page.locator('button[data-del]').first.click()
                page.wait_for_function("document.querySelector('main').innerText.includes('已保存规则（1）')")

                # 9. Offline file:// snapshot check
                offline_file = Path(tmp) / "offline.html"
                offline_file.write_text(html, encoding="utf-8")
                page.goto(offline_file.as_uri() + "#0/alerts")
                page.wait_for_function("document.querySelector('main').innerText.includes('当前为本地离线页面')")
                assert "QQ 提醒已启用" not in page.inner_text("main")

                browser.close()
        finally:
            server.shutdown()
            server.server_close()

    assert not errors, f"JS page errors: {errors}"
    return {"ok": True, "errors": errors, "screenshots": screenshots}


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "ai-plan/alerts-ui-evidence"
    res = run_check(target)
    print(json.dumps(res, ensure_ascii=False))

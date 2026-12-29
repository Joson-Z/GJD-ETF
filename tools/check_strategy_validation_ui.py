"""Local Playwright mobile/desktop UI acceptance check for Strategy Validation Progress card."""
from __future__ import annotations

import json
import mimetypes
import shutil
import tempfile
import sys
import threading
from datetime import datetime, timedelta, timezone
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

from tools import strategy_validation as sv

LOCAL_DIR = ROOT / "data/strategy-validation-local"
SHOTS_DIR = LOCAL_DIR / "codex-screenshots"
PORTFOLIO_SEED = len(sv.TARGET_CODES) * 10_000  # standard paper slot allocation
SENSITIVE_NEEDLES = ("data/personal", "ALERT_PROXY_TOKEN", "guanchao-access", "BEGIN PRIVATE KEY")


def build_app_html() -> str:
    days = [f"2026-12-{d:02d}" for d in range(1, 26)]
    bundle = {
        "days": days,
        "series": {
            "沪深300": {
                "price": [4000 + i * 2 for i in range(len(days))],
                "price_1": [0.15] * len(days),
                "flow_1": [1.2] * len(days),
                "flow_5": [3.5] * len(days),
                "flow_run": [2] * len(days),
                "flow_down": [0] * len(days),
                "rate_gap": [0.0] * len(days),
                "codes": ["510300"],
            },
            "中证500": {
                "price": [6000 + i for i in range(len(days))],
                "price_1": [-0.1] * len(days),
                "flow_1": [0.8] * len(days),
                "flow_5": [2.0] * len(days),
                "flow_run": [1] * len(days),
                "flow_down": [0] * len(days),
                "rate_gap": [0.0] * len(days),
                "codes": ["510500"],
            },
            "创业板": {
                "price": [2200 + i for i in range(len(days))],
                "price_1": [0.25] * len(days),
                "flow_1": [-0.5] * len(days),
                "flow_5": [-1.2] * len(days),
                "flow_run": [0] * len(days),
                "flow_down": [1] * len(days),
                "rate_gap": [0.0] * len(days),
                "codes": ["159915"],
            },
        },
        "news": [
            {
                "id": "n1",
                "title": "稳市工具例行跟踪（模拟夹具）",
                "day": "2026-12-25",
                "source": "本地夹具",
                "stage": "推进实施",
                "topic": "稳市与汇金",
                "confirmed": False,
            }
        ],
        "daily": None,
        "count": len(days),
        "analysis": {
            "policy": [],
            "holders": [],
            "equipment": {
                "groups": [[[0, 0, 0]] * 3, [[0, 0, 0]] * 3],
                "excluded": 0,
                "volume": [[0, 0, 0], [0, 0, 0]],
                "events": [],
            },
        },
        "watch": {
            "510300": {"group": "宽基", "rows": [[4.0, 1000, 1000] for _ in days], "signals": {"last": "++", "history": {"++": [[[0, 0, 0], [0, 0, 0]]] * 4, "--": [[[0, 0, 0], [0, 0, 0]]] * 4, "-+": [[[0, 0, 0], [0, 0, 0]]] * 4, "+-": [[[0, 0, 0], [0, 0, 0]]] * 4}}, "start": days[0]},
            "510500": {"group": "宽基", "rows": [[6.0, 1000, 1000] for _ in days], "signals": {"last": "-+", "history": {"++": [[[0, 0, 0], [0, 0, 0]]] * 4, "--": [[[0, 0, 0], [0, 0, 0]]] * 4, "-+": [[[0, 0, 0], [0, 0, 0]]] * 4, "+-": [[[0, 0, 0], [0, 0, 0]]] * 4}}, "start": days[0]},
            "512100": {"group": "宽基", "rows": [[2.5, 1000, 1000] for _ in days], "signals": {"last": "--", "history": {"++": [[[0, 0, 0], [0, 0, 0]]] * 4, "--": [[[0, 0, 0], [0, 0, 0]]] * 4, "-+": [[[0, 0, 0], [0, 0, 0]]] * 4, "+-": [[[0, 0, 0], [0, 0, 0]]] * 4}}, "start": days[0]},
            "588170": {"group": "半导体设备", "rows": [[0.76, 1000, 1000] for _ in days], "signals": {"last": "-+", "history": {"++": [[[0, 0, 0], [0, 0, 0]]] * 4, "--": [[[0, 0, 0], [0, 0, 0]]] * 4, "-+": [[[0, 0, 0], [0, 0, 0]]] * 4, "+-": [[[0, 0, 0], [0, 0, 0]]] * 4}}, "start": days[0]},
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


def make_pf_mock(common_days: int, latest_day: str, *, mode_label: str = "模拟验收") -> dict:
    now_iso = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
    rows = []
    for idx, (sid, lbl, ver) in enumerate(
        [
            ("Q003", "Naive-MA40-Cap", 3),
            ("Q001", "Trend-Cap-Shield", 4),
            ("Q002", "Trend-Cap-Hunter", 4),
            ("Q004", "D-Left-Batch", 2),
            ("Q005", "Momentum-Rotation", 2),
        ],
        start=1,
    ):
        rows.append(
            {
                "rank": idx,
                "strategy": lbl,
                "strategy_id": sid,
                "version": ver,
                "return_pct": round(1.5 - idx * 0.4, 2),
                "excess_pct": round(2.0 - idx * 0.5, 2),
                "max_drawdown_pct": round(-2.0 - idx * 0.5, 2),
                "avg_position_pct": 25.0,
                "end_equity": round(PORTFOLIO_SEED * (1 + (1.5 - idx * 0.4) / 100), 2),
                "trade_count": 3,
                "total_fees": 1.2,
                "turnover_pct": 20.0,
                "gate_summary": mode_label,
                "curve": [],
                "etf_contributions": [],
                "unfilled_events": [],
            }
        )
    return {
        "state": "ok",
        "integrity_state": "ok",
        "published_at": now_iso,
        "due_day": latest_day,
        "latest_complete_day": latest_day,
        "min_days": 120,
        "protocol_sha256": "sim-ui",
        "slots": [
            {
                "role": "primary",
                "code": "588170",
                "strategy": "Trend-Cap-Naive-MA40",
                "active_days": common_days,
                "completed": common_days >= 120,
                "ma40_cross_down": 1,
                "ma40_cross_up": 1,
                "return_pct": 0.5,
                "max_drawdown_pct": 1.2,
                "trade_count": 2,
            }
        ],
        "pending_orders": [],
        "recent_settlements": [],
        "batch_reports": {
            "cmp-20261228": {
                "exit_code": 0,
                "next_plan_day": "2026-12-28",
                "next_plan_actual": 25,
                "next_plan_expected": 25,
            }
        },
        "leaderboard": {
            "batch_id": "cmp-20261228",
            "default_window": "since_start",
            "latest_complete_day": latest_day,
            "common_days": common_days,
            "min_days": 120,
            "portfolio_seed_cash": PORTFOLIO_SEED,
            "frozen": False,
            "is_observation": common_days < 120,
            "participants": [
                {"strategy_id": "Q001_TREND_CAP_SHIELD", "label": "Trend-Cap-Shield", "rule_version": 4},
                {"strategy_id": "Q002_TREND_CAP_HUNTER_SHADOW", "label": "Trend-Cap-Hunter", "rule_version": 4},
                {"strategy_id": "Q003_NAIVE_MA40_CAP", "label": "Naive-MA40-Cap", "rule_version": 3},
                {"strategy_id": "Q004_LEFT_D_BATCH", "label": "D-Left-Batch", "rule_version": 2},
                {"strategy_id": "Q005_MOMENTUM_ROTATION", "label": "Momentum-Rotation", "rule_version": 2},
            ],
            "windows": {
                "since_start": {
                    "available": common_days > 0,
                    "frozen": False,
                    "is_observation": common_days < 120,
                    "observation_note": "本地模拟验收夹具，不足 120 日仅作观察榜。",
                    "rows": rows if common_days > 0 else [],
                    "benchmarks": {},
                }
            },
        },
    }


def make_health_mock() -> dict:
    now_iso = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
    return {
        "schema_version": 1,
        "as_of": now_iso,
        "calendar_day_type": "trading_day",
        "expected_trade_day": "2026-12-25",
        "overall_status": "green",
        "overall_label": "正常",
        "counts": {"green": 4, "yellow": 0, "red": 0},
        "services": [
            {"id": "monitor_qq", "name": "盯盘与QQ", "status": "green", "summary": "模拟正常", "actual_day": "2026-12-25"},
            {"id": "data_refresh", "name": "行情更新", "status": "green", "summary": "模拟正常", "actual_day": "2026-12-25"},
            {"id": "fund_review", "name": "场外复核", "status": "green", "summary": "模拟正常", "actual_day": "2026-12-25"},
            {"id": "paper_forward", "name": "纸面前瞻", "status": "green", "summary": "模拟正常", "actual_day": "2026-12-25"},
        ],
    }


def prepare_fixtures(work: Path, fixtures_dir: Path) -> dict[str, dict[str, str | int]]:
    ledger = work / "sim_paper_forward.sqlite"
    bench = work / "sim_H00300.json"
    fixtures_dir.mkdir()
    all_days = sv.build_simulated_ledger(ledger, bench, days=140)["sim_days"]
    meta: dict[str, dict[str, str | int]] = {}
    targets = [("0d", 0), ("23d", 23), ("60d", 60), ("reviewed", 60), ("140d", 140)]
    for name, n in targets:
        out = fixtures_dir / name
        cutoff = "2026-12-25" if n == 0 else all_days[n - 1]
        res = sv.run_validation(
            ledger,
            out,
            batch_id=sv.TARGET_BATCH_ID,
            benchmark_cache=bench,
            as_of_day=cutoff,
            mode="simulated",
            review_completed_milestones=[60] if name == "reviewed" else [],
        )
        prog = res["progress"]
        assert prog["verified_common_days"] == n, (name, prog["verified_common_days"])
        meta[name] = {
            "common_days": int(prog["verified_common_days"]),
            "cutoff_day": str(prog["data_cutoff_day"]),
        }

    # Legacy / unsupported schema_version fixture
    legacy_dir = fixtures_dir / "legacy"
    legacy_dir.mkdir(parents=True, exist_ok=True)
    (legacy_dir / "progress.json").write_text(
        json.dumps({"schema_version": "0.9.0", "batch_id": "cmp-20261228", "data_cutoff_day": "2027-01-25"}, ensure_ascii=False),
        encoding="utf-8",
    )

    # Corrupt JSON fixture
    corrupt_dir = fixtures_dir / "corrupt"
    corrupt_dir.mkdir(parents=True, exist_ok=True)
    (corrupt_dir / "progress.json").write_text("{broken-json", encoding="utf-8")

    # Stale non-simulated fixture (generated 72h ago)
    stale_dir = fixtures_dir / "stale"
    shutil.copytree(fixtures_dir / "23d/reports", stale_dir / "reports")
    stale_prog = json.loads((fixtures_dir / "23d/progress.json").read_text(encoding="utf-8"))
    stale_prog["mode"] = "readonly_local"
    stale_prog["mode_label"] = "只读本地副本"
    stale_prog["generated_at"] = (datetime.now(timezone(timedelta(hours=8))) - timedelta(hours=72)).isoformat(timespec="seconds")
    (stale_dir / "progress.json").write_text(json.dumps(stale_prog, ensure_ascii=False), encoding="utf-8")

    # XSS fixture (injects script / img onerror payloads into displayed text fields)
    xss_dir = fixtures_dir / "xss"
    shutil.copytree(fixtures_dir / "23d/reports", xss_dir / "reports")
    xss_prog = json.loads((fixtures_dir / "23d/progress.json").read_text(encoding="utf-8"))
    xss_prog["milestones"]["prompt"] = '<img src=x onerror="window.__svXss=1">安全转义验证'
    xss_prog["strategies"][0]["observation_focus"] = '<script>window.__svXss=2</script>MA40测试'
    (xss_dir / "progress.json").write_text(json.dumps(xss_prog, ensure_ascii=False), encoding="utf-8")

    return meta


def start_server(html: str, pf_state: dict, fixtures_dir: Path):
    health_bytes = json.dumps(make_health_mock(), ensure_ascii=False).encode("utf-8")

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _send(self, code: int, content_type: str, body: bytes):
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
            self.close_connection = True

        def do_GET(self):
            path = urlsplit(self.path).path
            if path in ("/guanchao", "/guanchao/"):
                self._send(200, "text/html; charset=utf-8", html.encode("utf-8"))
                return
            if path == "/guanchao/paper-forward.json":
                self._send(200, "application/json; charset=utf-8", json.dumps(pf_state["payload"], ensure_ascii=False).encode("utf-8"))
                return
            if path == "/guanchao/system-health.json":
                self._send(200, "application/json; charset=utf-8", health_bytes)
                return
            if path == "/guanchao/refresh-status.json":
                now_iso = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
                self._send(200, "application/json; charset=utf-8", json.dumps({"state": "ok", "time": now_iso, "day": "2026-12-25"}).encode("utf-8"))
                return
            if path.startswith("/guanchao/sv-fixtures/"):
                rel = path[len("/guanchao/sv-fixtures/") :]
                candidate = (fixtures_dir / rel).resolve()
                if fixtures_dir.resolve() not in candidate.parents or not candidate.is_file():
                    self._send(404, "application/json; charset=utf-8", b'{"error":"not found"}')
                    return
                ctype = mimetypes.guess_type(str(candidate))[0] or "application/octet-stream"
                if ctype.startswith("text/") or ctype == "application/json":
                    ctype += "; charset=utf-8"
                self._send(200, ctype, candidate.read_bytes())
                return
            self._send(404, "text/plain; charset=utf-8", b"not found")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_port}/guanchao/"


def save_shot(page, filename: str, *, full_page: bool = False) -> dict[str, str]:
    repo_path = SHOTS_DIR / filename
    page.screenshot(path=str(repo_path), full_page=full_page)
    return {"name": filename, "repo": str(repo_path.relative_to(ROOT))}


def assert_clean(page, label: str):
    ov = page.locator("#view").evaluate("e => ({sw: e.scrollWidth, cw: e.clientWidth})")
    assert ov["sw"] <= ov["cw"], f"{label}: horizontal overflow {ov}"
    doc_ov = page.evaluate("() => ({sw: document.documentElement.scrollWidth, cw: document.documentElement.clientWidth})")
    assert doc_ov["sw"] <= doc_ov["cw"], f"{label}: document overflow {doc_ov}"
    txt = page.inner_text("body")
    for needle in SENSITIVE_NEEDLES:
        assert needle not in txt, f"{label}: leaked sensitive string {needle}"


def run_check() -> dict:
    SHOTS_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="sv-ui-", dir=LOCAL_DIR) as tmp:
        return _run_ui(Path(tmp))


def _run_ui(work: Path) -> dict:
    fixtures_dir = work / "fixtures"
    meta = prepare_fixtures(work, fixtures_dir)
    html = build_app_html()
    pf_state = {"payload": make_pf_mock(0, "2026-12-25")}
    server, base_url = start_server(html, pf_state, fixtures_dir)
    def new_page(browser, **options):
        page = browser.new_page(service_workers="block", **options)
        page.route("**/*", lambda route: route.continue_() if route.request.url.startswith(base_url) else route.abort())
        return page

    results: list[dict] = []
    screenshots: list[dict] = []
    errors: list[str] = []

    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(channel="msedge", headless=True)

            # 1. Default-off verification across 360px, 390px, 1280px
            for w, h in ((360, 800), (390, 844), (1280, 800)):
                pf_state["payload"] = make_pf_mock(23, str(meta["23d"]["cutoff_day"]))
                page = new_page(browser, viewport={"width": w, "height": h}, is_mobile=w < 500, has_touch=w < 500)
                page.set_default_timeout(6000)
                reqs: list[str] = []
                page_errs: list[str] = []
                page.on("request", lambda r, _reqs=reqs: _reqs.append(r.url))
                page.on("pageerror", lambda e, _pe=page_errs: _pe.append(str(e)))
                page.goto(base_url)
                page.locator("#pf-slot article").first.wait_for()
                page.locator('#system-health-card[data-overall="green"][data-health-state="ok"]').wait_for()
                forbidden = [u for u in reqs if any(k in u for k in ("strategy-validation", "sv-fixtures", "progress.json", "reports/"))]
                assert not forbidden, f"default-off leaked requests at {w}px: {forbidden}"
                assert page.locator("#sv-slot").count() == 0, f"default-off rendered #sv-slot at {w}px"
                assert page.locator("#sv-card").count() == 0, f"default-off rendered #sv-card at {w}px"
                assert "模拟策略排行榜" in page.inner_text("main")
                assert "系统运行状态" in page.inner_text("main")
                assert_clean(page, f"default-off-{w}")
                assert not page_errs, f"default-off pageerror {w}: {page_errs}"
                page.close()
            results.append({"case": "default_off_3_viewports", "status": "pass"})

            # 2. Day 0, Day 23, Day 60, Day 140 preview scenarios
            scenario_specs = [
                ("0d", ["等待首日结算", "0 日", "0/60", "模拟验收"], ["校验阻断", "状态异常"]),
                ("23d", ["23 日", "23/60", "剩 37 日", "第 40 日", "剩 17 日", "模拟验收", "第20日初评"], ["阻断待查", "口径不一致"]),
                ("60d", ["60 日", "首次正式评审待人工复核", "第 120 日", "观察榜", "模拟验收"], ["阻断待查", "口径不一致"]),
                ("reviewed", ["首次评审已复核", "首次正式评审已人工复核", "第 120 日", "观察榜"], ["待人工复核", "待首次评审"]),
                ("140d", ["140 日", "稳定性评审待人工复核", "第 244 日", "模拟验收", "满一年"], ["阻断待查", "自动通过是"]),
            ]
            for w, h in ((360, 800), (390, 844), (1280, 800)):
                for sname, must_have, must_not in scenario_specs:
                    pf_state["payload"] = make_pf_mock(int(meta[sname]["common_days"]), str(meta[sname]["cutoff_day"]))
                    page = new_page(browser, viewport={"width": w, "height": h}, is_mobile=w < 500, has_touch=w < 500)
                    page.set_default_timeout(6000)
                    page_errs: list[str] = []
                    console_errs: list[str] = []
                    page.on("pageerror", lambda e, _pe=page_errs: _pe.append(str(e)))
                    page.on("console", lambda m, _ce=console_errs: _ce.append(m.text) if m.type == "error" else None)
                    url = f"{base_url}?sv_preview=1&sv_base=./sv-fixtures/{sname}"
                    page.goto(url)
                    page.locator("#sv-card[data-sv-days]").wait_for()
                    page.locator('#system-health-card[data-overall="green"][data-health-state="ok"]').wait_for()
                    page.locator("#pf-slot article").first.wait_for()
                    card_text = page.locator("#sv-card").inner_text()
                    for needle in must_have:
                        assert needle in card_text, f"{sname}@{w} missing '{needle}' in card"
                    for bad in must_not:
                        assert bad not in card_text, f"{sname}@{w} unexpected '{bad}' in card"
                    if sname == "0d":
                        assert page.locator("#sv-card .alert-err").count() == 0, "0d must not render error box"
                        assert "仍亏损" not in card_text
                    assert_clean(page, f"{sname}-{w}")
                    # Verify card sits directly below #pf-slot
                    order_ok = page.evaluate(
                        "() => { const pf=document.querySelector('#pf-slot'); const sv=document.querySelector('#sv-slot'); return Boolean(pf && sv && pf.nextElementSibling===sv); }"
                    )
                    assert order_ok, f"{sname}@{w}: #sv-slot is not immediately below #pf-slot"

                    # Capture compact first-screen card view before expanding
                    if (w == 360 and sname in ("23d", "60d")) or (w == 390 and sname in ("23d", "60d", "140d")) or (w == 1280 and sname == "140d"):
                        page.locator("#sv-card").evaluate("e => e.scrollIntoView({block: 'start'})")
                        screenshots.append(save_shot(page, f"sv-{sname}-{w}.png"))

                    # Expand details & test report navigation on key widths
                    if sname in ("23d", "60d", "140d"):
                        page.locator("#sv-card details summary").nth(0).click()
                        page.locator("#sv-card details summary").nth(1).click()
                        page.locator("#sv-card details summary").nth(2).click()
                        exp_txt = page.locator("#sv-card").inner_text()
                        for q in ("Q001", "Q002", "Q003", "Q004", "Q005", "MA40", "急跌", "调仓", "未评估"):
                            assert q in exp_txt, f"{sname}@{w} expanded missing '{q}'"
                        assert_clean(page, f"{sname}-expanded-{w}")

                        if w == 390 and sname == "60d":
                            page.locator("#sv-card details").nth(0).evaluate("e => e.scrollIntoView({block: 'start'})")
                            screenshots.append(save_shot(page, "sv-60d-expanded-390.png"))

                        # Jump to historical report & back
                        target_rep = "m020" if sname == "23d" else ("m060" if sname == "60d" else "m120")
                        page.locator(f'#sv-card a[href="#0/sv-report/{target_rep}"]').first.click()
                        page.wait_for_function("() => document.querySelector('main').innerText.includes('本期表现')")
                        rep_txt = page.inner_text("main")
                        assert "模拟验收" in rep_txt and "未评估" in rep_txt and "不自动通过" in rep_txt
                        if target_rep == "m060":
                            assert "首次正式评审" in rep_txt
                        if target_rep == "m120":
                            assert "稳定性评审" in rep_txt and "各阶段收益对照" in rep_txt
                        assert_clean(page, f"report-{target_rep}-{w}")
                        if (w == 360 and target_rep == "m060") or (w == 390 and target_rep == "m120"):
                            screenshots.append(save_shot(page, f"sv-report-{target_rep}-{w}.png", full_page=True))

                        # Reload while on report route
                        if w == 390 and sname == "60d":
                            page.reload()
                            page.wait_for_function("() => document.querySelector('main').innerText.includes('首次正式评审')")

                        # Back button to home
                        page.locator('main a[href="#0"]').first.click()
                        page.locator("#sv-card[data-sv-days]").wait_for()
                        assert_clean(page, f"back-{sname}-{w}")

                    if sname == "0d" and w == 390:
                        page.locator("#sv-card").scroll_into_view_if_needed()
                        screenshots.append(save_shot(page, f"sv-0d-{w}.png"))

                    # Tab switch & back on 390px
                    if w == 390 and sname == "23d":
                        for i in (1, 2, 3, 4, 0):
                            page.locator(".tabs a").nth(i).click()
                            page.wait_for_selector(f'.tabs a[href="#{i}"].on')
                        page.locator("#sv-card[data-sv-days]").wait_for()
                        assert_clean(page, "tab-switch-390")

                    assert not page_errs, f"{sname}@{w} pageerror: {page_errs}"
                    assert not console_errs, f"{sname}@{w} console error: {console_errs}"
                    page.close()
                results.append({"case": f"core_scenarios_{w}px", "status": "pass"})

            # 3. Error & degradation scenarios (390px + 360px overflow check)
            err_cases = [
                ("legacy", "版本异常", "0.9.0", True),
                ("404", "文件缺失", "404", True),
                ("corrupt", "状态异常", "JSON", True),
                ("stale", "快照已过期", "过期", False),
                ("mismatch", "口径不一致", "不一致", False),
            ]
            for ename, badge, detail_needle, allow_console_404 in err_cases:
                if ename == "mismatch":
                    pf_state["payload"] = make_pf_mock(25, "2027-01-29")
                    base_arg = "23d"
                else:
                    pf_state["payload"] = make_pf_mock(int(meta["23d"]["common_days"]), str(meta["23d"]["cutoff_day"]))
                    base_arg = ename
                page = new_page(browser, viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
                page.set_default_timeout(6000)
                page_errs: list[str] = []
                console_errs: list[str] = []
                page.on("pageerror", lambda e, _pe=page_errs: _pe.append(str(e)))
                page.on("console", lambda m, _ce=console_errs: _ce.append(m.text) if m.type == "error" else None)
                page.goto(f"{base_url}?sv_preview=1&sv_base=./sv-fixtures/{base_arg}")
                page.locator('#sv-card[data-sv-state="error"]').wait_for()
                txt = page.locator("#sv-card").inner_text()
                assert badge in txt and detail_needle in txt, f"{ename}: expected {badge}/{detail_needle}, got {txt}"
                assert "正常积累中" not in txt and "验证积累中" not in txt
                # Verify existing dashboard stays usable
                assert "模拟策略排行榜" in page.inner_text("main")
                assert "系统运行状态" in page.inner_text("main")
                page.locator(".tabs a").nth(1).click()
                page.wait_for_selector('.tabs a[href="#1"].on')
                page.locator(".tabs a").nth(0).click()
                page.locator('#sv-card[data-sv-state="error"]').wait_for()
                assert_clean(page, f"err-{ename}")
                if ename == "mismatch":
                    page.locator("#sv-card").scroll_into_view_if_needed()
                    screenshots.append(save_shot(page, "sv-mismatch-390.png"))
                assert not page_errs, f"{ename} pageerror: {page_errs}"
                if not allow_console_404:
                    assert not console_errs, f"{ename} console error: {console_errs}"
                page.close()
                results.append({"case": f"degrade_{ename}", "status": "pass"})

            # 4. XSS escaping verification
            pf_state["payload"] = make_pf_mock(int(meta["23d"]["common_days"]), str(meta["23d"]["cutoff_day"]))
            page = new_page(browser, viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
            page.set_default_timeout(6000)
            page_errs: list[str] = []
            page.on("pageerror", lambda e: page_errs.append(str(e)))
            page.goto(f"{base_url}?sv_preview=1&sv_base=./sv-fixtures/xss")
            page.locator("#sv-card[data-sv-days]").wait_for()
            page.locator("#sv-card details summary").nth(0).click()
            assert page.evaluate("() => window.__svXss === undefined"), "XSS payload executed!"
            assert "<script>" in page.locator("#sv-card").inner_text() or "<img" in page.locator("#sv-card").inner_text()
            assert page.locator("#sv-card img").count() == 0
            assert not page_errs, f"xss pageerror: {page_errs}"
            page.close()
            results.append({"case": "xss_escaping", "status": "pass"})

            browser.close()
    finally:
        server.shutdown()
        server.server_close()

    return {
        "ok": True,
        "errors": errors,
        "checks": results,
        "screenshots": screenshots,
        "screenshots_dir": str(SHOTS_DIR.relative_to(ROOT)),
    }


if __name__ == "__main__":
    print(json.dumps(run_check(), ensure_ascii=False, indent=2))

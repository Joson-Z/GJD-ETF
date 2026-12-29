"""Local Playwright mobile/desktop UI acceptance check for Strategy Validation Progress card."""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import mimetypes
import shutil
import tempfile
import sys
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Mapping, Sequence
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
SV_STALE_HOURS = 26.0
_PROTECTED_OUT_ROOTS = (
    ROOT / "dist",
    ROOT / "deploy",
    ROOT / "etf_monitor",
    ROOT / "tools",
    ROOT / "data" / "personal",
    ROOT / "data" / "paper-forward-backups",
    ROOT / "data" / "paper_forward.sqlite",
    ROOT / "data" / "history.sqlite",
    ROOT / "data" / "research.sqlite",
)


def _is_within(child: Path, parent: Path) -> bool:
    c = child.resolve()
    p = parent.resolve()
    return c == p or p in c.parents


def _rel_or_abs(path: Path) -> str:
    resolved = path.resolve()
    try:
        return str(resolved.relative_to(ROOT.resolve()))
    except ValueError:
        return str(resolved)


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _assert_safe_input_path(path: Path) -> Path:
    resolved = path.resolve()
    personal_dir = (ROOT / "data" / "personal").resolve()
    if _is_within(resolved, personal_dir):
        raise ValueError("禁止读取 data/personal 目录")
    return resolved


def _assert_safe_output_path(path: Path, *, forbidden_roots: Sequence[Path] = ()) -> Path:
    resolved = path.resolve()
    for prot in _PROTECTED_OUT_ROOTS:
        if _is_within(resolved, prot):
            raise ValueError(f"输出路径落在受保护目录内: {resolved}")
    for root in forbidden_roots:
        if _is_within(resolved, root):
            raise ValueError(f"输出路径不得落在只读输入目录内: out={resolved}, input={root.resolve()}")
    return resolved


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
        "mode": "simulated" if "模拟" in mode_label else "readonly_local",
        "state": "ok",
        "integrity_state": "ok",
        "stale": False,
        "published_at": now_iso,
        "due_day": latest_day,
        "latest_complete_day": latest_day,
        "min_days": 120,
        "protocol_sha256": "sim-ui",
        "backtest_separate_note": (
            "本地模拟验收夹具，非真实前瞻数据，不与起跑前历史回测混排。"
            if "模拟" in mode_label
            else "本榜仅统计真实前瞻逐日台账，不与起跑前历史回测混排。"
        ),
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


def make_health_mock(*, expected_trade_day: str = "2026-12-25", summary: str = "模拟正常") -> dict:
    now_iso = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
    return {
        "schema_version": 1,
        "as_of": now_iso,
        "calendar_day_type": "trading_day",
        "expected_trade_day": expected_trade_day,
        "overall_status": "green",
        "overall_label": "正常",
        "counts": {"green": 4, "yellow": 0, "red": 0},
        "services": [
            {"id": "monitor_qq", "name": "盯盘与QQ", "status": "green", "summary": summary, "actual_day": expected_trade_day},
            {"id": "data_refresh", "name": "行情更新", "status": "green", "summary": summary, "actual_day": expected_trade_day},
            {"id": "fund_review", "name": "场外复核", "status": "green", "summary": summary, "actual_day": expected_trade_day},
            {"id": "paper_forward", "name": "纸面前瞻", "status": "green", "summary": summary, "actual_day": expected_trade_day},
        ],
    }


def prepare_fixtures(work: Path, fixtures_dir: Path) -> dict[str, dict[str, str | int]]:
    ledger = work / "sim_paper_forward.sqlite"
    bench = work / "sim_H00300.json"
    fixtures_dir.mkdir()
    all_days = sv.build_simulated_ledger(ledger, bench, days=140)["sim_days"]
    meta: dict[str, dict[str, str | int]] = {}
    targets = [(f"{n}d", n) for n in (0, 1, 4, 5, 19, 20, 23, 40, 59, 60, 61, 119, 120, 140)]
    targets.append(("reviewed", 60))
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

    for name in ("frozen", "blocked", "inconsistent"):
        target = fixtures_dir / name
        shutil.copytree(fixtures_dir / "23d", target)
        path = target / "progress.json"
        doc = json.loads(path.read_text(encoding="utf-8"))
        if name == "inconsistent":
            doc["milestones"]["engineering_check"]["reached"] = False
        else:
            doc["status"] = "frozen_benchmark" if name == "frozen" else "blocked"
        path.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
        meta[name] = meta["23d"]

    for name, field, value in (
        ("index_batch", "batch_id", "cmp-other"),
        ("report_mode", "mode", "readonly_local"),
        ("report_source", "source_sha256", "0" * 64),
        ("report_review", "review_status", "review_completed"),
    ):
        target = fixtures_dir / name
        shutil.copytree(fixtures_dir / "23d", target)
        path = target / "reports" / ("index.json" if name == "index_batch" else "m020.json")
        changed = json.loads(path.read_text(encoding="utf-8"))
        changed[field] = value
        path.write_text(json.dumps(changed, ensure_ascii=False), encoding="utf-8")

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


def start_server(
    html: str,
    pf_state: dict,
    fixtures_dir: Path | None = None,
    *,
    mounts: Mapping[str, Path] | None = None,
    health_payload: Mapping[str, Any] | None = None,
    refresh_day: str = "2026-12-25",
):
    health_bytes = json.dumps(health_payload or make_health_mock(), ensure_ascii=False).encode("utf-8")
    resolved_mounts: dict[str, Path] = {}
    if fixtures_dir is not None:
        resolved_mounts["sv-fixtures"] = fixtures_dir.resolve()
    if mounts:
        for mount_name, mount_path in mounts.items():
            clean_name = str(mount_name).strip("/")
            if clean_name:
                resolved_mounts[clean_name] = Path(mount_path).resolve()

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
                self._send(200, "application/json; charset=utf-8", json.dumps({"state": "ok", "time": now_iso, "day": refresh_day}).encode("utf-8"))
                return
            for mount_name, mount_root in resolved_mounts.items():
                prefix = f"/guanchao/{mount_name}/"
                if path.startswith(prefix):
                    rel = path[len(prefix) :]
                    candidate = (mount_root / rel).resolve()
                    if mount_root not in candidate.parents or not candidate.is_file():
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


def save_shot(page, filename: str, *, full_page: bool = False, shots_dir: Path | None = None) -> dict[str, str]:
    target_dir = Path(shots_dir) if shots_dir is not None else SHOTS_DIR
    target_dir.mkdir(parents=True, exist_ok=True)
    repo_path = target_dir / filename
    page.screenshot(path=str(repo_path), full_page=full_page)
    return {
        "name": filename,
        "repo": _rel_or_abs(repo_path),
        "abs_path": str(repo_path.resolve()),
    }


def assert_clean(page, label: str):
    ov = page.locator("#view").evaluate("e => ({sw: e.scrollWidth, cw: e.clientWidth})")
    assert ov["sw"] <= ov["cw"], f"{label}: horizontal overflow {ov}"
    doc_ov = page.evaluate("() => ({sw: document.documentElement.scrollWidth, cw: document.documentElement.clientWidth})")
    assert doc_ov["sw"] <= doc_ov["cw"], f"{label}: document overflow {doc_ov}"
    txt = page.inner_text("body")
    for needle in SENSITIVE_NEEDLES:
        assert needle not in txt, f"{label}: leaked sensitive string {needle}"


def assert_roadmap(page, days: int, *, reviewed: bool = False) -> None:
    points = [5, 20, 40, 60] if days <= 60 else [60, 80, 100, 120]
    rows = page.locator("#sv-card .sv-road li").evaluate_all("""nodes => nodes.map(e => ({
        day: Number(e.dataset.day), reached: e.dataset.reached === 'true',
        current: e.getAttribute('aria-current') === 'step', state: e.querySelector('span').textContent,
        overflow: e.scrollWidth > e.clientWidth
    }))""")
    assert [row["day"] for row in rows] == points, (days, rows)
    upcoming = [n for n in points if n > days]
    assert [row["day"] for row in rows if row["current"]] == upcoming[:1], (days, rows)
    for row in rows:
        n = row["day"]
        assert row["reached"] == (days >= n) and not row["overflow"], (days, row)
        if n > days:
            state = f"剩 {n - days} 日"
        elif n == 5:
            state = "已到节点"
        elif n in (60, 120):
            state = "已复核" if reviewed and n == 60 else "待复核"
        else:
            state = "已出报告"
        assert row["state"] == state, (days, row, state)
    assert page.locator("#sv-card .sv-road p").count() == int(days < 20)


def run_check(*, shots_dir: Path | None = None, work_dir: Path | None = None) -> dict:
    target_shots = (
        _assert_safe_output_path(Path(shots_dir))
        if shots_dir is not None
        else SHOTS_DIR
    )
    target_shots.mkdir(parents=True, exist_ok=True)
    if work_dir is not None:
        safe_work = _assert_safe_output_path(Path(work_dir))
        safe_work.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="sv-ui-", dir=safe_work) as tmp:
            return _run_ui(Path(tmp), shots_dir=target_shots)
    if shots_dir is not None:
        with tempfile.TemporaryDirectory(prefix="sv-ui-") as tmp:
            return _run_ui(Path(tmp), shots_dir=target_shots)
    LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="sv-ui-", dir=LOCAL_DIR) as tmp:
        return _run_ui(Path(tmp), shots_dir=target_shots)


def _run_ui(work: Path, *, shots_dir: Path = SHOTS_DIR) -> dict:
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

            # 2. Both sides of the engineering, report and review boundaries.
            scenario_specs = [
                ("0d", ["等待首日结算", "0 日", "0/60", "模拟验收"], ["校验阻断", "状态异常"]),
                ("1d", ["第 5 日仅做工程核验", "1/60"], ["已出报告"]),
                ("4d", ["第 5 日仅做工程核验", "剩 1 日"], ["已到节点"]),
                ("5d", ["已到第 5 日工程核验节点", "0 份"], ["已出报告", "已复核"]),
                ("19d", ["第 20 日出首份报告", "0 份"], ["已出报告"]),
                ("20d", ["1 份", "初评", "已出报告"], ["已复核"]),
                ("40d", ["2 份", "40/60"], ["已复核"]),
                ("59d", ["2 份", "59/60"], ["首次正式评审待人工复核"]),
                ("61d", ["3 份", "首次正式评审待人工复核"], ["稳定性评审待人工复核"]),
                ("119d", ["5 份", "剩 1 日"], ["稳定性评审待人工复核"]),
                ("120d", ["6 份", "稳定性评审待人工复核"], ["已复核"]),
                ("frozen", ["基准缺失", "冻结"], ["已到节点"]),
                ("blocked", ["阻断待查"], ["已到节点"]),
                ("inconsistent", ["节点与有效共同日无法核对"], ["已到节点"]),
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
                    if sname in ("frozen", "blocked", "inconsistent"):
                        assert page.locator("#sv-card .sv-road").count() == 0
                    else:
                        assert_roadmap(page, int(meta[sname]["common_days"]), reviewed=sname == "reviewed")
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
                    if (w == 360 and sname in ("5d", "23d", "60d")) or (w == 390 and sname in ("5d", "20d", "23d", "60d", "61d", "120d", "140d", "frozen")) or (w == 1280 and sname == "140d"):
                        page.locator("#sv-card").evaluate("e => e.scrollIntoView({block: 'start'})")
                        screenshots.append(save_shot(page, f"sv-{sname}-{w}.png", shots_dir=shots_dir))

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
                            screenshots.append(save_shot(page, "sv-60d-expanded-390.png", shots_dir=shots_dir))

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
                            screenshots.append(save_shot(page, f"sv-report-{target_rep}-{w}.png", full_page=True, shots_dir=shots_dir))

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
                        screenshots.append(save_shot(page, f"sv-0d-{w}.png", shots_dir=shots_dir))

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
                ("index_batch", "报告待核对", "已隐藏报告入口", False),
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
                assert page.locator("#sv-card .sv-road").count() == 0, ename
                if ename == "index_batch":
                    assert page.locator("#sv-card .sv-rep-link").count() == 0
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
                    screenshots.append(save_shot(page, "sv-mismatch-390.png", shots_dir=shots_dir))
                assert not page_errs, f"{ename} pageerror: {page_errs}"
                if not allow_console_404:
                    assert not console_errs, f"{ename} console error: {console_errs}"
                page.close()
                results.append({"case": f"degrade_{ename}", "status": "pass"})

            # A bookmarked URL must not bypass index or report identity validation.
            pf_state["payload"] = make_pf_mock(23, str(meta["23d"]["cutoff_day"]))
            for entry, rid, expected in (
                ("23d", "m020", "本期表现"),
                ("23d", "m040", "不在本次验证索引内"),
                ("index_batch", "m020", "与进度不一致"),
                ("report_mode", "m020", "报告与索引、批次或来源不一致"),
                ("report_source", "m020", "报告与索引、批次或来源不一致"),
                ("report_review", "m020", "报告与索引、批次或来源不一致"),
            ):
                page = new_page(browser, viewport={"width": 360, "height": 800}, is_mobile=True, has_touch=True)
                page.set_default_timeout(6000)
                page_errs = []
                page.on("pageerror", lambda e, _pe=page_errs: _pe.append(str(e)))
                page.goto(f"{base_url}?sv_preview=1&sv_base=./sv-fixtures/{entry}#0/sv-report/{rid}")
                page.wait_for_function("s => document.querySelector('main').innerText.includes(s)", arg=expected)
                if expected != "本期表现":
                    assert "本期表现" not in page.inner_text("main")
                assert not page_errs, (entry, rid, page_errs)
                assert_clean(page, f"direct-{entry}-{rid}")
                page.close()
                results.append({"case": f"direct_{entry}_{rid}", "status": "pass"})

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
        "screenshots_dir": _rel_or_abs(shots_dir),
    }


def _collect_input_digests(report_dir: Path, site_json_path: Path | None = None) -> dict[str, str]:
    digests: dict[str, str] = {}
    prog_path = report_dir / "progress.json"
    if prog_path.is_file():
        digests["progress.json"] = _sha256_file(prog_path)
    reports_dir = report_dir / "reports"
    if reports_dir.is_dir():
        for fp in sorted(reports_dir.iterdir()):
            if fp.is_file() and (fp.name == "index.json" or fp.name.startswith("m")):
                digests[f"reports/{fp.name}"] = _sha256_file(fp)
    if site_json_path is not None and site_json_path.is_file():
        digests["paper-forward.json"] = _sha256_file(site_json_path)
    return digests


def _load_json_dict(path: Path) -> tuple[dict[str, Any] | None, str]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        return None, f"{path.name} 解析失败: {exc}"
    if not isinstance(raw, dict):
        return None, f"{path.name} 顶层不是 JSON 对象"
    return raw, ""


def _parse_iso_dt(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone(timedelta(hours=8)))
    return dt


def validate_report_dir_inputs(
    report_dir: Path,
    *,
    site_json_path: Path | None = None,
    expected_batch_id: str = sv.TARGET_BATCH_ID,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Strictly read-only structural & consistency pre-check for an explicit local report dir."""
    safe_dir = _assert_safe_input_path(Path(report_dir))
    safe_site = _assert_safe_input_path(Path(site_json_path)) if site_json_path is not None else None
    issues: list[dict[str, str]] = []
    digests = _collect_input_digests(safe_dir, safe_site)
    now_dt = now or datetime.now(timezone(timedelta(hours=8)))

    if not safe_dir.is_dir():
        issues.append({"code": "missing_report_dir", "message": f"本地报告目录不存在: {safe_dir}"})
        return {"ok": False, "issues": issues, "input_digests": digests}

    prog_path = safe_dir / "progress.json"
    if not prog_path.is_file():
        issues.append({"code": "missing_progress", "message": f"缺少 progress.json: {prog_path}"})
        return {"ok": False, "issues": issues, "input_digests": digests}

    prog, p_err = _load_json_dict(prog_path)
    if prog is None:
        issues.append({"code": "corrupt_progress", "message": p_err})
        return {"ok": False, "issues": issues, "input_digests": digests}

    batch_id = str(prog.get("batch_id") or "").strip()
    if not batch_id or (expected_batch_id and batch_id != expected_batch_id):
        issues.append(
            {
                "code": "wrong_batch",
                "message": f"progress.json 批次不符: actual={batch_id or '<empty>'} != expected={expected_batch_id}",
            }
        )

    mode = str(prog.get("mode") or "").strip()
    mode_label = str(prog.get("mode_label") or "")
    labels = {"simulated": sv.SIMULATED_LABEL, "readonly_local": sv.READONLY_LOCAL_LABEL}
    if labels.get(mode) != mode_label:
        issues.append({"code": "mode_mismatch", "message": "进度来源缺失或与展示标签不一致"})
    days = prog.get("verified_common_days")
    if not isinstance(days, int) or isinstance(days, bool) or days < 0:
        issues.append({"code": "invalid_progress_days", "message": f"verified_common_days 无效: {days!r}"})
        days = 0
    cutoff_day = str(prog.get("data_cutoff_day") or "")

    expected_versions = {sid: version for sid, version, *_ in sv.TARGET_PARTICIPANTS}

    def check_participants(rows: list, where: str) -> None:
        versions = {str(row.get("strategy_id")): row.get("version") for row in rows if isinstance(row, Mapping)}
        if len(rows) != len(expected_versions) or versions != expected_versions:
            issues.append({"code": "strategy_set_mismatch", "message": f"{where} 策略数量、编号或版本与冻结批次不一致"})

    prog_strats = prog.get("strategies")
    if not isinstance(prog_strats, list):
        issues.append({"code": "invalid_progress_strategies", "message": "progress.json 缺少策略数组 strategies"})
    else:
        if days or prog_strats:
            check_participants(prog_strats, "progress.json")
        seen_prog: set[str] = set()
        for row in prog_strats:
            sid = str(row.get("strategy_id") or "").strip() if isinstance(row, Mapping) else ""
            if not sid:
                issues.append({"code": "invalid_strategy_row", "message": "progress.json 存在缺少 strategy_id 的策略行"})
            elif sid in seen_prog:
                issues.append({"code": "duplicate_strategy_id", "message": f"progress.json 策略编号重复: {sid}"})
            else:
                seen_prog.add(sid)

    # Stale check on progress.json
    if prog.get("stale") is True:
        issues.append({"code": "stale_data", "message": "progress.json 已标记 stale=true（数据已过期）"})
    elif mode != "simulated":
        gen_dt = _parse_iso_dt(prog.get("generated_at"))
        if gen_dt is None:
            issues.append({"code": "stale_data", "message": "非模拟进度缺少有效 generated_at 时间戳"})
        elif gen_dt > now_dt:
            issues.append({"code": "stale_data", "message": "非模拟进度生成时间晚于检查时间"})
        elif (now_dt - gen_dt).total_seconds() > SV_STALE_HOURS * 3600:
            hrs = round((now_dt - gen_dt).total_seconds() / 3600.0, 1)
            issues.append({"code": "stale_data", "message": f"进度快照已过期（距今 {hrs} 小时未更新）"})

    # Reports index & file presence check
    index_path = safe_dir / "reports" / "index.json"
    index_doc: dict[str, Any] | None = None
    report_ids: list[str] = []
    if not index_path.is_file():
        issues.append({"code": "missing_report_index", "message": "缺少 reports/index.json"})
    else:
        index_doc, i_err = _load_json_dict(index_path)
        if index_doc is None:
            issues.append({"code": "corrupt_reports_index", "message": i_err})
        else:
            idx_batch = str(index_doc.get("batch_id") or "").strip()
            if index_doc.get("mode") != mode or index_doc.get("mode_label") != mode_label:
                issues.append({"code": "mode_mismatch", "message": "报告索引与进度来源不一致"})
            if not idx_batch or idx_batch != batch_id:
                issues.append(
                    {"code": "wrong_batch", "message": f"reports/index.json 批次 {idx_batch} 与 progress.json 批次 {batch_id} 不一致"}
                )
            entries = index_doc.get("entries")
            if not isinstance(entries, list):
                issues.append({"code": "corrupt_reports_index", "message": "reports/index.json 缺少 entries 数组"})
            else:
                if index_doc.get("report_count") != len(entries):
                    issues.append({"code": "corrupt_reports_index", "message": "报告总数与索引长度不一致"})
                seen_nodes = set()
                for entry in entries:
                    if not isinstance(entry, Mapping):
                        issues.append({"code": "corrupt_reports_index", "message": "报告索引条目无效"})
                        continue
                    mday = entry.get("milestone_day")
                    if type(mday) is not int or not 0 < mday <= days or mday % sv.REPORT_INTERVAL_DAYS:
                        issues.append({"code": "milestone_mismatch", "message": "报告索引引用了无效或尚未到期的节点"})
                        continue
                    rid = f"m{mday:03d}"
                    if rid in seen_nodes:
                        issues.append({"code": "duplicate_report", "message": f"报告节点 {rid} 重复"})
                        continue
                    seen_nodes.add(rid)
                    rel_json = entry.get("json_path")
                    if rel_json != f"reports/{rid}.json":
                        issues.append({"code": "missing_report", "message": f"{rid} 报告路径与节点不一致"})
                        continue
                    rpath = (safe_dir / rel_json).resolve()
                    if safe_dir not in rpath.parents or not rpath.is_file():
                        issues.append({"code": "missing_report", "message": f"索引引用的阶段报告缺失: {rel_json}"})
                        continue
                    rdoc, r_err = _load_json_dict(rpath)
                    if rdoc is None:
                        issues.append({"code": "corrupt_report", "message": r_err})
                        continue
                    identity = {"batch_id": batch_id, "milestone_day": mday,
                                "eval_rule_version": prog.get("eval_rule_version"),
                                "key": f"{batch_id}:{prog.get('eval_rule_version')}:{rid}"}
                    if (any(entry.get(k) != v or rdoc.get(k) != v for k, v in identity.items())
                            or rdoc.get("mode") != mode or rdoc.get("mode_label") != mode_label
                            or any(not entry.get(k) or rdoc.get(k) != entry[k]
                                   for k in ("cutoff_day", "source_sha256", "status"))
                            or str(rdoc.get("cutoff_day")) > cutoff_day):
                        issues.append({"code": "report_identity_mismatch", "message": f"{rid} 报告与索引、批次或来源不一致"})
                    if rdoc.get("report_digest") != sv._report_digest(rdoc):
                        issues.append({"code": "report_digest_mismatch", "message": f"{rid} 报告内容摘要不符"})
                    if entry.get("status") != "report_pending":
                        report_ids.append(rid)

    ms = prog.get("milestones") if isinstance(prog.get("milestones"), Mapping) else {}
    due_milestones = ms.get("due_report_milestones")
    if (not isinstance(due_milestones, list) or len(due_milestones) != days // sv.REPORT_INTERVAL_DAYS
            or any(type(m) is not int or m != n * sv.REPORT_INTERVAL_DAYS
                   for n, m in enumerate(due_milestones, 1))):
        issues.append({"code": "milestone_mismatch", "message": "应生成的报告节点与共同交易日数不一致"})
        due_milestones = []
    bench_avail = bool(prog.get("benchmark_available"))
    if bench_avail and prog.get("status") not in ("blocked", "frozen_benchmark"):
        for mday in due_milestones:
            rid = f"m{mday:03d}"
            rpath = safe_dir / "reports" / f"{rid}.json"
            if not rpath.is_file():
                issues.append({"code": "missing_report", "message": f"到期节点第 {mday} 日报告缺失: reports/{rid}.json"})
            elif rid not in report_ids:
                issues.append({"code": "missing_report", "message": f"reports/index.json 缺少到期节点 {rid} 条目"})

    # Site JSON check when explicitly provided
    site_doc: dict[str, Any] | None = None
    if safe_site is not None:
        if not safe_site.is_file():
            issues.append({"code": "missing_site_json", "message": f"指定的 paper-forward.json 不存在: {safe_site}"})
        else:
            site_doc, s_err = _load_json_dict(safe_site)
            if site_doc is None:
                issues.append({"code": "corrupt_site_json", "message": s_err})
            else:
                if site_doc.get("stale") is True:
                    issues.append({"code": "stale_data", "message": "paper-forward.json 标记 stale=true（数据已过期）"})
                s_mode = str(site_doc.get("mode") or "").strip().lower()
                if s_mode in ("simulated", "demo") and mode != "simulated":
                    issues.append({"code": "mode_mismatch", "message": "paper-forward.json 为模拟模式，但 progress.json 非模拟模式"})
                elif s_mode in ("readonly_local", "real", "production", "live") and mode == "simulated":
                    issues.append({"code": "mode_mismatch", "message": "paper-forward.json 标为真实模式，但 progress.json 为模拟模式"})

                lb = site_doc.get("leaderboard")
                if not isinstance(lb, Mapping):
                    issues.append({"code": "missing_leaderboard", "message": "paper-forward.json 缺少 leaderboard 对象"})
                else:
                    lb_batch = str(lb.get("batch_id") or "").strip()
                    if lb_batch != batch_id:
                        issues.append(
                            {"code": "wrong_batch", "message": f"paper-forward.json 榜单批次 {lb_batch or '<empty>'} != {batch_id}"}
                        )
                    if isinstance(lb.get("common_days"), int) and lb.get("common_days") != days:
                        issues.append(
                            {
                                "code": "leaderboard_mismatch",
                                "message": f"有效共同日不一致: site={lb.get('common_days')} vs progress={days}",
                            }
                        )
                    if str(lb.get("latest_complete_day") or "") and cutoff_day and str(lb.get("latest_complete_day")) != cutoff_day:
                        issues.append(
                            {
                                "code": "leaderboard_mismatch",
                                "message": f"截至日不一致: site={lb.get('latest_complete_day')} vs progress={cutoff_day}",
                            }
                        )
                    wins = lb.get("windows")
                    if not isinstance(wins, Mapping):
                        issues.append({"code": "missing_window", "message": "paper-forward.json 榜单缺少 windows 对象"})
                    else:
                        req_windows = ["since_start"]
                        if days >= 20:
                            req_windows.append("20d")
                        if days >= 60:
                            req_windows.append("60d")
                        for wkey in req_windows:
                            wobj = wins.get(wkey)
                            if not isinstance(wobj, Mapping):
                                issues.append({"code": "missing_window", "message": f"paper-forward.json 缺少必验窗口 {wkey}"})
                                continue
                            rows = wobj.get("rows")
                            if not isinstance(rows, list):
                                issues.append({"code": "missing_window", "message": f"paper-forward.json 窗口 {wkey} 缺少 rows 列表"})
                                continue
                            check_participants(rows, wkey)
                            seen_sids: set[str] = set()
                            for r in rows:
                                sid = str(r.get("strategy_id") or "").strip() if isinstance(r, Mapping) else ""
                                if not sid:
                                    issues.append({"code": "invalid_strategy_row", "message": f"窗口 {wkey} 存在缺少 strategy_id 的行"})
                                elif sid in seen_sids:
                                    issues.append(
                                        {"code": "duplicate_strategy_id", "message": f"窗口 {wkey} 策略编号重复: {sid}"}
                                    )
                                else:
                                    seen_sids.add(sid)

    return {
        "ok": not issues,
        "issues": issues,
        "report_dir": str(safe_dir),
        "site_json_path": str(safe_site) if safe_site is not None else "",
        "mode": mode,
        "mode_label": mode_label,
        "batch_id": batch_id,
        "verified_common_days": days,
        "data_cutoff_day": cutoff_day,
        "report_ids": report_ids,
        "zero_reports": len(report_ids) == 0,
        "progress": prog,
        "index": index_doc,
        "site_json": site_doc,
        "input_digests": digests,
    }


def _prepare_negative_clones(
    neg_dir: Path,
    progress_doc: Mapping[str, Any],
    index_doc: Mapping[str, Any] | None,
    report_ids: Sequence[str],
) -> dict[str, Any]:
    """Create isolated temp-only degradation fixtures derived from progress_doc without mutating inputs."""
    neg_dir.mkdir(parents=True, exist_ok=True)
    base_index = (
        copy.deepcopy(dict(index_doc))
        if isinstance(index_doc, Mapping)
        else {
            "schema_version": "1.0.0",
            "eval_rule_version": str(progress_doc.get("eval_rule_version") or "sv-v1.0.0"),
            "batch_id": str(progress_doc.get("batch_id") or sv.TARGET_BATCH_ID),
            "mode": str(progress_doc.get("mode") or "simulated"),
            "mode_label": str(progress_doc.get("mode_label") or sv.SIMULATED_LABEL),
            "updated_at": str(progress_doc.get("generated_at") or ""),
            "report_count": 0,
            "entries": [],
        }
    )

    def _write_clone(subdir: Path, prog_obj: Mapping[str, Any], idx_obj: Mapping[str, Any] | None = None) -> None:
        (subdir / "reports").mkdir(parents=True, exist_ok=True)
        (subdir / "progress.json").write_text(json.dumps(dict(prog_obj), ensure_ascii=False), encoding="utf-8")
        if idx_obj is not None:
            (subdir / "reports" / "index.json").write_text(json.dumps(dict(idx_obj), ensure_ascii=False), encoding="utf-8")

    # 1. Wrong batch (empty batch_id -> schema error in app.html)
    p_wb = copy.deepcopy(dict(progress_doc))
    p_wb["batch_id"] = ""
    _write_clone(neg_dir / "wrong-batch-empty", p_wb, base_index)

    # 2. Wrong batch blocked (explicit blocked status with wrong_batch blocker)
    p_blk = copy.deepcopy(dict(progress_doc))
    p_blk["status"] = "blocked"
    p_blk["status_label"] = "阻断待查"
    p_blk["blockers"] = [
        {"day": str(p_blk.get("data_cutoff_day") or ""), "code": "wrong_batch", "reason": "站点榜单批次与目标批次 cmp-20261228 不一致"}
    ]
    _write_clone(neg_dir / "wrong-batch-blocked", p_blk, base_index)

    # 3. Missing report file (index lists report_id, but reports/<rid>.json is missing -> HTTP 404 on click)
    target_missing_rid = report_ids[-1] if report_ids else "m020"
    p_mr = copy.deepcopy(dict(progress_doc))
    idx_mr = copy.deepcopy(base_index)
    if not idx_mr.get("entries"):
        synthetic_entry = {
            "key": f"{p_mr.get('batch_id', sv.TARGET_BATCH_ID)}:sv-v1.0.0:{target_missing_rid}",
            "batch_id": str(p_mr.get("batch_id") or sv.TARGET_BATCH_ID),
            "milestone_day": int(target_missing_rid[1:]),
            "milestone_label": f"第{int(target_missing_rid[1:])}日阶段报告",
            "cutoff_day": str(p_mr.get("data_cutoff_day") or ""),
            "status": "settled",
            "review_status": "not_required",
            "json_path": f"reports/{target_missing_rid}.json",
            "md_path": f"reports/{target_missing_rid}.md",
            "revision_count": 0,
        }
        idx_mr["entries"] = [synthetic_entry]
        idx_mr["report_count"] = 1
        p_mr["latest_report"] = synthetic_entry
    _write_clone(neg_dir / "missing-report", p_mr, idx_mr)
    # Intentionally DO NOT write reports/{target_missing_rid}.json so clicking triggers HTTP 404!

    # 4. Stale via explicit stale=true flag
    p_sf = copy.deepcopy(dict(progress_doc))
    p_sf["stale"] = True
    _write_clone(neg_dir / "stale-flag", p_sf, base_index)

    # 5. Stale via expired timestamp (>26h) on readonly_local mode
    p_sa = copy.deepcopy(dict(progress_doc))
    p_sa["mode"] = "readonly_local"
    p_sa["mode_label"] = sv.READONLY_LOCAL_LABEL
    p_sa["stale"] = False
    p_sa["generated_at"] = (datetime.now(timezone(timedelta(hours=8))) - timedelta(hours=72)).isoformat(timespec="seconds")
    _write_clone(neg_dir / "stale-age", p_sa, base_index)

    # 6. Mismatch & missing-window clone (uses valid progress_doc, paired with mutated site JSON in browser)
    _write_clone(neg_dir / "valid-clone", progress_doc, base_index)

    return {"target_missing_rid": target_missing_rid}


def run_report_dir_check(
    report_dir: Path,
    *,
    shots_dir: Path,
    site_json_path: Path | None = None,
    out_json_path: Path | None = None,
    viewports: Sequence[tuple[int, int]] = ((360, 800), (390, 844)),
    prefix: str = "",
    run_negative_checks: bool = True,
    tmp_root: Path | None = None,
) -> dict[str, Any]:
    """Run Playwright mobile acceptance explicitly driven by a local validation report directory."""
    safe_report_dir = _assert_safe_input_path(Path(report_dir))
    safe_site_path = _assert_safe_input_path(Path(site_json_path)) if site_json_path is not None else None
    forbidden_inputs = [safe_report_dir] + ([safe_site_path.parent] if safe_site_path is not None else [])
    safe_shots_dir = _assert_safe_output_path(Path(shots_dir), forbidden_roots=forbidden_inputs)
    safe_out_json = (
        _assert_safe_output_path(Path(out_json_path), forbidden_roots=forbidden_inputs)
        if out_json_path is not None
        else None
    )

    precheck = validate_report_dir_inputs(safe_report_dir, site_json_path=safe_site_path)
    digests_before = dict(precheck.get("input_digests") or {})

    def _emit(payload: dict[str, Any]) -> dict[str, Any]:
        if safe_out_json is not None:
            safe_out_json.parent.mkdir(parents=True, exist_ok=True)
            safe_out_json.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            payload["out_json_path"] = _rel_or_abs(safe_out_json)
        return payload

    if not precheck["ok"]:
        digests_after = _collect_input_digests(safe_report_dir, safe_site_path)
        return _emit(
            {
                "ok": False,
                "stage": "precheck",
                "report_dir": _rel_or_abs(safe_report_dir),
                "site_json_path": _rel_or_abs(safe_site_path) if safe_site_path else "",
                "input_digests_before": digests_before,
                "input_digests_after": digests_after,
                "all_inputs_unchanged": digests_before == digests_after,
                "issues": precheck["issues"],
                "checks": [],
                "interactions": [],
                "negative_checks": [],
                "screenshots": [],
                "external_requests": [],
            }
        )

    prog = precheck["progress"]
    index_doc = precheck["index"]
    mode = str(precheck["mode"])
    mode_label = str(precheck["mode_label"])
    days = int(precheck["verified_common_days"])
    cutoff_day = str(precheck["data_cutoff_day"])
    batch_id = str(precheck["batch_id"])
    report_ids: list[str] = list(precheck["report_ids"])
    report_count = len(report_ids)

    base_site_payload = (
        copy.deepcopy(precheck["site_json"])
        if isinstance(precheck.get("site_json"), Mapping)
        else make_pf_mock(days, cutoff_day or "2026-12-28", mode_label=mode_label)
    )
    html = build_app_html()
    pf_state = {"payload": copy.deepcopy(base_site_payload)}
    health_payload = make_health_mock(
        expected_trade_day=cutoff_day or "2026-12-28",
        summary="模拟正常" if mode == "simulated" else "本地快照只读",
    )

    if tmp_root is not None:
        safe_tmp = _assert_safe_output_path(Path(tmp_root), forbidden_roots=forbidden_inputs)
        safe_tmp.mkdir(parents=True, exist_ok=True)
        tmp_ctx = tempfile.TemporaryDirectory(prefix="sv-report-ui-", dir=safe_tmp)
    else:
        tmp_ctx = tempfile.TemporaryDirectory(prefix="sv-report-ui-")

    checks: list[dict[str, Any]] = []
    interactions: list[dict[str, Any]] = []
    negative_checks: list[dict[str, Any]] = []
    screenshots: list[dict[str, str]] = []
    external_requests: list[str] = []
    errors: list[str] = []

    with tmp_ctx as tmp_dir_str:
        neg_dir = Path(tmp_dir_str) / "neg"
        neg_meta = _prepare_negative_clones(neg_dir, prog, index_doc, report_ids)
        server, base_url = start_server(
            html,
            pf_state,
            mounts={"sv-target": safe_report_dir, "sv-neg": neg_dir},
            health_payload=health_payload,
            refresh_day=cutoff_day or "2026-12-28",
        )

        def new_page(browser, **options):
            page = browser.new_page(service_workers="block", **options)

            def _route_guard(route):
                url = route.request.url
                if url.startswith(base_url):
                    route.continue_()
                else:
                    external_requests.append(url)
                    route.abort()

            page.route("**/*", _route_guard)
            return page

        try:
            safe_shots_dir.mkdir(parents=True, exist_ok=True)
            with sync_playwright() as pw:
                browser = pw.chromium.launch(channel="msedge", headless=True)

                # 1. Default-off isolation + explicit report-dir acceptance on each mobile viewport
                for w, h in viewports:
                    # 1a. Default-off check
                    pf_state["payload"] = copy.deepcopy(base_site_payload)
                    page = new_page(browser, viewport={"width": w, "height": h}, is_mobile=w < 500, has_touch=w < 500)
                    page.set_default_timeout(8000)
                    reqs: list[str] = []
                    page_errs: list[str] = []
                    page.on("request", lambda r, _r=reqs: _r.append(r.url))
                    page.on("pageerror", lambda e, _pe=page_errs: _pe.append(str(e)))
                    page.goto(base_url)
                    page.locator("#pf-slot article").first.wait_for()
                    page.locator('#system-health-card[data-overall="green"][data-health-state="ok"]').wait_for()
                    forbidden = [
                        u for u in reqs if any(k in u for k in ("sv-target", "sv-neg", "strategy-validation", "progress.json", "reports/"))
                    ]
                    assert not forbidden, f"default-off leaked requests at {w}px: {forbidden}"
                    assert page.locator("#sv-slot").count() == 0, f"default-off rendered #sv-slot at {w}px"
                    assert page.locator("#sv-card").count() == 0, f"default-off rendered #sv-card at {w}px"
                    assert_clean(page, f"report-default-off-{w}")
                    assert not page_errs, f"default-off pageerror@{w}: {page_errs}"
                    page.close()
                    checks.append({"case": f"default_off_{w}px", "status": "pass"})

                    # 1b. Explicit report-dir preview & interactions
                    pf_state["payload"] = copy.deepcopy(base_site_payload)
                    page = new_page(browser, viewport={"width": w, "height": h}, is_mobile=w < 500, has_touch=w < 500)
                    page.set_default_timeout(8000)
                    page_errs = []
                    console_errs: list[str] = []
                    page.on("pageerror", lambda e, _pe=page_errs: _pe.append(str(e)))
                    page.on("console", lambda m, _ce=console_errs: _ce.append(m.text) if m.type == "error" else None)

                    page.goto(f"{base_url}?sv_preview=1&sv_base=./sv-target")
                    page.locator("#sv-card[data-sv-days]").wait_for()
                    page.locator("#pf-slot article").first.wait_for()
                    page.locator('#system-health-card[data-overall="green"][data-health-state="ok"]').wait_for()

                    order_ok = page.evaluate(
                        "() => { const pf=document.querySelector('#pf-slot'); const sv=document.querySelector('#sv-slot'); return Boolean(pf && sv && pf.nextElementSibling===sv); }"
                    )
                    assert order_ok, f"@{w}: #sv-slot is not immediately below #pf-slot"

                    card_text = page.locator("#sv-card").inner_text()
                    pf_text = page.locator("#pf-slot").inner_text()
                    assert batch_id in card_text, f"@{w}: missing batch_id {batch_id}"
                    assert f"{days} 日" in card_text, f"@{w}: missing '{days} 日'"
                    assert f"{report_count} 份" in card_text, f"@{w}: missing '{report_count} 份'"
                    if cutoff_day:
                        assert cutoff_day in card_text, f"@{w}: missing cutoff_day {cutoff_day}"

                    if mode == "simulated":
                        assert "模拟验收" in card_text and "非真实前瞻数据" in card_text, f"@{w}: missing simulated source banner"
                    else:
                        assert "模拟验收" not in card_text and "本地合成台账" not in card_text, f"@{w}: real snapshot rendered simulated banner"
                        assert "真实前瞻" in pf_text, f"@{w}: real snapshot missing real-forward marker"

                    if report_count == 0:
                        assert "收益复算已通过" not in card_text and "收益已核验" not in card_text, f"@{w}: zero-report card claimed return verified"

                    assert_clean(page, f"report-card-{days}d-{w}")
                    page.locator("#sv-card").evaluate("e => e.scrollIntoView({block: 'start'})")
                    screenshots.append(save_shot(page, f"{prefix}sv-card-{days}d-{w}.png", shots_dir=safe_shots_dir))
                    interactions.append(
                        {
                            "viewport": f"{w}x{h}",
                            "action": "render_card",
                            "days": days,
                            "report_count": report_count,
                            "source_mode": mode,
                            "ok": True,
                        }
                    )

                    # Leaderboard window tab interaction (same snapshot drives leaderboard & progress card)
                    if page.locator('#pf-slot button[data-lbw="20d"]').count() > 0:
                        page.locator('#pf-slot button[data-lbw="20d"]').click()
                        page.wait_for_selector('#pf-slot button[data-lbw="20d"].on')
                        lb_20_txt = page.locator("#pf-slot").inner_text()
                        if days < 20:
                            assert ("不足 20 日" in lb_20_txt) or ("样本不足" in lb_20_txt), (
                                f"@{w}: <20d 20d tab did not indicate insufficient sample: {lb_20_txt}"
                            )
                        assert_clean(page, f"lb-20d-{w}")
                        if days >= 60 and page.locator('#pf-slot button[data-lbw="60d"]').count() > 0:
                            page.locator('#pf-slot button[data-lbw="60d"]').click()
                            page.wait_for_selector('#pf-slot button[data-lbw="60d"].on')
                            assert_clean(page, f"lb-60d-{w}")
                        page.locator('#pf-slot button[data-lbw="since_start"]').click()
                        page.wait_for_selector('#pf-slot button[data-lbw="since_start"].on')
                        interactions.append({"viewport": f"{w}x{h}", "action": "leaderboard_window_tabs", "ok": True})

                    # Expand all 3 details sections
                    details_count = page.locator("#sv-card details summary").count()
                    for idx in range(details_count):
                        page.locator("#sv-card details summary").nth(idx).click()
                    exp_txt = page.locator("#sv-card").inner_text()
                    for q in ("Q001", "Q002", "Q003", "Q004", "Q005", "未评估"):
                        assert q in exp_txt, f"@{w}: expanded card missing {q}"
                    if report_count == 0:
                        assert "尚无已生成阶段报告" in exp_txt, f"@{w}: zero-report expanded view missing empty-report note"
                        assert "收益复算已通过" not in exp_txt and "收益已核验" not in exp_txt
                    assert_clean(page, f"report-card-expanded-{days}d-{w}")
                    if w == 390:
                        page.locator("#sv-card details").nth(0).evaluate("e => e.scrollIntoView({block: 'start'})")
                        screenshots.append(save_shot(page, f"{prefix}sv-card-expanded-{days}d-{w}.png", shots_dir=safe_shots_dir))
                    interactions.append({"viewport": f"{w}x{h}", "action": "expand_details", "count": details_count, "ok": True})

                    # Navigate to latest milestone report & back when reports exist
                    if report_ids:
                        target_rid = report_ids[-1]
                        page.locator(f'#sv-card a[href="#0/sv-report/{target_rid}"]').first.click()
                        page.wait_for_function("() => document.querySelector('main').innerText.includes('本期表现')")
                        rep_txt = page.inner_text("main")
                        assert "累计表现" in rep_txt and "不自动通过" in rep_txt and "未评估" in rep_txt
                        if mode == "simulated":
                            assert "模拟验收" in rep_txt and "非真实前瞻数据" in rep_txt
                        else:
                            assert "模拟验收" not in rep_txt
                        if target_rid == "m060":
                            assert "首次正式评审" in rep_txt
                        assert_clean(page, f"report-view-{target_rid}-{w}")
                        screenshots.append(
                            save_shot(page, f"{prefix}sv-report-{target_rid}-{w}.png", full_page=True, shots_dir=safe_shots_dir)
                        )
                        # Test refresh button & reload
                        page.locator("#svRefresh").click()
                        page.wait_for_function("() => document.querySelector('main').innerText.includes('本期表现')")
                        if w == 390:
                            page.reload()
                            page.wait_for_function("() => document.querySelector('main').innerText.includes('本期表现')")
                        page.locator('main a[href="#0"]').first.click()
                        page.locator("#sv-card[data-sv-days]").wait_for()
                        assert_clean(page, f"report-back-{target_rid}-{w}")
                        interactions.append(
                            {
                                "viewport": f"{w}x{h}",
                                "action": "open_refresh_back_report",
                                "report_id": target_rid,
                                "ok": True,
                            }
                        )

                    # Bottom tab switching on 390px
                    if w == 390:
                        for tab_idx in (1, 2, 3, 4, 0):
                            page.locator(".tabs a").nth(tab_idx).click()
                            page.wait_for_selector(f'.tabs a[href="#{tab_idx}"].on')
                        page.locator("#sv-card[data-sv-days]").wait_for()
                        assert_clean(page, f"tab-switch-{w}")
                        interactions.append({"viewport": f"{w}x{h}", "action": "bottom_tab_switch", "ok": True})

                    assert not page_errs, f"@{w} pageerror: {page_errs}"
                    assert not console_errs, f"@{w} console error: {console_errs}"
                    page.close()
                    checks.append({"case": f"report_dir_{days}d_{w}px", "status": "pass"})

                # 2. Negative / degradation checks (wrong batch, missing window, duplicate ID, missing report, stale)
                if run_negative_checks:
                    # 2a. Pre-validator rejection checks on temp clones (wrong_batch, missing_window, duplicate_strategy_id)
                    neg_pre_dir = Path(tmp_dir_str) / "neg_pre"
                    shutil.copytree(safe_report_dir, neg_pre_dir / "valid")
                    site_tmp = neg_pre_dir / "site.json"

                    # Wrong batch in site_json
                    s_wb = copy.deepcopy(base_site_payload)
                    s_wb["leaderboard"]["batch_id"] = "cmp-wrong-batch"
                    site_tmp.write_text(json.dumps(s_wb, ensure_ascii=False), encoding="utf-8")
                    r_wb = validate_report_dir_inputs(neg_pre_dir / "valid", site_json_path=site_tmp)
                    assert not r_wb["ok"] and any(i["code"] == "wrong_batch" for i in r_wb["issues"])
                    negative_checks.append({"case": "precheck_wrong_batch", "expected": "wrong_batch", "status": "pass"})

                    # Missing window in site_json
                    s_mw = copy.deepcopy(base_site_payload)
                    drop_win = "60d" if days >= 60 else ("20d" if days >= 20 else "since_start")
                    s_mw["leaderboard"]["windows"].pop(drop_win, None)
                    site_tmp.write_text(json.dumps(s_mw, ensure_ascii=False), encoding="utf-8")
                    r_mw = validate_report_dir_inputs(neg_pre_dir / "valid", site_json_path=site_tmp)
                    assert not r_mw["ok"] and any(i["code"] == "missing_window" for i in r_mw["issues"])
                    negative_checks.append({"case": f"precheck_missing_window_{drop_win}", "expected": "missing_window", "status": "pass"})

                    # Duplicate strategy_id in site_json window rows
                    s_dup = copy.deepcopy(base_site_payload)
                    s_rows = s_dup["leaderboard"]["windows"]["since_start"]["rows"]
                    if s_rows:
                        s_rows.append(copy.deepcopy(s_rows[0]))
                    site_tmp.write_text(json.dumps(s_dup, ensure_ascii=False), encoding="utf-8")
                    r_dup = validate_report_dir_inputs(neg_pre_dir / "valid", site_json_path=site_tmp)
                    assert not r_dup["ok"] and any(i["code"] == "duplicate_strategy_id" for i in r_dup["issues"])
                    negative_checks.append({"case": "precheck_duplicate_strategy_id", "expected": "duplicate_strategy_id", "status": "pass"})

                    # 2b. Live UI prompt checks at 390px for wrong_batch, mismatch/missing_window, missing_report, stale
                    ui_neg_specs = [
                        ("wrong_batch_empty", "./sv-neg/wrong-batch-empty", "状态异常", "缺少批次标识", False),
                        ("wrong_batch_blocked", "./sv-neg/wrong-batch-blocked", "阻断待查", "wrong_batch", False),
                        ("missing_progress_404", "./sv-neg/does-not-exist", "文件缺失", "404", True),
                        ("stale_flag", "./sv-neg/stale-flag", "快照已过期", "stale=true", False),
                        ("stale_age_72h", "./sv-neg/stale-age", "快照已过期", "小时未更新", False),
                        ("mismatch_cutoff", "./sv-neg/valid-clone", "口径不一致", "不一致", False),
                    ]
                    for case_name, sv_base_arg, badge_needle, detail_needle, allow_404 in ui_neg_specs:
                        if case_name == "mismatch_cutoff":
                            pf_mut = copy.deepcopy(base_site_payload)
                            pf_mut["leaderboard"]["common_days"] = days + 3
                            pf_mut["leaderboard"]["latest_complete_day"] = "2027-09-30"
                            pf_state["payload"] = pf_mut
                        else:
                            pf_state["payload"] = copy.deepcopy(base_site_payload)
                        page = new_page(browser, viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
                        page.set_default_timeout(8000)
                        page_errs = []
                        console_errs = []
                        page.on("pageerror", lambda e, _pe=page_errs: _pe.append(str(e)))
                        page.on("console", lambda m, _ce=console_errs: _ce.append(m.text) if m.type == "error" else None)
                        page.goto(f"{base_url}?sv_preview=1&sv_base={sv_base_arg}")
                        page.locator('#sv-card[data-sv-state="error"]').wait_for()
                        txt = page.locator("#sv-card").inner_text()
                        assert badge_needle in txt and detail_needle in txt, f"{case_name}: expected {badge_needle}/{detail_needle}, got {txt}"
                        assert "正常积累中" not in txt and "验证积累中" not in txt
                        assert_clean(page, f"neg-{case_name}")
                        if case_name in ("stale_flag", "wrong_batch_blocked"):
                            page.locator("#sv-card").evaluate("e => e.scrollIntoView({block: 'start'})")
                            screenshots.append(save_shot(page, f"{prefix}sv-neg-{case_name}-390.png", shots_dir=safe_shots_dir))
                        assert not page_errs, f"{case_name} pageerror: {page_errs}"
                        if not allow_404:
                            assert not console_errs, f"{case_name} console error: {console_errs}"
                        page.close()
                        negative_checks.append(
                            {
                                "case": f"ui_{case_name}",
                                "badge": badge_needle,
                                "detail": detail_needle,
                                "status": "pass",
                            }
                        )

                    # 2c. Missing milestone report file click-through check (index lists report, file returns 404)
                    pf_state["payload"] = copy.deepcopy(base_site_payload)
                    missing_rid = str(neg_meta["target_missing_rid"])
                    page = new_page(browser, viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
                    page.set_default_timeout(8000)
                    page_errs = []
                    page.on("pageerror", lambda e, _pe=page_errs: _pe.append(str(e)))
                    page.goto(f"{base_url}?sv_preview=1&sv_base=./sv-neg/missing-report")
                    page.locator("#sv-card[data-sv-days]").wait_for()
                    page.locator(f'#sv-card a[href="#0/sv-report/{missing_rid}"]').first.click()
                    page.wait_for_function("() => document.querySelector('main').innerText.includes('加载失败')")
                    err_main = page.inner_text("main")
                    assert "报告文件缺失" in err_main and "404" in err_main, f"missing_report view unexpected text: {err_main}"
                    assert_clean(page, "neg-missing-report")
                    screenshots.append(save_shot(page, f"{prefix}sv-neg-missing-report-390.png", shots_dir=safe_shots_dir))
                    page.locator('main a[href="#0"]').first.click()
                    page.locator("#sv-card[data-sv-days]").wait_for()
                    assert not page_errs, f"missing_report pageerror: {page_errs}"
                    page.close()
                    negative_checks.append(
                        {
                            "case": "ui_missing_report_404",
                            "report_id": missing_rid,
                            "badge": "加载失败",
                            "detail": "报告文件缺失（HTTP 404）",
                            "status": "pass",
                        }
                    )

                browser.close()
        finally:
            server.shutdown()
            server.server_close()

    digests_after = _collect_input_digests(safe_report_dir, safe_site_path)
    all_unchanged = digests_before == digests_after
    if not all_unchanged:
        errors.append("输入报告或站点 JSON 摘要在验收后发生变化")
    if external_requests:
        errors.append(f"检测到外部网络请求: {external_requests[:5]}")

    return _emit(
        {
            "ok": not errors,
            "mode": mode,
            "mode_label": mode_label,
            "batch_id": batch_id,
            "verified_common_days": days,
            "data_cutoff_day": cutoff_day,
            "report_count": report_count,
            "report_ids": report_ids,
            "report_dir": _rel_or_abs(safe_report_dir),
            "site_json_path": _rel_or_abs(safe_site_path) if safe_site_path else "",
            "screenshots_dir": _rel_or_abs(safe_shots_dir),
            "viewports": [f"{w}x{h}" for w, h in viewports],
            "input_digests_before": digests_before,
            "input_digests_after": digests_after,
            "all_inputs_unchanged": all_unchanged,
            "external_requests": external_requests,
            "errors": errors,
            "checks": checks,
            "interactions": interactions,
            "negative_checks": negative_checks,
            "screenshots": screenshots,
        }
    )


def _parse_viewports(raw: str) -> list[tuple[int, int]]:
    out: list[tuple[int, int]] = []
    for item in raw.split(","):
        tok = item.strip().lower()
        if not tok:
            continue
        if "x" in tok:
            w_s, h_s = tok.split("x", 1)
            out.append((int(w_s), int(h_s)))
        else:
            w = int(tok)
            out.append((w, 800 if w <= 360 else (844 if w <= 430 else 800)))
    if not out:
        raise ValueError("至少需要一个有效视口，例如 360x800,390x844")
    return out


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="tools.check_strategy_validation_ui",
        description="观潮策略验证进度卡本地 Playwright 手机/桌面验收入口（默认保持原预览验收，支持显式指定核验报告目录）",
    )
    p.add_argument(
        "--report-dir",
        "--validation-dir",
        dest="report_dir",
        type=Path,
        default=None,
        help="显式指定某次核验生成的本地报告目录（含 progress.json 与 reports/）",
    )
    p.add_argument(
        "--check-json",
        type=Path,
        default=None,
        help="可选：从 check_validation_bundle 生成的 check.json 自动解析 validation_dir 与 paper-forward.json",
    )
    p.add_argument(
        "--site-json",
        type=Path,
        default=None,
        help="可选：与报告目录同源的 paper-forward.json，供手机端同时驱动五策略榜单与进度卡",
    )
    p.add_argument(
        "--shots-dir",
        "--screenshots-dir",
        dest="shots_dir",
        type=Path,
        default=None,
        help="截图输出目录（默认保持原 data/strategy-validation-local/codex-screenshots）",
    )
    p.add_argument("--out-json", type=Path, default=None, help="可选：保存验收与交互记录 JSON")
    p.add_argument("--tmp-dir", type=Path, default=None, help="可选：显式指定临时目录（避免写入默认本地目录）")
    p.add_argument("--prefix", default="", help="可选：截图文件名前缀")
    p.add_argument("--viewports", default="360x800,390x844", help="报告目录模式视口列表，默认 360x800,390x844")
    p.add_argument("--no-negative-checks", action="store_true", help="跳过临时克隆反例检查（默认开启）")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    report_dir = args.report_dir
    site_json = args.site_json
    if args.check_json is not None:
        safe_cj = _assert_safe_input_path(args.check_json)
        cj_doc, cj_err = _load_json_dict(safe_cj)
        if cj_doc is None:
            print(json.dumps({"ok": False, "error": cj_err}, ensure_ascii=False, indent=2), file=sys.stderr)
            return 2
        if report_dir is None and cj_doc.get("validation_dir"):
            report_dir = Path(str(cj_doc["validation_dir"]))
        if site_json is None:
            inputs_blk = cj_doc.get("inputs") if isinstance(cj_doc.get("inputs"), Mapping) else {}
            pf_blk = inputs_blk.get("paper-forward.json") if isinstance(inputs_blk.get("paper-forward.json"), Mapping) else {}
            if pf_blk.get("exists") and pf_blk.get("path"):
                site_json = Path(str(pf_blk["path"]))

    try:
        if report_dir is not None:
            shots_target = args.shots_dir or (args.out_json.parent / "screenshots" if args.out_json else SHOTS_DIR)
            res = run_report_dir_check(
                report_dir,
                shots_dir=shots_target,
                site_json_path=site_json,
                out_json_path=args.out_json,
                viewports=_parse_viewports(args.viewports),
                prefix=args.prefix,
                run_negative_checks=not args.no_negative_checks,
                tmp_root=args.tmp_dir,
            )
        else:
            res = run_check(shots_dir=args.shots_dir, work_dir=args.tmp_dir)
            if args.out_json is not None:
                safe_out = _assert_safe_output_path(args.out_json)
                safe_out.parent.mkdir(parents=True, exist_ok=True)
                safe_out.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
                res["out_json_path"] = _rel_or_abs(safe_out)
    except ValueError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False, indent=2), file=sys.stderr)
        return 2

    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if res.get("ok") else 2


if __name__ == "__main__":
    raise SystemExit(main())

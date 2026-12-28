"""Run from the repo root with python -m tools.check_health_ui. No network or live data."""
from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

from tools.check_alerts_ui import build_minimal_html, sync_playwright
from tools.system_health import evaluate_system_health

NOW = datetime.fromisoformat("2026-12-28T10:30:00+08:00")


def health_report(*, delayed=False, missing_batch=False):
    """Feed synthetic snapshots to the same report generator as the CLI."""
    day = "2026-12-25"
    batches = {"main": 15, "cmp": 25}
    totals = dict(expected_count=40, settled_count=40, next_plan_expected=40, next_plan_actual=40)
    reports = {
        name: dict(status="complete", exit_code=0, due_day=day, latest_complete_day=day,
                   expected_count=n, settled_count=n, next_plan_expected=n, next_plan_actual=n)
        for name, n in batches.items()
    }
    if missing_batch:
        del reports["cmp"]
        totals = dict.fromkeys(totals, 15)
    return evaluate_system_health(
        now=NOW,
        monitor_snapshot={
            "monitor_mode": "push", "alert_push_mode": "push",
            "deliveries": [dict(day="2026-12-28", slot="09:00", state="accepted", channel="qq",
                                updated_at="2026-12-28T09:00:15+08:00")],
            "alert_runtime": dict(heartbeat_at="2026-12-28T10:29:50+08:00", monitoring_open=True,
                                  calendar_ok=True, quote_ok=not delayed),
        },
        refresh_status=dict(state="ok", day=day, time="2026-12-28T08:40:00+08:00"),
        fund_review_status=dict(state="quiet", day=day, checked_at=f"{day}T21:15:05+08:00"),
        expected_batch_ids=list(batches),
        paper_forward_json=dict(state="complete", integrity_state="complete", stale=False,
                                due_day=day, latest_complete_day=day, batch_reports=reports,
                                published_at=f"{day}T21:15:00+08:00", **totals),
    )


def check_viewport(browser, width: int, height: int, out: Path | None) -> int:
    page = browser.new_page(viewport={"width": width, "height": height}, is_mobile=True,
                            has_touch=True, service_workers="block", timezone_id="Asia/Shanghai")
    page.set_default_timeout(4000)
    errors = []
    page.on("pageerror", lambda e: errors.append(str(e)))
    html = build_minimal_html()
    response = 404
    calls = 0

    def mock(route):
        nonlocal calls
        url = urlsplit(route.request.url)
        if url.hostname != "health.invalid":
            return route.abort()
        if url.path == "/guanchao/":
            return route.fulfill(content_type="text/html; charset=utf-8", body=html)
        if url.path == "/guanchao/system-health.json":
            calls += 1
            if isinstance(response, dict):
                return route.fulfill(json=response)
            if response == "offline":
                return route.abort()
            if response == "invalid":
                return route.fulfill(content_type="application/json", body="{")
            return route.fulfill(status=response)
        return route.fulfill(status=404)

    page.route("**/*", mock)
    page.clock.install(time=NOW - timedelta(seconds=1))
    page.clock.pause_at(NOW)
    page.goto("https://health.invalid/guanchao/")
    page.wait_for_function("healthState === 'undeployed'", polling=50)
    card = page.locator("#system-health-card")
    assert not card.count() and calls == 1
    green = health_report()
    yellow = health_report(delayed=True)
    red = health_report(missing_batch=True)
    cases = [
        ("ok", "green", green),
        ("ok", "yellow", yellow),
        ("ok", "red", red),
        ("missing_after_deploy", "red", 404),
        ("ok", "green", green),
        ("error", "red", dict(green, schema_version=2)),
        ("error", "red", dict(green, services=green["services"][:-1])),
        ("error", "red", dict(green, services=green["services"][:2] * 2)),
        ("error", "red", dict(green, counts=red["counts"])),
        ("error", "red", dict(red, overall_status="green")),
        ("error", "red", dict(green, as_of=None)),
        ("stale", "red", dict(green, as_of=(NOW + timedelta(minutes=15)).isoformat())),
        ("stale", "red", dict(green, as_of=(NOW - timedelta(hours=3)).isoformat())),
        ("error", "red", 500),
        ("error", "red", "invalid"),
        ("error", "red", "offline"),
        ("error", "red", {k: v for k, v in green.items() if k != "counts"}),
        ("error", "red", dict(red, overall_label="正常")),
        ("ok", "green", green),
    ]
    for i, (state, overall, response) in enumerate(cases):
        page.evaluate("() => loadSystemHealth()")
        actual = (card.get_attribute("data-health-state"), card.get_attribute("data-overall"))
        assert actual == (state, overall), (width, i, actual, card.inner_text())
        if state == "ok":
            assert card.locator("[data-service]").count() == 4
        else:
            assert not card.locator('[data-status="green"]').count()
        assert page.locator("#view").evaluate("el => el.scrollWidth <= el.clientWidth"), (width, i)
        if out and i in (0, 2, 12):
            card.screenshot(path=out / f"health-{width}-{state}-{overall}.png")
    previous = calls
    response = yellow
    page.clock.fast_forward(60_000)
    page.wait_for_selector('#system-health-card[data-overall="yellow"]', state="attached")
    assert calls == previous + 1
    response = green
    page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_selector('#system-health-card[data-overall="green"]', state="attached")
    assert calls == previous + 2
    assert not errors, errors
    page.close()
    return len(cases) + 3


def run_check(out: Path | None = None):
    if out:
        out.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel="msedge", headless=True)
        try:
            return {str(w): check_viewport(browser, w, h, out) for w, h in [(360, 780), (390, 844)]}
        finally:
            browser.close()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--screenshots", type=Path)
    print(json.dumps(run_check(parser.parse_args().screenshots)))

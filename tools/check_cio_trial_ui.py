"""Check the local five-day demo with an isolated, offline browser; no live account inputs."""
from __future__ import annotations

import json
from pathlib import Path
import sys

from tools.cio_trial_rehearsal import EXPECTED, rehearse
from tools.personal_cio.models import require
from tools.personal_cio.trial_preview import QUESTIONS


def _time_cases(page, html, evidence):
    """Control both browser clocks. Timings here are simulated and discarded."""
    page.goto("about:blank")
    page.clock.install(time="2027-01-04T12:00:00Z")
    page.clock.pause_at("2027-01-04T12:01:00Z")
    page.set_content(html)
    tabs = page.locator("nav button")
    recap = page.locator("#recap")

    def answer(i):
        box = page.locator(".review:visible")
        box.locator(".options button").nth(QUESTIONS[i][2]).click()
        return box.locator(".timing").inner_text()

    # An interrupted answer is neither correct nor wrong for the speed metric.
    tabs.nth(1).click()
    tabs.first.click()
    require("中途离开" in answer(0), "interrupted timer counted")
    tabs.nth(1).click()
    require("中途离开" in answer(1), "timer reset after interruption")
    tabs.nth(2).click()
    page.clock.fast_forward(30000)
    require("30 秒以内" in answer(2), "threshold not inclusive")
    tabs.nth(3).click()
    page.clock.fast_forward(30001)
    require("超过 30 秒" in answer(3), "late answer counted")
    tabs.nth(4).click()
    page.clock.fast_forward(17200)
    require("17.2 秒" in answer(4), "presentation rounding changed")
    require(recap.is_visible() and "答对 2 / 3 题" in recap.inner_text()
            and "计时中断 2 题" in recap.inner_text(), "invalid timing denominator")
    require(page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "timing summary overflow")
    if evidence:
        page.screenshot(path=str(evidence/"timing-example.png"), full_page=True)
    page.locator("#restart").click()
    require(recap.is_hidden() and not any(page.locator(".timing").all_text_contents()), "old time after reset")
    for i in range(5):
        tabs.nth(i).click()
        page.evaluate("window.dispatchEvent(new Event('pagehide'))")
        require("中途离开" in answer(i), "hidden page marked fast")
    require("没有完整计时" in recap.inner_text() and "答对 0" not in recap.inner_text(),
            "missing speed incorrectly rendered as zero")


def check_preview(html, *, evidence=None):
    from playwright.sync_api import sync_playwright

    failures, calls, count = [], [], 0
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="msedge", headless=True)
        try:
            for width, height in ((320, 720), (360, 810), (390, 844), (1024, 810)):
                page = browser.new_page(viewport=dict(width=width, height=height), offline=True,
                                        is_mobile=width < 600, has_touch=width < 600)
                page.set_default_timeout(4000)
                page.on("pageerror", lambda _: failures.append("page_error"))
                page.on("request", lambda _: calls.append("request"))
                page.set_content(html)
                tabs = page.locator("nav button")
                require(tabs.count() == len(EXPECTED), "trial navigation count")
                for i, status in enumerate(EXPECTED):
                    tabs.nth(i).click()
                    article = page.locator("article:visible")
                    require(article.count() == 1 and article.get_attribute("class") == status,
                            "wrong session after navigation")
                    require(tabs.nth(i).get_attribute("aria-pressed") == "true", "missing pressed state")
                    box = page.locator(".review:visible")
                    require(box.count() == 1 and box.locator(".feedback").is_hidden(), "unsafe initial state")
                    source = article.locator("details.sources")
                    require(source.count() == 1 and "4/4" in source.locator("summary").inner_text(),
                            "source coverage missing")
                    source.locator("summary").click()
                    require(source.locator("p").last.is_visible() and source.inner_text().count("已核无事件") == 4,
                            "missing scope evidence")
                    require(page.evaluate("document.documentElement.scrollWidth <= innerWidth"), "source overflow")
                    source.locator("summary").click()
                    lots = article.locator("details:not(.sources)")
                    if lots.count():
                        lots.locator("summary").click()
                        require(lots.locator("p").last.is_visible(), "batch detail inaccessible")
                    require(article.locator("aside").count() == int(i == 4), "unconfirmed evidence missing")
                    if evidence and width == 390:
                        page.screenshot(path=str(evidence/f"day-{i+1}.png"), full_page=True)
                    correct = QUESTIONS[i][2]
                    choices = box.locator(".options button")
                    choices.nth((correct+1) % 3 if i == 0 else correct).click()
                    require(box.locator(".feedback").is_visible() and choices.nth(correct).is_disabled(),
                            "answer feedback failed")
                    require("correct" in choices.nth(correct).get_attribute("class"), "answer drift")
                    require(page.evaluate("""() => document.documentElement.scrollWidth <= innerWidth &&
                      [...document.querySelectorAll('main *')].every(e =>
                      !e.clientWidth || e.scrollWidth <= e.clientWidth+1)"""), "horizontal overflow")
                    if i < len(EXPECTED)-1:
                        box.locator(".next").click()
                        require(tabs.nth(i+1).get_attribute("aria-pressed") == "true", "next session failed")
                    count += 1
                meter = page.locator("#meter").inner_text()
                require("4 题" in meter and "0 / 5" in meter, "incorrect practice score or real day count")
                tabs.first.click()
                require(page.locator(".review:visible .feedback").is_visible(), "day selection lost state")
                tabs.first.press("ArrowLeft")
                require(tabs.last.get_attribute("aria-pressed") == "true", "keyboard navigation")
                page.locator("#restart").click()
                require("已自测 0 / 5" in page.locator("#meter").inner_text()
                        and not page.locator(".options button:disabled").count()
                        and not page.locator(".feedback:visible").count(), "exercise reset failed")
                _time_cases(page, html, evidence if width == 390 else None)
                page.close()
        finally:
            browser.close()
    require(not failures and not calls, "network attempt or browser exception")
    return dict(cases=count, timed_cases=2*count, requests=len(calls), page_errors=len(failures), overflow=0)


def run():
    if sys.argv[1:] not in ([], ["--save-preview"]):
        raise SystemExit("Only --save-preview is accepted.")
    html = rehearse(preview=True)
    folder = None
    if sys.argv[1:]:
        project = Path(__file__).resolve().parents[1]
        folder = project/"data"/"_scratch"/"personal-cio-b1"/"trial-20270102"
        require(folder.resolve() == folder, "scratch directory must not be redirected")
        folder.mkdir(parents=True, exist_ok=True)
        for name in ["preview.html", "timing-example.png", *(f"day-{i}.png" for i in range(1, 6))]:
            target = folder/name
            require(not target.is_symlink() and (not target.exists() or
                    target.is_file() and target.stat().st_nlink == 1), "redirected evidence")
    result = check_preview(html, evidence=folder)
    if folder:
        (folder/"preview.html").write_text(html, encoding="utf-8")
    print(json.dumps(result))


if __name__ == "__main__":
    run()

"""Local Playwright headless Edge UI verifier for dist/588170-balance/index.html.

Reuses existing project dependencies (data/dashboard-test-deps and .deps) without
downloading or installing anything. Blocks and records any external requests.
Also verifies zero-pair display and baseline-failure display on temporary HTML
copies without mutating the real artifact.
Exit codes:
  0 = PASS
  1 = FAIL
  2 = UNVERIFIED / SKIP (Playwright or Edge unavailable)
"""
from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _bootstrap_deps() -> None:
    for rel in ('data/dashboard-test-deps', '.deps'):
        p = ROOT / rel
        if p.exists() and str(p) not in sys.path:
            sys.path.insert(0, str(p))


def _standalone_cmd(html_path: Path) -> str:
    return (
        "$env:PYTHONPATH='data/dashboard-test-deps;.deps'; "
        "$env:PYTHONIOENCODING='utf-8'; "
        f"python -B -m tools.check_equipment_balance_ui --html \"{html_path}\""
    )


def _attach_guards(page, width: int, report: dict) -> None:
    def _route_handler(route):
        req_url = route.request.url
        if req_url.startswith('file://') or req_url.startswith('data:'):
            route.continue_()
        else:
            report['external_requests'].append({'width': width, 'url': req_url})
            route.abort()

    page.route('**/*', _route_handler)
    page.on('pageerror', lambda e: report['page_errors'].append({'width': width, 'error': str(e)}))
    page.on(
        'console',
        lambda msg: (
            report['console_errors'].append({'width': width, 'text': msg.text})
            if msg.type == 'error' else None
        ),
    )


def run_ui_check(html_path: Path) -> tuple[int, dict]:
    _bootstrap_deps()
    if not html_path.exists():
        return 1, {'status': 'FAIL', 'reason': f'HTML 不存在: {html_path}'}

    try:
        from playwright.sync_api import sync_playwright
    except Exception as exc:
        return 2, {
            'status': 'UNVERIFIED',
            'reason': f'Playwright 不可用: {exc}',
            'rerun_command': _standalone_cmd(html_path),
        }

    url = html_path.resolve().as_uri()
    report = {
        'status': 'PASS',
        'html': str(html_path),
        'viewports': {},
        'scatter_clicks_verified': 0,
        'temp_checks': {'zero_pair': False, 'baseline_fail': False},
        'external_requests': [],
        'page_errors': [],
        'console_errors': [],
    }

    try:
        with sync_playwright() as pw:
            try:
                browser = pw.chromium.launch(channel='msedge', headless=True)
            except Exception as exc:
                return 2, {
                    'status': 'UNVERIFIED',
                    'reason': f'无头 Edge 不可用: {exc}',
                    'rerun_command': _standalone_cmd(html_path),
                }

            for width in (360, 412, 1024):
                page = browser.new_page(
                    viewport={'width': width, 'height': 810},
                    is_mobile=width < 500,
                    has_touch=width < 500,
                )
                page.set_default_timeout(5000)
                _attach_guards(page, width, report)

                page.goto(url, wait_until='domcontentloaded', timeout=30000)
                page.locator('#meta-line').wait_for()

                vp_overflows = []
                if page.evaluate('() => document.documentElement.scrollWidth > document.documentElement.clientWidth + 1'):
                    vp_overflows.append('initial')

                dir_visible = page.locator('#directional-root').is_visible()
                if dir_visible:
                    # Test interactive scatter plot point clicks
                    pts = page.locator('#scatter-svg .pt')
                    pt_cnt = pts.count()
                    clicked = 0
                    for idx in range(min(pt_cnt, 3)):
                        pt = pts.nth(idx)
                        day_attr = pt.get_attribute('data-day') or ''
                        pt.click(force=True)
                        insp_txt = page.locator('#scatter-inspector').inner_text()
                        if day_attr and day_attr not in insp_txt:
                            report['page_errors'].append({
                                'width': width,
                                'error': f'scatter click did not update inspector for {day_attr}',
                            })
                        clicked += 1
                    if width == 1024:
                        report['scatter_clicks_verified'] = clicked

                    # Expand all details sections and verify zero overflow
                    for sec_id in ('sec-pairs', 'sec-strata', 'sec-influence'):
                        det = page.locator(f'#{sec_id}')
                        if not det.evaluate('el => el.open'):
                            det.locator('summary').click()
                        if page.evaluate('() => document.documentElement.scrollWidth > document.documentElement.clientWidth + 1'):
                            vp_overflows.append(sec_id)

                body_txt = page.inner_text('body')
                if 'NaN' in body_txt or 'undefined' in body_txt:
                    report['page_errors'].append({'width': width, 'error': 'Found NaN or undefined in rendered page'})

                report['viewports'][str(width)] = {
                    'overflows': vp_overflows,
                    'ok': len(vp_overflows) == 0,
                }
                page.close()

            # Temp-dir tests: zero-pair display & baseline-failure display (never touch real HTML)
            raw_html = html_path.read_text(encoding='utf-8')
            marker = 'if(!DATA.baseline || !DATA.baseline.ok){'
            if marker not in raw_html:
                report['page_errors'].append({'width': 360, 'error': 'Template marker missing for temp checks'})
            else:
                with tempfile.TemporaryDirectory() as td:
                    td_path = Path(td)
                    # 1. Zero-pair display test
                    zp_patch = (
                        "DATA.baseline = {ok:true, status:'一致', allow_directional_conclusion:true, diffs:[]};\n"
                        "DATA.matching.matched_pairs_count = 0;\n"
                        "DATA.matching.computable_pairs_count = 0;\n"
                        "DATA.matching.paired_y_diff_median = null;\n"
                        "DATA.matching.paired_focus_diff_median = null;\n"
                        "DATA.matching.pairs = [];\n"
                    )
                    zp_file = td_path / 'zero_pair.html'
                    zp_file.write_text(raw_html.replace(marker, zp_patch + marker, 1), encoding='utf-8')
                    p1 = browser.new_page(viewport={'width': 360, 'height': 810}, is_mobile=True, has_touch=True)
                    p1.set_default_timeout(5000)
                    _attach_guards(p1, 360, report)
                    p1.goto(zp_file.resolve().as_uri(), wait_until='domcontentloaded', timeout=30000)
                    zp_ok = (
                        p1.locator('#zero-pair-banner').is_visible()
                        and not p1.locator('#baseline-banner').is_visible()
                        and p1.locator('#directional-root').is_visible()
                        and '零可算配对' in p1.locator('#zero-pair-banner').inner_text()
                    )
                    report['temp_checks']['zero_pair'] = zp_ok
                    if not zp_ok:
                        report['page_errors'].append({'width': 360, 'error': 'zero_pair temp check failed'})
                    p1.close()

                    # 2. Baseline-failure display test
                    bf_patch = (
                        "DATA.baseline = {ok:false, status:'基线差异测试', allow_directional_conclusion:false, "
                        "diffs:[{day:'2026-08-03', field:'r5_csv.rel_industry_5d_pts', expected:2.05, actual:9.99, reason:'测试差异'}]};\n"
                    )
                    bf_file = td_path / 'baseline_fail.html'
                    bf_file.write_text(raw_html.replace(marker, bf_patch + marker, 1), encoding='utf-8')
                    p2 = browser.new_page(viewport={'width': 360, 'height': 810}, is_mobile=True, has_touch=True)
                    p2.set_default_timeout(5000)
                    _attach_guards(p2, 360, report)
                    p2.goto(bf_file.resolve().as_uri(), wait_until='domcontentloaded', timeout=30000)
                    bf_ok = (
                        p2.locator('#baseline-banner').is_visible()
                        and not p2.locator('#directional-root').is_visible()
                        and 'r5_csv.rel_industry_5d_pts' in p2.locator('#baseline-banner').inner_text()
                    )
                    report['temp_checks']['baseline_fail'] = bf_ok
                    if not bf_ok:
                        report['page_errors'].append({'width': 360, 'error': 'baseline_fail temp check failed'})
                    p2.close()

            browser.close()
    except Exception as exc:
        report['status'] = 'FAIL'
        report['reason'] = f'UI 执行异常: {exc}'
        return 1, report

    has_overflow = any(not v['ok'] for v in report['viewports'].values())
    if (
        has_overflow
        or report['external_requests']
        or report['page_errors']
        or report['console_errors']
        or not report['temp_checks']['zero_pair']
        or not report['temp_checks']['baseline_fail']
    ):
        report['status'] = 'FAIL'
        return 1, report

    return 0, report


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='Playwright headless Edge UI check for Round 6')
    parser.add_argument('--html', type=Path, default=ROOT / 'dist/588170-balance/index.html')
    parser.add_argument('--json-out', type=Path, default=None)
    args = parser.parse_args(argv)

    code, rep = run_ui_check(args.html)
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(rep, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')

    if code == 0:
        print(
            f"UI PASS: 360/412/1024px no overflow, scatter_clicks={rep['scatter_clicks_verified']}, "
            "temp(zero_pair+baseline_fail)=OK, 0 errors, 0 external requests"
        )
    elif code == 2:
        print(f"UI UNVERIFIED: {rep.get('reason')}")
        print(f"Rerun: {rep.get('rerun_command')}")
    else:
        print(f"UI FAIL: {json.dumps(rep, ensure_ascii=False)[:400]}")
    return code


if __name__ == '__main__':
    sys.exit(main())

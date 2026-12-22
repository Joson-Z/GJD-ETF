"""Local Playwright headless Edge UI verifier for dist/588170-turn/index.html.

Uses existing project dependencies (data/dashboard-test-deps and .deps) without
downloading or installing anything. Blocks and records any external requests.
Exit codes:
  0 = PASS (all viewports, tabs, filters, overflow, and zero-external-request checks passed)
  1 = FAIL (UI check failed)
  2 = UNVERIFIED / SKIP (Playwright or Edge unavailable in current environment)
"""
from __future__ import annotations

import argparse
import json
import sys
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
        f"python -B -m tools.check_equipment_turn_ui --html \"{html_path}\""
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
        'external_requests': [],
        'page_errors': [],
        'console_errors': [],
        'checks': [],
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

                def _route_handler(route):
                    req_url = route.request.url
                    if req_url.startswith('file://') or req_url.startswith('data:'):
                        route.continue_()
                    else:
                        report['external_requests'].append({'width': width, 'url': req_url})
                        route.abort()

                page.route('**/*', _route_handler)
                page.on('pageerror', lambda e, w=width: report['page_errors'].append({'width': w, 'error': str(e)}))
                page.on(
                    'console',
                    lambda msg, w=width: (
                        report['console_errors'].append({'width': w, 'text': msg.text})
                        if msg.type == 'error' else None
                    ),
                )

                page.goto(url, wait_until='domcontentloaded', timeout=30000)
                page.locator('#hero-kpis .kpi').first.wait_for()

                tabs = ['rel_turn', 'ind_stabilize', 'vol_expand', 'share_expand', 'comparability', 'sensitivity', 'baseline']
                vp_overflows = []
                for tab in tabs:
                    page.locator(f'#main-tabs button[data-tab="{tab}"]').click()
                    overflow = page.evaluate('() => document.documentElement.scrollWidth > document.documentElement.clientWidth + 1')
                    if overflow:
                        vp_overflows.append(tab)

                # Return to rel_turn and verify filters + detail count + counterexample/occupied views
                page.locator('#main-tabs button[data-tab="rel_turn"]').click()
                for flt in ('selected', 'occupied', 'counterexample', 'all'):
                    page.select_option('#detail-filter', flt)
                    cnt_txt = page.locator('#detail-count').inner_text().strip()
                    if not cnt_txt.isdigit():
                        report['page_errors'].append({'width': width, 'error': f'invalid detail-count for {flt}: {cnt_txt}'})
                    if page.evaluate('() => document.documentElement.scrollWidth > document.documentElement.clientWidth + 1'):
                        vp_overflows.append(f'filter:{flt}')

                body_txt = page.inner_text('body')
                if 'NaN' in body_txt or 'undefined' in body_txt:
                    report['page_errors'].append({'width': width, 'error': 'Found NaN or undefined in rendered page'})

                report['viewports'][str(width)] = {
                    'overflow_tabs': vp_overflows,
                    'ok': len(vp_overflows) == 0,
                }
                page.close()

            browser.close()
    except Exception as exc:
        report['status'] = 'FAIL'
        report['reason'] = f'UI 执行异常: {exc}'
        return 1, report

    has_overflow = any(not v['ok'] for v in report['viewports'].values())
    if has_overflow or report['external_requests'] or report['page_errors'] or report['console_errors']:
        report['status'] = 'FAIL'
        return 1, report

    return 0, report


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='Playwright headless Edge UI check for Round 4')
    parser.add_argument('--html', type=Path, default=ROOT / 'dist/588170-turn/index.html')
    parser.add_argument('--json-out', type=Path, default=None)
    args = parser.parse_args(argv)

    code, rep = run_ui_check(args.html)
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(rep, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')

    if code == 0:
        print('UI PASS: 360/412/1024px no overflow, 0 errors, 0 external requests')
    elif code == 2:
        print(f"UI UNVERIFIED: {rep.get('reason')}")
        print(f"Rerun: {rep.get('rerun_command')}")
    else:
        print(f"UI FAIL: {json.dumps(rep, ensure_ascii=False)[:400]}")
    return code


if __name__ == '__main__':
    sys.exit(main())

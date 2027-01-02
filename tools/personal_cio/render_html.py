"""A self-contained local document. Its only script marks an expired view, never edits the report."""
from __future__ import annotations

from .brief import CHECKLIST, SESSIONS, _time, carried_reviews, sections, source_lines, stale_limit
from .market_feed import instant
from .models import require


def _escape(text):
    return (text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            .replace('"', "&quot;").replace("'", "&#39;"))


def sources_html(brief):
    if not brief.source_checks:
        return ""
    count = sum(r.state == "ok" for r in brief.source_checks)
    lines = "".join(f"<p>{_escape(s)}</p>" for s in source_lines(brief))
    return (f'<details class="sources"><summary>外部来源核对 · {count}/{len(brief.source_checks)}</summary>'
            f'<p>条数按匹配前的来源明细统计，时间为北京时间。</p>{lines}</details>')


STYLE = """
* {box-sizing:border-box}
body {margin:0;background:#f3f5f2;color:#182c29;font:16px/1.55 system-ui,"Microsoft YaHei",sans-serif;
      overflow-wrap:anywhere;-webkit-text-size-adjust:100%}
main {max-width:730px;margin:auto;padding:24px 20px 32px;--ink:#146350;--wash:#e5f4eb}
.RED {--ink:#a02c29;--wash:#fff0ec}
.YELLOW {--ink:#82510a;--wash:#fff4d9}
.GREY {--ink:#45556a;--wash:#ecf0f6}
header,footer,.row {display:flex;align-items:baseline;flex-wrap:wrap;gap:3px 10px;justify-content:space-between}
header {margin-bottom:14px;font-size:14px;color:#475f58}
b {font-size:17px;font-weight:750;letter-spacing:.05em;color:#163e35}
article {background:white;border:1px solid #dbe2dd;border-radius:18px;overflow:hidden}
section,aside,.lead,details {padding:14px 20px}
details {border-top:1px solid #e4e9e5}
summary {cursor:pointer;font-weight:600;color:#194e43}
.lead {background:var(--wash);color:var(--ink);border-top:4px solid var(--ink)}
.lead div {font-size:13px;letter-spacing:.03em}
h1,h2,p,ul {margin:0}
h1 {font-size:24px;line-height:1.35;margin-top:6px}
h1 span {display:block;font-size:16px;font-weight:500;margin-top:4px}
section+section,.lots {border-top:1px solid #e4e9e5}
h2 {font-size:15px;margin-bottom:5px;color:#194e43}
h2 small {font-size:12px;color:#557d70;margin-right:10px;font-variant-numeric:tabular-nums}
.action {font-weight:550}
aside {background:#eef1f6;color:#394860}
aside h2 {color:#394860}
ul {padding-left:1.15em}
.lots li {margin-top:4px;font-size:14px}
footer {margin-top:14px;color:#566f68;font-size:12px}
#expired {position:sticky;top:0;background:#60350d;color:white;padding:10px 14px;
          font-size:15px;font-weight:700;text-align:center;z-index:2}
@media(max-width:480px){
 body {font-size:14px;line-height:1.48}
 main {padding:12px}
 header {margin-bottom:9px;font-size:12px}
 b {font-size:15px}
 section,aside,.lead,details {padding:10px 13px}
 h1 {font-size:21px} h1 span {font-size:15px}
 h2 {font-size:14px;margin-bottom:3px}
 .lead div,footer {font-size:12px}
}
"""
CLOCK = """
const banner = document.getElementById('expired');
const deadline = Date.parse(banner.dataset.until);
function checkAge() {
  if (!Number.isFinite(deadline) || Date.now() > deadline) banner.hidden = false;
}
checkAge();
window.addEventListener('pageshow', checkAge);
window.addEventListener('focus', checkAge);
document.addEventListener('visibilitychange', checkAge);
setInterval(checkAge, 15000);
"""


def render_html(brief, *, rendered_at=None, stale_after_hours=24):
    blocks = sections(brief)
    now = instant(rendered_at if rendered_at is not None else brief.cutoff_at)
    require(now >= brief.cutoff_at, "render before evidence cutoff")
    deadline = min(stale_limit(brief.snapshot_at, stale_after_hours), instant(brief.valid_until))
    hidden = "" if now > deadline else " hidden"
    title, summary = brief.title.split("｜", 1)
    mode = "本机完整版" if brief.include_amounts else "脱敏摘要"
    context = "合成演练" if brief.synthetic else "仅限离线查看"
    if brief.journal_scope == "captured":
        context += " · 账本时点已核"
    elif brief.journal_scope == "missing":
        context += " · 账本时点未核"
    content = []
    for i, (heading, text) in enumerate(blocks, 1):
        style = ' class="action"' if i == 1 else ""
        content.append(f'<section{style}><h2><small>0{i}</small>{_escape(heading)}</h2>'
                       f'<p>{_escape(text)}</p></section>')
        if i == 1 and brief.unknown_scope:
            issues = "".join(f"<li>{_escape(x)}</li>" for x in brief.unknown_scope)
            content.append(f'<aside><h2>未核范围 · {len(brief.unknown_scope)} 项</h2><ul>{issues}</ul></aside>')
    carried = tuple(carried_reviews(brief))
    if carried:
        facts = "".join(f"<li>{_escape(x)}</li>" for x in carried)
        content.append(f'<details><summary>未决复核记录 · {len(carried)} 项</summary><ul>{facts}</ul></details>')
    if brief.redemption_lots:
        entries = "".join(f"<li>{_escape(lot.text)}</li>" for lot in brief.redemption_lots)
        content.append(f'<section class="lots"><h2>赎回前核对</h2><p>{CHECKLIST}</p><ul>{entries}</ul></section>')
    content.append(sources_html(brief))
    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>观潮 · 本地简报</title><style>{STYLE}</style></head>
<body><div id="expired" role="alert" data-until="{deadline}"{hidden}>快照已过期，待刷新 · 以下仅为历史记录</div>
<noscript>请手动核对有效期，截止北京时间 {_time(deadline)}</noscript>
<main class="{brief.status}"><header><b>观潮 · 私人简报</b><span>{context} / {mode}</span></header>
<article><div class="lead"><div class="row"><span>{SESSIONS[brief.session]} · 估值日 {brief.as_of}</span>
<span>截止 {_time(brief.cutoff_at)}</span></div>
<h1>{_escape(title)}<span>{_escape(summary)}</span></h1></div>
{''.join(content)}</article>
<footer><span>北京时间 · {_time(deadline)} 前复核</span><span>快照 {brief.snapshot_hash[:10]}</span></footer>
</main><script>{CLOCK}</script></body></html>"""

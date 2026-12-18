"""Build the offline November 27 case study from archived reports."""
from pathlib import Path
from html import escape
import re
if __package__:
    from .index_case import chart
else:
    from index_case import chart

ROOT = Path(__file__).resolve().parents[1]
PLAN = ROOT / "ai-plan"


def comparisons(report):
    panels = ""
    for n in (1, 5, 20):
        if f"\n{n}日｜" not in report:
            panels += f'<section class="p{n}">暂无该周期数据</section>'
            continue
        block = report.split(f"\n{n}日｜", 1)[1]
        block = re.split(r"\n(?:\d+日｜|• [a-f0-9]{16})", block)[0]
        groups = re.findall(r"^(.+?)｜实名中位 ([+-][\d.]+)%.*?对照中位 ([+-][\d.]+)%.*?差 (.+)", block, re.M)
        if len(groups) != 3:
            panels += f'<section class="p{n}">该周期对照不完整，请查看下方原始记录。</section>'
            continue
        scale = max(abs(float(v)) for _, a, b, _ in groups for v in (a, b)) or 1
        panels += f'<section class="p{n}"><small>{block.splitlines()[0]}</small>'
        for name, a, b, diff in groups:
            panels += f'<article><b>{name}</b> · 相差 {diff}'
            for label, value in [('历史组', a), ('对照组', b)]:
                side = 'right' if float(value) < 0 else 'left'
                panels += f'<div class="row">{label}<span><i style="{side}:50%;width:{abs(float(value))*50/scale:.3f}%"></i></span>{value}%</div>'
            panels += '<details><summary>查看样本与持仓报告</summary>'
            rows = re.findall(rf"• {name} (\d+) (实名|对照).*?｜(.+?) · (https://\S+)", block)
            for code, kind, change, url in rows:
                panels += f'<p><a href="{url}">{code} ↗</a> {kind}<br>{change}</p>'
            panels += '</details></article>'
        panels += '</section>'
    return panels


def policy_axis(report):
    records = re.findall(
        r"• [a-f0-9]{16}｜(.*?)｜(.*?)｜.*?｜发布 (.*?)｜首次采集 (\S+) · (https://\S+)\s+摘录：(.+)", report)
    if not records:
        return ""
    notes = {
        "政策部署": "文件说明政策方向，具体买入仍需机构披露。",
        "已实施流动性操作": "逆回购涉及银行体系流动性，不能把操作金额计入 ETF 买入额。",
        "落实进展": "关注工具如何使用，实际交易规模需另行核实。",
    }
    cards = []
    for kind, org, stamp, seen, url, quote in sorted(records, key=lambda r: (r[2][:10], len(r[2]) == 10, r[2])):
        when = stamp.replace("T", " ") if "T" in stamp else stamp + " · 时刻未知，单列"
        cards.append(f'<article><small>{when} · {org}</small><strong>{kind}</strong>'
                     f'{quote}<p>{notes.get(kind, "请核对原文及适用范围。")}</p>'
                     f'<small>首次采集 {seen[:16].replace("T", " ")}</small>'
                     f'<a href="{url}">核对原文 ↗</a></article>')
    return '<div class="axis">' + ''.join(cards) + '</div>'


def activity(events):
    def amount(row):
        value, unit = row[2].split()
        return float(value) / {"万元": 10000, "亿元": 1}[unit]

    peak = max(map(amount, events))
    highest = max(float(row[3]) for row in events)
    cards = []
    for row in events:
        name, time, money, multiple, days, direction = row
        cards.append(f'<article><small>{time} · ETF 组内价格{direction}</small>'
                     f'<b>{name}</b>　{money} · {multiple} 倍'
                     f'<div class="track"><div style="width:{amount(row)/peak:.3%}"></div></div>'
                     f'<div class="track ratio"><div style="width:{float(multiple)/highest:.3%}"></div></div>'
                     f'<small>过去 {days} 日同时段中位数的 {multiple} 倍</small></article>')
    return ''.join(cards)


def build():
    report = escape((PLAN / "稳市简报-2026-11-27-份额复盘.md").read_text(encoding="utf-8-sig"))
    replay = escape((PLAN / "2026-11-27新时点回放.md").read_text(encoding="utf-8-sig"))
    policy = policy_axis(report)
    panels = comparisons(report)
    today = replay.split("2026-11-27 11:00", 1)[1].split("### 全天")[0]
    events = sorted(set(re.findall(r"^- (.+?)｜([\d:–]+)｜(.+?)｜历史同期 (.+?) 倍（(\d+) 日）｜价格(上涨|下跌)", today, re.M)), key=lambda x: (x[1], x[0]))
    timeline = activity(events)
    if not policy or not events:
        raise ValueError("Incomplete case study")
    template = Path(__file__).with_name("guanchao.html").read_text(encoding="utf-8-sig")
    return template.replace("@index", chart(events)).replace("@policy", policy).replace("@panels", panels).replace("@timeline", timeline)


if __name__ == "__main__":
    from tools.paths import write_dist
    write_dist("guanchao.html", build())

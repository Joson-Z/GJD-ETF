"""Verified direct legal-name holdings from issuer reports, as known on the report date."""
import json
from pathlib import Path


def holding_lines(day):
    records = json.loads(Path(__file__).with_name("holder_reports.json").read_text(encoding="utf8"))
    # Publication dates lack intraday timestamps; expose them from the next day.
    visible = [r for r in records if r["published"] < day.isoformat()]
    lines = []
    for code in sorted({r["code"] for r in visible}):
        reports = sorted((r for r in visible if r["code"] == code), key=lambda r: r["period"])
        named = [r for r in reports if r["holdings"] is not None]
        if not named:
            continue
        latest = named[-1]
        total = sum(latest["holdings"].values())
        change = ""
        if len(named) >= 2 and named[-2]["holdings"].keys() == latest["holdings"].keys():
            diff = total - sum(named[-2]["holdings"].values())
            change = f"，较{named[-2]['period']} {diff:+,}份"
        lines.append(f"• {code}｜{latest['period']} 汇金两法人直接持有 {total / 1e8:.2f} 亿份"
                     f"{change}（披露 {latest['published']}） · {latest['source']}")
        if reports[-1]["holdings"] is None:
            last = reports[-1]
            lines.append(f"  {last['period']} 中报未列实名表（披露 {last['published']}） · {last['source']}")
    return lines

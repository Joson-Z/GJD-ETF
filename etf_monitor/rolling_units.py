"""Exchange units, date-aligned windows and same-index comparisons."""
import json
import logging
from datetime import date, datetime
from math import isfinite
from pathlib import Path
from statistics import median

from .calendar import TradingCalendar
from .core import local_now

PREFIX = "etf-units:"
INDEXES = ("沪深300", "中证500", "中证1000")
HORIZONS = (1, 5, 20)


def registry():
    return json.loads(Path(__file__).with_name("unit_samples.json").read_text(encoding="utf-8"))


def eligible(samples, day, cutoff):
    return [s for s in samples if s["listed"] <= str(day)
            and s["evidence_date"] < cutoff.date().isoformat()]


def load(db):
    return {tuple(row[0][len(PREFIX):].split(":")): json.loads(row[1])
            for row in db.execute("SELECT key,value FROM metadata WHERE key LIKE 'etf-units:%'")}


def collect(db, settings, now, *, dates=None):
    import akshare as ak
    calendar = TradingCalendar(db, settings)
    if dates is None:
        ends = calendar.previous(now.date(), 2)
        if now.hour >= 15 and calendar.is_open(now.date()):
            ends.append(now.date())
    else:
        if any(day > now.date() or not calendar.is_open(day) for day in dates):
            raise ValueError("补采日期须为已到的交易日")
        ends = dates
    needed = set(ends)
    for end in ends:
        history = calendar.previous(end, 20)
        needed.update(history[i-1] for i in HORIZONS)
    cached = load(db)
    samples = registry()
    errors = []
    for day in sorted(needed, reverse=True):
        stamp = day.strftime("%Y%m%d")
        for exchange in ("沪", "深"):
            codes = {s["code"] for s in eligible(samples, day, now) if s["exchange"] == exchange}
            if all((day.isoformat(), code) in cached for code in codes):
                continue
            try:
                if exchange == "沪":
                    frame = ak.fund_etf_scale_sse(stamp).rename(columns={"统计日期": "日期"})
                else:
                    frame = ak.fund_scale_daily_szse(stamp, stamp, symbol="ETF")
                rows = []
                seen = local_now().isoformat()
                for dt, code, units in frame[["日期", "基金代码", "基金份额"]].dropna().itertuples(index=False, name=None):
                    if str(dt)[:10] != day.isoformat() or str(code) not in codes:
                        continue
                    value = float(units)
                    if not isfinite(value) or value < 0:
                        continue
                    key = PREFIX + day.isoformat() + ":" + str(code)
                    rows.append((key, json.dumps([int(round(value)), seen])))
                with db:
                    db.executemany("INSERT OR IGNORE INTO metadata VALUES (?,?)", rows)
                    db.execute("INSERT OR REPLACE INTO metadata VALUES (?,?)",
                               (f"etf-unit-check:{exchange}:{day}", json.dumps([seen, len(rows), sorted(codes)])))
                missing = codes.difference(key.rsplit(":", 1)[1] for key, _ in rows)
                if missing:
                    errors.append(f"{exchange} {day} 缺 {','.join(sorted(missing))}")
            except Exception as exc:
                errors.append(f"{exchange} {day} {type(exc).__name__}")
    if errors:
        logging.getLogger(__name__).warning("ETF份额采集受限 %s", "、".join(errors))
    return errors


def visible_units(db, cutoff):
    return {(day, code): value for (day, code), (value, seen) in load(db).items()
            if datetime.fromisoformat(seen) <= cutoff and day <= cutoff.date().isoformat()}


def change(records, sample, start, end):
    code = sample["code"]
    if any(str(start) < event <= str(end) for event in sample.get("unit_changes", [])):
        return None, None, "期间有未还原拆分/合并"
    if str(start) < sample["listed"]:
        return None, None, "起始日尚未上市"
    before, after = (records.get((str(d), code)) for d in (start, end))
    if before is None or after is None:
        return None, None, "起止日份额未到或缺数"
    if before <= 0 or after <= 0:
        return None, None, "基期或期末份额非正数"
    return after - before, 100 * (after / before - 1), ""


def compare(records, samples, index, start, end):
    groups = {"named": [], "control": []}
    details = []
    for sample in samples:
        if sample["index"] != index:
            continue
        delta, rate, reason = change(records, sample, start, end)
        groups[sample["role"]].append(rate)
        label = "实名" if sample["role"] == "named" else "对照（未核实实名持仓）"
        value = reason if rate is None else f"{delta/1e8:+.3f} 亿份 / {rate:+.2f}%"
        details.append(f"• {index} {sample['code']} {label}｜{value} · {sample['source']}")
    valid = {role: [v for v in rates if v is not None] for role, rates in groups.items()}
    coverage = []
    for role, label in (("named", "实名"), ("control", "对照")):
        values = valid[role]
        stat = f"中位 {median(values):+.2f}% " if values else ""
        coverage.append(f"{label}{stat}{len(values)}/{len(groups[role])}有效・{sum(v > 0 for v in values)}扩份")
    spread = (f"{median(valid['named']) - median(valid['control']):+.2f} 个百分点"
              if all(valid.values()) else "暂不可比")
    return f"{index}｜{'；'.join(coverage)}｜差 {spread}", details, valid, groups


def lines(db, calendar, cutoff):
    records = visible_units(db, cutoff)
    if not records:
        return ["历史重仓ETF份额观察", "截至本期尚无已采集份额。"]
    end = max(day for day, _ in records)
    previous = calendar.previous(date.fromisoformat(end), 20)
    output = ["历史重仓ETF份额观察", f"截至 {end}｜1日 / 5日 / 20日变化（亿份）｜申赎方未知"]
    for sample in eligible(registry(), date.fromisoformat(end), cutoff):
        if sample["role"] != "named":
            continue
        changes = []
        for horizon in HORIZONS:
            delta, _, reason = change(records, sample, previous[horizon-1], end)
            changes.append(f"{delta/1e8:+.3f}" if delta is not None else "拆分排除" if "拆分" in reason else "缺数")
        output.append(f"• {sample['name']} {sample['code']}｜" + " / ".join(changes))
    return output

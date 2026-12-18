from __future__ import annotations

from datetime import date, datetime, timedelta

from .core import FIVE_MINUTES, REPORT_WINDOWS, at
from .ledger import holding_lines
from .market import Summary
from .southbound import HEADING as SOUTHBOUND_HEADING


def available_events(db, day: date, slot: str, cutoff_days: int, live: bool, *, mode: str = "record"):
    cutoff = at(day, slot)
    since = day - timedelta(days=cutoff_days)
    rows = db.execute(
        """SELECT e.*, a.title, a.published, a.first_seen
        FROM notice_events e JOIN notice_articles a USING (url)
        LEFT JOIN report_events r ON r.event_id=e.event_id AND r.mode=?
        WHERE r.event_id IS NULL AND COALESCE(a.published, a.first_seen) >= ?
        ORDER BY COALESCE(a.published, a.first_seen), e.event_id""",
        (mode, since.isoformat()),
    )
    selected = []
    for row in rows:
        published = row["published"]
        seen = datetime.fromisoformat(row["first_seen"])
        if published and len(published) > 10:
            available = datetime.fromisoformat(published) <= cutoff
        elif published and published < day.isoformat():
            available = True
        else:
            available = live and seen <= cutoff and (not published or published <= day.isoformat())
        if available:
            selected.append(row)
    return selected


def render(day: date, slot: str, summary: Summary, events, review_days: int | None,
           notice_errors: list[str], market_errors: list[str], *, previous_day: date | None = None,
           full_day: Summary | None = None, watch: list[str] | None = None,
           unit_lines: list[str] | None = None, southbound_lines: list[str] | None = None) -> tuple[str, str]:
    title = f"国家队 ETF 简报｜{day.isoformat()} {slot}"
    latest = summary.latest.strftime("%H:%M") if summary.latest else "暂无可用行情"
    if previous_day is not None:
        window = f"上一交易日 {previous_day.isoformat()}｜实际最新 {latest}"
        heading = "上一交易日 ETF 五分钟异动"
    else:
        start, end = REPORT_WINDOWS[slot]
        window = f"行情窗口 {start}–{end}｜实际最新 {latest}"
        heading = "ETF 五分钟异动"
    lines = [f"北京时间 {day.isoformat()} {slot}", window, "", "机构披露"]
    if review_days is not None:
        lines.append(f"历史回顾（回溯最近 {review_days} 天）")
    for event in events:
        published = (event["published"] or "未披露").replace("T", " ")
        holding = event["status"] == "期末持仓"
        shares = f"｜持有 {event['holding_shares']} 份" if holding else ""
        direction = "" if holding else f"（{event['direction']}）"
        lines.extend([
            f"• {event['subject']}｜{event['status']}{direction}｜{event['funds']}{shares}",
            f"  {event['operation_time'] if holding else '操作时间 ' + event['operation_time']}｜公告 {published}",
            f"  {event['title']} · {event['url']}",
        ])
    if not events:
        lines.append("本次未发现可确认的新增 ETF 操作披露。" if not notice_errors
                     else "已覆盖的来源暂未发现可确认的新增 ETF 操作披露。")
    if notice_errors:
        lines.append("公告覆盖受限｜" + "、".join(notice_errors))

    if southbound_lines:
        lines.extend(["", SOUTHBOUND_HEADING, *southbound_lines])
    if unit_lines:
        lines.extend(["", *unit_lines])
    holdings = holding_lines(day)
    if holdings:
        lines.extend(["", "最近可核验持仓", *holdings])
    if watch:
        lines.extend(["", *watch])
    lines.extend(["", heading])
    lines.extend(anomaly_lines(summary))
    if market_errors:
        lines.append(f"行情采集异常涉及 {len(market_errors)} 只 ETF，明细见服务日志。")
    if full_day is not None:
        lines.extend(["", "全天 ETF 五分钟重点"])
        lines.extend(anomaly_lines(full_day, show_late=False))
    return title, "\n".join(lines)


def anomaly_lines(summary: Summary, *, show_late: bool = True) -> list[str]:
    lines = []
    for spike in summary.spikes:
        begin = (spike.ended - FIVE_MINUTES).strftime("%H:%M")
        finish = spike.ended.strftime("%H:%M")
        amount = f"{spike.amount / 1e8:.2f} 亿元" if spike.amount >= 1e8 else f"{spike.amount / 1e4:.2f} 万元"
        direction = "上涨" if spike.change > 1e-9 else "下跌" if spike.change < -1e-9 else "持平"
        lines.append(f"• {spike.group}｜{begin}–{finish}｜{amount}｜"
                     f"历史同期 {spike.multiple:.2f} 倍（{spike.samples} 日）｜价格{direction}")
    if not summary.spikes:
        if summary.latest:
            lines.append("可比较的五分钟时段未达到放量阈值。")
        else:
            lines.append("本窗口缺少可用行情。")
    if show_late and summary.latest and summary.late:
        lines.append("窗口末线暂缺｜" + "、".join(summary.late))
    if summary.missing:
        lines.append("行情缺失时段数｜" + "、".join(f"{group} {count}" for group, count in summary.missing.items()))
    if summary.short_history:
        lines.append("基准样本不足时段数｜" +
                     "、".join(f"{group} {count}" for group, count in summary.short_history.items()))
    if summary.used_fallback:
        lines.append("行情含备用源数据。")
    return lines


def stored(db, day: date, slot: str, *, mode: str | None = None):
    key = (day.isoformat(), slot)
    if mode is not None:
        return db.execute("SELECT title, content FROM reports WHERE mode=? AND day=? AND slot=?",
                          (mode, *key)).fetchone()
    return db.execute("SELECT title, content FROM reports WHERE day=? AND slot=? ORDER BY mode LIMIT 1",
                      key).fetchone()


def persist(db, day: date, slot: str, now: datetime, title: str, content: str, events,
            *, mode: str = "record") -> tuple[str, str]:
    key = (mode, day.isoformat(), slot)
    with db:
        created = db.execute("INSERT OR IGNORE INTO reports VALUES (?, ?, ?, ?, ?, ?)",
                             (*key, title, content, now.isoformat())).rowcount
        if created:
            db.executemany("INSERT INTO report_events VALUES (?, ?, ?, ?)",
                           ((mode, event["event_id"], *key[1:]) for event in events))
    return tuple(stored(db, day, slot, mode=mode))

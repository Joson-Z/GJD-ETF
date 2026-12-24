"""Daily, aligned public NAV review. No intraday proxies, orders or account access."""
from __future__ import annotations

import argparse
import os
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from statistics import mean

import requests

from etf_monitor.core import local_now
from etf_monitor.qq import QQBot
from etf_monitor.push import Rejected


D = Decimal
FUNDS = {"025500": "东方阿尔法科技智选C", "011840": "天弘人工智能C"}


@dataclass(frozen=True)
class Review:
    label: str
    reason: str


def classify(values: list[Decimal]) -> Review:
    """Newest first, exactly one NAV per published date. Thresholds are review heuristics."""
    last = values[0]
    peak = max(values[:10])
    drawdown = 1 - last / peak
    ma5 = mean(values[:5])
    ma10 = mean(values[:10])
    previous5 = mean(values[1:6])
    consecutive_weakness = last < ma5 and values[1] < previous5
    if consecutive_weakness and drawdown >= D('0.10'):
        return Review("减仓复核", f"连续两日低于各自5日均线，距10日高点回落{drawdown:.1%}。核对集中度，超预算再减。")
    if last < min(values[1:6]):
        return Review("暂停加仓", "跌破此前5个净值日低点，先观察。")
    if (all(values[i] > mean(values[i:i+5]) for i in range(3))
            and last > ma10 and ma5 > previous5
            and last <= ma10 * D('1.03')):
        return Review("加仓复核", "连续3日站上各自5日均线，5日均线上行，高于10日均线不超过3%。仅在有余量时考虑小额分批。")
    return Review("观察", "暂未满足复核条件。")


def extract(rows, today):
    """Check the 10-session window and accept only today's published NAV."""
    if len(rows) < 10:
        raise ValueError("净值样本不足")
    dates, prices = [], []
    for row in rows[:10]:
        day = date.fromisoformat(row["FSRQ"])
        v = D(str(row["DWJZ"]))
        if not v.is_finite() or v <= 0 or day.weekday() > 4:
            raise ValueError("无效净值或日期")
        if prices:
            # The newer day's reported return must agree with its NAV change.
            daily = D(str(rows[len(prices) - 1]["JZZZL"]))
            if not daily.is_finite() or abs((prices[-1] / v - 1) * 100 - daily) > D("0.05"):
                raise ValueError("净值变动与披露涨幅不一致")
        if row.get("FHSP") or row.get("FHFCZ") or row.get("FHFCZ10"):
            raise ValueError("分红、折算须人工核对")
        if dates and (day >= dates[-1] or dates[-1] - day > timedelta(days=12)):
            raise ValueError("日期重复、倒序或间隔过大")
        dates.append(day)
        prices.append(v)
    if dates[0] != today:
        raise ValueError("尚未取得当日净值")
    return dates, prices


def compare(data, today):
    if set(data) != set(FUNDS):
        raise ValueError("基金缺失")
    dates = None
    signals = {}
    for name, rows in data.items():
        days, values = extract(rows, today)
        if dates is not None and dates != days:
            raise ValueError("两只基金交易日未对齐")
        dates = days
        result = classify(values)
        if result.label == "加仓复核" and rows[0].get("SGZT") != "开放申购":
            result = Review("观察", "申购状态待核对。")
        if result.label == "减仓复核" and rows[0].get("SHZT") != "开放赎回":
            result = Review("暂停加仓", "赎回状态待核对。")
        signals[name] = result
    if any(item.label in {"暂停加仓", "减仓复核"} for item in signals.values()):
        for name, item in signals.items():
            if item.label == "加仓复核":
                signals[name] = Review("观察", "另一只科技基金仍偏弱，暂缓增加同类风险。")
    return signals


def fetch(code):
    response = requests.get("https://api.fund.eastmoney.com/f10/lsjz",
                            params={"fundCode": code, "pageIndex": 1, "pageSize": 20},
                            headers={"Referer": "https://fundf10.eastmoney.com/", "User-Agent": "Mozilla/5.0"},
                            timeout=(5, 10), allow_redirects=False)
    response.raise_for_status()
    payload = response.json()
    if payload["ErrCode"] != 0:
        raise ValueError("净值服务异常")
    return payload["Data"]["LSJZList"]


def review(data, day):
    current = compare(data, day)
    previous_data = {code: rows[1:] for code, rows in data.items()}
    previous = compare(previous_data, date.fromisoformat(previous_data["025500"][0]["FSRQ"]))
    lines = []
    for code, name in FUNDS.items():
        signal = current[code]
        if signal.label == "观察" or signal.label == previous[code].label:
            continue
        value = data[code][0]["DWJZ"]
        lines.append(f"{name} {code}｜{signal.label}\n单位净值 {value}。{signal.reason}")
    if not lines:
        return None
    return (f"{day} 公布净值｜天天基金\n" + "\n".join(lines) +
            "\n先核对全账户亏损、仓位和用钱计划。未核实预算不加仓。"
            "\n仅供下一交易日复核，成交净值未知。")


def deliver(db, day, message, sender):
    """Claim before sending. Unknown outcomes must not be automatically replayed."""
    db.execute("""CREATE TABLE IF NOT EXISTS reviews (
        day TEXT PRIMARY KEY, state TEXT NOT NULL, checked_at TEXT NOT NULL)""")
    with db:
        claimed = db.execute("INSERT OR IGNORE INTO reviews VALUES (?,?,?)",
                             (str(day), "sending" if message else "quiet", local_now().isoformat())).rowcount
    if not claimed:
        return "duplicate"
    if not message:
        return "quiet"
    try:
        sender.send("观潮｜基金仓位复核", message)
        state = "accepted"
    except Rejected:
        state = "rejected"
    except Exception:
        state = "unknown"
    with db:
        db.execute("UPDATE reviews SET state=? WHERE day=?", (state, str(day)))
    return state


def run(now, start=None):
    """Live mode only in the evening or the following morning, never backfill older days."""
    day = now.date()
    if start is not None:
        if now.hour == 8:
            day -= timedelta(days=1)
        elif now.hour < 20:
            return "outside_window"
        if day < start or day.weekday() >= 5:
            return "outside_window"
        push_mode = os.getenv("FUND_REVIEW_PUSH_MODE")
        if push_mode is None or not push_mode.strip():
            push_mode = os.getenv("ALERT_PUSH_MODE")
        if (os.getenv("MONITOR_MODE"), os.getenv("PUSH_CHANNEL"), push_mode) != ("push", "qq", "push"):
            return "disabled"
    data = {code: fetch(code) for code in FUNDS}
    if start is None:
        day = date.fromisoformat(data["025500"][0]["FSRQ"])
        if day > now.date():
            raise ValueError('未来净值')
        return f"preview {day}\n" + (review(data, day) or "无新增提示")
    if any(not rows or rows[0]["FSRQ"] != str(day) for rows in data.values()):
        return "waiting"
    message = review(data, day)
    database = Path(os.environ["MONITOR_DB"])
    sender = QQBot.from_env(database)
    sender.recipient()
    with closing(sqlite3.connect(database.with_name("fund-review.sqlite"), timeout=5)) as db:
        return deliver(db, day, message, sender)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--send-from", type=date.fromisoformat,
                        help="启用已绑定 QQ，忽略早于此日期的净值。省略时只预览。")
    args = parser.parse_args()
    try:
        result = run(local_now(), args.send_from)
    except Exception as error:
        raise SystemExit("fund-review unavailable " + type(error).__name__) from None
    print(result)
    if result in {"unknown", "rejected"}:
        raise SystemExit(1)

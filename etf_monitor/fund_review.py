"""Daily, aligned public NAV exit-only review. No intraday proxies, orders or account access."""
from __future__ import annotations

import argparse
import os
import sqlite3
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal, DecimalException, InvalidOperation
from pathlib import Path
from statistics import mean

import requests

from etf_monitor.core import local_now
from etf_monitor.qq import QQBot
from etf_monitor.push import Rejected


D = Decimal
FUNDS = {
    "025500": "东方阿尔法科技智选C",
    "011840": "天弘人工智能C",
    "014320": "德邦半导体产业C",
    "016708": "华夏有色金属联接C",
}
NON_TRIGGER_LABELS = {"观察不动", "人工核对", "数据未到"}
SEP = "──────────"


@dataclass(frozen=True)
class Review:
    label: str
    reason: str


def classify(values: list[Decimal]) -> Review:
    """Newest first, exactly one NAV per published date. Exit-only review heuristics (never emit buy)."""
    last = values[0]
    prev = values[1]
    peak10 = max(values[:10])
    low10 = min(values[:10])
    drawdown = 1 - last / peak10
    rebound = last / low10 - 1
    ma5 = mean(values[:5])
    ma10 = mean(values[:10])
    previous5 = mean(values[1:6])
    consecutive_weakness = last < ma5 and prev < previous5
    two_day_up = last > prev and prev > values[2]

    if consecutive_weakness and drawdown >= D("0.08"):
        return Review(
            "破位控险复核",
            f"连续两日低于各自5日均线，距10日高点回落{drawdown:.1%}。弱势严禁补仓，核对次日是否削减风险敞口。",
        )
    if last > ma5 and last > ma10 and (last >= ma10 * D("1.01") or rebound >= D("0.02")):
        return Review(
            "反弹减仓窗口",
            f"站上5日及10日均线（距10日低点反弹{rebound:.1%}）。适合次日15:00前借红盘分批赎回，或14:30后平替迁至场内ETF。",
        )
    if two_day_up and rebound >= D("0.03"):
        return Review(
            "反弹减仓窗口",
            f"连涨两日且距10日低点反弹{rebound:.1%}。适合次日15:00前借反弹分批减仓，严禁场外补仓。",
        )
    if last < min(values[1:6]):
        return Review("弱势禁买", "跌破此前5个净值日低点，严禁场外补仓摊薄，静待反弹窗口。")
    return Review("观察不动", "暂未触发反弹减仓或破位控险条件，只退不进、严禁补仓。")


def extract(rows, today):
    """Check the 10-session window and accept only today's published NAV."""
    if not rows or len(rows) < 10:
        raise ValueError("净值样本不足")
    dates, prices = [], []
    for row in rows[:10]:
        try:
            day = date.fromisoformat(str(row["FSRQ"]))
            v = D(str(row["DWJZ"]))
        except (KeyError, TypeError, ValueError, InvalidOperation):
            raise ValueError("无效净值或日期") from None
        if not v.is_finite() or v <= 0 or day.weekday() > 4:
            raise ValueError("无效净值或日期")
        if prices:
            # The newer day's reported return must agree with its NAV change.
            try:
                daily = D(str(rows[len(prices) - 1]["JZZZL"]))
            except (KeyError, TypeError, ValueError, InvalidOperation):
                raise ValueError("净值变动与披露涨幅不一致") from None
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


def _evaluate_one(rows, today):
    if not rows:
        return None, Review("数据未到", "当日净值未公布或抓取失败，须人工核对。")
    if not isinstance(rows[0], dict):
        return None, Review("人工核对", "无效净值或日期，该标的不参与触发。")
    first_day = str(rows[0].get("FSRQ", ""))
    if first_day != str(today):
        return None, Review("数据未到", "当日净值尚未公布，须人工核对。")
    try:
        days, values = extract(rows, today)
        result = classify(values)
    except ValueError as err:
        return None, Review("人工核对", f"{err}，该标的不参与触发。")
    except DecimalException:
        return None, Review("人工核对", "净值计算异常，该标的不参与触发。")
    if result.label == "反弹减仓窗口" and rows[0].get("SHZT") != "开放赎回":
        result = Review("观察不动", "暂停赎回，次日先核对赎回状态，严禁补仓。")
    elif result.label == "破位控险复核" and rows[0].get("SHZT") != "开放赎回":
        result = Review("弱势禁买", "暂停赎回，先核对赎回状态，严禁补仓。")
    return tuple(days), result


def compare(data, today):
    """Evaluate each fund independently so single-fund anomalies never block healthy funds."""
    date_tuples = {}
    signals = {}
    for code in FUNDS:
        rows = data.get(code)
        days_key, result = _evaluate_one(rows, today)
        signals[code] = result
        if days_key is not None:
            date_tuples[code] = days_key

    if not date_tuples:
        raise ValueError("全部基金净值不可用")

    if len(date_tuples) >= 2:
        counts = Counter(date_tuples.values())
        canonical, top_count = counts.most_common(1)[0]
        if len(counts) > 1:
            if top_count <= len(date_tuples) // 2:
                raise ValueError("基金交易日未对齐")
            for code, days_key in list(date_tuples.items()):
                if days_key != canonical:
                    signals[code] = Review("人工核对", "交易日序列与多数标的未对齐，该标的不参与触发。")
                    del date_tuples[code]

    return signals


def _previous_signal_for(rows, current_day):
    """Compute a single fund's previous-session signal; returns None if prior baseline is unavailable."""
    if not rows or len(rows) < 11:
        return None
    if str(rows[0].get("FSRQ", "")) != str(current_day):
        return None
    prev_rows = rows[1:]
    try:
        prev_day = date.fromisoformat(str(prev_rows[0]["FSRQ"]))
    except (KeyError, TypeError, ValueError):
        return None
    days_key, sig = _evaluate_one(prev_rows, prev_day)
    if days_key is None:
        return None
    return sig


def _rebound_streak(rows, current_day):
    """Count consecutive trading days ending at current_day in '反弹减仓窗口', plus whether sample truncated."""
    if not rows or str(rows[0].get("FSRQ", "")) != str(current_day):
        return 0, False
    max_offsets = len(rows) - 9
    if max_offsets <= 0:
        return 0, False
    streak = 0
    for offset in range(max_offsets):
        sub = rows[offset:]
        try:
            sub_day = date.fromisoformat(str(sub[0]["FSRQ"]))
        except (KeyError, TypeError, ValueError):
            return streak, False
        days_key, sig = _evaluate_one(sub, sub_day)
        if days_key is None or sig.label != "反弹减仓窗口":
            return streak, False
        streak += 1
    return streak, True


def _is_strict_10d_high(rows):
    if not rows or len(rows) < 10:
        return False
    try:
        vals = [D(str(r["DWJZ"])) for r in rows[:10]]
    except (KeyError, TypeError, ValueError, InvalidOperation):
        return False
    return vals[0] > max(vals[1:10])


def fetch(code, pages=3):
    rows_out = []
    seen_days = set()
    with requests.Session() as session:
        session.headers.update({"Referer": "https://fundf10.eastmoney.com/", "User-Agent": "Mozilla/5.0"})
        for page in range(1, pages + 1):
            response = session.get(
                "https://api.fund.eastmoney.com/f10/lsjz",
                params={"fundCode": code, "pageIndex": page, "pageSize": 20},
                timeout=(5, 10),
                allow_redirects=False,
            )
            response.raise_for_status()
            payload = response.json()
            if payload["ErrCode"] != 0:
                raise ValueError("净值服务异常")
            page_rows = payload["Data"]["LSJZList"] or []
            for row in page_rows:
                day_key = str(row.get("FSRQ", ""))
                if day_key and day_key not in seen_days:
                    seen_days.add(day_key)
                    rows_out.append(row)
            if len(page_rows) < 20:
                break
    return rows_out


def _format_valid_nav(row):
    return f"{row['DWJZ']}（{row['JZZZL']}%）"


def _format_row_line(code, name, rows, signal, day):
    header = f"· {name} {code}"
    if signal.label == "人工核对":
        return f"{header}\n  人工核对（{signal.reason}）"
    if signal.label == "数据未到" or not rows or str(rows[0].get("FSRQ", "")) != str(day):
        return f"{header}\n  数据未到（须人工核对）"
    return f"{header}\n  净值 {_format_valid_nav(rows[0])}｜{signal.label}"


def format_snapshot(data, day, current=None):
    """Render a compact 4-fund status overview for next-day exit planning."""
    signals = current if current is not None else compare(data, day)
    rows_out = [
        _format_row_line(code, name, data.get(code), signals[code], day)
        for code, name in FUNDS.items()
    ]
    return "\n\n".join(rows_out)


def review(data, day):
    current = compare(data, day)
    triggered = []
    others = []
    has_missing = False
    for code, name in FUNDS.items():
        signal = current[code]
        rows = data.get(code)
        if signal.label == "数据未到":
            has_missing = True
        if signal.label in NON_TRIGGER_LABELS:
            others.append(_format_row_line(code, name, rows, signal, day))
            continue
        prev_sig = _previous_signal_for(rows, day)
        nav = _format_valid_nav(rows[0])
        if prev_sig is not None and signal.label != prev_sig.label:
            triggered.append(
                f"▸ {name} {code}\n"
                f"  【提示】{signal.label}\n"
                f"  净值：{nav}\n"
                f"  说明：{signal.reason}"
            )
        elif signal.label == "反弹减仓窗口" and prev_sig is not None and prev_sig.label == "反弹减仓窗口":
            streak, truncated = _rebound_streak(rows, day)
            new_high = _is_strict_10d_high(rows)
            every_two_days = (not truncated) and streak >= 3 and (streak - 1) % 2 == 0
            if new_high or every_two_days:
                if new_high:
                    streak_note = f"持续处于反弹减仓窗口（至少{streak}日）" if truncated else f"连续第{streak}日处于反弹减仓窗口"
                    extra = f"{streak_note}且创近10日净值新高。{signal.reason}"
                else:
                    extra = f"已连续第{streak}个交易日处于反弹减仓窗口，若尚未完成分批退出可核对次日计划。{signal.reason}"
                triggered.append(
                    f"▸ {name} {code}\n"
                    f"  【续窗提示】{signal.label}\n"
                    f"  净值：{nav}\n"
                    f"  说明：{extra}"
                )
            else:
                others.append(_format_row_line(code, name, rows, signal, day))
        else:
            others.append(_format_row_line(code, name, rows, signal, day))
    if not triggered:
        return None
    parts = [
        f"{day} 晚间净值\n次日退出计划参考",
        f"{SEP}\n【重点提示】\n" + "\n\n".join(triggered),
    ]
    if others:
        parts.append(f"{SEP}\n【其余标的】\n" + "\n\n".join(others))
    if has_missing:
        parts.append("注：部分标的当日净值未到，受同日单发限制后续补出不再补发，请人工核对。")
    parts.append(
        f"{SEP}\n只退不进原则：\n"
        "· 严禁场外补仓\n"
        "· 赎回前逐批核对份额类别、确认日及适用费率\n"
        "· 仅供次日15:00前参考，当日净值未知"
    )
    return "\n\n".join(parts)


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
        sender.send("观潮｜场外退出复核", message)
        state = "accepted"
    except Rejected:
        state = "rejected"
    except Exception:
        state = "unknown"
    with db:
        db.execute("UPDATE reviews SET state=? WHERE day=?", (state, str(day)))
    return state


def _fetch_all():
    data = {}
    for code in FUNDS:
        try:
            data[code] = fetch(code)
        except Exception:
            data[code] = []
    return data


def _choose_preview_day(data, today):
    date_sets = []
    latest_days = []
    for rows in data.values():
        if not rows:
            continue
        parsed = []
        for row in rows[:5]:
            try:
                d = date.fromisoformat(str(row["FSRQ"]))
            except (KeyError, TypeError, ValueError):
                continue
            if d > today:
                raise ValueError("未来净值")
            parsed.append(d)
        if parsed:
            date_sets.append(set(parsed))
            latest_days.append(parsed[0])
    if not date_sets:
        raise ValueError("全部基金净值不可用")
    common = set.intersection(*date_sets)
    if common:
        return max(common)
    return max(latest_days)


def run(now, start=None):
    """Live mode only in the evening or the following morning, never backfill older days."""
    day = now.date()
    is_final_window = False
    if start is not None:
        if now.hour == 8:
            day -= timedelta(days=1)
            is_final_window = True
        elif now.hour < 20:
            return "outside_window"
        if day < start or day.weekday() >= 5:
            return "outside_window"
        push_mode = os.getenv("FUND_REVIEW_PUSH_MODE")
        if push_mode is None or not push_mode.strip():
            push_mode = os.getenv("ALERT_PUSH_MODE")
        if (os.getenv("MONITOR_MODE"), os.getenv("PUSH_CHANNEL"), push_mode) != ("push", "qq", "push"):
            return "disabled"
    data = _fetch_all()
    if start is None:
        day = _choose_preview_day(data, now.date())
        # Align rows to chosen preview day when some funds have already published a newer day
        aligned = {}
        for code, rows in data.items():
            idx = next((i for i, r in enumerate(rows) if isinstance(r, dict) and str(r.get("FSRQ", "")) == str(day)), None)
            aligned[code] = rows[idx:] if idx is not None else rows
        msg = review(aligned, day)
        if msg:
            return f"preview {day}\n{msg}"
        return f"preview {day}\n无新增触发（不推送）\n{format_snapshot(aligned, day)}"

    ready = [code for code, rows in data.items() if rows and isinstance(rows[0], dict)
             and str(rows[0].get("FSRQ", "")) == str(day)]
    if not ready:
        return "waiting"
    if len(ready) < len(FUNDS) and not is_final_window:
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

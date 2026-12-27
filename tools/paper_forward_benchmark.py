"""Separate, append-only CSI 300 Total Return closes for the paper leaderboard."""
from __future__ import annotations

import json
import math
import sqlite3
import sys
from contextlib import closing
from datetime import date
from http.client import HTTPException
from pathlib import Path
from urllib.request import Request, urlopen

from etf_monitor.calendar import CalendarUnavailable
from tools.paper_forward_integrity import (
    atomic_write_json, ensure_shanghai, is_official_session, open_sessions_between,
    previous_official_session,
)

URL = "https://www.csindex.com.cn/csindex-home/perf/index-perf"
NAME = "沪深300全收益指数"
SOURCE = "中证指数官网 H00300（沪深300全收益指数）"


def _close(value) -> float:
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise ValueError("H00300 收盘点位无效")
    return float(value)


def _sessions(start: str, end: str) -> list[str]:
    if end < start or not is_official_session(date.fromisoformat(start)) or not is_official_session(date.fromisoformat(end)):
        raise ValueError("H00300 起止日须为有序交易日")
    return [start, *open_sessions_between(start, end)]


def read_cache(path: Path) -> dict[str, float]:
    data = json.loads(path.read_text("utf-8"))
    if (not isinstance(data, dict) or data.get("code") != "H00300"
            or data.get("name") != NAME or data.get("source") != URL):
        raise ValueError("全收益基准身份不符")
    closes = data.get("closes")
    if not isinstance(closes, dict) or not closes:
        raise ValueError("H00300 无有效收盘序列")
    result = {}
    for day, value in closes.items():
        d = date.fromisoformat(day)
        if d.isoformat() != day or not is_official_session(d):
            raise ValueError("H00300 非交易日数据")
        result[day] = _close(value)
    return result


def fetch(start: str, end: str, *, timeout: int = 12) -> dict[str, float]:
    days = _sessions(start, end)
    url = f"{URL}?indexCode=H00300&startDate={start.replace('-', '')}&endDate={end.replace('-', '')}"
    req = Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://www.csindex.com.cn/"})
    with urlopen(req, timeout=timeout) as res:
        data = json.loads(res.read(2_000_000))
    if not isinstance(data, dict) or str(data.get("code")) != "200" or not isinstance(data.get("data"), list):
        raise ValueError("中证指数未返回有效数据")
    closes = {}
    for row in data["data"]:
        if not isinstance(row, dict) or row.get("indexCode") != "H00300" or row.get("indexNameCnAll") != NAME:
            raise ValueError("拒绝非沪深300全收益指数")
        day = date.fromisoformat(str(row["tradeDate"])).isoformat()
        if day in closes:
            raise ValueError("H00300 日期重复")
        closes[day] = _close(row.get("close"))
    if sorted(closes) != days:
        raise ValueError(f"H00300 {start} 至 {end} 日历不完整")
    return closes


def sync(path: Path, start: str, end: str, *, timeout: int = 12) -> dict[str, float]:
    """Require complete coverage. Never rewrite an observed close on a revision."""
    dates = _sessions(start, end)
    closes = read_cache(path) if path.exists() else {}
    missing = [day for day in dates if day not in closes]
    if not missing:
        return closes
    # Include the preceding close when possible to detect changed series.
    first = missing[0]
    if first != start or first == end:
        first = previous_official_session(first)
    incoming = fetch(first, end, timeout=timeout)
    for day, value in incoming.items():
        if day in closes and closes[day] != value:
            raise ValueError(f"H00300 {day} 发生修订，保留已存值待核实")
        if day >= start:
            closes[day] = value
    atomic_write_json(path, {
        "code": "H00300", "name": NAME, "source": URL,
        "updated_at": ensure_shanghai().isoformat(timespec="seconds"),
        "closes": dict(sorted(closes.items())),
    })
    return closes


def cache_path(ledger: Path) -> Path:
    return ledger.with_suffix(".H00300.json")


def refresh_for_ledger(ledger: Path, end: str) -> None:
    """An unavailable benchmark freezes the affected ranks, never the orders."""
    try:
        with closing(sqlite3.connect(ledger.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            start = db.execute("SELECT MIN(started_day) FROM forward_batches").fetchone()[0]
        if start and start <= end:
            sync(cache_path(ledger), start, end)
            print(f"H00300 已核对 {start} 至 {end}", file=sys.stderr)
    except (ValueError, KeyError, OSError, sqlite3.Error, OverflowError, HTTPException, CalendarUnavailable) as exc:
        print(f"H00300 未更新，缺基准时暂停排名 ({type(exc).__name__})", file=sys.stderr)

from __future__ import annotations

import logging
import math
import os
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime
from importlib import import_module
from statistics import mean, median
from threading import Lock
from time import monotonic
from typing import Iterable, Protocol

import requests

from .core import SHANGHAI, Settings, at, bar_ends, local_now, session_ends

LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class Bar:
    code: str
    ended: datetime
    open: float
    close: float
    volume: float
    amount: float

    def __post_init__(self):
        if self.ended.tzinfo is not None:
            object.__setattr__(self, "ended", self.ended.astimezone(SHANGHAI).replace(tzinfo=None))
        if (not all(math.isfinite(value) for value in (self.open, self.close, self.volume, self.amount))
                or min(self.open, self.close) <= 0 or min(self.volume, self.amount) < 0):
            raise ValueError("无效的 ETF 价格、成交量或成交额")


class MarketProvider(Protocol):
    def fetch(self, code: str, start: datetime, end: datetime) -> Iterable[Bar]: ...


class MarketCoolingDown(RuntimeError):
    pass


class Sina:
    url = "https://quotes.sina.cn/cn/api/openapi.php/CN_MarketDataService.getKLineData"

    def fetch(self, code: str, start: datetime, end: datetime) -> Iterable[Bar]:
        exchange = {"1": "sz", "5": "sh"}[code[0]]
        # The endpoint returns the latest N bars, regardless of the requested end date.
        length = 64 if start.date() == local_now().date() else 1023
        params = {"symbol": exchange + code, "scale": 5, "ma": "no", "datalen": length}
        for attempt in range(2):
            try:
                response = requests.get(self.url, params=params, timeout=(5, 12))
                response.raise_for_status()
                break
            except requests.Timeout:
                if attempt:
                    raise
        result = response.json()["result"]
        if result["status"]["code"] != 0 or not isinstance(result["data"], list):
            raise ValueError("新浪五分钟行情响应异常")
        for row in result["data"]:
            ended = datetime.fromisoformat(row["day"])
            if start <= ended <= end and session_bar(ended):
                yield Bar(code, ended, float(row["open"]), float(row["close"]),
                          float(row["volume"]) / 100, float(row["amount"]))


class Akshare:
    def __init__(self):
        import akshare
        from akshare.utils.http import Push2RateLimitError

        self.ak = akshare
        self.rate_limit_error = Push2RateLimitError
        self.lock = Lock()
        self.retry_at = 0.0
        self.cooldown = 0

    def fetch(self, code: str, start: datetime, end: datetime) -> Iterable[Bar]:
        with self.lock:
            retry_at = self.retry_at
            if monotonic() < retry_at:
                raise MarketCoolingDown("东方财富行情源处于限流退避期")
        try:
            frame = self.ak.fund_etf_hist_min_em(
                symbol=code, period="5", adjust="",
                start_date=start.isoformat(sep=" "),
                end_date=end.isoformat(sep=" "),
            )
        except self.rate_limit_error:
            with self.lock:
                if self.retry_at == retry_at:
                    self.cooldown = min(900, max(60, self.cooldown * 2))
                    self.retry_at = monotonic() + self.cooldown
                    LOG.warning("东方财富行情触发限流退避 %s 秒｜%s Push2RateLimitError", self.cooldown, code)
            raise
        with self.lock:
            if self.retry_at == retry_at:
                self.retry_at = 0.0
                self.cooldown = 0
        if frame.empty:
            return
        columns = ["时间", "开盘", "收盘", "成交量", "成交额"]
        for ended, opening, closing, volume, amount in frame[columns].itertuples(index=False, name=None):
            try:
                yield Bar(code, datetime.fromisoformat(str(ended)), float(opening), float(closing),
                          float(volume), float(amount))
            except (TypeError, ValueError) as exc:
                LOG.warning("%s %s 行情行无效 (%s)", code, ended, type(exc).__name__)


class TusharePermissionError(RuntimeError):
    pass


class Tushare:
    def __init__(self):
        self.token = os.getenv("TUSHARE_TOKEN", "").strip()
        if not self.token:
            raise ValueError("Tushare 行情源需要设置 TUSHARE_TOKEN")

    def fetch(self, code: str, start: datetime, end: datetime) -> Iterable[Bar]:
        market = {"1": "SZ", "5": "SH"}[code[0]]
        ticker = f"{code}.{market}"
        today = local_now().date()
        if end.date() == today:
            yield from self.query(code, "rt_etf_min_daily", "time", {"ts_code": ticker, "freq": "5MIN"})
            end = at(today, "00:00")
        if start < end:
            yield from self.query(code, "etf_mins", "trade_time", {
                "ts_code": ticker, "freq": "5min", "start_date": start.isoformat(sep=" "),
                "end_date": end.isoformat(sep=" "),
            })

    def query(self, code: str, api: str, timestamp: str, params: dict[str, str]) -> Iterable[Bar]:
        fields = ("ts_code", timestamp, "open", "close", "vol", "amount")
        response = requests.post("https://api.tushare.pro", timeout=(5, 10), allow_redirects=False, json={
            "api_name": api, "token": self.token, "params": params, "fields": ",".join(fields),
        })
        response.raise_for_status()
        result = response.json()
        if result["code"] == 2002:
            raise TusharePermissionError("Tushare ETF 分钟行情权限不足")
        if result["code"] != 0:
            raise RuntimeError("Tushare ETF 分钟行情请求失败")
        data = result["data"]
        for item in data["items"]:
            row = dict(zip(data["fields"], item, strict=True))
            if row["ts_code"] == params["ts_code"]:
                yield Bar(code, datetime.fromisoformat(row[timestamp]), float(row["open"]),
                          float(row["close"]), float(row["vol"]), float(row["amount"]))


def make_provider(name: str) -> MarketProvider:
    if name == "sina":
        return Sina()
    if name == "akshare":
        return Akshare()
    if name == "tushare":
        return Tushare()
    if name == "rqdata":
        raise RuntimeError(f"{name} 为预留行情接口，接入后使用模块名:工厂名选择")
    module, separator, factory = name.partition(":")
    if not separator:
        raise ValueError("行情源须为 sina、akshare、tushare 或 模块名:工厂名")
    return getattr(import_module(module), factory)()


def session_bar(value: datetime) -> bool:
    clock = value.strftime("%H:%M")
    return (value.minute % 5 == 0 and value.second == value.microsecond == 0
            and ("09:35" <= clock <= "11:30" or "13:05" <= clock <= "15:00"))


def put_bars(db, source: str, bars: Iterable[Bar]) -> None:
    with db:
        db.executemany(
            "INSERT INTO bars VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET "
            "open=excluded.open, close=excluded.close, volume=excluded.volume, amount=excluded.amount",
            ((source, bar.code, bar.ended.isoformat(), bar.open, bar.close, bar.volume, bar.amount)
             for bar in bars if session_bar(bar.ended)),
        )


def collect(db, settings: Settings, provider: MarketProvider, day: date, slot: str,
            history: list[date], codes: tuple[str, ...] | None = None, *,
            fallback: MarketProvider | None = None) -> list[str]:
    deadline = bar_ends(day, slot)[-1]
    start = at(min(history, default=day), "09:30")
    target_codes = settings.codes if codes is None else codes
    allowed_days = {day, *history}

    def fetch_batch(source: MarketProvider, name: str, batch: tuple[str, ...]) -> dict[str, str]:
        cached_history = set()
        if isinstance(source, Sina) and history and batch and day == local_now().date():
            # Only shorten the request when this same source has every baseline bar.
            placeholders = ",".join("?" for _ in history)
            cached_history = {row[0] for row in db.execute(
                f"SELECT code FROM bars WHERE provider=? AND substr(ended,1,10) IN ({placeholders}) "
                "GROUP BY code HAVING count(*)=?",
                (name, *(prior.isoformat() for prior in history), len(history) * len(session_ends(day))),
            )}

        def fetch(code):
            bars = []
            fetch_start = at(day, "09:30") if code in cached_history else start
            try:
                for bar in source.fetch(code, fetch_start, deadline):
                    if (bar.code == code and bar.ended.date() in allowed_days
                            and start <= bar.ended <= deadline and session_bar(bar.ended)):
                        bars.append(bar)
            except Exception as exc:
                return code, bars, type(exc).__name__
            error = None if any(bar.ended.date() == day for bar in bars) else "当日行情未到"
            return code, bars, error

        errors = {}
        if batch:
            with ThreadPoolExecutor(max_workers=settings.workers) as pool:
                for code, bars, error in pool.map(fetch, batch):
                    put_bars(db, name, bars)
                    if error:
                        errors[code] = error
        return errors

    problems = fetch_batch(provider, settings.provider, target_codes)
    if fallback is not None and settings.fallback_provider is not None:
        ends = [ended for ended in session_ends(day) if ended <= deadline]
        missing = missing_codes(db, settings, ends, target_codes)
        if missing:
            LOG.info("备用行情源 %s 补采 %s 只 ETF", settings.fallback_provider, len(missing))
            backup_errors = fetch_batch(fallback, settings.fallback_provider, missing)
            unresolved = set(missing_codes(db, settings, ends, missing))
            for code in missing:
                primary_error = problems.get(code)
                if code in backup_errors:
                    error = f"{settings.fallback_provider} {backup_errors[code]}"
                    problems[code] = f"{primary_error} / {error}" if primary_error else error
                elif code not in unresolved:
                    problems.pop(code, None)
    return [f"{code} {error}" for code, error in problems.items()]


def missing_end_codes(db, settings: Settings, day: date, slot: str) -> tuple[str, ...]:
    return missing_codes(db, settings, bar_ends(day, slot)[-1:], settings.codes)


def missing_codes(db, settings: Settings, ends: list[datetime], codes: tuple[str, ...]) -> tuple[str, ...]:
    rows = db.execute(
        "SELECT code FROM bars WHERE provider IN (?,?) AND ended BETWEEN ? AND ? "
        "GROUP BY code HAVING COUNT(DISTINCT ended)=?",
        (settings.provider, settings.fallback_provider, ends[0].isoformat(), ends[-1].isoformat(), len(ends)),
    )
    available = {row["code"] for row in rows}
    return tuple(code for code in codes if code not in available)


@dataclass(frozen=True)
class Spike:
    group: str
    ended: datetime
    amount: float
    multiple: float
    change: float
    samples: int


@dataclass
class Summary:
    spikes: list[Spike]
    latest: datetime | None
    missing: Counter
    short_history: Counter
    late: list[str]
    used_fallback: bool = False


def summarize(db, settings: Settings, day: date, slot: str, history: list[date], *,
              full_day: bool = False) -> Summary:
    ends = session_ends(day) if full_day else bar_ends(day, slot)
    last = ends[-1]
    allowed_days = {day, *history}
    rows = db.execute(
        "SELECT provider, code, ended, open, close, amount FROM bars "
        "WHERE provider IN (?,?) AND ended>=? AND ended<=? ORDER BY provider=?",
        (settings.provider, settings.fallback_provider, min(allowed_days).isoformat(), last.isoformat(),
         settings.provider),
    )
    bars = {(row["code"], datetime.fromisoformat(row["ended"])): row for row in rows}
    result = Summary([], None, Counter(), Counter(), [])
    current_ends = {ended for ended in ends if any((code, ended) in bars for code in settings.codes)}
    result.latest = max(current_ends, default=None)
    for group, codes in settings.groups.items():
        group_spikes = []
        if any((code, last) not in bars for code in codes):
            result.late.append(group)
        for ended in ends:
            current = [bars.get((code, ended)) for code in codes]
            if any(row is None for row in current):
                result.missing[group] += 1
                continue
            if any(row["provider"] != settings.provider for row in current):
                result.used_fallback = True
            samples = []
            for previous_day in history:
                previous_end = datetime.combine(previous_day, ended.time())
                previous = [bars.get((code, previous_end)) for code in codes]
                if all(row is not None for row in previous):
                    amount = sum(row["amount"] for row in previous)
                    if amount > 0:
                        samples.append(amount)
                        if any(row["provider"] != settings.provider for row in previous):
                            result.used_fallback = True
            if len(samples) < settings.min_samples:
                result.short_history[group] += 1
                continue
            amount = sum(row["amount"] for row in current)
            multiple = amount / median(samples)
            if multiple >= settings.threshold:
                change = mean(row["close"] / row["open"] - 1 for row in current)
                group_spikes.append(Spike(group, ended, amount, multiple, change, len(samples)))
        if group_spikes:
            result.spikes.append(max(group_spikes, key=lambda spike: spike.multiple))
    result.spikes = sorted(result.spikes, key=lambda spike: (-spike.multiple, spike.ended, spike.group))[:3]
    return result

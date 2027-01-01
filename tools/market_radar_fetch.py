"""Public ETF data sources. No dependency on live collectors or trading ledgers."""
from __future__ import annotations

import hashlib
import io
import json
import os
import re
import tempfile
import threading
import time
from concurrent.futures import Future
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from functools import lru_cache, wraps
from pathlib import Path
from urllib.parse import urlsplit
from zipfile import BadZipFile

import requests

from etf_monitor.calendar import official_days

CN = timezone(timedelta(hours=8))
START = "2021-09-01"
POOL = {
    "510300": ("沪深300", "broad", "equity"),
    "510500": ("中证500", "broad", "equity"),
    "588000": ("科创50", "tech", "equity"),
    "515980": ("人工智能", "tech", "equity"),
    "562500": ("机器人", "tech", "equity"),
    "512880": ("证券", "cyclical", "equity"),
    "512400": ("有色金属", "cyclical", "equity"),
    "515220": ("煤炭", "cyclical", "equity"),
    "159928": ("消费", "consumer_health", "equity"),
    "512010": ("医药", "consumer_health", "equity"),
    "512660": ("军工", "defense", "equity"),
    "518880": ("黄金", "defensive", "gold"),
    "512890": ("红利低波", "defensive", "equity"),
    "511260": ("十年国债", "defensive", "bond"),
}
# Reconciled exchange closures for the historical warm-up window.
CLOSED = {
    2021: "0920 0921 1001 1004 1005 1006 1007",
    2022: "0103 0131 0201 0202 0203 0204 0404 0405 0502 0503 0504 0603 0912 1003 1004 1005 1006 1007",
    2023: "0102 0123 0124 0125 0126 0127 0405 0501 0502 0503 0622 0623 0929 1002 1003 1004 1005 1006",
    2024: "0101 0209 0212 0213 0214 0215 0216 0404 0405 0501 0502 0503 0610 0916 0917 1001 1002 1003 1004 1007",
}
HOLIDAYS = official_days()


def is_session(d):
    if d.year in HOLIDAYS:
        return d.weekday() < 5 and d not in HOLIDAYS[d.year]
    if START <= str(d) and d.year in CLOSED:
        return d.weekday() < 5 and d.strftime("%m%d") not in CLOSED[d.year].split()
    raise ValueError("calendar_unavailable")


@lru_cache(maxsize=12)
def sessions(end):
    d, last = date.fromisoformat(START), date.fromisoformat(end)
    result = []
    while d <= last:
        if is_session(d):
            result.append(str(d))
        d += timedelta(days=1)
    return tuple(result)


def latest():
    now = datetime.now(CN)
    d = now.date() - timedelta(days=int(now.hour < 16))
    while not is_session(d):
        d -= timedelta(days=1)
    return str(d)


def number(value, multiplier=1):
    val = Decimal(str(value).replace(",", "")) * multiplier
    if not val.is_finite() or val <= 0 or int(val) != val or val >= 2**63:
        raise ValueError("non_positive_or_inexact")
    return int(val)


CORE_HOSTS = {"web.ifzq.gtimg.cn": "quote", "fundf10.eastmoney.com": "events",
              "fund.eastmoney.com": "nav"}
SOURCES = {**CORE_HOSTS, "push2his.eastmoney.com": "turnover",
           "query.sse.com.cn": "sse", "www.szse.cn": "szse"}


def _retry_after(response):
    value = getattr(response, "headers", {}).get("Retry-After")
    if not isinstance(value, str):
        return 0
    try:
        if value.isdigit():
            return int(value)
        return parsedate_to_datetime(value).timestamp() - time.time()
    except (ValueError, TypeError, OverflowError):
        return 0


class Public:
    def __init__(self, *, deadline=None, folder=None):
        self.http = requests.Session()
        self.http.headers.update({"User-Agent": "Mozilla/5.0"})
        self.last = 0
        self.last_amount = 0
        self.paused_hosts = {}
        self.requests = Counter()
        self.skipped = Counter()
        self.failures = Counter()
        self.bad_payloads = Counter()
        self.until = {}
        self.deadline = deadline
        self.state = folder/"market-radar-cooldown.json" if folder else None
        if self.state and self.state.exists():
            if self.state.is_symlink():
                raise ValueError("unsafe_cooldown")
            saved = json.loads(self.state.read_text("utf8"))
            for host, (status, expires) in saved.items():
                if host in SOURCES and expires > time.time():
                    self.paused_hosts[host] = status
                    self.until[host] = (status, expires)

    def pause(self, host, status, seconds):
        if host not in SOURCES:
            return
        self.paused_hosts[host] = status
        self.until[host] = (status, time.time()+seconds)
        if self.state:
            with tempfile.NamedTemporaryFile(dir=self.state.parent, delete=False) as stream:
                tmp = Path(stream.name)
                stream.write(json.dumps(self.until, sort_keys=True).encode())
            try:
                os.replace(tmp, self.state)
            finally:
                tmp.unlink(missing_ok=True)

    def stats(self):
        return dict(attempts=sum(self.requests.values()), by_source=dict(self.requests),
                    skipped=dict(self.skipped),
                    paused={SOURCES[k]: v for k, v in self.paused_hosts.items()})

    def require(self, host, *, skipped=True):
        if host in self.paused_hosts:
            if skipped:
                self.skipped[SOURCES[host]] += 1
            if host in CORE_HOSTS:
                status = self.paused_hosts[host]
                # The launcher defers the batch for an hour only for explicit refusals.
                kind = "http" if status in (401, 403, 429, 501, "challenge") else "unavailable"
                raise ValueError(f"{CORE_HOSTS[host]}_{kind}:{status}")
            raise requests.HTTPError(self.paused_hosts[host])

    def _request(self, url, params, referer, amount):
        # Socket timeouts alone do not bound DNS, multiple addresses or slow streams.
        # Wait synchronously for one request. A timed-out worker never sees the DB.
        session = self.http
        timeout = (1.5, 2.5) if amount else (4, 12)

        def read():
            source = SOURCES.get(urlsplit(url).hostname, "other")
            if source == "quote":
                source = "qfq" if (params or {}).get("param", "").endswith(",qfq") else "raw"
            self.requests[source] += 1
            resp = session.get(url, params=params, timeout=timeout,
                               allow_redirects=False, headers={"Referer": referer} if referer else {})
            if resp.is_redirect is True:
                raise requests.HTTPError("unexpected_redirect", response=resp)
            resp.raise_for_status()
            return resp.content

        if self.deadline is None and not amount:
            return read()
        remaining = self.deadline - time.monotonic() if self.deadline is not None else 4
        if remaining <= 0:
            raise requests.Timeout("batch_deadline")
        result = Future()

        def receive():
            try:
                result.set_result(read())
            except Exception as exc:
                result.set_exception(exc)

        threading.Thread(target=receive, daemon=True).start()
        try:
            return result.result(timeout=min(4, remaining) if amount else remaining)
        except TimeoutError as exc:
            self.http = requests.Session()
            self.http.headers.update({"User-Agent": "Mozilla/5.0"})
            raise requests.Timeout("request_deadline") from exc

    def get(self, url, params=None, referer=None):
        host = urlsplit(url).hostname
        self.require(host)
        amount = url.startswith("https://push2his.eastmoney.com/")
        for attempt in range(2):
            earliest = max(self.last + .20, self.last_amount + 1 if amount else 0)
            if self.deadline is not None and max(earliest, time.monotonic()) >= self.deadline:
                raise requests.Timeout("batch_deadline")
            time.sleep(max(0, earliest - time.monotonic()))
            self.last = time.monotonic()
            if amount:
                self.last_amount = self.last
            try:
                body = self._request(url, params, referer, amount)
            except requests.RequestException as exc:
                status = getattr(getattr(exc, "response", None), "status_code", None)
                retry = _retry_after(getattr(exc, "response", None))
                self.failures[host] += 1
                denied = status in (401, 403, 429, 501)
                permanent = status and 300 <= status < 500 and status != 408
                if denied or permanent or retry > 0 or self.failures[host] >= 2:
                    wait = 3600 if denied else 300
                    self.pause(host, status or "unreachable", max(wait, retry))
                    if host in CORE_HOSTS:
                        self.require(host, skipped=False)
                    raise
                if attempt or (self.deadline is not None and time.monotonic()+1 >= self.deadline):
                    raise
                time.sleep(1)
            else:
                # Some upstream gateways return a challenge page with HTTP 200.
                head = body[:4096].lower()
                if b"<html" in head and any(x in head for x in (
                        b"<title>access denied", b"<title>captcha", b"waf_challenge")):
                    self.pause(host, "challenge", 3600)
                    self.require(host, skipped=False)
                self.failures[host] = 0
                return body


def guarded(host):
    """A broken payload format affects the entire endpoint. A delayed close need not."""
    def decorate(read):
        @wraps(read)
        def guarded_read(client, *args, **kwargs):
            if not isinstance(client, Public):
                return read(client, *args, **kwargs)
            try:
                value = read(client, *args, **kwargs)
            except (ValueError, KeyError, TypeError, IndexError, StopIteration,
                    BadZipFile, InvalidOperation) as exc:
                if (host not in client.paused_hosts and str(exc) != "nav_pending"
                        and not str(exc).startswith("quote_gap:")):
                    client.bad_payloads[host] += 1
                    if client.bad_payloads[host] >= 2:
                        client.pause(host, "invalid_payload", 300)
                raise
            client.bad_payloads[host] = 0
            return value
        return guarded_read
    return decorate


def unit_result(values, scale=1):
    if not values:
        return "pending", None
    try:
        parsed = {number(v, scale) for v in values}
        if len(parsed) == 1:
            return "ok", parsed.pop()
    except (InvalidOperation, ValueError, OverflowError):
        pass
    return "invalid", None


@guarded("query.sse.com.cn")
def sh_units(client, day, codes):
    params = {"isPagination": "true", "pageHelp.pageSize": 10000,
              "pageHelp.pageNo": 1, "pageHelp.beginPage": 1, "pageHelp.cacheSize": 1,
              "sqlId": "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L", "STAT_DATE": day}
    body = client.get("https://query.sse.com.cn/commonQuery.do", params, "https://www.sse.com.cn/")
    rows = json.loads(body, parse_float=Decimal)["result"]
    if not isinstance(rows, list):
        raise ValueError("sse_schema")
    if rows and not any(r["STAT_DATE"] == day for r in rows):
        raise ValueError("unexpected_report_dates")
    values = defaultdict(list)
    for r in rows:
        code = str(r["SEC_CODE"]).strip()
        if r["STAT_DATE"] == day and code in codes:
            values[code].append(r["TOT_VOL"])
    return {(c, day): unit_result(values[c], 10000) for c in codes}


@guarded("www.szse.cn")
def sz_units(client, days):
    from openpyxl import load_workbook

    params = dict(SHOWTYPE="xlsx", CATALOGID="scsj_fund_jjgm", TABKEY="tab1",
                  txtStart=min(days), txtEnd=max(days), jjlb="ETF", random=str(time.time() % 1))
    body = client.get("https://www.szse.cn/api/report/ShowReport", params,
                      "https://www.szse.cn/market/fund/volume/etf/index.html")
    book = load_workbook(io.BytesIO(body), read_only=True, data_only=True)
    values = defaultdict(list)
    dates = set()
    try:
        # The exchange sometimes declares A1:A1 for the entire worksheet.
        book.active.reset_dimensions()
        rows = iter(book.active.values)
        header = next(rows)
        cols = [header.index(k) for k in ("日期", "基金代码", "基金规模(份)")]
        for row in rows:
            day, code, v = [row[i] for i in cols]
            key = str(day)[:10].replace("/", "-")
            dates.add(key)
            if str(code).strip() == "159928" and key in days:
                values[key].append(v)
    finally:
        book.close()
    if dates and not dates.intersection(days):
        raise ValueError("unexpected_report_dates")
    return {("159928", d): unit_result(values[d]) for d in days}


def unit_batches(client, keys):
    """Yield bounded exchange queries. Stop hammering an offline source."""
    sh = defaultdict(set)
    sz = []
    for code, day in keys:
        if code.startswith("5"):
            sh[day].add(code)
        else:
            sz.append(day)
    # Bound both row count and calendar span even for non-contiguous repair requests.
    months = defaultdict(list)
    for d in sz:
        months[d[:7]].append(d)
    for month in sorted(months, reverse=True):
        part = sorted(months[month])
        try:
            yield sz_units(client, part)
        except Exception:  # Only retry if the smaller page is actually different.
            if len(part) <= 10 or (isinstance(client, Public) and "www.szse.cn" in client.paused_hosts):
                yield {("159928", d): ("source_error", None) for d in part}
                continue
            for i in range(0, len(part), 10):
                chunk = part[i:i+10]
                try:
                    yield sz_units(client, chunk)
                except Exception:
                    yield {("159928", d): ("source_error", None) for d in chunk}
    failures = 0
    for day in sorted(sh, reverse=True):
        try:
            if failures >= 4:
                raise RuntimeError("cooldown")
            result = sh_units(client, day, sh[day])
            failures = 0
        except (requests.RequestException, ValueError, KeyError, TypeError, RuntimeError):
            failures += 1
            result = {(c, day): ("source_error", None) for c in sh[day]}
        yield result


@dataclass(frozen=True)
class Event:
    kind: str
    register_day: str
    effective_day: str
    value: str
    available_at: str | None = None


@dataclass
class Packet:
    prices: dict  # day -> (open, close, high, low, shares, turnover_milli)
    actions: list[Event]
    quotes: dict  # day -> (kind, adjusted OHLC in mills)
    confirmed: bool
    observed_at: str
    snapshot_day: str | None = None


def expected(code, end):
    return tuple(d for d in sessions(end)
                 if not (code == "562500" and d < "2021-12-29")
                 and not (code == "512890" and d == "2021-10-22"))


def event_rows(html, code):
    if code not in html or "分红" not in html or "拆分" not in html or "<table" not in html:
        raise ValueError("event_page")
    result = []
    for line in re.findall(r"<tr[^>]*>(.*?)</tr>", html, re.S):
        row = [re.sub("<[^>]+>", "", x).strip()
               for x in re.findall(r"<td[^>]*>(.*?)</td>", line, re.S)]
        if len(row) > 1 and re.fullmatch(r"\d{4}-\d\d-\d\d", row[1]):
            if any("份额" in x or "现金" in x for x in row):
                result.append(row)
    if not result and "暂无" not in html and "没有" not in html:
        raise ValueError("unconfirmed_empty")
    return result


def parse_events(rows):
    events = []
    for row in rows:
        reg = row[1]
        if reg < START:
            continue
        date.fromisoformat(reg)
        if len(row) == 5 and "现金" in row[3]:
            m = re.fullmatch(r"每(\d+)份派现金([\d.]+)元", row[3])
            if not m or row[2] < reg:
                raise ValueError("dividend_format")
            day = str(date.fromisoformat(row[2]))
            amount = Decimal(m[2]) / Decimal(m[1])
            kind = "cash"
        elif len(row) == 4 and "份额" in row[2] and row[3].startswith("1:"):
            d = date.fromisoformat(reg) + timedelta(days=1)
            while not is_session(d):
                d += timedelta(days=1)
            day, amount, kind = str(d), Decimal(row[3][2:]), "split"
        else:
            raise ValueError("action_format")
        if not amount.is_finite() or amount <= 0:
            raise ValueError("action_value")
        events.append(Event(kind, reg, day, format(amount.normalize(), "f")))
    if len({(e.kind, e.register_day) for e in events}) != len(events):
        raise ValueError("duplicate_action")
    return sorted(events, key=lambda e: e.effective_day)


def read_quotes(pages, start, end, want, mode):
    seen = set()
    for key, rows in pages:
        if key not in ("day", "qfqday") or (mode == "raw" and key != "day"):
            raise ValueError("quote_field")
        for row in rows:
            d = row[0]
            if not start <= d <= end:
                continue
            if d in seen or d not in want or len(row) < 5:
                raise ValueError("quote_calendar")
            seen.add(d)
            yield d, key, tuple(number(x, 1000) for x in row[1:5]), row
    if seen != want:
        raise ValueError("quote_gap:"+mode)


def turnover_map(amount_rows, start, end, want):
    extra = {}
    for line in amount_rows or ():
        d, *v = line.split(",")
        if start <= d <= end:
            if d in extra or len(v) != 6:
                raise ValueError("duplicate_daily")
            extra[d] = (*[number(x, 1000) for x in v[:4]], number(v[4], 100), number(v[5], 1000))
    if not set(extra) <= want or not want:
        raise ValueError("calendar_gap")
    return extra


def read_prices(raw, amount_rows, start, end, want):
    prices = {}
    extra = turnover_map(amount_rows, start, end, want)
    for d, _, vals, row in read_quotes(raw, start, end, want, "raw"):
        if d in extra and vals != extra[d][:4]:
            raise ValueError("raw_mismatch")
        if d in extra:
            prices[d] = extra[d]
        elif len(row) > 5:
            prices[d] = (*vals, number(row[5], 100), None)
        else:
            raise ValueError("missing_volume")
    return prices


def make_packet(code, start, end, amount_rows, raw, qfq, events, nav):
    want = {d for d in expected(code, end) if d >= start}
    prices = read_prices(raw, amount_rows, start, end, want)
    quotes = {}
    for d, key, vals, _ in read_quotes(qfq, start, end, want, "qfq"):
        quotes[d] = key, vals
    parsed = parse_events(events)
    # NAV annotations independently confirm empty pages and historical cash dates.
    notes = nav_notes(nav, end)
    if not notes or max(notes) < sorted(want)[-min(3, len(want))]:
        raise ValueError("unconfirmed_nav")
    validate_notes(parsed, notes, end)
    return Packet(prices, parsed, quotes, True, datetime.now(CN).isoformat())


def nav_notes(nav, end):
    notes = {}
    for r in nav:
        day = str(datetime.fromtimestamp(r["x"]/1000, CN).date())
        if START <= day <= end:
            note = r.get("unitMoney") or ""
            if day in notes and notes[day] != note:
                raise ValueError("ambiguous_nav")
            notes[day] = note
    return notes


def validate_notes(parsed, notes, end):
    known = {e.effective_day for e in parsed if e.kind == "cash" and e.effective_day <= end}
    if known != {d for d, note in notes.items() if "分红" in note}:
        raise ValueError("dividend_conflict")
    splits = {e.register_day for e in parsed if e.kind == "split"}
    if any(("拆分" in note or "折算" in note) and d not in splits for d, note in notes.items()):
        raise ValueError("split_conflict")


def snapshot(code, end, directory, start=START):
    directory = Path(directory)
    hashes = json.loads((directory/"hashes.json").read_text("utf8"))

    def read(key):
        name = f"{code}-{key}.json"
        blob = (directory/name).read_bytes()
        if hashlib.sha256(blob).hexdigest() != hashes[name]:
            raise ValueError("snapshot_digest")
        return json.loads(blob)

    events = read("events") if f"{code}-events.json" in hashes else []
    return make_packet(code, start, end, read("amt"),
                       [read(f"raw-{y}") for y in (2021, 2024)],
                       [read(f"qfq-{y}") for y in (2021, 2024)], events, read("nav"))


@guarded("web.ifzq.gtimg.cn")
def quote_block(client, sym, window, mode, *, retry_lag=True):
    # Explicit dates retain ETF mill precision. A cached page can lag the close.
    lo, hi = window[0], window[-1]
    earlier = str(date.fromisoformat(lo) - timedelta(days=28))
    for begin, limit in ((lo, 800), (earlier, min(800, len(window)+99))):
        arg = {"param": f"{sym},day,{begin},{hi},{limit},{mode}"}
        data = json.loads(client.get("https://web.ifzq.gtimg.cn/appstock/app/fqkline/get", arg))
        block = data["data"][sym]
        key = "qfqday" if mode and "qfqday" in block else "day"
        if begin == lo:
            first_key = key
        elif first_key == "qfqday" and key != first_key:
            raise ValueError("qfq_downgrade")
        rows = [r for r in block[key] if lo <= r[0] <= hi]
        if any(r[0] == hi for r in rows):
            qt = block.get("qt")
            return key, rows, qt.get(sym) if isinstance(qt, dict) else None
        if not retry_lag:
            break
    raise ValueError("quote_gap:"+("qfq" if mode else "raw"))


def quote_page(client, sym, window, mode):
    return quote_block(client, sym, window, mode)[:2]


@guarded("push2his.eastmoney.com")
def _turnover(client, code, start, end):
    sym = ("sz" if code.startswith("1") else "sh") + code
    params = dict(secid=str(int(sym.startswith("sh")))+"."+code, klt=101, fqt=0,
                  beg=start.replace("-", ""), end=end.replace("-", ""),
                  fields1="f1,f2,f3,f4,f5,f6", fields2="f51,f52,f53,f54,f55,f56,f57")
    body = client.get("https://push2his.eastmoney.com/api/qt/stock/kline/get",
                      params, "https://quote.eastmoney.com/")
    amt = json.loads(body)["data"]
    if not amt:
        return None
    if amt["code"] != code:
        raise ValueError("wrong_instrument")
    rows = amt["klines"]
    if not isinstance(rows, list) or not all(isinstance(r, str) for r in rows):
        raise TypeError("turnover_schema")
    return rows


def turnover(client, code, start, end):
    try:
        return _turnover(client, code, start, end)
    except (requests.RequestException, TimeoutError, ConnectionError,
            json.JSONDecodeError, UnicodeDecodeError, KeyError, TypeError):
        # An unusable optional response cannot supply turnover. Proven conflicts still raise.
        return None


@guarded("fundf10.eastmoney.com")
def fetch_events(client, code):
    version = datetime.now(CN).strftime("%Y%m%d%H%M")[:-1]
    html = client.get(f"https://fundf10.eastmoney.com/fhsp_{code}.html?v={version}",
                      referer="https://fund.eastmoney.com/").decode("utf8")
    return event_rows(html, code)


@guarded("fund.eastmoney.com")
def fetch_nav(client, code, end):
    version = datetime.now(CN).strftime("%Y%m%d%H%M")[:-1]
    js = client.get(f"https://fund.eastmoney.com/pingzhongdata/{code}.js?v={version}",
                    referer="https://fund.eastmoney.com/").decode("utf8")
    identity = re.search(r'var fS_code\s*=\s*"(\d+)"', js)
    if identity and identity[1] != code:
        raise ValueError("wrong_fund")
    match = re.search(r"var Data_netWorthTrend\s*=\s*(\[.*?\]);", js, re.S)
    if not match:
        raise ValueError("nav_format")
    nav = json.loads(match[1])
    if not any(str(datetime.fromtimestamp(x["x"]/1000, CN).date()) == end for x in nav):
        raise ValueError("nav_pending")
    return nav


def fetch_core(client, code, start, end):
    if isinstance(client, Public):
        for host in CORE_HOSTS:
            client.require(host)
    sym = ("sz" if code.startswith("1") else "sh") + code
    amount_rows = turnover(client, code, start, end)
    raw, qfq = [], []
    ds = [d for d in sessions(end) if d >= start]
    for offset in range(0, len(ds), 700):
        window = ds[offset:offset+700]
        for mode, dest in (("", raw), ("qfq", qfq)):
            dest.append(quote_page(client, sym, window, mode))
    nav = fetch_nav(client, code, end)
    events = fetch_events(client, code)
    packet = make_packet(code, start, end, amount_rows, raw, qfq, events, nav)
    if any(key == "day" for key, _ in qfq) and any(
            start <= e.effective_day <= end and packet.quotes.get(e.effective_day, (None,))[0] == "day"
            for e in packet.actions):
        raise ValueError("unadjusted_fallback")
    return packet

"""Local Q007 receipt journal. One public pull only on explicit request. No publication inference."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import sqlite3
import time
from urllib.parse import urlencode
import zipfile
import xml.etree.ElementTree as ET

from tools import q007_evidence_check as audit
from tools import q007_market_collect as market
from tools.q007_history_diagnostic import CODES

SOURCES = {"daily": ("sse_daily", "szse_daily"), "shares": ("sse_units", "szse_units"),
           "nav": ("fund_nav", "fund_nav")}
DATASETS = tuple(SOURCES)
GENESIS = "0" * 64
SCHEMA = """
CREATE TABLE identity(schema_version INTEGER NOT NULL, mode TEXT NOT NULL CHECK(mode IN ('fixture','public')));
CREATE TABLE packets(seq INTEGER PRIMARY KEY, header TEXT NOT NULL, body BLOB NOT NULL, digest TEXT UNIQUE NOT NULL);
CREATE TRIGGER no_changes BEFORE UPDATE ON packets BEGIN SELECT RAISE(ABORT, 'append only'); END;
CREATE TRIGGER no_deletes BEFORE DELETE ON packets BEGIN SELECT RAISE(ABORT, 'append only'); END;
"""


def require(ok, message):
    if not ok:
        raise ValueError(message)


def now():
    return datetime.now(market.CN_TZ).isoformat(timespec="microseconds")


def timestamp(value):
    parsed, reason = audit.parse_aware_timestamp(value)
    require(parsed is not None, f"需要含时区的完整时间 {reason}")
    return parsed


def serialize(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def digest(obj):
    return market.sha256_bytes(serialize(obj).encode("utf8"))


def validate(day, codes):
    require(market.is_valid_iso_date(day), "业务日必须是 YYYY-MM-DD")
    require(isinstance(codes, (tuple, list)) and codes and len(set(codes)) == len(codes)
            and set(codes) <= set(CODES), "代码为空、重复或超出研究范围")


def plan(day, codes):
    """An exchange-wide shares query is shared by all requested funds of that exchange."""
    validate(day, codes)
    jobs = []
    for kind, providers in SOURCES.items():
        by_source = {}
        for code in sorted(codes):
            provider = providers[int(code.startswith("1"))]
            key = (provider, "" if kind == "shares" else code)
            by_source.setdefault(key, []).append(code)
        for (provider, _), group in sorted(by_source.items()):
            jobs.append(dict(day=day, dataset=kind, provider=provider, codes=group))
    return jobs


def endpoint(job):
    day, code, provider = job["day"], job["codes"][0], job["provider"]
    sse, szse = "https://www.sse.com.cn/", "https://www.szse.cn/"
    if provider == "sse_daily":
        return market.SSE_DAYK_URL.format(code=code) + "?begin=-15&end=-1", sse
    if provider == "szse_daily":
        return market.SZSE_DAYK_URL + "?" + urlencode(dict(marketId=1, code=code, cycleType=32)), szse
    if provider == "sse_units":
        args = {"isPagination": "true", "pageHelp.pageSize": 2000, "pageHelp.pageNo": 1,
                "pageHelp.beginPage": 1, "pageHelp.endPage": 1, "pageHelp.cacheSize": 1,
                "sqlId": "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L", "STAT_DATE": day}
        return market.SSE_UNITS_URL + "?" + urlencode(args), sse
    if provider == "szse_units":
        args = dict(SHOWTYPE="xlsx", CATALOGID="scsj_fund_jjgm", TABKEY="tab1", txtStart=day, txtEnd=day, jjlb="ETF")
        return market.SZSE_UNITS_XLSX_URL + "?" + urlencode(args), szse + "market/fund/volume/etf/index.html"
    require(provider == "fund_nav", "未知来源")
    args = dict(fundCode=code, pageIndex=1, pageSize=20, startDate=day, endDate=day)
    return "https://api.fund.eastmoney.com/f10/lsjz?" + urlencode(args), "https://fundf10.eastmoney.com/"


def parse(job, body):
    provider = job["provider"]
    if provider == "szse_units":
        return market.parse_szse_units_xlsx_bytes(body)
    data = json.loads(body)
    if provider == "sse_units":
        rows = market.parse_sse_units_payload(data)
        page = data["pageHelp"]
        require(int(page["pageNo"]) == 1 and int(page["pageCount"]) <= 1
                and int(page["total"]) == len(rows), "份额报表不完整")
        return rows
    if provider == "sse_daily":
        require(data["code"] == job["codes"][0], "沪市日线代码不符")
        return market.parse_sse_yunhq_dayk_payload(data)
    if provider == "szse_daily":
        require(data["data"]["code"] == job["codes"][0], "深市日线代码不符")
        return market.parse_szse_ssjjhq_dayk_payload(data)
    require(provider == "fund_nav" and data["ErrCode"] == 0 and int(data["PageIndex"]) == 1, "净值查询错误")
    rows = data["Data"]["LSJZList"]
    require(len(rows) == int(data["TotalCount"]), "净值页不完整")
    refs = []
    for row in rows:
        require(market.is_valid_iso_date(row["FSRQ"]), "净值日期无效")
        require(not any(isinstance(row[k], bool) for k in ("DWJZ", "LJJZ")), "净值类型异常")
        refs.append(dict(code=job["codes"][0], day=row["FSRQ"], unit_nav=float(row["DWJZ"]),
                         cum_nav=float(row["LJJZ"])))
    return refs


def normalize(job, code, rows, received):
    accepted_days = (job["day"], job["day"].replace("-", ""))
    chosen = [r for r in rows if r["code"] == code and r["day"] in accepted_days]
    if not chosen:
        return {"status": "missing"}
    if len(chosen) != 1:
        return {"status": "duplicate"}
    row, = chosen
    kind = job["dataset"]
    if kind == "nav":
        fields = ("unit_nav", "cum_nav")
    else:
        kwargs = dict(mode="public", source=job["provider"], source_url=endpoint(job)[0], retrieved_at=received,
                      start_day=job["day"], end_day=job["day"], evidence_sha256=None, evidence_path=None)
        if kind == "daily":
            row, *_ = market.validate_and_normalize_daily_row(row, expected_code=code, **kwargs)
            fields = ("open", "high", "low", "close", "volume", "amount")
            require(row and not audit._extract_field_value("amount", row)[1], "成交额异常")
        else:
            row, *_ = market.validate_and_normalize_units_row(row, expected_codes={code}, **kwargs)
            fields = ("shares",)
    require(row and all(audit.is_positive_number(row[k]) for k in fields), "数值异常")
    values = {k: row[k] for k in fields}
    return {"status": "ok", "values": values, "value_sha256": digest(values)}


def derive(job, body, http_status, received):
    def failed(reason):
        return {code: {"status": reason} for code in job["codes"]}
    if http_status is None:
        return failed("network_error")
    if http_status != 200:
        return failed("http_error")
    try:
        rows = parse(job, body)
    except (KeyError, TypeError, ValueError, AttributeError, IndexError, OverflowError, ET.ParseError, zipfile.BadZipFile):
        return failed("invalid_response")
    results = {}
    for code in job["codes"]:
        try:
            results[code] = normalize(job, code, rows, received)
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            results[code] = {"status": "invalid_row"}
    return results


def connect(folder, mode, *, create=False):
    require(mode in ("public", "fixture"), "归档模式无效")
    path = folder.resolve() / "q007-receipts.sqlite"
    require(not path.is_symlink() and "personal" not in {p.lower() for p in path.parts}, "归档路径不可用")
    if create:
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.touch(exist_ok=False)
            with closing(sqlite3.connect(path)) as db, db:
                db.executescript(SCHEMA)
                db.execute("INSERT INTO identity VALUES(?,?)", (1, mode))
    url = path.as_uri() + ("?mode=rw" if create else "?mode=ro")
    db = sqlite3.connect(url, timeout=15, uri=True)
    try:
        require(db.execute("SELECT * FROM identity").fetchall() == [(1, mode)], "接收库版本或模式不符")
    except Exception:
        db.close()
        raise
    return db


def verify(db, mode, *, anchor=None):
    """Re-parse raw bodies, check sequence and optional external checkpoint. No external calls."""
    previous, last = GENESIS, None
    headers = []
    anchored = anchor is None
    for n, (seq, raw, body, checksum) in enumerate(db.execute("SELECT * FROM packets ORDER BY seq"), 1):
        h = json.loads(raw)
        require(seq == n == h["seq"] and h["mode"] == mode and h["previous"] == previous
                and digest(h) == checksum and h["raw_sha256"] == market.sha256_bytes(body), "观测链或原件损坏")
        job = h["job"]
        require(job in plan(job["day"], job["codes"]) and h["url"] == endpoint(job)[0], "业务键或来源不符")
        require((h["received_at"] is None) == (h["http_status"] is None), "未收到响应时不能记录接收时间")
        if h["http_status"] is None:
            require(body == b"", "请求失败不应包含响应正文")
        started, known = timestamp(h["started_at"]), timestamp(h["known_at"])
        finished = timestamp(h["received_at"] or h["attempt_ended_at"])
        require(started <= finished <= known and (last is None or last <= started)
                and job["day"] <= started.astimezone(market.CN_TZ).date().isoformat(), "观测时间矛盾")
        require(h["results"] == derive(job, body, h["http_status"], h["received_at"]), "原件重放不一致")
        previous, last = checksum, known
        anchored |= checksum == anchor
        headers.append(dict(h, receipt_sha256=checksum))
    require(anchored, "指定检查点不在本库，可能发生截断")
    return headers


def _capture(folder, day, codes, fetch, clock, mode, anchor=None):
    jobs = plan(day, codes)
    require(day <= timestamp(clock()).astimezone(market.CN_TZ).date().isoformat(), "不能采集未来业务日")
    counts = Counter()
    with closing(connect(folder, mode, create=True)) as db:
        existing = verify(db, mode, anchor=anchor)
        head = existing[-1]["receipt_sha256"] if existing else GENESIS
        previous_time = timestamp(existing[-1]["known_at"]) if existing else None
        for seq, job in enumerate(jobs, len(existing) + 1):
            started = clock()
            status, body = fetch(job)
            finished = clock()
            received = None if status is None else finished
            results = derive(job, body, status, received)
            with db:
                db.execute("BEGIN IMMEDIATE")
                latest = db.execute("SELECT digest FROM packets ORDER BY seq DESC LIMIT 1").fetchone()
                require((latest[0] if latest else GENESIS) == head, "并发写入，本轮停止")
                known = clock()
                require(timestamp(started) <= timestamp(finished) <= timestamp(known)
                        and (previous_time is None or timestamp(started) >= previous_time)
                        and day <= timestamp(started).astimezone(market.CN_TZ).date().isoformat(), "本机时钟回退")
                header = dict(seq=seq, previous=head, mode=mode, job=job, url=endpoint(job)[0], started_at=started,
                              received_at=received, known_at=known, http_status=status,
                              raw_sha256=market.sha256_bytes(body), results=results)
                if status is None:
                    header["attempt_ended_at"] = finished
                head = digest(header)
                db.execute("INSERT INTO packets VALUES(?,?,?,?)", (seq, serialize(header), body, head))
                previous_time = timestamp(known)
            counts.update(r["status"] for r in results.values())
        verify(db, mode, anchor=head)
    return {"mode": mode, "head": head, "day": day, "packets_added": len(jobs),
            "status_counts": dict(counts), "ready_for_full_q007_backtest": False}


def capture(folder, day, codes, *, direct=False, anchor=None):
    import requests
    with requests.Session() as session:
        session.trust_env = not direct
        session.headers["User-Agent"] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"

        def fetch(job):
            time.sleep(0.5)
            url, ref = endpoint(job)
            try:
                response = session.get(url, headers={"Referer": ref}, allow_redirects=False, timeout=(6, 18))
                return response.status_code, response.content
            except requests.RequestException:
                return None, b""

        return _capture(folder, day, codes, fetch, now, "public", anchor)


def as_of(folder, day, codes, cutoff, *, mode="public", anchor=None):
    """No data borrowing across days. A later failure on the same day is explicitly unavailable."""
    validate(day, codes)
    limit = timestamp(cutoff)
    rows = {(code, kind): [] for code in codes for kind in DATASETS}
    last_visible = None
    with closing(connect(folder, mode)) as db:
        for h in verify(db, mode, anchor=anchor):
            if timestamp(h["known_at"]) > limit:
                continue
            last_visible = h["receipt_sha256"]
            job = h["job"]
            if job["day"] != day:
                continue
            for code in job["codes"]:
                key = code, job["dataset"]
                if key not in rows:
                    continue
                event = dict(h["results"][code], received_at=h["received_at"], known_at=h["known_at"],
                             source=job["provider"], raw_sha256=h["raw_sha256"], receipt_sha256=h["receipt_sha256"])
                if h["received_at"] is None:
                    event["attempt_ended_at"] = h["attempt_ended_at"]
                rows[key].append(event)
    data = []
    for (code, dataset), events in sorted(rows.items()):
        current = dict(code=code, day=day, dataset=dataset, status="not_observed", observations=len(events),
                       available_at=None, revisions=0, failures=0)
        last_value = None
        for event in events:
            if event["status"] != "ok":
                current["failures"] += 1
            else:
                if last_value and last_value != event["value_sha256"]:
                    current["revisions"] += 1
                last_value = event["value_sha256"]
        if events:
            latest = events[-1]
            same = [e for e in events if timestamp(e["known_at"]) == timestamp(latest["known_at"])]
            if len({(e["status"], e.get("value_sha256")) for e in same}) > 1:
                current["status"] = "conflict"
            else:
                current.update(latest)
        data.append(current)
    return dict(mode=mode, day=day, as_of=cutoff, visible_head=last_visible, data=data,
                status_counts=dict(Counter(row["status"] for row in data)),
                first_publication_verified=False, ready_for_full_q007_backtest=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--day", required=True)
    parser.add_argument("--codes", required=True, help="Comma-separated codes from the 14-fund research scope.")
    parser.add_argument("--require-head", help="An earlier, separately saved receipt hash to verify before use.")
    parser.add_argument("--direct", action="store_true", help="For explicitly requested public requests only.")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--fetch-public", action="store_true")
    action.add_argument("--as-of", help="Read only. Use an explicit timezone offset.")
    args = parser.parse_args()
    codes = [v.strip() for v in args.codes.split(",")]
    if args.fetch_public:
        result = capture(args.archive, args.day, codes, direct=args.direct, anchor=args.require_head)
    else:
        result = as_of(args.archive, args.day, codes, args.as_of, anchor=args.require_head)
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
    return 0 if set(result["status_counts"]) == {"ok"} else 2


if __name__ == "__main__":
    raise SystemExit(main())

"""Local Q007 receipt journal. One public pull only on explicit request. No publication inference."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
import csv
from datetime import datetime
import json
import os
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
    path = Path(folder).resolve() / "q007-receipts.sqlite"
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


def validate_slot_label(slot_label):
    if slot_label is None:
        return None
    require(isinstance(slot_label, str), "时点标签必须是字符串")
    cleaned = slot_label.strip()
    require(bool(cleaned) and len(cleaned) <= 64 and not any(ord(ch) < 32 for ch in cleaned), "时点标签无效")
    return cleaned


def verify(db, mode, *, anchor=None):
    """Re-parse raw bodies, check sequence and optional external checkpoint. No external calls."""
    previous, last = GENESIS, None
    headers = []
    anchored = anchor is None
    for n, (seq, raw, body, checksum) in enumerate(db.execute("SELECT * FROM packets ORDER BY seq"), 1):
        h = json.loads(raw)
        require(seq == n == h["seq"] and h["mode"] == mode and h["previous"] == previous
                and digest(h) == checksum and h["raw_sha256"] == market.sha256_bytes(body), "观测链或原件损坏")
        if "slot_label" in h:
            validate_slot_label(h["slot_label"])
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


def _capture(folder, day, codes, fetch, clock, mode, anchor=None, *, slot_label=None):
    jobs = plan(day, codes)
    cleaned_slot = validate_slot_label(slot_label)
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
                if cleaned_slot is not None:
                    header["slot_label"] = cleaned_slot
                head = digest(header)
                db.execute("INSERT INTO packets VALUES(?,?,?,?)", (seq, serialize(header), body, head))
                previous_time = timestamp(known)
            counts.update(r["status"] for r in results.values())
        verify(db, mode, anchor=head)
    result = {"mode": mode, "head": head, "day": day, "packets_added": len(jobs),
              "status_counts": dict(counts), "ready_for_full_q007_backtest": False}
    if cleaned_slot is not None:
        result["slot_label"] = cleaned_slot
    return result


def capture(folder, day, codes, *, direct=False, anchor=None, slot_label=None):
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

        return _capture(folder, day, codes, fetch, now, "public", anchor, slot_label=slot_label)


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


def _parse_cutoffs(cutoffs):
    require(isinstance(cutoffs, (list, tuple)) and len(cutoffs) >= 1, "至少需要一个截止时点")
    parsed = []
    seen_dt = set()
    for idx, raw in enumerate(cutoffs, 1):
        require(isinstance(raw, str) and raw.strip(), "截止时点无效")
        item = raw.strip()
        if "=" in item:
            label, ts_str = item.split("=", 1)
            label = validate_slot_label(label)
            ts_str = ts_str.strip()
        else:
            label, ts_str = f"cutoff_{idx}", item
        dt = timestamp(ts_str)
        require(dt not in seen_dt, "截止时点不能重复")
        seen_dt.add(dt)
        parsed.append({"label": label, "as_of": ts_str, "dt": dt})
    parsed.sort(key=lambda x: x["dt"])
    return parsed


def _normalize_archive_db_path(folder):
    folder_path = Path(folder).resolve()
    db_path = (folder_path / "q007-receipts.sqlite").resolve()
    return folder_path, db_path, os.path.normcase(str(db_path))


def _load_archive_headers(folder, mode, anchor, archive_role):
    folder_path, db_path, _ = _normalize_archive_db_path(folder)
    with closing(connect(folder_path, mode, create=False)) as db:
        headers = verify(db, mode, anchor=anchor)
    file_sha256 = market.sha256_bytes(db_path.read_bytes())
    head_sha256 = headers[-1]["receipt_sha256"] if headers else None
    meta = {
        "role": archive_role,
        "archive": str(folder_path),
        "mode": mode,
        "file_sha256": file_sha256,
        "head_sha256": head_sha256,
        "packet_count": len(headers),
        "anchor_checked": anchor,
    }
    return meta, headers


def _evaluate_series_events(day, code, dataset, events, cutoffs_parsed):
    """Evaluate a chronological list of events strictly up to their own max timestamp."""
    first_ok = None
    prev_ok = None
    last_failure = None
    revisions = []
    recoveries = []
    failures_count = 0
    series_revisions_count = 0
    same_ts_groups = {}
    for ev in events:
        same_ts_groups.setdefault(timestamp(ev["known_at"]), []).append(ev)
    conflict_ts = {
        ts for ts, grp in same_ts_groups.items()
        if len({(e["status"], e.get("value_sha256")) for e in grp}) > 1
    }

    for ev in events:
        ev_ts = timestamp(ev["known_at"])
        if ev_ts in conflict_ts:
            last_failure = dict(ev, status="conflict")
            failures_count += 1
            continue
        if ev["status"] != "ok":
            failures_count += 1
            last_failure = ev
            continue
        if first_ok is None:
            first_ok = ev
        if last_failure is not None:
            value_changed = bool(prev_ok is not None and prev_ok["value_sha256"] != ev["value_sha256"])
            recoveries.append({
                "day": day,
                "code": code,
                "dataset": dataset,
                "failed_status": last_failure["status"],
                "failed_at": last_failure["known_at"],
                "failed_received_at": last_failure.get("received_at"),
                "failed_receipt_sha256": last_failure["receipt_sha256"],
                "recovered_at": ev["known_at"],
                "recovered_received_at": ev["received_at"],
                "recovered_raw_sha256": ev["raw_sha256"],
                "recovered_receipt_sha256": ev["receipt_sha256"],
                "recovered_slot_label": ev.get("slot_label"),
                "value_changed_after_recovery": value_changed,
                "available_at": None,
            })
            last_failure = None
        if prev_ok is not None and prev_ok["value_sha256"] != ev["value_sha256"]:
            series_revisions_count += 1
            prev_ts = timestamp(prev_ok["known_at"])
            crossed = [
                c["as_of"] for c in cutoffs_parsed
                if prev_ts <= c["dt"] < ev_ts
            ]
            all_fields = sorted(set(prev_ok["values"]) | set(ev["values"]))
            for field in all_fields:
                old_val = prev_ok["values"].get(field)
                new_val = ev["values"].get(field)
                if old_val == new_val:
                    continue
                diff = None
                rel_diff = None
                if isinstance(old_val, (int, float)) and isinstance(new_val, (int, float)):
                    diff = round(new_val - old_val, 12)
                    if old_val != 0:
                        rel_diff = round((new_val - old_val) / old_val, 12)
                revisions.append({
                    "day": day,
                    "code": code,
                    "dataset": dataset,
                    "field": field,
                    "old_value": old_val,
                    "new_value": new_val,
                    "diff": diff,
                    "rel_diff": rel_diff,
                    "previous_known_at": prev_ok["known_at"],
                    "previous_received_at": prev_ok["received_at"],
                    "previous_raw_sha256": prev_ok["raw_sha256"],
                    "previous_receipt_sha256": prev_ok["receipt_sha256"],
                    "previous_slot_label": prev_ok.get("slot_label"),
                    "discovered_at": ev["known_at"],
                    "received_at": ev["received_at"],
                    "raw_sha256": ev["raw_sha256"],
                    "receipt_sha256": ev["receipt_sha256"],
                    "slot_label": ev.get("slot_label"),
                    "crossed_cutoff": bool(crossed),
                    "crossed_cutoffs": crossed,
                    "available_at": None,
                })
        prev_ok = ev

    latest_state = {
        "code": code,
        "day": day,
        "dataset": dataset,
        "status": "not_observed",
        "observations": len(events),
        "available_at": None,
        "revisions": series_revisions_count,
        "failures": failures_count,
    }
    if events:
        latest = events[-1]
        latest_ts = timestamp(latest["known_at"])
        if latest_ts in conflict_ts:
            latest_state["status"] = "conflict"
            latest_state["known_at"] = latest["known_at"]
            latest_state["received_at"] = latest.get("received_at")
            latest_state["raw_sha256"] = latest["raw_sha256"]
            latest_state["receipt_sha256"] = latest["receipt_sha256"]
            latest_state["slot_label"] = latest.get("slot_label")
        else:
            latest_state.update(latest)

    first_cutoff_dt = cutoffs_parsed[0]["dt"]
    late_arrival = bool(first_ok is not None and timestamp(first_ok["known_at"]) > first_cutoff_dt)
    return {
        "latest": latest_state,
        "first_ok": first_ok,
        "late_arrival": late_arrival,
        "value_revised": series_revisions_count > 0,
        "failed_then_recovered": len(recoveries) > 0,
        "revisions": revisions,
        "recoveries": recoveries,
    }


def _write_tracking_artifacts(out_dir, summary, matrix_rows):
    out_path = Path(out_dir).resolve()
    require(not out_path.is_symlink() and "personal" not in {p.lower() for p in out_path.parts}, "输出目录不可用")
    out_path.mkdir(parents=True, exist_ok=True)

    summary_path = out_path / "tracking-summary.json"
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, allow_nan=False, indent=2) + "\n", encoding="utf8")

    matrix_path = out_path / "slot-matrix.csv"
    matrix_fields = [
        "day", "code", "dataset", "cutoff_label", "as_of", "status",
        "observations", "failures", "revisions", "received_at", "known_at",
        "first_known_at", "available_at", "late_arrival", "value_revised",
        "failed_then_recovered", "slot_label", "value_sha256", "raw_sha256", "receipt_sha256",
    ]
    with matrix_path.open("w", encoding="utf8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=matrix_fields)
        writer.writeheader()
        for row in matrix_rows:
            writer.writerow({k: row.get(k) for k in matrix_fields})

    revisions_path = out_path / "revisions.csv"
    revision_fields = [
        "day", "code", "dataset", "field", "old_value", "new_value", "diff", "rel_diff",
        "previous_known_at", "previous_received_at", "previous_raw_sha256", "previous_receipt_sha256",
        "previous_slot_label", "discovered_at", "received_at", "raw_sha256", "receipt_sha256",
        "slot_label", "crossed_cutoff", "crossed_cutoffs", "available_at",
    ]
    with revisions_path.open("w", encoding="utf8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=revision_fields)
        writer.writeheader()
        for rev in summary["revisions"]:
            row = dict(rev)
            row["crossed_cutoffs"] = ";".join(rev["crossed_cutoffs"])
            writer.writerow({k: row.get(k) for k in revision_fields})

    report_lines = [
        f"# Q007 多时点观测与数据修订追踪报告（{summary['day']}）",
        "",
        f"- 业务日：`{summary['day']}`，范围：`{len(summary['codes'])}` 只基金 × `{len(DATASETS)}` 组数据集 = `{summary['totals']['total_series']}` 组",
        f"- 准入门禁：`first_publication_verified={str(summary['first_publication_verified']).lower()}`，`ready_for_full_q007_backtest={str(summary['ready_for_full_q007_backtest']).lower()}`（所有 `available_at` 保持为空，不将本地接收时刻写入历史发布时间）",
        "",
        "## 一、只读归档校验",
        "",
        "| 角色 | 模式 | 包数 | 文件 SHA-256 | 链尾检查点 SHA-256 |",
        "|---|---|---:|---|---|",
    ]
    for arc in summary["archives"]:
        report_lines.append(
            f"| {arc['role']} | {arc['mode']} | {arc['packet_count']} | `{arc['file_sha256']}` | `{arc['head_sha256'] or ''}` |"
        )
    report_lines.extend([
        "",
        "## 二、多截止时点覆盖矩阵",
        "",
        "| 时点标签 | 截止时刻 (`as_of`) | 覆盖组数 | 覆盖率 | 状态分布 | 累计修订字段数 | 累计失败次数 | 失败后恢复数 |",
        "|---|---|---:|---:|---|---:|---:|---:|",
    ])
    for cs in summary["cutoff_summaries"]:
        status_str = ", ".join(f"{k}:{v}" for k, v in sorted(cs["status_counts"].items()))
        report_lines.append(
            f"| {cs['cutoff_label']} | `{cs['as_of']}` | {cs['ok_count']}/{cs['total_series']} | "
            f"{cs['coverage_ratio']:.4%} | {status_str} | {cs['revisions_seen']} | {cs['failures_seen']} | {cs['recoveries_seen']} |"
        )
    report_lines.extend([
        "",
        "## 三、修订、延迟到达与失败恢复汇总",
        "",
        f"- 终态覆盖：`{summary['totals']['final_ok_count']}/{summary['totals']['total_series']}`",
        f"- 延迟到达（`late_arrival`）：`{summary['totals']['late_arrival_count']}` 组",
        f"- 发生修订序列（`value_revised`）：`{summary['totals']['value_revised_series_count']}` 组（字段级修订 `{summary['totals']['field_revision_count']}` 项，其中跨截止时刻 `{summary['totals']['cross_cutoff_revision_count']}` 项）",
        f"- 失败后恢复（`failed_then_recovered`）：`{summary['totals']['failed_then_recovered_count']}` 组",
        "",
    ])
    if summary["revisions"]:
        report_lines.extend([
            "### 字段级修订明细",
            "",
            "| 代码 | 数据集 | 字段 | 前值 | 后值 | 差值 | 首次发现时刻 | 跨截止时刻 | 新原件 SHA-256 |",
            "|---|---|---|---:|---:|---:|---|---|---|",
        ])
        for rev in summary["revisions"]:
            report_lines.append(
                f"| {rev['code']} | {rev['dataset']} | {rev['field']} | {rev['old_value']} | {rev['new_value']} | "
                f"{rev['diff']} | `{rev['discovered_at']}` | `{str(rev['crossed_cutoff']).lower()}` | `{rev['raw_sha256']}` |"
            )
        report_lines.append("")
    if summary["recoveries"]:
        report_lines.extend([
            "### 失败后恢复明细",
            "",
            "| 代码 | 数据集 | 失败状态 | 失败时刻 | 恢复时刻 | 恢复后数值变化 | 恢复原件 SHA-256 |",
            "|---|---|---|---|---|---|---|",
        ])
        for rec in summary["recoveries"]:
            report_lines.append(
                f"| {rec['code']} | {rec['dataset']} | {rec['failed_status']} | `{rec['failed_at']}` | "
                f"`{rec['recovered_at']}` | `{str(rec['value_changed_after_recovery']).lower()}` | `{rec['recovered_raw_sha256']}` |"
            )
        report_lines.append("")
    report_path = out_path / "tracking-report.md"
    report_path.write_text("\n".join(report_lines), encoding="utf8")
    return {
        "tracking_summary_json": str(summary_path),
        "slot_matrix_csv": str(matrix_path),
        "revisions_csv": str(revisions_path),
        "tracking_report_md": str(report_path),
    }


def track_revisions(folder, day, codes, cutoffs, *, mode="public", anchor=None,
                    compare_folder=None, compare_mode=None, compare_anchor=None, out_dir=None):
    """Read-only multi-as-of replay and field-level revision / late-arrival / recovery tracker."""
    validate(day, codes)
    require(mode in ("public", "fixture"), "归档模式无效")
    if compare_mode is not None:
        require(compare_mode in ("public", "fixture"), "对比归档模式无效")
        require(compare_mode == mode, "禁止混合不同模式的归档（public 与 fixture 必须严格隔离）")
    cutoffs_parsed = _parse_cutoffs(cutoffs)
    archives_meta = []
    tagged_headers = []

    primary_folder, primary_db_path, primary_norm_key = _normalize_archive_db_path(folder)
    if compare_folder is not None:
        _, compare_db_path, compare_norm_key = _normalize_archive_db_path(compare_folder)
        same_archive = compare_norm_key == primary_norm_key
        if not same_archive and primary_db_path.exists() and compare_db_path.exists():
            same_archive = os.path.samefile(primary_db_path, compare_db_path)
        require(not same_archive, "禁止重复传入同一归档档案")

    primary_meta, primary_headers = _load_archive_headers(primary_folder, mode, anchor, "primary")
    archives_meta.append(primary_meta)
    for h in primary_headers:
        tagged_headers.append((timestamp(h["known_at"]), 0, h["seq"], h))

    if compare_folder is not None:
        compare_meta, compare_headers = _load_archive_headers(compare_folder, mode, compare_anchor, "compare")
        archives_meta.append(compare_meta)
        for h in compare_headers:
            tagged_headers.append((timestamp(h["known_at"]), 1, h["seq"], h))

    require({arc["mode"] for arc in archives_meta} == {mode}, "归档模式不一致，禁止混合 public 与 fixture")
    require(all(h["mode"] == mode for _, _, _, h in tagged_headers), "观测记录模式不一致，禁止混合 public 与 fixture")

    tagged_headers.sort(key=lambda item: (item[0], item[1], item[2]))
    max_cutoff_dt = cutoffs_parsed[-1]["dt"]

    sorted_codes = sorted(codes)
    all_keys = [(code, kind) for code in sorted_codes for kind in DATASETS]
    events_by_key = {key: [] for key in all_keys}
    for known_dt, _, _, h in tagged_headers:
        if known_dt > max_cutoff_dt:
            continue
        job = h["job"]
        if job["day"] != day:
            continue
        for code in job["codes"]:
            key = (code, job["dataset"])
            if key not in events_by_key:
                continue
            ev = dict(
                h["results"][code],
                received_at=h["received_at"],
                known_at=h["known_at"],
                source=job["provider"],
                raw_sha256=h["raw_sha256"],
                receipt_sha256=h["receipt_sha256"],
            )
            if h["received_at"] is None:
                ev["attempt_ended_at"] = h["attempt_ended_at"]
            if "slot_label" in h:
                ev["slot_label"] = h["slot_label"]
            events_by_key[key].append(ev)

    cutoff_summaries = []
    matrix_rows = []
    total_series = len(all_keys)
    first_covered_cutoff_by_key = {key: None for key in all_keys}
    for cutoff in cutoffs_parsed:
        c_dt = cutoff["dt"]
        visible_primary = None
        visible_compare = None
        for known_dt, arc_idx, _, h in tagged_headers:
            if known_dt <= c_dt:
                if arc_idx == 0:
                    visible_primary = h["receipt_sha256"]
                else:
                    visible_compare = h["receipt_sha256"]

        status_counter = Counter()
        dataset_counters = {ds: Counter() for ds in DATASETS}
        revisions_seen = 0
        revised_series_seen = 0
        failures_seen = 0
        recoveries_seen = 0
        for code, dataset in all_keys:
            sub_events = [e for e in events_by_key[(code, dataset)] if timestamp(e["known_at"]) <= c_dt]
            ev_res = _evaluate_series_events(day, code, dataset, sub_events, cutoffs_parsed)
            latest = ev_res["latest"]
            if latest["status"] == "ok" and first_covered_cutoff_by_key[(code, dataset)] is None:
                first_covered_cutoff_by_key[(code, dataset)] = cutoff["as_of"]
            status_counter[latest["status"]] += 1
            dataset_counters[dataset][latest["status"]] += 1
            revisions_seen += len(ev_res["revisions"])
            if ev_res["value_revised"]:
                revised_series_seen += 1
            failures_seen += latest["failures"]
            recoveries_seen += len(ev_res["recoveries"])
            matrix_rows.append({
                "day": day,
                "code": code,
                "dataset": dataset,
                "cutoff_label": cutoff["label"],
                "as_of": cutoff["as_of"],
                "status": latest["status"],
                "observations": latest["observations"],
                "failures": latest["failures"],
                "revisions": latest["revisions"],
                "received_at": latest.get("received_at"),
                "known_at": latest.get("known_at"),
                "first_known_at": ev_res["first_ok"]["known_at"] if ev_res["first_ok"] else None,
                "available_at": None,
                "late_arrival": ev_res["late_arrival"],
                "value_revised": ev_res["value_revised"],
                "failed_then_recovered": ev_res["failed_then_recovered"],
                "slot_label": latest.get("slot_label"),
                "value_sha256": latest.get("value_sha256"),
                "raw_sha256": latest.get("raw_sha256"),
                "receipt_sha256": latest.get("receipt_sha256"),
            })
        ok_count = status_counter.get("ok", 0)
        cs = {
            "cutoff_label": cutoff["label"],
            "as_of": cutoff["as_of"],
            "visible_head": visible_primary,
            "total_series": total_series,
            "ok_count": ok_count,
            "coverage_ratio": round(ok_count / total_series, 6) if total_series else 0.0,
            "status_counts": dict(status_counter),
            "by_dataset": {
                ds: {"ok": dataset_counters[ds].get("ok", 0), "total": len(sorted_codes),
                     "status_counts": dict(dataset_counters[ds])}
                for ds in DATASETS
            },
            "revisions_seen": revisions_seen,
            "revised_series_seen": revised_series_seen,
            "failures_seen": failures_seen,
            "recoveries_seen": recoveries_seen,
            "available_at": None,
            "ready_for_full_q007_backtest": False,
        }
        if compare_folder is not None:
            cs["compare_visible_head"] = visible_compare
        cutoff_summaries.append(cs)

    series_summaries = []
    all_revisions = []
    all_recoveries = []
    for code, dataset in all_keys:
        ev_res = _evaluate_series_events(day, code, dataset, events_by_key[(code, dataset)], cutoffs_parsed)
        latest = ev_res["latest"]
        first_ok = ev_res["first_ok"]
        first_covered_cutoff = first_covered_cutoff_by_key[(code, dataset)]
        series_summaries.append({
            "code": code,
            "day": day,
            "dataset": dataset,
            "observations": latest["observations"],
            "failures": latest["failures"],
            "revisions": latest["revisions"],
            "first_known_at": first_ok["known_at"] if first_ok else None,
            "first_received_at": first_ok["received_at"] if first_ok else None,
            "first_ok_received_at": first_ok["received_at"] if first_ok else None,
            "first_value_sha256": first_ok["value_sha256"] if first_ok else None,
            "first_values": first_ok["values"] if first_ok else None,
            "first_covered_cutoff": first_covered_cutoff,
            "latest_status": latest["status"],
            "latest_known_at": latest.get("known_at"),
            "latest_received_at": latest.get("received_at"),
            "latest_value_sha256": latest.get("value_sha256"),
            "latest_values": latest.get("values"),
            "late_arrival": ev_res["late_arrival"],
            "value_revised": ev_res["value_revised"],
            "failed_then_recovered": ev_res["failed_then_recovered"],
            "available_at": None,
        })
        all_revisions.extend(ev_res["revisions"])
        all_recoveries.extend(ev_res["recoveries"])

    final_cutoff = cutoff_summaries[-1]
    summary = {
        "mode": mode,
        "day": day,
        "codes": sorted_codes,
        "cutoffs": [{"label": c["label"], "as_of": c["as_of"]} for c in cutoffs_parsed],
        "archives": archives_meta,
        "cutoff_summaries": cutoff_summaries,
        "series_summaries": series_summaries,
        "revisions": all_revisions,
        "recoveries": all_recoveries,
        "status_counts": final_cutoff["status_counts"],
        "totals": {
            "total_series": total_series,
            "final_ok_count": final_cutoff["ok_count"],
            "late_arrival_count": sum(1 for s in series_summaries if s["late_arrival"]),
            "value_revised_series_count": sum(1 for s in series_summaries if s["value_revised"]),
            "field_revision_count": len(all_revisions),
            "cross_cutoff_revision_count": sum(1 for r in all_revisions if r["crossed_cutoff"]),
            "failed_then_recovered_count": sum(1 for s in series_summaries if s["failed_then_recovered"]),
        },
        "first_publication_verified": False,
        "ready_for_full_q007_backtest": False,
    }
    if out_dir is not None:
        summary["artifacts"] = _write_tracking_artifacts(out_dir, summary, matrix_rows)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--day", required=True)
    parser.add_argument("--codes", required=True, help="Comma-separated codes from the 14-fund research scope.")
    parser.add_argument("--require-head", help="An earlier, separately saved receipt hash to verify before use.")
    parser.add_argument("--direct", action="store_true", help="For explicitly requested public requests only.")
    parser.add_argument("--slot-label", help="Optional observation slot label for --fetch-public.")
    parser.add_argument("--mode", choices=("public", "fixture"), default="public", help="Archive mode for read-only replay/tracking.")
    parser.add_argument("--compare-archive", type=Path, help="Optional second read-only archive for cross-archive revision tracking.")
    parser.add_argument("--compare-require-head", help="Optional earlier receipt hash to verify on --compare-archive.")
    parser.add_argument("--out-dir", type=Path, help="Optional output directory to export tracking artifacts for --multi-as-of.")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--fetch-public", action="store_true")
    action.add_argument("--as-of", help="Read only. Use an explicit timezone offset.")
    action.add_argument("--multi-as-of", help="Read only. Comma-separated cutoffs (timestamp or label=timestamp) for multi-slot tracking.")
    args = parser.parse_args()
    codes = [v.strip() for v in args.codes.split(",") if v.strip()]
    if args.fetch_public:
        result = capture(args.archive, args.day, codes, direct=args.direct,
                         anchor=args.require_head, slot_label=args.slot_label)
    elif args.as_of:
        result = as_of(args.archive, args.day, codes, args.as_of, mode=args.mode, anchor=args.require_head)
    else:
        cutoffs = [v.strip() for v in args.multi_as_of.split(",") if v.strip()]
        result = track_revisions(
            args.archive, args.day, codes, cutoffs,
            mode=args.mode, anchor=args.require_head,
            compare_folder=args.compare_archive,
            compare_mode=args.mode,
            compare_anchor=args.compare_require_head,
            out_dir=args.out_dir,
        )
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
    return 0 if set(result["status_counts"]) == {"ok"} else 2


if __name__ == "__main__":
    raise SystemExit(main())

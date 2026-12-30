"""Q007 public disclosure census, reverse jump audit, and time-evidence export.

Strictly offline by default (`--archive` + `--history-dir` replay); explicit
`--fetch-public` or `--fetch-supplement` performs rate-limited, read-only
public retrieval. Never infers unstated ex-dates, never backfills `available_at`
from announcement dates or PDF `/CreationDate`, and never grants PIT admission
(`ready_for_full_q007_backtest=false` always).
"""
from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Mapping
import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from io import BytesIO
import json
from pathlib import Path
import re
from statistics import median
import time

from tools import q007_fund_evidence as f
from tools import q007_history_diagnostic as history

# Allow notices before the first ex-date and results after the last session.
LEFT, RIGHT = "2021-10-01", "2026-12-29"
SZ_API = "https://www.szse.cn/api/disc/announcement/annList"
SZ_PAGE = "https://www.szse.cn/disclosure/fund/notice/index.html"
EM_JJGG_API = "https://api.fund.eastmoney.com/f10/JJGG"
KEYWORDS = {"dividend": ("分红", "收益分配", "派息", "除息"),
            "split": ("拆分", "合并", "折算", "份额转换", "除权")}
VALID_TIME_KINDS = f.VALID_TIME_KINDS
NON_PROOF_TIME_BASES = frozenset({
    "retrieved_at",
    "observed_at",
    "received_at",
    "captured_at",
    "fetched_at",
    "http_header",
    "observation_day",
    "routine_schedule",
    "pdf_creation_date",
    "pdf_mod_date",
    "pdf_source_modified",
    "date_only_midnight",
    "vendor_display_date",
    "announcement_date_only",
    "static_window_review_only",
    "unverified",
})
EXACT_PUBLICATION_PROOF_BASES = frozenset({
    "exchange_notice_api",
    "exchange_notice_api_timestamp",
    "exchange_disclosure_timestamp",
    "csrc_eid_publication_timestamp",
    "official_manager_publication_timestamp",
    "official_disclosure_exact_timestamp",
})
RESERVED_TIME_EVIDENCE_FIELDS = frozenset({
    "schema_version",
    "mode",
    "dataset",
    "code",
    "day",
    "field",
    "action_type",
    "version_sha256",
    "source_url",
    "evidence_path",
    "evidence_sha256",
    "retrieved_at",
    "published_at",
    "observed_at",
    "available_at",
    "time_kind",
    "reason",
    "proof_basis",
    "announcement_id",
    "start_day",
    "end_day",
    "pdf_creation_date_rejected_as_pub",
    "pdf_creation_date_raw",
})
PDF_DATE_RE = re.compile(r"^D:(\d{4})(\d{2})?(\d{2})?(\d{2})?(\d{2})?(\d{2})?(Z|[+-]\d{2}'?\d{2}'?)?")
MIDNIGHT_RE = re.compile(r"T00:00(?::00(?:\.0+)?)?(?:Z|[+-]\d{2}:\d{2})$")

# Deep-dive public audit window for the two share-change events lacking explicit ex-dates.
SUPPLEMENT_CASES = (
    {
        "code": "510500",
        "kind": "split",
        "conversion_day": "2022-08-26",
        "ratio": 1.14539,
        "window_start": "2022-07-20",
        "window_end": "2022-09-15",
        "sse_title_kw": "中证500",
        "extra_sse_pdfs": (
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-08-23/510500_20220823_1_aMMa3ZNB.pdf",
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-08-29/510500_20220829_3_vscNQt4M.pdf",
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-08-29/510500_20220829_1_5x5R2UAd.pdf",
        ),
    },
    {
        "code": "512100",
        "kind": "consolidation",
        "conversion_day": "2022-09-02",
        "ratio": 0.36555,
        "window_start": "2022-07-20",
        "window_end": "2022-09-15",
        "sse_title_kw": "中证1000",
        "extra_sse_pdfs": (
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-07-25/512100_20220725_1_gARUcue4.pdf",
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-07-27/512100_20220727_2_64Y1Zswt.pdf",
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-07-30/512100_20220730_1_GNJqH93H.pdf",
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-08-24/512100_20220824_1_x5QccCZk.pdf",
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-08-26/512100_20220826_1_DvbMgABI.pdf",
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-09-01/512100_20220901_1_3EvmduvU.pdf",
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-09-02/512100_20220902_1_n5AVwQIR.pdf",
            "https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-09-05/512100_20220905_1_UJdHwEYe.pdf",
        ),
    },
)

UNEXPLAINED_JUMP_COLUMNS = (
    "code",
    "prev_day",
    "day",
    "signal_type",
    "nav_ratio_mult",
    "nav_implied_adj_pct",
    "price_vs_cum_gap",
    "shares_ratio",
    "nav_action_signal",
    "nearby_announcement_count",
    "nearby_non_keyword_count",
    "nearby_announcement_titles",
    "triage_category",
    "triage_note",
)

YEARLY_EVENT_COLUMNS = (
    "year",
    "code",
    "action_type",
    "kind",
    "status",
    "announcement_day",
    "decision_day",
    "record_day",
    "conversion_day",
    "ex_day",
    "ex_date_status",
    "ex_date_basis",
    "suspended_day",
    "resumption_day",
    "cash_per_share",
    "ratio",
    "vendor_ratio",
    "time_kind",
    "published_at",
    "available_at",
    "document_count",
    "pdf_creation_dates_rejected",
    "primary_url",
    "primary_sha256",
)


def checked(ok, message):
    if not ok:
        raise ValueError(message)


def normalize_page(code, page, number):
    """Bind code and document URL. The displayed date is not a release timestamp."""
    result = []
    if code.startswith("1"):
        total = int(page["announceCount"])
        for row in page["data"]:
            attach = row["attachPath"]
            checked(code in row["secCode"] and isinstance(row["secCode"], list)
                    and re.fullmatch(r"/disc/disk\d+/finalpage/\d{4}-\d{2}-\d{2}/[\w-]+\.[pP][dD][fF]", attach),
                    f"{code} 深市公告代码或路径不符")
            result.append((row["publishTime"][:10], row["title"], "https://disc.static.szse.cn/download" + attach))
    else:
        info = page["pageHelp"]
        total = int(info["total"])
        checked(int(info["pageNo"]) == number, f"{code} 沪市页码不符")
        for offset, row in enumerate(page["result"], 1):
            checked(int(row["NUM"]) == (number - 1) * 50 + offset, f"{code} 公告行号不连续")
            result.append((row["SSEDATE"], row["TITLE"], f._sse_pdf_url(code, row)))
    for day, title, url in result:
        checked(f.is_valid_iso_date(day) and LEFT <= day <= RIGHT and title and title.strip(), f"{code} 日期或标题无效")
    return total, result


def index_rows(code, pages):
    checked(pages, f"{code} 缺少公告索引")
    records, totals = [], set()
    for number, raw in enumerate(pages, 1):
        total, rows = normalize_page(code, json.loads(raw), number)
        totals.add(total)
        checked(rows, f"{code} 公告索引空页")
        records.extend(rows)
    checked(totals == {len(records)} and len({r[2] for r in records}) == len(records)
            and all(prev[0] >= nxt[0] for prev, nxt in zip(records, records[1:])),
            f"{code} 公告缺页、重复或总数变化")
    return records


def request_page(session, code, number):
    if code.startswith("1"):
        return session.post(SZ_API, json={"seDate": [LEFT, RIGHT], "channelCode": ["fundinfoNotice_disc"],
                            "stock": [code], "pageSize": 20, "pageNum": number},
                            headers={"Referer": SZ_PAGE, "X-Request-Type": "ajax", "X-Requested-With": "XMLHttpRequest"},
                            timeout=(6, 20))
    return session.get("https://query.sse.com.cn/commonQuery.do",
                       params=f.sse_announcement_params(code, "", LEFT, RIGHT, number, 50),
                       headers={"Referer": "https://www.sse.com.cn/"}, timeout=(6, 20))


def collect(dest, direct=False):
    """One immutable package per successful security. Resume only completed files."""
    import requests
    dest.mkdir(parents=True, exist_ok=True)
    with requests.Session() as session:
        session.trust_env = not direct
        session.headers["User-Agent"] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
        failures = []
        for code in history.CODES:
            home = dest / code
            if (home / "manifest.json").is_file():
                continue
            home.mkdir(exist_ok=True)
            entries = []

            def receive(key, fetch):
                for attempt in range(3):
                    time.sleep(0.55 + attempt)
                    try:
                        resp = fetch()
                        resp.raise_for_status()
                        body = resp.content
                        checked(body, "empty response")
                        break
                    except (requests.RequestException, ValueError):
                        if attempt == 2:
                            raise
                digest = f.sha256_bytes(body)
                path = home / digest
                if not path.exists():
                    with path.open("xb") as stream:
                        stream.write(body)
                checked(f.sha256_file(path) == digest, "归档中存在同名损坏原件")
                entries.append(dict(key=key, sha256=digest, source_url=resp.url, received_at=f._now_shanghai_iso()))
                return body

            try:
                pages, count = [], 0
                for number in range(1, 51):
                    data = receive(f"page-{number}", lambda: request_page(session, code, number))
                    pages.append(data)
                    total, rows = normalize_page(code, json.loads(data), number)
                    checked(rows, f"{code} 空页")
                    count += len(rows)
                    if count >= total:
                        break
                records = index_rows(code, pages)
                url = f"https://fundf10.eastmoney.com/fhsp_{code}.html"
                ref = receive("fhsp", lambda: session.get(url, timeout=(6, 20)))
                checked("权益登记日" in ref.decode("utf8"), "F10 表缺失")
                for day, title, url in records:
                    if any(k in title for group in KEYWORDS.values() for k in group):
                        body = receive(url, lambda: session.get(url, timeout=(6, 20),
                                       headers={"Referer": SZ_PAGE if code.startswith("1") else "https://www.sse.com.cn/"}))
                        checked(body.startswith(b"%PDF-"), "非公告 PDF")
                manifest = dict(code=code, start=LEFT, end=RIGHT, pages=len(pages), entries=entries,
                                ready_for_full_q007_backtest=False)
                with (home / "manifest.json").open("x", encoding="utf8") as fp:
                    fp.write(json.dumps(manifest, ensure_ascii=False, indent=2))
                print(code, len(records), "announcements", len(entries) - len(pages) - 1, "PDF", flush=True)
            except Exception as exc:
                failures.append([code, type(exc).__name__, str(exc)[:110]])
                print(failures[-1], flush=True)
        checked(not failures, f"采集未齐 {len(failures)} 只，保留成功包")


def extract_pdf_metadata(raw_bytes: bytes) -> dict[str, object]:
    """Extract PDF internal metadata strictly for audit/rejection logging, never as publication time."""
    from pypdf import PdfReader

    reader = PdfReader(BytesIO(raw_bytes))
    meta = reader.metadata or {}
    out = {
        "creation_date": str(meta.get("/CreationDate")) if meta.get("/CreationDate") else None,
        "mod_date": str(meta.get("/ModDate")) if meta.get("/ModDate") else None,
        "creator": str(meta.get("/Creator")) if meta.get("/Creator") else None,
        "producer": str(meta.get("/Producer")) if meta.get("/Producer") else None,
        "page_count": len(reader.pages),
        "rejected_as_publication_time": True,
    }
    return out


def collect_supplement(dest: Path, direct: bool = False) -> dict[str, object]:
    """Read-only public deep-dive archive for 510500 (2022-08-26) and 512100 (2022-09-02).

    Saves immutable content-addressed raw responses under `dest/raw/` plus `manifest.json`.
    """
    import requests
    from pypdf import PdfReader

    checked(not (dest / "manifest.json").exists(), f"补证归档已存在，禁止覆盖: {dest}")
    raw_dir = dest / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    entries: list[dict[str, object]] = []
    case_summaries: list[dict[str, object]] = []

    with requests.Session() as session:
        session.trust_env = not direct
        session.headers["User-Agent"] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"

        def receive(key: str, code: str, kind: str, fetch):
            for attempt in range(3):
                time.sleep(0.45 + attempt * 0.5)
                try:
                    resp = fetch()
                    resp.raise_for_status()
                    body = resp.content
                    checked(body, f"empty response for {key}")
                    break
                except (requests.RequestException, ValueError):
                    if attempt == 2:
                        raise
            digest = f.sha256_bytes(body)
            path = raw_dir / digest
            if not path.exists():
                with path.open("xb") as stream:
                    stream.write(body)
            checked(f.sha256_file(path) == digest, "补证归档同名原件摘要异常")
            rec: dict[str, object] = {
                "key": key,
                "code": code,
                "artifact_kind": kind,
                "sha256": digest,
                "evidence_path": f"raw/{digest}",
                "source_url": resp.url,
                "received_at": f._now_shanghai_iso(),
                "bytes": len(body),
            }
            if kind == "pdf":
                checked(body.startswith(b"%PDF-"), f"非 PDF 原件: {key}")
                pdf_meta = extract_pdf_metadata(body)
                text = "\n".join(p.extract_text() or "" for p in PdfReader(BytesIO(body)).pages)
                compact = re.sub(r"\s+", "", text)
                rec["pdf_metadata"] = pdf_meta
                rec["mentions_ex_word"] = "除权" in compact
                rec["mentions_ex_date_clause"] = bool(re.search(r"(?:份额)?(?:拆分|合并)?除权日[：:]", compact))
            entries.append(rec)
            return body, rec

        for case in SUPPLEMENT_CASES:
            code = case["code"]
            lo, hi = case["window_start"], case["window_end"]
            sse_params = f.sse_announcement_params(code, "", lo, hi, 1, 50)
            sse_body, _ = receive(
                f"sse_code_window_{code}", code, "sse_index_json",
                lambda p=sse_params: session.get("https://query.sse.com.cn/commonQuery.do",
                                                 params=p, headers={"Referer": "https://www.sse.com.cn/"},
                                                 timeout=(6, 20)),
            )
            sse_rows = json.loads(sse_body).get("result") or []

            kw_params = f.sse_announcement_params("", case["sse_title_kw"], "2022-08-15", "2022-09-10", 1, 50)
            kw_body, _ = receive(
                f"sse_title_cross_{code}", code, "sse_title_search_json",
                lambda p=kw_params: session.get("https://query.sse.com.cn/commonQuery.do",
                                                params=p, headers={"Referer": "https://www.sse.com.cn/"},
                                                timeout=(6, 20)),
            )
            kw_rows = [
                r for r in (json.loads(kw_body).get("result") or [])
                if r.get("SECURITY_CODE") == code
                and any(w in (r.get("TITLE") or "") for w in ("拆分", "合并", "除权", "停牌", "复牌", "折算"))
            ]

            em_hits = []
            for page in range(1, 25):
                time.sleep(0.4)
                em_resp = session.get(
                    EM_JJGG_API,
                    params={"fundcode": code, "pageIndex": page, "pageSize": 50, "type": 0},
                    headers={"Referer": f"https://fundf10.eastmoney.com/jjgg_{code}.html"},
                    timeout=(8, 20),
                )
                em_resp.raise_for_status()
                em_body = em_resp.content
                data = json.loads(em_body).get("Data") or []
                if not data:
                    break
                dates = [str(item.get("PUBLISHDATEDesc") or "") for item in data]
                lo_d, hi_d = min(dates), max(dates)
                if lo_d <= hi and hi_d >= lo:
                    receive(
                        f"em_jjgg_{code}_p{page}", code, "eastmoney_jjgg_json",
                        lambda r=em_resp: r,
                    )
                    for item in data:
                        d_str = str(item.get("PUBLISHDATEDesc") or "")
                        if lo <= d_str <= hi:
                            em_hits.append({
                                "day": d_str,
                                "id": item.get("ID"),
                                "title": item.get("TITLE"),
                            })
                if hi_d < lo:
                    break

            pdf_recs = []
            for pdf_url in case["extra_sse_pdfs"]:
                _, rec = receive(
                    pdf_url, code, "pdf",
                    lambda u=pdf_url: session.get(u, headers={"Referer": "https://www.sse.com.cn/"}, timeout=(8, 20)),
                )
                pdf_recs.append({
                    "source_url": pdf_url,
                    "sha256": rec["sha256"],
                    "mentions_ex_word": rec["mentions_ex_word"],
                    "mentions_ex_date_clause": rec["mentions_ex_date_clause"],
                    "pdf_creation_date_rejected": (rec.get("pdf_metadata") or {}).get("creation_date"),
                })

            case_summaries.append({
                "code": code,
                "kind": case["kind"],
                "conversion_day": case["conversion_day"],
                "ratio": case["ratio"],
                "window": [lo, hi],
                "sse_window_notice_count": len(sse_rows),
                "sse_title_action_hits": len(kw_rows),
                "eastmoney_jjgg_window_count": len(em_hits),
                "eastmoney_jjgg_window_titles": em_hits,
                "archived_pdfs": pdf_recs,
                "any_pdf_mentions_ex_date_clause": any(p["mentions_ex_date_clause"] for p in pdf_recs),
                "any_pdf_mentions_ex_word": any(p["mentions_ex_word"] for p in pdf_recs),
                "ex_day": None,
                "ex_date_status": "not_stated_in_announcement",
            })

    manifest = {
        "schema_version": 1,
        "mode": "public",
        "purpose": "r6_d_unconfirmed_ex_date_deep_dive_archive",
        "ready_for_full_q007_backtest": False,
        "generated_at": f._now_shanghai_iso(),
        "cases": case_summaries,
        "entries": entries,
    }
    manifest_path = dest / "manifest.json"
    with manifest_path.open("x", encoding="utf-8") as fp:
        fp.write(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
    return manifest


def verify_supplement_archive(supp_dir: Path) -> dict[str, object]:
    """Verify every archived file in a deep-dive supplement package offline."""
    manifest_path = supp_dir / "manifest.json"
    checked(manifest_path.is_file(), f"补证归档缺少 manifest.json: {supp_dir}")
    meta = json.loads(manifest_path.read_text(encoding="utf-8"))
    checked(meta.get("ready_for_full_q007_backtest") is False, "补证归档必须保持 ready_for_full_q007_backtest=false")
    raw_root = (supp_dir / "raw").resolve()
    entries = meta.get("entries") or []
    checked(entries, "补证归档条目为空")
    seen_keys = set()
    for entry in entries:
        key = entry["key"]
        checked(key not in seen_keys, f"补证归档重复键: {key}")
        seen_keys.add(key)
        digest = entry["sha256"]
        checked(f.is_valid_sha256(digest) and f.is_valid_tz_datetime(entry["received_at"]), "补证摘要或接收时间无效")
        ev_rel = str(entry["evidence_path"]).replace("\\", "/")
        checked(ev_rel.startswith("raw/") and ".." not in Path(ev_rel).parts, f"补证原件路径越界: {ev_rel}")
        target = (supp_dir / ev_rel).resolve(strict=True)
        checked(target.is_relative_to(raw_root) and target.is_file(), f"补证原件缺失: {ev_rel}")
        checked(f.sha256_file(target) == digest, f"补证原件内容被篡改: {key}")
    return {
        "manifest_sha256": f.sha256_file(manifest_path),
        "entries_verified": len(entries),
        "cases": meta.get("cases") or [],
    }


def read_census(home, code):
    """Verify the census itself before using it to reason about absent events."""
    from urllib.parse import parse_qs, urlsplit

    meta = json.loads((home / "manifest.json").read_bytes())
    checked((meta["code"], meta["start"], meta["end"]) == (code, LEFT, RIGHT), "索引范围不符")
    entries = {e["key"]: e for e in meta["entries"]}
    checked(len(entries) == len(meta["entries"]), f"{code} 重复原件键")
    bodies = {}
    for key, entry in entries.items():
        digest = entry["sha256"]
        checked(f.is_valid_sha256(digest) and f.is_valid_tz_datetime(entry["received_at"]), "摘要或接收时间无效")
        path = home / digest
        checked(path.resolve().parent == home.resolve(), "原件越界")
        body = path.read_bytes()
        checked(f.sha256_bytes(body) == digest, f"{code} 原件内容变更")
        source = entry["source_url"]
        if key.startswith("page-"):
            if code.startswith("1"):
                checked(source == SZ_API, "深市索引来源不符")
            else:
                parsed = urlsplit(source)
                expected = f.sse_announcement_params(code, "", LEFT, RIGHT, int(key[5:]), 50)
                checked(source.split("?")[0] == "https://query.sse.com.cn/commonQuery.do"
                        and parse_qs(parsed.query, keep_blank_values=True) == {k: [str(v)] for k, v in expected.items()},
                        f"{code} 沪市索引参数不符")
        elif key == "fhsp":
            checked(source == f"https://fundf10.eastmoney.com/fhsp_{code}.html", "分红表来源不符")
        else:
            checked(source == key and body.startswith(b"%PDF-"), f"{code} PDF 来源不符")
        bodies[key] = body
    page_keys = [f"page-{i + 1}" for i in range(meta["pages"])]
    records = index_rows(code, [bodies[key] for key in page_keys])
    needed = {url for _, title, url in records if any(word in title for group in KEYWORDS.values() for word in group)}
    checked(set(entries) == {*page_keys, "fhsp", *needed}, f"{code} 索引与公告原件未逐份匹配")
    return records, entries, bodies


def parse_reference(raw):
    """The general F10 parser skips malformed rows. For absence tests, require a full parse."""
    from bs4 import BeautifulSoup

    html = raw.decode("utf-8")
    dividends, splits = f.parse_fhsp_html(html)
    counts = {}
    for table in BeautifulSoup(html, "html.parser").find_all("table"):
        rows = table.find_all("tr")
        if not rows:
            continue
        header = rows[0].get_text(strip=True)
        for label in ("权益登记日", "拆分折算日"):
            if label in header:
                checked(label not in counts and len(rows) > 1, "对照表重复或无明细")
                counts[label] = sum("暂无" not in r.get_text() for r in rows[1:])
    checked(counts == {"权益登记日": len(dividends), "拆分折算日": len(splits)}, "对照表不完整")
    return dividends, splits


def interval_gaps(start, end, windows):
    """Inclusive calendar intervals. A weekend gap can still contain a disclosure."""
    cursor = date.fromisoformat(start)
    stop = date.fromisoformat(end)
    step = timedelta(days=1)
    checked(cursor <= stop, "审查区间颠倒")
    gaps = []
    for lo, hi in sorted(windows):
        left, right = date.fromisoformat(lo), date.fromisoformat(hi)
        checked(left <= right, "公司行动证明区间颠倒")
        if left > stop or right < cursor:
            continue
        if left > cursor:
            gaps.append([cursor.isoformat(), (left - step).isoformat()])
        cursor = right + step
    if cursor <= stop:
        gaps.append([cursor.isoformat(), end])
    return gaps


CN_DAY = r"(20\d{2}年\d{1,2}月\d{1,2}日)"


def day_after(text, pattern):
    match = re.search(pattern + CN_DAY, text)
    return f.parse_chinese_date(match[1]) if match else None


def parse_change(code, title, text):
    """Keep legal dates separate. Neither the NAV rebasing day nor reopening implies an ex-date."""
    text = re.sub(r"\s+", "", text)
    checked(code in text, f"{code} 正文无标的代码")
    if "取消" in title:
        match = re.search("原定于" + CN_DAY + "为权益登记日、" + CN_DAY + "为份额拆分日实施的基金份额拆分将取消", text)
        checked(match, f"{code} 取消公告缺原计划日期")
        return dict(role="cancel", kind="split", record_day=f.parse_chinese_date(match[1]),
                    conversion_day=f.parse_chinese_date(match[2]), ex_day=None,
                    mentions_ex_word=("除权" in text))
    parsed = f.parse_split_announcement_text(text)
    kind = "consolidation" if "份额合并" in title else "split"
    role = "result" if "结果" in title else "reminder" if "提示" in title else "plan"
    ratio = parsed["split_ratio"]
    direct = re.search(r"(?:合并|拆分)比例为([0-9]+\.[0-9]+)(?=[。，；])", text)
    if direct:
        ratio = float(direct[1])
    checked(ratio and ratio > 0 and (ratio < 1 if kind == "consolidation" else ratio > 1),
            f"{code} 缺少比例或与变更类型冲突")
    record = parsed["record_day"] or day_after(text, "权益登记日[（：]")
    conversion = day_after(text, "份额(?:合并|拆分)日[（：]")
    # Only accept an explicit statutory ex-date clause in the announcement text.
    ex = day_after(text, r"(?:份额)?(?:拆分|合并)?除权日[：:]")
    resumed = day_after(text, r"本基金(?=20\d+年\d+月\d+日起恢复二级市场交易)")
    suspended = day_after(text, r"份额合并日（(?=20\d+年\d+月\d+日），本基金停牌)")
    query_day = day_after(text, r"自(?=20\d+年\d+月\d+日起基金份额持有人可通过)")
    return dict(role=role, kind=kind, record_day=record, conversion_day=conversion,
                ratio=ratio, ex_day=ex, suspended_day=suspended, resumption_day=resumed,
                query_day=query_day, mentions_ex_word=("除权" in text))


def resolve_changes(documents):
    """Resolve a chronological sequence; a reminder never creates a new action.

    Strictly distinguishes explicit announcement ex-dates from unstated ex-dates.
    Never infers `ex_day` from `resumption_day`, `conversion_day`, `decision_day`,
    or the next trading day.
    """
    active = None
    events = []
    for notice in sorted(documents, key=lambda n: n["day"]):
        role = notice["role"]
        if role == "plan":
            checked(not active and notice.get("record_day") and notice["day"] <= notice["record_day"],
                    "计划重叠、登记日缺失或晚于登记日才公告")
            active = dict(notice, documents=[notice["url"]],
                          document_days=[notice["day"]],
                          mentions_ex_word=bool(notice.get("mentions_ex_word")))
            continue
        checked(active and notice["kind"] == active["kind"] and notice["day"] >= active["day"],
                "后续文件与原计划不符")
        checked(any(notice.get(k) and notice[k] == active.get(k) for k in ("record_day", "conversion_day")),
                "后续文件未绑定原登记日或变更日")
        for key in ("ratio", "record_day", "conversion_day", "ex_day", "resumption_day", "suspended_day", "query_day"):
            if notice.get(key) is not None:
                checked(active.get(key) in (None, notice[key]), f"变更冲突 {key}")
                active[key] = notice[key]
        active["mentions_ex_word"] = bool(active.get("mentions_ex_word")) or bool(notice.get("mentions_ex_word"))
        active["documents"].append(notice["url"])
        active["document_days"].append(notice["day"])
        if role == "reminder":
            continue
        checked(role in {"result", "cancel"}, "未知公告类型")
        when = active.get("conversion_day") or active["record_day"]
        checked(active["record_day"] <= when <= (active.get("ex_day") or when), "登记或变更时序不符")
        if active.get("suspended_day") and role == "result":
            checked(active["suspended_day"] == when and (active.get("resumption_day") or "") > when,
                    "缺少有效停复牌依据")
        if role == "cancel":
            checked(notice.get("conversion_day") and notice["day"] <= when, "取消时间或日期不符")
            active["ex_day"] = None
            ex_date_status = "not_applicable_cancelled"
            ex_date_basis = "cancelled_plan"
        else:
            checked(when <= notice["day"], "实施结果早于份额变更")
            if active.get("ex_day"):
                ex_date_status = "explicit_in_announcement"
                ex_date_basis = "announcement_explicit_split_ex_day"
            else:
                active["ex_day"] = None
                ex_date_status = "not_stated_in_announcement"
                if active.get("suspended_day") or active.get("resumption_day"):
                    ex_date_basis = "not_stated_only_conversion_halt_and_resumption_days"
                else:
                    ex_date_basis = "not_stated_only_conversion_and_result_days"
        checked((ex_date_status == "explicit_in_announcement") == bool(active.get("ex_day")),
                "除权日状态与字段不一致")
        active.update(status="cancelled" if role == "cancel" else "confirmed",
                      decision_day=notice["day"], available_at=None,
                      ex_date_status=ex_date_status, ex_date_basis=ex_date_basis)
        active.pop("role")
        events.append(active)
        active = None
    checked(active is None, "计划缺结果或取消公告")
    return events


def match_changes(events, reference):
    """Four-decimal vendor ratios are a check only. Always retain the official ratio."""
    remaining = list(reference)
    for event in events:
        if event["status"] == "cancelled":
            continue
        day = event["conversion_day"] or event["record_day"]
        matches = [r for r in remaining if r["fhsp_date"] == day]
        checked(len(matches) == 1, f"{day} 折算对照日期不唯一")
        item, = matches
        official = Decimal(str(event["ratio"]))
        vendor = Decimal(str(item["split_ratio"]))
        checked(official.quantize(Decimal("0.0001"), rounding="ROUND_HALF_UP") == vendor,
                f"{day} 官方比例与四位对照不符")
        event["vendor_ratio"] = str(vendor)
        event["ratio_exact_match"] = official == vendor
        remaining.remove(item)
    checked(not remaining, "对照表存在未核销折算")


def _is_midnight_timestamp(dt: datetime) -> bool:
    """True when wall-clock time is 00:00:00(.0) in either its declared timezone or Asia/Shanghai."""
    if (dt.hour, dt.minute, dt.second, dt.microsecond) == (0, 0, 0, 0):
        return True
    bj = dt.astimezone(f.TZ_SHANGHAI)
    return (bj.hour, bj.minute, bj.second, bj.microsecond) == (0, 0, 0, 0)


def _matches_pdf_creation_date(pub_dt: datetime, pdf_creation_date_raw: str | None) -> bool:
    """Detect whether a candidate `published_at` copies an internal PDF `/CreationDate`."""
    if not isinstance(pdf_creation_date_raw, str):
        return False
    m = PDF_DATE_RE.match(pdf_creation_date_raw.strip())
    if not m or not (m.group(1) and m.group(2) and m.group(3) and m.group(4) and m.group(5)):
        return False
    yr, mo, dy = int(m.group(1)), int(m.group(2)), int(m.group(3))
    hr, mn, sc = int(m.group(4)), int(m.group(5)), int(m.group(6) or 0)
    wall = (yr, mo, dy, hr, mn, sc)
    if (pub_dt.year, pub_dt.month, pub_dt.day, pub_dt.hour, pub_dt.minute, pub_dt.second) == wall:
        return True
    bj = pub_dt.astimezone(f.TZ_SHANGHAI)
    if (bj.year, bj.month, bj.day, bj.hour, bj.minute, bj.second) == wall:
        return True
    tz_raw = m.group(7)
    if tz_raw:
        try:
            if tz_raw == "Z":
                pdf_tz = timezone.utc
            else:
                sign = 1 if tz_raw[0] == "+" else -1
                digits = re.sub(r"[^0-9]", "", tz_raw[1:])
                if len(digits) == 4:
                    th, tm = int(digits[:2]), int(digits[2:])
                    if th < 24 and tm < 60:
                        pdf_tz = timezone(timedelta(hours=sign * th, minutes=sign * tm))
                    else:
                        pdf_tz = None
                else:
                    pdf_tz = None
            if pdf_tz is not None:
                pdf_dt = datetime(yr, mo, dy, hr, mn, sc, tzinfo=pdf_tz)
                if pub_dt == pdf_dt:
                    return True
        except ValueError:
            pass
    return False


def build_action_time_evidence_row(
    *,
    dataset: str,
    code: str,
    day: str,
    action_type: str,
    version_sha256: str,
    source_url: str,
    evidence_path: str,
    evidence_sha256: str,
    retrieved_at: str,
    published_at: str | None,
    observed_at: str | None,
    time_kind: str,
    reason: str,
    mode: str = "public",
    available_at: str | None = None,
    proof_basis: str | None = None,
    announcement_id: str | None = None,
    start_day: str | None = None,
    end_day: str | None = None,
    pdf_creation_date_raw: str | None = None,
    extra: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Build and strictly validate one corporate-action `time-evidence.jsonl` record.

    Hard anti-backfill & immutability guards:
    - Immediately raises `ValueError` if `extra` contains ANY reserved core/evidence field.
    - Requires an explicit approved exact-publication `proof_basis` and parsed timezone-aware
      timestamp for `exact_publication`; rejects missing basis, `retrieved_at`/`observed_at`
      masquerading as `published_at`, PDF `/CreationDate`, and full/abbreviated midnights
      (`T00:00:00` / `T00:00` in declared timezone or Asia/Shanghai).
    - Locks `available_at=None` for `date_only`, `observed_only`, `unknown`, and `conflict`.
    """
    checked(dataset in {"actions", "action_coverage"}, f"不支持的时间证据数据集: {dataset}")
    checked(action_type in {"dividend", "split"}, f"非法公司行动类型: {action_type}")
    checked(time_kind in VALID_TIME_KINDS, f"非法 time_kind: {time_kind}")
    checked(f.is_valid_tz_datetime(retrieved_at), f"retrieved_at 必须提供含时区时间: {retrieved_at}")
    if observed_at is not None:
        checked(f.is_valid_tz_datetime(observed_at), f"observed_at 必须为 null 或含时区时间: {observed_at}")

    safe_extra: dict[str, object] = {}
    if extra is not None:
        if not isinstance(extra, Mapping):
            raise ValueError("extra 必须为键值映射")
        forbidden_keys = sorted(
            str(k) for k in extra
            if not isinstance(k, str) or k != k.strip() or k in RESERVED_TIME_EVIDENCE_FIELDS
        )
        if forbidden_keys:
            raise ValueError(f"extra 禁止覆写保留时间证据字段或包含非法键: {forbidden_keys}")
        safe_extra.update(extra)

    basis_norm = (proof_basis or "").strip().lower()
    if isinstance(published_at, str) and PDF_DATE_RE.match(published_at.strip()):
        raise ValueError(f"严禁将 PDF 内部时间戳填入 published_at: {published_at}")
    if isinstance(available_at, str) and PDF_DATE_RE.match(available_at.strip()):
        raise ValueError(f"严禁将 PDF 内部时间戳填入 available_at: {available_at}")

    ret_dt = datetime.fromisoformat(retrieved_at)
    obs_dt = datetime.fromisoformat(observed_at) if observed_at is not None else None

    if time_kind == "exact_publication":
        checked(
            bool(basis_norm)
            and basis_norm not in NON_PROOF_TIME_BASES
            and basis_norm in EXACT_PUBLICATION_PROOF_BASES,
            f"exact_publication 缺少独立精确发布来源证明或依据非法: {proof_basis!r}",
        )
        checked(f.is_valid_tz_datetime(published_at),
                f"exact_publication 必须提供含时区精确时刻: {published_at}")
        pub_dt = datetime.fromisoformat(str(published_at))
        checked(not _is_midnight_timestamp(pub_dt),
                f"严禁将零点或缩写零点倒填为 exact_publication: {published_at}")
        checked(pub_dt < ret_dt,
                f"exact_publication 发布时刻不得晚于或等于接收/抓取时间 retrieved_at: {published_at} vs {retrieved_at}")
        if obs_dt is not None:
            checked(pub_dt < obs_dt,
                    f"exact_publication 发布时刻不得晚于或等于观测时间 observed_at: {published_at} vs {observed_at}")
        checked(not _matches_pdf_creation_date(pub_dt, pdf_creation_date_raw),
                f"严禁将 PDF 内部 CreationDate 冒充 exact_publication 发布时刻: {published_at}")
        if available_at is not None:
            checked(f.is_valid_tz_datetime(available_at) and available_at == published_at,
                    "available_at 必须与已证实 published_at 一致")
        locked_available_at = available_at
    elif time_kind == "date_only":
        checked(published_at is None or f.is_valid_iso_date(published_at),
                f"date_only 仅允许 null 或 YYYY-MM-DD，禁止时分秒倒填: {published_at}")
        checked(available_at is None,
                f"date_only 公告必须保持 available_at=null，禁止倒填: {available_at}")
        locked_available_at = None
    else:
        checked(published_at is None, f"time_kind={time_kind} 时 published_at 必须为 null")
        checked(available_at is None, f"time_kind={time_kind} 时 available_at 必须为 null")
        locked_available_at = None

    field_name = "dividends" if action_type == "dividend" else "splits"
    # Merge non-reserved extras FIRST, then stamp authoritative reserved fields last.
    merged_extra: dict[str, object] = dict(safe_extra)
    merged_extra["available_at"] = locked_available_at
    merged_extra["proof_basis"] = basis_norm or ("announcement_date_only" if time_kind == "date_only" else "unverified")
    if pdf_creation_date_raw:
        merged_extra["pdf_creation_date_rejected_as_pub"] = pdf_creation_date_raw

    row = f.build_time_evidence_row(
        dataset=dataset,
        code=code,
        day=day,
        field=field_name,
        version_sha256=version_sha256,
        source_url=source_url,
        evidence_path=evidence_path,
        evidence_sha256=evidence_sha256,
        retrieved_at=retrieved_at,
        published_at=published_at,
        observed_at=observed_at,
        time_kind=time_kind,
        reason=reason,
        mode=mode,
        action_type=action_type,
        announcement_id=announcement_id,
        start_day=start_day,
        end_day=end_day,
        extra=merged_extra,
    )
    if time_kind != "exact_publication":
        checked(row.get("available_at") is None, f"time_kind={time_kind} 输出行 available_at 必须为 null")
    return row


def _decimal_places(value: object) -> int:
    text = format(Decimal(str(value)), "f")
    if "." not in text:
        return 0
    return len(text.rstrip("0").split(".")[1])


def _is_keyword_title(title: str) -> bool:
    return any(word in title for group in KEYWORDS.values() for word in group)


def _nearby_announcements(
    announcement_index: dict[str, list[tuple[str, str, str]]] | None,
    code: str,
    day: str,
    lookback_days: int = 10,
    lookahead_days: int = 5,
) -> list[tuple[str, str, str]]:
    if not announcement_index or code not in announcement_index:
        return []
    center = date.fromisoformat(day)
    lo = (center - timedelta(days=lookback_days)).isoformat()
    hi = (center + timedelta(days=lookahead_days)).isoformat()
    return [(d, t, u) for d, t, u in announcement_index[code] if lo <= d <= hi]


def _canonical_event_action_type(event: Mapping[str, object]) -> str | None:
    """Normalize an event's action type to `dividend` or `split_or_merge`."""
    raw_type = str(event.get("action_type") or "").strip().lower()
    raw_kind = str(event.get("kind") or "").strip().lower()
    if raw_type == "dividend" or (not raw_type and raw_kind == "dividend"):
        return "dividend"
    if raw_type in {"split", "merge", "consolidation"} or (
        not raw_type and raw_kind in {"split", "merge", "consolidation"}
    ):
        return "split_or_merge"
    return None


def _event_split_direction(event: Mapping[str, object]) -> str:
    """Return `split`, `merge`, or `any` for split/consolidation direction checks."""
    raw_type = str(event.get("action_type") or "").strip().lower()
    raw_kind = str(event.get("kind") or "").strip().lower()
    ratio_val = event.get("ratio")
    if ratio_val is None:
        ratio_val = event.get("split_ratio")
    ratio_num: float | None = None
    if ratio_val is not None:
        try:
            ratio_num = float(ratio_val)
        except (TypeError, ValueError):
            ratio_num = None
    if raw_kind in {"consolidation", "merge"} or raw_type in {"consolidation", "merge"}:
        return "merge"
    if ratio_num is not None:
        if ratio_num < 1.0:
            return "merge"
        if ratio_num > 1.0:
            return "split"
    if raw_kind == "split":
        return "split"
    return "any"


def _event_effective_nav_day(event: Mapping[str, object], canonical_type: str | None) -> str | None:
    """Return the SINGLE authoritative NAV jump effective date for a confirmed corporate action.

    - `dividend`: strictly `ex_day` (never `record_day`).
    - `split_or_merge`: strictly `conversion_day` if present, else `record_day`, else `ex_day`.
    """
    if canonical_type == "dividend":
        val = event.get("ex_day")
        return str(val) if val else None
    if canonical_type == "split_or_merge":
        for key in ("conversion_day", "record_day", "ex_day"):
            val = event.get(key)
            if val:
                return str(val)
    return None


def _prepare_confirmed_events(
    events: list[dict[str, object]],
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """Build uniquely indexed confirmed events and detect duplicate `(code, type, effective_day)` keys.

    Cancelled or non-confirmed plans are NEVER admitted for jump matching.
    """
    prepared: list[dict[str, object]] = []
    by_unique_key: dict[tuple[str, str, str], list[dict[str, object]]] = {}
    for idx, event in enumerate(events):
        if event.get("status") != "confirmed":
            continue
        code = str(event["code"])
        canonical_type = _canonical_event_action_type(event)
        effective_day = _event_effective_nav_day(event, canonical_type)
        direction = _event_split_direction(event) if canonical_type == "split_or_merge" else "dividend"
        event_id = f"{code}:{canonical_type or 'unknown'}:{effective_day or 'missing'}:{idx}"
        entry = {
            "event_index": idx,
            "event_id": event_id,
            "code": code,
            "raw_action_type": str(event.get("action_type") or event.get("kind") or ""),
            "kind": str(event.get("kind") or event.get("action_type") or ""),
            "canonical_type": canonical_type,
            "direction": direction,
            "effective_day": effective_day,
            "record_day": str(event["record_day"]) if event.get("record_day") else None,
            "conversion_day": str(event["conversion_day"]) if event.get("conversion_day") else None,
            "ex_day": str(event["ex_day"]) if event.get("ex_day") else None,
            "resumption_day": str(event["resumption_day"]) if event.get("resumption_day") else None,
            "duplicate_key": False,
        }
        prepared.append(entry)
        if canonical_type and effective_day:
            by_unique_key.setdefault((code, canonical_type, effective_day), []).append(entry)

    duplicates: list[dict[str, object]] = []
    for (code, canonical_type, effective_day), group in sorted(by_unique_key.items()):
        if len(group) > 1:
            for item in group:
                item["duplicate_key"] = True
            duplicates.append({
                "kind": "duplicate_confirmed_events",
                "code": code,
                "action_type": canonical_type,
                "effective_day": effective_day,
                "count": len(group),
                "event_ids": [item["event_id"] for item in group],
                "reason": "duplicate_confirmed_events_same_key",
            })
    return prepared, duplicates


def _event_compatible_with_nav_jump(event_entry: Mapping[str, object], jump: Mapping[str, object]) -> tuple[bool, str]:
    """Check whether a confirmed event is action-type & direction compatible with a NAV jump."""
    ev_type = event_entry["canonical_type"]
    jump_expected = jump["expected_action_type"]
    if ev_type != jump_expected:
        return False, "action_type_mismatch"
    if ev_type == "split_or_merge":
        ev_dir = str(event_entry["direction"])
        jump_dir = str(jump["jump_direction"])
        if ev_dir != "any" and ev_dir != jump_dir:
            return False, "split_direction_mismatch"
    return True, "compatible"


def scan_unexplained_jumps(
    nav_rows: list[dict[str, object]],
    events: list[dict[str, object]],
    *,
    daily_rows: list[dict[str, object]] | None = None,
    units_rows: list[dict[str, object]] | None = None,
    announcement_index: dict[str, list[tuple[str, str, str]]] | None = None,
    nav_residual_threshold: float = 0.0025,
    split_ratio_threshold: float = 0.05,
    price_gap_threshold: float = 0.04,
    shares_ratio_high: float = 1.5,
    shares_ratio_low: float = 0.65,
    lookback_days: int = 10,
    lookahead_days: int = 5,
) -> tuple[list[dict[str, object]], list[dict[str, object]], dict[str, object]]:
    """Full-window reverse cross-check with strict 1-to-1 unique corporate-action matching.

    1. Scans `cum_nav/unit_nav` ratio jumps (splits/consolidations) and segment-slope
       NAV residuals (`dc - S*du`) normalized by `S*unit_nav_prev` (cash dividends).
    2. Matches NAV jumps strictly 1-to-1 by `(code, compatible_action_type, effective_date)`:
       - `dividend` events ONLY match positive cash-dividend residual jumps on `ex_day`
         (never `record_day`, never split/merge ratio jumps).
       - `split`/`merge`/`consolidation` events ONLY match split/merge ratio jumps on
         `conversion_day` (or `record_day`, else `ex_day`) with direction consistency.
       - Each confirmed event matches at most ONE jump; duplicate/competing events or
         action-type mismatches never auto-match and are explicitly preserved in
         `unmatched`, `conflicts`, and `duplicates`.
    3. When `daily_rows` and `units_rows` are provided, scans secondary-market
       `close_ret/cum_ret` divergences and single-day share jumps with 1-to-1 typed
       matching. Explicitly notes that the absence of a NAV jump CANNOT directly prove
       the cause of a share-count jump.
    """
    nav_by: dict[str, list[dict[str, object]]] = {}
    for row in nav_rows:
        nav_by.setdefault(str(row["code"]), []).append(row)

    confirmed_entries, duplicates = _prepare_confirmed_events(events)
    events_by_code_day: dict[tuple[str, str], list[dict[str, object]]] = {}
    for entry in confirmed_entries:
        if entry["effective_day"]:
            events_by_code_day.setdefault((str(entry["code"]), str(entry["effective_day"])), []).append(entry)

    nav_jumps: list[dict[str, object]] = []
    nav_jump_keys: set[tuple[str, str]] = set()
    unexplained: list[dict[str, object]] = []
    conflicts: list[dict[str, object]] = []
    duplicate_nav_days: set[tuple[str, str]] = set()

    def append_unexplained(
        *,
        code: str,
        prev_day: str,
        day: str,
        signal_type: str,
        nav_ratio_mult: float | None,
        nav_implied_adj_pct: float | None,
        price_vs_cum_gap: float | None,
        shares_ratio: float | None,
        nav_action_signal: bool,
        triage_category: str,
        triage_note: str,
    ) -> None:
        near = _nearby_announcements(announcement_index, code, day, lookback_days, lookahead_days)
        non_kw = [item for item in near if not _is_keyword_title(item[1])]
        unexplained.append({
            "code": code,
            "prev_day": prev_day,
            "day": day,
            "signal_type": signal_type,
            "nav_ratio_mult": f"{nav_ratio_mult:.6f}" if nav_ratio_mult is not None else "",
            "nav_implied_adj_pct": f"{nav_implied_adj_pct:+.6f}" if nav_implied_adj_pct is not None else "",
            "price_vs_cum_gap": f"{price_vs_cum_gap:.6f}" if price_vs_cum_gap is not None else "",
            "shares_ratio": f"{shares_ratio:.6f}" if shares_ratio is not None else "",
            "nav_action_signal": "true" if nav_action_signal else "false",
            "nearby_announcement_count": len(near),
            "nearby_non_keyword_count": len(non_kw),
            "nearby_announcement_titles": " | ".join(f"{d}: {t}" for d, t, _ in near[:10]),
            "triage_category": triage_category,
            "triage_note": triage_note,
        })

    # Channel 1a: Detect all NAV jumps first
    for code, rows in sorted(nav_by.items()):
        day_counts = Counter(str(r["day"]) for r in rows)
        for dup_day, cnt in sorted(day_counts.items()):
            if cnt > 1:
                duplicate_nav_days.add((code, dup_day))
                duplicates.append({
                    "kind": "duplicate_nav_rows",
                    "code": code,
                    "day": dup_day,
                    "count": cnt,
                    "reason": "duplicate_nav_row_same_code_day",
                })
        rows = sorted(rows, key=lambda r: str(r["day"]))
        split_indices = [0]
        for idx in range(1, len(rows)):
            prev_r, cur_r = rows[idx - 1], rows[idx]
            r_mult = (float(cur_r["cum_nav"]) / float(cur_r["unit_nav"])) / (
                float(prev_r["cum_nav"]) / float(prev_r["unit_nav"])
            )
            if abs(r_mult - 1.0) > split_ratio_threshold:
                split_indices.append(idx)
        split_indices.append(len(rows))

        for seg_idx in range(len(split_indices) - 1):
            a_idx, b_idx = split_indices[seg_idx], split_indices[seg_idx + 1]
            seg = rows[a_idx:b_idx]
            if a_idx > 0:
                prev_r, cur_r = rows[a_idx - 1], rows[a_idx]
                r_mult = (float(cur_r["cum_nav"]) / float(cur_r["unit_nav"])) / (
                    float(prev_r["cum_nav"]) / float(prev_r["unit_nav"])
                )
                nav_jumps.append({
                    "jump_index": len(nav_jumps),
                    "code": code,
                    "prev_day": str(prev_r["day"]),
                    "day": str(cur_r["day"]),
                    "kind": "split_ratio_jump",
                    "expected_action_type": "split_or_merge",
                    "jump_direction": "split" if r_mult > 1.0 else "merge",
                    "nav_ratio_mult": r_mult,
                    "implied_adj_pct": r_mult - 1.0,
                    "matched": False,
                    "match_status": "pending",
                    "matched_event_id": None,
                })
                nav_jump_keys.add((code, str(cur_r["day"])))

            slopes: list[float] = []
            for step in (1, 5, 20):
                for i in range(len(seg) - step):
                    du = float(seg[i + step]["unit_nav"]) - float(seg[i]["unit_nav"])
                    dc = float(seg[i + step]["cum_nav"]) - float(seg[i]["cum_nav"])
                    if abs(dc) >= 0.01 and abs(du) > 1e-9:
                        slopes.append(dc / du)
                if len(slopes) >= 20:
                    break
            slope = median(slopes) if slopes else (float(seg[0]["cum_nav"]) / float(seg[0]["unit_nav"]))
            max_dec = max((_decimal_places(r["cum_nav"]) for r in seg), default=4)
            cum_tick = 10 ** (-min(max(max_dec, 3), 4))

            for i in range(1, len(seg)):
                prev_r, cur_r = seg[i - 1], seg[i]
                du = float(cur_r["unit_nav"]) - float(prev_r["unit_nav"])
                dc = float(cur_r["cum_nav"]) - float(prev_r["cum_nav"])
                denom = slope * float(prev_r["unit_nav"])
                if denom <= 0:
                    continue
                implied_adj_pct = (dc - slope * du) / denom
                noise_floor = max(nav_residual_threshold, 2.0 * cum_tick / denom)
                if abs(implied_adj_pct) > noise_floor:
                    r_mult = (float(cur_r["cum_nav"]) / float(cur_r["unit_nav"])) / (
                        float(prev_r["cum_nav"]) / float(prev_r["unit_nav"])
                    )
                    # Only positive residual jumps (unit_nav dropping relative to cum_nav) match cash dividends.
                    expected_type = "dividend" if implied_adj_pct > 0 else "non_dividend_residual"
                    nav_jumps.append({
                        "jump_index": len(nav_jumps),
                        "code": code,
                        "prev_day": str(prev_r["day"]),
                        "day": str(cur_r["day"]),
                        "kind": "nav_residual_jump",
                        "expected_action_type": expected_type,
                        "jump_direction": "dividend" if implied_adj_pct > 0 else "negative_residual",
                        "nav_ratio_mult": r_mult,
                        "implied_adj_pct": implied_adj_pct,
                        "matched": False,
                        "match_status": "pending",
                        "matched_event_id": None,
                    })
                    nav_jump_keys.add((code, str(cur_r["day"])))

    # Channel 1b: Strict 1-to-1 unique matching by (code, compatible_action_type, effective_date)
    jumps_by_code_day: dict[tuple[str, str], list[dict[str, object]]] = {}
    for jump in nav_jumps:
        jumps_by_code_day.setdefault((str(jump["code"]), str(jump["day"])), []).append(jump)
    for (code, day), jgroup in sorted(jumps_by_code_day.items()):
        if len(jgroup) > 1:
            duplicates.append({
                "kind": "duplicate_nav_jumps",
                "code": code,
                "day": day,
                "count": len(jgroup),
                "jump_indices": [j["jump_index"] for j in jgroup],
                "reason": "multiple_nav_jumps_same_code_day",
            })

    used_event_indices: set[int] = set()
    unmatched_nav_jumps: list[dict[str, object]] = []

    for jump in nav_jumps:
        code = str(jump["code"])
        day = str(jump["day"])
        key = (code, day)
        same_day_jumps = jumps_by_code_day[key]
        candidates = events_by_code_day.get(key, [])

        if len(same_day_jumps) > 1 or key in duplicate_nav_days:
            jump["matched"] = False
            jump["match_status"] = "conflict_duplicate_nav_day"
            conflicts.append({
                "code": code,
                "day": day,
                "reason": "duplicate_nav_jump_same_day",
                "jump_index": jump["jump_index"],
                "jump_kind": jump["kind"],
                "candidate_event_ids": [c["event_id"] for c in candidates],
            })
        else:
            compatible: list[dict[str, object]] = []
            incompatible: list[tuple[dict[str, object], str]] = []
            for cand in candidates:
                ok, reason = _event_compatible_with_nav_jump(cand, jump)
                if ok:
                    compatible.append(cand)
                else:
                    incompatible.append((cand, reason))

            if len(compatible) == 1 and not incompatible:
                chosen = compatible[0]
                ev_idx = int(chosen["event_index"])
                if chosen["duplicate_key"] or ev_idx in used_event_indices:
                    jump["matched"] = False
                    jump["match_status"] = "conflict_event_already_used"
                    conflicts.append({
                        "code": code,
                        "day": day,
                        "reason": "event_cannot_match_multiple_jumps",
                        "jump_index": jump["jump_index"],
                        "jump_kind": jump["kind"],
                        "event_id": chosen["event_id"],
                    })
                else:
                    used_event_indices.add(ev_idx)
                    jump["matched"] = True
                    jump["match_status"] = "matched_unique"
                    jump["matched_event_id"] = chosen["event_id"]
            elif len(compatible) > 1:
                jump["matched"] = False
                jump["match_status"] = "conflict_duplicate_events"
                conflicts.append({
                    "code": code,
                    "day": day,
                    "reason": "multiple_events_competing_for_single_jump",
                    "jump_index": jump["jump_index"],
                    "jump_kind": jump["kind"],
                    "expected_action_type": jump["expected_action_type"],
                    "competing_event_ids": [c["event_id"] for c in compatible],
                })
            elif len(compatible) == 1 and incompatible:
                jump["matched"] = False
                jump["match_status"] = "conflict_same_day_cross_type"
                conflicts.append({
                    "code": code,
                    "day": day,
                    "reason": "same_day_cross_type_events",
                    "jump_index": jump["jump_index"],
                    "jump_kind": jump["kind"],
                    "expected_action_type": jump["expected_action_type"],
                    "compatible_event_ids": [c["event_id"] for c in compatible],
                    "incompatible_events": [
                        {"event_id": c["event_id"], "action_type": c["canonical_type"], "reason": r}
                        for c, r in incompatible
                    ],
                })
            elif incompatible:
                primary_reason = incompatible[0][1]
                jump["matched"] = False
                jump["match_status"] = f"conflict_{primary_reason}"
                conflicts.append({
                    "code": code,
                    "day": day,
                    "reason": primary_reason,
                    "jump_index": jump["jump_index"],
                    "jump_kind": jump["kind"],
                    "expected_action_type": jump["expected_action_type"],
                    "incompatible_events": [
                        {"event_id": c["event_id"], "action_type": c["canonical_type"],
                         "effective_day": c["effective_day"], "reason": r}
                        for c, r in incompatible
                    ],
                })
            else:
                jump["matched"] = False
                jump["match_status"] = "unmatched_no_confirmed_event"

        if not jump["matched"]:
            unmatched_nav_jumps.append({
                "jump_index": jump["jump_index"],
                "code": code,
                "prev_day": jump["prev_day"],
                "day": day,
                "kind": jump["kind"],
                "expected_action_type": jump["expected_action_type"],
                "nav_ratio_mult": jump["nav_ratio_mult"],
                "implied_adj_pct": jump["implied_adj_pct"],
                "match_status": jump["match_status"],
            })
            if str(jump["match_status"]).startswith("conflict_"):
                note = (
                    f"净值跳变匹配冲突（{jump['match_status']}）：同日存在类型不兼容或重复争抢的已确认事件，"
                    "拒绝自动核销，须人工复核"
                )
            elif jump["kind"] == "split_ratio_jump":
                note = "累计净值/单位净值比值大幅跳变且无唯一匹配的拆并类已确认事件，疑似漏检拆分/合并"
            else:
                note = "累计净值与单位净值斜率残差异常跳变且无唯一匹配的分红类已确认事件，疑似漏检分红或折算"
            append_unexplained(
                code=code, prev_day=str(jump["prev_day"]), day=day,
                signal_type="nav_ratio_jump", nav_ratio_mult=float(jump["nav_ratio_mult"]),
                nav_implied_adj_pct=float(jump["implied_adj_pct"]), price_vs_cum_gap=None, shares_ratio=None,
                nav_action_signal=True, triage_category="unexplained_nav_action_jump",
                triage_note=note,
            )

    unmatched_events: list[dict[str, object]] = []
    for entry in confirmed_entries:
        if int(entry["event_index"]) not in used_event_indices:
            unmatched_events.append({
                "event_id": entry["event_id"],
                "code": entry["code"],
                "action_type": entry["canonical_type"] or entry["raw_action_type"],
                "kind": entry["kind"],
                "effective_day": entry["effective_day"],
                "record_day": entry["record_day"],
                "conversion_day": entry["conversion_day"],
                "ex_day": entry["ex_day"],
                "reason": (
                    "missing_effective_day" if not entry["effective_day"]
                    else "duplicate_or_conflicted" if entry["duplicate_key"]
                    else "no_unique_compatible_nav_jump"
                ),
            })

    # Channel 2: Secondary-market price vs cum_nav return divergence (1-to-1 typed event matching)
    used_price_event_indices: set[int] = set()
    if daily_rows:
        daily_by: dict[str, list[dict[str, object]]] = {}
        for row in daily_rows:
            daily_by.setdefault(str(row["code"]), []).append(row)
        for code, rows in sorted(daily_by.items()):
            rows = sorted(rows, key=lambda r: str(r["day"]))
            nmap = {str(r["day"]): r for r in nav_by.get(code, [])}
            code_events = [e for e in confirmed_entries if e["code"] == code and not e["duplicate_key"]]
            for prev_r, cur_r in zip(rows, rows[1:]):
                prev_day, cur_day = str(prev_r["day"]), str(cur_r["day"])
                np_r = nmap.get(prev_day)
                nc_r = nmap.get(cur_day)
                if not (np_r and nc_r):
                    continue
                p_close, c_close = float(prev_r["close"]), float(cur_r["close"])
                if p_close <= 0 or float(np_r["cum_nav"]) <= 0:
                    continue
                price_ret = c_close / p_close
                cum_ret = float(nc_r["cum_nav"]) / float(np_r["cum_nav"])
                div_gap = abs(price_ret / cum_ret - 1.0)
                if div_gap > price_gap_threshold:
                    price_matches = []
                    for ev in code_events:
                        if int(ev["event_index"]) in used_price_event_indices:
                            continue
                        if ev["canonical_type"] == "dividend":
                            if ev["ex_day"] == cur_day:
                                price_matches.append(ev)
                        elif ev["canonical_type"] == "split_or_merge":
                            if ev["ex_day"]:
                                if ev["ex_day"] == cur_day:
                                    price_matches.append(ev)
                            elif ev["resumption_day"]:
                                if ev["resumption_day"] == cur_day:
                                    price_matches.append(ev)
                            elif ev["conversion_day"] and prev_day == ev["conversion_day"] and cur_day > prev_day:
                                # Unstated ex-day split/consolidation: secondary price adjusts on the first
                                # trading session immediately after conversion_day; never infers ex_day.
                                price_matches.append(ev)
                    if len(price_matches) == 1:
                        used_price_event_indices.add(int(price_matches[0]["event_index"]))
                        continue
                    r_mult = (float(nc_r["cum_nav"]) / float(nc_r["unit_nav"])) / (
                        float(np_r["cum_nav"]) / float(np_r["unit_nav"])
                    )
                    has_nav_sig = (code, cur_day) in nav_jump_keys
                    append_unexplained(
                        code=code, prev_day=prev_day, day=cur_day,
                        signal_type="price_vs_nav_jump", nav_ratio_mult=r_mult,
                        nav_implied_adj_pct=None, price_vs_cum_gap=div_gap, shares_ratio=None,
                        nav_action_signal=has_nav_sig,
                        triage_category=("unexplained_nav_action_jump" if has_nav_sig
                                         else "secondary_price_nav_divergence_no_nav_jump"),
                        triage_note=("伴随净值比值异常，须排查漏检公司行动" if has_nav_sig
                                     else "累计/单位净值比值连续无断层（未见同步净值公司行动跳变），可能为二级市场涨跌停或折溢价波动，仅作待核线索，已核查邻近非标题公告"),
                    )

    # Channel 3: Exchange shares single-day ratio jump (1-to-1 split/merge-only matching)
    used_shares_event_indices: set[int] = set()
    if units_rows:
        units_by: dict[str, list[dict[str, object]]] = {}
        for row in units_rows:
            units_by.setdefault(str(row["code"]), []).append(row)
        for code, rows in sorted(units_by.items()):
            rows = sorted(rows, key=lambda r: str(r["day"]))
            nmap = {str(r["day"]): r for r in nav_by.get(code, [])}
            split_events = [
                e for e in confirmed_entries
                if e["code"] == code and e["canonical_type"] == "split_or_merge" and not e["duplicate_key"]
            ]
            for prev_r, cur_r in zip(rows, rows[1:]):
                prev_day, cur_day = str(prev_r["day"]), str(cur_r["day"])
                p_sh, c_sh = float(prev_r["shares"]), float(cur_r["shares"])
                if p_sh <= 0:
                    continue
                sr = c_sh / p_sh
                if sr > shares_ratio_high or sr < shares_ratio_low:
                    sr_dir = "split" if sr > 1.0 else "merge"
                    share_matches = [
                        ev for ev in split_events
                        if int(ev["event_index"]) not in used_shares_event_indices
                        and ev["effective_day"] == cur_day
                        and (ev["direction"] == "any" or ev["direction"] == sr_dir)
                    ]
                    if len(share_matches) == 1:
                        used_shares_event_indices.add(int(share_matches[0]["event_index"]))
                        continue
                    np_r = nmap.get(prev_day)
                    nc_r = nmap.get(cur_day)
                    r_mult = None
                    if np_r and nc_r:
                        r_mult = (float(nc_r["cum_nav"]) / float(nc_r["unit_nav"])) / (
                            float(np_r["cum_nav"]) / float(np_r["unit_nav"])
                        )
                    has_nav_sig = (code, cur_day) in nav_jump_keys
                    append_unexplained(
                        code=code, prev_day=prev_day, day=cur_day,
                        signal_type="shares_ratio_jump", nav_ratio_mult=r_mult,
                        nav_implied_adj_pct=None, price_vs_cum_gap=None, shares_ratio=sr,
                        nav_action_signal=has_nav_sig,
                        triage_category=("unexplained_nav_action_jump" if has_nav_sig
                                         else "shares_jump_no_nav_jump_pending_review"),
                        triage_note=("伴随净值比值异常，须排查漏检拆分/合并" if has_nav_sig
                                     else "累计/单位净值比值连续无断层，但无净值跳变不能直接证明份额变动原因（如申赎、数据修订或登记延迟等），仅作待核线索，已核查邻近非标题公告"),
                    )

    unexplained.sort(key=lambda r: (r["code"], r["day"], r["signal_type"]))
    nav_unexplained = sum(1 for r in nav_jumps if not r["matched"])
    summary = {
        "nav_jumps_total": len(nav_jumps),
        "nav_jumps_matched": sum(1 for r in nav_jumps if r["matched"]),
        "nav_jumps_unexplained": nav_unexplained,
        "confirmed_events_total": len(confirmed_entries),
        "confirmed_events_matched": len(used_event_indices),
        "confirmed_events_unmatched": len(unmatched_events),
        "unmatched_count": len(unmatched_nav_jumps) + len(unmatched_events),
        "conflict_count": len(conflicts),
        "duplicate_count": len(duplicates),
        "unmatched": {
            "nav_jumps": unmatched_nav_jumps,
            "events": unmatched_events,
        },
        "conflicts": conflicts,
        "duplicates": duplicates,
        "matching_rule": "one_to_one_unique_by_code_compatible_action_type_and_effective_date",
        "no_nav_jump_proves_shares_cause": False,
        "no_nav_jump_shares_note": "无净值跳变仅表明当日未见同步累计/单位净值比值断层，不能直接证明份额变动原因（如申赎、数据修订或登记延迟等），须保持待核线索。",
        "price_vs_nav_unexplained_no_nav_jump": sum(
            1 for r in unexplained if r["signal_type"] == "price_vs_nav_jump" and r["nav_action_signal"] == "false"
        ),
        "shares_ratio_unexplained_no_nav_jump": sum(
            1 for r in unexplained if r["signal_type"] == "shares_ratio_jump" and r["nav_action_signal"] == "false"
        ),
        "unexplained_total": len(unexplained),
        "thresholds": {
            "nav_residual_threshold": nav_residual_threshold,
            "split_ratio_threshold": split_ratio_threshold,
            "price_gap_threshold": price_gap_threshold,
            "shares_ratio_high": shares_ratio_high,
            "shares_ratio_low": shares_ratio_low,
        },
    }
    return nav_jumps, unexplained, summary


def audit_ex_date_boundaries(
    events: list[dict[str, object]],
    *,
    nav_rows: list[dict[str, object]] | None = None,
    daily_rows: list[dict[str, object]] | None = None,
) -> list[dict[str, object]]:
    """Build structured ex-date provenance audit for all split/consolidation events.

    Strictly separates statutory announcement dates from secondary-market price
    observations (which are marked `diagnostic_only=True, cannot_infer_ex_day=True`).
    """
    nav_by: dict[str, dict[str, dict[str, object]]] = {}
    for row in nav_rows or ():
        nav_by.setdefault(str(row["code"]), {})[str(row["day"])] = row
    daily_by: dict[str, dict[str, dict[str, object]]] = {}
    for row in daily_rows or ():
        daily_by.setdefault(str(row["code"]), {})[str(row["day"])] = row

    audits: list[dict[str, object]] = []
    for event in events:
        if event.get("action_type") != "split":
            continue
        code = str(event["code"])
        anchor = str(event.get("conversion_day") or event["record_day"])
        n_map = nav_by.get(code, {})
        d_map = daily_by.get(code, {})
        all_days = sorted(set(n_map) | set(d_map))
        window_obs = []
        if anchor in all_days:
            pos = all_days.index(anchor)
            for day in all_days[max(0, pos - 1): min(len(all_days), pos + 2)]:
                nr = n_map.get(day)
                dr = d_map.get(day)
                close_over_nav = None
                if nr and dr and float(nr["unit_nav"]) > 0:
                    close_over_nav = round(float(dr["close"]) / float(nr["unit_nav"]), 6)
                window_obs.append({
                    "day": day,
                    "open": dr["open"] if dr else None,
                    "close": dr["close"] if dr else None,
                    "unit_nav": nr["unit_nav"] if nr else None,
                    "cum_nav": nr["cum_nav"] if nr else None,
                    "close_over_unit_nav": close_over_nav,
                })
        audits.append({
            "code": code,
            "kind": event.get("kind"),
            "status": event.get("status"),
            "ratio": event.get("ratio"),
            "announcement_day": event.get("announcement_day"),
            "decision_day": event.get("decision_day"),
            "record_day": event.get("record_day"),
            "conversion_day": event.get("conversion_day"),
            "ex_day": event.get("ex_day"),
            "ex_date_status": event.get("ex_date_status"),
            "ex_date_basis": event.get("ex_date_basis"),
            "mentions_ex_word": bool(event.get("mentions_ex_word")),
            "suspended_day": event.get("suspended_day"),
            "resumption_day": event.get("resumption_day"),
            "documents": list(event.get("documents") or ()),
            "evidence_sha256": list(event.get("evidence_sha256") or ()),
            "secondary_market_diagnostic": {
                "diagnostic_only": True,
                "cannot_infer_ex_day": True,
                "observations": window_obs,
            },
        })
    return audits


def scan_security(root, code, listing, baseline, prior):
    from pypdf import PdfReader

    records, entries, bodies = read_census(root / code, code)
    ref_div, ref_split = parse_reference(bodies["fhsp"])
    start, end = max(history.START, listing), history.END
    per_type = {"dividend": [], "split": []}
    docs = []
    pdf_meta_by_sha: dict[str, dict[str, object]] = {}
    for day, title, url in records:
        if url not in entries:
            continue
        raw_pdf = bodies[url]
        sha = entries[url]["sha256"]
        pdf_meta_by_sha[sha] = extract_pdf_metadata(raw_pdf)
        text = "".join(page.extract_text() or "" for page in PdfReader(BytesIO(raw_pdf)).pages)
        checked(code in text, f"{code} 公告代码缺失")
        types = [k for k, terms in KEYWORDS.items() if any(term in title for term in terms)]
        checked(len(types) == 1, "公告分类有歧义")
        kind, = types
        if kind == "dividend":
            event = f.parse_dividend_announcement_text(text)
            checked(all(event.get(k) for k in ("record_day", "ex_day", "pay_day", "cash_per_share")),
                    f"{code} 分红字段不完整")
            checked(day == event["announcement_day"] and day <= event["record_day"] <= event["ex_day"]
                    <= event["pay_day"], "分红时序错误")
            if start <= event["ex_day"] <= end:
                per_type[kind].append(dict(
                    event, day=day, documents=[url], document_days=[day],
                    available_at=None, status="confirmed",
                    ex_date_status="explicit_in_announcement",
                    ex_date_basis="announcement_explicit_ex_dividend_day",
                ))
        else:
            docs.append(dict(parse_change(code, title, text), day=day, url=url))
    # Boundary events already settled before our start cannot be revived in-window.
    changes = resolve_changes([d for d in docs if d["day"] >= start or
                               max(d.get("conversion_day") or "", d.get("record_day") or "",
                                   d.get("ex_day") or "") >= start])
    per_type["split"] = [e for e in changes if start <= (e["conversion_day"] or e["record_day"]) <= end]
    dividends = [r for r in ref_div if start <= r["ex_day"] <= end]
    splits = [r for r in ref_split if start <= r["fhsp_date"] <= end]
    checked(f._matches_fhsp(per_type["dividend"], dividends, "dividend"), f"{code} 分红对照不一致")
    match_changes(per_type["split"], splits)
    results = []
    for kind, actions in per_type.items():
        previous = [r for r in baseline if r["code"] == code and r["action_type"] == kind]
        missing = []
        for event in actions:
            doc_shas = [entries[u]["sha256"] for u in event["documents"]]
            doc_received = [entries[u]["received_at"] for u in event["documents"]]
            doc_pdf_dates = [
                (pdf_meta_by_sha.get(s) or {}).get("creation_date") for s in doc_shas
                if (pdf_meta_by_sha.get(s) or {}).get("creation_date")
            ]
            event.update(
                code=code, action_type=kind, announcement_day=event["day"],
                evidence_sha256=doc_shas,
                document_received_at=doc_received,
                pdf_creation_dates_rejected=doc_pdf_dates,
            )
            if event["status"] == "cancelled":
                continue
            same_day = [r for r in previous if r["ex_day"] == event["ex_day"]]
            if same_day:
                old, = same_day
                checked(old["record_day"] == event["record_day"], "历史事件登记日冲突")
                if kind == "dividend":
                    checked(all(old[k] == event[k] for k in ("pay_day", "cash_per_share")), "分红数值冲突")
                else:
                    checked(old["split_ratio"] == event["ratio"], "历史拆分比例冲突")
                previous.remove(old)
            else:
                missing.append(event["record_day"])
        checked(not previous, f"{code} {kind} 旧包事件缺少本轮证明")
        windows = [(r["start_day"], r["end_day"]) for r in prior if r["code"] == code
                   and r["action_type"] == kind and r["status"] in {"confirmed_none", "events_found"}]
        results.append(dict(code=code, action_type=kind, start_day=start, end_day=end,
                            previous_gaps=interval_gaps(start, end, windows), extra_event_days=missing,
                            static_review="reconciled", available_at=None, pit_eligible=False,
                            confirmed=sum(a["status"] == "confirmed" for a in actions),
                            cancelled=sum(a["status"] == "cancelled" for a in actions)))
    pdf_count = sum(k.startswith("https://") for k in entries)
    return results, per_type["dividend"] + per_type["split"], len(records), pdf_count, records, entries, bodies, pdf_meta_by_sha


def nav_comparison(events, nav_rows):
    """Independent arithmetic diagnostic; never infer an ex-date or replace a ratio."""
    by_code = {}
    for row in nav_rows:
        dates = by_code.setdefault(row["code"], {})
        checked(row["day"] not in dates, "净值日期重复")
        dates[row["day"]] = row
    for event in events:
        if event["action_type"] != "split":
            continue
        day = event.get("conversion_day") or event["record_day"]
        dates = by_code[event["code"]]
        previous = max((d for d in dates if d < day), default=None)
        if not previous or day not in dates:
            event["nav_comparison"] = {"status": "missing"}
            continue
        before, after = dates[previous], dates[day]
        implied = (Decimal(str(before["unit_nav"])) * Decimal(str(after["cum_nav"]))
                   / (Decimal(str(after["unit_nav"])) * Decimal(str(before["cum_nav"]))))
        expected = Decimal(1) if event["status"] == "cancelled" else Decimal(str(event["ratio"]))
        event["nav_comparison"] = dict(previous_observation=previous, observation=day,
                                       implied=str(implied), absolute_diff=str(abs(expected - implied)))


def _write_csv(path: Path, columns: tuple[str, ...], rows: list[dict[str, object]]) -> dict[str, object]:
    buf = BytesIO()
    from io import StringIO
    sio = StringIO()
    writer = csv.DictWriter(sio, fieldnames=list(columns), lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({k: row.get(k, "") for k in columns})
    text = sio.getvalue()
    data = text.encode("utf-8")
    path.write_bytes(data)
    return {"path": path.name, "rows": len(text.splitlines()), "sha256": f.sha256_bytes(data)}


def _write_text_artifact(path: Path, text: str) -> dict[str, object]:
    data = text.encode("utf-8")
    path.write_bytes(data)
    return {"path": path.name, "rows": len(text.splitlines()), "sha256": f.sha256_bytes(data)}


def _archive_raw_bytes(raw_dir: Path, data: bytes, expected_sha: str) -> str:
    checked(f.sha256_bytes(data) == expected_sha, "归档原件摘要不符")
    raw_dir.mkdir(parents=True, exist_ok=True)
    target = raw_dir / expected_sha
    if not target.exists():
        with target.open("xb") as stream:
            stream.write(data)
    checked(f.sha256_file(target) == expected_sha, "写出原件摘要不符")
    return f"raw/{expected_sha}"


def _build_time_evidence_rows(
    *,
    dest: Path,
    archive: Path,
    events: list[dict[str, object]],
    coverage: list[dict[str, object]],
    entries_by_code: dict[str, dict[str, dict[str, object]]],
    bodies_by_code: dict[str, dict[str, bytes]],
    pdf_meta_by_sha: dict[str, dict[str, object]],
    mode: str = "public",
) -> list[dict[str, object]]:
    raw_dir = dest / "raw"
    te_rows: list[dict[str, object]] = []

    # 1. Per-document time evidence for every confirmed corporate action
    for event in sorted(events, key=lambda e: (str(e["code"]), str(e["announcement_day"]), str(e["action_type"]))):
        if event.get("status") != "confirmed":
            continue
        code = str(event["code"])
        action_type = str(event["action_type"])
        event_day = str(event.get("ex_day") or event.get("conversion_day") or event["record_day"])
        doc_urls = list(event.get("documents") or ())
        doc_days = list(event.get("document_days") or ([event["announcement_day"]] * len(doc_urls)))
        doc_shas = list(event.get("evidence_sha256") or ())
        for url, doc_day, sha in zip(doc_urls, doc_days, doc_shas):
            entry = entries_by_code[code][url]
            body = bodies_by_code[code][url]
            ev_path = _archive_raw_bytes(raw_dir, body, sha)
            ann_id = Path(url.split("?")[0]).stem or sha[:16]
            pdf_cdate = (pdf_meta_by_sha.get(sha) or {}).get("creation_date")
            reason = (
                "交易所公告索引与 PDF 正文仅载明公告日期(YYYY-MM-DD)，无精确发布时分秒；"
                "PDF 内部 CreationDate 仅作制稿审计留痕并明确拒绝作为发布时刻，历史 available_at 保持 null"
            )
            te_rows.append(build_action_time_evidence_row(
                dataset="actions",
                code=code,
                day=event_day,
                action_type=action_type,
                version_sha256=sha,
                source_url=url,
                evidence_path=ev_path,
                evidence_sha256=sha,
                retrieved_at=str(entry["received_at"]),
                published_at=str(doc_day),
                observed_at=None,
                time_kind="date_only",
                reason=reason,
                mode=mode,
                available_at=None,
                proof_basis="announcement_date_only",
                announcement_id=ann_id,
                pdf_creation_date_raw=str(pdf_cdate) if pdf_cdate else None,
                extra={
                    "year": int(event_day[:4]),
                    "event_status": "confirmed",
                    "action_kind": event.get("kind", action_type),
                    "announcement_day": str(doc_day),
                    "ex_date_status": event.get("ex_date_status"),
                },
            ))

    # 2. Per-(code, action_type) full-window coverage evidence (explicitly `unknown` for PIT)
    for cov in sorted(coverage, key=lambda r: (str(r["code"]), str(r["action_type"]))):
        code = str(cov["code"])
        action_type = str(cov["action_type"])
        manifest_bytes = (archive / code / "manifest.json").read_bytes()
        manifest_sha = f.sha256_bytes(manifest_bytes)
        ev_path = _archive_raw_bytes(raw_dir, manifest_bytes, manifest_sha)
        page1 = entries_by_code[code]["page-1"]
        te_rows.append(build_action_time_evidence_row(
            dataset="action_coverage",
            code=code,
            day=str(cov["end_day"]),
            action_type=action_type,
            version_sha256=manifest_sha,
            source_url=str(page1["source_url"]),
            evidence_path=ev_path,
            evidence_sha256=manifest_sha,
            retrieved_at=str(page1["received_at"]),
            published_at=None,
            observed_at=None,
            time_kind="unknown",
            reason="全窗口公告索引静态核验与净值比值反向核查无未解释断层，但无历史精确发布时刻，不得视为历史 PIT 可见",
            mode=mode,
            available_at=None,
            proof_basis="static_window_review_only",
            start_day=str(cov["start_day"]),
            end_day=str(cov["end_day"]),
        ))

    return te_rows


def _build_yearly_event_rows(events: list[dict[str, object]]) -> list[dict[str, object]]:
    rows = []
    for event in events:
        anchor = str(event.get("ex_day") or event.get("conversion_day") or event["record_day"])
        shas = list(event.get("evidence_sha256") or ())
        urls = list(event.get("documents") or ())
        pdf_dates = list(event.get("pdf_creation_dates_rejected") or ())
        rows.append({
            "year": anchor[:4],
            "code": event["code"],
            "action_type": event["action_type"],
            "kind": event.get("kind", event["action_type"]),
            "status": event["status"],
            "announcement_day": event["announcement_day"],
            "decision_day": event.get("decision_day") or event["announcement_day"],
            "record_day": event.get("record_day") or "",
            "conversion_day": event.get("conversion_day") or "",
            "ex_day": event.get("ex_day") or "",
            "ex_date_status": event.get("ex_date_status") or "",
            "ex_date_basis": event.get("ex_date_basis") or "",
            "suspended_day": event.get("suspended_day") or "",
            "resumption_day": event.get("resumption_day") or "",
            "cash_per_share": "" if event.get("cash_per_share") is None else str(event["cash_per_share"]),
            "ratio": "" if event.get("ratio") is None else str(event["ratio"]),
            "vendor_ratio": event.get("vendor_ratio") or "",
            "time_kind": "date_only",
            "published_at": event["announcement_day"],
            "available_at": "",
            "document_count": len(urls),
            "pdf_creation_dates_rejected": " | ".join(str(x) for x in pdf_dates),
            "primary_url": urls[0] if urls else "",
            "primary_sha256": shas[0] if shas else "",
        })
    rows.sort(key=lambda r: (r["year"], r["code"], r["announcement_day"], r["action_type"], r["status"]))
    return rows


def _render_source_review(
    *,
    summary: dict[str, object],
    ex_audits: list[dict[str, object]],
    time_kind_counts: dict[str, int],
    yearly_rows: list[dict[str, object]],
    reverse_summary: dict[str, object],
) -> str:
    by_year = Counter((r["year"], r["status"], r["kind"]) for r in yearly_rows)
    lines = [
        "# Q007 公司行动核查、反向跳变扫描与历史时间证据摘要",
        "",
        f"- 诊断标识：`diagnostic_only=true`，`ready_for_full_q007_backtest=false`。",
        f"- 标的与索引：{summary['matched_assets']} 只 ETF，公告索引 {summary['announcements']} 条，关键词核验 PDF {summary['pdf_count']} 份。",
        f"- 已确认事件：{json.dumps(summary['counts'], ensure_ascii=False)}；撤销计划：{summary['cancellations']} 笔；缺原文明确除权日：{summary['unconfirmed_ex_dates']} 笔。",
        f"- 反向跳变扫描（按代码、兼容行动类型与唯一有效日期一对一匹配）：净值比值/残差检出 {reverse_summary['nav_jumps_total']} 处，"
        f"唯一匹配 {reverse_summary['nav_jumps_matched']} 处，未解释净值跳变 {reverse_summary['nav_jumps_unexplained']} 处，"
        f"未配 {reverse_summary['unmatched_count']} / 冲突 {reverse_summary['conflict_count']} / 重复 {reverse_summary['duplicate_count']}；"
        f"二级市场价差/份额变动待核清单共 {reverse_summary['unexplained_total']} 条（见 `unexplained-jumps.csv`；"
        f"注意：无净值跳变仅表明当日未见同步净值比值断层，不能直接证明份额变动原因，非净值异常仅作待核线索）。",
        f"- 时间证据分布（`time-evidence.jsonl`）：`{json.dumps(time_kind_counts, ensure_ascii=False)}`；全部历史事件 `available_at=null`，严格拒绝公告日零点与 PDF `/CreationDate` 倒填。",
        "",
        "## 份额变更除权日证据边界",
        "",
        "| 代码 | 类型 | 状态 | 登记日 | 变更日 | 原文除权日 | 除权日状态 | 停牌日 | 复牌日 | 原文含除权字样 |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for item in ex_audits:
        lines.append(
            f"| {item['code']} | {item['kind']} | {item['status']} | {item['record_day'] or '-'} | "
            f"{item['conversion_day'] or '-'} | {item['ex_day'] or 'null'} | {item['ex_date_status']} | "
            f"{item['suspended_day'] or '-'} | {item['resumption_day'] or '-'} | {item['mentions_ex_word']} |"
        )
    lines.extend(["", "## 逐年事件分布", "", "| 年份 | 状态 | 类型 | 笔数 |", "|---|---|---|---:|"])
    for (yr, st, kd), cnt in sorted(by_year.items()):
        lines.append(f"| {yr} | {st} | {kd} | {cnt} |")
    lines.append("")
    return "\n".join(lines)


def run(archive: Path, source: Path, dest: Path, supplement_archive: Path | None = None):
    audit = history.audit
    for folder in (archive, source):
        checked(not dest.resolve().is_relative_to(folder.resolve()), "结果目录不能写入原件包")
    if supplement_archive is not None:
        checked(not dest.resolve().is_relative_to(supplement_archive.resolve()), "结果目录不能写入补证包")
    package = audit.verify_and_load_package("fund", source / "fund")
    errors = list(package.integrity_errors)
    audit._verify_raw_evidence(package, errors)
    checked(not errors and package.mode == "public" and not package.declared_failures, "第四轮基金包完整性失败")
    listing = {r["code"]: r["official_listing_date"] for r in package.files["metadata.jsonl"]}
    checked(set(listing) == set(history.CODES), "候选池不完整")

    daily_rows, units_rows = None, None
    market_dir = source / "market"
    if (market_dir / "manifest.json").is_file():
        m_pkg = audit.verify_and_load_package("market", market_dir)
        m_errs = list(m_pkg.integrity_errors)
        audit._verify_raw_evidence(m_pkg, m_errs)
        checked(not m_errs and m_pkg.mode == "public" and not m_pkg.declared_failures, "第四轮行情包完整性失败")
        daily_rows = m_pkg.files["daily.jsonl"]
        units_rows = m_pkg.files["units.jsonl"]

    supplement_info = verify_supplement_archive(supplement_archive) if supplement_archive is not None else None

    coverage, events, inputs, failures = [], [], [], []
    announcement_index: dict[str, list[tuple[str, str, str]]] = {}
    entries_by_code: dict[str, dict[str, dict[str, object]]] = {}
    bodies_by_code: dict[str, dict[str, bytes]] = {}
    pdf_meta_by_sha: dict[str, dict[str, object]] = {}

    for code in history.CODES:
        try:
            results, found, n, pdf, recs, entries, bodies, pdf_meta = scan_security(
                archive, code, listing[code], package.files["actions.jsonl"],
                package.files["action_coverage.jsonl"],
            )
            coverage.extend(results)
            events.extend(found)
            announcement_index[code] = recs
            entries_by_code[code] = entries
            bodies_by_code[code] = bodies
            pdf_meta_by_sha.update(pdf_meta)
            inputs.append(dict(code=code, announcements=n, pdf_count=pdf,
                               manifest_sha256=f.sha256_file(archive / code / "manifest.json")))
        except (OSError, KeyError, ValueError, TypeError, IndexError) as exc:
            failures.append({"code": code, "reason": str(exc)[:160]})

    nav_comparison(events, package.files["nav.jsonl"])
    _, unexplained_rows, reverse_summary = scan_unexplained_jumps(
        package.files["nav.jsonl"],
        events,
        daily_rows=daily_rows,
        units_rows=units_rows,
        announcement_index=announcement_index,
    )
    ex_audits = audit_ex_date_boundaries(
        events,
        nav_rows=package.files["nav.jsonl"],
        daily_rows=daily_rows,
    )

    dest.mkdir(parents=True, exist_ok=False)
    implemented = [e for e in events if e["status"] == "confirmed"]
    cancelled = [e for e in events if e["status"] == "cancelled"]
    te_rows = _build_time_evidence_rows(
        dest=dest,
        archive=archive,
        events=events,
        coverage=coverage,
        entries_by_code=entries_by_code,
        bodies_by_code=bodies_by_code,
        pdf_meta_by_sha=pdf_meta_by_sha,
        mode="public",
    )
    yearly_rows = _build_yearly_event_rows(events)
    time_kind_counts = dict(Counter(str(r["time_kind"]) for r in te_rows))

    summary = dict(
        diagnostic_only=True,
        ready_for_full_q007_backtest=False,
        scope=history.SCOPE,
        matched_assets=len(inputs),
        prior_manifest_sha256=f.sha256_file(source / "fund/manifest.json"),
        announcements=sum(r["announcements"] for r in inputs),
        matched_fields=len(coverage),
        prior_intervals_without_gap=sum(not r["previous_gaps"] for r in coverage),
        pdf_count=sum(r["pdf_count"] for r in inputs),
        counts=dict(Counter(event.get("kind", event["action_type"]) for event in events
                            if event["status"] == "confirmed")),
        cancellations=sum(e["status"] == "cancelled" for e in events),
        unconfirmed_ex_dates=sum(e["status"] == "confirmed" and not e.get("ex_day") for e in events),
        explicit_ex_dates=sum(e["status"] == "confirmed" and e.get("ex_date_status") == "explicit_in_announcement"
                              for e in events),
        additional_events=sum(len(row["extra_event_days"]) for row in coverage),
        reverse_scan=reverse_summary,
        time_evidence={
            "total_rows": len(te_rows),
            "time_kind_counts": time_kind_counts,
            "available_at_non_null": sum(1 for r in te_rows if r.get("available_at") is not None),
            "pdf_creation_dates_rejected": sum(1 for r in te_rows if r.get("pdf_creation_date_rejected_as_pub")),
        },
    )
    if supplement_info is not None:
        summary["supplement_archive"] = {
            "manifest_sha256": supplement_info["manifest_sha256"],
            "entries_verified": supplement_info["entries_verified"],
        }

    files = [audit.write_jsonl(dest / name, rows) for name, rows in (
        ("coverage.jsonl", coverage),
        ("events.jsonl", implemented),
        ("cancelled.jsonl", cancelled),
        ("inputs.jsonl", inputs),
        ("time-evidence.jsonl", te_rows),
    )]
    files.append(_write_csv(dest / "unexplained-jumps.csv", UNEXPLAINED_JUMP_COLUMNS, unexplained_rows))
    files.append(_write_csv(dest / "yearly-event-evidence.csv", YEARLY_EVENT_COLUMNS, yearly_rows))
    files.append(_write_text_artifact(
        dest / "ex-date-audit.json",
        json.dumps({"diagnostic_only": True, "ready_for_full_q007_backtest": False,
                    "events": ex_audits}, ensure_ascii=False, indent=2) + "\n",
    ))
    files.append(_write_text_artifact(
        dest / "source-review.md",
        _render_source_review(
            summary=summary,
            ex_audits=ex_audits,
            time_kind_counts=time_kind_counts,
            yearly_rows=yearly_rows,
            reverse_summary=reverse_summary,
        ),
    ))
    audit.write_manifest(dest, mode="public", scope=history.SCOPE, files=files, failures=failures, extra=summary)
    checked(not failures, f"公告复核未通过 {failures}")
    f.validate_time_evidence_bundle(dest)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--fetch-public", action="store_true")
    parser.add_argument("--fetch-supplement", type=Path, default=None,
                        help="Opt-in read-only public deep-dive archive dir for 510500/512100")
    parser.add_argument("--supplement-archive", type=Path, default=None,
                        help="Offline verified deep-dive supplement archive dir")
    parser.add_argument("--direct", action="store_true", help="Only for these public endpoints")
    parser.add_argument("--history-dir", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args()
    if args.fetch_public:
        checked(not args.archive.resolve().is_relative_to(args.history_dir.resolve()), "归档不得写入上游包")
        collect(args.archive, direct=args.direct)
    if args.fetch_supplement is not None:
        checked(not args.fetch_supplement.resolve().is_relative_to(args.archive.resolve()),
                "补证归档不得写入既有第五轮原件目录")
        checked(not args.fetch_supplement.resolve().is_relative_to(args.history_dir.resolve()),
                "补证归档不得写入上游历史目录")
        collect_supplement(args.fetch_supplement, direct=args.direct)
    supp = args.supplement_archive or args.fetch_supplement
    print(json.dumps(run(args.archive, args.history_dir, args.out_dir, supplement_archive=supp), ensure_ascii=False))


if __name__ == "__main__":
    main()

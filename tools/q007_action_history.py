"""Q007 public disclosure census. Offline by default, never grants PIT admission."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal
import json
from pathlib import Path
import re
import time

from tools import q007_fund_evidence as f
from tools import q007_history_diagnostic as history

# Allow notices before the first ex-date and results after the last session.
LEFT, RIGHT = "2021-10-01", "2026-12-29"
SZ_API = "https://www.szse.cn/api/disc/announcement/annList"
SZ_PAGE = "https://www.szse.cn/disclosure/fund/notice/index.html"
KEYWORDS = {"dividend": ("分红", "收益分配", "派息", "除息"),
            "split": ("拆分", "合并", "折算", "份额转换", "除权")}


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
                print(code, len(records), "announcements", len(entries)-len(pages)-1, "PDF", flush=True)
            except Exception as exc:
                failures.append([code, type(exc).__name__, str(exc)[:110]])
                print(failures[-1], flush=True)
        checked(not failures, f"采集未齐 {len(failures)} 只，保留成功包")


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
                    conversion_day=f.parse_chinese_date(match[2]))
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
    ex = day_after(text, "拆分除权日[：:]")
    resumed = day_after(text, r"本基金(?=20\d+年\d+月\d+日起恢复二级市场交易)")
    suspended = day_after(text, r"份额合并日（(?=20\d+年\d+月\d+日），本基金停牌)")
    return dict(role=role, kind=kind, record_day=record, conversion_day=conversion,
                ratio=ratio, ex_day=ex, suspended_day=suspended, resumption_day=resumed)


def resolve_changes(documents):
    """Resolve a chronological sequence; a reminder never creates a new action."""
    active = None
    events = []
    for notice in sorted(documents, key=lambda n: n["day"]):
        role = notice["role"]
        if role == "plan":
            checked(not active and notice.get("record_day") and notice["day"] <= notice["record_day"],
                    "计划重叠、登记日缺失或晚于登记日才公告")
            active = dict(notice, documents=[notice["url"]])
            continue
        checked(active and notice["kind"] == active["kind"] and notice["day"] >= active["day"],
                "后续文件与原计划不符")
        checked(any(notice.get(k) and notice[k] == active.get(k) for k in ("record_day", "conversion_day")),
                "后续文件未绑定原登记日或变更日")
        for key in ("ratio", "record_day", "conversion_day", "ex_day", "resumption_day", "suspended_day"):
            if notice.get(key) is not None:
                checked(active.get(key) in (None, notice[key]), f"变更冲突 {key}")
                active[key] = notice[key]
        active["documents"].append(notice["url"])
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
        else:
            checked(when <= notice["day"], "实施结果早于份额变更")
        active.update(status="cancelled" if role == "cancel" else "confirmed",
                      decision_day=notice["day"], available_at=None)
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


def scan_security(root, code, listing, baseline, prior):
    from io import BytesIO
    from pypdf import PdfReader

    records, entries, bodies = read_census(root / code, code)
    ref_div, ref_split = parse_reference(bodies["fhsp"])
    start, end = max(history.START, listing), history.END
    per_type = {"dividend": [], "split": []}
    docs = []
    for day, title, url in records:
        if url not in entries:
            continue
        text = "".join(page.extract_text() for page in PdfReader(BytesIO(bodies[url])).pages)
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
                per_type[kind].append(dict(event, day=day, documents=[url], available_at=None, status="confirmed"))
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
            event.update(code=code, action_type=kind, announcement_day=event["day"],
                         evidence_sha256=[entries[u]["sha256"] for u in event["documents"]])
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
    return results, per_type["dividend"] + per_type["split"], len(records), pdf_count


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


def run(archive: Path, source: Path, dest: Path):
    audit = history.audit
    for folder in (archive, source):
        checked(not dest.resolve().is_relative_to(folder.resolve()), "结果目录不能写入原件包")
    package = audit.verify_and_load_package("fund", source / "fund")
    errors = list(package.integrity_errors)
    audit._verify_raw_evidence(package, errors)
    checked(not errors and package.mode == "public" and not package.declared_failures, "第四轮基金包完整性失败")
    listing = {r["code"]: r["official_listing_date"] for r in package.files["metadata.jsonl"]}
    checked(set(listing) == set(history.CODES), "候选池不完整")
    coverage, events, inputs, failures = [], [], [], []
    for code in history.CODES:
        try:
            results, found, n, pdf = scan_security(archive, code, listing[code], package.files["actions.jsonl"],
                                                    package.files["action_coverage.jsonl"])
            coverage.extend(results)
            events.extend(found)
            inputs.append(dict(code=code, announcements=n, pdf_count=pdf,
                               manifest_sha256=f.sha256_file(archive / code / "manifest.json")))
        except (OSError, KeyError, ValueError, TypeError, IndexError) as exc:
            failures.append({"code": code, "reason": str(exc)[:160]})
    nav_comparison(events, package.files["nav.jsonl"])
    dest.mkdir(parents=True, exist_ok=False)
    implemented = [e for e in events if e["status"] == "confirmed"]
    cancelled = [e for e in events if e["status"] == "cancelled"]
    files = [audit.write_jsonl(dest / name, rows) for name, rows in (
        ("coverage.jsonl", coverage), ("events.jsonl", implemented),
        ("cancelled.jsonl", cancelled), ("inputs.jsonl", inputs))]
    summary = dict(diagnostic_only=True, ready_for_full_q007_backtest=False,
                   scope=history.SCOPE, matched_assets=len(inputs), prior_manifest_sha256=f.sha256_file(
                       source / "fund/manifest.json"), announcements=sum(r["announcements"] for r in inputs),
                   matched_fields=len(coverage), prior_intervals_without_gap=sum(not r["previous_gaps"] for r in coverage),
                   pdf_count=sum(r["pdf_count"] for r in inputs),
                   counts=dict(Counter(event.get("kind", event["action_type"]) for event in events
                                       if event["status"] == "confirmed")),
                   cancellations=sum(e["status"] == "cancelled" for e in events),
                   unconfirmed_ex_dates=sum(e["status"] == "confirmed" and not e.get("ex_day") for e in events),
                   additional_events=sum(len(row["extra_event_days"]) for row in coverage))
    audit.write_manifest(dest, mode="public", scope=history.SCOPE, files=files, failures=failures, extra=summary)
    checked(not failures, f"公告复核未通过 {failures}")
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--fetch-public", action="store_true")
    parser.add_argument("--direct", action="store_true", help="Only for these public endpoints")
    parser.add_argument("--history-dir", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args()
    if args.fetch_public:
        checked(not args.archive.resolve().is_relative_to(args.history_dir.resolve()), "归档不得写入上游包")
        collect(args.archive, direct=args.direct)
    print(json.dumps(run(args.archive, args.history_dir, args.out_dir), ensure_ascii=False))


if __name__ == "__main__":
    main()

"""Official stability policy, separate from named ETF trades."""
import hashlib
import json
import re
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date, datetime, timedelta
from urllib.parse import urljoin, urlsplit

import requests

from .core import local_now
from .calendar import TradingCalendar
from .notices import canonical_url, get_html, parse_date
from . import rolling_units as units


GOV_NEWS = "https://www.gov.cn/yaowen/liebiao/YAOWENLIEBIAO.json"
GOV_POLICY = "https://www.gov.cn/zhengce/zuixin/ZUIXINZHENGCE.json"
CSRC = "https://www.csrc.gov.cn/searchList/a1a078ee0bc54721ab6b148884c784a8"
CSRC_HOME = "https://www.csrc.gov.cn/"
PBC_NEWS = "https://www.pbc.gov.cn/goutongjiaoliu/113456/113469/index.html"
PBC_OMO = "https://www.pbc.gov.cn/zhengcehuobisi/125207/125213/125431/125475/index.html"
SOURCES = {"国常会": GOV_NEWS, "国务院政策": GOV_POLICY, "证监会要闻": CSRC,
           "央行新闻": PBC_NEWS, "央行公开市场": PBC_OMO}
BODY = {"www.gov.cn": "#UCAP-CONTENT, .pages_content",
        "www.csrc.gov.cn": ".detail-news", "www.pbc.gov.cn": "#zoom"}
ARTICLE = re.compile(r"/(?:content_\d+\.htm|c\d+/content\.shtml|20\d{12,}/index\.html)$")
SUBJECT = re.compile(r"中央汇金|中国证金|中国诚通|中国国新|证券基金保险公司")
MEASURE = re.compile(r"(?:优化|健全|完善|发挥).{0,25}平准基金.{0,8}(?:功能|作用)|"
                     r"(?:设立|创设|扩容|上调|增加|扩大|实施|继续实施|用好用足).{0,24}"
                     r"(?:互换便利|增持再贷款|回购增持再贷款|结构性货币政策工具)")
TITLE = re.compile(r"国务院常务会议|资本市场|稳市|金融稳定|公开市场业务交易公告|互换便利|增持再贷款|平准基金")
BOND_SWAP_EXCLUDE = re.compile(r"(?:债市|债券市场|非银(?:机构)?大额赎回).{0,16}互换便利")
EQUITY_SWAP_EXPLICIT = re.compile(r"证券[、,，\s]*基金[、,，\s]*保险公司互换便利|SFISF")


def fetch_json(url, params=None):
    response = requests.get(url, params=params, timeout=(5, 8), allow_redirects=False)
    if response.status_code != 200:
        raise ValueError(f"列表 HTTP {response.status_code}")
    return response.json()


def read_listing(url, since, limit):
    incomplete = False
    if url in (GOV_NEWS, GOV_POLICY):
        items = [(x["URL"], x["TITLE"], x["DOCRELPUBTIME"]) for x in fetch_json(url)]
        pages = [(items[:limit * 20], len(items) > limit * 20)]
    elif url == CSRC:
        pages = []
        for page in range(1, limit + 1):
            try:
                data = fetch_json(url, {"_isAgg": "true", "_isJson": "true", "_pageSize": 18,
                                        "_template": "index", "_rangeTimeGte": "", "_channelName": "",
                                        "page": page})["data"]
            except (requests.RequestException, ValueError, KeyError, TypeError):
                incomplete = True
                if not pages:
                    home = get_html(CSRC_HOME)
                    rows = [(a["href"], a.get_text(" ", strip=True),
                             parse_date(a.parent.get_text(" ", strip=True)))
                            for a in home.select('a[href*="/csrc/c100028/c"][href$="/content.shtml"]')]
                    pages.append((rows, True))
                break
            rows = [(x["url"], x["title"], x.get("publishedTimeStr"))
                    for x in data["results"]]
            has_more = page * 18 < int(data["total"])
            pages.append((rows, has_more))
            if not has_more or any(parse_date(str(d)) and parse_date(str(d))[:10] < str(since)
                                   for _, _, d in rows):
                break
    else:
        pages = []
        for page in range(limit):
            page_url = url if page == 0 else url.replace("index.html", f"index{page + 1}.html")
            try:
                soup = get_html(page_url)
            except (requests.RequestException, ValueError):
                if not pages:
                    raise
                incomplete = True
                break
            rows = [(a["href"], a.get_text(" ", strip=True),
                     parse_date(a.parent.parent.get_text(" ", strip=True)))
                    for a in soup.select(".newslist_style a[href]")]
            if not rows and page:
                break
            has_more = len(rows) >= 15
            pages.append((rows, has_more))
            if not has_more or any(d and d[:10] < str(since) for _, _, d in rows):
                break
    entries = []
    reached = False
    more = False
    for rows, more in pages:
        for raw, title, value in rows:
            published = parse_date(str(value))
            target = canonical_url(url, raw)
            if published and published[:10] < str(since):
                reached = True
                continue
            if target and ARTICLE.search(urlsplit(target).path):
                entries.append((target, title, published))
    if not entries and not reached:
        raise ValueError("栏目没有可识别条目")
    return list(dict.fromkeys(entries)), incomplete or (more and not reached)


def official_article(url, title="", listed=None):
    soup = get_html(url)
    host = urlsplit(url).hostname
    node = soup.select_one(BODY[host])
    if node is None:
        raise ValueError("正文缺失")
    body = [p.get_text(" ", strip=True) for p in node.select("p") if p.get_text(strip=True)]
    if not body:
        raise ValueError("正文为空")
    meta = {m.get("name", "").lower(): m.get("content", "") for m in soup.select("meta[content]")}
    heading = soup.select_one("h1, .article_title")
    title = meta.get("articletitle") or (heading.get_text(" ", strip=True) if heading else title)
    field = soup.select_one(".pages-date, .time, .detail-time")
    published = parse_date(meta.get("pubdate", "")) or (parse_date(field.get_text(" ", strip=True)) if field else None)
    if listed and (not published or published == listed[:10]):
        published = listed
    links = []
    for a in node.select("a[href]"):
        if not re.search(r"原文|转载|转自|来源", a.parent.get_text(" ", strip=True)):
            continue
        linked = urljoin(url, a["href"])
        if urlsplit(linked).hostname in BODY and ARTICLE.search(urlsplit(linked).path):
            links.append(canonical_url(linked, linked))
    return dict(url=url, title=title, published=published, seen=local_now().isoformat(),
                body=body, links=links)


def classify(article):
    body = "\n".join(article["body"])
    heading = article["title"]
    host = urlsplit(article["url"]).hostname
    meeting = bool(re.search(r"主持召开国务院常务会议", normalized(body[:420])))
    implementation = host == "www.csrc.gov.cn" and bool(
        re.search(r"证监会.{0,30}(?:召开|传达学习贯彻)", normalized(body[:420])))
    evidence = ""
    subjects = []
    kind = "政策部署"
    issuer = {"www.gov.cn": "国务院", "www.csrc.gov.cn": "证监会",
              "www.pbc.gov.cn": "中国人民银行"}[host]
    if host == "www.pbc.gov.cn" and "公开市场业务交易公告" in heading:
        match = re.search(r"开展了\d+(?:\.\d+)?亿元[^。\n]{0,25}(?:逆回购|买断式逆回购)操作", body)
        if match:
            kind, evidence, subjects = "已实施流动性操作", match[0], ["中国人民银行"]
    if not evidence:
        for sentence in re.split(r"[。！？\n]+", body):
            subject = SUBJECT.search(sentence)
            measure = MEASURE.search(sentence)
            if not (subject and measure) or re.search(r"市场人士|分析师|据传|预计将", sentence):
                continue
            if (
                "互换便利" in measure[0]
                and (BOND_SWAP_EXCLUDE.search(sentence) or BOND_SWAP_EXCLUDE.search(heading))
                and not EQUITY_SWAP_EXPLICIT.search(sentence)
            ):
                continue
            subjects = list(dict.fromkeys(SUBJECT.findall(sentence)))
            evidence = measure[0]
            break
    if not evidence or not article["published"]:
        return None
    if meeting and not implementation:
        issuer = "国务院"
    if implementation:
        # This is a separate meeting. The quoted State Council instruction is background.
        extra = re.search(r"用好用足两项结构性货币政策工具", body)
        if not extra:
            return None
        evidence, kind = extra[0], "落实进展"
        subjects = ["证监会", *subjects]
    published = date.fromisoformat(article["published"][:10])
    day = published
    trigger = (r"(\d{1,2})月(\d{1,2})日[^。\n]{0,60}?(?:召开|开展了)"
               if meeting or implementation or kind == "已实施流动性操作" else None)
    match = re.search(trigger, body[:500]) if trigger else None
    if match:
        packed = tuple(map(int, match.groups()))
        candidate_year = published.year - (packed > (published.month, published.day))
        day = date(candidate_year, *packed)
    return dict(article, issuer=issuer, kind=kind, day=str(day), subjects=subjects, measure=evidence,
                evidence=evidence[:90])


def normalized(text):
    text = re.sub(r"新华社[^。\n]{0,18}电|国务院总理(?=李强)", "", text)
    return re.sub(r"[^\w]", "", text)


def same_event(left, right):
    if left["url"] == right["url"]:
        return True
    if any(left[k] != right[k] for k in ("issuer", "day", "kind")):
        return False
    if left["url"] in right["links"] or right["url"] in left["links"]:
        return True
    a, b = ({normalized(p) for p in x["body"] if len(normalized(p)) >= 60} for x in (left, right))
    if a and a == b:
        return True
    # Treat a verified excerpt of the originating State Council release as a republication.
    origin, copy = (left, right) if urlsplit(left["url"]).hostname == "www.gov.cn" else (right, left)
    if origin["issuer"] != "国务院" or urlsplit(origin["url"]).hostname != "www.gov.cn":
        return False
    origin_text = normalized("\n".join(origin["body"]))
    excerpt = [normalized(p) for p in copy["body"] if len(normalized(p)) >= 60
               and "主持召开国务院常务会议" not in normalized(p)]
    return bool(excerpt and sum(map(len, excerpt)) >= 120 and all(p in origin_text for p in excerpt))


def entries(db):
    return [(key.rsplit(":", 1)[1], json.loads(value)) for key, value in
            db.execute("SELECT key,value FROM metadata WHERE key LIKE 'stability-event:%' ORDER BY key")]


def save(db, event):
    for key, copies in entries(db):
        if any(same_event(item, event) for item in copies):
            if not any(item["url"] == event["url"] for item in copies):
                db.execute("UPDATE metadata SET value=? WHERE key=?",
                           (json.dumps([*copies, event], ensure_ascii=False), f"stability-event:{key}"))
            return key
    key = hashlib.sha256(event["url"].encode()).hexdigest()[:16]
    db.execute("INSERT INTO metadata VALUES (?,?)",
               (f"stability-event:{key}", json.dumps([event], ensure_ascii=False)))
    return key


def collect(db, now, lookback, limit, *, through=None):
    through = through or now.date()
    since = through - timedelta(days=lookback)
    known = {item["url"] for _, copies in entries(db) for item in copies}

    def scan(item):
        name, url = item
        problems, parsed, events = [], [], []
        try:
            listing, limited = read_listing(url, since, limit)
            if limited:
                problems.append("分页未覆盖完整回溯")
        except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
            return name, [], [], [f"列表 {type(exc).__name__}"]
        candidates = [(target, title, when) for target, title, when in listing
                      if (not when or when[:10] <= str(through))
                      and TITLE.search(title) and target not in known]
        if not candidates and not db_status.get(name):
            candidates = [(target, title, when) for target, title, when in listing
                          if when and when[:10] <= str(through)][:1]
        for target, title, when in candidates:
            try:
                item = official_article(target, title, when)
                event = classify(item)
                parsed.append(event or item)
                if event and since <= date.fromisoformat(event["published"][:10]) <= through:
                    events.append(event)
            except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
                problems.append(f"正文 {type(exc).__name__} {target}")
        return name, parsed, events, problems

    db_status = {key.split(":", 1)[1]: value for key, value in db.execute(
        "SELECT key,value FROM metadata WHERE key LIKE 'stability-source:%'")}
    errors = []
    with ThreadPoolExecutor(max_workers=len(SOURCES)) as pool:
        results = list(pool.map(scan, SOURCES.items()))
    with db:
        db.execute("BEGIN IMMEDIATE")
        for name, parsed, events, problems in results:
            errors.extend(f"{name} {problem}" for problem in problems)
            if parsed:
                example = (events or parsed)[0]
                db.execute("INSERT OR REPLACE INTO metadata VALUES (?,?)",
                           (f"stability-source:{name}", json.dumps({
                               "checked": local_now().isoformat(), "list": SOURCES[name],
                               "url": example["url"], "title": example["title"],
                               "kind": example.get("kind", "未判定为政策")}, ensure_ascii=False)))
            for event in events:
                save(db, event)
    return errors


def available(item, cutoff, reconstruct=False):
    published = item["published"]
    if not published or published[:10] > str(cutoff.date()):
        return False
    if len(published) > 10:
        return datetime.fromisoformat(published) <= cutoff and (
            reconstruct or datetime.fromisoformat(item["seen"]) <= cutoff)
    return datetime.fromisoformat(item["seen"]) <= cutoff


def observation_day(calendar, day):
    while not calendar.is_open(day):
        day += timedelta(days=1)
    return day


def comparison(records, samples, calendar, day):
    prior = calendar.previous(day, 1)[0]
    return {index: units.compare(records, samples, index, prior, day) for index in units.INDEXES}


def comparison_archive(records, samples, calendar, day, daily):
    result = [f"1日｜{calendar.previous(day, 1)[0]} → {day}"]
    for summary, detail, _, _ in daily.values():
        result.extend([summary, *detail])
    if not any(d == str(day) for d, _ in records):
        return result
    history = calendar.previous(day, max(units.HORIZONS))
    for horizon in units.HORIZONS[1:]:
        start = history[horizon - 1]
        result.append(f"{horizon}日｜{start} → {day}")
        for index in units.INDEXES:
            summary, detail, _, _ = units.compare(records, samples, index, start, day)
            result.extend([summary, *detail])
    return result


def briefing(db, calendar, cutoff, *, mode=None, event_day=None, reconstruct=False, emitted=None):
    """Return first-screen lines, archive detail, and idempotent lifecycle markers."""
    if emitted is None:
        emitted = set()
    if mode:
        emitted = {row[0] for row in db.execute("SELECT key FROM metadata WHERE key LIKE ?",
                                               (f"stability-report:{mode}:%",))}
    records = units.visible_units(db, cutoff)
    samples = units.registry()
    lines, archive, markers = [], [], []
    recent = cutoff.date() - timedelta(days=calendar.settings.notice_days)
    active = []
    detailed_days = set()
    first_screen_days = set()
    for key, copies in entries(db):
        visible = [x for x in copies if available(x, cutoff, reconstruct)]
        if not visible:
            continue
        event = min(visible, key=lambda x: (urlsplit(x["url"]).hostname != "www.gov.cn", x["published"]))
        event_date = date.fromisoformat(event["day"])
        if (event_day and event_date != event_day) or (not event_day and event_date < recent):
            continue
        active.append((event["published"], key, event, visible))
    for _, key, event, copies in sorted(active):
        day = date.fromisoformat(event["day"])
        subject = "、".join(event["subjects"])
        prefix = f"stability-report:{mode or 'preview'}:{key}:"
        origin = event["url"]
        sources = "；".join(x["url"] for x in copies if x["url"] != origin)
        citation = (f"• {key}｜{event['kind']}｜{event['issuer']}｜{subject}｜{day}｜"
                    f"发布 {event['published']}｜首次采集 {min(x['seen'] for x in copies)} · {origin}")
        if event["kind"] == "已实施流动性操作":
            if prefix + "policy" not in emitted:
                archive.extend([citation, f"  摘录：{event['evidence']}"])
                markers.append(prefix + "policy")
            continue
        observed = observation_day(calendar, day)
        scoped = units.eligible(samples, observed, cutoff)
        compared = comparison(records, scoped, calendar, observed)
        prior = calendar.previous(observed, 1)[0]
        arrived = {index for index in units.INDEXES if
                   (roster := [s for s in scoped if s["index"] == index])
                   and all((str(when), s["code"]) in records for s in roster for when in (prior, observed))}
        fresh = [index for index in units.INDEXES if index in arrived and prefix + index not in emitted]
        if not fresh and prefix + "policy" in emitted:
            continue
        markers.extend([prefix + "policy", *(prefix + index for index in fresh)])
        update = bool(fresh and prefix + "policy" in emitted)
        heading = "份额更新" if update else event["kind"]
        lines.append(f"{heading}｜{event['issuer']} {day}：{event['measure']}")
        match = "同日" if day == observed else f"下一交易日 {observed}"
        focal = fresh[0] if fresh else "沪深300"
        score, _, valid, _ = compared[focal]
        if fresh and observed not in first_screen_days:
            rises = sum(x > 0 for x in valid["named"])
            lines.append(f"份额｜{match}{focal}历史实名 {rises}/{len(valid['named'])} 有效样本扩份"
                         if valid["named"] else f"份额｜{match}{focal}实名组无有效样本")
            lines.append(f"同指数对照｜{score}｜申赎方未知")
        elif not fresh:
            visible_end = any((str(observed), s["code"]) in records for s in scoped)
            status = "已公布部分，起止数据或可比样本尚未齐" if visible_end else "份额待公布或采集"
            lines.append(f"份额｜政策已发布，{match}{status}")
            status = score if visible_end else "暂不可比"
            lines.append(f"同指数对照｜{status}｜申赎方未知")
        first_screen_days.add(observed)
        archive.extend([citation, f"  摘录：{event['evidence']}"])
        if sources:
            archive.append(f"  转载：{sources}")
        if event["kind"] == "落实进展" and "国务院常务会议" in event["title"]:
            parent = next((other_key for _, other_key, other, _ in active
                           if other["issuer"] == "国务院" and other["day"] == event["day"]
                           and "国务院常务会议" in other["title"]), None)
            if parent:
                archive.append(f"  关联国常会政策 {parent}")
        archive.append(f"  份额观察日 {observed}｜起始 {prior}")
        if observed not in detailed_days:
            archive.extend(comparison_archive(records, scoped, calendar, observed, compared))
            detailed_days.add(observed)
    if not lines:
        ends = [date.fromisoformat(d) for d, _ in records if not event_day or d <= str(event_day)]
        if ends:
            latest = max(ends)
            lines.append(f"最近份额线索｜{latest}｜ETF总份额变化，申赎方未知")
            scoped = units.eligible(samples, latest, cutoff)
            compared = comparison(records, scoped, calendar, latest)
            for result, _, _, _ in compared.values():
                lines.append(result)
            archive.extend(comparison_archive(records, scoped, calendar, latest, compared))
    if lines:
        lines.insert(0, "稳市踪迹")
    if archive:
        archive.insert(0, "稳市证据归档")
    return lines, archive, markers


def mark_reported(db, markers, cutoff):
    db.executemany("INSERT OR IGNORE INTO metadata VALUES (?,?)",
                   ((marker, cutoff.isoformat()) for marker in markers))


def export_snapshot(db, path, errors):
    rows = db.execute("""SELECT key,value FROM metadata WHERE key LIKE 'stability-event:%'
                      OR key LIKE 'stability-source:%' OR key LIKE 'etf-units:%'
                      OR key LIKE 'etf-unit-check:%' ORDER BY key""")
    data = {"captured": local_now().isoformat(), "coverage": errors, "records": [list(row) for row in rows]}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def preview(db, settings, cutoff, *, event_day=None, previous=None, reconstruct=False, snapshot=None):
    if cutoff.tzinfo or (previous and (previous.tzinfo or previous >= cutoff)):
        raise ValueError("截止时间须为北京时间，上一时点须早于本期")
    if snapshot:
        data = json.loads(snapshot.read_text(encoding="utf-8"))
        with closing(sqlite3.connect(":memory:")) as isolated:
            isolated.executescript("CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT);"
                                   "CREATE TABLE trade_days (day TEXT PRIMARY KEY);")
            isolated.executemany("INSERT INTO metadata VALUES (?,?)", data["records"])
            text = preview(isolated, settings, cutoff, event_day=event_day, previous=previous,
                           reconstruct=reconstruct)
        coverage = "、".join(data["coverage"]) or "本次补采无来源错误"
        return text + f"\n证据包采集截至 {data['captured']}（北京时间）。\n\n补采覆盖｜{coverage}\n"
    calendar = TradingCalendar(db, settings)
    emitted = set()
    if previous:
        emitted.update(briefing(db, calendar, previous, event_day=event_day, reconstruct=reconstruct)[2])
    first, archive, _ = briefing(db, calendar, cutoff, event_day=event_day,
                                  reconstruct=reconstruct, emitted=emitted)
    view = ("事后重建｜政策采用官网明确发布时间，份额采用实际首次采集时间"
            if reconstruct else "时点回放｜仅显示截止前已采集且已公开的证据")
    title = f"# 稳市简报｜{event_day or cutoff.date()}"
    sections = [title, f"北京时间截止 {cutoff.isoformat(sep=' ', timespec='seconds')}。{view}。"]
    sections.append("  \n".join(first) if first else "截至本期无可见的稳市政策或交易所份额线索。")
    if archive:
        sections.append("  \n".join(archive))
    sections.append("交易所统计的是 ETF 总份额，持有人之间的二级市场换手可能不改变总份额。")
    return "\n\n".join(sections) + "\n"

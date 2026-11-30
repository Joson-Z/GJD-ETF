from __future__ import annotations

import hashlib
import json
import logging
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import urljoin, urlsplit, urlunsplit

from .core import local_now

LOG = logging.getLogger(__name__)
ALIASES = {
    "中央汇金": ("中央汇金资产管理有限责任公司", "中央汇金资产", "中央汇金投资有限责任公司", "中央汇金", "汇金公司"),
    "中国证金": ("中国证券金融股份有限公司", "中国证券金融", "中国证金", "中证金融", "证金公司"),
    "中国诚通": ("中国诚通控股集团有限公司", "中国诚通", "诚通金控", "诚旸投资", "诚通资本", "诚通投资"),
    "中国国新": ("中国国新控股有限责任公司", "中国国新", "国新投资有限公司", "国新投资"),
}
CANONICAL = {
    "中央汇金": (("中央汇金资产管理有限责任公司", "中央汇金资产"),),
    "中国诚通": (("诚通金控",), ("诚旸投资",), ("诚通资本",), ("诚通投资",)),
    "中国国新": (("国新投资", "国新投资有限公司"),),
}
DATE = re.compile(
    r"(?<!\d)(20\d{2})\s*[-./年]\s*(\d{1,2})\s*[-./月]\s*(\d{1,2})(?:日)?"
    r"(?:[ T]+\s*(\d{1,2}):(\d{2})(?::(\d{2}))?)?(?!\d)"
)
DATE_WITHOUT_YEAR = r"\d{1,2}月\d{1,2}[日号]"
OPERATION_TIME = re.compile(
    rf"(?:(?:20\d{{2}}年)?{DATE_WITHOUT_YEAR}(?:上午|下午|盘中|收盘后)?"
    r"(?:\d{1,2}[:：]\d{2})?|近日|近期|日前|同日|当日|今日|今天|昨日|目前|即日起|下一步|后续|未来)"
)
ETF = re.compile(r"ETF|交易型开放式指数(?:证券投资)?基金", re.I)
ACTION = re.compile(r"增持|减持|买入|卖出|购入|出售|申购|赎回|认购")
PLAN = re.compile(r"计划|拟|将|准备|意向|有意|承诺|下一步|后续|未来")
NEGATIVE = re.compile(r"从未|未曾|并未|尚未|不再|未有|没有|不会|不实|谣言|传闻|否认|是否|如若|假设|不排除")
ON_TOPIC = re.compile(r"ETF|交易型开放式指数|持仓|持有|减持|增持|认购|申购|赎回|买入|卖出|公告", re.I)
RELATION = r"(?:旗下|所属|下属|(?:全资|控股|参股)?子公司)"
RELATED_NAME = re.compile(
    rf"^\s*(?P<joint>以及|及|和|与)?\s*(?:的)?{RELATION}"
    r"(?:投资平台|投资主体|关联企业|子公司)?(?:的)?[：:\s]*"
    r"(?P<name>[\u4e00-\u9fffA-Za-z0-9·（）()]{2,45}?(?:股份有限公司|有限责任公司|有限公司))"
)


@dataclass(frozen=True)
class Article:
    url: str
    issuer: str
    title: str
    published: str | None
    first_seen: datetime
    body: str


@dataclass(frozen=True)
class Event:
    subject: str
    direction: str
    status: str
    funds: str
    operation_time: str
    evidence: str
    holding_shares: str | None = None


@dataclass(frozen=True)
class Source:
    issuer: str
    name: str
    index: str
    links: str
    body: str
    date: str
    pagination: str = ""
    feed: tuple[str, str, int] | None = None


@dataclass(frozen=True)
class Listing:
    source: Source
    url: str
    title: str
    published: str | None
    observed: datetime


def sources(day: date, since: date) -> list[Source]:
    years = sorted({day.year, since.year}, reverse=True)
    huijin = [
        Source("中央汇金", f"信息中心 {year}",
               f"https://www.huijin-inv.cn/huijin-inv/SC{year}2/Information_Center.shtml",
               ".infor-list-item a[href]", ".infor-txt-con",
               ".infor-txt-con > span, .infor-txt-time, .infor-time")
        for year in years
    ]
    csf = [
        Source("中国证金", name, f"https://www.csf.com.cn/zxzx/{path}/",
               ".recruit-item a[href], .news-top-right h2 a[href], .news-top-right h3 a[href], "
               ".news-top-right a[href]", ".detail-content", ".detail-meta", "csf")
        for name, path in (("通知公告", "tzgg"), ("公司要闻", "gsyw"))
    ]
    cct = [
        Source("中国诚通", name, f"https://www.cctgroup.com.cn{path}",
               ".artLists a[href]", "div.content > .w1000, #content div.content",
               ".artTit", "cct")
        for name, path in (("集团动态", "/cctgroup/xwzx/jtdt/index.html"),
                           ("公示公告", "/cctgroup/xwzx/jtgg/index.html"),
                           ("所出资企业", "/cctgroup/xwzx/czqy/index.html"))
    ]
    crhc_origin = "https://www.crhc.cn"
    crhc_date = ".news-detail > .info dd, #PubTimeLabel"
    crhc = [Source("中国国新", "通知公告", crhc_origin + "/rmzx/tzggs/A005002005index_1.htm",
                   "a[href*='/rmzx/']", "#BodyLabel", crhc_date, "crhc")]
    for year in years:
        for name, endpoint, code in (
            ("公司新闻", "getContentXwzxBycode", "A005002001003"),
            ("所属企业动态", "getContentBycode", "A005002001004"),
        ):
            crhc.append(Source("中国国新", f"{name} {year}", crhc_origin, "", "#BodyLabel", crhc_date,
                               feed=(endpoint, code, year)))
    return huijin + csf + cct + crhc


def parse_date(text: str) -> str | None:
    text = re.sub(r"(?<!\d)(\d{1,2})\s+(20\d{2})-(\d{1,2})(?![\d-])", r"\2-\3-\1", text)
    for match in DATE.finditer(text):
        year, month, day, hour, minute, second = match.groups()
        try:
            if hour is None:
                return date(int(year), int(month), int(day)).isoformat()
            timestamp = datetime(int(year), int(month), int(day), int(hour), int(minute), int(second or 0))
            return timestamp.isoformat(timespec="seconds" if second else "minutes")
        except ValueError:
            continue
    return None


def get_html(url: str):
    import requests
    from bs4 import BeautifulSoup

    response = requests.get(url, timeout=(5, 8), headers={"User-Agent": "Mozilla/5.0 ETF-Monitor/1.0"})
    response.raise_for_status()
    if urlsplit(response.url).hostname != urlsplit(url).hostname:
        raise ValueError("官网返回不同域名")
    result = BeautifulSoup(response.content, "html.parser")
    if result.select_one("#renderData") or not result.body:
        raise ValueError("官网返回访问验证或空页面")
    return result


def canonical_url(index: str, raw: str) -> str | None:
    if not raw or raw.startswith(("#", "javascript:")):
        return None
    base, resolved = urlsplit(index), urlsplit(urljoin(index, raw))
    if resolved.hostname != base.hostname or resolved.scheme not in {"http", "https"}:
        return None
    return urlunsplit(("https", resolved.netloc, resolved.path, "", ""))


def entries(source: Source, index: str, soup) -> dict[str, tuple[str, str | None]]:
    found = {}
    for anchor in soup.select(source.links):
        url = canonical_url(index, anchor["href"])
        if not url or not re.search(r"/(?:20\d{2}[-/](?:\d{1,2}/?)?|20\d{4}/)", urlsplit(url).path):
            continue
        title = anchor.get_text(" ", strip=True)
        surrounding = anchor.find_parent(["li", "article"]) or anchor.parent
        if source.issuer == "中央汇金":
            surrounding = anchor.find_parent(class_="infor-list-item") or surrounding
        if source.issuer == "中国证金":
            surrounding = anchor.find_parent(class_=["recruit-item", "news-top-section"]) or surrounding
        label = anchor.select_one("h3, h4, .title, .tit")
        if label:
            title = label.get_text(" ", strip=True)
        elif not title or title == "查看更多":
            label = surrounding.select_one("h1, h2, h3, h4, .inforItem-tit, .tit")
            title = label.get_text(" ", strip=True) if label else title
        href = urlsplit(url).path
        coded_date = re.search(r"/t(20\d{2})(\d{2})(\d{2})_", href)
        field = surrounding.select_one(".inforItem-l, .date, .recruit-time")
        published = (
            parse_date("-".join(coded_date.groups())) if coded_date else
            (parse_date(field.get_text(" ", strip=True)) if field else None)
            or parse_date(href) or parse_date(surrounding.get_text(" ", strip=True))
        )
        if url not in found or not found[url][0]:
            found[url] = (title, published)
    return found


def next_index(source: Source, index: str, soup, page: int) -> str | None:
    for link in soup.select("a[href], a[tagname]"):
        if link.get_text(" ", strip=True) in {"下一页", "下页", str(page + 1)}:
            target = canonical_url(index, link.get("tagname") or link.get("href", ""))
            if target and target != index:
                return target
    if source.pagination == "csf":
        limit = re.search(r"totalPages\s*=\s*(\d+)", str(soup))
        if limit and page < int(limit[1]):
            return urljoin(source.index, f"index_{page}.shtml")
    if source.pagination == "crhc":
        target = re.sub(r"index_\d+\.htm$", f"index_{page + 1}.htm", index)
        if any(canonical_url(index, link["href"]) == target for link in soup.select("a[href]")):
            return target
    return None


def feed_entries(source: Source, page: int) -> tuple[dict, bool]:
    import requests
    from bs4 import BeautifulSoup

    endpoint, code, year = source.feed
    response = requests.post(f"{source.index}/api/custom/contentApi/{endpoint}",
                             json={"code": code, "size": 10, "pageNum": page, "pageNo": 0,
                                   "startTime": str(year)},
                             headers={"User-Agent": "Mozilla/5.0 ETF-Monitor/1.0", "Referer": source.index},
                             timeout=(5, 8), allow_redirects=False)
    response.raise_for_status()
    payload = response.json()["data"]
    found = {}
    for item in payload["records"]:
        path = item["infoUrl"] if str(item["contentType"]) == "6" else item["filePath"]
        url = canonical_url(source.index, path.replace("/portaln/", "/"))
        if url:
            title = BeautifulSoup(item["topic"], "html.parser").get_text(" ", strip=True)
            found[url] = (title, parse_date(item["pubTime"]))
    return found, page < int(payload["pages"])


def read_article(source: Source, url: str, title: str, listed: str | None, seen: datetime) -> Article:
    soup = get_html(url)
    body = soup.select_one(source.body)
    if not body or not body.get_text(strip=True):
        raise ValueError("正文节点缺失或为空")
    heading = soup.select_one(".artTit h1, .detail-title, .infor-txt-tit h1, h1")
    title = heading.get_text(" ", strip=True) if heading else (
        soup.title.get_text(" ", strip=True).split("_中国诚通")[0] if soup.title else title
    )
    meta = soup.select_one("meta[property='article:published_time'], meta[name='PubDate']")
    published = parse_date(meta.get("content", "")) if meta else None
    if not published:
        for field in soup.select(source.date):
            value = field.get_text(" ", strip=True)
            value = re.split(r"发布时间[：:]", value)[-1]
            published = parse_date(value)
            if published:
                break
    if not published and source.issuer == "中国国新":
        for candidate in soup.find_all(string=re.compile(r"^\s*20\d{2}-\d{2}-\d{2}\s*$")):
            published = parse_date(candidate)
            if published:
                break
    paragraphs = [paragraph.get_text(" ", strip=True) for paragraph in body.select("p")
                  if not paragraph.select_one("p") and paragraph.get_text(strip=True)]
    if source.issuer == "中央汇金":
        raw = body.get_text(" ", strip=True)
        article_text = re.sub(r"^20\d{2}-\d{2}-\d{2}\s*", "", raw)
    else:
        article_text = "\n".join(paragraphs) or body.get_text(" ", strip=True)
    if published and listed and len(published) == 10 and listed.startswith(published):
        published = listed
    return Article(url, source.issuer, title, published or listed, seen, article_text)


def named_subjects(issuer: str, segment: str) -> str | None:
    matched = list(re.finditer("|".join(map(re.escape, ALIASES[issuer])), segment))
    if not matched:
        matched = list(re.finditer(r"本公司|我公司|本集团|我司", segment))
    if not matched:
        return None
    tail = segment[matched[-1].end():]
    if re.search(r"支持|鼓励|建议|呼吁|称赞|要求", tail):
        return None
    subjects = []
    for match in matched:
        canonical = next((group[0] for group in CANONICAL.get(issuer, ()) if match[0] in group), issuer)
        if canonical not in subjects:
            subjects.append(canonical)
    if len(subjects) > 1 and subjects[0] == issuer and re.search(r"旗下|所属", segment):
        subjects.remove(issuer)
    related = RELATED_NAME.match(tail)
    if related:
        subsidiary = related["name"]
        return "、".join(dict.fromkeys([*subjects, subsidiary])) if related["joint"] else subsidiary
    if re.match(rf"^\s*(?:的)?{RELATION}", tail):
        return None
    return "、".join(subjects)


def fund_names(text: str) -> str:
    text = re.sub(r"交易型开放式指数(?:证券投资)?基金\s*[（(]\s*ETF\s*[）)]", "ETF", text, flags=re.I)
    text = re.sub(r"^(?:了|大额|继续|再次|积极|公开|坚定|择机|\s)+", "", text)
    found = re.findall(r"[\u4e00-\u9fffA-Za-z0-9&]{2,28}?ETF", text, re.I)
    generic = re.compile(r"相关|各类|一批|部分|多只|股票及|证券投资基金|风格|旗下|市场上")
    named = list(dict.fromkeys(value for value in found if not generic.search(value)))
    return "、".join(named) if named else "未披露"


def extract_events(article: Article) -> list[Event]:
    events = []
    for sentence in re.split(r"[。！？\n]+", article.body):
        if not ETF.search(sentence) or not ACTION.search(sentence) or NEGATIVE.search(sentence):
            continue
        parts = re.split(r"[，,；;]", sentence)
        inherited_subject = None
        inherited_fund = None
        for index, part in enumerate(parts):
            if not ACTION.search(part):
                inherited_subject = named_subjects(article.issuer, part) or inherited_subject
            actions = list(ACTION.finditer(part))
            for offset, action in enumerate(actions):
                before, after = part[:action.start()], part[action.end():]
                if offset + 1 < len(actions):
                    after = part[action.end():actions[offset + 1].start()]
                after = re.split(r"并(?:继续|将|已)|未来|后续|下一步", after, maxsplit=1)[0].strip()
                subject = named_subjects(article.issuer, before)
                inherit = re.fullmatch(
                    r"(?:\s|将|已|拟|并|继续|再次|计划|大额|坚定|持续|积极|下一步|后续|未来|已经|近日|近期|同日|今日|当日|择机)*",
                    before,
                )
                if not subject and inherit:
                    subject = inherited_subject
                if not subject:
                    continue
                inherited_subject = subject
                planned = bool(PLAN.search(before) or (
                    index and re.fullmatch(r"下一步|后续|未来|即日起", parts[index - 1].strip())
                ))
                if ETF.search(after):
                    funds = fund_names(after)
                elif planned and inherited_fund and after in {"", "相关产品", "上述产品"}:
                    funds = inherited_fund
                else:
                    continue
                inherited_fund = funds
                times = OPERATION_TIME.findall(before)
                if not times and index and OPERATION_TIME.fullmatch(parts[index - 1].strip()):
                    times = [parts[index - 1].strip()]
                direction = "买入" if action[0] in {"增持", "买入", "购入", "申购", "认购"} else "卖出"
                events.append(Event(subject, direction, "拟" + action[0] if planned else "已" + action[0],
                                    funds, times[-1] if times else "未知", sentence.strip()))
    return list(dict.fromkeys(events))


def save_article(db, article: Article, events: list[Event]) -> None:
    with db:
        db.execute("INSERT OR IGNORE INTO notice_articles VALUES (?, ?, ?, ?, ?, ?)",
                   (article.url, article.issuer, article.title, article.published,
                    article.first_seen.isoformat(), article.body))
        for event in events:
            identity = (article.issuer, (article.published or article.first_seen.isoformat())[:10],
                        event.subject, event.direction, event.status, event.funds, event.operation_time,
                        event.holding_shares or "", re.sub(r"[\W_]+", "", event.evidence))
            key = hashlib.sha256("\x1f".join(identity).encode()).hexdigest()
            db.execute("INSERT OR IGNORE INTO notice_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                       (key, article.url, event.subject, event.direction, event.status, event.funds,
                        event.operation_time, event.evidence, event.holding_shares))


def scan_source(source: Source, since: date, through: date, known: set[str], page_limit: int):
    index = source.index
    discovered = {}
    problems = []
    for page in range(1, page_limit + 1):
        try:
            if source.feed:
                listed, has_next = feed_entries(source, page)
                target = index if has_next else None
            else:
                soup = get_html(index)
                listed = entries(source, index, soup)
                if not listed:
                    raise ValueError("未解析到公告链接")
                target = next_index(source, index, soup, page)
        except Exception as exc:
            return list(discovered.values()), [f"{source.issuer}·{source.name}（{type(exc).__name__}）"]
        observed = local_now()
        for url, (title, published) in listed.items():
            if url in known or url in discovered or (published and
                    not since.isoformat() <= published[:10] <= through.isoformat()):
                continue
            if not urlsplit(url).path.endswith((".html", ".shtml", ".htm")):
                if ON_TOPIC.search(title):
                    problems.append(f"{source.issuer}·{source.name}（附件需核对）")
                continue
            discovered[url] = Listing(source, url, title, published, observed)
        latest_page = list(listed.values())
        tail = [item[1] for item in latest_page[-3:]]
        if tail and all(value and value[:10] < since.isoformat() for value in tail):
            break
        if not target:
            break
        if page == page_limit:
            problems.append(f"{source.issuer}·{source.name}（分页达到上限）")
        index = target
    return list(discovered.values()), problems


def collect(db, now: datetime, lookback: int, page_limit: int, *, through: date | None = None) -> list[str]:
    known = {row[0] for row in db.execute("SELECT url FROM notice_articles")}
    through = through or now.date()
    since = through - timedelta(days=lookback)
    failures = []
    candidates = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for found, problems in pool.map(lambda source: scan_source(source, since, through, known, page_limit),
                                       sources(through, since)):
            failures.extend(problems)
            for candidate in found:
                previous = candidates.get(candidate.url)
                if previous:
                    preferred = max(previous, candidate, key=lambda entry: len(entry.published or ""))
                    candidate = replace(preferred, observed=min(previous.observed, candidate.observed))
                candidates[candidate.url] = candidate

        def fetch(candidate: Listing):
            source, url = candidate.source, candidate.url
            try:
                return read_article(source, url, candidate.title, candidate.published, candidate.observed), None
            except Exception as exc:
                LOG.info("%s 公告正文读取失败 (%s)", url, type(exc).__name__)
                return None, f"{source.issuer}·{source.name}（部分正文不可读取）"

        for article, problem in pool.map(fetch, candidates.values()):
            if article:
                save_article(db, article, extract_events(article))
            if problem:
                failures.append(problem)
    return list(dict.fromkeys(failures))


def import_holding(db, filename: str, now: datetime) -> int:
    records = json.loads(Path(filename).read_text(encoding="utf-8-sig"))
    if not isinstance(records, list) or not records:
        raise ValueError("持仓导入文件须为非空 JSON 数组")
    prepared = []
    for record in records:
        issuer = record["issuer"]
        if issuer not in ALIASES or not named_subjects(issuer, record["subject"]):
            raise ValueError("持仓主体须属于跟踪机构或其已配置的投资主体")
        url = urlsplit(record["source_url"])
        published = parse_date(record["published"])
        as_of = date.fromisoformat(record["as_of"])
        shares = str(record["shares"])
        if (url.scheme != "https" or not url.hostname or url.username or url.password or not published
                or not re.fullmatch(r"\d+(?:\.\d+)?", shares) or as_of.isoformat() > published[:10]):
            raise ValueError("持仓记录的原文链接、公告日期、持仓日期或份额无效")
        if not all(record[field].strip() for field in ("title", "original", "fund")):
            raise ValueError("持仓记录须提供标题、基金及披露原文")
        article = Article(record["source_url"], issuer, record["title"], published, now, record["original"])
        event = Event(record["subject"], "未知", "期末持仓", record["fund"],
                      f"持仓日期 {as_of.isoformat()}，买卖时点未知", record["original"], shares)
        prepared.append((article, event))
    for article, event in prepared:
        save_article(db, article, [event])
    return len(prepared)

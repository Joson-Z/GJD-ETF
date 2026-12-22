from __future__ import annotations

import os
import re
import sqlite3
import tomllib
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")
FIVE_MINUTES = timedelta(minutes=5)
PREMARKET = "09:00"
CLOSE = "15:00"
WINDOWS = {
    PREMARKET: None,
    "11:00": ("09:30", "11:00"),
    "13:00": ("11:00", "11:30"),
    "14:30": ("13:00", "14:30"),
    CLOSE: ("14:30", CLOSE),
}
REPORT_WINDOWS = WINDOWS | {
    "10:00": ("09:30", "10:00"),
    "12:00": ("11:00", "11:30"),
    "14:00": ("13:00", "14:00"),
}


def local_now() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None)


def at(day: date, label: str) -> datetime:
    return datetime.combine(day, time.fromisoformat(label))


def bar_ends(day: date, slot: str) -> list[datetime]:
    window = REPORT_WINDOWS[slot]
    if window is None:
        return []
    start, end = (at(day, value) for value in window)
    return [start + FIVE_MINUTES * index for index in range(1, (end - start) // FIVE_MINUTES + 1)]


def session_ends(day: date) -> list[datetime]:
    return [ended for slot in WINDOWS for ended in bar_ends(day, slot)]


@dataclass(frozen=True)
class Settings:
    db_path: Path
    groups: dict[str, tuple[str, ...]]
    provider: str
    workers: int
    threshold: float
    history_days: int
    min_samples: int
    settle_seconds: int
    notice_days: int
    notice_pages: int
    extra_closed: frozenset[date]
    extra_open: frozenset[date]
    fallback_provider: str | None = None
    southbound_watch: dict[str, str] = field(default_factory=dict)

    @classmethod
    def load(cls, config: str, database: str) -> Settings:
        with open(config, "rb") as handle:
            settings = tomllib.load(handle)
        market = settings["market"]
        notices = settings["notices"]
        calendar = settings.get("calendar", {})
        groups = {group: tuple(codes) for group, codes in settings["groups"].items()}
        codes = [code for group in groups.values() for code in group]
        if (not groups or not all(groups.values()) or len(set(codes)) != len(codes)
                or not all(isinstance(code, str) and re.fullmatch(r"[0-9]{6}", code) for code in codes)):
            raise ValueError("ETF 清单须含唯一的六位代码，每个板块至少包含一只 ETF")
        if not 1 <= market["min_samples"] <= market["history_days"]:
            raise ValueError("历史样本下限须位于 1 和历史交易日数之间")
        if (not 1 <= market["workers"] <= 12 or not 1 <= market["threshold"] < float("inf")
                or not 0 <= market["settle_seconds"] < 60):
            raise ValueError("行情并发、放量阈值或整点等待秒数无效")
        if notices["lookback_days"] < 1 or notices["max_pages"] < 1:
            raise ValueError("公告回溯天数和页数须为正数")
        extra_closed, extra_open = (
            frozenset(date.fromisoformat(str(day)) for day in calendar.get(field, []))
            for field in ("extra_closed", "extra_open")
        )
        if extra_closed & extra_open:
            raise ValueError("同一天同时配置为开市和休市")
        fallback_provider = market.get("fallback_provider")
        if fallback_provider is not None and (
                not isinstance(fallback_provider, str) or not fallback_provider.strip()
                or fallback_provider == market["provider"]):
            raise ValueError("备用行情源须与主源不同")
        southbound_watch = settings.get("southbound", {}).get("watch", {})
        if not isinstance(southbound_watch, dict) or not all(
                re.fullmatch(r"[0-9]{5}", code) and isinstance(name, str) and name.strip()
                for code, name in southbound_watch.items()):
            raise ValueError("港股通关注清单须使用五位证券代码和非空名称")
        return cls(
            Path(database), groups, market["provider"], market["workers"], market["threshold"],
            market["history_days"], market["min_samples"], market["settle_seconds"],
            notices["lookback_days"], notices["max_pages"], extra_closed, extra_open, fallback_provider,
            southbound_watch,
        )

    @property
    def codes(self) -> tuple[str, ...]:
        return tuple(code for group in self.groups.values() for code in group)


REPORTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS reports (
    mode TEXT NOT NULL CHECK (mode IN ('record', 'push')),
    day TEXT NOT NULL, slot TEXT NOT NULL, title TEXT NOT NULL, content TEXT NOT NULL,
    built_at TEXT NOT NULL, PRIMARY KEY (mode, day, slot)
)"""

REPORT_EVENTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS report_events (
    mode TEXT NOT NULL, event_id TEXT NOT NULL REFERENCES notice_events,
    day TEXT NOT NULL, slot TEXT NOT NULL, PRIMARY KEY (mode, event_id),
    FOREIGN KEY (mode, day, slot) REFERENCES reports(mode, day, slot)
)"""

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS bars (
    provider TEXT NOT NULL,
    code TEXT NOT NULL,
    ended TEXT NOT NULL,
    open REAL NOT NULL,
    close REAL NOT NULL,
    volume REAL NOT NULL,
    amount REAL NOT NULL,
    PRIMARY KEY (provider, code, ended)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS trade_days (day TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS notice_articles (
    url TEXT PRIMARY KEY, issuer TEXT NOT NULL, title TEXT NOT NULL,
    published TEXT, first_seen TEXT NOT NULL, body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS notice_events (
    event_id TEXT PRIMARY KEY, url TEXT NOT NULL REFERENCES notice_articles,
    subject TEXT NOT NULL, direction TEXT NOT NULL, status TEXT NOT NULL,
    funds TEXT NOT NULL, operation_time TEXT NOT NULL, evidence TEXT NOT NULL,
    holding_shares TEXT
);
{REPORTS_SCHEMA};
{REPORT_EVENTS_SCHEMA};
CREATE TABLE IF NOT EXISTS deliveries (
    day TEXT NOT NULL, slot TEXT NOT NULL, title TEXT NOT NULL, content TEXT NOT NULL,
    state TEXT NOT NULL, short_code TEXT, detail TEXT, updated_at TEXT NOT NULL,
    channel TEXT NOT NULL DEFAULT 'pushplus',
    PRIMARY KEY (day, slot)
);
"""


def migrate_report_modes(db: sqlite3.Connection) -> None:
    def has_mode() -> bool:
        return any(row["name"] == "mode" for row in db.execute("PRAGMA table_info(reports)"))

    if has_mode():
        return
    with db:
        db.execute("BEGIN IMMEDIATE")
        if has_mode():
            return
        db.execute("ALTER TABLE report_events RENAME TO legacy_report_events")
        db.execute("ALTER TABLE reports RENAME TO legacy_reports")
        db.execute(REPORTS_SCHEMA)
        db.execute(REPORT_EVENTS_SCHEMA)
        db.execute("""INSERT INTO reports
            SELECT CASE WHEN d.day IS NULL THEN 'record' ELSE 'push' END,
                r.day, r.slot, r.title, r.content, r.built_at
            FROM legacy_reports r LEFT JOIN deliveries d USING (day, slot)""")
        db.execute("""INSERT INTO report_events
            SELECT r.mode, e.event_id, e.day, e.slot
            FROM legacy_report_events e JOIN reports r USING (day, slot)""")
        db.execute("DROP TABLE legacy_report_events")
        db.execute("DROP TABLE legacy_reports")


@contextmanager
def connect(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=15)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("PRAGMA journal_mode = WAL")
        db.executescript(SCHEMA)
        migrate_report_modes(db)
        if not any(row["name"] == "channel" for row in db.execute("PRAGMA table_info(deliveries)")):
            with db:
                db.execute("BEGIN IMMEDIATE")
                if not any(row["name"] == "channel" for row in db.execute("PRAGMA table_info(deliveries)")):
                    db.execute("ALTER TABLE deliveries ADD COLUMN channel TEXT NOT NULL DEFAULT 'pushplus'")
        with db:
            yield db
    finally:
        db.close()


def environment_file(filename: str = ".env") -> None:
    path = Path(filename)
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        key, separator, value = line.strip().partition("=")
        if separator and key in {"MONITOR_MODE", "PUSH_CHANNEL", "PUSHPLUS_TOKEN", "PUSHPLUS_SECRET_KEY",
                                 "QQ_APP_ID", "QQ_APP_SECRET", "QQ_ALLOW_URLS", "QQ_DASHBOARD_LINK",
                                 "ALERT_ENABLED", "ALERT_PUSH_MODE", "ALERT_POLL_SECONDS", "ALERT_TTL_SECONDS",
                                 "ALERT_MAX_ATTEMPTS", "ALERT_QUOTE_PROVIDER", "ALERT_API_BIND",
                                 "ALERT_PROXY_TOKEN", "ALERT_ALLOWED_ORIGINS"}:
            os.environ.setdefault(key, value.strip().strip("\"'"))

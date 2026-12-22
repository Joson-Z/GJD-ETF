from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from typing import Callable

from .calendar import CalendarUnavailable, TradingCalendar
from .core import Settings, connect, local_now
from .push import PushError, Rejected, Sender
from .quotes import (
    DEFAULT_MAX_STALENESS,
    QuoteError,
    QuoteProvider,
    QuoteSnapshot,
    UnsupportedSecurityError,
    classify_security,
    format_price,
    in_monitor_window,
    make_quote_provider,
    parse_price_int,
    validate_snapshot,
)

LOG = logging.getLogger("etf_monitor.alerts")

ALERT_TITLE = "观潮 · 到价提醒"
DEFAULT_TTL_SECONDS = 60
DEFAULT_MAX_ATTEMPTS = 2
DEFAULT_POLL_SECONDS = 10

ALERT_RULES_DDL = """
CREATE TABLE IF NOT EXISTS alert_rules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    code TEXT NOT NULL,
    market TEXT NOT NULL,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    decimals INTEGER NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('lte', 'gte')),
    target_price INTEGER NOT NULL,
    frequency TEXT NOT NULL CHECK (frequency IN ('daily', 'once')),
    expires_on TEXT,
    note TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN ('active', 'paused', 'triggered', 'expired', 'deleted')),
    version INTEGER NOT NULL DEFAULT 1,
    push_authorized INTEGER NOT NULL DEFAULT 0,
    push_authorized_at TEXT,
    last_triggered_at TEXT,
    last_triggered_day TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
)
"""

ALERT_RULES_INDEX_DDL = (
    "CREATE INDEX IF NOT EXISTS idx_alert_rules_status_code ON alert_rules(status, code)"
)

ALERT_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS alert_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_id INTEGER NOT NULL REFERENCES alert_rules(id),
    rule_version INTEGER NOT NULL,
    dedup_period TEXT NOT NULL,
    code TEXT NOT NULL,
    name TEXT NOT NULL,
    decimals INTEGER NOT NULL,
    direction TEXT NOT NULL,
    target_price INTEGER NOT NULL,
    quote_price INTEGER NOT NULL,
    frequency TEXT NOT NULL,
    quote_time TEXT NOT NULL,
    sample_time TEXT NOT NULL,
    submitted_at TEXT,
    responded_at TEXT,
    delivery_mode TEXT NOT NULL,
    state TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    short_code TEXT,
    detail TEXT,
    message TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (rule_id, rule_version, delivery_mode, dedup_period)
)
"""

ALERT_EVENTS_INDEXES_DDL = (
    "CREATE INDEX IF NOT EXISTS idx_alert_events_state ON alert_events(state, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_alert_events_rule ON alert_events(rule_id, created_at DESC)",
)

ALERT_RUNTIME_DDL = """
CREATE TABLE IF NOT EXISTS alert_runtime (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
)
"""

ALERTS_SCHEMA = ";\n".join(
    [ALERT_RULES_DDL, ALERT_RULES_INDEX_DDL, ALERT_EVENTS_DDL, *ALERT_EVENTS_INDEXES_DDL, ALERT_RUNTIME_DDL]
) + ";\n"


class DuplicateRuleError(ValueError):
    pass


class RuleNotFoundError(LookupError):
    pass


@dataclass(frozen=True)
class AlertConfig:
    enabled: bool = False
    push_mode: str = "record"      # "record" | "push"
    poll_seconds: int = DEFAULT_POLL_SECONDS
    ttl_seconds: int = DEFAULT_TTL_SECONDS
    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    quote_provider: str = "tencent,sina"
    api_bind: str = ""
    proxy_token: str = ""
    allowed_origins: tuple[str, ...] = ("https://tt-insight.com",)

    @classmethod
    def from_env(cls) -> AlertConfig:
        enabled = os.getenv("ALERT_ENABLED", "0").strip() == "1"
        push_mode = os.getenv("ALERT_PUSH_MODE", "record").strip().lower()
        if push_mode not in {"record", "push"}:
            raise ValueError("ALERT_PUSH_MODE 须为 record 或 push")
        poll_seconds = max(1, int(os.getenv("ALERT_POLL_SECONDS", str(DEFAULT_POLL_SECONDS))))
        ttl_seconds = max(10, int(os.getenv("ALERT_TTL_SECONDS", str(DEFAULT_TTL_SECONDS))))
        max_attempts = max(1, int(os.getenv("ALERT_MAX_ATTEMPTS", str(DEFAULT_MAX_ATTEMPTS))))
        quote_provider = os.getenv("ALERT_QUOTE_PROVIDER", "tencent,sina").strip() or "tencent,sina"
        api_bind = os.getenv("ALERT_API_BIND", "").strip()
        proxy_token = os.getenv("ALERT_PROXY_TOKEN", "").strip()
        raw_origins = os.getenv("ALERT_ALLOWED_ORIGINS", "https://tt-insight.com").strip()
        allowed_origins = tuple(item.strip().rstrip("/") for item in raw_origins.split(",") if item.strip())
        return cls(
            enabled=enabled,
            push_mode=push_mode,
            poll_seconds=poll_seconds,
            ttl_seconds=ttl_seconds,
            max_attempts=max_attempts,
            quote_provider=quote_provider,
            api_bind=api_bind,
            proxy_token=proxy_token,
            allowed_origins=allowed_origins,
        )


_EVENT_COLUMNS = (
    "id, rule_id, rule_version, dedup_period, code, name, decimals, direction, target_price, "
    "quote_price, frequency, quote_time, sample_time, submitted_at, responded_at, delivery_mode, "
    "state, attempts, short_code, detail, message, created_at, updated_at"
)


def _restore_legacy_record_only_once_rules(db: sqlite3.Connection, today_str: str, ts: str) -> int:
    """Restore old 'once' rules that were marked 'triggered' solely by record-mode events."""
    cur = db.execute(
        "UPDATE alert_rules SET status='active', updated_at=? "
        "WHERE frequency='once' AND status='triggered' "
        "AND (expires_on IS NULL OR expires_on >= ?) "
        "AND EXISTS (SELECT 1 FROM alert_events e "
        "  WHERE e.rule_id = alert_rules.id AND e.rule_version = alert_rules.version "
        "  AND e.delivery_mode = 'record' AND e.state != 'cancelled') "
        "AND NOT EXISTS (SELECT 1 FROM alert_events e "
        "  WHERE e.rule_id = alert_rules.id AND e.rule_version = alert_rules.version "
        "  AND e.delivery_mode = 'qq' AND e.state != 'cancelled')",
        (ts, today_str),
    )
    return cur.rowcount


def _migrate_alert_schema(db: sqlite3.Connection, *, now: datetime | None = None) -> None:
    """Atomic schema migration without executescript(); recovers interrupted legacy migrations."""
    current = now or local_now()
    today_str = current.date().isoformat()
    ts = current.isoformat()

    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute(ALERT_RULES_DDL)
        db.execute(ALERT_RULES_INDEX_DDL)
        db.execute(ALERT_RUNTIME_DDL)

        # Ensure push_authorized & push_authorized_at columns exist on older alert_rules tables
        rule_cols = {row["name"] for row in db.execute("PRAGMA table_info(alert_rules)").fetchall()}
        if "push_authorized" not in rule_cols:
            db.execute("ALTER TABLE alert_rules ADD COLUMN push_authorized INTEGER NOT NULL DEFAULT 0")
        if "push_authorized_at" not in rule_cols:
            db.execute("ALTER TABLE alert_rules ADD COLUMN push_authorized_at TEXT")
            db.execute(
                "UPDATE alert_rules SET push_authorized_at = COALESCE(updated_at, created_at, ?) "
                "WHERE push_authorized = 1 AND push_authorized_at IS NULL",
                (ts,),
            )

        tables = {
            row["name"]: (row["sql"] or "")
            for row in db.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='table' AND name IN ('alert_events', 'legacy_alert_events')"
            ).fetchall()
        }
        has_legacy = "legacy_alert_events" in tables
        has_events = "alert_events" in tables
        needs_rebuild = has_events and ("delivery_mode, dedup_period" not in tables["alert_events"])

        migrated = False
        if has_legacy:
            # Recover interrupted prior migration atomically
            if needs_rebuild:
                db.execute("DROP TABLE alert_events")
                has_events = False
            if not has_events:
                db.execute(ALERT_EVENTS_DDL)
            for idx_sql in ALERT_EVENTS_INDEXES_DDL:
                db.execute(idx_sql)
            db.execute(
                f"INSERT OR IGNORE INTO alert_events ({_EVENT_COLUMNS}) "
                f"SELECT {_EVENT_COLUMNS} FROM legacy_alert_events"
            )
            db.execute("DROP TABLE legacy_alert_events")
            migrated = True
        elif needs_rebuild:
            db.execute("ALTER TABLE alert_events RENAME TO legacy_alert_events")
            db.execute(ALERT_EVENTS_DDL)
            for idx_sql in ALERT_EVENTS_INDEXES_DDL:
                db.execute(idx_sql)
            db.execute(
                f"INSERT OR IGNORE INTO alert_events ({_EVENT_COLUMNS}) "
                f"SELECT {_EVENT_COLUMNS} FROM legacy_alert_events"
            )
            db.execute("DROP TABLE legacy_alert_events")
            migrated = True
        elif not has_events:
            db.execute(ALERT_EVENTS_DDL)
            for idx_sql in ALERT_EVENTS_INDEXES_DDL:
                db.execute(idx_sql)

        if migrated:
            _restore_legacy_record_only_once_rules(db, today_str, ts)


def initialize(db: sqlite3.Connection, *, now: datetime | None = None) -> None:
    _migrate_alert_schema(db, now=now)


def set_runtime(db: sqlite3.Connection, key: str, value: object, *, now: datetime | None = None) -> None:
    ts = (now or local_now()).isoformat()
    encoded = json.dumps(value, ensure_ascii=False)
    with db:
        db.execute(
            "INSERT INTO alert_runtime (key, value, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
            (key, encoded, ts),
        )


def get_runtime(db: sqlite3.Connection) -> dict[str, object]:
    initialize(db)
    rows = db.execute("SELECT key, value, updated_at FROM alert_runtime").fetchall()
    result: dict[str, object] = {}
    for row in rows:
        try:
            result[row["key"]] = json.loads(row["value"])
        except ValueError:
            result[row["key"]] = row["value"]
    return result


def format_alert_message(
    *,
    name: str,
    code: str,
    decimals: int,
    direction: str,
    target_price: int,
    quote_price: int,
    quote_time: datetime,
    frequency: str,
) -> tuple[str, str]:
    quote_str = format_price(quote_price, decimals)
    target_str = format_price(target_price, decimals)
    if quote_price == target_price:
        relation = f"已达到你设置的 {target_str} 元"
    elif direction == "lte":
        relation = f"已跌至你设置的 {target_str} 元以下"
    else:
        relation = f"已涨至你设置的 {target_str} 元以上"
    freq_line = "本条今天不再重复提醒" if frequency == "daily" else "本条仅提醒一次，已停止监控"
    body = (
        f"{name}（{code}）\n"
        f"最新价 {quote_str} 元，{relation}\n"
        f"行情时间 {quote_time:%Y-%m-%d %H:%M:%S}（北京时间）\n"
        f"{freq_line}"
    )
    return ALERT_TITLE, body


def describe_condition(direction: str, target_price: int, decimals: int) -> str:
    verb = "跌至或低于" if direction == "lte" else "涨至或高于"
    return f"最新价{verb} {format_price(target_price, decimals)} 元"


def _validate_expires_on(expires_on: str | None, today: date) -> str | None:
    if expires_on is None or str(expires_on).strip() == "":
        return None
    try:
        parsed = date.fromisoformat(str(expires_on).strip())
    except ValueError:
        raise ValueError("截止日期须为 YYYY-MM-DD 格式") from None
    if parsed < today:
        raise ValueError("截止日期不能早于今天")
    return parsed.isoformat()


def _check_duplicate(
    db: sqlite3.Connection,
    *,
    code: str,
    direction: str,
    target_price: int,
    frequency: str,
    expires_on: str | None,
    exclude_id: int | None = None,
) -> None:
    query = (
        "SELECT id FROM alert_rules "
        "WHERE code=? AND direction=? AND target_price=? AND frequency=? "
        "AND COALESCE(expires_on, '')=? AND status IN ('active', 'paused')"
    )
    params: list[object] = [code, direction, target_price, frequency, expires_on or ""]
    if exclude_id is not None:
        query += " AND id != ?"
        params.append(exclude_id)
    if db.execute(query, params).fetchone() is not None:
        raise DuplicateRuleError("已存在相同条件的预警规则，不会重复创建")


def create_rule(
    db: sqlite3.Connection,
    *,
    code: str,
    name: str,
    direction: str,
    target_price: str | int,
    frequency: str = "daily",
    expires_on: str | None = None,
    note: str = "",
    push_authorized: bool = False,
    now: datetime | None = None,
) -> dict[str, object]:
    initialize(db, now=now)
    meta = classify_security(code)
    clean_name = str(name or "").strip()
    if not clean_name:
        raise ValueError("缺少证券名称，请先核验代码")
    if direction not in {"lte", "gte"}:
        raise ValueError("触发方向须为 lte（跌至或低于）或 gte（涨至或高于）")
    if frequency not in {"daily", "once"}:
        raise ValueError("提醒频率须为 daily（每交易日一次）或 once（仅一次）")
    current = now or local_now()
    price_int = parse_price_int(target_price, meta.decimals) if not isinstance(target_price, int) else target_price
    if price_int <= 0:
        raise ValueError("目标价格须为正数")
    exp = _validate_expires_on(expires_on, current.date())
    clean_note = str(note or "").strip()[:60]
    ts = current.isoformat()
    auth_flag = 1 if push_authorized else 0
    auth_at = ts if push_authorized else None
    with db:
        db.execute("BEGIN IMMEDIATE")
        _check_duplicate(
            db,
            code=meta.code,
            direction=direction,
            target_price=price_int,
            frequency=frequency,
            expires_on=exp,
        )
        cur = db.execute(
            "INSERT INTO alert_rules "
            "(code, market, name, kind, decimals, direction, target_price, frequency, expires_on, note, "
            "status, version, push_authorized, push_authorized_at, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', 1, ?, ?, ?, ?)",
            (
                meta.code,
                meta.market,
                clean_name,
                meta.kind,
                meta.decimals,
                direction,
                price_int,
                frequency,
                exp,
                clean_note,
                auth_flag,
                auth_at,
                ts,
                ts,
            ),
        )
        rule_id = cur.lastrowid
    row = db.execute("SELECT * FROM alert_rules WHERE id=?", (rule_id,)).fetchone()
    return serialize_rule(row)


def update_rule(
    db: sqlite3.Connection,
    rule_id: int,
    *,
    direction: str | None = None,
    target_price: str | int | None = None,
    frequency: str | None = None,
    expires_on: object = ...,
    note: str | None = None,
    action: str | None = None,
    now: datetime | None = None,
) -> dict[str, object]:
    initialize(db)
    current = now or local_now()
    ts = current.isoformat()
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM alert_rules WHERE id=?", (rule_id,)).fetchone()
        if row is None or row["status"] == "deleted":
            raise RuleNotFoundError("找不到该预警规则")

        new_direction = row["direction"] if direction is None else direction
        if new_direction not in {"lte", "gte"}:
            raise ValueError("触发方向须为 lte 或 gte")

        if target_price is None:
            new_price = row["target_price"]
        else:
            new_price = (
                parse_price_int(target_price, row["decimals"])
                if not isinstance(target_price, int)
                else target_price
            )
            if new_price <= 0:
                raise ValueError("目标价格须为正数")

        new_frequency = row["frequency"] if frequency is None else frequency
        if new_frequency not in {"daily", "once"}:
            raise ValueError("提醒频率须为 daily 或 once")

        if expires_on is ...:
            new_expires = row["expires_on"]
        else:
            new_expires = _validate_expires_on(expires_on, current.date())

        new_note = row["note"] if note is None else str(note).strip()[:60]
        condition_changed = (new_direction != row["direction"]) or (new_price != row["target_price"])
        new_version = row["version"] + 1 if condition_changed else row["version"]
        new_status = row["status"]
        new_push_auth = int(row["push_authorized"])
        new_push_auth_at = row["push_authorized_at"]

        if action == "pause":
            if row["status"] == "active":
                new_status = "paused"
        elif action == "resume":
            if row["status"] == "paused":
                if new_expires and new_expires < current.date().isoformat():
                    raise ValueError("规则已过截止日期，请先修改截止日期后再恢复")
                new_status = "active"
        elif action == "authorize_push":
            if new_expires and new_expires < current.date().isoformat():
                raise ValueError("规则已过截止日期，无法授权正式推送")
            new_push_auth = 1
            new_push_auth_at = ts
        elif action == "revoke_push":
            new_push_auth = 0
            new_push_auth_at = None
        elif action is not None:
            raise ValueError("不支持的操作")
        elif condition_changed:
            if new_push_auth == 1:
                new_push_auth_at = ts
            if row["status"] in {"triggered", "expired"}:
                if not new_expires or new_expires >= current.date().isoformat():
                    new_status = "active"

        if new_status in {"active", "paused"}:
            _check_duplicate(
                db,
                code=row["code"],
                direction=new_direction,
                target_price=new_price,
                frequency=new_frequency,
                expires_on=new_expires,
                exclude_id=rule_id,
            )

        db.execute(
            "UPDATE alert_rules SET direction=?, target_price=?, frequency=?, expires_on=?, note=?, "
            "status=?, version=?, push_authorized=?, push_authorized_at=?, updated_at=? WHERE id=?",
            (
                new_direction,
                new_price,
                new_frequency,
                new_expires,
                new_note,
                new_status,
                new_version,
                new_push_auth,
                new_push_auth_at,
                ts,
                rule_id,
            ),
        )
        if condition_changed or new_status == "paused" or new_push_auth == 0:
            db.execute(
                "UPDATE alert_events SET state='cancelled', detail=?, updated_at=? "
                "WHERE rule_id=? AND state='pending'",
                ("规则已修改、暂停或撤销推送授权，取消待发事件", ts, rule_id),
            )
    updated = db.execute("SELECT * FROM alert_rules WHERE id=?", (rule_id,)).fetchone()
    return serialize_rule(updated, condition_changed=condition_changed)


def delete_rule(db: sqlite3.Connection, rule_id: int, *, now: datetime | None = None) -> None:
    initialize(db)
    ts = (now or local_now()).isoformat()
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT status FROM alert_rules WHERE id=?", (rule_id,)).fetchone()
        if row is None or row["status"] == "deleted":
            raise RuleNotFoundError("找不到该预警规则")
        db.execute("UPDATE alert_rules SET status='deleted', updated_at=? WHERE id=?", (ts, rule_id))
        db.execute(
            "UPDATE alert_events SET state='cancelled', detail='规则已删除，取消待发事件', updated_at=? "
            "WHERE rule_id=? AND state='pending'",
            (ts, rule_id),
        )


def serialize_rule(
    row: sqlite3.Row,
    *,
    display_status: str | None = None,
    condition_changed: bool = False,
) -> dict[str, object]:
    decimals = int(row["decimals"])
    target_price = int(row["target_price"])
    return {
        "id": row["id"],
        "code": row["code"],
        "market": row["market"],
        "name": row["name"],
        "kind": row["kind"],
        "decimals": decimals,
        "direction": row["direction"],
        "target_price": format_price(target_price, decimals),
        "target_price_int": target_price,
        "condition_text": describe_condition(row["direction"], target_price, decimals),
        "frequency": row["frequency"],
        "frequency_text": "每个交易日一次" if row["frequency"] == "daily" else "仅一次",
        "expires_on": row["expires_on"],
        "note": row["note"],
        "status": row["status"],
        "display_status": display_status or row["status"],
        "version": row["version"],
        "push_authorized": bool(row["push_authorized"]),
        "push_authorized_at": row["push_authorized_at"],
        "last_triggered_at": row["last_triggered_at"],
        "last_triggered_day": row["last_triggered_day"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "recounted": condition_changed,
    }


def serialize_event(row: sqlite3.Row) -> dict[str, object]:
    decimals = int(row["decimals"])
    state_labels = {
        "pending": "待发送",
        "sending": "发送中",
        "accepted": "QQ 已受理",
        "rejected": "平台拒绝",
        "unknown": "结果未知",
        "expired": "过期未发",
        "cancelled": "已取消",
        "recorded": "仅记录",
    }
    return {
        "id": row["id"],
        "rule_id": row["rule_id"],
        "rule_version": row["rule_version"],
        "dedup_period": row["dedup_period"],
        "code": row["code"],
        "name": row["name"],
        "direction": row["direction"],
        "target_price": format_price(int(row["target_price"]), decimals),
        "quote_price": format_price(int(row["quote_price"]), decimals),
        "frequency": row["frequency"],
        "quote_time": row["quote_time"],
        "sample_time": row["sample_time"],
        "submitted_at": row["submitted_at"],
        "responded_at": row["responded_at"],
        "delivery_mode": row["delivery_mode"],
        "state": row["state"],
        "state_label": state_labels.get(row["state"], row["state"]),
        "attempts": row["attempts"],
        "short_code": row["short_code"],
        "detail": row["detail"],
        "message": row["message"],
        "created_at": row["created_at"],
    }


def compute_display_status(
    row: sqlite3.Row,
    *,
    today: date,
    monitoring_open: bool,
    quote_delayed: bool,
    triggered_today: bool,
    code_state: str | None = None,
    service_disabled: bool = False,
    monitor_offline: bool = False,
) -> str:
    status = row["status"]
    if status == "deleted":
        return "已删除"
    if status == "paused":
        return "已暂停"
    if status == "expired" or (row["expires_on"] and row["expires_on"] < today.isoformat()):
        return "已过期"
    if status == "triggered" or triggered_today:
        return "已触发"
    if service_disabled:
        return "已停用"
    if monitor_offline:
        return "服务离线"
    if not monitoring_open:
        return "等待开市"
    if quote_delayed or code_state == "delayed":
        return "行情延迟"
    return "监控中"


def list_rules_and_events(
    db: sqlite3.Connection,
    *,
    today: date | None = None,
    monitoring_open: bool = False,
    quote_delayed: bool = False,
    code_states: dict[str, dict[str, object]] | None = None,
    delivery_mode: str | None = None,
    service_disabled: bool = False,
    monitor_offline: bool = False,
    event_limit: int = 30,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    initialize(db)
    current_day = today or local_now().date()
    day_str = current_day.isoformat()
    triggered_rows = db.execute(
        "SELECT DISTINCT rule_id, rule_version, delivery_mode, dedup_period FROM alert_events "
        "WHERE dedup_period IN (?, 'ONCE') AND state NOT IN ('cancelled')",
        (day_str,),
    ).fetchall()
    triggered_daily = {
        (r["rule_id"], r["rule_version"], r["delivery_mode"])
        for r in triggered_rows
        if r["dedup_period"] == day_str
    }
    triggered_once = {
        (r["rule_id"], r["rule_version"], r["delivery_mode"])
        for r in triggered_rows
        if r["dedup_period"] == "ONCE"
    }
    rule_rows = db.execute(
        "SELECT * FROM alert_rules WHERE status != 'deleted' ORDER BY id DESC"
    ).fetchall()
    states_map = code_states or {}
    rules = []
    for row in rule_rows:
        eff_mode = (
            ("qq" if (delivery_mode == "qq" and int(row["push_authorized"]) == 1) else "record")
            if delivery_mode
            else None
        )
        if eff_mode:
            key = (row["id"], row["version"], eff_mode)
            is_triggered = key in (triggered_daily if row["frequency"] == "daily" else triggered_once)
        else:
            pool = triggered_daily if row["frequency"] == "daily" else triggered_once
            is_triggered = any(rid == row["id"] and ver == row["version"] for rid, ver, _ in pool)
        c_info = states_map.get(row["code"])
        c_state = str(c_info.get("state")) if isinstance(c_info, dict) and c_info.get("state") else None
        rules.append(
            serialize_rule(
                row,
                display_status=compute_display_status(
                    row,
                    today=current_day,
                    monitoring_open=monitoring_open,
                    quote_delayed=quote_delayed,
                    triggered_today=is_triggered,
                    code_state=c_state,
                    service_disabled=service_disabled,
                    monitor_offline=monitor_offline,
                ),
            )
        )
    event_rows = db.execute(
        "SELECT * FROM alert_events ORDER BY id DESC LIMIT ?",
        (event_limit,),
    ).fetchall()
    events = [serialize_event(row) for row in event_rows]
    return rules, events


def expire_outdated_rules(db: sqlite3.Connection, today: date, *, now: datetime | None = None) -> int:
    ts = (now or local_now()).isoformat()
    with db:
        cur = db.execute(
            "UPDATE alert_rules SET status='expired', updated_at=? "
            "WHERE status='active' AND expires_on IS NOT NULL AND expires_on < ?",
            (ts, today.isoformat()),
        )
        return cur.rowcount


def recover_inflight_events(
    db: sqlite3.Connection,
    *,
    now: datetime | None = None,
    stale_after_seconds: int = DEFAULT_TTL_SECONDS,
    force_all: bool = False,
) -> int:
    """Mark crashed/stuck 'sending' events as 'unknown'; never blindly resend."""
    initialize(db)
    current = now or local_now()
    cutoff = (current - timedelta(seconds=stale_after_seconds)).isoformat()
    with db:
        if force_all:
            cur = db.execute(
                "UPDATE alert_events SET state='unknown', detail=?, updated_at=? WHERE state='sending'",
                ("发送中服务重启，结果未知，禁止自动重发", current.isoformat()),
            )
        else:
            cur = db.execute(
                "UPDATE alert_events SET state='unknown', detail=?, updated_at=? "
                "WHERE state='sending' AND COALESCE(submitted_at, updated_at) <= ?",
                ("发送超时或中断，结果未知，禁止自动重发", current.isoformat(), cutoff),
            )
        return cur.rowcount


def _price_matches(direction: str, quote_price: int, target_price: int) -> bool:
    if direction == "lte":
        return quote_price <= target_price
    return quote_price >= target_price


def evaluate_snapshot(
    db: sqlite3.Connection,
    snapshot: QuoteSnapshot,
    session_day: date,
    *,
    delivery_mode: str = "record",
    now: datetime | None = None,
) -> list[int]:
    """Evaluate all active rules for snapshot.code and insert deduped events atomically."""
    initialize(db)
    current = now or snapshot.sample_time
    day_str = session_day.isoformat()
    ts = current.isoformat()
    created_ids: list[int] = []
    with db:
        db.execute("BEGIN IMMEDIATE")
        rules = db.execute(
            "SELECT * FROM alert_rules WHERE status='active' AND code=? "
            "AND (expires_on IS NULL OR expires_on >= ?) ORDER BY id ASC",
            (snapshot.code, day_str),
        ).fetchall()
        for rule in rules:
            if not _price_matches(rule["direction"], snapshot.last_price, int(rule["target_price"])):
                continue
            # Only formally authorized rules may dispatch QQ alerts; observation rules stay record-only
            rule_mode = "qq" if (delivery_mode == "qq" and int(rule["push_authorized"]) == 1) else "record"
            quote_time_iso = snapshot.quote_time.isoformat()
            if rule_mode == "qq":
                # P1-5: formal push requires persisted push_authorized_at and quote_time >= push_authorized_at
                auth_at_raw = rule["push_authorized_at"]
                if not auth_at_raw:
                    continue
                if snapshot.quote_time < datetime.fromisoformat(auth_at_raw):
                    continue
                # Same-quote cross-mode guard: do not fire formal QQ on a quote already seen in record mode
                prev_rec = db.execute(
                    "SELECT MAX(quote_time) AS last_qt FROM alert_events "
                    "WHERE rule_id=? AND rule_version=? AND delivery_mode='record' AND state != 'cancelled'",
                    (rule["id"], rule["version"]),
                ).fetchone()
                if prev_rec is not None and prev_rec["last_qt"] and quote_time_iso <= prev_rec["last_qt"]:
                    continue
            dedup_period = day_str if rule["frequency"] == "daily" else "ONCE"
            _, body = format_alert_message(
                name=rule["name"],
                code=rule["code"],
                decimals=int(rule["decimals"]),
                direction=rule["direction"],
                target_price=int(rule["target_price"]),
                quote_price=snapshot.last_price,
                quote_time=snapshot.quote_time,
                frequency=rule["frequency"],
            )
            initial_state = "pending" if rule_mode == "qq" else "recorded"
            if rule_mode == "qq":
                initial_detail = None
            elif delivery_mode == "qq":
                initial_detail = "观察规则未授权正式推送，仅记录"
            else:
                initial_detail = "仅记录模式，未向 QQ 发送"
            cur = db.execute(
                "INSERT OR IGNORE INTO alert_events "
                "(rule_id, rule_version, dedup_period, code, name, decimals, direction, target_price, "
                "quote_price, frequency, quote_time, sample_time, delivery_mode, state, detail, message, "
                "created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    rule["id"],
                    rule["version"],
                    dedup_period,
                    rule["code"],
                    rule["name"],
                    rule["decimals"],
                    rule["direction"],
                    rule["target_price"],
                    snapshot.last_price,
                    rule["frequency"],
                    quote_time_iso,
                    snapshot.sample_time.isoformat(),
                    rule_mode,
                    initial_state,
                    initial_detail,
                    body,
                    ts,
                    ts,
                ),
            )
            if cur.rowcount == 1:
                created_ids.append(int(cur.lastrowid))
                # Only permanently close a 'once' rule on formal push delivery;
                # in record mode keep status='active' so switching record->push does not
                # consume formal trigger quota (record mode still dedups via UNIQUE key).
                next_status = "triggered" if (rule["frequency"] == "once" and rule_mode == "qq") else "active"
                db.execute(
                    "UPDATE alert_rules SET status=?, last_triggered_at=?, last_triggered_day=?, updated_at=? "
                    "WHERE id=?",
                    (next_status, ts, day_str, ts, rule["id"]),
                )
    return created_ids


def _is_retryable_rejection(detail: str) -> bool:
    lowered = detail.lower()
    return any(token in detail for token in ("尚未提交", "限流")) or any(
        token in lowered for token in ("429", "rate", "too many")
    )


def dispatch_pending_events(
    db: sqlite3.Connection,
    client: Sender | None,
    *,
    now_fn: Callable[[], datetime] = local_now,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
) -> list[tuple[int, str]]:
    """Atomically claim and send pending events; never send stale, paused, deleted, or superseded events."""
    initialize(db)
    results: list[tuple[int, str]] = []
    rows = db.execute(
        "SELECT id FROM alert_events WHERE state='pending' ORDER BY id ASC LIMIT 20"
    ).fetchall()
    for item in rows:
        event_id = int(item["id"])
        now = now_fn()
        with db:
            db.execute("BEGIN IMMEDIATE")
            ev = db.execute("SELECT * FROM alert_events WHERE id=?", (event_id,)).fetchone()
            if ev is None or ev["state"] != "pending":
                continue
            sample_dt = datetime.fromisoformat(ev["sample_time"])
            if (now - sample_dt).total_seconds() > ttl_seconds:
                db.execute(
                    "UPDATE alert_events SET state='expired', detail=?, updated_at=? WHERE id=? AND state='pending'",
                    (f"超过 {ttl_seconds} 秒发送有效期，已过期未发", now.isoformat(), event_id),
                )
                results.append((event_id, "expired"))
                continue

            rule = db.execute(
                "SELECT status, version, frequency, push_authorized, push_authorized_at FROM alert_rules WHERE id=?",
                (ev["rule_id"],),
            ).fetchone()
            auth_time_ok = (
                rule is not None
                and bool(rule["push_authorized_at"])
                and datetime.fromisoformat(ev["quote_time"]) >= datetime.fromisoformat(rule["push_authorized_at"])
            )
            valid_rule = (
                rule is not None
                and int(rule["version"]) == int(ev["rule_version"])
                and int(rule["push_authorized"]) == 1
                and auth_time_ok
                and (
                    rule["status"] == "active"
                    or (rule["frequency"] == "once" and rule["status"] == "triggered")
                )
            )
            if not valid_rule:
                db.execute(
                    "UPDATE alert_events SET state='cancelled', detail=?, updated_at=? WHERE id=? AND state='pending'",
                    ("发送前复核发现规则已暂停、删除或版本已更新", now.isoformat(), event_id),
                )
                results.append((event_id, "cancelled"))
                continue

            if client is None:
                db.execute(
                    "UPDATE alert_events SET state='recorded', detail=?, updated_at=? WHERE id=? AND state='pending'",
                    ("QQ 通道未启用或未绑定，仅记录", now.isoformat(), event_id),
                )
                results.append((event_id, "recorded"))
                continue

            claimed = db.execute(
                "UPDATE alert_events SET state='sending', attempts=attempts+1, submitted_at=?, updated_at=? "
                "WHERE id=? AND state='pending'",
                (now.isoformat(), now.isoformat(), event_id),
            ).rowcount
            if not claimed:
                continue
            attempts = int(ev["attempts"]) + 1
            message = ev["message"]

        # Network send strictly outside DB transaction
        try:
            short_code = client.send(ALERT_TITLE, message)
        except Rejected as exc:
            resp_now = now_fn()
            detail = str(exc)
            if _is_retryable_rejection(detail) and attempts < max_attempts and (
                (resp_now - sample_dt).total_seconds() <= ttl_seconds
            ):
                with db:
                    db.execute(
                        "UPDATE alert_events SET state='pending', detail=?, responded_at=?, updated_at=? "
                        "WHERE id=? AND state='sending'",
                        (f"待重试({attempts}/{max_attempts}): {detail}", resp_now.isoformat(), resp_now.isoformat(), event_id),
                    )
                results.append((event_id, "pending"))
            else:
                with db:
                    db.execute(
                        "UPDATE alert_events SET state='rejected', detail=?, responded_at=?, updated_at=? "
                        "WHERE id=? AND state='sending'",
                        (detail, resp_now.isoformat(), resp_now.isoformat(), event_id),
                    )
                results.append((event_id, "rejected"))
            continue
        except (PushError, TimeoutError, OSError) as exc:
            resp_now = now_fn()
            with db:
                db.execute(
                    "UPDATE alert_events SET state='unknown', detail=?, responded_at=?, updated_at=? "
                    "WHERE id=? AND state='sending'",
                    (str(exc), resp_now.isoformat(), resp_now.isoformat(), event_id),
                )
            results.append((event_id, "unknown"))
            continue

        resp_now = now_fn()
        with db:
            db.execute(
                "UPDATE alert_events SET state='accepted', short_code=?, detail=NULL, responded_at=?, updated_at=? "
                "WHERE id=? AND state='sending'",
                (short_code, resp_now.isoformat(), resp_now.isoformat(), event_id),
            )
        results.append((event_id, "accepted"))
    return results


class AlertMonitor:
    """Independent polling engine for price alerts; shares no connection with briefing loop."""

    def __init__(
        self,
        settings: Settings,
        config: AlertConfig,
        provider: QuoteProvider,
        *,
        sender_factory: Callable[[], Sender | None] | None = None,
        delivery_mode: str = "record",
        now_fn: Callable[[], datetime] = local_now,
        max_staleness: timedelta = DEFAULT_MAX_STALENESS,
    ):
        self.settings = settings
        self.config = config
        self.provider = provider
        self.sender_factory = sender_factory
        self.delivery_mode = delivery_mode
        self.now_fn = now_fn
        self.max_staleness = max_staleness
        self._last_seen: dict[str, tuple[datetime, int]] = {}
        self._last_day: date | None = None
        self._skip_counts: dict[str, int] = {}
        self._lock = threading.Lock()

    def _active_codes(self, db: sqlite3.Connection, today: date) -> list[str]:
        rows = db.execute(
            "SELECT DISTINCT code FROM alert_rules WHERE status='active' "
            "AND (expires_on IS NULL OR expires_on >= ?) ORDER BY code",
            (today.isoformat(),),
        ).fetchall()
        return [row["code"] for row in rows]

    def _flush_pending(self, db: sqlite3.Connection) -> list[tuple[int, str]]:
        client = self.sender_factory() if (self.delivery_mode == "qq" and self.sender_factory) else None
        return dispatch_pending_events(
            db,
            client,
            now_fn=self.now_fn,
            ttl_seconds=self.config.ttl_seconds,
            max_attempts=self.config.max_attempts,
        )

    def _classify_code_skip(
        self, code: str, reason: str, received_at: datetime
    ) -> dict[str, object]:
        if reason == "重复行情":
            prev = self._last_seen.get(code)
            if prev is not None and (received_at - prev[0]) <= self.max_staleness:
                return {"state": "ok", "reason": "", "quote_time": prev[0].isoformat()}
            return {"state": "delayed", "reason": "行情长时间未更新"}
        if reason == "停牌":
            return {"state": "suspended", "reason": reason}
        return {"state": "delayed", "reason": reason}

    def step(self, db: sqlite3.Connection) -> dict[str, object]:
        """Run one poll + evaluate + dispatch cycle. Pending queue is always flushed."""
        with self._lock:
            initialize(db)
            now = self.now_fn()
            today = now.date()
            if self._last_day != today:
                self._last_seen.clear()
                self._skip_counts.clear()
                self._last_day = today

            expire_outdated_rules(db, today, now=now)
            recover_inflight_events(db, now=now, stale_after_seconds=self.config.ttl_seconds)

            summary: dict[str, object] = {
                "checked_at": now.isoformat(),
                "heartbeat_at": now.isoformat(),
                "monitoring_open": False,
                "calendar_ok": True,
                "calendar_reason": "",
                "quote_ok": True,
                "quote_reason": "",
                "code_states": {},
                "triggered": [],
                "dispatched": [],
                "skipped": {},
            }

            try:
                calendar = TradingCalendar(db, self.settings)
                try:
                    is_open = calendar.is_open(today)
                except CalendarUnavailable as exc:
                    summary["calendar_ok"] = False
                    summary["calendar_reason"] = str(exc)
                    return summary

                session = in_monitor_window(now) if is_open else None
                if not is_open or session is None:
                    summary["calendar_reason"] = "非交易日" if not is_open else "非交易时段"
                    return summary

                summary["monitoring_open"] = True
                codes = self._active_codes(db, today)
                if not codes:
                    return summary

                try:
                    snapshots = self.provider.fetch_snapshots(codes)
                except QuoteError as exc:
                    summary["quote_ok"] = False
                    summary["quote_reason"] = str(exc)
                    return summary

                # Always use post-response arrival time for freshness & session checks (P0-2)
                received_at = self.now_fn()
                summary["checked_at"] = received_at.isoformat()
                summary["heartbeat_at"] = received_at.isoformat()
                eval_day = received_at.date()
                if in_monitor_window(received_at) is None:
                    summary["monitoring_open"] = False
                    summary["calendar_reason"] = "响应到达时已过交易时段"
                    return summary

                triggered_all: list[int] = []
                skipped_round: dict[str, str] = {}
                code_states: dict[str, dict[str, object]] = {}
                delayed_reasons: list[str] = []

                for code in codes:
                    snap = snapshots.get(code)
                    if snap is None:
                        reason = "未返回报价"
                        skipped_round[code] = reason
                        self._skip_counts[reason] = self._skip_counts.get(reason, 0) + 1
                        code_states[code] = {"state": "delayed", "reason": reason}
                        delayed_reasons.append(f"{code}:{reason}")
                        continue
                    arrived_snap = replace(snap, sample_time=received_at)
                    ok, reason = validate_snapshot(
                        arrived_snap,
                        code,
                        eval_day,
                        received_at,
                        last_seen=self._last_seen.get(code),
                        max_staleness=self.max_staleness,
                    )
                    if not ok:
                        reason_text = reason or "无效行情"
                        skipped_round[code] = reason_text
                        self._skip_counts[reason_text] = self._skip_counts.get(reason_text, 0) + 1
                        cs = self._classify_code_skip(code, reason_text, received_at)
                        code_states[code] = cs
                        if cs["state"] == "delayed":
                            delayed_reasons.append(f"{code}:{cs['reason']}")
                        continue
                    self._last_seen[code] = (arrived_snap.quote_time, arrived_snap.last_price)
                    code_states[code] = {
                        "state": "ok",
                        "reason": "",
                        "quote_time": arrived_snap.quote_time.isoformat(),
                    }
                    triggered = evaluate_snapshot(
                        db,
                        arrived_snap,
                        eval_day,
                        delivery_mode=self.delivery_mode,
                        now=received_at,
                    )
                    triggered_all.extend(triggered)

                summary["triggered"] = triggered_all
                summary["skipped"] = skipped_round
                summary["skip_totals"] = dict(self._skip_counts)
                summary["code_states"] = code_states
                if delayed_reasons:
                    summary["quote_ok"] = False
                    summary["quote_reason"] = "、".join(delayed_reasons[:3])
                return summary
            finally:
                # Always flush pending retries/expiries independent of active rules or quote errors (P0-1)
                summary["dispatched"] = self._flush_pending(db)
                hb_now = self.now_fn()
                summary["heartbeat_at"] = hb_now.isoformat()
                set_runtime(db, "status", summary, now=hb_now)


def run_alert_loop(
    settings: Settings,
    config: AlertConfig,
    *,
    delivery_mode: str,
    sender_factory: Callable[[], Sender | None] | None,
    stop_event: threading.Event,
    provider: QuoteProvider | None = None,
) -> None:
    quote_provider = provider or make_quote_provider(config.quote_provider)
    monitor = AlertMonitor(
        settings,
        config,
        quote_provider,
        sender_factory=sender_factory,
        delivery_mode=delivery_mode,
    )
    with connect(settings.db_path) as db:
        initialize(db)
        recovered = recover_inflight_events(db, force_all=True)
        if recovered:
            LOG.warning("价格预警启动恢复：将 %d 条发送中事件标为结果未知", recovered)
    LOG.info(
        "价格预警监控已启动｜投递模式=%s｜周期=%ds｜行情源=%s",
        delivery_mode,
        config.poll_seconds,
        quote_provider.name,
    )
    while not stop_event.is_set():
        try:
            with connect(settings.db_path) as db:
                monitor.step(db)
        except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
            LOG.warning("价格预警轮询异常，稍后重试 (%s)", type(exc).__name__)
        stop_event.wait(config.poll_seconds)

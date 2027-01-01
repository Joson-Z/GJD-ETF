"""Produce at most one claimed message per invocation. No QQ credentials here."""
import json
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

from etf_monitor.quotes import make_quote_provider
from tools.paper_forward_integrity import is_official_session
if __package__:
    from .strategy_brief import (BJ, CODES, SEP, observe, plan_text, read_batch,
                                 settlement_text, timestamp, valid_quote, watch_text)
else:  # Deployed as two standalone, read-only files mounted in the simulator.
    from strategy_brief import (BJ, CODES, SEP, observe, plan_text, read_batch,
                                settlement_text, timestamp, valid_quote, watch_text)

SLOTS = {"09:00": "盘前计划", "09:40": "开盘观察", "11:00": "上午跟踪",
         "13:00": "午间复核", "14:30": "尾盘预览", "15:00": "收盘初核"}
NOTE = "仅模拟参考，未连接实盘"
OBSERVATION = "接近指价差 ≤0.5%\n触价看日内高低价\n触价不等于成交"


def mobile_body(text, kind):
    footer = NOTE
    if kind == "watch" or kind in SLOTS and kind != "09:00":
        footer = OBSERVATION + "\n" + NOTE
    sep_footer = "\n\n" + SEP + "\n" + footer
    # Preserve the five-strategy summary and the disclaimer, clipping only whole blocks.
    limit = 1450 - len(sep_footer)
    if len(text) > limit:
        tail = "\n\n部分明细省略，请查观潮"
        cut = text[:limit-len(tail)]
        boundary = cut.rfind("\n\n")
        if boundary < 0:
            boundary = cut.rfind("\n")
        text = (cut[:boundary] if boundary >= 0 else "").rstrip() + tail
    return text + sep_footer


def slot(now):
    hm = now.strftime("%H:%M")
    if not is_official_session(now.date()):
        return ""
    if hm in SLOTS:
        return hm
    if "09:31" <= hm <= "11:30" or "13:01" <= hm <= "14:59":
        return "watch"
    if "21:11" <= hm <= "23:59":
        return "final"
    return ""


def init(db):
    db.execute("CREATE TABLE IF NOT EXISTS claims(id TEXT PRIMARY KEY, claimed TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS seen(day TEXT, k TEXT, stage TEXT, PRIMARY KEY(day,k))")


def claim(db, now, kind, text, events, baseline=False, *, delayed=False):
    day = now.date().isoformat()
    ident = "launch-test-v1" if kind == "test" else day + "/" + kind
    if kind == "watch":
        ident += now.strftime("/%H:%M")
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM claims WHERE id=?", (ident,)).fetchone():
            return
        changes = []
        for key, (stage, detail) in events.items():
            old = db.execute("SELECT stage FROM seen WHERE day=? AND k=?", (day, key)).fetchone()
            if old and old[0] in (stage, "触价"):
                continue
            db.execute("INSERT OR REPLACE INTO seen VALUES(?,?,?)", (day, key, stage))
            changes.append((stage, detail))
        if kind == "watch":
            if baseline or not changes:
                return
            text = watch_text(changes)
        if db.execute("INSERT OR IGNORE INTO claims VALUES(?,?)",
                      (ident, now.isoformat())).rowcount != 1:
            return
    label = {"watch": "价格变化", "warning": "对账延迟", "final": "晚间结算", "test": "上线测试"}.get(kind, SLOTS.get(kind))
    if delayed:
        label = "对账延迟"
    return {"id": ident, "at": now.isoformat(), "title": f"观潮模拟｜{label}\n{now:%m-%d %H:%M}",
            "body": mobile_body(text, "warning" if delayed else kind)}


def produce(db, root, now, since, test=False):
    kind = "test" if test else slot(now)
    if not kind or now < since or (not test and now.replace(second=0, microsecond=0) < since):
        return
    if kind == "final" and db.execute("SELECT 1 FROM claims WHERE id=?",
                                      (f"{now.date()}/final",)).fetchone():
        return
    try:
        plans, final = read_batch(root, now, kind == "final")
    except (KeyError, ValueError, TypeError, IndexError, OverflowError, OSError, sqlite3.Error):
        if test:
            raise
        if kind == "watch" or (kind == "final" and now.hour < 23):
            print("waiting for verified ledger", file=sys.stderr)
            return
        warning = "五策略对账暂未通过\n暂停展示操作，请查观潮"
        return claim(db, now, "warning" if kind == "final" else kind, warning, {}, delayed=True)
    if test:
        text = "仅验证通道 · 盘前样例\n\n" + plan_text(plans)
        return claim(db, now, kind, text, {})
    if kind == "final":
        return claim(db, now, kind, settlement_text(plans, final), {})
    if kind == "09:00":
        return claim(db, now, kind, plan_text(plans), {})
    try:
        quotes = make_quote_provider("tencent,sina").fetch_snapshots(CODES, now=now.replace(tzinfo=None))
    except Exception as exc:
        print(type(exc).__name__, file=sys.stderr)
        quotes = {}
    text, events = observe(plans, quotes, now)
    if kind == "14:30":
        text += "\n\n均线比较仅供观察\n次日计划待收盘重算"
    if kind == "15:00":
        text += "\n\n尾盘快照可能延迟\n成交待晚间对账"
    baseline = since.date() == now.date() and since.strftime("%H:%M") >= "09:30"
    if baseline and kind == "watch":
        # First sample per instrument establishes a floor after a mid-session launch.
        with db:
            for code in CODES:
                if not valid_quote(quotes.get(code), now):
                    continue
                if db.execute("INSERT OR IGNORE INTO claims VALUES(?,?)",
                              (f"{now.date()}/baseline/{code}", now.isoformat())).rowcount:
                    for k in list(events):
                        if k.startswith(code + "/"):
                            db.execute("INSERT OR REPLACE INTO seen VALUES(?,?,?)",
                                       (str(now.date()), k, events.pop(k)[0]))
    return claim(db, now, kind, text, events)


if __name__ == "__main__":
    out = Path("/out")
    since = timestamp((out / "enabled").read_text().strip())
    db = sqlite3.connect(out / "claims.sqlite")
    init(db)
    message = produce(db, Path("/ledger"), datetime.now(BJ), since, sys.argv[1:] == ["--test"])
    if message:
        print(json.dumps(message, ensure_ascii=False))

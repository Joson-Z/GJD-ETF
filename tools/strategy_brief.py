"""Read-only, version-pinned simulation digest. Never writes a forward ledger."""
import hashlib
import json
import math
import sqlite3
from contextlib import closing
from datetime import datetime
from zoneinfo import ZoneInfo

from tools.paper_forward_integrity import previous_official_session, next_official_session

BJ = ZoneInfo("Asia/Shanghai")
BATCH = "cmp-20261228"
CODES = ("588170", "512480", "515980", "562500", "510300")
RULES = (
    ("Q001_TREND_CAP_SHIELD", 4, "护盾"),
    ("Q002_TREND_CAP_HUNTER_SHADOW", 4, "伏击"),
    ("Q003_NAIVE_MA40_CAP", 3, "均线"),
    ("Q004_LEFT_D_BATCH", 2, "D左侧"),
    ("Q005_MOMENTUM_ROTATION", 2, "动量"),
)
PROTOCOLS = (
    "f8ac44eacc21eb177328311ea18eb71b08342ec3bd60a1545ccc955cd206150f",
    "b185aaeb9d75805caa6bc0d339f8e8c52dbef804baa097499e9acbca63df7243",
)
LABEL = dict(open_buy="开盘买", open_sell="开盘卖", stop_sell="止损",
             limit_sell="卖", limit_buy="买", hold_flat="空仓", hold_position="持有")


def require(ok):
    if not ok:
        raise ValueError("incomplete or inconsistent comparison batch")


def timestamp(raw):
    dt = datetime.fromisoformat(raw)
    require(dt.tzinfo is not None)
    return dt.astimezone(BJ)


def valid_price(value):
    return type(value) in (int, float) and 0 < value < 10000 and math.isfinite(value)


def validate_fill(fill):
    require(isinstance(fill, dict) and fill.get("side") in ("buy", "sell")
            and type(fill.get("shares")) is int and fill["shares"] > 0
            and valid_price(fill.get("price")))


def rows(db, kind, day):
    key, col = {"plans": ("plan_key", "target_day"), "states": ("state_key", "as_of_day"),
                "settlements": ("settle_key", "target_day")}[kind]
    found = db.execute(f"SELECT * FROM forward_{kind} WHERE {col}=? AND {key} LIKE ?",
                       (day, BATCH + ":%")).fetchall()
    expected = {f"{BATCH}:{day}:{sid}:v{v}:{code}": (i, code)
                for i, (sid, v, _) in enumerate(RULES) for code in CODES}
    require(len(found) == len(expected) and {r[key] for r in found} == expected.keys())
    result = {}
    for r in found:
        i, code = expected[r[key]]
        require((r["strategy_id"], r["rule_version"], r["code"]) == (*RULES[i][:2], code))
        if kind != "states":
            require(r["protocol_sha256"] == PROTOCOLS[int(i >= 3)])
        result[i, code] = r
    return result


def read_batch(root, now, evening=False):
    day = now.date().isoformat()
    prev = previous_official_session(day)
    due = day if evening else prev
    report = json.loads((root / "paper-forward.json").read_text("utf8"))
    r = report["batch_reports"][BATCH]
    checked = timestamp(r["checked_at"])
    require(report["zero_real_capital"] is True and r["batch_id"] == BATCH
            and r["status"] in ("complete", "not_due") and r["exit_code"] == 0
            and r["latest_complete_day"] == r["due_day"] == due
            and r["next_plan_day"] == next_official_session(due)
            and r["expected_count"] == r["settled_count"] == 25
            and r["next_plan_actual"] == r["next_plan_expected"] == 25
            and r["missing_keys"] == r["extra_keys"] == r["issues"] == []
            and checked <= now and checked.isoformat()[:16] >= due+"T15:00")
    uri = (root / "paper_forward.sqlite").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        rec = db.execute("SELECT * FROM forward_reconciliations WHERE batch_id=? "
                         "ORDER BY rowid DESC LIMIT 1", (BATCH,)).fetchone()
        require(rec and all(rec[k] == r[k] for k in (
            "checked_at", "due_day", "status", "exit_code", "settled_count",
            "trade_fill_count", "next_plan_actual", "expected_count", "next_plan_expected",
            "latest_complete_day")) and json.loads(rec["issues_json"]) == [])
        plans = rows(db, "plans", day)
        for (i, code), p in plans.items():
            raw = p["orders_json"]
            payload = f"{prev}|{day}|{RULES[i][0]}|{code}|{p['signal_close']:.6f}|{raw}"
            created = timestamp(p["created_at"])
            require(p["signal_day"] == prev and created <= checked
                    and prev+"T15:00" <= created.isoformat()[:16] < day + "T09:25"
                    and valid_price(p["signal_close"])
                    and hashlib.sha256(payload.encode()).hexdigest()[:16] == p["plan_digest"])
            orders = json.loads(raw)
            require(isinstance(orders, list) and orders)
            for o in orders:
                require(isinstance(o, dict) and o["action"] in LABEL)
                if o["action"].startswith(("stop_", "limit_")):
                    require(valid_price(o["price"]))
        if not evening:
            return plans, None
        settled = rows(db, "settlements", day)
        states = rows(db, "states", prev)
        require(sum(s["fill_count"] for s in settled.values()) == r["trade_fill_count"])
        for key, s in settled.items():
            stamp = timestamp(s["settled_at"])
            fills = json.loads(s["fills_json"])
            require(s["signal_day"] == prev and stamp <= checked and stamp.isoformat()[:16] >= day+"T15:00"
                    and timestamp(states[key]["recorded_at"]) <= stamp
                    and isinstance(fills, list) and len(fills) == s["fill_count"]
                    and math.isfinite(states[key]["equity"]) and states[key]["equity"] > 0
                    and math.isfinite(s["end_equity"]) and s["end_equity"] >= 0)
            actions = {o["action"] for o in json.loads(plans[key]["orders_json"])}
            for fill in fills:
                validate_fill(fill)
                require(any(action.endswith("_"+fill["side"]) for action in actions))
        return plans, (settled, states)


# Display units, not bytes. A typical 360px chat bubble has room for 12–14 Han glyphs.
NAMES = {"588170": "半导设备", "512480": "半导体", "515980": "人工智能",
         "562500": "机器人", "510300": "沪深300"}
WIDTH = 24
SEP = "──────────"


def etf_label(code):
    return f"{NAMES[code]} {code}" if code in NAMES else code


def width(text):
    return sum(1 if ch.isascii() else 2 for ch in text)


def pack(tokens, *, indent="", sep=" "):
    """Keep a price, quantity or code intact on narrow screens."""
    lines = []
    line = ""
    for token in tokens:
        if not token:
            continue
        combined = line + (sep if line else indent) + token
        if line and width(combined) > WIDTH:
            lines.append(line)
            combined = indent + token
        line = combined
    if line:
        lines.append(line)
    return lines


def describe(o):
    action = o["action"]
    if action in ("stop_sell", "limit_sell", "limit_buy"):
        return {"limit_buy": "限买", "limit_sell": "限卖", "stop_sell": "止损"}[action] + f" {o['price']:.3f}"
    return LABEL[action]


def plan_text(plans):
    summary, details = [], []
    active = 0
    for i, (sid, _, name) in enumerate(RULES):
        orders, held, flat = [], [], []
        for code in CODES:
            items = json.loads(plans[i, code]["orders_json"])
            if all(o["action"] == "hold_flat" for o in items):
                flat.append(code)
            elif all(o["action"] == "hold_position" for o in items):
                held.append(code)
            else:
                orders.append((code, items))
        active += len(orders)
        states = [f"有单{len(orders)}"] if orders else []
        if held:
            states.append(f"持有{len(held)}")
        if flat:
            states.append(f"空仓{len(flat)}")
        one = f"· {name}｜{' '.join(states)}"
        if width(one) <= WIDTH:
            summary.append(one)
        else:
            summary.append(f"· {name}")
            summary.extend(pack(states, indent="  ", sep=" · "))
        if orders or (held and flat):
            block = [f"【{name}】"]
            for idx, (code, items) in enumerate(orders):
                if idx:
                    block.append("")
                block.append(f"▸ {etf_label(code)}")
                for o in items:
                    block.extend(pack([describe(o)], indent="  "))
            if held and flat:
                if orders:
                    block.append("")
                for label, codes in (("持有", held), ("空仓", flat)):
                    if len(codes) == 1 and width(f"· {label}：{etf_label(codes[0])}") <= WIDTH:
                        block.append(f"· {label}：{etf_label(codes[0])}")
                    else:
                        block.append(f"· {label}")
                        block.extend(f"  {etf_label(c)}" for c in codes)
            if details:
                details.append("")
            details.extend(block)
    lines = [f"25 项计划 · {active} 项有单" if active else "25 项计划均无新单"]
    if active:
        lines.append("计划价单位为元")
    lines.extend(["", SEP, "【策略概览】", *summary])
    if details:
        lines.extend(["", SEP, *details])
    return "\n".join(lines)


def quote_state(o, q):
    action = o["action"]
    if action.startswith("hold_"):
        return ""
    if action.startswith("open_"):
        return "开盘待核"
    up = action == "limit_sell"
    extreme = q.high_price if up else q.low_price
    target = round(o["price"] * 10000)
    if (extreme >= target if up else extreme <= target):
        return "触价"
    if abs(q.last_price - target) * 200 <= target:
        return "接近"
    return "未到"


def valid_quote(q, now):
    if not q or q.status != "trading" or not 0 < q.low_price <= q.last_price <= q.high_price or q.volume <= 0:
        return False
    hm = now.strftime("%H:%M")
    ref = now.replace(tzinfo=None)
    if "11:30" <= hm < "13:00" or (hm == "13:00" and q.quote_time.hour == 11):
        ref = ref.replace(hour=11, minute=30, second=0, microsecond=0)
    return -5 <= (ref - q.quote_time).total_seconds() <= 150


def watch_text(changes):
    changes = sorted(changes, key=lambda x: ("止损" not in x[1], x[0] != "触价"))
    touched = sum(stage == "触价" for stage, _ in changes)
    lines = [f"触价 {touched} 项 · 接近 {len(changes)-touched} 项", "", SEP]
    last = None
    for _, detail in changes:
        header, sep, body = detail.partition("\n\n")
        if not sep:
            header, _, body = detail.partition("\n")
        if header != last:
            if last is not None:
                lines.append("")
            lines.append(header)
        if body:
            lines.append(body)
        last = header
    return "\n".join(lines)


def observe(plans, quotes, now):
    blocks, events = [], {}
    missing = []
    for code in CODES:
        q = quotes.get(code)
        if not valid_quote(q, now):
            missing.append(code)
            continue
        header = f"▸ {etf_label(code)}\n  现价 {q.last_price/10000:.3f} · {q.quote_time:%H:%M}"
        alerts, sides = [], {}
        for i, (_, _, name) in enumerate(RULES):
            for o in json.loads(plans[i, code]["orders_json"]):
                state = quote_state(o, q)
                if state in ("", "未到"):
                    continue
                act = o["action"]
                label = "待核" if state == "开盘待核" else state
                detail = "\n".join(pack([name, label, describe(o)], indent="  "))
                alerts.append((act != "stop_sell", state != "触价", detail))
                if state in ("触价", "开盘待核"):
                    sides.setdefault("买" if act.endswith("buy") else "卖", set()).add(max(i, 2))
                if state in ("触价", "接近"):
                    key = f"{code}/{i}/{act}/{o['price']}"
                    events[key] = (state, header + "\n\n" + detail)
        tag = "买卖并存" if len(sides) > 1 else ""
        if len(sides) == 1 and len(next(iter(sides.values()))) > 1:
            tag = "多类同向" + next(iter(sides))
        lines = [header]
        if tag:
            lines.append(f"  信号：{tag}")
        elif not alerts:
            lines.append("  无临近或触价")
        if now.strftime("%H:%M") == "14:30":
            ma = plans[2, code]["ma40"]
            if ma and ma > 0:
                lines.extend(pack(["较昨MA40", f"{(q.last_price/10000/ma-1)*100:+.1f}%"], indent="  "))
        lines.extend(detail for _, _, detail in sorted(alerts))
        priority = min((row[:2] for row in alerts), default=(True, True))
        blocks.append(((*priority, not alerts), "\n".join(lines)))
    lines = [f"行情 {len(blocks)}/5 · 现价单位元"]
    if missing:
        lines.append("缺失或过期：")
        lines.extend(f"  {etf_label(c)}" for c in missing)
    if blocks:
        lines.extend(["", SEP])
        for idx, (_, block) in enumerate(sorted(blocks, key=lambda r: r[0])):
            if idx:
                lines.append("")
            lines.append(block)
    return "\n".join(lines), events


def settlement_text(plans, final):
    settled, states = final
    summary, trades, misses = [], [], []
    for i, (_, _, name) in enumerate(RULES):
        before = sum(states[i, c]["equity"] for c in CODES)
        after = sum(settled[i, c]["end_equity"] for c in CODES)
        missed = []
        count = 0
        for code in CODES:
            row = settled[i, code]
            for fill in json.loads(row["fills_json"]):
                validate_fill(fill)
                side = {"buy": "买", "sell": "卖"}[fill["side"]]
                count += 1
                if trades:
                    trades.append("")
                trades.extend(pack([f"▸ {name}", etf_label(code)]))
                trades.extend(pack([f"{side} {fill['shares']}份", f"@{fill['price']:.3f}"], indent="  "))
            if not row["fill_count"] and any(not o["action"].startswith("hold_")
                                            for o in json.loads(plans[i, code]["orders_json"])):
                missed.append(code)
        base = f"· {name} {(after/before-1)*100:+.2f}%｜"
        if count == 0:
            tag = "无成交" if width(base + "无成交") <= WIDTH else "0笔"
        else:
            tag = f"成交{count}笔" if width(base + f"成交{count}笔") <= WIDTH else f"{count}笔"
        summary.append(base + tag)
        if missed:
            if misses:
                misses.append("")
            misses.append(f"▸ {name}")
            misses.extend(f"  {etf_label(c)}" for c in missed)
    lines = ["模拟结算 25/25", "组合日收益 · 成交情况", "", SEP, "【今日收益】", *summary]
    if trades:
        lines.extend(["", SEP, "【模拟成交】", *trades])
    else:
        lines.extend(["", SEP, "【模拟成交】", "今日无模拟成交"])
    if misses:
        lines.extend(["", SEP, "【有单零成交】", *misses])
    return "\n".join(lines)

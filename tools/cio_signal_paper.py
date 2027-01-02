"""Project a matched cmp-20261228 reconciliation into paper-only B4 observations."""
from __future__ import annotations

import hashlib
import json
import math

from tools import strategy_brief as paper
from tools.cio_signal_inputs import check, document, local_input, snapshot
from tools.personal_cio.market_feed import instant
from tools.personal_cio.models import reject_constant, unique


def _array(raw):
    # The pinned validator accepts native float prices. Hash the original text before parsing.
    rows = json.loads(raw, object_pairs_hook=unique, parse_constant=reject_constant)
    check(isinstance(rows, list))
    return rows


def _reconcile(db, report, day):
    r = report["batch_reports"][paper.BATCH]
    check(report["zero_real_capital"] is True and r["batch_id"] == paper.BATCH
          and r["status"] in ("complete", "not_due") and r["exit_code"] == 0
          and r["latest_complete_day"] == r["due_day"] == day
          and r["next_plan_day"] == paper.next_official_session(day)
          and r["expected_count"] == r["settled_count"] == 25
          and r["next_plan_expected"] == r["next_plan_actual"] == 25
          and r["missing_keys"] == r["extra_keys"] == r["issues"] == [], "batch_incomplete")
    rec = db.execute("SELECT * FROM forward_reconciliations WHERE batch_id=? "
                     "ORDER BY rowid DESC LIMIT 1", (paper.BATCH,)).fetchone()
    fields = ("checked_at", "due_day", "status", "exit_code", "settled_count", "trade_fill_count",
              "next_plan_actual", "expected_count", "next_plan_expected", "latest_complete_day")
    check(rec and all(type(r[k]) is type(rec[k]) and r[k] == rec[k] for k in fields)
          and _array(rec["issues_json"]) == [], "batch_mismatch")
    for key in ("next_retry_at", "retry_count"):
        if key in r or key in rec.keys():
            check(r[key] == rec[key], "batch_mismatch")
    # Re-export of a persisted reconciliation can legitimately omit the snapshot digest.
    if r.get("snapshot_digest"):
        snap = db.execute("SELECT bars_digest FROM forward_market_snapshots WHERE snapshot_id=?",
                          (rec["snapshot_id"],)).fetchone()
        check(snap and snap[0][:16] == r["snapshot_digest"], "snapshot_mismatch")
    return r


def _plans(db, signal, target, checked):
    actions = {}
    for key, p in paper.rows(db, "plans", target).items():
        i, code = key
        raw = p["orders_json"]
        stamp = instant(p["created_at"])
        check(p["signal_day"] == signal and stamp <= checked
              and signal+"T15:00" <= stamp < target+"T09:25"
              and paper.valid_price(p["signal_close"]), "invalid_plan")
        payload = f"{signal}|{target}|{paper.RULES[i][0]}|{code}|{p['signal_close']:.6f}|{raw}"
        check(hashlib.sha256(payload.encode()).hexdigest()[:16] == p["plan_digest"], "plan_digest")
        orders = _array(raw)
        check(orders, "missing_order")
        actions[key] = set()
        for order in orders:
            action = order["action"]
            check(action in paper.LABEL, "invalid_order")
            if action.startswith(("limit_", "stop_")):
                check(paper.valid_price(order["price"]), "invalid_order")
            if not action.startswith("hold_"):
                actions[key].add(action)
    return actions


def _emit(source, key, target, side, stage, direction):
    i, code = key
    sid = paper.RULES[i][0].split("_")[0]
    uid = f"paper:{target}:{sid}:{code}:{side}"
    label = "纸面模拟结算" if stage == "paper_settled" else "下一交易日纸面计划"
    group = {"strategy_group": "trend_trio"} if i < 3 else {}
    source.emit(uid, code, direction, stage, sid+" "+label, **group)


def read_paper(source, root):
    root = local_input(root)
    day = source.day
    report = document(root / "paper-forward.json")
    source.clock(report["batch_reports"][paper.BATCH]["checked_at"])
    check(source.updated[11:16] >= "15:00", "early_reconciliation")
    prev = paper.previous_official_session(day)
    tables = ("forward_reconciliations", "forward_plans", "forward_settlements", "forward_states")
    with snapshot(root / "paper_forward.sqlite", tables) as db:
        r = _reconcile(db, report, day)
        target = r["next_plan_day"]
        due = _plans(db, prev, day, source.updated)
        next_orders = _plans(db, day, target, source.updated)
        states = paper.rows(db, "states", prev)
        settled = paper.rows(db, "settlements", day)
        check(sum(s["fill_count"] for s in settled.values()) == r["trade_fill_count"], "fill_count")
        for key, s in sorted(settled.items()):
            stamp = instant(s["settled_at"])
            state = states[key]
            fills = _array(s["fills_json"])
            check(s["signal_day"] == prev and day+"T15:00" <= stamp <= source.updated
                  and instant(state["recorded_at"]) <= stamp
                  and math.isfinite(state["equity"]) and state["equity"] > 0
                  and math.isfinite(s["end_equity"]) and s["end_equity"] >= 0
                  and type(s["fill_count"]) is int and len(fills) == s["fill_count"], "invalid_settlement")
            sides = set()
            for fill in fills:
                paper.validate_fill(fill)
                check(any(a.endswith("_"+fill["side"]) for a in due[key]), "unplanned_fill")
                sides.add(fill["side"])
            # One observation per strategy, code and side, even with multiple tranches.
            for side in sorted(sides):
                _emit(source, key, day, side, "paper_settled", "add" if side == "buy" else "reduce")
        for key, actions in sorted(next_orders.items()):
            if any(a.endswith("_buy") for a in actions):
                _emit(source, key, target, "buy", "near", "add")
            if any(a.endswith("_sell") for a in actions):
                _emit(source, key, target, "sell", "near", "exit" if "stop_sell" in actions else "reduce")

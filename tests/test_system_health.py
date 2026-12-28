"""Offline unit tests for `tools/system_health.py` (including Codex P0-01 regressions)."""
from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from datetime import datetime
from pathlib import Path

from etf_monitor.core import SCHEMA as MONITOR_SCHEMA, SHANGHAI
from tools import system_health as sh


def _dt(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=SHANGHAI)


def _create_monitor_db(
    path: Path,
    *,
    deliveries: list[tuple] = (),
    reports: list[tuple] = (),
    alert_runtime: dict | None = None,
    alert_runtime_updated: str = "",
    alert_events: list[tuple] = (),
) -> Path:
    with closing(sqlite3.connect(path)) as db:
        db.executescript(MONITOR_SCHEMA)
        db.execute(
            """CREATE TABLE IF NOT EXISTS alert_runtime (
                key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL
            )"""
        )
        db.execute(
            """CREATE TABLE IF NOT EXISTS alert_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                delivery_mode TEXT NOT NULL,
                state TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )"""
        )
        for row in reports:
            db.execute("INSERT INTO reports VALUES (?,?,?,?,?,?)", row)
        for row in deliveries:
            db.execute(
                "INSERT INTO deliveries (day, slot, title, content, state, short_code, detail, updated_at, channel) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                row,
            )
        if alert_runtime is not None:
            db.execute(
                "INSERT INTO alert_runtime VALUES ('status', ?, ?)",
                (json.dumps(alert_runtime, ensure_ascii=False), alert_runtime_updated or alert_runtime.get("heartbeat_at", "")),
            )
        for row in alert_events:
            db.execute(
                "INSERT INTO alert_events (delivery_mode, state, created_at, updated_at) VALUES (?,?,?,?)",
                row,
            )
        db.commit()
    return path


def _all_5_deliveries(day: str, state: str = "accepted", channel: str = "qq") -> list[tuple]:
    return [
        (day, slot, f"简报 {slot}", "正文内容", state, f"sc_{slot}", None, f"{day}T{slot}:12+08:00", channel)
        for slot in sh.MONITOR_SLOTS
    ]


def _create_fund_review_db(path: Path, rows: list[tuple[str, str, str]]) -> Path:
    with closing(sqlite3.connect(path)) as db:
        db.execute(
            "CREATE TABLE reviews (day TEXT PRIMARY KEY, state TEXT NOT NULL, checked_at TEXT NOT NULL)"
        )
        db.executemany("INSERT INTO reviews VALUES (?,?,?)", rows)
        db.commit()
    return path


def _create_pf_db(path: Path, batches: list[str], recs: list[tuple]) -> Path:
    with closing(sqlite3.connect(path)) as db:
        db.execute(
            """CREATE TABLE forward_batches (
                batch_id TEXT PRIMARY KEY, started_day TEXT NOT NULL,
                is_legacy_key_format INTEGER NOT NULL, rules_json TEXT NOT NULL,
                codes_json TEXT NOT NULL, seed_cash REAL NOT NULL,
                min_days INTEGER NOT NULL, created_at TEXT NOT NULL
            )"""
        )
        db.execute(
            """CREATE TABLE forward_reconciliations (
                reconcile_id TEXT PRIMARY KEY, checked_at TEXT NOT NULL, batch_id TEXT NOT NULL,
                due_day TEXT NOT NULL, status TEXT NOT NULL, exit_code INTEGER NOT NULL,
                expected_count INTEGER NOT NULL, settled_count INTEGER NOT NULL,
                trade_fill_count INTEGER NOT NULL, next_plan_expected INTEGER NOT NULL,
                next_plan_actual INTEGER NOT NULL, latest_complete_day TEXT NOT NULL,
                snapshot_id TEXT NOT NULL, issues_json TEXT NOT NULL,
                next_retry_at TEXT NOT NULL, retry_count INTEGER NOT NULL
            )"""
        )
        for bid in batches:
            db.execute(
                "INSERT INTO forward_batches VALUES (?,?,?,?,?,?,?,?)",
                (bid, "2026-12-25", 0, "[]", "[]", 10000.0, 120, "2026-12-25T21:00:00+08:00"),
            )
        db.executemany(
            "INSERT INTO forward_reconciliations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            recs,
        )
        db.commit()
    return path


def _healthy_pf_payload(day: str, *, state: str = "complete", published_at: str | None = None) -> dict:
    return {
        "state": state,
        "integrity_state": state,
        "stale": False,
        "due_day": day,
        "latest_complete_day": day,
        "expected_count": 25,
        "settled_count": 25,
        "next_plan_expected": 25,
        "next_plan_actual": 25,
        "published_at": published_at or f"{day}T21:15:00+08:00",
        "error": "",
        "batch_reports": {
            "cmp-2026-12-25": {
                "status": state,
                "exit_code": 0,
                "due_day": day,
                "latest_complete_day": day,
                "expected_count": 25,
                "settled_count": 25,
                "next_plan_expected": 25,
                "next_plan_actual": 25,
            }
        },
    }


class SystemHealthTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def _build_healthy_bundle(self, session_day: str) -> dict[str, Path]:
        mon = _create_monitor_db(
            self.root / f"monitor-{session_day}.sqlite",
            deliveries=_all_5_deliveries(session_day, channel="qq"),
            alert_runtime={
                "heartbeat_at": f"{session_day}T15:00:10+08:00",
                "monitoring_open": False,
                "calendar_ok": True,
                "quote_ok": True,
            },
        )
        ref = self.root / f"refresh-{session_day}.json"
        ref.write_text(
            json.dumps({"state": "ok", "day": session_day, "time": f"{session_day}T20:35:00+08:00"}),
            encoding="utf-8",
        )
        fr = _create_fund_review_db(
            self.root / f"fund-{session_day}.sqlite",
            [(session_day, "quiet", f"{session_day}T21:15:05+08:00")],
        )
        pf = self.root / f"pf-{session_day}.json"
        pf.write_text(json.dumps(_healthy_pf_payload(session_day)), encoding="utf-8")
        return {"monitor": mon, "refresh": ref, "fund": fr, "pf": pf}

    def test_batch_membership_totals_and_state_conflicts(self):
        for patch in (
            {"batch_reports": None}, {"expected_count": 40, "settled_count": 40},
            {"settled_count": 26}, {"state": "blocked"}, {"state": "waiting"},
            {"leaderboards": {"cmp-2026-12-25": {}, "missing": {}}},
            {"primary_batch_id": "missing"}, {"next_plan_expected": None},
        ):
            result = sh.evaluate_paper_forward(
                now=_dt("2026-12-28T21:30:00"),
                paper_forward_json={**_healthy_pf_payload("2026-12-28"), **patch})
            self.assertEqual(result["status"], "red", patch)
        snap = _healthy_pf_payload("2026-12-28")
        self.assertEqual(sh.evaluate_paper_forward(
            now=_dt("2026-12-28T21:30:00"), paper_forward_json=snap,
            expected_batch_ids=["cmp-2026-12-25", "missing"])["status"], "red")
        del snap["batch_reports"]["cmp-2026-12-25"]["settled_count"]
        self.assertEqual(sh.evaluate_paper_forward(
            now=_dt("2026-12-28T21:30:00"), paper_forward_json=snap)["status"], "red")

    def test_trading_day_before_first_slot_no_false_alarm(self) -> None:
        files = self._build_healthy_bundle("2026-12-25")
        report = sh.evaluate_system_health(
            now=_dt("2026-12-28T08:20:00"),
            monitor_db=files["monitor"],
            refresh_status=files["refresh"],
            fund_review_db=files["fund"],
            paper_forward_json=files["pf"],
        )
        self.assertEqual(report["overall_status"], "green")
        self.assertTrue(report["is_trading_day"])
        self.assertEqual(report["calendar_day_type"], "trading_day")
        self.assertEqual(report["expected_trade_day"], "2026-12-25")
        by_id = {s["id"]: s for s in report["services"]}
        self.assertEqual(by_id["monitor_qq"]["state"], "pre_first_slot")
        self.assertTrue(by_id["monitor_qq"]["details"]["qq_verified"])
        self.assertEqual(report["counts"], {"green": 4, "yellow": 0, "red": 0})

    def test_weekend_and_2027_holidays_never_false_alarm(self) -> None:
        # 1. Weekend (Sunday 2026-12-27 15:30, >48h after Friday 2026-12-25)
        f_wk = self._build_healthy_bundle("2026-12-25")
        rep_wk = sh.evaluate_system_health(
            now=_dt("2026-12-27T15:30:00"),
            monitor_db=f_wk["monitor"],
            refresh_status=f_wk["refresh"],
            fund_review_db=f_wk["fund"],
            paper_forward_json=f_wk["pf"],
        )
        self.assertEqual(rep_wk["overall_status"], "green")
        self.assertFalse(rep_wk["is_trading_day"])
        self.assertEqual(rep_wk["calendar_day_type"], "weekend")
        self.assertEqual(rep_wk["expected_trade_day"], "2026-12-25")
        self.assertEqual(rep_wk["next_trade_day"], "2026-12-28")
        for svc in rep_wk["services"]:
            self.assertEqual(svc["status"], "green", msg=svc)
            self.assertEqual(svc["state"], "idle_non_trading", msg=svc)

        # 2. 2027 New Year weekday holiday (Friday 2027-01-01 22:00)
        f_ny = self._build_healthy_bundle("2026-12-31")
        ls_ny = self.root / "last-status-ny"
        ls_ny.write_text("waiting\n", encoding="utf-8")
        rep_ny = sh.evaluate_system_health(
            now=_dt("2027-01-01T22:00:00"),
            monitor_db=f_ny["monitor"],
            refresh_status=f_ny["refresh"],
            fund_review_db=f_ny["fund"],
            fund_review_status=ls_ny,
            paper_forward_json=f_ny["pf"],
        )
        self.assertEqual(rep_ny["overall_status"], "green")
        self.assertFalse(rep_ny["is_trading_day"])
        self.assertEqual(rep_ny["calendar_day_type"], "holiday")
        self.assertEqual(rep_ny["expected_trade_day"], "2026-12-31")
        self.assertEqual(rep_ny["next_trade_day"], "2027-01-04")

        # 3. 2027 Spring Festival long holiday (2027-02-05..02-13, checked on 2027-02-11)
        f_sf = self._build_healthy_bundle("2027-02-04")
        rep_sf = sh.evaluate_system_health(
            now=_dt("2027-02-11T21:45:00"),
            monitor_db=f_sf["monitor"],
            refresh_status=f_sf["refresh"],
            fund_review_db=f_sf["fund"],
            paper_forward_json=f_sf["pf"],
        )
        self.assertEqual(rep_sf["overall_status"], "green")
        self.assertEqual(rep_sf["calendar_day_type"], "holiday")
        self.assertEqual(rep_sf["expected_trade_day"], "2027-02-04")
        self.assertEqual(rep_sf["next_trade_day"], "2027-02-15")

    def test_monitor_qq_slots_grace_overdue_and_alert_checks(self) -> None:
        empty_mon = _create_monitor_db(
            self.root / "mon-empty.sqlite",
            deliveries=_all_5_deliveries("2026-12-25", channel="qq"),
        )
        res_grace = sh.evaluate_monitor_qq(now=_dt("2026-12-28T09:05:00"), monitor_db=empty_mon)
        self.assertEqual(res_grace["status"], "yellow")
        self.assertEqual(res_grace["details"]["waiting_slots"], ["09:00"])

        res_overdue = sh.evaluate_monitor_qq(now=_dt("2026-12-28T09:20:00"), monitor_db=empty_mon)
        self.assertEqual(res_overdue["status"], "red")
        self.assertEqual(res_overdue["details"]["missing_slots"], ["09:00"])

        mon_ok = _create_monitor_db(
            self.root / "mon-ok.sqlite",
            deliveries=[
                ("2026-12-28", "09:00", "盘前", "内容", "accepted", "sc1", None, "2026-12-28T09:00:15+08:00", "qq"),
                ("2026-12-28", "测试 10:00:00.000", "测试", "内容", "rejected", None, "err", "2026-12-28T10:00:00+08:00", "qq"),
            ],
            alert_runtime={
                "heartbeat_at": "2026-12-28T10:29:45+08:00",
                "monitoring_open": True,
                "calendar_ok": True,
                "quote_ok": True,
            },
            alert_events=[
                ("record", "recorded", "2026-12-28T10:05:00+08:00", "2026-12-28T10:05:00+08:00"),
            ],
        )
        res_ok = sh.evaluate_monitor_qq(now=_dt("2026-12-28T10:30:00"), monitor_db=mon_ok, alert_push_mode="record")
        self.assertEqual(res_ok["status"], "green")
        self.assertEqual(res_ok["details"]["due_slots"], ["09:00"])
        self.assertTrue(res_ok["details"]["qq_verified"])

        mon_stale_hb = _create_monitor_db(
            self.root / "mon-stale-hb.sqlite",
            deliveries=[
                ("2026-12-28", "09:00", "盘前", "内容", "accepted", "sc1", None, "2026-12-28T09:00:15+08:00", "qq"),
            ],
            alert_runtime={
                "heartbeat_at": "2026-12-28T10:20:00+08:00",
                "monitoring_open": True,
                "calendar_ok": True,
                "quote_ok": True,
            },
        )
        self.assertEqual(
            sh.evaluate_monitor_qq(now=_dt("2026-12-28T10:30:00"), monitor_db=mon_stale_hb)["status"],
            "red",
        )

        # Snapshot JSON with channel="qq" and quote_ok=False -> yellow
        res_q_delay = sh.evaluate_monitor_qq(
            now=_dt("2026-12-28T10:30:00"),
            monitor_snapshot={
                "monitor_mode": "push",
                "alert_push_mode": "push",
                "deliveries": [
                    {
                        "day": "2026-12-28",
                        "slot": "09:00",
                        "state": "accepted",
                        "channel": "qq",
                        "updated_at": "2026-12-28T09:00:15+08:00",
                    }
                ],
                "alert_runtime": {
                    "heartbeat_at": "2026-12-28T10:29:50+08:00",
                    "monitoring_open": True,
                    "calendar_ok": True,
                    "quote_ok": False,
                },
            },
        )
        self.assertEqual(res_q_delay["status"], "yellow")

        # Record mode uses reports table
        mon_rec = _create_monitor_db(
            self.root / "mon-record.sqlite",
            reports=[("record", "2026-12-28", "09:00", "标题", "正文", "2026-12-28T09:00:10+08:00")],
        )
        self.assertEqual(
            sh.evaluate_monitor_qq(now=_dt("2026-12-28T10:00:00"), monitor_db=mon_rec, monitor_mode="record")["status"],
            "green",
        )

        # Rejected QQ alert event today -> red
        mon_bad_ev = _create_monitor_db(
            self.root / "mon-bad-ev.sqlite",
            deliveries=[
                ("2026-12-28", "09:00", "盘前", "内容", "accepted", "sc1", None, "2026-12-28T09:00:15+08:00", "qq"),
            ],
            alert_events=[
                ("qq", "rejected", "2026-12-28T10:05:00+08:00", "2026-12-28T10:05:00+08:00"),
            ],
        )
        self.assertEqual(
            sh.evaluate_monitor_qq(now=_dt("2026-12-28T10:30:00"), monitor_db=mon_bad_ev)["status"],
            "red",
        )

    def test_p0_01_monitor_qq_rejects_pushplus_only_deliveries(self) -> None:
        # Codex P0-01 #4: 5 slots having ONLY PushPlus accepted records with ZERO QQ deliveries -> MUST be RED ("QQ 未验证")
        mon_pp = _create_monitor_db(
            self.root / "mon-pushplus-only.sqlite",
            deliveries=_all_5_deliveries("2026-12-28", state="accepted", channel="pushplus"),
        )
        res_db = sh.evaluate_monitor_qq(now=_dt("2026-12-28T15:30:00"), monitor_db=mon_pp)
        self.assertEqual(res_db["status"], "red")
        self.assertEqual(res_db["state"], "qq_unverified")
        self.assertEqual(res_db["error_code"], "MONITOR_QQ_UNVERIFIED")
        self.assertIn("QQ 未验证", res_db["summary"])
        self.assertFalse(res_db["details"]["qq_verified"])
        self.assertEqual(res_db["details"]["non_qq_slots"], list(sh.MONITOR_SLOTS))

        # Also verify missing channel field in snapshot is treated as unverified QQ -> RED
        res_snap = sh.evaluate_monitor_qq(
            now=_dt("2026-12-28T15:30:00"),
            monitor_snapshot={
                "monitor_mode": "push",
                "deliveries": [
                    {"day": "2026-12-28", "slot": slot, "state": "accepted", "updated_at": f"2026-12-28T{slot}:10+08:00"}
                    for slot in sh.MONITOR_SLOTS
                ],
            },
        )
        self.assertEqual(res_snap["status"], "red")
        self.assertEqual(res_snap["error_code"], "MONITOR_QQ_UNVERIFIED")
        self.assertIn("QQ 未验证", res_snap["summary"])

    def test_p0_01_paper_forward_zero_batches_lagging_batch_first_day_and_corrupt_types(self) -> None:
        # Codex P0-01 #1: 0/0 settlements with all batches missing/empty -> MUST return RED ("数据不完整")
        res_empty_batches = sh.evaluate_paper_forward(
            now=_dt("2026-12-28T21:30:00"),
            paper_forward_json={
                "state": "complete",
                "integrity_state": "complete",
                "stale": False,
                "due_day": "2026-12-28",
                "latest_complete_day": "2026-12-28",
                "expected_count": 0,
                "settled_count": 0,
                "next_plan_expected": 0,
                "next_plan_actual": 0,
                "published_at": "2026-12-28T21:15:00+08:00",
                "batch_reports": {},
            },
        )
        self.assertEqual(res_empty_batches["status"], "red")
        self.assertEqual(res_empty_batches["state"], "incomplete_data")
        self.assertIn("数据不完整", res_empty_batches["summary"])

        # Also 0/0 with batch_reports omitted completely -> RED
        res_zero_no_batches = sh.evaluate_paper_forward(
            now=_dt("2026-12-28T21:30:00"),
            paper_forward_json={
                "state": "complete",
                "integrity_state": "complete",
                "due_day": "2026-12-28",
                "latest_complete_day": "2026-12-28",
                "expected_count": 0,
                "settled_count": 0,
                "next_plan_expected": 0,
                "next_plan_actual": 0,
                "published_at": "2026-12-28T21:15:00+08:00",
            },
        )
        self.assertEqual(res_zero_no_batches["status"], "red")
        self.assertEqual(res_zero_no_batches["state"], "incomplete_data")

        # Codex P0-01 #2: Main batch OK (15/15 on 12-28), secondary batch only 12/25 & lagging date (12-25) -> RED
        res_lag_batch = sh.evaluate_paper_forward(
            now=_dt("2026-12-28T21:30:00"),
            paper_forward_json={
                "state": "complete",
                "integrity_state": "complete",
                "stale": False,
                "due_day": "2026-12-28",
                "latest_complete_day": "2026-12-28",
                "expected_count": 25,
                "settled_count": 25,
                "next_plan_expected": 25,
                "next_plan_actual": 25,
                "published_at": "2026-12-28T21:15:00+08:00",
                "batch_reports": {
                    "primary-3": {
                        "status": "complete",
                        "exit_code": 0,
                        "due_day": "2026-12-28",
                        "latest_complete_day": "2026-12-28",
                        "expected_count": 15,
                        "settled_count": 15,
                        "next_plan_expected": 15,
                        "next_plan_actual": 15,
                    },
                    "cmp-5": {
                        "status": "complete",
                        "exit_code": 0,
                        "due_day": "2026-12-28",
                        "latest_complete_day": "2026-12-25",
                        "expected_count": 25,
                        "settled_count": 12,
                        "next_plan_expected": 25,
                        "next_plan_actual": 10,
                    },
                },
            },
        )
        self.assertEqual(res_lag_batch["status"], "red")
        self.assertEqual(res_lag_batch["state"], "incomplete_data")
        self.assertEqual(res_lag_batch["error_code"], "PF_BATCH_LAGGING")
        self.assertIn("cmp-5", res_lag_batch["details"]["batch_incomplete"])

        # Also when secondary batch claims status="waiting" with partial 12/25 settlements -> STILL RED!
        res_partial_wait = sh.evaluate_paper_forward(
            now=_dt("2026-12-28T21:30:00"),
            paper_forward_json={
                "state": "complete",
                "integrity_state": "complete",
                "due_day": "2026-12-28",
                "latest_complete_day": "2026-12-28",
                "expected_count": 40,
                "settled_count": 27,
                "next_plan_expected": 40,
                "next_plan_actual": 40,
                "published_at": "2026-12-28T21:15:00+08:00",
                "batch_reports": {
                    "primary-3": {
                        "status": "complete",
                        "exit_code": 0,
                        "due_day": "2026-12-28",
                        "latest_complete_day": "2026-12-28",
                        "expected_count": 15,
                        "settled_count": 15,
                        "next_plan_expected": 15,
                        "next_plan_actual": 15,
                    },
                    "cmp-5": {
                        "status": "waiting",
                        "exit_code": 75,
                        "due_day": "2026-12-28",
                        "latest_complete_day": "2026-12-25",
                        "expected_count": 25,
                        "settled_count": 12,
                        "next_plan_expected": 25,
                        "next_plan_actual": 25,
                    },
                },
            },
        )
        self.assertEqual(res_partial_wait["status"], "red")
        self.assertIn("cmp-5", res_partial_wait["details"]["batch_incomplete"])

        # Codex P0-01 #3: Distinguish first_day_waiting vs idle_non_trading vs corrupt_input
        first_day_payload = {
            "state": "not_due",
            "integrity_state": "not_due",
            "stale": False,
            "due_day": "2026-12-25",
            "latest_complete_day": "2026-12-25",
            "expected_count": 0,
            "settled_count": 0,
            "next_plan_expected": 25,
            "next_plan_actual": 25,
            "published_at": "2026-12-25T21:15:00+08:00",
            "batch_reports": {
                "cmp-2026-12-25": {
                    "status": "complete",
                    "exit_code": 0,
                    "due_day": "2026-12-25",
                    "latest_complete_day": "2026-12-25",
                    "expected_count": 0,
                    "settled_count": 0,
                    "next_plan_expected": 25,
                    "next_plan_actual": 25,
                }
            },
        }
        res_first_day = sh.evaluate_paper_forward(
            now=_dt("2026-12-28T10:00:00"), paper_forward_json=first_day_payload
        )
        self.assertEqual(res_first_day["status"], "green")
        self.assertEqual(res_first_day["state"], "first_day_waiting")
        self.assertEqual(res_first_day["error_code"], "FIRST_DAY_WAITING")

        # Codex P0-01 #5: Corrupted field types NEVER crash aggregator -> always RED ("数据损坏")
        for bad_val in ("twenty-five", {"bad": 1}, [25], True, -5, 12.5):
            res_corrupt = sh.evaluate_paper_forward(
                now=_dt("2026-12-28T21:30:00"),
                paper_forward_json={
                    "state": "complete",
                    "integrity_state": "complete",
                    "due_day": "2026-12-28",
                    "latest_complete_day": "2026-12-28",
                    "expected_count": bad_val,
                    "settled_count": 25,
                    "next_plan_expected": 25,
                    "next_plan_actual": 25,
                    "published_at": "2026-12-28T21:15:00+08:00",
                },
            )
            self.assertEqual(res_corrupt["status"], "red", msg=f"bad_val={bad_val!r}")
            self.assertEqual(res_corrupt["state"], "corrupt_input", msg=f"bad_val={bad_val!r}")
            self.assertIn("数据损坏", res_corrupt["summary"])

        # Corrupt nested batch count also fails safe without crashing
        res_bad_nested = sh.evaluate_paper_forward(
            now=_dt("2026-12-28T21:30:00"),
            paper_forward_json={
                **_healthy_pf_payload("2026-12-28"),
                "batch_reports": {
                    "cmp-5": {
                        "status": "complete",
                        "exit_code": "bad",
                        "latest_complete_day": "2026-12-28",
                    }
                },
            },
        )
        self.assertEqual(res_bad_nested["status"], "red")
        self.assertEqual(res_bad_nested["state"], "corrupt_input")

    def test_data_refresh_windows_and_blocked(self) -> None:
        old_ref = {"state": "ok", "day": "2026-12-24", "time": "2026-12-24T20:35:00+08:00"}
        self.assertEqual(
            sh.evaluate_data_refresh(now=_dt("2026-12-28T08:40:00"), refresh_status=old_ref)["status"],
            "yellow",
        )
        self.assertEqual(
            sh.evaluate_data_refresh(now=_dt("2026-12-28T09:15:00"), refresh_status=old_ref)["status"],
            "red",
        )

        prev_ref = {"state": "ok", "day": "2026-12-25", "time": "2026-12-25T20:35:00+08:00"}
        self.assertEqual(
            sh.evaluate_data_refresh(now=_dt("2026-12-28T14:00:00"), refresh_status=prev_ref)["status"],
            "green",
        )
        self.assertEqual(
            sh.evaluate_data_refresh(now=_dt("2026-12-28T20:45:00"), refresh_status=prev_ref)["status"],
            "yellow",
        )
        self.assertEqual(
            sh.evaluate_data_refresh(now=_dt("2026-12-28T21:15:00"), refresh_status=prev_ref)["status"],
            "red",
        )

        blocked = {"state": "blocked", "day": None, "time": "2026-12-28T20:32:00+08:00"}
        self.assertEqual(
            sh.evaluate_data_refresh(now=_dt("2026-12-28T20:40:00"), refresh_status=blocked)["status"],
            "red",
        )
        today_ok = {"state": "ok", "day": "2026-12-28", "time": "2026-12-28T20:35:00+08:00"}
        wrk_pending = {"state": "ok", "day": "2026-12-28", "time": "2026-12-28T20:35:00+08:00", "pending": True}
        self.assertEqual(
            sh.evaluate_data_refresh(
                now=_dt("2026-12-28T20:45:00"), refresh_status=today_ok, worker_status=wrk_pending
            )["status"],
            "yellow",
        )

    def test_fund_review_states_and_windows(self) -> None:
        db_quiet = _create_fund_review_db(
            self.root / "fr-quiet.sqlite", [("2026-12-28", "quiet", "2026-12-28T21:15:05+08:00")]
        )
        self.assertEqual(
            sh.evaluate_fund_review(now=_dt("2026-12-28T21:30:00"), fund_review_db=db_quiet)["status"],
            "green",
        )
        db_acc = _create_fund_review_db(
            self.root / "fr-acc.sqlite", [("2026-12-28", "accepted", "2026-12-28T21:15:05+08:00")]
        )
        self.assertEqual(
            sh.evaluate_fund_review(now=_dt("2026-12-29T10:00:00"), fund_review_db=db_acc)["status"],
            "green",
        )

        db_prev = _create_fund_review_db(
            self.root / "fr-prev.sqlite", [("2026-12-25", "quiet", "2026-12-25T21:15:05+08:00")]
        )
        self.assertEqual(
            sh.evaluate_fund_review(
                now=_dt("2026-12-28T20:30:00"), fund_review_db=db_prev, last_status="waiting"
            )["status"],
            "yellow",
        )
        self.assertEqual(
            sh.evaluate_fund_review(
                now=_dt("2026-12-29T08:20:00"), fund_review_db=db_prev, last_status="waiting"
            )["status"],
            "yellow",
        )

        res_missed = sh.evaluate_fund_review(now=_dt("2026-12-29T08:35:00"), fund_review_db=db_prev)
        self.assertEqual(res_missed["status"], "red")
        self.assertEqual(res_missed["state"], "missed")

        db_send = _create_fund_review_db(
            self.root / "fr-send.sqlite", [("2026-12-28", "sending", "2026-12-28T21:15:00+08:00")]
        )
        self.assertEqual(
            sh.evaluate_fund_review(now=_dt("2026-12-28T21:16:30"), fund_review_db=db_send)["status"],
            "yellow",
        )
        res_stale_send = sh.evaluate_fund_review(now=_dt("2026-12-28T21:25:00"), fund_review_db=db_send)
        self.assertEqual(res_stale_send["status"], "red")
        self.assertEqual(res_stale_send["state"], "stale_sending")

        for bad_state in ("rejected", "unknown"):
            db_bad = _create_fund_review_db(
                self.root / f"fr-{bad_state}.sqlite",
                [("2026-12-28", bad_state, "2026-12-28T21:15:05+08:00")],
            )
            self.assertEqual(
                sh.evaluate_fund_review(now=_dt("2026-12-28T21:30:00"), fund_review_db=db_bad)["status"],
                "red",
            )

        self.assertEqual(
            sh.evaluate_fund_review(now=_dt("2026-12-27T10:00:00"), last_status="outside_window")["status"],
            "green",
        )
        self.assertEqual(
            sh.evaluate_fund_review(now=_dt("2027-01-01T21:15:00"), last_status="waiting")["status"],
            "green",
        )

    def test_paper_forward_pre_close_waiting_post_deadline_and_sqlite(self) -> None:
        self.assertEqual(
            sh.evaluate_paper_forward(
                now=_dt("2026-12-28T14:00:00"),
                paper_forward_json=_healthy_pf_payload("2026-12-25", state="not_due"),
            )["status"],
            "green",
        )
        self.assertEqual(
            sh.evaluate_paper_forward(
                now=_dt("2026-12-28T16:30:00"),
                paper_forward_json=_healthy_pf_payload("2026-12-25", state="complete"),
            )["status"],
            "yellow",
        )
        waiting_payload = {
            "state": "waiting",
            "integrity_state": "waiting",
            "stale": True,
            "due_day": "2026-12-28",
            "latest_complete_day": "2026-12-25",
            "expected_count": 25,
            "settled_count": 0,
            "next_plan_expected": 25,
            "next_plan_actual": 25,
            "published_at": "2026-12-28T21:15:00+08:00",
            "batch_reports": {
                "cmp-2026-12-25": {
                    "status": "waiting",
                    "exit_code": 75,
                    "due_day": "2026-12-28",
                    "latest_complete_day": "2026-12-25",
                    "expected_count": 25,
                    "settled_count": 0,
                    "next_plan_expected": 25,
                    "next_plan_actual": 25,
                }
            },
        }
        self.assertEqual(
            sh.evaluate_paper_forward(now=_dt("2026-12-29T09:05:00"), paper_forward_json=waiting_payload)["status"],
            "yellow",
        )
        res_post_dl = sh.evaluate_paper_forward(now=_dt("2026-12-29T09:15:00"), paper_forward_json=waiting_payload)
        self.assertEqual(res_post_dl["status"], "red")
        self.assertEqual(res_post_dl["state"], "deadline_missed")

        blocked_payload = {**_healthy_pf_payload("2026-12-28", state="blocked"), "error": "计划哈希冲突"}
        self.assertEqual(
            sh.evaluate_paper_forward(now=_dt("2026-12-28T21:15:00"), paper_forward_json=blocked_payload)["status"],
            "red",
        )

        pf_db = _create_pf_db(
            self.root / "pf.sqlite",
            ["cmp-2026-12-25"],
            [
                (
                    "rec-1",
                    "2026-12-28T21:12:00+08:00",
                    "cmp-2026-12-25",
                    "2026-12-28",
                    "complete",
                    0,
                    25,
                    25,
                    2,
                    25,
                    25,
                    "2026-12-28",
                    "snap-1",
                    "[]",
                    "",
                    0,
                )
            ],
        )
        self.assertEqual(
            sh.evaluate_paper_forward(now=_dt("2026-12-28T22:00:00"), paper_forward_db=pf_db)["status"],
            "green",
        )

    def test_missing_corrupt_inputs_and_uncovered_calendar_fail_safe(self) -> None:
        rep_missing = sh.evaluate_system_health(
            now=_dt("2026-12-28T10:00:00"),
            monitor_db=self.root / "nope-mon.sqlite",
            refresh_status=self.root / "nope-ref.json",
            fund_review_db=self.root / "nope-fr.sqlite",
            paper_forward_json=self.root / "nope-pf.json",
        )
        self.assertEqual(rep_missing["overall_status"], "red")
        self.assertEqual(rep_missing["counts"]["red"], 4)
        for svc in rep_missing["services"]:
            self.assertEqual(svc["state"], "missing_input")

        bad_sqlite = self.root / "bad.sqlite"
        bad_sqlite.write_bytes(b"not a valid sqlite file")
        bad_json = self.root / "bad.json"
        bad_json.write_text("{corrupt json", encoding="utf-8")
        bad_ls = self.root / "bad-ls"
        bad_ls.write_text("weird_garbage_token", encoding="utf-8")
        rep_corrupt = sh.evaluate_system_health(
            now=_dt("2026-12-28T10:00:00"),
            monitor_db=bad_sqlite,
            refresh_status=bad_json,
            fund_review_status=bad_ls,
            paper_forward_json=bad_json,
        )
        self.assertEqual(rep_corrupt["overall_status"], "red")
        for svc in rep_corrupt["services"]:
            self.assertEqual(svc["status"], "red")
            self.assertEqual(svc["state"], "corrupt_input")

        rep_2028 = sh.evaluate_system_health(now=_dt("2028-06-01T10:00:00"))
        self.assertEqual(rep_2028["overall_status"], "red")
        self.assertEqual(rep_2028["calendar_day_type"], "calendar_unavailable")

    def test_zero_secret_leakage_allowlist_and_cli_round_trip(self) -> None:
        # Codex P0-01 #6: JSON-formatted credentials & raw error text NEVER leak into external outputs!
        secret_tokens = [
            "SUPER_SECRET_QQ_999",
            "tok_pushplus_777",
            "MY_OPENID_888",
            "MOCK_JSON_SECRET_XYZ",
            "MOCK_ACCESS_TOK_111",
            "888888元",
            "C:\\Users\\secret\\monitor.sqlite",
            "/home/ubuntu/private/key.pem",
            "<script>alert(1)</script>",
        ]
        mon_snap = self.root / "mon-secret.json"
        mon_snap.write_text(
            json.dumps(
                {
                    "monitor_mode": "push",
                    "alert_push_mode": "record",
                    "token": "tok_pushplus_777",
                    "openid": "MY_OPENID_888",
                    "deliveries": [
                        {
                            "day": "2026-12-25",
                            "slot": slot,
                            "state": "accepted",
                            "channel": "qq",
                            "short_code": "SUPER_SECRET_QQ_999",
                            "detail": '{"qq_app_secret": "MOCK_JSON_SECRET_XYZ", "path": "C:\\Users\\secret\\monitor.sqlite"}',
                            "updated_at": f"2026-12-25T{slot}:10+08:00",
                        }
                        for slot in sh.MONITOR_SLOTS
                    ],
                }
            ),
            encoding="utf-8",
        )
        ref_file = self.root / "ref-secret.json"
        ref_file.write_text(
            json.dumps(
                {
                    "state": "blocked",
                    "day": "2026-12-25",
                    "time": "2026-12-28T20:35:00+08:00",
                    "error": '{"qq_app_secret": "MOCK_JSON_SECRET_XYZ", "access_token": "MOCK_ACCESS_TOK_111", "note": "/home/ubuntu/private/key.pem 个人持仓: 888888元 <script>alert(1)</script>"}',
                }
            ),
            encoding="utf-8",
        )
        fr_db = _create_fund_review_db(
            self.root / "fr-sec.sqlite", [("2026-12-25", "quiet", "2026-12-25T21:15:00+08:00")]
        )
        pf_file = self.root / "pf-sec.json"
        pf_file.write_text(
            json.dumps(
                {
                    **_healthy_pf_payload("2026-12-25", state="blocked"),
                    "error": '{"pushplus_token": "tok_pushplus_777", "openid": "MY_OPENID_888", "qq_app_secret": "MOCK_JSON_SECRET_XYZ"}',
                }
            ),
            encoding="utf-8",
        )
        out_json = self.root / "system-health.json"
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = sh.main(
                [
                    "--now",
                    "2026-12-27T12:00:00+08:00",
                    "--monitor-snapshot",
                    str(mon_snap),
                    "--refresh-status",
                    str(ref_file),
                    "--fund-review-db",
                    str(fr_db),
                    "--paper-forward-json",
                    str(pf_file),
                    "--json-out",
                    str(out_json),
                    "--exit-by-status",
                ]
            )
        self.assertEqual(rc, 2)
        serialized = out_json.read_text(encoding="utf-8")
        report = json.loads(serialized)
        html_card = sh.render_status_card_html(report)
        md_text = sh.render_markdown(report)

        for secret in secret_tokens:
            self.assertNotIn(secret, serialized, msg=f"Leaked in JSON: {secret}")
            self.assertNotIn(secret, html_card, msg=f"Leaked in HTML: {secret}")
            self.assertNotIn(secret, md_text, msg=f"Leaked in Markdown: {secret}")
        self.assertIn('id="system-health-card"', html_card)

        # Direct HTML escaping guard on render_status_card_html
        xss_html = sh.render_status_card_html(
            {
                "overall_status": "red",
                "overall_label": "<script>x</script>",
                "services": [{"id": "s1", "name": "<b>n</b>", "status": "red", "summary": "<img src=x>"}],
            }
        )
        self.assertNotIn("<script>x</script>", xss_html)
        self.assertIn("&lt;script&gt;x&lt;/script&gt;", xss_html)

    def test_extra_edge_cases_sending_future_dates_cross_year_and_discrepancy(self) -> None:
        mon_send = _create_monitor_db(
            self.root / "mon-send.sqlite",
            deliveries=[
                ("2026-12-28", "09:00", "盘前", "内容", "sending", None, None, "2026-12-28T09:01:00+08:00", "qq"),
            ],
        )
        self.assertEqual(
            sh.evaluate_monitor_qq(now=_dt("2026-12-28T09:02:30"), monitor_db=mon_send)["status"],
            "yellow",
        )
        self.assertEqual(
            sh.evaluate_monitor_qq(now=_dt("2026-12-28T09:06:00"), monitor_db=mon_send)["status"],
            "red",
        )

        self.assertEqual(
            sh.evaluate_data_refresh(
                now=_dt("2026-12-28T14:00:00"),
                refresh_status={"state": "ok", "day": "2026-12-30", "time": "2026-12-28T13:00:00+08:00"},
            )["state"],
            "corrupt_input",
        )
        self.assertEqual(
            sh.evaluate_paper_forward(
                now=_dt("2026-12-28T14:00:00"),
                paper_forward_json=_healthy_pf_payload("2026-12-30"),
            )["state"],
            "corrupt_input",
        )

        pf_db_blocked = _create_pf_db(
            self.root / "pf-blocked.sqlite",
            ["cmp-2026-12-25"],
            [
                (
                    "rec-b",
                    "2026-12-28T21:12:00+08:00",
                    "cmp-2026-12-25",
                    "2026-12-28",
                    "blocked",
                    78,
                    25,
                    0,
                    0,
                    25,
                    0,
                    "2026-12-25",
                    "snap-b",
                    "[]",
                    "",
                    0,
                )
            ],
        )
        res_disc = sh.evaluate_paper_forward(
            now=_dt("2026-12-28T22:00:00"),
            paper_forward_json=_healthy_pf_payload("2026-12-28"),
            paper_forward_db=pf_db_blocked,
        )
        self.assertEqual(res_disc["status"], "red")
        self.assertTrue(res_disc["details"]["db_discrepancy"])

        # Cross-year first trading day of 2027 (Monday 2027-01-04 08:40) with 2026-12-31 completed -> ALL GREEN
        f_2026 = self._build_healthy_bundle("2026-12-31")
        rep_2027_open = sh.evaluate_system_health(
            now=_dt("2027-01-04T08:40:00"),
            monitor_db=f_2026["monitor"],
            refresh_status=f_2026["refresh"],
            fund_review_db=f_2026["fund"],
            paper_forward_json=f_2026["pf"],
        )
        self.assertEqual(rep_2027_open["overall_status"], "green")
        self.assertTrue(rep_2027_open["is_trading_day"])
        self.assertEqual(rep_2027_open["expected_trade_day"], "2026-12-31")


if __name__ == "__main__":
    unittest.main()

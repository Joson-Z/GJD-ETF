"""Comprehensive P0 blocking acceptance tests for paper-forward settlement integrity (A1-A3)."""
from __future__ import annotations

import json
import pathlib
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from datetime import date, datetime, timedelta
import io
from unittest import mock
from zoneinfo import ZoneInfo

from etf_monitor.calendar import official_days
from tools import paper_forward as pf
from tools.paper_forward_integrity import (
    EXIT_BLOCKED,
    EXIT_COMPLETE,
    EXIT_WAITING,
    SingleWriterLock,
    compute_next_retry_at,
    expected_due_day,
    sanitize_public_text,
)
from tools.pull_paper_forward import sqlite_consistent_backup
from tools.quant_engine import ASharePolicyContext, STANDARD_BENCHMARK_CASH, full_protocol_bundle
from tools.splits import OhlcvBar

TZ = ZoneInfo("Asia/Shanghai")
CODES = ("588170", "512480", "515980", "562500", "510300")


class MockNotifier:
    channel = "mock_qq"

    def __init__(self) -> None:
        self.events: list[tuple[str, str, str, str]] = []

    def notify(self, *, incident_key: str, event_kind: str, severity: str, summary: str) -> bool:
        self.events.append((incident_key, event_kind, severity, summary))
        return True


def _make_research_db(path: pathlib.Path) -> dict[str, str]:
    bundle = full_protocol_bundle()
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE rules(id TEXT, version INTEGER, definition TEXT, PRIMARY KEY(id, version))")
        for sid, ver, role, _label in pf.FROZEN_RULES:
            defn = {
                "protocol_sha256": bundle["protocol_sha256"],
                "source_sha256": bundle["definition"]["source_sha256"],
                "role": role,
            }
            db.execute("INSERT INTO rules VALUES(?,?,?)", (sid, ver, json.dumps(defn)))
    return {
        "protocol_sha256": str(bundle["protocol_sha256"]),
        "source_sha256": str(bundle["definition"]["source_sha256"]),
    }


def _official_sessions_ending(end_day: str, count: int) -> list[str]:
    closed = official_days()
    cur = date.fromisoformat(end_day)
    days: list[str] = []
    while len(days) < count:
        if cur.weekday() < 5 and cur not in closed[cur.year]:
            days.append(cur.isoformat())
        cur -= timedelta(days=1)
    days.reverse()
    return days


def _make_bars_map(
    codes: tuple[str, ...],
    days: list[str],
    *,
    flat_downtrend: bool = False,
    missing_bar: tuple[str, str] | None = None,
    missing_shares_day: str | None = None,
) -> tuple[dict[str, list[OhlcvBar]], ASharePolicyContext]:
    bars_map: dict[str, list[OhlcvBar]] = {}
    for c_idx, code in enumerate(codes):
        price = 1.0 + 0.2 * c_idx
        series: list[OhlcvBar] = []
        for idx, d_str in enumerate(days):
            if missing_bar and missing_bar == (code, d_str):
                continue
            if flat_downtrend:
                drift = -0.002 if idx >= 40 else 0.001
            else:
                drift = 0.003 if idx < 42 else (0.012 if idx < 50 else -0.005)
            o = round(price * (1.0 + drift * 0.4), 3)
            c = round(price * (1.0 + drift), 3)
            h = round(max(o, c) * 1.015, 3)
            l = round(min(o, c) * 0.985, 3)
            sh = None if (missing_shares_day and d_str >= missing_shares_day) else float(5_000_000_000 + idx * 10_000_000)
            series.append(OhlcvBar(code, d_str, o, h, l, c, 2_000_000.0, 0.0, sh))
            price = c
        bars_map[code] = series

    broad_days = frozenset(d for d in days if not (missing_shares_day and d >= missing_shares_day))
    ctx = ASharePolicyContext(
        hard_policy_days=(days[-5],),
        broad_sync_days=(days[-3], days[-2]),
        broad_computable_days=broad_days,
    )
    return bars_map, ctx


class PaperForwardIntegrityTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = pathlib.Path(self._tmp.name)
        self.res_db = self.tmp / "research.sqlite"
        self.hashes = _make_research_db(self.res_db)
        # 55 official trading days ending 2026-12-28 (so [-3]=2026-12-24, [-2]=2026-12-25, [-1]=2026-12-28)
        self.days = _official_sessions_ending("2026-12-28", 55)
        self.d_init = self.days[-3]   # 2026-12-24
        self.d_t1 = self.days[-2]     # 2026-12-25 (Friday)
        self.d_t2 = self.days[-1]     # 2026-12-28 (Monday)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _init_ledger(self, ledger_db: pathlib.Path, *, flat_downtrend: bool = False) -> tuple[dict[str, list[OhlcvBar]], ASharePolicyContext]:
        bars_map, ctx = _make_bars_map(CODES, self.days, flat_downtrend=flat_downtrend)
        init_bars = {c: [b for b in bs if b.timestamp <= self.d_init] for c, bs in bars_map.items()}
        with redirect_stdout(io.StringIO()):
            rc = pf.cmd_init(
                ledger_db,
                self.res_db,
                CODES,
                through_day=self.d_init,
                fetch=False,
                now=datetime(2026, 12, 24, 21, 15, tzinfo=TZ),
                bars_override=init_bars,
                policy_ctx_override=ctx,
            )
        self.assertEqual(rc, EXIT_COMPLETE)
        return bars_map, ctx

    def test_01_normal_15_of_15_zero_trade_and_idempotent_rerun(self) -> None:
        ledger = self.tmp / "pf.sqlite"
        json_out = self.tmp / "paper-forward.json"
        bars_map, ctx = self._init_ledger(ledger, flat_downtrend=True)
        now_t1 = datetime(2026, 12, 25, 21, 10, tzinfo=TZ)

        rep = pf.run_daily_cycle(
            ledger,
            self.res_db,
            CODES,
            fetch=False,
            now=now_t1,
            bars_override=bars_map,
            policy_ctx_override=ctx,
            json_out=json_out,
        )
        self.assertEqual(rep.status, "complete")
        self.assertEqual(rep.exit_code, EXIT_COMPLETE)
        self.assertEqual(rep.expected_count, 15)
        self.assertEqual(rep.settled_count, 15)
        self.assertEqual(rep.trade_fill_count, 0)  # flat downtrend: 0 fills still 15/15 complete
        self.assertEqual(rep.next_plan_day, self.d_t2)
        self.assertEqual(rep.next_plan_expected, 15)
        self.assertEqual(rep.next_plan_actual, 15)
        self.assertEqual(rep.latest_complete_day, self.d_t1)

        # Idempotent rerun must add 0 duplicate rows and still return complete (0)
        with closing(sqlite3.connect(ledger)) as db:
            cnt_before = (
                db.execute("SELECT COUNT(*) FROM forward_settlements").fetchone()[0],
                db.execute("SELECT COUNT(*) FROM forward_plans").fetchone()[0],
                db.execute("SELECT COUNT(*) FROM forward_states").fetchone()[0],
            )
        rep2 = pf.run_daily_cycle(
            ledger,
            self.res_db,
            CODES,
            fetch=False,
            now=datetime(2026, 12, 25, 21, 20, tzinfo=TZ),
            bars_override=bars_map,
            policy_ctx_override=ctx,
            json_out=json_out,
        )
        self.assertEqual(rep2.status, "complete")
        self.assertEqual(rep2.exit_code, EXIT_COMPLETE)
        with closing(sqlite3.connect(ledger)) as db:
            cnt_after = (
                db.execute("SELECT COUNT(*) FROM forward_settlements").fetchone()[0],
                db.execute("SELECT COUNT(*) FROM forward_plans").fetchone()[0],
                db.execute("SELECT COUNT(*) FROM forward_states").fetchone()[0],
            )
        self.assertEqual(cnt_before, cnt_after)

        jdata = json.loads(json_out.read_text(encoding="utf-8"))
        self.assertEqual(jdata["state"], "complete")
        self.assertFalse(jdata["stale"])
        self.assertEqual(jdata["due_day"], self.d_t1)
        self.assertEqual(jdata["latest_complete_day"], self.d_t1)
        self.assertEqual(jdata["expected_count"], 15)
        self.assertEqual(jdata["settled_count"], 15)

    def test_02_missing_single_code_bar_reports_3_keys_and_recovers(self) -> None:
        ledger = self.tmp / "pf.sqlite"
        json_out = self.tmp / "paper-forward.json"
        bars_full, ctx = self._init_ledger(ledger)
        # Write a prior complete JSON first to verify failure preserves last-good snapshot
        pf.atomic_write_json(json_out, pf.export_status_json(ledger, self.res_db, CODES, now=datetime(2026, 12, 24, 21, 20, tzinfo=TZ)))

        bars_miss, _ = _make_bars_map(CODES, self.days, missing_bar=("588170", self.d_t1))
        notifier = MockNotifier()
        rep = pf.run_daily_cycle(
            ledger,
            self.res_db,
            CODES,
            fetch=False,
            now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            bars_override=bars_miss,
            policy_ctx_override=ctx,
            notifier=notifier,
            json_out=json_out,
        )
        self.assertEqual(rep.status, "waiting")
        self.assertEqual(rep.exit_code, EXIT_WAITING)
        self.assertEqual(rep.settled_count, 0)  # atomic batch commits 0/15
        self.assertEqual(len(rep.missing_keys), 3)  # exact 3 strategies for 588170
        self.assertTrue(all("588170" in k for k in rep.missing_keys))
        self.assertEqual(rep.next_retry_at, "2026-12-25T21:20:00+08:00")
        self.assertEqual(rep.retry_count, 1)
        self.assertEqual(len(notifier.events), 1)
        self.assertEqual(notifier.events[0][1], "first_alert")

        # Verify next-day plans were NOT generated past the gap
        with closing(sqlite3.connect(ledger)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_plans WHERE target_day=?", (self.d_t2,)).fetchone()[0], 0)

        # Verify published JSON preserves previous slots & marks stale=True (never ok/complete)
        jdata = json.loads(json_out.read_text(encoding="utf-8"))
        self.assertEqual(jdata["state"], "waiting")
        self.assertTrue(jdata["stale"])
        self.assertEqual(len(jdata["slots"]), 15)
        self.assertEqual(len(jdata["missing_keys"]), 3)

        # Retry at 21:20 still missing -> retry_count increments to 2, alert NOT duplicated!
        rep_r2 = pf.run_daily_cycle(
            ledger,
            self.res_db,
            CODES,
            fetch=False,
            now=datetime(2026, 12, 25, 21, 20, tzinfo=TZ),
            bars_override=bars_miss,
            policy_ctx_override=ctx,
            notifier=notifier,
            json_out=json_out,
        )
        self.assertEqual(rep_r2.retry_count, 2)
        self.assertEqual(len(notifier.events), 1)  # deduplicated!

        # Data arrives at 21:30 -> settles 15/15 and emits recovery alert ONCE
        rep_ok = pf.run_daily_cycle(
            ledger,
            self.res_db,
            CODES,
            fetch=False,
            now=datetime(2026, 12, 25, 21, 30, tzinfo=TZ),
            bars_override=bars_full,
            policy_ctx_override=ctx,
            notifier=notifier,
            json_out=json_out,
        )
        self.assertEqual(rep_ok.status, "complete")
        self.assertEqual(rep_ok.exit_code, EXIT_COMPLETE)
        self.assertEqual(rep_ok.settled_count, 15)
        self.assertEqual(rep_ok.next_plan_actual, 15)
        self.assertEqual(len(notifier.events), 2)
        self.assertEqual(notifier.events[1][1], "recovery")

    def test_03_legacy_partial_12_of_15_resumes_only_missing_3(self) -> None:
        ledger = self.tmp / "pf.sqlite"
        bars_full, ctx = self._init_ledger(ledger)
        # Simulate an old partial batch where 4 codes (12/15) settled before crash, leaving 588170 (3 keys) unsettled
        bars_4codes = {c: bs for c, bs in bars_full.items() if c != "588170"}
        with closing(sqlite3.connect(ledger)) as db:
            db.execute("BEGIN IMMEDIATE")
            for code in [c for c in CODES if c != "588170"]:
                bars = bars_4codes[code]
                t_idx = [b.timestamp for b in bars].index(self.d_t1)
                bars_before, t_bar = bars[:t_idx], bars[t_idx]
                meta = pf.classify_security(code)
                for sid, ver, _role, _label in pf.FROZEN_RULES:
                    st = pf._load_latest_state(db, sid, code, rule_version=ver)
                    assert st is not None
                    prev_eq = st.equity_at(bars_before[-1].close)
                    new_st, fills, cross = pf.settle_one_session(st, bars_before, t_bar, ctx, meta)
                    new_eq = new_st.equity_at(t_bar.close)
                    sk = f"{self.d_t1}:{sid}:{code}"
                    pf._insert_state(db, new_st, t_bar.close, "2026-12-25T21:11:00+08:00", state_key=sk)
                    db.execute(
                        """INSERT INTO forward_settlements VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            sk, self.d_init, self.d_t1, sid, ver, code, self.hashes["protocol_sha256"],
                            t_bar.open, t_bar.high, t_bar.low, t_bar.close, t_bar.shares,
                            json.dumps(fills, ensure_ascii=False), len(fills),
                            round(sum(float(f["fee"]) for f in fills), 2),
                            round(new_eq, 2), round((new_eq / prev_eq - 1.0) * 100.0, 2),
                            cross, "2026-12-25T21:11:00+08:00",
                        ),
                    )
            db.commit()

        # While 588170 still missing: reports 12/15 and exact 3 missing keys
        bars_miss, _ = _make_bars_map(CODES, self.days, missing_bar=("588170", self.d_t1))
        rep_w = pf.run_daily_cycle(
            ledger, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 25, 21, 20, tzinfo=TZ),
            bars_override=bars_miss, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_w.status, "waiting")
        self.assertEqual(rep_w.settled_count, 12)
        self.assertEqual(len(rep_w.missing_keys), 3)

        # Once 588170 arrives: settles ONLY the missing 3 -> exact 15/15 without duplicating existing 12
        rep_ok = pf.run_daily_cycle(
            ledger, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 25, 21, 30, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_ok.status, "complete")
        self.assertEqual(rep_ok.settled_count, 15)
        with closing(sqlite3.connect(ledger)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_settlements WHERE target_day=?", (self.d_t1,)).fetchone()[0], 15)

    def test_04_missing_plan_14_of_15_swapped_code_and_cross_version(self) -> None:
        # Case A: only 14 plans (missing 1)
        ledger_14 = self.tmp / "pf14.sqlite"
        bars_full, ctx = self._init_ledger(ledger_14)
        # Drop triggers on temp DB copy only to simulate a corrupt upstream DB missing 1 plan
        with closing(sqlite3.connect(ledger_14)) as db, db:
            db.execute("DROP TRIGGER lock_forward_plans_DELETE")
            db.execute("DELETE FROM forward_plans WHERE code='510300' AND strategy_id='Q003_NAIVE_MA40_CAP'")
        rep14 = pf.run_daily_cycle(
            ledger_14, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx,
        )
        self.assertEqual(rep14.status, "blocked")
        self.assertEqual(rep14.exit_code, EXIT_BLOCKED)
        self.assertEqual(len(rep14.missing_keys), 1)
        self.assertIn("510300", rep14.missing_keys[0])

        # Case B: 15 plans total, but 1 code swapped (510300 -> 510500)
        ledger_swap = self.tmp / "pfswap.sqlite"
        self._init_ledger(ledger_swap)
        with closing(sqlite3.connect(ledger_swap)) as db, db:
            db.execute("DROP TRIGGER lock_forward_plans_DELETE")
            row = db.execute("SELECT * FROM forward_plans WHERE code='510300' AND strategy_id='Q003_NAIVE_MA40_CAP'").fetchone()
            db.execute("DELETE FROM forward_plans WHERE code='510300' AND strategy_id='Q003_NAIVE_MA40_CAP'")
            bad_row = (f"{self.d_t1}:Q003_NAIVE_MA40_CAP:510500", row[1], row[2], row[3], row[4], "510500") + row[6:]
            db.execute("INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", bad_row)
        rep_swap = pf.run_daily_cycle(
            ledger_swap, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_swap.status, "blocked")
        self.assertEqual(rep_swap.exit_code, EXIT_BLOCKED)
        self.assertTrue(any("510300" in k for k in rep_swap.missing_keys))
        self.assertTrue(any("510500" in k for k in rep_swap.extra_keys))

        # Case C: A legacy v1/v2 backup must not resume with the current rules.
        backup_src = pathlib.Path(r"d:\GJD-ETF\data\paper-forward-backups\2026-12-24\paper_forward.sqlite")
        if backup_src.is_file():
            iso = self.tmp / "legacy_backup.sqlite"
            shutil.copy2(backup_src, iso)
            rep_ver = pf.run_daily_cycle(
                iso, self.res_db, CODES, fetch=False,
                now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
                bars_override=bars_full, policy_ctx_override=ctx,
            )
            self.assertEqual(rep_ver.status, "blocked")
            self.assertEqual(rep_ver.exit_code, EXIT_BLOCKED)
            self.assertTrue(any(i["code"] == "version_conflict" for i in rep_ver.issues))
            # Verify original 4 tables were NOT mutated or deleted
            with closing(sqlite3.connect(iso)) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_plans").fetchone()[0], 15)
                self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_settlements").fetchone()[0], 0)

    def test_05_overnight_late_data_holiday_suspension_and_expired_window(self) -> None:
        ledger = self.tmp / "pf.sqlite"
        bars_full, ctx = self._init_ledger(ledger)

        # Subcase A: Before close (11:00 on T1=2026-12-25) -> not_due (0), no false error
        rep_early = pf.run_daily_cycle(
            ledger, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 25, 11, 0, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_early.status, "not_due")
        self.assertEqual(rep_early.exit_code, EXIT_COMPLETE)

        # Subcase B: Overnight late data arriving next trading morning 08:45 (2026-12-28 08:45) with pre-witnessed plan
        rep_am = pf.run_daily_cycle(
            ledger, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 28, 8, 45, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_am.status, "complete")
        self.assertEqual(rep_am.exit_code, EXIT_COMPLETE)
        self.assertEqual(rep_am.due_day, self.d_t1)
        self.assertEqual(rep_am.settled_count, 15)
        self.assertEqual(rep_am.next_plan_day, self.d_t2)
        self.assertEqual(rep_am.next_plan_actual, 15)

        # Subcase C: Saturday/holiday after T1 settled -> not_due (0)
        rep_wknd = pf.run_daily_cycle(
            ledger, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 26, 21, 10, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_wknd.status, "not_due")
        self.assertEqual(rep_wknd.exit_code, EXIT_COMPLETE)

        # Subcase D: Confirmed suspension on T2 for 588170 freezes position cleanly (0 fills)
        bars_susp, _ = _make_bars_map(CODES, self.days, missing_bar=("588170", self.d_t2))
        rep_susp = pf.run_daily_cycle(
            ledger, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 28, 21, 10, tzinfo=TZ),
            bars_override=bars_susp, policy_ctx_override=ctx,
            suspended_by_day={self.d_t2: ["588170"]},
        )
        self.assertEqual(rep_susp.status, "complete")
        self.assertEqual(rep_susp.settled_count, 15)

        # Subcase E: Past 09:10 remediation deadline with missing data -> blocked (78) + escalation
        ledger_exp = self.tmp / "pf_exp.sqlite"
        self._init_ledger(ledger_exp)
        bars_miss, _ = _make_bars_map(CODES, self.days, missing_bar=("588170", self.d_t1))
        notifier = MockNotifier()
        rep_exp = pf.run_daily_cycle(
            ledger_exp, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 28, 9, 12, tzinfo=TZ),
            bars_override=bars_miss, policy_ctx_override=ctx,
            notifier=notifier,
        )
        self.assertEqual(rep_exp.status, "blocked")
        self.assertEqual(rep_exp.exit_code, EXIT_BLOCKED)
        self.assertEqual(rep_exp.next_retry_at, "")
        self.assertTrue(any(ev[1] == "escalation" for ev in notifier.events))

        # Subcase F: Settling T1 after T2 open (09:30) settles witnessed T1 plan but REFUSES to backfill T2 plan -> forward_break + blocked(78)
        ledger_late = self.tmp / "pf_late.sqlite"
        self._init_ledger(ledger_late)
        rep_late = pf.run_daily_cycle(
            ledger_late, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 28, 9, 35, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_late.status, "blocked")
        self.assertEqual(rep_late.exit_code, EXIT_BLOCKED)
        self.assertTrue(any(i["code"] == "next_plan_window_expired" for i in rep_late.issues))
        with closing(sqlite3.connect(ledger_late)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_settlements WHERE target_day=?", (self.d_t1,)).fetchone()[0], 15)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_plans WHERE target_day=?", (self.d_t2,)).fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_batch_events WHERE event_type='forward_break'").fetchone()[0], 1)

    def test_06_lagged_shares_missing_blocks_advance_like_1224_incident(self) -> None:
        ledger = self.tmp / "pf_shares.sqlite"
        bars_full, ctx_full = self._init_ledger(ledger)
        # Simulate broad-base & ETF lagged shares missing on T1-1 (d_init) -> Q001/Q002 must wait before generating T2 plan!
        bars_no_sh, ctx_no_sh = _make_bars_map(CODES, self.days, missing_shares_day=self.d_init)
        rep = pf.run_daily_cycle(
            ledger, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            bars_override=bars_no_sh, policy_ctx_override=ctx_no_sh,
            strict_lagged_shares=True,
        )
        self.assertEqual(rep.status, "waiting")
        self.assertEqual(rep.exit_code, EXIT_WAITING)
        self.assertTrue(any(i["code"] in ("lagged_etf_shares_missing", "broad_etf_shares_missing") for i in rep.issues))
        # Settlement for T1 succeeded (because T1 settle only needed T1-2 shares), while T2 plan waits!
        # Next retry with shares restored generates T2 plans ONLY, zero duplicate settlement or double fees!
        with closing(sqlite3.connect(ledger)) as db:
            fees_after_settle = db.execute("SELECT SUM(day_fees) FROM forward_settlements").fetchone()[0]
        rep_ok = pf.run_daily_cycle(
            ledger, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 25, 21, 30, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx_full,
            strict_lagged_shares=True,
        )
        self.assertEqual(rep_ok.status, "complete")
        self.assertEqual(rep_ok.next_plan_actual, 15)
        with closing(sqlite3.connect(ledger)) as db:
            self.assertEqual(db.execute("SELECT SUM(day_fees) FROM forward_settlements").fetchone()[0], fees_after_settle)

    def test_07_writer_lock_watchdog_calendar_missing_sanitization_and_backup(self) -> None:
        ledger = self.tmp / "pf_ops.sqlite"
        json_out = self.tmp / "paper-forward.json"
        bars_full, ctx = self._init_ledger(ledger)

        # Concurrency: holding lock forces second writer to return waiting (75)
        lock = SingleWriterLock(ledger.with_suffix(ledger.suffix + ".lock"))
        with lock:
            rep_lock = pf.run_daily_cycle(
                ledger, self.res_db, CODES, fetch=False,
                now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
                bars_override=bars_full, policy_ctx_override=ctx,
            )
        self.assertEqual(rep_lock.status, "waiting")
        self.assertEqual(rep_lock.exit_code, EXIT_WAITING)
        self.assertEqual(rep_lock.issues[0]["code"], "writer_lock_busy")

        # Independent watchdog detects missed timer at 21:35 even though daily never ran
        notifier = MockNotifier()
        rep_wd = pf.cmd_watchdog(
            ledger, self.res_db, json_path=json_out,
            now=datetime(2026, 12, 25, 21, 35, tzinfo=TZ),
            notifier=notifier,
        )
        self.assertEqual(rep_wd.status, "waiting")
        self.assertEqual(rep_wd.exit_code, EXIT_WAITING)
        self.assertTrue(any(i["code"] == "stale_settlement" for i in rep_wd.issues))
        self.assertEqual(len(notifier.events), 1)

        # Calendar missing year (2028) -> blocked (78)
        rep_cal = pf.run_daily_cycle(
            ledger, self.res_db, CODES, fetch=False,
            now=datetime(2028, 1, 5, 21, 10, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_cal.status, "blocked")
        self.assertEqual(rep_cal.exit_code, EXIT_BLOCKED)
        self.assertEqual(rep_cal.issues[0]["code"], "calendar_unavailable")

        # Sanitization strips paths and tokens
        cleaned = sanitize_public_text(r"Failed opening C:\Users\secret\db.sqlite token=abc123 /home/ubuntu/key.pem")
        self.assertNotIn("secret", cleaned)
        self.assertNotIn("abc123", cleaned)
        self.assertNotIn("/home/ubuntu", cleaned)

        # Retry schedule check
        self.assertEqual(compute_next_retry_at("2026-12-25", datetime(2026, 12, 25, 23, 10, tzinfo=TZ)), "2026-12-28T08:45:00+08:00")
        self.assertEqual(compute_next_retry_at("2026-12-25", datetime(2026, 12, 28, 9, 10, tzinfo=TZ)), "")
        self.assertEqual(expected_due_day(datetime(2026, 12, 28, 8, 45, tzinfo=TZ)), "2026-12-25")

        # Consistent SQLite backup & restore verification (even in WAL mode)
        with closing(sqlite3.connect(ledger)) as db:
            db.execute("PRAGMA journal_mode=WAL")
        bk = self.tmp / "backup_copy.sqlite"
        info = sqlite_consistent_backup(ledger, bk)
        self.assertEqual(info["integrity_check"], "ok")
        self.assertEqual(info["plans"], 15)

    def test_08_witness_time_digest_single_snapshot_and_future_plan_no_offset(self) -> None:
        # Subcase A: Single immutable snapshot loaded ONCE across settle + next-day plan
        ledger_snap = self.tmp / "pf_snap.sqlite"
        bars_full, ctx = self._init_ledger(ledger_snap)
        with mock.patch.object(pf, "build_market_snapshot", wraps=pf.build_market_snapshot) as spy:
            rep = pf.run_daily_cycle(
                ledger_snap, self.res_db, CODES, fetch=False,
                now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
                bars_override=bars_full, policy_ctx_override=ctx,
            )
            self.assertEqual(rep.status, "complete")
            self.assertEqual(spy.call_count, 1)

        # Subcase B: Plan witnessed at/after target_day 09:25 -> blocked(78)
        ledger_late_w = self.tmp / "pf_late_w.sqlite"
        self._init_ledger(ledger_late_w)
        with closing(sqlite3.connect(ledger_late_w)) as db, db:
            db.execute("DROP TRIGGER lock_forward_plans_UPDATE")
            db.execute(
                "UPDATE forward_plans SET created_at=? WHERE code='588170' AND strategy_id='Q003_NAIVE_MA40_CAP'",
                ("2026-12-25T09:30:05+08:00",),
            )
        rep_w = pf.run_daily_cycle(
            ledger_late_w, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_w.status, "blocked")
        self.assertEqual(rep_w.exit_code, EXIT_BLOCKED)
        self.assertTrue(any(i["code"] == "plan_witness_too_late" for i in rep_w.issues))

        # Subcase C: Tampered plan_digest -> blocked(78)
        ledger_dig = self.tmp / "pf_dig.sqlite"
        self._init_ledger(ledger_dig)
        with closing(sqlite3.connect(ledger_dig)) as db, db:
            db.execute("DROP TRIGGER lock_forward_plans_UPDATE")
            db.execute(
                "UPDATE forward_plans SET plan_digest='0000000000000000' WHERE code='588170' AND strategy_id='Q003_NAIVE_MA40_CAP'"
            )
        rep_dig = pf.run_daily_cycle(
            ledger_dig, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            bars_override=bars_full, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_dig.status, "blocked")
        self.assertEqual(rep_dig.exit_code, EXIT_BLOCKED)
        self.assertTrue(any(i["code"] == "plan_digest_mismatch" for i in rep_dig.issues))

        # Subcase D: Future plans (target_day=T2) cannot offset unsettled T1 debt
        ledger_fut = self.tmp / "pf_fut.sqlite"
        self._init_ledger(ledger_fut)
        bars_miss, _ = _make_bars_map(CODES, self.days, missing_bar=("588170", self.d_t1))
        with closing(sqlite3.connect(ledger_fut)) as db, db:
            # Inject a future plan for T2 while T1 is still unsettled
            db.execute(
                """INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    f"{self.d_t2}:Q003_NAIVE_MA40_CAP:588170",
                    self.d_t1, self.d_t2, "Q003_NAIVE_MA40_CAP", pf.NAIVE_RULE_VERSION, "588170",
                    self.hashes["protocol_sha256"], 1.0, 1.0, 1.0, 0.02, 0, "x", 0,
                    "[]", "future", "deadbeef", "2026-12-25T20:00:00+08:00",
                ),
            )
        rep_fut = pf.run_daily_cycle(
            ledger_fut, self.res_db, CODES, fetch=False,
            now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            bars_override=bars_miss, policy_ctx_override=ctx,
        )
        self.assertEqual(rep_fut.status, "waiting")
        self.assertEqual(rep_fut.exit_code, EXIT_WAITING)
        self.assertEqual(rep_fut.settled_count, 0)
        self.assertEqual(len(rep_fut.missing_keys), 3)

    def test_09_rerun_rechecks_existing_settlement_and_its_source_plan(self) -> None:
        cases = (
            ("forward_settlements", "protocol_sha256", "settlement_protocol_mismatch"),
            ("forward_settlements", "signal_day", "settlement_signal_day_mismatch"),
            ("forward_settlements", "day_fees", "settlement_conservation_error"),
            ("forward_plans", "plan_digest", "plan_digest_mismatch"),
        )
        for table, column, issue in cases:
            with self.subTest(column=column):
                ledger = self.tmp / f"{column}.sqlite"
                bars, ctx = self._init_ledger(ledger)
                opts = dict(fetch=False, bars_override=bars, policy_ctx_override=ctx)
                rep = pf.run_daily_cycle(
                    ledger, self.res_db, now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ), **opts,
                )
                self.assertEqual(rep.status, "complete")
                with closing(sqlite3.connect(ledger)) as db, db:
                    db.execute(f"DROP TRIGGER lock_{table}_UPDATE")
                    db.execute(
                        f"UPDATE {table} SET {column}=? WHERE target_day=? "
                        "AND code='588170' AND strategy_id='Q003_NAIVE_MA40_CAP'",
                        (999 if column == "day_fees" else "invalid", self.d_t1),
                    )
                for daily in (True, False):
                    rep = pf.run_daily_cycle(
                        ledger, self.res_db, now=datetime(2026, 12, 25, 21, 20, tzinfo=TZ),
                        do_settle=daily, do_plan=daily, **opts,
                    )
                    self.assertEqual((rep.status, rep.exit_code), ("blocked", EXIT_BLOCKED))
                    self.assertEqual(rep.latest_complete_day, self.d_init)
                    self.assertIn(issue, [i["code"] for i in rep.issues])
                    if table == "forward_settlements":
                        self.assertEqual(rep.settled_count, 14)
                        self.assertEqual(len(rep.missing_keys), 1)
                        self.assertIn("588170", rep.missing_keys[0])

    def test_10_missing_historical_session_cannot_be_skipped_or_recreated(self) -> None:
        ledger = self.tmp / "gap.sqlite"
        bars, ctx = self._init_ledger(ledger)
        opts = dict(fetch=False, bars_override=bars, policy_ctx_override=ctx)
        for day in (25, 28):
            rep = pf.run_daily_cycle(
                ledger, self.res_db, now=datetime(2026, 12, day, 21, 10, tzinfo=TZ), **opts,
            )
            self.assertEqual(rep.status, "complete")
        with closing(sqlite3.connect(ledger)) as db, db:
            db.execute("DROP TRIGGER lock_forward_settlements_DELETE")
            db.execute("DROP TRIGGER lock_forward_states_DELETE")
            db.execute("DELETE FROM forward_settlements WHERE target_day=?", (self.d_t1,))
            db.execute("DELETE FROM forward_states WHERE as_of_day=?", (self.d_t1,))
        for daily, through_day in ((False, None), (True, None), (True, self.d_t1)):
            rep = pf.run_daily_cycle(
                ledger, self.res_db, now=datetime(2026, 12, 28, 21, 20, tzinfo=TZ),
                do_settle=daily, do_plan=daily, through_day=through_day, **opts,
            )
            self.assertEqual((rep.status, rep.exit_code), ("blocked", EXIT_BLOCKED))
            self.assertEqual((rep.due_day, rep.latest_complete_day), (self.d_t1, self.d_init))
            self.assertEqual((rep.settled_count, len(rep.missing_keys)), (0, 15))
            self.assertIn("settlement_day_gap", [i["code"] for i in rep.issues])
        with closing(sqlite3.connect(ledger)) as db:
            self.assertEqual(db.execute("SELECT DISTINCT target_day FROM forward_settlements").fetchall(), [(self.d_t2,)])
            self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_states WHERE as_of_day=?", (self.d_t1,)).fetchone()[0], 0)

    def test_11_settle_only_succeeds_but_reconcile_requires_next_plan(self) -> None:
        ledger = self.tmp / "settle.sqlite"
        bars, ctx = self._init_ledger(ledger)
        opts = dict(fetch=False, bars_override=bars, policy_ctx_override=ctx)
        rep = pf.run_daily_cycle(
            ledger, self.res_db, now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            do_plan=False, **opts,
        )
        self.assertEqual((rep.exit_code, rep.settled_count, rep.next_plan_actual), (EXIT_COMPLETE, 15, 0))
        for now, status, exit_code in (
            (datetime(2026, 12, 25, 21, 20, tzinfo=TZ), "waiting", EXIT_WAITING),
            (datetime(2026, 12, 28, 9, 35, tzinfo=TZ), "blocked", EXIT_BLOCKED),
        ):
            rep = pf.run_daily_cycle(
                ledger, self.res_db, now=now, do_settle=False, do_plan=False, **opts,
            )
            self.assertEqual((rep.status, rep.exit_code), (status, exit_code))
            self.assertEqual((rep.settled_count, rep.next_plan_actual, rep.next_plan_expected), (15, 0, 15))
            self.assertEqual(len(rep.missing_keys), 15)
            self.assertTrue(rep.issues)
            self.assertEqual(bool(rep.next_retry_at), status == "waiting")
        with closing(sqlite3.connect(ledger)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_plans WHERE target_day=?", (self.d_t2,)).fetchone()[0], 0)

    def test_12_final_verification_rejects_invalid_generated_plan(self) -> None:
        ledger = self.tmp / "plan.sqlite"
        bars, ctx = self._init_ledger(ledger)
        insert_plan = pf._insert_plan

        def insert_invalid_protocol(db, plan, sid, ver, code, proto, stamp, *, plan_key):
            insert_plan(db, plan, sid, ver, code, "invalid", stamp, plan_key=plan_key)

        with mock.patch.object(pf, "_insert_plan", side_effect=insert_invalid_protocol):
            rep = pf.run_daily_cycle(
                ledger, self.res_db, fetch=False, bars_override=bars, policy_ctx_override=ctx,
                now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            )
        self.assertEqual((rep.status, rep.exit_code), ("blocked", EXIT_BLOCKED))
        self.assertIn("plan_protocol_mismatch", [i["code"] for i in rep.issues])
        with closing(sqlite3.connect(ledger)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_plans WHERE target_day=?", (self.d_t2,)).fetchone()[0], 0)

    def test_13_suspension_survives_restart_and_preserves_q004_state_across_batches(self) -> None:
        ledger = self.tmp / "suspended.sqlite"
        pf.freeze_extension_rules_to_research_db(self.res_db)
        bars, ctx = _make_bars_map(CODES, self.days, missing_bar=("588170", self.d_t1))
        opts = dict(fetch=False, bars_override=bars, policy_ctx_override=ctx)
        start = datetime(2026, 12, 23, 21, 10, tzinfo=TZ)
        with redirect_stdout(io.StringIO()):
            pf.cmd_init(ledger, self.res_db, CODES, now=start, **opts)
            pf.cmd_init_comparison_batch(ledger, self.res_db, "cmp-susp", CODES, now=start, **opts)

        def daily(day, **kwargs):
            with mock.patch.object(pf, "build_market_snapshot", wraps=pf.build_market_snapshot) as spy:
                reports = pf.run_all_batches(
                    ledger, self.res_db, now=datetime(2026, 12, day, 21, 10, tzinfo=TZ), **kwargs, **opts,
                )
            self.assertEqual(spy.call_count, 1)
            self.assertEqual([r.status for r in reports], ["complete", "complete"], [r.issues for r in reports])
            self.assertEqual([r.settled_count for r in reports], [15, 25])
            self.assertEqual([r.next_plan_actual for r in reports], [15, 25])
            self.assertEqual(reports[0].snapshot_id, reports[1].snapshot_id)
            return reports[0].snapshot_id

        daily(24)
        daily(25, suspended_by_day={self.d_t1: ["588170"]})
        # A separate run after the weekend no longer receives the Friday suspension flag.
        resumed = daily(28)
        with closing(sqlite3.connect(ledger)) as db:
            snapshot = db.execute("SELECT metadata_json FROM forward_market_snapshots WHERE snapshot_id=?", (resumed,)).fetchone()
            self.assertEqual(json.loads(snapshot[0])["suspended"][self.d_t1], ["588170"])
            rows = db.execute(
                """SELECT as_of_day, s.strategy_id, extra_json, fill_count
                   FROM forward_states s JOIN forward_settlements t ON t.settle_key=s.state_key
                   WHERE s.code='588170' ORDER BY as_of_day"""
            ).fetchall()
        self.assertEqual(len(rows), 24)
        metadata = {}
        for day, sid, raw, fills in rows:
            extra = json.loads(raw)
            if day == self.d_t1:
                self.assertEqual(extra["suspended_day"], day)
                self.assertEqual(fills, 0)
            else:
                self.assertNotIn("suspended_day", extra)
            if sid == "Q004_LEFT_D_BATCH":
                metadata[day] = extra["q004"]
        self.assertEqual(metadata[self.d_t1], metadata[self.d_init])

    def test_14_single_batch_suspension_cannot_cover_an_unconfirmed_gap(self) -> None:
        ledger = self.tmp / "single-susp.sqlite"
        bars, ctx = self._init_ledger(ledger)
        bars["588170"] = [b for b in bars["588170"] if b.timestamp != self.d_t1]
        opts = dict(fetch=False, bars_override=bars, policy_ctx_override=ctx)
        rep = pf.run_daily_cycle(
            ledger, self.res_db, now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            suspended_by_day={self.d_t1: ["588170"]}, **opts,
        )
        self.assertEqual(rep.status, "complete")
        prior = bars["512480"]
        bars["512480"] = [b for b in prior if b.timestamp != self.d_t1]
        rep = pf.run_daily_cycle(
            ledger, self.res_db, now=datetime(2026, 12, 28, 21, 10, tzinfo=TZ), **opts,
        )
        self.assertEqual(rep.status, "waiting")
        self.assertEqual(len(rep.missing_keys), 3)
        self.assertTrue(all("512480" in key for key in rep.missing_keys))
        bars["512480"] = prior
        rep = pf.run_daily_cycle(
            ledger, self.res_db, now=datetime(2026, 12, 28, 21, 20, tzinfo=TZ), **opts,
        )
        self.assertEqual((rep.status, rep.next_plan_actual), ("complete", 15))

    def test_15_init_rejects_missing_lagged_shares_before_first_plan(self) -> None:
        ledger = self.tmp / "init-shares.sqlite"
        with closing(sqlite3.connect(ledger)) as db, db:
            pf.init_ledger_schema(db)
        pf.freeze_extension_rules_to_research_db(self.res_db)
        bars, ctx = _make_bars_map(CODES, self.days)
        incomplete, ctx_incomplete = _make_bars_map(CODES, self.days, missing_shares_day=self.days[-4])
        for command, args in ((pf.cmd_init, (CODES,)), (pf.cmd_init_comparison_batch, ("cmp-init", CODES))):
            for missing, prices, policy in (("ETF", incomplete, ctx), ("宽基", bars, ctx_incomplete)):
                with self.subTest(command=command.__name__, missing=missing):
                    with self.assertRaisesRegex(RuntimeError, "滞后"):
                        command(
                            ledger, self.res_db, *args, fetch=False, bars_override=prices, policy_ctx_override=policy,
                            now=datetime(2026, 12, 24, 21, 10, tzinfo=TZ),
                        )
                    with closing(sqlite3.connect(ledger)) as db:
                        for table in ("forward_runs", "forward_batches", "forward_states", "forward_plans"):
                            self.assertEqual(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)
        # The MA40-only comparison batch does not depend on the lagged share feed.
        rc = pf.cmd_init_comparison_batch(
            ledger, self.res_db, "cmp-ma", CODES, rules=(pf.FROZEN_RULES[0],),
            fetch=False, bars_override=incomplete, policy_ctx_override=ctx_incomplete,
            now=datetime(2026, 12, 24, 21, 10, tzinfo=TZ),
        )
        self.assertEqual(rc, EXIT_COMPLETE)

    def test_16_confirmed_freeze_requires_prior_close_and_must_not_trade(self) -> None:
        bars, ctx = _make_bars_map(CODES, self.days)
        code = "588170"
        opts = dict(
            as_of_day=self.d_t2, now=datetime(2026, 12, 28, 21, 10, tzinfo=TZ),
            suspended_by_day={self.d_t1: [code], self.d_t2: [code]},
            policy_ctx_override=ctx, fetch=False,
        )
        with self.assertRaisesRegex(ValueError, "停牌"):
            pf.build_market_snapshot([code], bars_override=bars, **opts)
        prior = bars[code][:-2]
        snap = pf.build_market_snapshot([code], bars_override={code: prior}, **opts)
        self.assertEqual(snap.shares_cutoff_day, self.d_init)
        for day, frozen in zip((self.d_t1, self.d_t2), snap.bars_by_code[code][-2:]):
            self.assertEqual((frozen.timestamp, frozen.close, frozen.volume), (day, prior[-1].close, 0))
            self.assertIsNone(snap.bar_for(code, day))
        gap = pf.build_market_snapshot([code], bars_override={code: prior[:-1]}, **opts)
        self.assertEqual(gap.bars_by_code[code], tuple(prior[:-1]))


if __name__ == "__main__":
    unittest.main()

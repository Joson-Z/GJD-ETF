"""Offline close capture, real SQLite WAL transactions, synthetic monitor and B4."""
from __future__ import annotations

import ast
from configparser import ConfigParser
from contextlib import closing, redirect_stderr, redirect_stdout
from dataclasses import asdict
from datetime import datetime, timedelta
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from etf_monitor import alerts, quotes
from etf_monitor.core import connect
from tests import test_alerts as monitor, test_cio_signal_export as inputs
from tools import cio_alert_close as close, cio_signal_alerts as reader
from tools.cio_alert_evidence import COLUMNS, close_time
from tools.cio_signal_export import export_signals
from tools.cio_signal_inputs import Gap, InvalidPath
from tools.personal_cio import brief_demo as demo
from tools.personal_cio.ledger import Ledger
from tools.personal_cio.signal_receipts import complete

DAY, ETF, MARK = inputs.DAY, inputs.ETF, inputs.MARK
BASE = close_time(DAY)
NIGHT = datetime.fromisoformat(inputs.SEEN)


def stamp(offset):
    return (BASE+timedelta(seconds=offset)).replace(tzinfo=None).isoformat()


class Timeline:
    def __init__(self, offset=-10, changes=None):
        self.at = BASE+timedelta(seconds=offset)
        self.changes = changes or {}

    def now(self):
        return self.at

    def sleep(self, seconds):
        self.at += timedelta(seconds=seconds)
        key = (self.at-BASE).total_seconds()
        if key in self.changes:
            self.changes[key]()


def runtime(db, status):
    alerts.set_runtime(db, "status", status, now=datetime.fromisoformat(status["heartbeat_at"]))


def brief(root, packet):
    data = inputs.remap(demo.bundle())
    rows = inputs.remap(demo.rows())
    journal = root/"synthetic.sqlite"
    with Ledger(journal) as db:
        db.append(rows[:-1])
    with Ledger(journal, readonly=True) as db:
        refs = dict(opening=asdict(demo.capture_journal(db, demo.stamp(inputs.PRIOR))),
                    earlier=asdict(demo.capture_journal(db, demo.NOON)))
    with Ledger(journal) as db:
        db.append(rows[-1:])
    with Ledger(journal, readonly=True) as db:
        db.pin_read()
        refs["closing"] = asdict(demo.capture_journal(db, demo.stamp(DAY)))
        bundle = dict(data, signals=packet["signals"], signal_receipts=packet["signal_receipts"],
                      journal_receipts=refs)
        return demo.from_bundle(db, bundle, require_sources=True, require_journal=True, latest=True)


class CaptureTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.src = self.root/"monitor.sqlite"
        self.out = self.root/"out"
        self.out.mkdir()
        self.dest = self.out/f"alert-close-{DAY}.sqlite"
        for name in ("requests.sessions.Session.request", "socket.socket.connect",
                     "etf_monitor.calendar.TradingCalendar.refresh"):
            guard = patch(name, side_effect=AssertionError("network disabled"))
            guard.start()
            self.addCleanup(guard.stop)

    def run_window(self, offset=65, changes=None):
        clock = Timeline(offset, changes)
        return close.watch(self.src, self.out, now=clock.now, sleep=clock.sleep)

    def export(self, path=None, **kwargs):
        return export_signals(as_of=DAY, observed_at=inputs.SEEN, session="post_close",
                              alerts_db=path or self.dest, **kwargs)

    def test_engine_late_trigger_survives_error_and_idle_through_b4(self):
        # Use the actual producer, including its finally heartbeat and duplicate checks.
        config = alerts.AlertConfig(enabled=True, push_mode="record")
        provider = monitor.FakeQuoteProvider()
        clock = Timeline()
        engine = alerts.AlertMonitor(monitor.make_settings(self.src), config, provider,
                                     sender_factory=None, delivery_mode="record",
                                     now_fn=lambda: clock.now().replace(tzinfo=None))
        with connect(self.src) as db:
            alerts.create_rule(db, code=ETF, name=MARK, direction="lte", target_price="1.000",
                               note=MARK, now=datetime.fromisoformat(stamp(-120)))
            def tick(price, quote):
                provider.set(ETF, price, datetime.fromisoformat(stamp(quote)),
                             clock.now().replace(tzinfo=None), name=MARK)
                engine.step(db)

            def failed():
                provider.error = quotes.QuoteError(MARK)
                engine.step(db)

            clock.changes = {3: lambda: tick("1.010", -1), 13: lambda: tick("0.990", 0),
                             23: failed, 33: lambda: engine.step(db)}
            result = close.watch(self.src, self.out, now=clock.now, sleep=clock.sleep)
            self.assertEqual(result["status"], "verified", result)
            self.assertEqual((result["published"], result["signals"]), (2, 1))
            self.assertEqual(result["heartbeat_at"], stamp(13)+"+08:00")
            self.assertFalse(alerts.get_runtime(db)["status"]["monitoring_open"])
        self.assertEqual(inputs.head(self.export(self.src), inputs.ALERTS)["state"], "error")
        self.assertNotIn(MARK.encode(), self.dest.read_bytes())
        paper = self.root/"paper"
        inputs.make_paper(paper)
        radar, nav = self.root/"radar.json", self.root/"nav.json"
        inputs.save(radar, inputs.radar())
        inputs.save(nav, inputs.funds())
        packet = self.export(paper_dir=paper, radar_json=radar, fund_nav_json=nav)
        self.assertTrue(complete(inputs.verify(packet)[0]), packet["diagnostics"])
        self.assertEqual(brief(self.root, packet).status, "RED")
        h = inputs.head(packet, inputs.ALERTS)
        self.assertEqual((h["updated_at"], h["observed_at"]), (result["heartbeat_at"], inputs.SEEN))
        self.assertNotIn(MARK, json.dumps([packet, result]))

    def test_wal_visible_but_offline_reader_still_refuses_live_database(self):
        inputs.make_monitor(self.src)
        with closing(sqlite3.connect(self.src)) as db:
            db.execute("PRAGMA journal_mode=WAL")
            inputs.event(db)
            db.commit()
            wal = Path(str(self.src)+"-wal")
            original = [p.read_bytes() for p in (self.src, wal)]
            self.assertEqual(inputs.head(self.export(self.src), inputs.ALERTS)["state"], "error")
            self.assertEqual(self.run_window()["signals"], 1)
            self.assertEqual([p.read_bytes() for p in (self.src, wal)], original)
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        self.assertEqual(inputs.head(self.export(), inputs.ALERTS)["row_count"], 1)

    def test_same_wal_transaction_when_writer_commits_between_reads(self):
        inputs.make_monitor(self.src)
        with closing(sqlite3.connect(self.src)) as writer:
            writer.execute("PRAGMA journal_mode=WAL")
            runtime(writer, inputs.poll())
            real = reader._rules
            def write_during_read(db, source, hb):
                inputs.event(writer)
                runtime(writer, inputs.poll(stamp(15)))
                writer.commit()
                return real(db, source, hb)
            with patch.object(reader, "_rules", side_effect=write_during_read):
                meta, _ = close._candidate(self.src, NIGHT.replace(hour=15, minute=0, second=6),
                                           None, lambda: BASE+timedelta(seconds=6))
            self.assertEqual((meta["heartbeat_at"], meta["signals"]), (stamp(5)+"+08:00", 0))
            final = self.run_window()
            self.assertEqual((final["heartbeat_at"], final["signals"]), (stamp(15)+"+08:00", 1))

    def test_empty_valid_poll_idempotent_and_source_unchanged(self):
        inputs.make_monitor(self.src)
        original = self.src.read_bytes()
        first = self.run_window(5)
        stat = self.dest.stat()
        second = self.run_window(55)
        self.assertEqual((first["published"], second["published"], second["signals"]), (1, 0, 0))
        self.assertEqual(first["sha256"], second["sha256"])
        self.assertEqual(stat.st_mtime_ns, self.dest.stat().st_mtime_ns)
        self.assertEqual(self.src.read_bytes(), original)
        self.assertEqual(list(self.root.glob("monitor.sqlite-*")), [])
        self.assertEqual(list(self.out.glob("*.sqlite-*")), [])
        self.assertEqual(hashlib.sha256(self.dest.read_bytes()).hexdigest(), first["sha256"])
        self.assertEqual(inputs.head(self.export(), inputs.ALERTS)["state"], "complete")
        if os.name == "posix":
            self.assertEqual(self.dest.stat().st_mode & 0o777, 0o600)

    def test_sanitized_copy_has_no_out_of_scope_rows_or_free_text(self):
        inputs.make_monitor(self.src)
        with closing(sqlite3.connect(self.src)) as db:
            db.execute("CREATE TABLE unrelated(body)")
            db.execute("INSERT INTO unrelated VALUES (?)", (MARK,))
            inputs.event(db)
            inputs.event(db, mode="qq", state="accepted")
            inputs.event(db, rule=2)
            inputs.event(db, rule=3, day=inputs.PRIOR)
            runtime(db, dict(inputs.poll(), triggered=[1], skipped={MARK: MARK}, dispatched=[MARK]))
        result = self.run_window()
        self.assertEqual(result["signals"], 1)
        self.assertNotIn(MARK.encode(), self.dest.read_bytes())
        with closing(sqlite3.connect(self.dest.as_uri()+"?mode=ro", uri=True)) as db:
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
            self.assertEqual(tables, set(COLUMNS) | {"alert_close"})
            for name, fields in COLUMNS.items():
                self.assertEqual(tuple(r[1] for r in db.execute(f"PRAGMA table_info({name})")), fields)
            self.assertEqual(db.execute("SELECT id FROM alert_rules").fetchall(), [(1,)])
            self.assertEqual(db.execute("SELECT COUNT(*) FROM alert_events").fetchone()[0], 2)

    def test_no_idle_preclose_unhealthy_partial_or_future_claims(self):
        inputs.make_monitor(self.src)
        for status in (dict(inputs.poll(), monitoring_open=False), dict(inputs.poll(), calendar_ok=False),
                       dict(inputs.poll(), quote_ok=False), dict(inputs.poll(), code_states={}),
                       dict(inputs.poll(), quote_reason=MARK), dict(inputs.poll(), triggered=[99]),
                       dict(inputs.poll(), checked_at=stamp(-3)), inputs.poll(stamp(-5)),
                       inputs.poll(stamp(31)), inputs.poll(stamp(66)),
                       dict(inputs.poll(), heartbeat_at=stamp(36)),
                       inputs.poll(inputs.PRIOR+"T15:00:02")):
            with self.subTest(checked=status["checked_at"]):
                with closing(sqlite3.connect(self.src)) as db:
                    runtime(db, status)
                self.assertEqual(self.run_window()["status"], "unavailable")
                self.assertFalse(self.dest.exists())

    def test_last_legal_sample_and_dispatch_grace(self):
        inputs.make_monitor(self.src)
        with closing(sqlite3.connect(self.src)) as db:
            runtime(db, dict(inputs.poll(stamp(30)), heartbeat_at=stamp(60)))
        result = self.run_window(57)
        self.assertEqual(result["checked_at"], stamp(30)+"+08:00")
        self.assertEqual(result["captured_at"], stamp(60)+"+08:00")

    def test_missing_then_available_rescues_poll(self):
        outcome = self.run_window(3, {7: lambda: inputs.make_monitor(self.src)})
        self.assertEqual(outcome["published"], 1)
        self.assertEqual(outcome["captured_at"], stamp(7)+"+08:00")

    def test_newer_heartbeat_older_sample_does_not_stop_valid_later_capture(self):
        inputs.make_monitor(self.src)
        with closing(sqlite3.connect(self.src)) as db:
            older = dict(inputs.poll(stamp(1)), heartbeat_at=stamp(10))
            result = self.run_window(5, {10: lambda: runtime(db, older),
                                        15: lambda: runtime(db, inputs.poll(stamp(15)))})
        self.assertEqual((result["published"], result["checked_at"]), (2, stamp(15)+"+08:00"))

    def test_invalid_poll_and_rollback_cannot_replace_good_copy(self):
        inputs.make_monitor(self.src)
        self.run_window(6)
        original = self.dest.read_bytes()
        for status in (inputs.poll(stamp(2)), dict(inputs.poll(stamp(15)), quote_ok=False),
                       dict(inputs.poll(stamp(22)), monitoring_open=False)):
            with closing(sqlite3.connect(self.src)) as db:
                runtime(db, status)
            self.assertEqual(self.run_window()["published"], 0)
            self.assertEqual(self.dest.read_bytes(), original)

    def test_atomic_publish_does_not_damage_prior_on_interruption(self):
        inputs.make_monitor(self.src)
        self.run_window(6)
        original = self.dest.read_bytes()
        with closing(sqlite3.connect(self.src)) as db:
            runtime(db, inputs.poll(stamp(17)))
        with patch.object(close.os, "replace", side_effect=OSError(MARK)), self.assertRaises(OSError):
            self.run_window()
        self.assertEqual(self.dest.read_bytes(), original)
        self.assertFalse(list(self.out.glob(".alert-close-*")))
        self.assertEqual(self.run_window()["published"], 1)

    def test_tamper_rejected_in_verify_watch_and_evening_export(self):
        inputs.make_monitor(self.src)
        self.run_window()
        with closing(sqlite3.connect(self.dest)) as db:
            db.execute("UPDATE alert_rules SET target_price=target_price+1")
            db.commit()
        with self.assertRaisesRegex(Gap, "copy_digest"):
            close.verify(self.out, DAY, now=lambda: NIGHT)
        with self.assertRaises(Gap):
            self.run_window()
        self.assertEqual(inputs.head(self.export(), inputs.ALERTS)["state"], "error")

    def test_no_stripping_of_digest_or_backdating_reception(self):
        inputs.make_monitor(self.src)
        self.run_window(20)
        packet = export_signals(as_of=DAY, observed_at=stamp(19)+"+08:00",
                                session="post_close", alerts_db=self.dest)
        self.assertEqual(inputs.head(packet, inputs.ALERTS)["state"], "error")
        with closing(sqlite3.connect(self.dest)) as db:
            db.execute("DROP TABLE alert_close")
            db.execute("PRAGMA application_id=0")
        self.assertEqual(inputs.head(self.export(), inputs.ALERTS)["state"], "error")

    def test_off_hours_weekend_holiday_and_unknown_calendar_never_open_input(self):
        with patch.object(close, "_reader", side_effect=AssertionError):
            for offset in (-31, 66, 21600):
                with self.assertRaisesRegex(Gap, "outside_window"):
                    self.run_window(offset)
            for day in ("2027-01-01", "2027-01-02", "2027-01-03"):
                result = close.watch(self.src, self.out, now=lambda: close_time(day))
                self.assertEqual(result["status"], "non_trading_day")
            with self.assertRaisesRegex(Gap, "calendar_unknown"):
                close.watch(self.src, self.out, now=lambda: close_time("2099-01-05"))
        self.assertEqual(list(self.out.iterdir()), [])

    def test_clock_rollback_aborts_without_manufacturing_evidence(self):
        sequence = iter((BASE, BASE-timedelta(seconds=2)))
        with self.assertRaisesRegex(Gap, "clock_rollback"):
            close.watch(self.src, self.out, now=lambda: next(sequence))
        self.assertFalse(self.dest.exists())

    def test_no_copy_on_stalled_or_missing_source(self):
        result = self.run_window(64)
        self.assertEqual((result["status"], result["reason"]), ("unavailable", "source_unavailable"))
        self.assertFalse(self.src.exists())
        inputs.make_monitor(self.src)
        for suffix in ("-wal", "-shm", "-journal"):
            path = Path(str(self.src)+suffix)
            path.touch()
            try:
                self.assertEqual(self.run_window()["status"], "unavailable")
                self.assertFalse(self.dest.exists())
            finally:
                path.unlink()

    def test_only_one_writer_and_busy_destination_protected(self):
        inputs.make_monitor(self.src)
        with close._writer_lock(self.out):
            with self.assertRaisesRegex(Gap, "already_running"):
                self.run_window()
        sidecar = Path(str(self.dest)+"-wal")
        sidecar.touch()
        with self.assertRaisesRegex(Gap, "busy_destination"):
            self.run_window()
        self.assertFalse(self.dest.exists())
        self.assertTrue(sidecar.exists())

    def test_external_directory_and_source_boundaries(self):
        bad = ("data/peRsonal/"+MARK, "data/../test", "//invalid/share", "https://invalid")
        for path in bad:
            with self.assertRaises(InvalidPath):
                close.watch(path, self.out, now=lambda: BASE)
            with self.assertRaises(InvalidPath):
                close.watch(self.src, path, now=lambda: BASE)
        with self.assertRaises(InvalidPath):
            close.watch(self.src, self.root, now=lambda: BASE)
        self.assertEqual(list(self.out.iterdir()), [])

    def test_only_authorized_columns_and_no_writable_source_handles(self):
        inputs.make_monitor(self.src)
        connect_db = sqlite3.connect
        operations, reads = [], set()
        def audit(op, table, key, *_):
            if op == sqlite3.SQLITE_READ and table.startswith("alert_"):
                reads.add(key)
            if op == sqlite3.SQLITE_PRAGMA and table == "query_only" and key == "ON":
                operations.append("query_only")
            return sqlite3.SQLITE_OK

        def inspect(uri, /, **kwargs):
            conn = connect_db(uri, **kwargs)
            if str(uri).startswith(self.src.as_uri()):
                self.assertIn("?mode=ro", uri)
                self.assertTrue(kwargs["uri"])
                operations.append("read_only")
                conn.set_authorizer(audit)
            return conn
        with patch.object(sqlite3, "connect", side_effect=inspect):
            self.assertEqual(self.run_window()["status"], "verified")
        self.assertEqual(operations, ["read_only", "query_only"])
        self.assertTrue({"code", "quote_price", "direction"} <= reads)
        self.assertFalse(reads & {"note", "detail", "message", "short_code", "name"})

    def test_sealed_copy_is_never_reused_as_producer(self):
        inputs.make_monitor(self.src)
        self.run_window(10)
        other = self.root/"other"
        other.mkdir()
        t = Timeline(65)
        outcome = close.watch(self.dest, other, now=t.now, sleep=t.sleep)
        self.assertEqual(outcome["reason"], "not_monitor")
        self.assertFalse(list(other.glob("*.sqlite")))

    def test_duplicate_version_is_not_manufactured_on_evening_verification(self):
        inputs.make_monitor(self.src)
        first = self.run_window(11)
        checked = close.verify(self.out, DAY, now=lambda: NIGHT)
        self.assertEqual(first["sha256"], checked["sha256"])
        self.assertEqual(first["captured_at"], checked["captured_at"])
        with self.assertRaisesRegex(Gap, "expired"):
            close.verify(self.out, DAY, now=lambda: NIGHT+timedelta(days=1))

    def cli(self, *args, when=NIGHT):
        stdout, stderr = io.StringIO(), io.StringIO()
        with (redirect_stdout(stdout), redirect_stderr(stderr),
              patch.object(close, "_now", return_value=when)):
            rc = close.main(list(map(str, args)))
        self.assertEqual(stderr.getvalue(), "")
        for marker in (self.root.name, MARK, ETF, "Traceback"):
            self.assertNotIn(marker, stdout.getvalue())
        return rc, json.loads(stdout.getvalue())

    def test_cli_watch_verify_and_no_backdating_options(self):
        inputs.make_monitor(self.src)
        command = ("watch", "--monitor-db", self.src, "--output-dir", self.out)
        self.assertEqual(self.cli(*command)[0], 1)
        self.assertEqual(self.cli(*command, "--day", MARK)[0], 2)
        self.assertEqual(self.cli(*command, "--now", MARK)[0], 2)
        self.assertEqual(self.cli("watch")[0], 2)
        code, capture = self.cli(*command, when=BASE+timedelta(seconds=65))
        self.assertEqual(code, 0)
        code, check = self.cli("verify", "--day", DAY, "--output-dir", self.out)
        self.assertEqual(code, 0)
        self.assertEqual(capture["sha256"], check["sha256"])
        self.assertEqual(self.cli("verify", "--day", DAY, "--output-dir", self.root/MARK)[0], 1)

    def test_timer_template_is_isolated_and_never_catches_up(self):
        folder = Path(close.__file__).parent/"cio_alert_units"
        config = ConfigParser()
        for kind in ("timer", "service"):
            config.read(folder/("guanchao-alert-close."+kind), encoding="utf8")
        timer, service = config["Timer"], config["Service"]
        self.assertEqual(timer["OnCalendar"], "Mon..Fri *-*-* 14:59:50 Asia/Shanghai")
        self.assertEqual(timer["Unit"], "guanchao-alert-close.service")
        self.assertFalse(timer.getboolean("Persistent"))
        self.assertEqual(timer["AccuracySec"], "1s")
        self.assertEqual(timer.getint("RandomizedDelaySec"), 0)
        self.assertTrue(service.getboolean("PrivateNetwork"))
        self.assertEqual(service["ProtectSystem"], "strict")
        self.assertEqual(service["UMask"], "0077")
        self.assertEqual(service["StateDirectoryMode"], "0700")
        self.assertIn("tools.cio_alert_close watch", service["ExecStart"])
        self.assertIn("--monitor-db "+service["ReadOnlyPaths"]+"/monitor.sqlite", service["ExecStart"])
        self.assertIn("--output-dir /var/lib/"+service["StateDirectory"], service["ExecStart"])
        self.assertEqual(service["Restart"], "no")
        self.assertGreater(service.getint("TimeoutStartSec"), 95)
        for path in (Path(close.__file__), folder.parent/"cio_alert_evidence.py"):
            nodes = ast.walk(ast.parse(path.read_text(encoding="utf8")))
            modules = {m for n in nodes if isinstance(n, (ast.Import, ast.ImportFrom))
                       for m in ([n.module] if isinstance(n, ast.ImportFrom) else [a.name for a in n.names])}
            self.assertFalse({m.split(".")[0] for m in modules} &
                             {"requests", "urllib", "socket", "http", "httpx", "subprocess", "paramiko"})


if __name__ == "__main__":
    unittest.main()

from datetime import datetime, timedelta
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from tools import q007_observations as o


DAY = "2026-12-29"
CODE = "512890"
START = "2026-12-30T01:02:03+08:00"
END = "2026-12-30T02:12:09+08:00"


def tick(start=START):
    stamp = datetime.fromisoformat(start)
    def get():
        nonlocal stamp
        stamp += timedelta(microseconds=1)
        return stamp.isoformat()
    return get


def sample(job, price=1.15):
    provider, code = job["provider"], job["codes"][0]
    if provider == "sse_daily":
        packet = {"code": code, "kline": [[20261229, 1.12, 1.19, 1.11, price, 4321, 4930]]}
    elif provider == "sse_units":
        packet = {"pageHelp": {"total": len(job["codes"]), "pageNo": 1, "pageCount": 1},
                  "result": [{"STAT_DATE": DAY, "SEC_CODE": c, "TOT_VOL": "12.34"} for c in job["codes"]]}
    else:
        packet = {"ErrCode": 0, "PageIndex": 1, "TotalCount": 1,
                  "Data": {"LSJZList": [{"FSRQ": DAY, "DWJZ": "1.154", "LJJZ": "2.308"}]}}
    return 200, json.dumps(packet).encode()


class ObservationTests(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.clock = tick()

    def record(self, fetch=sample, anchor=None, clock=None):
        return o._capture(self.folder, DAY, [CODE], fetch, clock or self.clock, "fixture", anchor)

    def replay(self, limit=END, day=DAY, anchor=None):
        return o.as_of(self.folder, day, [CODE], limit, mode="fixture", anchor=anchor)

    def bars(self, limit=END):
        return next(r for r in self.replay(limit)["data"] if r["dataset"] == "daily")

    def test_receipt_is_not_historical_publication(self):
        r = self.record()
        self.assertEqual(r["status_counts"], {"ok": 3})
        before = self.replay(f"{DAY}T21:10:00+08:00")
        self.assertIsNone(before["visible_head"])
        self.assertEqual(before["status_counts"], {"not_observed": 3})
        bar = self.bars()
        self.assertIsNone(bar["available_at"])
        self.assertEqual(self.bars(bar["received_at"])["status"], "not_observed")
        self.assertEqual(self.bars(bar["known_at"])["status"], "ok")
        self.assertFalse(self.replay()["ready_for_full_q007_backtest"])
        self.assertFalse(self.replay()["first_publication_verified"])
        self.assertEqual(self.replay(day="2026-12-28")["status_counts"], {"not_observed": 3})

    def test_cutoff_equivalent_offsets_and_no_future_revisions(self):
        initial = self.record()
        bar = self.bars()
        as_at = self.replay(bar["known_at"])
        self.record(anchor=initial["head"])
        self.record(lambda j: sample(j, 1.17))
        self.assertEqual(self.replay(bar["known_at"]), as_at)
        self.assertEqual(self.bars()["revisions"], 1)
        self.assertEqual(self.bars()["observations"], 3)
        self.assertEqual(self.bars()["values"]["close"], 1.17)
        self.assertEqual(self.bars("2026-12-29T18:12:09Z"), self.bars(END))

    def test_failure_not_forward_filled_or_later_success_backdated(self):
        self.record()
        self.record(lambda j: (None, b"") if j["dataset"] == "daily" else sample(j))
        failed = self.bars()
        self.assertNotIn("values", failed)
        self.assertIsNone(failed["received_at"])
        self.assertLessEqual(failed["attempt_ended_at"], failed["known_at"])
        self.assertEqual(failed["status"], "network_error")
        self.assertEqual(self.replay()["status_counts"], {"ok": 2, "network_error": 1})
        self.record()
        self.assertEqual(self.bars()["failures"], 1)
        self.assertEqual(self.bars(failed["known_at"]), failed)

    def test_same_time_conflict_keeps_no_value(self):
        self.record(clock=lambda: START)
        self.record(lambda j: sample(j, 1.16), clock=lambda: START)
        self.assertEqual(self.bars()["status"], "conflict")
        self.assertNotIn("values", self.bars())

    def test_anchors_and_immutable_rows(self):
        head = self.record()["head"]
        self.assertEqual(self.replay(anchor=head)["visible_head"], head)
        with self.assertRaisesRegex(ValueError, "检查点"):
            self.replay(anchor="f" * 64)
        with o.closing(o.connect(self.folder, "fixture", create=True)) as db:
            for statement in ("DELETE FROM packets", "UPDATE packets SET body=x'00'"):
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute(statement)
                db.rollback()
        with o.closing(o.connect(self.folder, "fixture")) as db:
            with self.assertRaises(sqlite3.OperationalError):
                db.execute("CREATE TABLE forbidden(value)")
        with self.assertRaisesRegex(ValueError, "模式"):
            o.connect(self.folder, "public", create=True)

    def test_replaced_raw_and_chain_truncation(self):
        head = self.record()["head"]
        with o.closing(o.connect(self.folder, "fixture", create=True)) as db, db:
            db.execute("DROP TRIGGER no_deletes")
            db.execute("DELETE FROM packets WHERE seq=3")
        with self.assertRaisesRegex(ValueError, "检查点"):
            self.replay(anchor=head)
        with o.closing(o.connect(self.folder, "fixture", create=True)) as db, db:
            db.execute("DROP TRIGGER no_changes")
            db.execute("UPDATE packets SET body=x'00' WHERE seq=1")
        with self.assertRaisesRegex(ValueError, "原件"):
            self.replay()

    def test_reject_wrong_day_or_time_and_clock_regression(self):
        for cutoff in ("2026-12-29", "2026-12-29T21:10:00"):
            with self.assertRaises(ValueError):
                o.timestamp(cutoff)
        with self.assertRaises(ValueError):
            self.record(clock=lambda: "2026-12-28T12:00:00+08:00")
        self.record()
        with self.assertRaisesRegex(ValueError, "回退"):
            self.record(clock=lambda: START)
        self.assertEqual(self.bars()["observations"], 1)

    def test_missing_duplicate_partial_and_error(self):
        job = o.plan(DAY, [CODE])[0]
        payload = json.loads(sample(job)[1])
        for status, body, expected in [
            (503, b"<html>", "http_error"), (200, b"not JSON", "invalid_response"),
            (200, json.dumps(dict(payload, code="510300")).encode(), "invalid_response"),
            (200, json.dumps(dict(payload, kline=[])).encode(), "missing"),
            (200, json.dumps(dict(payload, kline=payload["kline"] * 2)).encode(), "duplicate"),
            (200, sample(job, price=99)[1], "invalid_row"),
        ]:
            with self.subTest(expected=expected):
                self.assertEqual(o.derive(job, body, status, START)[CODE], {"status": expected})
        nav = o.plan(DAY, [CODE])[-1]
        wrong = sample(nav)[1].replace(DAY.encode(), b"2026-12-28")
        self.assertEqual(o.derive(nav, wrong, 200, START)[CODE], {"status": "missing"})

    def test_shared_exchange_request_partial_and_bad_total(self):
        jobs = o.plan(DAY, [CODE, "511360", "159338"])
        self.assertEqual(len(jobs), 8)
        units = next(j for j in jobs if j["provider"] == "sse_units")
        payload = json.loads(sample(units)[1])
        payload["result"] = payload["result"][1:]
        self.assertEqual(o.derive(units, json.dumps(payload).encode(), 200, START)[CODE]["status"], "invalid_response")
        payload["pageHelp"]["total"] = 1
        result = o.derive(units, json.dumps(payload).encode(), 200, START)
        self.assertEqual(result["511360"]["status"], "missing")
        self.assertEqual(result[CODE]["values"]["shares"], 123400)

    def test_reject_invalid_nav_and_malformed_date(self):
        nav = o.plan(DAY, [CODE])[-1]
        original = sample(nav)[1]
        for key, value in (("FSRQ", "202612-29"), ("DWJZ", True), ("LJJZ", "NaN"), ("DWJZ", "0")):
            payload = json.loads(original)
            payload["Data"]["LSJZList"][0][key] = value
            row = o.derive(nav, json.dumps(payload).encode(), 200, START)[CODE]
            self.assertNotEqual(row["status"], "ok")
            self.assertNotIn("values", row)

    def test_offline_replay_never_fetches(self):
        self.record()
        with patch("requests.Session.get", side_effect=AssertionError("network")):
            self.assertEqual(self.replay()["status_counts"], {"ok": 3})
        for codes in ([], [CODE, CODE], ["000000"]):
            with self.assertRaises(ValueError):
                o.plan(DAY, codes)

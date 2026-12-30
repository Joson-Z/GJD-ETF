import csv
from datetime import datetime, timedelta
import io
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

    def test_multi_as_of_monotonic_coverage_and_late_arrival(self):
        # Slot 1: only daily succeeds; shares & nav missing (late arrival scenario)
        def slot1_fetch(job):
            if job["dataset"] == "daily":
                return sample(job, price=1.15)
            if job["dataset"] == "shares":
                return 200, json.dumps({"pageHelp": {"total": 0, "pageNo": 1, "pageCount": 0}, "result": []}).encode()
            return 200, json.dumps({"ErrCode": 0, "PageIndex": 1, "TotalCount": 0, "Data": {"LSJZList": []}}).encode()

        # Slot 2: daily + shares succeed; nav still missing
        def slot2_fetch(job):
            if job["dataset"] == "nav":
                return 200, json.dumps({"ErrCode": 0, "PageIndex": 1, "TotalCount": 0, "Data": {"LSJZList": []}}).encode()
            return sample(job, price=1.15)

        t0 = "2026-12-29T15:30:00+08:00"
        c1 = tick("2026-12-29T16:05:00+08:00")
        c2 = tick("2026-12-29T20:45:00+08:00")
        c3 = tick("2026-12-30T08:15:00+08:00")

        r1 = o._capture(self.folder, DAY, [CODE], slot1_fetch, c1, "fixture", slot_label="post_close")
        r2 = o._capture(self.folder, DAY, [CODE], slot2_fetch, c2, "fixture", anchor=r1["head"], slot_label="evening_shares")
        r3 = o._capture(self.folder, DAY, [CODE], sample, c3, "fixture", anchor=r2["head"], slot_label="next_day_preopen")

        cutoffs = [
            f"pre_obs={t0}",
            "post_close=2026-12-29T16:10:00+08:00",
            "evening_shares=2026-12-29T20:50:00+08:00",
            "next_day_preopen=2026-12-30T08:20:00+08:00",
        ]
        summary = o.track_revisions(self.folder, DAY, [CODE], cutoffs, mode="fixture", anchor=r3["head"])
        self.assertFalse(summary["ready_for_full_q007_backtest"])
        self.assertFalse(summary["first_publication_verified"])

        ok_counts = [cs["ok_count"] for cs in summary["cutoff_summaries"]]
        self.assertEqual(ok_counts, [0, 1, 2, 3])
        self.assertEqual(summary["totals"]["late_arrival_count"], 3)
        self.assertEqual(summary["totals"]["field_revision_count"], 0)

        by_ds = {s["dataset"]: s for s in summary["series_summaries"]}
        self.assertEqual(by_ds["daily"]["first_covered_cutoff"], "2026-12-29T16:10:00+08:00")
        self.assertEqual(by_ds["shares"]["first_covered_cutoff"], "2026-12-29T20:50:00+08:00")
        self.assertEqual(by_ds["nav"]["first_covered_cutoff"], "2026-12-30T08:20:00+08:00")
        for s in summary["series_summaries"]:
            self.assertIsNone(s["available_at"])
            self.assertIsNotNone(s["first_known_at"])
            self.assertTrue(s["late_arrival"])

    def test_field_level_revisions_and_zero_future_leakage(self):
        def custom_fetch(price, shares_wan, unit_nav):
            def _fetch(job):
                provider, code = job["provider"], job["codes"][0]
                if provider == "sse_daily":
                    packet = {"code": code, "kline": [[20261229, 1.12, 1.19, 1.11, price, 4321, 4930]]}
                elif provider == "sse_units":
                    packet = {"pageHelp": {"total": len(job["codes"]), "pageNo": 1, "pageCount": 1},
                              "result": [{"STAT_DATE": DAY, "SEC_CODE": c, "TOT_VOL": str(shares_wan)} for c in job["codes"]]}
                else:
                    packet = {"ErrCode": 0, "PageIndex": 1, "TotalCount": 1,
                              "Data": {"LSJZList": [{"FSRQ": DAY, "DWJZ": str(unit_nav), "LJJZ": "2.308"}]}}
                return 200, json.dumps(packet).encode()
            return _fetch

        r1 = o._capture(self.folder, DAY, [CODE], custom_fetch(1.15, "12.34", "1.154"),
                        tick("2026-12-29T16:00:00+08:00"), "fixture", slot_label="post_close")
        r2 = o._capture(self.folder, DAY, [CODE], custom_fetch(1.15, "12.56", "1.154"),
                        tick("2026-12-29T21:00:00+08:00"), "fixture", anchor=r1["head"], slot_label="evening_recheck")
        r3 = o._capture(self.folder, DAY, [CODE], custom_fetch(1.17, "12.56", "1.156"),
                        tick("2026-12-30T08:30:00+08:00"), "fixture", anchor=r2["head"], slot_label="next_day_recheck")

        out_dir = self.folder / "artifacts"
        cutoffs = [
            "post_close=2026-12-29T16:30:00+08:00",
            "evening=2026-12-29T21:30:00+08:00",
            "next_day=2026-12-30T09:00:00+08:00",
        ]
        summary = o.track_revisions(self.folder, DAY, [CODE], cutoffs, mode="fixture", anchor=r3["head"], out_dir=out_dir)

        self.assertEqual(summary["totals"]["value_revised_series_count"], 3)
        self.assertEqual(summary["totals"]["field_revision_count"], 3)
        self.assertEqual(summary["totals"]["cross_cutoff_revision_count"], 3)

        # Cutoff progression must never leak future revisions
        self.assertEqual([cs["revisions_seen"] for cs in summary["cutoff_summaries"]], [0, 1, 3])
        self.assertEqual([cs["revised_series_seen"] for cs in summary["cutoff_summaries"]], [0, 1, 3])

        # Verify field-level diffs
        rev_by_field = {(r["dataset"], r["field"]): r for r in summary["revisions"]}
        self.assertEqual(rev_by_field[("daily", "close")]["old_value"], 1.15)
        self.assertEqual(rev_by_field[("daily", "close")]["new_value"], 1.17)
        self.assertAlmostEqual(rev_by_field[("daily", "close")]["diff"], 0.02)
        self.assertTrue(rev_by_field[("daily", "close")]["crossed_cutoff"])
        self.assertIsNone(rev_by_field[("daily", "close")]["available_at"])
        self.assertEqual(rev_by_field[("shares", "shares")]["old_value"], 123400)
        self.assertEqual(rev_by_field[("shares", "shares")]["new_value"], 125600)
        self.assertEqual(rev_by_field[("shares", "shares")]["diff"], 2200)
        self.assertEqual(rev_by_field[("nav", "unit_nav")]["old_value"], 1.154)
        self.assertEqual(rev_by_field[("nav", "unit_nav")]["new_value"], 1.156)

        # Verify series first_values vs latest_values
        by_ds = {s["dataset"]: s for s in summary["series_summaries"]}
        self.assertEqual(by_ds["daily"]["first_values"]["close"], 1.15)
        self.assertEqual(by_ds["daily"]["latest_values"]["close"], 1.17)

        # Replay truncated at evening cutoff must NOT see next-day revisions at all
        early_summary = o.track_revisions(self.folder, DAY, [CODE], cutoffs[:2], mode="fixture", anchor=r3["head"])
        self.assertEqual(early_summary["totals"]["field_revision_count"], 1)
        self.assertEqual(early_summary["revisions"][0]["dataset"], "shares")
        early_daily = next(s for s in early_summary["series_summaries"] if s["dataset"] == "daily")
        self.assertFalse(early_daily["value_revised"])
        self.assertEqual(early_daily["latest_values"]["close"], 1.15)

        # Verify exported artifacts exist and have zero future leakage in slot-matrix.csv
        for name in ("tracking-summary.json", "slot-matrix.csv", "revisions.csv", "tracking-report.md"):
            self.assertTrue((out_dir / name).is_file())
        with (out_dir / "slot-matrix.csv").open("r", encoding="utf8", newline="") as fh:
            rows = list(csv.DictReader(fh))
        post_close_daily = next(r for r in rows if r["cutoff_label"] == "post_close" and r["dataset"] == "daily")
        next_day_daily = next(r for r in rows if r["cutoff_label"] == "next_day" and r["dataset"] == "daily")
        self.assertEqual(post_close_daily["value_revised"], "False")
        self.assertEqual(next_day_daily["value_revised"], "True")
        self.assertNotEqual(post_close_daily["value_sha256"], next_day_daily["value_sha256"])

    def test_failure_no_forward_fill_and_failed_then_recovered(self):
        r1 = o._capture(self.folder, DAY, [CODE], lambda j: sample(j, 1.15),
                        tick("2026-12-29T16:00:00+08:00"), "fixture", slot_label="s1")
        r2 = o._capture(self.folder, DAY, [CODE],
                        lambda j: (None, b"") if j["dataset"] == "daily" else sample(j, 1.15),
                        tick("2026-12-29T20:00:00+08:00"), "fixture", anchor=r1["head"], slot_label="s2_fail")
        r3 = o._capture(self.folder, DAY, [CODE], lambda j: sample(j, 1.16),
                        tick("2026-12-30T08:00:00+08:00"), "fixture", anchor=r2["head"], slot_label="s3_recover")

        cutoffs = [
            "s1=2026-12-29T16:30:00+08:00",
            "s2=2026-12-29T20:30:00+08:00",
            "s3=2026-12-30T08:30:00+08:00",
        ]
        summary = o.track_revisions(self.folder, DAY, [CODE], cutoffs, mode="fixture", anchor=r3["head"])
        # s1: 3 ok; s2: 2 ok + 1 network_error (never forward-filled!); s3: 3 ok (recovered)
        self.assertEqual([cs["ok_count"] for cs in summary["cutoff_summaries"]], [3, 2, 3])
        self.assertEqual(summary["cutoff_summaries"][1]["status_counts"], {"ok": 2, "network_error": 1})
        self.assertEqual(summary["cutoff_summaries"][1]["recoveries_seen"], 0)
        self.assertEqual(summary["cutoff_summaries"][2]["recoveries_seen"], 1)
        self.assertEqual(summary["totals"]["failed_then_recovered_count"], 1)
        self.assertEqual(len(summary["recoveries"]), 1)
        rec = summary["recoveries"][0]
        self.assertEqual(rec["dataset"], "daily")
        self.assertEqual(rec["failed_status"], "network_error")
        self.assertTrue(rec["value_changed_after_recovery"])
        self.assertIsNone(rec["available_at"])

        # Mid-cutoff replay must show failure without values
        mid = o.track_revisions(self.folder, DAY, [CODE], cutoffs[:2], mode="fixture", anchor=r3["head"])
        mid_daily = next(s for s in mid["series_summaries"] if s["dataset"] == "daily")
        self.assertEqual(mid_daily["latest_status"], "network_error")
        self.assertIsNone(mid_daily["latest_values"])
        self.assertFalse(mid_daily["failed_then_recovered"])

    def test_cross_day_isolation_and_cross_archive_compare(self):
        day_prev = "2026-12-28"

        def fetch_for_day(target_day, price):
            def _fetch(job):
                provider, code = job["provider"], job["codes"][0]
                if provider == "sse_daily":
                    packet = {"code": code, "kline": [[int(target_day.replace("-", "")), 1.12, 1.19, 1.11, price, 4321, 4930]]}
                elif provider == "sse_units":
                    packet = {"pageHelp": {"total": len(job["codes"]), "pageNo": 1, "pageCount": 1},
                              "result": [{"STAT_DATE": target_day, "SEC_CODE": c, "TOT_VOL": "12.34"} for c in job["codes"]]}
                else:
                    packet = {"ErrCode": 0, "PageIndex": 1, "TotalCount": 1,
                              "Data": {"LSJZList": [{"FSRQ": target_day, "DWJZ": "1.154", "LJJZ": "2.308"}]}}
                return 200, json.dumps(packet).encode()
            return _fetch

        r_prev = o._capture(self.folder, day_prev, [CODE], fetch_for_day(day_prev, 1.14),
                            tick("2026-12-29T16:00:00+08:00"), "fixture")
        r_day = o._capture(self.folder, DAY, [CODE], fetch_for_day(DAY, 1.15),
                           tick("2026-12-29T21:00:00+08:00"), "fixture", anchor=r_prev["head"])

        # Separate second archive simulating next-day read-only recheck without touching primary archive
        compare_dir = self.folder / "compare_archive"
        r_cmp = o._capture(compare_dir, DAY, [CODE], fetch_for_day(DAY, 1.18),
                           tick("2026-12-30T08:40:00+08:00"), "fixture", slot_label="next_day_separate")

        primary_db = self.folder / "q007-receipts.sqlite"
        primary_sha_before = o.market.sha256_bytes(primary_db.read_bytes())

        # Cross-day isolation: querying 2026-12-28 sees only 2026-12-28 (1.14), not 2026-12-29
        s_prev = o.track_revisions(
            self.folder, day_prev, [CODE], ["2026-12-30T09:00:00+08:00"],
            mode="fixture", anchor=r_day["head"], compare_folder=compare_dir, compare_anchor=r_cmp["head"],
        )
        prev_daily = next(s for s in s_prev["series_summaries"] if s["dataset"] == "daily")
        self.assertEqual(prev_daily["latest_values"]["close"], 1.14)
        self.assertFalse(prev_daily["value_revised"])

        # Cross-archive comparison on 2026-12-29 detects 1.15 -> 1.18 revision without modifying primary DB
        s_day = o.track_revisions(
            self.folder, DAY, [CODE],
            ["d1=2026-12-29T21:30:00+08:00", "d2=2026-12-30T09:00:00+08:00"],
            mode="fixture", anchor=r_day["head"], compare_folder=compare_dir, compare_anchor=r_cmp["head"],
        )
        self.assertEqual(s_day["totals"]["field_revision_count"], 1)
        self.assertEqual(s_day["revisions"][0]["old_value"], 1.15)
        self.assertEqual(s_day["revisions"][0]["new_value"], 1.18)
        self.assertEqual(o.market.sha256_bytes(primary_db.read_bytes()), primary_sha_before)
        self.assertEqual(s_day["archives"][0]["file_sha256"], primary_sha_before)

    def test_track_revisions_rejects_bad_anchor_tamper_and_cli_roundtrip(self):
        r1 = self.record()
        with self.assertRaisesRegex(ValueError, "检查点"):
            o.track_revisions(self.folder, DAY, [CODE], [END], mode="fixture", anchor="a" * 64)
        with self.assertRaisesRegex(ValueError, "重复"):
            o.track_revisions(self.folder, DAY, [CODE], [END, "2026-12-29T18:12:09Z"], mode="fixture")

        out_dir = self.folder / "cli_out"
        argv = [
            "q007_observations",
            "--archive", str(self.folder),
            "--day", DAY,
            "--codes", CODE,
            "--mode", "fixture",
            "--require-head", r1["head"],
            "--multi-as-of", f"t0=2026-12-29T21:10:00+08:00,t1={END}",
            "--out-dir", str(out_dir),
        ]
        buf = io.StringIO()
        with patch("sys.argv", argv), patch("sys.stdout", buf):
            rc = o.main()
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertFalse(parsed["ready_for_full_q007_backtest"])
        self.assertEqual([cs["ok_count"] for cs in parsed["cutoff_summaries"]], [0, 3])
        self.assertTrue((out_dir / "tracking-report.md").is_file())

    def test_reject_mixed_public_and_fixture_archives(self):
        pub_dir = self.folder / "pub_archive"
        fix_dir = self.folder / "fix_archive"
        pub_dir_2 = self.folder / "pub_archive_2"
        o._capture(pub_dir, DAY, [CODE], sample, tick("2026-12-29T16:00:00+08:00"), "public")
        o._capture(fix_dir, DAY, [CODE], sample, tick("2026-12-29T17:00:00+08:00"), "fixture")
        o._capture(pub_dir_2, DAY, [CODE], sample, tick("2026-12-29T18:00:00+08:00"), "public")

        with self.assertRaisesRegex(ValueError, "混合"):
            o.track_revisions(pub_dir, DAY, [CODE], [END], mode="public",
                              compare_folder=fix_dir, compare_mode="fixture")
        with self.assertRaisesRegex(ValueError, "混合"):
            o.track_revisions(fix_dir, DAY, [CODE], [END], mode="fixture",
                              compare_folder=pub_dir, compare_mode="public")
        with self.assertRaisesRegex(ValueError, "模式"):
            o.track_revisions(pub_dir, DAY, [CODE], [END], mode="public", compare_folder=fix_dir)
        with self.assertRaisesRegex(ValueError, "模式"):
            o.track_revisions(fix_dir, DAY, [CODE], [END], mode="fixture", compare_folder=pub_dir)

        for cli_mode, primary, compare in (("public", pub_dir, fix_dir), ("fixture", fix_dir, pub_dir)):
            argv = [
                "q007_observations", "--archive", str(primary), "--compare-archive", str(compare),
                "--day", DAY, "--codes", CODE, "--mode", cli_mode, "--multi-as-of", END,
            ]
            with patch("sys.argv", argv), self.assertRaisesRegex(ValueError, "模式"):
                o.main()

        # Control: two distinct public archives are allowed and preserve public mode
        ok_res = o.track_revisions(pub_dir, DAY, [CODE], [END], mode="public", compare_folder=pub_dir_2)
        self.assertEqual(ok_res["mode"], "public")
        self.assertEqual([a["mode"] for a in ok_res["archives"]], ["public", "public"])
        self.assertEqual(ok_res["cutoff_summaries"][0]["ok_count"], 3)

    def test_reject_duplicate_archive_paths(self):
        self.record()
        alias_dot = self.folder / "."
        alias_parent = self.folder / "nested" / ".."
        (self.folder / "nested").mkdir()
        for dup in (self.folder, alias_dot, alias_parent, str(self.folder)):
            with self.subTest(dup=str(dup)):
                with self.assertRaisesRegex(ValueError, "重复"):
                    o.track_revisions(self.folder, DAY, [CODE], [END], mode="fixture", compare_folder=dup)

        argv = [
            "q007_observations", "--archive", str(self.folder), "--compare-archive", str(alias_dot),
            "--day", DAY, "--codes", CODE, "--mode", "fixture", "--multi-as-of", END,
        ]
        with patch("sys.argv", argv), self.assertRaisesRegex(ValueError, "重复"):
            o.main()

    def test_first_covered_cutoff_follows_actual_cutoff_ok_status(self):
        o._capture(self.folder, DAY, [CODE], sample, tick("2026-12-29T16:00:00+08:00"), "fixture")
        o._capture(self.folder, DAY, [CODE], lambda job: (None, b""), tick("2026-12-29T17:00:00+08:00"), "fixture")

        # Single cutoff after failure: ok_count == 0, first_covered_cutoff must be None
        failed_only = o.track_revisions(self.folder, DAY, [CODE], ["2026-12-29T17:30:00+08:00"], mode="fixture")
        self.assertEqual(failed_only["cutoff_summaries"][0]["ok_count"], 0)
        self.assertFalse(failed_only["ready_for_full_q007_backtest"])
        for s in failed_only["series_summaries"]:
            self.assertIsNone(s["first_covered_cutoff"])
            self.assertIsNotNone(s["first_ok_received_at"])
            self.assertIsNotNone(s["first_known_at"])
            self.assertEqual(s["latest_status"], "network_error")
            self.assertIsNone(s["available_at"])

        # Cutoff before failure (16:30) and after failure (17:30): covered at 16:30
        with_early = o.track_revisions(
            self.folder, DAY, [CODE],
            ["2026-12-29T16:30:00+08:00", "2026-12-29T17:30:00+08:00"],
            mode="fixture",
        )
        self.assertEqual([cs["ok_count"] for cs in with_early["cutoff_summaries"]], [3, 0])
        for s in with_early["series_summaries"]:
            self.assertEqual(s["first_covered_cutoff"], "2026-12-29T16:30:00+08:00")

        # Recover at 18:00; cutoffs at 17:30 (failed) and 18:30 (recovered): first_covered_cutoff must be 18:30
        o._capture(self.folder, DAY, [CODE], sample, tick("2026-12-29T18:00:00+08:00"), "fixture")
        recovered = o.track_revisions(
            self.folder, DAY, [CODE],
            ["2026-12-29T17:30:00+08:00", "2026-12-29T18:30:00+08:00"],
            mode="fixture",
        )
        self.assertEqual([cs["ok_count"] for cs in recovered["cutoff_summaries"]], [0, 3])
        for s in recovered["series_summaries"]:
            self.assertEqual(s["first_covered_cutoff"], "2026-12-29T18:30:00+08:00")
            self.assertLess(s["first_ok_received_at"], "2026-12-29T17:00:00+08:00")

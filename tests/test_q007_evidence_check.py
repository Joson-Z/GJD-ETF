"""Offline unit tests for tools/q007_evidence_check.py (Swarm C)."""
from __future__ import annotations

import csv
import json
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path

from etf_monitor.calendar import official_days
from tools import q007_evidence_check as ec


def _ev(tag: str) -> str:
    return ec.sha256_bytes(f"test-ev:{tag}".encode("utf-8"))


def _rewrite_package_manifest(pkg_dir: Path, *, mode: str = "fixture", scope: dict | None = None) -> dict:
    manifest = json.loads((pkg_dir / "manifest.json").read_text(encoding="utf-8"))
    files = []
    for entry in manifest["files"]:
        p = pkg_dir / entry["path"]
        if p.is_file():
            rows = sum(1 for line in p.read_text(encoding="utf-8").splitlines() if line.strip())
            files.append({"path": entry["path"], "rows": rows, "sha256": ec.sha256_file(p)})
    return ec.write_manifest(
        pkg_dir,
        mode=mode,
        scope=scope if scope is not None else manifest["scope"],
        files=files,
        failures=manifest.get("failures", []),
    )


def _snapshot_tree_hashes(root: Path) -> dict[str, str]:
    return {
        str(p.relative_to(root)): ec.sha256_file(p)
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


class Q007EvidenceCheckTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_demo_normal_and_delayed_nav_scenario(self) -> None:
        out_dir = self.root / "demo-out"
        rc = ec.main(["--demo", "--out-dir", str(out_dir)])
        self.assertEqual(rc, 0)

        for target in (out_dir, out_dir / "delayed-nav"):
            for fname in (
                "sessions.jsonl",
                "cutoffs.jsonl",
                "coverage.csv",
                "missing-days.csv",
                "visibility.json",
                "audit.md",
                "manifest.json",
            ):
                self.assertTrue((target / fname).is_file(), f"Missing {fname} in {target}")

        normal_vis = json.loads((out_dir / "visibility.json").read_text(encoding="utf-8"))
        normal_manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
        self.assertTrue(normal_vis["integrity_passed"])
        self.assertFalse(normal_vis["ready_for_full_q007_backtest"])
        self.assertFalse(normal_manifest["ready_for_full_q007_backtest"])
        self.assertEqual(normal_vis["summary"]["codes_passing_window_pit_all_eight"], ["511360", "512890"])
        self.assertEqual(normal_vis["summary"]["total_missing_or_pit_gap_rows"], 0)
        # Reuses validate_asset_data_contract: 5-day fixture fails 60-session formal threshold
        self.assertIn(
            "insufficient_effective_sessions(5<60)",
            normal_vis["assets"]["512890"]["validate_asset_data_contract_failures"],
        )

        # Delayed-NAV scenario: ONLY 512890 on 2026-12-23 unit_nav & cum_nav fail
        delayed_vis = json.loads((out_dir / "delayed-nav" / "visibility.json").read_text(encoding="utf-8"))
        self.assertTrue(delayed_vis["integrity_passed"])
        self.assertFalse(delayed_vis["ready_for_full_q007_backtest"])
        self.assertEqual(delayed_vis["summary"]["codes_passing_window_pit_all_eight"], ["511360"])
        self.assertEqual(delayed_vis["summary"]["codes_failing_window_pit"], ["512890"])
        self.assertEqual(delayed_vis["assets"]["512890"]["fields"]["unit_nav"]["pit_available_count"], 4)
        self.assertEqual(delayed_vis["assets"]["512890"]["fields"]["cum_nav"]["pit_available_count"], 4)
        self.assertEqual(delayed_vis["assets"]["512890"]["fields"]["ohlcv"]["pit_available_count"], 5)
        self.assertEqual(delayed_vis["assets"]["511360"]["fields"]["unit_nav"]["pit_available_count"], 5)

        with (out_dir / "delayed-nav" / "missing-days.csv").open(encoding="utf-8-sig") as fh:
            miss_rows = list(csv.DictReader(fh))
        self.assertEqual(len(miss_rows), 2)
        self.assertEqual({(r["code"], r["day"], r["field"], r["category"]) for r in miss_rows}, {
            ("512890", "2026-12-23", "unit_nav", "late_after_cutoff"),
            ("512890", "2026-12-23", "cum_nav", "late_after_cutoff"),
        })

        # Review manifest dynamic comparison (if present in repo)
        rev = normal_vis["review_20261229_comparison"]
        if rev.get("present"):
            self.assertFalse(rev["matches_registered_history"])
            self.assertTrue(rev["preregistered_input_hash_mismatch"])
            self.assertTrue(rev["historical"]["matches_recomputed"])
            self.assertTrue(rev["stress"]["matches_recomputed"])

    def test_anti_example_60_days_all_available_in_2030(self) -> None:
        """60 consecutive complete days with available_at=2030 MUST flag future data & incomplete PIT coverage."""
        closed_2026 = official_days()[2026]
        open_days: list[str] = []
        cur = date(2026, 7, 1)
        while len(open_days) < 60:
            if cur.weekday() < 5 and cur not in closed_2026:
                open_days.append(cur.isoformat())
            cur += timedelta(days=1)
        start_day, end_day = open_days[0], open_days[-1]
        all_cal_days = []
        c2 = date.fromisoformat(start_day)
        while c2 <= date.fromisoformat(end_day):
            all_cal_days.append((c2.isoformat(), c2.weekday() < 5 and c2 not in closed_2026))
            c2 += timedelta(days=1)

        for retrieved_at in ("2026-12-29T09:00:00+08:00", "2030-01-02T09:00:00+08:00"):
            case_dir = self.root / f"future2030-{retrieved_at[:4]}"
            m_dir, f_dir, c_dir, out_dir = (
                case_dir / "market",
                case_dir / "fund",
                case_dir / "calendar",
                case_dir / "out",
            )
            for d in (m_dir, f_dir, c_dir):
                d.mkdir(parents=True, exist_ok=True)
            future_avail = "2030-01-01T18:00:00+08:00"
            code = "512890"

            daily_rows, units_rows, nav_rows = [], [], []
            for d in open_days:
                daily_rows.append({
                    "schema_version": 1, "code": code, "day": d,
                    "open": 1.10, "high": 1.12, "low": 1.09, "close": 1.11,
                    "volume": 80_000_000, "amount": 88_800_000.0,
                    "source": "fixture_src", "source_url": f"fixture://daily/{code}/{d}",
                    "retrieved_at": retrieved_at, "available_at": future_avail,
                    "evidence_sha256": _ev(f"d:{d}"),
                })
                units_rows.append({
                    "schema_version": 1, "code": code, "day": d, "shares": 9_000_000_000,
                    "source": "fixture_src", "source_url": f"fixture://units/{code}/{d}",
                    "retrieved_at": retrieved_at, "available_at": future_avail,
                    "evidence_sha256": _ev(f"u:{d}"),
                })
                nav_rows.append({
                    "schema_version": 1, "code": code, "day": d, "unit_nav": 1.11, "cum_nav": 1.42,
                    "source": "fixture_src", "source_url": f"fixture://nav/{code}/{d}",
                    "retrieved_at": retrieved_at, "available_at": future_avail,
                    "evidence_sha256": _ev(f"n:{d}"),
                })

            ec.write_manifest(
                m_dir, mode="fixture", scope={"codes": [code], "start_day": start_day, "end_day": end_day},
                files=[ec.write_jsonl(m_dir / "daily.jsonl", daily_rows), ec.write_jsonl(m_dir / "units.jsonl", units_rows)],
                failures=[],
            )
            ec.write_manifest(
                f_dir, mode="fixture", scope={"codes": [code], "start_day": start_day, "end_day": end_day},
                files=[
                    ec.write_jsonl(f_dir / "metadata.jsonl", [{
                        "schema_version": 1, "code": code, "exchange": "SSE",
                        "official_listing_date": "2019-01-18", "index_name": "中证红利低波动",
                        "source": "fixture_src", "source_url": "fixture://meta/512890",
                        "retrieved_at": retrieved_at, "available_at": future_avail,
                        "evidence_sha256": _ev("meta"),
                    }]),
                    ec.write_jsonl(f_dir / "nav.jsonl", nav_rows),
                    ec.write_jsonl(f_dir / "actions.jsonl", []),
                    ec.write_jsonl(f_dir / "action_coverage.jsonl", [
                        {
                            "schema_version": 1, "code": code, "action_type": at,
                            "start_day": start_day, "end_day": end_day, "status": "confirmed_none",
                            "source": "fixture_src", "source_url": f"fixture://cov/{at}",
                            "retrieved_at": retrieved_at, "available_at": future_avail,
                            "evidence_sha256": _ev(f"cov:{at}"),
                        }
                        for at in ("dividend", "split")
                    ]),
                ],
                failures=[],
            )
            cal_rows = [{
                "schema_version": 1, "exchange": "SSE", "day": d, "is_open": is_op,
                "source": "fixture_cal", "source_url": "fixture://cal/SSE",
                "retrieved_at": "2026-12-29T09:00:00+08:00", "available_at": "2025-12-26T18:00:00+08:00",
                "evidence_sha256": _ev("cal"),
            } for d, is_op in all_cal_days]
            ec.write_manifest(
                c_dir, mode="fixture", scope={"codes": [], "start_day": start_day, "end_day": end_day},
                files=[ec.write_jsonl(c_dir / "sessions.jsonl", cal_rows)], failures=[],
            )
            cutoffs_p = case_dir / "cutoffs.jsonl"
            ec.write_jsonl(cutoffs_p, [{"day": d, "cutoff_at": f"{d}T21:10:00+08:00"} for d in open_days])

            report = ec.run_evidence_check(
                market_dir=m_dir, fund_dir=f_dir, calendar_dir=c_dir,
                cutoffs_path=cutoffs_p, out_dir=out_dir, review_manifest_path=None,
            )
            asset = report["assets"][code]
            # Static fields all satisfied (60 days, turnover >= 50M), yet PIT MUST fail!
            self.assertEqual(asset["validate_asset_data_contract_failures"], ["point_in_time_unverified"])
            self.assertFalse(asset["window_pit_all_eight_passed"])
            self.assertFalse(report["ready_for_full_q007_backtest"])
            for fname in ec.DAILY_FIELDS:
                fsum = asset["fields"][fname]
                self.assertEqual(fsum["expected_days"], 60)
                self.assertEqual(fsum["observed_count"], 60)
                self.assertEqual(fsum["pit_available_count"], 0)
                self.assertEqual(fsum["future_data_count"], 60)
                self.assertEqual(fsum["pass_ratio"], 0.0)
            self.assertEqual(asset["fields"]["dividends"]["pit_available_count"], 0)
            self.assertEqual(asset["fields"]["splits"]["pit_available_count"], 0)
            self.assertEqual(asset["fields"]["official_listing_date"]["pit_available_count"], 0)

    def test_anti_example_simultaneous_deletion_of_reference_and_all_etfs(self) -> None:
        """Deleting the same segment from all ETFs (and any reference) is still caught by external calendar."""
        inp = ec.create_minimal_fixture_inputs(self.root / "simdel")
        deleted_days = {"2026-12-22", "2026-12-23", "2026-12-24"}
        for pkg_dir, fname in (
            (inp["market_dir"], "daily.jsonl"),
            (inp["market_dir"], "units.jsonl"),
            (inp["fund_dir"], "nav.jsonl"),
        ):
            p = pkg_dir / fname
            kept = [json.loads(line) for line in p.read_text(encoding="utf-8").splitlines()
                    if line.strip() and json.loads(line)["day"] not in deleted_days]
            ec.write_jsonl(p, kept)
        _rewrite_package_manifest(inp["market_dir"])
        _rewrite_package_manifest(inp["fund_dir"])

        report = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            out_dir=self.root / "simdel-out", review_manifest_path=None,
        )
        for code in ("512890", "511360"):
            for fname in ec.DAILY_FIELDS:
                fs = report["assets"][code]["fields"][fname]
                self.assertEqual(fs["expected_days"], 5)
                self.assertEqual(fs["observed_count"], 2)
                self.assertEqual(fs["missing_days_count"], 3)
                self.assertEqual(fs["pit_available_count"], 2)
        with (self.root / "simdel-out" / "missing-days.csv").open(encoding="utf-8-sig") as fh:
            miss = list(csv.DictReader(fh))
        missing_dates_found = {r["day"] for r in miss if r["category"] == "missing_observation"}
        self.assertEqual(missing_dates_found, deleted_days)

    def test_listing_date_boundaries_and_missing_listing_evidence(self) -> None:
        """Pre-listing days excluded, pre-listing bar data flagged, missing listing evidence marks asset pending."""
        inp = ec.create_minimal_fixture_inputs(self.root / "listing")
        # 512890 lists on 2026-12-23 (no pre-listing bars -> 2 pre-listing excluded, 3 expected)
        # 511360 lists on 2026-12-23 (keeps 2026-12-21..22 bars -> pre_listing_bar_data error!)
        # 510880 has daily bars but NO listing metadata -> pending_listing_evidence!
        daily = [json.loads(l) for l in (inp["market_dir"] / "daily.jsonl").read_text("utf-8").splitlines() if l.strip()]
        units = [json.loads(l) for l in (inp["market_dir"] / "units.jsonl").read_text("utf-8").splitlines() if l.strip()]
        nav = [json.loads(l) for l in (inp["fund_dir"] / "nav.jsonl").read_text("utf-8").splitlines() if l.strip()]

        daily = [r for r in daily if not (r["code"] == "512890" and r["day"] < "2026-12-23")]
        units = [r for r in units if not (r["code"] == "512890" and r["day"] < "2026-12-23")]
        nav = [r for r in nav if not (r["code"] == "512890" and r["day"] < "2026-12-23")]
        # Add 510880 daily row without metadata
        extra_510880 = dict(daily[0], code="510880", day="2026-12-23")
        daily.append(extra_510880)
        ec.write_jsonl(inp["market_dir"] / "daily.jsonl", daily)
        ec.write_jsonl(inp["market_dir"] / "units.jsonl", units)
        ec.write_jsonl(inp["fund_dir"] / "nav.jsonl", nav)

        meta = [json.loads(l) for l in (inp["fund_dir"] / "metadata.jsonl").read_text("utf-8").splitlines() if l.strip()]
        for m in meta:
            m["official_listing_date"] = "2026-12-23"
            m["available_at"] = "2026-12-22T18:00:00+08:00"
        ec.write_jsonl(inp["fund_dir"] / "metadata.jsonl", meta)
        _rewrite_package_manifest(inp["market_dir"], scope={"codes": ["512890", "511360", "510880"], "start_day": "2026-12-21", "end_day": "2026-12-25"})
        _rewrite_package_manifest(inp["fund_dir"], scope={"codes": ["512890", "511360", "510880"], "start_day": "2026-12-21", "end_day": "2026-12-25"})

        report = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            out_dir=self.root / "listing-out", review_manifest_path=None,
        )
        # 512890: pre-listing excluded cleanly, 3/3 passed
        a512890 = report["assets"]["512890"]
        self.assertEqual(a512890["pre_listing_excluded_sessions"], 2)
        self.assertEqual(a512890["expected_sessions"], 3)
        self.assertTrue(a512890["window_pit_all_eight_passed"])
        self.assertEqual(a512890["fields"]["ohlcv"]["missing_days_count"], 0)

        # 511360: pre-listing bars caught
        a511360 = report["assets"]["511360"]
        self.assertEqual(a511360["pre_listing_bar_days"], ["2026-12-21", "2026-12-22"])
        self.assertFalse(a511360["window_pit_all_eight_passed"])
        self.assertTrue(any("pre_listing_bar_data" in x for x in a511360["validate_asset_data_contract_failures"]))

        # 510880: missing listing evidence -> pending
        a510880 = report["assets"]["510880"]
        self.assertFalse(a510880["listing_verified"])
        self.assertEqual(a510880["fields"]["ohlcv"]["status"], "pending_listing_evidence")
        self.assertIn("missing_or_invalid_official_listing_date", a510880["validate_asset_data_contract_failures"])

    def test_cross_timezone_and_announcement_without_time(self) -> None:
        """Cross-timezone UTC/-05:00 comparison works accurately; date-only & naive timestamps rejected."""
        inp = ec.create_minimal_fixture_inputs(self.root / "tz")
        nav = [json.loads(l) for l in (inp["fund_dir"] / "nav.jsonl").read_text("utf-8").splitlines() if l.strip()]
        for r in nav:
            if r["code"] == "512890" and r["day"] == "2026-12-21":
                # 13:05Z == 21:05+08:00 <= 21:10+08:00 -> VISIBLE
                r["available_at"] = "2026-12-21T13:05:00Z"
            elif r["code"] == "512890" and r["day"] == "2026-12-22":
                # 08:15-05:00 == 13:15Z == 21:15+08:00 > 21:10+08:00 -> LATE
                r["available_at"] = "2026-12-22T08:15:00-05:00"
            elif r["code"] == "512890" and r["day"] == "2026-12-23":
                # Date-only announcement without HH:MM -> REJECTED
                r["available_at"] = "2026-12-23"
            elif r["code"] == "512890" and r["day"] == "2026-12-24":
                # Naive timestamp without timezone -> REJECTED
                r["available_at"] = "2026-12-24T20:00:00"
            elif r["code"] == "512890" and r["day"] == "2026-12-25":
                # Null available_at -> unknown_available_at
                r["available_at"] = None
        ec.write_jsonl(inp["fund_dir"] / "nav.jsonl", nav)
        _rewrite_package_manifest(inp["fund_dir"])

        report = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            out_dir=self.root / "tz-out", review_manifest_path=None,
        )
        day_map = {d["day"]: d for d in report["assets"]["512890"]["fields"]["unit_nav"]["days"]}
        self.assertTrue(day_map["2026-12-21"]["pit_ok"])
        self.assertEqual(day_map["2026-12-22"]["category"], "late_after_cutoff")
        self.assertEqual(day_map["2026-12-23"]["category"], "announcement_without_time_or_tz")
        self.assertEqual(day_map["2026-12-24"]["category"], "announcement_without_time_or_tz")
        self.assertEqual(day_map["2026-12-25"]["category"], "unknown_available_at")

    def test_same_day_revision_immutability_and_same_timestamp_conflict(self) -> None:
        """Appending later revisions must not alter earlier cutoff snapshot; same-timestamp conflict fails."""
        inp = ec.create_minimal_fixture_inputs(self.root / "rev")
        nav = [json.loads(l) for l in (inp["fund_dir"] / "nav.jsonl").read_text("utf-8").splitlines() if l.strip()]
        # Replace 512890 2026-12-22 with v1 (19:00) and v2 (20:30)
        base_row = next(r for r in nav if r["code"] == "512890" and r["day"] == "2026-12-22")
        nav = [r for r in nav if not (r["code"] == "512890" and r["day"] == "2026-12-22")]
        v1 = dict(base_row, unit_nav=1.1200, cum_nav=1.4300, available_at="2026-12-22T19:00:00+08:00", evidence_sha256=_ev("v1"))
        v2 = dict(base_row, unit_nav=1.1210, cum_nav=1.4310, available_at="2026-12-22T20:30:00+08:00", evidence_sha256=_ev("v2"))
        nav.extend([v1, v2])
        ec.write_jsonl(inp["fund_dir"] / "nav.jsonl", nav)
        _rewrite_package_manifest(inp["fund_dir"])

        # Early cutoff at 19:30+08:00
        early_cutoffs = self.root / "rev" / "cutoffs-early.jsonl"
        ec.write_jsonl(early_cutoffs, [
            {"day": d, "cutoff_at": f"{d}T19:30:00+08:00" if d == "2026-12-22" else f"{d}T21:10:00+08:00"}
            for d in ("2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25")
        ])
        r_before = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=early_cutoffs,
            out_dir=self.root / "rev-out-before", review_manifest_path=None,
        )
        snap_before = r_before["assets"]["512890"]["pit_snapshots"]["unit_nav"]["2026-12-22"]
        self.assertAlmostEqual(snap_before["value"], 1.1200)
        self.assertEqual(snap_before["evidence_sha256"], _ev("v1"))

        # Now append v3 (22:00 same day) and v4 (next day) -> early cutoff MUST return exact same value & sha
        v3 = dict(base_row, unit_nav=1.1250, cum_nav=1.4350, available_at="2026-12-22T22:00:00+08:00", evidence_sha256=_ev("v3"))
        v4 = dict(base_row, unit_nav=1.1260, cum_nav=1.4360, available_at="2026-12-23T09:00:00+08:00", evidence_sha256=_ev("v4"))
        nav.extend([v3, v4])
        ec.write_jsonl(inp["fund_dir"] / "nav.jsonl", nav)
        _rewrite_package_manifest(inp["fund_dir"])

        r_after = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=early_cutoffs,
            out_dir=self.root / "rev-out-after", review_manifest_path=None,
        )
        snap_after = r_after["assets"]["512890"]["pit_snapshots"]["unit_nav"]["2026-12-22"]
        self.assertAlmostEqual(snap_after["value"], 1.1200)
        self.assertEqual(snap_after["evidence_sha256"], _ev("v1"))
        self.assertEqual(snap_after["later_revisions"], 3)

        # At 21:10 cutoff, v2 (20:30) is selected, with v1 superseded and v3/v4 later
        r_2110 = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            out_dir=self.root / "rev-out-2110", review_manifest_path=None,
        )
        snap_2110 = r_2110["assets"]["512890"]["pit_snapshots"]["unit_nav"]["2026-12-22"]
        self.assertAlmostEqual(snap_2110["value"], 1.1210)
        self.assertEqual(snap_2110["evidence_sha256"], _ev("v2"))
        self.assertEqual(snap_2110["superseded_versions"], 1)
        self.assertEqual(snap_2110["later_revisions"], 2)

        # Same-timestamp conflict at 20:30 -> MUST fail, never silently overwrite
        v2_conflict = dict(base_row, unit_nav=1.1999, cum_nav=1.4310, available_at="2026-12-22T20:30:00+08:00", evidence_sha256=_ev("v2c"))
        nav.append(v2_conflict)
        ec.write_jsonl(inp["fund_dir"] / "nav.jsonl", nav)
        _rewrite_package_manifest(inp["fund_dir"])

        r_conflict = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            out_dir=self.root / "rev-out-conflict", review_manifest_path=None,
        )
        day22 = next(d for d in r_conflict["assets"]["512890"]["fields"]["unit_nav"]["days"] if d["day"] == "2026-12-22")
        self.assertFalse(day22["pit_ok"])
        self.assertEqual(day22["category"], "same_timestamp_conflict")

    def test_manifest_integrity_missing_file_forged_rows_forged_sha_and_mixed_modes(self) -> None:
        """Missing file, forged row count, forged sha256, mixed modes, and fixture:// in public mode all fail."""
        # 1. Missing file
        inp1 = ec.create_minimal_fixture_inputs(self.root / "bad-missing")
        (inp1["market_dir"] / "units.jsonl").unlink()
        rc = ec.main([
            "--market-dir", str(inp1["market_dir"]),
            "--fund-dir", str(inp1["fund_dir"]),
            "--calendar-dir", str(inp1["calendar_dir"]),
            "--cutoffs", str(inp1["cutoffs_path"]),
            "--out-dir", str(self.root / "bad-missing-out"),
            "--review-manifest", "none",
        ])
        self.assertEqual(rc, 2)
        vis1 = json.loads((self.root / "bad-missing-out" / "visibility.json").read_text("utf-8"))
        self.assertFalse(vis1["integrity_passed"])
        self.assertIn("missing_file", {e["code"] for e in vis1["integrity_errors"]})

        # 2. Forged row count & forged sha256
        inp2 = ec.create_minimal_fixture_inputs(self.root / "bad-forged")
        m_path = inp2["market_dir"] / "manifest.json"
        m_obj = json.loads(m_path.read_text("utf-8"))
        m_obj["files"][0]["rows"] = 999
        m_obj["files"][1]["sha256"] = "0" * 64
        m_path.write_text(json.dumps(m_obj, indent=2), encoding="utf-8")
        vis2 = ec.run_evidence_check(
            market_dir=inp2["market_dir"], fund_dir=inp2["fund_dir"],
            calendar_dir=inp2["calendar_dir"], cutoffs_path=inp2["cutoffs_path"],
            out_dir=self.root / "bad-forged-out", review_manifest_path=None,
        )
        self.assertFalse(vis2["integrity_passed"])
        err_codes2 = {e["code"] for e in vis2["integrity_errors"]}
        self.assertIn("row_count_mismatch", err_codes2)
        self.assertIn("sha256_mismatch", err_codes2)

        # 3. Mixed modes (market=fixture, fund=public) + fixture:// in public mode
        inp3 = ec.create_minimal_fixture_inputs(self.root / "bad-mixed")
        _rewrite_package_manifest(inp3["fund_dir"], mode="public")
        vis3 = ec.run_evidence_check(
            market_dir=inp3["market_dir"], fund_dir=inp3["fund_dir"],
            calendar_dir=inp3["calendar_dir"], cutoffs_path=inp3["cutoffs_path"],
            out_dir=self.root / "bad-mixed-out", review_manifest_path=None,
        )
        self.assertFalse(vis3["integrity_passed"])
        err_codes3 = {e["code"] for e in vis3["integrity_errors"]}
        self.assertIn("mixed_modes", err_codes3)
        self.assertIn("fixture_source_in_non_fixture_mode", err_codes3)

    def test_unknown_corporate_action_cannot_become_confirmed_none(self) -> None:
        """Empty actions.jsonl with status=unknown or missing coverage NEVER upgrades to confirmed_none."""
        inp = ec.create_minimal_fixture_inputs(self.root / "actions")
        cov = [json.loads(l) for l in (inp["fund_dir"] / "action_coverage.jsonl").read_text("utf-8").splitlines() if l.strip()]
        # 512890 dividend -> unknown; 512890 split -> missing row; 511360 dividend -> events_found with valid event
        new_cov = []
        for r in cov:
            if r["code"] == "512890" and r["action_type"] == "dividend":
                r["status"] = "unknown"
                new_cov.append(r)
            elif r["code"] == "512890" and r["action_type"] == "split":
                continue  # omit coverage attestation
            elif r["code"] == "511360" and r["action_type"] == "dividend":
                r["status"] = "events_found"
                new_cov.append(r)
            else:
                new_cov.append(r)
        ec.write_jsonl(inp["fund_dir"] / "action_coverage.jsonl", new_cov)
        ec.write_jsonl(inp["fund_dir"] / "actions.jsonl", [{
            "schema_version": 1, "code": "511360", "action_type": "dividend",
            "ex_day": "2026-12-23", "record_day": "2026-12-22", "pay_day": "2026-12-25",
            "cash_per_share": 0.25, "split_ratio": None,
            "source": "fixture_exchange_announcements",
            "source_url": "fixture://actions/511360/2026-12-23",
            "retrieved_at": "2026-12-26T09:00:00+08:00",
            "available_at": "2026-12-20T18:00:00+08:00",
            "evidence_sha256": _ev("div-511360"),
        }])
        _rewrite_package_manifest(inp["fund_dir"])

        report = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            out_dir=self.root / "actions-out", review_manifest_path=None,
        )
        a512890 = report["assets"]["512890"]
        self.assertEqual(a512890["fields"]["dividends"]["coverage_status"], "unknown")
        self.assertEqual(a512890["fields"]["dividends"]["pit_available_count"], 0)
        self.assertFalse(a512890["mapped_contract"]["has_dividends"])
        self.assertEqual(a512890["fields"]["splits"]["coverage_status"], "unknown")
        self.assertEqual(a512890["fields"]["splits"]["pit_available_count"], 0)
        self.assertFalse(a512890["mapped_contract"]["has_splits"])

        # 511360 dividend event with valid announcement timestamp passes!
        a511360 = report["assets"]["511360"]
        self.assertEqual(a511360["fields"]["dividends"]["coverage_status"], "events_found")
        self.assertEqual(a511360["fields"]["dividends"]["pit_available_count"], 1)
        self.assertTrue(a511360["window_pit_all_eight_passed"])

    def test_inputs_strictly_readonly_and_calendar_builder_never_guesses_2022_2024(self) -> None:
        """Audit with --delay-nav never mutates inputs; calendar builder leaves 2022-2024 unverified offline."""
        inp_root = self.root / "readonly-inp"
        inp = ec.create_minimal_fixture_inputs(inp_root)
        before_hashes = _snapshot_tree_hashes(inp_root)

        report = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            out_dir=self.root / "readonly-out", review_manifest_path=None,
            delay_nav_specs=["512890:2026-12-23:2026-12-24T09:00:00+08:00"],
        )
        after_hashes = _snapshot_tree_hashes(inp_root)
        self.assertEqual(before_hashes, after_hashes)
        self.assertEqual(report["assets"]["512890"]["fields"]["unit_nav"]["pit_available_count"], 4)
        self.assertEqual(report["assets"]["511360"]["fields"]["unit_nav"]["pit_available_count"], 5)

        cal_dir = self.root / "cal-build"
        cal_res = ec.build_official_calendar_package(
            cal_dir, years=[2022, 2023, 2024, 2025, 2026], mode="local_snapshot", fetch_public=False,
        )
        self.assertEqual(cal_res["verified_years"], [2025, 2026])
        self.assertEqual(cal_res["unverified_years"], [2022, 2023, 2024])
        session_rows = [json.loads(l) for l in (cal_dir / "sessions.jsonl").read_text("utf-8").splitlines() if l.strip()]
        self.assertTrue(all(r["day"][:4] in ("2025", "2026") for r in session_rows))
        self.assertTrue(all("code" not in r for r in session_rows))
        # Real/local calendar rows must never backfill fabricated available_at
        self.assertTrue(all(r["available_at"] is None for r in session_rows))

        # mode="public" without fetch_public must NEVER fall back to local official_days()
        pub_cal_dir = self.root / "cal-pub-offline"
        pub_res = ec.build_official_calendar_package(
            pub_cal_dir, years=[2025, 2026], mode="public", fetch_public=False,
        )
        self.assertEqual(pub_res["session_rows"], 0)
        self.assertEqual(pub_res["verified_exchange_years"], {"SSE": [], "SZSE": []})
        self.assertEqual(pub_res["unverified_exchange_years"], {"SSE": [2025, 2026], "SZSE": [2025, 2026]})

    def test_calendar_null_available_at_keeps_denominator_and_flags_pit_unverified(self) -> None:
        """Calendar rows with available_at=null still detect missing bars, but flag calendar PIT unverified."""
        inp = ec.create_minimal_fixture_inputs(self.root / "cal-null-avail")
        cal = [json.loads(l) for l in (inp["calendar_dir"] / "sessions.jsonl").read_text("utf-8").splitlines() if l.strip()]
        for r in cal:
            r["available_at"] = None
        ec.write_jsonl(inp["calendar_dir"] / "sessions.jsonl", cal)
        _rewrite_package_manifest(inp["calendar_dir"])

        # Also delete one daily bar on 2026-12-23 for 512890 to verify denominator still catches the gap
        daily = [json.loads(l) for l in (inp["market_dir"] / "daily.jsonl").read_text("utf-8").splitlines() if l.strip()]
        daily = [r for r in daily if not (r["code"] == "512890" and r["day"] == "2026-12-23")]
        ec.write_jsonl(inp["market_dir"] / "daily.jsonl", daily)
        _rewrite_package_manifest(inp["market_dir"])

        report = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            out_dir=self.root / "cal-null-avail-out", review_manifest_path=None,
        )
        self.assertTrue(report["integrity_passed"])
        issue_codes = {i["code"] for i in report["calendar_audit"]["calendar_issues"]}
        self.assertIn("calendar_available_at_unverified", issue_codes)
        # Missing bar is STILL detected using the structurally verified calendar denominator
        self.assertEqual(report["assets"]["512890"]["expected_sessions"], 5)
        self.assertEqual(report["assets"]["512890"]["fields"]["ohlcv"]["missing_days_count"], 1)
        # Neither asset silently passes PIT when calendar available_at is unverified
        self.assertFalse(report["assets"]["512890"]["window_pit_all_eight_passed"])
        self.assertFalse(report["assets"]["511360"]["window_pit_all_eight_passed"])
        self.assertFalse(report["assets"]["511360"]["mapped_contract"]["point_in_time_verified"])

    def test_unit_mismatch_and_unverified_calendar_date(self) -> None:
        """100x unit mismatch (lots vs shares) and missing calendar date are explicitly caught."""
        inp = ec.create_minimal_fixture_inputs(self.root / "units-cal")
        # Break volume unit on 512890 2026-12-21 (divide volume by 100 -> 100x vwap mismatch)
        daily = [json.loads(l) for l in (inp["market_dir"] / "daily.jsonl").read_text("utf-8").splitlines() if l.strip()]
        for r in daily:
            if r["code"] == "512890" and r["day"] == "2026-12-21":
                r["volume"] = r["volume"] // 100
        ec.write_jsonl(inp["market_dir"] / "daily.jsonl", daily)
        _rewrite_package_manifest(inp["market_dir"])

        # Remove 2026-12-24 from SSE calendar -> must be flagged unverified_calendar_date, never guessed
        cal = [json.loads(l) for l in (inp["calendar_dir"] / "sessions.jsonl").read_text("utf-8").splitlines() if l.strip()]
        cal = [r for r in cal if not (r["exchange"] == "SSE" and r["day"] == "2026-12-24")]
        ec.write_jsonl(inp["calendar_dir"] / "sessions.jsonl", cal)
        _rewrite_package_manifest(inp["calendar_dir"])

        report = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            out_dir=self.root / "units-cal-out", review_manifest_path=None,
        )
        self.assertEqual(report["assets"]["512890"]["unverified_calendar_dates"], ["2026-12-24"])
        self.assertFalse(report["assets"]["512890"]["window_pit_all_eight_passed"])
        day21_amt = next(d for d in report["assets"]["512890"]["fields"]["amount"]["days"] if d["day"] == "2026-12-21")
        self.assertFalse(day21_amt["pit_ok"])
        self.assertIn("unit_mismatch_amount_vs_price_volume", day21_amt["reason"])

    def test_later_calendar_revisions_do_not_erase_historical_gaps(self) -> None:
        inp = ec.create_minimal_fixture_inputs(self.root / "late")
        bar = inp["market_dir"] / "daily.jsonl"
        ec.write_jsonl(bar, [r for r in map(json.loads, bar.read_text("utf-8").splitlines())
                             if r["day"] != "2026-12-21"])
        _rewrite_package_manifest(inp["market_dir"])
        cal = inp["calendar_dir"] / "sessions.jsonl"
        rows = list(map(json.loads, cal.read_text("utf-8").splitlines()))
        for suffix, extra in [
            ("before", []),
            ("after", [dict(r, available_at="2026-12-26T08:00:00+08:00", is_open=False)
                       for r in rows if r["day"] == "2026-12-21"]),
        ]:
            ec.write_jsonl(cal, list(reversed(rows + extra)))
            _rewrite_package_manifest(inp["calendar_dir"])
            report = ec.run_evidence_check(**inp, out_dir=self.root / suffix, review_manifest_path=None)
            self.assertEqual(report["summary"]["total_missing_or_pit_gap_rows"], 4)
            self.assertEqual(report["summary"]["codes_passing_window_pit_all_eight"], [])
        self.assertEqual((self.root / "before/missing-days.csv").read_bytes(),
                         (self.root / "after/missing-days.csv").read_bytes())

    def test_calendar_cutoff_inclusive_timezone_conflict_and_scope(self) -> None:
        inp = ec.create_minimal_fixture_inputs(self.root / "boundary")
        cal = inp["calendar_dir"] / "sessions.jsonl"
        original = list(map(json.loads, cal.read_text("utf-8").splitlines()))
        test_days = [
            ("before", "2026-12-21T21:09:59+08:00", True),
            ("exact", "2026-12-21T13:10:00Z", True),
            ("late", "2026-12-21T21:10:00.001+08:00", False),
            ("closed_late", "2026-12-21T13:11:00Z", False),
            ("conflict", "2026-12-21T13:10:00Z", False),
            ("outside", "2026-12-21T13:10:00Z", True),
        ]
        for label, stamp, expected in test_days:
            with self.subTest(label=label):
                first = dict(original[0], available_at=stamp, is_open=label != "closed_late")
                updated = [first, *original[1:]]
                if label == "conflict":
                    updated.append(dict(first, available_at="2026-12-21T21:10:00+08:00", is_open=False))
                if label == "outside":
                    updated.append(dict(first, day="2026-12-30", available_at=None))
                ec.write_jsonl(cal, updated)
                _rewrite_package_manifest(inp["calendar_dir"])
                report = ec.run_evidence_check(**inp, out_dir=self.root / label, review_manifest_path=None)
                self.assertEqual(report["assets"]["512890"]["window_pit_all_eight_passed"], expected)
                if not expected:
                    self.assertIn("2026-12-21", report["assets"]["512890"]["calendar_pit_unverified_dates"])

    def test_public_raw_required_even_if_manifest_intact(self) -> None:
        inp = ec.create_minimal_fixture_inputs(self.root / "public")
        for key in ("market_dir", "fund_dir", "calendar_dir"):
            d = inp[key]
            (d / "raw").mkdir()
            for path in d.glob("*.jsonl"):
                raw = d / "raw" / path.name
                raw.write_bytes(path.read_bytes())
                updated = [dict(r, source="public_test", source_url="https://example.invalid",
                                evidence_sha256=ec.sha256_file(raw), evidence_path="raw/" + raw.name)
                           for r in map(json.loads, path.read_text("utf-8").splitlines())]
                ec.write_jsonl(path, updated)
            _rewrite_package_manifest(d, mode="public")
        good = ec.run_evidence_check(**inp, out_dir=self.root / "verified", review_manifest_path=None)
        self.assertEqual(len(good["summary"]["codes_passing_window_pit_all_eight"]), 2)
        target = inp["market_dir"] / "raw" / "daily.jsonl"
        for label in ("modified", "missing"):
            with self.subTest(label=label):
                if label == "modified":
                    target.write_bytes(b"changed")
                else:
                    target.unlink()
                bad = ec.run_evidence_check(**inp, out_dir=self.root / label, review_manifest_path=None)
                self.assertFalse(bad["integrity_passed"])
                self.assertFalse(bad["summary"]["codes_passing_window_pit_all_eight"])
                self.assertTrue(bad["manifest_integrity_passed"])
                self.assertEqual(bad["raw_evidence"]["market"]["unverified_rows"], 10)

    def test_public_split_confirmation_pdf_must_match_separately(self) -> None:
        raw = self.root / "raw"
        raw.mkdir()
        notice, result = raw / "notice.pdf", raw / "result.pdf"
        notice.write_bytes(b"notice")
        result.write_bytes(b"confirmation")
        row = {"code": "588170", "action_type": "split", "evidence_path": "raw/notice.pdf",
               "evidence_sha256": ec.sha256_file(notice), "confirmation_documents": [
                   {"evidence_path": "raw/result.pdf", "evidence_sha256": ec.sha256_file(result)}
               ]}
        pkg = ec.PackageLoadResult("fund", self.root, None, "public", {}, {"actions.jsonl": [row]})
        self.assertEqual(ec._verify_raw_evidence(pkg, [])["status"], "verified")
        for expected in ("raw_evidence_digest_mismatch", "raw_evidence_unavailable",
                         "invalid_confirmation_documents"):
            with self.subTest(expected=expected):
                if expected == "raw_evidence_digest_mismatch":
                    result.write_bytes(b"wrong")
                elif expected == "raw_evidence_unavailable":
                    result.unlink()
                else:
                    row["confirmation_documents"] = "malformed"
                errors = []
                self.assertEqual(ec._verify_raw_evidence(pkg, errors)["unverified_rows"], 1)
                self.assertEqual(errors[0]["code"], expected)

    def test_sse_requires_full_annual_and_matching_spring_notice(self) -> None:
        # Synthetic intervals for parser validation, deliberately unrelated to any real calendar.
        labels = ["元旦", "春节", "清明节", "劳动节", "端午节", "中秋节、国庆节"]
        parts = [f"（一）{label}：1月{n}日（星期一）休市，1月{n + 1}日（星期二）起照常开市。"
                 for label, n in zip(labels, [1, 3, 8, 10, 15, 17])]
        prefix = "上海证券交易所2024年部分节假日休市安排的通知"
        annual = prefix + "".join(parts)
        spring = "2024年春节休市安排" + parts[1]
        sessions = ec.parse_sse_notices(annual.encode(), spring.encode(), 2024)
        self.assertFalse(sessions["2024-01-03"])
        self.assertTrue(sessions["2024-01-04"])
        self.assertEqual(len(sessions), 366)
        for a, b in [(annual, spring.replace("3日", "5日")), (annual.replace(parts[0], ""), spring),
                     (annual, ""), (annual.replace("2024", "2023"), spring)]:
            with self.assertRaises(ValueError):
                ec.parse_sse_notices(a.encode(), b.encode(), 2024)

    def test_parse_szse_month_list_payload_offline(self) -> None:
        """Offline validation of SZSE official monthList parser (strict date & flag checks)."""
        parsed = ec.parse_szse_month_list_payload(
            {
                "data": [
                    {"jyrq": "2022-01-03", "jybz": "0", "zrxh": 2},
                    {"jyrq": "2022-01-04", "jybz": "1", "zrxh": 3},
                    {"jyrq": "2022-02-01", "jybz": "0", "zrxh": 3},
                ]
            },
            expected_month="2022-01",
        )
        self.assertEqual(parsed, [("2022-01-03", False), ("2022-01-04", True)])
        with self.assertRaises(ValueError):
            ec.parse_szse_month_list_payload({"data": [{"jyrq": "2022-01-04", "jybz": "2"}]})

    def test_time_evidence_minimal_fixture_binding_and_calendar_block(self) -> None:
        """Base rows with available_at=null fail PIT (0/2); valid time-evidence unlocks 2/2 while staying read-only."""
        inp_root = self.root / "te-base"
        inp = ec.create_minimal_time_evidence_fixture(inp_root)
        before_hashes = _snapshot_tree_hashes(inp_root)

        # 1. Without time-evidence: original diagnostic stays compatible, 0/2 pass PIT
        no_te = ec.run_evidence_check(
            market_dir=inp["market_dir"],
            fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"],
            cutoffs_path=inp["cutoffs_path"],
            out_dir=self.root / "te-none-out",
            review_manifest_path=None,
        )
        self.assertTrue(no_te["integrity_passed"])
        self.assertFalse(no_te["ready_for_full_q007_backtest"])
        self.assertEqual(no_te["summary"]["codes_passing_window_pit_all_eight"], [])
        self.assertEqual(no_te["assets"]["512890"]["fields"]["ohlcv"]["pit_available_count"], 0)
        self.assertEqual(no_te["assets"]["512890"]["fields"]["ohlcv"]["unknown_time_count"], 5)
        self.assertEqual(no_te["assets"]["512890"]["fields"]["ohlcv"]["structural_coverage_ratio"], 1.0)

        # 2. With standalone time-evidence dirs: 2/2 pass PIT; raw-locations.csv written; impact tracked
        with_te = ec.run_evidence_check(
            market_dir=inp["market_dir"],
            fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"],
            cutoffs_path=inp["cutoffs_path"],
            time_evidence_dirs=[inp["time_evidence_market_dir"], inp["time_evidence_fund_dir"]],
            out_dir=self.root / "te-with-out",
            review_manifest_path=None,
        )
        self.assertEqual(before_hashes, _snapshot_tree_hashes(inp_root))
        self.assertTrue(with_te["integrity_passed"])
        self.assertFalse(with_te["ready_for_full_q007_backtest"])
        self.assertEqual(with_te["summary"]["codes_passing_window_pit_all_eight"], ["511360", "512890"])
        self.assertTrue((self.root / "te-with-out" / "raw-locations.csv").is_file())
        self.assertEqual(with_te["assets"]["512890"]["fields"]["ohlcv"]["pit_delta_from_time_evidence"], 5)
        self.assertEqual(with_te["assets"]["512890"]["fields"]["unit_nav"]["pit_delta_from_time_evidence"], 5)
        self.assertEqual(with_te["time_evidence_audit"]["unmatched_rows"], 0)
        self.assertEqual(with_te["time_evidence_audit"]["raw_error_rows"], 0)

        # 3. Calendar itself lacking available_at is listed separately and still blocks all-8 PIT pass
        cal_p = inp["calendar_dir"] / "sessions.jsonl"
        cal_rows = [dict(json.loads(l), available_at=None) for l in cal_p.read_text("utf-8").splitlines() if l.strip()]
        ec.write_jsonl(cal_p, cal_rows)
        _rewrite_package_manifest(inp["calendar_dir"])
        cal_blocked = ec.run_evidence_check(
            market_dir=inp["market_dir"],
            fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"],
            cutoffs_path=inp["cutoffs_path"],
            time_evidence_dirs=[inp["time_evidence_market_dir"], inp["time_evidence_fund_dir"]],
            out_dir=self.root / "te-cal-blocked-out",
            review_manifest_path=None,
        )
        self.assertTrue(cal_blocked["integrity_passed"])
        self.assertEqual(cal_blocked["summary"]["codes_passing_window_pit_all_eight"], [])
        self.assertTrue(cal_blocked["summary"]["calendar_pit_blocks_any_exchange"])
        self.assertEqual(cal_blocked["calendar_audit"]["calendar_visibility_summary"]["SSE"]["pit_unverified_days"], 5)
        self.assertIn("calendar_pit_unverified(5d)", cal_blocked["assets"]["512890"]["time_evidence_impact"]["remaining_unmet_conditions"])
        self.assertEqual(cal_blocked["assets"]["512890"]["fields"]["ohlcv"]["pit_available_count"], 5)

    def test_time_evidence_contradictory_clocks_and_missing_window(self) -> None:
        for label in ("observed_before", "observed_after", "retrieved_before", "unbound_window", "http_header"):
            with self.subTest(label=label):
                inp = ec.create_minimal_time_evidence_fixture(self.root / label)
                mkt = inp.pop("time_evidence_market_dir")
                fund = inp.pop("time_evidence_fund_dir")
                path = mkt / "time-evidence.jsonl"
                if label == "retrieved_before":
                    path = inp["market_dir"] / "daily.jsonl"
                elif label == "unbound_window":
                    path = fund / "time-evidence.jsonl"
                records = [json.loads(s) for s in path.read_text(encoding="utf-8").splitlines()]
                if label == "unbound_window":
                    rec = next(r for r in records if r["dataset"] == "action_coverage")
                    rec.pop("start_day", None)
                else:
                    rec = records[0]
                    if label == "retrieved_before":
                        rec["retrieved_at"] = "2026-12-21T10:00:00+08:00"
                    elif label == "http_header":
                        rec["proof_basis"] = label
                    else:
                        rec["observed_at"] = ("2026-12-21T10:00:00+08:00" if label == "observed_before"
                                              else "2026-12-27T10:00:00+08:00")
                ec.write_jsonl(path, records)
                _rewrite_package_manifest(path.parent)
                report = ec.run_evidence_check(**inp, time_evidence_dirs=[mkt, fund],
                                               out_dir=self.root / (label + "-out"), review_manifest_path=None)
                self.assertFalse(report["assets"][rec["code"]]["window_pit_all_eight_passed"])

    def test_time_evidence_cutoff_boundaries_and_equivalent_timezones(self) -> None:
        """Before cutoff, exact cutoff, +1ms late, and equivalent UTC/-05:00 timezones."""
        inp = ec.create_minimal_time_evidence_fixture(self.root / "te-tz")
        te_path = inp["time_evidence_fund_dir"] / "time-evidence.jsonl"
        rows = [json.loads(l) for l in te_path.read_text("utf-8").splitlines() if l.strip()]
        overrides = {
            "2026-12-21": "2026-12-21T21:09:59.999+08:00",   # 1ms before cutoff -> PASS
            "2026-12-22": "2026-12-22T21:10:00+08:00",       # exact cutoff -> PASS
            "2026-12-23": "2026-12-23T21:10:00.001+08:00",   # 1ms late -> FAIL
            "2026-12-24": "2026-12-24T13:10:00Z",            # equivalent UTC == 21:10:00+08:00 -> PASS
            "2026-12-25": "2026-12-25T08:10:00.001-05:00",   # 1ms late in -05:00 -> FAIL
        }
        for r in rows:
            if r["dataset"] == "nav" and r["code"] == "512890" and r["field"] == "unit_nav" and r["day"] in overrides:
                r["published_at"] = overrides[r["day"]]
        ec.write_jsonl(te_path, rows)
        _rewrite_package_manifest(inp["time_evidence_fund_dir"])

        report = ec.run_evidence_check(
            market_dir=inp["market_dir"],
            fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"],
            cutoffs_path=inp["cutoffs_path"],
            time_evidence_dirs=[inp["time_evidence_market_dir"], inp["time_evidence_fund_dir"]],
            out_dir=self.root / "te-tz-out",
            review_manifest_path=None,
        )
        day_map = {d["day"]: d for d in report["assets"]["512890"]["fields"]["unit_nav"]["days"]}
        self.assertTrue(day_map["2026-12-21"]["pit_ok"])
        self.assertTrue(day_map["2026-12-22"]["pit_ok"])
        self.assertFalse(day_map["2026-12-23"]["pit_ok"])
        self.assertEqual(day_map["2026-12-23"]["category"], "late_after_cutoff")
        self.assertTrue(day_map["2026-12-24"]["pit_ok"])
        self.assertFalse(day_map["2026-12-25"]["pit_ok"])
        self.assertEqual(day_map["2026-12-25"]["category"], "late_after_cutoff")
        self.assertEqual(report["assets"]["512890"]["fields"]["unit_nav"]["pit_available_count"], 3)
        self.assertEqual(report["assets"]["512890"]["fields"]["unit_nav"]["late_after_cutoff_count"], 2)
        # cum_nav on 512890 stayed untouched (proves field-level isolation on shared nav.jsonl row)
        self.assertEqual(report["assets"]["512890"]["fields"]["cum_nav"]["pit_available_count"], 5)

    def test_time_evidence_non_exact_kinds_and_six_diagnostic_dimensions(self) -> None:
        """observed_only, date_only, unknown, and conflict NEVER grant historical available_at."""
        inp = ec.create_minimal_time_evidence_fixture(self.root / "te-kinds")
        te_path = inp["time_evidence_market_dir"] / "time-evidence.jsonl"
        rows = [json.loads(l) for l in te_path.read_text("utf-8").splitlines() if l.strip()]
        for r in rows:
            if r["dataset"] == "daily" and r["code"] == "512890" and r["field"] == "ohlcv":
                if r["day"] == "2026-12-21":
                    r["time_kind"] = "observed_only"
                    r["published_at"] = None
                    r["observed_at"] = "2026-12-21T16:35:00+08:00"  # earlier than cutoff, still rejected!
                    r["reason"] = "crawl_observed_only"
                elif r["day"] == "2026-12-22":
                    r["time_kind"] = "date_only"
                    r["published_at"] = "2026-12-22"
                    r["reason"] = "exchange_date_without_time"
                elif r["day"] == "2026-12-23":
                    r["time_kind"] = "unknown"
                    r["published_at"] = None
                    r["reason"] = "no_historical_timestamp"
                elif r["day"] == "2026-12-24":
                    r["time_kind"] = "conflict"
                    r["published_at"] = None
                    r["reason"] = "two_sources_disagree"
                elif r["day"] == "2026-12-25":
                    r["published_at"] = "2026-12-25T21:10:00.001+08:00"  # late
        ec.write_jsonl(te_path, rows)
        _rewrite_package_manifest(inp["time_evidence_market_dir"])

        report = ec.run_evidence_check(
            market_dir=inp["market_dir"],
            fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"],
            cutoffs_path=inp["cutoffs_path"],
            time_evidence_dirs=[inp["time_evidence_market_dir"], inp["time_evidence_fund_dir"]],
            out_dir=self.root / "te-kinds-out",
            review_manifest_path=None,
        )
        fsum = report["assets"]["512890"]["fields"]["ohlcv"]
        self.assertEqual(fsum["observed_count"], 5)
        self.assertEqual(fsum["structural_coverage_ratio"], 1.0)
        self.assertEqual(fsum["pit_available_count"], 0)
        self.assertEqual(fsum["unknown_time_count"], 3)       # observed_only + date_only + unknown
        self.assertEqual(fsum["conflict_count"], 1)           # conflict
        self.assertEqual(fsum["late_after_cutoff_count"], 1)  # +1ms late
        self.assertEqual(fsum["missing_raw_count"], 0)
        # Verify coverage.csv exposes all 6 dimensions explicitly
        with (self.root / "te-kinds-out" / "coverage.csv").open(encoding="utf-8-sig") as fh:
            cov_map = {(r["code"], r["field"]): r for r in csv.DictReader(fh)}
        row_ohlcv = cov_map[("512890", "ohlcv")]
        self.assertEqual(row_ohlcv["structural_coverage_ratio"], "1.0")
        self.assertEqual(row_ohlcv["pass_ratio"], "0.0")
        self.assertEqual(row_ohlcv["unknown_time_count"], "3")
        self.assertEqual(row_ohlcv["late_after_cutoff_count"], "1")
        self.assertEqual(row_ohlcv["conflict_count"], "1")
        self.assertEqual(row_ohlcv["missing_raw_count"], "0")
        # amount on 512890 was NOT affected by ohlcv's time-evidence changes
        self.assertEqual(report["assets"]["512890"]["fields"]["amount"]["pit_available_count"], 5)

    def test_time_evidence_misbinding_and_no_code_day_backfill(self) -> None:
        """Wrong version_sha256, wrong field, wrong action_type, or wrong announcement_id MUST NOT bind."""
        inp = ec.create_minimal_time_evidence_fixture(self.root / "te-misbind")
        te_mkt = inp["time_evidence_market_dir"] / "time-evidence.jsonl"
        rows = [json.loads(l) for l in te_mkt.read_text("utf-8").splitlines() if l.strip()]
        for r in rows:
            if r["dataset"] == "daily" and r["code"] == "512890" and r["day"] == "2026-12-21" and r["field"] == "ohlcv":
                # Same (dataset, code, day, field) but WRONG version_sha256 -> MUST NOT backfill!
                r["version_sha256"] = _ev("wrong-version-hash")
            if r["dataset"] == "daily" and r["code"] == "512890" and r["day"] == "2026-12-22" and r["field"] == "amount":
                # Drop amount time-evidence while keeping ohlcv on same daily row -> amount MUST NOT borrow ohlcv's time!
                r["_drop"] = True
        rows = [r for r in rows if not r.get("_drop")]
        ec.write_jsonl(te_mkt, rows)
        _rewrite_package_manifest(inp["time_evidence_market_dir"])

        # Add a dividend action row + misbound time-evidence (wrong announcement_id)
        act_sha = _ev("div-action-511360")
        ec.write_jsonl(inp["fund_dir"] / "actions.jsonl", [{
            "schema_version": 1, "code": "511360", "action_type": "dividend",
            "ex_day": "2026-12-23", "record_day": "2026-12-22", "pay_day": "2026-12-25",
            "cash_per_share": 0.25, "split_ratio": None,
            "announcement_title": "511360_分红公告_A",
            "source": "fixture_exchange_announcements",
            "source_url": "fixture://actions/511360/511360_20261220_ANN1.pdf",
            "retrieved_at": "2026-12-26T09:00:00+08:00",
            "available_at": None,
            "evidence_sha256": act_sha,
        }])
        cov_p = inp["fund_dir"] / "action_coverage.jsonl"
        cov_rows = [json.loads(l) for l in cov_p.read_text("utf-8").splitlines() if l.strip()]
        for cr in cov_rows:
            if cr["code"] == "511360" and cr["action_type"] == "dividend":
                cr["status"] = "events_found"
        ec.write_jsonl(cov_p, cov_rows)
        _rewrite_package_manifest(inp["fund_dir"])

        raw_act = inp["time_evidence_fund_dir"] / "raw" / "act_misbind.json"
        raw_act.write_bytes(b'{"notice":"wrong"}\n')
        te_fund = inp["time_evidence_fund_dir"] / "time-evidence.jsonl"
        f_rows = [json.loads(l) for l in te_fund.read_text("utf-8").splitlines() if l.strip()]
        f_rows.append({
            "dataset": "actions", "code": "511360", "day": "2026-12-23", "field": "dividends",
            # A substring of a filename must never identify an announcement.
            "action_type": "dividend", "announcement_id": "511360_20261220_ANN",
            "version_sha256": act_sha,
            "source_url": "fixture://time-evidence/actions/511360",
            "evidence_path": "raw/act_misbind.json",
            "evidence_sha256": ec.sha256_file(raw_act),
            "retrieved_at": "2026-12-26T09:00:00+08:00",
            "published_at": "2026-12-20T18:00:00+08:00",
            "observed_at": "2026-12-26T09:00:00+08:00",
            "time_kind": "exact_publication",
            "reason": "misbound_announcement_id",
        })
        ec.write_jsonl(te_fund, f_rows)
        _rewrite_package_manifest(inp["time_evidence_fund_dir"])

        report = ec.run_evidence_check(
            market_dir=inp["market_dir"],
            fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"],
            cutoffs_path=inp["cutoffs_path"],
            time_evidence_dirs=[inp["time_evidence_market_dir"], inp["time_evidence_fund_dir"]],
            out_dir=self.root / "te-misbind-out",
            review_manifest_path=None,
        )
        # 512890 2026-12-21 ohlcv MUST fail (wrong version_sha256 never backfills by code+day)
        d21 = next(d for d in report["assets"]["512890"]["fields"]["ohlcv"]["days"] if d["day"] == "2026-12-21")
        self.assertFalse(d21["pit_ok"])
        self.assertEqual(d21["category"], "unknown_available_at")
        self.assertEqual(report["time_evidence_audit"]["misbound_version_sha256_rows"], 1)
        self.assertEqual(report["assets"]["512890"]["fields"]["ohlcv"]["misbound_evidence_count"], 1)
        # 512890 2026-12-22 amount MUST fail (never inherits ohlcv's time-evidence)
        d22_amt = next(d for d in report["assets"]["512890"]["fields"]["amount"]["days"] if d["day"] == "2026-12-22")
        self.assertFalse(d22_amt["pit_ok"])
        self.assertEqual(d22_amt["category"], "unknown_available_at")
        # 511360 dividend action with wrong announcement_id MUST NOT bind
        self.assertEqual(report["assets"]["511360"]["fields"]["dividends"]["pit_available_count"], 0)
        self.assertEqual(report["assets"]["511360"]["fields"]["dividends"]["misbound_evidence_count"], 1)

    def test_time_evidence_raw_replaced_and_missing(self) -> None:
        """Replacing or deleting raw evidence bytes MUST fail integrity AND block PIT even if manifest is intact."""
        for label in ("replaced", "deleted"):
            with self.subTest(label=label):
                inp = ec.create_minimal_time_evidence_fixture(self.root / f"te-raw-{label}")
                target_raw = inp["time_evidence_market_dir"] / "raw" / "daily_ohlcv_512890_2026-12-21.json"
                if label == "replaced":
                    target_raw.write_bytes(b'{"tampered":true}\n')
                else:
                    target_raw.unlink()

                report = ec.run_evidence_check(
                    market_dir=inp["market_dir"],
                    fund_dir=inp["fund_dir"],
                    calendar_dir=inp["calendar_dir"],
                    cutoffs_path=inp["cutoffs_path"],
                    time_evidence_dirs=[inp["time_evidence_market_dir"], inp["time_evidence_fund_dir"]],
                    out_dir=self.root / f"te-raw-{label}-out",
                    review_manifest_path=None,
                )
                self.assertTrue(report["manifest_integrity_passed"])
                self.assertFalse(report["integrity_passed"])
                self.assertEqual(report["summary"]["codes_passing_window_pit_all_eight"], [])
                fsum = report["assets"]["512890"]["fields"]["ohlcv"]
                self.assertEqual(fsum["pit_available_count"], 4)
                self.assertEqual(fsum["missing_raw_count"], 1)
                d21 = next(d for d in fsum["days"] if d["day"] == "2026-12-21")
                expected_cat = "raw_evidence_mismatch" if label == "replaced" else "missing_raw_evidence"
                self.assertEqual(d21["category"], expected_cat)
                # Confirm raw-locations.csv flags the exact file as digest_matches=False
                with (self.root / f"te-raw-{label}-out" / "raw-locations.csv").open(encoding="utf-8-sig") as fh:
                    loc_rows = [r for r in csv.DictReader(fh) if r["path"] == "raw/daily_ohlcv_512890_2026-12-21.json"]
                self.assertEqual(len(loc_rows), 1)
                self.assertEqual(loc_rows[0]["digest_matches"], "False")
                self.assertEqual(loc_rows[0]["exists"], "True" if label == "replaced" else "False")

    def test_time_evidence_late_revision_future_immutability_duplicates_and_reverse_order(self) -> None:
        """Late revision + appending future version never alters past result; duplicate versions & reverse order."""
        inp = ec.create_minimal_time_evidence_fixture(self.root / "te-rev")
        nav_p = inp["fund_dir"] / "nav.jsonl"
        nav_rows = [json.loads(l) for l in nav_p.read_text("utf-8").splitlines() if l.strip()]
        base_22 = next(r for r in nav_rows if r["code"] == "512890" and r["day"] == "2026-12-22")
        nav_rows = [r for r in nav_rows if not (r["code"] == "512890" and r["day"] == "2026-12-22")]

        sha_v1, sha_v2, sha_v3 = _ev("nav-v1"), _ev("nav-v2"), _ev("nav-v3")
        v1 = dict(base_22, unit_nav=2.4712, cum_nav=2.8412, available_at=None, evidence_sha256=sha_v1)
        v2 = dict(base_22, unit_nav=2.4823, cum_nav=2.8523, available_at=None, evidence_sha256=sha_v2)
        v3 = dict(base_22, unit_nav=2.4934, cum_nav=2.8634, available_at=None, evidence_sha256=sha_v3)
        nav_rows.append(v1)
        ec.write_jsonl(nav_p, nav_rows)
        _rewrite_package_manifest(inp["fund_dir"])

        te_fund_dir = inp["time_evidence_fund_dir"]
        te_fund_p = te_fund_dir / "time-evidence.jsonl"
        te_rows = [
            json.loads(l) for l in te_fund_p.read_text("utf-8").splitlines()
            if l.strip() and not (json.loads(l)["dataset"] == "nav" and json.loads(l)["code"] == "512890" and json.loads(l)["day"] == "2026-12-22")
        ]

        def _add_te(tag: str, ver_sha: str, pub: str) -> None:
            for fld in ("unit_nav", "cum_nav"):
                raw_p = te_fund_dir / "raw" / f"rev_{tag}_{fld}.json"
                raw_p.write_bytes(json.dumps({"tag": tag, "fld": fld, "pub": pub}).encode("utf-8"))
                te_rows.append({
                    "dataset": "nav", "code": "512890", "day": "2026-12-22", "field": fld,
                    "version_sha256": ver_sha,
                    "source_url": f"fixture://time-evidence/nav/{tag}/{fld}",
                    "evidence_path": f"raw/{raw_p.name}",
                    "evidence_sha256": ec.sha256_file(raw_p),
                    "retrieved_at": "2026-12-26T09:00:00+08:00",
                    "published_at": pub,
                    "observed_at": "2026-12-26T09:00:00+08:00",
                    "time_kind": "exact_publication",
                    "reason": f"fixture_{tag}",
                })

        _add_te("v1", sha_v1, "2026-12-22T19:00:00+08:00")
        # Add equivalent-timezone duplicate of v1 (11:00:00Z == 19:00:00+08:00) -> idempotent duplicate
        _add_te("v1_dup_utc", sha_v1, "2026-12-22T11:00:00Z")
        ec.write_jsonl(te_fund_p, te_rows)
        _rewrite_package_manifest(te_fund_dir)

        early_cutoffs = self.root / "te-rev" / "cutoffs-early.jsonl"
        ec.write_jsonl(early_cutoffs, [
            {"day": d, "cutoff_at": f"{d}T19:30:00+08:00" if d == "2026-12-22" else f"{d}T21:10:00+08:00"}
            for d in ("2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25")
        ])

        before = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=early_cutoffs,
            time_evidence_dirs=[inp["time_evidence_market_dir"], te_fund_dir],
            out_dir=self.root / "te-rev-before", review_manifest_path=None,
        )
        snap_before = before["assets"]["512890"]["pit_snapshots"]["unit_nav"]["2026-12-22"]
        self.assertAlmostEqual(snap_before["value"], 2.4712)
        self.assertEqual(snap_before["evidence_sha256"], sha_v1)

        # Append late revision v2 (20:30+08:00) and future next-day revision v3 (2026-12-23T09:00+08:00)
        nav_rows.extend([v2, v3])
        ec.write_jsonl(nav_p, nav_rows)
        _rewrite_package_manifest(inp["fund_dir"])
        _add_te("v2", sha_v2, "2026-12-22T20:30:00+08:00")
        _add_te("v3", sha_v3, "2026-12-23T09:00:00+08:00")
        ec.write_jsonl(te_fund_p, te_rows)
        _rewrite_package_manifest(te_fund_dir)

        after = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=early_cutoffs,
            time_evidence_dirs=[inp["time_evidence_market_dir"], te_fund_dir],
            out_dir=self.root / "te-rev-after", review_manifest_path=None,
        )
        snap_after = after["assets"]["512890"]["pit_snapshots"]["unit_nav"]["2026-12-22"]
        self.assertAlmostEqual(snap_after["value"], 2.4712)
        self.assertEqual(snap_after["evidence_sha256"], sha_v1)
        self.assertEqual(snap_after["later_revisions"], 2)

        # At 21:10 cutoff, v2 is selected and v3 remains a later revision
        at_2110 = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            time_evidence_dirs=[inp["time_evidence_market_dir"], te_fund_dir],
            out_dir=self.root / "te-rev-2110", review_manifest_path=None,
        )
        snap_2110 = at_2110["assets"]["512890"]["pit_snapshots"]["unit_nav"]["2026-12-22"]
        self.assertAlmostEqual(snap_2110["value"], 2.4823)
        self.assertEqual(snap_2110["evidence_sha256"], sha_v2)
        self.assertEqual(snap_2110["superseded_versions"], 1)
        self.assertEqual(snap_2110["later_revisions"], 1)

        # Reverse ALL input JSONL files (including time-evidence) -> byte-identical CSVs & identical snapshots
        for d_dir in (inp["market_dir"], inp["fund_dir"], inp["calendar_dir"], inp["time_evidence_market_dir"], te_fund_dir):
            for jp in d_dir.glob("*.jsonl"):
                j_lines = [json.loads(l) for l in jp.read_text("utf-8").splitlines() if l.strip()]
                ec.write_jsonl(jp, list(reversed(j_lines)))
            _rewrite_package_manifest(d_dir)

        reversed_2110 = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            time_evidence_dirs=[inp["time_evidence_market_dir"], te_fund_dir],
            out_dir=self.root / "te-rev-2110-reversed", review_manifest_path=None,
        )
        self.assertEqual(
            (self.root / "te-rev-2110" / "coverage.csv").read_bytes(),
            (self.root / "te-rev-2110-reversed" / "coverage.csv").read_bytes(),
        )
        self.assertEqual(
            (self.root / "te-rev-2110" / "missing-days.csv").read_bytes(),
            (self.root / "te-rev-2110-reversed" / "missing-days.csv").read_bytes(),
        )
        self.assertEqual(
            at_2110["assets"]["512890"]["pit_snapshots"],
            reversed_2110["assets"]["512890"]["pit_snapshots"],
        )

        # Conflicting duplicate exact_publication timestamps for SAME version_sha256 -> MUST FAIL as conflict
        _add_te("v2_conflict_ts", sha_v2, "2026-12-22T20:45:00+08:00")
        ec.write_jsonl(te_fund_p, te_rows)
        _rewrite_package_manifest(te_fund_dir)
        conf_res = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            time_evidence_dirs=[inp["time_evidence_market_dir"], te_fund_dir],
            out_dir=self.root / "te-rev-conflict", review_manifest_path=None,
        )
        # v2 is rejected for conflicting time-evidence, so v1 (19:00) remains valid OR if v1 removed -> conflict!
        nav_only_v2 = [r for r in nav_rows if not (r["code"] == "512890" and r["day"] == "2026-12-22" and r["evidence_sha256"] != sha_v2)]
        ec.write_jsonl(nav_p, nav_only_v2)
        _rewrite_package_manifest(inp["fund_dir"])
        conf_only = ec.run_evidence_check(
            market_dir=inp["market_dir"], fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"], cutoffs_path=inp["cutoffs_path"],
            time_evidence_dirs=[inp["time_evidence_market_dir"], te_fund_dir],
            out_dir=self.root / "te-rev-conflict-only", review_manifest_path=None,
        )
        d22 = next(d for d in conf_only["assets"]["512890"]["fields"]["unit_nav"]["days"] if d["day"] == "2026-12-22")
        self.assertFalse(d22["pit_ok"])
        self.assertEqual(d22["category"], "time_evidence_conflict")
        self.assertEqual(conf_only["assets"]["512890"]["fields"]["unit_nav"]["conflict_count"], 1)

    def test_time_evidence_mode_isolation(self) -> None:
        """Mixed modes or fixture:// inside public time-evidence package MUST fail integrity."""
        inp = ec.create_minimal_time_evidence_fixture(self.root / "te-mode")
        _rewrite_package_manifest(inp["time_evidence_market_dir"], mode="public")
        report = ec.run_evidence_check(
            market_dir=inp["market_dir"],
            fund_dir=inp["fund_dir"],
            calendar_dir=inp["calendar_dir"],
            cutoffs_path=inp["cutoffs_path"],
            time_evidence_dirs=[inp["time_evidence_market_dir"], inp["time_evidence_fund_dir"]],
            out_dir=self.root / "te-mode-out",
            review_manifest_path=None,
        )
        self.assertFalse(report["integrity_passed"])
        codes = {e["code"] for e in report["integrity_errors"]}
        self.assertIn("mixed_modes", codes)
        self.assertIn("fixture_source_in_non_fixture_mode", codes)


if __name__ == "__main__":
    unittest.main()

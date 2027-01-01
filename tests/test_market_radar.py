"""Offline unit tests for tools/market_radar.py (no network, no production DBs)."""
from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime
from decimal import Decimal as D
from pathlib import Path

from tools import market_radar as radar
from tools import market_radar_fetch as feed
from tools import market_radar_store as store

CORE_TIME = "2026-12-30T16:10:00+08:00"
UNITS_TIME = "2026-12-31T09:05:00+08:00"
NOW_FRESH = "2026-12-30T18:00:00+08:00"


def _build_synthetic_db(
    folder: Path,
    sessions: list[str],
    *,
    slopes: dict[str, D] | None = None,
    missing_core: set[str] | None = None,
    short_history: dict[str, int] | None = None,
    unit_states: dict[tuple[str, str], tuple[str, int | None, str]] | None = None,
    splits: list[tuple[str, str, str, str, str]] | None = None,
    core_time: str = CORE_TIME,
    units_time: str | None = UNITS_TIME,
    units_through: str | None = None,
) -> Path:
    """Create a valid read-only-verified synthetic radar SQLite ledger."""
    folder.mkdir(parents=True, exist_ok=True)
    missing_core = missing_core or set()
    short_history = short_history or {}
    unit_states = unit_states or {}
    slopes = slopes or {}
    target_day = sessions[-1]
    u_cutoff = units_through or target_day

    with store.writer(folder) as db:
        ready_cnt = len(feed.POOL) - len(missing_core)
        run_state = "ok" if ready_cnt == len(feed.POOL) else "degraded"
        core_run = db.execute(
            """INSERT INTO radar_runs(kind,target_day,started_at,ended_at,state,ready,total,input_digest)
               VALUES(?,?,?,?,?,?,?,?)""",
            ("update-core", target_day, core_time, core_time, run_state, ready_cnt, len(feed.POOL), "core"),
        ).lastrowid

        unit_run = None
        if units_time is not None:
            unit_run = db.execute(
                """INSERT INTO radar_runs(kind,target_day,started_at,ended_at,state,ready,total,input_digest)
                   VALUES(?,?,?,?,?,?,?,?)""",
                ("update-units", u_cutoff, units_time, units_time, "ok", len(feed.POOL), len(feed.POOL), "units"),
            ).lastrowid

        for idx, code in enumerate(feed.POOL):
            code_days = list(sessions)
            if code in missing_core:
                code_days = code_days[:-1]
            if code in short_history:
                code_days = code_days[-short_history[code]:]

            slope = slopes.get(code, D("0.002") * D(idx + 1))
            base = D("2.000")
            for i, d in enumerate(code_days):
                px = (base * (D(1) + slope * D(i))).quantize(D("0.001"))
                px_m = int(px * 1000)
                db.execute(
                    "INSERT INTO daily_raw VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (code, d, store.RAW, 1, px_m, px_m, px_m, px_m, 1000, px_m * 1000, core_time, core_run),
                )
                db.execute(
                    "INSERT INTO daily_adjusted VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (code, d, 1, 1, "", "1", str(px), str(px), str(px), str(px), "0", "[]", core_run),
                )
                if d <= u_cutoff and unit_run is not None:
                    src, unit_label = ("SZSE", "份") if code.startswith("1") else ("SSE", "万份")
                    if (code, d) in unit_states:
                        st, sh, obs = unit_states[(code, d)]
                    else:
                        st, sh, obs = "ok", 1_000_000 + i * 10_000, units_time
                    db.execute(
                        "INSERT INTO fund_units VALUES (?,?,?,?,?,?,?,?,?)",
                        (code, d, src, 1, sh, unit_label, st, obs, unit_run),
                    )

        for e_idx, (code, reg_day, eff_day, ratio, state) in enumerate(splits or [], start=1):
            db.execute(
                "INSERT INTO corporate_actions VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    f"{code}/split/{reg_day}#{e_idx}",
                    1,
                    code,
                    "split",
                    reg_day,
                    eff_day,
                    ratio,
                    reg_day,
                    core_time,
                    "test",
                    state,
                    core_run,
                ),
            )
    return folder / store.NAME


def _run_cli(args: list[str]) -> tuple[int, dict]:
    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = radar.main(args)
    return rc, json.loads(buf.getvalue())


class MarketRadarExportTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.output = self.folder / "market-radar.json"
        self.sessions = list(feed.sessions("2026-12-30")[-65:])

    def test_full_14_of_14_ok_and_all_five_views(self):
        # Give 510300 and 510500 identical slopes to verify standard competition rank ties (1, 2, 3, 3, 5).
        slopes = {c: D("0.0004") * D(i + 1) for i, c in enumerate(feed.POOL)}
        slopes["510300"] = D("0.010")
        slopes["510500"] = D("0.010")
        slopes["588000"] = D("0.020")  # rank 1
        slopes["518880"] = D("0.015")  # rank 2, gold leads risk preference
        slopes["511260"] = D("0.0005")  # bond mild

        _build_synthetic_db(
            self.folder,
            self.sessions,
            slopes=slopes,
            short_history={"562500": 15},  # enough for 5d, missing 20d/60d and MA20/MA60
        )
        rc, summary = _run_cli([
            "export",
            "--folder", str(self.folder),
            "--output", str(self.output),
            "--as-of", "2026-12-30",
            "--now", NOW_FRESH,
        ])
        self.assertEqual(rc, 0)
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["ready"], 14)
        self.assertTrue(self.output.exists())

        doc = json.loads(self.output.read_text("utf-8"))
        self.assertEqual(doc["schema_version"], "1.0")
        self.assertEqual(doc["status"], "ok")
        self.assertEqual(doc["flow_method"], "price_proxy")
        self.assertIn("非特定机构买卖证据", doc["disclaimer"])
        self.assertEqual(len(doc["items"]), 14)

        by_code = {x["code"]: x for x in doc["items"]}
        self.assertEqual(by_code["588000"]["rank_5d"], 1)
        self.assertEqual(by_code["518880"]["rank_5d"], 2)
        self.assertEqual(by_code["510300"]["rank_5d"], 3)
        self.assertEqual(by_code["510500"]["rank_5d"], 3)
        # Competition ranking skips 4 when two items tie at 3 -> next is 5.
        self.assertNotIn(4, [x["rank_5d"] for x in doc["items"]])

        # Short history item participates in 5d, excluded from 20d/60d & MA20/MA60.
        self.assertIsNotNone(by_code["562500"]["ret_5d"])
        self.assertIsNone(by_code["562500"]["ret_20d"])
        self.assertIsNone(by_code["562500"]["rank_20d"])
        self.assertIsNone(by_code["562500"]["above_ma20"])
        self.assertIsNone(by_code["562500"]["above_ma60"])

        # Styles: 6 groups, broad excess vs 510300 is 0.0 because 510300 == 510500.
        self.assertEqual(len(doc["styles"]), 6)
        styles = {s["group_id"]: s for s in doc["styles"]}
        self.assertEqual(styles["broad"]["excess_5d"], 0.0)
        self.assertEqual(styles["broad"]["valid_count"], 2)
        self.assertEqual(styles["broad"]["total_count"], 2)

        # Risk preference available with gold leading.
        rp = doc["risk_preference"]
        self.assertTrue(rp["available"])
        self.assertEqual(rp["equity_total_count"], 12)
        self.assertEqual(rp["horizons"]["5d"]["leader"], "gold")
        self.assertEqual(rp["horizons"]["5d"]["leader_label"], "黄金占优")

        # Breadth: 562500 has only 15 bars -> MA20/MA60 denominators are 13 (all) and 11 (equity).
        br = doc["breadth"]
        self.assertEqual(br["all"]["ma20_total"], 13)
        self.assertEqual(br["equity"]["ma20_total"], 11)
        self.assertTrue(br["gold"]["above_ma20"])
        self.assertTrue(br["bond"]["above_ma20"])

    def test_degraded_13_of_14_publishes_with_warnings(self):
        _build_synthetic_db(self.folder, self.sessions, missing_core={"562500"})
        rc, summary = _run_cli([
            "export", "--folder", str(self.folder), "--output", str(self.output),
            "--as-of", "2026-12-30", "--now", NOW_FRESH,
        ])
        self.assertEqual(rc, 0)
        self.assertEqual(summary["status"], "degraded")
        doc = json.loads(self.output.read_text("utf-8"))
        self.assertEqual(doc["status"], "degraded")
        self.assertEqual(doc["ready_count"], 13)
        self.assertIn("core_missing:562500", doc["warnings"])
        self.assertIn("core_degraded:13/14", doc["warnings"])
        self.assertEqual(doc["breadth"]["equity"]["ma20_total"], 11)
        self.assertTrue(doc["risk_preference"]["available"])

    def test_below_12_preserves_previous_json_and_exits_nonzero(self):
        sentinel = '{"sentinel":"keep-me-intact"}\n'
        self.output.write_text(sentinel, encoding="utf-8")
        _build_synthetic_db(
            self.folder, self.sessions, missing_core={"562500", "515980", "512660"}
        )
        rc, summary = _run_cli([
            "export", "--folder", str(self.folder), "--output", str(self.output),
            "--as-of", "2026-12-30", "--now", NOW_FRESH,
        ])
        self.assertNotEqual(rc, 0)
        self.assertEqual(summary["status"], "blocked")
        self.assertEqual(summary["ready"], 11)
        self.assertEqual(summary["bytes"], 0)
        self.assertEqual(self.output.read_text("utf-8"), sentinel)

    def test_missing_gold_or_bond_suspends_risk_preference_even_at_13(self):
        for missing in ("518880", "511260"):
            with self.subTest(missing=missing):
                sub_dir = self.folder / f"case_{missing}"
                sub_out = sub_dir / "market-radar.json"
                _build_synthetic_db(sub_dir, self.sessions, missing_core={missing})
                rc, _ = _run_cli([
                    "export", "--folder", str(sub_dir), "--output", str(sub_out),
                    "--as-of", "2026-12-30", "--now", NOW_FRESH,
                ])
                self.assertEqual(rc, 0)
                doc = json.loads(sub_out.read_text("utf-8"))
                self.assertEqual(doc["ready_count"], 13)
                item = next(x for x in doc["items"] if x["code"] == missing)
                self.assertIsNone(item["flow_method"])
                self.assertEqual(doc["status"], "degraded")
                self.assertFalse(doc["risk_preference"]["available"])
                self.assertIn(missing, doc["risk_preference"]["reason"])
                self.assertIsNone(doc["risk_preference"]["horizons"]["5d"]["leader"])

    def test_split_day_units_jump_does_not_report_fake_inflow_and_unconfirmed_is_null(self):
        prev_day, day = self.sessions[-2], self.sessions[-1]
        unit_states = {
            ("510300", prev_day): ("ok", 1_000_000, UNITS_TIME),
            ("510300", day): ("ok", 2_000_000, UNITS_TIME),  # pure 1:2 split -> 0 flow
            ("510500", prev_day): ("ok", 1_000_000, UNITS_TIME),
            ("510500", day): ("ok", 2_050_000, UNITS_TIME),  # 1:2 split + 50,000 net shares
            ("588000", prev_day): ("ok", 1_000_000, UNITS_TIME),
            ("588000", day): ("ok", 2_000_000, UNITS_TIME),  # unconfirmed split -> must be null
        }
        splits = [
            ("510300", day, "2026-12-31", "2", "ok"),
            ("510500", day, "2026-12-31", "2", "ok"),
            ("588000", day, "2026-12-31", "2", "pending"),
        ]
        _build_synthetic_db(self.folder, self.sessions, unit_states=unit_states, splits=splits)
        rc, _ = _run_cli([
            "export", "--folder", str(self.folder), "--output", str(self.output),
            "--as-of", day, "--now", NOW_FRESH,
        ])
        self.assertEqual(rc, 0)
        by_code = {x["code"]: x for x in json.loads(self.output.read_text("utf-8"))["items"]}

        self.assertEqual(by_code["510300"]["share_delta"], 0)
        self.assertEqual(by_code["510300"]["flow_estimate_yuan"], 0.0)
        self.assertEqual(by_code["510300"]["flow_method"], "price_proxy")

        expected_flow = float((D(50_000) * D(str(by_code["510500"]["close"]))).quantize(D("0.01")))
        self.assertEqual(by_code["510500"]["share_delta"], 50_000)
        self.assertEqual(by_code["510500"]["flow_estimate_yuan"], expected_flow)

        self.assertIsNone(by_code["588000"]["share_delta"])
        self.assertIsNone(by_code["588000"]["flow_estimate_yuan"])
        self.assertIsNone(by_code["588000"]["flow_method"])

    def test_as_of_ignores_future_paused_split_check(self):
        path = _build_synthetic_db(self.folder, self.sessions)
        with store.writer(self.folder) as db:
            run = db.execute(
                "INSERT INTO radar_runs(kind,target_day) VALUES ('update-core','2026-12-31')"
            ).lastrowid
            db.execute("INSERT INTO radar_checks VALUES (?, '510300','core','paused','unconfirmed_split')",
                       (run,))
            self.assertTrue(radar._has_unconfirmed_split(db, "510300", "2026-12-30", "2026-12-31", {}))
        payload, _ = radar.build_radar_payload(path, as_of="2026-12-30")
        item = next(x for x in payload["items"] if x["code"] == "510300")
        self.assertIsNotNone(item["flow_estimate_yuan"])
        self.assertEqual(item["flow_method"], "price_proxy")

    def test_all_units_source_error_publishes_core_with_null_flows(self):
        day = self.sessions[-1]
        unit_states = {(c, day): ("source_error", None, UNITS_TIME) for c in feed.POOL}
        _build_synthetic_db(self.folder, self.sessions, unit_states=unit_states)
        rc, summary = _run_cli([
            "export", "--folder", str(self.folder), "--output", str(self.output),
            "--as-of", day, "--now", NOW_FRESH,
        ])
        self.assertEqual(rc, 0)
        self.assertEqual(summary["status"], "ok")
        doc = json.loads(self.output.read_text("utf-8"))
        self.assertEqual(doc["units_ready_count"], 0)
        self.assertEqual(doc["units_trade_day"], self.sessions[-2])
        self.assertTrue(all(item["flow_estimate_yuan"] is None for item in doc["items"]))
        self.assertTrue(all(item["flow_method"] is None for item in doc["items"]))
        self.assertTrue(all(item["share_delta"] is None for item in doc["items"]))

    def test_staleness_calendar_weekend_intraday_and_26h_threshold(self):
        # Weekend after Friday 2026-12-25: >55h elapsed but NOT stale.
        stale, reason = radar.evaluate_staleness("2026-12-25", datetime.fromisoformat("2026-12-27T22:00:00+08:00"))
        self.assertFalse(stale)
        self.assertIsNone(reason)

        # Intraday before 16:00 close window on 2026-12-30 with 2026-12-29 data: NOT stale.
        stale, reason = radar.evaluate_staleness("2026-12-29", datetime.fromisoformat("2026-12-30T14:30:00+08:00"))
        self.assertFalse(stale)

        # Missed 2026-12-30 session, checked at 18:00 (3h after close <= 26h): NOT stale.
        stale, reason = radar.evaluate_staleness("2026-12-29", datetime.fromisoformat("2026-12-30T18:00:00+08:00"))
        self.assertFalse(stale)

        # Missed 2026-12-30 session, checked on 2026-12-31 18:00 (27h > 26h): STALE.
        stale, reason = radar.evaluate_staleness("2026-12-29", datetime.fromisoformat("2026-12-31T18:00:00+08:00"))
        self.assertTrue(stale)
        self.assertIn("2026-12-30", reason)

    def test_core_and_units_timestamps_strictly_isolated(self):
        day = self.sessions[-1]
        prev_day = self.sessions[-2]
        _build_synthetic_db(
            self.folder,
            self.sessions,
            core_time="2026-12-30T16:05:00+08:00",
            units_time="2026-12-31T10:20:00+08:00",
            units_through=prev_day,
        )
        rc, _ = _run_cli([
            "export", "--folder", str(self.folder), "--output", str(self.output),
            "--as-of", day, "--now", "2026-12-31T11:00:00+08:00",
        ])
        self.assertEqual(rc, 0)
        doc = json.loads(self.output.read_text("utf-8"))
        self.assertEqual(doc["trade_day"], day)
        self.assertEqual(doc["units_trade_day"], prev_day)
        self.assertEqual(doc["core_updated_at"], "2026-12-30T16:05:00+08:00")
        self.assertEqual(doc["units_updated_at"], "2026-12-31T10:20:00+08:00")
        # Since day has no units, all flows on trade_day must be null (never 0).
        self.assertTrue(all(item["flow_estimate_yuan"] is None for item in doc["items"]))


if __name__ == "__main__":
    unittest.main()

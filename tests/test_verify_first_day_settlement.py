"""Synthetic read-only tests for `tools/verify_first_day_settlement.py`."""
from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from pathlib import Path

from tools import paper_forward_benchmark as pf_bench
from tools import verify_first_day_settlement as vf

DUE_DAY = "2026-12-28"
NEXT_DAY = "2026-12-29"
START_DAY = "2026-12-25"
CODES = ("588170", "512480", "515980", "562500", "510300")
NEW_BATCH = "cmp-20261228"
LEGACY_BATCH = "pf-legacy-20261225"
NEW_RULES = (
    ("Q001_TREND_CAP_SHIELD", 4),
    ("Q002_TREND_CAP_HUNTER_SHADOW", 4),
    ("Q003_NAIVE_MA40_CAP", 3),
    ("Q004_LEFT_D_BATCH", 2),
    ("Q005_MOMENTUM_ROTATION", 2),
)
LEGACY_RULES = (
    ("Q001_TREND_CAP_SHIELD", 4),
    ("Q002_TREND_CAP_HUNTER_SHADOW", 4),
    ("Q003_NAIVE_MA40_CAP", 3),
)


def _create_synthetic_fixture(
    root: Path,
    *,
    include_new_batch: bool = True,
    include_legacy_batch: bool = True,
    missing_settlement_count: int = 0,
    missing_next_plan_count: int = 0,
    fill_count_mismatch: bool = False,
    bad_benchmark_code: bool = False,
    omit_benchmark_due_day: bool = False,
    site_stale: bool = False,
    site_state: str = "complete",
    late_plan_ts: bool = False,
    shrink_site_totals_with_missing_batch: bool = False,
) -> tuple[Path, Path, Path]:
    db_path = root / "paper_forward.sqlite"
    site_path = root / "paper-forward.json"
    bench_path = root / "paper_forward.H00300.json"

    with closing(sqlite3.connect(db_path)) as db:
        db.executescript(
            """
            CREATE TABLE forward_batches(
                batch_id TEXT PRIMARY KEY,
                started_day TEXT NOT NULL,
                is_legacy_key_format INTEGER NOT NULL,
                rules_json TEXT NOT NULL,
                codes_json TEXT NOT NULL,
                seed_cash REAL NOT NULL,
                min_days INTEGER NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE forward_states(
                state_key TEXT PRIMARY KEY,
                as_of_day TEXT NOT NULL,
                strategy_id TEXT NOT NULL,
                rule_version INTEGER NOT NULL,
                code TEXT NOT NULL
            );
            CREATE TABLE forward_plans(
                plan_key TEXT PRIMARY KEY,
                signal_day TEXT NOT NULL,
                target_day TEXT NOT NULL,
                strategy_id TEXT NOT NULL,
                rule_version INTEGER NOT NULL,
                code TEXT NOT NULL,
                plan_digest TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE forward_settlements(
                settle_key TEXT PRIMARY KEY,
                signal_day TEXT NOT NULL,
                target_day TEXT NOT NULL,
                strategy_id TEXT NOT NULL,
                rule_version INTEGER NOT NULL,
                code TEXT NOT NULL,
                fills_json TEXT NOT NULL,
                fill_count INTEGER NOT NULL
            );
            CREATE TABLE forward_reconciliations(
                reconcile_id TEXT PRIMARY KEY,
                checked_at TEXT NOT NULL,
                batch_id TEXT NOT NULL,
                due_day TEXT NOT NULL,
                status TEXT NOT NULL,
                exit_code INTEGER NOT NULL,
                expected_count INTEGER NOT NULL,
                settled_count INTEGER NOT NULL,
                trade_fill_count INTEGER NOT NULL,
                next_plan_expected INTEGER NOT NULL,
                next_plan_actual INTEGER NOT NULL,
                latest_complete_day TEXT NOT NULL,
                snapshot_id TEXT NOT NULL,
                issues_json TEXT NOT NULL,
                next_retry_at TEXT NOT NULL,
                retry_count INTEGER NOT NULL
            );
            CREATE TABLE forward_batch_events(
                event_id TEXT PRIMARY KEY,
                batch_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                effective_day TEXT NOT NULL,
                reason TEXT NOT NULL,
                details_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            """
        )

        batch_reports: dict[str, dict[str, object]] = {}
        leaderboards: dict[str, dict[str, object]] = {}
        total_expected = 0
        total_settled = 0
        total_next_plan = 0
        total_fills = 0

        configs = []
        if include_legacy_batch:
            configs.append((LEGACY_BATCH, True, LEGACY_RULES))
        if include_new_batch:
            configs.append((NEW_BATCH, False, NEW_RULES))

        dropped_settle = 0
        dropped_next = 0
        for bid, is_legacy, rules in configs:
            rules_json = json.dumps(
                [{"strategy_id": sid, "rule_version": ver, "role": "shadow", "label": sid, "start_day": DUE_DAY} for sid, ver in rules],
                ensure_ascii=False,
            )
            db.execute(
                "INSERT INTO forward_batches VALUES(?,?,?,?,?,?,?,?)",
                (bid, START_DAY, int(is_legacy), rules_json, json.dumps(list(CODES)), 10000.0, 120, "2026-12-27T12:51:51+08:00"),
            )
            b_slots = len(rules) * len(CODES)
            b_settled = 0
            b_next = 0
            b_fills = 0
            for sid, ver in rules:
                for code in CODES:
                    key_base = f"{DUE_DAY}:{sid}:{code}" if is_legacy else f"{bid}:{DUE_DAY}:{sid}:v{ver}:{code}"
                    next_key = f"{NEXT_DAY}:{sid}:{code}" if is_legacy else f"{bid}:{NEXT_DAY}:{sid}:v{ver}:{code}"
                    due_ts = "2026-12-28T09:26:00+08:00" if late_plan_ts else "2026-12-27T12:51:51+08:00"
                    db.execute(
                        "INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?)",
                        (key_base, START_DAY, DUE_DAY, sid, ver, code, "a" * 64, due_ts),
                    )
                    if dropped_settle < missing_settlement_count and bid == NEW_BATCH:
                        dropped_settle += 1
                    else:
                        db.execute(
                            "INSERT INTO forward_states VALUES(?,?,?,?,?)",
                            (key_base, DUE_DAY, sid, ver, code),
                        )
                        is_fill = (sid == "Q003_NAIVE_MA40_CAP" and code == "510300")
                        fills = [{"side": "buy", "shares": 900, "price": 4.0}] if is_fill else []
                        fc = (len(fills) + 1) if (fill_count_mismatch and is_fill and bid == NEW_BATCH) else len(fills)
                        db.execute(
                            "INSERT INTO forward_settlements VALUES(?,?,?,?,?,?,?,?)",
                            (key_base, START_DAY, DUE_DAY, sid, ver, code, json.dumps(fills), fc),
                        )
                        b_settled += 1
                        b_fills += len(fills)
                    if dropped_next < missing_next_plan_count and bid == NEW_BATCH:
                        dropped_next += 1
                    else:
                        db.execute(
                            "INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?)",
                            (next_key, DUE_DAY, NEXT_DAY, sid, ver, code, "b" * 64, "2026-12-28T21:15:00+08:00"),
                        )
                        b_next += 1

            db.execute(
                "INSERT INTO forward_reconciliations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    f"rec-{bid}",
                    "2026-12-28T21:16:00+08:00",
                    bid,
                    DUE_DAY,
                    "complete",
                    0,
                    b_slots,
                    b_settled,
                    b_fills,
                    b_slots,
                    b_next,
                    DUE_DAY,
                    "snap-1",
                    "[]",
                    "",
                    0,
                ),
            )
            batch_reports[bid] = {
                "batch_id": bid,
                "status": site_state,
                "exit_code": 0,
                "due_day": DUE_DAY,
                "latest_complete_day": DUE_DAY,
                "expected_count": b_slots,
                "settled_count": b_settled,
                "trade_fill_count": b_fills,
                "next_plan_day": NEXT_DAY,
                "next_plan_expected": b_slots,
                "next_plan_actual": b_next,
            }
            leaderboards[bid] = {
                "batch_id": bid,
                "frozen": False,
                "latest_complete_day": DUE_DAY,
                "primary_benchmark_available": True,
                "primary_benchmark_source": "history.sqlite:sh000300" if bad_benchmark_code else pf_bench.SOURCE,
            }
            total_expected += b_slots
            total_settled += b_settled
            total_next_plan += b_next
            total_fills += b_fills
        db.commit()

    site_payload = {
        "state": site_state,
        "integrity_state": site_state,
        "stale": site_stale,
        "due_day": DUE_DAY,
        "latest_complete_day": DUE_DAY,
        "published_at": "2026-12-28T21:20:00+08:00",
        "primary_batch_id": LEGACY_BATCH if include_legacy_batch else NEW_BATCH,
        "expected_count": total_expected if shrink_site_totals_with_missing_batch or (include_new_batch and include_legacy_batch) else 40,
        "settled_count": total_settled,
        "trade_fill_count": total_fills,
        "next_plan_day": NEXT_DAY,
        "next_plan_expected": total_expected if shrink_site_totals_with_missing_batch or (include_new_batch and include_legacy_batch) else 40,
        "next_plan_actual": total_next_plan,
        "batch_reports": batch_reports,
        "leaderboards": leaderboards,
        "leaderboard": leaderboards.get(NEW_BATCH),
    }
    site_path.write_text(json.dumps(site_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    closes = {START_DAY: 5888.24}
    if not omit_benchmark_due_day:
        closes[DUE_DAY] = 5900.12
    bench_payload = {
        "code": "000300" if bad_benchmark_code else "H00300",
        "name": "沪深300指数" if bad_benchmark_code else pf_bench.NAME,
        "source": pf_bench.URL,
        "updated_at": "2026-12-28T21:10:00+08:00",
        "closes": closes,
    }
    bench_path.write_text(json.dumps(bench_payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return db_path, site_path, bench_path


class VerifyFirstDaySettlementTests(unittest.TestCase):
    def test_replaced_keys_or_versions_fail_even_when_all_counts_match(self) -> None:
        for mutation in (
            "UPDATE forward_states SET rule_version=99",
            "UPDATE forward_settlements SET code='999999' WHERE code='510300'",
            "UPDATE forward_plans SET plan_key=plan_key||'x' WHERE target_day='2026-12-29'",
            "UPDATE forward_plans SET signal_day=target_day",
        ):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as tmp:
                db_path, site, _ = _create_synthetic_fixture(Path(tmp))
                with closing(sqlite3.connect(db_path)) as db, db:
                    db.execute(mutation)
                result = vf.verify_first_day_settlement(ledger_path=db_path, site_json_path=site)
                self.assertFalse(result["ok"])
                self.assertFalse(next(c["ok"] for c in result["checks"] if c["name"] == "settlements_and_plans"))

    def test_missing_frozen_or_misaligned_publication_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path, site, _ = _create_synthetic_fixture(Path(tmp))
            original = site.read_text(encoding="utf-8")
            for change in (
                lambda obj: obj.pop("leaderboards"),
                lambda obj: obj["leaderboards"][LEGACY_BATCH].update(frozen=True),
                lambda obj: obj.update(leaderboard=obj["leaderboards"][LEGACY_BATCH]),
                lambda obj: obj.update(next_plan_day=START_DAY),
                lambda obj: obj["batch_reports"][NEW_BATCH].pop("trade_fill_count"),
            ):
                obj = json.loads(original)
                change(obj)
                site.write_text(json.dumps(obj), encoding="utf-8")
                result = vf.verify_first_day_settlement(ledger_path=db_path, site_json_path=site)
                self.assertFalse(result["ok"], vf.render_text_report(result))

    def test_optional_full_health_requires_four_green_services(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path, site, _ = _create_synthetic_fixture(Path(tmp))
            health = Path(tmp) / "health.json"
            for service_status, overall, hour, expected in (
                ("green", "green", 21, True), ("red", "red", 21, False),
                ("red", "green", 21, False), ("green", "green", 18, False),
            ):
                snapshot = {
                    "schema_version": vf.HEALTH_SCHEMA_VERSION,
                    "as_of": f"{DUE_DAY}T{hour}:30:00+08:00",
                    "overall_status": overall,
                    "services": [{"id": s, "status": service_status} for s in vf.EXPECTED_HEALTH_SERVICES],
                    "counts": {s: 4 if s == service_status else 0 for s in ("red", "yellow", "green")},
                }
                health.write_text(json.dumps(snapshot), encoding="utf-8")
                result = vf.verify_first_day_settlement(
                    ledger_path=db_path, site_json_path=site, system_health_json=health)
                self.assertEqual(result["ok"], expected, vf.render_text_report(result))

    def test_full_pass_with_temp_rehearsal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path, site_path, bench_path = _create_synthetic_fixture(Path(tmp))
            rep = vf.verify_first_day_settlement(
                ledger_path=db_path,
                site_json_path=site_path,
                benchmark_cache=bench_path,
                due_day=DUE_DAY,
                rehearse_deviation=True,
            )
            self.assertTrue(rep["ok"], vf.render_text_report(rep))
            self.assertTrue(rep["readonly"])
            by_name = {c["name"]: c for c in rep["checks"]}
            self.assertEqual(by_name["batches"]["details"]["expected_total_slots"], 40)
            self.assertEqual(by_name["fills"]["details"]["total_fills"], 2)
            self.assertTrue(by_name["deviation_rehearsal"]["ok"])
            self.assertEqual(by_name["system_health"]["details"]["paper_forward_status"], "green")

    def test_missing_whole_batch_fails_even_when_totals_shrink(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path, site_path, bench_path = _create_synthetic_fixture(
                Path(tmp),
                include_new_batch=False,
                shrink_site_totals_with_missing_batch=True,
            )
            rep = vf.verify_first_day_settlement(
                ledger_path=db_path,
                site_json_path=site_path,
                benchmark_cache=bench_path,
                due_day=DUE_DAY,
            )
            self.assertFalse(rep["ok"])
            by_name = {c["name"]: c for c in rep["checks"]}
            self.assertFalse(by_name["batches"]["ok"])
            # system_health must NOT stay green when an expected batch is missing
            self.assertNotEqual(by_name["system_health"]["details"]["paper_forward_status"], "green")

    def test_missing_settlement_and_next_plan_fail(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path, site_path, bench_path = _create_synthetic_fixture(
                Path(tmp),
                missing_settlement_count=2,
                missing_next_plan_count=1,
            )
            rep = vf.verify_first_day_settlement(
                ledger_path=db_path,
                site_json_path=site_path,
                benchmark_cache=bench_path,
                due_day=DUE_DAY,
            )
            self.assertFalse(rep["ok"])
            by_name = {c["name"]: c for c in rep["checks"]}
            self.assertFalse(by_name["settlements_and_plans"]["ok"])
            self.assertNotEqual(by_name["system_health"]["details"]["paper_forward_status"], "green")

    def test_fill_count_mismatch_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path, site_path, bench_path = _create_synthetic_fixture(Path(tmp), fill_count_mismatch=True)
            rep = vf.verify_first_day_settlement(
                ledger_path=db_path,
                site_json_path=site_path,
                benchmark_cache=bench_path,
                due_day=DUE_DAY,
            )
            self.assertFalse(rep["ok"])
            by_name = {c["name"]: c for c in rep["checks"]}
            self.assertFalse(by_name["fills"]["ok"])

    def test_wrong_benchmark_or_missing_due_day_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path, site_path, bench_path = _create_synthetic_fixture(Path(tmp), bad_benchmark_code=True)
            rep = vf.verify_first_day_settlement(
                ledger_path=db_path,
                site_json_path=site_path,
                benchmark_cache=bench_path,
                due_day=DUE_DAY,
            )
            self.assertFalse(rep["ok"])
            by_name = {c["name"]: c for c in rep["checks"]}
            self.assertFalse(by_name["benchmark_h00300"]["ok"])

        with tempfile.TemporaryDirectory() as tmp:
            db_path, site_path, bench_path = _create_synthetic_fixture(Path(tmp), omit_benchmark_due_day=True)
            rep = vf.verify_first_day_settlement(
                ledger_path=db_path,
                site_json_path=site_path,
                benchmark_cache=bench_path,
                due_day=DUE_DAY,
            )
            self.assertFalse(rep["ok"])
            by_name = {c["name"]: c for c in rep["checks"]}
            self.assertFalse(by_name["benchmark_h00300"]["ok"])

    def test_stale_site_json_and_late_plan_fail(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path, site_path, bench_path = _create_synthetic_fixture(Path(tmp), site_stale=True, late_plan_ts=True)
            rep = vf.verify_first_day_settlement(
                ledger_path=db_path,
                site_json_path=site_path,
                benchmark_cache=bench_path,
                due_day=DUE_DAY,
            )
            self.assertFalse(rep["ok"])
            by_name = {c["name"]: c for c in rep["checks"]}
            self.assertFalse(by_name["settlements_and_plans"]["ok"])
            self.assertFalse(by_name["site_json_consistency"]["ok"])
            self.assertNotEqual(by_name["system_health"]["details"]["paper_forward_status"], "green")

    def test_bad_system_health_json_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path, site_path, bench_path = _create_synthetic_fixture(root)
            health_path = root / "health.json"
            health_path.write_text(
                json.dumps(
                    {
                        "schema_version": 99,
                        "overall_status": "green",
                        "services": [
                            {"id": "monitor_qq"},
                            {"id": "monitor_qq"},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            rep = vf.verify_first_day_settlement(
                ledger_path=db_path,
                site_json_path=site_path,
                benchmark_cache=bench_path,
                due_day=DUE_DAY,
                system_health_json=health_path,
            )
            self.assertFalse(rep["ok"])
            by_name = {c["name"]: c for c in rep["checks"]}
            self.assertFalse(by_name["system_health"]["ok"])

    def test_cli_standalone_rehearsal(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = vf.main(["--rehearse-deviation", "--format", "json"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["ok"])
        self.assertTrue(payload["checks"][0]["details"]["row_count_unchanged_after_bad"])


if __name__ == "__main__":
    unittest.main()

"""Comprehensive P2 leaderboard math, fairness, freeze, and recovery acceptance tests (C1-C5)."""
from __future__ import annotations

import json
import pathlib
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from etf_monitor.calendar import official_days
from tools import paper_forward as pf
from tools.paper_forward_leaderboard import (
    build_batch_leaderboard,
    compute_portfolio_max_drawdown_pct,
)
from tools.paper_forward_strategies import freeze_extension_rules_to_research_db
from tools.quant_engine import full_protocol_bundle

TZ = ZoneInfo("Asia/Shanghai")
CODES = ("510300", "512480", "515980", "562500", "588170")


def _sessions_ending(end_day: str, count: int) -> list[str]:
    closed = official_days()
    cur = date.fromisoformat(end_day)
    out: list[str] = []
    while len(out) < count:
        if cur.weekday() < 5 and cur not in closed[cur.year]:
            out.append(cur.isoformat())
        cur -= timedelta(days=1)
    out.reverse()
    return out


def _make_full_research_db(path: pathlib.Path) -> None:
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
    freeze_extension_rules_to_research_db(path)


def _seed_synthetic_batch(
    db: sqlite3.Connection,
    batch_id: str,
    started_day: str,
    settled_days: list[str],
    rules: list[tuple[str, int, str, str]],
    codes: tuple[str, ...],
    equity_fn,
    *,
    is_legacy: bool = False,
    fee_fn=None,
    fill_count_fn=None,
    skip_cell=None,
    version_override_fn=None,
) -> dict[str, object]:
    pf.init_ledger_schema(db)
    rule_specs = [
        {
            "strategy_id": sid,
            "rule_version": ver,
            "role": role,
            "label": label,
            "start_day": settled_days[0] if settled_days else started_day,
            "end_day": None,
            "protocol_sha256": "proto",
        }
        for sid, ver, role, label in rules
    ]
    db.execute(
        "INSERT INTO forward_batches VALUES(?,?,?,?,?,?,?,?)",
        (
            batch_id,
            started_day,
            1 if is_legacy else 0,
            json.dumps(rule_specs, ensure_ascii=False),
            json.dumps(list(codes), ensure_ascii=False),
            10_000.0,
            120,
            f"{started_day}T21:10:00+08:00",
        ),
    )

    def _key(day: str, sid: str, ver: int, code: str) -> str:
        return f"{day}:{sid}:{code}" if is_legacy else f"{batch_id}:{day}:{sid}:v{ver}:{code}"

    all_days = [started_day] + settled_days
    for d_idx, day in enumerate(all_days):
        for sid, ver, role, _label in rules:
            eff_ver = version_override_fn(sid, code_first := codes[0], day, ver) if version_override_fn else ver
            for code in codes:
                if skip_cell and skip_cell(sid, code, day):
                    continue
                row_ver = version_override_fn(sid, code, day, ver) if version_override_fn else ver
                eq, cash, bar_c = equity_fn(sid, code, d_idx, day)
                shares = int(round((eq - cash) / bar_c)) if bar_c > 0 and eq > cash else 0
                fee = float(fee_fn(sid, code, d_idx, day)) if fee_fn else 0.0
                fc = int(fill_count_fn(sid, code, d_idx, day)) if fill_count_fn else 0
                sk = _key(day, sid, ver, code)
                db.execute(
                    "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        sk, day, sid, row_ver, role, code, cash, shares, eq,
                        d_idx, d_idx if shares > 0 else 0, max(10_000.0, eq), 0.0,
                        1, 0, 0, fc, fee,
                        json.dumps({"core_cost_yuan": 0.0, "core_buy_day": "", "core_peak": 0.0, "tactical_tranches": [], "used_tiers": [], "positive_wins": []}),
                        f"{day}T21:10:00+08:00",
                    ),
                )
                if d_idx > 0:
                    prev_day = all_days[d_idx - 1]
                    fills = [{"side": "buy", "shares": 100, "price": bar_c, "fee": fee}] * fc if fc > 0 else []
                    db.execute(
                        "INSERT INTO forward_settlements VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            sk, prev_day, day, sid, row_ver, code, "proto",
                            bar_c, bar_c * 1.01, bar_c * 0.99, bar_c, 5e9,
                            json.dumps(fills), fc, fee, eq, 0.0, "", f"{day}T21:10:00+08:00",
                        ),
                    )
                    db.execute(
                        "INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            sk, prev_day, day, sid, row_ver, code, "proto",
                            bar_c, bar_c, bar_c, 0.02, 0, "ok", 1,
                            "[]", "模拟信号", "digest", f"{prev_day}T21:10:00+08:00",
                        ),
                    )
    return {
        "batch_id": batch_id,
        "started_day": started_day,
        "is_legacy_key_format": is_legacy,
        "rules": rule_specs,
        "codes": list(codes),
        "seed_cash": 10_000.0,
        "min_days": 120,
    }


class PaperForwardLeaderboardTests(unittest.TestCase):
    def test_literal_batch_id_cannot_borrow_another_batch_return_or_missing_day(self):
        days = _sessions_ending("2026-12-28", 5)
        with closing(sqlite3.connect(":memory:")) as db:
            batch = _seed_synthetic_batch(
                db, "cmp_1", days[0], days[1:-1], list(pf.FROZEN_RULES), CODES,
                lambda *_: (10000., 10000., 1.),
            )
            for other in ("cmpA1", "CMP_1", "cmp_10"):
                _seed_synthetic_batch(
                    db, other, days[0], days[1:], list(pf.FROZEN_RULES), CODES,
                    lambda sid, code, idx, day: (10000. + 100 * idx, 5000., 1.),
                )
            result = build_batch_leaderboard(
                db, batch, due_day=days[-1], latest_complete_day=days[-2],
                csi300_tr_series={d: 1000. for d in days},
            )
            self.assertTrue(result["frozen"])
            self.assertEqual(result["common_days"], 3)
            self.assertEqual(result["pending_missing_slots"], 15)
            self.assertTrue(all(r["return_pct"] == 0 for r in result["windows"]["since_start"]["rows"]))
            manifest = pf._load_active_batch(db, "cmp_1")
            state = pf._load_latest_state(db, pf.FROZEN_RULES[0][0], CODES[0], batch=manifest)
            self.assertEqual(state.as_of_day, days[-2])

    def test_old_missing_index_and_entry_fee_do_not_leak_into_rolling_window(self):
        days = _sessions_ending("2026-12-28", 23)
        with closing(sqlite3.connect(":memory:")) as db:
            batch = _seed_synthetic_batch(db, "cmp", days[0], days[1:], list(pf.FROZEN_RULES), CODES,
                                          lambda *_: (10000., 10000., 1.))
            result = build_batch_leaderboard(db, batch, due_day=days[-1], latest_complete_day=days[-1],
                                             csi300_tr_series={d: 1000. for d in days[1:]})
        longer, short = result["windows"]["since_start"], result["windows"]["20d"]
        self.assertTrue(longer["frozen"])
        self.assertFalse(short["frozen"])
        self.assertGreater(longer["benchmarks"]["bh_510300"]["fees"], 0)
        self.assertEqual(short["benchmarks"]["bh_510300"]["fees"], 0)

    def test_01_acceptance_math_5slot_dilution_and_100_110_88_105_mdd(self) -> None:
        # C5 fixed example 2: 100 -> 110 -> 88 -> 105 => exact max drawdown = -20.0%
        mdd = compute_portfolio_max_drawdown_pct([100.0, 110.0, 88.0, 105.0])
        self.assertAlmostEqual(mdd, -20.0, places=6)

        # C5 fixed example 1: 1 slot up +10%, 4 flat cash slots => portfolio +2.0%; benchmark +3.0% => excess = -1.0 pp
        days = _sessions_ending("2026-12-28", 5)
        start_d, settled_d = days[0], days[1:]  # 4 trading days: 100->110->88->105 pattern for strategy B, +10% in 1 slot for strategy A
        rules = [
            ("Q003_NAIVE_MA40_CAP", 2, "primary_paper_forward", "Naive-MA40-Cap"),
            ("Q004_LEFT_D_BATCH", 1, "shadow_paper_forward", "D-Left-Batch"),
        ]

        def eq_fn(sid, code, d_idx, day):
            if sid == "Q003_NAIVE_MA40_CAP":
                if d_idx == 0:
                    return 10_000.0, 10_000.0, 1.0
                # Only 588170 gains +10%, other 4 slots stay 10,000 cash -> E(end) = 51,000 (+2.0%)
                if code == "588170":
                    val = 10_000.0 * (1.0 + 0.025 * d_idx)  # d_idx=4 -> 11,000.0
                    return val, 0.0, 1.0 + 0.025 * d_idx
                return 10_000.0, 10_000.0, 1.0
            # Q004 portfolio curve: 50,000 -> 55,000 (+10%) -> 44,000 (-20% from peak!) -> 52,500 (+5%) -> 52,500
            mults = [1.0, 1.10, 0.88, 1.05, 1.05]
            val = 10_000.0 * mults[d_idx]
            return val, 0.0, mults[d_idx]

        tr_series = {
            days[0]: 1000.0,
            days[1]: 1010.0,
            days[2]: 1015.0,
            days[3]: 1020.0,
            days[4]: 1030.0,  # +3.0% over window
        }

        with closing(sqlite3.connect(":memory:")) as db:
            b_row = _seed_synthetic_batch(db, "cmp-math", start_d, settled_d, rules, CODES, eq_fn)
            lb = build_batch_leaderboard(
                db, b_row, due_day=settled_d[-1], latest_complete_day=settled_d[-1],
                csi300_tr_series=tr_series, csi300_tr_source="test:H00300",
            )
        w = lb["windows"]["since_start"]
        self.assertFalse(w["frozen"])
        self.assertTrue(w["is_observation"])  # < 120 days
        by_sid = {r["strategy_id"]: r for r in w["rows"]}
        # Strategy Q003: +2.0% return, -1.0 pp excess vs +3.0% benchmark
        self.assertAlmostEqual(by_sid["Q003_NAIVE_MA40_CAP"]["return_pct"], 2.0, places=2)
        self.assertAlmostEqual(by_sid["Q003_NAIVE_MA40_CAP"]["excess_pct"], -1.0, places=2)
        # Strategy Q004: +5.0% return, +2.0 pp excess, exact -20.0% portfolio MDD
        self.assertAlmostEqual(by_sid["Q004_LEFT_D_BATCH"]["return_pct"], 5.0, places=2)
        self.assertAlmostEqual(by_sid["Q004_LEFT_D_BATCH"]["excess_pct"], 2.0, places=2)
        self.assertAlmostEqual(by_sid["Q004_LEFT_D_BATCH"]["max_drawdown_pct"], -20.0, places=2)
        self.assertEqual(by_sid["Q004_LEFT_D_BATCH"]["rank"], 1)
        self.assertEqual(by_sid["Q003_NAIVE_MA40_CAP"]["rank"], 2)

    def test_02_over_16_settlements_rolling_20d_tie_break_fees_and_still_losing(self) -> None:
        # 22 trading days (> 16 settlements -> 22 * 4 * 5 = 440 settlement rows, proves NOT using LIMIT 15!)
        days = _sessions_ending("2026-12-30", 23)
        start_d, settled_d = days[0], days[1:]
        rules = [
            ("Q001_TREND_CAP_SHIELD", 3, "shadow_paper_forward", "Trend-Cap-Shield"),
            ("Q002_TREND_CAP_HUNTER_SHADOW", 3, "shadow_paper_forward", "Trend-Cap-Hunter"),
            ("Q004_LEFT_D_BATCH", 1, "shadow_paper_forward", "D-Left-Batch"),
            ("Q005_MOMENTUM_ROTATION", 1, "shadow_paper_forward", "Momentum-Rotation"),
        ]
        # Scenario: market drops -5.0% (CSI 300 TR: 1000 -> 950).
        # - Q001 & Q002 tie on exact final return (-2.0%), both outperform (-2% vs -5% = +3pp) AND still losing!
        #   Q001 has smaller MDD (-2% vs Q002's mid-window dip -6%), so Q001 MUST beat Q002 on tie-break!
        # - Q004 has gross -1.9% minus 200 yuan fees -> net -2.3%, whereas Q005 has gross -2.1% minus 10 yuan fees -> net -2.12%,
        #   so fees reverse gross order: Q005 beats Q004!
        def eq_fn(sid, code, d_idx, day):
            if d_idx == 0:
                return 10_000.0, 10_000.0, 1.0
            frac = d_idx / 22.0
            if sid == "Q001_TREND_CAP_SHIELD":
                val = 10_000.0 * (1.0 - 0.02 * frac)
                return val, 5000.0, 1.0
            if sid == "Q002_TREND_CAP_HUNTER_SHADOW":
                # Same start & end (-2.0%), but deeper mid-window drawdown (-6.0%) on day 10
                val = 9_400.0 if d_idx == 10 else 10_000.0 * (1.0 - 0.02 * frac)
                return val, 2000.0, 1.0
            if sid == "Q004_LEFT_D_BATCH":
                # Higher gross (-1.9%) but heavy fees (-0.4% drag) -> net -2.3%
                val = 10_000.0 * (1.0 - 0.023 * frac)
                return val, 4000.0, 1.0
            # Q005: net -2.12% (less fee drag -> beats Q004!)
            val = 10_000.0 * (1.0 - 0.0212 * frac)
            return val, 6000.0, 1.0

        def fee_fn(sid, code, d_idx, day):
            if sid == "Q004_LEFT_D_BATCH" and d_idx == 22:
                return 40.0  # 200 yuan total across 5 slots
            if sid == "Q005_MOMENTUM_ROTATION" and d_idx == 22:
                return 2.0   # 10 yuan total across 5 slots
            return 0.0

        tr_series = {d: 1000.0 * (1.0 - 0.05 * (i / 22.0)) for i, d in enumerate(days)}

        with closing(sqlite3.connect(":memory:")) as db:
            b_row = _seed_synthetic_batch(db, "cmp-22d", start_d, settled_d, rules, CODES, eq_fn, fee_fn=fee_fn)
            lb = build_batch_leaderboard(
                db, b_row, due_day=settled_d[-1], latest_complete_day=settled_d[-1],
                csi300_tr_series=tr_series, csi300_tr_source="test:H00300",
            )

        self.assertEqual(lb["common_days"], 22)
        w_all = lb["windows"]["since_start"]
        self.assertEqual([r["strategy_id"] for r in w_all["rows"]], [
            "Q001_TREND_CAP_SHIELD",
            "Q002_TREND_CAP_HUNTER_SHADOW",
            "Q005_MOMENTUM_ROTATION",
            "Q004_LEFT_D_BATCH",
        ])
        # All 4 have negative return yet positive excess -> explicitly tagged "仍亏损"
        for r in w_all["rows"]:
            self.assertTrue(r["negative_but_outperformed"])
            self.assertEqual(r["still_losing_tag"], "仍亏损")

        # Rolling 20d window is available (22 >= 20) and uses E(day 2) as prior close base!
        w20 = lb["windows"]["20d"]
        self.assertTrue(w20["available"])
        self.assertEqual(w20["sample_days"], 20)
        self.assertEqual(w20["base_day"], settled_d[1])  # prior close before last 20 days!
        # 60d and 120d unavailable with explicit reason (never backfilled!)
        self.assertFalse(lb["windows"]["60d"]["available"])
        self.assertIn("不足 60 日", lb["windows"]["60d"]["unavailable_reason"])
        self.assertFalse(lb["windows"]["120d"]["available"])

    def test_03_missing_benchmark_missing_day_version_mix_freeze_and_recovery(self) -> None:
        days = _sessions_ending("2026-12-28", 5)
        start_d, settled_d = days[0], days[1:]
        rules = [
            ("Q003_NAIVE_MA40_CAP", 2, "primary_paper_forward", "Naive-MA40-Cap"),
            ("Q004_LEFT_D_BATCH", 1, "shadow_paper_forward", "D-Left-Batch"),
        ]

        def eq_fn(sid, code, d_idx, day):
            mult = 1.0 + (0.01 if sid == "Q004_LEFT_D_BATCH" else 0.005) * d_idx
            return 10_000.0 * mult, 5_000.0, mult

        # Case A: CSI 300 Total Return missing -> primary excess is None, frozen=True, ETF proxies listed separately
        with closing(sqlite3.connect(":memory:")) as db:
            b_row = _seed_synthetic_batch(db, "cmp-nobench", start_d, settled_d, rules, CODES, eq_fn)
            lb_nb = build_batch_leaderboard(
                db, b_row, due_day=settled_d[-1], latest_complete_day=settled_d[-1],
                csi300_tr_series={}, csi300_tr_source="",
            )
        w_nb = lb_nb["windows"]["since_start"]
        self.assertTrue(w_nb["frozen"])
        self.assertFalse(w_nb["primary_benchmark_available"])
        self.assertTrue(all(r["rank"] is None and r["excess_pct"] is None for r in w_nb["rows"]))
        self.assertTrue(w_nb["benchmarks"]["bh_510300"]["available"])
        self.assertTrue(w_nb["benchmarks"]["bh_equal5"]["available"])

        # Case B: Missing 1 slot on last day -> freezes leaderboard, NEVER drops incomplete strategy to re-rank!
        tr_series = {d: 1000.0 * (1.0 + 0.004 * i) for i, d in enumerate(days)}
        with closing(sqlite3.connect(":memory:")) as db:
            b_row = _seed_synthetic_batch(
                db, "cmp-gap", start_d, settled_d, rules, CODES, eq_fn,
                skip_cell=lambda sid, code, day: sid == "Q004_LEFT_D_BATCH" and code == "588170" and day == settled_d[-1],
            )
            lb_gap = build_batch_leaderboard(
                db, b_row, due_day=settled_d[-1], latest_complete_day=settled_d[-2],
                csi300_tr_series=tr_series, csi300_tr_source="test:H00300",
            )
            self.assertTrue(lb_gap["frozen"])
            self.assertEqual(lb_gap["pending_missing_slots"], 1)
            self.assertEqual(lb_gap["latest_complete_day"], settled_d[-2])
            self.assertEqual(len(lb_gap["windows"]["since_start"]["rows"]), 2)  # NOT dropped!
            self.assertTrue(all(r["rank"] is None for r in lb_gap["windows"]["since_start"]["rows"]))

            # Recovery: insert the missing 1 slot -> automatically unfreezes & ranks cleanly!
            eq, cash, bc = eq_fn("Q004_LEFT_D_BATCH", "588170", 4, settled_d[-1])
            sk = f"cmp-gap:{settled_d[-1]}:Q004_LEFT_D_BATCH:v1:588170"
            db.execute(
                "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    sk, settled_d[-1], "Q004_LEFT_D_BATCH", 1, "shadow_paper_forward", "588170",
                    cash, 4000, eq, 4, 4, eq, 0.0, 1, 0, 0, 0, 0.0,
                    json.dumps({"core_cost_yuan": 0.0, "core_buy_day": "", "core_peak": 0.0, "tactical_tranches": [], "used_tiers": [], "positive_wins": []}),
                    f"{settled_d[-1]}T21:30:00+08:00",
                ),
            )
            db.execute(
                "INSERT INTO forward_settlements VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    sk, settled_d[-2], settled_d[-1], "Q004_LEFT_D_BATCH", 1, "588170", "proto",
                    bc, bc * 1.01, bc * 0.99, bc, 5e9, "[]", 0, 0.0, eq, 0.0, "", f"{settled_d[-1]}T21:30:00+08:00",
                ),
            )
            lb_rec = build_batch_leaderboard(
                db, b_row, due_day=settled_d[-1], latest_complete_day=settled_d[-1],
                csi300_tr_series=tr_series, csi300_tr_source="test:H00300",
            )
            self.assertFalse(lb_rec["frozen"])
            self.assertEqual(lb_rec["common_days"], 4)
            self.assertEqual([r["rank"] for r in lb_rec["windows"]["since_start"]["rows"]], [1, 2])

        # Case C: Mixed versions within same batch -> frozen with version_mixed
        with closing(sqlite3.connect(":memory:")) as db:
            b_row = _seed_synthetic_batch(
                db, "cmp-vermix", start_d, settled_d, rules, CODES, eq_fn,
                version_override_fn=lambda sid, code, day, ver: (ver + 1 if sid == "Q004_LEFT_D_BATCH" and day == settled_d[-1] else ver),
            )
            lb_vm = build_batch_leaderboard(
                db, b_row, due_day=settled_d[-1], latest_complete_day=settled_d[-1],
                csi300_tr_series=tr_series, csi300_tr_source="test:H00300",
            )
            self.assertTrue(lb_vm["frozen"])
            self.assertTrue(any(r["code"] == "version_mixed" for r in lb_vm["freeze_reasons"]))

    def test_04_dual_batch_same_code_export_status_json_isolation(self) -> None:
        days = _sessions_ending("2026-12-28", 4)
        start_d, settled_d = days[0], days[1:]
        tr_series = {d: 1000.0 * (1.0 + 0.005 * i) for i, d in enumerate(days)}

        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = pathlib.Path(tmp)
            res_db = tmp_p / "research.sqlite"
            ledger = tmp_p / "pf.sqlite"
            _make_full_research_db(res_db)

            with closing(sqlite3.connect(ledger)) as db, db:
                _seed_synthetic_batch(
                    db, "pf-legacy", start_d, settled_d, list(pf.FROZEN_RULES), CODES,
                    lambda sid, code, d_idx, day: (10_000.0 * (1.0 + 0.01 * d_idx), 5_000.0, 1.0 + 0.01 * d_idx),
                    is_legacy=True,
                )
                _seed_synthetic_batch(
                    db, "cmp-2026-12-25", start_d, settled_d, list(pf.ALL_REGISTERED_RULES), CODES,
                    lambda sid, code, d_idx, day: (10_000.0 * (1.0 + (0.02 if sid == "Q005_MOMENTUM_ROTATION" else 0.005) * d_idx), 5_000.0, 1.0 + 0.01 * d_idx),
                    is_legacy=False,
                )

            out = pf.export_status_json(
                ledger, res_db, CODES,
                now=datetime(2026, 12, 28, 21, 15, tzinfo=TZ),
                csi300_tr_series=tr_series, csi300_tr_source="test:H00300",
            )
            self.assertIn("leaderboard", out)
            self.assertIn("leaderboards", out)
            self.assertEqual(set(out["leaderboards"].keys()), {"pf-legacy", "cmp-2026-12-25"})
            # Default leaderboard selects the 5-strategy comparison batch, while legacy slots card stays 15!
            self.assertEqual(out["leaderboard"]["batch_id"], "cmp-2026-12-25")
            self.assertEqual(len(out["leaderboard"]["windows"]["since_start"]["rows"]), 5)
            self.assertEqual(out["leaderboard"]["windows"]["since_start"]["rows"][0]["strategy_id"], "Q005_MOMENTUM_ROTATION")
            self.assertEqual(len(out["slots"]), 15)  # Legacy primary card untouched!


if __name__ == "__main__":
    unittest.main()

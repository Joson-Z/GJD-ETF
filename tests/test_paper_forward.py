from __future__ import annotations

import json
import pathlib
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import date, timedelta

from etf_monitor.quotes import classify_security
from tools.paper_forward import (
    FROZEN_RULES,
    StrategyState,
    compute_next_day_plan,
    export_status_json,
    init_ledger_schema,
    settle_one_session,
    verify_frozen_protocol,
)
from tools.quant_engine import (
    ASharePolicyContext,
    ExecutionConfig,
    STANDARD_BENCHMARK_CASH,
    WARMUP_BARS,
    backtest_naive_ma40_cap,
    backtest_policy_hunter,
    backtest_retail_policy_shield,
    full_protocol_bundle,
)
from tools.splits import OhlcvBar


def _synthetic_bars(n: int = 85) -> list[OhlcvBar]:
    bars: list[OhlcvBar] = []
    d = date(2026, 1, 2)
    price = 1.000
    for idx in range(n):
        while d.weekday() >= 5:
            d += timedelta(days=1)
        if idx < 42:
            drift = 0.002
        elif idx < 56:
            drift = 0.012
        elif idx < 68:
            drift = -0.022
        else:
            drift = 0.018
        o = round(price * (1.0 + drift * 0.4), 3)
        c = round(price * (1.0 + drift), 3)
        h = round(max(o, c) * 1.022, 3)
        l = round(min(o, c) * 0.978, 3)
        bars.append(
            OhlcvBar(
                "588170",
                d.isoformat(),
                o,
                h,
                l,
                c,
                2_000_000.0,
                0.0,
                5_000_000_000 + idx * 50_000_000,
            )
        )
        price = c
        d += timedelta(days=1)
    return bars


class PaperForwardTests(unittest.TestCase):
    def test_bit_for_bit_parity_with_frozen_backtesters(self):
        bars = _synthetic_bars(85)
        meta = classify_security("588170")
        exec_cfg = ExecutionConfig(strict=True)
        ctx = ASharePolicyContext(
            hard_policy_days=(bars[55].timestamp,),
            broad_sync_days=tuple(b.timestamp for i, b in enumerate(bars) if i % 2 == 0),
        )

        expected_map = {
            "Q003_NAIVE_MA40_CAP": backtest_naive_ma40_cap(
                bars, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, warmup=WARMUP_BARS, exec_cfg=exec_cfg
            ),
            "Q001_TREND_CAP_SHIELD": backtest_retail_policy_shield(
                bars, ctx, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, warmup=WARMUP_BARS, exec_cfg=exec_cfg
            ),
            "Q002_TREND_CAP_HUNTER_SHADOW": backtest_policy_hunter(
                bars, ctx, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, warmup=WARMUP_BARS, exec_cfg=exec_cfg, max_core_pct=0.78
            ),
        }

        for sid, ver, role, _label in FROZEN_RULES:
            init_ma40 = sum(b.close for b in bars[:WARMUP_BARS]) / WARMUP_BARS
            st = StrategyState(
                strategy_id=sid,
                rule_version=ver,
                role=role,
                code="588170",
                as_of_day=bars[WARMUP_BARS - 1].timestamp,
                cash=STANDARD_BENCHMARK_CASH,
                core_shares=0,
                core_cost_yuan=0.0,
                core_buy_day="",
                core_peak=0.0,
                tactical_tranches=(),
                used_tiers=(),
                active_days=0,
                exposed_days=0,
                peak_equity=STANDARD_BENCHMARK_CASH,
                max_drawdown_pct=0.0,
                prev_above_ma40=(bars[WARMUP_BARS - 1].close >= init_ma40),
                ma40_cross_down_count=0,
                ma40_cross_up_count=0,
                trade_count=0,
                total_fees=0.0,
                positive_wins=(),
            )
            all_fills = []
            for i in range(WARMUP_BARS, len(bars)):
                bars_before = bars[:i]
                if len(bars_before) >= WARMUP_BARS + 1:
                    plan = compute_next_day_plan(st, bars_before, bars[i].timestamp, ctx, meta.decimals)
                    self.assertTrue(plan["plan_digest"])
                # Call settle_one_session directly even on i == WARMUP_BARS via 1-bar padding check?
                # Note: forward starts at len(bars_before) >= WARMUP_BARS + 1
                if i == WARMUP_BARS:
                    # Shift warmup start test to WARMUP_BARS + 1 below for strict parity
                    continue
                st, day_fills, _cross = settle_one_session(st, bars_before, bars[i], ctx, meta, exec_cfg)
                for f in day_fills:
                    all_fills.append((bars[i].timestamp, f["side"], f["shares"], f["price"], f["fee"]))

            # Compare against backtester with warmup = WARMUP_BARS + 1
            if sid == "Q003_NAIVE_MA40_CAP":
                exp = backtest_naive_ma40_cap(
                    bars, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, warmup=WARMUP_BARS + 1, exec_cfg=exec_cfg
                )
            elif sid == "Q001_TREND_CAP_SHIELD":
                exp = backtest_retail_policy_shield(
                    bars, ctx, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, warmup=WARMUP_BARS + 1, exec_cfg=exec_cfg
                )
            else:
                exp = backtest_policy_hunter(
                    bars, ctx, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, warmup=WARMUP_BARS + 1, exec_cfg=exec_cfg, max_core_pct=0.78
                )
            exp_fills = [(f.timestamp, f.side, f.shares, f.price, f.fee) for f in exp.fills]
            self.assertEqual(all_fills, exp_fills, f"成交序列与冻结回测不一致: {sid}")
            self.assertAlmostEqual(round(st.equity_at(bars[-1].close), 2), exp.final_equity, places=2)
            self.assertGreaterEqual(st.ma40_cross_down_count, 1)
            self.assertGreaterEqual(st.ma40_cross_up_count, 1)

    def test_append_only_triggers_and_frozen_hash_guard(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger_p = pathlib.Path(tmp) / "pf.sqlite"
            with closing(sqlite3.connect(ledger_p)) as db, db:
                init_ledger_schema(db)
                db.execute(
                    "INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "2026-12-25:Q003_NAIVE_MA40_CAP:588170",
                        "2026-12-24",
                        "2026-12-25",
                        "Q003_NAIVE_MA40_CAP",
                        1,
                        "588170",
                        "abc",
                        0.737,
                        0.740,
                        0.750,
                        0.03,
                        1,
                        "test",
                        1,
                        "[]",
                        "空仓观望",
                        "deadbeef",
                        "2026-12-24T20:00:00+08:00",
                    ),
                )
            with closing(sqlite3.connect(ledger_p)) as db, db:
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute("UPDATE forward_plans SET summary='tampered'")
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute("DELETE FROM forward_plans")

            # Hash drift guard
            fake_res = pathlib.Path(tmp) / "res.sqlite"
            bundle = full_protocol_bundle()
            with closing(sqlite3.connect(fake_res)) as db, db:
                db.execute("CREATE TABLE rules(id TEXT, version INTEGER, definition TEXT, PRIMARY KEY(id, version))")
                for sid, ver, role, _label in FROZEN_RULES:
                    defn = {
                        "protocol_sha256": bundle["protocol_sha256"],
                        "source_sha256": bundle["definition"]["source_sha256"],
                        "role": role,
                    }
                    db.execute("INSERT INTO rules VALUES(?,?,?)", (sid, ver, json.dumps(defn)))
            ok = verify_frozen_protocol(fake_res)
            self.assertEqual(ok["protocol_sha256"], bundle["protocol_sha256"])

            with closing(sqlite3.connect(fake_res)) as db, db:
                db.execute("UPDATE rules SET definition='{}' WHERE id='Q003_NAIVE_MA40_CAP'")
            with self.assertRaises(RuntimeError):
                verify_frozen_protocol(fake_res)

    def test_export_status_json_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger_p = pathlib.Path(tmp) / "pf.sqlite"
            fake_res = pathlib.Path(tmp) / "res.sqlite"
            bundle = full_protocol_bundle()
            with closing(sqlite3.connect(fake_res)) as db, db:
                db.execute("CREATE TABLE rules(id TEXT, version INTEGER, definition TEXT, PRIMARY KEY(id, version))")
                for sid, ver, role, _label in FROZEN_RULES:
                    defn = {
                        "protocol_sha256": bundle["protocol_sha256"],
                        "source_sha256": bundle["definition"]["source_sha256"],
                        "role": role,
                    }
                    db.execute("INSERT INTO rules VALUES(?,?,?)", (sid, ver, json.dumps(defn)))
            with closing(sqlite3.connect(ledger_p)) as db, db:
                init_ledger_schema(db)
                db.execute(
                    "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "2026-12-24:Q003_NAIVE_MA40_CAP:588170",
                        "2026-12-24",
                        "Q003_NAIVE_MA40_CAP",
                        1,
                        "primary_paper_forward",
                        "588170",
                        10000.0,
                        0,
                        10000.0,
                        0,
                        0,
                        10000.0,
                        0.0,
                        1,
                        0,
                        0,
                        0,
                        0.0,
                        json.dumps({"core_cost_yuan": 0.0, "core_buy_day": "", "core_peak": 0.0, "tactical_tranches": [], "used_tiers": [], "positive_wins": []}),
                        "2026-12-24T22:00:00+08:00",
                    ),
                )
            data = export_status_json(ledger_p, fake_res, ["588170"])
            self.assertEqual(data["state"], "ok")
            self.assertTrue(data["zero_real_capital"])
            self.assertEqual(len(data["slots"]), 1)
            self.assertEqual(data["slots"][0]["role"], "primary")


if __name__ == "__main__":
    unittest.main()

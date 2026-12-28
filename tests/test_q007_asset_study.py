"""Offline unit & regression tests for `tools/q007_asset_study.py`."""
from __future__ import annotations

import copy
import csv
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from etf_monitor.quotes import classify_security
from tools import q007_asset_study as q007
from tools.splits import OhlcvBar


def _make_bars_series(
    code: str,
    days: list[str],
    closes: list[float],
    *,
    shares: list[float] | None = None,
    split_idx: int | None = None,
    split_factor: float = 1.0,
) -> list[OhlcvBar]:
    """Build synthetic raw OHLCV bars; optionally un-adjust pre-split prices/shares."""
    n = len(days)
    sh_list = list(shares) if shares is not None else [1_000_000.0] * n
    bars: list[OhlcvBar] = []
    for i, (d, c) in enumerate(zip(days, closes)):
        p = c
        v = 500_000.0
        sh = sh_list[i]
        if split_idx is not None and i < split_idx:
            p = round(c * split_factor, 6)
            v = v / split_factor
        if split_idx is not None and i >= split_idx - 1:
            sh = sh_list[i] * split_factor
        bars.append(OhlcvBar(code, d, open=p, high=round(p * 1.01, 6), low=round(p * 0.99, 6), close=p, volume=v, shares=sh))
    return bars


def _synthetic_trading_days(count: int) -> list[str]:
    """Generate `count` deterministic weekday ISO dates starting 2026-01-05."""
    from datetime import date, timedelta
    out: list[str] = []
    cur = date(2026, 1, 5)
    while len(out) < count:
        if cur.weekday() < 5:
            out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def _valid_contract(
    *,
    listing_date: str = "2020-01-02",
    first_bar_day: str = "2021-12-13",
    effective_sessions: int = 1222,
    turnover_yuan: float = 200_000_000.0,
) -> dict[str, object]:
    return {
        "has_ohlcv": True,
        "has_amount": True,
        "has_shares": True,
        "has_unit_nav": True,
        "has_cum_nav": True,
        "has_dividends": True,
        "has_splits": True,
        "official_listing_date": listing_date,
        "first_bar_day": first_bar_day,
        "effective_sessions": effective_sessions,
        "missing_sessions_after_listing": 0,
        "avg_daily_turnover_yuan": turnover_yuan,
        "point_in_time_verified": True,
    }


class Q007AssetStudyTests(unittest.TestCase):
    def test_contract_reads_per_symbol_values_and_availability(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "history.sqlite"
            inv = [{"code": "512890", "kind": "etf", "complete_283": True,
                    "avg_daily_turnover_yi": 100.0}]
            def check():
                return q007.inspect_history_db_contract(path, inv)["512890"]

            db = sqlite3.connect(path)
            try:
                db.executescript("""
                    CREATE TABLE daily(symbol,day,open,high,low,close,volume,amount,source,available_at);
                    CREATE TABLE units(code,day,shares,source,available_at);
                    CREATE TABLE unit_nav_ext(code,day,unit_nav,cum_nav,source,available_at);
                    CREATE TABLE security_metadata(code,official_listing_date,source_url,available_at,actions_verified_through);
                    CREATE TABLE corporate_actions(code,action_type,ex_day,cash_per_share,split_ratio,source_url,available_at);
                    INSERT INTO daily VALUES ('sh000300','2026-01-05',1,1,1,1,1,1,'X','2026-01-05T17:00:00+08:00');
                    INSERT INTO daily VALUES ('sh512890','2026-01-05',1,1,1,1,1,NULL,'X','2026-01-05T17:00:00+08:00');
                    INSERT INTO units VALUES ('512890','2026-01-05',100,'X','2026-01-05T17:00:00+08:00');
                    INSERT INTO unit_nav_ext VALUES ('512890','2026-01-05',1,NULL,'X',NULL);
                    INSERT INTO security_metadata VALUES ('512890','2020-01-02','X','2026-01-06T00:00:00Z',NULL);
                """)
                bad = check()
                self.assertFalse(any(bad[k] for k in ("has_amount", "has_cum_nav", "has_splits",
                                                       "point_in_time_verified")))
                db.executescript("""
                    UPDATE daily SET amount=75000000 WHERE symbol='sh512890';
                    UPDATE unit_nav_ext SET cum_nav=2, available_at='2026-01-05T20:00:00+08:00';
                    UPDATE security_metadata SET actions_verified_through='2026-01-05';
                """)
                good = check()
                self.assertEqual(good["avg_daily_turnover_yuan"], 75000000)
                self.assertEqual(q007.validate_asset_data_contract("512890", good, min_sessions=1), [])
                db.executescript("UPDATE units SET available_at='2026-01-05T11:00:00';")
                self.assertFalse(check()["point_in_time_verified"])
            finally:
                db.close()

    def test_raw_codes_and_malformed_contracts_cannot_authorize(self):
        codes = ["512480", "510300", "512890", "518880", "511010", "511360"]
        with self.assertRaises(q007.MissingAssetClassError):
            q007.validate_q007_universe_coverage(codes)
        for field, bad in (("has_amount", "false"), ("point_in_time_verified", "false"),
                           ("effective_sessions", "invalid"), ("first_bar_day", None),
                           ("missing_sessions_after_listing", None)):
            contracts = {c: _valid_contract() for c in codes}
            contracts["512890"][field] = bad
            with self.assertRaises(q007.MissingAssetClassError, msg=field):
                q007.validate_q007_universe_coverage(codes, asset_contracts=contracts)

    def test_01_split_adjusted_correlation_invariance(self) -> None:
        days = _synthetic_trading_days(25)
        rets_a = [0.01 * ((-1) ** i) + 0.004 * (i % 3 - 1) for i in range(24)]
        true_a = [1.0]
        true_b = [2.0]
        true_c = [1.5]
        for r in rets_a:
            true_a.append(round(true_a[-1] * (1.0 + r), 6))
            true_b.append(round(true_b[-1] * (1.0 + r), 6))
            true_c.append(round(true_c[-1] * (1.0 - r), 6))

        raw_a = _make_bars_series("512480", days, true_a, split_idx=12, split_factor=2.0)
        raw_b = _make_bars_series("588170", days, true_b, split_idx=16, split_factor=3.0)
        raw_c = _make_bars_series("518880", days, true_c)

        raw_corr = q007.compute_correlation_matrix(
            {
                "sh512480": {b.timestamp: b.close for b in raw_a},
                "sh588170": {b.timestamp: b.close for b in raw_b},
            },
            ["sh512480", "sh588170"],
            days[0],
            days[1:],
        )
        self.assertLess(raw_corr["matrix"]["sh512480"]["sh588170"], 0.3)

        adj_a, ev_a = q007._reconcile_symbol_bars("512480", raw_a, is_index=False, unit_nav={}, verify_replay_splits=False)
        adj_b, ev_b = q007._reconcile_symbol_bars("588170", raw_b, is_index=False, unit_nav={}, verify_replay_splits=False)
        adj_c, ev_c = q007._reconcile_symbol_bars("518880", raw_c, is_index=False, unit_nav={}, verify_replay_splits=False)
        self.assertEqual(len(ev_a), 1)
        self.assertAlmostEqual(ev_a[0].factor, 2.0)
        self.assertEqual(len(ev_b), 1)
        self.assertAlmostEqual(ev_b[0].factor, 3.0)
        self.assertEqual(len(ev_c), 0)

        corr = q007.compute_correlation_matrix(
            {
                "sh512480": {b.timestamp: b.close for b in adj_a},
                "sh588170": {b.timestamp: b.close for b in adj_b},
                "sh518880": {b.timestamp: b.close for b in adj_c},
            },
            ["sh512480", "sh588170", "sh518880"],
            days[0],
            days[1:],
        )
        self.assertAlmostEqual(corr["matrix"]["sh512480"]["sh588170"], 1.0, places=5)
        self.assertAlmostEqual(corr["matrix"]["sh588170"]["sh512480"], 1.0, places=5)
        self.assertAlmostEqual(corr["matrix"]["sh512480"]["sh518880"], -1.0, places=5)
        self.assertEqual(corr["matrix"]["sh512480"]["sh512480"], 1.0)
        self.assertEqual(corr["return_days"], 24)

        bad_512480 = [
            OhlcvBar("512480", "2026-07-02", 2.0, 2.0, 2.0, 2.0, 1000, shares=1000),
            OhlcvBar("512480", "2026-07-03", 2.0, 2.0, 2.0, 2.0, 1000, shares=1000),
        ]
        with self.assertRaises(ValueError):
            q007._reconcile_symbol_bars("512480", bad_512480, is_index=False, unit_nav={}, verify_replay_splits=True)

    def test_02_regime_slicing_and_dispersion(self) -> None:
        closes = {
            "sh588170": {"2025-12-25": 1.0, "2026-06-30": 2.0, "2026-12-25": 1.0},
            "sh512800": {"2025-12-25": 1.0, "2026-06-30": 0.9, "2026-12-25": 1.17},
            "sh510300": {"2025-12-25": 1.0, "2026-06-30": 1.05, "2026-12-25": 0.84},
            "sh518880": {"2025-12-25": 1.0, "2026-06-30": 0.85, "2026-12-25": 0.765},
        }
        regimes = [
            ("Full", "2025-12-25", "2026-12-25"),
            ("1H", "2025-12-25", "2026-06-30"),
            ("2H", "2026-06-30", "2026-12-25"),
        ]
        disp = q007.compute_regime_dispersion(closes, list(closes.keys()), regimes)
        by_r = {d["regime"]: d for d in disp}

        self.assertEqual(by_r["1H"]["positive_count"], 2)
        self.assertEqual(by_r["1H"]["positive_ratio_pct"], 50.0)
        self.assertEqual(by_r["1H"]["top3"][0]["symbol"], "sh588170")
        self.assertAlmostEqual(by_r["1H"]["max_pct"], 100.0, places=3)

        self.assertEqual(by_r["2H"]["positive_count"], 1)
        self.assertEqual(by_r["2H"]["positive_ratio_pct"], 25.0)
        self.assertEqual(by_r["2H"]["top3"][0]["symbol"], "sh512800")
        self.assertEqual(by_r["2H"]["bottom3"][0]["symbol"], "sh588170")
        self.assertAlmostEqual(by_r["2H"]["min_pct"], -50.0, places=3)

    def test_03_p101_formal_pool_only_and_data_contract_validation(self) -> None:
        # 1) Sector/SOE proxies CANNOT bypass STYLE_DIVIDEND or DEFENSE_BOND
        partial_with_proxies = [
            "588170", "512480", "515980", "562500",
            "510300", "159338", "510500", "512100",
            "518880",
            "512800", "515220", "512950", "515600", "560170",
        ]
        with self.assertRaises(q007.MissingAssetClassError) as ctx:
            q007.validate_q007_universe_coverage(partial_with_proxies, fail_closed=True)
        self.assertIn("STYLE_DIVIDEND", str(ctx.exception))
        self.assertIn("DEFENSE_BOND", str(ctx.exception))

        # 2) Backup codes outside formal pool MUST be rejected (Codex P1-01 regression)
        # 561580 (dividend backup), 159934 (gold backup), 511090/511220 (bond backups)
        backup_only_pool = ["512480", "510300", "561580", "159934", "511090", "511220"]
        rep_backup = q007.validate_q007_universe_coverage(backup_only_pool, fail_closed=False)
        self.assertFalse(rep_backup["ready_for_full_q007_backtest"])
        self.assertEqual(rep_backup["missing_buckets"], ["STYLE_DIVIDEND", "CROSS_GOLD", "DEFENSE_BOND"])
        for bk in ("561580", "159934", "511090", "511220"):
            self.assertIn(bk, rep_backup["rejected_non_formal_codes"])
        with self.assertRaises(q007.MissingAssetClassError):
            q007.validate_q007_universe_coverage(backup_only_pool, fail_closed=True)

        # 3) DEFENSE_BOND requires BOTH short ballast (511360) AND rate bond (511010/511260/511520)
        only_rate_bond = ["512480", "510300", "512890", "518880", "511520"]
        rep_rate = q007.validate_q007_universe_coverage(only_rate_bond, fail_closed=False)
        self.assertFalse(rep_rate["ready_for_full_q007_backtest"])
        self.assertIn("DEFENSE_BOND", rep_rate["missing_buckets"])
        self.assertIn("missing_formal_short_bond(511360)", rep_rate["bucket_reports"]["DEFENSE_BOND"]["sub_role_errors"])

        only_short_bond = ["512480", "510300", "512890", "518880", "511360"]
        rep_short = q007.validate_q007_universe_coverage(only_short_bond, fail_closed=False)
        self.assertFalse(rep_short["ready_for_full_q007_backtest"])
        self.assertIn("DEFENSE_BOND", rep_short["missing_buckets"])

        # 4) Formal pool with full 8-field data contracts passes; ANY contract breach fails closed
        formal_codes = ["512480", "510300", "512890", "518880", "511010", "511360"]
        contracts = {c: _valid_contract() for c in formal_codes}
        ok_rep = q007.validate_q007_universe_coverage(formal_codes, asset_contracts=contracts, fail_closed=True)
        self.assertTrue(ok_rep["ready_for_full_q007_backtest"])
        self.assertEqual(ok_rep["missing_buckets"], [])
        self.assertEqual(ok_rep["bucket_reports"]["CASH_MANAGEMENT"]["status"], "EXTERNAL_OVERLAY_MODULE")

        # Break single contract field (e.g. missing cum_nav on 512890, or turnover < 50M, or pre-listing bar)
        for field_mutation, expected_err in (
            ({"has_cum_nav": False}, "missing_cum_nav"),
            ({"has_amount": False}, "missing_amount"),
            ({"has_dividends": False}, "missing_dividends"),
            ({"point_in_time_verified": False}, "point_in_time_unverified"),
            ({"avg_daily_turnover_yuan": 10_000_000.0}, "turnover_below_threshold"),
            ({"official_listing_date": "2022-10-25", "first_bar_day": "2022-09-01"}, "pre_listing_bar_data"),
        ):
            bad_contracts = copy.deepcopy(contracts)
            bad_contracts["512890"].update(field_mutation)
            reasons = q007.validate_asset_data_contract("512890", bad_contracts["512890"])
            self.assertTrue(any(expected_err in r for r in reasons), f"expected {expected_err} in {reasons}")
            with self.assertRaises(q007.MissingAssetClassError):
                q007.validate_q007_universe_coverage(formal_codes, asset_contracts=bad_contracts, fail_closed=True)

        # 5) Verify official SSE listing date for 511520 is 2022-10-25 (NOT 2022-09)
        bond_specs = {s["code"]: s for s in q007.Q007_TARGET_UNIVERSE["DEFENSE_BOND"]["candidate_specs"]}
        self.assertEqual(bond_specs["511520"]["official_listing_date"], "2022-10-25")
        self.assertIn("c_20221024_5710431.shtml", bond_specs["511520"]["listing_source"])
        p1_list = {item["code"]: item for item in q007.Q007_COLLECTION_CONTRACT["p1_new_collection"]}
        self.assertEqual(p1_list["511520"]["official_listing_date"], "2022-10-25")

        # 6) Input hash check fails closed on missing or tampered file
        with tempfile.TemporaryDirectory() as tmp:
            tdir = Path(tmp)
            with self.assertRaises(ValueError):
                q007.verify_input_hashes(tdir)
            (tdir / "history.sqlite").write_bytes(b"corrupt")
            (tdir / "H00300.json").write_bytes(b"corrupt")
            with self.assertRaises(ValueError):
                q007.verify_input_hashes(tdir)

    def test_04_protocol_digest_determinism_and_p104_oos_terminology(self) -> None:
        p1 = q007.q007_protocol_definition()
        p2 = q007.q007_protocol_definition()
        self.assertEqual(p1["protocol_sha256"], p2["protocol_sha256"])
        self.assertEqual(len(p1["protocol_sha256"]), 64)

        mutated = copy.deepcopy(p1["spec"])
        mutated["layer2_rotation_variants"]["shared_signal_rules"]["momentum_lookback_sessions"] = 21
        self.assertNotEqual(p1["protocol_sha256"], q007.canonical_digest(mutated))

        spec = p1["spec"]
        self.assertEqual(spec["capital_and_account"]["cash_interest_rate_in_core"], 0.0)
        self.assertEqual(spec["capital_and_account"]["account_mode"], "pooled_portfolio_cash")
        self.assertEqual(spec["capital_and_account"]["sensitivity_capital_levels_yuan"], [50_000.0, 100_000.0, 200_000.0])
        self.assertTrue(spec["cash_management_interface_boundary"]["decoupled_overlay_only"])
        self.assertEqual(
            sorted(spec["layer1_bucket_risk_budget"]["buckets"].keys()),
            sorted(q007.Q007_CORE_BUCKETS),
        )

        # P1-04: Assert exact 4-stage validation taxonomy and zero stale "primary_historical_oos" / "oos_2022_2025"
        tax = spec["validation_protocol"]["validation_stage_taxonomy"]
        self.assertEqual(tax["2022_2025"], "历史跨周期研究与滚动验证")
        self.assertEqual(tax["2026"], "已知压力行情诊断")
        self.assertEqual(tax["future_unobserved"], "真正独立样本外验证")
        self.assertEqual(tax["post_freeze_live"], "纸面前瞻验证")
        raw_spec_json = json.dumps(spec, ensure_ascii=False)
        self.assertNotIn("primary_historical_oos", raw_spec_json)
        self.assertNotIn("oos_2022_2025", raw_spec_json)
        self.assertNotIn("pre-2026 OOS", raw_spec_json)

    def test_05_dividend_gap_detector(self) -> None:
        days = ["2026-03-06", "2026-03-09"]
        bars = {
            "512800": {
                "2026-03-06": OhlcvBar("512800", "2026-03-06", 1.0, 1.0, 1.0, 1.0, 1000),
                "2026-03-09": OhlcvBar("512800", "2026-03-09", 0.998, 1.0, 0.995, 0.999, 1000),
            },
            "512700": {
                "2026-03-06": OhlcvBar("512700", "2026-03-06", 2.0, 2.0, 2.0, 2.0, 1000),
                "2026-03-09": OhlcvBar("512700", "2026-03-09", 1.94, 1.95, 1.93, 1.945, 1000),
            },
            "512950": {
                "2026-03-06": OhlcvBar("512950", "2026-03-06", 1.0, 1.0, 1.0, 1.0, 1000),
                "2026-03-09": OhlcvBar("512950", "2026-03-09", 1.0, 1.0, 1.0, 1.0, 1000),
            },
            "560170": {
                "2026-03-06": OhlcvBar("560170", "2026-03-06", 1.0, 1.0, 1.0, 1.0, 1000),
                "2026-03-09": OhlcvBar("560170", "2026-03-09", 0.95, 1.0, 0.95, 0.96, 1000),
            },
        }
        groups = {"银行": ["512800", "512700"], "央企主题": ["512950", "560170"]}
        flags = q007.detect_unadjusted_dividend_gaps(bars, groups, days, threshold_pct=1.5)
        self.assertEqual(len(flags), 1)
        self.assertEqual(flags[0]["group"], "银行")
        self.assertEqual(flags[0]["day"], "2026-03-09")
        self.assertAlmostEqual(flags[0]["diff_pct"], 2.8, places=2)

    def test_06_p002_all_five_split_order_cases(self) -> None:
        """Regression test covering all 5 Codex P0-02 split-order cases."""
        meta_512480 = classify_security("512480")
        meta_512100 = classify_security("512100")
        exec_cfg = q007.ExecutionConfig(strict=True)

        # Case 1: Synthetic 1:3 flat first-buy parity (Codex counterexample: 75.28% vs 96.81% -> 0.00pp diff!)
        days = _synthetic_trading_days(70)
        def make_const(code: str, price: float, split_day: str | None = None, factor: float = 1.0):
            return {
                d: OhlcvBar(
                    code, d,
                    price * factor if (split_day and d < split_day) else price,
                    price * factor if (split_day and d < split_day) else price,
                    price * factor if (split_day and d < split_day) else price,
                    price * factor if (split_day and d < split_day) else price,
                    1_000_000.0, shares=1_000_000.0,
                )
                for d in days
            }

        buckets = {"OFFENSE_TECH": ("512480",), "CORE_BROAD": ("510300",), "CROSS_GOLD": ("518880",)}
        assets_no = {
            "512480": q007._LoadedAsset("512480", meta_512480, make_const("512480", 1.0), {}, tuple(days)),
            "510300": q007._LoadedAsset("510300", classify_security("510300"), make_const("510300", 3.0), {}, tuple(days)),
            "518880": q007._LoadedAsset("518880", classify_security("518880"), make_const("518880", 5.0), {}, tuple(days)),
        }
        assets_sp = {
            "512480": q007._LoadedAsset("512480", meta_512480, make_const("512480", 1.0, split_day=days[61], factor=3.0), {days[61]: 3.0}, tuple(days)),
            "510300": q007._LoadedAsset("510300", classify_security("510300"), make_const("510300", 3.0), {}, tuple(days)),
            "518880": q007._LoadedAsset("518880", classify_security("518880"), make_const("518880", 5.0), {}, tuple(days)),
        }
        sim_no = q007.simulate_partial_pool_variant("STATIC_EW_PARTIAL", assets_no, buckets, days[60], days[61:65])
        sim_sp = q007.simulate_partial_pool_variant("STATIC_EW_PARTIAL", assets_sp, buckets, days[60], days[61:65])
        self.assertAlmostEqual(
            sim_no["daily_ledger_sample_head"][0]["exposure_pct"],
            sim_sp["daily_ledger_sample_head"][0]["exposure_pct"],
            places=2,
        )
        self.assertAlmostEqual(sim_no["average_exposure_pct"], sim_sp["average_exposure_pct"], places=2)

        # Case 2: Add-on buy on 1:2 split day (existing shares AND pending add-on buy both scaled cleanly)
        shares_2 = {"512480": 1000}
        close_2 = {"512480": 2.0}
        orders_2 = [{"code": "512480", "side": "buy", "shares": 500, "budget_yuan": 1005.0, "signal_day": "2026-07-02"}]
        cil_2, upd_2 = q007._apply_split_to_position_and_orders(
            "512480", 2.0, shares_2, close_2, orders_2, meta=meta_512480, exec_cfg=exec_cfg
        )
        self.assertAlmostEqual(cil_2, 0.0)
        self.assertEqual(shares_2["512480"], 2000)
        self.assertAlmostEqual(close_2["512480"], 1.0)
        self.assertEqual(upd_2[0]["shares"], 1000)

        # Case 3: Full sell on 1:3 split day AND reverse-split day (liquidates 100% incl. odd lots!)
        shares_3 = {"512100": 1000}
        close_3 = {"512100": 1.0}
        orders_3 = [{"code": "512100", "side": "sell", "shares": 1000, "full_exit": True, "signal_day": "2022-09-02"}]
        cil_3, upd_3 = q007._apply_split_to_position_and_orders(
            "512100", 0.361605, shares_3, close_3, orders_3, meta=meta_512100, exec_cfg=exec_cfg
        )
        self.assertEqual(shares_3["512100"], 361)
        self.assertAlmostEqual(cil_3, round(0.605 * close_3["512100"], 6), places=4)
        self.assertEqual(upd_3[0]["shares"], 361)  # Full sell liquidates entire 361 incl. 61 odd shares

        # Case 4: Reverse split (0.361605) on buy orders -> floor to 100 lots; sub-100 buy DROPPED (no cash breach!)
        shares_4 = {"512100": 0}
        close_4 = {"512100": 1.0}
        orders_4 = [
            {"code": "512100", "side": "buy", "shares": 1000, "budget_yuan": 1005.0, "signal_day": "2022-09-02"},
            {"code": "512100", "side": "buy", "shares": 200, "budget_yuan": 205.0, "signal_day": "2022-09-02"},
        ]
        cil_4, upd_4 = q007._apply_split_to_position_and_orders(
            "512100", 0.361605, shares_4, close_4, orders_4, meta=meta_512100, exec_cfg=exec_cfg
        )
        self.assertAlmostEqual(cil_4, 0.0)
        self.assertEqual(len(upd_4), 1)
        self.assertEqual(upd_4[0]["shares"], 300)  # 1000 * 0.361605 = 361.6 -> floored to 300; 200 -> 72.3 -> dropped!
        self.assertLessEqual(upd_4[0]["shares"] * close_4["512100"], 1005.0)

        # Case 5: Partial trim on reverse split -> floored to integer 100-share lots bounded by held shares
        shares_5 = {"512100": 1000}
        close_5 = {"512100": 1.0}
        orders_5 = [{"code": "512100", "side": "sell", "shares": 600, "full_exit": False, "signal_day": "2022-09-02"}]
        _, upd_5 = q007._apply_split_to_position_and_orders(
            "512100", 0.361605, shares_5, close_5, orders_5, meta=meta_512100, exec_cfg=exec_cfg
        )
        self.assertEqual(shares_5["512100"], 361)
        self.assertEqual(upd_5[0]["shares"], 200)  # 600 * 0.361605 = 216.96 -> floored to 200 lots

    def test_07_p103_overnight_cash_no_double_subtraction_and_conservation(self) -> None:
        """Regression test for P1-03: EOD investable_overnight_cash must equal cash (zero double-subtraction)."""
        days = _synthetic_trading_days(70)
        def make_const(code: str, price: float):
            return {d: OhlcvBar(code, d, price, price, price, price, 1_000_000.0, shares=1_000_000.0) for d in days}

        buckets = {"OFFENSE_TECH": ("512480",), "CORE_BROAD": ("510300",), "CROSS_GOLD": ("518880",)}
        assets = {
            "512480": q007._LoadedAsset("512480", classify_security("512480"), make_const("512480", 1.0), {}, tuple(days)),
            "510300": q007._LoadedAsset("510300", classify_security("510300"), make_const("510300", 3.0), {}, tuple(days)),
            "518880": q007._LoadedAsset("518880", classify_security("518880"), make_const("518880", 5.0), {}, tuple(days)),
        }
        sim = q007.simulate_partial_pool_variant("STATIC_EW_PARTIAL", assets, buckets, days[60], days[61:66])
        d0 = sim["daily_ledger_sample_head"][0]
        # On Day 1 heavy buy (~193.5k), remaining cash ~6.38k MUST NOT be reduced to 0 by double-subtracting buy cost!
        self.assertGreater(d0["same_day_buy_cash_used"], 180_000.0)
        self.assertGreater(d0["cash"], 5_000.0)
        self.assertAlmostEqual(d0["investable_overnight_cash"], d0["cash"], places=4)
        self.assertAlmostEqual(
            d0["investable_free_cash_ex_t1_reserve"],
            max(0.0, d0["cash"] - d0["reserved_buy_cash"]),
            places=4,
        )
        self.assertEqual(sim["cash_interface_summary"]["cash_conservation_max_abs_error"], 0.0)
        self.assertAlmostEqual(
            sim["cash_interface_summary"]["average_investable_overnight_cash_pct"],
            sim["cash_interface_summary"]["average_cash_pct"],
            places=2,
        )

    def test_08_zero_lookahead_and_bucket_caps_and_reverse_split_conservation(self) -> None:
        days = _synthetic_trading_days(95)
        c_tech = [round(1.0 * (1.003 ** i), 4) for i in range(95)]
        c_broad = [round(3.0 * (1.0015 ** i), 4) for i in range(95)]
        c_gold = [round(5.0 * (1.001 ** i), 4) for i in range(95)]

        bars_t = _make_bars_series("512480", days, c_tech, split_idx=75, split_factor=2.0)
        bars_b = _make_bars_series("510300", days, c_broad)
        bars_g = _make_bars_series("518880", days, c_gold)

        def build_assets(bt, bb, bg, split_day=days[75]):
            return {
                "512480": q007._LoadedAsset("512480", classify_security("512480"), {b.timestamp: b for b in bt}, {split_day: 2.0}, tuple(days)),
                "510300": q007._LoadedAsset("510300", classify_security("510300"), {b.timestamp: b for b in bb}, {}, tuple(days)),
                "518880": q007._LoadedAsset("518880", classify_security("518880"), {b.timestamp: b for b in bg}, {}, tuple(days)),
            }

        buckets = {"OFFENSE_TECH": ("512480",), "CORE_BROAD": ("510300",), "CROSS_GOLD": ("518880",)}
        assets_a = build_assets(bars_t, bars_b, bars_g)

        as_of = days[65]
        w_v0 = q007.compute_q007_target_weights("Q007_V0_PARTIAL", assets_a, buckets, as_of)
        w_v1 = q007.compute_q007_target_weights("Q007_V1_PARTIAL", assets_a, buckets, as_of)
        self.assertLessEqual(w_v0.get("512480", 0.0), 0.35 + 1e-6)
        self.assertLessEqual(w_v0.get("510300", 0.0), 0.30 + 1e-6)
        self.assertLessEqual(w_v0.get("518880", 0.0), 0.25 + 1e-6)
        self.assertLessEqual(w_v0.get("512480", 0.0) + w_v0.get("510300", 0.0), 0.55 + 1e-6)
        self.assertLessEqual(sum(w_v1.values()), 0.85 + 1e-6)
        self.assertEqual(q007.compute_q007_target_weights("Q007_V0_PARTIAL", assets_a, buckets, days[45]), {})

        bars_t_mut = list(bars_t)
        for i in range(71, 95):
            b = bars_t_mut[i]
            bars_t_mut[i] = OhlcvBar(b.code, b.timestamp, b.open * 0.2, b.high * 0.2, b.low * 0.2, b.close * 0.2, b.volume, shares=b.shares)
        assets_b = build_assets(bars_t_mut, bars_b, bars_g)

        self.assertEqual(
            q007.compute_q007_target_weights("Q007_V1_PARTIAL", assets_a, buckets, days[70]),
            q007.compute_q007_target_weights("Q007_V1_PARTIAL", assets_b, buckets, days[70]),
        )
        sim_a = q007.simulate_partial_pool_variant("Q007_V1_PARTIAL", assets_a, buckets, days[60], days[61:71])
        sim_b = q007.simulate_partial_pool_variant("Q007_V1_PARTIAL", assets_b, buckets, days[60], days[61:71])
        self.assertEqual(sim_a["end_equity"], sim_b["end_equity"])
        self.assertEqual(sim_a["trade_count"], sim_b["trade_count"])

        # Reverse split cash-in-lieu conservation (< 0.1% fee drag, zero equity jump)
        days_r = _synthetic_trading_days(75)
        factor = 0.361605
        post_p = round(1.0 / factor, 6)
        bars_rev = [OhlcvBar("512100", d, 1.0 if i < 65 else post_p, 1.0 if i < 65 else post_p, 1.0 if i < 65 else post_p, 1.0 if i < 65 else post_p, 1_000_000.0, shares=1_000_000.0) for i, d in enumerate(days_r)]
        bars_flat_t = [OhlcvBar("512480", d, 1.0, 1.0, 1.0, 1.0, 1_000_000.0, shares=1_000_000.0) for d in days_r]
        bars_flat_g = [OhlcvBar("518880", d, 1.0, 1.0, 1.0, 1.0, 1_000_000.0, shares=1_000_000.0) for d in days_r]
        assets_r = {
            "512480": q007._LoadedAsset("512480", classify_security("512480"), {b.timestamp: b for b in bars_flat_t}, {}, tuple(days_r)),
            "512100": q007._LoadedAsset("512100", classify_security("512100"), {b.timestamp: b for b in bars_rev}, {days_r[65]: factor}, tuple(days_r)),
            "518880": q007._LoadedAsset("518880", classify_security("518880"), {b.timestamp: b for b in bars_flat_g}, {}, tuple(days_r)),
        }
        sim_r = q007.simulate_partial_pool_variant(
            "STATIC_EW_PARTIAL", assets_r,
            {"OFFENSE_TECH": ("512480",), "CORE_BROAD": ("512100",), "CROSS_GOLD": ("518880",)},
            days_r[60], days_r[61:70], initial_cash=200_000.0, exec_cfg=q007.ExecutionConfig(strict=False),
        )
        self.assertGreater(sim_r["return_pct"], -0.1)
        self.assertLess(sim_r["return_pct"], 0.1)
        self.assertEqual(sim_r["cash_interface_summary"]["cash_conservation_max_abs_error"], 0.0)

    def test_09_p104_capital_scale_and_bond_lot_granularity(self) -> None:
        matrix = q007.compute_bond_lot_granularity_matrix((50_000.0, 100_000.0, 200_000.0), (15.0, 30.0, 60.0))
        by_key = {(r["capital_yuan"], r["bond_profile"], r["target_weight_pct"]): r for r in matrix}

        # At 50k, 15% floor (7,500) buys 0 lots of 100-RMB Treasury ETF (13,000/lot)
        r50 = by_key[(50_000.0, "511010/511260", 15.0)]
        self.assertEqual(r50["affordable_lots"], 0)
        self.assertFalse(r50["can_buy_at_least_one_lot"])
        self.assertAlmostEqual(r50["single_lot_step_pct"], 26.0)

        # At 100k, 15% buys 1 lot (13% step)
        r100 = by_key[(100_000.0, "511010/511260", 15.0)]
        self.assertEqual(r100["affordable_lots"], 1)
        self.assertTrue(r100["can_buy_at_least_one_lot"])
        self.assertAlmostEqual(r100["single_lot_step_pct"], 13.0)

        # At 200k, 15% buys 2 lots (6.5% step <= 6.5%)
        r200 = by_key[(200_000.0, "511010/511260", 15.0)]
        self.assertEqual(r200["affordable_lots"], 2)
        self.assertAlmostEqual(r200["single_lot_step_pct"], 6.5)

    def test_10_readonly_sqlite_and_real_snapshot_end_to_end(self) -> None:
        input_dir = q007.ROOT / "data/pf-release-20261226"
        history_db = input_dir / "history.sqlite"
        if not history_db.is_file():
            self.skipTest("fixed snapshot data/pf-release-20261226/history.sqlite missing")

        con = q007._open_readonly_db(history_db)
        try:
            with self.assertRaises(sqlite3.OperationalError):
                con.execute("CREATE TABLE _forbidden_write_test(x INT)")
        finally:
            con.close()

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            summary = q007.run_full_study(input_dir, out_dir, verify_hashes=True)
            self.assertTrue(summary["input_hashes_pre_post_match"])
            self.assertEqual(summary["inventory_counts"]["total_symbols"], 57)
            self.assertEqual(summary["inventory_counts"]["complete_283_count"], 57)
            self.assertAlmostEqual(summary["tech4_avg_corr_full_242d"], 0.7377, places=3)
            self.assertAlmostEqual(summary["tech4_avg_corr_2h_121d"], 0.7771, places=3)
            self.assertFalse(summary["ready_for_full_q007_backtest"])
            self.assertFalse(summary["ready_under_full_data_contract"])
            self.assertEqual(summary["missing_q007_buckets"], ["STYLE_DIVIDEND", "DEFENSE_BOND"])

            expected_files = [
                "protocol_preregistered.json",
                "inventory_57_symbols.csv",
                "inventory_57_symbols.json",
                "correlation_full_and_2h.json",
                "data_gaps_and_candidates.json",
                "partial_pool_diagnostic.json",
                "partial_pool_summary.csv",
                "capital_scale_sensitivity.csv",
                "study_summary.json",
            ]
            for fname in expected_files:
                self.assertTrue((out_dir / fname).is_file(), f"missing export {fname}")

            with (out_dir / "inventory_57_symbols.csv").open("r", encoding="utf-8-sig") as f:
                self.assertEqual(len(list(csv.DictReader(f))), 57)
            with (out_dir / "capital_scale_sensitivity.csv").open("r", encoding="utf-8-sig") as f:
                cap_rows = list(csv.DictReader(f))
                self.assertEqual(len(cap_rows), 18)  # 2 windows x 3 variants x 3 capital scales

            # Verify zero stale OOS labels on 2022-2025 across exported JSONs
            for jname in ("protocol_preregistered.json", "correlation_full_and_2h.json", "partial_pool_diagnostic.json", "study_summary.json"):
                raw = (out_dir / jname).read_text("utf-8")
                self.assertNotIn("oos_2022_2025", raw, f"stale OOS label in {jname}")
                self.assertNotIn("primary_historical_oos", raw, f"stale OOS label in {jname}")

            # Verify workspace protocol disk digest determinism if generated
            ws_proto = q007.ROOT / "data/q007-research/protocol_preregistered.json"
            if ws_proto.is_file():
                disk = json.loads(ws_proto.read_text("utf-8"))
                self.assertEqual(disk["protocol_sha256"], q007.canonical_digest(disk["spec"]))
                self.assertEqual(disk["protocol_sha256"], summary["protocol_sha256"])


if __name__ == "__main__":
    unittest.main()

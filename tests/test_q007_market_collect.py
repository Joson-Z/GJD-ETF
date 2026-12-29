"""Offline unit tests for tools/q007_market_collect.py (Swarm B)."""
from __future__ import annotations

import csv
import io
import json
import math
import tempfile
import unittest
import zipfile
from pathlib import Path

from tools import q007_market_collect as mc


def _make_minimal_xlsx(rows: list[list[str]]) -> bytes:
    """Build a minimal valid XLSX archive in memory (no openpyxl dependency)."""
    def _col_letter(idx: int) -> str:
        res = ""
        n = idx + 1
        while n > 0:
            n, rem = divmod(n - 1, 26)
            res = chr(ord("A") + rem) + res
        return res

    xml_rows = []
    for r_idx, row in enumerate(rows, start=1):
        cells = []
        for c_idx, val in enumerate(row):
            ref = f"{_col_letter(c_idx)}{r_idx}"
            esc = str(val).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            cells.append(f'<c r="{ref}" t="inlineStr"><is><t>{esc}</t></is></c>')
        xml_rows.append(f'<row r="{r_idx}">{"".join(cells)}</row>')
    sheet_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        f'<sheetData>{"".join(xml_rows)}</sheetData>'
        '</worksheet>'
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("xl/worksheets/sheet1.xml", sheet_xml.encode("utf-8"))
    return buf.getvalue()


class _FakeResponse:
    def __init__(self, content: bytes, url: str, status_code: int = 200):
        self.content = content
        self.url = url
        self.status_code = status_code

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class Q007MarketCollectTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def _read_jsonl(self, path: Path) -> list[dict]:
        text = path.read_text("utf-8").strip()
        return [json.loads(line) for line in text.splitlines()] if text else []

    def test_p0_five_codes_not_filtered_and_end_date_not_truncated(self) -> None:
        audit = mc.audit_legacy_history_constraints()
        self.assertEqual(audit["p0_codes_filtered_out_by_legacy"], list(mc.P0_CODES))
        self.assertEqual(audit["history_py_end"], "2026-12-13")
        self.assertFalse(audit["calls_history_update"])
        self.assertFalse(audit["modifies_monitor_toml"])

        out_dir = self.root / "p0_fixture"
        manifest = mc.run_demo(
            out_dir,
            codes=mc.P0_CODES,
            start_day="2026-12-18",
            end_day="2026-12-25",
        )
        self.assertEqual(manifest["scope"]["codes"], list(mc.P0_CODES))
        self.assertEqual(manifest["scope"]["end_day"], "2026-12-25")

        daily = self._read_jsonl(out_dir / "daily.jsonl")
        units = self._read_jsonl(out_dir / "units.jsonl")
        self.assertEqual(sorted({r["code"] for r in daily}), sorted(mc.P0_CODES))
        self.assertEqual(sorted({r["code"] for r in units}), sorted(mc.P0_CODES))
        # Must NOT be truncated at tools/history.py's 2026-12-13
        self.assertEqual(max(r["day"] for r in daily), "2026-12-25")
        self.assertEqual(min(r["day"] for r in daily), "2026-12-18")
        # 6 trading weekdays (18, 21, 22, 23, 24, 25) * 5 codes = 30 rows
        self.assertEqual(len(daily), 30)
        self.assertEqual(len(units), 30)

    def test_demo_fixture_contract_units_and_offline_replay(self) -> None:
        out_dir = self.root / "fixture"
        manifest = mc.run_demo(out_dir)

        self.assertEqual(manifest["schema_version"], 1)
        self.assertEqual(manifest["mode"], "fixture")
        self.assertEqual(manifest["scope"]["codes"], ["512890", "511360"])
        self.assertEqual(manifest["scope"]["start_day"], "2026-12-21")
        self.assertEqual(manifest["scope"]["end_day"], "2026-12-25")
        self.assertEqual(manifest["failures"], [])
        self.assertFalse(manifest["ready_for_full_q007_backtest"])

        # Verify manifest["files"] hashes & exact row counts
        file_map = {item["path"]: item for item in manifest["files"]}
        self.assertEqual(set(file_map), {"daily.jsonl", "units.jsonl", "reference_index_daily.jsonl"})
        for rel, meta in file_map.items():
            fpath = out_dir / rel
            self.assertEqual(meta["sha256"], mc.sha256_file(fpath))
            rows = self._read_jsonl(fpath)
            self.assertEqual(meta["rows"], len(rows))

        daily = self._read_jsonl(out_dir / "daily.jsonl")
        units = self._read_jsonl(out_dir / "units.jsonl")
        ref = self._read_jsonl(out_dir / "reference_index_daily.jsonl")
        self.assertEqual(len(daily), 10)
        self.assertEqual(len(units), 10)
        self.assertEqual(len(ref), 5)

        # Reference index must never be mixed into ETF daily/units
        self.assertTrue(all(r["code"] in {"512890", "511360"} for r in daily))
        self.assertTrue(all(r["symbol"] == "sh000300" and r["asset_class"] == "reference_index" for r in ref))

        for row in (*daily, *units):
            self.assertEqual(row["schema_version"], 1)
            self.assertTrue(row["source_url"].startswith("fixture://"))
            self.assertIsNotNone(mc.parse_tz_iso(row["retrieved_at"]))
            self.assertIsNotNone(mc.parse_tz_iso(row["available_at"]))
            # Must be strictly before Beijing 21:10 cutoff on the same day
            self.assertLess(row["available_at"], f"{row['day']}T21:10:00+08:00")
            ev_file = out_dir / row["evidence_path"]
            self.assertEqual(row["evidence_sha256"], mc.sha256_file(ev_file))

        # Check unit conversions: 512890 raw lots -> shares, wan_yuan -> yuan
        row_512890 = next(r for r in daily if r["code"] == "512890" and r["day"] == "2026-12-21")
        self.assertEqual(row_512890["unit_basis"]["raw_volume_unit"], "lots")
        self.assertEqual(row_512890["volume"], 42 * (10 ** 7))
        self.assertEqual(row_512890["unit_basis"]["raw_amount_unit"], "wan_yuan")
        self.assertGreater(row_512890["amount"], 5 * (10 ** 8))

        # Check fixture_comparison.md exists with both dividend & bond ETFs
        comp_md = (out_dir / "fixture_comparison.md").read_text("utf-8")
        self.assertIn("512890", comp_md)
        self.assertIn("511360", comp_md)

        # Deterministic offline cache replay
        replayed_dir = self.root / "replayed"
        rep_manifest = mc.replay_cache(out_dir, replayed_dir)
        self.assertEqual(rep_manifest["mode"], "fixture")
        for rel in ("daily.jsonl", "units.jsonl", "reference_index_daily.jsonl"):
            self.assertEqual(
                (out_dir / rel).read_text("utf-8"),
                (replayed_dir / rel).read_text("utf-8"),
            )

    def test_unit_conversions_and_never_estimate_amount(self) -> None:
        # Missing amount must remain None (NEVER close * volume)
        qrow, audit, anoms = mc.validate_and_normalize_daily_row(
            {
                "code": "512890", "day": "2026-12-21",
                "open": 1.731, "high": 1.769, "low": 1.714, "close": 1.748,
                "volume": 1379, "volume_unit": "手",
                "amount": None, "amount_unit": None,
                "available_at": "2026-12-21T16:30:00+08:00",
            },
            mode="fixture",
            expected_code="512890",
            source="fixture_no_amt",
            source_url="fixture://no_amt",
            retrieved_at=mc.DEMO_RETRIEVED_AT,
            evidence_sha256="a" * 64,
            evidence_path="raw/no_amt.json",
        )
        self.assertIsNotNone(qrow)
        self.assertEqual(qrow["volume"], 137_900)
        self.assertIsNone(qrow["amount"])
        self.assertEqual(audit["qualification"], "qualified")
        self.assertEqual(anoms, [])

        # Unverified amount unit -> amount kept None + anomaly logged
        qrow2, _, anoms2 = mc.validate_and_normalize_daily_row(
            {
                "code": "512890", "day": "2026-12-21",
                "open": 1.731, "high": 1.769, "low": 1.714, "close": 1.748,
                "volume": 137_900, "volume_unit": "shares",
                "amount": 240_917.4, "amount_unit": "mystery_unit",
            },
            mode="fixture",
            expected_code="512890",
            source="fixture_bad_amt_unit",
            source_url="fixture://bad_amt_unit",
            retrieved_at=mc.DEMO_RETRIEVED_AT,
            evidence_sha256="b" * 64,
            evidence_path="raw/b.json",
        )
        self.assertIsNotNone(qrow2)
        self.assertIsNone(qrow2["amount"])
        self.assertEqual(anoms2[0]["anomaly_type"], "unverified_amount_unit")

        # Scale mismatch (volume given in lots but falsely tagged shares -> VWAP wildly off -> REJECTED)
        qrow3, audit3, anoms3 = mc.validate_and_normalize_daily_row(
            {
                "code": "512890", "day": "2026-12-21",
                "open": 1.731, "high": 1.769, "low": 1.714, "close": 1.748,
                "volume": 1379, "volume_unit": "shares",
                "amount": 240_917.4, "amount_unit": "yuan",
            },
            mode="fixture",
            expected_code="512890",
            source="fixture_mismatch",
            source_url="fixture://mismatch",
            retrieved_at=mc.DEMO_RETRIEVED_AT,
            evidence_sha256="c" * 64,
            evidence_path="raw/c.json",
        )
        self.assertIsNone(qrow3)
        self.assertEqual(audit3["qualification"], "rejected")
        self.assertTrue(any("unit_scale_mismatch" in r for r in audit3["rejection_reasons"]))
        self.assertEqual(anoms3[0]["anomaly_type"], "unit_scale_mismatch")

        # Volume confused with shares in units row -> REJECTED
        u_ok, u_audit, _ = mc.validate_and_normalize_units_row(
            {"code": "512890", "day": "2026-12-21", "volume": 638_174},
            mode="fixture",
            source="fixture_units",
            source_url="fixture://units",
            retrieved_at=mc.DEMO_RETRIEVED_AT,
            evidence_sha256="d" * 64,
            evidence_path="raw/d.json",
        )
        self.assertIsNone(u_ok)
        self.assertIn("volume_confused_with_shares", u_audit["rejection_reasons"])

    def test_invalid_dates_illegal_ohlc_and_cross_market_collision(self) -> None:
        cases = [
            # Invalid date
            ({"code": "512890", "day": "2026-02-30", "open": 1.731, "high": 1.769, "low": 1.714, "close": 1.748, "volume": 417}, "invalid_date"),
            # Illegal OHLC (low > open)
            ({"code": "512890", "day": "2026-12-21", "open": 1.714, "high": 1.769, "low": 1.731, "close": 1.748, "volume": 417}, "invalid_ohlc_order"),
            # NaN close
            ({"code": "512890", "day": "2026-12-21", "open": 1.731, "high": 1.769, "low": 1.714, "close": math.nan, "volume": 417}, "non_finite_or_missing_ohlc"),
            # Cross-market collision (SSE code tagged SZSE)
            ({"code": "512890", "day": "2026-12-21", "exchange": "SZSE", "open": 1.731, "high": 1.769, "low": 1.714, "close": 1.748, "volume": 417}, "cross_market_code_collision"),
            # Reference index 000300 mixed into ETF daily
            ({"code": "000300", "day": "2026-12-21", "open": 4173.2, "high": 4219.6, "low": 4148.9, "close": 4197.4, "volume": 417}, "reference_index_mixed_into_etf"),
            # Adjusted series rejected
            ({"code": "512890", "day": "2026-12-21", "price_adjust": "qfq", "open": 1.731, "high": 1.769, "low": 1.714, "close": 1.748, "volume": 417}, "adjusted_price_rejected"),
            # Naive available_at rejected
            ({"code": "512890", "day": "2026-12-21", "available_at": "2026-12-21T16:30:00", "open": 1.731, "high": 1.769, "low": 1.714, "close": 1.748, "volume": 417}, "invalid_available_at_tz"),
        ]
        for raw, expected_reason_prefix in cases:
            qrow, audit, _ = mc.validate_and_normalize_daily_row(
                raw,
                mode="fixture",
                source="fixture_bad",
                source_url="fixture://bad",
                retrieved_at=mc.DEMO_RETRIEVED_AT,
                evidence_sha256="e" * 64,
                evidence_path="raw/e.json",
            )
            self.assertIsNone(qrow, msg=f"Should reject {expected_reason_prefix}")
            self.assertEqual(audit["qualification"], "rejected")
            self.assertTrue(
                any(r.startswith(expected_reason_prefix) for r in audit["rejection_reasons"]),
                msg=f"Expected {expected_reason_prefix} in {audit['rejection_reasons']}",
            )

        # H00300 benchmark rejected from reference_index_daily
        qref, ref_audit, _ = mc.validate_and_normalize_daily_row(
            {"symbol": "H00300", "day": "2026-12-21", "open": 5183.7, "high": 5241.9, "low": 5136.4, "close": 5217.8, "volume": 417},
            mode="fixture",
            is_reference_index=True,
            source="fixture_bad_ref",
            source_url="fixture://bad_ref",
            retrieved_at=mc.DEMO_RETRIEVED_AT,
            evidence_sha256="f" * 64,
            evidence_path="raw/f.json",
        )
        self.assertIsNone(qref)
        self.assertIn("h00300_benchmark_mixed_into_reference_index", ref_audit["rejection_reasons"])

    def test_confirmed_suspension_separated_from_qualified_and_unverified_rejected(self) -> None:
        # Confirmed suspension with evidence
        q1, a1, _ = mc.validate_and_normalize_daily_row(
            {
                "code": "512100", "day": "2022-09-02",
                "open": 3.417, "high": 3.417, "low": 3.417, "close": 3.417,
                "volume": 0, "amount": 0,
                "status": "suspended", "halt_evidence": "SSE notice: share consolidation halt",
            },
            mode="fixture",
            expected_code="512100",
            source="fixture_halt",
            source_url="fixture://halt",
            retrieved_at=mc.DEMO_RETRIEVED_AT,
            evidence_sha256="1" * 64,
            evidence_path="raw/halt.json",
        )
        self.assertIsNone(q1)
        self.assertEqual(a1["qualification"], "suspended_confirmed")
        self.assertEqual(a1["status"], "suspended")

        # Unverified zero volume without halt_evidence -> rejected
        q2, a2, _ = mc.validate_and_normalize_daily_row(
            {
                "code": "512100", "day": "2022-09-02",
                "open": 3.417, "high": 3.417, "low": 3.417, "close": 3.417,
                "volume": 0, "amount": 0,
            },
            mode="fixture",
            expected_code="512100",
            source="fixture_zero",
            source_url="fixture://zero",
            retrieved_at=mc.DEMO_RETRIEVED_AT,
            evidence_sha256="2" * 64,
            evidence_path="raw/zero.json",
        )
        self.assertIsNone(q2)
        self.assertEqual(a2["qualification"], "rejected")
        self.assertIn("unverified_zero_volume", a2["rejection_reasons"])

    def test_conflicting_revisions_preserved_and_scale_change_reported(self) -> None:
        base = {
            "schema_version": 1, "code": "512890", "day": "2026-12-22",
            "open": 1.731, "high": 1.769, "low": 1.714, "close": 1.748,
            "volume": 384_219_600, "amount": 671_231_641.2,
            "source": "fixture_src_a", "source_url": "fixture://a",
            "retrieved_at": "2026-12-22T17:00:00+08:00",
            "available_at": "2026-12-22T16:30:00+08:00",
            "evidence_sha256": "a" * 64,
        }
        dup_exact = dict(base)
        revised_conflict = dict(base, close=1.753, amount=673_152_739.2, source="fixture_src_b",
                                source_url="fixture://b", retrieved_at="2026-12-23T09:00:00+08:00",
                                evidence_sha256="b" * 64)

        kept, conflicts, dedup = mc.deduplicate_and_detect_conflicts(
            [base, dup_exact, revised_conflict],
            key_fields=("code", "day"),
            value_fields=("open", "high", "low", "close", "volume", "amount"),
            kind="daily",
        )
        self.assertEqual(dedup, 1)
        # Both conflicting revisions MUST be preserved (never silently overwritten)
        self.assertEqual(len(kept), 2)
        self.assertEqual(len(conflicts), 1)
        self.assertIn("close", conflicts[0]["conflicting_fields"])
        self.assertIn("amount", conflicts[0]["conflicting_fields"])

        # Detect adjustment scale shift against prior snapshot & large overnight jump
        prior = [dict(base, close=1.748)]
        rescaled = [dict(base, close=0.874, open=0.865)]
        anoms = mc.detect_adjustment_scale_changes(rescaled, prior)
        self.assertTrue(any(a["anomaly_type"] == "adjustment_scale_change" for a in anoms))

        split_jump_series = [
            dict(base, day="2026-07-02", open=3.417, high=3.582, low=3.391, close=3.489),
            dict(base, day="2026-07-03", open=1.691, high=1.743, low=1.648, close=1.702),
        ]
        jump_anoms = mc.detect_adjustment_scale_changes(split_jump_series)
        self.assertTrue(any(a["anomaly_type"] == "overnight_price_scale_jump_check" for a in jump_anoms))

    def test_mode_isolation_and_public_available_at_never_backfilled(self) -> None:
        # fixture:// forbidden in public mode
        with self.assertRaises(mc.ModeIsolationError):
            mc.validate_and_normalize_daily_row(
                {"code": "512890", "day": "2026-12-21", "open": 1.731, "high": 1.769, "low": 1.714, "close": 1.748, "volume": 417},
                mode="public",
                source="fixture_fake",
                source_url="fixture://fake",
                retrieved_at=mc.DEMO_RETRIEVED_AT,
                evidence_sha256="a" * 64,
                evidence_path="raw/a.json",
            )

        # Cannot mix public output into an existing fixture directory
        fix_dir = self.root / "mixed"
        mc.run_demo(fix_dir)
        with self.assertRaises(mc.ModeIsolationError):
            mc.check_out_dir_mode_isolation(fix_dir, "public")

        # Unverified available_at in public mode is cleared to None (never backfilled)
        qrow, _, anoms = mc.validate_and_normalize_daily_row(
            {
                "code": "512890", "day": "2026-12-21",
                "open": 1.731, "high": 1.769, "low": 1.714, "close": 1.748,
                "volume": 137_900, "amount": 240_917.4,
                "available_at": "2026-12-21T15:00:00+08:00",
            },
            mode="public",
            expected_code="512890",
            source="sse_yunhq_dayk",
            source_url="https://yunhq.sse.com.cn:32042/v1/sh1/dayk/512890",
            retrieved_at=mc.DEMO_RETRIEVED_AT,
            evidence_sha256="9" * 64,
            evidence_path="raw/9.json",
        )
        self.assertIsNotNone(qrow)
        self.assertIsNone(qrow["available_at"])
        self.assertEqual(anoms[0]["anomaly_type"], "unverified_public_available_at_cleared")

    def test_duplicate_pages_interruption_resume_and_szse_parsers(self) -> None:
        # 1. Verify SZSE daily parser (open, close, low, high, volume_lots -> shares)
        sz_daily = mc.parse_szse_ssjjhq_dayk_payload({
            "code": "0",
            "data": {
                "code": "159338",
                "picupdata": [["2026-12-18", "1.438", "1.432", "1.427", "1.443", "-0.002", "-0.14", 46_134_846, 66_196_721_800.0 / 10]],
            },
        })
        qsz, _, _ = mc.validate_and_normalize_daily_row(
            sz_daily[0],
            mode="public",
            expected_code="159338",
            source="szse_ssjjhq_dayk",
            source_url="https://www.szse.cn/api/market/ssjjhq/getHistoryData",
            retrieved_at=mc.DEMO_RETRIEVED_AT,
            evidence_sha256="8" * 64,
            evidence_path="raw/sz.json",
        )
        self.assertIsNotNone(qsz)
        self.assertEqual(qsz["volume"], 4_613_484_600)
        self.assertEqual(qsz["high"], 1.443)
        self.assertEqual(qsz["low"], 1.427)
        self.assertIsNone(qsz["available_at"])

        # 2. Verify SZSE XLSX units parser (both 份 and 万份 headers)
        xlsx_shares = _make_minimal_xlsx([
            ["日期", "基金代码", "基金简称", "基金规模(份)"],
            ["2026-12-18", "159338", "中证A500ETF", "24,831,762,900"],
        ])
        parsed_xlsx = mc.parse_szse_units_xlsx_bytes(xlsx_shares)
        self.assertEqual(len(parsed_xlsx), 1)
        self.assertEqual(parsed_xlsx[0]["shares_unit"], "shares")

        parsed_sz_json = mc.parse_szse_units_json_payload([{
            "metadata": {"cols": {"current_size": "基金规模<br>(万份)"}},
            "data": [{"size_date": "2026-12-18", "fund_code": "159338", "current_size": "2,483,176.29"}],
        }])
        self.assertEqual(parsed_sz_json[0]["shares_unit"], "wan_shares")

        # 3. Simulate public fetch with duplicate pages, interruption on 511360, empty units day, and resume
        call_counts = {"512890": 0, "511360": 0, "units_2026-12-21": 0}
        fail_511360 = {"enabled": True}

        def fake_http_get(url: str, params=None, headers=None, timeout=None):
            params = params or {}
            if url.endswith("/000300"):
                payload = {
                    "code": "000300", "total": 2,
                    "kline": [
                        [20261221, 4173.2, 4219.6, 4148.9, 4197.4, 118_432_719, 294_718_321_400],
                        [20261222, 4198.1, 4237.5, 4179.3, 4224.8, 123_619_482, 307_942_186_500],
                    ],
                }
                return _FakeResponse(json.dumps(payload).encode("utf-8"), url)
            if url.endswith("/512890"):
                call_counts["512890"] += 1
                # Return duplicate identical page if begin=0 requested twice, and overlapping rows
                payload = {
                    "code": "512890", "total": 2,
                    "kline": [
                        [20261221, 1.731, 1.769, 1.714, 1.748, 384_219_600, 671_231_641],
                        [20261221, 1.731, 1.769, 1.714, 1.748, 384_219_600, 671_231_641],  # duplicate row
                        [20261222, 1.749, 1.783, 1.736, 1.762, 396_481_200, 697_410_430],
                    ],
                }
                return _FakeResponse(json.dumps(payload).encode("utf-8"), url)
            if url.endswith("/511360"):
                call_counts["511360"] += 1
                if fail_511360["enabled"]:
                    raise ConnectionError("simulated mid-run outage")
                payload = {
                    "code": "511360", "total": 2,
                    "kline": [
                        [20261221, 117.314, 117.349, 117.291, 117.326, 287_419_300, 33_721_965_410],
                        [20261222, 117.328, 117.362, 117.311, 117.341, 294_812_700, 34_593_421_690],
                    ],
                }
                return _FakeResponse(json.dumps(payload).encode("utf-8"), url)
            if "commonQuery.do" in url:
                day = params.get("STAT_DATE")
                if day == "2026-12-21":
                    call_counts["units_2026-12-21"] += 1
                    # Simulate 2-page response where page 2 repeats page 1 (duplicate page guard!)
                    payload = {
                        "pageHelp": {"pageCount": 2, "pageNo": params.get("pageHelp.pageNo", 1)},
                        "result": [
                            {"SEC_CODE": "512890", "STAT_DATE": "2026-12-21", "TOT_VOL": "1473219.5"},
                            {"SEC_CODE": "511360", "STAT_DATE": "2026-12-21", "TOT_VOL": "48317.2"},
                        ],
                    }
                    return _FakeResponse(json.dumps(payload).encode("utf-8"), url)
                # Empty response on 2026-12-22
                return _FakeResponse(json.dumps({"pageHelp": {"pageCount": 1}, "result": []}).encode("utf-8"), url)
            raise AssertionError(f"Unexpected URL: {url}")

        pub_dir = self.root / "public_run"
        cli = mc.PublicMarketClient(rate_limit_sec=0.0, max_retries=1, http_get=fake_http_get, sleep_fn=lambda _: None)

        # First run: 511360 fails, 2026-12-22 units empty
        m1 = mc.fetch_public(
            pub_dir,
            p0_codes=("512890", "511360"),
            existing_codes=(),
            start_day="2026-12-21",
            end_day="2026-12-22",
            units_start_day="2026-12-21",
            units_end_day="2026-12-22",
            include_existing_tail=False,
            resume=True,
            client=cli,
        )
        self.assertEqual(m1["mode"], "public")
        # 511360 failure + 2026-12-22 empty units failure must both be honestly recorded
        self.assertTrue(any(f["code"] == "511360" for f in m1["failures"]))
        self.assertTrue(any(f["code"] == "SSE_ETF_UNITS" and f["start_day"] == "2026-12-22" for f in m1["failures"]))
        # Duplicate row in 512890 was deduplicated (2 days, not 3)
        daily_1 = self._read_jsonl(pub_dir / "daily.jsonl")
        self.assertEqual(len(daily_1), 2)
        self.assertTrue(all(r["available_at"] is None for r in daily_1))
        # Duplicate page guard triggered on 2026-12-21 units
        anoms_1 = self._read_jsonl(pub_dir / "anomalies.jsonl")
        self.assertTrue(any(a["anomaly_type"] == "duplicate_page_detected" for a in anoms_1))

        # Second run with resume=True: 512890 and 2026-12-21 units come from checkpoint (NO re-fetch!)
        calls_512890_before = call_counts["512890"]
        calls_units_before = call_counts["units_2026-12-21"]
        fail_511360["enabled"] = False
        m2 = mc.fetch_public(
            pub_dir,
            p0_codes=("512890", "511360"),
            existing_codes=(),
            start_day="2026-12-21",
            end_day="2026-12-22",
            units_start_day="2026-12-21",
            units_end_day="2026-12-22",
            include_existing_tail=False,
            resume=True,
            client=cli,
        )
        self.assertEqual(call_counts["512890"], calls_512890_before)
        self.assertEqual(call_counts["units_2026-12-21"], calls_units_before)
        daily_2 = self._read_jsonl(pub_dir / "daily.jsonl")
        self.assertEqual(len(daily_2), 4)  # 2 codes * 2 days, no duplicates!
        # Check six_day_gap_check.csv classifies into 已取得 / 证据不足 / 来源不可用
        with (pub_dir / "six_day_gap_check.csv").open("r", encoding="utf-8-sig") as fh:
            six_rows = list(csv.DictReader(fh))
        statuses = {r["status"] for r in six_rows}
        self.assertTrue(statuses <= {"已取得", "证据不足", "来源不可用"})
        # 512890 on 2026-12-21 has daily+amount+units -> 已取得; 2026-12-22 missing units -> 证据不足; 2026-12-18 -> 来源不可用
        by_ed = {(r["entity"], r["day"]): r["status"] for r in six_rows}
        self.assertEqual(by_ed[("512890", "2026-12-21")], "已取得")
        self.assertEqual(by_ed[("512890", "2026-12-22")], "证据不足")
        self.assertEqual(by_ed[("512890", "2026-12-18")], "来源不可用")

    def test_time_evidence_demo_covers_all_required_counterexamples(self) -> None:
        out_dir = self.root / "te_fixture"
        manifest = mc.run_time_evidence_demo(out_dir)

        self.assertEqual(manifest["schema_version"], 1)
        self.assertEqual(manifest["mode"], "fixture")
        self.assertFalse(manifest["ready_for_full_q007_backtest"])
        self.assertEqual([f["path"] for f in manifest["files"]], ["time-evidence.jsonl"])
        self.assertTrue(any("empty_response" in f["reason"] for f in manifest["failures"]))

        te_path = out_dir / "time-evidence.jsonl"
        rows = self._read_jsonl(te_path)
        self.assertEqual(manifest["files"][0]["rows"], len(rows))
        self.assertEqual(manifest["files"][0]["sha256"], mc.sha256_file(te_path))

        required_fields = {
            "dataset", "code", "day", "field", "version_sha256",
            "source_url", "evidence_path", "evidence_sha256", "retrieved_at",
            "published_at", "observed_at", "time_kind", "reason",
        }
        for r in rows:
            self.assertTrue(required_fields <= set(r.keys()))
            self.assertIn(r["time_kind"], mc.VALID_TIME_KINDS)
            self.assertTrue(r["source_url"].startswith("fixture://"))
            ev_file = out_dir / r["evidence_path"]
            self.assertTrue(ev_file.is_file())
            self.assertEqual(r["evidence_sha256"], mc.sha256_file(ev_file))

        by_cdf: dict[tuple[str, str, str, str], list[dict]] = {}
        for r in rows:
            by_cdf.setdefault((r["dataset"], r["code"], r["day"], r["field"]), []).append(r)

        # 1. Timely exact_publication (before 21:10+08:00)
        timely = by_cdf[("daily", "512890", "2026-12-21", "ohlcv")][0]
        self.assertEqual(timely["time_kind"], "exact_publication")
        self.assertEqual(mc.derive_available_at_from_time_evidence(timely), "2026-12-21T16:05:00+08:00")

        # 2. Late publication (after 21:10+08:00 -> next morning, never backdated)
        late = by_cdf[("units", "511360", "2026-12-21", "shares")][0]
        self.assertEqual(late["time_kind"], "exact_publication")
        self.assertEqual(late["published_at"], "2026-12-22T08:15:00+08:00")
        self.assertGreater(late["published_at"], "2026-12-21T21:10:00+08:00")

        # 3. Same-day correction: two distinct version_sha256 rows both preserved
        corr = by_cdf[("daily", "512890", "2026-12-22", "ohlcv")]
        self.assertEqual(len(corr), 2)
        self.assertEqual(len({r["version_sha256"] for r in corr}), 2)
        self.assertEqual(sorted(r["published_at"] for r in corr), [
            "2026-12-22T15:35:00+08:00",
            "2026-12-22T20:25:00+08:00",
        ])

        # 4. Same-day different versions: intraday observed_only + post-close exact_publication
        mv = by_cdf[("daily", "511360", "2026-12-23", "amount")]
        self.assertEqual(len(mv), 2)
        self.assertEqual({r["time_kind"] for r in mv}, {"observed_only", "exact_publication"})
        obs_row = next(r for r in mv if r["time_kind"] == "observed_only")
        self.assertIsNone(obs_row["published_at"])
        self.assertIsNone(mc.derive_available_at_from_time_evidence(obs_row))

        # 5. Date-only publication string downgraded -> date_only, published_at=None
        date_only = by_cdf[("units", "512890", "2026-12-24", "shares")][0]
        self.assertEqual(date_only["time_kind"], "date_only")
        self.assertIsNone(date_only["published_at"])
        self.assertIsNone(mc.derive_available_at_from_time_evidence(date_only))

        # 6. Empty response -> unknown, published_at=None, observed_at=None
        empty = by_cdf[("units", "511360", "2026-12-24", "shares")][0]
        self.assertEqual(empty["time_kind"], "unknown")
        self.assertIsNone(empty["published_at"])
        self.assertIsNone(empty["observed_at"])

        # 7. Retrieved_at basis downgraded to observed_only
        posthoc = by_cdf[("units", "512890", "2026-12-25", "shares")][0]
        self.assertEqual(posthoc["time_kind"], "observed_only")
        self.assertIsNone(posthoc["published_at"])
        self.assertIsNone(mc.derive_available_at_from_time_evidence(posthoc))

        # 8. Conflicting timestamps for SAME version_sha256 -> conflict, published_at=None
        conf = by_cdf[("daily", "511360", "2026-12-25", "ohlcv")]
        self.assertEqual(len(conf), 1)
        self.assertEqual(conf[0]["time_kind"], "conflict")
        self.assertIsNone(conf[0]["published_at"])
        self.assertIsNone(mc.derive_available_at_from_time_evidence(conf[0]))

        # Verify auxiliary CSVs and source-review.md
        self.assertTrue((out_dir / "daily-time-evidence.csv").is_file())
        self.assertTrue((out_dir / "source-verifiability.csv").is_file())
        self.assertTrue((out_dir / "source-review.md").is_file())

    def test_non_proof_time_bases_and_invalid_timestamps_never_become_available_at(self) -> None:
        base = {
            "dataset": "daily",
            "code": "512890",
            "day": "2026-12-21",
            "field": "ohlcv",
            "version_sha256": "a" * 64,
            "source": "sse_yunhq_dayk",
            "source_url": "https://yunhq.sse.com.cn:32042/v1/sh1/dayk/512890",
            "evidence_path": "raw/probe_sse_dayk_512890.json",
            "evidence_sha256": "b" * 64,
            "retrieved_at": "2026-12-29T15:30:00+08:00",
            "published_at": "2026-12-21T16:15:00+08:00",
            "observed_at": None,
            "time_kind": "exact_publication",
            "reason": "test_guardrail",
        }
        # Every non-proof basis must be downgraded and yield available_at=None
        for basis in ("retrieved_at", "http_header", "observation_day", "routine_schedule"):
            self.assertIsNone(mc.derive_available_at_from_time_evidence({**base, "proof_basis": basis}))
            row = mc.validate_time_evidence_row({**base, "proof_basis": basis}, mode="public")
            self.assertNotEqual(row["time_kind"], "exact_publication")
            self.assertIsNone(row["published_at"])
            self.assertIsNone(mc.derive_available_at_from_time_evidence(row))

        for observed in ("2026-12-21T14:00:00+08:00", "2026-12-30T14:00:00+08:00"):
            invalid = {**base, "observed_at": observed}
            self.assertIsNone(mc.derive_available_at_from_time_evidence(invalid))
            self.assertEqual(mc.validate_time_evidence_row(invalid, mode="public")["time_kind"], "conflict")

        # Date-only, naive tz, before-day, after-retrieved all yield available_at=None
        bad_pubs = [
            ("2026-12-21", "date_only"),
            ("2026-12-21T16:15:00", "unknown"),
            ("2026-12-20T23:59:59+08:00", "conflict"),
            ("2026-12-29T16:00:00+08:00", "conflict"),
            (None, "unknown"),
        ]
        for pub_val, expected_kind in bad_pubs:
            row = mc.validate_time_evidence_row({**base, "published_at": pub_val}, mode="public")
            self.assertEqual(row["time_kind"], expected_kind)
            self.assertIsNone(row["published_at"])
            self.assertIsNone(mc.derive_available_at_from_time_evidence(row))

        # Mode isolation & path traversal rejected
        with self.assertRaises(mc.ModeIsolationError):
            mc.validate_time_evidence_row({**base, "source_url": "fixture://leak"}, mode="public")
        with self.assertRaises(ValueError):
            mc.validate_time_evidence_row({**base, "evidence_path": "../outside.json"}, mode="public")

    def test_resolve_time_evidence_equivalent_tz_and_distinct_versions(self) -> None:
        base = {
            "dataset": "units",
            "code": "511360",
            "day": "2026-12-21",
            "field": "shares",
            "version_sha256": "c" * 64,
            "source": "fixture_src",
            "source_url": "fixture://units/511360",
            "evidence_path": "raw/u1.json",
            "evidence_sha256": "d" * 64,
            "retrieved_at": "2026-12-29T15:30:00+08:00",
            "observed_at": None,
            "time_kind": "exact_publication",
            "reason": "tz_equiv",
        }
        # Equivalent instants (+08:00 vs +00:00) for same version -> NOT a conflict
        eq_rows, eq_conflicts = mc.resolve_time_evidence_records([
            {**base, "published_at": "2026-12-21T19:30:00+08:00"},
            {**base, "published_at": "2026-12-21T11:30:00+00:00", "evidence_sha256": "e" * 64},
        ], mode="fixture")
        self.assertEqual(len(eq_rows), 1)
        self.assertEqual(eq_rows[0]["time_kind"], "exact_publication")
        self.assertEqual(eq_conflicts, [])

        # Different instants for same version -> conflict
        cf_rows, cf_conflicts = mc.resolve_time_evidence_records([
            {**base, "published_at": "2026-12-21T19:30:00+08:00"},
            {**base, "published_at": "2026-12-21T19:30:01+08:00", "evidence_sha256": "f" * 64},
        ], mode="fixture")
        self.assertEqual(len(cf_rows), 1)
        self.assertEqual(cf_rows[0]["time_kind"], "conflict")
        self.assertIsNone(cf_rows[0]["published_at"])
        self.assertEqual(len(cf_conflicts), 1)

        # Two distinct version_sha256 on same (dataset, code, day, field) -> both preserved
        mv_rows, mv_conflicts = mc.resolve_time_evidence_records([
            {**base, "version_sha256": "1" * 64, "published_at": "2026-12-21T19:30:00+08:00"},
            {**base, "version_sha256": "2" * 64, "published_at": "2026-12-21T20:45:00+08:00"},
        ], mode="fixture")
        self.assertEqual(len(mv_rows), 2)
        self.assertEqual(mv_conflicts, [])

    def test_build_public_time_evidence_simulated_live_probe_and_offline_replay(self) -> None:
        # Build read-only miniature S/B/public directory
        src_dir = self.root / "src_public"
        (src_dir / "raw").mkdir(parents=True)
        dayk_512890_old = {
            "code": "512890", "total": 3, "begin": 0, "end": 3,
            "kline": [
                [20251226, 2.743, 2.781, 2.729, 2.764, 384_219, 1_061_981],
                [20261225, 2.771, 2.813, 2.752, 2.796, 417_631, 1_167_696],
                [20261229, 2.799, 2.807, 2.784, 2.791, 183_412, 511_903],  # morning intraday bar
            ],
        }
        dayk_512890_bytes = json.dumps(dayk_512890_old).encode("utf-8")
        (src_dir / "raw" / "daily_512890_sse_p01.json").write_bytes(dayk_512890_bytes)
        sha_d_512890 = mc.sha256_bytes(dayk_512890_bytes)

        u_day1_bytes = json.dumps({
            "result": [{"SEC_CODE": "512890", "STAT_DATE": "2025-12-26", "TOT_VOL": "226431.18"}]
        }).encode("utf-8")
        u_day2_bytes = json.dumps({
            "result": [{"SEC_CODE": "512890", "STAT_DATE": "2026-12-25", "TOT_VOL": "237671.08"}]
        }).encode("utf-8")
        (src_dir / "raw" / "units_sse_2025-12-26_p01.json").write_bytes(u_day1_bytes)
        (src_dir / "raw" / "units_sse_2026-12-25_p01.json").write_bytes(u_day2_bytes)
        sha_u1 = mc.sha256_bytes(u_day1_bytes)
        sha_u2 = mc.sha256_bytes(u_day2_bytes)

        mc._write_jsonl(src_dir / "daily.jsonl", [
            {
                "schema_version": 1, "code": "512890", "day": "2025-12-26",
                "open": 2.743, "high": 2.781, "low": 2.729, "close": 2.764,
                "volume": 384_219, "amount": 1_061_981.0, "exchange": "SSE",
                "source": "sse_yunhq_dayk", "source_url": "https://yunhq.sse.com.cn:32042/v1/sh1/dayk/512890",
                "retrieved_at": "2026-12-29T10:40:23+08:00", "available_at": None,
                "evidence_sha256": sha_d_512890, "evidence_path": "raw/daily_512890_sse_p01.json",
            },
            {
                "schema_version": 1, "code": "512890", "day": "2026-12-25",
                "open": 2.771, "high": 2.813, "low": 2.752, "close": 2.796,
                "volume": 417_631, "amount": 1_167_696.0, "exchange": "SSE",
                "source": "sse_yunhq_dayk", "source_url": "https://yunhq.sse.com.cn:32042/v1/sh1/dayk/512890",
                "retrieved_at": "2026-12-29T10:40:23+08:00", "available_at": None,
                "evidence_sha256": sha_d_512890, "evidence_path": "raw/daily_512890_sse_p01.json",
            },
        ])
        mc._write_jsonl(src_dir / "units.jsonl", [
            {
                "schema_version": 1, "code": "512890", "day": "2025-12-26",
                "shares": 2_264_311_800, "exchange": "SSE",
                "source": "sse_etf_units", "source_url": "https://query.sse.com.cn/commonQuery.do?STAT_DATE=2025-12-26",
                "retrieved_at": "2026-12-29T10:40:33+08:00", "available_at": None,
                "evidence_sha256": sha_u1, "evidence_path": "raw/units_sse_2025-12-26_p01.json",
            },
            {
                "schema_version": 1, "code": "512890", "day": "2026-12-25",
                "shares": 2_376_710_800, "exchange": "SSE",
                "source": "sse_etf_units", "source_url": "https://query.sse.com.cn/commonQuery.do?STAT_DATE=2026-12-25",
                "retrieved_at": "2026-12-29T10:41:26+08:00", "available_at": None,
                "evidence_sha256": sha_u2, "evidence_path": "raw/units_sse_2026-12-25_p01.json",
            },
        ])

        class _MetaResp(_FakeResponse):
            def __init__(self, content: bytes, url: str, headers: dict[str, str]):
                super().__init__(content, url, 200)
                self.headers = headers

        def fake_get(url: str, params=None, headers=None, timeout=None):
            params = params or {}
            std_hdrs = {"Server": "nginx", "Date": "Tue, 29 Dec 2026 07:30:00 GMT"}
            if "yunhq.sse.com.cn" in url:
                # Post-close bar overwrites 20261229 in-place!
                payload = {
                    "code": "512890", "total": 3, "begin": 0, "end": 3,
                    "kline": [
                        [20251226, 2.743, 2.781, 2.729, 2.764, 384_219, 1_061_981],
                        [20261225, 2.771, 2.813, 2.752, 2.796, 417_631, 1_167_696],
                        [20261229, 2.799, 2.825, 2.784, 2.819, 619_837, 1_747_321],
                    ],
                }
                return _MetaResp(json.dumps(payload).encode("utf-8"), url, std_hdrs)
            if "commonQuery.do" in url:
                sid = params.get("sqlId")
                if sid == "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L":
                    d = params.get("STAT_DATE")
                    if d == "2025-12-26":
                        return _MetaResp(u_day1_bytes, f"{url}?STAT_DATE={d}", std_hdrs)
                    # Simulate empty response on other days
                    return _MetaResp(json.dumps({"result": []}).encode("utf-8"), f"{url}?STAT_DATE={d}", std_hdrs)
                if sid == "COMMON_SSE_CP_GPJCTPZ_GPLB_CJGK_MRGK_C":
                    return _MetaResp(json.dumps({"result": [{
                        "TX_DATE": str(params.get("TX_DATE", "")).replace("-", ""),
                        "CLOSE_PRICE": "2.80", "TRADE_VOL": "41.81", "TRADE_AMT": "116.89",
                    }]}).encode("utf-8"), url, std_hdrs)
                if sid == "COMMON_SSE_ZQPZ_ETFZL_ETFJBXX_JJGM_MOREN_L":
                    return _MetaResp(json.dumps({"result": [{"STAT_DATE": "2026-12-28", "TOT_VOL": "238112.14"}]}).encode("utf-8"), url, std_hdrs)
                return _MetaResp(json.dumps({"result": [{"TRADE_CODE": "512890", "TRADING_DAY": "20261229"}]}).encode("utf-8"), url, std_hdrs)
            if "www.sse.com.cn" in url:
                return _MetaResp("<html><body>注：统计数据为当日清算后数据</body></html>".encode("utf-8"), url, std_hdrs)
            if "sina.com.cn" in url:
                return _MetaResp(json.dumps([{"day": "2026-12-25", "open": "2.771", "close": "2.796", "volume": "417631"}]).encode("utf-8"), url, std_hdrs)
            if "gtimg.cn" in url:
                return _MetaResp(json.dumps({"code": 0, "data": {"sh512890": {"day": [["2026-12-25", "2.771", "2.796", "2.813", "2.752", "4176.31"]]}}}).encode("utf-8"), url, std_hdrs)
            if "eastmoney.com" in url:
                raise ConnectionError("RemoteDisconnected")
            if "web.archive.org" in url:
                raise TimeoutError("ConnectTimeout")
            raise AssertionError(f"Unexpected URL: {url}")

        out_dir = self.root / "r3_public"
        cli = mc.PublicMarketClient(rate_limit_sec=0.0, max_retries=1, http_get=fake_get, sleep_fn=lambda _: None)
        m1 = mc.build_public_time_evidence(
            src_dir,
            out_dir,
            codes=("512890",),
            start_day="2025-12-26",
            end_day="2026-12-25",
            fetch_public=True,
            client=cli,
        )
        self.assertEqual(m1["mode"], "public")
        self.assertFalse(m1["ready_for_full_q007_backtest"])
        self.assertEqual(m1["diagnostics"]["exact_publication_rate"], 0.0)
        self.assertEqual(m1["diagnostics"]["intraday_overwrite_proof_count"], 1)
        self.assertTrue(any("eastmoney" in f["reason"] for f in m1["failures"]))
        self.assertTrue(any("wayback" in f["reason"] for f in m1["failures"]))

        te_rows = self._read_jsonl(out_dir / "time-evidence.jsonl")
        # 2 days * 3 fields (ohlcv, amount, shares) = 6 rows
        self.assertEqual(len(te_rows), 6)
        self.assertIn("0 / 6", (out_dir / "source-review.md").read_text("utf-8"))
        self.assertTrue(all(r["time_kind"] == "unknown" and r["published_at"] is None for r in te_rows))
        # Verify version_sha256 strictly binds to source_market_dir rows
        for r in te_rows:
            if r["dataset"] == "daily":
                self.assertEqual(r["version_sha256"], sha_d_512890)
            elif r["day"] == "2025-12-26":
                self.assertEqual(r["version_sha256"], sha_u1)
            else:
                self.assertEqual(r["version_sha256"], sha_u2)
            ev_path = out_dir / r["evidence_path"]
            self.assertTrue(ev_path.is_file())
            self.assertEqual(r["evidence_sha256"], mc.sha256_file(ev_path))

        # Offline deterministic replay (fetch_public=False, no client!) produces identical JSONL & CSV
        before_te = (out_dir / "time-evidence.jsonl").read_text("utf-8")
        before_csv = (out_dir / "daily-time-evidence.csv").read_text("utf-8")
        mc.build_public_time_evidence(
            src_dir,
            out_dir,
            codes=("512890",),
            start_day="2025-12-26",
            end_day="2026-12-25",
            fetch_public=False,
        )
        self.assertEqual((out_dir / "time-evidence.jsonl").read_text("utf-8"), before_te)
        self.assertEqual((out_dir / "daily-time-evidence.csv").read_text("utf-8"), before_csv)


if __name__ == "__main__":
    unittest.main()

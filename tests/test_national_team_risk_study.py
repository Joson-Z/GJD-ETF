"""Offline unit tests for tools/national_team_risk_study.py."""
from __future__ import annotations

import math
import unittest

from tools.national_team_risk_study import (
    bh_fdr_adjust,
    compute_risk_outcomes,
    holm_adjust,
    match_pairs_nearest,
    moving_block_bootstrap_paired,
    paired_sign_flip_perm_test,
)


class TestNationalTeamRiskStudy(unittest.TestCase):
    def test_match_pairs_respects_caliper_gap_and_no_hit_as_ctrl(self) -> None:
        cov = {
            "ret_1d": [0.0, -1.0, -1.05, -1.0, -1.02, -5.0],
            "ret_prev1": [0.0, -0.5, -0.5, -0.5, -0.5, 0.0],
            "draw_20": [0.0, -3.0, -3.1, -3.0, -3.0, -15.0],
            "vol_20": [1.0, 1.0, 1.0, 1.0, 1.0, 1.0],
            "trend_ma40": [0.0, -2.0, -2.0, -2.0, -2.0, -2.0],
        }
        # Hit indices 1 and 3; ctrl indices 1 (must be excluded!), 2 (too close to 1 for min_gap=2), 4 (valid), 5 (exceeds caliper)
        res = match_pairs_nearest([1, 3], [1, 2, 4, 5], cov, min_gap=2)
        pairs = res["pairs"]
        self.assertEqual(len(pairs), 1)
        self.assertEqual(pairs[0][0], 1)
        self.assertEqual(pairs[0][1], 4)
        self.assertEqual(res["unmatched_n"], 1)

    def test_match_pairs_non_overlapping_hits(self) -> None:
        cov = {
            "ret_1d": [-1.0] * 20,
            "ret_prev1": [-0.5] * 20,
            "draw_20": [-3.0] * 20,
            "vol_20": [1.0] * 20,
            "trend_ma40": [-2.0] * 20,
        }
        res = match_pairs_nearest([2, 3, 10], [8, 9, 16, 17], cov, min_gap=5, non_overlapping_hits=True)
        hit_pos = [p[0] for p in res["pairs"]]
        ctrl_pos = [p[1] for p in res["pairs"]]
        self.assertEqual(len(hit_pos), 2)
        self.assertGreaterEqual(abs(hit_pos[1] - hit_pos[0]), 5)
        self.assertGreaterEqual(abs(ctrl_pos[1] - ctrl_pos[0]), 5)

    def test_compute_risk_outcomes_isolation_and_metrics(self) -> None:
        # 25 days with known prices; idx_t=19, entry=20, horizon=4 -> exit=24
        close = [100.0] * 19 + [98.0, 100.0, 102.0, 96.0, 99.0, 101.0]
        low = [c - 1.0 for c in close]
        # Must return None when window spills past max_exit_idx
        self.assertIsNone(compute_risk_outcomes(close, low, 19, horizon=4, delay=1, max_exit_idx=23))
        out = compute_risk_outcomes(close, low, 19, horizon=4, delay=1, max_exit_idx=24)
        assert out is not None
        self.assertAlmostEqual(out["fwd_ret"], 1.0, places=4)  # 101/100 - 1
        # Peak in [100,102,96,99,101] is 102 -> trough 96 => -5.8824%
        self.assertAlmostEqual(out["max_dd"], (96.0 / 102.0 - 1.0) * 100.0, places=4)
        self.assertEqual(out["break_prior_20_low"], 1.0)  # 96 < 98
        self.assertEqual(out["break_t_close"], 1.0)
        self.assertEqual(out["days_to_trough"], 2.0)  # day 22 is index 2 of future [21,22,23,24]
        self.assertEqual(out["recovered_t"], 1.0)  # day 21 = 102 >= 98
        self.assertEqual(out["days_to_recover_t"], 1.0)

    def test_holm_and_bh_adjust(self) -> None:
        raw = {"a": 0.01, "b": 0.02, "c": 0.20, "d": None}
        h = holm_adjust(raw)
        self.assertAlmostEqual(h["a"] or 0.0, 0.03, places=4)
        self.assertAlmostEqual(h["b"] or 0.0, 0.04, places=4)
        self.assertAlmostEqual(h["c"] or 0.0, 0.20, places=4)
        self.assertIsNone(h["d"])
        b = bh_fdr_adjust(raw)
        self.assertAlmostEqual(b["a"] or 0.0, 0.03, places=4)
        self.assertAlmostEqual(b["b"] or 0.0, 0.03, places=4)
        self.assertAlmostEqual(b["c"] or 0.0, 0.20, places=4)

    def test_bootstrap_and_exact_sign_flip(self) -> None:
        diffs = [2.0, 2.5, 1.8, 2.2, 1.9, 2.1, 2.4, 2.3]
        b = moving_block_bootstrap_paired(diffs, block_len=2, n_boot=500, seed=7, stat="mean")
        self.assertGreater(b["ci95_lo"] or 0.0, 1.5)
        self.assertLess(b["p_two_sided"] or 1.0, 0.05)
        sf = paired_sign_flip_perm_test(diffs, max_perms=1024, seed=7, stat="mean")
        self.assertTrue(sf["exact"])
        self.assertEqual(sf["n_perms_actual"], 256)
        self.assertAlmostEqual(sf["p_two_sided"] or 0.0, 2.0 / 256.0, places=4)


if __name__ == "__main__":
    unittest.main()

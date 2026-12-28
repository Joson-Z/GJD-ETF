"""Offline unit tests for tools/national_team_signal_study.py."""
from __future__ import annotations

import math
import unittest

from tools.national_team_signal_study import (
    circular_shift_perm_test,
    evaluate_binary_signal,
    rolling_quantile_flag,
    spaced_indices,
    spearman_ic,
)


class TestNationalTeamSignalStudy(unittest.TestCase):
    def test_spaced_indices_non_overlapping(self) -> None:
        self.assertEqual(spaced_indices([1, 2, 4, 6, 11, 15], 5), [1, 6, 11])
        self.assertEqual(spaced_indices([], 5), [])

    def test_rolling_quantile_flag_strictly_causal(self) -> None:
        # Changing a future value must never change earlier flags
        base = [float(i % 7) for i in range(40)] + [100.0]
        alt = [float(i % 7) for i in range(40)] + [-999.0]
        f_base = rolling_quantile_flag(base, 10, 80.0, direction="high", positive_only=True)
        f_alt = rolling_quantile_flag(alt, 10, 80.0, direction="high", positive_only=True)
        self.assertEqual(f_base[:40], f_alt[:40])
        self.assertIsNone(f_base[9])
        self.assertIsNotNone(f_base[10])

    def test_rolling_quantile_low_direction(self) -> None:
        vals = [-1.0, -2.0, -3.0, -4.0, -5.0, -20.0, 5.0]
        flags = rolling_quantile_flag(vals, 5, 20.0, direction="low", positive_only=True)
        self.assertEqual(flags[:5], [None] * 5)
        self.assertIs(flags[5], True)
        self.assertIs(flags[6], False)

    def test_spearman_ic_exact_monotonic(self) -> None:
        xs = [float(i) for i in range(20)]
        ys = [float(i) ** 2 for i in range(20)]
        self.assertAlmostEqual(spearman_ic(xs, ys) or 0.0, 1.0, places=6)
        self.assertAlmostEqual(spearman_ic(xs, list(reversed(ys))) or 0.0, -1.0, places=6)
        self.assertIsNone(spearman_ic([1.0, 2.0], [1.0, 2.0]))

    def test_evaluate_binary_signal_symmetric_deoverlap_and_delay(self) -> None:
        # 15 trading days with known prices
        days = [f"2026-01-{i+1:02d}" for i in range(15)]
        prices = [100.0 + i for i in range(15)]  # +1 per day
        ret_1d = [None] + [1.0] * 14
        draw_20 = [0.0] * 15
        vol_20 = [1.0] * 15
        mask = [False, True, True, False, False, False, False, True, False, False, False, False, False, False, False]
        elig = [True] * 15
        ev1 = evaluate_binary_signal(
            days, prices, ret_1d, draw_20, vol_20, mask, elig, list(range(15)),
            horizon=3, delay=1, run_perm=False,
        )
        # delay=1, horizon=3 -> entry=i+1, exit=i+4; valid i <= 10
        self.assertEqual(ev1["hit"]["n"], 3)
        self.assertEqual(ev1["hit_spaced"]["n"], 2)  # i=1, 7 (i=2 skipped since 2-1 < 3)
        self.assertLess(ev1["ctrl_spaced"]["n"], ev1["ctrl"]["n"])
        # Expected return at i=1: (105/102 - 1)*100
        ev2 = evaluate_binary_signal(
            days, prices, ret_1d, draw_20, vol_20, mask, elig, list(range(15)),
            horizon=3, delay=2, run_perm=False,
        )
        # delay=2 -> entry=i+2, exit=i+5; valid i <= 9
        self.assertEqual(ev2["hit"]["n"], 3)
        self.assertTrue(math.isclose(ev2["ctrl"]["n"], ev1["ctrl"]["n"] - 1))

    def test_circular_shift_perm_test_reproducible_and_bounded(self) -> None:
        mask = [False] * 30
        for i in (2, 3, 4, 15, 16, 22):
            mask[i] = True
        elig = [True] * 30
        rets = [3.0 if m else -0.5 for m in mask]
        r1 = circular_shift_perm_test(mask, elig, rets, n_perms=200, seed=42)
        r2 = circular_shift_perm_test(mask, elig, rets, n_perms=200, seed=42)
        self.assertEqual(r1, r2)
        assert r1["p_mean_greater"] is not None
        self.assertLess(r1["p_mean_greater"], 0.1)


if __name__ == "__main__":
    unittest.main()

"""Regression tests for Round 4 verifier fixes (tools.verify_equipment_turn).

Covers:
1. Unittest count parsing (1 test, N tests, 0 tests, unparseable, skipped, failures/errors).
2. Warning collection beyond trailing 1500 chars, duplicate counts, tracemalloc deduplication,
   no warnings, and warnings coexisting with failures.
3. Protected SHA-256 comparison including dist/guanchao-analysis.html tampering, added/removed
   files, and both-missing reported as UNVERIFIED_MISSING rather than unchanged.
4. Isolated --out-dir recheck preserving unrelated user files and protecting dist/588170-turn/.
"""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from tools.verify_equipment_turn import (
    ROUND4_PROTECTED_FILES,
    build_unittest_stage,
    clean_own_artifacts,
    collect_warnings,
    compare_protected_snapshots,
    parse_unittest_output,
    snapshot_protected,
)


class TestVerifyEquipmentTurnFixes(unittest.TestCase):
    def test_unittest_count_parsing_variants(self):
        # Singular "Ran 1 test"
        p1 = parse_unittest_output('', '.\n----------------------------------------------------------------------\nRan 1 test in 0.002s\n\nOK\n', 0)
        self.assertTrue(p1['passed'])
        self.assertEqual(p1['ran'], 1)
        self.assertEqual(p1['failures'], 0)
        self.assertEqual(p1['errors'], 0)
        self.assertEqual(p1['skipped'], 0)

        # Plural "Ran 136 tests"
        p2 = parse_unittest_output('', 'Ran 136 tests in 1.234s\n\nOK\n', 0)
        self.assertTrue(p2['passed'])
        self.assertEqual(p2['ran'], 136)

        # Zero tests -> MUST NOT pass
        p0 = parse_unittest_output('', 'Ran 0 tests in 0.000s\n\nOK\n', 0)
        self.assertFalse(p0['passed'])
        self.assertEqual(p0['ran'], 0)

        # Unparseable output -> MUST NOT pass
        pu = parse_unittest_output('all good', '', 0)
        self.assertFalse(pu['passed'])
        self.assertFalse(pu['parsed_ok'])
        self.assertIsNone(pu['ran'])

        # Skipped mandatory test -> MUST NOT pass
        ps = parse_unittest_output('', 'Ran 5 tests in 0.01s\n\nOK (skipped=1)\n', 0)
        self.assertFalse(ps['passed'])
        self.assertEqual(ps['ran'], 5)
        self.assertEqual(ps['skipped'], 1)

        # Failure + error + non-zero exit
        pf = parse_unittest_output('', 'Ran 12 tests in 0.2s\n\nFAILED (failures=2, errors=1, skipped=1)\n', 1)
        self.assertFalse(pf['passed'])
        self.assertEqual(pf['ran'], 12)
        self.assertEqual(pf['failures'], 2)
        self.assertEqual(pf['errors'], 1)
        self.assertEqual(pf['skipped'], 1)

    def test_warning_collection_beyond_1500_chars_duplicates_tracemalloc_and_failures(self):
        # 1) Warning appears early, followed by >2500 chars of normal log so it's outside trailing 1500 chars
        early_warn = (
            "D:\\GJD-ETF\\tests\\test_a.py:42: ResourceWarning: unclosed database in <sqlite3.Connection object>\n"
            "  con = sqlite3.connect(':memory:')\n"
            "ResourceWarning: Enable tracemalloc to get the object allocation traceback\n"
            "D:\\GJD-ETF\\tests\\test_a.py:42: ResourceWarning: unclosed database in <sqlite3.Connection object>\n"
            "ResourceWarning: Enable tracemalloc to get the object allocation traceback\n"
        )
        filler = ('normal log line for padding\n' * 120)
        full_err = early_warn + filler + 'Ran 10 tests in 0.100s\n\nOK\n'

        warns = collect_warnings('', full_err)
        # Duplicate aggregated to count=2; tracemalloc hint NOT counted!
        self.assertEqual(len(warns), 1)
        self.assertEqual(warns[0]['category'], 'ResourceWarning')
        self.assertEqual(warns[0]['location'], 'D:\\GJD-ETF\\tests\\test_a.py:42')
        self.assertEqual(warns[0]['count'], 2)

        # 2) No warnings
        self.assertEqual(collect_warnings('Ran 3 tests in 0.01s\nOK', ''), [])

        # 3) Warnings coexisting with test failure
        fail_err = (
            "tests/test_x.py:10: DeprecationWarning: old api\n"
            "Ran 4 tests in 0.05s\n\nFAILED (failures=1)\n"
        )
        step = {
            'cmd': 'python -m unittest',
            'returncode': 1,
            'full_stdout': '',
            'full_stderr': fail_err,
            'stdout': '',
            'stderr': fail_err[-1500:],
            'warnings': collect_warnings('', fail_err),
            'warning_count': sum(w['count'] for w in collect_warnings('', fail_err)),
        }
        stage = build_unittest_stage(step)
        self.assertEqual(stage['status'], 'FAIL')
        self.assertEqual(stage['ran'], 4)
        self.assertEqual(stage['failures'], 1)
        self.assertEqual(stage['warning_count'], 1)
        self.assertEqual(stage['warnings'][0]['category'], 'DeprecationWarning')

    def test_protected_sha256_detects_guanchao_analysis_tamper_added_removed_and_both_missing(self):
        self.assertIn('dist/guanchao-analysis.html', ROUND4_PROTECTED_FILES)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / 'data').mkdir()
            (root / 'dist').mkdir()
            (root / 'dist/588170-review').mkdir()
            (root / 'dist/588170-validation').mkdir()
            (root / 'dist/588170-rebound').mkdir()

            (root / 'data/history.sqlite').write_bytes(b'hist')
            (root / 'data/research.sqlite').write_bytes(b'res')
            (root / 'dist/guanchao-app.html').write_text('<html>app</html>', encoding='utf-8')
            (root / 'dist/guanchao-analysis.html').write_text('<html>analysis v1</html>', encoding='utf-8')
            (root / 'dist/588170-review/index.html').write_text('r1', encoding='utf-8')
            (root / 'dist/588170-validation/index.html').write_text('r2', encoding='utf-8')
            (root / 'dist/588170-rebound/index.html').write_text('r3', encoding='utf-8')

            p_dirs = ('dist/588170-review', 'dist/588170-validation', 'dist/588170-rebound')
            before = snapshot_protected(root, ROUND4_PROTECTED_FILES, p_dirs)
            # Clean match
            cmp_ok = compare_protected_snapshots(before, snapshot_protected(root, ROUND4_PROTECTED_FILES, p_dirs))
            self.assertEqual(cmp_ok['status'], 'PASS')
            self.assertTrue(cmp_ok['ok'])
            self.assertEqual(cmp_ok['missing_both'], [])

            # Tamper ONLY dist/guanchao-analysis.html -> MUST FAIL
            (root / 'dist/guanchao-analysis.html').write_text('<html>analysis TAMPERED</html>', encoding='utf-8')
            cmp_chg = compare_protected_snapshots(before, snapshot_protected(root, ROUND4_PROTECTED_FILES, p_dirs))
            self.assertEqual(cmp_chg['status'], 'FAIL')
            self.assertFalse(cmp_chg['ok'])
            self.assertEqual(cmp_chg['changed'], ['dist/guanchao-analysis.html'])

            # Restore analysis, add an unexpected file in review, remove rebound/index.html
            (root / 'dist/guanchao-analysis.html').write_text('<html>analysis v1</html>', encoding='utf-8')
            (root / 'dist/588170-review/extra.txt').write_text('new', encoding='utf-8')
            (root / 'dist/588170-rebound/index.html').unlink()
            cmp_ar = compare_protected_snapshots(before, snapshot_protected(root, ROUND4_PROTECTED_FILES, p_dirs))
            self.assertEqual(cmp_ar['status'], 'FAIL')
            self.assertIn('dist/588170-review/extra.txt', cmp_ar['added'])
            self.assertIn('dist/588170-rebound/index.html', cmp_ar['removed'])

            # Both missing -> UNVERIFIED_MISSING, MUST NOT be marked UNCHANGED or PASS
            (root / 'dist/guanchao-analysis.html').unlink()
            b2 = snapshot_protected(root, ('dist/guanchao-analysis.html',), ())
            a2 = snapshot_protected(root, ('dist/guanchao-analysis.html',), ())
            cmp_miss = compare_protected_snapshots(b2, a2)
            self.assertEqual(cmp_miss['status'], 'UNVERIFIED')
            self.assertFalse(cmp_miss['ok'])
            self.assertEqual(cmp_miss['missing_both'], ['dist/guanchao-analysis.html'])
            self.assertEqual(cmp_miss['details']['dist/guanchao-analysis.html'], 'UNVERIFIED_MISSING')
            self.assertEqual(cmp_miss['verified_unchanged_count'], 0)

    def test_clean_own_artifacts_preserves_unrelated_user_files(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            (d / 'summary.json').write_text('{}', encoding='utf-8')
            (d / 'user_notes.txt').write_text('keep me', encoding='utf-8')
            clean_own_artifacts(d)
            self.assertFalse((d / 'summary.json').exists())
            self.assertTrue((d / 'user_notes.txt').exists())


class TestVerifyEndToEndTamperExitCode(unittest.TestCase):
    def test_run_verification_returns_nonzero_when_guanchao_analysis_tampered(self):
        from unittest import mock
        import tools.verify_equipment_turn as vt

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / 'data').mkdir()
            (root / 'dist').mkdir()
            for d in ('dist/588170-review', 'dist/588170-validation', 'dist/588170-rebound', 'dist/588170-turn'):
                (root / d).mkdir(parents=True)
                (root / d / 'index.html').write_text('ok', encoding='utf-8')
            (root / 'data/history.sqlite').write_bytes(b'hist')
            (root / 'data/research.sqlite').write_bytes(b'res')
            (root / 'dist/guanchao-app.html').write_text('<html>app</html>', encoding='utf-8')
            analysis_html = root / 'dist/guanchao-analysis.html'
            analysis_html.write_text('<html>analysis v1</html>', encoding='utf-8')
            (root / 'tools').mkdir()
            (root / 'tools/verify_trial.py').write_text('# stub\n', encoding='utf-8')

            out_dir = root / 'dist/588170-turn-recheck'

            def _fake_run_step(cmd, cwd):
                cmd_s = ' '.join(cmd)
                if 'generate_turn_artifacts' in cmd_s or 'tools.equipment_turn' in cmd_s:
                    out_dir.mkdir(parents=True, exist_ok=True)
                    (out_dir / 'summary.json').write_text('{"baseline":{"ok":true,"status":"一致","diffs":{}},"pool":{},"comparisons":{}}', encoding='utf-8')
                    (out_dir / 'events.csv').write_text('day\n', encoding='utf-8')
                    (out_dir / 'index.html').write_text('<html>ok</html>', encoding='utf-8')
                    # Simulate tampering ONLY dist/guanchao-analysis.html mid-run!
                    analysis_html.write_text('<html>TAMPERED</html>', encoding='utf-8')
                    return {'cmd': cmd_s, 'returncode': 0, 'full_stdout': '', 'full_stderr': '', 'stdout': '', 'stderr': '', 'warnings': [], 'warning_count': 0}
                if 'audit_equipment_turn' in cmd_s:
                    (out_dir / 'audit.json').write_text('{"diff_count":0}', encoding='utf-8')
                    return {'cmd': cmd_s, 'returncode': 0, 'full_stdout': '', 'full_stderr': '', 'stdout': '', 'stderr': '', 'warnings': [], 'warning_count': 0}
                if 'unittest' in cmd_s:
                    err = 'Ran 5 tests in 0.01s\n\nOK\n'
                    return {'cmd': cmd_s, 'returncode': 0, 'full_stdout': '', 'full_stderr': err, 'stdout': '', 'stderr': err, 'warnings': [], 'warning_count': 0}
                return {'cmd': cmd_s, 'returncode': 0, 'full_stdout': '', 'full_stderr': '', 'stdout': '', 'stderr': '', 'warnings': [], 'warning_count': 0}

            with mock.patch.object(vt, 'run_step', side_effect=_fake_run_step):
                code, report = vt.run_verification(repo_root=root, out_dir=out_dir)

            self.assertNotEqual(code, 0)
            self.assertEqual(report['overall'], 'FAIL')
            self.assertEqual(report['stages']['protected_sha256']['status'], 'FAIL')
            self.assertEqual(report['stages']['protected_sha256']['changed'], ['dist/guanchao-analysis.html'])


if __name__ == '__main__':
    unittest.main()

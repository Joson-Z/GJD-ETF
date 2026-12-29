from __future__ import annotations

import hashlib
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

from tools import check_regression_env as diag

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _make_synthetic_tokens() -> list[str]:
    base = (10000 * 10000) * 10 - (1000 * 4) + 3
    return [
        str(base),
        str(base + 20 + 1),
        str(10000 * 100 - 20 - 1),
    ]


def _clean_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("GIT_CONFIG")}
    if extra:
        env.update(extra)
    return env


def _init_repo(repo_dir: pathlib.Path) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    env = _clean_env()
    subprocess.run(["git", "init", "-q"], cwd=str(repo_dir), env=env, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "syn@example.invalid"],
        cwd=str(repo_dir),
        env=env,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Syn Tester"],
        cwd=str(repo_dir),
        env=env,
        check=True,
        capture_output=True,
    )


def _env_fingerprint() -> str:
    items = sorted((k, hashlib.sha256(v.encode("utf-8", errors="surrogateescape")).hexdigest()) for k, v in os.environ.items())
    return hashlib.sha256(json.dumps(items).encode("utf-8")).hexdigest()


class CheckRegressionEnvTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_check_reg_env_")
        self.work = pathlib.Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _write_tokens_json(self, tokens: list[str], name: str = "syn_tokens.json") -> pathlib.Path:
        p = self.work / name
        p.write_text(json.dumps({"tokens": tokens}), encoding="utf-8")
        return p

    def test_normal_git_and_empty_config_value_pass_with_toml_and_json(self) -> None:
        repo = self.work / "clean_repo"
        _init_repo(repo)
        (repo / "doc.md").write_text("clean baseline document\n", encoding="utf-8")
        env = _clean_env()
        subprocess.run(["git", "add", "doc.md"], cwd=str(repo), env=env, check=True, capture_output=True)
        subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=str(repo), env=env, check=True, capture_output=True)

        tokens = _make_synthetic_tokens()
        json_cfg = self._write_tokens_json(tokens)
        toml_cfg = self.work / "syn_profile.toml"
        toml_cfg.write_text(
            f'code = "{tokens[2]}"\namount = {tokens[0]}\n',
            encoding="utf-8",
        )

        res_json = diag.evaluate_repo_diagnostic(repo, synthetic_config=json_cfg, env=env, repo_root=self.work)
        self.assertEqual(res_json["git_preflight"]["git_status"], diag.GIT_STATUS_OK)
        self.assertEqual(res_json["privacy_check"]["privacy_status"], diag.PRIVACY_STATUS_PASSED)
        self.assertEqual(res_json["overall_status"], diag.PRIVACY_STATUS_PASSED)
        self.assertTrue(res_json["privacy_passed"])
        self.assertTrue(res_json["repo_overall_passed"])

        empty_cfg_env = _clean_env(
            {
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": "credential.helper",
                "GIT_CONFIG_VALUE_0": "",
            }
        )
        res_empty = diag.evaluate_repo_diagnostic(
            repo, synthetic_config=toml_cfg, env=empty_cfg_env, repo_root=self.work
        )
        self.assertEqual(res_empty["git_preflight"]["git_status"], diag.GIT_STATUS_OK)
        self.assertEqual(res_empty["git_preflight"]["git_config_env"]["empty_value_indices"], [0])
        self.assertEqual(res_empty["git_preflight"]["git_config_env"]["missing_value_indices"], [])
        self.assertEqual(res_empty["overall_status"], diag.PRIVACY_STATUS_PASSED)
        self.assertTrue(res_empty["privacy_passed"])

    def test_env_errors_and_unexecuted_privacy_never_mark_passed(self) -> None:
        repo = self.work / "repo_ok"
        _init_repo(repo)
        (repo / "a.txt").write_text("ok\n", encoding="utf-8")
        env = _clean_env()
        subprocess.run(["git", "add", "a.txt"], cwd=str(repo), env=env, check=True, capture_output=True)
        subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=str(repo), env=env, check=True, capture_output=True)
        tokens_cfg = self._write_tokens_json(_make_synthetic_tokens())

        # 1) Missing GIT_CONFIG_VALUE_0
        missing_val_env = _clean_env(
            {
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": "credential.helper",
            }
        )
        res_missing = diag.evaluate_repo_diagnostic(
            repo, synthetic_config=tokens_cfg, env=missing_val_env, repo_root=self.work
        )
        self.assertEqual(res_missing["git_preflight"]["git_status"], diag.GIT_STATUS_CONFIG_MISSING_VALUE)
        self.assertEqual(res_missing["privacy_check"]["privacy_status"], diag.PRIVACY_STATUS_NOT_EXECUTED)
        self.assertEqual(res_missing["overall_status"], diag.GIT_STATUS_CONFIG_MISSING_VALUE)
        self.assertFalse(res_missing["privacy_passed"])
        self.assertFalse(res_missing["repo_overall_passed"])
        self.assertEqual(res_missing["git_preflight"]["git_config_env"]["missing_value_indices"], [0])

        # 2) Git binary unavailable
        res_unavail = diag.evaluate_repo_diagnostic(
            repo,
            synthetic_config=tokens_cfg,
            git_bin="__no_such_git_binary_swarm_f__",
            env=env,
            repo_root=self.work,
        )
        self.assertEqual(res_unavail["git_preflight"]["git_status"], diag.GIT_STATUS_UNAVAILABLE)
        self.assertEqual(res_unavail["privacy_check"]["privacy_status"], diag.PRIVACY_STATUS_NOT_EXECUTED)
        self.assertEqual(res_unavail["overall_status"], diag.GIT_STATUS_UNAVAILABLE)
        self.assertFalse(res_unavail["privacy_passed"])

        # 3) Non-Git directory (ceiling stops upward discovery if TMPDIR is inside a repo)
        non_git = self.work / "plain_dir"
        non_git.mkdir()
        (non_git / "x.txt").write_text("hello\n", encoding="utf-8")
        non_git_env = _clean_env({"GIT_CEILING_DIRECTORIES": str(self.work.resolve())})
        res_not_repo = diag.evaluate_repo_diagnostic(
            non_git, synthetic_config=tokens_cfg, env=non_git_env, repo_root=self.work
        )
        self.assertEqual(res_not_repo["git_preflight"]["git_status"], diag.GIT_STATUS_NOT_REPO)
        self.assertEqual(res_not_repo["privacy_check"]["privacy_status"], diag.PRIVACY_STATUS_NOT_EXECUTED)
        self.assertEqual(res_not_repo["overall_status"], diag.GIT_STATUS_NOT_REPO)
        self.assertFalse(res_not_repo["privacy_passed"])

        # 4) Valid Git repo but no synthetic config supplied
        res_not_exec = diag.evaluate_repo_diagnostic(
            repo, synthetic_config=None, env=env, repo_root=self.work
        )
        self.assertEqual(res_not_exec["git_preflight"]["git_status"], diag.GIT_STATUS_OK)
        self.assertEqual(res_not_exec["privacy_check"]["privacy_status"], diag.PRIVACY_STATUS_NOT_EXECUTED)
        self.assertEqual(res_not_exec["overall_status"], diag.PRIVACY_STATUS_NOT_EXECUTED)
        self.assertFalse(res_not_exec["privacy_passed"])

    def test_personal_config_path_is_strictly_refused(self) -> None:
        fake_personal = self.work / "data" / "personal" / "never_read.toml"
        self.assertTrue(diag.is_forbidden_personal_path(fake_personal, repo_root=self.work))
        with self.assertRaises(PermissionError):
            diag.load_synthetic_tokens(fake_personal, repo_root=self.work)

        repo = self.work / "repo_personal_guard"
        _init_repo(repo)
        env = _clean_env()
        (repo / "a.txt").write_text("clean\n", encoding="utf-8")
        subprocess.run(["git", "add", "a.txt"], cwd=str(repo), env=env, check=True, capture_output=True)
        subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=str(repo), env=env, check=True, capture_output=True)

        res = diag.evaluate_repo_diagnostic(
            repo, synthetic_config=fake_personal, env=env, repo_root=self.work
        )
        self.assertEqual(res["overall_status"], diag.PRIVACY_STATUS_NOT_EXECUTED)
        self.assertEqual(res["privacy_check"]["reason"], "personal_config_path_blocked")
        self.assertFalse(res["privacy_passed"])

    def test_windows_empty_env_repro_in_isolated_subprocess(self) -> None:
        repro = diag.run_windows_empty_env_repro(self.work)
        stages = repro["stages"]

        self.assertEqual(stages["before_patch"]["python_environ_git_value_0_state"], "present_empty")
        self.assertEqual(stages["before_patch"]["child_process_git_value_0_state"], "present_empty")
        self.assertEqual(stages["before_patch"]["git_ls_files"]["returncode"], 0)

        self.assertEqual(stages["after_targeted_manual_mutation"]["child_process_git_value_0_state"], "present_empty")
        self.assertEqual(stages["after_targeted_manual_mutation"]["git_ls_files"]["returncode"], 0)
        self.assertTrue(repro["targeted_mutation_preserves_empty_env"])

        self.assertEqual(stages["fresh_sibling_subprocess"]["child_process_git_value_0_state"], "present_empty")
        self.assertEqual(stages["fresh_sibling_subprocess"]["git_ls_files"]["returncode"], 0)

        if sys.platform == "win32":
            self.assertTrue(repro["reproduced_on_clear_false"])
            self.assertTrue(repro["reproduced_on_clear_true"])
            for key in ("after_patch_dict_clear_false", "after_patch_dict_clear_true"):
                self.assertEqual(stages[key]["python_environ_git_value_0_state"], "present_empty")
                self.assertEqual(stages[key]["child_process_git_value_0_state"], "missing")
                self.assertEqual(stages[key]["child_process_empty_probe_state"], "missing")
                self.assertNotEqual(stages[key]["git_ls_files"]["returncode"], 0)
                self.assertEqual(stages[key]["git_ls_files"]["category"], "missing_config_value")
            explicit = stages["after_patch_dict_clear_true_with_explicit_env"]
            self.assertEqual(explicit["child_process_git_value_0_state"], "present_empty")
            self.assertEqual(explicit["git_ls_files"]["returncode"], 0)

    def test_attribution_mixed_untracked_non_ascii_and_baseline_still_fails(self) -> None:
        tokens = _make_synthetic_tokens()
        tok_a, tok_b, tok_c = tokens[0], tokens[1], tokens[2]
        tokens_cfg = self._write_tokens_json(tokens)
        env = _clean_env()

        # Part 1: Full mixed + non-ASCII + untracked + staged-then-removed repo
        repo = self.work / "attr_repo"
        _init_repo(repo)
        (repo / "clean.md").write_text("clean text\n", encoding="utf-8")

        base_only = repo / "目录" / "基线存量.md"
        base_only.parent.mkdir(parents=True, exist_ok=True)
        base_only.write_text(f"基线记录 {tok_a}\n", encoding="utf-8")

        mixed = repo / "目录" / "混合文件-测试.md"
        mixed.write_text(f"原有命中 {tok_a}\n普通文本\n", encoding="utf-8")

        inline_mixed = repo / "inline_edit.txt"
        inline_mixed.write_text(f"row {tok_a}\n", encoding="utf-8")

        unstaged_only = repo / "tracked_clean.txt"
        unstaged_only.write_text("clean line\n", encoding="utf-8")

        staged_then_cleaned = repo / "staged_index_only.txt"
        staged_then_cleaned.write_text("clean start\n", encoding="utf-8")

        subprocess.run(["git", "add", "."], cwd=str(repo), env=env, check=True, capture_output=True)
        subprocess.run(["git", "commit", "-q", "-m", "baseline"], cwd=str(repo), env=env, check=True, capture_output=True)

        # Stage new file + add staged line (repeating tok_a!) to mixed file + stage hit in staged_then_cleaned
        staged_new = repo / "目录" / "暂存新增.md"
        staged_new.write_text(f"暂存文件命中 {tok_b}\n", encoding="utf-8")
        mixed.write_text(f"原有命中 {tok_a}\n普通文本\n暂存新增同值 {tok_a}\n", encoding="utf-8")
        staged_then_cleaned.write_text(f"clean start\nstaged secret {tok_c}\n", encoding="utf-8")
        subprocess.run(
            ["git", "add", "目录/暂存新增.md", "目录/混合文件-测试.md", "staged_index_only.txt"],
            cwd=str(repo),
            env=env,
            check=True,
            capture_output=True,
        )

        # Unstaged edits: mixed adds tok_b, inline_mixed appends tok_b on same line, unstaged_only adds tok_c,
        # staged_then_cleaned reverts worktree while index STILL holds tok_c!
        mixed.write_text(f"原有命中 {tok_a}\n普通文本\n暂存新增同值 {tok_a}\n未暂存新增 {tok_b}\n", encoding="utf-8")
        inline_mixed.write_text(f"row {tok_a} plus {tok_b}\n", encoding="utf-8")
        unstaged_only.write_text(f"clean line\nunstaged {tok_c}\n", encoding="utf-8")
        staged_then_cleaned.write_text("clean start\n", encoding="utf-8")

        # Untracked file with non-ASCII path
        untracked = repo / "目录" / "未跟踪文件.txt"
        untracked.write_text(f"未跟踪命中 {tok_c}\n", encoding="utf-8")

        res = diag.evaluate_repo_diagnostic(repo, synthetic_config=tokens_cfg, env=env, repo_root=self.work)
        self.assertEqual(res["overall_status"], diag.PRIVACY_STATUS_HIT)
        self.assertFalse(res["privacy_passed"])
        self.assertFalse(res["repo_overall_passed"])

        by_path = {item["rel_path"]: item for item in res["privacy_check"]["files"]}
        self.assertNotIn("clean.md", by_path)

        self.assertEqual(by_path["目录/基线存量.md"]["baseline_existing"], 1)
        self.assertEqual(by_path["目录/基线存量.md"]["new_total"], 0)
        self.assertFalse(by_path["目录/基线存量.md"]["is_mixed"])

        self.assertEqual(by_path["目录/暂存新增.md"]["staged_new"], 1)
        self.assertEqual(by_path["目录/暂存新增.md"]["baseline_existing"], 0)

        self.assertEqual(by_path["tracked_clean.txt"]["unstaged_new"], 1)
        self.assertEqual(by_path["tracked_clean.txt"]["baseline_existing"], 0)

        self.assertEqual(by_path["目录/未跟踪文件.txt"]["untracked_new"], 1)
        self.assertEqual(by_path["目录/未跟踪文件.txt"]["baseline_existing"], 0)

        # Mixed file MUST report baseline + staged (repeated token!) + unstaged separately
        m = by_path["目录/混合文件-测试.md"]
        self.assertEqual((m["baseline_existing"], m["staged_new"], m["unstaged_new"], m["untracked_new"]), (1, 1, 1, 0))
        self.assertTrue(m["is_mixed"])

        # Same-line edit MUST keep baseline=1 and attribute appended token as unstaged_new=1
        im = by_path["inline_edit.txt"]
        self.assertEqual((im["baseline_existing"], im["staged_new"], im["unstaged_new"], im["untracked_new"]), (1, 0, 1, 0))
        self.assertTrue(im["is_mixed"])

        # Staged hit reverted only in worktree MUST still appear as staged_new=1
        st = by_path["staged_index_only.txt"]
        self.assertEqual(st["staged_new"], 1)

        # Part 2: Baseline-only repo MUST still fail overall repo check
        base_repo = self.work / "baseline_only"
        _init_repo(base_repo)
        (base_repo / "legacy.md").write_text(f"legacy {tok_a}\n", encoding="utf-8")
        subprocess.run(["git", "add", "legacy.md"], cwd=str(base_repo), env=env, check=True, capture_output=True)
        subprocess.run(["git", "commit", "-q", "-m", "legacy"], cwd=str(base_repo), env=env, check=True, capture_output=True)

        base_res = diag.evaluate_repo_diagnostic(base_repo, synthetic_config=tokens_cfg, env=env, repo_root=self.work)
        self.assertEqual(base_res["overall_status"], diag.PRIVACY_STATUS_HIT)
        self.assertFalse(base_res["privacy_passed"])
        self.assertFalse(base_res["repo_overall_passed"])
        self.assertEqual(base_res["privacy_check"]["totals"]["baseline_existing"], 1)
        self.assertEqual(base_res["privacy_check"]["totals"]["new_total"], 0)

    def test_credentials_env_values_and_raw_matched_lines_never_appear_in_logs_or_reports(self) -> None:
        tokens = _make_synthetic_tokens()
        tokens_cfg = self._write_tokens_json(tokens)
        raw_line_marker = "SYN_PRIVATE_LINE_CONTENT_DO_NOT_ECHO_XYZ"
        fake_cred_val = "SYN_CREDENTIAL_SECRET_VALUE_DO_NOT_ECHO"
        fake_key_val = "syn.secretkey.do_not_echo"

        repo = self.work / "leak_check_repo"
        _init_repo(repo)
        (repo / "报告.md").write_text(f"{raw_line_marker} {tokens[0]}\n", encoding="utf-8")
        env = _clean_env(
            {
                "GIT_CONFIG_COUNT": "2",
                "GIT_CONFIG_KEY_0": "credential.helper",
                "GIT_CONFIG_VALUE_0": "",
                "GIT_CONFIG_KEY_1": fake_key_val,
                "GIT_CONFIG_VALUE_1": fake_cred_val,
                "SWARM_F_FAKE_CRED": fake_cred_val,
            }
        )
        subprocess.run(["git", "add", "报告.md"], cwd=str(repo), env=_clean_env(), check=True, capture_output=True)
        subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=str(repo), env=_clean_env(), check=True, capture_output=True)

        res = diag.evaluate_repo_diagnostic(repo, synthetic_config=tokens_cfg, env=env, repo_root=self.work)
        out_dir = self.work / "leak_out"
        report = {
            "schema_version": diag.SCHEMA_VERSION,
            "mode": "preflight_diagnostic",
            "generated_at": "2026-12-29T00:00:00+00:00",
            "platform": "synthetic",
            "python_version": "synthetic",
            "diagnostic": res,
        }
        json_path, md_path = diag.write_report_bundle(out_dir, report)
        combined = json_path.read_text(encoding="utf-8") + "\n" + md_path.read_text(encoding="utf-8")

        for forbidden in (raw_line_marker, fake_cred_val, fake_key_val, *tokens):
            self.assertNotIn(forbidden, combined)

    def test_static_pollution_scanner_finds_unsafe_calls_in_fixture(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = pathlib.Path(folder)
            tests = root / "tests"
            tests.mkdir()
            (tests / "test_before.py").write_text(
                'patch.dict("os.environ", {}, clear=True)\n'
                'patch.dict(os.environ, MONITOR_MODE="test")\n', encoding="utf-8"
            )
            scan = diag.scan_test_env_pollution_candidates(tests, repo_root=root)
        self.assertEqual(set(scan["files_before_privacy_guard"]), {"tests/test_before.py"})
        kinds = {item["kind"] for item in scan["candidates"]}
        self.assertIn("patch_dict_clear_true", kinds)
        self.assertIn("patch_dict_clear_false", kinds)

    def test_regression_modules_no_longer_clear_process_environment(self) -> None:
        scan = diag.scan_test_env_pollution_candidates(ROOT / "tests", repo_root=ROOT)
        for name in ("fund_review", "monitor", "paper_daily"):
            self.assertNotIn(f"tests/test_{name}.py", scan["files_before_privacy_guard"])

    def test_demo_twice_leaves_host_env_git_config_and_workspace_unchanged(self) -> None:
        env_before = _env_fingerprint()
        git_cfg_before = subprocess.run(
            ["git", "config", "--list", "--local"],
            cwd=str(ROOT),
            env=_clean_env(),
            capture_output=True,
            text=True,
            check=False,
        )
        tracked_diff_before = subprocess.run(
            ["git", "diff", "--name-status"],
            cwd=str(ROOT),
            env=_clean_env(),
            capture_output=True,
            text=True,
            check=False,
        )

        out_1 = self.work / "demo_run_1"
        out_2 = self.work / "demo_run_2"
        tmp_parent = self.work / "demo_tmp"
        tmp_parent.mkdir()

        for out_dir in (out_1, out_2):
            proc = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "tools.check_regression_env",
                    "--demo",
                    "--out-dir",
                    str(out_dir),
                    "--tmp-dir",
                    str(tmp_parent),
                ],
                cwd=str(ROOT),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=f"CLI failed with rc={proc.returncode}")
            self.assertTrue((out_dir / "git_preflight.json").is_file())
            self.assertTrue((out_dir / "review.md").is_file())
            # Ensure demo tokens never leak into CLI stdout/stderr or artifacts
            demo_tokens = diag._generate_synthetic_demo_tokens()
            bundle_text = (
                proc.stdout
                + "\n"
                + proc.stderr
                + "\n"
                + (out_dir / "git_preflight.json").read_text(encoding="utf-8")
                + "\n"
                + (out_dir / "review.md").read_text(encoding="utf-8")
            )
            for tok in demo_tokens:
                self.assertNotIn(tok, bundle_text)

        r1 = json.loads((out_1 / "git_preflight.json").read_text(encoding="utf-8"))
        r2 = json.loads((out_2 / "git_preflight.json").read_text(encoding="utf-8"))
        self.assertEqual(r1["scenarios"], r2["scenarios"])
        self.assertEqual(r1["pollution_candidates"], r2["pollution_candidates"])
        self.assertEqual(r1["windows_empty_env_repro"], r2["windows_empty_env_repro"])
        expected_statuses = {
            "normal_git_passed": diag.PRIVACY_STATUS_PASSED,
            "empty_config_value_ok": diag.PRIVACY_STATUS_PASSED,
            "missing_config_value": diag.GIT_STATUS_CONFIG_MISSING_VALUE,
            "git_unavailable": diag.GIT_STATUS_UNAVAILABLE,
            "not_a_git_repo": diag.GIT_STATUS_NOT_REPO,
            "privacy_not_executed": diag.PRIVACY_STATUS_NOT_EXECUTED,
            "personal_path_blocked": diag.PRIVACY_STATUS_NOT_EXECUTED,
            "baseline_only_still_fails_repo": diag.PRIVACY_STATUS_HIT,
            "attribution_mixed_hits": diag.PRIVACY_STATUS_HIT,
        }
        for name, expected in expected_statuses.items():
            self.assertEqual(r1["scenarios"][name]["overall_status"], expected, msg=f"scenario={name}")
        self.assertEqual(list(tmp_parent.iterdir()), [])

        # Verify host environment, local git config, and tracked diff are untouched
        self.assertEqual(_env_fingerprint(), env_before)
        git_cfg_after = subprocess.run(
            ["git", "config", "--list", "--local"],
            cwd=str(ROOT),
            env=_clean_env(),
            capture_output=True,
            text=True,
            check=False,
        )
        tracked_diff_after = subprocess.run(
            ["git", "diff", "--name-status"],
            cwd=str(ROOT),
            env=_clean_env(),
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(git_cfg_after.stdout, git_cfg_before.stdout)
        self.assertEqual(tracked_diff_after.stdout, tracked_diff_before.stdout)


if __name__ == "__main__":
    unittest.main()

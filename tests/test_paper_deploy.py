"""Paper forward systemd schedules and isolated Linux publisher checks."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest


DEPLOY = Path(__file__).resolve().parents[1] / "deploy"
RUNNER = DEPLOY / "run_paper_forward.sh"


class PaperTimerTests(unittest.TestCase):
    def test_linux_line_endings(self):
        for path in [RUNNER, *DEPLOY.glob("guanchao-paper-forward*.timer")]:
            self.assertNotIn(b"\r", path.read_bytes(), path.name)

    def test_weekday_triggers_in_shanghai(self):
        expected = {
            "guanchao-paper-forward.timer": [
                "08:45", "09:05", "09:10",
                *(f"{m // 60:02}:{m % 60:02}" for m in range(21 * 60 + 10, 23 * 60 + 11, 10)),
            ],
            "guanchao-paper-forward-watchdog.timer": ["08:50", "09:15", "21:35", "23:15"],
        }
        for name, times in expected.items():
            actual = []
            for line in (DEPLOY / name).read_text(encoding="utf-8").splitlines():
                if line.startswith("OnCalendar="):
                    match = re.fullmatch(
                        r"OnCalendar=Mon\.\.Fri \*-\*-\* (\d\d):(\d\d(?:,\d\d)*):00 Asia/Shanghai", line
                    )
                    self.assertIsNotNone(match, line)
                    hour, minutes = match.groups()
                    actual.extend(f"{hour}:{minute}" for minute in minutes.split(","))
            self.assertCountEqual(actual, times, name)


@unittest.skipUnless(sys.platform == "linux", "Run Bash publisher tests under Linux or WSL")
class PaperPublishTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.state = self.root / "state/paper-forward.json"
        self.site = self.root / "site/paper-forward.json"
        self.state.parent.mkdir()
        self.site.parent.mkdir()
        self.site.write_text('{"state":"complete","snapshot":"old"}')
        script = RUNNER.read_text(encoding="utf-8")
        script = script.replace("/home/ubuntu/guanchao-paper-forward", str(self.root))
        script = script.replace("/var/www/guanchao", str(self.site.parent))
        self.script = self.root / RUNNER.name
        self.script.write_text(script, encoding="utf-8")

        # No real Docker daemon, sudo, or site. Only install/mv in the temporary tree.
        for name, stub in {
            "docker": """
                echo "$@" > docker.args
                if [[ -n "$PAYLOAD" ]]; then
                    echo "$PAYLOAD" > new.json
                    mv new.json state/paper-forward.json
                fi
                exit "$WORKER_EXIT"
            """,
            "sudo": """
                [[ "$1" == -n ]]
                shift
                echo "$@" >> sudo.args
                [[ "$FAULT" != "$1" ]] || exit 10
                "$@"
                if [[ "$FAULT" == mismatch && "$1" == mv ]]; then
                    echo '{}' > site/paper-forward.json
                fi
            """,
        }.items():
            tool = self.root / name
            tool.write_text("#!/bin/bash\nset -eu\n" + stub)
            tool.chmod(0o700)

    def run_publisher(self, command="daily", *, payload='{"state":"complete"}', rc=0, fault=""):
        return subprocess.run(
            ["bash", str(self.script), command],
            cwd=self.root,
            env={
                "PATH": f"{self.root}:{os.environ['PATH']}",
                "PAYLOAD": payload,
                "WORKER_EXIT": str(rc),
                "FAULT": fault,
            },
            text=True, capture_output=True, timeout=20,
        )

    def test_successfully_installs_and_checks_public_file(self):
        result = self.run_publisher()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.site.read_bytes(), self.state.read_bytes())
        self.assertEqual(self.site.stat().st_mode & 0o777, 0o644)
        self.assertNotIn("/pf/public", (self.root / "docker.args").read_text())

    def test_install_or_rename_failure_keeps_previous_snapshot(self):
        old = self.site.read_bytes()
        for fault in ("install", "mv"):
            with self.subTest(fault=fault):
                result = self.run_publisher(fault=fault)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("publication or site verification failed", result.stdout)
                self.assertEqual(self.site.read_bytes(), old)
                self.assertEqual(list(self.site.parent.iterdir()), [self.site])

    def test_missing_site_or_mismatched_readback_fails(self):
        self.assertNotEqual(self.run_publisher(fault="mismatch").returncode, 0)
        self.site.unlink()
        self.site.parent.rmdir()
        self.assertNotEqual(self.run_publisher().returncode, 0)

    def test_missing_unchanged_or_corrupt_output_is_not_published(self):
        old = self.site.read_bytes()
        self.assertNotEqual(self.run_publisher(payload="").returncode, 0)
        self.state.write_text('{"state":"complete"}')
        for payload in ("", "invalid JSON"):
            self.assertNotEqual(self.run_publisher(payload=payload).returncode, 0)
        self.assertEqual(self.site.read_bytes(), old)

    def test_worker_exit_status_and_stale_fallback_survive_logging(self):
        for rc, state in ((75, "waiting"), (78, "blocked"), (42, "error")):
            with self.subTest(rc=rc):
                self.state.write_text('{"state":"complete","published_at":"previous"}')
                self.assertEqual(self.run_publisher(payload="", rc=rc).returncode, rc)
                actual = json.loads(self.site.read_text())
                self.assertEqual(actual["state"], state)
                self.assertTrue(actual["stale"])
                self.assertEqual(actual["last_complete_published_at"], "previous")

    def test_healthy_watchdog_checks_real_site_without_republishing_staging(self):
        self.state.write_text('{"state":"waiting"}')
        old = self.site.read_bytes()
        result = self.run_publisher("watchdog", payload="")
        self.assertEqual(result.returncode, 0, result.stdout)
        args = (self.root / "docker.args").read_text()
        self.assertIn(f"--mount type=bind,src={self.site.parent},dst=/pf/public,readonly", args)
        self.assertIn("--published-json /pf/public/paper-forward.json", args)
        self.assertIn("--json-out /pf/state/paper-forward.json", args)
        self.assertEqual(self.site.read_bytes(), old)
        self.assertFalse((self.root / "sudo.args").exists())
        self.site.unlink()
        self.assertNotEqual(self.run_publisher("watchdog", payload="").returncode, 0)

    def test_watchdog_publishes_new_warning_or_recovery(self):
        for rc, state in ((75, "waiting"), (78, "blocked"), (0, "complete")):
            payload = {"state": state, "stale": bool(rc), "issues": ["test"] if rc else []}
            result = self.run_publisher("watchdog", rc=rc, payload=json.dumps(payload))
            self.assertEqual(result.returncode, rc, result.stdout)
            self.assertEqual(json.loads(self.site.read_text()), payload)

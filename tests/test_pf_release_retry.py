"""No exchange, Docker, production state or service manager required."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone

from deploy import pf_release_retry as retry


DEPLOY = Path(__file__).resolve().parents[1] / "deploy"


def release_pair(due="2026-12-28", nxt="2026-12-29"):
    at = due + "T23:15:03+08:00"
    release = dict(state="ok", day=due, time=due + "T23:39:14.571156+08:00")
    reports = {
        key: dict(batch_id=key, due_day=due, next_plan_day=nxt, status="waiting", exit_code=75, checked_at=at,
                  expected_count=count, settled_count=0, extra_keys=[],
                  issues=[{"code": "data_fetch_failed"}, {"code": "stale_settlement"}])
        for key, count in [("original", 15), ("comparison", 25)]
    }
    paper = dict(primary_batch_id="original", state="waiting", integrity_state="waiting", stale=True,
                 due_day=due, next_plan_day=nxt, published_at=at, expected_count=40, settled_count=0,
                 batch_reports=reports, issues=[i for r in reports.values() for i in r["issues"]])
    return release, paper


class ReleaseRetryTests(unittest.TestCase):
    def setUp(self):
        self.release, self.paper = release_pair()
        self.now = datetime(2026, 12, 28, 23, 40, tzinfo=retry.CN)

    def test_both_batches_agree_and_data_error_present(self):
        self.assertTrue(retry.eligible(self.release, self.paper, self.now))
        for fields in [
            dict(status="blocked", exit_code=78), dict(status="not_due"), dict(exit_code=1),
            dict(extra_keys=["unexpected"]), dict(batch_id="different"), dict(due_day="2026-12-25"),
            dict(next_plan_day="2026-12-30"), dict(settled_count=1), dict(expected_count=24),
            dict(issues=[{"code": "stale_settlement"}]),
            dict(issues=[{"code": "data_fetch_failed"}, {"code": "missing_plan"}]),
        ]:
            with self.subTest(fields=fields):
                release, paper = release_pair()
                paper["batch_reports"]["comparison"].update(fields)
                self.assertFalse(retry.eligible(release, paper, self.now))
        self.paper["batch_reports"].pop("comparison")
        self.assertFalse(retry.eligible(self.release, self.paper, self.now))

    def test_ineligible_release_and_terminal_states(self):
        for fields in [
            dict(state="blocked"), dict(pending=True), dict(error="UnitsPending"),
            dict(day="2026-12-25"), dict(time="2026-12-28T14:50:00+08:00"),
            dict(time="2026-12-29T07:30:00+08:00"),
        ]:
            self.assertFalse(retry.eligible({**self.release, **fields}, self.paper, self.now))
        for fields in [
            dict(state="complete"), dict(integrity_state="blocked"), dict(stale=False),
            dict(issues=[{"code": "forward_break"}]),
        ]:
            self.assertFalse(retry.eligible(self.release, {**self.paper, **fields}, self.now))
        with self.assertRaises(ValueError):
            retry.eligible({**self.release, "time": "2026-12-28T23:36:00"}, self.paper, self.now)

    def test_old_snapshot_published_after_concurrent_refresh(self):
        self.paper["published_at"] = "2026-12-28T23:39:59+08:00"
        self.assertTrue(retry.eligible(self.release, self.paper, self.now))
        self.paper["batch_reports"]["original"]["checked_at"] = "2026-12-25T23:15:03+08:00"
        self.assertFalse(retry.eligible(self.release, self.paper, self.now))

    def test_deadline_uses_official_next_session_in_beijing(self):
        for nxt in ("2026-12-29", "2027-01-04"):
            due = "2026-12-28" if nxt.startswith("2026") else "2026-12-31"
            release, paper = release_pair(due, nxt)
            for clock, expected in [("09:09:59", True), ("09:10:00", False), ("09:25:00", False)]:
                now = datetime.fromisoformat(nxt + "T" + clock + "+08:00").astimezone(timezone.utc)
                self.assertEqual(retry.eligible(release, paper, now), expected)
        self.assertTrue(retry.eligible(release, paper, datetime(2027, 1, 2, 10, tzinfo=retry.CN)))

    def test_pending_or_site_mismatch_skips_then_claim_only_once(self):
        with tempfile.TemporaryDirectory() as folder:
            worker = Path(folder) / "guanchao-worker"
            worker.mkdir()
            base = Path(folder) / "guanchao-paper-forward"
            (base / "state").mkdir(parents=True)
            status = worker / "status.json"
            status.write_text(json.dumps(self.release))
            data = json.dumps(self.paper).encode()
            (base / "state/paper-forward.json").write_bytes(data)
            site = Path(folder) / "public.json"
            site.write_bytes(b"{}")
            self.assertFalse(retry.claim(base, site, self.now))
            site.write_bytes(data)
            (worker / "pending").touch()
            self.assertFalse(retry.claim(base, site, self.now))
            (worker / "pending").unlink()
            self.assertTrue(retry.claim(base, site, self.now))
            self.assertFalse(retry.claim(base, site, self.now))
            status.write_text(json.dumps({**self.release, "time": "2026-12-28T23:39:51+08:00"}))
            self.assertTrue(retry.claim(base, site, self.now))
            self.assertEqual(site.read_bytes(), data)
            self.assertEqual((base / "state/paper-forward.json").read_bytes(), data)


@unittest.skipUnless(sys.platform == "linux", "Bash + flock integration on Linux")
class RetryRunnerTests(unittest.TestCase):
    def test_guard_under_lock_then_ordinary_daily_with_optional_channel(self):
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            (base / "site").mkdir()
            runner = (DEPLOY / "run_paper_forward.sh").read_text()
            runner = runner.replace("/home/ubuntu/guanchao-paper-forward", folder)
            runner = runner.replace("/home/ubuntu/guanchao-worker", folder)
            runner = runner.replace("/var/www/guanchao", str(base / "site"))
            (base / "run.sh").write_text(runner)
            (base / "pf_release_retry.py").write_text(
                "import fcntl, os\n"
                "try: fcntl.flock(open('state/publish.lock'), fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
                "except BlockingIOError: raise SystemExit(int(os.environ['GUARD']))\n"
                "raise SystemExit(42)\n"
            )
            for name, source in [
                ("sudo", '[[ "$1" == -n ]] && shift\n"$@"'),
                ("docker", 'echo "$@" > docker.args\necho "{}" > new.json\nmv new.json state/paper-forward.json'),
            ]:
                tool = base / name
                tool.write_text("#!/bin/bash\nset -eu\n" + source)
                tool.chmod(0o700)

            def run(command, code=42):
                return subprocess.run(["bash", "run.sh", command], cwd=base, timeout=20,
                                     capture_output=True, env={"GUARD":str(code), "PATH":folder+":"+os.environ["PATH"]})

            self.assertEqual(run("after-refresh", 3).returncode, 0)
            self.assertEqual(run("after-refresh", 1).returncode, 1)
            self.assertFalse((base / "docker.args").exists())
            self.assertFalse((base / "site/paper-forward.json").exists())
            self.assertEqual(run("daily").returncode, 0)
            self.assertNotIn("daily-channel", (base / "docker.args").read_text())
            (base / "daily-channel").symlink_to(base / "state", target_is_directory=True)
            self.assertEqual(run("daily").returncode, 0)
            self.assertNotIn("daily-channel", (base / "docker.args").read_text())
            (base / "daily-channel").unlink()
            (base / "daily-channel").mkdir()
            self.assertEqual(run("after-refresh", 0).returncode, 0)
            args = (base / "docker.args").read_text()
            self.assertIn("tools.paper_forward daily", args)
            self.assertIn("--sync-csi300-tr", args)
            self.assertIn("dst=/pf/daily-channel,readonly", args)
            self.assertIn("PF_DAILY_CHANNEL=/pf/daily-channel/daily.json", args)
            self.assertEqual(run("watchdog").returncode, 0)
            self.assertNotIn("daily-channel", (base / "docker.args").read_text())

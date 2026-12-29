"""Offline backup tests. No SSH credentials, network access or live ledger."""

import hashlib
import io
import json
import shlex
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from pathlib import Path
from unittest.mock import MagicMock, patch

from tools import check_validation_bundle as bundle
from tools import pull_paper_forward as backup


class PaperBackupTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / "source.sqlite"
        self.dest = self.root / "day" / "paper_forward.sqlite"
        with closing(sqlite3.connect(self.source)) as db, db:
            for table in ("forward_states", "forward_plans", "forward_settlements"):
                db.execute(f"CREATE TABLE {table} (id INTEGER)")
            db.execute("INSERT INTO forward_states VALUES (1)")
        backup.sqlite_consistent_backup(self.source, self.dest)
        self.old = self.dest.read_bytes()
        with closing(sqlite3.connect(self.source)) as db, db:
            db.execute("INSERT INTO forward_plans VALUES (1)")

    def assert_preserved(self):
        self.assertEqual(self.dest.read_bytes(), self.old)
        self.assertEqual(list(self.dest.parent.iterdir()), [self.dest])

    def test_local_verification_precedes_replace_and_cleans_unique_candidates(self):
        with patch.object(backup, "verify_backup_restore", side_effect=RuntimeError("restore")) as verify:
            for _ in range(2):
                with self.assertRaisesRegex(RuntimeError, "restore"):
                    backup.sqlite_consistent_backup(self.source, self.dest)
                self.assert_preserved()
        candidates = [call.args[0] for call in verify.call_args_list]
        self.assertEqual(len(set(candidates)), 2)
        self.assertNotIn(self.dest, candidates)
        with self.assertRaises(ValueError):
            backup.sqlite_consistent_backup(self.source, self.source)

    def test_local_replace_failure_preserves_old_database(self):
        with patch.object(Path, "replace", side_effect=PermissionError):
            with self.assertRaises(PermissionError):
                backup.sqlite_consistent_backup(self.source, self.dest)
        self.assert_preserved()

    def test_remote_python_uses_exclusive_creation_and_copies_live_wal(self):
        candidate = self.root / "candidate.sqlite"
        args = [sys.executable, "-c", backup._REMOTE_BACKUP, self.source.name, candidate.name]
        with closing(sqlite3.connect(self.source)) as db:
            db.execute("PRAGMA journal_mode=WAL")
            with db:
                db.execute("INSERT INTO forward_settlements VALUES (1)")
            result = subprocess.run(args, cwd=self.root, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(backup.verify_backup_restore(candidate)["settlements"], 1)
        original = candidate.read_bytes()
        self.assertNotEqual(subprocess.run(args, cwd=self.root, capture_output=True).returncode, 0)
        self.assertEqual(candidate.read_bytes(), original)

    def fake_ssh(self, fault=None):
        ssh = MagicMock()

        def execute(command, timeout):
            args = shlex.split(command)
            stdout = MagicMock()
            failure = "backup" if args[0] == "python3" else "cleanup"
            stdout.channel.recv_exit_status.return_value = int(fault == failure)
            return None, stdout, io.BytesIO(b"simulated failure")

        def get(remote, local):
            path = Path(local)
            self.assertNotEqual(path, self.dest)
            self.assertEqual(self.old, self.dest.read_bytes())
            if remote.endswith(".sqlite"):
                path.write_bytes(b"partial")
                if fault == "transfer":
                    raise ConnectionError("transfer interrupted")
                if fault != "corrupt":
                    path.write_bytes(self.source.read_bytes())
            elif fault == "log":
                path.write_bytes(b"partial")
                raise ConnectionError("optional file interrupted")
            else:
                raise FileNotFoundError(remote)

        ssh.exec_command.side_effect = execute
        ssh.open_sftp.return_value.__enter__.return_value.get.side_effect = get
        return ssh

    def assert_cleanup_attempted(self, ssh):
        create, cleanup = [shlex.split(c.args[0]) for c in ssh.exec_command.call_args_list]
        self.assertEqual(create[:2], ["python3", "-c"])
        self.assertTrue(create[-1].startswith("/tmp/pf-consistent-"))
        self.assertEqual(cleanup[:4], ["rm", "-f", "--", create[-1]])
        return create[-1]

    def test_pull_failures_leave_verified_backup_and_clean_staging(self):
        for fault, error in (("backup", RuntimeError), ("transfer", ConnectionError),
                             ("corrupt", sqlite3.DatabaseError), ("cleanup", RuntimeError),
                             ("log", ConnectionError)):
            with self.subTest(fault=fault):
                ssh = self.fake_ssh(fault)
                with self.assertRaises(error):
                    backup.pull_backup(ssh, self.dest.parent)
                self.assert_cleanup_attempted(ssh)
                self.assert_preserved()

    def validation_remote(self, directory, *, change=None, missing=None):
        ssh = self.fake_ssh()
        counts = {}

        def get(remote, local):
            name = bundle.LEDGER_FILENAME if remote.endswith(".sqlite") else Path(remote).name
            self.assertIn(name, bundle.SNAPSHOT_FILES)  # No logs or credentials.
            counts[name] = counts.get(name, 0) + 1
            if name == missing and counts[name] == 2:
                raise FileNotFoundError(name)
            data = (directory / name).read_bytes()
            if name == change and counts[name] == 2:
                data += b" "
            Path(local).write_bytes(data)

        ssh.open_sftp.return_value.__enter__.return_value.get.side_effect = get
        return ssh

    def test_strict_pull_does_not_merge_missing_or_concurrently_updated_files(self):
        remote = self.root / "remote"
        bundle.build_synthetic_snapshot_bundle(remote, days=1)
        for name in (bundle.SITE_JSON_FILENAME, bundle.BENCHMARK_FILENAME):
            previous = self.dest.parent / name
            previous.write_bytes(b"old")
            for failure in ("change", "missing"):
                with self.subTest(name=name, failure=failure):
                    ssh = self.validation_remote(remote, **{failure: name})
                    with self.assertRaisesRegex(ValueError, "变化或缺失"), redirect_stdout(io.StringIO()):
                        backup.pull_validation_snapshot(ssh, self.dest.parent)
                    self.assert_cleanup_attempted(ssh)
                    self.assertEqual(previous.read_bytes(), b"old")
                    self.assertEqual(self.dest.read_bytes(), self.old)
                    self.assertFalse(any(p.is_dir() for p in self.dest.parent.iterdir()))

    def test_strict_pull_refuses_simulated_data_before_publication(self):
        remote = self.root / "remote"
        bundle.build_synthetic_snapshot_bundle(remote, days=5)
        ssh = self.validation_remote(remote)
        with self.assertRaisesRegex(ValueError, "真实副本联验未通过"), redirect_stdout(io.StringIO()):
            backup.pull_validation_snapshot(ssh, self.dest.parent)
        self.assert_cleanup_attempted(ssh)
        self.assert_preserved()

    def test_strict_publication_is_isolated_and_no_partial_on_rename_failure(self):
        remote = self.root / "remote"
        bundle.build_synthetic_snapshot_bundle(remote, days=1)
        # Stub the external validation decision to exercise only the publication boundary.
        def accepted(candidate, scratch, *, requested_mode):
            self.assertEqual(requested_mode, "readonly_local")
            self.assertNotIn(candidate, scratch.parents)
            files = {}
            for name in bundle.SNAPSHOT_FILES:
                digest = hashlib.sha256((candidate / name).read_bytes()).hexdigest()
                files[name] = {"unchanged": True, "sha256_before": digest, "sha256_after": digest}
            return {"ok": True, "status": "passed", "mode": requested_mode, "inputs": files,
                    "summary": {"batch_id": bundle.TARGET_BATCH_ID, "benchmark_available": True},
                    "checked_at": "2026-12-30T02:20:00+08:00"}

        def pull():
            return backup.pull_validation_snapshot(self.validation_remote(remote), self.dest.parent)

        with patch.object(bundle, "check_validation_bundle", side_effect=accepted), redirect_stdout(io.StringIO()):
            one, two = pull(), pull()
            with patch.object(Path, "rename", side_effect=OSError("rename failed")), self.assertRaises(OSError):
                pull()
        self.assertNotEqual(one, two)
        self.assertEqual(set(self.dest.parent.iterdir()), {self.dest, one, two})
        for target in (one, two):
            self.assertEqual({p.name for p in target.iterdir()}, {*bundle.SNAPSHOT_FILES, bundle.RECEIPT_FILENAME})
            receipt = json.loads((target / bundle.RECEIPT_FILENAME).read_text(encoding="utf-8"))
            for name in bundle.SNAPSHOT_FILES:
                self.assertEqual(receipt["sha256"][name], hashlib.sha256((target / name).read_bytes()).hexdigest())
        self.assertEqual(self.dest.read_bytes(), self.old)

    def test_same_day_pulls_use_unique_paths_and_only_publish_verified_data(self):
        remote_paths = set()
        local_paths = set()
        for _ in range(2):
            ssh = self.fake_ssh()
            with redirect_stdout(io.StringIO()):
                info = backup.pull_backup(ssh, self.dest.parent)
            remote_paths.add(self.assert_cleanup_attempted(ssh))
            sftp = ssh.open_sftp.return_value.__enter__.return_value
            local_paths.add(sftp.get.call_args_list[0].args[1])
            self.assertEqual(info["plans"], 1)
            self.assertEqual(info, backup.verify_backup_restore(self.dest))
            self.assertEqual(list(self.dest.parent.iterdir()), [self.dest])
            self.old = self.dest.read_bytes()
        self.assertEqual(len(remote_paths), 2)
        self.assertEqual(len(local_paths), 2)

    def test_cache_is_saved_with_ledger_and_bad_index_does_not_replace_it(self):
        from tools import paper_forward_benchmark as tr
        path = self.dest.with_suffix(".H00300.json")

        def fetch(code):
            ssh = self.fake_ssh()
            sftp = ssh.open_sftp.return_value.__enter__.return_value
            original = sftp.get.side_effect

            def get(remote, local):
                if remote.endswith(".H00300.json"):
                    Path(local).write_text(json.dumps({
                        "source": tr.URL, "name": tr.NAME, "code": code, "closes": {"2026-12-25": 100.}
                    }), encoding="utf-8")
                else:
                    original(remote, local)

            sftp.get.side_effect = get
            with redirect_stdout(io.StringIO()):
                backup.pull_backup(ssh, self.dest.parent)

        fetch("H00300")
        self.assertEqual(tr.read_cache(path), {"2026-12-25": 100.})
        self.old = self.dest.read_bytes()
        snapshot = (self.dest.read_bytes(), path.read_bytes())
        with self.assertRaises(ValueError):
            fetch("000300")
        self.assertEqual(snapshot, (self.dest.read_bytes(), path.read_bytes()))

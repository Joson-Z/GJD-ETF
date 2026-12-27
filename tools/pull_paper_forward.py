"""Read-only consistent backup helper: SQLite Online Backup API + restore verification."""
from __future__ import annotations

import hashlib
import re
import shlex
import sqlite3
import tempfile
import uuid
from contextlib import closing
from datetime import date
from pathlib import Path

from tools.paths import ROOT

REMOTE_BASE = "/home/ubuntu/guanchao-paper-forward"
BACKUP_ROOT = ROOT / "data/paper-forward-backups"


def sqlite_consistent_backup(src_db: Path, dst_db: Path) -> dict[str, object]:
    """Create a transactionally consistent SQLite backup using Online Backup API and verify restore."""
    if not src_db.is_file():
        raise FileNotFoundError(f"源台账库不存在: {src_db}")
    dst_db.parent.mkdir(parents=True, exist_ok=True)
    if dst_db.exists() and src_db.samefile(dst_db):
        raise ValueError("备份不能覆盖源台账库")
    # A private directory also contains any SQLite sidecars, on the destination filesystem.
    with tempfile.TemporaryDirectory(dir=dst_db.parent, prefix=".pf-backup-") as tmp:
        tmp_path = Path(tmp) / dst_db.name
        with closing(sqlite3.connect(src_db.resolve().as_uri() + "?mode=ro", uri=True, timeout=30.0)) as src:
            with closing(sqlite3.connect(tmp_path)) as dst:
                src.backup(dst)
                dst.execute("PRAGMA journal_mode=DELETE")
        info = verify_backup_restore(tmp_path)
        tmp_path.replace(dst_db)
        return info


def verify_backup_restore(backup_db: Path) -> dict[str, object]:
    """Verify backup integrity via PRAGMA integrity_check and a test restore into a temp SQLite file."""
    with closing(sqlite3.connect(backup_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        chk = str(db.execute("PRAGMA integrity_check").fetchone()[0])
        if chk != "ok":
            raise RuntimeError(f"备份库校验失败: {chk}")
        plans = int(db.execute("SELECT COUNT(*) FROM forward_plans").fetchone()[0])
        settles = int(db.execute("SELECT COUNT(*) FROM forward_settlements").fetchone()[0])
        states = int(db.execute("SELECT COUNT(*) FROM forward_states").fetchone()[0])

    # Verify full restore round-trip into an isolated temporary file
    with tempfile.TemporaryDirectory() as tmp_dir:
        restored = Path(tmp_dir) / "restored.sqlite"
        with closing(sqlite3.connect(backup_db.resolve().as_uri() + "?mode=ro", uri=True)) as src:
            with closing(sqlite3.connect(restored)) as dst:
                src.backup(dst)
        with closing(sqlite3.connect(restored.resolve().as_uri() + "?mode=ro", uri=True)) as rdb:
            rchk = str(rdb.execute("PRAGMA integrity_check").fetchone()[0])
            r_plans = int(rdb.execute("SELECT COUNT(*) FROM forward_plans").fetchone()[0])
            r_settles = int(rdb.execute("SELECT COUNT(*) FROM forward_settlements").fetchone()[0])
            r_states = int(rdb.execute("SELECT COUNT(*) FROM forward_states").fetchone()[0])
            if rchk != "ok" or (r_plans, r_settles, r_states) != (plans, settles, states):
                raise RuntimeError("备份恢复验证不一致")

    return {
        "integrity_check": chk,
        "states": states,
        "plans": plans,
        "settlements": settles,
        "sha256": hashlib.sha256(backup_db.read_bytes()).hexdigest()[:12],
    }


_REMOTE_BACKUP = """\
import os, sqlite3, sys
from contextlib import closing
src_path, tmp_path = sys.argv[1:]
os.close(os.open(tmp_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
with closing(sqlite3.connect('file:' + src_path + '?mode=ro', uri=True, timeout=30)) as src:
    with closing(sqlite3.connect(tmp_path)) as dst:
        src.backup(dst)
        dst.execute("PRAGMA journal_mode=DELETE")
"""


def _remote_checked(ssh, command: str, timeout: int, action: str) -> None:
    _, stdout, stderr = ssh.exec_command(command, timeout=timeout)
    status = stdout.channel.recv_exit_status()
    if status != 0:
        message = stderr.read().decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"远端 SQLite {action}失败(rc={status}): {message}")


def pull_backup(ssh, dest: Path) -> dict[str, object]:
    """Stage a unique snapshot per pull. Commit the verified database last."""
    dest.mkdir(parents=True, exist_ok=True)
    remote_db = f"{REMOTE_BASE}/state/paper_forward.sqlite"
    remote_tmp = f"/tmp/pf-consistent-{uuid.uuid4().hex}.sqlite"
    command = shlex.join(["python3", "-c", _REMOTE_BACKUP, remote_db, remote_tmp])
    with tempfile.TemporaryDirectory(dir=dest, prefix=".pf-pull-") as tmp:
        staged_db = Path(tmp) / "paper_forward.sqlite"
        extras = []
        with ssh.open_sftp() as sftp:
            try:
                _remote_checked(ssh, command, 30, "一致性备份")
                sftp.get(remote_tmp, str(staged_db))
            finally:
                files = [remote_tmp + suffix for suffix in ("", "-journal", "-wal", "-shm")]
                _remote_checked(ssh, shlex.join(["rm", "-f", "--", *files]), 10, "临时文件清理")
            info = verify_backup_restore(staged_db)
            for rel in ("state/paper-forward.json", "logs/paper_forward.log", "state/paper_forward.H00300.json"):
                staged = Path(tmp) / Path(rel).name
                try:
                    sftp.get(f"{REMOTE_BASE}/{rel}", str(staged))
                except FileNotFoundError:
                    print(f"SKIP {rel} (not found)")
                    continue
                if rel.endswith(".H00300.json"):
                    from tools.paper_forward_benchmark import read_cache
                    read_cache(staged)
                extras.append(staged)

        for staged in extras:
            digest = hashlib.sha256(staged.read_bytes()).hexdigest()[:12]
            size = staged.stat().st_size
            staged.replace(dest / staged.name)
            print(f"OK {staged.name} ({size} bytes, sha256={digest})")
        size = staged_db.stat().st_size
        staged_db.replace(dest / staged_db.name)
        print(f"OK {staged_db.name} ({size} bytes)")
        return info


def main() -> int:
    import paramiko

    deploy_file = ROOT / "data/deploy_upgrade.py"
    host = re.search(r"^HOST = '([^']+)'", deploy_file.read_text("utf8"), re.M)[1]
    key_path = Path.home() / "Downloads/gongsimiyao.pem"
    dest = BACKUP_ROOT / date.today().isoformat()

    with paramiko.SSHClient() as ssh:
        ssh.load_system_host_keys()
        ssh.connect(
            host,
            username="ubuntu",
            key_filename=str(key_path),
            timeout=20,
            allow_agent=False,
            look_for_keys=False,
        )
        info = pull_backup(ssh, dest)
    print(
        f"integrity_check={info['integrity_check']} states={info['states']} "
        f"plans={info['plans']} settlements={info['settlements']} sha256={info['sha256']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

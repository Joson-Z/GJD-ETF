"""Read-only consistent backup helper: SQLite Online Backup API + restore verification."""
from __future__ import annotations

import hashlib
import re
import sqlite3
import tempfile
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
    tmp_path = dst_db.with_suffix(dst_db.suffix + ".tmp")
    if tmp_path.exists():
        tmp_path.unlink()
    try:
        with closing(sqlite3.connect(src_db.resolve().as_uri() + "?mode=ro", uri=True, timeout=30.0)) as src:
            with closing(sqlite3.connect(tmp_path)) as dst:
                src.backup(dst)
        tmp_path.replace(dst_db)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise
    return verify_backup_restore(dst_db)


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
            if rchk != "ok" or r_plans != plans or r_settles != settles:
                raise RuntimeError("备份恢复验证不一致")

    return {
        "integrity_check": chk,
        "states": states,
        "plans": plans,
        "settlements": settles,
        "sha256": hashlib.sha256(backup_db.read_bytes()).hexdigest()[:12],
    }


def main() -> int:
    import paramiko

    deploy_file = ROOT / "data/deploy_upgrade.py"
    host = re.search(r"^HOST = '([^']+)'", deploy_file.read_text("utf8"), re.M)[1]
    key_path = Path.home() / "Downloads/gongsimiyao.pem"
    dest = BACKUP_ROOT / date.today().isoformat()
    dest.mkdir(parents=True, exist_ok=True)

    remote_db = f"{REMOTE_BASE}/state/paper_forward.sqlite"
    remote_tmp = f"/tmp/pf-consistent-{date.today().isoformat()}.sqlite"
    remote_backup_cmd = (
        "python3 -c \"import sqlite3, os; "
        f"src=sqlite3.connect('file:{remote_db}?mode=ro', uri=True, timeout=30); "
        f"dst=sqlite3.connect('{remote_tmp}'); "
        "src.backup(dst); dst.close(); src.close(); "
        f"os.chmod('{remote_tmp}', 0o600)\""
    )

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
        _stdin, stdout, stderr = ssh.exec_command(remote_backup_cmd, timeout=30)
        exit_status = stdout.channel.recv_exit_status()
        if exit_status != 0:
            err_msg = stderr.read().decode("utf-8", errors="replace").strip()
            raise RuntimeError(f"远端 SQLite 一致性备份失败(rc={exit_status}): {err_msg}")
        try:
            with ssh.open_sftp() as sftp:
                lp_db = dest / "paper_forward.sqlite"
                sftp.get(remote_tmp, str(lp_db))
                print(f"OK paper_forward.sqlite ({lp_db.stat().st_size} bytes)")
                for remote_rel, local_name in (
                    ("state/paper-forward.json", "paper-forward.json"),
                    ("logs/paper_forward.log", "paper_forward.log"),
                ):
                    rp = f"{REMOTE_BASE}/{remote_rel}"
                    lp = dest / local_name
                    try:
                        sftp.get(rp, str(lp))
                        digest = hashlib.sha256(lp.read_bytes()).hexdigest()[:12]
                        print(f"OK {local_name} ({lp.stat().st_size} bytes, sha256={digest})")
                    except FileNotFoundError:
                        print(f"SKIP {remote_rel} (not found)")
        finally:
            ssh.exec_command(f"rm -f {remote_tmp}", timeout=10)

    db_path = dest / "paper_forward.sqlite"
    if db_path.is_file():
        info = verify_backup_restore(db_path)
        print(
            f"integrity_check={info['integrity_check']} states={info['states']} "
            f"plans={info['plans']} settlements={info['settlements']} sha256={info['sha256']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

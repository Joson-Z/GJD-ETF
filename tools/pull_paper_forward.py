"""Read-only backup helper: pull cloud paper_forward.sqlite + status JSON + log and verify integrity."""
from __future__ import annotations

import hashlib
import re
import sqlite3
from contextlib import closing
from datetime import date
from pathlib import Path

import paramiko

from tools.paths import ROOT

REMOTE_BASE = "/home/ubuntu/guanchao-paper-forward"
BACKUP_ROOT = ROOT / "data/paper-forward-backups"


def main() -> int:
    deploy_file = ROOT / "data/deploy_upgrade.py"
    host = re.search(r"^HOST = '([^']+)'", deploy_file.read_text("utf8"), re.M)[1]
    key_path = Path.home() / "Downloads/gongsimiyao.pem"
    dest = BACKUP_ROOT / date.today().isoformat()
    dest.mkdir(parents=True, exist_ok=True)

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
        with ssh.open_sftp() as sftp:
            for remote_rel, local_name in (
                ("state/paper_forward.sqlite", "paper_forward.sqlite"),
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

    db_path = dest / "paper_forward.sqlite"
    if db_path.is_file():
        with closing(sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            chk = db.execute("PRAGMA integrity_check").fetchone()[0]
            plans = db.execute("SELECT COUNT(*) FROM forward_plans").fetchone()[0]
            settles = db.execute("SELECT COUNT(*) FROM forward_settlements").fetchone()[0]
            print(f"integrity_check={chk} plans={plans} settlements={settles}")
            if chk != "ok":
                raise RuntimeError(f"备份库校验失败: {chk}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

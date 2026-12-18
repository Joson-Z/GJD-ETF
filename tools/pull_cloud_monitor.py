"""Read-only helper: snapshot cloud etf_monitor/ into data/cloud-snapshot/ and diff against local."""
import difflib
import hashlib
from pathlib import Path
import re
import stat
import paramiko

from tools.paths import ROOT

REMOTE_APP = '/home/ubuntu/gjd-etf/etf_monitor'
LOCAL_APP = ROOT / 'etf_monitor'
SNAPSHOT = ROOT / 'data/cloud-snapshot/etf_monitor'


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:12]


def main():
    deploy_file = ROOT / 'data/deploy_upgrade.py'
    host = re.search(r"^HOST = '([^']+)'", deploy_file.read_text('utf8'), re.M)[1]
    key_path = Path.home() / 'Downloads/gongsimiyao.pem'
    SNAPSHOT.mkdir(parents=True, exist_ok=True)

    remote_files = {}
    with paramiko.SSHClient() as ssh:
        ssh.load_system_host_keys()
        ssh.connect(host, username='ubuntu', key_filename=str(key_path),
                    timeout=15, allow_agent=False, look_for_keys=False)
        with ssh.open_sftp() as sftp:
            for entry in sftp.listdir_attr(REMOTE_APP):
                if not stat.S_ISREG(entry.st_mode):
                    continue
                if entry.filename.endswith(('.py', '.json', '.toml')):
                    with sftp.open(f'{REMOTE_APP}/{entry.filename}', 'rb') as f:
                        data = f.read()
                    (SNAPSHOT / entry.filename).write_bytes(data)
                    remote_files[entry.filename] = data

    local_files = {p.name: p.read_bytes() for p in LOCAL_APP.iterdir()
                   if p.is_file() and p.suffix in ('.py', '.json', '.toml')}

    print(f'Snapshot saved to {SNAPSHOT.relative_to(ROOT)} ({len(remote_files)} files)\n')
    only_cloud = sorted(set(remote_files) - set(local_files))
    only_local = sorted(set(local_files) - set(remote_files))
    different = sorted(n for n in set(remote_files) & set(local_files) if remote_files[n] != local_files[n])

    print('Only on cloud:', only_cloud or 'none')
    print('Only local:   ', only_local or 'none')
    print('Different:    ', different or 'none')
    for name in different:
        r_lines = remote_files[name].decode('utf8', errors='replace').splitlines()
        l_lines = local_files[name].decode('utf8', errors='replace').splitlines()
        diff = list(difflib.unified_diff(l_lines, r_lines, fromfile=f'local/{name}', tofile=f'cloud/{name}', lineterm=''))
        print(f'\n--- {name} (local {sha256_bytes(local_files[name])} vs cloud {sha256_bytes(remote_files[name])}, {len(diff)} diff lines) ---')
        for line in diff[:40]:
            print(line)
        if len(diff) > 40:
            print(f'... ({len(diff) - 40} more lines)')


if __name__ == '__main__':
    main()

"""One-time compatibility rollout for the existing southbound-enabled monitor.

Run as python -m tools.rollout_outlook. Default only stages an isolated dry run.
"""
import argparse
import hashlib
from pathlib import Path
import re
import shlex
import time
import paramiko

from tools.outlook_sync import PROJECT, payload
from tools.paths import DIST, ROOT
from tools.publish_dashboard import run

FILES = ('__main__.py', 'qq.py', 'outlook.py')
PINS = ('6725ead984', '58bd79b0d1')
IMAGE = 'gjd-etf-monitor'
BASE = '4685ee71ddb0d942741e65910c5852e2b4667b238c3376d4785458e02480d776'
PREVIEW = r'''
import sqlite3, sys, json
from datetime import date
from pathlib import Path
from unittest.mock import patch
from etf_monitor import qq, outlook
from etf_monitor.__main__ import Settings,TradingCalendar
from etf_monitor.core import WINDOWS
settings=Settings.load('/app/monitor.toml','/data/monitor.sqlite')
db=sqlite3.connect('file:/data/monitor.sqlite?mode=ro',uri=True)
db.row_factory=sqlite3.Row
day=date.fromisoformat(sys.argv[1])
history=TradingCalendar(db,settings).previous(day,21)
packet=json.loads(Path('/tmp/context.json').read_bytes())
assert packet['day'] in (str(history[0]),str(day))
for slot in WINDOWS:
    row=db.execute("SELECT title,content FROM reports WHERE day=? AND slot=? AND mode='push'",(str(day),slot)).fetchone()
    assert row
    raw=row['content']
    with patch.object(outlook,'read_packet',return_value=packet if slot=='15:00' else None):
        content=outlook.attach(db,settings,day,slot,history,raw)
    brief=outlook.extract(content)
    assert brief and content.endswith(raw) and 'http' not in brief and len(brief)<850
    client=qq.QQBot('1234','test',Path('/tmp/unused'))
    with patch.object(client,'recipient',return_value='offline'),patch.object(client,'authorization',return_value='offline'),patch.object(client,'_request',return_value={'id':'test'}) as mock:
        client.send(row['title'],content)
        assert mock.call_args.kwargs['json']['content']==row['title']+'\n\n'+brief
    print(slot,len(raw),len(brief))
    if slot=='15:00':
        print('历史归档模拟，使用事后核验的研究快照')
        print(brief)
db.close()
'''


def change(source, local, start, stop):
    before=source.index(start)
    return source[:before]+local[local.index(start):local.index(stop,local.index(start))]+source[source.index(stop,before):]


def prepare(ssh, dest):
    files={}
    with ssh.open_sftp() as sftp:
        for name,pin in zip(FILES,PINS):
            with sftp.open(f'{PROJECT}/etf_monitor/{name}') as f:
                raw=f.read()
            if not hashlib.sha256(raw).hexdigest().startswith(pin):
                raise RuntimeError('server revision changed')
            source=raw.decode()
            local=(ROOT/'etf_monitor'/name).read_text('utf8')
            if name=='__main__.py':
                anchor='        return report.persist('
                first=local.index('        if mode == "push" and push_channel() == "qq":')
                source=source.replace(anchor,local[first:local.index(anchor,first)]+anchor,1)
            else:
                source=change(source,local,'        recipient = self.recipient()', '        if not self.show_links:')
                source=source.replace('            content = format_report(content)',
                                      '            if not brief:\n                content = format_report(content)',1)
            compile(source,name,'exec')
            files[name]=source.encode()
        files['outlook.py']=(ROOT/'etf_monitor/outlook.py').read_bytes()
        files['context.json']=payload((DIST/'guanchao-app.html').read_text('utf8'))
        files['Dockerfile']=(f'FROM {IMAGE}:latest\nCOPY __main__.py qq.py outlook.py /app/etf_monitor/\n').encode()
        for name,data in files.items():
            with sftp.open(f'{dest}/{name}','wb') as f:
                f.write(data)
            if run(ssh,f'sha256sum {dest}/{name}').split()[0]!=hashlib.sha256(data).hexdigest():
                raise RuntimeError('stage integrity error')


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--activate',action='store_true')
    ap.add_argument('--day',required=True,type=__import__('datetime').date.fromisoformat)
    args=ap.parse_args()
    host=re.search("^HOST = '([^']+)'",(ROOT/'data/deploy_upgrade.py').read_text('utf8'),re.M)[1]
    stamp=str(int(time.time()))
    dest='/home/ubuntu/.guanchao-qq-'+stamp
    tag=IMAGE+':outlook-'+stamp
    with paramiko.SSHClient() as ssh:
        ssh.load_system_host_keys()
        ssh.connect(host,username='ubuntu',key_filename=str(Path.home()/'Downloads/gongsimiyao.pem'),
                    timeout=15,allow_agent=False,look_for_keys=False)
        def cmd(c):
            return run(ssh,f'cd {PROJECT}; '+c)
        guard=f'''test "$(docker inspect --format '{{{{.Image}}}}' "$(docker compose ps -q monitor)")" = sha256:{BASE}
test "$(docker image inspect --format '{{{{.Id}}}}' {IMAGE}:latest)" = sha256:{BASE}
test ! -e etf_monitor/outlook.py'''
        cmd(guard+'\nmkdir -m 700 '+dest)
        prepare(ssh,dest)
        cmd(f'docker build --network none --pull=false -q -t {tag} {dest} > {dest}/build.log 2>&1')
        cmd(f'chmod 644 {dest}/context.json')
        print(cmd(f'docker run -i --rm --network none --volumes-from "$(docker compose ps -q monitor)":ro '
                  f'-v {dest}/context.json:/tmp/context.json:ro --entrypoint python {tag} - {args.day} '
                  f"<<'PY'\n{PREVIEW}\nPY"),flush=True)
        if not args.activate:
            return
        print('Backup directory',dest,flush=True)
        print(cmd(guard+f'''
test "$(TZ=Asia/Shanghai date +%H%M)" -ge 1530
test "$(sha256sum etf_monitor/__main__.py | cut -c1-10)" = {PINS[0]}
test "$(sha256sum etf_monitor/qq.py | cut -c1-10)" = {PINS[1]}
mkdir {dest}/prior
cp -p etf_monitor/__main__.py etf_monitor/qq.py {dest}/prior/
docker tag {IMAGE}:latest {IMAGE}:prior-{stamp}
rollback() {{
 cp -p {dest}/prior/*.py etf_monitor/
 if test -f etf_monitor/outlook.py; then mv etf_monitor/outlook.py {dest}/inactive.py; fi
 docker tag {IMAGE}:prior-{stamp} {IMAGE}:latest
 docker compose up -d --no-build --no-deps monitor
}}
trap rollback EXIT
cp {dest}/*.py etf_monitor/
docker tag {tag} {IMAGE}:latest
docker compose up -d --no-build --no-deps monitor > {dest}/activate.log 2>&1
sleep 7
id=$(docker compose ps -q monitor)
test "$(docker inspect --format '{{{{.Image}}}}' "$id")" = "$(docker image inspect --format '{{{{.Id}}}}' {tag})"
test "$(docker inspect --format '{{{{.RestartCount}}}}' "$id")" = 0
docker compose exec -T monitor python -c 'from etf_monitor import outlook,southbound; print(outlook.HEADER,southbound.HEADING)'
trap - EXIT
echo active'''))


if __name__=='__main__':
    main()

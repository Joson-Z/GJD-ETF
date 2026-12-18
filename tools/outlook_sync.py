"""Deliver just the dashboard's public aggregates to the existing QQ monitor."""
import hashlib
import json
import shlex

PROJECT = '/home/ubuntu/gjd-etf'
INSTALL = """
import hashlib,json,os,sys,tempfile
from pathlib import Path
from etf_monitor.outlook import FILE
data=sys.stdin.buffer.read()
digest=hashlib.sha256(data).hexdigest()
if digest!=sys.argv[1]:
    raise ValueError("transfer mismatch")
obj=json.loads(data)
path=Path(os.environ['MONITOR_DB']).with_name(FILE)
if path.exists():
    old=path.read_bytes()
    if old==data:
        print('current',obj['day'],digest[:12])
        sys.exit(0)
    if json.loads(old)['day']>obj['day']:
        raise ValueError("older snapshot")
with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as temp:
    temp.write(data)
    temp.flush()
    os.fsync(temp.fileno())
os.replace(temp.name,path)
if hashlib.sha256(path.read_bytes()).hexdigest()!=digest:
    raise ValueError("install mismatch")
print('updated',obj['day'],digest[:12])
"""


def payload(html):
    bundle=json.JSONDecoder().raw_decode(html.split('const B=',1)[1])[0]
    obj=bundle['outlook']
    if (set(obj)!={'version','start','day','focus','policy','broad'} or obj['version']!=1
            or obj['day']!=bundle['days'][-1] or obj['focus']['code']!='588170'
            or any(v['flow_1'][-1] is None for v in bundle['series'].values())):
        raise ValueError('outlook snapshot incomplete')
    data=json.dumps(obj,ensure_ascii=False,sort_keys=True,allow_nan=False).encode()
    if len(data)>65536:
        raise ValueError('unexpected snapshot size')
    return data


def sync(client,html):
    data=payload(html)
    digest=hashlib.sha256(data).hexdigest()
    command=f"cd {PROJECT} && docker compose exec -T monitor python -c {shlex.quote(INSTALL)} {digest}"
    stdin,out,err=client.exec_command(command,timeout=45)
    stdin.write(data)
    stdin.flush()
    stdin.channel.shutdown_write()
    status=out.read().decode().strip()
    if out.channel.recv_exit_status() or not status.endswith(digest[:12]):
        raise RuntimeError('QQ research sync failed, previous snapshot may still be active')
    print('QQ research',status)

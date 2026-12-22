"""Deliver just the dashboard's public aggregates to the existing QQ monitor."""
import hashlib
import json
import math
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
fd=os.open(path.parent,os.O_RDONLY)
try:
    os.fsync(fd)
finally:
    os.close(fd)
if hashlib.sha256(path.read_bytes()).hexdigest()!=digest:
    raise ValueError("install mismatch")
print('updated',obj['day'],digest[:12])
"""


def validate_breadth(broad):
    groups = broad.get('groups')
    if not isinstance(groups,list) or len(groups)!=4:
        raise ValueError('expected four breadth groups')
    base = broad.get('baseline')
    for row in groups+[base]:
        if not isinstance(row,list) or len(row)!=3:
            raise ValueError('invalid breadth row')
        n,w,m = row
        if (type(n) is not int or type(w) is not int or not 0<=w<=n
                or (n==0 and m is not None)
                or (n>0 and (type(m) not in (float,int) or not math.isfinite(m)))):
            raise ValueError('invalid breadth counts or median')
    if not base[0] or any(sum(r[i] for r in groups)!=base[i] for i in (0,1)):
        raise ValueError('breadth totals disagree')


def payload(html):
    bundle=json.JSONDecoder().raw_decode(html.split('const B=',1)[1])[0]
    obj=bundle['outlook']
    validate_breadth(obj['broad'])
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

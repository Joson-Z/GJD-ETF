"""R003 protocol registry. A registration never enables a trading or alert path."""
from contextlib import closing
from datetime import datetime,timezone
from hashlib import sha256
import json
import math
from pathlib import Path
import sqlite3
import tomllib
from tools.journal import protect,watermark,ROOT
from tools.index_case import SYMBOLS

FILES=['tools/study.py','tools/features.py','tools/flows.py','tools/unit_nav.py','tools/r003.py',
       'tools/matched.py','tools/trends.py','tools/journal.py','tools/protocol.py','tools/history.py',
       'tools/index_case.py','tools/forward.py','tools/verify_trial.py','tools/research_archive.py','research.toml','etf_monitor/unit_samples.json','r003.toml']


def manifest():
    cfg=tomllib.loads((ROOT/'monitor.toml').read_text('utf8'))
    return dict(groups={n:cfg['groups'][n] for n in SYMBOLS},indices=SYMBOLS,
                files={f:(ROOT/f).read_text('utf-8-sig') for f in FILES})


def encoded(obj):
    return json.dumps(obj,sort_keys=True,allow_nan=False).encode()


def register(db,plan,bundle,cutoff,latest):
    db.execute("""CREATE TABLE IF NOT EXISTS protocols(
        label TEXT PRIMARY KEY, registered TEXT, cutoff INTEGER, latest TEXT,
        status TEXT, digest TEXT UNIQUE, manifest BLOB)""")
    protect(db,'protocols','label')
    protect_digest = """CREATE TRIGGER IF NOT EXISTS protocol_digest BEFORE INSERT ON protocols
        WHEN EXISTS(SELECT 1 FROM protocols WHERE digest=NEW.digest)
        BEGIN SELECT RAISE(ABORT,'duplicate digest'); END"""
    db.execute(protect_digest)
    rule=tomllib.loads(bundle['files']['r003.toml'])
    if not isinstance(plan['label'],str) or not plan['label'].strip() or not cutoff or not latest:
        raise ValueError('登记信息不完整')
    status=plan['status']
    if status=='prospective':
        if plan['label'] in ('R001-R002-pool-1','R003-E2'):
            raise ValueError('请使用独立前瞻编号')
        if plan['primary_index'] not in bundle['groups'] or plan['horizon'] not in rule['horizons']:
            raise ValueError('主指数或观察期限无效')
        for k in ('effect_pp','min_pairs'):
            if type(plan[k]) not in (int,float) or not math.isfinite(plan[k]) or plan[k]<=0:
                raise ValueError(k)
        if type(plan['min_pairs']) is not int:
            raise ValueError('min_pairs')
        for k in ('comparison','power_basis','decision','delay_test','threshold_test'):
            if not isinstance(plan[k],str) or not plan[k].strip():
                raise ValueError(k)
    elif status not in ('exploratory','shadow_pool'):
        raise ValueError(status)
    record=encoded(dict(plan=plan,bundle=bundle))
    old=db.execute('SELECT digest,manifest FROM protocols WHERE label=?',(plan['label'],)).fetchone()
    if old:
        if old[1]!=record:
            raise ValueError('登记已冻结，请使用新编号')
        return old[0]
    stamp=datetime.now(timezone.utc).isoformat()
    digest=sha256(record+encoded([stamp,cutoff,latest])).hexdigest()
    db.execute('INSERT INTO protocols VALUES(?,?,?,?,?,?,?)',
               (plan['label'],stamp,cutoff,latest,status,digest,record))
    return digest


def freeze(filename):
    plan=tomllib.loads(Path(filename).read_text('utf-8-sig'))
    with closing(sqlite3.connect((ROOT/'data/history.sqlite').as_uri()+'?mode=ro',uri=True)) as hist:
        hist.execute('BEGIN')
        cut=watermark(hist)
        day=hist.execute("select max(day) from daily where symbol='sh000300'").fetchone()[0]
    with closing(sqlite3.connect(ROOT/'data/research.sqlite')) as db,db:
        return register(db,plan,manifest(),cut,day)


def check_pool(data,day):
    with closing(sqlite3.connect((ROOT/'data/research.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
        row=db.execute("SELECT manifest,latest FROM protocols WHERE label='R001-R002-pool-1' AND status='shadow_pool'").fetchone()
    if not row:
        raise ValueError('缺少冻结样本')
    bundle=json.loads(row[0])['bundle']
    if bundle['groups']!={name:r['c'] for name,r in data.items()} or bundle['indices']!=SYMBOLS:
        raise ValueError('前瞻样本变更，请复核并另行登记')
    if day<=row[1]:
        raise ValueError('禁止将冻结日前历史样本补录为前瞻观察')


if __name__=='__main__':
    import sys
    print(freeze(sys.argv[1]))

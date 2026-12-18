"""Recalculate latest E2 from journal inputs, never execute archived code."""
from contextlib import closing
from hashlib import sha256
import json
import sqlite3
import zlib

from tools.features import features
from tools.flows import calculate, positive_groups
from tools.matched import evaluate
from tools.protocol import ROOT, encoded


def restore(db,cut,kind):
    sql="""SELECT body FROM input_versions WHERE id IN
        (SELECT max(id) FROM input_versions WHERE kind=? AND id<=? GROUP BY entity,day)"""
    return {(a,b):rest for a,b,*rest in (json.loads(r[0]) for r in db.execute(sql,(kind,cut)))}


def verify(root=ROOT):
    with closing(sqlite3.connect((root/'data/research.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
        digest,blob=db.execute('SELECT hash,payload FROM paired_trials ORDER BY rowid DESC LIMIT 1').fetchone()
        raw=zlib.decompress(blob)
        if sha256(raw).hexdigest()!=digest:
            raise ValueError('trial hash mismatch')
        trial=json.loads(raw)
        payload,src=db.execute('SELECT payload,formula FROM r003_trials WHERE hash=?',(trial['base'],)).fetchone()
        if sha256(src+zlib.decompress(payload)).hexdigest()!=trial['base']:
            raise ValueError('base hash mismatch')
        base=json.loads(zlib.decompress(payload))
    days=base['days']
    bundle=trial['bundle']
    samples=json.loads(bundle['files']['etf_monitor/unit_samples.json'])
    with closing(sqlite3.connect((root/'data/history.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
        daily=restore(db,trial['cut'],'daily')
        units={k:v[0] for k,v in restore(db,trial['cut'],'units').items()}
        nav={k:v[:2] for k,v in restore(db,trial['cut'],'unit_nav').items()}
    data={}
    for name,codes in bundle['groups'].items():
        p=[daily[bundle['indices'][name],d][3] for d in days]
        if p!=base['inputs'][name]['p']:
            raise ValueError('price mismatch')
        data[name]=dict(p=p,u=[round(sum(units[c,d] for c in codes)/1e8,5)
            if all((c,d) in units for c in codes) else None for d in days])
    _,values=features(data)
    for name,v in values.items():
        m=[]
        flows,*_=calculate(days,[s for s in samples if s['index']==name],units,nav,
                           prices=data[name]['p'],metrics=m)
        v['flow_1']=flows
        v['flow_top'],_,v['flow_down']=map(list,zip(*m))
    counts=positive_groups([v['flow_1'] for v in values.values()])
    for name,v in values.items():
        v['flow_sync']=counts
        for key,series in {**base['inputs'][name]['v'],**trial['covariates'][name]}.items():
            if v[key]!=series:
                raise ValueError(f'feature mismatch {name} {key}')
    for original in trial['results']:
        h=original['h']
        rule=dict(base['report']['rule'],largest_share_pct=original['threshold'])
        rebuilt=evaluate(days,data,values,h,original['strict'],original['delay'],rule)
        if encoded(rebuilt)!=encoded(original):
            raise ValueError('result mismatch')
        all_dates=sorted(days.index(d) for pair in original['pairs'] for d in pair[1:3])
        if any(b-a<h for a,b in zip(all_dates,all_dates[1:])):
            raise ValueError('overlapping returns')
    print('verified',digest,trial['cut'],len(trial['results']))


if __name__=='__main__':
    verify()

"""Readiness gates for future experiments. Does not issue R003 signals."""
from datetime import datetime, timedelta, timezone, time
import json
from tools.protocol import manifest,encoded,sha256

CN=timezone(timedelta(hours=8))


def preflight(db,label,cut,day,bundle=None):
    row=db.execute("""SELECT registered,cutoff,latest,status,digest,manifest
                      FROM protocols WHERE label=?""",(label,)).fetchone()
    if not row or row[3]!='prospective':
        raise ValueError('no prospective registration')
    stamp,base,last,_,digest,record=row
    frozen=json.loads(record)
    if sha256(record+encoded([stamp,base,last])).hexdigest()!=digest:
        raise ValueError('registration digest')
    if frozen['bundle']!=(bundle if bundle is not None else manifest()):
        raise ValueError('frozen inputs changed')
    if cut<=base or day<=max(last,str(datetime.fromisoformat(stamp).astimezone(CN).date())):
        raise ValueError('in sample')
    return digest


def first_close(db,day,keys,cut,decision,calendar):
    """Require an explicit complete input manifest and a decision timestamp with offset."""
    if not keys or decision.tzinfo is None:
        raise ValueError('missing keys or time zone')
    ids=[]
    latest=None
    for kind,entity,d in keys:
        if d>day:
            raise ValueError('future input')
        row=db.execute("""SELECT id,recorded_utc,origin FROM input_versions
            WHERE kind=? AND entity=? AND day=? AND id<=? ORDER BY id DESC LIMIT 1""",
            (kind,entity,d,cut)).fetchone()
        if not row or (d==day and row[2]=='baseline'):
            return None
        seen=datetime.fromisoformat(row[1])
        if seen>decision:
            raise ValueError('cut after decision')
        ids.append(row[0])
        latest=max(latest,seen) if latest else seen
    # First scheduled close strictly after actual computation, never the event-day close.
    ready=max(decision,datetime.combine(datetime.fromisoformat(day).date(),time(15),CN))
    d=ready.astimezone(CN).date()
    while d.year in calendar:
        if d.weekday()<5 and d not in calendar[d.year] and datetime.combine(d,time(15),CN)>ready:
            return dict(entry=str(d),last_input=latest.isoformat(),versions=ids)
        d+=timedelta(days=1)
    return None

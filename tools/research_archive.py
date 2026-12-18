"""Immutable historical study snapshots. No prospective signals."""
from contextlib import closing
from datetime import datetime, timezone, timedelta
from hashlib import sha256
from html import escape
import json
from pathlib import Path
import sqlite3
import tomllib
import zlib

ROOT = Path(__file__).resolve().parents[1]


def config():
    rules = tomllib.loads((ROOT/'research.toml').read_text('utf-8-sig'))
    for key, field, maximum in [('R001','declines',120),('R002','min_groups',3)]:
        for name, limit in [('version',10**9),(field,maximum)]:
            x = rules[key][name]
            if type(x) is not int or not 1 <= x <= limit:
                raise ValueError(key+' '+name)
    if not 0 < rules['R001']['percentile'] <= 1:
        raise ValueError('R001 percentile')
    return rules


def save(path, rules, payload, day, summary):
    source = (ROOT/'tools/study.py').read_bytes()
    digest = sha256(source+payload.encode()).hexdigest()
    stamp = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec='seconds')
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("""
        CREATE TABLE IF NOT EXISTS rules(id TEXT,version INTEGER,definition TEXT,
            PRIMARY KEY(id,version));
        CREATE TABLE IF NOT EXISTS snapshots(hash TEXT PRIMARY KEY,created TEXT,through TEXT,
            summary TEXT,payload BLOB,formula BLOB);
        """)
        for key,rule in rules.items():
            version = rule['version']
            definition = json.dumps(rule,sort_keys=True)
            db.execute('INSERT OR IGNORE INTO rules VALUES(?,?,?)',(key,version,definition))
            if db.execute('SELECT definition FROM rules WHERE id=? AND version=?',(key,version)).fetchone()[0]!=definition:
                raise ValueError(f'{key} 已有不同定义，请更新版本号')
        db.execute('INSERT OR IGNORE INTO snapshots VALUES(?,?,?,?,?,?)',
                   (digest,stamp,day,json.dumps(summary),zlib.compress(payload.encode()),source))
        return db.execute('SELECT created,through,summary,hash FROM snapshots ORDER BY rowid DESC LIMIT 30').fetchall()


def render(days,data,rules,payload,observe=False,cut=None):
    from tools.forward import track
    stats = {name:r['study']['stats'] for name,r in data.items()}
    rows = save(ROOT/'data/research.sqlite',rules,payload,days[-1],dict(stats=stats,rules=rules))
    now = datetime.now(timezone(timedelta(hours=8))) if observe else None
    digest = sha256((ROOT/'tools/study.py').read_bytes()+payload.encode()).hexdigest()
    panel = track(ROOT/'data/research.sqlite',days,data,rules,digest,now,cut)
    page = """<!doctype html><html lang=zh-CN><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
    <title>观潮 · 研究中心</title><style>
    body{margin:auto;padding:14px;max-width:680px;font:16px/1.65 system-ui;background:#edf3f1;color:#133935}
    article,details,header{padding:16px;background:white;border-radius:16px;margin-bottom:12px}
    header{background:#103e3b;color:white}h1{font-size:24px;margin:4px 0}
    summary,a{cursor:pointer;color:#12655f;padding:10px 0}small{display:block;color:#536c68}
    section{border-top:1px solid #e1ebe7;padding:10px 0}b{display:block}a{display:block}</style>
    <header>观潮 / 研究中心<h1>规则追踪与回测档案</h1></header>""" + panel + """<h2>历史回测</h2>
    <a href="guanchao-timeline.html">政策与资金联合时间轴 →</a>
    <a href="guanchao-wording.html">央行季度例会措辞对照 →</a>
    <a href="guanchao-policy.html">政策与机构披露 →</a>
    <a href="guanchao-matched.html">R003 · 匹配对照与重叠检查</a>
    <a href="guanchao-r003.html">R003 · 下跌时集中净申购（探索） →</a>
    <a href="guanchao-splits.html">折算影响 · 原版与修正版对照 →</a>
    <a href="guanchao-features.html">特征管理与数据导出 →</a>
    <a href="guanchao-study.html">查看触发日期与政策对照 →</a>
    <p>随后 5 个交易日指数涨跌中位数。括号为完整样本数。R001 对照为全部连跌日，R002 对照为预热后的全部交易日，均含触发日。窗口可能重叠。</p>"""
    def metric(pair):
        n,m=pair
        return '待观察' if m is None else f'{m:+.2f}%（{n}）'
    for i,(stamp,day,summary,digest) in enumerate(rows):
        record=json.loads(summary)
        a,b=record['rules']['R001'],record['rules']['R002']
        page+=f'<details {"open" if not i else ""}><summary>截至 {day} · {stamp[:16].replace("T"," ")} 归档</summary>'
        page+=f'<p>R001 v{a["version"]} · 至少连跌 {a["declines"]} 日，扩份幅度超过此前 120 日中至少 {a["percentile"]:.2%}的记录。</p>'
        page+=f'<p>R002 v{b["version"]} · 至少 {b["min_groups"]} 组宽基同步扩份。</p>'
        for name,(signal,decline,sync,base) in record['stats'].items():
            page+=f'<section><b>{escape(name)}</b>R001　{metric(signal)}<small>连跌对照　{metric(decline)}</small>R002　{metric(sync)}<small>全期对照　{metric(base)}</small></section>'
        page+=f'<small>快照 {digest[:12]} · 北京时间</small></details>'
    page+='<small>页面展示最近 30 个不同快照。相同输入、规则和计算代码重复执行只保留一份。份额变化无法识别申购者。</small></html>'
    tmp=ROOT/'guanchao-research.tmp'
    tmp.write_text(page,encoding='utf8')
    tmp.replace(ROOT/'guanchao-research.html')

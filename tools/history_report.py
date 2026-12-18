"""Build an offline coverage report and index of public notices."""
from html import escape
from pathlib import Path
import sqlite3

ROOT = Path(__file__).resolve().parents[1]
db = sqlite3.connect((ROOT/'data/history.sqlite').as_uri()+'?mode=ro', uri=True)
db.execute('BEGIN')
assert db.execute('pragma integrity_check').fetchone()[0] == 'ok'
page = """<!doctype html><html lang=zh-CN><meta charset=utf-8>
<meta name=viewport content="width=device-width,initial-scale=1"><title>观潮 · 五年历史库</title>
<style>body{font:16px/1.65 system-ui;background:#f2f5f3;color:#123f39;margin:auto;max-width:720px;padding:14px}
header,article,details{background:white;padding:14px;margin:10px 0;border-radius:14px}
header{background:#154944;color:white}h1{font-size:24px}small{display:block}summary{cursor:pointer}
input{width:100%;padding:12px;box-sizing:border-box;font:inherit}a{color:#116458}p{font-size:14px}b{float:right}</style>
<header>观潮 / 历史资料库<h1>@RANGE</h1>
新浪未复权日线 · 沪深交易所 ETF 总份额 · 官方公开目录</header>"""
page = page.replace('@RANGE', ' 至 '.join(db.execute("SELECT min(day),max(day) FROM daily WHERE symbol='sh000300'").fetchone()))
rows = db.execute("""SELECT symbol,min(day),max(day),count(*),
 (SELECT count(*) FROM units WHERE code=substr(symbol,3)),
 (SELECT count(*) FROM units u WHERE u.code=substr(symbol,3) AND NOT EXISTS
 (SELECT 1 FROM daily x WHERE x.symbol=d.symbol AND x.day=u.day))
 FROM daily d GROUP BY symbol ORDER BY symbol""").fetchall()
page += f'<details><summary>{len(rows)} 个标的 · {sum(r[3] for r in rows):,} 条日线 · {sum(r[4] for r in rows):,} 条份额</summary>'
for symbol,start,end,n,m,gap in rows:
    text = f'份额 {m} · 有份额无日线 {gap}' if m else '指数'
    page += f'<p>{symbol} <b>{n} 条日线</b><small>{start} 至 {end} · {text}</small></p>'
page += '''</details><p>日线与份额分开保留，未用零或上一日价格填空。份额不代表机构持仓。清单基于目前监测池。</p>
<h2>政策与新闻检索</h2><p>国务院政策文件及近期要闻、央行沟通交流栏目。含新闻、访谈等，目录条数不等于政策数量。证监会独立目录未覆盖。点击标题查看官网。</p>'''
items = db.execute('SELECT a.day,a.source,a.url,a.title,length(d.body) FROM articles a LEFT JOIN documents d USING(url) ORDER BY a.day DESC').fetchall()
page += f'<small>{len(items)} 条目录 · {sum(bool(r[-1]) for r in items)} 条正文已入库</small>'
page += '<input type=search placeholder="搜索标题、机构或日期" value="中央汇金"><p id="total"></p>'
for day,src,url,title,size in items:
    if url.startswith(('https://','http://')):
        source = {'pbc':'央行','gov':'中国政府网','huijin':'中央汇金'}[src]
        page += f'<article><small>{escape(day)} · {source} · {"已存正文" if size else "目录"}</small><a href="{escape(url)}">{escape(title)}</a></article>'
page += """<script>const q=document.querySelector('input'),cards=[...document.querySelectorAll('article')];
q.oninput=()=>{let n=0;for(const c of cards){c.hidden=!c.textContent.includes(q.value.trim());if(!c.hidden)n++}
document.querySelector('#total').textContent=n+' 条匹配 · 清空搜索查看全部'};q.oninput()</script></html>"""
from tools.paths import write_dist
write_dist('guanchao-history.html', page)
print(len(items),page.count('<article>'),sum(bool(r[-1]) for r in items),sum(r[-1] for r in rows))

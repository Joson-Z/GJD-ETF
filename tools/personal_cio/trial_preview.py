"""Single-file reading rehearsal. Only the five verified synthetic reports can be rendered."""
from .brief import CHECKLIST, STATES, sections
from .models import require
from .render_html import _escape, sources_html
from .signal_receipts import complete as sources_complete
from .trial import DAYS

# The questions refer to this particular synthetic journal, never to a live portfolio.
QUESTIONS = (
    ("哪一项推动了当日变化？", ("现金利息", "场内 ETF", "场外基金"), 1,
     "场内 ETF 贡献了全部可比变化。持有至今天数较短，单独这一项不会触发组合红灯。"),
    ("新出现了什么？", ("已确认成交", "风险预算超限", "计划接近边界"), 2,
     "计划只是临近复核线，仍需等待新证据。赎回前应逐批核对确认日和适用费率。"),
    ("今天需要再次提醒吗？", ("保留未决，不重复提醒", "新增一条提醒", "删除原计划"), 0,
     "昨天登记的计划没有变化。今天仍能查到原事项，新增提醒为零。"),
    ("复核灯代表什么？", ("已自动下单", "原计划触线，等本人核对", "费率已确认为零"), 1,
     "计划已触线。实际成交需要独立记录，具体费率还需按产品和份额批次核实。"),
    ("账户已对平，为什么仍显示未知？", ("行情没有更新", "发生了未登记成交", "原计划已过期"), 2,
     "账和行情都可核对，计划已经失效。需要新依据才能恢复判断，不能沿用旧红灯。"),
)

STYLE = """
*{box-sizing:border-box}
:root{font:16px/1.62 system-ui,"Microsoft YaHei",sans-serif;color:#16332f;background:#f2f5f2;
      --muted:#526c65;--line:#dbe5e0;--ink:#14624f;-webkit-text-size-adjust:100%}
body,h1,h2,h3,p{margin:0}main{width:min(100%,780px);margin:auto;padding:20px 18px 32px}
button{color:inherit;background:white;font:inherit;cursor:pointer;border:1px solid #cfddd6;
       border-radius:11px;padding:9px 14px;min-height:44px}
button:focus-visible,summary:focus-visible{outline:3px solid #9d650a;outline-offset:2px}
button:hover:not(:disabled){background:#f4f9f6;border-color:var(--ink)}
button[aria-pressed=true],button[aria-pressed=true]:hover{background:#154f44;color:white;border-color:#154f44}
h1,h2,h3{line-height:1.35}h1{font-size:25px;margin:18px 0 4px}h2{font-size:24px;margin-bottom:6px}
h3{font-size:16px;margin-bottom:5px;color:#204f42}
header,footer,.line{display:flex;align-items:center;gap:6px 12px;justify-content:space-between;flex-wrap:wrap}
header b{font-size:19px;letter-spacing:.1em;display:flex;align-items:center;gap:9px}
header svg{width:32px;height:32px}small,footer,.sub,.line{font-size:13px;color:var(--muted)}
.tag{padding:4px 10px;border:1px solid #c8d9d2;border-radius:100px;white-space:nowrap}
nav{display:grid;grid-template-columns:repeat(5,1fr);gap:8px;margin:17px 0 13px}
nav button{padding:8px 2px;font-weight:600;line-height:1.3;font-size:15px}
nav span{display:block;margin-top:4px;font-size:12px;font-weight:450;font-variant-numeric:tabular-nums}
article{overflow-wrap:anywhere;--accent:#186044;--wash:#e6f4eb;border:1px solid var(--line);
        border-radius:20px;overflow:hidden;background:white}
.RED{--accent:#932e28;--wash:#fff1ec}.GREY{--accent:#435572;--wash:#eaf0fa}
.YELLOW{--accent:#795111;--wash:#fff4db}
.lead{border-top:4px solid var(--accent);background:var(--wash);color:var(--accent)}
.lead .line{color:inherit;font-weight:550}.lead p{font-size:15px}
section,.lead,details,aside{padding:15px 20px}section+section,aside,details{border-top:1px solid var(--line)}
aside{background:#f1f5fb;color:#33465d}aside h3{color:inherit}
summary{cursor:pointer;color:#305f51;font-weight:600}details p{font-size:14px;margin-top:7px}
section span{font-size:12px;color:var(--muted);letter-spacing:.04em;margin-right:10px}
.review{margin-top:14px;border:1px solid var(--line);border-radius:17px;background:#fff}
.review .line{margin-bottom:9px}.review h3{margin-bottom:12px}
.options{display:flex;flex-wrap:wrap;gap:8px}.options button{font-size:14px}
.options button:disabled{opacity:1;color:#526c65;cursor:default;background:#f5f7f6}
.options .correct:disabled{color:#105c45;border-color:#51977b;background:#ecfaf3}
.options .picked:disabled{color:#8d3f22;border-color:#d99a78;background:#fff3eb}
.feedback{font-size:15px;margin-top:12px}.next{margin-top:12px;background:#155648;color:#fff}
.timing{display:block;margin-top:8px;font-variant-numeric:tabular-nums}
#recap{margin-top:12px;background:#e2eee9;border-radius:15px;padding:14px}
#recap p{font-size:14px;color:#325d52}#recap b{font-size:16px;color:#143c32}
#recap small{display:block;margin-top:7px}
.next:hover:not(:disabled){background:#193f36}.meter{margin:16px 0 5px;color:#215348;font-size:14px}
footer{margin-top:12px}#restart{background:none;border:0;color:#1e6250;padding:3px 1px;text-decoration:underline}
[hidden]{display:none!important}@media(max-width:480px){
 :root{font-size:14px;line-height:1.55}main{padding:14px 12px 22px}header b{font-size:17px}header svg{width:26px;height:26px}
 h1{font-size:22px;margin-top:13px}h2{font-size:20px}h3{font-size:15px}nav{gap:5px;margin:13px 0 10px}
 nav button{font-size:14px}section,.lead,aside,details{padding:12px 14px}.lead p{font-size:14px}
 .options button{flex:1 1 auto;text-align:left}small,footer,.sub,.line{font-size:12px}
}
@media print{nav,.review,footer,.meter,#recap{display:none}article[hidden]{display:block!important;break-before:page}}
"""

SCRIPT = """
const tabs = [...document.querySelectorAll('nav button')];
const pages = [...document.querySelectorAll('article')];
const reviews = [...document.querySelectorAll('.review')];
const scores = new Map();
const meter = document.querySelector('#meter');
const recap = document.querySelector('#recap');
const starts = new Map();
let active = null;
function interrupt() {
  if (active !== null && starts.has(active) && !scores.has(active)) starts.set(active, null);
}
function start() {
  if (active !== null && !starts.has(active) && !document.hidden)
    starts.set(active, {wall:Date.now(), tick:performance.now()});
}
function elapsed(i) {
  const origin = starts.get(i);
  if (!origin || active !== i || document.hidden) return null;
  const wall = Date.now()-origin.wall, tick = performance.now()-origin.tick;
  return wall < 0 || tick < 0 ? null : Math.max(wall, tick);
}
document.addEventListener('visibilitychange', () => document.hidden ? interrupt() : start());
window.addEventListener('pagehide', interrupt);
window.addEventListener('pageshow', start);
function update() {
  const all = [...scores.values()], total = all.filter(x => x.right).length;
  meter.textContent = '已自测 ' + scores.size + ' / 5 日' + (scores.size ? '　首次答对 ' + total + ' 题' : '');
  recap.hidden = scores.size !== 5;
  if (!recap.hidden) {
    meter.textContent += '　五日试读结束，真实试用仍为 0 / 5。';
    const timed = all.filter(x => x.ms !== null);
    const quick = timed.filter(x => x.right && x.ms <= 30000);
    recap.querySelector('b').textContent = timed.length ? '30 秒内答对 ' + quick.length + ' / ' +
      timed.length + ' 题' : '没有完整计时';
    recap.querySelector('span').textContent = '计时中断 ' + (all.length-timed.length) + ' 题';
  }
}
function show(i, focus=false) {
  if (i !== active) { interrupt(); active = i; }
  tabs.forEach((t, j) => {
    t.setAttribute('aria-pressed', String(j === i));
    pages[j].hidden = reviews[j].hidden = j !== i;
  });
  start();
  if (focus) { tabs[i].focus({preventScroll:true}); tabs[i].scrollIntoView({block:'nearest'}); }
}
tabs.forEach((t,i) => {
  t.onclick = () => show(i);
  t.onkeydown = ev => {
    if (!['ArrowLeft','ArrowRight'].includes(ev.key)) return;
    ev.preventDefault(); show((i+(ev.key==='ArrowRight'?1:4))%5,true);
  };
  const box = reviews[i], answer = box.querySelector('.feedback'), next = box.querySelector('.next');
  const choices = [...box.querySelectorAll('.options button')];
  choices.forEach((b, j) => b.onclick = () => {
    if (scores.has(i)) return;
    const expected = Number(box.dataset.answer);
    const ms = elapsed(i);
    scores.set(i, {right:j===expected, ms});
    choices.forEach(c => c.disabled=true);
    if (j!==expected) b.classList.add('picked');
    choices[expected].classList.add('correct');
    answer.querySelector('b').textContent = j===expected ? '读对了。' : '再看一下。';
    answer.querySelector('.timing').textContent = ms === null ? '中途离开，计时作废。首答仍保留。' :
      '首答用时 ' + (Math.ceil(ms/100)/10).toFixed(1) + ' 秒 · ' + (ms<=30000?'30 秒以内':'超过 30 秒');
    answer.hidden = false;
    if (next) next.hidden = false;
    update();
  });
  if (next) next.onclick = () => show(i+1,true);
});
document.querySelector('#restart').onclick = () => {
  scores.clear(); starts.clear(); active = null;
  reviews.forEach(box => {
    box.querySelectorAll('button').forEach(b=>{b.disabled=false;b.classList.remove('correct','picked')});
    box.querySelectorAll('.feedback,.next').forEach(p=>p.hidden=true);
    box.querySelectorAll('.feedback b,.timing').forEach(p=>p.textContent='');
  });
  recap.querySelectorAll('b,span').forEach(p=>p.textContent='');
  show(0,true);update();
};
show(0);update();
"""


def _article(brief, i):
    blocks = []
    for index, (title, text) in enumerate(sections(brief), 1):
        blocks.append(f"<section><h3><span>0{index}</span>{_escape(title)}</h3><p>{_escape(text)}</p></section>")
        if index == 1 and brief.unknown_scope:
            blocks.append("<aside><h3>待核事项</h3><p>"+_escape("。".join(brief.unknown_scope))+"。</p></aside>")
    if brief.redemption_lots:
        lots = "".join("<p>"+_escape(lot.text)+"</p>" for lot in brief.redemption_lots)
        blocks.append("<details><summary>赎回前逐批核对</summary><p>"+CHECKLIST+"</p>"+lots+"</details>")
    blocks.append(sources_html(brief))
    title, subtitle = brief.title.split("｜", 1)
    hidden = " hidden" if i else ""
    return f"""<article id="d{i}" class="{brief.status}"{hidden}><div class="lead">
    <div class="line"><span>{brief.as_of} · 合成盘后</span><span>对账通过 · 新增 {len(brief.new_events)} 条</span></div>
    <h2>{_escape(title)}</h2><p>{_escape(subtitle)}</p></div>{''.join(blocks)}</article>"""


def _question(i):
    question, options, correct, explanation = QUESTIONS[i]
    choices = "".join('<button type="button">'+answer+"</button>" for answer in options)
    nxt = '<button class="next" hidden>看下一天 →</button>' if i < 4 else ""
    hidden = " hidden" if i else ""
    return f"""<section class="review" data-answer="{correct}"{hidden}>
    <div class="line"><span>读后自测 · {i+1}/5</span><span>首答计时 · 仅本页</span></div>
    <h3>{question}</h3><div class="options">{choices}</div>
    <div role="status"><p class="feedback" hidden><b></b>{explanation}<small class="timing"></small></p></div>{nxt}</section>"""


def render_preview(rows):
    """Exercise-only page. All data is generated by the local fixture, no pasted ledger."""
    require(len(rows) == len(QUESTIONS), "expected five sessions")
    nav, body = [], []
    for i, (brief, ok) in enumerate(rows):
        require(ok is True and brief.synthetic and not brief.include_amounts and sources_complete(brief.source_checks)
                and brief.journal_scope == "captured"
                and brief.as_of == DAYS[i+1] and brief.status in STATES, "verified synthetic sessions only")
        label = brief.as_of[5:].replace("-", "/")
        nav.append(f'<button aria-controls="d{i}" aria-pressed="{str(i==0).lower()}">第{i+1}日<span>{label}</span></button>')
        body.append(_article(brief, i)+_question(i))
    return f"""<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
    <meta name="viewport" content="width=device-width,initial-scale=1">
    <meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
    <title>观潮 · 五日简报试读</title><style>{STYLE}</style></head><body><main>
    <header><b><svg viewBox="0 0 32 32" aria-hidden="true"><rect width="32" height="32" rx="10" fill="#16584a"/>
    <path d="M5 13 Q11 7 16 13 T27 13 M5 20 Q11 14 16 20 T27 20" stroke="#ddf6df" stroke-width="2.3" fill="none"/></svg>观潮</b>
    <small class="tag">纯合成 · 全程离线</small></header>
    <h1>五日简报试读</h1><p class="sub">每页一道题，试试 30 秒能否读懂。页面首次显示时开始计时，中途切换会中断计时。日期、账本和信号均为演练。</p>
    <nav aria-label="切换试读日">{''.join(nav)}</nav><noscript>请启用本地脚本以切换日期和自测。</noscript>
    {''.join(body)}<p id="meter" class="meter" aria-live="polite"></p>
    <div id="recap" role="status" hidden><h3>这次读得怎么样？</h3><p><b></b>　<span></span></p>
    <small>只统计完整计时的单题。真实试用还要核对盈亏主因、计划变化和下一次复核条件。</small></div>
    <footer>回答只留在页面内，刷新即清空。<button id="restart">重新试读</button></footer>
    </main><script>{SCRIPT}</script></body></html>"""

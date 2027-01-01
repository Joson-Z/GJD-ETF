"""Offline review of the fixed Q002 vs Q003 experiment. Public metrics only, no input paths."""
from __future__ import annotations

import json
import math
import sys
from datetime import date

from tools import strategy_risk_pair as pair


LABELS = {
    "risk_close": "实际波动接近",
    "positive_at_all_costs": "三档成本下均领先",
    "no_deeper_drawdown": "最大回撤没有加深",
    "majority": "多数完整窗口胜出",
    "robust_to_best_window": "移除最佳窗口后仍领先",
}

STYLE = """
*{box-sizing:border-box}body,h1,h2,p{margin:0}body{background:#f5f6f2;color:#1b3331;
font:15px/1.62 system-ui,'Microsoft YaHei',sans-serif;font-variant-numeric:tabular-nums}
main{width:min(980px,100%);margin:auto;padding:25px 20px 38px}
header,.row,footer{display:flex;align-items:baseline;gap:6px 12px;justify-content:space-between;flex-wrap:wrap}
header span,.caps,footer,small{font-size:13px;color:#506863}header strong{color:#19554a;font-size:19px}
.hero{background:#123f38;color:#f6f9f8;padding:24px;margin-top:17px;border-radius:19px}
.hero .caps{color:#b5daca;letter-spacing:.05em}h1{font-size:clamp(21px,3vw,29px);
margin:7px 0 14px;line-height:1.3}h2{font-weight:700;font-size:18px;margin-bottom:8px}
.hero p{color:#e4efea;margin-top:10px}.tiles{display:grid;grid-template-columns:repeat(3,1fr);
gap:7px;margin:18px 0}.tiles>div{border-top:1px solid #62837e;padding-top:12px;font-size:13px;color:#c6e7dc}
.tiles b{display:block;color:#fff;font-size:clamp(19px,3.1vw,30px);font-weight:650}
.grid{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:14px;margin:14px 0}
section{border:1px solid #dae4df;border-radius:16px;background:white;padding:19px;min-width:0}
button{cursor:pointer;font:inherit;color:#155547;background:white;border:1px solid #d4e1db;
border-radius:9px;min-height:42px;padding:7px 11px}
button:focus-visible{outline:3px solid #ac6b25;outline-offset:2px}
.tabs{display:flex;gap:6px;margin:12px 0}.tabs button{flex:1}
.tabs button[aria-pressed=true]{background:#166353;color:white;border-color:#166353}
table{width:100%;border-collapse:collapse;text-align:right;margin:4px 0 12px}
th,td{padding:8px 2px;border-bottom:1px solid #e1e8e3}th{font-weight:600}
th:first-child,td:first-child{text-align:left}thead th{font-size:13px;color:#516963}
.good{color:#17614f}.bad{color:#98472d}.outcome{padding:12px;background:#ebf4f0;
border-radius:11px;font-weight:600;margin:8px 0}
ul{padding:0;margin:10px 0 0;list-style:none}
li{display:flex;justify-content:space-between;padding:9px 0;border-top:1px solid #e3ebe6;gap:6px}
li b{white-space:nowrap;font-size:14px}
.bar{display:grid;grid-template-columns:107px minmax(0,1fr) 62px;gap:6px;align-items:center;
width:100%;border:1px solid transparent;text-align:left;color:#294642;font-size:14px;padding:6px}
.bar:last-child{border-top:1px dashed #cbd9d2}.bar[aria-pressed=true]{border-color:#387969;background:#f0f7f3}
.bar .track{height:14px;position:relative;background:linear-gradient(to right,transparent calc(50% - .5px),
#bacdc6 calc(50% - .5px),#bacdc6 calc(50% + .5px),transparent calc(50% + .5px))}
.bar b{text-align:right;font-weight:600}.bar i{position:absolute;top:2px;height:10px;
background:#1f7b64;border-radius:2px}.bar i.down{background:#ae6143}
.detail{padding:15px;background:#edf3f1;border-radius:11px;
border:1px solid #d8e6df;box-shadow:0 4px 14px #13392b0e;margin-top:10px}
.detail strong{display:block;margin-top:4px;font-size:16px}
p+p{margin-top:9px}footer{padding:12px 2px}aside{margin:15px 0 4px}
@media(max-width:750px){main{padding:15px 12px 28px}.grid{grid-template-columns:1fr;gap:12px;margin:12px 0}
section,.hero{padding:15px}body{font-size:14px}h2{font-size:17px}.tiles>div{font-size:12px}
.tiles{gap:6px}.bar{grid-template-columns:100px minmax(0,1fr) 55px;font-size:13px;gap:4px}
header span,small,.caps{font-size:12px}.detail{padding:11px}.detail strong{font-size:15px}}
"""

SCRIPT = """
const data=JSON.parse(document.getElementById('data').textContent);
const fmt=(v, signed=true)=>(v>0 && signed?'+':'')+v.toFixed(2);
const costButtons=[...document.querySelectorAll('.tabs button')];
function costs(i) {
  costButtons.forEach((btn,j)=>btn.setAttribute('aria-pressed',String(i===j)));
  const [a,b,da,db]=data.costs[i];
  const numbers=[a,b,da,db];
  document.querySelectorAll('.changing').forEach((td,j)=>td.textContent=fmt(numbers[j])+'%');
  document.getElementById('gap').textContent='Q002 净收益差 '+fmt(a-b)+' 个百分点';
}
const periods=[...document.querySelectorAll('.bar')];
function choose(i) {
  periods.forEach((btn,j)=>btn.setAttribute('aria-pressed',String(i===j)));
  const [a,b,omit]=data.rows[i];
  const caption=(i===11?'尾段':'窗口 '+(i+1))+'　Q002 '+fmt(a)+'%　Q003 '+fmt(b)+'%';
  document.getElementById('caption').textContent=caption;
  document.getElementById('omit').textContent='同时去掉这段后，累计差 '+fmt(omit)+' 个百分点';
}
costButtons.forEach((btn,i)=>btn.onclick=()=>costs(i));
periods.forEach((btn,i)=>btn.onclick=()=>{
  choose(i);
  const detail=document.querySelector('.detail');
  if(detail.getBoundingClientRect().top<0) detail.scrollIntoView({block:'nearest'});
});
costs(0);choose(data.best);
"""


def _bars(rows):
    upper = max(abs(r["gap_pp"]) for r in rows) or 1.
    elements = []
    for i, r in enumerate(rows):
        g = r["gap_pp"]
        w = 49*abs(g)/upper
        left, shade = (50, "good") if g >= 0 else (50-w, "bad")
        label = " – ".join(date.fromisoformat(r[key]).strftime("%m/%d") for key in ("start", "end"))
        elements.append(f'<button class="bar"><span>{label}</span><span class="track" aria-hidden="true">'
                        f'<i class="{"down" if g < 0 else "up"}" style="width:{w:.5f}%;left:{left:.5f}%"></i></span>'
                        f'<b class="{shade}">{g:+.2f}</b></button>')
    return "".join(elements)


def render(report):
    pair.check(report["kind"] == "known_history" and report["approved_for_trading"] is False and
               report["forward_days"] == 0 and report["version"] == "a2-pair-v1", "unexpected_report")
    left, right = (report["test"]["matched"][s] for s in pair.PAIR)
    comp, windows = report["comparison"], report["windows"]
    pair.check(pair.judge(report["test"]["matched"], windows) == comp, "changed_gates")
    blocks = windows["rows"]
    index = next(i for i, r in enumerate(blocks) if r["end"] == windows["omitted_end"])
    pair.check(comp["decision"] == "insufficient_support" and comp["realized_risk_ratio"] > 1 and
               comp["drawdown_gap_pp"] < 0 and windows["without_best_pp"] < 0 < comp["gap_pp"]["0"]
               and (blocks[index]["start"], blocks[index]["end"]) == ("2026-06-08", "2026-07-06"),
               "historical narrative requires review")
    figures = []
    for i, row in enumerate(blocks):
        a, b = (math.prod(1+w[key]/100 for j, w in enumerate(blocks) if i != j)
                for key in ("q002_pct", "q003_pct"))
        figures.append([row["q002_pct"], row["q003_pct"], 100*(a-b)])
    pair.check(math.isclose(figures[index][2], windows["without_best_pp"], abs_tol=1e-8), "mismatched_window")
    costs = [[s["costs"][str(bps)][k] for k in ("return_pct", "drawdown_pct") for s in (left, right)]
             for bps in pair.BPS]
    encoded = json.dumps(dict(rows=figures, best=index, costs=costs), allow_nan=False).replace("<", "\\u003c")
    checks = "".join(f'<li>{label}<b class="{"good" if ok else "bad"}">{"通过" if ok else "未通过"}</b></li>'
                     for k, label in LABELS.items() for ok in [comp["gates"][k]])
    def line(title, key, unit="%"):
        return f'<tr><td>{title}</td><td>{left[key]:.2f}{unit}</td><td>{right[key]:.2f}{unit}</td></tr>'
    contribution = ""
    chips = sum(left["contribution_pp"][s]-right["contribution_pp"][s] for s in ("588170", "512480"))
    for c in pair.CODES:
        x, y = left["contribution_pp"][c], right["contribution_pp"][c]
        contribution += (f'<tr><td>{c}</td><td>{x:+.2f}</td><td>{y:+.2f}</td>'
                         f'<td class="{"bad" if x<y else "good"}">{x-y:+.2f}</td></tr>')
    original = left["unscaled_return_pct"]-right["unscaled_return_pct"]
    ratio = (comp["realized_risk_ratio"]-1)*100
    best_gap = blocks[index]["gap_pp"]
    components = report["follow_up"]["split_rows_total_pp"]
    return f"""<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none';script-src 'unsafe-inline';style-src 'unsafe-inline';base-uri 'none';form-action 'none'">
<title>观潮 · 两套趋势策略的风险对照</title><style>{STYLE}</style></head>
<body><main><header><strong>观潮　/　策略研究</strong><span>历史重放 · 不计入前瞻 · 未改变策略</span></header>
<div class="hero"><div class="caps">2026.01.05 – 12.17　/　232 个交易日</div>
<h1>同样的期初风险预算，伏击策略还领先多少？</h1>
<div class="tiles"><div>原收益差 · 百分点<b>{original:+.2f}</b></div>
<div>重算后 · 百分点<b>{comp["gap_pp"]["0"]:+.2f}</b></div>
<div>实际波动相对差<b>{ratio:+.1f}%</b></div></div>
<p>Q002 仍有收益优势，承担的波动和回撤也更大。去掉对它最有利的 20 个交易日后，领先消失。现有证据不足以支持复杂规则持续占优。</p></div>
<div class="grid"><section><h2>额外交易摩擦</h2><small>各档都已计原有佣金和滑点。选择每笔买卖再增加的成本。</small>
<div class="tabs"><button>原成本</button><button>+5 bp</button><button>+10 bp</button></div>
<table><thead><tr><th>指标</th><th>Q002 伏击</th><th>Q003 均线</th></tr></thead><tbody>
<tr><td>净收益</td><td class="changing"></td><td class="changing"></td></tr>
<tr><td>最大回撤</td><td class="changing"></td><td class="changing"></td></tr>
{line("日波动","daily_volatility_pct")}{line("平均仓位","mean_exposure_pct")}{line("双向换手","gross_turnover_pct")}
</tbody></table><div id="gap" class="outcome" aria-live="polite"></div><small>仅前两行随成本档变化。加成本时保留原成交路径。</small></section>
<section><h2>预先确定的五项检查</h2><small>用 2025 年下半年估计波动，2026 年开始前固定风险预算。实际波动允许相差 10%。</small>
<ul>{checks}</ul><aside>Q002 只把起始资金的 {left["initial_allocation_pct"]:.2f}% 交给策略，其余现金不计息。两套策略分别重算整手成交。</aside>
<small>期初预测风险接近，后续仓位随信号和盈亏变化。没有用 2026 年的表现反向修正比例。</small></section></div>
<div class="grid"><section><h2>哪段行情影响最大？</h2>
<p>原成本下，Q002 在 {windows["full_windows"]} 个完整窗口中胜出 {windows["wins"]} 次。向右表示 Q002 领先，单位为百分点。</p>
<small>选择一段，观察剔除它后的累计差。虚线下是最后 12 日。</small>
<div class="detail" aria-live="polite"><span id="caption"></span><strong id="omit"></strong></div>
<div class="bars">{_bars(blocks)}</div>
</section><section><h2>收益差来自哪些标的？</h2>
<small>按原成本和统一总本金计算。各项均为贡献百分点。</small>
<table><thead><tr><th>标的</th><th>Q002</th><th>Q003</th><th>差值</th></tr></thead><tbody>{contribution}</tbody></table>
<p>两只半导体 ETF 合计贡献差 {chips:+.2f} 个百分点，其余三只合计 {comp["gap_pp"]["0"]-chips:+.2f} 个百分点。表中列的是已有持仓的收益贡献，重新选池后的结果需另行验证。</p>
<aside><h2>拆分日复核</h2><p>6 月 8 日至 7 月 6 日，Q002 领先 {best_gap:.2f} 个百分点。两只 ETF 各自拆分日对该差值合计贡献 {components:+.3f} 个百分点，已按拆分后份额对账。</p></aside>
<aside><h2>这次研究的边界</h2><p>本页两段均为已知历史。移除某个窗口只排查收益集中度，没有重做成交。历史行情和基金份额可能被修订。</p>
<p>下一步用新的同批次样本继续验证。没有下单、实盘授权或收益承诺。</p></aside></section></div>
<footer>口径版本 A2 v1 · 计算前已登记<span>本地阅读 · 无网络请求</span></footer></main>
<script type="application/json" id="data">{encoded}</script><script>{SCRIPT}</script></body></html>"""


if __name__ == "__main__":
    if sys.argv[1:] != ["--run-history"]:
        raise SystemExit("Provide --run-history only.")
    print(render(pair.run()))

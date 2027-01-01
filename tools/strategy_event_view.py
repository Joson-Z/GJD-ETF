"""Portable A2 evidence view. Static, no scripts, fonts, analytics or external assets."""
from __future__ import annotations

from pathlib import Path
import sys

from tools import strategy_event_study as study
from tools.strategy_events import CATEGORIES

# Anchor the interpretation and labels to the reviewed output. Changed inputs need a new report.
DIGEST = "499d520eb829e0c6fdb206ca39e68069c0450f65aa7c81d533a084e431a19a5a"
FOLDER = Path(__file__).resolve().parents[1] / "data/_scratch/strategy-robustness/event-study-20270102"
TITLES = dict(zip(CATEGORIES, ("等数换仓", "仅买", "仅卖", "数量不等", "无成交", "退出延续", "非例行"), strict=True))
STYLE = """
*{box-sizing:border-box}html{--ink:#192e34;--mute:#4f676c;--sea:#075f58;--rust:#a44426;--line:#dce4e2;
color:var(--ink);background:#f4f5f2;font:15px/1.56 system-ui,"Microsoft YaHei",sans-serif;
font-variant-numeric:tabular-nums}body,h1,h2,h3,p{margin:0}main{max-width:960px;margin:auto;padding:0 20px 50px}
header,.line,.switch,.options,.option,.stats{display:flex;align-items:center}
header,.line,.switch{justify-content:space-between;gap:10px}header{padding:23px 0;color:var(--mute);font-size:13px}
header b{font-size:18px;color:var(--sea)}.hero{padding:28px;background:#0f373b;color:white;border-radius:16px}
.kicker{color:#84dfcd;font-size:12px;letter-spacing:.13em;font-weight:700}h1{font-size:clamp(22px,4.5vw,32px);line-height:1.36;
margin:8px 0 15px;text-wrap:balance}.hero p{color:#d6e8e6;max-width:52em}.stats{gap:18px;flex-wrap:wrap;margin-top:22px}
.stat{border-left:2px solid #76c4b0;padding-left:12px;flex:1}.stat b{font-size:26px;display:block}
.stat span{color:#d0e6e3;font-size:13px}.stat:last-child{flex-grow:1.25}section{margin-top:14px;background:#fff;border:1px solid var(--line);
border-radius:16px;padding:22px}h2{font-size:19px;line-height:1.4}h2 small{color:var(--sea);display:block;
font-size:12px;letter-spacing:.1em;margin-bottom:7px}h3{font-size:15px;margin:19px 0 9px}p,footer,.muted{color:var(--mute)}
p{margin-top:9px;font-size:14px}.warn{color:#8a381b;background:#fff4e5;padding:10px;border-radius:9px}
.switch{padding:12px 0;background:#f4f5f2;flex-wrap:wrap;position:sticky;top:0;z-index:1;font-size:13px}
.switch+section{margin-top:0}.options{background:#e1e8e5;border-radius:10px;padding:3px;gap:1px}
.option{position:relative;cursor:pointer}.option input{position:absolute;opacity:0;inset:0;width:100%;height:100%;cursor:pointer;
margin:0}.option span{padding:8px 15px;white-space:nowrap;font-size:14px;font-weight:600;border-radius:8px}
input:checked+span{background:var(--sea);color:white}input:focus-visible+span,summary:focus-visible{outline:3px solid #ab5d21}
[data-cost],[data-period]{display:none}main:has(#cost0:checked) [data-cost="0"],main:has(#cost5:checked) [data-cost="5"],
main:has(#cost10:checked) [data-cost="10"]{display:inline}main:has(#period0:checked) [data-period="0"],
main:has(#period1:checked) [data-period="1"]{display:block}.choose{margin:26px 0 12px;flex-wrap:wrap}
table{border-collapse:collapse;width:100%;margin-top:10px;font-size:14px}td,th{text-align:right;padding:9px 3px;
border-bottom:1px solid var(--line)}td:first-child,th:first-child{text-align:left}
th{font-size:12px;color:var(--mute);font-weight:600}td small{display:block;color:var(--mute)}
.pos{color:var(--sea)}.neg{color:var(--rust)}.num{font-weight:650}.track{height:14px;border-radius:3px;
background:#e7eeec;margin:6px 0 13px;overflow:hidden}.fill{height:100%;background:var(--sea)}
.tension{background:#af502f}details{margin-top:15px;border-top:1px solid var(--line);padding:12px 0 0}
summary{cursor:pointer;color:var(--sea);font-weight:650;min-height:32px;font-size:14px}.row{display:grid;
grid-template-columns:1fr 1fr 1fr;align-items:center;gap:5px;border-bottom:1px solid var(--line);padding:9px 0;
font-size:13px}.row>:last-child{text-align:right}.row small{color:var(--mute);display:block}
footer{padding:20px 2px;overflow-wrap:anywhere;font-size:13px}.split{display:grid;grid-template-columns:1fr 1fr;gap:18px}
@media(max-width:680px){main{padding:0 11px 36px}.hero,section{padding:16px}.stats{gap:14px}.stat{flex-basis:38%;
padding-left:9px}.stat b{font-size:22px}.stat span{font-size:12px}td,th{font-size:12px;padding:9px 1px}th{font-size:11px}
h2{font-size:17px}.split{grid-template-columns:1fr;gap:0}.option span{padding:10px 12px;font-size:13px}.switch{gap:5px}
.line,.switch{font-size:12px}.row{font-size:12px}.choose .options{width:100%}.choose label{flex:1}
.choose span{width:100%;text-align:center}.choose{gap:9px}header{font-size:12px;padding:16px 1px}}
@media(max-width:365px){.switch .options{width:100%}.switch label{flex:1}.switch span{width:100%;text-align:center}
.hero,section{padding:13px}header b{font-size:15px}.stat b{font-size:20px}.row{font-size:11px}}
@media print{[data-period]{display:block!important}.switch{position:static}section,.hero{break-inside:avoid}
body{print-color-adjust:exact}}
"""


def _options(key, pairs, default, caption):
    controls = []
    for identifier, text in pairs:
        checked = " checked" if identifier == default else ""
        controls.append(f'<label class="option"><input type="radio" name="{key}" id="{key}{identifier}"'
                        f' value="{identifier}"{checked}><span>{text}</span></label>')
    return f'<div class="options" role="group" aria-label="{caption}">{"".join(controls)}</div>'


def _number(value, digits=2, suffix=""):
    if value is None:
        return "待观察"
    return f'<b class="num {"pos" if value >= 0 else "neg"}">{value:+.{digits}f}{suffix}</b>'


def _cost(fn, digits=2, suffix=""):
    return "".join(f'<span data-cost="{b}">{_number(fn(str(b)), digits, suffix)}</span>'
                   for b in (0, 5, 10))


def _table(labels, rows):
    head = "".join(f'<th scope="col">{t}</th>' for t in labels)
    body = "".join("<tr>"+"".join(f"<td>{value}</td>" for value in cells)+"</tr>" for cells in rows)
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"


def _shield(x):
    z = x["by_cost"]
    span = z["0"]["values"]["Q001"]["worst20_span"]
    rows = []
    for key, label in (("drawdown_pct", "最大回撤"), ("worst20_pct", "最差20日"),
                       ("weak_mean_pct", "弱日均值"), ("strong_mean_pct", "强日均值"), ("return_pct", "总收益")):
        cells = [_cost(lambda b: z[b]["values"][s][key], 3, "%") for s in ("Q001", "Q003")]
        rows.append([label, *cells, _cost(lambda b: z[b]["differences_pp"][key], 3)])
    metrics = _table(("2026 段", "Q001", "Q003", "差值"), rows)
    base = x["estimation"]
    controls = _table(("原费率", "Q001 护盾", "Q003 均线"),
                      [[name, *[f"{base[n][k]:.3f}%" for n in ("Q001", "Q003")]]
                       for k, name in (("initial_pct", "期初预算"), ("realized_pct", "实际日波动"),
                                       ("mean_exposure_pct", "平均仓位"), ("unscaled_drawdown_pct", "原预算回撤"))])
    return f"""<section id="shield"><h2><small>01　护盾和均线　/　2026 段</small>回撤略小，弱市日仍跌得更多</h2>
<p>以 2025 下半年日波动设定相同期初风险预算，重新撮合。差值为护盾减均线，单位为百分点。</p>{metrics}
<p>同池等额持有组合涨跌两端各取 {x["tail_count"]} 天。原费率下，两者最差的连续 20 日都是 {span[0][5:]} 至 {span[1][5:]}。</p>
<p class="warn">三档费用下，三项下行指标都只改善两项。弱市日没有体现一致保护。</p>
<details id="allocation"><summary>期初预算和实际波动</summary>{controls}
<p>预算为可供规则使用的期初比例，余款留作现金。加费沿用原成交路径。</p></details></section>"""


def _left(left):
    groups = (("closed", "已结束"), ("open", "期末持有"), ("reserve", "用过备用"), ("regular", "未用备用"))
    totals = left["totals"]
    rows = [[label, totals[k]["count"], _number(totals[k]["pnl_pp"])] for k, label in groups]
    summary = _table(("按轮次分组", "轮数", "贡献 · 百分点"), rows)
    exits = '<p class="warn">本段没有实际紧急退出，无法比较退出后的持有结果。</p>'
    if left["exits"]:
        cases = []
        for ex in left["exits"]:
            effects = [ex["horizons"][h]["effect_pp"] for h in ("5", "20")]
            cases.append([ex["day"][5:], ex["code"], *[_cost(z.get) if z else "未走完" for z in effects]])
        exits = (_table(("退出日", "代码", "后5日", "后20日"), cases)
                 + '<p class="warn">仅 3 个不同退出日。两个期限各有 1 次减少损失，2 次少得收益。只看个案。</p>')
    names = dict(emergency="紧急退出", profit="止盈", open="期末持有")
    history = []
    for c in sorted(left["cycles"], key=lambda v: (v["start"], v["code"])):
        history.append(f'<div class="row"><span>{c["code"]}<small>{names[c["state"]]}</small></span>'
                       f'<span>{c["start"][5:]} – {c["last_mark"][5:]}<small>备用 {c["crash_count"]} 次</small></span>'
                       f'<span>{_number(c["pnl_pp"], 3)}<small>{c["sessions"]} 个交易日</small></span></div>')
    return f"""<section><h2><small>02　Q004 左侧</small>已结束和仍持有的轮次都计入结果</h2>
<p>本段原费率收益 {_number(left["return_pct"], 2, "%")}。前两行和后两行分别加回总收益，四行不可相加。</p>
{summary}<p>止盈结束 {left["profit_closures"]} 轮，备用成交 {left["active_reserve_buys"]} 次。
空仓暂停 {left["flat_pauses"]} 个标的日，持有但未能退出 {left["blocked_slot_days"]} 个标的日。</p>
<h3>紧急退出和继续持有相比</h3><p>表内按所选费用计算，每笔差额以卖出毛额为基数，单位为百分点。正值表示退出减少损失。</p>
{exits}<details class="cycles"><summary>逐轮查看起止日与原费率贡献 · {len(history)} 轮</summary>
<p>起止日期为月日，持有中的轮次以期末收盘标价。贡献单位为百分点。</p>{"".join(history)}</details></section>"""


def _rotation(x):
    counts = x["counts"]
    cases = []
    for z in x["switches"]:
        cases.append([z["day"][5:], "、".join(z["sold"]), "、".join(z["bought"]),
                      _cost(z["effect_pp"].get, 3) if z["effect_pp"] else "未走完"])
    if cases:
        sample = _table(("执行日", "换出", "换入", "差额"), cases)
    else:
        sample = '<p class="warn">本段没有合格换仓，胜率和差额均无法评价。</p>'
    cal = []
    for v in x["calendar"]:
        def fmt(field):
            return "、".join(v[field]) or "—"
        cal.append(f'<div class="row" data-kind="{v["kind"]}"><span>{v["day"]}'
                   f'<small>{TITLES[v["kind"]]}</small></span>'
                   f'<span>出　{fmt("sold")}<small>入　{fmt("bought")}</small></span>'
                   f'<span>{v["signal"]}<small>{fmt("selected")}</small></span></div>')
    return f"""<section><h2><small>03　Q005 轮动</small>{x["scheduled"]} 个例行执行日，{x["review"]["complete"]} 次可比换仓</h2>
<p>仅买 {counts["only_buy"]} 次，仅卖 {counts["only_sell"]} 次，买卖数量不等 {counts["uneven"]} 次，
无成交 {counts["no_fill"]} 次。只比较同日、等数、无延续退出且周末终点可见的换仓。</p>
{sample}<p>差额是等额换入相对继续持有换出标的的周末表现，单位为百分点。已计所选费用，不能相加当成组合收益。</p>
<details class="calendar"><summary>逐日核对排名与实际成交 · {len(cal)} 项</summary>
<p>左列为执行日和分类，中列为模拟换出与换入，右列为信号日及入选代码。横线代表空集。</p>{"".join(cal)}</details></section>"""


def _concentration(seg):
    v = seg["rotation"]["concentration"]
    h = seg["overlap"]
    both_pct = v["both_pct"]
    zero = v["holding_days"]-v["semiconductor_days"]
    one = v["semiconductor_days"]-v["both_days"]
    days = seg["sessions"]
    return f"""<section><h2><small>风险来源　/　{seg["start"]} 至 {seg["end"]}</small>Q005 的两只半导体 ETF</h2>
<div class="split"><div><h3>有仓位的 {v["holding_days"]} 天</h3>
<div class="line"><span>同时持有 {v["both_days"]} 天</span><b>{both_pct:.1f}%</b></div>
<div class="track"><div class="fill tension" style="width:{both_pct:.3f}%"></div></div>
<p>仅持一只 {one} 天，两只都没持有 {zero} 天。两只合计权重峰值为 {v["peak_pct"]:.2f}%。</p></div>
<div><h3>全部 {days} 个交易日</h3>
<div class="line"><span>五套同向 {h["all_five"]} 天</span><b>{100*h["all_five"]/days:.1f}%</b></div>
<div class="track"><div class="fill" style="width:{100*h["all_five"]/days:.3f}%"></div></div>
<p>同向指每套都持有这两只中的至少一只。同一天持有两只，只计一套。</p></div></div>
<h3>原费率下最大回撤发生在 {v["peak"][5:]} 至 {v["trough"][5:]}</h3>
<p>从峰值到谷底，组合变动 {_number(v["drawdown_pct"],2,"%")}，其中两只合计贡献
{_number(v["drawdown_contribution_pp"])} 个百分点。全段两只合计贡献 {_number(v["return_contribution_pp"])} 个百分点。</p>
<details class="distribution"><summary>每天有几套策略持有半导体 ETF</summary>
{_table(("持有套数", "天数", "占整段交易日"),[[n, k, f"{100*k/days:.1f}%"] for n,k in enumerate(h["number_exposed_days"])])}
</details></section>"""


def render(report):
    # Templates use only the exact, closed-set report. Never interpolate user-provided labels or JSON.
    study.check(study.result_digest(report) == DIGEST, "unreviewed_or_changed_result")
    recent = report["segments"][1]["rotation"]["concentration"]
    parts = []
    for i, s in enumerate(report["segments"]):
        parts.append(f'<article data-period="{i}">'+_concentration(s)+_left(s["left"])+_rotation(s["rotation"])
                     +'</article>')
    fees = _options("cost", [(0, "原费率"), (5, "+5 bp"), (10, "+10 bp")], 0, "每边额外费用")
    periods = _options("period", [(0, "2025 下半年"), (1, "2026 至 12.17")], 1, "分段回放")
    return f"""<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none';style-src 'unsafe-inline';base-uri 'none';form-action 'none'">
<title>观潮 · 三套策略的风险来源</title><style>{STYLE}</style></head>
<body><main><header><b>观潮　/　研究</b><span>已知历史回放 · 不计入前瞻</span></header>
<div class="hero"><div class="kicker">策略复核　/　2027.01.02</div>
<h1>轮动策略跌得最深时，风险集中在哪儿？</h1>
<p>2026 年 6 月 30 日至 7 月 17 日，Q005 从峰值到谷底的净损失全部来自两只半导体 ETF，代码为 588170 和 512480。</p>
<div class="stats"><div class="stat"><b>{recent["both_days"]} / {recent["holding_days"]} 天</b><span>两只同持 / 有仓位</span></div>
<div class="stat"><b>{recent["drawdown_pct"]:.2f}%</b><span>组合最大回撤</span></div>
<div class="stat"><b>0 次</b><span>2026 年可比换仓</span></div></div></div>
<div class="switch"><b>每边额外费用</b>{fees}</div>{_shield(report["shield"])}
<div class="line choose"><b>切换 Q004 与 Q005 的历史区间</b>{periods}</div>{"".join(parts)}
<footer>两段独立起算。H00300 数据不完整，暂停相应排名。0、5、10 个基点只改变护盾对照与退出、换仓的费用假设。
两段可比换仓分别只有 2 次和 0 次，未达到每段 5 个不同日期的要求。点击切换需要支持 :has 的浏览器。
<br>方案 {study.PLAN}　·　结果 SHA-256　{DIGEST}</footer></main></body></html>"""


def main(argv=None):
    if (sys.argv[1:] if argv is None else argv) != ["--run-history"]:
        print("Expected --run-history only.", file=sys.stderr)
        return 2
    page = render(study.run()).encode("utf-8")
    study.check(FOLDER.resolve() == FOLDER, "output_directory")
    FOLDER.mkdir(parents=True, exist_ok=True)
    target = FOLDER / "comparison.html"
    if target.exists():
        study.check(target.resolve() == target and target.is_file() and target.stat().st_nlink == 1
                    and target.read_bytes() == page, "refuse_unrelated_output")
    else:
        with target.open("xb") as out:
            out.write(page)
    print("Verified offline comparison.html", DIGEST)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

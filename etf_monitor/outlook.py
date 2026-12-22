"""QQ reading view. No API calls, no position data, no changes to delivery state."""
from __future__ import annotations

import json
import logging
import math
import re
from datetime import date, datetime, timedelta
from pathlib import Path

from .calendar import CalendarUnavailable, TradingCalendar
from .core import CLOSE, PREMARKET, SHANGHAI, at, session_ends

LOG = logging.getLogger(__name__)
FILE = 'guanchao-outlook-v1.json'
HEADER = '【观潮简读】'
DIVIDER = '\n\n──── 完整归档 ────\n'
BROAD = ('510300', '510500', '512100')
FOCUS = '588170'
AI = '515980'
MIN_SAMPLE = 20


def read_packet(path: Path, cutoff: datetime, valid_days):
    try:
        with path.open('rb') as f:
            import os
            arrived = datetime.fromtimestamp(os.fstat(f.fileno()).st_mtime, SHANGHAI).replace(tzinfo=None)
            if arrived > cutoff:
                return None
            data = json.loads(f.read(65537))
        if data['version'] != 1 or data['day'] not in {str(d) for d in valid_days}:
            return None
        if data['focus']['code'] != FOCUS:
            return None
        return data
    except (OSError, KeyError, TypeError, ValueError):
        return None


def following(db, settings, day):
    calendar = TradingCalendar(db, settings)
    # A missing future calendar must not block or refresh inside the report transaction.
    calendar.refresh_attempted = True
    for offset in range(1, 17):
        candidate = day + timedelta(days=offset)
        try:
            if calendar.is_open(candidate):
                return candidate
        except CalendarUnavailable:
            break
    return None


def prices(db, settings, times):
    rows = db.execute(
        'SELECT code,ended,close FROM bars WHERE provider IN (?,?) AND ended IN ('
        + ','.join('?' for _ in times) + ') ORDER BY provider=?',
        (settings.provider, settings.fallback_provider, *times, settings.provider))
    return {(c,t):float(p) for c,t,p in rows if p and p>0 and math.isfinite(p)}


def clean(value, size):
    value = re.sub(r'https?://\S+', '', ' '.join(str(value).split()))
    return value if len(value)<=size else value[:size-1]+'…'


def history_line(broad, count):
    n,w,mid = broad['groups'][count]
    if n < MIN_SAMPLE:
        return f'历史同类仅 {n} 天，样本偏少，暂不比较。'
    base = broad['baseline'][2]
    return (f'过去三只中同样有 {count} 只下跌的 {n} 天，次日 510300 上涨 {w} 次，'
            f'涨跌中位数 {mid:+.2f}%（全部可比日 {base:+.2f}%）。')


def focus_line(packet):
    f = packet['focus']
    r = f['rates'][-1]
    stamp = packet['day'][5:]
    if r is None or not f['last']:
        return f'{stamp} 设备份额或价格缺数，暂停判断。'
    if r == 0:
        return f'{stamp} 设备份额变化接近零。'
    price = {'+':'上涨', '-':'下跌', '=':'持平'}[f['last'][0]]
    text = f'{stamp} 设备{price}，份额 {r:+.2f}%。'
    trial = f['study'][0]
    if trial['now'] is True:
        (n,w,m), (k,_,base) = trial['trials'][0]
        text += '连续两天下跌扩份。'
        if min(n,k) < MIN_SAMPLE:
            text += f'次日收盘起算 5 日，去重后同类 {n} 次、对照 {k} 次，样本有限。'
        else:
            text += f'同类 {n} 次，次日收盘起 5 日中位 {m:+.2f}%，其余下跌扩份日 {base:+.2f}%。'
    return text


def evidence(content, packet, day):
    lines = content.splitlines()
    events = []
    if '机构披露' in lines:
        for line in lines[lines.index('机构披露')+1:]:
            if not line:
                break
            if line.startswith('• '):
                events.append(clean(line[2:],54))
    if events:
        title = '历史披露回顾' if '历史回顾（回溯最近' in content else '机构披露'
        return f'{title} {len(events)} 条，'+'、'.join(events[:2])+'。披露日与操作日可能不同。'
    if packet and (policy:=packet.get('policy')):
        delta=(day-date.fromisoformat(policy['day'])).days
        if 0<=delta<=14 and policy['day']<=packet['day']:
            return (f"政策跟踪 {policy['day'][5:]} · {clean(policy['stage'],10)}｜"
                    f"{clean(policy['title'],32)}。留意后续执行公告。")
    return '跟踪央行工具操作和汇金正式披露，成交放大无法确认买方。'


def view(db, settings, day, slot, history, content, packet):
    morning = slot == PREMARKET
    closing = slot == CLOSE
    quote_day = history[0] if morning else day
    baseline = history[1:] if morning else history
    cutoff = at(day,slot)
    last = max(t for t in session_ends(quote_day) if t<=cutoff).isoformat()
    times = [at(d,CLOSE).isoformat() for d in baseline[:6]]
    table = prices(db, settings, [last,*times])

    def change(code, pos=0):
        a = table.get((code,last))
        b = table.get((code,times[pos])) if pos<len(times) else None
        if not a or not b or (pos==0 and abs(a/b-1)>.21):
            return None
        return (a/b-1)*100

    def fmt(value):
        return '待补' if value is None else f'{value:+.2f}%'

    moves = [change(c) for c in BROAD]
    down = sum(v is not None and v<0 for v in moves)
    complete = all(x is not None for x in moves)
    target = following(db,settings,day) if closing else day
    label = '下个交易日' if closing else '今日盘前' if morning else '盘中观察'
    target_text = f'{target:%m-%d} 周{"一二三四五六日"[target.weekday()]}' if target else '日历待核'
    out=[f'{HEADER}{label} · {target_text}',
         f'{quote_day:%m-%d} {last[11:16]} 较前收｜宽基 ETF',
         '300 '+fmt(moves[0])+'　500 '+fmt(moves[1])+'　1000 '+fmt(moves[2])]
    if not complete:
        out.append('宽基数据未齐，暂不判断市场方向。')
    elif down==3:
        out.append('三只齐跌，先看回升能否从个别方向扩散。')
    elif moves[0]>0 and all(v<0 for v in moves[1:]):
        out.append('大盘走强，中小盘仍弱。只看沪深300会高估修复范围。')
    elif all(v>0 for v in moves):
        out.append('三只齐涨，留意尾盘或下一个交易日能否守住涨幅。')
    else:
        out.append('宽基走势分化，观察中小盘能否和大盘同向走强。' if down else
                   '三只均未下跌，留意上涨能否持续。')
    out += ['', '【科技】半导体设备 588170 '+fmt(change(FOCUS))+'，人工智能 515980 '+fmt(change(AI))]
    if closing or morning:
        if packet:
            if packet['day'] == str(quote_day):
                out.append(focus_line(packet))
            else:
                out.append(f"{quote_day:%m-%d} 份额尚未核齐，最近快照为 {packet['day'][5:]}，暂停价份判断。")
        else:
            out.append(f'{quote_day:%m-%d} 份额快照未就绪，不能据成交量推断净申购。')
        out.extend(['','【历史参照】'])
        if complete and packet:
            out.append(history_line(packet['broad'],down))
            out.append(f"样本从 {packet['start'][:7]} 起，历史频率不代表明日概率。")
        else:
            out.append('较 5 个交易日前，设备 '+fmt(change(FOCUS,4))+'，AI '+fmt(change(AI,4))+'。同类统计待补。')
    else:
        spike = next((s[2:] for s in content.splitlines()
                      if s.startswith('• ') and '历史同期' in s and '倍' in s),None)
        if spike:
            out.append('本时段放量｜'+clean(spike,75))
        out.append('放量只表示交易活跃，份额需等交易所披露。')
    out+=['','【核对事项】']
    if complete:
        out.append('① 看 500、1000 能否同时收涨。仅 300 走强，仍属局部修复。'
                   if down else '① 看三只宽基能否同步收涨。若转为普跌，修复未能持续。')
    else:
        out.append('① 等三只宽基行情补齐，再核对强弱。')
    level = table.get((FOCUS,last))
    if closing or morning:
        if level:
            out.append(f'② 看设备能否收在 {level:.3f} 以上。份额变化以交易所披露为准。')
        else:
            out.append('② 等设备收盘价补齐，再与前一交易日比较。')
    else:
        out.append('② 收盘核对设备与 AI 能否同步走强，减少盘中冲高的干扰。')
    if closing or morning or '机构披露\n• ' in content:
        out.append(evidence(content,packet,day))
    if closing or morning:
        out.append('ETF 份额无法识别买方。')
    if morning:
        south = next((s for s in content.splitlines() if '南向合计' in s),None)
        if south:
            out.append('港股通 · '+clean(south,60))
    notes=[]
    if '公告覆盖受限' in content:
        notes.append('公告覆盖不全')
    if any(x in content for x in ('行情采集异常','行情缺失时段数','窗口末线暂缺','本窗口缺少')):
        notes.append('部分行情缺失')
    if '行情含备用源' in content:
        notes.append('含备用源')
    if notes:
        out.append('⚠ '+'，'.join(notes))
    return '\n'.join(out)


def attach(db, settings, day, slot, history, content):
    """Freeze at creation. A retry must never regenerate a message with later data."""
    try:
        if not history or content.startswith(HEADER):
            return content
        packet = read_packet(settings.db_path.with_name(FILE), at(day,slot),
                             [history[0]] if slot==PREMARKET else [day,history[0]])
        brief = view(db,settings,day,slot,history,content,packet)
        return brief+DIVIDER+content
    except Exception as exc:
        LOG.warning('观潮简读生成失败，保留原简报 (%s)', type(exc).__name__)
        return content


def extract(content):
    head,sep,_ = content.partition(DIVIDER)
    return head if sep and head.startswith(HEADER) else None

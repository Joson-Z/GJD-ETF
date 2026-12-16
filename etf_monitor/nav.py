"""Official, dated NAV observations, independent of intraday quote collection."""
import math
from pathlib import Path
import re
import tomllib
from datetime import date, datetime
from urllib.parse import parse_qs, urlparse

import requests
from bs4 import BeautifulSoup

from .core import CLOSE, at
from .followup import prices


OFFICIAL_HOSTS = {'www.chinaamc.com.cn', 'www.chinaamc.com', 'www.thfund.com.cn',
                  'www.dbfund.com.cn', 'www.dfa66.com', 'www.efunds.com.cn',
                  'www.nffund.com'}
SCHEMA = '''CREATE TABLE IF NOT EXISTS fund_nav (
    code TEXT NOT NULL, nav_day TEXT NOT NULL, unit_nav REAL NOT NULL,
    daily_return REAL, source_url TEXT NOT NULL, observed_at TEXT NOT NULL,
    PRIMARY KEY(code, nav_day, observed_at)
);'''


def load(filename='holdings.toml'):
    if not Path(filename).exists():
        return []
    with open(filename, 'rb') as handle:
        funds = tomllib.load(handle).get('funds', [])
    codes = set()
    for fund in funds:
        code = fund.get('code', '')
        if code and (not re.fullmatch(r'[0-9]{6}', code) or code in codes):
            raise ValueError('持仓代码须为唯一的六位代码')
        if code:
            codes.add(code)
        url = fund.get('nav_url', '')
        if url and (urlparse(url).scheme != 'https' or urlparse(url).hostname not in OFFICIAL_HOSTS):
            raise ValueError('净值来源须为支持的基金公司 HTTPS 官网')
    return funds


def parse_table(html, code, source_url, observed_at):
    """Explicit column headers prevent assets, cumulative NAV and dates being confused."""
    soup = BeautifulSoup(html, 'html.parser')
    results = []
    shared_headers = None
    single_fund = (urlparse(source_url).hostname in {'www.chinaamc.com.cn', 'www.chinaamc.com'}
                   and parse_qs(urlparse(source_url).query).get('fundcode') == [code])
    for table in soup.find_all('table'):
        # ChinaAMC renders its fixed header and scrollable body as adjacent tables.
        headers = shared_headers if single_fund else None
        for tr in table.find_all('tr'):
            cells = [c.get_text(' ', strip=True) for c in tr.find_all(['td', 'th'])]
            cells = [{'基金净值(元)': '单位净值', '日涨跌幅': '日增长率', '昨日': '日增长率',
                      '日涨跌': '日增长率'}.get(c, c) for c in cells]
            if '净值日期' in cells and '单位净值' in cells:
                headers = cells
                shared_headers = cells
                continue
            if headers is None or len(cells) != len(headers):
                continue
            row = dict(zip(headers, cells))
            if '基金代码' in row and row['基金代码'] != code:
                continue
            if '基金代码' not in row and '基金名称' in row and not re.search(r'(?<!\d)' + code + r'(?!\d)', row['基金名称']):
                continue
            if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', row.get('净值日期', '')):
                continue
            day = date.fromisoformat(row['净值日期'])
            value = float(row['单位净值'].replace(',', ''))
            if day > observed_at.date() or not math.isfinite(value) or value <= 0:
                raise ValueError('官网净值日期或数值无效')
            rate = row.get('日增长率', row.get('日涨幅', ''))
            change = float(rate.rstrip('%')) / 100 if rate.endswith('%') else None
            if change is not None and not math.isfinite(change):
                raise ValueError('官网涨跌幅无效')
            results.append((code, day.isoformat(), value, change, source_url, observed_at.isoformat()))
    if not results:
        raise ValueError('官网未返回可识别的净值表，需配置该公司的适配器')
    return results


def collect(db, funds, now):
    errors = []
    for fund in funds:
        if not fund.get('code') or not fund.get('nav_url'):
            continue
        try:
            response = requests.get(fund['nav_url'], timeout=(5, 12), allow_redirects=False)
            if response.status_code != 200:
                raise ValueError(f'官网 HTTP {response.status_code}')
            response.encoding = response.apparent_encoding
            rows = parse_table(response.text, fund['code'], fund['nav_url'], now)
            with db:
                db.executemany('INSERT OR IGNORE INTO fund_nav VALUES (?,?,?,?,?,?)', rows)
        except (requests.RequestException, ValueError) as exc:
            errors.append(f"{fund['name']} {type(exc).__name__}")
    return errors


def lines(db, settings, funds, cutoff):
    output = ['持仓净值核对｜按净值归属日对齐，境内 ETF 仅供参考']
    for fund in funds:
        code = fund.get('code')
        if not code:
            output.append(f"• {fund['name']}｜代码/份额类别待确认")
            continue
        row = db.execute('SELECT * FROM fund_nav WHERE code=? AND observed_at<=? AND nav_day<=? '
                         'ORDER BY nav_day DESC, observed_at DESC LIMIT 1',
                         (code, cutoff.isoformat(), cutoff.date().isoformat())).fetchone()
        if not row:
            status = '官方净值来源待适配' if not fund.get('nav_url') else '官方净值待公布/采集'
            output.append(f"• {fund['name']} {code}｜{status}")
            continue
        nav_day = date.fromisoformat(row['nav_day'])
        change = '官网未提供日涨跌幅（分红/拆分需核对）' if row['daily_return'] is None else f"官方日涨跌 {row['daily_return']:+.2%}"
        if row['daily_return'] is None:
            previous_nav = db.execute('SELECT nav_day, unit_nav FROM fund_nav WHERE code=? AND nav_day<? '
                                      'AND observed_at<=? ORDER BY nav_day DESC, observed_at DESC LIMIT 1',
                                      (code, row['nav_day'], cutoff.isoformat())).fetchone()
            if previous_nav:
                change = (f"较 {previous_nav['nav_day']} 单位净值 {row['unit_nav'] / previous_nav['unit_nav'] - 1:+.2%}"
                          '（未复权，分红/拆分需核对）')
        proxy = fund.get('proxy', '')
        compared = '代表 ETF 无同日可比数据'
        if proxy in settings.groups:
            from .calendar import TradingCalendar
            calendar = TradingCalendar(db, settings)
            if calendar.is_open(nav_day):
                previous = calendar.previous(nav_day, 1)[0]
                values = prices(db, settings, at(previous, CLOSE), at(nav_day, CLOSE))
                etf = settings.groups[proxy][0]
                before, after = (values.get((etf, at(d, CLOSE).isoformat())) for d in (previous, nav_day))
                if before and after:
                    compared = f'同日 {proxy} {after / before - 1:+.2%}'
        stale = '（非本期日期）' if nav_day < cutoff.date() else ''
        output.append(f"• {fund['name']} {code}｜净值归属 {nav_day}{stale}｜单位净值 {row['unit_nav']:.4f}｜{change}｜{compared}")
    return output

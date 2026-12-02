import tempfile
import unittest
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

from etf_monitor import followup, market, nav
from etf_monitor.__main__ import render_report
from etf_monitor.calendar import TradingCalendar
from etf_monitor.core import Settings, at, connect


DAY = date(2026, 11, 27)


class FollowupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(self.temp.cleanup)
        self.settings = replace(Settings.load('monitor.toml', str(Path(self.temp.name) / 'test.sqlite')),
                                groups={'科创50': ('588000', '588080'), '人工智能': ('515980',),
                                        '半导体设备材料': ('588170',), '沪深300': ('510300',)})
        self.context = connect(self.settings.db_path)
        self.db = self.context.__enter__()
        self.addCleanup(lambda: self.context.__exit__(None, None, None))
        followup.initialize(self.db)
        self.db.executescript(nav.SCHEMA)
        self.calendar = TradingCalendar(self.db, self.settings)

    def bar(self, code, day, slot, value, provider='sina', amount=100):
        market.put_bars(self.db, provider, [market.Bar(code, at(day, slot), value, value, 1, amount)])

    def test_group_equal_weight_related_and_missing_endpoint(self):
        for code, start, end in [('588000', 1, 1.1), ('588080', 2, 2.4), ('515980', 1, 1.05)]:
            self.bar(code, DAY, '14:55', start)
            self.bar(code, DAY, '15:00', end)
        # Primary must beat fallback even when inserted earlier.
        self.bar('588000', DAY, '15:00', 9, 'akshare')
        spike = market.Spike('科创50', at(DAY, '14:55'), 1, 6, 0.1, 20)
        lines = '\n'.join(followup.anomaly_lines(self.db, self.settings, DAY, '15:00', [spike, spike], self.calendar))
        self.assertIn('+15.00%', lines)
        self.assertIn('人工智能｜+5.00%', lines)
        self.assertIn('半导体设备材料｜待确认', lines)
        self.assertEqual(lines.count('• 科创50'), 1)
        self.db.execute("DELETE FROM bars WHERE code='588080' AND ended=?", (at(DAY, '15:00').isoformat(),))
        lines = '\n'.join(followup.anomaly_lines(self.db, self.settings, DAY, '15:00', [spike], self.calendar))
        self.assertIn('待确认（起止行情缺线）', lines)

    def test_terminal_signal_follows_next_session_across_weekend(self):
        spike = market.Spike('科创50', at(DAY, '15:00'), 1, 6, 0.1, 20)
        followup.record_close(self.db, self.settings, DAY, [], [spike])
        followup.record_close(self.db, self.settings, DAY, [], [spike])
        self.assertEqual(self.db.execute('SELECT count(*) FROM anomaly_signals').fetchone()[0], 1)
        lines = '\n'.join(followup.anomaly_lines(self.db, self.settings, DAY, '15:00', [spike], self.calendar))
        self.assertIn('最后五分钟', lines)
        monday = date(2026, 11, 30)
        for code in ('588000', '588080'):
            self.bar(code, DAY, '15:00', 1)
            self.bar(code, monday, '09:35', 1.02)
            self.bar(code, monday, '11:00', 2)
        lines = '\n'.join(followup.anomaly_lines(self.db, self.settings, monday, '11:00', [], self.calendar))
        self.assertIn('11-30 09:35｜+2.00%', lines)

    def test_candidates_first_entry_horizons_and_no_intraday_lookahead(self):
        history = self.calendar.previous(DAY, 20)
        for d in [*history, DAY]:
            self.bar('588000', d, '15:00', 0.9 if d == DAY else 1)
            self.bar('510300', d, '15:00', 1)
        followup.record_close(self.db, self.settings, DAY, history, [])
        followup.record_close(self.db, self.settings, DAY, history, [])
        monday = date(2026, 11, 30)
        self.bar('588000', monday, '15:00', 0.99)
        self.bar('510300', monday, '15:00', 1.02)
        text = '\n'.join(followup.candidate_lines(self.db, self.settings, monday, self.calendar))
        self.assertIn('1日 +10.00%，较沪深300 +8.00%', text)
        self.assertIn('3日 待到期', text)
        text = '\n'.join(followup.candidate_lines(self.db, self.settings, monday, self.calendar, '11:00'))
        self.assertIn('1日 待到期', text)
        for i in range(1, 5):
            d = monday + timedelta(days=i)
            self.bar('588000', d, '15:00', 0.99)
            self.bar('510300', d, '15:00', 1.02)
        text = '\n'.join(followup.candidate_lines(self.db, self.settings, date(2026, 12, 4), self.calendar))
        self.assertIn('3日 +10.00%', text)
        self.assertIn('5日 +10.00%', text)
        followup.record_close(self.db, self.settings, monday, self.calendar.previous(monday, 20), [])
        self.assertEqual(self.db.execute('SELECT count(*) FROM watch_candidates').fetchone()[0], 1)

    def test_render_does_not_record_observations(self):
        history = self.calendar.previous(DAY, 21)
        _, content = render_report(self.db, self.settings, DAY, '15:00', history, [], None, [], [])
        self.assertIn('持仓方向', content)
        self.assertIn('回撤观察', content)
        self.assertIn('持仓净值核对', content)
        for table in ('watch_candidates', 'anomaly_signals', 'fund_nav'):
            self.assertEqual(self.db.execute(f'SELECT count(*) FROM {table}').fetchone()[0], 0)

    def test_official_nav_parse_and_asof_alignment(self):
        url = 'https://www.chinaamc.com.cn/product/fundLishijingzhi.do?fundcode=000001'
        html = '''<table><tr><td>净值日期</td><td>单位净值</td><td>累计净值</td><td>日增长率</td></tr>
        <tr><td>2026-11-26</td><td>1.0200</td><td>3.000</td><td>2.00%</td></tr></table>'''
        rows = nav.parse_table(html, '000001', url, at(DAY, '20:00'))
        self.assertEqual(rows[0][2:4], (1.02, 0.02))
        self.db.executemany('INSERT INTO fund_nav VALUES (?,?,?,?,?,?)', rows)
        funds = [{'name': '测试C', 'code': '000001', 'proxy': '人工智能', 'nav_url': url}]
        self.assertIn('待公布/采集', '\n'.join(nav.lines(self.db, self.settings, funds, at(DAY, '15:00'))))
        prior = date(2026, 11, 25)
        self.bar('515980', prior, '15:00', 1)
        self.bar('515980', date(2026, 11, 26), '15:00', 1.03)
        text = '\n'.join(nav.lines(self.db, self.settings, funds, at(DAY, '21:00')))
        self.assertIn('净值归属 2026-11-26（非本期日期）', text)
        self.assertIn('官方日涨跌 +2.00%', text)
        self.assertIn('同日 人工智能 +3.00%', text)
        with self.assertRaises(ValueError):
            nav.parse_table(html.replace('2026-11-26', '2026-11-30'), '000001', url, at(DAY, '20:00'))

    def test_nav_failure_isolated_and_unconfirmed_code_never_requested(self):
        funds = [{'name': '未确认C', 'code': '', 'nav_url': ''},
                 {'name': '已确认C', 'code': '000001', 'nav_url': 'https://www.chinaamc.com.cn/nav'}]
        with patch.object(nav.requests, 'get', return_value=Mock(status_code=302)) as get:
            errors = nav.collect(self.db, funds, at(DAY, '20:00'))
        self.assertEqual(get.call_count, 1)
        self.assertEqual(len(errors), 1)
        with self.assertRaises(ValueError):
            nav.parse_table('<html>维护中</html>', '000001', funds[1]['nav_url'], at(DAY, '20:00'))

    def test_nav_list_filters_share_class_and_supports_debang_headers(self):
        html = '''<table><tr><th>基金名称</th><th>基金代码</th><th>净值日期</th><th>单位净值</th><th>日涨跌幅</th></tr>
        <tr><td>产品A</td><td>000001</td><td>2026-11-26</td><td>9</td><td>1%</td></tr>
        <tr><td>产品C</td><td>000002</td><td>2026-11-26</td><td>1</td><td>2%</td></tr></table>'''
        rows = nav.parse_table(html, '000002', 'https://www.dfa66.com/', at(DAY, '20:00'))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][2:4], (1, 0.02))
        html = '''<table><tr><th>基金名称</th><th>净值日期</th><th>基金净值(元)</th><th>昨日</th></tr>
        <tr><td>产品C 000002 | 中高风险</td><td>2026-11-26</td><td>1</td><td>2%</td></tr></table>'''
        self.assertEqual(nav.parse_table(html, '000002', 'https://www.dbfund.com.cn/', at(DAY, '20:00'))[0][2:4], (1, 0.02))

    def test_chinaamc_fixed_header_and_body_are_separate_tables(self):
        html = '''<table><tr><td>净值日期</td><td>单位净值</td><td>累计净值</td><td>资产净值</td></tr></table>
        <table><tr><td>2026-11-26</td><td>1.02</td><td>3.02</td><td></td></tr></table>'''
        url = 'https://www.chinaamc.com.cn/product/fundLishijingzhi.do?fundcode=024418'
        rows = nav.parse_table(html, '024418', url, at(DAY, '20:00'))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][2], 1.02)
        with self.assertRaises(ValueError):
            nav.parse_table(html, '016708', url, at(DAY, '20:00'))


if __name__ == '__main__':
    unittest.main()

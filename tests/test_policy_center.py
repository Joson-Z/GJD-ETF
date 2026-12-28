import unittest
from tools.policy_center import classify,density


class EvidenceTests(unittest.TestCase):
    def card(self,title,body,src='huijin'):
        url='https://www.huijin-inv.cn/x' if src=='huijin' else 'https://www.pbc.gov.cn/x'
        return classify(url,'2025-04-07',title,src,body,'2025-04-09T19:00:00')

    def test_source_and_stage(self):
        body='中央汇金公司已增持ETF，未来将继续增持。'
        self.assertTrue(self.card('公告',body)['confirmed'])
        self.assertFalse(self.card('答记者问',body)['confirmed'])
        self.assertFalse(self.card('公告','中央汇金公司拟增持ETF。')['confirmed'])
        self.assertFalse(self.card('支持中央汇金',body,'pbc')['confirmed'])
        self.assertEqual(self.card('国务院常务会议','发挥中央汇金作用','gov')['topic'],'稳市与汇金')
        self.assertIsNone(self.card(
            '中国人民银行设立债市非银大额赎回互换便利',
            '为维护债券市场平稳运行，设立债市非银大额赎回互换便利。',
            'pbc',
        ))
        self.assertEqual(
            self.card(
                '证券、基金、保险公司互换便利（SFISF）操作结果公告',
                '中国人民银行开展证券、基金、保险公司互换便利（SFISF）操作。',
                'pbc',
            )['topic'],
            '资本市场工具',
        )

    def test_density(self):
        a=self.card('支持中央汇金','政策','pbc')
        b=self.card('公告','中央汇金公司已增持ETF。')
        self.assertEqual(density([a,a,b],'2025-04-13',7),1)
        self.assertEqual(density([a,b],'2025-04-14',7),0)
        self.assertEqual(density([a,b],'2025-04-06',7),0)

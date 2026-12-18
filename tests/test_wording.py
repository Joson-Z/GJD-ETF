import unittest
from tools.wording import changes, compare, highlight, quarter


class WordingTests(unittest.TestCase):
    def test_series(self):
        self.assertIsNone(quarter('中国人民银行举办货币政策委员会学术讲座'))
        self.assertEqual(quarter('中国人民银行货币政策委员会召开2024年第四季度例会')+1,
                         quarter('中国人民银行货币政策委员会召开2025年第一季度例会'))
        r={q:dict(url=str(q),body='互换便利' if q!=3 else '其他') for q in (1,3,4)}
        pairs=compare(r)
        self.assertEqual(len(pairs),1)
        self.assertEqual(pairs[0]['terms']['互换便利'],'再次出现')

    def test_terms(self):
        self.assertEqual(changes('互换便利','',set())['互换便利'],'本期未见')
        self.assertEqual(changes('','适度宽松',set())['适度宽松'],'样本内首次出现')
        self.assertEqual(changes('适度宽松','适度宽松',set())['适度宽松'],'沿用')

    def test_html(self):
        old,new=highlight('流动性合理充裕','流动性充裕<script>')
        self.assertIn('<mark>合理</mark>',old)
        self.assertNotIn('<script>',new)

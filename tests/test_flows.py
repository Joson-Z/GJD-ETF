import unittest
from tools.flows import calculate, delta, window
from tools.unit_nav import parse


class FlowTests(unittest.TestCase):
    def test_exclusions(self):
        self.assertIsNone(delta(100,200,1,1,'拆分',False))
        self.assertIsNone(delta(100,200,1,1,'',True))
        self.assertIsNone(delta(100,200,1,2,'',False))
        self.assertIsNone(delta(100,200,1,None,'',False))
        self.assertEqual(window([1,None,2,3],2),[None,None,None,5])

    def test_comparison_boundary(self):
        days=['2026-03-30','2026-03-31','2026-04-01']
        samples=[dict(code=c,role=r,listed=days[0],evidence_date=days[1])
                 for c,r in [('A','named'),('B','control')]]
        units={(c,d):100000000 for c in 'AB' for d in days}
        units['A',days[1]]=200000000
        nav={key:(2,'') for key in units}
        money,a,b,gap=calculate(days,samples,units,nav)
        self.assertEqual(money,[None,2,-2])
        self.assertEqual(gap,[None,None,-50])

    def test_nav_code_and_date(self):
        raw='var fS_code="510300"; var Data_netWorthTrend=[{"x":57600000,"y":1.25}];'
        self.assertEqual(parse(raw,'510300'),{'1970-01-02':(1.25,'')})
        with self.assertRaises(ValueError):
            parse(raw,'510310')

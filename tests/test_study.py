import unittest
from tools.study import research, ranks, change


class StudyTests(unittest.TestCase):
    def test_rank_uses_only_previous_120(self):
        self.assertEqual(ranks([1]*114+[2]*6+[2,100],120),.95)
        self.assertIsNone(ranks([None]+[1]*120,120))
        self.assertIsNone(change([1,2],0,2))

    def test_event_and_sync(self):
        days=[f'{i:03}' for i in range(160)]
        data={k:dict(p=list(range(200,40,-1)),u=list(range(100,260))) for k in 'abc'}
        data['a']['u'][145]=300
        data['b']['u'][145]=244
        research(days,data,[['145','test','','政策与工具']])
        s=data['a']['study']
        self.assertEqual(s['abnormal'][0][0],'145')
        self.assertNotIn('145',[r[0] for r in s['sync']])
        self.assertAlmostEqual(s['policies'][0][3],100*5/239)
        self.assertAlmostEqual(s['policies'][0][4],100*(250/300-1))
        self.assertIsNone(s['current'][-1])
        self.assertTrue(all(int(r[0])<=139 for r in s['similar']))

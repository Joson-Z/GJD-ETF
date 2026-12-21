import unittest
from tools.core_analysis import equipment, policy_windows


class AnalysisTests(unittest.TestCase):
    def test_policy_groups_by_day_and_waits_for_full_horizon(self):
        days = ['2026-12-11','2026-12-14','2026-12-15','2026-12-16']
        event = dict(day=days[0],topic='资本市场工具',stage='政策发布')
        rows = policy_windows(days,[99,100,105,120],[
            event,event,dict(event,stage='操作结果'),dict(event,day=days[-1]),
            dict(event,day='2026-12-17')])
        self.assertEqual(len(rows),2)
        self.assertEqual(rows[0]['label'],'同日多阶段')
        self.assertEqual(rows[0]['start'],days[1])
        self.assertEqual(rows[0]['values'],[5,None,None,None])
        self.assertIsNone(rows[1]['start'])
        self.assertEqual(rows[1]['values'],[None]*4)

    def test_matched_benchmarks_and_missing_quotes(self):
        days=list(range(13))
        focus=[[100,10,100] for i in days]
        focus[5:7]=[[99,10,101],[98,20,102]]
        focus[-1]=[110,10,102]
        flat=[[100,1,1] for i in days]
        series={'588170':focus,'510300':flat,'515980':flat[:-1]+[[105,1,1]]}
        # Shared dedup selects the earlier single-day event in a complete series.
        first=equipment(days,series)['events'][0]
        self.assertEqual((first['day'],first['match']),(5,False))
        # A missing predecessor leaves only the later two-day event eligible.
        focus[3]=None
        result=equipment(days,series)
        self.assertEqual(result['groups'][0],[[1,1,10],[1,1,10],[1,1,5]])
        self.assertIsNone(result['events'][0]['ratio'])
        self.assertEqual(result['events'][0]['start'],7)
        series['515980'][8]=None
        missing=equipment(days,series)
        self.assertEqual(missing['excluded'],1)
        self.assertEqual(missing['events'],[])
        self.assertIn('study',missing)
        self.assertEqual(missing['study']['modes']['independent']['5']['case']['valid'],1)

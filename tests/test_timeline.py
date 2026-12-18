import unittest
from tools.timeline import intervals, summary


class TimelineTests(unittest.TestCase):
    def test_weekend(self):
        days=['2026-12-10','2026-12-11','2026-12-14','2026-12-15']
        self.assertEqual(intervals(days,'2026-12-12',1),[(1,2),(2,2),(2,3)])
        self.assertEqual(intervals(days,'2026-12-14',1),[(1,2),(2,3),(3,4)])

    def test_missing(self):
        row=dict(p=[100,105,110],u=[1,2,3],flow=[None,4,None])
        self.assertEqual(summary(row,1,2)[1:],[1,4])
        self.assertEqual(summary(row,1,3)[1:],[None,None])
        self.assertAlmostEqual(summary(row,1,3)[0],10)
        for start,end in [(0,2),(1,1),(2,4)]:
            self.assertIsNone(summary(row,start,end))

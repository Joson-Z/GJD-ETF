import unittest
from tools.flows import behavior, runs, positive_groups


class FlowBehaviorTests(unittest.TestCase):
    def test_shares_ignore_redemptions(self):
        top,share,strength=behavior([3,-2],[3,-2,1],[60,40],True,True)
        self.assertEqual((top,share,strength),(100,75,1))
        self.assertEqual(behavior([-1,0],[-1,0,4],[50,50],True,True),(None,0,-1))
        self.assertEqual(behavior([-1,0],[-1,0,0],[50,50],True,False),(None,None,None))

    def test_visibility(self):
        self.assertEqual(behavior([1,3],[1,3,2],[10,10],False,False),(75,None,None))
        self.assertEqual(behavior([None,3],[None,3,2],[None,10],False,True),(None,None,None))
        self.assertEqual(positive_groups([[0,1,1],[-1,1,None],[2,2,1]]),[1,3,None])

    def test_run_unknown_after_gap(self):
        self.assertEqual(list(runs([None,2,0,1,2,None,5,-2])),
                         [(None,None),(None,None),(0,0),(1,1),(2,3),(None,None),(None,None),(0,0)])

    def test_exact_full_share(self):
        v = 0.007
        self.assertEqual(behavior([v],[v,0],[1],True,False)[:2],(100,100))

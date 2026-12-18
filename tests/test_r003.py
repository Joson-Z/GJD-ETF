import unittest
from tools.r003 import classify, score, spaced


class TrialTests(unittest.TestCase):
    def test_rank_boundary_and_no_future(self):
        v=dict(flow_down=[0]*48+[1]*12+[None,1],draw_20=[-3]*62,
               flow_top=[70]*62,flow_sync=[2]*62)
        expected=[(61,80,True,True,True)]
        self.assertEqual(classify(v),expected)
        v['flow_down'].append(None)
        self.assertEqual(classify(v),expected)
        v['flow_sync'][61]=None
        self.assertEqual(classify(v),[])

    def test_nonoverlap_and_maturity(self):
        self.assertEqual(spaced([0,1,4,5,7,11],5),[0,5,11])
        n,ret=score([1,100,50,105],[0,1],2)
        self.assertEqual(n,1)
        self.assertAlmostEqual(ret,5)
        self.assertEqual(score([1,100,50],[0],2),[0,None])

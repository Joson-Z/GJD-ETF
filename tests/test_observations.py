import unittest
from tools.observations import seasons, direction, divergence

class ObservationTests(unittest.TestCase):
    def test_missing_flat_and_jump(self):
        a=(1,100,50)
        self.assertIsNone(direction(None,a))
        self.assertIsNone(direction(a,(1,100,None)))
        self.assertIsNone(direction(a,(0.5,200,100)))
        self.assertEqual(direction(a,a),'==')
        self.assertEqual(direction(a,(0.9,100,60)),'-+')

    def test_disjoint_controls_and_unfinished_windows(self):
        r=divergence([(10,1,10),(9,1,11),(10,1,11),(9,1,10),(8,1,12)])
        self.assertEqual(r['history']['-+'][0],[[1,1,11.11],[1,0,-11.11]])
        self.assertEqual(r['history']['-+'][1][0],[0,0,None])
        self.assertEqual(r['last'],'-+')

    def test_new_year_entries_and_lag(self):
        quotes={f'2024-12-{i:02}':100+i for i in range(1,21)}
        quotes.update({f'2025-01-{i:02}':100 for i in range(1,13)})
        before,after=seasons(quotes)
        self.assertEqual(before['years'][0][:2],['2024-12-16',True])
        self.assertEqual(after['years'][0][:2],['2025-01-02',False])
        quotes.pop('2025-01-12')
        self.assertEqual(seasons(quotes)[1]['all'][0],0)

import unittest
from tools.features import features


class FeatureTests(unittest.TestCase):
    def test_future_isolation(self):
        row = dict(p=list(range(100,370)),u=list(range(200,470)))
        catalog, data = features({'a':row})
        short = {k:v[:160] for k,v in row.items()}
        _, prefix = features({'a':short})
        self.assertEqual(len(catalog),22)
        for key in catalog:
            self.assertEqual(prefix['a'][key],data['a'][key][:160],key)

    def test_missing_and_warmup(self):
        row = dict(p=[10,11,10,9],u=[10,9,11,12])
        _, data = features({'a':row,'b':dict(p=row['p'],u=[10,10,11,None])})
        self.assertEqual(data['a']['breadth'],[None,0,2,None])
        self.assertEqual(data['a']['price_streak'],[None,0,1,2])
        self.assertEqual(data['a']['draw_20'],[None]*4)

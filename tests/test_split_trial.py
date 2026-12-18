import unittest
from tools.split_trial import evaluate, flags


class TrialTests(unittest.TestCase):
    def test_note_and_jump_and_missing(self):
        nav={('x',str(i)):(n,t) for i,(n,t) in enumerate([(1,''),(1,'分红'),(1,'拆分'),(2,'')])}
        self.assertEqual(set(flags(list('01234'),['x'],nav)),{2,3,4})

    def test_skip_only_affected_group(self):
        d=list(range(124))
        data={g:dict(p=[200-i for i in d],u=[100+i for i in d]) for g in 'abc'}
        data['a']['u'][122]=500
        rules={'R001':dict(declines=2,percentile=.95),'R002':dict(min_groups=3)}
        result=evaluate(d,data,rules,dict(a={10},b=set(),c=set()))
        self.assertEqual(result['a'][0],[122])
        self.assertEqual(result['a'][1][0],122)
        self.assertEqual(result['b'][1][0],121)
        self.assertNotIn(10,result['b'][2])
        self.assertIn(11,result['b'][2])

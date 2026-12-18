import sqlite3
import unittest
from tools.journal import install, asof, watermark
from tools.matched import select_pairs
from tools.protocol import register


class InfrastructureTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)

    def test_revisions_and_late_data(self):
        db=self.db
        db.executescript("create table units(code,day,shares,primary key(code,day));insert into units values('A','d',1)")
        install(db)
        first=watermark(db)
        db.execute("insert or replace into units values('A','d',1)")
        self.assertEqual(first,watermark(db))
        db.execute("insert or replace into units values('A','d',2)")
        second=watermark(db)
        db.execute("update units set shares=1")
        db.execute("insert into units values('B','d',3)")
        self.assertIsNone(asof(db,'units','B','d',second))
        for cut,qty in [(first,1),(second,2),(watermark(db),1)]:
            self.assertEqual(asof(db,'units','A','d',cut)[2],qty)
        self.assertEqual(watermark(db),4)
        db.commit()
        install(db)
        self.assertEqual(watermark(db),4)
        for op in ["insert or replace into units(rowid,code,day,shares) values((select max(rowid) from units),'Z','d',4)","delete from units","update units set code='Z'","delete from input_versions","update input_versions set body='x'",
                   "insert or replace into input_versions(id) values(1)"]:
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute(op)

    def test_pool_and_plan_immutable(self):
        bundle={'groups':{'x':['1']},'files':{'r003.toml':'horizons=[5]'}}
        p=dict(status='exploratory',label='test')
        key=register(self.db,p,bundle,1,'d')
        self.assertEqual(register(self.db,p,bundle,2,'e'),key)
        bundle['groups']['x'].append('2')
        with self.assertRaises(ValueError):
            register(self.db,p,bundle,2,'e')
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute('delete from protocols')
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute("insert or replace into protocols(rowid,label,digest) values(1,'new','new')")
        with self.assertRaises(ValueError):
            register(self.db,dict(label='p',status='prospective',primary_index='x',horizon=5,effect_pp=0),bundle,1,'d')

    def test_disjoint(self):
        f=(0,0,0)
        hits={('A',1):f,('B',1):f,('B',11):f}
        controls={('A',3):f,('A',6):f,('A',11):f,('B',16):f,('B',28):(3,0,0)}
        self.assertEqual(select_pairs(['2026']*30,hits,controls,5),[('A',1,6),('B',11,16)])

    def test_delayed_input_and_frozen_cut(self):
        from tools.availability import first_close
        from datetime import datetime
        db=self.db
        install(db)
        keys=[('units','x','2026-12-11'),('unit_nav','x','2026-12-11')]
        def add(kind,stamp):
            db.execute("INSERT INTO input_versions(kind,entity,day,recorded_utc,origin,body) VALUES(?,'x','2026-12-11',?,'observed','[]')",(kind,stamp))
        add('units','2026-12-11T10:00:00Z')
        decision=datetime.fromisoformat('2026-12-14T15:10:00+08:00')
        def run(cut):
            return first_close(db,'2026-12-11',keys,cut,decision,{2026:set()})
        self.assertIsNone(run(1))
        add('unit_nav','2026-12-14T07:05:00Z')
        frozen=run(2)
        self.assertEqual(frozen['entry'],'2026-12-15')
        add('units','2026-12-15T02:00:00Z')
        self.assertEqual(run(2),frozen)
        with self.assertRaises(ValueError):
            run(3)
    def test_exploration_cannot_activate(self):
        from tools.availability import preflight
        bundle={'groups':{'x':['1']},'files':{'r003.toml':'horizons=[5]'}}
        db=self.db
        register(db,dict(status='exploratory',label='E'),bundle,1,'2026-12-11')
        with self.assertRaises(ValueError):
            preflight(db,'E',2,'2099-01-01',bundle)
        plan=dict(status='prospective',label='P',primary_index='x',horizon=5,
                  effect_pp=1,min_pairs=100,comparison='test',power_basis='test',
                  decision='test',delay_test='test',threshold_test='test')
        digest=register(db,plan,bundle,1,'2026-12-11')
        self.assertEqual(preflight(db,'P',2,'2099-01-01',bundle),digest)
        with self.assertRaises(ValueError):
            preflight(db,'P',2,'2099-01-01',{})

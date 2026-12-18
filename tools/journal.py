"""Research input journal. A committed sequence watermark, not an exchange timestamp."""
import json
import sqlite3
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIELDS = {
    'daily': ('symbol','day','open','high','low','close','volume'),
    'units': ('code','day','shares'),
    'unit_nav': ('code','day','nav','note','source'),
    'articles': ('url','day','title','source'),
    'documents': ('url','body'),
}
STAMP = "strftime('%Y-%m-%dT%H:%M:%fZ','now')"


def protect(db, table, unique):
    db.execute(f"""CREATE TRIGGER IF NOT EXISTS lock_{table}_rowid BEFORE INSERT ON {table}
        WHEN EXISTS(SELECT 1 FROM {table} WHERE rowid=NEW.rowid)
        BEGIN SELECT RAISE(ABORT,'duplicate immutable row'); END""")
    for operation in ('UPDATE','DELETE'):
        db.execute(f"""CREATE TRIGGER IF NOT EXISTS lock_{table}_{operation}
            BEFORE {operation} ON {table} BEGIN SELECT RAISE(ABORT,'append only'); END""")
    db.execute(f"""CREATE TRIGGER IF NOT EXISTS lock_{table}_replace
        BEFORE INSERT ON {table} WHEN EXISTS(SELECT 1 FROM {table} WHERE {unique}=NEW.{unique})
        BEGIN SELECT RAISE(ABORT,'duplicate immutable key'); END""")


def install(db):
    with db:
        db.execute('BEGIN IMMEDIATE')
        db.execute("""CREATE TABLE IF NOT EXISTS input_versions(
          id INTEGER PRIMARY KEY AUTOINCREMENT,kind TEXT,entity TEXT,day TEXT,
          recorded_utc TEXT,origin TEXT,body TEXT)""")
        db.execute('CREATE INDEX IF NOT EXISTS input_lookup ON input_versions(kind,entity,day,id)')
        protect(db,'input_versions','id')
        for table,cols in FIELDS.items():
            if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(table,)).fetchone():
                continue
            key=cols[0]
            day='day' if table not in ('articles','documents') else None
            def fields(prefix):
                return ','.join(prefix+c for c in cols)
            if not db.execute("SELECT 1 FROM sqlite_master WHERE type='trigger' AND name=?",('capture_'+table+'_insert',)).fetchone():
                db.execute(f"""INSERT INTO input_versions(kind,entity,day,recorded_utc,origin,body)
                    SELECT '{table}',{key},{day or "''"},{STAMP},'baseline',json_array({fields('')}) FROM {table}""")
            db.execute(f"""CREATE TRIGGER IF NOT EXISTS prevent_rowid_swap_{table}
                BEFORE INSERT ON {table} WHEN EXISTS(SELECT 1 FROM {table} WHERE rowid=NEW.rowid)
                BEGIN SELECT RAISE(ABORT,'input identity retained'); END""")
            changed = f"OLD.{key} IS NOT NEW.{key}" + (" OR OLD.day IS NOT NEW.day" if day else "")
            db.execute(f'''CREATE TRIGGER IF NOT EXISTS prevent_key_change_{table}
                BEFORE UPDATE ON {table} WHEN {changed}
                BEGIN SELECT RAISE(ABORT,'immutable input key'); END''')
            db.execute(f'''CREATE TRIGGER IF NOT EXISTS prevent_delete_{table}
                BEFORE DELETE ON {table}
                BEGIN SELECT RAISE(ABORT,'input history retained'); END''')
            d='NEW.day' if day else "''"
            for op in ('insert','update'):
                db.execute(f"""CREATE TRIGGER IF NOT EXISTS capture_{table}_{op} AFTER {op} ON {table}
                    WHEN (SELECT body FROM input_versions WHERE kind='{table}' AND entity=NEW.{key}
                           AND day={d} ORDER BY id DESC LIMIT 1) IS NOT json_array({fields('NEW.')})
                    BEGIN INSERT INTO input_versions(kind,entity,day,recorded_utc,origin,body)
                    VALUES('{table}',NEW.{key},{d},{STAMP},'observed',json_array({fields('NEW.')})); END""")


def watermark(db):
    return db.execute("SELECT coalesce(max(id),0) FROM input_versions").fetchone()[0]


def asof(db,kind,entity,day,cut):
    row=db.execute("""SELECT body FROM input_versions WHERE kind=? AND entity=? AND day=?
                      AND id<=? ORDER BY id DESC LIMIT 1""",(kind,entity,day,cut)).fetchone()
    return json.loads(row[0]) if row else None


if __name__=='__main__':
    with closing(sqlite3.connect(ROOT/'data/history.sqlite')) as db:
        install(db)
        print(db.execute('select kind,count(*) from input_versions group by kind').fetchall())

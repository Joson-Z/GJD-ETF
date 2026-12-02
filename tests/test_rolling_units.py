from datetime import datetime
import json
import sqlite3
import unittest

from etf_monitor.calendar import TradingCalendar
from etf_monitor.core import Settings
from etf_monitor.rolling_units import PREFIX, lines


class RollingUnitsTests(unittest.TestCase):
    def test_exact_sessions_and_publication_cutoff(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.execute("create table metadata (key text primary key, value text)")
        db.execute("create table trade_days (day text)")
        calendar = TradingCalendar(db, Settings.load("monitor.toml", ":memory:"))
        cutoff = datetime(2026, 12, 2, 9)
        end = calendar.previous(cutoff.date(), 1)[0]
        history = calendar.previous(end, 20)
        for day, value, seen in [(end, 140, "2026-12-02T08:00"), (history[0], 130, "2026-12-02T08:00"),
                                 (history[4], 120, "2026-12-02T20:00"), (history[19], 100, "2026-12-02T08:00")]:
            db.execute("insert into metadata values (?,?)",
                       (f"{PREFIX}{day}:510300", json.dumps([value * 10**8, seen])))
        report = lines(db, calendar, cutoff)
        self.assertIn("+10.000 / 缺数 / +40.000", report[2])
        self.assertIn("缺数 / 缺数 / 缺数", report[3])

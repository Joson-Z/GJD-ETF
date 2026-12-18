import unittest
from threading import Thread
from urllib.request import urlopen
from urllib.error import HTTPError
from http.server import HTTPServer

from tools.guanchao import ROOT, build
from tools.guanchao_server import Handler


class DashboardTests(unittest.TestCase):
    def test_case(self):
        page = build()
        self.assertEqual(page.count('class="track ratio"'), 12)
        self.assertEqual(page.count('核对原文'), 3)
        self.assertLess(page.index("12:25 · 国务院"), page.index("19:10:03 · 证监会"))
        self.assertIn("width:0.528%", page)

        self.assertEqual(page.count('<input id='), 3)
        self.assertEqual(page.count('<details>'), 9)
        self.assertEqual(page.count('日同时段'), 12)

    def test_index_chart(self):
        from tools.index_case import extract, TIMES
        page = build()
        self.assertEqual(page.count('<polyline'), 6)
        self.assertEqual(page.count('<circle'), 3)
        self.assertIn('（-0.03%）', page)
        rows = [dict(day=t, close=1) for t in TIMES]
        self.assertEqual(len(extract(rows)), 49)
        for invalid in (rows[:-1], rows + rows[:1]):
            with self.assertRaises(ValueError):
                extract(invalid)

    def test_cutoff(self):
        path = ROOT / 'data/stability-acceptance.sqlite'
        if not path.exists():
            self.skipTest('local acceptance DB missing')
        with HTTPServer(('127.0.0.1', 0), Handler) as server:
            server.database = path
            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                base = f'http://127.0.0.1:{server.server_port}/?day=2026-11-27&until='
                def fetch(stamp):
                    with urlopen(base + stamp, timeout=5) as response:
                        return response.read().decode()
                self.assertNotIn('73.89%', fetch('2026-11-27T15:00'))
                late = fetch('2026-12-02T21:00')
                self.assertIn('73.89%', late)
                self.assertEqual(late.count('<details>'), 10)
                with self.assertRaises(HTTPError) as error:
                    fetch('2026-11-26T15:00')
                self.assertEqual(error.exception.code, 400)
            finally:
                server.shutdown()
                thread.join()

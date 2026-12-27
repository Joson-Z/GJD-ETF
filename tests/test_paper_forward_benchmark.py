import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tools import paper_forward_benchmark as tr


def _reply(*rows):
    return io.BytesIO(json.dumps({"code": "200", "data": rows}).encode())


def _row(day="20261225", close=100., **extra):
    return {"tradeDate": day, "indexCode": "H00300", "indexNameCnAll": tr.NAME, "close": close, **extra}


class IndexCacheTests(unittest.TestCase):
    def test_refuse_wrong_index_gaps_duplicates_and_bad_closes(self):
        for rows in [
            [_row(indexCode="000300")], [_row(indexNameCnAll="沪深300指数")], [_row(close=None)],
            [_row(close=float("nan"))], [_row(close=-1)], [_row(close=True)], [_row("20261226")],
            [_row(), _row()], [], [_row("20261224"), _row()],
        ]:
            with self.subTest(rows=rows), patch.object(tr, "urlopen", return_value=_reply(*rows)):
                with self.assertRaises(ValueError):
                    tr.fetch("2026-12-25", "2026-12-25")

    def test_cache_expands_on_complete_response_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "closes.json"
            start, end = "2026-12-25", "2026-12-28"
            with patch.object(tr, "urlopen", return_value=_reply(_row("20261224"), _row())):
                self.assertEqual(tr.sync(path, start, start), {start: 100.})
            original = path.read_bytes()
            with patch.object(tr, "urlopen", side_effect=AssertionError("unexpected HTTP")):
                tr.sync(path, start, start)
            for rows in [[_row()], [_row(close=101.), _row("20261228")]]:
                with patch.object(tr, "urlopen", return_value=_reply(*rows)), self.assertRaises(ValueError):
                    tr.sync(path, start, end)
                self.assertEqual(path.read_bytes(), original)
            with patch.object(tr, "urlopen", return_value=_reply(_row(), _row("20261228", 102.))):
                tr.sync(path, start, end)
            self.assertEqual(tr.read_cache(path), {start: 100., end: 102.})

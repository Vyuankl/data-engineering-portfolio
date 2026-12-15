import tempfile
import unittest
from pathlib import Path

from stream.store import connect, minute_start, replace_window


class ResultStore(unittest.TestCase):
    def test_repeat_write_replaces_a_window_instead_of_accumulating(self):
        with tempfile.TemporaryDirectory() as temporary:
            with connect(Path(temporary) / "results.sqlite") as db:
                replace_window(db, 60_000, 3, 40, 50)
                replace_window(db, 60_000, 3, 40, 50)
                replace_window(db, 60_000, 4, 60, 70)
                self.assertEqual(db.execute("SELECT * FROM windows").fetchall(), [(60_000, 4, 60, 70)])

    def test_minute_boundary(self):
        self.assertEqual(minute_start(119_999), 60_000)
        self.assertEqual(minute_start(120_000), 120_000)

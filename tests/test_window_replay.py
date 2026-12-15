import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from stream.store import connect, write_stream_window


class WindowReplay(unittest.TestCase):
    def test_second_commit_records_replay_and_keeps_one_window(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "windows.sqlite"
            with closing(connect(database)) as db, db:
                write_stream_window(db, 120_000, 9, 40, 15)
            with closing(connect(database)) as db, db:
                write_stream_window(db, 120_000, 9, 40, 15)
            with closing(sqlite3.connect(database)) as db:
                self.assertEqual(db.execute("SELECT * FROM windows").fetchall(), [(120_000, 9, 40, 15)])
                self.assertEqual(db.execute("SELECT * FROM window_writes").fetchall(), [(120_000, 2)])

    def test_write_attempt_and_window_share_the_same_transaction(self):
        with tempfile.TemporaryDirectory() as directory, closing(connect(Path(directory) / "windows.sqlite")) as db:
            try:
                with db:
                    write_stream_window(db, 120_000, 9, 40, 15)
                    raise RuntimeError("Abort the write")
            except RuntimeError:
                pass
            self.assertEqual(db.execute("SELECT * FROM windows").fetchall(), [])
            self.assertEqual(db.execute("SELECT * FROM window_writes").fetchall(), [])

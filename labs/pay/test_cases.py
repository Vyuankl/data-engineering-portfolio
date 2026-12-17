import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier

import cases


ROWS = [('a', 'amount_gap', 100, 99), ('b', 'items_only', None, 101),
        ('c', 'payments_only', 0, None), ('d', 'no_header', 10, 10)]


class CasesTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / 'cases.db'
        self.db = cases.connect(self.path)
        self.addCleanup(self.db.close)
        self.assertEqual(cases.ingest(self.db, ROWS), 4)

    def test_replay_and_changed_evidence(self):
        cases.move(self.db, 'a', 0, 'claim', 'alice', 'check split')
        self.assertEqual(cases.ingest(self.db, reversed(ROWS)), 0)
        with self.assertRaises(ValueError):
            cases.ingest(self.db, [('e', 'items_only', None, 23), ('a', 'amount_gap', 102, 99)])
        self.assertEqual(cases.summary(self.db)['states'], {'open': 3, 'working': 1})
        self.assertEqual(len(cases.history(self.db, 'a')), 2)

    def test_snapshot_replacement_and_per_order_mismatch(self):
        with closing(cases.connect(':memory:')) as database:
            self.assertEqual(cases.verify_recon(database, list(reversed(ROWS)), ROWS, {'hash': 'a'})['replay_created'], 0)
            with self.assertRaises(cases.Conflict):
                cases.import_snapshot(database, ROWS[:-1], {'hash': 'b'})
            with self.assertRaisesRegex(RuntimeError, 'evidence mismatch'):
                cases.verify_recon(database, [*ROWS[1:], ('x', 'amount_gap', 100, 99)], ROWS, {'hash': 'a'})

    def test_reject_illegal_actions_and_retain_review(self):
        def move(version, action, actor, note='checked'):
            cases.move(self.db, 'a', version, action, actor, note)

        with self.assertRaises(ValueError):
            move(0, 'close', 'bob')
        move(0, 'claim', 'alice')
        with self.assertRaises(ValueError):
            move(1, 'submit', 'bob')
        with self.assertRaises(ValueError):
            move(1, 'submit', 'alice', '  ')
        move(1, 'submit', 'alice')
        with self.assertRaises(ValueError):
            move(2, 'close', ' Alice ')
        move(2, 'return', 'bob')
        move(3, 'submit', 'alice')
        move(4, 'close', 'bob')
        with self.assertRaises(ValueError):
            move(5, 'claim', 'alice')
        self.assertEqual(cases.ingest(self.db, ROWS), 0)
        self.assertEqual([event['state'] for event in cases.history(self.db, 'a')],
                         ['open', 'working', 'review', 'working', 'review', 'closed'])

    def test_conflicting_claims_on_separate_connections(self):
        start = Barrier(8)

        def claim(index):
            with closing(cases.connect(self.path)) as connection:
                start.wait(timeout=5)
                try:
                    cases.move(connection, 'a', 0, 'claim', f'user{index}', 'check')
                    return True
                except cases.Conflict:
                    return False

        with ThreadPoolExecutor(max_workers=8) as pool:
            self.assertEqual(sum(pool.map(claim, range(8))), 1)
        self.assertEqual(len(cases.history(self.db, 'a')), 2)

    def test_event_write_failure_rolls_back_transition(self):
        self.db.execute("CREATE TRIGGER fail BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT, 'fail'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            cases.move(self.db, 'a', 0, 'claim', 'alice', 'check')
        self.assertEqual(cases.summary(self.db)['states'], {'open': 4})

    def test_matched_and_malformed_evidence_never_enter_queue(self):
        for row in [('x', 'matched', 1, 1), ('x', 'items_only', 0, 2), ('x', 'amount_gap', 0, 0),
                    ('x', 'payments_only', -1, None), ('x', 'amount_gap', 0.1, 1)]:
            with self.assertRaises(ValueError):
                cases.ingest(self.db, [row])

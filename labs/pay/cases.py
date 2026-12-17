"""Local review queue for a single, immutable reconciliation snapshot. No financial writes."""

import argparse
import hashlib
import json
import sqlite3
import zipfile
from contextlib import closing
from pathlib import Path

from reference import compute


TRANSITIONS = {
    ('open', 'claim'): 'working',
    ('working', 'submit'): 'review',
    ('review', 'return'): 'working',
    ('review', 'close'): 'closed',
}


class Conflict(ValueError):
    pass


def connect(path):
    database = sqlite3.connect(path, timeout=10)
    database.row_factory = sqlite3.Row
    database.executescript('''
        PRAGMA foreign_keys = ON;
        CREATE TABLE IF NOT EXISTS snapshot (id INTEGER PRIMARY KEY CHECK(id=1), digest TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS tickets (
            order_id TEXT PRIMARY KEY NOT NULL, issue TEXT NOT NULL, paid INTEGER, due INTEGER,
            state TEXT NOT NULL DEFAULT 'open', owner TEXT, version INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS events (
            order_id TEXT REFERENCES tickets NOT NULL, version INTEGER NOT NULL, state TEXT NOT NULL,
            actor TEXT NOT NULL, action TEXT NOT NULL, note TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(order_id, version)
        );
    ''')
    return database


def validate(order_id, issue, paid, due):
    if not isinstance(order_id, str) or not order_id.strip() or (paid is None and due is None):
        raise ValueError('missing order or both sides')
    for amount in (paid, due):
        if amount is not None and (type(amount) is not int or amount < 0):
            raise ValueError('invalid cents')
    if not (issue == 'no_header' or (issue == 'items_only' and paid is None)
            or (issue == 'payments_only' and due is None)
            or (issue == 'amount_gap' and None not in (paid, due) and paid != due)):
        raise ValueError('issue does not match amounts')


def ingest(database, rows, digest=None):
    created = 0
    with database:
        database.execute('BEGIN IMMEDIATE')
        if digest is not None:
            database.execute('INSERT INTO snapshot VALUES (1, ?) ON CONFLICT(id) DO NOTHING', (digest,))
            if database.execute('SELECT digest FROM snapshot').fetchone()[0] != digest:
                raise Conflict('different source snapshot; use a separate database')
        for row in rows:
            validate(*row)
            inserted = database.execute('''INSERT INTO tickets(order_id,issue,paid,due) VALUES (?,?,?,?)
                                           ON CONFLICT(order_id) DO NOTHING''', row)
            if not inserted.rowcount:
                saved = database.execute('SELECT issue,paid,due FROM tickets WHERE order_id=?', (row[0],)).fetchone()
                if tuple(saved) != tuple(row[1:]):
                    raise Conflict('same order with changed evidence')
                continue
            database.execute('''INSERT INTO events(order_id,version,state,actor,action,note)
                                VALUES (?,0,'open','system','create',?)''', row[:2])
            created += 1
    return created


def move(database, order_id, version, action, actor, note):
    actor, note = actor.strip().casefold(), note.strip()
    if not actor or actor == 'system' or not note:
        raise ValueError('operator and review note required')
    with database:
        database.execute('BEGIN IMMEDIATE')
        ticket = database.execute('SELECT * FROM tickets WHERE order_id=?', (order_id,)).fetchone()
        if ticket is None or ticket['version'] != version:
            raise Conflict('missing ticket or stale version')
        state = TRANSITIONS.get((ticket['state'], action))
        if not state:
            raise ValueError('illegal transition')
        owner = actor if action == 'claim' else ticket['owner']
        if action == 'submit' and owner != actor:
            raise ValueError('only owner can submit')
        if action in ('close', 'return') and owner == actor:
            raise ValueError('independent reviewer required')
        database.execute('UPDATE tickets SET state=?,owner=?,version=version+1 WHERE order_id=?',
                         (state, owner, order_id))
        database.execute('''INSERT INTO events(order_id,version,state,actor,action,note)
                            VALUES (?,?,?,?,?,?)''', (order_id, version + 1, state, actor, action, note))


def history(database, order_id):
    return [dict(row) for row in database.execute('SELECT * FROM events WHERE order_id=? ORDER BY version', (order_id,))]


def summary(database):
    return dict(issues=dict(database.execute('SELECT issue,count(*) FROM tickets GROUP BY issue')),
                states=dict(database.execute('SELECT state,count(*) FROM tickets GROUP BY state')),
                events=database.execute('SELECT count(*) FROM events').fetchone()[0])


def import_snapshot(database, rows, sources):
    digest = hashlib.sha256(json.dumps(sources, sort_keys=True).encode()).hexdigest()
    created = ingest(database, rows, digest)
    return dict(created=created, **summary(database))


def verify_recon(database, sql_rows, expected, sources):
    if sorted(map(tuple, sql_rows)) != sorted(expected):
        raise RuntimeError('SQL/reference ticket evidence mismatch')
    first = import_snapshot(database, sql_rows, sources)
    replay = import_snapshot(database, sql_rows, sources)
    if first['created'] != len(expected) or replay != dict(first, created=0) or first['events'] != len(expected):
        raise RuntimeError('non-idempotent ticket creation')
    return dict(first, replay_created=replay['created'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('database', type=Path)
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('import').add_argument('archive', type=Path)
    commands.add_parser('summary')
    queue = commands.add_parser('queue')
    queue.add_argument('--state', choices=['open', 'working', 'review', 'closed'], default='open')
    queue.add_argument('--issue', choices=['items_only', 'payments_only', 'amount_gap', 'no_header'])
    queue.add_argument('--offset', type=int, default=0)
    commands.add_parser('history').add_argument('order_id')
    change = commands.add_parser('move')
    change.add_argument('order_id')
    change.add_argument('version', type=int)
    change.add_argument('action', choices=['claim', 'submit', 'return', 'close'])
    change.add_argument('actor')
    change.add_argument('note')
    args = parser.parse_args()
    if args.command != 'import' and not args.database.is_file():
        parser.error('import the snapshot first')
    with closing(connect(args.database)) as database:
        if args.command == 'import':
            rows = []
            with zipfile.ZipFile(args.archive) as archive:
                report = compute(archive, rows)
            result = import_snapshot(database, rows, report['sources'])
        elif args.command == 'queue':
            result = [dict(row) for row in database.execute('''SELECT * FROM tickets WHERE state=?
                      AND issue=coalesce(?,issue) ORDER BY abs(paid-due) DESC,order_id LIMIT 20 OFFSET ?''',
                      (args.state, args.issue, args.offset))]
        elif args.command == 'summary':
            result = summary(database)
        else:
            if args.command == 'move':
                move(database, args.order_id, args.version, args.action, args.actor, args.note)
            result = history(database, args.order_id)
        print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except ValueError as error:
        raise SystemExit(str(error)) from error

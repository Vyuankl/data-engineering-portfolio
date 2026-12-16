"""Run on a private, disposable PostgreSQL cluster; never use a configured database."""

import argparse
import csv
import hashlib
import io
import json
import os
import secrets
import socket
import subprocess
import tempfile
import time
import zipfile
from pathlib import Path

from reference import compute


ROOT = Path(__file__).resolve().parent
SOURCES = {
    'raw_payments': ('olist_order_payments_dataset.csv',
                     'order_id,payment_sequential,payment_type,payment_installments,payment_value'),
    'raw_items': ('olist_order_items_dataset.csv',
                  'order_id,order_item_id,product_id,seller_id,shipping_limit_date,price,freight_value'),
    'orders': ('olist_orders_dataset.csv',
               'order_id,customer_id,order_status,order_purchase_timestamp,order_approved_at,'
               'order_delivered_carrier_date,order_delivered_customer_date,order_estimated_delivery_date'),
}


def experiment(archive, jdbc, folder):
    previous = time.monotonic()
    durations = {}

    def mark(stage):
        nonlocal previous
        now = time.monotonic()
        durations[stage] = round(now - previous, 3)
        previous = now
        print(f'{stage}: {durations[stage]} seconds', flush=True)

    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = str(listener.getsockname()[1])
    env = {key: value for key, value in os.environ.items() if not key.startswith('PG')}
    env.update(PGPORT=port, PGHOST='127.0.0.1', PGUSER='lab', PGDATABASE='postgres',
               PGPASSWORD=secrets.token_urlsafe(24))

    def run(*cmd, data=None):
        result = subprocess.run(cmd, cwd=ROOT, env=env, input=data, stdout=subprocess.PIPE, check=True)
        return result.stdout.decode().strip()

    def sql(statement, data=None):
        return run('psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-c', statement, data=data)

    def replay(mode):
        return run('java', '-cp', os.pathsep.join([str(folder), str(jdbc)]), 'Replay', mode)

    run('javac', '--release', '17', '-d', folder, 'Replay.java')
    password = folder / 'password'
    password.write_text(env['PGPASSWORD'] + '\n')
    cluster = folder / 'pg'
    run('initdb', '-D', cluster, '-U', 'lab', '--auth=scram-sha-256', '--pwfile', password,
        '--no-locale', '-E', 'UTF8')
    run('pg_ctl', '-D', cluster, '-o', f"-h 127.0.0.1 -p {port} -c unix_socket_directories=''",
        '-l', folder / 'log', '-w', 'start')
    try:
        report = {'postgres': sql('SHOW server_version'), 'sources': {}, 'stage_seconds': durations}
        mark('setup')
        run('psql', '-Xq', '-v', 'ON_ERROR_STOP=1', '-f', 'schema.sql')
        with zipfile.ZipFile(archive) as source:
            for table, (filename, header) in SOURCES.items():
                if source.getinfo(filename).file_size > 100_000_000:
                    raise ValueError('unexpected table size')
                data = source.read(filename)
                actual = next(csv.reader(io.StringIO(data.split(b'\n', 1)[0].decode('utf-8-sig'))))
                if actual != header.split(','):
                    raise ValueError(f'wrong source header: {actual}')
                sql(f'COPY {table} FROM STDIN WITH (FORMAT csv, HEADER true)', data)
                report['sources'][filename] = {'sha256': hashlib.sha256(data).hexdigest(),
                                              'rows': int(sql(f'SELECT count(*) FROM {table}'))}
        mark('import')
        run('psql', '-Xq', '-v', 'ON_ERROR_STOP=1', '-f', 'reconcile.sql')
        report['orders'] = json.loads(sql('''
            SELECT json_object_agg(issue,num) FROM (SELECT issue,count(*) num FROM recon GROUP BY issue) totals
        '''))
        report['amounts_cents'] = json.loads(sql('''
            SELECT json_build_object('naive_inner_paid', (SELECT sum(amount) FROM payments JOIN items USING(order_id)),
                'matched_keys_paid', sum(paid) FILTER (WHERE due IS NOT NULL),
                'paid', sum(paid), 'due', sum(due), 'split_orders',count(*) FILTER (WHERE parts>1),
                'multi_line_split',count(*) FILTER (WHERE parts>1 AND lines>1),
                'excluded_zero_parts',(SELECT count(*) FROM payments WHERE amount=0),
                'no_detail_headers',(SELECT count(*) FROM orders LEFT JOIN recon USING(order_id) WHERE issue IS NULL))
            FROM recon
        '''))
        report['gaps_by_status'] = json.loads(sql('''
            SELECT coalesce(json_agg(summary),'[]') FROM (SELECT status, count(*) orders, sum(abs(delta)) abs_cents
            FROM recon WHERE issue='amount_gap' GROUP BY status ORDER BY status) summary
        '''))
        with zipfile.ZipFile(archive) as source:
            expected = compute(source)
        for key, value in expected.items():
            if report[key] != value:
                raise RuntimeError(f'SQL/reference mismatch: {key}: {report[key]} != {value}')
        mark('reconcile_and_compare')
        report['injection'] = replay('inject')
        if sql('SELECT cursor_id,(SELECT count(*) FROM wallets),(SELECT count(*) FROM journal) FROM progress') != '5000|5000|10000':
            raise RuntimeError('partial commit after injected failure')
        report['restart'] = replay('resume')
        report['second_replay'] = replay('resume')
        if not report['second_replay'].endswith('committed=0'):
            raise RuntimeError('second run not a no-op')
        mark('replay_and_restart')
        report['simulated_race'] = replay('race').splitlines()
        mark('concurrency')
        sql('ANALYZE wallets; ANALYZE transfers; ANALYZE journal')
        run('psql', '-Xq', '-f', 'check.sql')
        report['simulated_bank'] = {day: json.loads(sql(
            f"SELECT json_object_agg(name,state) FROM bank_status(date '{day}')"))
            for day in ('2026-01-02', '2026-01-03')}
        report['unbalanced'] = int(sql('SELECT count(*) FROM (SELECT event_id FROM journal GROUP BY event_id HAVING sum(delta)<>0) bad'))
        mark('ledger_checks')
        return report
    finally:
        run('pg_ctl', '-D', cluster, '-m', 'fast', '-w', 'stop')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('archive', type=Path)
    parser.add_argument('--jdbc', type=Path, default=Path.home() / '.m2/repository/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    if not args.jdbc.is_file():
        parser.error('supply --jdbc /path/to/postgresql.jar')
    with tempfile.TemporaryDirectory(prefix='settlement-') as temporary:
        summary = experiment(args.archive, args.jdbc.resolve(), Path(temporary))
    text = json.dumps(summary, indent=2, sort_keys=True)
    if args.output:
        args.output.write_text(text + '\n', encoding='utf-8')
    print(text)

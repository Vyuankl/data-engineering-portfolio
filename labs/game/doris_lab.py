"""Validate Cookie Cats in a fresh, local-only Apache Doris container."""

import argparse
import hashlib
import json
import math
import os
import secrets
import statistics
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing, contextmanager
from http.client import HTTPConnection
from pathlib import Path
from threading import Barrier

from retention import load


IMAGE = ('apache/doris:all-in-one-4.1.5@sha256:'
         '7c9c0348659d3229c667246926bb8cc72d0593cef9945126c5cf8fda92fcebab')
METRICS = ('players', 'd1', 'd7', 'both', 'd7_without_d1')
LIMITS = (0, 1, 30, 40)
DETAIL = '''SELECT arm, COUNT(*), SUM(day1), SUM(day7), SUM(day1*day7), SUM((1-day1)*day7)
            FROM events WHERE rounds >= %s GROUP BY arm'''
BITMAP = '''SELECT arm, bitmap_count(audience), bitmap_count(first_day), bitmap_count(seventh_day),
                   bitmap_count(bitmap_and(first_day,seventh_day)),
                   bitmap_count(bitmap_and_not(seventh_day,first_day))
            FROM (SELECT arm, bitmap_union(players) AS audience, bitmap_union(d1) AS first_day,
                         bitmap_union(d7) AS seventh_day
                  FROM cohorts WHERE floor_rounds >= %s GROUP BY arm) grouped'''
ROLLUP = '''INSERT INTO cohorts
            SELECT arm, CASE WHEN rounds >= 40 THEN 40 WHEN rounds >= 30 THEN 30
                             WHEN rounds > 0 THEN 1 ELSE 0 END AS floor_rounds,
                   bitmap_union(to_bitmap(uid)),
                   bitmap_union(if(day1=1,to_bitmap(uid),bitmap_empty())),
                   bitmap_union(if(day7=1,to_bitmap(uid),bitmap_empty()))
            FROM events GROUP BY arm, floor_rounds'''


def verify(rows, expected):
    actual = {arm: dict(zip(METRICS, values, strict=True)) for arm, *values in rows}
    if len(rows) != len(expected) or actual != expected:
        raise ValueError(f'cohort mismatch: {rows} != {expected}')


def check_load(result, size):
    expected = dict(Status='Success', NumberLoadedRows=size, NumberTotalRows=size,
                    NumberFilteredRows=0, NumberUnselectedRows=0)
    if any(result.get(key) != value for key, value in expected.items()):
        raise ValueError(f'Stream Load rejected: {result}')


@contextmanager
def stage(name):
    print(f'Doris: {name}', file=sys.stderr, flush=True)
    try:
        yield
    except Exception as error:
        message = f'Doris: {name} failed ({type(error).__name__})'
        if os.getenv('GITHUB_ACTIONS') == 'true':
            print(f'::error::{message}', file=sys.stderr, flush=True)
        summary = os.getenv('GITHUB_STEP_SUMMARY')
        if summary:
            try:
                with open(summary, 'a', encoding='utf-8') as output:
                    print(message, file=output)
            except OSError as failure:
                print(f'Cannot append summary: {failure}', file=sys.stderr)
        raise


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True).strip()


def ready_ports(instance):
    for attempt in range(90):
        state = json.loads(docker('inspect', '--format', '{{json .State}}', instance))
        if not state['Running']:
            break
        if state.get('Health', {}).get('Status') == 'healthy':
            sql_port, load_port = [int(docker('port', instance, port).rsplit(':', 1)[1])
                                   for port in ('9030/tcp', '8040/tcp')]
            return sql_port, load_port, docker('inspect', '--format', '{{.Image}}', instance)
        time.sleep(2)
    raise RuntimeError('Doris did not become healthy: ' + docker('logs', '--tail', '35', instance))


@contextmanager
def container():
    with stage('container_start'):
        instance = docker('run', '-d', '-p', '127.0.0.1::9030', '-p', '127.0.0.1::8040', IMAGE)
    try:
        with stage('container_health'):
            ports = ready_ports(instance)
        yield ports
    finally:
        original = sys.exc_info()[1]
        try:
            with stage('container_cleanup'):
                docker('rm', '-fv', instance)
        except Exception as cleanup:
            if original is None:
                raise
            print(f'Cleanup also failed: {cleanup}', file=sys.stderr)


def wait_for_storage(cursor, timeout=60):
    deadline = time.monotonic() + timeout
    polls = 0
    while True:
        polls += 1
        cursor.execute('SHOW BACKENDS')
        columns = [field[0].lower() for field in cursor.description]
        last = []
        for row in cursor.fetchall():
            backend = dict(zip(columns, row, strict=True))
            alive = str(backend['alive']).lower()
            retiring = str(backend['systemdecommissioned']).lower()
            total = str(backend['totalcapacity']).split()
            available = str(backend['availcapacity']).split()
            last.append((alive, retiring, backend['totalcapacity'], backend['availcapacity']))
            if (alive == 'true' and retiring == 'false' and float(total[0]) > 0
                    and float(available[0]) > (1 if available[1:] in ([], ['B']) else 0)):
                return polls
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f'No live Doris storage after {polls} checks (alive, retiring, total, free): {last}')
        time.sleep(min(2, remaining))


def stream_load(port, players):
    body = ''.join(f'{uid},{arm},{rounds},{first},{seventh}\n'
                   for uid, (arm, rounds, first, seventh) in players.items()).encode('ascii')
    with closing(HTTPConnection('127.0.0.1', port, timeout=90)) as client:
        client.request('PUT', '/api/gatelens/events/_stream_load', body, headers={
            'Authorization': 'Basic cm9vdDo=', 'Expect': '100-continue', 'format': 'csv',
            'column_separator': ',', 'strict_mode': 'true', 'max_filter_ratio': '0',
            'label': 'gatelens_' + secrets.token_hex(8)})
        response = client.getresponse()
        if response.status != 200:
            raise RuntimeError(f'Stream Load HTTP {response.status}: {response.read(300)}')
        result = json.load(response)
        check_load(result, len(players))
        return result['NumberLoadedRows']


def check_queries(cursor, expected, query, offset=0):
    timings = []
    for minimum in LIMITS[offset:] + LIMITS[:offset]:
        start = time.perf_counter_ns()
        cursor.execute(query, (minimum,))
        rows = cursor.fetchall()
        timings.append((time.perf_counter_ns() - start) / 1e6)
        verify(rows, expected[str(minimum)]['counts'])
    return timings


def concurrent_queries(connect, expected, query, workers):
    barrier = Barrier(workers, timeout=60)

    def worker(index):
        with connect() as database, database.cursor() as cursor:
            check_queries(cursor, expected, query)
            barrier.wait()
            samples = []
            for iteration in range(5):
                samples.extend(check_queries(cursor, expected, query, (iteration + index) % len(LIMITS)))
            return samples

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(worker, index) for index in range(workers)]
        try:
            samples = sorted(value for future in as_completed(futures) for value in future.result())
        except Exception:
            barrier.abort()
            raise
    return dict(clients=workers, queries=len(samples), median_ms=round(statistics.median(samples), 3),
                p95_ms=round(samples[math.ceil(0.95 * len(samples)) - 1], 3))


def experiment(source):
    with stage('input'):
        import pymysql

        baseline = json.loads(Path(__file__).with_name('run.json').read_text())
        if hashlib.sha256(source.read_bytes()).hexdigest() != baseline['sha256']:
            raise ValueError('expected the pinned Cookie Cats input')
        with source.open(encoding='utf-8-sig', newline='') as stream:
            players, _ = load(stream)
    expected = baseline['descriptive_only_min_rounds']
    with container() as (port, load_port, image_id):
        def connect(database='gatelens'):
            return pymysql.connect(host='127.0.0.1', port=port, user='root', database=database,
                                   autocommit=True, connect_timeout=10, read_timeout=90)

        with stage('storage_ready'), connect(None) as database, database.cursor() as cursor:
            storage_polls = wait_for_storage(cursor)
        with stage('schema'), connect(None) as database, database.cursor() as cursor:
            cursor.execute('CREATE DATABASE gatelens')
            cursor.execute('USE gatelens')
            cursor.execute('''CREATE TABLE events (uid BIGINT NOT NULL, arm VARCHAR(10) NOT NULL,
                rounds BIGINT NOT NULL, day1 TINYINT NOT NULL, day7 TINYINT NOT NULL)
                DUPLICATE KEY(uid) DISTRIBUTED BY HASH(uid) BUCKETS 4 PROPERTIES ("replication_num"="1")''')
            cursor.execute('''CREATE TABLE cohorts (arm VARCHAR(10) NOT NULL, floor_rounds INT NOT NULL,
                players BITMAP BITMAP_UNION, d1 BITMAP BITMAP_UNION, d7 BITMAP BITMAP_UNION)
                AGGREGATE KEY(arm,floor_rounds) DISTRIBUTED BY HASH(arm) BUCKETS 2
                PROPERTIES ("replication_num"="1")''')
        with stage('stream_load'):
            loaded = stream_load(load_port, players)
        with stage('detail'), connect() as database, database.cursor() as cursor:
            check_queries(cursor, expected, DETAIL)
        for attempt in range(2):
            with stage(f'rollup_{attempt + 1}'), connect() as database, database.cursor() as cursor:
                cursor.execute(ROLLUP)
                check_queries(cursor, expected, BITMAP)
        report = dict(image=IMAGE, image_id=image_id, loaded=loaded, sha256=baseline['sha256'],
                      storage_polls=storage_polls, rollup_writes=2, baseline_cells=40, different_cells=0)
        for name, query in [('detail', DETAIL), ('bitmap', BITMAP)]:
            report[name] = []
            for workers in (1, 4):
                with stage(f'{name}_{workers}_clients'):
                    report[name].append(concurrent_queries(connect, expected, query, workers))
        return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('csv', type=Path)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    text = json.dumps(experiment(args.csv), indent=2)
    print(text)
    if args.output:
        args.output.write_text(text + '\n', encoding='utf-8')

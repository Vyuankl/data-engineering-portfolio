"""Validate Cookie Cats in a fresh, local-only Apache Doris container."""

import argparse
import hashlib
import json
import math
import secrets
import statistics
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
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


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True).strip()


@contextmanager
def container():
    instance = docker('run', '-d', '-p', '127.0.0.1::9030', '-p', '127.0.0.1::8040', IMAGE)
    try:
        for attempt in range(90):
            state = json.loads(docker('inspect', '--format', '{{json .State}}', instance))
            if not state['Running']:
                break
            if state.get('Health', {}).get('Status') == 'healthy':
                sql_port, load_port = [int(docker('port', instance, port).rsplit(':', 1)[1])
                                       for port in ('9030/tcp', '8040/tcp')]
                yield sql_port, load_port, docker('inspect', '--format', '{{.Image}}', instance)
                return
            time.sleep(2)
        raise RuntimeError('Doris did not become healthy: ' + docker('logs', '--tail', '35', instance))
    finally:
        docker('rm', '-fv', instance)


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
        samples = sorted(value for group in pool.map(worker, range(workers)) for value in group)
    return dict(clients=workers, queries=len(samples), median_ms=round(statistics.median(samples), 3),
                p95_ms=round(samples[math.ceil(0.95 * len(samples)) - 1], 3))


def experiment(source):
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

        with connect(None) as database, database.cursor() as cursor:
            cursor.execute('CREATE DATABASE gatelens')
            cursor.execute('USE gatelens')
            cursor.execute('''CREATE TABLE events (uid BIGINT NOT NULL, arm VARCHAR(10) NOT NULL,
                rounds BIGINT NOT NULL, day1 TINYINT NOT NULL, day7 TINYINT NOT NULL)
                DUPLICATE KEY(uid) DISTRIBUTED BY HASH(uid) BUCKETS 4 PROPERTIES ("replication_num"="1")''')
            cursor.execute('''CREATE TABLE cohorts (arm VARCHAR(10) NOT NULL, floor_rounds INT NOT NULL,
                players BITMAP BITMAP_UNION, d1 BITMAP BITMAP_UNION, d7 BITMAP BITMAP_UNION)
                AGGREGATE KEY(arm,floor_rounds) DISTRIBUTED BY HASH(arm) BUCKETS 2
                PROPERTIES ("replication_num"="1")''')
            loaded = stream_load(load_port, players)
            check_queries(cursor, expected, DETAIL)
            for attempt in range(2):
                cursor.execute(ROLLUP)
                check_queries(cursor, expected, BITMAP)
        report = dict(image=IMAGE, image_id=image_id, loaded=loaded, sha256=baseline['sha256'],
                      rollup_writes=2, baseline_cells=40, different_cells=0)
        for name, query in [('detail', DETAIL), ('bitmap', BITMAP)]:
            report[name] = [concurrent_queries(connect, expected, query, workers) for workers in (1, 4)]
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

"""Gate experiment: exact cohorts, denominator sensitivity and SQL cross-check."""

import argparse
import csv
import hashlib
import json
import math
import sqlite3
import statistics
import time
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path


ARMS = ('gate_30', 'gate_40')
MASKS = (*ARMS, 'd1', 'd7', 'played', 'r30', 'r40')
FIELDS = ['userid', 'version', 'sum_gamerounds', 'retention_1', 'retention_7']


def load(stream):
    reader = csv.reader(stream)
    if next(reader, None) != FIELDS:
        raise ValueError('unexpected Cookie Cats header')
    players = {}
    duplicates = 0
    for line, row in enumerate(reader, 2):
        try:
            uid, arm, rounds, day1, day7 = row
            uid, rounds = int(uid), int(rounds)
            if uid < 0 or rounds < 0 or arm not in ARMS:
                raise ValueError('invalid player, rounds or arm')
            flags = {'true': 1, 'false': 0}
            entry = arm, rounds, flags[day1.lower()], flags[day7.lower()]
            if uid in players:
                if entry != players[uid]:
                    raise ValueError('conflicting assignment or outcome')
                duplicates += 1
            else:
                players[uid] = entry
        except (ValueError, KeyError) as error:
            raise ValueError(f'invalid row {line}: {error}') from error
    if {entry[0] for entry in players.values()} != set(ARMS):
        raise ValueError('both experiment arms required')
    return players, duplicates


def decompose(before, after):
    if not before or before.keys() != after.keys():
        raise ValueError('need matched strata')
    for counts in (before, after):
        if any(size <= 0 or not 0 <= retained <= size for size, retained in counts.values()):
            raise ValueError('invalid cohort counts')
    totals = [sum(size for size, retained in group.values()) for group in (before, after)]
    within = mix = 0.0
    for segment in before:
        size0, retained0 = before[segment]
        size1, retained1 = after[segment]
        weight0, weight1 = size0 / totals[0], size1 / totals[1]
        rate0, rate1 = retained0 / size0, retained1 / size1
        within += (weight0 + weight1) * (rate1 - rate0) / 2
        mix += (rate0 + rate1) * (weight1 - weight0) / 2
    return {'within_pp': 100 * within, 'mix_pp': 100 * mix, 'delta_pp': 100 * (within + mix)}


def build_index(players):
    masks = {key: bytearray((len(players) + 7) // 8) for key in MASKS}
    for index, (arm, rounds, day1, day7) in enumerate(players.values()):
        for key, include in ((arm, True), ('d1', day1), ('d7', day7), ('played', rounds > 0),
                             ('r30', rounds >= 30), ('r40', rounds >= 40)):
            if include:
                masks[key][index // 8] |= 1 << (index % 8)
    return {key: int.from_bytes(value, 'little') for key, value in masks.items()}


@dataclass(frozen=True)
class Block:
    snapshot: str
    offset: int
    size: int
    masks: dict


def partition(players, shards):
    if not 1 <= shards <= len(players):
        raise ValueError('need one or more players per shard')
    ordered = sorted(players.items())
    digest = hashlib.sha256(b'GateLens:v1\n')
    for uid, (arm, rounds, first, seventh) in ordered:
        digest.update(f'{uid},{arm},{rounds},{int(first)},{int(seventh)}\n'.encode())
    snapshot = digest.hexdigest()
    blocks = []
    for number in range(shards):
        start = len(ordered) * number // shards
        end = len(ordered) * (number + 1) // shards
        blocks.append(Block(snapshot, start, end - start, build_index(dict(ordered[start:end]))))
    return blocks


def combine(blocks, total):
    if not blocks or len({block.snapshot for block in blocks}) != 1:
        raise ValueError('missing or mixed snapshot')
    distinct = {}
    for block in blocks:
        if distinct.setdefault(block.offset, block) != block:
            raise ValueError('conflicting block replay')
    merged = dict.fromkeys(MASKS, 0)
    cursor = 0
    for offset, block in sorted(distinct.items()):
        if offset != cursor or not 0 < block.size <= total - cursor:
            raise ValueError('invalid block coverage')
        masks = block.masks
        if (masks.keys() != merged.keys() or any(value < 0 or value.bit_length() > block.size for value in masks.values())
                or masks[ARMS[0]] ^ masks[ARMS[1]] != (1 << block.size) - 1):
            raise ValueError('invalid block masks')
        for key in MASKS:
            merged[key] |= masks[key] << offset
        cursor += block.size
    if cursor != total:
        raise ValueError('incomplete block coverage')
    return merged


def shard_audit(players, shards):
    blocks = partition(players, shards)
    unsafe = dict.fromkeys(MASKS, 0)
    for block in blocks:
        for key in MASKS:
            unsafe[key] |= block.masks[key]
    delivery = [*reversed(blocks), blocks[0]]
    merged = combine(delivery, len(players))
    expected = build_index(dict(sorted(players.items())))
    differences = sum((merged[key] ^ expected[key]).bit_count() for key in MASKS)
    if differences:
        raise RuntimeError(f'{differences} bit differences after merge')
    control, treatment = ARMS
    return dict(shards=shards, replayed_blocks=len(delivery) - len(blocks),
                unsafe_union_players=(unsafe[control] | unsafe[treatment]).bit_count(),
                unsafe_arm_overlap=(unsafe[control] & unsafe[treatment]).bit_count(),
                merged_players=(merged[control] | merged[treatment]).bit_count(), different_bits=differences)


def counts(masks, segment=None):
    groups = {}
    for arm in ARMS:
        cohort = masks[arm] if segment is None else masks[arm] & masks[segment]
        first, seventh = cohort & masks['d1'], cohort & masks['d7']
        groups[arm] = dict(players=cohort.bit_count(), d1=first.bit_count(), d7=seventh.bit_count(),
                           both=(first & seventh).bit_count(), d7_without_d1=(seventh & ~first).bit_count())
    return groups


def sql_counts(database, minimum):
    rows = database.execute('''
        SELECT arm, COUNT(*), SUM(day1), SUM(day7), SUM(day1 AND day7), SUM(day7 AND NOT day1)
        FROM players WHERE rounds >= ? GROUP BY arm
    ''', (minimum,))
    keys = ('players', 'd1', 'd7', 'both', 'd7_without_d1')
    result = {arm: dict.fromkeys(keys, 0) for arm in ARMS}
    for arm, *values in rows:
        result[arm] = dict(zip(keys, values))
    return result


def contrast(groups, metric):
    sizes = [groups[arm]['players'] for arm in ARMS]
    if not all(sizes):
        return None
    rates = [groups[arm][metric] / groups[arm]['players'] for arm in ARMS]
    delta = rates[1] - rates[0]
    variance = sum(rate * (1 - rate) / size for rate, size in zip(rates, sizes))
    radius = 1.96 * math.sqrt(variance)
    return {'rates': rates, 'delta_pp': 100 * delta,
            'wald95_pp': [100 * (delta - radius), 100 * (delta + radius)]}


def analyze(players):
    with closing(sqlite3.connect(':memory:')) as database:
        database.execute('CREATE TABLE players (uid INTEGER PRIMARY KEY, arm TEXT, rounds INT, day1 INT, day7 INT)')
        database.executemany('INSERT INTO players VALUES (?,?,?,?,?)',
                             ((uid, *entry) for uid, entry in players.items()))
        start = time.perf_counter_ns()
        masks = build_index(players)
        build_ms = (time.perf_counter_ns() - start) / 1e6
        thresholds = {None: 0, 'played': 1, 'r30': 30, 'r40': 40}
        queries = {'bitmap': lambda: [counts(masks, key) for key in thresholds],
                   'sqlite': lambda: [sql_counts(database, value) for value in thresholds.values()]}
        samples = {engine: [] for engine in queries}
        reference = queries['sqlite']()
        for iteration in range(8):
            for engine in (list(queries) if iteration % 2 else reversed(queries)):
                start = time.perf_counter_ns()
                results = queries[engine]()
                elapsed = (time.perf_counter_ns() - start) / 1e6
                if results != reference:
                    raise RuntimeError(f'{engine} and baseline differ: {results} != {reference}')
                if iteration:
                    samples[engine].append(elapsed)
    groups = reference[0]
    sensitivity = {}
    for minimum, subset in zip(thresholds.values(), reference):
        sensitivity[minimum] = {'counts': subset, 'd7': contrast(subset, 'd7')}
    return {'groups': groups, 'd1': contrast(groups, 'd1'), 'd7': contrast(groups, 'd7'),
            'descriptive_only_min_rounds': sensitivity, 'different_cells': 0,
            'bitmap_build_ms': build_ms, 'query_ms': samples,
            'median_ms': {key: statistics.median(values) for key, values in samples.items()}}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('csv', type=Path)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    with args.csv.open(encoding='utf-8-sig', newline='') as stream:
        players, duplicates = load(stream)
    report = analyze(players)
    report['shard_audit'] = [shard_audit(players, shards) for shards in (2, 8, 32) if shards <= len(players)]
    print('Shard audit', report['shard_audit'])
    report.update(sha256=hashlib.sha256(args.csv.read_bytes()).hexdigest(), unique=len(players),
                  duplicate_rows=duplicates, simulated_mix=decompose(
                      {'organic': (90, 72), 'ads': (10, 1)}, {'organic': (10, 9), 'ads': (90, 18)}))
    text = json.dumps(report, indent=2, allow_nan=False)
    if args.output:
        args.output.write_text(text + '\n', encoding='utf-8')
    print(json.dumps({key: report[key] for key in ('unique', 'sha256', 'duplicate_rows', 'groups', 'd1', 'd7',
                                                   'bitmap_build_ms', 'median_ms', 'different_cells')}))
    for minimum, data in report['descriptive_only_min_rounds'].items():
        print('Min rounds', minimum, data['d7'])


if __name__ == '__main__':
    main()

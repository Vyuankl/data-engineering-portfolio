"""Independent source totals; does not import the SQL replay runner."""

import argparse
import csv
import hashlib
import heapq
import io
import json
import zipfile
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path


def cents(field):
    value = Decimal(field) * 100
    if value < 0 or value != int(value):
        raise ValueError('not an exact non-negative cent amount')
    return int(value)


def gap_profile(deltas):
    bands = {}
    largest = []
    for delta in deltas:
        if not delta:
            continue
        magnitude = abs(delta)
        if len(largest) < 10:
            heapq.heappush(largest, magnitude)
        else:
            heapq.heappushpop(largest, magnitude)
        band = 'one_cent' if magnitude == 1 else 'two_to_100' if magnitude <= 100 else 'over_100'
        group = bands.setdefault(band, dict(orders=0, above=0, below=0, abs_cents=0, net_cents=0))
        group['orders'] += 1
        group['above' if delta > 0 else 'below'] += 1
        group['abs_cents'] += magnitude
        group['net_cents'] += delta
    return dict(bands=bands, top10_abs_cents=sum(largest))


def compute(archive, exceptions=None):
    sources = {}

    def rows(stem):
        name = f'olist_{stem}_dataset.csv'
        data = archive.read(name)
        sources[name] = dict(sha256=hashlib.sha256(data).hexdigest(), rows=0)
        for row in csv.DictReader(io.TextIOWrapper(io.BytesIO(data), encoding='utf-8-sig')):
            sources[name]['rows'] += 1
            yield row

    status = {row['order_id']: row['order_status'] for row in rows('orders')}
    paid, due, lines, parts = (Counter() for table in range(4))
    zero = 0
    for row in rows('order_payments'):
        key = row['order_id']
        amount = cents(row['payment_value'])
        paid[key] += amount
        parts[key] += 1
        zero += amount == 0
    for row in rows('order_items'):
        key = row['order_id']
        due[key] += cents(row['price']) + cents(row['freight_value'])
        lines[key] += 1
    issues = Counter()
    gaps = defaultdict(Counter)
    for key in paid.keys() | due.keys():
        if key not in status:
            issue = 'no_header'
        elif key not in paid:
            issue = 'items_only'
        elif key not in due:
            issue = 'payments_only'
        elif paid[key] != due[key]:
            issue = 'amount_gap'
            gaps[status[key]]['abs_cents'] += abs(paid[key] - due[key])
            gaps[status[key]]['orders'] += 1
        else:
            issue = 'matched'
        issues[issue] += 1
        if exceptions is not None and issue != 'matched':
            exceptions.append((key, issue, paid.get(key), due.get(key)))
    return dict(sources=sources, orders=dict(issues),
                gap_profile=gap_profile(paid[key] - due[key] for key in paid if key in due and key in status),
                gaps_by_status=[dict(status=key, **gaps[key]) for key in sorted(gaps)],
                amounts_cents=dict(naive_inner_paid=sum(paid[key] * lines[key] for key in paid),
                                   matched_keys_paid=sum(paid[key] for key in due),
                                   paid=sum(paid.values()), due=sum(due.values()),
                                   split_orders=sum(count > 1 for count in parts.values()),
                                   multi_line_split=sum(parts[key] > 1 and lines[key] > 1 for key in paid),
                                   excluded_zero_parts=zero,
                                   no_detail_headers=len(status.keys() - paid.keys() - due.keys())))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('archive', type=Path)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    with zipfile.ZipFile(args.archive) as archive:
        text = json.dumps(compute(archive), indent=2, sort_keys=True)
    print(text)
    if args.output:
        args.output.write_text(text + '\n', encoding='utf-8')

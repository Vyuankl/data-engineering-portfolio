"""Build a self-contained retention report from the verified aggregate snapshot."""

import argparse
import json
from pathlib import Path

from retention import ARMS, contrast


def model(report):
    segments = report['descriptive_only_min_rounds']
    if report['different_cells'] or segments['0']['counts'] != report['groups']:
        raise ValueError('source audit failed')
    previous = report['groups']
    rows = {}
    for threshold in ('0', '1', '30', '40'):
        segment = segments[threshold]
        counts = segment['counts']
        for arm in ARMS:
            group = counts[arm]
            for key in ('players', 'd1', 'd7', 'both', 'd7_without_d1'):
                if type(group[key]) is not int or not 0 <= group[key] <= min(group['players'], previous[arm][key]):
                    raise ValueError('invalid nested counts')
            if (group['both'] > group['d1'] or group['d7'] != group['both'] + group['d7_without_d1']
                    or group['d1'] + group['d7_without_d1'] > group['players']):
                raise ValueError('inconsistent overlap')
        row = dict(counts=counts, d1=contrast(counts, 'd1'), d7=contrast(counts, 'd7'))
        if row['d7'] != segment['d7'] or (threshold == '0' and any(row[day] != report[day] for day in ('d1', 'd7'))):
            raise ValueError('inconsistent contrasts')
        rows[threshold] = row
        previous = counts
    if sum(report['groups'][arm]['players'] for arm in ARMS) != report['unique']:
        raise ValueError('inconsistent denominator')
    return rows


def render(report):
    data = json.dumps(model(report), allow_nan=False).replace('<', r'\u003c')
    template = Path(__file__).with_name('dashboard.html.in').read_text(encoding='utf-8')
    return template.replace('@@ROWS@@', data)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, default=Path(__file__).with_name('run.json'))
    parser.add_argument('--output', type=Path, default=Path('run/gatelens.html'))
    args = parser.parse_args()
    if args.input.resolve() == args.output.resolve():
        parser.error('output must differ from the source report')
    page = render(json.loads(args.input.read_text(encoding='utf-8')))
    args.output.parent.mkdir(exist_ok=True, parents=True)
    args.output.write_text(page, encoding='utf-8')
    print(args.output.resolve())

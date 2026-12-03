#!/usr/bin/env python3
"""Exploration only: median of the per-run medians in syncbench-*-run*.txt."""
import pathlib
import statistics

here = pathlib.Path(__file__).resolve().parent
keys = [
    ('append, no sync', 1),
    ('append + fdatasync', 1),
    ('append + fdatasync, 64 per sync', 64),
    ('append, O_DIRECT|O_DSYNC', 1),
    ('fallocate pwrite + fdatasync', 1),
    ('mmap store + msync, growing file', 1),
    ('mmap store + msync, fixed-size file', 1),
    ('fixed-size pwrite + fdatasync', 1),
    ('fixed-size pwrite + fdatasync, 64 per sync', 64),
]
out = ["# syncbench: median of the per-run medians, in microseconds", ""]
for size in (64, 4096):
    runs = []
    for path in sorted(here.glob(f'syncbench-{size}-run*.txt')):
        table = {}
        for line in path.read_text().splitlines():
            if not line.startswith('| ') or line.startswith('| strategy') or line.startswith('| ---'):
                continue
            cells = [c.strip() for c in line[2:].split(' | ')]
            if len(cells) < 7 or not cells[3][0].isdigit():
                continue
            table[(cells[0], int(cells[2]))] = float(cells[3])
        runs.append(table)
    out.append(f"## {size}-byte records, {len(runs)} runs")
    out.append("| strategy | records per sync | p50 in each run | median |")
    out.append("| --- | ---: | --- | ---: |")
    for name, batch in keys:
        values = [r[(name, batch)] for r in runs]
        out.append(f"| {name} | {batch} | {', '.join(f'{v:.1f}' for v in values)} | {statistics.median(values):.1f} |")
    median = lambda key: statistics.median(r[key] for r in runs)
    one, fixed = median(('append + fdatasync', 1)), median(('fixed-size pwrite + fdatasync', 1))
    many, fixed_many = median(('append + fdatasync, 64 per sync', 64)), median(('fixed-size pwrite + fdatasync, 64 per sync', 64))
    out += [
        "",
        f"One record per sync: growing file {one:.1f} us, fixed-size file {fixed:.1f} us, ratio {one / fixed:.2f}x.",
        f"64 records per sync: growing file {many:.1f} us, fixed-size file {fixed_many:.1f} us, ratio {many / fixed_many:.2f}x, "
        f"which is {64e6 / fixed_many:,.0f} records per second through one syncing thread.",
        "",
    ]
text = "\n".join(out)
(here / 'syncbench-summary.txt').write_text(text)
print(text)

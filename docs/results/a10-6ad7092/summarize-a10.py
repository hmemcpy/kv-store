#!/usr/bin/env python3
from pathlib import Path
from statistics import median
import json
import sys

root = Path(sys.argv[1])
for path in sorted(root.glob('*/trials.tsv')):
    groups = {}
    for line in path.read_text().splitlines():
        fields = dict(item.split('=', 1) for item in line.split('\t') if '=' in item)
        if 'checkpoint_restart' not in fields:
            continue
        assert fields['checkpoint_restart'] == 'passed', fields
        groups.setdefault(fields['variant'], []).append(fields)
    print(path.parent.name)
    for label, rows in groups.items():
        assert len(rows) == 4, (path, label, len(rows))
        print(f'  {label}')
        for name, scale in (
            ('completed_per_s', 1), ('get_arrival_p50_ns', 1e3),
            ('get_arrival_p95_ns', 1e3), ('get_arrival_p99_ns', 1e3),
            ('set_arrival_p50_ns', 1e3), ('set_arrival_p95_ns', 1e3),
            ('set_arrival_p99_ns', 1e3), ('get_arrival_n', 1),
            ('set_arrival_n', 1), ('server_sampled_peak_rss_kib', 1024),
            ('server_sampled_peak_threads', 1), ('server_cpu_ticks', 1),
            ('generator_cpu_ticks', 1), ('server_resource_samples', 1),
        ):
            vals = [float(row[name]) / scale for row in rows]
            print(f'    {name}: median {median(vals):.3f}, [{min(vals):.3f}, {max(vals):.3f}]')
        for name in ('offered', 'dispatched', 'completed', 'rejected', 'uncertain', 'transport_errors',
                     'generator_no_idle', 'generator_lag_ge_interval'):
            print(f'    {name}: total {sum(int(row[name]) for row in rows)}')
        metrics = [Path(json.loads(row['server_metrics'])) for row in rows]
        pinned = [json.loads((path.parent / metric.parent.name / metric.name).read_text())
                  for metric in metrics]
        for name in ('sync_count', 'sync_ns', 'socket_output_ns', 'queue_wait_ns', 'peak_inflight_bytes',
                     'compaction_completed_count'):
            if name in pinned[0]:
                print(f'    {name}: median {median(row[name] for row in pinned)}')

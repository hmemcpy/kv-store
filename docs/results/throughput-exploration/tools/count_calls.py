#!/usr/bin/env python3
"""Exploration only. Counts the system calls one server makes per operation.

    python3 count_calls.py SERVER_BINARY OUTPUT_FILE

The generator runs a baseline (startup plus prefill of 20000 keys), then a
counted number of operations. Counts come from countshim.so via LD_PRELOAD.
"""
import os
import pathlib
import shutil
import subprocess
import sys

here = pathlib.Path(__file__).resolve().parent
bench = here / "kvexplore/target/release/e2e-bench"
shim = here / "countshim.so"
server, out = sys.argv[1], pathlib.Path(sys.argv[2])
data = here / "data/count"
env = dict(os.environ, SERVER_LD_PRELOAD=str(shim))


def run(args):
    shutil.rmtree(data, ignore_errors=True)
    counts_path = here / "data/counts.txt"
    if counts_path.exists():
        counts_path.unlink()
    subprocess.run(
        [str(bench), server, str(data), "20000", *args],
        env=dict(env, SERVER_COUNT_OUT=str(counts_path)),
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    counts = {}
    for line in counts_path.read_text().splitlines():
        name, value = line.split()
        counts[name] = int(value)
    shutil.rmtree(data, ignore_errors=True)
    return counts


def subtract(now, base):
    return {name: now[name] - base.get(name, 0) for name in now if now[name] - base.get(name, 0) > 0}


base = run(["exact", "1", "100", "16", "1"])
total_base = sum(base.values())
lines = [
    f"# System calls per operation for {pathlib.Path(server).name}",
    "",
    "Startup plus the prefill of 20,000 keys made "
    + f"{total_base} of the counted calls in total, mostly one per prefill request.",
    "",
    "| operation | operations | calls per operation | which calls |",
    "| --- | ---: | ---: | --- |",
]
cases = [
    ("GET, one request at a time", ["exact", "1", "100", "16", "200001"], 200000),
    ("SET, one request at a time", ["exact", "1", "0", "16", "2001"], 2000),
    ("GET, 16 pipelined per send", ["exactpipe", "1", "16", "12501"], 16 * 12500),
    ("GET, 128 pipelined per send", ["exactpipe", "1", "128", "1563"], 128 * 1562),
]
for label, args, operations in cases:
    calls = subtract(run(args), base)
    total = sum(calls.values())
    which = ", ".join(f"{name} {value / operations:.2f}" for name, value in sorted(calls.items(), key=lambda item: -item[1]))
    lines.append(f"| {label} | {operations:,} | {total / operations:.2f} | {which} |")
out.write_text("\n".join(lines) + "\n")
print("\n".join(lines))

#!/usr/bin/env python3
"""Plan and run matched KV subprocess benchmarks, after the row's correctness gate."""

import argparse
import csv
import hashlib
import json
from pathlib import Path
import shlex
import statistics
import subprocess


def cell(name, workload="hot", clients=8, ops=24000, warmup=1000, **args):
    return (name, dict(workload=workload, clients=clients, ops=ops, warmup=warmup, **args))


def mix():
    return [cell(f"{workload}-{n}", workload, n) for workload in ("read-heavy", "hot", "write-heavy")
            for n in (1, 8, 64)]


def arrivals():
    return [cell("sparse", clients=8, ops=2000, warmup=40, mode="open", rate=200),
            cell("bursts", clients=32, ops=12000, mode="open", rate=2000, burst=8),
            *[cell(f"sustained-{r}", clients=32, ops=10000, mode="open", rate=r)
              for r in (1000, 4000, 8000, 16000)]]


def sizes(workload="large-overwrites", **args):
    return [cell(f"{workload}-{size}", workload, 8, min(12000, (1 << 30) // size), 16,
                 value_bytes=size, **args) for size in (256, 4096, 262144, 1048576)]


def key_growth():
    return [cell(f"populated-{keys}-{size}", "read-heavy", keys=keys, key_bytes=size)
            for keys in (64, 4096, 65536) for size in (9, 1024)] + [
            cell(f"inserts-{size}", "distinct", warmup=0, key_bytes=size) for size in (9, 1024)]


REWRITE = [cell(f"rewrites-{n}-{ops}", "compaction", n, ops, 0)
           for n in (1, 8, 32) for ops in (2000, 16000)]

ROWS = {
    "A01": (("mutex-writer",), [cell(f"{w}-{n}", w, n, warmup=0, write_percent=100)
                                for w in ("hot", "distinct") for n in (1, 8, 32, 64)]),
    "A02": (("command-loop",), mix() + arrivals()),
    "A03": (("mutex-map",), mix()),
    "A04": (("global-lock", "partitioned"), [cell(f"single-tenant-{n}", keys=256, clients=n)
                                            for n in (1, 8, 64)] + [cell("single-hot-key"),
            cell("balanced-four-tenants", clients=64, keys=256, tenant_clients="2:16,3:16,4:16"),
            cell("one-hot-tenant-key", clients=64, tenant_clients="2:2,3:2,4:2")]),
    "A05": (("snapshot",), [cell(f"read-overwrites-{n}", "read-heavy", keys=n) for n in (64, 4096, 65536)]
            + [cell("snapshot-inserts", "distinct", warmup=0)]),
    "A06": (("b-tree",), key_growth()),
    "A07": (("copy-values",), sizes("read-heavy", keys=8)
            + sizes("slow-readers", keys=8, slow_clients=2, slow_ms=20)),
    "A08": (("condvar-queue",), [cell(f"queue-{n}", "write-heavy", n) for n in (1, 8, 32, 64)] + arrivals()),
    "A09": (("count-only",), [cell(f"max-values-{cap}mib-{n}", "max-values", n, 1024, 16)
                            for cap in (32, 64, 128) for n in (8, 112)]),
    "A10": ((), []),  # owned by the Tokio lane
    "A11": (("sync-each", "timed-batch"), arrivals() + [cell("closed", "write-heavy")]),
    "A12": (("coalesced",), [cell(f"{w}-writes-{n}", w, n, warmup=0, write_percent=100)
                             for w in ("hot", "distinct") for n in (1, 8, 32, 64)]),
    "A13": (("publish-before-sync",), mix() + arrivals()),
    "A14": (("background-sync",), [cell(f"closed-writes-{n}", "write-heavy", n) for n in (1, 8, 64)] + arrivals()),
    "A15": (("concurrent-dispatch",), [cell(f"pipeline-{d}-{n}", "read-heavy", n, write_percent=0, pipeline_depth=d)
                                      for d in (1, 4, 16) for n in (1, 8, 32)]),
    "S01": (("trailing-checksum",), sizes()),
    "S02": (("length-only",), sizes()),
    "S03": (("checksums-only-sealed",), REWRITE),
    "S04": (("strict-tail",), key_growth()),
    "S05": (("filename-scan",), REWRITE),
    "S06": (("paused-rewrite", "append-forever"), REWRITE),
    "S07": (("late-compaction",), REWRITE),
    "S08": (("latest-only",), sizes()),
    "S09": (("unprotected",), [cell("one-owner-restart", "distinct", warmup=0)]),
    "S10": (("line-protocol",), sizes("read-heavy", keys=8) +
             [cell(f"keys-{size}", "hot", key_bytes=size) for size in (9, 1024)]),
    "S11": (("raw-boundary",), mix() + sizes()),
    "S12": (("generic-error",), [cell("ordinary", "write-heavy"), cell("quota", "distinct", ops=3000, warmup=0)]),
    "S13": ((), []),  # optional authenticated prototype
}

# Counterexamples must be kept separate and cannot qualify an arm for selection.
WEAKER = {"A02", "A09", "A13", "A14", "A15", "S01", "S02", "S03", "S04", "S05", "S06", "S07", "S08", "S09", "S12"}
EQUIVALENT_METRIC = {
    "A01": "throughput", "A03": "arrival p99", "A04": "arrival p99", "A05": "GET arrival p99",
    "A06": "arrival p99", "A07": "GET arrival p99", "A08": "throughput", "A11": "SET arrival p99",
    "A12": "publication time", "S06": "SET arrival p99 and rewrite bytes",
    "S07": "completed compaction under disk pressure", "S10": "CPU/completed operation and wire bytes",
    "S11": "CPU/completed operation plus compile-fail evidence",
}


def budgets(row, name):
    shared = dict(max_connections=128, max_key_bytes=1024, max_value_bytes=1048576,
                  max_request_bytes=1050624, max_header_bytes=64, max_arguments=8,
                  queue_capacity=128, inflight_bytes=67108864, tenant_quota_bytes=536870912,
                  node_quota_bytes=536870912, disk_budget_bytes=8589934592, batch_bytes=4194304,
                  segment_bytes=67108864, compaction_memory_bytes=1073741824,
                  compaction_min_reclaim_bytes=268435456, io_timeout_ms=5000)
    if row in {"S03", "S05", "S06", "S07"}:
        shared.update(segment_bytes=1048576, compaction_min_reclaim_bytes=1048576)
    if row == "S07":
        shared.update(disk_budget_bytes=4194304)
    if row == "A09":
        shared.update(inflight_bytes=int(name.split("-")[2].removesuffix("mib")) << 20)
    if row == "S10":
        shared.update(max_request_bytes=2101248)
    if row == "S12" and name == "quota":
        shared.update(tenant_quota_bytes=4096)
    return shared


def flag(name):
    return "--" + name.replace("_", "-")


def sha256(path):
    with Path(path).open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def bench_command(args, row, mode, name, workload, out, evidence):
    base = "version-dispatch" if row == "S08" else "baseline"
    sync = "sync-before-OK" if row != "A14" else "periodic-sync-after-OK"
    cmd = [args.bench, "--output", str(out), "--profile", "release", "--trials", "4", "--seed", "42",
           "--timeout-ms", "5000", "--variant", "baseline", args.server, args.source, "sync-before-OK",
           "--variant", "alternate", args.server, args.source, sync,
           "--variant-arg", "baseline", "--experiment", "--variant-arg", "baseline", base,
           "--variant-arg", "alternate", "--experiment", "--variant-arg", "alternate", mode,
           "--evidence", str(evidence)]
    if row == "S10":
        cmd += ["--variant-wire", "alternate", "hex-lines"]
    for key, value in budgets(row, name).items():
        cmd += ["--server-arg", flag(key), "--server-arg", str(value)]
    for key, value in workload.items():
        cmd += [flag(key), str(value)]
    return cmd


def require_gate(path, row, modes):
    with path.open(newline="") as handle:
        results = {(item["row"], item["arm"]): item["status"]
                   for item in csv.DictReader(handle, delimiter="\t")}
    expected = {"baseline": "BASELINE_PASS",
                **{mode: "COUNTEREXAMPLE" if row in WEAKER else "EQUIVALENT" for mode in modes}}
    if row == "S08":
        expected["version-dispatch"] = "EQUIVALENT"
    for arm, status in expected.items():
        if results.get((row, arm)) != status:
            raise SystemExit(f"{row} {arm}: required {status}, got {results.get((row, arm), 'missing')}; no timed run")


def summarize(path, workload, row, mode, name):
    with path.open() as handle:
        records = [dict(item.split("=", 1) for item in line.rstrip("\n").split("\t"))
                   for line in handle if line.startswith("trial=")]
    order = [(n, arm) for n in range(1, 5) for arm in
             (("baseline", "alternate") if n % 2 else ("alternate", "baseline"))]
    if [(int(r["trial"]), r["variant"]) for r in records] != order or any(
            r.get("checkpoint_restart") != "passed" for r in records):
        raise ValueError(f"missing restart result or incorrect trial order in {path}")
    for record in records:
        offered, dispatched, accepted, complete, rejected, uncertain, dropped = (
            int(record[k]) for k in ("offered", "dispatched", "accepted_confirmed", "completed", "rejected",
                                     "uncertain", "generator_no_idle"))
        if offered != workload["ops"] or offered != dispatched + dropped or accepted != complete or \
                dispatched != complete + rejected + uncertain:
            raise ValueError(f"invalid request accounting in {path}")
    pairs = [{r["variant"]: r for r in records if int(r["trial"]) == n} for n in range(1, 5)]
    columns = ["completed_per_s", "get_arrival_p99_ns", "set_arrival_p99_ns",
               "server_cpu_ticks_per_completed", "server_sampled_peak_rss_kib", "request_bytes_sent"]
    for record in records:
        ticks, completed = record["server_cpu_ticks"], int(record["completed"])
        record["server_cpu_ticks_per_completed"] = int(ticks) / completed if completed and ticks != "unavailable" else "unavailable"
    result = dict(row=row, mode=mode, cell=name, contract="weaker" if row in WEAKER else "review-guarantees",
                  primary=EQUIVALENT_METRIC.get(row, "contract evidence"), crossover="not evaluated from a single cell")
    for arm in ("baseline", "alternate"):
        result[arm] = {k: [pair[arm][k] for pair in pairs] for k in columns +
                       ["offered", "completed", "rejected", "uncertain", "transport_errors",
                        "generator_no_idle", "generator_lag_ge_interval"]}
    result["generator_limited"] = workload.get("mode") == "open" and any(
        int(r["generator_no_idle"]) * 1000 > int(r["offered"]) or
        int(r["generator_lag_ge_interval"]) * 100 > int(r["offered"]) for r in records)
    result["ordinary_outcomes_clean"] = not any(int(r["transport_errors"]) or int(r["uncertain"]) for r in records)
    result["extra_rejection_pct_points"] = [100 * (int(p["alternate"]["rejected"]) - int(p["baseline"]["rejected"]))
                                            / workload["ops"] for p in pairs]
    result["descriptive_only"] = [k for k in ("get", "set") if any(int(r[f"{k}_arrival_n"]) < 1000 for r in records)]
    result["paired_delta_pct"] = {}
    for key in columns:
        if any(r[key] == "unavailable" or float(r[key]) == 0 for r in records):
            continue
        deltas = [100 * (float(p["alternate"][key]) / float(p["baseline"][key]) - 1) for p in pairs]
        result["paired_delta_pct"][key] = dict(median=statistics.median(deltas), low=min(deltas), high=max(deltas))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "run"))
    parser.add_argument("--row", choices=ROWS)
    parser.add_argument("--arm", help="run or plan only this arm")
    parser.add_argument("--cell", help="run or plan only this load cell")
    parser.add_argument("--bench", default="target/release/kv-bench")
    parser.add_argument("--server", default="target/release/kv-experiment")
    parser.add_argument("--source", default="SOURCE_REVISION_AND_PATCH_DIGEST")
    parser.add_argument("--compare", default="target/release/kv-compare")
    parser.add_argument("--gate-arg", action="append", default=[], help="one extra correctness-runner token per option; use --gate-arg=--flag")
    parser.add_argument("--output", type=Path, default=Path(".amp/in/orb-backup/comparison-run"))
    args = parser.parse_args()
    if args.action == "run" and (not args.row or args.source == "SOURCE_REVISION_AND_PATCH_DIGEST"):
        parser.error("run requires a specific --row and pinned --source")
    rows = [args.row] if args.row else ROWS
    for row in rows:
        modes, cells = ROWS[row]
        if args.arm:
            modes = tuple(arm for arm in modes if arm == args.arm)
        if args.cell:
            cells = [item for item in cells if item[0] == args.cell]
        if not modes or not cells:
            if args.row and (args.arm or args.cell or args.action == "run"):
                parser.error(f"no timed cell for {row} with the requested filters")
            print(f"# {row}: owned separately or optional; see comparison-matrix.md")
            continue
        root = args.output / row
        gate = root / "correctness"
        gate_cmd = [args.compare, "--row", row, "--output", str(gate), *args.gate_arg]
        if args.action == "plan":
            print(shlex.join(gate_cmd))
        else:
            if "--baseline" not in args.gate_arg:
                parser.error("run requires --gate-arg=--baseline and the fault-enabled baseline path")
            root.mkdir(parents=True)
            binary_flags = {"--baseline", "--experiment", "--storage-experiment", "--tokio", "--tokio-experiment", "--historical-server"}
            gate_binaries = {flag: dict(path=path, sha256=sha256(path))
                             for flag, path in zip(args.gate_arg, args.gate_arg[1:]) if flag in binary_flags}
            provenance = dict(source=args.source, timed_binary=args.server,
                              timed_sha256=sha256(args.server), benchmark_sha256=sha256(args.bench), correctness=gate_cmd,
                              correctness_runner_sha256=sha256(args.compare), gate_binaries=gate_binaries)
            (root / "provenance.json").write_text(json.dumps(provenance, indent=2) + "\n")
            with (root / "correctness.log").open("w") as log:
                subprocess.run(gate_cmd, check=True, stdout=log, stderr=subprocess.STDOUT)
            require_gate(gate / "results.tsv", row, modes)
        for mode in modes:
            for name, workload in cells:
                out = root / f"{mode}--{name}"
                cmd = bench_command(args, row, mode, name, workload, out, gate / "results.tsv")
                if args.action == "plan":
                    print(shlex.join(cmd))
                else:
                    subprocess.run(cmd, check=True)
                    summary = summarize(out / "trials.tsv", workload, row, mode, name)
                    (out / "paired.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()

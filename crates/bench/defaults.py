#!/usr/bin/env python3
"""Exercise integrated blocking-server defaults one bound at a time (Python 3.11+)."""

import argparse
import json
from pathlib import Path
import re
import shlex
import shutil
import subprocess

from compare import budgets, cell, flag, sha256, summarize


MIB = 1 << 20
GIB = 1 << 30
DEFAULTS = budgets("defaults", "")

# The first argument is the single varied bound. Extra budgets are common controls.
# Large runs intentionally exercise, rather than merely configure, large bounds.
AXES = {
    "connections": ("max_connections", {}, [cell(f"idle{n}-active8", clients=8, ops=3000,
                     warmup=100, idle_clients=n, mode="open", rate=1000) for n in (48, 120)]),
    # The default 128 connections permit only 127 queued SETs behind an executing SET.
    "queue": ("queue_capacity", {"max_connections": 384},
              [cell("hot-320-writers-connections-384", clients=320, ops=12000, warmup=0, write_percent=100)]),
    "inflight": ("inflight_bytes", {}, [cell("max-64-writers", "max-values", 64, 1024, 16),
                 cell("max-112-writers", "max-values", 112, 1024, 16)]),
    "key": ("max_key_bytes", {}, [cell(f"key{n}", "distinct", ops=4000, warmup=0, key_bytes=n)
                                  for n in (256, 512, 1024)]),
    "value": ("max_value_bytes", {}, [cell("slow-256k", "slow-readers", 8, 600, 16, value_bytes=262144),
               cell("write-512k", "large-overwrites", 8, 600, 16, value_bytes=524288),
               cell("write-1024k", "max-values", 8, 600, 16)]),
    "request": ("max_request_bytes", {}, [cell("near-half-request", "large-overwrites", 8, 600, 16,
                 value_bytes=524288, key_bytes=512)]),
    "header": ("max_header_bytes", {}, [cell("ordinary-headers", ops=4000)]),
    "arguments": ("max_arguments", {}, [cell("ordinary-argc", ops=4000)]),
    "batch": ("batch_bytes", {}, [cell("hot-writes", clients=32, ops=8000, write_percent=100),
              cell("large-32-writers", "large-overwrites", 32, 1200, 16, value_bytes=262144)]),
    "segment": ("segment_bytes", {}, [cell("overwrite-64k", "compaction", 8, 8000, 0, value_bytes=65536)]),
    "reclaim": ("compaction_min_reclaim_bytes", {},
                [cell("overwrite-128k", "compaction", 8, 12000, 0, value_bytes=131072)]),
    # The rewrite needs a sealed prefix larger than twice the live output.
    # Pace overwrites so the large rewrite can finish before server shutdown.
    "compaction-memory": ("compaction_memory_bytes", {"tenant_quota_bytes": 3 * GIB, "node_quota_bytes": 3 * GIB},
                          [cell("live-just-over-1gib", "compaction", 8, 26000, 0, keys=9216,
                                value_bytes=131072, write_percent=100, slow_clients=8, slow_ms=20)]),
    "tenant-quota": ("tenant_quota_bytes", {"node_quota_bytes": 2 * GIB},
                     [cell("distinct-256k", "distinct", 8, 4600, 0, value_bytes=262144),
                      cell("overwrite-control", "large-overwrites", 8, 1000, 16)]),
    "node-quota": ("node_quota_bytes", {"tenant_quota_bytes": 2 * GIB},
                   [cell("distinct-256k", "distinct", 8, 4600, 0, value_bytes=262144)]),
    "disk-budget": ("disk_budget_bytes", {"compaction_min_reclaim_bytes": 32 * GIB},
                    [cell("overwrite-1mib", "max-values", 8, 17000, 0)]),
    "timeout": ("io_timeout_ms", {}, [cell("slow-reader-20ms", "slow-readers", 8, 600, 8, slow_ms=20),
                cell("one-stalled-reader", "slow-readers", 8, 16, 0, slow_ms=3500)]),
    "scaled-disk-policy": ("disk_budget_bytes", {"segment_bytes": MIB, "compaction_min_reclaim_bytes": MIB},
                           [cell("compaction-pressure", "compaction", 8, 8000, 0)]),
    "scaled-memory-policy": ("compaction_memory_bytes", {"segment_bytes": 2 * MIB, "compaction_min_reclaim_bytes": 2 * MIB},
                             [cell("small-live-map", "hot", 8, 6000, 0, keys=192, value_bytes=32768)]),
}
LARGE = {"compaction-memory", "disk-budget"}


def commands(args, axis, evidence):
    varied, overrides, workloads = AXES[axis]
    base = {"scaled-disk-policy": 8 * MIB, "scaled-memory-policy": 8 * MIB}.get(axis, DEFAULTS[varied])
    common = DEFAULTS | overrides
    del common[varied]
    for setting, value in (("below", base // 2), ("above", base * 2)):
        for name, workload in workloads:
            # Both arms must accept the fixture prefill and establish its sockets.
            # The separate exact-boundary tests cover rejected inputs.
            limit = min(base, value)
            if axis == "connections" and workload["clients"] + workload["idle_clients"] > limit:
                continue
            if axis == "key" and workload["key_bytes"] > limit:
                continue
            if axis == "value" and workload.get("value_bytes", MIB) > limit:
                continue
            out = args.output / axis / f"{setting}--{name}"
            cmd = [args.bench, "--output", str(out), "--profile", "release", "--trials", "4", "--seed", "42",
                   "--timeout-ms", "10000", "--evidence", str(evidence),
                   "--variant", "baseline", args.server, args.source, "sync-before-OK",
                   "--variant", "alternate", args.server, args.source, "sync-before-OK",
                   "--variant-arg", "baseline", flag(varied), "--variant-arg", "baseline", str(base),
                   "--variant-arg", "alternate", flag(varied), "--variant-arg", "alternate", str(value)]
            if axis in LARGE:
                cmd += ["--startup-timeout-ms", "240000"]
            for key, amount in common.items():
                cmd += ["--server-arg", flag(key), "--server-arg", str(amount)]
            for key, amount in workload.items():
                cmd += [flag(key), str(amount)]
            yield setting, name, workload, out, cmd


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "run"))
    parser.add_argument("--axis", choices=AXES)
    parser.add_argument("--cell", help="only this named workload")
    parser.add_argument("--bench", default="target/release/kv-bench")
    parser.add_argument("--server", default="target/release/kv-server")
    parser.add_argument("--source", default="SOURCE_REVISION_AND_PATCH_DIGEST")
    parser.add_argument("--evidence", type=Path, default=Path("validation.txt"))
    parser.add_argument("--output", type=Path, default=Path(".amp/in/orb-backup/default-studies"))
    parser.add_argument("--allow-large", action="store_true")
    args = parser.parse_args()
    if args.action == "run":
        if not args.axis or args.source == "SOURCE_REVISION_AND_PATCH_DIGEST":
            parser.error("run requires one axis and pinned --source")
        if not re.search(r"^\d+ scenarios passed$", args.evidence.read_text(), re.MULTILINE):
            parser.error("run requires successful pinned kv-validate evidence")
        if args.axis in LARGE and not args.allow_large:
            parser.error("this axis requires --allow-large and dedicated disposable storage")
        args.output.mkdir(parents=True, exist_ok=True)
        if args.axis in LARGE and shutil.disk_usage(args.output).free < 20 * GIB:
            parser.error("large runs require at least 20 GiB free disposable storage")
    for axis in ([args.axis] if args.axis else AXES):
        plan = [item for item in commands(args, axis, args.evidence) if not args.cell or item[1] == args.cell]
        if not plan and args.axis:
            parser.error(f"no such load cell for {axis}")
        if args.action == "plan":
            print(f"# {axis}: " + ("scaled policy only" if axis.startswith("scaled-") else "true configured sizes"))
            if axis == "queue":
                print("# Both arms override max-connections to 384 so the queue can bind")
        else:
            root = args.output / axis
            root.mkdir()
            (root / "provenance.json").write_text(json.dumps(dict(source=args.source, server_sha256=sha256(args.server),
              benchmark_sha256=sha256(args.bench), evidence_sha256=sha256(args.evidence)), indent=2) + "\n")
        for setting, name, workload, out, cmd in plan:
            if args.action == "plan":
                print(shlex.join(cmd))
            else:
                subprocess.run(cmd, check=True)
                result = summarize(out / "trials.tsv", workload, axis, setting, name)
                (out / "paired.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()

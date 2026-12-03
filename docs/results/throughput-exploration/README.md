# Throughput exploration record

This is the evidence behind the throughput questions in [the architecture walkthrough](../../architecture.md). It is a snapshot for Git history, not part of the maintained code. The tools are kept as source only.

**Question asked:** where does a request's time go, and what could raise throughput?

## Machine and method

- One Linux VM with 4 cores and 8 threads at 2.60 GHz, 16 GB of memory, and one ext4 virtual disk. No GPU.
- Both servers were the release build of `a89480f`. The load generator ran on the same CPUs as the server.
- Most cells ran once for 4 seconds. The GET rows at 8 and 256 connections ran two to six times and stayed within about 10%. Sync timings are medians over five runs.
- CPU time per operation comes from process counters that tick 100 times per second.
- Nothing here was built into the servers. The one exception is the prototype described below, which exists only as a patch.

These numbers show which part of a request costs what on that machine. They are not rates for another machine.

## Results

All files are in `results/`.

| File | What it holds |
| --- | --- |
| `e2e-kv-server.txt`, `e2e-kv-tokio-server.txt` | Both servers over loopback TCP: GET, pipelined GET, SET and mixed loads, with server CPU time and context switches per operation. |
| `syscall-kv-server.txt`, `syscall-kv-tokio-server.txt` | Kernel calls per operation, counted with a preload shim loaded into the server only. |
| `syscallbench.txt` | The cost of one kernel call in isolation. |
| `engine-bench.txt` | The real engine called in process, with no sockets: GETs per second by thread count, SETs per second by caller count. |
| `index-bench.txt` | Five read paths over the same hash map: no lock, one read/write lock, that lock plus one byte counter, 64 maps and 64 counters, and a pointer to an immutable map. |
| `memory-bench.txt` | Resident memory per entry for small entries loaded through the real engine. |
| `crc-bench.txt` | Speed of the store's checksum against two faster ways to compute the same value. |
| `replay-small.txt`, `replay-large.txt` | Startup replay of two logs written by the real server, with each checksum. |
| `syncbench-summary.txt`, `syncbench-*-run*.txt` | Time to make one record durable, by I/O method. The summary holds the medians. |
| `syncbench-65536.txt`, `syncbench-1048576.txt` | The same for larger records, one run each. |
| `trace-pipeline.txt` | What the server did for three GETs sent together, then for SET, SET, GET sent together. |
| `pipelined-one-connection.txt` | Pipelined GETs and SETs on one connection, 1 to 64 requests per batch, on the unchanged servers. |
| `pipelined-one-connection-prototype.txt`, `pipelined-sets-servers.txt` | The same with the prototype, and beside the unchanged servers. |
| `trace-pipeline-prototype.txt` | The SET, SET, GET trace with the prototype. |
| `proto-edges.txt` | Eight edge-case checks on both servers, unchanged and with the prototype. |
| `prototype-check.log` | `bash scripts/check.sh` run inside the prototype. All 17 scenarios passed on both servers. |

## Statements in the walkthrough and where they come from

| Statement | File |
| --- | --- |
| A lookup takes 0.25 µs in cache and 0.7 µs on a cold table of one million keys. | `engine-bench.txt` |
| One GET makes four kernel calls; a pipelined GET still makes two. | `syscall-kv-server.txt` |
| The server spends 3.7 µs in its own code and 16.7 µs in the kernel per GET at low load, for a 37 µs round trip. | `e2e-kv-server.txt`, row GET, 4 connections |
| Under load the server spends 5 to 6.5 µs per GET and reaches 0.83 to 1.0 million GETs per second. | `e2e-kv-server.txt`, rows GET, 8 to 256 connections |
| With no lock the table does 32.4 million lookups per second on 8 threads; with the lock and counter 1.9 million; with 64 maps 12.5 million; with an immutable pointer 26.8 million. | `index-bench.txt` |
| A 12-byte key with a 16-byte value uses 170 to 173 bytes. | `memory-bench.txt` |
| An append takes 0.7 µs and its sync 406 µs. A sync into a file that already has its size takes 100 µs. | `syncbench-summary.txt`, 64-byte records |
| With 64 records per sync: 518 µs against 129 µs. | `syncbench-summary.txt` |
| A memory-mapped store with `msync` costs the same as `fdatasync` or more. | `syncbench-summary.txt`, `syncbench-1048576.txt` |
| `fallocate` is no shortcut: 427 µs for 4 KiB records. | `syncbench-summary.txt` |
| The checksum runs at 0.50, 1.96 and 30 GB/s and returns the same value. | `crc-bench.txt` |
| A 500 MiB log of 256 KiB records replays in 1.38 s, 0.56 s and 0.28 s. Four million small records replay in about 2.2 s whatever the checksum. | `replay-large.txt`, `replay-small.txt` |
| Two SETs sent together make two syncs, 1.26 ms in all. Three GETs sent together are answered within 34 µs. | `trace-pipeline.txt` |
| 16 SETs sent together take 7.6 to 7.8 ms; 16 GETs take 0.20 ms. | `pipelined-one-connection.txt`, `pipelined-sets-servers.txt` |
| With the prototype, 16 SETs take about 1.0 ms and 64 take about 1.4 ms. | `pipelined-sets-servers.txt` |
| The prototype changes two things a client can see. | `proto-edges.txt` |
| The Tokio server served 0.29 million GETs per second at 256 connections and used 13.7 µs of CPU per GET; the blocking server served 0.92 million with 6.4 µs. | `e2e-kv-tokio-server.txt`, `e2e-kv-server.txt` |

## Tools

Sources are in `tools/`. None is part of the workspace.

- `syncbench.c`, `syscallbench.c`, `countshim.c`: build with `gcc -O2`. Add `-shared -fPIC` for the shim.
- `trace_pipeline.py` and `proto_edges.py` need the repository's own `tests/validation/sync_shim.c`, built as a shared library next to them under the name `syncshim.so`.
- `run-e2e.sh`, `count_calls.py`, `time_startup.sh` and `summarize_syncbench.py` drive the others.
- `rust/` is a small Cargo project that depends on the store by a relative path. Copy it out of the repository before building it. It needs the `crc32c` and `arc-swap` crates.
- `*.html` are the charts shown with the findings. They render inside Amp.

Each tool's header comment gives its command line. Data directories and build output were deleted after each run.

## Prototype: SETs pipelined on one connection share one sync

`prototype.patch` changes four files at `a89480f`:

- `crates/kv-store/src/wire.rs` adds `Decoder::feed`, which offers bytes already received to a frame, and the `Frame` type.
- `crates/kv-store/src/server.rs` and `crates/tokio-server/src/transport.rs` submit every SET already received, then wait once, then reply in request order. The first frame of a request is still read from the socket. A frame that is only partly arrived starts the next request, so a slow sender cannot hold back earlier replies. A refused SET ends the group. A GET ends the group and runs after it.

`results/prototype-check.log` is the full gate run inside the prototype: formatting, compiler and lint checks, Rust tests, and 17 scenarios on each server, all passing.

Measured on one connection with 16-byte values, median time per batch:

| Server | 1 SET | 16 SETs | 64 SETs |
| --- | ---: | ---: | ---: |
| Unchanged, blocking | 570 µs | 7,836 µs | 29,570 µs |
| Prototype, blocking | 505 µs | 1,013 µs | 1,362 µs |
| Unchanged, Tokio | 530 µs | 7,720 µs | 31,277 µs |
| Prototype, Tokio | 546 µs | 967 µs | 1,319 µs |

`results/proto-edges.txt` runs eight checks on each server. All pass on both servers, unchanged and with the prototype. Two of them show behaviour that the prototype changes:

- **A full queue.** While earlier SETs were syncing and the queue held one slot, a pipeline of two SETs answered `+OK` then `-ERR BUSY` with the prototype. The unchanged server answered `+OK` twice, because it submits one SET at a time and the second waited its turn.
- **Shutdown.** When shutdown started while a 16-SET pipeline was in its first sync, the prototype answered 16 `+OK` and all 16 values were durable after restart. The unchanged server answered one `+OK` and kept one value.

The other checks behave the same with and without the prototype: replies stay in request order, a GET after two SETs to the same key returns the second value, the reply for a complete SET arrives before the rest of a split frame, an invalid frame is answered after the SET before it, and a torn frame at the end of the stream is refused.

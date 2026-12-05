# Interview walkthrough

For a 20-minute slot, spend 12 minutes on the design, two on the demo, and six on questions. If time is short, show the write trace and restart the server. Keep the [architecture walkthrough](architecture.md) open for follow-up questions.

## 0–2 minutes · Start with OK

> I built a small key-value store in Rust. It has two commands, GET and SET. I wanted one rule I could say out loud and then test. By the time SET says OK, the server has appended the record, synced the file, and updated the map.
>
> A GET looks in memory. While the writer waits for disk, a reader on another connection can still see the previous value. The part I'd change first is the log. It grows with every write, and a restart has to read all of it.

## 2–5 minutes · What the promise costs

> On the test VM, writing a small record took under a microsecond. Syncing it took about 400. That put one client at about 1,800 SETs a second. With 256 clients sending small values, the writer could share syncs across requests and reached about 129,000 SETs a second on that VM.
>
> The writer takes one request, then takes whatever is already waiting up to the batch limit. I tried waiting two milliseconds to gather a bigger batch. It made the slowest writes worse, so the writer starts with what it has.

Show [the commit path](architecture.md#3-set-commit-path). If someone asks about a mutex, the earlier comparison found it was 14.8% faster with one hot-key client but lost about 87–88% of throughput at 64 clients. The mutex version grouped about three records per sync. The dedicated writer grouped 38–39. Those are results from that comparison. [Writer and batch experiments][core-study] · [Single- and multi-client run][e2e].

## 5–8 minutes · Show one trace

One client sent `SET pipe:a p1`, `SET pipe:a p2`, and `GET pipe:a` in one socket write.

| Time from first append | What the server did |
| ---: | --- |
| 0 µs | Appended the record for `p1` |
| 8–588 µs | Synced the file |
| 632 µs | Sent the first OK |
| 662 µs | Appended the record for `p2` |
| 668–1,198 µs | Synced the file |
| 1,236 µs | Sent the second OK |
| 1,259 µs | Replied to GET with `p2` |

> The client sends both SETs at once. The server still waits for the first SET before it takes the second. Then the GET sees the second value. The trace shows the append, the sync, and then OK. The map update sits between sync and OK in the code.

Use [the original trace][trace] and [`Writer::process`](../crates/kv-store/src/writer.rs). The separate run of three pipelined GETs took 34 µs from the first reply send to the last. Those are server-side timestamps. Client round-trip times are listed separately in the trace.

## 8–10 minutes · Follow a GET

> A reader takes the map's read lock, finds the value, and keeps a shared reference to it. It lets go of the lock and writes the RESP header, the shared bytes, and the trailing CRLF straight to the socket with vectored I/O, so there's no reply buffer copy and a slow client can hold on to an old value without holding the lock.
>
> The lookup took about a quarter of a microsecond in cache. At low load the whole round trip took about 37 microseconds. That gap is why I looked at the socket path before replacing the hash table.

Show [`Tenant::get`](../crates/kv-store/src/map.rs) and [`ReadLease`](../crates/kv-store/src/engine.rs). If asked about scaling, the lookup benchmark reached 32.4 million lookups/s on eight threads without the shared lock and byte counter, and 1.9 million with both. The end-to-end server topped out at about one million GETs/s on that four-core VM with the generator on the same cores. Those tests measure different things. [Read path measurements][throughput] · [End-to-end results][e2e].

## 10–12 minutes · What happens when something breaks

> At startup, the server takes the directory lock and reads the log from the beginning. It cuts off an incomplete last record. If the lengths or a checksum are wrong, it stops and leaves the log in place. It could be looking at damage to a write that already got OK.
>
> A failed append or sync leaves the write's outcome unknown. Later writes are refused. GET can still see the last values that made it into the map. A dropped connection also leaves the client unsure about a SET whose reply it missed. The console keeps the prompt open and connects again for the next command I enter.

Show [the error types](../crates/kv-store/src/lib.rs) and [recovery](../crates/kv-store/src/disk.rs). The test suite checks what the process does, including one injected sync failure. The model explores which bytes might survive under its assumptions. Physical power loss is a separate test. [Validation coverage](validation.md).

## 12–14 minutes · Demo

Start the blocking server in one terminal. Use a fresh directory so the file starts empty.

```sh
demo_dir=$(mktemp -d)
cargo run --release -p kv-store --bin kv-server -- --data-dir "$demo_dir" --bind 127.0.0.1:6379 --tenant 1 --io-timeout-ms 60000
```

Use the same `demo_dir` in this shell when restarting. Wait for `LISTENING 127.0.0.1:6379`, then open the console in another terminal.

```sh
cargo run -p kv-client --bin kv-cli -- --addr 127.0.0.1:6379
```

```text
kv> SET greeting "hello world"
OK
kv> GET greeting
"hello world"
kv> GET missing
(nil)
```

1. **Show the log.** Run `xxd "$demo_dir/append.aof"` from a shell with that directory path. After the one SET, it's 43 bytes. Eight are the tenant ID, four are the key length, four are the value length, and four are the first checksum. Then come 19 bytes of key and value and four more bytes for the record checksum. [Record layout](storage-format.md#aof-record).
2. **Restart without closing the console.** Type `shutdown` in the server terminal. Run the same server command again. The first `GET greeting` in the original console hits the closed connection and shows `kv (disconnected)>`. Enter `GET greeting` again. The console connects and returns `"hello world"`.
3. **If there's time, show a process kill.** Run `SET crasher survives` and wait for OK. From another terminal, send `kill -KILL PID` to the demo server's PID. Restart with the same directory. With the old console, the first GET reports the disconnect and the next reconnects. `GET crasher` should return `"survives"`. This is a process restart with the OS cache still intact.

## 14–20 minutes · Questions

### The write promise

**What can still break OK?**

“The filesystem and device have to honor sync. Later damage is also possible. A checksum can catch changes inside a record. If whole records disappear and the file ends at a clean boundary, the server has no saved committed length to compare with.”

**What if the last record is torn?**

“If the final header is short, or a valid header is followed by a short body or checksum, recovery trims back to the previous record. A bad checksum or impossible length stops startup. I'd restore a backup if I had one. Cutting a damaged log back to a verified prefix can lose acknowledged writes.” [Manual recovery](storage-format.md#when-recovery-refuses-the-log).

**What does a failed batch tell each client?**

“Writes rejected before append get their rejection code. For writes the server tried to append, a failed append or sync leaves the outcome unknown. GET keeps reading the previous map. After restart, recovery may find some complete unsynced records, an incomplete last record, or damage it can't repair automatically.”

**Can I retry after BUSY or a timeout?**

“BUSY tells me this request didn't reach the log. Sending it later is still a fresh unconditional SET. With a timeout I may have missed an OK. Reading the same value back usually can't tell me which request wrote it. A unique token can help identify a value if it's still there and only one attempt could have written it.”

**How did you test the order?**

“The validator runs each server over TCP. A Linux shim logs the real sync calls, holds a sync while a read checks that the new key is still absent, then lets them finish and checks the replies. It also fails one sync. The separate process-kill and partial-append cases cover different failures. None of those cuts power to the disk.” [Validation guide](validation.md).

### Performance and limits

**Why a direct RESP2 codec and buffered slice reader?**

“The wire format only has two commands and three reply shapes, so direct encode and decode methods take a few dozen lines with no extra dependencies; an earlier Serde codec added hundreds of lines of trait plumbing without being generic. Both servers and the client feed slices straight from `BufReader` into `FrameReader::feed`, which stops at frame boundaries so pipelined commands stay intact, reads each bulk payload directly into its own buffer without double-buffering, and writes `GET` values back with vectored I/O instead of copying into a reply buffer.”

**Why a separate writer and a bounded queue?**

“If a single loop waited for disk, all reads would wait too. A separate writer also lets several waiting SETs share one sync, using a reusable append buffer and moving published keys and values straight into the map. Each blocking connection reuses one completion channel across sequential SETs. There are two limits: the queue caps waiting SETs at 128 by default, and the 64 MiB budget covers active request frames, queued writes, and retained read leases. Counting requests alone can still hold a lot of big values.”

**How do reads and shutdown interact?**

“If append or sync fails, writes stay disabled while GET keeps reading the last published map. On orderly shutdown, both servers wake their blocking accept loops directly instead of polling on a timer, close idle connections, and drain accepted writes. `Store::get` returns a separate `ReadError` so a read racing with shutdown closes cleanly instead of reporting `WRITES_UNAVAILABLE`.”

**Why a hash table? What happens when it grows?**

“I only need exact-key lookups. A tree could add sorted scans, which this store doesn't offer. The map can pause readers on that tenant when it grows under the write lock. A growth experiment on the VM took about 98 ms at one million keys and 391 ms at four million. I'd look at incremental growth if that pause mattered.” [Index measurements][throughput].

**What about 1,000 SETs sent in one write?**

“The connection still handles one at a time. Each of those SETs waits for a sync, although the writer can group it with other connections' work. The prototype collected complete SETs already in the buffer and sent replies in order. That brought a batch of 16 from roughly 7.8 ms to 1.0 ms. It changes what can happen at queue limits and shutdown, so the current server keeps the simpler behavior.” [Prototype results][pipeline] · [What would change](architecture.md#let-sets-pipelined-on-one-connection-share-one-sync).

**Why two checksums? Why is the checksum slow?**

“The first covers the tenant and the lengths, so recovery can check the header before allocating for the body. The second checks the entire record. The byte-at-a-time CRC-32C ran at 0.50 GB/s. A safe eight-byte version reached 1.96 GB/s and the CPU instruction reached 30 GB/s. That helped replay large records. For small ones the time still went into allocation, hashing, and inserting into the map.” [Checksum measurements][throughput].

**What did Tokio buy?**

“Fewer threads with many idle connections. The optional server uses the same writer and storage engine. In one newer four-second test at 256 connections, the blocking server handled more GETs per second. The server and load generator shared the same four cores during each run, so I'd repeat that workload before making a broader claim.” [Transport comparison](architecture.md#8-resource-limits).

### What I'd change

**The log never shrinks. How would you fix it?**

“For a first version I'd stop the server, hold the directory lock, replay the log, and write the latest value for each key to a temporary log. I'd sync it, rename it over the old log, then sync the directory. Either file has to recover the same values if a crash interrupts the switch. Online I'd need to keep the writes that arrive during the rewrite and prove that the snapshot can't hide them.” [Compaction options](architecture.md#7-compaction).

**Why did growing the file cost so much?**

“The median sync was about 406 µs for a growing file and 100 µs for writes inside an already sized file on that VM. A growing file has to save its new length and blocks. Sizing files in advance would mean teaching recovery where valid data ends and how to switch files safely.” [Sync measurements][throughput].

**What would you take out or add next?**

“I'd start by reclaiming log space. Then I'd revisit pipelined SETs. For a single-tenant demo I'd consider dropping tenant IDs from the record format, though recovery already avoids keeping other tenants' values in memory. A supervisor that needs an orderly drain should send the stdin command today. Unix termination signals end the process without a drain.”

**Why write code if the assignment only asked for a design?**

“The trade-off between one writer and a mutex looked different with one client and with 64. Building both let me see why the answer changed. Rust helped me spell out who owns a queued write and when the memory it uses goes back to the budget. The tests still have to check the order of disk calls and replies.”

## Code to have open

These relative links go to the current source.

| What to show | Where |
| --- | --- |
| Byte keys and values, commands, read errors, and write errors | [Types and error enums](../crates/kv-store/src/lib.rs) |
| A queued write's key, value, memory reservation, and callback | [`QueuedSet` and `WriteJob`](../crates/kv-store/src/writer.rs) |
| Batch draining, reusable append buffer, sync, and publication | [Writer](../crates/kv-store/src/writer.rs) |
| Find the value and release the read lock | [`Tenant::get`](../crates/kv-store/src/map.rs) and [`ReadLease`](../crates/kv-store/src/engine.rs) |
| Free a temporary memory charge | [`Reservation`](../crates/kv-store/src/budget.rs) |
| Vectored value replies and static status slices | [Wire decoder and replies](../crates/kv-store/src/wire.rs) |
| The engine, stop signal, and handle given to each connection | [`Engine` and `Store`](../crates/kv-store/src/engine.rs) |
| Write and read the two record checksums | [Record format](../crates/kv-store/src/format.rs) and [recovery](../crates/kv-store/src/disk.rs) |
| The two request shapes and three reply shapes | [Direct RESP2 codec](../crates/protocol/src/lib.rs) and [frame reader](../crates/protocol/src/framing.rs) |
| The prompt after losing a connection | [`kv-cli` console](../crates/client/src/console.rs) |

## If they ask how you used AI

Describe the parts you actually used it for and what you checked yourself. Pick one concrete decision you can explain from the code and results. The writer-versus-mutex comparison is an example if it matches how you worked. If a number came from a recorded run you haven't repeated, say that and open the record.

## Questions to ask them

- What does your system promise when it acknowledges a write?
- How do you test for power loss today?
- What do your clients do when a write's outcome is unknown?

## If you only have five minutes

> I gave SET one rule. By the time it says OK, the record has been appended and synced and the map has been updated. A GET reads the map on its own, so another connection can read the previous value while the writer is waiting for disk.
>
> Here's the trace. Two SETs on the same connection do two syncs, and the GET after them sees the second value. A small sync cost about 400 microseconds on the VM. The writer shares that cost across writes that are already waiting from other connections.
>
> The piece I'd change first is the log. Every overwrite makes it longer and restart has to read all of it. I'd build offline compaction first and test crashes at the file switch.

[core-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/core-sweeps.md
[throughput]: https://github.com/hmemcpy/kv-store/blob/539ea658af2f9fb808ae28c5128cb13e0b2a90a7/docs/results/throughput-exploration/README.md
[e2e]: https://github.com/hmemcpy/kv-store/blob/539ea658af2f9fb808ae28c5128cb13e0b2a90a7/docs/results/throughput-exploration/results/e2e-kv-server.txt
[trace]: https://github.com/hmemcpy/kv-store/blob/539ea658af2f9fb808ae28c5128cb13e0b2a90a7/docs/results/throughput-exploration/results/trace-pipeline.txt
[pipeline]: https://github.com/hmemcpy/kv-store/blob/539ea658af2f9fb808ae28c5128cb13e0b2a90a7/docs/results/throughput-exploration/results/pipelined-sets-servers.txt

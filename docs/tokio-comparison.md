# Blocking TCP versus Tokio TCP

`kv-tokio-server` is an experimental network front end for the same storage engine as `kv-server`. It does not change the writer queue, durability rule, file format, recovery, or compaction. Each connection runs one command at a time. Tokio waits for socket readiness and for the writer's SET reply without dedicating an operating system thread to each connection. A dropped reply does not cancel an admitted write.

Both front ends share CLI validation, RESP decoding and framing, byte reservations, admission events, and storage metrics. Tokio schedules bounded connection tasks on its default worker pool and keeps a separate stdin monitor. Shutdown closes admission through the engine, wakes tasks still reading, and lets admitted SETs finish before the writer joins. Both front ends use one deadline per request and one per reply, with no deadline on the writer's SET result. Fault-enabled runs can write synchronous event logs from request handlers; timed runs disable fault injection.

The prediction is that Tokio needs fewer threads and less memory as the number of idle or stalled connections rises. At low connection counts, that benefit may not outweigh async scheduling overhead. Active writes still share the same writer, so changing TCP scheduling alone should not remove disk synchronization as a capacity limit.

## Check correctness before comparing performance

Build both servers with fault injection and run the same complete subprocess suite against each binary. Use release binaries without fault injection for measurements. Keep the data directory, seed, arrival schedule, quotas, thread availability, and disk behavior comparable. Use fresh data directories for each trial.

```sh
cargo build --features fault-injection -p kv-store -p kv-tokio-server -p kv-validation
target/debug/kv-validate --server target/debug/kv-server
target/debug/kv-validate --server target/debug/kv-tokio-server
```

Both front ends passed all 20 scenarios with the validator at `0cdda8cb0febe5ec978865c314dea6cb77064218` and the shared core from Amp capture `cap_01a236ba2a1c7042805bb6dd10f64807`. This includes connection and in-flight limits, read and write deadlines, visibility during paused sync, SET/GET ordering on one connection, lost replies, shutdown and recovery, and injected storage failures. Process-kill tests do not establish power-loss durability.

## Results

No timing result has been recorded yet.

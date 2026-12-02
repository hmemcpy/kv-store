# KV store: expectations vs reality

Questions and answers by topic in the [server architecture](architecture.md).

| Interview question | Read it in context |
| --- | --- |
| Is this overbuilt for the assignment? | [Assignment scope](architecture.md#assignment-requirements) |
| What is essential for durability? What is an improvement? Why RESP2 bytes? | [Contract and protocol](architecture.md#1-contract) |
| Why HashMap, RwLock, boxed bytes, and checked types? Why not immutable maps? | [Ownership and domain model](architecture.md#2-components-and-ownership) |
| Why a dedicated writer, standard queue, and opportunistic batches? Why wait for sync and preserve session order? | [SET commit path](architecture.md#3-set-commit-path) |
| Why separate reads? Is Arc cheaper than copying? | [GET path](architecture.md#4-get-read-path) |
| Why distinguish rejection from uncertainty? Can a client retry safely? | [Errors and retries](architecture.md#5-failure-results) |
| Why checksums, exact lengths, manifests, and a lock? Why sync during recovery? | [Durable history and restart](architecture.md#6-recovery) |
| Why omit compaction? What happens when the log fills? How would offline maintenance work? | [Compaction](architecture.md#7-compaction) |
| Did defaults hold up? Where does throughput stop scaling? Did Tokio help? | [Performance and limits](architecture.md#8-resource-limits) |
| Which tradeoffs do the results support? Can we trust the benchmarks? What remains unverified? | [Evidence and open questions](architecture.md#validation) |

Detailed results and source pins: [comparison matrix](comparison-matrix.md), [core sweeps](core-sweeps.md), [sizing studies](benchmarks.md), [immutability study](immutability.md), [transport experiments](transport-experiments.md), [Tokio comparison](tokio-comparison.md), and [instrumentation control](instrumentation-overhead.md). Measurements apply to those revisions and workloads. [Validation coverage](validation.md) states the checks and gaps for the current binaries.

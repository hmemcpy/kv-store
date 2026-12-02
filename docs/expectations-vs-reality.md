# KV store: expectations vs reality

The Q&A is now part of the [current design walkthrough](architecture.md). Answers sit beside the decisions they explain, including the alternatives, historical measurements, and limits of the evidence. This page is a navigation aid, not a second copy of the answers.

| Interview question | Read it in context |
| --- | --- |
| Is this overbuilt, and what did cleanup remove? | [Assignment scope](architecture.md#what-the-assignment-actually-requires) |
| What is promised? Why RESP2 bytes? Is this Redis-compatible or authenticated? | [Contract and protocol](architecture.md#1-start-with-the-promise) |
| Why HashMap, RwLock, boxed bytes, and checked types? Why not immutable maps? | [Ownership and domain model](architecture.md#2-give-each-part-one-owner) |
| Why a dedicated writer, standard queue, and opportunistic batches? Why wait for sync and preserve session order? | [SET commit path](architecture.md#3-follow-one-set-through-the-commit-path) |
| Why separate reads? Is Arc cheaper than copying? | [GET path](architecture.md#4-get-bypasses-the-writer) |
| Why distinguish rejection from uncertainty? Can a client retry safely? | [Errors and retries](architecture.md#5-separate-rejection-from-uncertainty) |
| Why checksums, exact lengths, manifests, and a lock? What surprised us during recovery? | [Durable history and restart](architecture.md#6-rebuild-memory-from-an-explicit-durable-history) |
| Is online compaction worth the complexity? What if memory or disk runs out? | [Compaction](architecture.md#7-rewrite-old-history-while-new-writes-continue) |
| Did defaults hold up? Where does throughput stop scaling? Did Tokio help? | [Performance and limits](architecture.md#8-bound-the-work-and-state-the-tradeoffs) |
| Did the plan survive? Can we trust the benchmarks? What remains unverified? | [Evidence and open questions](architecture.md#close-with-what-was-verified) |

Detailed results and source pins remain in the [comparison matrix](comparison-matrix.md), [core sweeps](core-sweeps.md), [sizing studies](benchmarks.md), [immutability study](immutability.md), [transport experiments](transport-experiments.md), [Tokio comparison](tokio-comparison.md), and [instrumentation control](instrumentation-overhead.md). They are historical measurements, not fresh benchmarks of the cleaned code. [Current validation coverage](validation.md) states which checks remain and which fault hooks were retired.

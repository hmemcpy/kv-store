# KV store: expectations vs reality

Questions and answers by topic in the [server architecture](architecture.md). Its **alternatives considered** sections explain the choices, measured tradeoffs, and reasons for adoption or rejection.

| Interview question | Read it in context |
| --- | --- |
| Is this overbuilt for the assignment? | [Assignment scope](architecture.md#assignment-requirements) |
| What is essential for durability? What is an improvement? Why RESP2 bytes? | [Contract and protocol](architecture.md#1-contract) |
| Why HashMap, RwLock, boxed bytes, and checked types? Why not immutable maps? Is the hash table what limits reads? How much memory does a small entry take? | [Ownership and domain model](architecture.md#2-components-and-ownership) |
| Why a dedicated writer, standard queue, and opportunistic batches? Why wait for sync and preserve session order? Do SETs pipelined on one connection share a sync? What does one sync cost? Would a memory-mapped file make syncs cheaper? | [SET commit path](architecture.md#3-set-commit-path) |
| Why separate reads? Is Arc cheaper than copying? Where does a GET's time go? | [GET path](architecture.md#4-get-read-path) |
| Why distinguish rejection from uncertainty? Can a client retry safely? | [Errors and retries](architecture.md#5-failure-results) |
| Why checksums and a lock? Why sync during recovery? What corruption cannot be detected? What about versioning? How much faster could the same checksum be? | [Durable history and restart](architecture.md#6-recovery) |
| Why omit compaction and rollover? What does unbounded log growth cost? How would offline maintenance work? | [Compaction and log growth](architecture.md#7-compaction) |
| Did defaults hold up? Where does throughput stop scaling? Would VRAM help? Did Tokio help? Is it slower on GETs under load? | [Performance and limits](architecture.md#8-resource-limits) |
| Which tradeoffs do the results support? Why keep correctness tests but not benchmarks? What remains unverified? How were the newer numbers measured? | [Evidence and open questions](architecture.md#validation) |
| Which changes were built, then set aside? What would each change do, and how would it be checked? | [Improvement considerations](architecture.md#improvement-considerations) |

Each answer links to the relevant evidence in Git history. Measurements apply to those revisions and workloads, not to every machine or later implementation. [Validation coverage](validation.md) states the maintained correctness checks and their gaps.

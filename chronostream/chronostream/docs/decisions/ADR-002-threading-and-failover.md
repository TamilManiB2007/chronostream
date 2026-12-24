# ADR-002: One ingest thread per node; 10 s session timeout

Status: accepted · Date: 2026-11-21

## Context

A node must poll Kafka, parse, and write to RocksDB at 100k+ events/s, and hand partitions over correctly on rebalance (ADR-001). Concurrency is the most common source of correctness bugs in this kind of pipeline: races between a writer thread and rebalance callbacks can commit offsets for data that was never written.

## Decision

1. **A single ingest thread** polls, parses, batches and commits. Parallelism comes from elsewhere:
   - librdkafka fetches on its own threads into a bounded prefetch queue. That queue is the backpressure mechanism: when we write slowly, fetching pauses.
   - RocksDB flushes and compacts on background threads.
   - Scaling out uses more partitions and more nodes in the consumer group.
2. **Rebalance callbacks run on the ingest thread** (inside `poll`), so committing the pending batch before a revoke needs no locking.
3. **`session.timeout.ms = 10000`** (Kafka default 45000), heartbeat every third of that. A crashed node's partitions move to survivors within about 10 s instead of 45 s.

## Measurements (docs/benchmarks.md)

- Storage commit alone: ~300k events/s on one thread; parsing ~3.2M events/s. One thread has about 3× headroom over the 100k/s target.
- Full-system crash test: 5 SIGKILLs during 900,000 messages → 900,000 stored, no gaps, no duplicates.

## Alternatives considered

| Option | Why not (now) |
|---|---|
| Separate writer thread with an in-process queue | Adds a race between the writer and rebalance callbacks for no measured benefit |
| Thread per partition | More throughput per node, but per-partition RocksDB batches lose group-commit efficiency; revisit only if M6 shows the single thread is the limit |
| Keep the 45 s session timeout | Up to 45 s of stalled partitions after a crash |
| Lower than 10 s | A long GC-like pause, or a slow fsync on a busy disk, would trigger false failovers and rebalance storms |

## Consequences and known limitations

- **Hot spots from keyed partitioning.** Keys are service names, so each service's logs stay ordered in one partition. With few services, the hash can leave partitions empty: the 6-service demo fleet uses only 3 of 6 partitions. Parallelism is therefore bounded by the number of distinct services, and one very large service is bounded by one partition. Mitigation if needed: sub-partition a large service by host (per-host ordering instead of per-service ordering). Measured in M6.

## M6 update (2026-12-01): handoff between nodes, measured

Each node owns its own RocksDB, so a partition that moves to another node continues in *that* node's store, from the offset Kafka holds for the group. Exactly-once across nodes therefore depends on Kafka's committed offset matching what the old owner stored. M6 found and fixed two bugs that broke this:

1. **Stale commits for partitions owned elsewhere.** After each commit the node sent Kafka the offsets of every partition in its store, including partitions it had owned *in the past*. The broker accepts such commits (the classic protocol does not check ownership), so a node could rewind the current owner's progress. Now only partitions in the current assignment are committed.
2. **The final commit of every graceful shutdown was skipped.** `Consumer::close()` marked itself closed before calling librdkafka's `close()`, which runs the last revoke callback, and every commit inside that callback was then ignored. The flag is now set afterwards, and the revoke callback commits **synchronously** before the partitions leave.

Measured with `scripts/two-node-test.sh` (real Kafka, 1,800,000 messages at 20k/s; node B joins at 15 s; node A leaves at 50 s):

| Scenario | Stores together | Missing | Duplicated |
|---|---|---|---|
| A stops gracefully | 1,800,000 offsets | 0 | 0 |
| A SIGKILLed, 4 runs | 1,800,000 offsets each | 0 | 0, 0, 0, 0 |

- After a graceful handoff, the union of the stores is exactly-once (checked by `chrono-query --verify --also-data-dir`).
- After a crash it is at-least-once. Duplicates are bounded by one commit interval: messages the dead node stored after its last asynchronous offset commit, at most one batch of 50 ms or 5,000 messages. The window is the few milliseconds between the RocksDB write and the commit request, and no duplicates occurred in 4 runs.
- **Still approximate across a move:** the open windows (the last ~3 s of partial metrics) and the detector baselines live in the old node's store, so the new owner starts them fresh. Logs stay exact, but the metrics of the seconds around a handoff are partial, and baselines need a new warm-up. The standard fix is to checkpoint that state to a compacted Kafka changelog topic, which any new owner can read (as Kafka Streams does). That is the first follow-up for a multi-node deployment.

The profile (`chronostreamd --profile`, 3 M events, M6 section of docs/benchmarks.md) confirms the single thread is the throughput limit: RocksDB commits take 2.9–4.7 µs per message and librdkafka's one-message `poll()` 3.3–4.2 µs, while parsing and aggregation together take 0.7 µs. The measured next step is to overlap them, with a writer thread fed through a bounded queue and batch consumption, and the revoke callback draining the queue before committing.

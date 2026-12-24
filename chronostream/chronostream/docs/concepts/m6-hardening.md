# M6 concepts: proving the system under real conditions

M6 adds no new features. It is about evidence: running the system the way production would (several nodes, fresh topics, crashes) and finding what breaks. Three lessons from it are worth knowing for any distributed system.

## 1. "Exactly-once" always has a boundary

ChronoStream is exactly-once *within a node*: data, metrics, alerts and offsets go in one atomic RocksDB batch. When a partition moves to another node, the guarantee depends on a second system (Kafka's committed offset) agreeing with the first (the old node's RocksDB). Two systems with no shared transaction can't stay in perfect agreement through a crash. They can only be kept close:

- on a **graceful** handoff, commit synchronously before letting go, which gives exactly-once;
- on a **crash**, the gap is whatever was stored but not yet committed to Kafka. That gives at-least-once, with a bounded window.

Knowing exactly where your guarantee ends, and saying so, is what separates an engineer from a marketing page.

*Interview question: "Your system is exactly-once. What happens when a node dies?"*

## 2. Bugs live in the paths nobody runs

Both handoff bugs M6 found were invisible on a single node:

- committing offsets of partitions the node no longer owned;
- skipping the final commit on shutdown, because a flag was set one line too early.

Neither shows up in unit tests or single-node crash tests. They only appear when a second node exists. Test the topology you will run, not the one that is convenient.

## 3. Find the cause before you fix

The load generator crashed now and then with a producer fatal error. Three plausible fixes were tried, each measured over 20–30 runs, and each **rejected by the numbers**:

1. waiting for partition leaders in metadata;
2. warming the producer's metadata;
3. one in-flight request.

A debug trace then showed the real trigger: a brand-new topic briefly answers writes with "not leader" even after metadata names a leader. A read-only ListOffsets probe waits that window out: 0 failures in 30 runs.

Measure first, then believe. Each wrong fix would have *looked* plausible in a code review.

## 4. Profile before optimising

The profile showed that parsing and aggregation, the code people usually optimise, take 8% of the ingest thread's time. The rest is the RocksDB write and per-message Kafka polling, serialised on one thread. That tells you exactly what to change next (overlap them) and what not to bother with (a faster parser).

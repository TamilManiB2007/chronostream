# ADR-001: Exactly-once into storage by committing Kafka offsets with the data

Status: accepted · Date: 2026-11-20

## Context

Kafka consumers get at-least-once delivery: after a crash, messages since the last committed offset are delivered again. If ChronoStream writes records to RocksDB and commits offsets to Kafka as two separate steps, a crash between the steps either duplicates records (data written, offset not committed) or loses them (offset committed, data not written).

Duplicates corrupt what this system exists to measure: request counts, error rates and anomaly baselines.

## Decision

Store the consumed offset of every partition in RocksDB, in the **same atomic WriteBatch** as the records and metrics derived from those messages. On start-up and after every partition assignment, seek each assigned partition to `stored_offset + 1`. Kafka's own committed offsets are kept only for monitoring consumer lag.

## Alternatives considered

| Option | Why not |
|---|---|
| Commit to Kafka after each RocksDB write | Crash between the two steps produces duplicates |
| Commit to Kafka before writing | Crash between the two steps loses data |
| Kafka transactions (read-process-write) | Only gives exactly-once when the output is Kafka, not an external store like RocksDB |
| Deduplicate by message id at read time | Every query pays the cost, and the id index grows without bound |

## Consequences

- A crash can only lose an uncommitted batch, which is re-read and re-applied from the stored offset. Nothing is persisted twice.
- After a rebalance, the new owner of a partition must read that partition's offset from the store that holds its data. Partition state therefore belongs with the node's storage (single-node storage in v1).
- Verified in M6 by a kill -9 test: total stored records must equal total produced records exactly.

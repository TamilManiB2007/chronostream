# ADR-003: Storage layout (keys, values, column families, retention)

Status: accepted · Date: 2026-11-21

## Decision

- **Engine:** RocksDB (LSM tree), embedded. Log ingestion is append-heavy; LSM writes are sequential appends.
- **Log key (24 bytes, big-endian):** `service id u32 | event time ms i64 | partition u32 | offset i64`.
  - One seek plus a sequential scan answers (service, time range).
  - Fixed 4-byte prefix → prefix Bloom filters skip SST files without that service.
  - (partition, offset) makes keys unique and re-writes idempotent.
- **Service dictionary:** names map to u32 ids in the `meta` column family, written in the same batch as the first record that uses the id.
- **Value:** versioned binary (`v1`), varints and length-prefixed strings; service and time are not repeated. Under half the size of the JSON form.
- **Column families:** `logs`, `offsets`, `meta`, tuned separately (the small ones skip large buffers).
- **Compression:** LZ4 on upper levels, ZSTD on the bottom level, where most bytes live and are rarely rewritten.
- **Retention:** a compaction filter drops records older than the window while compaction rewrites them anyway. Offsets are never expired.
- **Durability:** `--sync` selects fsync per batch. Default off (survives process crashes); on for power-loss safety at ~11% throughput cost with 5,000-event batches.

## Alternatives considered

| Option | Why not |
|---|---|
| Key by time first (`ts | service`) | Service queries would scan every service's logs for the window |
| Service name in the key | Variable length; no fixed prefix for Bloom filters; longer keys |
| Store the raw JSON | 2× larger, re-parse on every read |
| Delete expired keys explicitly | Each delete is another write plus a tombstone to compact |
| A time-series database | Doesn't give atomic offset+data commits, which ADR-001 needs |

## Limits

- One RocksDB per node: partitions moved to another node take their history with them only if the data directory moves too. Multi-node querying is out of scope for v1.
- Records with the same service and millisecond are ordered by (partition, offset), not by arrival.

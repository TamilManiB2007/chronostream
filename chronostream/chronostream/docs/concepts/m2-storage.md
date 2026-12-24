# M2 concepts: durable storage with RocksDB and exactly-once

M2 makes ChronoStream durable. Every consumed log is stored on disk, queryable by service and time range, and the system guarantees that after any crash no record is lost and none is stored twice.

## 1. How RocksDB works: the LSM tree

RocksDB is an embedded key-value store (a library inside our process, not a server), built by Facebook from Google's LevelDB. It's used by Kafka Streams, CockroachDB, TiKV and many others. It's built on a **Log-Structured Merge tree (LSM tree)**:

```
write ──► WAL (append-only file on disk)          crash recovery replays this
      └─► memtable (sorted, in memory)
                 │ full (e.g. 64 MB)
                 ▼
          L0 SST files (immutable, sorted)  ──┐
          L1 ... Ln SST files                 ├─ compaction merges files in the background,
                                              ┘  drops overwritten and deleted keys
```

- **Writes are fast** because they never update data in place: one sequential append to the write-ahead log (WAL) and one insert into an in-memory sorted table.
- **Reads** check the memtable, then SST files from newest to oldest. **Bloom filters** (a compact "definitely not here / maybe here" test per file) let reads skip files that can't contain the key.
- **Compaction** runs in the background, merging sorted files and discarding old versions.

The three costs every storage engineer reasons about:

| Cost | Meaning | LSM trade-off |
|---|---|---|
| Write amplification | bytes written to disk ÷ bytes written by the app | compaction rewrites data several times |
| Read amplification | files checked per lookup | reduced by Bloom filters and levels |
| Space amplification | disk used ÷ live data | old versions linger until compaction |

Log storage is **write-heavy and append-mostly**: exactly the workload LSM trees are built for. A B-tree database (like PostgreSQL) does random in-place updates, which suit this workload worse.

*Interview question: "Why RocksDB and not PostgreSQL for log storage?"*

## 2. Key design: make the common query one sequential read

The main query is "logs of service S between time T1 and T2". RocksDB keeps keys **sorted by their bytes**, so we design keys whose byte order matches that query:

```
[service id: 4 bytes][event time ms: 8 bytes][kafka partition: 4 bytes][kafka offset: 8 bytes]   = 24 bytes
```

- **Big-endian integers** sort correctly as bytes: 1000 sorts after 999. Little-endian would scramble the order.
- **Service id instead of the name:** a 4-byte id from a small dictionary (stored in the database itself) keeps keys short and fixed-length, so RocksDB can build **prefix Bloom filters** on the first 4 bytes and skip files with no data for that service.
- **Partition + offset as the tie-breaker:** two logs from the same service in the same millisecond still get unique keys. And because the (partition, offset) pair identifies a Kafka message uniquely, **writing the same message twice writes the same key**. The write is *idempotent* by construction.

A range query is then one seek to `[S][T1]` and a sequential scan until `[S][T2]`.

*Interview question: "How did you design your keys, and why big-endian?"*

## 3. Value encoding: versioned binary with varints

Storing the JSON text would waste space and need re-parsing on every read. Values use a compact binary format:

```
[format version: 1 byte][level][status][latency as varint][host][route][message][trace]   strings are length-prefixed
```

- **Varints** store small numbers in fewer bytes (a latency of 300 takes 2 bytes, not 4).
- **The version byte** lets us change the format later and still read old data. Production storage formats always carry a version.
- **Service and timestamp aren't repeated in the value:** they're already in the key.

## 4. Atomic writes and exactly-once (ADR-001 in practice)

A RocksDB **WriteBatch** applies many puts atomically: after a crash, either the whole batch is visible or none of it is. Each batch contains:

1. the log records,
2. any new service-id dictionary entries,
3. **the next Kafka offset to read for every partition in the batch.**

On start-up, and whenever Kafka assigns a partition, the node reads the stored offset and seeks there. So:

- crash **before** the batch is written → the stored offset is unchanged → those messages are re-read and written once;
- crash **after** → the offset includes them → they're not re-read.

There's no window where data and offset disagree, which is the whole point of ADR-001.

## 5. Durability: surviving a process crash vs a power loss

Writing the WAL puts bytes in the **operating system's page cache**. That survives a process crash (kill -9, segfault): the OS still writes them to disk. It does **not** survive a power loss or kernel crash. Surviving those needs **fsync**, which waits for the disk itself and is much slower.

| Mode | Survives process crash | Survives power loss | Cost |
|---|---|---|---|
| WAL, no fsync | yes | no (loses the last moments) | fast |
| WAL + fsync per batch | yes | yes | one disk flush per batch |

ChronoStream makes this a setting (`--sync`) and **measures both**. Because we write in batches, one fsync covers thousands of records (*group commit*), which keeps the cost of full durability reasonable. And after a power loss without fsync, the stored offsets roll back together with the data, so Kafka re-delivers whatever was lost: still no gaps or duplicates.

*Interview question: "What exactly does your system guarantee if the machine loses power?"*

## 6. Retention without cleanup jobs

Logs should expire (e.g. after 7 days). Deleting old keys one by one would itself cost writes. Instead, a **compaction filter** checks the timestamp inside each key while compaction is already rewriting the file, and drops expired records for free. No extra I/O and no cleanup cron jobs.

## 7. Threading model

The node uses **one ingest thread** that polls Kafka, parses, and writes batches to RocksDB. That may sound too simple, but:

- librdkafka already **prefetches messages on its own background threads** into a bounded queue, so network reads continue while we write. That queue *is* our backpressure: when we're slow, it fills and fetching pauses.
- RocksDB flushes and compacts on its own background threads.
- Scaling across cores and machines comes from **more partitions and more nodes** (the consumer group), not from shared mutable state between threads.

Fewer threads means no locks, no data races and no rebalance races. We **measure** throughput (M6) to confirm the design meets the target, and only add complexity if the numbers demand it. (Recorded as ADR-002.)

**Rebalance safety:** when Kafka revokes a partition, the node first writes its pending batch (including that partition's offset), then gives up the partition. The next owner resumes exactly where we stopped.

## 8. Proving it: the crash test

Storage claims mean nothing without a test that breaks things. M2's crash test:

1. starts a child process that writes batches as fast as it can;
2. kills it with SIGKILL at a random moment, many times over;
3. reopens the database and checks, for every partition, that the stored records are **exactly** offsets 0 to N−1 (no gap, no duplicate, no partial batch) and that the stored offset equals N.

*Interview question: "How do you know your exactly-once claim is true?"*

## 9. What M2 delivers

- Key and value codecs with ordering and round-trip tests.
- `LogStore`: atomic batch writes with offsets, service dictionary, range scans with pagination, retention by compaction filter, configurable fsync.
- `chronostreamd` stores everything it consumes and resumes from stored offsets after restarts and rebalances.
- `chrono-query`: command-line range queries.
- The crash test, storage benchmarks, ADR-002 (threading) and ADR-003 (storage layout).

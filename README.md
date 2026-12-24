# ChronoStream

A log-monitoring backend in C++20. Services publish structured logs to Kafka. ChronoStream nodes store them durably in RocksDB, compute per-service health every second, raise explained alerts about a second after an incident starts, and can replay any recorded period through the detector to backtest alert thresholds.

Every claim below is measured, with the method, in [docs/benchmarks.md](docs/benchmarks.md).

## What it guarantees

| Property | How | Evidence |
|---|---|---|
| Logs stored exactly once | offsets committed in the same atomic RocksDB batch as the data (ADR-001) | 25 SIGKILLs of a writer process; real Kafka with 5 SIGKILLs: 2,223,085 sent, 2,223,085 stored |
| Metrics exactly once | open windows and watermarks checkpointed in the same batch (ADR-004) | 30 SIGKILLs: 438 windows identical to an uninterrupted run, bucket for bucket |
| Alerts exactly once, never lost on the way to Kafka | detector state checkpointed; transactional outbox for the alerts topic (ADR-005) | alerts after 5 SIGKILLs byte-identical to a never-crashed node; every alert published |
| Two nodes | partitions split by Kafka; synchronous handoff on revoke (ADR-002) | graceful: union exactly once; SIGKILL: nothing lost, 0 duplicates in 4 runs (bounded by one batch) |
| Replay equals live | per-partition offset order; deterministic event-time windows (M5.5) | 8.9 M events: replayed alerts identical to live |

## Performance (4 vCPUs, one node)

| Measure | Result |
|---|---|
| Ingest (Kafka → parse → windows → detect → RocksDB) | ~127–134k events/s on one ingest thread |
| Detection | alert in the Kafka topic ~1.04 s after the incident's first window began; 6 incident kinds detected in 0.7–1.7 s |
| False alerts | 0 in 30 minutes of clean traffic |
| Percentiles | DDSketch, every quantile within 1% of exact |
| Query API during 50k events/s live ingest | 835 requests/s; 1,000-record log page p50 23 ms, p99 56 ms; ingest unaffected |
| Replay | 56–60× real time; a 24-configuration threshold sweep runs in 0.009 s after one aggregation pass |

## Architecture

```
 chrono-loadgen ──► Kafka "logs.raw" (key = service) ──► chronostreamd (consumer group; add nodes to scale)
                                                            │ parse (simdjson)
                                                            │ 1 s event-time windows, DDSketch, watermarks
                                                            │ anomaly detector on on-time results
                                                            ▼
                     one atomic RocksDB batch: logs · metric windows · alerts + outbox · checkpoints · offsets
                                                            │
             Kafka "alerts" ◄── outbox publisher            ├──► HTTP API /v1/... and Prometheus /metrics
                                                            └──► chrono-query, chrono-replay (read-only)
```

## Programs

| Program | Purpose |
|---|---|
| `chronostreamd` | the node: ingest, store, window, detect, alert, serve the API |
| `chrono-loadgen` | deterministic traffic for 6 simulated services, with injected incidents |
| `chrono-query` | logs, metrics, alerts; `--verify` and `--verify-metrics` integrity checks |
| `chrono-replay` | `--verify` (replay = live) and `--sweep` (threshold backtesting) |

## Build and run

Ubuntu 24.04, GCC 13, CMake 3.25+, Ninja:

```bash
sudo apt install build-essential cmake ninja-build pkg-config librdkafka-dev librocksdb-dev libsimdjson-dev libfmt-dev libspdlog-dev libcli11-dev nlohmann-json3-dev libcpp-httplib-dev libgtest-dev libgmock-dev libbenchmark-dev
```

```bash
cmake --preset release && cmake --build --preset release
```

```bash
scripts/check.sh
```

`scripts/check.sh` runs the debug and AddressSanitizer/UBSan builds with all tests, then a release build. With Kafka running, the tests use it too.

```bash
scripts/kafka-dev.sh start
```

```bash
./build/release/chronostreamd --data-dir ./data &
./build/release/chrono-loadgen --rate 50000 --duration 120 --incident payments:latency_spike:60:15:6
```

```bash
curl 'localhost:8080/v1/alerts?last=10m'
curl 'localhost:8080/v1/metrics?service=payments&last=2m&rollup=10'
./build/release/chrono-replay --verify
```

System tests: `scripts/e2e-crash-test.sh` (SIGKILLs during ingestion) and `scripts/two-node-test.sh graceful|crash`.

## Known limitations

- Per-node storage: across a node *crash*, logs are at-least-once (bounded by one batch), and the open windows and detector baselines of moved partitions restart fresh. The fix is a Kafka changelog for checkpoints (ADR-002).
- One ingest thread; the measured next step is overlapping the RocksDB commit with consumption (docs/benchmarks.md, M6).
- Keyed partitioning: parallelism is bounded by the number of distinct services (the 6-service demo uses 3 of 6 partitions).
- The query API has no authentication and binds to localhost by default (ADR-006).

## Documentation

- [Design document](docs/design.md) and [decision records](docs/decisions/) (ADR-001 to ADR-006)
- [Concept notes](docs/concepts/): one per milestone, the theory behind each part
- [HTTP API reference](docs/api.md)
- [Benchmarks and methods](docs/benchmarks.md)

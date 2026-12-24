# ChronoStream design document

Status: implemented (v1.0, milestones M0–M6 complete) · Owner: Tharun · Last updated: 2026-12-01

## 1. Summary

ChronoStream is a log-monitoring backend. Services publish structured logs to Kafka; ChronoStream nodes consume them, store them durably in RocksDB, compute per-service health every second, detect anomalies within seconds, and explain each alert with numbers. Recorded streams can be replayed through the detector to backtest alert thresholds against real past incidents.

## 2. Problem

Large systems produce millions of log lines per minute. When a service degrades, the on-call engineer needs to know within seconds, with the exact evidence, and needs to trust that no data was lost or double-counted. Alert thresholds are usually tuned by guesswork: too sensitive and people ignore the noise, too lax and outages go unnoticed.

## 3. Goals

1. Ingest structured logs from Kafka at high throughput on modest hardware.
2. Store logs durably; query by service and time range.
3. Compute per-service metrics in 1-second windows: count, error rate, p50/p99 latency.
4. Detect latency spikes, error-rate surges and traffic drops.
5. Explain every alert: observed value, baseline, deviation, start time, sample evidence.
6. Replay any recorded time window through the detector with different settings (backtesting).
7. Expose an HTTP query API and Prometheus-format self-metrics.

## 4. Non-goals (v1)

Machine-learning detectors, a graphical dashboard, authentication, multi-region replication, full-text search across all logs.

## 5. Targets (measured, never assumed)

| Property | Target |
|---|---|
| Throughput | ≥ 100,000 events/s on one 4-core node |
| Detection latency | alert ≤ 2 s after anomaly onset |
| Durability | kill -9 mid-stream → restart → 0 lost, 0 duplicated records |
| Scaling | second node joins → partitions rebalance, both nodes process |
| Recovery | full throughput within seconds of restart |
| Replay speed | ≥ 50× real time for recorded windows |

Benchmarks are reported with the exact hardware, configuration and commands used.

## 6. Architecture

```
  chrono-loadgen (simulated services, injected incidents)
        |
        v
  Kafka topic logs.raw  (key = service name -> one service per partition)
        |
        v
  chronostreamd  (Kafka consumer group; add nodes to scale)
    consumer thread -> bounded queue -> parser -> window aggregator
                                                    |          |
                                         anomaly detector   storage writer
                                                    |          |
                                     Kafka topic alerts    RocksDB
                                                               |
                                                     HTTP query API
  chrono-replay  (reads a recorded window from RocksDB, runs the detector
                  offline with alternative settings, reports outcomes)
```

## 7. Key decisions

Each decision has a record in `docs/decisions/` (ADR-001 exactly-once, ADR-002 threading and failover, ADR-003 storage layout, ADR-004 windows, watermarks and checkpoints, ADR-005 detection and alert delivery, ADR-006 query API).

1. **Exactly-once into storage.** Kafka delivers at least once. Consumed offsets are written in the same atomic RocksDB batch as the data; on start-up the consumer seeks to the stored offsets. A crash can only lose an uncommitted batch, which is then re-read; it can never persist a record twice. (ADR-001)
2. **Partition by service.** Per-service ordering and windowing stay local to one node.
3. **Backpressure.** librdkafka's bounded prefetch queue sits between the network and our single ingest thread; when storage is slow, fetching pauses instead of exhausting memory. (ADR-002)
4. **Key layout** `service | timestamp | sequence` (big-endian) so a service/time-range query is one sequential scan.
5. **Statistical detection.** EWMA mean/variance with z-scores: cheap, streaming, explainable. Runs on on-time window results to meet the 2 s target; alerts reach Kafka through a transactional outbox. (ADR-005)
6. **Event-time windows with a watermark.** Windows close after a grace period, so late events are counted correctly. Watermarks are per partition and window state is checkpointed with the offsets, so metrics are exactly-once too. (ADR-004)

## 8. Milestones

| ID | Scope | Exit criteria |
|---|---|---|
| M0 | Repository, build, presets, sanitizers, local Kafka | Clean build with warnings as errors; tests run; Kafka starts with one command |
| M1 | Log format, parser, load generator, Kafka produce/consume | Events flow from loadgen through Kafka into the node; parser tests pass |
| M2 | RocksDB storage, key design, atomic batch with offsets | Range queries correct; offsets persisted with data |
| M3 | 1-second windows, percentiles, watermark | Metrics match reference computation in tests |
| M4 | Anomaly detector, explainable alerts, alerts topic | Injected incidents detected; explanations contain numbers and evidence |
| M5 | HTTP query API, Prometheus self-metrics | Endpoints documented and tested |
| M5.5 | Replay and backtesting | Same recorded window gives the same alerts as live; threshold sweep report |
| M6 | Benchmarks, crash test, two-node test, README | Targets measured and published with method |

## 9. Presentation rules

Plain, professional output everywhere: no emojis, no icon packs, no decorative fonts or gradients. Diagrams are plain text or simple SVG. Documentation is short, specific and backed by numbers.

## 10. Risks

- Scope: each milestone must leave a working system, so the project is defensible at any stopping point.
- Benchmark honesty: results depend on hardware; always published with setup and commands.

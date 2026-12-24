# ADR-004: Per-partition event-time windows, checkpointed with offsets

Status: accepted · Date: 2026-11-21

## Context

M3 computes per-service health in 1-second windows: count, server and client errors, and latency percentiles. Three requirements pull against each other:

1. **Correct under disorder.** Events arrive out of order, so a window must wait before it is final.
2. **Correct under failure.** A node can be SIGKILLed mid-window. Metrics must come out the same as if it had not crashed, just as stored logs do (ADR-001).
3. **Timely when traffic stops.** A service that goes silent must still produce windows (count 0). That zero is the traffic-drop signal M4 needs.

## Decision

**Windows and watermarks per partition.** The Kafka key is the service name, so every service lives in exactly one partition. Each partition therefore closes its own windows by its own watermark, `max event time seen − allowed lateness (2 s)`. A window `[s, s+1 s)` is emitted once the watermark reaches `s + 1 s`. An event whose window is already emitted is *late*: it is stored as a log, counted in `late_events`, and excluded from metrics.

The watermark depends only on the ordered contents of the partition, so replaying a partition from a checkpoint reproduces exactly the same windows and the same late events. That is what makes exactly-once metrics provable rather than approximate.

**Idleness, the only use of wall-clock time.** A partition with no messages for 3 s is idle. Its watermark is advanced to the minimum watermark of the active partitions, and its silent services get zero-count windows. Using the minimum, not the maximum, means an idle partition never moves ahead of the slowest live data.

**Checkpoint with the offsets.** Each commit writes one atomic RocksDB batch containing: log records, newly closed windows (`metrics` column family), each changed partition's aggregator state (open windows, watermark, per-service progress; `state` column family) and next offsets. On assignment the node restores the state and seeks to the offset written with it. Before a revoke it commits and then drops the partition's state, so the next owner continues exactly where this node stopped.

**Percentiles with DDSketch (α = 1%).** Relative-error guarantee, exact merging (per-minute rollups are correct), a few hundred bytes per window.

## Alternatives considered

| Option | Why not |
|---|---|
| One node-wide watermark = min over partitions (Flink's default for non-keyed streams) | Its value depends on how Kafka interleaves partitions, which differs after every restart, so which events count as late would change across crashes. Not needed: no window spans partitions here. |
| Processing-time windows (by arrival time) | A node catching up after a crash would see a fake traffic spike, and percentiles would mix seconds. |
| Recompute open windows after restart by re-reading recent logs from RocksDB | Needs to know how far back to read, and is slower; the checkpoint is a few KB per partition and already atomic with the offsets. |
| Exact percentiles (keep all latencies) | 50k values per second per node, and not mergeable without the raw values. |
| t-digest | Error bounded in rank, not value. Good at the median, weaker at the tail we alert on. Merging is approximate. |
| HDR histogram | Fixed range and precision chosen up front; larger memory footprint than a sparse DDSketch at 1%. |

## Consequences

- Exactly-once metrics, verified three ways:
  - `MetricsCrash.MetricsWithKillNineEqualMetricsWithout`: 30 SIGKILLs with different partition interleavings each restart; 438 windows identical bucket for bucket.
  - `Aggregator.CheckpointRestoreAnywhereGivesIdenticalOutput`.
  - `scripts/e2e-crash-test.sh`: real Kafka, 5 SIGKILLs; every stored window equals a recomputation from stored logs.
- Results are deterministic except when idleness triggers. If a partition is declared idle and its data then arrives late (a starved fetch longer than 3 s), those events are late. This shows in `late_events`, never silently.
- **Known limitation:** if *every* partition stops, no watermark advances and the last ~3 s of windows stay open until data resumes (they are checkpointed, not lost). A fleet-wide silence is itself an outage; M4 adds a wall-clock "no data" check for it.
- Late events are stored but never counted in metrics. `chrono-query --verify-metrics` reports any resulting difference per window.
- A service silent for more than 300 windows (5 minutes) is back-filled with at most 300 zero windows, so a node returning after a long outage doesn't write hours of zeros in one batch.
- Metric windows are kept 30 days by default (`metrics_retention_ms`), compared with 7 days for raw logs.

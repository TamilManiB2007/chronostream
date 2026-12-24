# ADR-005: Detection on on-time results; alerts checkpointed and delivered through an outbox

Status: accepted · Date: 2026-11-22

## Context

M4 must alert within 2 s of an incident's onset, explain every alert with numbers and evidence, never alert on clean traffic, and keep alerts exactly-once across crashes, both in RocksDB and on the `alerts` Kafka topic. Two facts constrain the design:

- M3 makes a window final 2 s after it ends (allowed lateness), about 3 s after it starts. Detecting on final windows alone cannot meet a 2 s target.
- RocksDB and Kafka cannot be written in one transaction.

## Decision

1. **Two results per window (Dataflow model).** The aggregator emits an *on-time* result when the partition's stream passes a window's end, and the *final* result when the watermark passes it. On-time results are emitted inside `add()`, at the exact point in partition order where the stream crosses the window end, so their content is deterministic. The detector runs on on-time results; final results are stored as metrics.
2. **Statistical detector per (service, signal).**
   - Baseline: EWMA mean and variance (span 60 windows), bias-corrected during warm-up, frozen while anomalous or firing; 30-window warm-up. The first window of each service is skipped.
   - Latency: log(p99) z-score with a 5% std floor, plus ≥ 1.5× baseline.
   - Errors: binomial z-score, plus ≥ 2× baseline and ≥ 5 errors.
   - Traffic: z-score with Poisson and 5% floors, plus ≤ 50% of baseline.
   - Hysteresis: 2 consecutive anomalous windows, or 1 with z ≥ 8, to fire; 5 normal windows to resolve.
   - All thresholds live in `DetectorOptions` for backtesting (M5.5).
3. **Exemplars as evidence.** Each window keeps its 3 slowest requests and first 3 server errors (route, status, host, trace id); alerts carry those of the deciding window.
4. **Exactly-once alerts in RocksDB.** Detector state is part of each partition's pipeline checkpoint, written in the same atomic batch as logs, windows, alerts and offsets.
5. **Effectively-once to Kafka via a transactional outbox.** Each alert is also written to an `outbox` column family in that batch. After the commit, the node publishes outbox entries and deletes them only after Kafka acknowledges delivery. Entries left by a crash are republished on start-up. Alert ids are stable (`service/signal/onset_ms` plus state), so consumers deduplicate.

## Alternatives considered

| Option | Why not |
|---|---|
| Detect on final windows only | ~3–4 s to detect; misses the target. |
| Shrink allowed lateness to 0 | Every out-of-order event becomes late; metrics would be wrong to make alerts fast. |
| Detect on wall-clock snapshots of open windows | Content depends on loop timing, so replay and crash recovery would give different alerts. |
| Fixed thresholds per service | Need hand tuning per service and break when normal drifts; no explanation of "how unusual". |
| Plain z-score of the error *rate* | Ignores sample size: noisy small services would page constantly. Binomial accounts for it. |
| Kafka transactions for the alerts topic | Can't include the RocksDB write; the outbox gives the same guarantee with simpler failure handling. |
| Publish to Kafka before committing | A crash after publishing re-detects and republishes with nothing recording the first copy; the outbox makes RocksDB the source of truth. |

## Consequences

- Measured (docs/benchmarks.md, M4):
  - 6 incident kinds detected 700–1,700 ms after onset (event time).
  - Live end-to-end: alerts in Kafka about 1.04 s after the incident's first window began.
  - 0 false alerts in 30 minutes of clean traffic.
  - Alerts identical with and without SIGKILLs, both in-process (30 kills) and with real Kafka (5 kills, compared byte for byte against a never-crashed node).
- A mild incident that starts late in a window may be detected from the next window (onset reported one second later). That is the price of not alerting on noise.
- On-time results undercount when events arrive very out of order. The baseline is learned from the same on-time view, so comparisons stay consistent, but heavy disorder lowers sensitivity.
- The alerts topic is at-least-once: duplicates are possible after a crash, losses are not.
- Publishing blocks the ingest thread for up to 5 s on Kafka problems. Alerts are rare, so this is acceptable for v1; a background publisher is a known improvement.

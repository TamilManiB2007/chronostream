# Benchmarks

All numbers are measured, with the setup that produced them. Re-run with the commands shown.

## Environment

| | |
|---|---|
| CPU | Intel Xeon @ 2.10 GHz, 4 vCPUs (cloud VM) |
| Memory | 16 GB |
| OS / compiler | Ubuntu 24.04, GCC 13.3, `-O3` |
| Kafka | 4.4.0, single broker, KRaft, local disk |

## M1: data path (2026-11-21)

### Parser micro-benchmark

`./build/release/chronostream_bench --benchmark_min_time=1s` over 4,096 realistic events from the load generator (about 165 bytes each).

| Benchmark | Time per event | Rate (one core) |
|---|---|---|
| Parse (simdjson On-Demand, strict validation) | 315 ns | 3.18 M events/s (504 MiB/s) |
| Encode JSON | 314 ns | 3.23 M events/s |
| Generate event | 323 ns | 3.11 M events/s |

**`-march=x86-64-v3` (AVX2) vs portable build: no measurable difference** (315 ns vs 320 ns). For 165-byte messages the cost is per-message work (padded copy, string assignment, field iteration), not bulk byte scanning, which is what SIMD accelerates. The release preset keeps x86-64-v3 for later stages; the parser is not a bottleneck either way: 100k events/s uses about 3% of one core.

### End to end through Kafka

`chrono-loadgen --rate 50000 --duration 6 --seed 7 --incident payments:latency_spike:2:2:8 --incident auth:traffic_drop:3:2:0.05`, with `chronostreamd` consuming the same topic.

| Measure | Result |
|---|---|
| Producer rate | 50,000 events/s sustained (paced); 42,800/s during the injected auth traffic drop, as expected (auth is 15% of traffic, 95% dropped) |
| Sent / delivered / failed | 285,636 / 285,636 / 0 |
| Consumed by node / parse errors | 285,636 / 0 |

The end-to-end ceiling is not measured yet; it is part of M6.

## M2: storage (2026-11-21)

### RocksDB commit throughput

`./build/release/chronostream_bench --benchmark_filter=Commit --benchmark_min_time=2s`. One thread, realistic events, cloud SSD.

| Batch size | fsync per batch | Time per batch | Events/s |
|---|---|---|---|
| 100 | no | 0.33 ms | 299,000 |
| 1,000 | no | 3.0 ms | 329,000 |
| 5,000 | no | 15.3 ms | 327,000 |
| 1,000 | yes | 4.1 ms | 242,000 |
| 5,000 | yes | 17.1 ms | 292,000 |

Group commit: one fsync covers the whole batch, so the cost of full durability falls from 27% (1,000-event batches) to 11% (5,000). Default batch: 5,000 events or 50 ms, whichever comes first.

### Range query

1-second window of one service (≈3,000 records) from a store of 2,000,000 records, after compaction: **1.67 ms per query, 1.8 M records/s**.

### Exactly-once under crashes

| Test | Result |
|---|---|
| `LogStoreCrash.KillNineNeverLosesOrDuplicatesRecords`: writer process SIGKILLed 25 times at random | 485,766 records; every partition exactly offsets 0..N-1; 0 duplicates |
| `scripts/e2e-crash-test.sh build/release 5 30000 30`: real Kafka + node, 5 SIGKILLs during ingestion | sent 900,000, stored 900,000, 0 gaps, 0 duplicates |

Note: the 6-service demo fleet hashes onto 3 of 6 partitions (see ADR-002, hot spots).

## M3: windows and percentiles (2026-11-21)

### Micro-benchmarks

`./build/release/chronostream_bench --benchmark_filter='Sketch|Aggregator|Checkpoint' --benchmark_repetitions=3`, medians.

| Benchmark | Result |
|---|---|
| DDSketch add | 8.4 ns (120 M values/s) |
| DDSketch p99 query (5,000 values) | 263 ns |
| Merge 60 one-second sketches into a minute | 4.9 µs |
| Aggregator, full per-event cost (window lookup, counters, sketch, watermark, closing) | 40.8 ns (24.7 M events/s) |
| Checkpoint of one partition (2 services, 6 open windows) | 7.6 µs, 2.5 KB |

The first merge implementation re-inserted each bucket through `log()` and took 546 µs per 60 merges. Aligning bucket indices (identical for equal α) made it 110× faster.

### Accuracy

`DDSketch.QuantilesAreWithinOnePercentRelativeError`: 200,000 log-normal latencies (median 120 ms, spanning about four decades); p0 through p100 all within 1% of the exact value. `Aggregator.MatchesExactReferenceIncludingLateEventsAndZeroWindows` compares every window against an independent exact implementation: counts, error counts and max match exactly, and p50/p90/p99 are within 1%.

### Node throughput with windowing on

A topic preloaded with 3,000,000 events (`chrono-loadgen --duration 60 --unpaced --rate 50000`, 60 s of event time), consumed from the start by one node. Steady-state rate is the median of the per-second report; 3 runs each on the same topic.

| Build | Median events/s (3 runs) | Wall time for 3 M |
|---|---|---|
| M2 (storage only) | 132,700 / 130,100 / 133,900 | 23.5–23.6 s |
| M3 (storage + windows + checkpoints) | 128,600 / 127,100 / 126,700 | 23.5 s |

M3 costs about 4% of steady-state throughput, and the node stays above the 100k/s target on 4 vCPUs. The aggregator itself is 0.5% of the per-event budget (41 ns of ~7.7 µs); the rest comes from a monotonic clock read per event and the checkpoint writes. The overall ceiling (one ingest thread; librdkafka consume plus RocksDB commit) is profiled in M6.

Open issue: one preload run aborted with a librdkafka idempotent-producer fatal error (`Local: Fatal error`) right after topic creation; the rerun was clean. To be investigated in M6.

### Live run with incidents

`chrono-loadgen --rate 50000 --duration 40 --incident payments:latency_spike:10:8:8 --incident checkout:error_surge:20:6:40 --incident auth:traffic_drop:28:6:0`

| Signal | Normal | During incident |
|---|---|---|
| payments p99 (10 s rollup) | 474–494 ms | 3,651 ms |
| checkout error rate | 0.3–0.5% | 15.5–16.2% for exactly the 6 incident seconds |
| auth count per second | ~7,500 | 0 for 5 consecutive windows (zero-count windows) |

`chrono-query --verify-metrics` afterwards: 228 windows, 1,819,369 events, 0 mismatches against recomputation from the stored logs, 0 gaps.

### Exactly-once metrics under crashes

| Test | Result |
|---|---|
| `MetricsCrash.MetricsWithKillNineEqualMetricsWithout`: SIGKILLed 30 times, different partition interleaving after each restart | 438 windows, 419,412 events, 907 late events: identical to an uninterrupted run, bucket for bucket; committed state was exact after every kill |
| `scripts/e2e-crash-test.sh build/release 5 30000 30`: real Kafka, 5 SIGKILLs | 900,000 sent / 900,000 stored; 168 windows, 0 mismatches, 0 gaps |

### Test-harness bug found by the sanitizer build

The first version of both crash tests created the writer with a bare `fork()`. Under AddressSanitizer, the metrics crash test hung forever, with parent and child idle at 0% CPU. The cause: after its first verification the parent has opened RocksDB, whose static background thread pool outlives the database. `fork()` copies only the calling thread, so any lock one of those threads held at that moment (ASan's allocator lock in this case) stays locked in the child forever. The tests now start each writer as a fresh exec of the test binary (`tests/crash_child.hpp`, `posix_spawn`), and the final run has a 5-minute timeout so a hang fails instead of stalling CI. Both tests pass under debug and ASan builds.

## M4: anomaly detection and alerts (2026-11-22)

### Detection delay per incident kind

`Detector.DetectsInjectedIncidentsWithinTwoSeconds`: 20,000 events/s from the load generator, each incident starting at t = 120.3 s (mid-window, on purpose) and lasting 30 s. The delay is in event time, from onset to the end of the deciding window.

| Incident | Detected after | Resolved after the incident ended | Explanation (first line of the alert) |
|---|---|---|---|
| payments latency ×8 | 700 ms | 5.7 s | p99 3,237.9 ms vs baseline 475.8 ms (6.8×, z=38.4) |
| search latency ×3 | 700 ms | 5.7 s | p99 351.6 ms vs baseline 125.7 ms (2.8×, z=20.6) |
| checkout errors ×20 | 700 ms | 5.7 s | 5.90% vs baseline 0.40% (14.9×, z=47.9); 176 of 2,985 failed |
| catalog errors ×5 | 1,700 ms | 4.7 s | 0.50% vs baseline 0.09% (5.6×, z=8.0) |
| auth traffic to 0% | 700 ms | 4.7 s | 927 req/s vs baseline 2,998 (31% of normal) in the partial first window |
| inventory traffic to 20% | 700 ms | 4.7 s | 923 req/s vs baseline 2,012 (46% of normal) |

Every incident fired exactly once, on the right service and signal, with no alert on any other service. The ×5 error surge covered too little of its first, partial window to be significant, so it was detected from the next window. Resolve takes 5 normal windows by design.

### End to end, live

`chronostreamd` + `chrono-loadgen --rate 50000 --duration 120` with a payments latency spike, a checkout error surge and an auth outage. Measured from the start of each incident's first anomalous window to the alert's timestamp on the Kafka `alerts` topic:

| Alert | In Kafka after |
|---|---|
| payments/latency | 1,038 ms |
| checkout/errors | 1,046 ms |
| auth/traffic | 1,043 ms |

1,000 ms of that is the window itself (the decision is made when the stream passes the window's end); the pipeline adds about 40 ms. All 3 alerts and their 3 resolutions were published; `--verify-metrics` passed (708 windows, 0 mismatches).

### False alerts

`Detector.NoFalseAlertsOnCleanTraffic`: 0 alerts in 30 minutes of clean traffic (3 seeds × 10 min at 2,000 events/s, so the smallest service sees about 200 requests per second). Also 0 alerts in each 3,000,000-event catch-up replay below.

### Exactly-once alerts

| Test | Result |
|---|---|
| `MetricsCrash.MetricsWithKillNineEqualMetricsWithout` (now with a latency spike and three silent services) | 30 SIGKILLs: 8 alerts, identical to an uninterrupted run; each stored once; all 8 in the outbox |
| `Detector.CheckpointRestoreYieldsIdenticalAlerts` | full pipeline checkpointed every 7,919 events: identical alerts |
| `scripts/e2e-crash-test.sh build/release 5 30000 75`, real Kafka, 5 SIGKILLs | 2,223,085/2,223,085 stored; 438 windows, 0 mismatches; 6 alerts byte-identical to a never-crashed node replaying the same topic; all 6 published to Kafka |

### Cost

| Measure | Result |
|---|---|
| Detector, per window result (3 signals) | 254 ns, i.e. ~1.5 µs per second for 6 services |
| Aggregator per event, now keeping exemplars | 36.3 ns (M3: 40.8 ns, within noise) |
| Node, 3 M-event catch-up, 3 runs | 127,100 / 128,300 / 122,100 events/s median (M3: ~127k) |

### Bug found by a test

The crash test's traffic-drop alerts did not fire. A trace showed the EWMA baseline seeded from each service's partial first window (25 instead of ~250) and converging slowly, which inflated the variance until a drop to zero scored z < 4. Fixed with bias-corrected warm-up and skipping the first window; see the M4 concept note, section 1.

## M5: query API and self-metrics (2026-11-23)

### Ingestion is unaffected by queries

A topic preloaded with 6,000,000 events, consumed by a fresh node each run. "load" runs `scripts/api-load.py --clients 8 --seconds 30` against the node's API during seconds 5–35. Median ingest rate over seconds 6–35:

| Run | Ingest median | Wall time for 6 M |
|---|---|---|
| idle | 133,826/s | 47.4 s |
| idle | 131,223/s | 47.4 s |
| 8 API clients | 130,298/s | 47.5 s |
| 8 API clients | 132,700/s | 47.9 s |

The difference is within run-to-run noise. The API threads read RocksDB without locks and never touch the ingest thread.

### API latency on live data

`chrono-loadgen --rate 50000` running live; 8 clients cycling through 5 request types for 30 s (`scripts/api-load.py`):

| Request | n | p50 | p99 | Average response |
|---|---|---|---|---|
| `/v1/logs`, 1,000 records | 5,014 | 23.2 ms | 56.3 ms | 199 KiB |
| `/v1/metrics`, last 5 min per second | 5,013 | 6.5 ms | 26.8 ms | 7.7 KiB |
| `/v1/metrics`, 1 h at `rollup=60` | 5,012 | 4.4 ms | 22.5 ms | 0.5 KiB |
| `/v1/alerts` | 5,012 | 3.6 ms | 20.7 ms | 0.4 KiB |
| `/metrics` (Prometheus) | 5,012 | 3.0 ms | 20.2 ms | 5.2 KiB |

835 requests/s in total with 0 errors, while ingesting 50k events/s on the same 4 vCPUs. That is about 167 log pages of 1,000 records per second.

### Two defaults found by measurement

| Symptom (first run) | Cause | Fix | After |
|---|---|---|---|
| Every response ≥ 44 ms, even `/metrics` | Nagle's algorithm plus the client's 40 ms delayed ACK (headers and body are separate writes) | `TCP_NODELAY` | p50 1.7 ms on small responses |
| p99 3.8 s on some endpoints only; 92 requests/s total | 4 pool threads, each held by an idle keep-alive connection; new clients queued until one closed. Only three endpoints showed it because each waiting client always reconnected on the same request of the 5-request mix. | 16 threads, 1 s keep-alive idle timeout | p99 7 ms, 3,400–3,800 requests/s |

Caveat: the "after" column comes from a replayed topic whose old timestamps made most `last=` queries return little data. The live table above is the representative measurement.

### Readiness during a restart with a 1.5 M-message backlog

`/v1/ready` polled once per second: "consumer lag not known yet" (joining, 2 s), then "catching up" with lag falling 1,233,226 → 86,432 over 9 s, then ready. A first live run found readiness stuck at "lag not known" on a caught-up node: empty partitions have no consumer position. They now count as lag 0.

## M5.5: replay and backtesting (2026-11-23)

### Replay equals live

A 180 s live run through Kafka and `chronostreamd` at 50,000 events/s, with 4 incidents: payments latency ×5, checkout errors ×12, auth traffic to 0, and a mild catalog errors ×4. 8,939,726 events stored. Then:

```
chrono-replay --data-dir <dir> --verify
replayed 8939726 events, 180 s of event time: load 2.71 s, aggregate 0.28 s (60x real time), 1080 window results
verify: replay alerts=8 live alerts=8 only-in-replay=0 only-in-live=0
result: IDENTICAL
```

Same in the test suite: `Replay.ReplayWithLiveSettingsReproducesStoredAlertsExactly`, 1.79 M events with interleaved partition fetches and 50 ms commits, all 8 alerts byte-identical.

### Replay speed (target ≥ 50× real time)

Same 8.9 M-event store, 4 vCPUs. Each step was measured before the next was made:

| Version | Load | Aggregate | Speed |
|---|---|---|---|
| First: full `LogEvent` decode, single thread | 9.46 s | 1.88 s | 16× |
| Zero-copy value decode (`string_view`), allocation-free interning, reused event buffer | 7.0–7.9 s | 0.73–0.85 s | 21–23× |
| Parallel: one thread per service, one per partition | 3.7 s | 0.40 s | 42–44× |
| Services cut into time slices (the biggest service no longer runs alone at the end) | 2.71–2.91 s | 0.28 s | **56–60×** |

`CHRONO_REPLAY_PROFILE=1` prints the load phases (scan 1.7–2.0 s, merge 0.6–0.8 s, sort 0.3–0.4 s).

### Threshold sweep

`chrono-replay --sweep --z-values 2,3,4,6 --confirm-values 1,2 --guard-values 1,0.5,0` on the same store, with the 4 injected incidents as labels. 24 configurations run in 0.009 s after a single aggregation pass. Selected rows:

| z | Confirm | Guards | Alerts | Detected | Median delay | False | Precision |
|---|---|---|---|---|---|---|---|
| 2 | 1 | off | 18 | 4/4 | 0.1 s | 14 | 0.22 |
| 2 | 2 | off | 5 | 4/4 | 1.1 s | 1 | 0.80 |
| 3 | 1 | off | 5 | 4/4 | 0.1 s | 1 | 0.80 |
| 2 | 1 | half | 14 | 4/4 | 0.1 s | 10 | 0.29 |
| 2 | 1 | default | 4 | 4/4 | 0.1 s | 0 | 1.00 |
| **4** | **2** | **default** | **4** | **4/4** | **1.1 s** | **0** | **1.00** |
| 12 | 1 | default | 3 | 3/4 | 1.1 s | 0 | 1.00 |
| 20 | 1 | default | 2 | 2/4 | 1.1 s | 0 | 1.00 |

What the sweep shows:
1. The **practical-size guards**, not the z threshold, are what prevent false alerts. With the guards on, even z = 1.5 had no false alerts.
2. **Confirmation windows** are the second line of defence. Without guards, confirmation 2 cuts false alerts from 14 to 1.
3. Raising z only costs detections: z = 12 misses the mild ×4 error surge.

Confirmation 1 would detect about a second sooner on this data with no false alerts. One 180 s run is not enough evidence to change a default (that would be overfitting), so the default stays at 2 until a longer recorded history supports the change. Gathering that evidence is the job this tool exists for.

## M6: hardening (2026-12-01)

### Producer fatal error on new topics: root cause and fix

Symptom: `chrono-loadgen` sometimes aborted with `Local: Fatal error` when producing to a just-created topic. After surfacing librdkafka's real error:

```
fatal producer error Local: Inconsistent state: Unable to reconstruct MessageSet
(currently with 13 message(s)) with msgid range 1..961: last message added has msgid 13
```

Each hypothesis was tested on fresh topics (`--unpaced --rate 50000 --duration 40`, 2 M messages per run):

| Change | Failed runs |
|---|---|
| none (as found) | 3/12, later 3/10 |
| wait until metadata shows a leader for every partition | 4/24 |
| also warm the producer's own metadata before the first message | 2/30 |
| `max.in.flight.requests.per.connection=1` | 1/20 |
| **wait until every partition answers a ListOffsets request** | **0/30** |

The librdkafka debug trace (`chrono-loadgen --kafka-debug eos,msg,protocol`) showed the trigger. Right after creation, the KRaft broker answered the first produce request with `Not leader for partition` although metadata already named it the leader. Rebuilding the rejected batch for its retry can then fail inside librdkafka 2.3.0's idempotent producer. ListOffsets passes through the same leadership check and writes nothing, so `ensure_topic` now waits until it succeeds on every partition. Producer throughput is unchanged (median 760k vs 724k events/s).

### Two nodes

See ADR-002 (M6 update). `scripts/two-node-test.sh` on real Kafka, 1,800,000 messages at 20k/s; node B joins at 15 s, node A leaves at 50 s:

| Scenario | Node A / B stored while both ran | Union: missing | Union: duplicated |
|---|---|---|---|
| graceful | 4,995 / 15,004 events/s | 0 | 0 |
| SIGKILL (4 runs) | 4,990 / 14,994 events/s | 0 | 0 in every run |

The 1:3 split is the hot-spot limitation: the 6 demo services hash onto 3 partitions, and A got one of them.

### Where the ingest thread's time goes

`chronostreamd --profile --quiet`, 3,000,000 preloaded events, 2 runs:

| Stage | Run 1 | Run 2 |
|---|---|---|
| Kafka poll (one message per call; includes the ~3 s group join) | 3.31 µs/msg | 4.15 µs/msg |
| Parse | 0.51 | 0.46 |
| Aggregate | 0.18 | 0.17 |
| Batch building and the loop | 0.73 | 0.66 |
| Commit: detection, RocksDB write, Kafka offset commit | 4.72 | 2.86 |
| **Total** | **9.45 µs/msg** | **8.31 µs/msg** |

Profiling overhead: 24.9 s with `--profile` vs 24.3 s without, for 3 M events. Parse and aggregation are 8% of the time. The ceiling is the RocksDB write (about 3 µs per event, matching M2's standalone 327k/s) plus per-message polling, run one after the other on one thread. The next optimisation is therefore to overlap them (a writer thread and batch consumption), not to speed up the parser.

## Generator extension for ChronoSleuth (2026-12-02)

`chrono-loadgen --topology deps` adds a service dependency graph with request-level cascades (callee latency adds up; calls over 1.5 s time out as 504; failed calls fail the caller with probability 0.7), and `--incident ...:host` scopes a fault to one host. The default topology is unchanged: `GeneratorCascade.DefaultFleetStreamIsUnchanged` pins a fingerprint of 200,000 events taken from the M6 commit, so every number above still reproduces. Details: `chronosleuth/docs/decisions/ADR-003-scenarios-and-frozen-split.md`.

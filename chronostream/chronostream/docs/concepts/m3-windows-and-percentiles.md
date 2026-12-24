# M3 concepts: real-time metrics with windows, watermarks and sketches

M3 turns the raw log stream into per-service health metrics, every second: request count, server and client error counts, error rate, and latency percentiles (p50, p90, p99, max). These are the signals M4's anomaly detector watches.

The hard part isn't the arithmetic. It's answering, correctly and under failure: **"when is a second over?"**

## 1. Tumbling event-time windows

A **window** is a slice of time we aggregate over. We use 1-second **tumbling** windows (back-to-back, non-overlapping): `[10:41:07.000, 10:41:08.000)`, then the next one, and so on.

The window is chosen by the event's own timestamp (**event time**), never by when we received it:

```
window_start = floor(ts_ms / 1000) * 1000
```

So a burst of delayed logs lands in the seconds it describes, not in the second it arrived. Otherwise, a node restarting after a crash would see a huge fake "traffic spike" as it caught up.

## 2. Watermarks: deciding a window is complete

Events arrive out of order: network jitter, producer batching, a slow host. If we close a window the moment we see a later timestamp, stragglers get lost. If we wait forever, we never produce a result.

A **watermark** is the system's statement *"I don't expect events older than W any more."* A window `[s, s+1000)` is closed and emitted once the watermark passes `s + 1000`.

```
watermark = (largest event time seen) − allowed lateness        (allowed lateness = 2 s by default)
```

Trade-off: more allowed lateness means fewer dropped stragglers but slower results. With 2 s, a window is final about 3 s after it starts, well inside the 2 s detection target measured from when a problem becomes visible.

**Late events** (older than an already-closed window) are counted as `late_events`, never silently dropped. If that counter grows, the lateness setting is too tight.

## 3. Watermarks across partitions

A node consumes several partitions, which can be at very different points in time. After a restart, partition 2 might be caught up to "now" while partition 4 is still replaying 30 seconds ago. Taking the *maximum* timestamp across partitions would declare partition 4's data late and drop it all.

Apache Flink's general answer is that each partition tracks its own watermark, and the operator's watermark is the **minimum across partitions**: the slowest partition holds time back.

ChronoStream can do better, because the Kafka key is the service name: **every service lives in exactly one partition, so no window ever combines two partitions.** Each partition closes its windows by its *own* watermark. That also makes the result deterministic. A partition's watermark depends only on the ordered contents of that partition, not on how Kafka happened to interleave partitions this time, so a replay after a crash computes exactly the same windows. The minimum across partitions is still used for one case, idle partitions (next section). See ADR-004.

*Interview question: "When can you avoid a global watermark?" When the windows are keyed and each key lives in exactly one input partition.*

## 4. Idle partitions: don't let silence stop time

Minimum-watermarks have a trap: if a partition receives **nothing** (its only service went down), its watermark freezes, the minimum freezes, and *no* window anywhere ever closes. A traffic drop, the exact thing we want to detect, would silently stall all metrics.

So a partition that has received nothing for 3 seconds of wall-clock time is marked **idle**, and its watermark is advanced to the **minimum** watermark of the active partitions (never further than the slowest live data). Its services keep getting windows, now with **zero** events. That zero is the traffic-drop signal M4 needs. (Flink calls this "source idleness".)

## 5. Percentiles: why you can't average them

Average latency hides problems: 99 fast requests and 1 ten-second request average to "fine". On-call engineers watch **p99**: the latency 99% of requests beat.

Exact percentiles need every value sorted, which is too much memory at high volume. And they can't be combined: **the p99 of a minute is not the average of sixty per-second p99s.** This is a very common mistake in dashboards.

We use a **DDSketch** (the algorithm Datadog published in 2019):
- Values go into exponentially sized buckets: bucket `i` covers `(γ^(i−1), γ^i]` with `γ = (1+α)/(1−α)`.
- Any quantile it reports is within **±α relative error** of the true value. We use α = 1%: a true p99 of 400 ms is reported between 396 and 404 ms. That's a proven bound, not a hope.
- Covering 1 µs to 10 minutes takes about 1,000 buckets at most, but only the buckets actually used are stored: a real one-second window of ~3,000 latencies encodes in a few hundred bytes.
- **Sketches merge exactly**: add bucket counts. Per-second sketches can be combined into a correct per-minute p99 later.

*Interview question: "How do you compute p99 over a stream, and how do you roll it up to a minute?"*

## 6. Exactly-once for metrics, not just logs

M2 made **stored logs** exactly-once. Metrics have a subtler problem. The open windows (the last few seconds of partial counts) live in memory. If the node crashes and resumes from the stored offset, the events before that offset are not re-read, so their contribution to still-open windows is lost and metrics come out too low.

The fix is the one stream processors like Flink and Kafka Streams use: **checkpoint the operator state together with the offsets.** Every commit writes, in **one atomic RocksDB batch**:

1. the log records,
2. the windows that closed (final metrics),
3. a snapshot of each partition's **open windows and watermark**,
4. the next offsets.

After a crash, the node restores the snapshot and re-reads from the offset that matches it, so every event counts exactly once in exactly one window, and every window is emitted exactly once. A crash test proves it: metrics computed with crashes equal metrics computed without.

*Interview question: "Your node crashes mid-window. Are your metrics still right?"*

## 7. What M3 delivers

- DDSketch with a tested 1% relative-error guarantee and exact merging.
- Window aggregator: per-partition watermarks, idle partitions advanced to the slowest active one, zero-count windows for silent services, late-event counting.
- Storage: `metrics` and `state` column families; closed windows and state checkpoints committed atomically with logs and offsets.
- `chronostreamd` prints live per-service health; `chrono-query --metrics` shows per-second history.
- Tests against an exact reference computation, plus a crash test showing metrics are identical with and without SIGKILLs.

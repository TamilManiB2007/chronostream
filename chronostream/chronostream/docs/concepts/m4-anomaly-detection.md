# M4 concepts: detecting anomalies and explaining them

M3 produces per-service health every second. M4 watches those numbers and raises an alert when a service is clearly behaving differently from its own recent past. Every alert says why, with numbers and real example requests. When the service recovers, a matching "resolved" record follows.

Three questions drive the design: **what is normal**, **how different is different enough**, and **how fast can we know**.

## 1. What is normal: a baseline that moves

Services have no fixed "good" latency. Search at 25 ms is normal; payments at 120 ms is normal. Normal also drifts through the day. So each service gets its own baseline, learned continuously from its own windows.

We use an **exponentially weighted moving average (EWMA)** of the mean and the variance:

```
mean     <- mean + a * (x - mean)
variance <- (1 - a) * (variance + a * (x - mean)^2)          a = 2 / (N + 1), N = 60 windows
```

Recent seconds count most, and old ones fade away. The cost is a few numbers per service, O(1) per window. No history is stored.

**Freeze the baseline during an anomaly.** If the detector kept learning while payments was slow, after a minute "slow" would *be* normal and the alert would clear itself while the outage continues. While a signal is anomalous or an alert is firing, its baseline is not updated.

**Warm-up.** A baseline from three windows means nothing. A service must have 30 windows of history before it can alert.

**Start-up bias (found by a failing test).** A plain EWMA starts at its first sample. A service's first window usually covers only part of a second (25 requests instead of 250), and with a = 2/61 the mean then took over 30 seconds to climb to the true level. Those steps inflated the variance so much that traffic dropping *to zero* scored z < 4, and the baseline happily learned the zeros. Two fixes:
- skip each service's first window;
- during warm-up, use step `max(a, 1/n)`, an exact running average for the first ~60 windows that becomes an EWMA afterwards (the same idea as Adam's bias correction).

*Interview question: "Your EWMA baseline is wrong for the first minute. Why, and how do you fix it?"*

## 2. How different: z-scores, with the right noise model per signal

A z-score says how many standard deviations a value is from normal: `z = (x - mean) / std`. Using the same naive formula for every signal raises false alarms, so each signal uses the noise model that fits it.

| Signal | Value watched | Noise model | Fires when |
|---|---|---|---|
| Latency | log(p99) of the window | EWMA std of log(p99), floored at 0.05 (≈5%) | z ≥ 4 **and** p99 ≥ 1.5× baseline |
| Error rate | server errors / requests | **Binomial**: with baseline rate p and n requests, std of the count is √(n·p·(1−p)) | z ≥ 4 **and** rate ≥ 2× baseline **and** ≥ 5 errors |
| Traffic drop | request count | EWMA std, floored at √mean (Poisson) and 5% of mean | z ≥ 4 **and** count ≤ 50% of baseline |

Why these choices:

- **Log scale for latency.** Latency is multiplicative: 100 → 200 ms is as serious as 1 → 2 s. On a log scale "twice as slow" is the same distance everywhere.
- **Binomial errors.** Error counts are noisy at low volume: 2 errors in 50 requests is not an outage, but 200 errors in 5,000 is. The binomial std accounts for that automatically. Using a plain std of the error rate would page on noise for small services.
- **Two conditions per rule.** A z-score answers *"is this unusual?"*; the ratio answers *"does anyone care?"*. A service with very stable latency can have z = 6 for a 3% change. That is statistically real and operationally irrelevant.

## 3. Hysteresis: don't flap

One anomalous window can be a coincidence. An alert that fires, clears and fires again every few seconds trains people to ignore it. Each (service, signal) runs a small state machine:

```
          2 consecutive anomalous windows, or 1 window with z >= 8
   OK  ----------------------------------------------------------->  FIRING
   ^                                                                    |
   +-------------------- 5 consecutive normal windows ------------------+
```

- **Confirmed path:** 2 windows in a row. This filters single-second blips.
- **Severe path:** z ≥ 8 fires on the first window. Something that extreme is not noise, and waiting would only add delay.
- **Resolve after 5 normal windows.** Clearing is slower than firing on purpose.

## 4. How fast: early (on-time) results

M3 finalises a window 2 s after it ends (allowed lateness), so a window is final about **3 s after it starts**. Alerting only on final windows would put detection at 3–4 s after onset and miss our 2 s target.

The answer comes from Google's Dataflow model (Apache Beam): a window can produce **more than one result**:

- an **on-time result** as soon as the stream has passed the end of the window (the partition's largest timestamp ≥ window end), and
- the **final result** when the watermark passes, including stragglers.

The detector runs on on-time results, about 1 s after a window starts. Final results are what we store as metrics. The few late stragglers change metrics slightly but rarely change a decision. Both triggers depend only on the partition's data, not on wall-clock time, so alerts stay deterministic: replay gives the same alerts. M5.5 needs that.

*Interview question: "Your windows need 2 s of lateness, but you must alert in under 2 s. How?"*

## 5. Explainable alerts

An alert nobody can interpret gets ignored. Every ChronoStream alert carries:

- service, signal, and the **onset**: the first anomalous window, not the moment we were sure;
- **observed vs baseline**: "p99 3,412 ms vs 118 ms (28.9×), z = 41.2";
- **evidence**: real requests from the anomalous window. For latency, the slowest requests; for errors, sample failures; each with route, status, host and trace id, so the engineer can jump straight to a trace. Prometheus calls these *exemplars*;
- on resolve: duration and the peak value.

## 6. Delivering alerts exactly once: the outbox pattern

Alerts go to a Kafka topic (`alerts`) for pagers and dashboards, and into RocksDB for queries. The two can't be written atomically together. If we commit to RocksDB and crash before producing to Kafka, the alert is lost. If we produce first and crash before committing, a replay produces it again.

The **transactional outbox** solves this:

1. The alert is written into an `outbox` column family in the **same atomic batch** as the windows, the checkpoint and the offsets.
2. After the commit, the node produces outbox entries to Kafka and deletes each one once Kafka confirms delivery.
3. On restart, anything left in the outbox is produced again.

An alert can therefore reach Kafka more than once after a crash, but never zero times. Each alert has a **stable id** (`service/signal/onset`), so consumers drop the duplicates. That is "effectively once".

*Interview question: "How do you update a database and publish an event without two-phase commit?"*

## 7. What M4 delivers

- Detector: EWMA baselines with freezing and warm-up; latency, error and traffic rules; hysteresis state machine; detector state checkpointed with the aggregator, so alerts are exactly-once across crashes.
- On-time window results in the aggregator, with exemplars (slowest and failing requests).
- Alerts: explanation text and structured fields; `alerts` and `outbox` column families; producer to the `alerts` topic with outbox delivery; `chrono-query --alerts`.
- Measured: detection delay for each incident type, against the 2 s target; false alerts on long clean runs (target: zero); alerts identical with and without SIGKILLs.

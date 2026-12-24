# M5.5 concepts: replaying the past to tune alerts

Every alerting team eventually asks: *"If our thresholds had been different, would we have caught last Tuesday's outage sooner, and how many false pages would we have got?"* Usually nobody can answer, so thresholds are tuned by gut feeling after each incident. ChronoStream can answer it, because it stores the raw logs **and** its detector is deterministic.

## 1. Replay must equal live, or it proves nothing

A backtest is only useful if replaying the stored data with the live settings gives **exactly** the alerts the live system raised. Otherwise every other number is suspect. Three things make that possible:

- **Logs are exactly-once in storage** (M2), and each record keeps its Kafka `(partition, offset)`.
- **Windows depend only on partition order** (M3/M4, ADR-004/005). Replay rebuilds each partition's exact message order by sorting its records by offset, and feeds them through the same `Aggregator`.
- **The detector is a pure function** of the window sequence and its options.

The first thing `chrono-replay` does is that check: replay with live settings, then compare with the stored alerts.

One honest caveat: live idleness depends on wall-clock time, and replay runs on event time only. If a whole partition went silent live, replay can differ, and the check will say so.

## 2. The trick that makes sweeps fast: aggregate once, detect many times

Aggregation (windows, sketches) is the expensive part: tens of nanoseconds per event, over millions of events. Detection is cheap: hundreds of nanoseconds per *window*, and there is one window per service per second. The detector options don't change the windows at all.

So replay runs the aggregator **once**, keeps the on-time window sequence of every service, and then runs the detector over it once per configuration. A sweep of 36 configurations costs about one aggregation pass, not 36.

## 3. Scoring a configuration

Ground truth is a list of **labelled incidents**: service, signal, start and end. In practice they come from postmortems; in our demos they come from the load generator's injected incidents. For each configuration:

| Measure | Definition |
|---|---|
| Detected (recall) | labelled incidents with a firing alert on the right service and signal between start and end + 10 s |
| Detection delay | alert decision time − incident start (event time) |
| False alerts | firing alerts that match no labelled incident |
| Precision | true alerts / all firing alerts |

The table makes the trade-off visible. A lower z threshold detects mild incidents sooner but pages on noise; more confirmation windows remove noise but add delay. The engineer picks a row with evidence, not a guess.

*Interview question: "How would you tune alert thresholds without waiting for the next outage?"*

## 4. What M5.5 delivers

`chrono-replay`:
- reads a stored time range from RocksDB (read-only, so it can run beside a live node), rebuilding partition order from offsets, with a warm-up lead so baselines are realistic;
- `--verify`: replays with live settings and compares with the stored alerts, identical or not;
- `--sweep`: runs a grid of z × confirmation windows (or any options given) against labelled incidents and prints the table;
- reports replay speed. The design target is at least 50× real time.

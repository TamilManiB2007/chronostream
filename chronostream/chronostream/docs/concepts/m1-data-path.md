# M1 concepts: the data path (log format, parsing, producing, consuming)

M1 moves data end to end: a load generator produces realistic logs into Kafka, and a ChronoStream node consumes and parses them. Nothing is stored yet (that's M2).

```
chrono-loadgen --(JSON, key=service)--> Kafka logs.raw (6 partitions) --> chronostreamd (parse, count)
```

## 1. The log event

Every log line is one JSON object:

```json
{"ts":1763712000123,"service":"payments","host":"payments-3","level":"ERROR",
 "status":503,"latency_us":84213,"route":"POST /charge","msg":"upstream timeout",
 "trace":"9f2c41d0a7b3e815"}
```

| Field | Meaning |
|---|---|
| `ts` | **event time**: when it happened at the source, in Unix milliseconds |
| `service` | which service produced it; also the Kafka key |
| `level` | DEBUG, INFO, WARN, ERROR |
| `status` | HTTP status code (100–599) |
| `latency_us` | request latency in microseconds (an integer, so no floating-point rounding) |
| `trace` | id linking all logs of one request across services |

**Why JSON and not a binary format?** Every language and logging library can emit JSON, so services can send logs without a custom client. The cost is parsing speed, which we handle with simdjson (below). A binary format like Protobuf is a valid later optimisation; the parser sits behind one function, so swapping it is local.

**Event time vs processing time.** `ts` is when the event happened. The time ChronoStream *receives* it can be later: network delays, retries, a producer catching up after an outage. Metrics must use event time, or a delayed burst would look like a traffic spike. This matters again in M3 (windows and watermarks).

*Interview question: "Why can't you just use the time the message arrived?"*

## 2. Fast, strict parsing

**Speed.** At 100,000 events per second, a parser that takes 10 µs per event uses a full CPU core just reading JSON. **simdjson** uses SIMD instructions (operating on 32 or 64 bytes at once) to parse at gigabytes per second. We use its *On-Demand* API, which reads only the fields we ask for, in a single pass.

**Padding.** simdjson reads past the end of the input in 64-byte chunks for speed, so the buffer must have spare bytes after the data. Kafka's message buffers don't guarantee that, so we copy each payload into a reusable padded buffer. One `memcpy` of about 200 bytes is far cheaper than the parse itself.

**Strictness.** Bad input is normal in production (a service ships a bug, a field changes type). The parser never crashes or guesses. It returns a specific error: missing field, wrong type, out-of-range value, malformed JSON. The node counts each kind. In production these would go to a **dead-letter topic** for inspection; v1 counts and samples them.

*Interview question: "What happens when a service sends malformed logs?"*

## 3. Producing to Kafka

**Keys decide partitions.** The producer hashes the key (`payments`) to choose a partition, so all of one service's logs land in one partition, in order. We use the **murmur2** hash, the same one the Java client uses, so producers written in any language put a given service on the same partition.

**Batching and `linger.ms`.** Sending each message alone would mean one network request per log. The producer waits up to `linger.ms` (we use 5 ms) to fill a batch, then compresses it (**lz4**) and sends it. That's a trade-off: about 5 ms of extra latency for a large throughput gain.

**`acks=all` and idempotence.** The broker confirms a write only once it's safely stored. With `enable.idempotence=true`, the broker discards duplicates caused by the producer retrying after a timeout. That gives **exactly-once from producer to Kafka**; ADR-001 covers Kafka to storage.

**Backpressure in the producer.** The producer has a bounded local queue. When Kafka can't keep up, the queue fills and `produce()` returns "queue full". We then wait for deliveries to complete and retry, instead of dropping logs or growing memory forever.

*Interview question: "How do you make sure retries don't create duplicate messages?"*

## 4. Consuming from Kafka

**The poll loop.** The consumer repeatedly asks for the next message with a short timeout (100 ms). Keeping the loop responsive matters: if a consumer doesn't poll for longer than `max.poll.interval.ms`, Kafka assumes it's dead and gives its partitions to someone else.

**Rebalancing.** When a node joins or leaves the group, Kafka reassigns partitions. Our node receives a callback with the new assignment. In M2 this is where we'll **seek each partition to the offset stored in RocksDB** (ADR-001). That's why auto-commit is off from the start.

**Graceful shutdown.** On Ctrl-C (SIGINT) or a stop signal from the OS (SIGTERM), the node finishes the current message, leaves the group cleanly (so partitions move immediately instead of after a timeout), and exits.

*Interview question: "What happens to in-flight work during a rebalance?"*

## 5. A realistic load generator

Testing with identical messages hides real problems. The generator simulates six services, each with its own traffic rate, latency profile and error rate:

- **Latency follows a log-normal distribution:** most requests are fast and a long tail is slow, which is how real latency looks. It's defined by a median and a spread.
- **Errors** are drawn at each service's error rate, with realistic status codes and messages.
- **Incidents** can be scheduled from the command line, e.g. `payments:latency_spike:30:20:8` = starting 30 s in, for 20 s, payments latency × 8. These are what M4's detector must catch.
- **Rate control by event-time pacing:** the generator assigns each event a timestamp on a fixed schedule (1/rate seconds apart) and sends it when the wall clock reaches that time. If sending falls behind, it catches up as fast as possible. Timestamps stay truthful, and the whole stream is a pure function of the seed. (An earlier draft used a token bucket; pacing by event time was chosen because it keeps runs reproducible, which replay in M5.5 depends on.)
- **Determinism:** the generator takes a random seed, so the same seed always produces the same events. Tests and benchmarks are reproducible, which is essential for M5.5 (replay) and for checking M3's metrics against a reference.

*Interview question: "How did you test your anomaly detection?"* Answer: with a deterministic generator that injects known incidents, so we know exactly when each one starts and can measure detection delay.

## 6. What M1 delivers

- `LogEvent` model, JSON encoder and strict simdjson parser, with unit tests for valid and invalid inputs.
- `chrono-loadgen`: six simulated services, incident injection, token-bucket rate control, delivery stats every second.
- `chronostreamd`: joins the consumer group, parses, prints throughput and per-service counts every second, shuts down cleanly.
- An integration test that produces N events through real Kafka and checks the node receives exactly N.
- A parser benchmark reporting events per second.

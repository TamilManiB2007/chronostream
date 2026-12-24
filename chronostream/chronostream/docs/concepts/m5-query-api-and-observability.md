# M5 concepts: an HTTP query API, and observing the observer

Until now, the only way to read ChronoStream was `chrono-query`, a command-line tool on the same machine. M5 gives the node two network interfaces:

1. a **query API**, so dashboards, scripts and the on-call engineer's browser can read logs, metrics and alerts;
2. **self-metrics** in Prometheus format, so the monitoring system can itself be monitored. A log-monitoring system that silently falls behind is worse than none: everyone trusts a screen that is lying.

## 1. API design: small, predictable, bounded

| Method and path | Returns |
|---|---|
| `GET /v1/services` | known services |
| `GET /v1/logs?service=&from=&to=&limit=&cursor=` | log records, oldest first, with `next_cursor` |
| `GET /v1/metrics?service=&from=&to=&rollup=` | per-window health; `rollup=60` merges sketches into minutes |
| `GET /v1/alerts?from=&to=&service=` | alerts with explanations and evidence |
| `GET /v1/health` | `{"status":"ok"}` when the process is alive (liveness) |
| `GET /v1/ready` | 200 only when partitions are assigned and the node is caught up (readiness) |
| `GET /metrics` | Prometheus self-metrics |

The rules every endpoint follows:

- **Times are Unix milliseconds** (`from` inclusive, `to` exclusive), the same half-open convention as storage. Relative ranges use `last=5m`.
- **Every response is bounded.** `limit` defaults to 1,000 and is capped at 10,000; time ranges for raw logs are capped. One careless request must not be able to make the node read 50 GB and run out of memory. That is how query APIs take down the systems they serve.
- **Cursor pagination, not offsets.** `next_cursor` is the last key returned (opaque hex). `?page=500` would force the server to skip 499 pages each time. A cursor seeks straight to the next record, and it stays correct while new data arrives.
- **Errors are JSON with a stable shape**: `{"error":"bad_request","message":"from must be < to"}` with status 400, 404 or 500. Bad input never crashes the node and never returns a stack trace.
- **Versioned path** (`/v1/`), so the format can change later without breaking existing clients.

## 2. Threads: readers never slow down ingestion

The ingest thread (ADR-002) must keep its full throughput. The HTTP server runs on its own small thread pool, and RocksDB lets many threads read while one writes. Each read sees a **consistent snapshot**: a query never observes half of a commit, because commits are atomic batches.

Shared numbers (counters, the current watermark, assignment state) are published by the ingest thread through `std::atomic`s, never behind a lock it could have to wait on.

*Interview question: "How do you serve queries without hurting write throughput?"*

## 3. Prometheus: the pull model and the four metric types

Prometheus scrapes `GET /metrics` every few seconds. The format is plain text:

```
# HELP chronostream_events_consumed_total Kafka messages consumed.
# TYPE chronostream_events_consumed_total counter
chronostream_events_consumed_total 5924992
```

| Type | Meaning | Example |
|---|---|---|
| counter | only goes up; Prometheus computes rates | events consumed, parse errors by reason, alerts fired by signal |
| gauge | goes up and down | watermark lag, open windows, assigned partitions, outbox size |
| histogram | counts in buckets, for latency distributions | commit duration in buckets of 0.5, 1, 2.5 … 1,000 ms |
| summary | client-computed quantiles | not used: quantiles can't be aggregated across nodes, buckets can |

**Labels** split a metric (`{reason="missing_field"}`), but each label value is a separate time series. Never put unbounded values such as trace ids or user ids in labels: that "cardinality explosion" is one of the most common ways to break a Prometheus server.

## 4. The signals that say ChronoStream itself is unhealthy

The "four golden signals" (Google SRE book) are latency, traffic, errors and saturation. For this node:

- **Traffic:** events consumed and stored per second.
- **Errors:** parse errors by reason, consumer errors, alert delivery failures.
- **Latency:** commit duration histogram; **watermark lag** (wall clock minus event time), the single best "is it falling behind?" number.
- **Saturation:** **consumer lag** (messages in Kafka not yet consumed), librdkafka queue depth, outbox size.

**Readiness** turns these into a yes/no for load balancers and deploy tooling. A node that is still replaying its backlog after a restart is alive but not ready: its metrics are minutes old.

## 5. What M5 delivers

- An HTTP server in `chronostreamd` (`--http-port`, default 8080) with the endpoints above, input validation, limits, cursors and JSON errors.
- A metrics registry (counters, gauges, histograms with labels) rendered in the Prometheus text format, with the self-metrics listed above.
- Liveness and readiness.
- An endpoint reference in `docs/api.md`, with example requests and responses.
- Tests:
  - every endpoint, against a real store;
  - malformed and hostile inputs;
  - a Prometheus format check;
  - queries hammered by many clients during ingestion, showing ingest throughput is unaffected.

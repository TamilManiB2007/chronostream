# ADR-006: Query API and self-metrics served in-process, on a separate thread pool

Status: accepted · Date: 2026-11-23

## Context

Dashboards and on-call engineers need logs, metrics and alerts over the network, and the monitoring system has to be able to watch ChronoStream itself. The ingest thread must keep its full throughput (ADR-002).

## Decision

- `chronostreamd` serves a small versioned HTTP/JSON API (`/v1/...`) and `/metrics` from the same process. It runs on a dedicated `cpp-httplib` thread pool (default 16 threads) and reads the live RocksDB instance. Reads are lock-free with respect to the writer: each read sees a consistent snapshot, and commits are atomic batches.
- The API is a pure function, `QueryApi::handle(request) -> response`, wrapped by a thin socket server. It is tested without sockets, and separately over real sockets.
- Every request is bounded (limit ≤ 10,000; ≤ 24 h of logs per request) and paginated with opaque key cursors. Bad input returns a JSON 400, never a crash.
- Self-metrics use a Prometheus registry whose updates are atomics only. Registration and rendering take a lock that the ingest thread never touches after start-up.
- Readiness (`/v1/ready`) is driven by consumer lag; liveness (`/v1/health`) by process health.
- The API binds to `127.0.0.1` by default because v1 has no authentication.

## Alternatives considered

| Option | Why not |
|---|---|
| A separate query service reading the RocksDB directory | RocksDB allows one writer; a read-only or secondary instance sees data with a delay and needs catch-up handling. More moving parts for no gain at this scale. |
| gRPC | Better for typed service-to-service calls, but browsers, curl and Prometheus speak plain HTTP; JSON is enough for this volume. |
| Offset pagination (`page=N`) | Cost grows with N, and pages shift as data arrives; key cursors are O(1) and stable. |
| Prometheus summaries for latency | Their quantiles can't be aggregated across nodes; histograms can. |

## Consequences

- Measured: ingest throughput is the same with and without 8 concurrent API clients (about 131–134k events/s in both cases). On live data at 50k events/s the API served 835 requests/s, including 1,000-record log pages (199 KiB) at p50 23 ms and p99 56 ms, with 0 errors.
- Two defaults were set by measurement, not guesswork:
  - `TCP_NODELAY`: without it, Nagle's algorithm plus delayed ACK added 40 ms to every response;
  - a 16-thread pool with a 1 s keep-alive idle timeout: with 4 threads, idle keep-alive connections starved new clients (p99 3.8 s).
- `cpp-httplib` is thread-per-connection: a keep-alive connection holds a worker thread until it closes. With more concurrent keep-alive clients than `--http-threads`, the extra clients wait, for seconds, not milliseconds. The sanitizer build of the HTTP test caught this when the test still used 4 threads for 8 clients. Size `--http-threads` for the expected clients (dashboards, Prometheus, scripts), or put a reverse proxy in front. An event-loop server would remove the limit and is the right change if the client count grows.
- The API shares CPU with ingestion. On a 4-vCPU node a very heavy query load would eventually compete. Per-client rate limiting is a known follow-up.

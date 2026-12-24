# ChronoStream HTTP API (v1)

`chronostreamd` serves this API on `--http-host` (default `127.0.0.1`) and `--http-port` (default `8080`, `-1` disables it). There is no authentication (a v1 non-goal), so keep the port on a private interface.

## Conventions

- All responses are JSON (`application/json`) except `/metrics` (Prometheus text format 0.0.4).
- **Time ranges:** `from` (inclusive) and `to` (exclusive), Unix milliseconds. Or `last=<n><s|m|h|d>`, which means the range ending now (e.g. `last=5m`). Use one or the other, not both.
- **Limits:** `limit` defaults to 1,000 and must be between 1 and 10,000. One request may cover at most 24 h of raw logs, or 31 days of metrics or alerts.
- **Pagination:** `/v1/logs` returns `next_cursor`. Pass it back as `cursor` with the same service and range for the next page. It is `null` on the last page. Cursors are opaque.
- **Errors:** status 400 (bad input), 404 (unknown path) or 500, always with a body of the form:

  ```json
  {"error": "bad_request", "message": "need 0 <= from < to"}
  ```

## Endpoints

### `GET /v1/services`

```json
{"services": ["auth", "catalog", "checkout", "inventory", "payments", "search"]}
```

### `GET /v1/logs?service=&from=&to=|last=&limit=&cursor=`

Stored log records of one service, oldest first.

```
curl 'localhost:8080/v1/logs?service=payments&last=5s&limit=1'
```
```json
{
  "records": [
    {"ts_ms": 1795438780243, "service": "payments", "host": "payments-3", "level": "INFO", "status": 200,
     "latency_us": 256645, "route": "POST /charge", "msg": "ok", "trace": "c95836b2b7779b71",
     "partition": 2, "offset": 1002609}
  ],
  "next_cursor": "00000004000001a2087d9f530000000200000000000f4c71"
}
```

### `GET /v1/metrics?service=&from=&to=|last=&rollup=&limit=`

Closed 1-second windows. `rollup=N` merges N-second buckets. The DDSketches are merged exactly, so the percentiles of a rollup are correct, not averages of percentiles.

```
curl 'localhost:8080/v1/metrics?service=payments&last=20s&rollup=10'
```
```json
{"service": "payments", "rollup_s": 10, "windows": [
  {"start_ms": 1795438770000, "count": 49853, "server_errors": 285, "client_errors": 516,
   "error_rate": 0.0057, "p50_ms": 722.4, "p90_ms": 1544.8, "p99_ms": 2871.8, "max_ms": 8211.1}
]}
```

### `GET /v1/alerts?from=&to=|last=&service=&limit=`

Alerts decided in the range, with explanation and evidence. The format is the same as the messages on the Kafka alerts topic.

```json
{"alerts": [{"id": "payments/latency/1795438770000", "state": "firing", "service": "payments",
  "signal": "latency", "onset_ms": 1795438770000, "decided_ms": 1795438771000, "observed": 2989.0,
  "baseline": 481.9, "z": 36.5, "explanation": "FIRING payments p99 latency 2989.0 ms vs baseline 481.9 ms (6.2x, z=36.5) since ...",
  "evidence": [{"ts_ms": 1795438770412, "latency_us": 7946900, "status": 200, "host": "payments-3",
                "route": "POST /refund", "trace_id": "c067d17edbcd21be", "message": "ok"}]}]}
```

### `GET /v1/health`

Liveness: `200 {"status":"ok"}` while the process can serve requests.

### `GET /v1/ready`

Readiness: 200 only when partitions are assigned and consumer lag is at most `--ready-max-lag` (default 100,000 messages, about 2 s at 50k/s). Otherwise it returns 503 with a reason: `no partitions assigned`, `consumer lag not known yet` or `catching up`.

```json
{"assigned_partitions": 6, "consumer_lag": 311561, "max_lag": 100000, "ready": false, "reason": "catching up"}
```

### `GET /metrics`

Prometheus self-metrics:

| Metric | Type | Meaning |
|---|---|---|
| `chronostream_events_consumed_total` | counter | Kafka messages consumed |
| `chronostream_events_stored_total` | counter | log records committed |
| `chronostream_parse_errors_total{reason}` | counter | rejected messages by reason |
| `chronostream_late_events_total` | counter | events after their window closed |
| `chronostream_windows_closed_total` | counter | final windows written |
| `chronostream_commits_total`, `chronostream_commit_duration_seconds` | counter, histogram | storage commits |
| `chronostream_alerts_total{signal,state}` | counter | alert records |
| `chronostream_alerts_published_total`, `chronostream_alert_delivery_failures_total` | counter | outbox delivery |
| `chronostream_consumer_lag_messages` | gauge | unconsumed messages on owned partitions |
| `chronostream_watermark_lag_seconds` | gauge | wall clock minus the slowest active watermark |
| `chronostream_assigned_partitions`, `chronostream_open_windows` | gauge | ownership and pending state |
| `chronostream_rebalances`, `chronostream_consumer_errors` | gauge | per-process totals |
| `chronostream_http_requests_total{endpoint,code}`, `chronostream_http_request_duration_seconds` | counter, histogram | API traffic |
| `chronostream_start_time_seconds` | gauge | process start |

Suggested alerts on ChronoStream itself:
- `chronostream_watermark_lag_seconds > 10` for 1 m (falling behind);
- `rate(chronostream_parse_errors_total[5m]) > 0` (a producer is sending bad data);
- `increase(chronostream_alert_delivery_failures_total[5m]) > 0` (pager path broken).

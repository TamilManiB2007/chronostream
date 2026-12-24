#!/usr/bin/env python3
"""Load generator for the ChronoStream query API (standard library only).

    scripts/api-load.py --port 8080 --clients 8 --seconds 20

Each client loops over a mix of realistic requests on a keep-alive connection and records
latencies. Prints requests/s, error count and latency percentiles per endpoint.
"""
import argparse
import http.client
import json
import threading
import time


def percentile(xs, q):
    if not xs:
        return float("nan")
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * (len(xs) - 1)))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--clients", type=int, default=8)
    ap.add_argument("--seconds", type=float, default=20)
    ap.add_argument("--service", default="payments")
    args = ap.parse_args()

    mix = [
        ("logs", f"/v1/logs?service={args.service}&last=10s&limit=1000"),
        ("metrics", f"/v1/metrics?service={args.service}&last=5m"),
        ("metrics_rollup", f"/v1/metrics?service={args.service}&last=1h&rollup=60"),
        ("alerts", "/v1/alerts?last=1h"),
        ("prometheus", "/metrics"),
    ]
    lat = {name: [] for name, _ in mix}
    size = {name: [] for name, _ in mix}
    errors = [0]
    lock = threading.Lock()
    deadline = time.monotonic() + args.seconds

    def client(idx):
        conn = http.client.HTTPConnection(args.host, args.port, timeout=10)
        i = idx
        local = {name: [] for name, _ in mix}
        local_size = {name: [] for name, _ in mix}
        bad = 0
        while time.monotonic() < deadline:
            name, path = mix[i % len(mix)]
            i += 1
            t0 = time.perf_counter()
            try:
                conn.request("GET", path)
                resp = conn.getresponse()
                body = resp.read()
                if resp.status != 200:
                    bad += 1
                elif name != "prometheus":
                    json.loads(body)
            except Exception:
                bad += 1
                conn.close()
                conn = http.client.HTTPConnection(args.host, args.port, timeout=10)
                continue
            local[name].append((time.perf_counter() - t0) * 1000)
            local_size[name].append(len(body))
        with lock:
            for k, v in local.items():
                lat[k].extend(v)
                size[k].extend(local_size[k])
            errors[0] += bad

    threads = [threading.Thread(target=client, args=(c,)) for c in range(args.clients)]
    t0 = time.monotonic()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.monotonic() - t0
    total = sum(len(v) for v in lat.values())
    print(f"clients={args.clients} requests={total} errors={errors[0]} rate={total / elapsed:.0f}/s")
    for name, v in lat.items():
        avg = sum(size[name]) / len(size[name]) if size[name] else 0
        print(f"  {name:<15} n={len(v):>6}  p50={percentile(v, .5):7.2f} ms  p99={percentile(v, .99):7.2f} ms  avg_body={avg / 1024:7.1f} KiB")


if __name__ == "__main__":
    main()

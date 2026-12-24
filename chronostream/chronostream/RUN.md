# Running ChronoStream

Ubuntu 24.04 (or WSL2 Ubuntu 24.04 on Windows). Run every command from the `chronostream` folder.

## 1. Install the build tools and libraries (one time)

```bash
sudo apt update && sudo apt install -y build-essential cmake ninja-build pkg-config librdkafka-dev librocksdb-dev libsimdjson-dev libfmt-dev libspdlog-dev libcli11-dev nlohmann-json3-dev libcpp-httplib-dev libgtest-dev libgmock-dev libbenchmark-dev curl
```

## 2. Install Kafka (one time)

Kafka needs Java 17 or later.

```bash
sudo apt install -y openjdk-21-jre-headless
```

```bash
curl -L -o /tmp/kafka.tgz https://dlcdn.apache.org/kafka/4.4.0/kafka_2.13-4.4.0.tgz
```

```bash
sudo mkdir -p /opt/kafka && sudo tar xzf /tmp/kafka.tgz -C /opt/kafka --strip-components=1
```

## 3. Build

```bash
cmake --preset release && cmake --build --preset release
```

## 4. Run the tests

```bash
scripts/kafka-dev.sh start
```

```bash
scripts/check.sh
```

Expect the last line: `all checks passed`. It builds debug, sanitizer and release versions and runs every test, so it takes several minutes.

## 5. Run it: a live incident

Start the node in the background:

```bash
./build/release/chronostreamd --data-dir ./data &
```

Send two minutes of traffic, with a latency incident on `payments` starting at second 60:

```bash
./build/release/chrono-loadgen --rate 50000 --duration 120 --incident payments:latency_spike:60:15:6
```

See the alert it raised, and the metrics around it:

```bash
curl 'localhost:8080/v1/alerts?last=10m'
```

```bash
curl 'localhost:8080/v1/metrics?service=payments&last=2m&rollup=10'
```

Check that replaying the stored data gives the same alerts as the live run:

```bash
./build/release/chrono-replay --verify
```

## 6. Stop

```bash
kill %1
```

```bash
scripts/kafka-dev.sh stop
```

More: `README.md`, `docs/api.md` (HTTP API), `docs/benchmarks.md`.

# M0 concepts: project setup and Kafka basics

Read this before looking at the M0 code. Each section ends with the question an interviewer might ask.

## 1. How the repository is organised

```
chronostream/
  CMakeLists.txt       build definition (what to compile, how, with which libraries)
  CMakePresets.json    named build configurations: debug, release, asan
  src/                 the library: all real logic lives here
  apps/                small programs (chronostreamd, chrono-loadgen, chrono-replay)
                       that only parse flags and call into src/
  tests/               unit and integration tests (GoogleTest)
  bench/               micro-benchmarks (Google Benchmark)
  scripts/             developer scripts: start Kafka, run all checks
  docs/                design doc, decision records, these concept notes
```

**Why separate `src/` from `apps/`?** Tests and benchmarks link the same library the programs use, so what we test is exactly what runs. Programs stay thin: parse arguments, build objects, run.

*Interview question: "How did you structure the codebase so it was testable?"*

## 2. CMake, targets and presets

CMake describes the build as **targets**:
- `chronostream_core`: a library
- `chronostreamd`: an executable that links `chronostream_core`
- `chronostream_tests`: a test executable that links `chronostream_core`

Each target declares what it needs (include paths, libraries, C++ standard). CMake works out the order and flags.

**Presets** are named configurations:

| Preset | Purpose |
|---|---|
| `debug` | fast compile, debug symbols, used while developing |
| `release` | full optimisation (`-O3`), used for benchmarks |
| `asan` | AddressSanitizer + UndefinedBehaviorSanitizer, used to catch memory bugs |

## 3. Warnings as errors

We compile with `-Wall -Wextra -Wpedantic -Werror` and more. Every warning stops the build. Many real bugs first show up as warnings: implicit narrowing conversions, unused results, shadowed variables. Product teams usually enforce this in CI so warnings never pile up.

## 4. Sanitizers

C++ lets you read freed memory or overflow a buffer without crashing immediately. The program "works" until it doesn't. Sanitizers add checks at compile time:

- **AddressSanitizer (ASan):** use-after-free, buffer overflows, memory leaks
- **UndefinedBehaviorSanitizer (UBSan):** signed overflow, misaligned access, invalid shifts

The test suite runs under both. A clean sanitizer run is strong evidence the code is memory-safe for the paths we test.

*Interview question: "How do you know your C++ code has no memory bugs?"*

## 5. Kafka in five ideas

Kafka is a **distributed, durable log**: an append-only list of messages stored on disk and replicated.

1. **Broker:** a Kafka server. A cluster has several; we run one locally.
2. **Topic:** a named stream, e.g. `logs.raw`.
3. **Partition:** a topic is split into partitions. Each partition is an ordered, append-only file. Order is guaranteed **within** a partition, not across partitions. Messages with the same **key** always go to the same partition. We key by service name, so each service's logs stay in order.
4. **Offset:** a message's position in its partition (0, 1, 2…). A consumer tracks "I've processed up to offset N". After a crash, it resumes from the last saved offset.
5. **Consumer group:** consumers sharing a group id split the partitions between them. With 6 partitions and 2 nodes, each node gets 3. When a node joins or leaves, Kafka **rebalances** automatically. This is how ChronoStream scales horizontally.

**KRaft mode:** older Kafka needed a separate ZooKeeper cluster to store metadata. Kafka 4.x stores metadata in Kafka itself (the KRaft protocol), so one process is enough for development.

**Delivery guarantees:**

| Guarantee | Meaning |
|---|---|
| at most once | may lose messages, never duplicates |
| at least once | never loses, may duplicate after a crash (Kafka's default for consumers) |
| exactly once | never loses, never duplicates |

ChronoStream gets **exactly-once into storage** by saving offsets in the same atomic write as the data (design decision 1, built in M2).

*Interview questions: "What is a partition and why does ordering only hold within one?", "What happens when a consumer in a group crashes?"*

## 6. What M0 delivers

- Builds cleanly in all three presets with warnings as errors.
- A first test runs and passes, including under sanitizers.
- `scripts/kafka-dev.sh start` runs a local single-node Kafka (KRaft).
- `scripts/check.sh` runs everything a CI pipeline would.

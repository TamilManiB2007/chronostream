#include <benchmark/benchmark.h>

#include <unistd.h>

#include <filesystem>
#include <string>

#include <fmt/format.h>

#include "chronostream/loadgen/generator.hpp"
#include "chronostream/storage/log_store.hpp"

using namespace chronostream;
namespace fs = std::filesystem;

namespace {
std::string fresh_dir(const char* tag) {
  auto p = fs::temp_directory_path() / fmt::format("chronostream-bench-{}-{}", tag, ::getpid());
  fs::remove_all(p);
  return p.string();
}
}  // namespace

// Commit batches of realistic events. Arg 0: batch size. Arg 1: fsync per batch (0/1).
static void BM_CommitBatch(benchmark::State& state) {
  const auto batch = static_cast<int>(state.range(0));
  const bool sync = state.range(1) != 0;
  storage::StoreOptions o;
  o.path = fresh_dir(sync ? "sync" : "nosync");
  o.sync = sync;
  o.retention_ms = 0;
  auto store = storage::LogStore::open(o);
  loadgen::Generator gen(loadgen::default_fleet(), {}, 100'000, 1, 1'763'712'000'000);
  std::int64_t offset = 0;
  storage::WriteSet ws;
  for (auto _ : state) {
    state.PauseTiming();
    ws.clear();
    for (int i = 0; i < batch; ++i) ws.add("logs.raw", static_cast<std::int32_t>(offset % 6), offset, gen.next()), ++offset;
    state.ResumeTiming();
    store->commit(ws);
  }
  state.SetItemsProcessed(state.iterations() * batch);
  store.reset();
  fs::remove_all(o.path);
}
BENCHMARK(BM_CommitBatch)->Args({100, 0})->Args({1000, 0})->Args({5000, 0})->Args({1000, 1})->Args({5000, 1})
    ->Unit(benchmark::kMicrosecond)->UseRealTime();

// Scan a 1-second window (about 1,000 records of one service) from a store with 2M records.
static void BM_ScanOneServiceSecond(benchmark::State& state) {
  storage::StoreOptions o;
  o.path = fresh_dir("scan");
  o.retention_ms = 0;
  auto store = storage::LogStore::open(o);
  constexpr std::int64_t kStart = 1'763'712'000'000;
  loadgen::Generator gen(loadgen::default_fleet(), {}, 10'000, 2, kStart);  // 200 s of data at 10k/s
  std::int64_t offset = 0;
  for (int b = 0; b < 400; ++b) {
    storage::WriteSet ws;
    for (int i = 0; i < 5000; ++i, ++offset) ws.add("logs.raw", 0, offset, gen.next());
    store->commit(ws);
  }
  store->compact();
  std::int64_t t = kStart, records = 0;
  for (auto _ : state) {
    // "search" is 30% of 10k/s -> ~3,000 records per second of event time.
    const auto r = store->scan({"search", t, t + 1000, 100'000, ""});
    records += static_cast<std::int64_t>(r.records.size());
    t = kStart + ((t - kStart + 1000) % 190'000);
  }
  state.SetItemsProcessed(records);
  state.counters["records_per_query"] = static_cast<double>(records) / static_cast<double>(state.iterations());
  store.reset();
  fs::remove_all(o.path);
}
BENCHMARK(BM_ScanOneServiceSecond)->Unit(benchmark::kMicrosecond);

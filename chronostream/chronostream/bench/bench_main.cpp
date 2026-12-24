#include <benchmark/benchmark.h>

#include <string>
#include <vector>

#include "chronostream/json_codec.hpp"
#include "chronostream/loadgen/generator.hpp"

using namespace chronostream;

namespace {
std::vector<std::string> sample_payloads(std::size_t n) {
  loadgen::Generator gen(loadgen::default_fleet(), {}, 50'000, 1, 1'763'712'000'000);
  std::vector<std::string> out;
  out.reserve(n);
  for (std::size_t i = 0; i < n; ++i) out.push_back(encode_json(gen.next()));
  return out;
}
}  // namespace

// Parse realistic events from the load generator. Reports events/s and bytes/s.
static void BM_ParseEvent(benchmark::State& state) {
  const auto payloads = sample_payloads(4096);
  std::size_t bytes = 0;
  for (const auto& p : payloads) bytes += p.size();
  EventParser parser;
  LogEvent ev;
  std::size_t i = 0;
  for (auto _ : state) {
    auto rc = parser.parse(payloads[i++ & 4095], ev);
    benchmark::DoNotOptimize(rc);
    benchmark::DoNotOptimize(ev);
  }
  state.SetItemsProcessed(state.iterations());
  state.SetBytesProcessed(static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(bytes / payloads.size()));
}
BENCHMARK(BM_ParseEvent);

static void BM_EncodeEvent(benchmark::State& state) {
  loadgen::Generator gen(loadgen::default_fleet(), {}, 50'000, 1, 1'763'712'000'000);
  const LogEvent e = gen.next();
  std::string buf;
  for (auto _ : state) {
    buf.clear();
    encode_json(e, buf);
    benchmark::DoNotOptimize(buf);
  }
  state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_EncodeEvent);

static void BM_GenerateEvent(benchmark::State& state) {
  loadgen::Generator gen(loadgen::default_fleet(), {}, 50'000, 1, 1'763'712'000'000);
  for (auto _ : state) benchmark::DoNotOptimize(gen.next());
  state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_GenerateEvent);

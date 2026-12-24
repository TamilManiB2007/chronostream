// chrono-loadgen: simulates a fleet of services and publishes their logs to Kafka.
//
//   chrono-loadgen --rate 50000 --duration 60 --incident payments:latency_spike:20:15:8
//   chrono-loadgen --stdout --rate 1000 --duration 2      (print JSON lines instead)

#include <chrono>
#include <cstdlib>
#include <cstdio>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <CLI/CLI.hpp>
#include <fmt/core.h>
#include <spdlog/spdlog.h>

#include "chronostream/json_codec.hpp"
#include "chronostream/kafka/admin.hpp"
#include "chronostream/kafka/producer.hpp"
#include "chronostream/loadgen/generator.hpp"
#include "chronostream/util/signals.hpp"
#include "chronostream/version.hpp"

using namespace chronostream;
using Clock = std::chrono::steady_clock;

int main(int argc, char** argv) {
  CLI::App app{"chrono-loadgen: realistic log traffic with injectable incidents"};
  app.set_version_flag("--version", version_string());
  std::string brokers = "localhost:9092", topic = "logs.raw";
  double rate = 10'000, duration = 30;
  std::uint64_t seed = 1, max_events = 0;
  std::vector<std::string> incident_specs;
  bool to_stdout = false, unpaced = false;
  int partitions = 6;
  app.add_option("--brokers", brokers, "Kafka bootstrap servers");
  app.add_option("--topic", topic, "Destination topic");
  app.add_option("--partitions", partitions, "Partitions if the topic must be created")->check(CLI::Range(1, 1024));
  app.add_option("--rate", rate, "Target events per second")->check(CLI::PositiveNumber);
  app.add_option("--duration", duration, "Seconds of event time to generate (0 = until stopped)")->check(CLI::NonNegativeNumber);
  app.add_option("--max-events", max_events, "Stop after this many events (0 = no limit)");
  app.add_option("--seed", seed, "Random seed; the same seed produces the same events");
  app.add_option("--incident", incident_specs, "service:kind:start_s:duration_s:factor[:host] (repeatable)");
  std::string topology = "none";
  app.add_option("--topology", topology, "none: independent services; deps: dependency graph with cascading faults")
      ->check(CLI::IsMember({"none", "deps"}));
  std::string kafka_debug;
  app.add_option("--kafka-debug", kafka_debug, "librdkafka debug contexts, e.g. eos,msg,protocol (very verbose)");
  app.add_flag("--stdout", to_stdout, "Print JSON lines instead of producing to Kafka");
  app.add_flag("--unpaced", unpaced, "Ignore event time and send as fast as possible (benchmarks)");
  CLI11_PARSE(app, argc, argv);

  std::vector<loadgen::Incident> incidents;
  for (const auto& spec : incident_specs) {
    std::string err;
    auto inc = loadgen::parse_incident(spec, &err);
    if (!inc) {
      fmt::print(stderr, "{}\n", err);
      return 2;
    }
    incidents.push_back(*inc);
  }

  const auto wall_start_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
  loadgen::Generator gen(topology == "deps" ? loadgen::dependency_fleet() : loadgen::default_fleet(), incidents, rate,
                         seed, wall_start_ms);
  install_stop_handlers();

  std::unique_ptr<kafka::Producer> producer;
  if (!to_stdout) {
    std::string err;
    if (!kafka::ensure_topic(brokers, topic, partitions, 1, &err)) {
      spdlog::error("topic {}: {}", topic, err);
      return 1;
    }
    kafka::ProducerOptions popts;
    popts.brokers = brokers;
    popts.client_id = "chrono-loadgen";
    if (!kafka_debug.empty()) popts.extra["debug"] = kafka_debug;
    producer = std::make_unique<kafka::Producer>(popts);
    if (!producer->wait_for_topic(topic, 30'000)) {
      spdlog::error("topic {}: no leader for every partition after 30 s", topic);
      return 1;
    }
    spdlog::info("producing to {} at {} events/s for {} s (seed {}, {} incident(s), start_ms={})", topic, rate,
                 duration, seed, incidents.size(), wall_start_ms);
  }

  const auto t0 = Clock::now();
  auto next_report = t0 + std::chrono::seconds(1);
  std::uint64_t sent = 0, last_sent = 0, last_delivered = 0;
  std::string buf;
  buf.reserve(512);

  while (!g_stop.load()) {
    LogEvent e = gen.next();
    const double t_s = gen.elapsed_s();
    if (duration > 0 && t_s >= duration) break;
    if (max_events && sent >= max_events) break;

    // Event-time pacing: send each event when the wall clock reaches its timestamp.
    // If we fall behind, we catch up as fast as possible.
    if (!unpaced) {
      const auto due = t0 + std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(t_s));
      if (due > Clock::now() + std::chrono::milliseconds(1)) std::this_thread::sleep_until(due);
    }

    buf.clear();
    encode_json(e, buf);
    if (to_stdout) {
      std::fwrite(buf.data(), 1, buf.size(), stdout);
      std::fputc('\n', stdout);
    } else {
      producer->produce(topic, e.service, buf, e.ts_ms);
    }
    ++sent;

    if (!to_stdout && Clock::now() >= next_report) {
      const auto delivered = producer->delivered();
      fmt::print(stderr, "t={:5.1f}s sent={}/s delivered={}/s queued={} failed={} backpressure_waits={}\n", t_s,
                 sent - last_sent, delivered - last_delivered, producer->queue_length(), producer->failed(),
                 producer->queue_full_waits());
      last_sent = sent;
      last_delivered = delivered;
      next_report += std::chrono::seconds(1);
    }
  }

  if (producer) {
    const bool ok = producer->flush(30'000);
    const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
    fmt::print(stderr, "done: sent={} delivered={} failed={} in {:.1f}s ({:.0f} events/s){}\n", sent,
               producer->delivered(), producer->failed(), secs, static_cast<double>(sent) / secs,
               ok ? "" : " [flush timed out]");
    return producer->failed() == 0 && ok ? 0 : 1;
  }
  return 0;
}

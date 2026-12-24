// Integration test against a real Kafka broker. Skipped unless CHRONO_KAFKA_BROKERS is set
// (scripts/check.sh sets it when the local broker is running).

#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <map>
#include <random>
#include <set>
#include <string>

#include <fmt/format.h>

#include "chronostream/json_codec.hpp"
#include "chronostream/kafka/admin.hpp"
#include "chronostream/kafka/consumer.hpp"
#include "chronostream/kafka/producer.hpp"
#include "chronostream/loadgen/generator.hpp"

using namespace chronostream;

namespace {
const char* brokers() { return std::getenv("CHRONO_KAFKA_BROKERS"); }
std::string unique(const char* prefix) {
  return fmt::format("{}-{}", prefix, std::random_device{}());
}
}  // namespace

TEST(KafkaRoundTrip, EveryProducedEventIsConsumedAndParsedExactlyOnce) {
  if (!brokers()) GTEST_SKIP() << "set CHRONO_KAFKA_BROKERS to run";
  const std::string topic = unique("test.roundtrip");
  std::string err;
  ASSERT_TRUE(kafka::ensure_topic(brokers(), topic, 6, 1, &err)) << err;

  constexpr int kEvents = 20'000;
  std::map<std::string, int> sent_per_service;
  std::set<std::string> sent_traces;
  {
    kafka::ProducerOptions po;
    po.brokers = brokers();
    kafka::Producer producer(po);
    loadgen::Generator gen(loadgen::default_fleet(), {}, 10'000, 99, 1'763'712'000'000);
    std::string buf;
    for (int i = 0; i < kEvents; ++i) {
      const auto e = gen.next();
      buf.clear();
      encode_json(e, buf);
      producer.produce(topic, e.service, buf, e.ts_ms);
      ++sent_per_service[e.service];
      sent_traces.insert(e.trace_id);
    }
    ASSERT_TRUE(producer.flush(30'000));
    ASSERT_EQ(producer.delivered(), static_cast<std::uint64_t>(kEvents));
    ASSERT_EQ(producer.failed(), 0u);
  }

  kafka::ConsumerOptions co;
  co.brokers = brokers();
  co.group_id = unique("test-group");
  co.topics = {topic};
  std::map<int, std::set<std::string>> services_per_partition;
  kafka::Consumer consumer(co);
  EventParser parser;
  LogEvent ev;
  std::map<std::string, int> got_per_service;
  std::set<std::string> got_traces;
  int got = 0;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
  while (got < kEvents && std::chrono::steady_clock::now() < deadline) {
    auto m = consumer.poll(200);
    if (!m) continue;
    ++got;
    ASSERT_EQ(parser.parse({static_cast<const char*>(m->payload()), m->len()}, ev), ParseError::kOk);
    ++got_per_service[ev.service];
    got_traces.insert(ev.trace_id);
    services_per_partition[m->partition()].insert(ev.service);
  }
  // Nothing more should arrive.
  for (int i = 0; i < 5; ++i) EXPECT_EQ(consumer.poll(200), nullptr);
  consumer.close();

  EXPECT_EQ(got, kEvents);
  EXPECT_EQ(got_per_service, sent_per_service);
  EXPECT_EQ(got_traces, sent_traces);
  // Keying by service: each service lives in exactly one partition.
  std::map<std::string, int> partitions_of_service;
  for (const auto& [p, svcs] : services_per_partition)
    for (const auto& s : svcs) ++partitions_of_service[s];
  for (const auto& [s, n] : partitions_of_service) EXPECT_EQ(n, 1) << s << " spread over " << n << " partitions";
}

#include "chronostream/kafka/admin.hpp"

#include <array>
#include <chrono>
#include <memory>
#include <thread>

#include <fmt/format.h>
#include <librdkafka/rdkafka.h>

namespace chronostream::kafka {

bool ensure_topic(const std::string& brokers, const std::string& topic, int partitions, int replication,
                  std::string* error, int timeout_ms) {
  auto fail = [&](std::string msg) {
    if (error) *error = std::move(msg);
    return false;
  };
  std::array<char, 512> errstr{};
  rd_kafka_conf_t* conf = rd_kafka_conf_new();
  if (rd_kafka_conf_set(conf, "bootstrap.servers", brokers.c_str(), errstr.data(), errstr.size()) != RD_KAFKA_CONF_OK) {
    rd_kafka_conf_destroy(conf);
    return fail(errstr.data());
  }
  // rd_kafka_new takes ownership of conf on success.
  std::unique_ptr<rd_kafka_t, decltype(&rd_kafka_destroy)> rk(
      rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr.data(), errstr.size()), &rd_kafka_destroy);
  if (!rk) {
    rd_kafka_conf_destroy(conf);
    return fail(errstr.data());
  }
  std::unique_ptr<rd_kafka_NewTopic_t, decltype(&rd_kafka_NewTopic_destroy)> nt(
      rd_kafka_NewTopic_new(topic.c_str(), partitions, replication, errstr.data(), errstr.size()), &rd_kafka_NewTopic_destroy);
  if (!nt) return fail(errstr.data());

  std::unique_ptr<rd_kafka_queue_t, decltype(&rd_kafka_queue_destroy)> q(rd_kafka_queue_new(rk.get()), &rd_kafka_queue_destroy);
  std::unique_ptr<rd_kafka_AdminOptions_t, decltype(&rd_kafka_AdminOptions_destroy)> opts(
      rd_kafka_AdminOptions_new(rk.get(), RD_KAFKA_ADMIN_OP_CREATETOPICS), &rd_kafka_AdminOptions_destroy);
  rd_kafka_AdminOptions_set_operation_timeout(opts.get(), timeout_ms, errstr.data(), errstr.size());

  rd_kafka_NewTopic_t* topics[] = {nt.get()};
  rd_kafka_CreateTopics(rk.get(), topics, 1, opts.get(), q.get());

  std::unique_ptr<rd_kafka_event_t, decltype(&rd_kafka_event_destroy)> ev(rd_kafka_queue_poll(q.get(), timeout_ms + 2000),
                                                                           &rd_kafka_event_destroy);
  if (!ev) return fail("timed out waiting for CreateTopics result");
  if (rd_kafka_event_error(ev.get())) return fail(rd_kafka_event_error_string(ev.get()));
  const auto* res = rd_kafka_event_CreateTopics_result(ev.get());
  std::size_t n = 0;
  const auto** results = rd_kafka_CreateTopics_result_topics(res, &n);
  for (std::size_t i = 0; i < n; ++i) {
    const auto err = rd_kafka_topic_result_error(results[i]);
    if (err != RD_KAFKA_RESP_ERR_NO_ERROR && err != RD_KAFKA_RESP_ERR_TOPIC_ALREADY_EXISTS) {
      return fail(fmt::format("create {}: {}", topic, rd_kafka_topic_result_error_string(results[i])));
    }
  }

  // CreateTopics returns before every partition has a serving leader. Producing into that window
  // can drive librdkafka's idempotent producer into a fatal "Unable to reconstruct
  // MessageSet" state (reproduced in 3 of 12 runs on new topics). Wait until metadata shows
  // a leader for every partition. See docs/benchmarks.md, M6.
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  std::unique_ptr<rd_kafka_topic_t, decltype(&rd_kafka_topic_destroy)> rkt(rd_kafka_topic_new(rk.get(), topic.c_str(), nullptr),
                                                                           &rd_kafka_topic_destroy);
  while (std::chrono::steady_clock::now() < deadline) {
    const rd_kafka_metadata_t* md = nullptr;
    if (rd_kafka_metadata(rk.get(), 0, rkt.get(), &md, 2000) == RD_KAFKA_RESP_ERR_NO_ERROR && md) {
      bool ready = md->topic_cnt == 1 && md->topics[0].err == RD_KAFKA_RESP_ERR_NO_ERROR && md->topics[0].partition_cnt > 0;
      for (int p = 0; ready && p < md->topics[0].partition_cnt; ++p) {
        const auto& part = md->topics[0].partitions[p];
        ready = part.err == RD_KAFKA_RESP_ERR_NO_ERROR && part.leader >= 0;
      }
      const int partition_cnt = md->topic_cnt == 1 ? md->topics[0].partition_cnt : 0;
      rd_kafka_metadata_destroy(md);
      // Metadata can name a leader before that broker serves the partition, and produce
      // requests in that window fail with NOT_LEADER, which can trip a librdkafka 2.3
      // idempotent-producer bug (fatal "Unable to reconstruct MessageSet"). A ListOffsets
      // request goes through the same leadership check, so wait until every partition
      // answers one. Read-only: nothing is written to the topic.
      for (int p = 0; ready && p < partition_cnt; ++p) {
        std::int64_t low = 0, high = 0;
        ready = rd_kafka_query_watermark_offsets(rk.get(), topic.c_str(), p, &low, &high, 2000) == RD_KAFKA_RESP_ERR_NO_ERROR;
      }
      if (ready) return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  return fail(fmt::format("topic {} has partitions without a leader after {} ms", topic, timeout_ms));
}

}  // namespace chronostream::kafka

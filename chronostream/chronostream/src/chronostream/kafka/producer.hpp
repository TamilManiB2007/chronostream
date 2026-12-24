#pragma once

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>

#include <librdkafka/rdkafkacpp.h>

namespace chronostream::kafka {

struct ProducerOptions {
  std::string brokers = "localhost:9092";
  std::string client_id = "chronostream-producer";
  int linger_ms = 5;
  std::string compression = "lz4";
  std::map<std::string, std::string> extra;  // any other librdkafka setting
};

// Keyed producer with acks=all and idempotence (no duplicates from producer retries).
// produce() never drops a message: when the local queue is full it waits for in-flight
// deliveries (backpressure) and retries.
class Producer {
 public:
  explicit Producer(const ProducerOptions& opts);
  ~Producer();
  Producer(const Producer&) = delete;
  Producer& operator=(const Producer&) = delete;

  void produce(const std::string& topic, std::string_view key, std::string_view payload, std::int64_t ts_ms);
  // Fetches this producer's metadata for `topic` until every partition has a leader, so the
  // first messages are partitioned immediately instead of waiting in the unassigned queue.
  // Producing into that queue on a brand-new topic sometimes drove librdkafka 2.3's
  // idempotent producer into a fatal "Unable to reconstruct MessageSet" state. Returns false
  // on timeout.
  bool wait_for_topic(const std::string& topic, int timeout_ms);
  void poll(int timeout_ms);                // serve delivery reports
  bool flush(int timeout_ms);               // true if everything was delivered in time
  int queue_length() const;

  std::uint64_t produced() const noexcept { return produced_.load(std::memory_order_relaxed); }
  std::uint64_t delivered() const noexcept;
  std::uint64_t failed() const noexcept;
  std::uint64_t queue_full_waits() const noexcept { return queue_full_waits_.load(std::memory_order_relaxed); }

 private:
  class DeliveryCb;
  std::unique_ptr<DeliveryCb> dr_;
  std::unique_ptr<RdKafka::Producer> producer_;
  std::atomic<std::uint64_t> produced_{0};
  std::atomic<std::uint64_t> queue_full_waits_{0};
};

}  // namespace chronostream::kafka

#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include <librdkafka/rdkafkacpp.h>

namespace chronostream::kafka {

struct ConsumerOptions {
  std::string brokers = "localhost:9092";
  std::string group_id = "chronostream";
  std::string client_id = "chronostreamd";
  std::vector<std::string> topics = {"logs.raw"};
  std::map<std::string, std::string> extra;
};

// Called with the partitions being assigned, BEFORE they are assigned. The hook may set
// each partition's starting offset (TopicPartition::set_offset); M2 uses this to resume
// from offsets stored atomically with the data (ADR-001).
using AssignHook = std::function<void(std::vector<RdKafka::TopicPartition*>& partitions)>;
// Called with the partitions being taken away, BEFORE they are revoked.
using RevokeHook = std::function<void(const std::vector<RdKafka::TopicPartition*>& partitions)>;

// Consumer-group member. Auto-commit is off: progress is tracked by the storage layer.
class Consumer {
 public:
  explicit Consumer(const ConsumerOptions& opts, AssignHook on_assign = {}, RevokeHook on_revoke = {});
  ~Consumer();
  Consumer(const Consumer&) = delete;
  Consumer& operator=(const Consumer&) = delete;

  // Returns the next data message, or nullptr on timeout / non-data events
  // (partition EOF, transient broker errors, which are counted and logged).
  std::unique_ptr<RdKafka::Message> poll(int timeout_ms);

  // Messages in Kafka not yet consumed, summed over assigned partitions, using the high
  // watermarks librdkafka caches from fetch responses (no network round trip). An empty
  // partition counts as lag 0; a partition whose watermark is not known yet, or that has
  // data but no position yet, is counted in `unknown`.
  struct Lag {
    std::size_t partitions = 0;
    std::size_t unknown = 0;
    std::int64_t messages = 0;
  };
  Lag lag() const;

  // Leave the group cleanly so partitions are reassigned immediately.
  void close();

  // Report progress to Kafka asynchronously (next offset per partition). Informational only:
  // it lets standard tools show consumer lag. Recovery always uses offsets from storage.
  void commit_async(const std::string& topic, const std::map<std::int32_t, std::int64_t>& next_offsets);
  // Blocks until Kafka has the offsets. Used on revoke, so the next owner of a partition
  // starts exactly where this node stopped (graceful handoff, ADR-002).
  bool commit_sync(const std::string& topic, const std::map<std::int32_t, std::int64_t>& next_offsets);

  std::uint64_t errors() const noexcept { return errors_.load(std::memory_order_relaxed); }
  std::uint64_t rebalances() const noexcept;

 private:
  class RebalanceCb;
  std::unique_ptr<RebalanceCb> rebalance_;
  std::unique_ptr<RdKafka::KafkaConsumer> consumer_;
  std::atomic<std::uint64_t> errors_{0};
  bool closed_ = false;
};

}  // namespace chronostream::kafka

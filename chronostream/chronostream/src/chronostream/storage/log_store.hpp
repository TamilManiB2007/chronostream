#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "chronostream/event.hpp"
#include "chronostream/storage/keys.hpp"
#include "chronostream/metrics/detector.hpp"
#include "chronostream/metrics/window.hpp"

namespace rocksdb {
class DB;
class ColumnFamilyHandle;
}  // namespace rocksdb

namespace chronostream::storage {

struct StoreOptions {
  std::string path;
  bool read_only = false;
  // true: fsync the WAL on every commit (survives power loss). false: survives process
  // crashes only. See docs/concepts/m2-storage.md section 5.
  bool sync = false;
  // Records whose event time is older than now - retention_ms are dropped during
  // compaction. 0 disables retention.
  std::int64_t retention_ms = 7LL * 24 * 3600 * 1000;
  // Closed metric windows are tiny and kept longer than raw logs. 0 disables retention.
  std::int64_t metrics_retention_ms = 30LL * 24 * 3600 * 1000;
  std::size_t block_cache_bytes = 256ull << 20;
  std::size_t write_buffer_bytes = 64ull << 20;
};

// Everything one commit persists atomically: Kafka messages, how far each partition has been
// consumed (messages that failed to parse still advance the offset), metric windows that
// closed, and each changed partition's aggregator checkpoint. See ADR-001 and ADR-004.
class WriteSet {
 public:
  void add(const std::string& topic, std::int32_t partition, std::int64_t offset, const LogEvent& event);
  void skip(const std::string& topic, std::int32_t partition, std::int64_t offset);  // unparseable message
  void add_window(metrics::WindowMetrics w);
  void set_state(const std::string& topic, std::int32_t partition, std::string checkpoint);
  // Stored in `alerts` for queries and in `outbox` for delivery to Kafka (ADR-005).
  void add_alert(const metrics::Alert& a);
  bool empty() const noexcept {
    return next_offsets_.empty() && windows_.empty() && states_.empty() && alerts_.empty();
  }
  std::size_t alerts() const noexcept { return alerts_.size(); }
  std::size_t records() const noexcept { return records_.size(); }
  std::size_t windows() const noexcept { return windows_.size(); }
  void clear();

 private:
  friend class LogStore;
  struct Record {
    std::int32_t partition;
    std::int64_t offset;
    LogEvent event;
  };
  std::vector<Record> records_;
  std::map<std::pair<std::string, std::int32_t>, std::int64_t> next_offsets_;
  std::vector<metrics::WindowMetrics> windows_;
  std::map<std::pair<std::string, std::int32_t>, std::string> states_;
  std::vector<metrics::Alert> alerts_;
};

// An alert waiting to be published. `key` is passed back to LogStore::remove_outbox.
struct OutboxEntry {
  std::string key;
  std::string service;
  std::string json;
};

struct StoredRecord {
  std::int32_t partition = 0;
  std::int64_t offset = 0;
  LogEvent event;
};

struct ScanRequest {
  std::string service;
  std::int64_t from_ms = 0;  // inclusive
  std::int64_t to_ms = 0;    // exclusive
  std::size_t limit = 1000;
  std::string cursor;  // from a previous ScanResult; empty for the first page
};

struct ScanResult {
  std::vector<StoredRecord> records;
  std::string next_cursor;  // empty when there are no more records
};

// Durable log storage on RocksDB. Column families:
//   logs    : 24-byte key (see keys.hpp) -> binary value (see value_codec.hpp)
//   offsets : topic|partition -> next offset to consume (big-endian i64)
//   meta    : "svc/<name>" -> service id (big-endian u32)
//   metrics : service id | window start -> WindowMetrics value (see metrics/window.hpp)
//   state   : topic|partition -> pipeline checkpoint (see metrics/pipeline.hpp)
//   alerts  : decided_ms (i64 BE) | alert id | state -> alert JSON
//   outbox  : same key as alerts -> alert JSON, deleted once Kafka has acknowledged it
//
// Thread safety: one writer thread calls commit(); any number of threads may scan.
class LogStore {
 public:
  static std::unique_ptr<LogStore> open(const StoreOptions& opts);  // throws std::runtime_error
  ~LogStore();
  LogStore(const LogStore&) = delete;
  LogStore& operator=(const LogStore&) = delete;

  // Writes records, new service ids, next offsets, closed windows and checkpoints in one
  // atomic batch.
  void commit(const WriteSet& ws);

  // Aggregator checkpoint stored with the partition's offset, if any.
  std::optional<std::string> load_state(const std::string& topic, std::int32_t partition) const;

  // Alerts decided in [from_ms, to_ms), oldest first.
  std::vector<metrics::Alert> scan_alerts(std::int64_t from_ms, std::int64_t to_ms, std::size_t limit = 10'000) const;

  // Alerts committed but not yet acknowledged by Kafka, oldest first.
  std::vector<OutboxEntry> outbox(std::size_t limit = 10'000) const;
  void remove_outbox(const std::vector<std::string>& keys);

  // Closed windows of one service with from_ms <= start < to_ms, ascending.
  std::vector<metrics::WindowMetrics> scan_metrics(const std::string& service, std::int64_t from_ms,
                                                   std::int64_t to_ms, std::size_t limit = 100'000) const;

  // Next offset to consume for a partition, or nullopt if nothing was stored for it yet.
  std::optional<std::int64_t> next_offset(const std::string& topic, std::int32_t partition) const;
  std::map<std::int32_t, std::int64_t> next_offsets(const std::string& topic) const;

  ScanResult scan(const ScanRequest& req) const;  // throws std::invalid_argument on a bad cursor
  std::vector<std::string> services() const;

  // Visits every stored record in key order (tests, tooling). Stops if fn returns false.
  void for_each(const std::function<bool(const StoredRecord&)>& fn) const;

  // Bulk variant without per-record allocation: the key is decoded, the value is raw bytes
  // (decode with decode_value_view). The views are valid only during the call.
  void for_each_raw(const std::function<bool(const LogKeyParts&, std::string_view value)>& fn) const;

  // Same, for one service's key range only (so a bulk load can scan services in parallel).
  void for_each_raw(const std::string& service, std::int64_t from_ms, std::int64_t to_ms,
                    const std::function<bool(const LogKeyParts&, std::string_view value)>& fn) const;

  // Event times of a service's first and last stored record.
  std::optional<std::pair<std::int64_t, std::int64_t>> time_extent(const std::string& service) const;

  // Name of a service id from a log key ("#<id>" if unknown).
  std::string service_name(std::uint32_t id) const;

  // Forces a full compaction (applies retention now). Tests and maintenance only.
  void compact();
  std::string property(const std::string& name) const;  // e.g. "rocksdb.estimate-num-keys"

  const StoreOptions& options() const noexcept { return opts_; }

 private:
  explicit LogStore(StoreOptions opts);
  std::optional<std::uint32_t> lookup_service(const std::string& name) const;

  StoreOptions opts_;
  std::unique_ptr<rocksdb::DB> db_;
  std::vector<rocksdb::ColumnFamilyHandle*> handles_;  // default, logs, offsets, meta, metrics, state, alerts, outbox
  rocksdb::ColumnFamilyHandle* logs_ = nullptr;
  rocksdb::ColumnFamilyHandle* offsets_ = nullptr;
  rocksdb::ColumnFamilyHandle* meta_ = nullptr;
  rocksdb::ColumnFamilyHandle* metrics_ = nullptr;
  rocksdb::ColumnFamilyHandle* state_ = nullptr;
  rocksdb::ColumnFamilyHandle* alerts_ = nullptr;
  rocksdb::ColumnFamilyHandle* outbox_ = nullptr;

  mutable std::shared_mutex dict_mu_;
  std::unordered_map<std::string, std::uint32_t> service_ids_;
  std::unordered_map<std::uint32_t, std::string> service_names_;
  std::uint32_t next_service_id_ = 1;

  struct Internals;
  std::unique_ptr<Internals> internals_;
};

}  // namespace chronostream::storage

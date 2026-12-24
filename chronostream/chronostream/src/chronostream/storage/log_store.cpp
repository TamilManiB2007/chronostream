#include "chronostream/storage/log_store.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <mutex>
#include <stdexcept>

#include <fmt/format.h>
#include <rocksdb/cache.h>
#include <rocksdb/compaction_filter.h>
#include <rocksdb/db.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/options.h>
#include <rocksdb/slice_transform.h>
#include <rocksdb/table.h>
#include <rocksdb/write_batch.h>

#include "chronostream/storage/keys.hpp"
#include "chronostream/storage/value_codec.hpp"

namespace chronostream::storage {

namespace {

constexpr const char* kLogsCf = "logs";
constexpr const char* kOffsetsCf = "offsets";
constexpr const char* kMetaCf = "meta";
constexpr const char* kMetricsCf = "metrics";
constexpr const char* kStateCf = "state";
constexpr const char* kAlertsCf = "alerts";
constexpr const char* kOutboxCf = "outbox";

std::string alert_key(const metrics::Alert& a) {
  std::string k(8, '\0');
  put_be64(k.data(), static_cast<std::uint64_t>(std::max<std::int64_t>(0, a.decided_ms)));
  k += a.id();
  k += a.state == metrics::Alert::State::kFiring ? "/firing" : "/resolved";
  return k;
}
constexpr std::string_view kServicePrefix = "svc/";

void check(const rocksdb::Status& s, std::string_view what) {
  if (!s.ok()) throw std::runtime_error(fmt::format("rocksdb {}: {}", what, s.ToString()));
}

std::string_view sv(const rocksdb::Slice& s) { return {s.data(), s.size()}; }

// Drops log records whose event time is older than the retention window while compaction
// rewrites them anyway, so expiring data costs no extra I/O.
// Both logs and metrics keys carry the timestamp at bytes [4, 12).
class RetentionFilter : public rocksdb::CompactionFilter {
 public:
  RetentionFilter(std::int64_t retention_ms, std::size_t key_size) : retention_ms_(retention_ms), key_size_(key_size) {}

  bool Filter(int /*level*/, const rocksdb::Slice& key, const rocksdb::Slice& /*value*/, std::string* /*new_value*/,
              bool* /*value_changed*/) const override {
    if (retention_ms_ <= 0) return false;
    const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count();
    if (key.size() != key_size_) return false;
    const auto ts = static_cast<std::int64_t>(get_be64(key.data() + 4));
    return ts >= 0 && ts < now_ms - retention_ms_;
  }
  const char* Name() const override { return "chronostream.RetentionFilter"; }

 private:
  std::int64_t retention_ms_;
  std::size_t key_size_;
};

}  // namespace

struct LogStore::Internals {
  std::shared_ptr<rocksdb::Cache> cache;
  std::unique_ptr<RetentionFilter> retention;
  std::unique_ptr<RetentionFilter> metrics_retention;
};

// --------------------------------------------------------------------------------- WriteSet

void WriteSet::add(const std::string& topic, std::int32_t partition, std::int64_t offset, const LogEvent& event) {
  records_.push_back({partition, offset, event});
  skip(topic, partition, offset);
}

void WriteSet::skip(const std::string& topic, std::int32_t partition, std::int64_t offset) {
  auto& next = next_offsets_[{topic, partition}];
  next = std::max(next, offset + 1);
}

void WriteSet::add_window(metrics::WindowMetrics w) { windows_.push_back(std::move(w)); }

void WriteSet::set_state(const std::string& topic, std::int32_t partition, std::string checkpoint) {
  states_[{topic, partition}] = std::move(checkpoint);
}

void WriteSet::add_alert(const metrics::Alert& a) { alerts_.push_back(a); }

void WriteSet::clear() {
  alerts_.clear();
  records_.clear();
  next_offsets_.clear();
  windows_.clear();
  states_.clear();
}

// --------------------------------------------------------------------------------- LogStore

LogStore::LogStore(StoreOptions opts) : opts_(std::move(opts)), internals_(std::make_unique<Internals>()) {}

LogStore::~LogStore() {
  if (!db_) return;
  for (auto* h : handles_) db_->DestroyColumnFamilyHandle(h);
  db_->Close();
}

std::unique_ptr<LogStore> LogStore::open(const StoreOptions& opts) {
  if (opts.path.empty()) throw std::invalid_argument("StoreOptions.path is required");
  std::unique_ptr<LogStore> store(new LogStore(opts));
  auto& in = *store->internals_;

  rocksdb::DBOptions db_opts;
  db_opts.create_if_missing = true;
  db_opts.create_missing_column_families = true;
  db_opts.IncreaseParallelism(4);  // background flush/compaction threads
  db_opts.max_total_wal_size = 512ull << 20;

  // Logs: prefix Bloom filters on the 4-byte service id, LZ4 for hot levels, ZSTD for the
  // bottom level where most data lives and is rarely rewritten.
  in.cache = rocksdb::NewLRUCache(opts.block_cache_bytes);
  rocksdb::BlockBasedTableOptions table;
  table.block_cache = in.cache;
  table.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10));
  table.whole_key_filtering = false;  // we scan ranges; we never point-look-up a full log key
  table.cache_index_and_filter_blocks = true;
  table.format_version = 5;

  rocksdb::ColumnFamilyOptions logs_opts;
  logs_opts.OptimizeLevelStyleCompaction(opts.write_buffer_bytes * 4);
  logs_opts.write_buffer_size = opts.write_buffer_bytes;
  logs_opts.prefix_extractor.reset(rocksdb::NewFixedPrefixTransform(kServicePrefixSize));
  logs_opts.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table));
  logs_opts.compression = rocksdb::kLZ4Compression;
  logs_opts.bottommost_compression = rocksdb::kZSTD;
  logs_opts.level_compaction_dynamic_level_bytes = true;
  in.retention = std::make_unique<RetentionFilter>(opts.retention_ms, kLogKeySize);
  logs_opts.compaction_filter = in.retention.get();

  rocksdb::ColumnFamilyOptions small_opts;  // offsets and meta: tiny, point lookups
  small_opts.write_buffer_size = 4ull << 20;

  rocksdb::ColumnFamilyOptions metrics_opts;  // ~6 services x 86,400 windows/day, a few hundred bytes each
  metrics_opts.write_buffer_size = 16ull << 20;
  metrics_opts.compression = rocksdb::kLZ4Compression;
  in.metrics_retention = std::make_unique<RetentionFilter>(opts.metrics_retention_ms, kMetricsKeySize);
  metrics_opts.compaction_filter = in.metrics_retention.get();

  std::vector<rocksdb::ColumnFamilyDescriptor> cfs = {
      {rocksdb::kDefaultColumnFamilyName, small_opts},
      {kLogsCf, logs_opts},
      {kOffsetsCf, small_opts},
      {kMetaCf, small_opts},
      {kMetricsCf, metrics_opts},
      {kStateCf, small_opts},
      {kAlertsCf, small_opts},
      {kOutboxCf, small_opts},
  };

  rocksdb::DB* raw = nullptr;
  if (opts.read_only) {
    check(rocksdb::DB::OpenForReadOnly(db_opts, opts.path, cfs, &store->handles_, &raw), "open read-only");
  } else {
    std::filesystem::create_directories(opts.path);
    check(rocksdb::DB::Open(db_opts, opts.path, cfs, &store->handles_, &raw), "open");
  }
  store->db_.reset(raw);
  store->logs_ = store->handles_[1];
  store->offsets_ = store->handles_[2];
  store->meta_ = store->handles_[3];
  store->metrics_ = store->handles_[4];
  store->state_ = store->handles_[5];
  store->alerts_ = store->handles_[6];
  store->outbox_ = store->handles_[7];

  // Load the service dictionary.
  std::unique_ptr<rocksdb::Iterator> it(store->db_->NewIterator(rocksdb::ReadOptions(), store->meta_));
  for (it->Seek(rocksdb::Slice(kServicePrefix.data(), kServicePrefix.size())); it->Valid(); it->Next()) {
    const auto key = sv(it->key());
    if (!key.starts_with(kServicePrefix)) break;
    if (it->value().size() != 4) throw std::runtime_error("corrupt service dictionary entry");
    const auto id = get_be32(it->value().data());
    std::string name(key.substr(kServicePrefix.size()));
    store->service_ids_[name] = id;
    store->service_names_[id] = std::move(name);
    store->next_service_id_ = std::max(store->next_service_id_, id + 1);
  }
  check(it->status(), "load services");
  return store;
}

std::optional<std::uint32_t> LogStore::lookup_service(const std::string& name) const {
  std::shared_lock lock(dict_mu_);
  if (auto it = service_ids_.find(name); it != service_ids_.end()) return it->second;
  return std::nullopt;
}

std::string LogStore::service_name(std::uint32_t id) const {
  std::shared_lock lock(dict_mu_);
  if (auto it = service_names_.find(id); it != service_names_.end()) return it->second;
  return fmt::format("#{}", id);
}

std::vector<std::string> LogStore::services() const {
  std::shared_lock lock(dict_mu_);
  std::vector<std::string> out;
  out.reserve(service_ids_.size());
  for (const auto& [name, id] : service_ids_) out.push_back(name);
  std::sort(out.begin(), out.end());
  return out;
}

void LogStore::commit(const WriteSet& ws) {
  if (opts_.read_only) throw std::logic_error("store is read-only");
  if (ws.empty()) return;
  rocksdb::WriteBatch batch;

  // New service ids are assigned here and written in the same batch as the records that use
  // them; they are published to readers only after the batch is durable.
  std::vector<std::pair<std::string, std::uint32_t>> new_services;
  std::uint32_t next_id = next_service_id_;
  auto id_for = [&](const std::string& name) -> std::uint32_t {
    if (auto id = lookup_service(name)) return *id;
    for (const auto& [n, id] : new_services)
      if (n == name) return id;
    const std::uint32_t id = next_id++;
    new_services.emplace_back(name, id);
    char v[4];
    put_be32(v, id);
    const std::string key = std::string(kServicePrefix) + name;
    check(batch.Put(meta_, key, rocksdb::Slice(v, 4)), "batch put service");
    return id;
  };

  std::string value;
  for (const auto& r : ws.records_) {
    const auto key = encode_log_key({id_for(r.event.service), r.event.ts_ms, r.partition, r.offset});
    value.clear();
    encode_value(r.event, value);
    check(batch.Put(logs_, rocksdb::Slice(key.data(), key.size()), value), "batch put log");
  }
  for (const auto& w : ws.windows_) {
    const auto key = encode_metrics_key(id_for(w.service), w.start_ms);
    value.clear();
    w.encode_value(value);
    check(batch.Put(metrics_, rocksdb::Slice(key.data(), key.size()), value), "batch put window");
  }
  for (const auto& a : ws.alerts_) {
    const auto key = alert_key(a);
    const auto json = a.to_json();
    check(batch.Put(alerts_, key, json), "batch put alert");
    check(batch.Put(outbox_, key, json), "batch put outbox");
  }
  for (const auto& [tp, checkpoint] : ws.states_) {
    check(batch.Put(state_, encode_offset_key(tp.first, tp.second), checkpoint), "batch put state");
  }
  for (const auto& [tp, next] : ws.next_offsets_) {
    char v[8];
    put_be64(v, static_cast<std::uint64_t>(next));
    check(batch.Put(offsets_, encode_offset_key(tp.first, tp.second), rocksdb::Slice(v, 8)), "batch put offset");
  }

  rocksdb::WriteOptions wo;
  wo.sync = opts_.sync;
  check(db_->Write(wo, &batch), "write batch");

  if (!new_services.empty()) {
    std::unique_lock lock(dict_mu_);
    for (const auto& [name, id] : new_services) {
      service_ids_[name] = id;
      service_names_[id] = name;
    }
    next_service_id_ = next_id;
  }
}

std::optional<std::int64_t> LogStore::next_offset(const std::string& topic, std::int32_t partition) const {
  std::string v;
  const auto s = db_->Get(rocksdb::ReadOptions(), offsets_, encode_offset_key(topic, partition), &v);
  if (s.IsNotFound()) return std::nullopt;
  check(s, "get offset");
  if (v.size() != 8) throw std::runtime_error("corrupt offset entry");
  return static_cast<std::int64_t>(get_be64(v.data()));
}

std::optional<std::string> LogStore::load_state(const std::string& topic, std::int32_t partition) const {
  std::string v;
  const auto s = db_->Get(rocksdb::ReadOptions(), state_, encode_offset_key(topic, partition), &v);
  if (s.IsNotFound()) return std::nullopt;
  check(s, "get state");
  return v;
}

std::vector<metrics::Alert> LogStore::scan_alerts(std::int64_t from_ms, std::int64_t to_ms, std::size_t limit) const {
  std::vector<metrics::Alert> out;
  if (to_ms <= from_ms) return out;
  char lo[8], hi[8];
  put_be64(lo, static_cast<std::uint64_t>(std::max<std::int64_t>(0, from_ms)));
  put_be64(hi, static_cast<std::uint64_t>(std::max<std::int64_t>(0, to_ms)));
  const rocksdb::Slice upper(hi, 8);
  rocksdb::ReadOptions ro;
  ro.iterate_upper_bound = &upper;
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(ro, alerts_));
  for (it->Seek(rocksdb::Slice(lo, 8)); it->Valid() && out.size() < limit; it->Next()) {
    auto a = metrics::Alert::from_json(sv(it->value()));
    if (!a) throw std::runtime_error("corrupt alert");
    out.push_back(std::move(*a));
  }
  check(it->status(), "scan alerts");
  return out;
}

std::vector<OutboxEntry> LogStore::outbox(std::size_t limit) const {
  std::vector<OutboxEntry> out;
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions(), outbox_));
  for (it->SeekToFirst(); it->Valid() && out.size() < limit; it->Next()) {
    auto a = metrics::Alert::from_json(sv(it->value()));
    if (!a) throw std::runtime_error("corrupt outbox entry");
    out.push_back({std::string(sv(it->key())), a->service, std::string(sv(it->value()))});
  }
  check(it->status(), "scan outbox");
  return out;
}

void LogStore::remove_outbox(const std::vector<std::string>& keys) {
  if (keys.empty()) return;
  rocksdb::WriteBatch batch;
  for (const auto& k : keys) check(batch.Delete(outbox_, k), "batch delete outbox");
  rocksdb::WriteOptions wo;
  wo.sync = opts_.sync;
  check(db_->Write(wo, &batch), "write outbox delete");
}

std::vector<metrics::WindowMetrics> LogStore::scan_metrics(const std::string& service, std::int64_t from_ms,
                                                           std::int64_t to_ms, std::size_t limit) const {
  std::vector<metrics::WindowMetrics> out;
  const auto sid = lookup_service(service);
  if (!sid || to_ms <= from_ms || limit == 0) return out;
  const auto lower = encode_metrics_key(*sid, std::max<std::int64_t>(0, from_ms));
  const auto upper = encode_metrics_key(*sid, std::max<std::int64_t>(0, to_ms));
  const rocksdb::Slice upper_slice(upper.data(), upper.size());
  rocksdb::ReadOptions ro;
  ro.iterate_upper_bound = &upper_slice;
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(ro, metrics_));
  for (it->Seek(rocksdb::Slice(lower.data(), lower.size())); it->Valid() && out.size() < limit; it->Next()) {
    if (it->key().size() != kMetricsKeySize) throw std::runtime_error("corrupt metrics key");
    metrics::WindowMetrics w;
    w.service = service;
    w.start_ms = static_cast<std::int64_t>(get_be64(it->key().data() + 4));
    std::string_view v = sv(it->value());
    if (!metrics::WindowMetrics::decode_value(v, w) || !v.empty()) throw std::runtime_error("corrupt metrics value");
    out.push_back(std::move(w));
  }
  check(it->status(), "scan metrics");
  return out;
}

std::map<std::int32_t, std::int64_t> LogStore::next_offsets(const std::string& topic) const {
  std::map<std::int32_t, std::int64_t> out;
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions(), offsets_));
  std::string t;
  std::int32_t p = 0;
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    if (decode_offset_key(sv(it->key()), t, p) && t == topic && it->value().size() == 8) {
      out[p] = static_cast<std::int64_t>(get_be64(it->value().data()));
    }
  }
  check(it->status(), "scan offsets");
  return out;
}

ScanResult LogStore::scan(const ScanRequest& req) const {
  ScanResult result;
  if (req.limit == 0 || req.to_ms <= req.from_ms) return result;
  const auto sid = lookup_service(req.service);
  if (!sid) return result;

  const auto lower = log_key_lower_bound(*sid, req.from_ms);
  const auto upper = log_key_lower_bound(*sid, req.to_ms);
  std::string start(lower.data(), lower.size());
  if (!req.cursor.empty()) {
    auto raw = from_hex(req.cursor);
    if (!raw || raw->size() != kLogKeySize || raw->compare(0, kServicePrefixSize, start, 0, kServicePrefixSize) != 0) {
      throw std::invalid_argument("invalid cursor");
    }
    start = std::move(*raw);
    start.push_back('\0');  // the smallest key strictly after the cursor
  }

  const rocksdb::Slice upper_slice(upper.data(), upper.size());
  rocksdb::ReadOptions ro;
  ro.iterate_upper_bound = &upper_slice;
  ro.prefix_same_as_start = true;
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(ro, logs_));

  const std::string name = req.service;
  std::string last_key;
  for (it->Seek(start); it->Valid(); it->Next()) {
    if (result.records.size() == req.limit) {
      result.next_cursor = to_hex(last_key);
      break;
    }
    const auto k = decode_log_key(sv(it->key()));
    if (!k) throw std::runtime_error("corrupt log key");
    StoredRecord r;
    r.partition = k->partition;
    r.offset = k->offset;
    r.event.service = name;
    r.event.ts_ms = k->ts_ms;
    if (!decode_value(sv(it->value()), r.event)) throw std::runtime_error("corrupt log value");
    result.records.push_back(std::move(r));
    last_key.assign(it->key().data(), it->key().size());
  }
  check(it->status(), "scan");
  return result;
}

void LogStore::for_each(const std::function<bool(const StoredRecord&)>& fn) const {
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions(), logs_));
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    const auto k = decode_log_key(sv(it->key()));
    if (!k) throw std::runtime_error("corrupt log key");
    StoredRecord r;
    r.partition = k->partition;
    r.offset = k->offset;
    r.event.service = service_name(k->service_id);
    r.event.ts_ms = k->ts_ms;
    if (!decode_value(sv(it->value()), r.event)) throw std::runtime_error("corrupt log value");
    if (!fn(r)) return;
  }
  check(it->status(), "for_each");
}

void LogStore::for_each_raw(const std::function<bool(const LogKeyParts&, std::string_view)>& fn) const {
  rocksdb::ReadOptions ro;
  ro.readahead_size = 4u << 20;  // sequential bulk scan
  ro.fill_cache = false;         // don't evict the hot working set of a live node
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(ro, logs_));
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    const auto k = decode_log_key(sv(it->key()));
    if (!k) throw std::runtime_error("corrupt log key");
    if (!fn(*k, sv(it->value()))) return;
  }
  check(it->status(), "for_each_raw");
}

void LogStore::for_each_raw(const std::string& service, std::int64_t from_ms, std::int64_t to_ms,
                            const std::function<bool(const LogKeyParts&, std::string_view)>& fn) const {
  const auto sid = lookup_service(service);
  if (!sid || to_ms <= from_ms) return;
  const auto lower = log_key_lower_bound(*sid, from_ms);
  const auto upper = log_key_lower_bound(*sid, to_ms);
  const rocksdb::Slice upper_slice(upper.data(), upper.size());
  rocksdb::ReadOptions ro;
  ro.iterate_upper_bound = &upper_slice;
  ro.prefix_same_as_start = true;
  ro.readahead_size = 4u << 20;
  ro.fill_cache = false;
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(ro, logs_));
  for (it->Seek(rocksdb::Slice(lower.data(), lower.size())); it->Valid(); it->Next()) {
    const auto k = decode_log_key(sv(it->key()));
    if (!k) throw std::runtime_error("corrupt log key");
    if (!fn(*k, sv(it->value()))) return;
  }
  check(it->status(), "for_each_raw(service)");
}

std::optional<std::pair<std::int64_t, std::int64_t>> LogStore::time_extent(const std::string& service) const {
  const auto sid = lookup_service(service);
  if (!sid) return std::nullopt;
  const auto lower = log_key_lower_bound(*sid, 0);
  char next_prefix[kServicePrefixSize];
  put_be32(next_prefix, *sid + 1);
  rocksdb::ReadOptions ro;
  ro.total_order_seek = true;  // SeekForPrev across the prefix boundary
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(ro, logs_));
  it->Seek(rocksdb::Slice(lower.data(), lower.size()));
  if (!it->Valid() || it->key().size() != kLogKeySize || get_be32(it->key().data()) != *sid) return std::nullopt;
  const std::int64_t first = log_key_ts(sv(it->key()));
  it->SeekForPrev(rocksdb::Slice(next_prefix, kServicePrefixSize));
  if (!it->Valid() || it->key().size() != kLogKeySize || get_be32(it->key().data()) != *sid) return std::nullopt;
  const std::int64_t last = log_key_ts(sv(it->key()));
  check(it->status(), "time_extent");
  return std::make_pair(first, last);
}

void LogStore::compact() {
  rocksdb::CompactRangeOptions o;
  o.bottommost_level_compaction = rocksdb::BottommostLevelCompaction::kForce;
  check(db_->CompactRange(o, logs_, nullptr, nullptr), "compact");
  check(db_->CompactRange(o, metrics_, nullptr, nullptr), "compact metrics");
}

std::string LogStore::property(const std::string& name) const {
  std::string v;
  db_->GetProperty(logs_, name, &v);
  return v;
}

}  // namespace chronostream::storage

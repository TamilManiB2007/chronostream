#include "chronostream/kafka/consumer.hpp"

#include <algorithm>
#include <stdexcept>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <spdlog/spdlog.h>

namespace chronostream::kafka {

namespace {
void set(RdKafka::Conf& conf, const std::string& k, const std::string& v) {
  std::string err;
  if (conf.set(k, v, err) != RdKafka::Conf::CONF_OK) throw std::invalid_argument(fmt::format("kafka config {}={}: {}", k, v, err));
}

std::string describe(const std::vector<RdKafka::TopicPartition*>& parts) {
  std::vector<std::string> s;
  s.reserve(parts.size());
  for (const auto* p : parts) s.push_back(fmt::format("{}[{}]", p->topic(), p->partition()));
  return fmt::format("{}", fmt::join(s, " "));
}
}  // namespace

class Consumer::RebalanceCb : public RdKafka::RebalanceCb {
 public:
  RebalanceCb(AssignHook a, RevokeHook r) : on_assign_(std::move(a)), on_revoke_(std::move(r)) {}

  void rebalance_cb(RdKafka::KafkaConsumer* consumer, RdKafka::ErrorCode err,
                    std::vector<RdKafka::TopicPartition*>& partitions) override {
    rebalances.fetch_add(1, std::memory_order_relaxed);
    if (err == RdKafka::ERR__ASSIGN_PARTITIONS) {
      if (on_assign_) on_assign_(partitions);
      spdlog::info("assigned: {}", describe(partitions));
      consumer->assign(partitions);
    } else {
      spdlog::info("revoked: {}", describe(partitions));
      if (on_revoke_) on_revoke_(partitions);
      consumer->unassign();
    }
  }
  std::atomic<std::uint64_t> rebalances{0};

 private:
  AssignHook on_assign_;
  RevokeHook on_revoke_;
};

Consumer::Consumer(const ConsumerOptions& opts, AssignHook on_assign, RevokeHook on_revoke)
    : rebalance_(std::make_unique<RebalanceCb>(std::move(on_assign), std::move(on_revoke))) {
  std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  set(*conf, "bootstrap.servers", opts.brokers);
  set(*conf, "group.id", opts.group_id);
  set(*conf, "client.id", opts.client_id);
  set(*conf, "enable.auto.commit", "false");      // storage owns progress (ADR-001)
  set(*conf, "enable.auto.offset.store", "false");
  set(*conf, "auto.offset.reset", "earliest");    // a new group starts from the beginning
  set(*conf, "enable.partition.eof", "false");
  for (const auto& [k, v] : opts.extra) set(*conf, k, v);
  std::string err;
  if (conf->set("rebalance_cb", rebalance_.get(), err) != RdKafka::Conf::CONF_OK) throw std::runtime_error(err);
  consumer_.reset(RdKafka::KafkaConsumer::create(conf.get(), err));
  if (!consumer_) throw std::runtime_error(fmt::format("cannot create consumer: {}", err));
  if (auto rc = consumer_->subscribe(opts.topics); rc != RdKafka::ERR_NO_ERROR) {
    throw std::runtime_error(fmt::format("subscribe failed: {}", RdKafka::err2str(rc)));
  }
}

Consumer::~Consumer() { close(); }

std::unique_ptr<RdKafka::Message> Consumer::poll(int timeout_ms) {
  std::unique_ptr<RdKafka::Message> m(consumer_->consume(timeout_ms));
  if (!m) return nullptr;
  switch (m->err()) {
    case RdKafka::ERR_NO_ERROR: return m;
    case RdKafka::ERR__TIMED_OUT:
    case RdKafka::ERR__PARTITION_EOF: return nullptr;
    default:
      if (errors_.fetch_add(1, std::memory_order_relaxed) < 20) spdlog::warn("consumer: {}", m->errstr());
      return nullptr;
  }
}

void Consumer::close() {
  if (closed_ || !consumer_) return;
  // close() runs the final revoke callback, which must still be able to commit offsets
  // (graceful handoff). Only mark closed afterwards: setting the flag first silently
  // skipped the last commit of every shutdown.
  consumer_->close();
  closed_ = true;
}

void Consumer::commit_async(const std::string& topic, const std::map<std::int32_t, std::int64_t>& next_offsets) {
  if (closed_ || next_offsets.empty()) return;
  std::vector<RdKafka::TopicPartition*> parts;
  parts.reserve(next_offsets.size());
  for (const auto& [p, off] : next_offsets) parts.push_back(RdKafka::TopicPartition::create(topic, p, off));
  consumer_->commitAsync(parts);
  RdKafka::TopicPartition::destroy(parts);
}

bool Consumer::commit_sync(const std::string& topic, const std::map<std::int32_t, std::int64_t>& next_offsets) {
  if (closed_ || next_offsets.empty()) return true;
  std::vector<RdKafka::TopicPartition*> parts;
  parts.reserve(next_offsets.size());
  for (const auto& [p, off] : next_offsets) parts.push_back(RdKafka::TopicPartition::create(topic, p, off));
  const auto rc = consumer_->commitSync(parts);
  bool ok = rc == RdKafka::ERR_NO_ERROR;
  for (auto* tp : parts) ok = ok && tp->err() == RdKafka::ERR_NO_ERROR;
  RdKafka::TopicPartition::destroy(parts);
  return ok;
}

std::uint64_t Consumer::rebalances() const noexcept { return rebalance_->rebalances.load(std::memory_order_relaxed); }

Consumer::Lag Consumer::lag() const {
  Lag out;
  std::vector<RdKafka::TopicPartition*> parts;
  if (consumer_->assignment(parts) != RdKafka::ERR_NO_ERROR) return out;
  consumer_->position(parts);
  for (auto* tp : parts) {
    ++out.partitions;
    std::int64_t low = 0, high = 0;
    const auto rc = consumer_->get_watermark_offsets(tp->topic(), tp->partition(), &low, &high);
    const std::int64_t pos = tp->offset();
    if (rc != RdKafka::ERR_NO_ERROR || high < 0) {
      ++out.unknown;
    } else if (pos >= 0) {
      out.messages += std::max<std::int64_t>(0, high - pos);
    } else if (high == low) {
      // Never fetched a message because there is none: an empty partition has no position,
      // but its lag is known and zero. (Found live: with 6 services on 6 partitions, three
      // partitions are empty and readiness stayed "lag not known" forever.)
    } else {
      ++out.unknown;  // has data, not consumed yet
    }
  }
  RdKafka::TopicPartition::destroy(parts);
  return out;
}

}  // namespace chronostream::kafka

#include "chronostream/kafka/producer.hpp"

#include <thread>

#include <chrono>

#include <stdexcept>

#include <fmt/format.h>
#include <spdlog/spdlog.h>

namespace chronostream::kafka {

class Producer::DeliveryCb : public RdKafka::DeliveryReportCb {
 public:
  void dr_cb(RdKafka::Message& m) override {
    if (m.err() == RdKafka::ERR_NO_ERROR) {
      delivered.fetch_add(1, std::memory_order_relaxed);
    } else {
      // With retries and idempotence enabled, a failure here means librdkafka gave up
      // (e.g. message.timeout.ms exceeded). Report it; never fail silently.
      if (failed.fetch_add(1, std::memory_order_relaxed) < 10) {
        spdlog::error("delivery failed: {}", m.errstr());
      }
    }
  }
  std::atomic<std::uint64_t> delivered{0};
  std::atomic<std::uint64_t> failed{0};
};

namespace {
void set(RdKafka::Conf& conf, const std::string& k, const std::string& v) {
  std::string err;
  if (conf.set(k, v, err) != RdKafka::Conf::CONF_OK) throw std::invalid_argument(fmt::format("kafka config {}={}: {}", k, v, err));
}
}  // namespace

Producer::Producer(const ProducerOptions& opts) : dr_(std::make_unique<DeliveryCb>()) {
  std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  set(*conf, "bootstrap.servers", opts.brokers);
  set(*conf, "client.id", opts.client_id);
  set(*conf, "acks", "all");
  set(*conf, "enable.idempotence", "true");
  set(*conf, "linger.ms", std::to_string(opts.linger_ms));
  set(*conf, "compression.type", opts.compression);
  set(*conf, "partitioner", "murmur2_random");  // same key -> same partition as the Java client
  set(*conf, "queue.buffering.max.messages", "500000");
  for (const auto& [k, v] : opts.extra) set(*conf, k, v);
  std::string err;
  if (conf->set("dr_cb", dr_.get(), err) != RdKafka::Conf::CONF_OK) throw std::runtime_error(err);
  producer_.reset(RdKafka::Producer::create(conf.get(), err));
  if (!producer_) throw std::runtime_error(fmt::format("cannot create producer: {}", err));
}

Producer::~Producer() {
  if (producer_ && !flush(10'000)) {
    spdlog::warn("producer closed with {} undelivered messages", producer_->outq_len());
  }
}

void Producer::produce(const std::string& topic, std::string_view key, std::string_view payload, std::int64_t ts_ms) {
  for (;;) {
    const auto rc = producer_->produce(topic, RdKafka::Topic::PARTITION_UA, RdKafka::Producer::RK_MSG_COPY,
                                       const_cast<char*>(payload.data()), payload.size(), key.data(), key.size(),
                                       ts_ms, nullptr);
    if (rc == RdKafka::ERR_NO_ERROR) {
      produced_.fetch_add(1, std::memory_order_relaxed);
      producer_->poll(0);
      return;
    }
    if (rc == RdKafka::ERR__QUEUE_FULL) {
      // Backpressure: wait for in-flight batches to be acknowledged, then retry.
      queue_full_waits_.fetch_add(1, std::memory_order_relaxed);
      producer_->poll(50);
      continue;
    }
    if (rc == RdKafka::ERR__FATAL) {
      // An idempotent producer turns some broker errors into a fatal state; the generic
      // code hides the cause, so report the original error librdkafka recorded.
      std::string reason;
      const auto orig = producer_->fatal_error(reason);
      throw std::runtime_error(fmt::format("produce to {} failed: fatal producer error {}: {}", topic,
                                           RdKafka::err2str(orig), reason));
    }
    throw std::runtime_error(fmt::format("produce to {} failed: {}", topic, RdKafka::err2str(rc)));
  }
}

bool Producer::wait_for_topic(const std::string& topic, int timeout_ms) {
  std::string err;
  std::unique_ptr<RdKafka::Topic> t(RdKafka::Topic::create(producer_.get(), topic, nullptr, err));
  if (!t) return false;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    RdKafka::Metadata* raw = nullptr;
    if (producer_->metadata(false, t.get(), &raw, 2000) == RdKafka::ERR_NO_ERROR && raw) {
      std::unique_ptr<RdKafka::Metadata> md(raw);
      const auto* topics = md->topics();
      bool ready = topics->size() == 1 && (*topics)[0]->err() == RdKafka::ERR_NO_ERROR &&
                   !(*topics)[0]->partitions()->empty();
      if (ready)
        for (const auto* p : *(*topics)[0]->partitions()) ready = ready && p->err() == RdKafka::ERR_NO_ERROR && p->leader() >= 0;
      if (ready) return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  return false;
}

void Producer::poll(int timeout_ms) { producer_->poll(timeout_ms); }

bool Producer::flush(int timeout_ms) { return producer_->flush(timeout_ms) == RdKafka::ERR_NO_ERROR; }

int Producer::queue_length() const { return producer_->outq_len(); }

std::uint64_t Producer::delivered() const noexcept { return dr_->delivered.load(std::memory_order_relaxed); }
std::uint64_t Producer::failed() const noexcept { return dr_->failed.load(std::memory_order_relaxed); }

}  // namespace chronostream::kafka

// chronostreamd: a ChronoStream node.
//
// Ingest loop (single thread; see ADR-002):
//   poll Kafka -> parse -> aggregate into 1 s windows -> detect anomalies on on-time results
//   -> commit logs + closed windows + alerts (and their outbox entries) + pipeline
//      checkpoints + offsets in one RocksDB batch
//   -> publish outbox entries to the alerts topic; delete each once Kafka acknowledges (ADR-005)
//
// Exactly-once (ADR-001, ADR-004): on partition assignment we seek to the offset stored in
// RocksDB and restore the aggregator checkpoint written in the same batch; before a partition
// is revoked we commit the pending batch, then drop its state.

#include <array>
#include <chrono>
#include <cstdio>
#include <map>
#include <set>
#include <optional>
#include <string>

#include <CLI/CLI.hpp>
#include <fmt/core.h>
#include <spdlog/spdlog.h>

#include "chronostream/api/query_api.hpp"
#include "chronostream/json_codec.hpp"
#include "chronostream/obs/registry.hpp"
#include "chronostream/kafka/admin.hpp"
#include "chronostream/kafka/consumer.hpp"
#include "chronostream/kafka/producer.hpp"
#include "chronostream/metrics/pipeline.hpp"
#include "chronostream/storage/log_store.hpp"
#include "chronostream/util/signals.hpp"
#include "chronostream/version.hpp"

using namespace chronostream;
using Clock = std::chrono::steady_clock;

namespace {
std::int64_t mono_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now().time_since_epoch()).count();
}
std::int64_t epoch_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
      .count();
}
}  // namespace

int main(int argc, char** argv) {
  CLI::App app{"chronostreamd: log ingestion and real-time anomaly detection node"};
  app.set_version_flag("--version", version_string());
  kafka::ConsumerOptions kopts;
  storage::StoreOptions sopts;
  sopts.path = "./data";
  std::string topic = "logs.raw";
  std::uint64_t exit_after = 0;
  std::size_t batch_max_events = 5000;
  int batch_max_ms = 50, partitions = 6;
  double retention_hours = 168;
  bool quiet = false, profile = false;
  int session_timeout_ms = 10'000;
  metrics::AggregatorOptions aopts;
  metrics::DetectorOptions dopts;
  std::string alerts_topic = "alerts";
  std::string http_host = "127.0.0.1";
  int http_port = 8080, http_threads = 16;
  std::int64_t ready_max_lag = 100'000;
  app.add_option("--brokers", kopts.brokers, "Kafka bootstrap servers");
  app.add_option("--topic", topic, "Topic to consume");
  app.add_option("--group", kopts.group_id, "Consumer group id (nodes with the same id share the work)");
  app.add_option("--partitions", partitions, "Partitions if the topic must be created")->check(CLI::Range(1, 1024));
  app.add_option("--data-dir", sopts.path, "RocksDB directory");
  app.add_flag("--sync", sopts.sync, "fsync every batch (survives power loss, slower)");
  app.add_option("--retention-hours", retention_hours, "Drop logs older than this during compaction (0 = keep)")
      ->check(CLI::NonNegativeNumber);
  app.add_option("--batch-max-events", batch_max_events, "Commit after this many messages")->check(CLI::Range(1, 1'000'000));
  app.add_option("--batch-max-ms", batch_max_ms, "Commit at least this often (ms)")->check(CLI::Range(1, 60'000));
  app.add_option("--exit-after", exit_after, "Exit after consuming this many messages (tests)");
  app.add_option("--session-timeout-ms", session_timeout_ms,
                 "How long Kafka waits before treating a silent node as dead and moving its partitions")
      ->check(CLI::Range(6'000, 300'000));
  app.add_option("--allowed-lateness-ms", aopts.allowed_lateness_ms,
                 "How long a window waits for out-of-order events before it is final")
      ->check(CLI::Range(0, 600'000));
  app.add_option("--idle-timeout-ms", aopts.idle_timeout_ms,
                 "A partition silent this long stops holding back time; its services get zero windows")
      ->check(CLI::Range(100, 600'000));
  app.add_option("--alerts-topic", alerts_topic, "Topic alerts are published to (empty: do not publish)");
  app.add_option("--alert-z", dopts.z, "z-score at which a window counts as anomalous")->check(CLI::Range(1.0, 100.0));
  app.add_option("--alert-confirm-windows", dopts.confirm_windows, "Consecutive anomalous windows before an alert fires")
      ->check(CLI::Range(1, 600));
  app.add_option("--http-host", http_host, "Address the query API listens on (no authentication: keep it private)");
  app.add_option("--http-port", http_port, "Query API and /metrics port (-1 disables)")->check(CLI::Range(-1, 65535));
  app.add_option("--http-threads", http_threads, "Query API worker threads (one per concurrent keep-alive client)")
      ->check(CLI::Range(1, 256));
  app.add_option("--ready-max-lag", ready_max_lag, "/v1/ready fails while more messages than this are unconsumed")
      ->check(CLI::Range(std::int64_t{0}, std::int64_t{1} << 40));
  app.add_flag("--quiet", quiet, "Only print the final summary");
  app.add_flag("--profile", profile, "Measure where the ingest thread spends its time (adds clock reads per event)");
  CLI11_PARSE(app, argc, argv);
  kopts.topics = {topic};
  // Faster failover than Kafka's 45 s default; heartbeats every third of the timeout. See ADR-002.
  kopts.extra["session.timeout.ms"] = std::to_string(session_timeout_ms);
  kopts.extra["heartbeat.interval.ms"] = std::to_string(session_timeout_ms / 3);
  sopts.retention_ms = static_cast<std::int64_t>(retention_hours * 3'600'000.0);

  install_stop_handlers();
  if (std::string err; !kafka::ensure_topic(kopts.brokers, topic, partitions, 1, &err)) {
    spdlog::error("topic {}: {}", topic, err);
    return 1;
  }
  if (dopts.severe_z < dopts.z) dopts.severe_z = dopts.z;
  if (!alerts_topic.empty()) {
    if (std::string err; !kafka::ensure_topic(kopts.brokers, alerts_topic, 3, 1, &err)) {
      spdlog::error("topic {}: {}", alerts_topic, err);
      return 1;
    }
  }
  auto store = storage::LogStore::open(sopts);

  // Self-metrics (docs/concepts/m5-*.md section 4). Registered once; updates are lock-free.
  obs::Registry reg;
  auto& m_consumed = reg.counter("chronostream_events_consumed_total", "Kafka messages consumed.");
  auto& m_stored = reg.counter("chronostream_events_stored_total", "Log records committed to storage.");
  std::array<obs::Counter*, kParseErrorCount> m_parse_errors{};
  for (std::size_t i = 1; i < kParseErrorCount; ++i)
    m_parse_errors[i] = &reg.counter("chronostream_parse_errors_total", "Messages that failed to parse, by reason.",
                                     {{"reason", std::string(to_string(static_cast<ParseError>(i)))}});
  auto& m_late = reg.counter("chronostream_late_events_total", "Events whose window had already closed (stored, not counted).");
  auto& m_windows = reg.counter("chronostream_windows_closed_total", "Final metric windows written.");
  auto& m_commits = reg.counter("chronostream_commits_total", "Atomic storage commits.");
  auto& m_commit_s = reg.histogram("chronostream_commit_duration_seconds", "Time to commit one batch to RocksDB.",
                                   {0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1});
  auto& m_published = reg.counter("chronostream_alerts_published_total", "Alerts acknowledged by Kafka.");
  auto& m_delivery_fail = reg.counter("chronostream_alert_delivery_failures_total", "Failed attempts to publish the outbox.");
  auto& m_wm_lag = reg.gauge("chronostream_watermark_lag_seconds", "Wall clock minus the slowest active partition's watermark.");
  auto& m_consumer_lag = reg.gauge("chronostream_consumer_lag_messages", "Messages in Kafka not yet consumed (assigned partitions).");
  auto& m_assigned = reg.gauge("chronostream_assigned_partitions", "Partitions owned by this node.");
  auto& m_open = reg.gauge("chronostream_open_windows", "Windows waiting for their watermark.");
  auto& m_rebalances = reg.gauge("chronostream_rebalances", "Consumer group rebalances seen by this process.");
  auto& m_kafka_errors = reg.gauge("chronostream_consumer_errors", "Kafka consumer errors seen by this process.");
  auto& m_up_since = reg.gauge("chronostream_start_time_seconds", "Process start time, Unix seconds.");
  m_up_since.set(static_cast<double>(epoch_ms()) / 1000.0);
  auto alert_counter = [&](const metrics::Alert& a) -> obs::Counter& {
    return reg.counter("chronostream_alerts_total", "Alert records by signal and state.",
                       {{"signal", metrics::to_string(a.signal)},
                        {"state", a.state == metrics::Alert::State::kFiring ? "firing" : "resolved"}});
  };

  api::NodeStatus status;
  status.ready_max_lag = ready_max_lag;
  std::unique_ptr<api::QueryApi> query_api;
  std::unique_ptr<api::HttpServer> http;
  if (http_port >= 0) {
    query_api = std::make_unique<api::QueryApi>(*store, status, reg, epoch_ms);
    http = std::make_unique<api::HttpServer>(*query_api, reg, http_host, http_port, http_threads);
    http->start();
    spdlog::info("query API on http://{}:{} (docs/api.md)", http_host, http->port());
  }
  std::unique_ptr<kafka::Producer> alert_producer;
  if (!alerts_topic.empty()) {
    kafka::ProducerOptions popts;
    popts.brokers = kopts.brokers;
    popts.client_id = "chronostreamd-alerts";
    popts.linger_ms = 0;  // alerts are rare and urgent
    alert_producer = std::make_unique<kafka::Producer>(popts);
    if (!alert_producer->wait_for_topic(alerts_topic, 30'000)) spdlog::warn("alerts topic {}: leaders not known yet", alerts_topic);
  }

  storage::WriteSet pending;
  metrics::Pipeline agg(aopts, dopts);
  std::vector<metrics::WindowMetrics> closed;
  std::vector<metrics::Alert> new_alerts;
  std::uint64_t alerts_fired = 0, alerts_resolved = 0, alerts_published = 0;
  bool outbox_pending = true;  // check once at start-up: a previous run may have left entries

  // Transactional outbox (ADR-005): alerts are already durable in RocksDB; publish whatever
  // is in the outbox and delete entries only after Kafka acknowledged them. A crash in
  // between republishes them: at-least-once to Kafka, deduplicated by alert id downstream.
  auto publish_outbox = [&] {
    if (!alert_producer || !outbox_pending) return;
    const auto entries = store->outbox();
    if (entries.empty()) {
      outbox_pending = false;
      return;
    }
    try {
      const auto failed_before = alert_producer->failed();
      for (const auto& e : entries) alert_producer->produce(alerts_topic, e.service, e.json, epoch_ms());
      if (alert_producer->flush(5000) && alert_producer->failed() == failed_before) {
        std::vector<std::string> keys;
        for (const auto& e : entries) keys.push_back(e.key);
        store->remove_outbox(keys);
        alerts_published += entries.size();
        m_published.inc(entries.size());
        outbox_pending = false;
      } else {
        m_delivery_fail.inc();
        spdlog::warn("alert delivery to {} incomplete; {} alert(s) stay in the outbox for retry", alerts_topic,
                     entries.size());
      }
    } catch (const std::exception& ex) {
      m_delivery_fail.inc();
      spdlog::warn("alert delivery to {} failed: {}; will retry", alerts_topic, ex.what());
    }
  };
  std::map<std::string, metrics::WindowMetrics> latest;  // last closed window per service
  std::uint64_t stored = 0, commits = 0, windows_closed = 0;
  std::unique_ptr<kafka::Consumer> consumer;
  std::set<std::int32_t> owned;
  // Offsets to report to Kafka: only partitions this node owns now. The store also holds
  // offsets of partitions it owned in the past; committing those would rewind the current
  // owner's progress in Kafka (the broker does not check ownership).
  auto owned_offsets = [&] {
    std::map<std::int32_t, std::int64_t> out;
    for (const auto& [p, off] : store->next_offsets(topic))
      if (owned.count(p)) out[p] = off;
    return out;
  };

  auto commit_pending = [&] {
    agg.advance(mono_ms(), closed, new_alerts);
    for (const auto& a : new_alerts) {
      pending.add_alert(a);
      alert_counter(a).inc();
      (a.state == metrics::Alert::State::kFiring ? alerts_fired : alerts_resolved)++;
      fmt::print("ALERT {}\n", a.explanation());
      std::fflush(stdout);
    }
    if (!new_alerts.empty()) outbox_pending = true;
    new_alerts.clear();
    for (auto& w : closed) {
      latest[w.service] = w;
      pending.add_window(std::move(w));
    }
    windows_closed += closed.size();
    m_windows.inc(closed.size());
    closed.clear();
    for (auto p : agg.take_dirty()) pending.set_state(topic, p, agg.snapshot(p));
    if (pending.empty()) {
      publish_outbox();  // e.g. entries left by a previous run, on a node with no new data
      return;
    }
    const auto c0 = Clock::now();
    store->commit(pending);
    m_commit_s.observe(std::chrono::duration<double>(Clock::now() - c0).count());
    stored += pending.records();
    m_stored.inc(pending.records());
    m_commits.inc();
    ++commits;
    pending.clear();
    if (consumer) consumer->commit_async(topic, owned_offsets());
    publish_outbox();
  };

  auto on_assign = [&](std::vector<RdKafka::TopicPartition*>& parts) {
    for (auto* tp : parts) {
      owned.insert(tp->partition());
      if (auto next = store->next_offset(tp->topic(), tp->partition())) {
        tp->set_offset(*next);  // resume exactly after the last stored message
        spdlog::info("{}[{}]: resuming at stored offset {}", tp->topic(), tp->partition(), *next);
      }
      const auto checkpoint = store->load_state(tp->topic(), tp->partition());
      if (!agg.assign(tp->partition(), checkpoint ? std::optional<std::string_view>(*checkpoint) : std::nullopt,
                      mono_ms())) {
        spdlog::error("{}[{}]: corrupt aggregator checkpoint; open windows restart empty", tp->topic(),
                      tp->partition());
      }
    }
  };
  auto on_revoke = [&](const std::vector<RdKafka::TopicPartition*>& parts) {
    commit_pending();  // the next owner resumes from what we stored, state included
    // Graceful handoff: make Kafka's committed offset equal what we stored before letting
    // go, so the next owner (with its own store) starts exactly after our last record.
    std::map<std::int32_t, std::int64_t> handoff;
    const auto all = store->next_offsets(topic);
    for (auto* tp : parts)
      if (auto it = all.find(tp->partition()); it != all.end()) handoff[it->first] = it->second;
    if (consumer && !consumer->commit_sync(topic, handoff)) spdlog::warn("synchronous offset commit on revoke failed");
    for (auto* tp : parts) {
      agg.revoke(tp->partition());
      owned.erase(tp->partition());
    }
    status.assigned_partitions = static_cast<int>(owned.size());
    status.lag_known = false;
  };
  consumer = std::make_unique<kafka::Consumer>(kopts, [&](std::vector<RdKafka::TopicPartition*>& parts) {
    on_assign(parts);
    status.assigned_partitions = static_cast<int>(owned.size());
  }, on_revoke);

  // --profile: wall time of the ingest thread split by stage.
  enum Stage { kPoll, kParse, kAggregate, kBatch, kCommit, kStages };
  std::array<double, kStages> stage_s{};
  auto stage_t = Clock::now();
  auto mark = [&](Stage st) {
    if (!profile) return;
    const auto now = Clock::now();
    stage_s[st] += std::chrono::duration<double>(now - stage_t).count();
    stage_t = now;
  };

  EventParser parser;
  LogEvent ev;
  std::uint64_t consumed = 0, parsed = 0, window_consumed = 0, window_stored_base = 0;
  std::array<std::uint64_t, kParseErrorCount> parse_errors{};
  const auto t0 = Clock::now();
  auto next_report = t0 + std::chrono::seconds(1);
  auto batch_deadline = t0 + std::chrono::milliseconds(batch_max_ms);

  spdlog::info("{} consuming {} as group '{}', storing in {} (sync={})", version_string(), topic, kopts.group_id,
               sopts.path, sopts.sync);
  while (!g_stop.load() && !(exit_after && consumed >= exit_after)) {
    mark(kBatch);  // loop bookkeeping since the last mark
    auto msg = consumer->poll(pending.empty() ? 100 : 5);
    mark(kPoll);
    if (msg) {
      ++consumed;
      ++window_consumed;
      m_consumed.inc();
      const std::string_view payload(static_cast<const char*>(msg->payload()), msg->len());
      const auto rc = parser.parse(payload, ev);
      mark(kParse);
      if (rc == ParseError::kOk) {
        ++parsed;
        if (!agg.add(msg->partition(), ev, mono_ms())) m_late.inc();  // late events are stored but not counted
        mark(kAggregate);
        pending.add(msg->topic_name(), msg->partition(), msg->offset(), ev);
      } else {
        ++parse_errors[static_cast<std::size_t>(rc)];
        m_parse_errors[static_cast<std::size_t>(rc)]->inc();
        pending.skip(msg->topic_name(), msg->partition(), msg->offset());  // never re-read a poison message
      }
      if (pending.records() >= batch_max_events) {
        mark(kBatch);
        commit_pending();
        mark(kCommit);
        batch_deadline = Clock::now() + std::chrono::milliseconds(batch_max_ms);
      }
    }
    const auto now = Clock::now();
    if (now >= batch_deadline) {
      mark(kBatch);
      commit_pending();
      mark(kCommit);
      batch_deadline = now + std::chrono::milliseconds(batch_max_ms);
    }
    if (now >= next_report) {
      // Publish gauges and readiness once a second from the ingest thread.
      const auto lag = consumer->lag();
      status.consumer_lag = lag.messages;
      status.lag_known = lag.partitions > 0 && lag.unknown == 0;
      m_consumer_lag.set(static_cast<double>(lag.messages));
      m_assigned.set(static_cast<double>(owned.size()));
      m_open.set(static_cast<double>(agg.aggregator().open_windows()));
      m_rebalances.set(static_cast<double>(consumer->rebalances()));
      m_kafka_errors.set(static_cast<double>(consumer->errors()));
      if (const auto wm = agg.aggregator().min_active_watermark())
        m_wm_lag.set(static_cast<double>(epoch_ms() - *wm) / 1000.0);
      if (!quiet) {
        std::uint64_t bad = 0;
        for (auto n : parse_errors) bad += n;
        const auto min_wm = agg.aggregator().min_active_watermark();
        fmt::print("t={:5.1f}s consumed={}/s stored={}/s total_stored={} parse_errors={} windows={} late={} "
                   "open={} watermark_lag={}\n",
                   std::chrono::duration<double>(now - t0).count(), window_consumed, stored - window_stored_base, stored,
                   bad, windows_closed, agg.aggregator().late_events(), agg.aggregator().open_windows(),
                   min_wm ? fmt::format("{:.1f}s", static_cast<double>(epoch_ms() - *min_wm) / 1000.0) : "-");
        for (const auto& [svc, w] : latest) {
          fmt::print("    {:<10} {:>7}/s  err {:>5.2f}%  p50 {:>7.1f}ms  p99 {:>7.1f}ms  max {:>7.1f}ms\n", svc, w.count,
                     100.0 * w.error_rate(), w.latency_us.quantile(0.5) / 1000.0, w.latency_us.quantile(0.99) / 1000.0,
                     w.max_latency_us / 1000.0);
        }
        std::fflush(stdout);
      }
      window_consumed = 0;
      window_stored_base = stored;
      next_report += std::chrono::seconds(1);
    }
  }

  commit_pending();
  if (http) http->stop();
  consumer->close();
  const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  publish_outbox();
  fmt::print("summary: consumed={} parsed={} stored={} batches={} windows={} late={} alerts_fired={} "
             "alerts_resolved={} alerts_published={} rebalances={} consumer_errors={} in {:.1f}s\n",
             consumed, parsed, stored, commits, windows_closed, agg.aggregator().late_events(), alerts_fired,
             alerts_resolved, alerts_published, consumer->rebalances(), consumer->errors(), secs);
  if (profile) {
    double total = 0;
    for (double v : stage_s) total += v;
    const char* names[] = {"kafka poll", "parse", "aggregate", "batch build + loop", "commit (detect, RocksDB, Kafka offsets)"};
    fmt::print("profile: ingest thread time, {:.1f} s total, {:.2f} us per message\n", total,
               consumed ? 1e6 * total / static_cast<double>(consumed) : 0.0);
    for (std::size_t i = 0; i < kStages; ++i)
      fmt::print("  {:<42} {:>6.1f}%  {:>6.2f} us/msg\n", names[i], total > 0 ? 100 * stage_s[i] / total : 0.0,
                 consumed ? 1e6 * stage_s[i] / static_cast<double>(consumed) : 0.0);
  }
  for (std::size_t i = 1; i < kParseErrorCount; ++i) {
    if (parse_errors[i]) fmt::print("  parse_error {}={}\n", to_string(static_cast<ParseError>(i)), parse_errors[i]);
  }
  return 0;
}

#include <gtest/gtest.h>

#include "crash_child.hpp"

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <map>
#include <random>
#include <set>
#include <string>
#include <thread>

#include <fmt/format.h>

#include "chronostream/storage/log_store.hpp"

using namespace chronostream;
using namespace chronostream::storage;
namespace fs = std::filesystem;

namespace {

constexpr std::int64_t kT0 = 1'763'712'000'000;
const std::string kTopic = "logs.raw";

class TempDir {
 public:
  TempDir() {
    path_ = fs::temp_directory_path() / fmt::format("chronostream-test-{}-{}", ::getpid(), counter_++);
    fs::remove_all(path_);
  }
  ~TempDir() { fs::remove_all(path_); }
  std::string str() const { return path_.string(); }

 private:
  static inline std::atomic<int> counter_{0};
  fs::path path_;
};

LogEvent event(const std::string& service, std::int64_t ts, std::uint32_t latency = 1000) {
  LogEvent e;
  e.service = service;
  e.ts_ms = ts;
  e.host = service + "-1";
  e.level = Level::kInfo;
  e.status = 200;
  e.latency_us = latency;
  e.route = "GET /x";
  e.message = "ok";
  e.trace_id = "0123456789abcdef";
  return e;
}

StoreOptions opts(const TempDir& dir) {
  StoreOptions o;
  o.path = dir.str();
  o.retention_ms = 0;  // test data uses fixed past timestamps
  o.block_cache_bytes = 8ull << 20;
  o.write_buffer_bytes = 4ull << 20;
  return o;
}

std::size_t count_all(const LogStore& s) {
  std::size_t n = 0;
  s.for_each([&](const StoredRecord&) {
    ++n;
    return true;
  });
  return n;
}

}  // namespace

TEST(LogStore, CommitsRecordsAndOffsetsTogether) {
  TempDir dir;
  auto store = LogStore::open(opts(dir));
  WriteSet ws;
  ws.add(kTopic, 0, 10, event("payments", kT0));
  ws.add(kTopic, 0, 11, event("payments", kT0 + 5));
  ws.add(kTopic, 3, 7, event("search", kT0 + 1));
  ws.skip(kTopic, 3, 8);  // an unparseable message still advances the offset
  store->commit(ws);

  EXPECT_EQ(store->next_offset(kTopic, 0), 12);
  EXPECT_EQ(store->next_offset(kTopic, 3), 9);
  EXPECT_FALSE(store->next_offset(kTopic, 1));
  EXPECT_FALSE(store->next_offset("other.topic", 0));
  EXPECT_EQ(store->next_offsets(kTopic), (std::map<std::int32_t, std::int64_t>{{0, 12}, {3, 9}}));
  EXPECT_EQ(count_all(*store), 3u);
  EXPECT_EQ(store->services(), (std::vector<std::string>{"payments", "search"}));
}

TEST(LogStore, ScanReturnsExactlyTheTimeRangeInOrder) {
  TempDir dir;
  auto store = LogStore::open(opts(dir));
  WriteSet ws;
  std::int64_t off = 0;
  for (int i = 0; i < 100; ++i) ws.add(kTopic, 0, off++, event("checkout", kT0 + i * 10));
  for (int i = 0; i < 100; ++i) ws.add(kTopic, 1, off++, event("search", kT0 + i * 10));  // interleaved service
  store->commit(ws);

  const auto r = store->scan({"checkout", kT0 + 100, kT0 + 200, 1000, ""});
  ASSERT_EQ(r.records.size(), 10u);  // [100, 200): ts 100,110,...,190
  EXPECT_EQ(r.records.front().event.ts_ms, kT0 + 100);
  EXPECT_EQ(r.records.back().event.ts_ms, kT0 + 190);
  for (const auto& rec : r.records) EXPECT_EQ(rec.event.service, "checkout");
  EXPECT_TRUE(r.next_cursor.empty());

  EXPECT_TRUE(store->scan({"unknown", kT0, kT0 + 1000, 10, ""}).records.empty());
  EXPECT_TRUE(store->scan({"checkout", kT0 + 500, kT0 + 500, 10, ""}).records.empty());
}

TEST(LogStore, PaginatesWithoutGapsOrDuplicatesIncludingSameMillisecond) {
  TempDir dir;
  auto store = LogStore::open(opts(dir));
  WriteSet ws;
  for (int i = 0; i < 1000; ++i) ws.add(kTopic, i % 3, i, event("auth", kT0 + i / 7));  // 7 events per ms
  store->commit(ws);

  std::set<std::int64_t> seen;
  std::string cursor;
  int pages = 0;
  do {
    const auto r = store->scan({"auth", kT0, kT0 + 10'000, 64, cursor});
    for (const auto& rec : r.records) EXPECT_TRUE(seen.insert(rec.offset).second) << "duplicate " << rec.offset;
    cursor = r.next_cursor;
    ++pages;
  } while (!cursor.empty());
  EXPECT_EQ(seen.size(), 1000u);
  EXPECT_EQ(pages, 16);  // ceil(1000 / 64)
}

TEST(LogStore, RejectsForeignOrCorruptCursors) {
  TempDir dir;
  auto store = LogStore::open(opts(dir));
  WriteSet ws;
  for (int i = 0; i < 10; ++i) ws.add(kTopic, 0, i, event(i % 2 ? "a" : "b", kT0 + i));
  store->commit(ws);
  const auto page = store->scan({"a", kT0, kT0 + 100, 2, ""});
  ASSERT_FALSE(page.next_cursor.empty());
  EXPECT_THROW(store->scan({"b", kT0, kT0 + 100, 2, page.next_cursor}), std::invalid_argument);  // other service
  EXPECT_THROW(store->scan({"a", kT0, kT0 + 100, 2, "zz"}), std::invalid_argument);
  EXPECT_THROW(store->scan({"a", kT0, kT0 + 100, 2, "abcd"}), std::invalid_argument);
}

TEST(LogStore, ReapplyingTheSameMessagesIsIdempotent) {
  TempDir dir;
  auto store = LogStore::open(opts(dir));
  WriteSet ws;
  for (int i = 0; i < 50; ++i) ws.add(kTopic, 0, i, event("inventory", kT0 + i));
  store->commit(ws);
  store->commit(ws);  // e.g. re-delivered after a crash: same keys, nothing duplicated
  EXPECT_EQ(count_all(*store), 50u);
  EXPECT_EQ(store->next_offset(kTopic, 0), 50);
}

TEST(LogStore, PersistsAcrossReopenIncludingServiceIds) {
  TempDir dir;
  {
    auto store = LogStore::open(opts(dir));
    WriteSet ws;
    ws.add(kTopic, 0, 0, event("payments", kT0, 777));
    ws.add(kTopic, 0, 1, event("search", kT0));
    store->commit(ws);
  }
  {
    auto store = LogStore::open(opts(dir));
    EXPECT_EQ(store->next_offset(kTopic, 0), 2);
    const auto r = store->scan({"payments", kT0, kT0 + 1, 10, ""});
    ASSERT_EQ(r.records.size(), 1u);
    EXPECT_EQ(r.records[0].event.latency_us, 777u);
    // New services after reopen must get fresh ids, not reuse existing ones.
    WriteSet ws;
    ws.add(kTopic, 0, 2, event("catalog", kT0));
    store->commit(ws);
    EXPECT_EQ(store->scan({"payments", kT0, kT0 + 1, 10, ""}).records.size(), 1u);
    EXPECT_EQ(store->scan({"catalog", kT0, kT0 + 1, 10, ""}).records.size(), 1u);
  }
  {
    StoreOptions ro = opts(dir);
    ro.read_only = true;
    auto store = LogStore::open(ro);
    EXPECT_EQ(store->services(), (std::vector<std::string>{"catalog", "payments", "search"}));
    EXPECT_THROW(store->commit(WriteSet{}), std::logic_error);
  }
}

TEST(LogStore, RetentionDropsOnlyExpiredRecordsDuringCompaction) {
  TempDir dir;
  StoreOptions o = opts(dir);
  o.retention_ms = 60'000;  // one minute
  auto store = LogStore::open(o);
  const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
  WriteSet ws;
  for (int i = 0; i < 100; ++i) ws.add(kTopic, 0, i, event("auth", now - 3'600'000 + i));  // an hour old: expired
  for (int i = 100; i < 150; ++i) ws.add(kTopic, 0, i, event("auth", now - 1000 + i));    // fresh
  store->commit(ws);
  EXPECT_EQ(count_all(*store), 150u);
  store->compact();
  EXPECT_EQ(count_all(*store), 50u);
  EXPECT_EQ(store->next_offset(kTopic, 0), 150);  // offsets are never expired
}

TEST(LogStore, ReadsAreSafeWhileWriting) {
  TempDir dir;
  auto store = LogStore::open(opts(dir));
  std::atomic<bool> done{false};
  std::atomic<std::size_t> reads{0};
  std::thread reader([&] {
    while (!done.load()) {
      const auto r = store->scan({"svc0", kT0, kT0 + 10'000'000, 100, ""});
      for (std::size_t i = 1; i < r.records.size(); ++i) ASSERT_LE(r.records[i - 1].event.ts_ms, r.records[i].event.ts_ms);
      reads.fetch_add(1);
    }
  });
  std::int64_t off = 0;
  for (int b = 0; b < 200; ++b) {
    WriteSet ws;
    for (int i = 0; i < 100; ++i, ++off) ws.add(kTopic, 0, off, event(fmt::format("svc{}", off % 4), kT0 + off));
    store->commit(ws);
  }
  done = true;
  reader.join();
  EXPECT_EQ(count_all(*store), 20'000u);
  EXPECT_GT(reads.load(), 0u);
}

// The exactly-once proof (ADR-001). A child process repeatedly resumes from the stored
// offsets and writes batches exactly as chronostreamd does, and is killed with SIGKILL at a
// random moment. After every kill the parent checks that, for each partition, the stored
// records are exactly offsets 0..N-1 (no gap, no duplicate, no partial batch) and the stored
// next offset is exactly N.
// Child half: runs only when spawned by the test below.
TEST(LogStoreCrash, ChildWriter) {
  if (!chronostream::testing::in_child()) GTEST_SKIP() << "helper process for KillNineNeverLosesOrDuplicatesRecords";
  constexpr int kPartitions = 3;
  try {
    StoreOptions o;
    o.path = chronostream::testing::child_env("CHRONO_DIR");
    o.retention_ms = 0;
    o.block_cache_bytes = 8u << 20;
    o.write_buffer_bytes = 4u << 20;
    auto store = LogStore::open(o);
    std::mt19937 crng(static_cast<unsigned>(std::stoi(chronostream::testing::child_env("CHRONO_SEED"))));
    std::map<int, std::int64_t> next;
    for (int p = 0; p < kPartitions; ++p) next[p] = store->next_offset(kTopic, p).value_or(0);
    for (;;) {  // write until killed
      WriteSet ws;
      const int n = 1 + static_cast<int>(crng() % 500);
      for (int i = 0; i < n; ++i) {
        const int p = static_cast<int>(crng() % kPartitions);
        const std::int64_t off = next[p]++;
        ws.add(kTopic, p, off, event(fmt::format("svc{}", p), kT0 + off));
      }
      store->commit(ws);
    }
  } catch (...) {
    ::_exit(3);
  }
}

TEST(LogStoreCrash, KillNineNeverLosesOrDuplicatesRecords) {
  if (chronostream::testing::in_child()) GTEST_SKIP();
  TempDir dir;
  constexpr int kPartitions = 3;
  constexpr int kKills = 25;
  std::mt19937 rng(2026);
  std::int64_t previous_total = 0;

  for (int round = 0; round < kKills; ++round) {
    const pid_t pid = chronostream::testing::spawn_child(
        "LogStoreCrash.ChildWriter", {{"CHRONO_DIR", dir.str()}, {"CHRONO_SEED", std::to_string(round)}});
    ASSERT_GT(pid, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(40 + rng() % 180));  // includes exec + open
    ASSERT_EQ(::kill(pid, SIGKILL), 0);
    int status = 0;
    ASSERT_EQ(::waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL) << "child exited on its own, status " << status;

    auto store = LogStore::open(opts(dir));
    std::map<int, std::set<std::int64_t>> offsets;
    std::int64_t total = 0;
    store->for_each([&](const StoredRecord& r) {
      EXPECT_TRUE(offsets[r.partition].insert(r.offset).second) << "duplicate p" << r.partition << "@" << r.offset;
      ++total;
      return true;
    });
    for (int p = 0; p < kPartitions; ++p) {
      const std::int64_t next = store->next_offset(kTopic, p).value_or(0);
      const auto& got = offsets[p];
      ASSERT_EQ(static_cast<std::int64_t>(got.size()), next) << "round " << round << " partition " << p;
      if (!got.empty()) {
        EXPECT_EQ(*got.begin(), 0);
        EXPECT_EQ(*got.rbegin(), next - 1);  // with size == next, this means no gaps
      }
    }
    EXPECT_GE(total, previous_total) << "committed data disappeared";
    previous_total = total;
  }
  EXPECT_GT(previous_total, 1000) << "the child barely wrote anything; the test proved little";
  RecordProperty("records_after_25_kills", static_cast<int>(previous_total));
}

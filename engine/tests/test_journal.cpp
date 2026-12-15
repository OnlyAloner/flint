#include <gtest/gtest.h>

// GCC inlines Engine::apply into these tests and reports a read past a
// 40-byte NewOrder on the Modify branch; the length check in apply rules that
// path out, which the optimizer cannot see. False positive, tests only.
#pragma GCC diagnostic ignored "-Warray-bounds"
#pragma GCC diagnostic ignored "-Wstringop-overread"
#include <unistd.h>

#include <array>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <cstring>
#include <random>
#include <vector>

#include "flint/engine.hpp"
#include "flint/journal.hpp"

using namespace flint;

namespace {

std::string temp_path(const char* name) {
  return (std::filesystem::temp_directory_path() / (std::string("flint-") + name + "-" + std::to_string(::getpid())))
      .string();
}

struct NullSink {
  void emit(SessionId, const void*, std::size_t) {}
};

}  // namespace

TEST(Crc32c, KnownVector) {
  const char* s = "123456789";
  EXPECT_EQ(crc32c(s, 9), 0xE3069283u);  // RFC 3720 check value
}

TEST(Journal, RoundTripAndTornTail) {
  const auto path = temp_path("journal");
  std::filesystem::remove(path);
  {
    JournalWriter w;
    ASSERT_TRUE(w.open(path, 0, 256));  // tiny buffer forces several writes
    for (std::uint32_t i = 0; i < 100; ++i) {
      auto m = wire::make<wire::Cancel>(wire::kCancel);
      m.client_tag = i;
      w.append(i % 7, &m, sizeof m);
    }
  }
  const auto full = std::filesystem::file_size(path);
  // Simulate a crash in the middle of the last record.
  std::filesystem::resize_file(path, full - 5);

  std::vector<std::uint64_t> tags;
  const auto r = replay_journal(path, [&](SessionId s, const std::byte* f, std::uint16_t len) {
    ASSERT_EQ(len, sizeof(wire::Cancel));
    const auto m = wire::read<wire::Cancel>(f);
    EXPECT_EQ(s, m.client_tag % 7);
    tags.push_back(m.client_tag);
  });
  EXPECT_EQ(r.records, 99u);
  EXPECT_TRUE(r.truncated_tail);
  ASSERT_EQ(tags.size(), 99u);
  EXPECT_EQ(tags.back(), 98u);

  // Reopening truncates the torn tail; appends continue cleanly.
  {
    JournalWriter w;
    ASSERT_TRUE(w.open(path, r.valid_bytes));
    auto m = wire::make<wire::Cancel>(wire::kCancel);
    m.client_tag = 1000;
    w.append(1, &m, sizeof m);
  }
  const auto r2 = replay_journal(path, [](SessionId, const std::byte*, std::uint16_t) {});
  EXPECT_EQ(r2.records, 100u);
  EXPECT_FALSE(r2.truncated_tail);
  std::filesystem::remove(path);
}

TEST(Journal, CorruptByteStopsReplay) {
  const auto path = temp_path("corrupt");
  {
    JournalWriter w;
    ASSERT_TRUE(w.open(path, 0));
    for (int i = 0; i < 10; ++i) {
      auto m = wire::make<wire::Hello>(wire::kHello);
      w.append(1, &m, sizeof m);
    }
  }
  {
    std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(5 * (12 + 16) + 20);  // inside record #5
    f.put('\x5A');
  }
  const auto r = replay_journal(path, [](SessionId, const std::byte*, std::uint16_t) {});
  EXPECT_EQ(r.records, 5u);
  std::filesystem::remove(path);
}

// Rebuild state from the journal and compare it with the live engine.
TEST(Journal, ReplayRebuildsIdenticalBook) {
  const auto path = temp_path("replay");
  std::filesystem::remove(path);
  NullSink sink;
  Engine<NullSink> live(EngineConfig{1, 1000, 4096}, sink);
  {
    JournalWriter w;
    ASSERT_TRUE(w.open(path, 0));
    std::mt19937_64 rng(3);
    for (int i = 0; i < 50'000; ++i) {
      auto m = wire::make<wire::NewOrder>(wire::kNewOrder);
      m.client_tag = std::uint64_t(i);
      m.symbol = 1;
      m.side = std::uint8_t(rng() & 1);
      m.price = Price(450 + rng() % 100);
      m.qty = 1 + rng() % 20;
      m.tif = std::uint8_t(rng() % 4 == 0 ? 1 : 0);
      w.append(1, &m, sizeof m);
      live.apply(1, reinterpret_cast<const std::byte*>(&m), sizeof m, 0);
    }
  }
  Engine<NullSink> rebuilt(EngineConfig{1, 1000, 4096}, sink);
  replay_journal(path, [&](SessionId s, const std::byte* f, std::uint16_t n) { rebuilt.apply(s, f, n, 0); });

  EXPECT_EQ(rebuilt.in_seq(), live.in_seq());
  EXPECT_EQ(rebuilt.trades_total(), live.trades_total());
  EXPECT_EQ(rebuilt.resting(), live.resting());
  std::vector<std::tuple<int, Price, OrderId, Qty>> a, b;
  live.book(1).for_each_level([&](Side s, Price p, const Level&) {
    live.book(1).for_each_order(s, p, [&](const Order& o) { a.emplace_back(int(s), p, o.id, o.qty); });
  });
  rebuilt.book(1).for_each_level([&](Side s, Price p, const Level&) {
    rebuilt.book(1).for_each_order(s, p, [&](const Order& o) { b.emplace_back(int(s), p, o.id, o.qty); });
  });
  EXPECT_FALSE(a.empty());
  EXPECT_EQ(a, b);  // same orders, same ids, same queue positions
  std::filesystem::remove(path);
}

// Snapshot mid-stream, keep going, then rebuild from snapshot + tail and
// compare everything with an engine that never stopped.
TEST(Snapshot, SnapshotPlusTailEqualsLive) {
  const EngineConfig cfg{2, 1000, 2048};
  NullSink sink;
  Engine<NullSink> live(cfg, sink);
  std::mt19937_64 rng(11);
  auto step = [&](Engine<NullSink>& e, std::vector<std::vector<std::byte>>* log) {
    std::vector<std::byte> f;
    if (rng() % 4 == 0) {
      auto m = wire::make<wire::Cancel>(wire::kCancel);
      m.symbol = 1 + std::uint32_t(rng() % 2);
      m.order_id = (1ull << 32) | (rng() % 512);
      f.resize(sizeof m);
      std::memcpy(f.data(), &m, sizeof m);
    } else {
      auto m = wire::make<wire::NewOrder>(wire::kNewOrder);
      m.symbol = 1 + std::uint32_t(rng() % 2);
      m.side = std::uint8_t(rng() & 1);
      m.price = Price(480 + rng() % 40);
      m.qty = 1 + rng() % 9;
      m.client_tag = rng();
      f.resize(sizeof m);
      std::memcpy(f.data(), &m, sizeof m);
    }
    const SessionId s = SessionId(1 + rng() % 5);
    e.apply(s, f.data(), f.size(), 0);
    if (log) log->push_back(f), log->back().insert(log->back().begin(), reinterpret_cast<const std::byte*>(&s),
                                                    reinterpret_cast<const std::byte*>(&s) + 4);
  };
  for (int i = 0; i < 20'000; ++i) step(live, nullptr);
  ByteWriter w;
  live.save(w);
  std::vector<std::vector<std::byte>> tail;
  for (int i = 0; i < 20'000; ++i) step(live, &tail);

  Engine<NullSink> restored(cfg, sink);
  ByteReader r(w.buffer().data(), w.buffer().size());
  ASSERT_TRUE(restored.load(r));
  for (auto& rec : tail) {
    SessionId s;
    std::memcpy(&s, rec.data(), 4);
    restored.apply(s, rec.data() + 4, rec.size() - 4, 0);
  }
  // Same state, and the snapshot of both is byte-identical (ids, free list, queues).
  ByteWriter a, b;
  live.save(a);
  restored.save(b);
  EXPECT_EQ(a.buffer(), b.buffer());
  EXPECT_GT(live.resting(), 0u);
  EXPECT_EQ(restored.max_session(), live.max_session());
}

TEST(Snapshot, FileRoundTripAndCorruption) {
  const auto path = temp_path("snap");
  std::vector<std::byte> payload(10'000);
  for (std::size_t i = 0; i < payload.size(); ++i) payload[i] = std::byte(i * 7);
  ASSERT_TRUE(write_snapshot(path, payload));
  std::vector<std::byte> back;
  ASSERT_TRUE(read_snapshot(path, back));
  EXPECT_EQ(back, payload);
  {
    std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(100);
    f.put('\x01');
  }
  EXPECT_FALSE(read_snapshot(path, back));
  std::filesystem::remove(path);
}

TEST(Snapshot, RejectsDifferentConfiguration) {
  NullSink sink;
  Engine<NullSink> a(EngineConfig{1, 1000, 64}, sink);
  ByteWriter w;
  a.save(w);
  Engine<NullSink> b(EngineConfig{1, 1000, 128}, sink);
  ByteReader r(w.buffer().data(), w.buffer().size());
  EXPECT_FALSE(b.load(r));
}

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>

#include "flint/engine.hpp"
#include "flint/histogram.hpp"
#include "flint/journal.hpp"
#include "flint/spsc_ring.hpp"

namespace flint {

enum class Durability { None, Write, Fsync };

struct ServerConfig {
  EngineConfig engine;
  std::string bind = "127.0.0.1";
  std::uint16_t port = 9130;
  std::string journal_path;          // segment prefix; empty = no journal
  std::uint64_t snapshot_bytes = 256ull << 20;  // rotate the journal past this size
  Durability durability = Durability::Write;
  bool busy_poll = false;
  bool conflate = true;  // conflate BookLevel updates per batch of inputs
  int cpu_match = -1;
  int cpu_io = -1;
  unsigned batch = 256;
  std::size_t max_write_buffer = 64u << 20;
  bool verbose = false;
};

// Two threads, two lock-free rings:
//
//   sockets --> [I/O thread] --in_--> [matching thread] --out_--> [I/O thread] --> sockets
//                                            |
//                                         journal
//
// The matching thread is the only owner of engine state. Per batch of inputs
// it (1) appends them to the journal, (2) applies them, staging outputs,
// (3) writes the journal, (4) publishes the outputs. So no client ever sees
// the effect of an input that would be lost by a crash of the process.
class Server {
 public:
  explicit Server(const ServerConfig& cfg);
  ~Server();
  void run();  // blocks until stop()
  void stop() noexcept { running_.store(false); }
  bool listening() const noexcept { return listening_.load(); }

 private:
  struct InMsg {
    SessionId session;
    std::uint16_t len;
    std::byte data[50];
  };
  struct OutMsg {
    SessionId target;
    std::uint16_t len;
    std::byte data[82];
  };
  static_assert(sizeof(InMsg) == 56 && sizeof(OutMsg) == 88);

  struct RingSink {
    Server* server;
    bool muted = false;
    void emit(SessionId target, const void* frame, std::size_t len);
  };

  void recover();
  void matching_loop();
  void io_loop();
  void flush_batch();
  void take_snapshot();
  void reap_snapshot(bool block);

  ServerConfig cfg_;
  RingSink sink_;
  Engine<RingSink> engine_;
  JournalWriter journal_;
  SpscRing<InMsg, 1u << 16> in_;
  SpscRing<OutMsg, 1u << 18> out_;
  double tsc_per_ns_ = 1.0;
  std::uint64_t snapshot_backoff_ = 0;
  int snapshot_pid_ = 0;
  std::uint64_t snapshot_seq_ = 0;
  std::uint64_t snapshot_started_ns_ = 0;
  std::string segment_;  // journal file currently appended to
  bool journaling_ = false;  // appending inputs (off: no journal, or safety valve tripped)
  SessionId first_session_ = 1;

  std::atomic<bool> running_{true};
  std::atomic<bool> listening_{false};
  std::atomic<std::uint32_t> connections_{0};
  std::atomic<bool> io_sleeping_{false};
  std::atomic<bool> match_sleeping_{false};
  int wake_io_fd_ = -1;
  std::mutex park_mu_;
  std::condition_variable park_cv_;
};

}  // namespace flint

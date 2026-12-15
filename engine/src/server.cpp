#include "server.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sched.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#include <x86intrin.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <deque>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <unordered_set>

namespace flint {

namespace {

std::uint64_t wall_ns() noexcept {
  timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return std::uint64_t(ts.tv_sec) * 1'000'000'000ull + std::uint64_t(ts.tv_nsec);
}

std::uint64_t mono_ns() noexcept {
  timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return std::uint64_t(ts.tv_sec) * 1'000'000'000ull + std::uint64_t(ts.tv_nsec);
}

// rdtsc -> ns conversion, calibrated once against CLOCK_MONOTONIC.
double calibrate_tsc_per_ns() {
  const std::uint64_t t0 = mono_ns(), c0 = __rdtsc();
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  const std::uint64_t t1 = mono_ns(), c1 = __rdtsc();
  return double(c1 - c0) / double(t1 - t0);
}

void pin_thread(int cpu, const char* name) {
  pthread_setname_np(pthread_self(), name);
  if (cpu < 0) return;
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  if (pthread_setaffinity_np(pthread_self(), sizeof set, &set) != 0)
    std::fprintf(stderr, "flint: could not pin %s to cpu %d\n", name, cpu);
}

}  // namespace

// ---------------------------------------------------------------------------
// Output sink used by the matching thread: stages frames into the outbound
// ring; Server::flush_batch() publishes them after the journal write.

void Server::RingSink::emit(SessionId target, const void* frame, std::size_t len) {
  if (muted) return;
  OutMsg* slot;
  while ((slot = server->out_.claim()) == nullptr) {
    // Ring full of unpublished frames: publish what we have so the I/O thread
    // can drain it. Keeps the write-ahead rule (journal first) intact.
    server->flush_batch();
    _mm_pause();
  }
  slot->target = target;
  slot->len = std::uint16_t(len);
  std::memcpy(slot->data, frame, len);
  server->out_.stage();
}

// ---------------------------------------------------------------------------

Server::Server(const ServerConfig& cfg) : cfg_(cfg), sink_{this}, engine_(cfg.engine, sink_) {
  tsc_per_ns_ = calibrate_tsc_per_ns();
  wake_io_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (wake_io_fd_ < 0) throw std::runtime_error("eventfd");
}

Server::~Server() {
  if (wake_io_fd_ >= 0) ::close(wake_io_fd_);
}

void Server::recover() {
  if (cfg_.journal_path.empty()) return;
  sink_.muted = true;
  const auto t0 = mono_ns();
  const std::string snap_path = cfg_.journal_path + ".snap";

  // 1. Latest snapshot, if any.
  std::vector<std::byte> snap;
  if (read_snapshot(snap_path, snap)) {
    ByteReader r(snap.data(), snap.size());
    if (!engine_.load(r)) throw std::runtime_error("snapshot " + snap_path + " does not match the configuration");
    std::fprintf(stderr, "flint: loaded snapshot at seq=%llu (%zu bytes)\n", (unsigned long long)engine_.in_seq(),
                 snap.size());
  }
  const std::uint64_t snap_seq = engine_.in_seq();

  // 2. Every journal segment in order. Each starts with a base record; records
  //    the snapshot already covers (segments a crashed snapshot did not get to
  //    delete) are skipped by sequence number. Any hole is fatal: better to
  //    refuse to start than to trade on a book that silently lost inputs.
  const std::vector<std::string> segments = list_segments(cfg_.journal_path);
  std::uint64_t seq = 0, applied = 0, skipped = 0;
  bool gap = false;
  ReplayResult last{};
  for (std::size_t i = 0; i < segments.size(); ++i) {
    last = replay_journal(segments[i], [&](SessionId s, const std::byte* f, std::uint16_t len) {
      if (std::uint8_t(f[2]) == kJournalBase && len == 16) {
        std::uint64_t base;
        std::memcpy(&base, f + 8, 8);
        if (base > std::max(seq, snap_seq)) gap = true;
        seq = base;
        return;
      }
      if (++seq <= snap_seq) {
        ++skipped;
        return;
      }
      if (seq != engine_.in_seq() + 1) gap = true;
      engine_.apply(s, f, len, 0);
      ++applied;
    });
    if (last.truncated_tail && i + 1 != segments.size())
      throw std::runtime_error("corrupt journal segment " + segments[i] + " (not the last one)");
  }
  if (gap) throw std::runtime_error("journal does not continue the snapshot (missing inputs)");
  sink_.muted = false;
  std::fprintf(stderr,
               "flint: replayed %llu inputs from %zu segment(s) (%llu already in snapshot) in %.1f ms, seq=%llu "
               "resting=%llu%s\n",
               (unsigned long long)applied, segments.size(), (unsigned long long)skipped,
               double(mono_ns() - t0) / 1e6, (unsigned long long)engine_.in_seq(),
               (unsigned long long)engine_.resting(), last.truncated_tail ? ", dropped torn tail" : "");

  // 3. Continue in the last segment (its torn tail truncated) or start one.
  if (!segments.empty()) {
    segment_ = segments.back();
    if (!journal_.open(segment_, last.valid_bytes)) throw std::runtime_error("cannot open journal " + segment_);
    if (last.valid_bytes == 0) journal_.append_base(engine_.in_seq());
  } else {
    segment_ = segment_path(cfg_.journal_path, engine_.in_seq());
    if (!journal_.open(segment_, 0)) throw std::runtime_error("cannot open journal " + segment_);
    journal_.append_base(engine_.in_seq());
  }

  // Connections from the previous run are gone: close their sessions through
  // the regular, journaled input path so cancel-on-disconnect applies and the
  // journal stays a complete description of history.
  for (SessionId s : engine_.open_sessions()) {
    wire::Header h{std::uint16_t(sizeof(wire::Header)), wire::kDisconnect, wire::kVersion, 0};
    journal_.append(s, &h, sizeof h);
    engine_.apply(s, reinterpret_cast<const std::byte*>(&h), sizeof h, wall_ns());
  }
  out_.publish();
  journal_.sync();
  journaling_ = true;
}

// Background snapshot, the Redis BGSAVE way. On the matching thread, between
// batches (engine quiescent): rotate the journal to a new segment starting at
// the current sequence S, then fork(). The child owns a copy-on-write image of
// the engine at exactly S: it serializes it, writes the snapshot atomically
// and deletes the segments the snapshot now covers, then exits. The parent
// pays only for fork() (page-table copy) and for the first write to each page
// while the child runs. glibc makes malloc usable in the child of a
// multi-threaded parent; the child touches nothing else that another thread
// could have locked.
void Server::take_snapshot() {
  if (snapshot_pid_ > 0) return;  // one at a time
  const auto t0 = mono_ns();
  const std::uint64_t s = engine_.in_seq();
  const std::string next = segment_path(cfg_.journal_path, s);
  if (!journal_.rotate(next, s, cfg_.durability == Durability::Fsync)) {
    std::fprintf(stderr, "flint: cannot rotate journal to %s: %s\n", next.c_str(), std::strerror(errno));
    snapshot_backoff_ = journal_.bytes_written() + cfg_.snapshot_bytes;
    return;
  }
  const std::string keep = next;
  segment_ = next;
  const pid_t pid = ::fork();
  if (pid == 0) {
    // Child: single thread, copy-on-write view of the engine at seq s.
    ByteWriter w;
    w.buffer().reserve(32u << 20);
    engine_.save(w);
    if (!write_snapshot(cfg_.journal_path + ".snap", w.buffer())) ::_exit(1);
    for (const std::string& seg : list_segments(cfg_.journal_path))
      if (seg != keep) ::unlink(seg.c_str());
    ::_exit(0);
  }
  if (pid < 0) {
    std::fprintf(stderr, "flint: fork for snapshot failed: %s\n", std::strerror(errno));
    snapshot_backoff_ = journal_.bytes_written() + cfg_.snapshot_bytes;
    return;
  }
  snapshot_pid_ = pid;
  snapshot_seq_ = s;
  snapshot_started_ns_ = t0;
  snapshot_backoff_ = 0;
  if (cfg_.verbose)
    std::fprintf(stderr, "flint: snapshot at seq=%llu forked (pid %d) in %.2f ms\n", (unsigned long long)s, pid,
                 double(mono_ns() - t0) / 1e6);
}

void Server::reap_snapshot(bool block) {
  if (snapshot_pid_ <= 0) return;
  int status = 0;
  const pid_t r = ::waitpid(snapshot_pid_, &status, block ? 0 : WNOHANG);
  if (r == 0) return;
  const bool ok = r == snapshot_pid_ && WIFEXITED(status) && WEXITSTATUS(status) == 0;
  std::fprintf(stderr, "flint: snapshot at seq=%llu %s after %.1f ms\n", (unsigned long long)snapshot_seq_,
               ok ? "written, old segments removed" : "FAILED, segments kept",
               double(mono_ns() - snapshot_started_ns_) / 1e6);
  snapshot_pid_ = 0;
}

void Server::flush_batch() {
  if (journal_.is_open() && journal_.pending()) {
    if (cfg_.durability == Durability::Fsync) journal_.sync(); else journal_.flush();
  }
  if (out_.has_staged()) {
    out_.publish();
    // Dekker-style handshake with the I/O thread's sleep flag.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (io_sleeping_.load(std::memory_order_relaxed)) {
      const std::uint64_t one = 1;
      [[maybe_unused]] auto n = ::write(wake_io_fd_, &one, sizeof one);
    }
  }
}

void Server::matching_loop() {
  pin_thread(cfg_.cpu_match, "flint-match");
  Histogram window;
  std::uint64_t msgs_window = 0;
  const std::uint64_t tsc_second = std::uint64_t(tsc_per_ns_ * 1e9);
  std::uint64_t next_stats = __rdtsc() + tsc_second;
  std::uint64_t idle_since = 0;

  while (running_.load(std::memory_order_relaxed)) {
    unsigned n = 0;
    const InMsg* m;
    if ((m = in_.front()) != nullptr) {
      const std::uint64_t ts = wall_ns();  // one wall-clock read per batch
      do {
        if (journaling_) journal_.append(m->session, m->data, m->len);
        const std::uint64_t c0 = __rdtsc();
        engine_.apply(m->session, reinterpret_cast<const std::byte*>(m->data), m->len, ts);
        const std::uint64_t c1 = __rdtsc();
        window.record(std::uint64_t(double(c1 - c0) / tsc_per_ns_));
        in_.pop();
      } while (++n < cfg_.batch && (m = in_.front()) != nullptr);
      msgs_window += n;
      if (cfg_.conflate) engine_.end_batch();
      flush_batch();
      idle_since = 0;
      if (journaling_ && journal_.bytes_written() > std::max(cfg_.snapshot_bytes, snapshot_backoff_))
        take_snapshot();
      // Safety valve: if snapshots keep failing, the current segment grows
      // without bound (and with the journal on tmpfs, that is RAM). Past 8x
      // the snapshot size, stop journaling and keep trading: losing
      // durability for the rest of this run beats taking the host down.
      if (journaling_ && journal_.bytes_written() > 8 * cfg_.snapshot_bytes) {
        journal_.sync();
        journaling_ = false;
        std::fprintf(stderr, "flint: JOURNAL SUSPENDED at seq=%llu: segment passed %llu MiB, snapshots failing\n",
                     (unsigned long long)engine_.in_seq(), (unsigned long long)(8 * cfg_.snapshot_bytes >> 20));
      }  // returns at once; serialization runs in a forked child
    }

    const std::uint64_t now = __rdtsc();
    if (now >= next_stats) {
      StatsSnapshot s;
      s.msgs_last_sec = msgs_window;
      s.p50_ns = std::uint32_t(window.quantile(0.50));
      s.p99_ns = std::uint32_t(window.quantile(0.99));
      s.p999_ns = std::uint32_t(window.quantile(0.999));
      s.max_ns = std::uint32_t(window.max());
      s.sessions = connections_.load(std::memory_order_relaxed);
      engine_.emit_stats(s, wall_ns());
      flush_batch();
      if (cfg_.verbose)
        std::fprintf(stderr, "flint: %llu msg/s p50=%uns p99=%uns p99.9=%uns max=%uns resting=%llu\n",
                     (unsigned long long)msgs_window, s.p50_ns, s.p99_ns, s.p999_ns, s.max_ns,
                     (unsigned long long)engine_.resting());
      reap_snapshot(false);
      window.reset();
      msgs_window = 0;
      next_stats = now + tsc_second;
    }

    if (n == 0 && !cfg_.busy_poll) {
      // Spin briefly (keeps latency low under bursty load), then park.
      if (idle_since == 0) idle_since = now;
      if (now - idle_since < std::uint64_t(tsc_per_ns_ * 200'000)) {
        _mm_pause();
        continue;
      }
      if (journal_.is_open() && journal_.pending()) flush_batch();
      std::unique_lock lk(park_mu_);
      match_sleeping_.store(true, std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (in_.front() == nullptr)
        park_cv_.wait_for(lk, std::chrono::milliseconds(20));
      match_sleeping_.store(false, std::memory_order_relaxed);
    } else if (n == 0) {
      _mm_pause();
    }
  }
  flush_batch();
  if (journal_.is_open()) journal_.sync();
  reap_snapshot(true);
}

// ---------------------------------------------------------------------------
// I/O thread: epoll, framing, fan-out. Never touches engine state.

namespace {

struct Conn {
  int fd = -1;
  SessionId session = 0;
  bool market_data = false;
  bool stats = false;
  bool want_write = false;
  bool in_dirty = false;
  bool doomed = false;  // slow consumer or write error: close on next flush
  std::vector<std::byte> rbuf;
  std::size_t rlen = 0;
  std::vector<std::byte> wbuf;
  std::size_t woff = 0;
};

constexpr std::size_t kReadBuf = 64 * 1024;

}  // namespace

void Server::io_loop() {
  pin_thread(cfg_.cpu_io, "flint-io");

  const int lfd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  int one = 1;
  ::setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(cfg_.port);
  if (::inet_pton(AF_INET, cfg_.bind.c_str(), &addr.sin_addr) != 1) throw std::runtime_error("bad --bind");
  if (::bind(lfd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0 || ::listen(lfd, 128) != 0)
    throw std::runtime_error(std::string("listen: ") + std::strerror(errno));
  std::fprintf(stderr, "flint: listening on %s:%u\n", cfg_.bind.c_str(), cfg_.port);
  listening_.store(true);

  const int ep = ::epoll_create1(EPOLL_CLOEXEC);
  epoll_event ev{};
  ev.events = EPOLLIN;
  ev.data.u64 = 0;  // listener
  ::epoll_ctl(ep, EPOLL_CTL_ADD, lfd, &ev);
  ev.data.u64 = ~0ull;  // wakeup eventfd
  ::epoll_ctl(ep, EPOLL_CTL_ADD, wake_io_fd_, &ev);

  std::unordered_map<SessionId, Conn> conns;  // owns the connections (node-stable)
  std::vector<Conn*> by_id;                    // session id -> Conn*, O(1) on the hot path
  std::unordered_set<SessionId> md_subs, stats_subs;
  std::vector<Conn*> md_list, stats_list;      // flat copies of the sets for fan-out
  // Market data is the bulk of the output and identical for every
  // subscriber: consecutive frames are gathered here and appended to each
  // subscriber's buffer with one copy per batch instead of one per frame.
  std::vector<std::byte> md_batch;
  md_batch.reserve(512 * 1024);
  auto conn_of = [&](SessionId s) -> Conn* { return s < by_id.size() ? by_id[s] : nullptr; };
  auto rebuild_lists = [&] {
    md_list.clear();
    stats_list.clear();
    for (SessionId s : md_subs) md_list.push_back(conn_of(s));
    for (SessionId s : stats_subs) stats_list.push_back(conn_of(s));
  };
  std::deque<SessionId> pending_disconnects;  // waiting for inbound ring space
  SessionId next_session = first_session_;

  auto close_conn = [&](SessionId s, const char* why) {
    auto it = conns.find(s);
    if (it == conns.end()) return;
    if (cfg_.verbose) std::fprintf(stderr, "flint: session %u closed (%s)\n", s, why);
    ::close(it->second.fd);
    conns.erase(it);
    if (s < by_id.size()) by_id[s] = nullptr;
    md_subs.erase(s);
    stats_subs.erase(s);
    rebuild_lists();
    connections_.store(std::uint32_t(conns.size()), std::memory_order_relaxed);
    pending_disconnects.push_back(s);
  };

  auto wake_matcher = [&] {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (match_sleeping_.load(std::memory_order_relaxed)) {
      std::lock_guard lk(park_mu_);
      park_cv_.notify_one();
    }
  };

  auto push_input = [&](SessionId s, const void* frame, std::size_t len) -> bool {
    InMsg* slot = in_.claim();
    if (!slot) return false;
    slot->session = s;
    slot->len = std::uint16_t(len);
    std::memcpy(slot->data, frame, len);
    in_.commit();
    return true;
  };

  // Parse as many complete frames as the inbound ring accepts. Returns false
  // on a protocol error.
  auto parse = [&](Conn& c) -> bool {
    std::size_t off = 0;
    bool pushed = false;
    while (c.rlen - off >= sizeof(wire::Header)) {
      wire::Header h;
      std::memcpy(&h, c.rbuf.data() + off, sizeof h);
      if (h.length < sizeof(wire::Header) || h.length > wire::kMaxFrame || h.version != wire::kVersion) return false;
      const std::size_t want = wire::inbound_size(h.type);
      if (want == 0) {
        // Unknown type with a sane length: skip it (forward compatibility).
        if (c.rlen - off < h.length) break;
        off += h.length;
        continue;
      }
      if (h.length != want) return false;
      if (c.rlen - off < want) break;
      if (!push_input(c.session, c.rbuf.data() + off, want)) break;  // backpressure
      pushed = true;
      off += want;
    }
    if (off) {
      std::memmove(c.rbuf.data(), c.rbuf.data() + off, c.rlen - off);
      c.rlen -= off;
    }
    if (pushed) wake_matcher();
    return true;
  };

  std::vector<SessionId> dirty;  // conns with output queued this round

  auto queue_write = [&](Conn& c, const void* p, std::size_t n) {
    if (!c.in_dirty) {
      c.in_dirty = true;
      dirty.push_back(c.session);
    }
    if (c.doomed) return;
    if (c.wbuf.size() - c.woff + n > cfg_.max_write_buffer) {
      c.doomed = true;  // slow consumer: never let one client stall the rest
      return;
    }
    const auto* b = static_cast<const std::byte*>(p);
    c.wbuf.insert(c.wbuf.end(), b, b + n);
  };

  std::vector<epoll_event> events(256);
  std::uint64_t last_activity = mono_ns();

  while (running_.load(std::memory_order_relaxed)) {
    // 1. Decide whether we may block. Busy-poll right after activity.
    int timeout = 0;
    if (!cfg_.busy_poll && mono_ns() - last_activity > 200'000) {
      io_sleeping_.store(true, std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (out_.front() == nullptr && pending_disconnects.empty()) timeout = 50;
    }
    const int n = ::epoll_wait(ep, events.data(), int(events.size()), timeout);
    io_sleeping_.store(false, std::memory_order_relaxed);
    bool active = n > 0;

    for (int i = 0; i < n; ++i) {
      const std::uint64_t key = events[std::size_t(i)].data.u64;
      if (key == ~0ull) {
        std::uint64_t v;
        [[maybe_unused]] auto r = ::read(wake_io_fd_, &v, sizeof v);
        continue;
      }
      if (key == 0) {
        for (;;) {
          const int fd = ::accept4(lfd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
          if (fd < 0) break;
          ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
          const SessionId s = next_session++;
          Conn& c = conns[s];
          c.fd = fd;
          c.session = s;
          if (by_id.size() <= s) by_id.resize(std::size_t(s) + 1024, nullptr);
          by_id[s] = &c;
          c.rbuf.resize(kReadBuf);
          epoll_event cev{};
          cev.events = EPOLLIN | EPOLLRDHUP;
          cev.data.u64 = s;
          ::epoll_ctl(ep, EPOLL_CTL_ADD, fd, &cev);
          connections_.store(std::uint32_t(conns.size()), std::memory_order_relaxed);
          if (cfg_.verbose) std::fprintf(stderr, "flint: session %u connected\n", s);
        }
        continue;
      }
      const SessionId s = SessionId(key);
      auto it = conns.find(s);
      if (it == conns.end()) continue;
      Conn& c = it->second;
      const std::uint32_t evs = events[std::size_t(i)].events;
      if ((evs & EPOLLOUT) && !c.in_dirty) {
        c.in_dirty = true;
        dirty.push_back(s);
      }
      if (evs & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
        bool closed = false;
        while (c.rlen < c.rbuf.size()) {
          const ssize_t r = ::recv(c.fd, c.rbuf.data() + c.rlen, c.rbuf.size() - c.rlen, 0);
          if (r > 0) {
            c.rlen += std::size_t(r);
            continue;
          }
          if (r == 0 || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) closed = true;
          break;
        }
        if (!parse(c)) {
          close_conn(s, "protocol error");
          continue;
        }
        if (closed) close_conn(s, "peer closed");
      }
    }

    // 2. Retry frames left in read buffers by backpressure, and disconnects.
    std::vector<SessionId> bad;
    for (auto& [s, c] : conns)
      if (c.rlen >= sizeof(wire::Header) && !parse(c)) bad.push_back(s);
    for (SessionId s : bad) close_conn(s, "protocol error");
    while (!pending_disconnects.empty()) {
      wire::Header h{std::uint16_t(sizeof(wire::Header)), wire::kDisconnect, wire::kVersion, 0};
      if (!push_input(pending_disconnects.front(), &h, sizeof h)) break;
      pending_disconnects.pop_front();
      wake_matcher();
    }

    // 3. Drain engine output and route it.
    auto flush_md = [&] {
      if (md_batch.empty()) return;
      for (Conn* c : md_list) queue_write(*c, md_batch.data(), md_batch.size());
      md_batch.clear();
    };
    for (unsigned k = 0; k < 65536; ++k) {
      const OutMsg* m = out_.front();
      if (!m) break;
      active = true;
      if (m->target == kTargetMarketData) {
        if (!md_list.empty()) {
          md_batch.insert(md_batch.end(), m->data, m->data + m->len);
          if (md_batch.size() >= 256 * 1024) flush_md();
        }
      } else if (m->target == kTargetStats) {
        for (Conn* c : stats_list) queue_write(*c, m->data, m->len);
      } else if (Conn* cp = conn_of(m->target)) {
        Conn& c = *cp;
        // Keep each connection's stream in engine order: market data gathered
        // so far goes out before this private frame.
        if (c.market_data || m->data[2] == std::byte{wire::kHelloAck}) flush_md();
        if (m->data[2] == std::byte{wire::kHelloAck}) {
          // Subscriptions start exactly here in the output stream: the
          // snapshot that follows and every later delta are consistent.
          const auto ack = wire::read<wire::HelloAck>(m->data);
          if (ack.flags & wire::kFlagMarketData) {
            md_subs.insert(c.session);
            c.market_data = true;
          }
          if (ack.flags & wire::kFlagStats) stats_subs.insert(c.session);
          rebuild_lists();
        }
        queue_write(c, m->data, m->len);
      }
      out_.pop();
    }
    flush_md();

    // 4. Flush socket writes.
    for (SessionId s : dirty) {
      Conn* cp = conn_of(s);
      if (!cp) continue;
      Conn& c = *cp;
      c.in_dirty = false;
      if (c.doomed) {
        close_conn(s, "slow consumer");
        continue;
      }
      while (c.woff < c.wbuf.size()) {
        const ssize_t w = ::send(c.fd, c.wbuf.data() + c.woff, c.wbuf.size() - c.woff, MSG_NOSIGNAL);
        if (w > 0) {
          c.woff += std::size_t(w);
          continue;
        }
        if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
        if (w < 0 && errno == EINTR) continue;
        c.doomed = true;  // hard error
        break;
      }
      if (c.doomed) {
        close_conn(s, "write error");
        continue;
      }
      if (c.woff == c.wbuf.size()) {
        c.wbuf.clear();
        c.woff = 0;
      } else if (c.woff > c.wbuf.size() - c.woff) {
        // Compact only once the sent prefix outweighs what is left to move.
        c.wbuf.erase(c.wbuf.begin(), c.wbuf.begin() + std::ptrdiff_t(c.woff));
        c.woff = 0;
      }
      const bool need_out = c.woff < c.wbuf.size();
      if (need_out != c.want_write) {
        c.want_write = need_out;
        epoll_event cev{};
        cev.events = EPOLLIN | EPOLLRDHUP | (need_out ? EPOLLOUT : 0u);
        cev.data.u64 = s;
        ::epoll_ctl(ep, EPOLL_CTL_MOD, c.fd, &cev);
      }
    }
    dirty.clear();
    if (active) last_activity = mono_ns();
  }

  for (auto& [s, c] : conns) ::close(c.fd);
  ::close(ep);
  ::close(lfd);
}

void Server::run() {
  recover();
  engine_.set_conflate(cfg_.conflate);
  first_session_ = engine_.max_session() + 1;  // before the matching thread owns the engine
  std::thread match([this] { matching_loop(); });
  std::thread io([this] {
    try {
      io_loop();
    } catch (const std::exception& e) {
      std::fprintf(stderr, "flint: io thread: %s\n", e.what());
      running_.store(false);
    }
  });
  io.join();
  match.join();
}

}  // namespace flint

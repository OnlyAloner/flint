#pragma once

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <string>
#include <vector>

#include "flint/types.hpp"

namespace flint {

std::uint32_t crc32c(const void* data, std::size_t n, std::uint32_t crc = 0) noexcept;

// Append-only input journal (event sourcing). The matching engine is a pure
// function of its input sequence, so persisting *inputs* is enough to rebuild
// the exact book, order ids and sequence numbers after a crash.
//
// Record layout (little-endian):
//   u32 crc32c   over the 8 header bytes that follow + payload
//   u32 session
//   u16 length   of payload (one wire frame)
//   u16 reserved
//   payload
//
// Writes go to a user-space buffer that is handed to the kernel when full or
// on flush(); fsync is a separate, explicit policy decision (see DESIGN.md).
class JournalWriter {
 public:
  JournalWriter() = default;
  ~JournalWriter();
  JournalWriter(const JournalWriter&) = delete;
  JournalWriter& operator=(const JournalWriter&) = delete;

  // Opens for append, truncating to `valid_bytes` first (drops a torn tail).
  bool open(const std::string& path, std::uint64_t valid_bytes, std::size_t buffer_bytes = 1 << 20);
  bool is_open() const noexcept { return fd_ >= 0; }

  void append(SessionId session, const void* frame, std::uint16_t len);
  // Base record: the next record in this file is input number base_seq + 1.
  void append_base(std::uint64_t base_seq);
  // Close the current file (after flushing it) and continue in a new one.
  bool rotate(const std::string& new_path, std::uint64_t base_seq, bool fsync_old);
  void flush();  // write(2) the buffer
  void sync();   // flush + fdatasync
  bool pending() const noexcept { return used_ != 0; }
  std::uint64_t bytes_written() const noexcept { return written_; }

 private:
  int fd_ = -1;
  std::vector<std::byte> buf_;
  std::size_t used_ = 0;
  std::uint64_t written_ = 0;
};

// Journal-internal record type (never on the wire): segment base sequence.
inline constexpr std::uint8_t kJournalBase = 0x7E;

// Snapshots: written to `path.tmp`, fsynced, renamed over `path` (atomic on
// POSIX). Layout: "FLNTSNP1" | u64 payload length | payload | u32 crc32c.
bool write_snapshot(const std::string& path, const std::vector<std::byte>& payload);
// Returns false if the snapshot is missing or fails its checks.
bool read_snapshot(const std::string& path, std::vector<std::byte>& payload);

// The journal is a sequence of segment files `<prefix>.<base_seq, 20 digits>`
// (plus, for compatibility, a bare `<prefix>` from older versions, which
// sorts first). Snapshots let older segments be deleted.
std::string segment_path(const std::string& prefix, std::uint64_t base_seq);
std::vector<std::string> list_segments(const std::string& prefix);

struct ReplayResult {
  std::uint64_t records = 0;
  std::uint64_t valid_bytes = 0;  // offset of the first bad/torn record
  bool truncated_tail = false;
};

// Reads records in order and calls fn(session, frame, len) for each valid
// one. Stops at the first record whose CRC or length does not check out.
ReplayResult replay_journal(const std::string& path,
                            const std::function<void(SessionId, const std::byte*, std::uint16_t)>& fn);

}  // namespace flint

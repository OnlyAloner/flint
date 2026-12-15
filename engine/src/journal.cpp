#include "flint/journal.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <filesystem>
#include <cerrno>
#include <cstring>
#include <stdexcept>

#if defined(__SSE4_2__)
#include <nmmintrin.h>
#endif

#include "flint/protocol.hpp"

namespace flint {

namespace {

constexpr std::size_t kRecHeader = 12;

#if !defined(__SSE4_2__)
constexpr std::array<std::uint32_t, 256> make_crc_table() {
  std::array<std::uint32_t, 256> t{};
  for (std::uint32_t i = 0; i < 256; ++i) {
    std::uint32_t c = i;
    for (int k = 0; k < 8; ++k) c = (c & 1) ? (c >> 1) ^ 0x82F63B78u : c >> 1;
    t[i] = c;
  }
  return t;
}
constexpr auto kCrcTable = make_crc_table();
#endif

void write_all(int fd, const std::byte* p, std::size_t n) {
  while (n > 0) {
    const ssize_t w = ::write(fd, p, n);
    if (w < 0) {
      if (errno == EINTR) continue;
      throw std::runtime_error(std::string("journal write: ") + std::strerror(errno));
    }
    p += w;
    n -= std::size_t(w);
  }
}

}  // namespace

std::uint32_t crc32c(const void* data, std::size_t n, std::uint32_t crc) noexcept {
  const auto* p = static_cast<const std::uint8_t*>(data);
  crc = ~crc;
#if defined(__SSE4_2__)
  while (n >= 8) {
    std::uint64_t v;
    std::memcpy(&v, p, 8);
    crc = std::uint32_t(_mm_crc32_u64(crc, v));
    p += 8;
    n -= 8;
  }
  while (n--) crc = _mm_crc32_u8(crc, *p++);
#else
  while (n--) crc = kCrcTable[(crc ^ *p++) & 0xFF] ^ (crc >> 8);
#endif
  return ~crc;
}

JournalWriter::~JournalWriter() {
  if (fd_ >= 0) {
    try {
      sync();
    } catch (...) {
    }
    ::close(fd_);
  }
}

bool JournalWriter::open(const std::string& path, std::uint64_t valid_bytes, std::size_t buffer_bytes) {
  fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
  if (fd_ < 0) return false;
  if (::ftruncate(fd_, off_t(valid_bytes)) != 0 || ::lseek(fd_, off_t(valid_bytes), SEEK_SET) < 0) {
    ::close(fd_);
    fd_ = -1;
    return false;
  }
  buf_.resize(buffer_bytes);
  used_ = 0;
  written_ = valid_bytes;
  return true;
}

void JournalWriter::append(SessionId session, const void* frame, std::uint16_t len) {
  const std::size_t need = kRecHeader + len;
  if (used_ + need > buf_.size()) flush();
  std::byte* r = buf_.data() + used_;
  const std::uint16_t reserved = 0;
  std::memcpy(r + 4, &session, 4);
  std::memcpy(r + 8, &len, 2);
  std::memcpy(r + 10, &reserved, 2);
  std::memcpy(r + kRecHeader, frame, len);
  const std::uint32_t crc = crc32c(r + 4, need - 4);
  std::memcpy(r, &crc, 4);
  used_ += need;
}

void JournalWriter::append_base(std::uint64_t base_seq) {
  struct {
    wire::Header h;
    std::uint64_t base;
  } rec{{16, kJournalBase, wire::kVersion, 0}, base_seq};
  append(0, &rec, sizeof rec);
}

bool JournalWriter::rotate(const std::string& new_path, std::uint64_t base_seq, bool fsync_old) {
  if (fsync_old) sync(); else flush();
  const int fd = ::open(new_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) return false;
  ::close(fd_);
  fd_ = fd;
  written_ = 0;
  append_base(base_seq);
  flush();
  return true;
}

std::string segment_path(const std::string& prefix, std::uint64_t base_seq) {
  char buf[32];
  std::snprintf(buf, sizeof buf, ".%020llu", static_cast<unsigned long long>(base_seq));
  return prefix + buf;
}

std::vector<std::string> list_segments(const std::string& prefix) {
  namespace fs = std::filesystem;
  const fs::path pp(prefix);
  const fs::path dir = pp.has_parent_path() ? pp.parent_path() : fs::path(".");
  const std::string base = pp.filename().string();
  std::vector<std::pair<std::uint64_t, std::string>> segs;
  std::error_code ec;
  if (fs::exists(pp, ec)) segs.emplace_back(0, prefix);  // legacy single file first
  for (const auto& e : fs::directory_iterator(dir, ec)) {
    const std::string name = e.path().filename().string();
    if (name.size() != base.size() + 21 || name.compare(0, base.size() + 1, base + ".") != 0) continue;
    const std::string digits = name.substr(base.size() + 1);
    if (digits.find_first_not_of("0123456789") != std::string::npos) continue;
    segs.emplace_back(std::stoull(digits) + 1, e.path().string());  // +1 keeps legacy (0) first
  }
  std::sort(segs.begin(), segs.end());
  std::vector<std::string> out;
  for (auto& [k, path] : segs) out.push_back(path);
  return out;
}

bool write_snapshot(const std::string& path, const std::vector<std::byte>& payload) {
  const std::string tmp = path + ".tmp";
  const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) return false;
  const std::uint64_t n = payload.size();
  const std::uint32_t crc = crc32c(payload.data(), payload.size());
  try {
    write_all(fd, reinterpret_cast<const std::byte*>("FLNTSNP1"), 8);
    write_all(fd, reinterpret_cast<const std::byte*>(&n), 8);
    write_all(fd, payload.data(), payload.size());
    write_all(fd, reinterpret_cast<const std::byte*>(&crc), 4);
  } catch (...) {
    ::close(fd);
    return false;
  }
  const bool ok = ::fsync(fd) == 0;
  ::close(fd);
  if (!ok || ::rename(tmp.c_str(), path.c_str()) != 0) return false;
  // Make the rename itself durable.
  const auto slash = path.find_last_of('/');
  const std::string dir = slash == std::string::npos ? "." : path.substr(0, slash == 0 ? 1 : slash);
  if (const int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC); dfd >= 0) {
    ::fsync(dfd);
    ::close(dfd);
  }
  return true;
}

namespace {
std::vector<std::byte> read_file(const std::string& path, bool& exists) {
  std::vector<std::byte> data;
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  exists = fd >= 0;
  if (fd < 0) return data;
  std::array<std::byte, 1 << 16> chunk;
  for (;;) {
    const ssize_t n = ::read(fd, chunk.data(), chunk.size());
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) break;
    data.insert(data.end(), chunk.begin(), chunk.begin() + n);
  }
  ::close(fd);
  return data;
}
}  // namespace

bool read_snapshot(const std::string& path, std::vector<std::byte>& payload) {
  bool exists;
  const auto data = read_file(path, exists);
  if (!exists || data.size() < 20 || std::memcmp(data.data(), "FLNTSNP1", 8) != 0) return false;
  std::uint64_t n;
  std::memcpy(&n, data.data() + 8, 8);
  if (n != data.size() - 20) return false;
  std::uint32_t crc;
  std::memcpy(&crc, data.data() + 16 + n, 4);
  if (crc32c(data.data() + 16, n) != crc) return false;
  payload.assign(data.begin() + 16, data.begin() + 16 + std::ptrdiff_t(n));
  return true;
}

void JournalWriter::flush() {
  if (used_ == 0 || fd_ < 0) return;
  write_all(fd_, buf_.data(), used_);
  written_ += used_;
  used_ = 0;
}

void JournalWriter::sync() {
  flush();
  if (fd_ >= 0) ::fdatasync(fd_);
}

ReplayResult replay_journal(const std::string& path,
                            const std::function<void(SessionId, const std::byte*, std::uint16_t)>& fn) {
  ReplayResult res;
  bool exists;
  const std::vector<std::byte> data = read_file(path, exists);
  if (!exists) return res;  // no journal yet: empty state

  std::size_t off = 0;
  while (off + kRecHeader <= data.size()) {
    const std::byte* r = data.data() + off;
    std::uint32_t crc, session;
    std::uint16_t len;
    std::memcpy(&crc, r, 4);
    std::memcpy(&session, r + 4, 4);
    std::memcpy(&len, r + 8, 2);
    if (len < sizeof(wire::Header) || len > wire::kMaxFrame || off + kRecHeader + len > data.size()) break;
    if (crc32c(r + 4, kRecHeader - 4 + len) != crc) break;
    fn(session, r + kRecHeader, len);
    off += kRecHeader + len;
    ++res.records;
  }
  res.valid_bytes = off;
  res.truncated_tail = off != data.size();
  return res;
}

}  // namespace flint

#include "flint/journal.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <array>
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
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) return res;  // no journal yet: empty state

  std::vector<std::byte> data;
  std::array<std::byte, 1 << 16> chunk;
  for (;;) {
    const ssize_t n = ::read(fd, chunk.data(), chunk.size());
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) break;
    data.insert(data.end(), chunk.begin(), chunk.begin() + n);
  }
  ::close(fd);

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

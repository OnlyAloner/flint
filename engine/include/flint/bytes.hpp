#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <vector>

namespace flint {

// Minimal binary (de)serialization for snapshots: trivially copyable values,
// little-endian host, bounds-checked reads.
class ByteWriter {
 public:
  template <class T>
  void put(const T& v) {
    static_assert(std::is_trivially_copyable_v<T>);
    const auto* p = reinterpret_cast<const std::byte*>(&v);
    buf_.insert(buf_.end(), p, p + sizeof(T));
  }
  template <class T>
  void put_array(const T* data, std::size_t n) {
    static_assert(std::is_trivially_copyable_v<T>);
    put<std::uint64_t>(n);
    const auto* p = reinterpret_cast<const std::byte*>(data);
    buf_.insert(buf_.end(), p, p + n * sizeof(T));
  }
  std::vector<std::byte>& buffer() noexcept { return buf_; }

 private:
  std::vector<std::byte> buf_;
};

class ByteReader {
 public:
  ByteReader(const std::byte* p, std::size_t n) : p_(p), end_(p + n) {}
  template <class T>
  bool get(T& v) {
    static_assert(std::is_trivially_copyable_v<T>);
    if (std::size_t(end_ - p_) < sizeof(T)) return false;
    std::memcpy(&v, p_, sizeof(T));
    p_ += sizeof(T);
    return true;
  }
  template <class T>
  bool get_array(std::vector<T>& out, std::size_t max_n) {
    std::uint64_t n;
    if (!get(n) || n > max_n || std::size_t(end_ - p_) / sizeof(T) < n) return false;
    out.resize(n);
    std::memcpy(out.data(), p_, n * sizeof(T));
    p_ += n * sizeof(T);
    return true;
  }
  bool done() const noexcept { return p_ == end_; }

 private:
  const std::byte* p_;
  const std::byte* end_;
};

}  // namespace flint

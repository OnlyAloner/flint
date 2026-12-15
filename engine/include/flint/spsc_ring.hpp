#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>

namespace flint {

inline constexpr std::size_t kCacheLine = 64;

// Bounded single-producer / single-consumer queue.
//
// * head and tail live on separate cache lines (no false sharing);
// * each side keeps a cached copy of the other side's index and only reloads
//   the shared atomic when the cache says "full"/"empty" — in steady state a
//   push or pop touches no cache line owned by the other core;
// * acquire/release only, no CAS: the single-writer rule makes every index
//   update a plain store.
template <class T, std::size_t Capacity>
class SpscRing {
  static_assert(std::is_trivially_copyable_v<T>);
  static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0, "capacity must be a power of two");
  static constexpr std::size_t kMask = Capacity - 1;

 public:
  SpscRing() : slots_(std::make_unique<T[]>(Capacity)) {}

  // Producer side ------------------------------------------------------------

  // Returns a slot to fill, or nullptr if full. Must be followed by commit().
  T* claim() noexcept {
    const std::size_t t = prod_.tail;
    if (t - prod_.head_cache == Capacity) {
      prod_.head_cache = head_.load(std::memory_order_acquire);
      if (t - prod_.head_cache == Capacity) return nullptr;
    }
    return &slots_[t & kMask];
  }
  void commit() noexcept { tail_.store(++prod_.tail, std::memory_order_release); }

  // Batched publication: fill several slots with claim() + stage(), then make
  // them all visible with one release store in publish(). Lets the matching
  // thread hold back a batch of outputs until its journal write is done.
  void stage() noexcept { ++prod_.tail; }
  void publish() noexcept { tail_.store(prod_.tail, std::memory_order_release); }
  bool has_staged() const noexcept { return tail_.load(std::memory_order_relaxed) != prod_.tail; }

  bool try_push(const T& v) noexcept {
    T* s = claim();
    if (!s) return false;
    *s = v;
    commit();
    return true;
  }

  // Consumer side ------------------------------------------------------------

  // Returns the oldest element, or nullptr if empty. Must be followed by pop().
  const T* front() noexcept {
    const std::size_t h = cons_.head;
    if (h == cons_.tail_cache) {
      cons_.tail_cache = tail_.load(std::memory_order_acquire);
      if (h == cons_.tail_cache) return nullptr;
    }
    return &slots_[h & kMask];
  }
  void pop() noexcept { head_.store(++cons_.head, std::memory_order_release); }

  bool empty() const noexcept {
    return head_.load(std::memory_order_acquire) == tail_.load(std::memory_order_acquire);
  }
  static constexpr std::size_t capacity() noexcept { return Capacity; }

 private:
  struct alignas(kCacheLine) ProducerState {
    std::size_t tail = 0;
    std::size_t head_cache = 0;
  };
  struct alignas(kCacheLine) ConsumerState {
    std::size_t head = 0;
    std::size_t tail_cache = 0;
  };

  alignas(kCacheLine) std::atomic<std::size_t> head_{0};
  alignas(kCacheLine) std::atomic<std::size_t> tail_{0};
  ProducerState prod_;
  ConsumerState cons_;
  std::unique_ptr<T[]> slots_;
};

}  // namespace flint

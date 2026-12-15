// End-to-end matching benchmark: pushes a synthetic flow through the full
// Engine (decode, validate, match, encode every output frame) and reports
// throughput and per-input latency percentiles measured with rdtsc.
#include <x86intrin.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

#include "flint/engine.hpp"
#include "flint/histogram.hpp"
#include "flow.hpp"

using namespace flint;

namespace {

struct CountingSink {
  std::uint64_t frames = 0, bytes = 0;
  alignas(64) std::byte last[128];
  void emit(SessionId, const void* f, std::size_t n) {
    ++frames;
    bytes += n;
    std::memcpy(last, f, n);  // pay for the copy a real sink would do
  }
};

double tsc_per_ns() {
  using clk = std::chrono::steady_clock;
  const auto t0 = clk::now();
  const auto c0 = __rdtsc();
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  const auto c1 = __rdtsc();
  const auto t1 = clk::now();
  return double(c1 - c0) / double(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
}

}  // namespace

int main(int argc, char** argv) {
  std::size_t n = 10'000'000;
  if (argc > 1) n = std::strtoull(argv[1], nullptr, 10);
  const double tpn = tsc_per_ns();
  std::fprintf(stderr, "generating %zu inputs...\n", n);
  const auto flow = bench::make_flow(n, 2026);

  CountingSink sink;
  Engine<CountingSink> eng(EngineConfig{1, 1u << 18, 1u << 22}, sink);

  // Warm-up pass over the first 10% (page faults, branch predictors).
  Histogram h;
  const std::size_t warm = n / 10;
  for (std::size_t i = 0; i < warm; ++i) eng.apply(flow[i].session, flow[i].data, flow[i].len, 0);

  const auto t0 = std::chrono::steady_clock::now();
  for (std::size_t i = warm; i < n; ++i) {
    const auto c0 = __rdtsc();
    eng.apply(flow[i].session, flow[i].data, flow[i].len, 0);
    const auto c1 = __rdtsc();
    h.record(std::uint64_t(double(c1 - c0) / tpn));
  }
  const auto t1 = std::chrono::steady_clock::now();
  const double secs = std::chrono::duration<double>(t1 - t0).count();
  const double measured = double(n - warm);

  // Pure throughput pass without per-op timing overhead.
  CountingSink sink2;
  Engine<CountingSink> eng2(EngineConfig{1, 1u << 18, 1u << 22}, sink2);
  const auto t2 = std::chrono::steady_clock::now();
  for (std::size_t i = 0; i < n; ++i) eng2.apply(flow[i].session, flow[i].data, flow[i].len, 0);
  const auto t3 = std::chrono::steady_clock::now();
  const double secs2 = std::chrono::duration<double>(t3 - t2).count();

  std::printf("inputs          %zu (%.0f measured after warm-up)\n", n, measured);
  std::printf("trades          %llu\n", (unsigned long long)eng.trades_total());
  std::printf("output frames   %llu (%.1f MB)\n", (unsigned long long)sink.frames, double(sink.bytes) / 1e6);
  std::printf("resting at end  %llu\n", (unsigned long long)eng.resting());
  std::printf("throughput      %.2f M inputs/s (untimed pass), %.2f M/s (timed)\n", double(n) / secs2 / 1e6,
              measured / secs / 1e6);
  std::printf("latency ns      p50 %llu | p90 %llu | p99 %llu | p99.9 %llu | p99.99 %llu | max %llu\n",
              (unsigned long long)h.quantile(0.5), (unsigned long long)h.quantile(0.9),
              (unsigned long long)h.quantile(0.99), (unsigned long long)h.quantile(0.999),
              (unsigned long long)h.quantile(0.9999), (unsigned long long)h.max());
  return 0;
}

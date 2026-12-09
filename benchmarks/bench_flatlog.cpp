#include "flatlog/flatlog.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

using namespace flatlog;

namespace {

// Simulated 48-byte POD trading order event
struct BenchOrder {
  static constexpr uint16_t kTypeId = 1;

  uint64_t order_id;
  int64_t price;
  int32_t qty;
  uint32_t side;
  std::array<char, 16> symbol;
  uint64_t client_ts;
};
static_assert(sizeof(BenchOrder) == 48);
static_assert(LogEvent<BenchOrder>);

constexpr std::array<char, 16> kSymbol{"IF2612"};

void pin_thread_to_core(int core_id) {
#if defined(__linux__)
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  CPU_SET(core_id, &cpuset);
  pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
#else
  (void)core_id;
#endif
}

// Measure back-to-back rdtsc() overhead to avoid skewing nanosecond readings
uint64_t measure_rdtsc_overhead() {
  constexpr int kSamples = 10000;
  std::vector<uint64_t> diffs;
  diffs.reserve(kSamples);
  for (int i = 0; i < kSamples; ++i) {
    uint64_t t0 = rdtsc();
    uint64_t t1 = rdtsc();
    if (t1 >= t0)
      diffs.push_back(t1 - t0);
  }
  std::sort(diffs.begin(), diffs.end());
  return diffs[diffs.size() / 2]; // Median
}

void print_percentiles(const std::string &title, std::vector<uint64_t> &ticks,
                       uint64_t rdtsc_overhead, double tsc_ghz) {
  std::sort(ticks.begin(), ticks.end());
  auto to_ns = [&](size_t idx) -> double {
    uint64_t raw = ticks[std::min(idx, ticks.size() - 1)];
    uint64_t net = (raw > rdtsc_overhead) ? (raw - rdtsc_overhead) : 0;
    return static_cast<double>(net) / tsc_ghz;
  };

  const size_t n = ticks.size();
  std::cout << "\n=== " << title << " (n=" << n << ") ===\n"
            << std::fixed << std::setprecision(1)
            << "  Min    : " << std::setw(8) << to_ns(0) << " ns\n"
            << "  P50    : " << std::setw(8) << to_ns(n * 50 / 100) << " ns\n"
            << "  P90    : " << std::setw(8) << to_ns(n * 90 / 100) << " ns\n"
            << "  P99    : " << std::setw(8) << to_ns(n * 99 / 100) << " ns\n"
            << "  P99.9  : " << std::setw(8) << to_ns(n * 999 / 1000) << " ns\n"
            << "  P99.99 : " << std::setw(8) << to_ns(n * 9999 / 10000)
            << " ns\n"
            << "  Max    : " << std::setw(8) << to_ns(n - 1) << " ns\n";
}

} // namespace

int main() {
  auto prod = Logger::create("bench", {.capacity = 16 * 1024 * 1024});
  auto channel = Channel::open(prod.name());
  const double tsc_ghz = cached_tsc_calibration().tsc_ghz;
  const uint64_t rdtsc_overhead = measure_rdtsc_overhead();

  std::cout << "flatlog benchmark | tsc_ghz=" << std::fixed
            << std::setprecision(3) << tsc_ghz
            << " | rdtsc_overhead=" << rdtsc_overhead << " ticks\n";

  std::atomic<bool> stop_consumer{false};
  std::atomic<uint64_t> consumed_count{0};

  // Background consumer thread pinned to Core 2 (simulates flatlogd draining the ring)
  std::thread consumer_thread([&] {
    pin_thread_to_core(2);
    Record rec;
    while (!stop_consumer.load(std::memory_order_relaxed)) {
      if (channel.try_read(rec)) {
        channel.consume();
        consumed_count.fetch_add(1, std::memory_order_relaxed);
      }
    }
    while (channel.try_read(rec)) {
      channel.consume();
      consumed_count.fetch_add(1, std::memory_order_relaxed);
    }
  });

  // Pin producer to Core 1
  pin_thread_to_core(1);

  // 1. Warmup (100k writes to warm branch predictors, caches, and CPU frequency)
  for (uint64_t i = 0; i < 100'000; ++i) {
    while (!prod.log(BenchOrder{.order_id = i,
                                .price = 10000,
                                .qty = 10,
                                .side = 1,
                                .symbol = kSymbol,
                                .client_ts = i})) {
      // Wait for consumer to drain
    }
  }

  // 2. Paced tail-latency benchmark (~1 us interval, 500k samples)
  {
    constexpr size_t kLatencySamples = 500'000;
    const uint64_t pace_ticks = static_cast<uint64_t>(1000.0 * tsc_ghz); // 1 us
    std::vector<uint64_t> lat_ticks;
    lat_ticks.reserve(kLatencySamples);

    for (size_t i = 0; i < kLatencySamples; ++i) {
      const uint64_t t0 = rdtsc();
      bool ok = prod.log(
          BenchOrder{.order_id = i,
                     .price = 10050,
                     .qty = 10,
                     .side = static_cast<uint32_t>(i & 1),
                     .symbol = kSymbol,
                     .client_ts = t0},
          t0);
      const uint64_t t1 = rdtsc();

      if (ok) {
        lat_ticks.push_back(t1 - t0);
      }

      // Busy-wait pacing to keep CPU at peak frequency (avoid C-state sleep)
      while (rdtsc() - t1 < pace_ticks) {
#if defined(__x86_64__) || defined(_M_X64)
        __builtin_ia32_pause();
#endif
      }
    }
    print_percentiles("Paced Latency (48B POD, 1M msg/s)", lat_ticks,
                      rdtsc_overhead, tsc_ghz);
  }

  // 3. Burst throughput benchmark (2M records at full speed)
  {
    constexpr uint64_t kBurstCount = 2'000'000;
    uint64_t dropped = 0;

    const uint64_t t_start = rdtsc();
    for (uint64_t i = 0; i < kBurstCount; ++i) {
      while (!prod.log(BenchOrder{.order_id = i,
                                  .price = 10050,
                                  .qty = 10,
                                  .side = 1,
                                  .symbol = kSymbol,
                                  .client_ts = i})) {
        ++dropped;
      }
    }
    const uint64_t t_end = rdtsc();

    const double elapsed_sec =
        static_cast<double>(t_end - t_start) / (tsc_ghz * 1e9);
    const double mops = (static_cast<double>(kBurstCount) / elapsed_sec) / 1e6;
    const double mbps =
        (static_cast<double>(kBurstCount * frame_size(sizeof(BenchOrder))) /
         elapsed_sec) /
        (1024.0 * 1024.0);

    std::cout << "\n=== Burst Throughput (48B POD, 64B Frame) ===\n"
              << std::fixed << std::setprecision(2)
              << "  Total      : " << kBurstCount << " msgs in "
              << elapsed_sec * 1e3 << " ms\n"
              << "  Throughput : " << mops << " M msgs/sec (" << mbps
              << " MB/sec)\n"
              << "  Retries    : " << dropped
              << " (ring buffer full backpressure)\n";
  }

  stop_consumer.store(true, std::memory_order_relaxed);
  consumer_thread.join();
  channel.unlink();
  return 0;
}

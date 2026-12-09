#pragma once

#include "flatlog/protocol.hpp"

#include <chrono>
#include <cstdint>
#include <thread>
#include <time.h>

#if defined(__x86_64__) || defined(_M_X64)
#include <x86intrin.h>
#endif

namespace flatlog {

// Read hardware timestamp counter (hot-path safe, ~5-10 ns)
[[nodiscard]] inline uint64_t rdtsc() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
  return __rdtsc();
#elif defined(__aarch64__)
  uint64_t val;
  asm volatile("mrs %0, cntvct_el0" : "=r"(val));
  return val;
#else
  return static_cast<uint64_t>(
      std::chrono::steady_clock::now().time_since_epoch().count());
#endif
}

// Serialized hardware timestamp read (cold-path calibration only; prevents OoO skew)
[[nodiscard]] inline uint64_t rdtsc_serialized() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
  _mm_lfence();
  const uint64_t val = __rdtsc();
  _mm_lfence();
  return val;
#elif defined(__aarch64__)
  uint64_t val;
  asm volatile("isb; mrs %0, cntvct_el0" : "=r"(val) : : "memory");
  return val;
#else
  return rdtsc();
#endif
}

// Wall-clock time in nanoseconds (startup calibration only; never call on hot path)
[[nodiscard]] inline uint64_t wall_time_ns() noexcept {
  timespec ts{};
  clock_gettime(CLOCK_REALTIME, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL +
         static_cast<uint64_t>(ts.tv_nsec);
}

[[nodiscard]] inline uint64_t mono_time_ns() noexcept {
  timespec ts{};
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL +
         static_cast<uint64_t>(ts.tv_nsec);
}

struct TscCalibration {
  uint64_t tsc_base{0};
  uint64_t wall_ns_base{0};
  double tsc_ghz{1.0};
};

// Calibrate TSC frequency at startup (20 ms default window for high accuracy)
[[nodiscard]] inline TscCalibration
calibrate_tsc(uint32_t sample_ms = 20) noexcept {
  const uint64_t t0_mono = mono_time_ns();
  const uint64_t c0 = rdtsc_serialized();

  std::this_thread::sleep_for(std::chrono::milliseconds(sample_ms));

  const uint64_t t1_mono = mono_time_ns();
  const uint64_t c1 = rdtsc_serialized();
  const uint64_t wall = wall_time_ns();

  const double elapsed_ns = static_cast<double>(t1_mono - t0_mono);
  const double ghz =
      (elapsed_ns > 0.0) ? static_cast<double>(c1 - c0) / elapsed_ns : 1.0;

  return TscCalibration{
      .tsc_base = c1,
      .wall_ns_base = wall,
      .tsc_ghz = ghz,
  };
}

// Process-wide cached TSC calibration (runs the 20 ms window once per process)
[[nodiscard]] inline const TscCalibration &cached_tsc_calibration() noexcept {
  static const TscCalibration kCal = calibrate_tsc();
  return kCal;
}

// Cold-path helper: convert a record's RDTSC tick count to wall-clock nanoseconds
[[nodiscard]] inline uint64_t tsc_to_wall_ns(uint64_t tsc,
                                             const ShmHeader &hdr) noexcept {
  const int64_t delta_ticks = static_cast<int64_t>(tsc - hdr.tsc_base);
  const int64_t delta_ns =
      static_cast<int64_t>(static_cast<double>(delta_ticks) / hdr.tsc_ghz);
  return static_cast<uint64_t>(static_cast<int64_t>(hdr.wall_ns_base) +
                               delta_ns);
}

} // namespace flatlog
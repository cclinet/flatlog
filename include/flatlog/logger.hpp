#pragma once

#include "flatlog/ring_buffer.hpp"
#include "flatlog/shm_region.hpp"
#include "flatlog/tsc_clock.hpp"

#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unistd.h>

namespace flatlog {

struct LoggerOptions {
  size_t capacity = 4 * 1024 * 1024; // ring bytes: power of 2, >= 4096
  bool lock_memory = true;           // best-effort mlock of the ring
};

// Producer side of one ring: owns the shared memory and the single Producer writing it.
// Use each Logger from one thread at a time. Move-only.
class Logger {
public:
  // Creates "/flatlog_<app>_<pid>_<n>" (matches flatlogd's default "flatlog_" prefix), where
  // n is the first free index. Prefaulting, mlock and the one-time 20 ms TSC calibration
  // happen here, so create Loggers before entering the hot path.
  // Throws std::invalid_argument for a bad app name or capacity, std::system_error on OS errors.
  [[nodiscard]] static Logger create(std::string_view app,
                                     const LoggerOptions &opts = {}) {
    if (app.empty() || app.find('/') != std::string_view::npos) {
      throw std::invalid_argument("Logger app name must be non-empty without '/'");
    }
    std::string base = "/flatlog_";
    base.append(app);
    base.push_back('_');
    base += std::to_string(getpid());
    base.push_back('_');
    // Rings left by an earlier process with the same (reused) PID keep their name until
    // flatlogd drains them, so skip taken indices instead of failing.
    for (unsigned n = 0; n < kMaxRingsPerApp; ++n) {
      if (auto region = detail::ShmRegion::try_create(base + std::to_string(n),
                                                      opts.capacity,
                                                      opts.lock_memory)) {
        return Logger(std::move(*region));
      }
    }
    throw std::runtime_error("no free shm name for " + base + "<n>");
  }

  // Log a strongly-typed POD event (use C++20 designated initializers).
  template <LogEvent T>
  [[nodiscard]] bool log(const T &ev, uint64_t tsc = rdtsc()) noexcept {
    return producer_.log(ev, tsc);
  }

  [[nodiscard]] bool log_text(std::string_view msg,
                              uint64_t tsc = rdtsc()) noexcept {
    return producer_.log_text(msg, tsc);
  }

  [[nodiscard]] bool log_bytes(uint16_t type_id,
                               std::span<const std::byte> data,
                               uint64_t tsc = rdtsc()) noexcept {
    return producer_.log_bytes(type_id, data, tsc);
  }

  // Zero-copy path: fill the returned span, then commit(). data() == nullptr means failure.
  [[nodiscard]] std::span<std::byte>
  reserve(uint16_t type_id, size_t payload_len,
          uint64_t tsc = rdtsc()) noexcept {
    return producer_.reserve(type_id, payload_len, tsc);
  }

  void commit() noexcept { producer_.commit(); }

  [[nodiscard]] size_t max_payload() const noexcept {
    return producer_.max_payload();
  }
  [[nodiscard]] uint64_t dropped() const noexcept {
    return producer_.dropped();
  }
  [[nodiscard]] const std::string &name() const noexcept {
    return region_.name();
  }

private:
  static constexpr unsigned kMaxRingsPerApp = 1024;

  explicit Logger(detail::ShmRegion region) noexcept
      : region_(std::move(region)),
        producer_(region_.header(), region_.data()) {}

  // Declaration order: producer_ points into region_'s mapping and is destroyed first.
  // Destroying region_ closes the fd, which releases the liveness lock (see ShmRegion).
  detail::ShmRegion region_;
  Producer producer_;
};

} // namespace flatlog

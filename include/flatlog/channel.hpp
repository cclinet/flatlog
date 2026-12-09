#pragma once

#include "flatlog/ring_buffer.hpp"
#include "flatlog/shm_region.hpp"
#include "flatlog/tsc_clock.hpp"

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>

namespace flatlog {

// Consumer side of one producer's ring: owns the mapping and the single Consumer reading it.
// Used by flatlogd; also usable for in-process draining (tests, benchmarks). Move-only.
class Channel {
public:
  // Attach to an existing ring by shm name (e.g. Logger::name()). Throws if the ring is
  // missing, still being initialized by its producer, or malformed.
  [[nodiscard]] static Channel open(std::string name) {
    return Channel(detail::ShmRegion::open(std::move(name)));
  }

  // Next record, transparently skipping wrap-around padding. false = empty or corrupted().
  // A returned record stays valid until consume().
  [[nodiscard]] bool try_read(Record &out) noexcept {
    return consumer_.try_read(out);
  }
  // Release the record from the last successful try_read(); otherwise a no-op.
  void consume() noexcept { consumer_.consume(); }

  // Invoke fn(const Record&) for up to max_batch records, consuming each one.
  template <typename Fn> size_t poll(Fn &&fn, size_t max_batch = 64) {
    return consumer_.poll(std::forward<Fn>(fn), max_batch);
  }

  // The ring held a frame that does not fit its bounds; the channel stops reading.
  [[nodiscard]] bool corrupted() const noexcept { return consumer_.corrupted(); }

  // false once the producer destroyed its Logger or its process died (by any means).
  // After it returns false, an empty try_read() means the ring is fully drained.
  [[nodiscard]] bool producer_alive() const noexcept {
    return region_.producer_alive();
  }

  // Producer drops (ring full or oversized payload) not yet returned by an earlier call.
  // The reported watermark lives in the ring, so a restarted consumer does not repeat it.
  [[nodiscard]] uint64_t take_new_drops() noexcept {
    ShmHeader *h = region_.header();
    const uint64_t total = h->dropped_count.load(std::memory_order_relaxed);
    const uint64_t reported = h->dropped_reported.load(std::memory_order_relaxed);
    if (total <= reported) {
      return 0;
    }
    h->dropped_reported.store(total, std::memory_order_relaxed);
    return total - reported;
  }

  [[nodiscard]] uint64_t to_wall_ns(uint64_t tsc) const noexcept {
    return tsc_to_wall_ns(tsc, *region_.header());
  }
  [[nodiscard]] uint32_t producer_pid() const noexcept {
    return region_.header()->producer_pid;
  }
  [[nodiscard]] uint64_t producer_tid() const noexcept {
    return region_.header()->producer_tid;
  }
  [[nodiscard]] const std::string &name() const noexcept { return region_.name(); }

  // Remove the ring's name. Call after producer_alive() is false and the ring is drained.
  void unlink() noexcept { region_.unlink(); }

private:
  explicit Channel(detail::ShmRegion region) noexcept
      : region_(std::move(region)),
        consumer_(region_.header(), region_.data()) {}

  // Declaration order: consumer_ points into region_'s mapping and is destroyed first.
  detail::ShmRegion region_;
  Consumer consumer_;
};

} // namespace flatlog

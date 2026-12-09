#pragma once

#include "flatlog/protocol.hpp"
#include "flatlog/tsc_clock.hpp"

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

namespace flatlog {

// Zero-copy consumer record handle (valid until the next consume() call).
class Record {
public:
  Record() = default;

  [[nodiscard]] uint16_t type_id() const noexcept { return type_id_; }
  [[nodiscard]] uint64_t tsc() const noexcept { return tsc_; }
  [[nodiscard]] std::span<const std::byte> payload() const noexcept {
    return payload_;
  }
  [[nodiscard]] std::string_view text() const noexcept {
    return {reinterpret_cast<const char *>(payload_.data()), payload_.size()};
  }

  // Type- and bounds-checked value read via std::memcpy (safe in Release builds).
  template <LogEvent T> [[nodiscard]] std::optional<T> get() const noexcept {
    if (type_id_ != EventTraits<T>::type_id() || payload_.size() != sizeof(T)) {
      return std::nullopt;
    }
    T val{};
    std::memcpy(&val, payload_.data(), sizeof(T));
    return val;
  }

private:
  friend class Consumer;

  uint16_t type_id_{0};
  uint64_t tsc_{0};
  std::span<const std::byte> payload_{};
};

// Hot-path SPSC producer over a raw ring (single-threaded; never share across threads).
// Most code should use Logger, which owns the shared-memory mapping this points into.
class Producer {
public:
  Producer(ShmHeader *header, std::byte *data_buf) noexcept
      : header_(header), buf_(data_buf), mask_(header->capacity - 1),
        max_payload_(flatlog::max_payload(header->capacity)),
        cached_read_bytes_(header->read_bytes.load(std::memory_order_acquire)),
        pending_write_bytes_(
            header->write_bytes.load(std::memory_order_relaxed)) {
    assert(header_ != nullptr && buf_ != nullptr);
    assert(is_power_of_two(header_->capacity) &&
           header_->capacity >= kShmHeaderSize);
  }

  Producer(const Producer &) = delete;
  Producer &operator=(const Producer &) = delete;

  // A moved-from Producer holds null pointers, so any further use faults instead of
  // silently becoming a second writer on the same ring.
  Producer(Producer &&other) noexcept
      : header_(std::exchange(other.header_, nullptr)),
        buf_(std::exchange(other.buf_, nullptr)), mask_(other.mask_),
        max_payload_(other.max_payload_),
        cached_read_bytes_(other.cached_read_bytes_),
        pending_write_bytes_(other.pending_write_bytes_) {}

  Producer &operator=(Producer &&other) noexcept {
    if (this != &other) {
      header_ = std::exchange(other.header_, nullptr);
      buf_ = std::exchange(other.buf_, nullptr);
      mask_ = other.mask_;
      max_payload_ = other.max_payload_;
      cached_read_bytes_ = other.cached_read_bytes_;
      pending_write_bytes_ = other.pending_write_bytes_;
    }
    return *this;
  }

  // Low-level zero-copy reservation. Returns a writable span of exactly payload_len bytes,
  // or a span with data() == nullptr on failure (ring full or payload_len > max_payload()).
  // A successful reservation is published by commit(); a later reserve() replaces it.
  [[nodiscard]] std::span<std::byte>
  reserve(uint16_t type_id, size_t payload_len,
          uint64_t tsc = rdtsc()) noexcept {
    uint64_t w = header_->write_bytes.load(std::memory_order_relaxed);

    // Compare before narrowing to uint32_t. Bounding frames to cap / 2 guarantees that
    // wrap-around (tail_space + total_len < cap) can always succeed on an empty ring.
    if (payload_len > max_payload_) [[unlikely]] {
      return fail(w);
    }

    const uint64_t cap = mask_ + 1;
    const size_t total_len = frame_size(static_cast<uint32_t>(payload_len));
    uint64_t offset = w & mask_;
    const uint64_t tail_space = cap - offset;

    const bool need_skip = (tail_space < total_len);
    const uint64_t needed = need_skip ? (tail_space + total_len) : total_len;

    // 1. Check producer-local cached_read_bytes_ first to avoid cross-core cache misses.
    if (cap - (w - cached_read_bytes_) < needed) [[unlikely]] {
      cached_read_bytes_ =
          header_->read_bytes.load(std::memory_order_acquire);
      if (cap - (w - cached_read_bytes_) < needed) [[unlikely]] {
        return fail(w);
      }
    }

    // 2. Write Skip sentinel and wrap to offset 0 only after confirming sufficient total space.
    if (need_skip) [[unlikely]] {
      auto *skip_hdr = reinterpret_cast<RecordHeader *>(buf_ + offset);
      skip_hdr->payload_len =
          static_cast<uint32_t>(tail_space - sizeof(RecordHeader));
      skip_hdr->type_id = kTypeSkipSentinel;
      skip_hdr->reserved = 0;
      skip_hdr->tsc = 0;

      w += tail_space;
      offset = 0;
    }

    // 3. Write the actual record header.
    auto *rec_hdr = reinterpret_cast<RecordHeader *>(buf_ + offset);
    rec_hdr->payload_len = static_cast<uint32_t>(payload_len);
    rec_hdr->type_id = type_id;
    rec_hdr->reserved = 0;
    rec_hdr->tsc = tsc;

    pending_write_bytes_ = w + total_len;
    return {buf_ + offset + sizeof(RecordHeader), payload_len};
  }

  // Publish the last successful reserve() with one release store (covers the Skip sentinel too).
  // After a failed reserve() this re-stores the unchanged write cursor, so it is harmless.
  void commit() noexcept {
    header_->write_bytes.store(pending_write_bytes_, std::memory_order_release);
  }

  // Primary API: log a strongly-typed POD event (use C++20 designated initializers).
  template <LogEvent T>
  [[nodiscard]] bool log(const T &ev, uint64_t tsc = rdtsc()) noexcept {
    const auto slot = reserve(EventTraits<T>::type_id(), sizeof(T), tsc);
    if (slot.data() == nullptr) [[unlikely]] {
      return false;
    }
    std::memcpy(slot.data(), &ev, sizeof(T));
    commit();
    return true;
  }

  // Log a plain-text UTF-8 message.
  [[nodiscard]] bool log_text(std::string_view msg,
                              uint64_t tsc = rdtsc()) noexcept {
    return log_bytes(kTypeRawText,
                     std::as_bytes(std::span<const char>(msg.data(), msg.size())),
                     tsc);
  }

  // Log an arbitrary variable-length byte span.
  [[nodiscard]] bool log_bytes(uint16_t type_id,
                               std::span<const std::byte> data,
                               uint64_t tsc = rdtsc()) noexcept {
    const auto slot = reserve(type_id, data.size(), tsc);
    if (slot.data() == nullptr) [[unlikely]] {
      return false;
    }
    if (!data.empty()) {
      std::memcpy(slot.data(), data.data(), data.size());
    }
    commit();
    return true;
  }

  // Largest payload this ring accepts (frame_size(payload) <= capacity / 2).
  [[nodiscard]] size_t max_payload() const noexcept { return max_payload_; }

  [[nodiscard]] uint64_t dropped() const noexcept {
    return header_->dropped_count.load(std::memory_order_relaxed);
  }

private:
  [[nodiscard]] std::span<std::byte> fail(uint64_t w) noexcept {
    const uint64_t cur = header_->dropped_count.load(std::memory_order_relaxed);
    header_->dropped_count.store(cur + 1, std::memory_order_relaxed);
    pending_write_bytes_ = w; // a commit() after this failure publishes nothing new
    return {};
  }

  ShmHeader *header_;
  std::byte *buf_;
  uint64_t mask_;
  size_t max_payload_;
  uint64_t cached_read_bytes_;
  uint64_t pending_write_bytes_;
};

// SPSC consumer (single-threaded, zero-copy reads with bounds validation).
class Consumer {
public:
  Consumer(ShmHeader *header, const std::byte *data_buf) noexcept
      : header_(header), buf_(data_buf), mask_(header->capacity - 1),
        cap_(header->capacity),
        pending_read_bytes_(
            header->read_bytes.load(std::memory_order_relaxed)) {
    assert(header_ != nullptr && buf_ != nullptr);
    assert(is_power_of_two(cap_) && cap_ >= kShmHeaderSize);
  }

  Consumer(const Consumer &) = delete;
  Consumer &operator=(const Consumer &) = delete;

  // A moved-from Consumer holds null pointers, so any further use faults instead of
  // silently becoming a second reader on the same ring.
  Consumer(Consumer &&other) noexcept
      : header_(std::exchange(other.header_, nullptr)),
        buf_(std::exchange(other.buf_, nullptr)), mask_(other.mask_),
        cap_(other.cap_), cached_write_bytes_(other.cached_write_bytes_),
        pending_read_bytes_(other.pending_read_bytes_),
        corrupted_(other.corrupted_) {}

  Consumer &operator=(Consumer &&other) noexcept {
    if (this != &other) {
      header_ = std::exchange(other.header_, nullptr);
      buf_ = std::exchange(other.buf_, nullptr);
      mask_ = other.mask_;
      cap_ = other.cap_;
      cached_write_bytes_ = other.cached_write_bytes_;
      pending_read_bytes_ = other.pending_read_bytes_;
      corrupted_ = other.corrupted_;
    }
    return *this;
  }

  [[nodiscard]] bool corrupted() const noexcept { return corrupted_; }

  // Attempt to read the next record (transparently skips Skip sentinels).
  // Returns false if empty or if ring corruption is detected (check corrupted()).
  // On true, caller must call consume() before the next try_read().
  [[nodiscard]] bool try_read(Record &out) noexcept {
    uint64_t r = header_->read_bytes.load(std::memory_order_relaxed);
    // Until a record is returned, consume() re-stores the current cursor (a no-op).
    pending_read_bytes_ = r;
    if (corrupted_) [[unlikely]] {
      return false;
    }

    while (true) {
      if (r >= cached_write_bytes_) [[unlikely]] {
        cached_write_bytes_ =
            header_->write_bytes.load(std::memory_order_acquire);
        if (r >= cached_write_bytes_) {
          return false;
        }
      }

      const uint64_t offset = r & mask_;
      const uint64_t tail_avail = cap_ - offset;
      if (tail_avail < sizeof(RecordHeader)) [[unlikely]] {
        corrupted_ = true;
        return false;
      }

      const auto *hdr = reinterpret_cast<const RecordHeader *>(buf_ + offset);
      const uint32_t payload_len = hdr->payload_len;
      // Validate untrusted shared-memory payload_len before touching payload bytes.
      if (static_cast<size_t>(payload_len) > tail_avail - sizeof(RecordHeader))
          [[unlikely]] {
        corrupted_ = true;
        return false;
      }

      const size_t total_len = frame_size(payload_len);
      if (total_len > tail_avail || r + total_len > cached_write_bytes_)
          [[unlikely]] {
        corrupted_ = true;
        return false;
      }

      if (hdr->type_id == kTypeSkipSentinel) [[unlikely]] {
        r += total_len;
        header_->read_bytes.store(r, std::memory_order_release);
        pending_read_bytes_ = r;
        continue;
      }

      out.type_id_ = hdr->type_id;
      out.tsc_ = hdr->tsc;
      out.payload_ = {buf_ + offset + sizeof(RecordHeader), payload_len};
      pending_read_bytes_ = r + total_len;
      return true;
    }
  }

  // Release the record returned by the last successful try_read() back to the producer.
  // Without one (empty ring, already consumed, fresh consumer) this is a no-op.
  void consume() noexcept {
    header_->read_bytes.store(pending_read_bytes_, std::memory_order_release);
  }

  // Primary API: callback-based batch poll; guarantees consume() on every record.
  template <typename Fn>
  size_t poll(Fn &&fn, size_t max_batch = 64) noexcept(
      noexcept(fn(std::declval<const Record &>()))) {
    struct ConsumeGuard {
      Consumer *self;
      ~ConsumeGuard() noexcept { self->consume(); }
    };

    size_t count = 0;
    Record rec{};
    while (count < max_batch && try_read(rec)) {
      ConsumeGuard guard{this};
      fn(rec);
      ++count;
    }
    return count;
  }

private:
  ShmHeader *header_;
  const std::byte *buf_;
  uint64_t mask_;
  uint64_t cap_;
  uint64_t cached_write_bytes_{0};
  uint64_t pending_read_bytes_;
  bool corrupted_{false};
};

} // namespace flatlog

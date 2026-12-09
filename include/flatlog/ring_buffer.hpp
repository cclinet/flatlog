#pragma once

#include "flatlog/protocol.hpp"

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <type_traits>
#include <utility>

namespace flatlog {

// Zero-copy view returned to the consumer (valid until the next consume() call)
struct RecordView {
  const RecordHeader *header{nullptr};
  const std::byte *payload{nullptr};

  template <typename T>
    requires(std::is_trivially_copyable_v<T> && alignof(T) <= kRecordAlign)
  [[nodiscard]] const T &as_pod() const noexcept {
    assert(header != nullptr && header->payload_len == sizeof(T));
    return *reinterpret_cast<const T *>(payload);
  }

  // Strict-aliasing-safe value read via std::memcpy (zero overhead under -O2/-O3)
  template <typename T>
    requires(std::is_trivially_copyable_v<T> &&
             std::is_default_constructible_v<T>)
  [[nodiscard]] T read_pod() const noexcept {
    assert(header != nullptr && header->payload_len == sizeof(T));
    T val{};
    std::memcpy(&val, payload, sizeof(T));
    return val;
  }

  [[nodiscard]] std::span<const std::byte> as_bytes() const noexcept {
    return {payload, header->payload_len};
  }
};

// Hot-path SPSC producer view (single-threaded; never share across threads)
class RingBufferProducer {
public:
  RingBufferProducer(ShmHeader *header, std::byte *data_buf) noexcept
      : header_(header), buf_(data_buf), mask_(header->capacity - 1) {
    assert(header_ != nullptr && buf_ != nullptr);
    assert(is_power_of_two(header_->capacity) &&
           header_->capacity >= kShmHeaderSize);
  }

  // Reserve space and write the record header; returns payload pointer or nullptr if full/oversized
  [[nodiscard]] void *reserve(uint32_t payload_len, uint16_t type_id,
                              uint64_t tsc,
                              uint16_t flags = record_flags::kNone) noexcept {
    const size_t total_len = frame_size(payload_len);
    const uint64_t cap = header_->capacity;

    if (total_len > cap) [[unlikely]] {
      increment_dropped();
      return nullptr;
    }

    uint64_t w = header_->write_bytes.load(std::memory_order_relaxed);
    uint64_t offset = w & mask_;
    const uint64_t tail_space = cap - offset;

    const bool need_skip = (tail_space < total_len);
    const uint64_t needed = need_skip ? (tail_space + total_len) : total_len;

    // 1. Check cached read_bytes first to avoid cross-core cache misses
    if (cap - (w - header_->cached_read_bytes) < needed) [[unlikely]] {
      header_->cached_read_bytes =
          header_->read_bytes.load(std::memory_order_acquire);
      if (cap - (w - header_->cached_read_bytes) < needed) [[unlikely]] {
        increment_dropped();
        return nullptr; // Confirmed full; abort without writing a partial sentinel
      }
    }

    // 2. Write Skip sentinel and wrap to offset 0 only after confirming sufficient total space
    if (need_skip) [[unlikely]] {
      auto *skip_hdr = reinterpret_cast<RecordHeader *>(buf_ + offset);
      skip_hdr->payload_len =
          static_cast<uint32_t>(tail_space - sizeof(RecordHeader));
      skip_hdr->type_id = kTypeSkipSentinel;
      skip_hdr->flags = record_flags::kNone;
      skip_hdr->tsc = 0;

      w += tail_space;
      offset = 0;
    }

    // 3. Write the actual record header
    auto *rec_hdr = reinterpret_cast<RecordHeader *>(buf_ + offset);
    rec_hdr->payload_len = payload_len;
    rec_hdr->type_id = type_id;
    rec_hdr->flags = flags;
    rec_hdr->tsc = tsc;

    pending_write_bytes_ = w + total_len;
    return buf_ + offset + sizeof(RecordHeader);
  }

  // Publish atomically (if wrapped, both Skip sentinel and record are published by this single release store)
  void commit() noexcept {
    header_->write_bytes.store(pending_write_bytes_, std::memory_order_release);
  }

  // Convenience API 1: copy a POD struct into the ring buffer
  template <typename T>
    requires(std::is_trivially_copyable_v<T> && alignof(T) <= kRecordAlign)
  bool write_pod(uint16_t type_id, const T &data, uint64_t tsc) noexcept {
    void *ptr = reserve(static_cast<uint32_t>(sizeof(T)), type_id, tsc);
    if (!ptr) [[unlikely]]
      return false;
    std::memcpy(ptr, &data, sizeof(T));
    commit();
    return true;
  }

  // Convenience API 2: construct a POD struct in-place in shared memory, avoiding stack temporaries
  template <typename T, typename... Args>
    requires(std::is_trivially_copyable_v<T> && alignof(T) <= kRecordAlign)
  bool emplace_pod(uint16_t type_id, uint64_t tsc, Args &&...args) noexcept {
    void *ptr = reserve(static_cast<uint32_t>(sizeof(T)), type_id, tsc);
    if (!ptr) [[unlikely]]
      return false;
    new (ptr) T{std::forward<Args>(args)...};
    commit();
    return true;
  }

  // Convenience API 3: write an arbitrary variable-length byte span
  bool write_bytes(uint16_t type_id, std::span<const std::byte> bytes,
                   uint64_t tsc,
                   uint16_t flags = record_flags::kHasVarData) noexcept {
    void *ptr =
        reserve(static_cast<uint32_t>(bytes.size()), type_id, tsc, flags);
    if (!ptr) [[unlikely]]
      return false;
    if (!bytes.empty()) {
      std::memcpy(ptr, bytes.data(), bytes.size());
    }
    commit();
    return true;
  }

  [[nodiscard]] uint64_t dropped_count() const noexcept {
    return header_->dropped_count.load(std::memory_order_relaxed);
  }

private:
  void increment_dropped() noexcept {
    const uint64_t cur = header_->dropped_count.load(std::memory_order_relaxed);
    header_->dropped_count.store(cur + 1, std::memory_order_relaxed);
  }
  ShmHeader *header_;
  std::byte *buf_;
  uint64_t mask_;
  uint64_t pending_write_bytes_{0};
};

// SPSC consumer view (single-threaded, zero-copy reads)
class RingBufferConsumer {
public:
  RingBufferConsumer(ShmHeader *header, const std::byte *data_buf) noexcept
      : header_(header), buf_(data_buf), mask_(header->capacity - 1) {
    assert(header_ != nullptr && buf_ != nullptr);
    assert(is_power_of_two(header_->capacity) &&
           header_->capacity >= kShmHeaderSize);
  }

  // Attempt to read the next record (transparently skips Skip sentinels); returns false if empty
  [[nodiscard]] bool try_read(RecordView &out) noexcept {
    uint64_t r = header_->read_bytes.load(std::memory_order_relaxed);

    while (true) {
      if (r >= cached_write_bytes_) [[unlikely]] {
        cached_write_bytes_ =
            header_->write_bytes.load(std::memory_order_acquire);
        if (r >= cached_write_bytes_) {
          return false;
        }
      }

      const uint64_t offset = r & mask_;
      const auto *hdr = reinterpret_cast<const RecordHeader *>(buf_ + offset);
      const size_t total_len = frame_size(hdr->payload_len);

      if (hdr->type_id == kTypeSkipSentinel) [[unlikely]] {
        r += total_len;
        header_->read_bytes.store(r, std::memory_order_release);
        continue;
      }

      out.header = hdr;
      out.payload = buf_ + offset + sizeof(RecordHeader);
      pending_read_bytes_ = r + total_len;
      return true;
    }
  }

  // Mark the current record as consumed, reclaiming shared memory space for the producer
  void consume() noexcept {
    header_->read_bytes.store(pending_read_bytes_, std::memory_order_release);
  }

private:
  ShmHeader *header_;
  const std::byte *buf_;
  uint64_t mask_;
  uint64_t cached_write_bytes_{0};
  uint64_t pending_read_bytes_{0};
};

} // namespace flatlog

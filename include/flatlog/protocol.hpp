#pragma once

#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace flatlog {

inline constexpr uint64_t kShmMagic = 0x464C41544C4F4731ULL; // "FLATLOG1"
inline constexpr uint32_t kProtocolVersion = 1;
inline constexpr size_t kCacheLineSize = 64;
inline constexpr size_t kShmHeaderSize = 4096;
inline constexpr size_t kRecordAlign = 16;

// Reserved system event type ID range: [0xFF00, 0xFFFF].
// User-defined events must use [0, 0xFEFF].
inline constexpr uint16_t kReservedTypeBase = 0xFF00;
inline constexpr uint16_t kTypeSkipSentinel = 0xFFFF; // Wrap-around padding sentinel at buffer tail
inline constexpr uint16_t kTypeRawText = 0xFFFE;      // Plain-text log record
inline constexpr uint16_t kTypeDropped = 0xFFFD;      // System record: uint64_t dropped delta

// 16-byte record frame header, followed by payload_len bytes of payload + trailing alignment padding
struct alignas(8) RecordHeader {
  uint32_t payload_len; // Actual payload length in bytes (excluding 16B header and trailing padding)
  uint16_t type_id;     // Event type ID or system reserved type
  uint16_t reserved{0}; // Reserved for future use
  uint64_t tsc;         // Hardware RDTSC tick count at write time
};

static_assert(sizeof(RecordHeader) == 16,
              "RecordHeader must be exactly 16 bytes");
static_assert(std::is_trivially_copyable_v<RecordHeader>,
              "RecordHeader must be trivially copyable");

// 4KB shared memory control header (occupies Page 0; ring buffer data starts at Page 1)
struct alignas(kShmHeaderSize) ShmHeader {
  // --- Static metadata (written once at initialization; magic published last via release) ---
  std::atomic<uint64_t> magic{0};
  uint32_t version{0};
  uint32_t producer_pid{0}; // Producer PID (record metadata only; liveness uses the fd lock)
  uint64_t producer_tid{0}; // Producer thread TID (record metadata)
  uint64_t capacity{0};     // Data buffer capacity in bytes (power of 2, >= 4096)
  uint64_t tsc_base{0};     // Startup calibration anchor: RDTSC value
  uint64_t wall_ns_base{0}; // Startup calibration anchor: CLOCK_REALTIME in nanoseconds
  double tsc_ghz{0.0};      // Calibrated TSC frequency in GHz

  // --- Producer-exclusive cache line (prevents false sharing) ---
  alignas(kCacheLineSize) std::atomic<uint64_t> write_bytes{0};
  std::atomic<uint64_t> dropped_count{0};

  // --- Consumer-exclusive cache line (prevents false sharing) ---
  alignas(kCacheLineSize) std::atomic<uint64_t> read_bytes{0};
  // dropped_count value already reported to the log; lives in shared memory so a restarted
  // consumer does not report the same drops twice.
  std::atomic<uint64_t> dropped_reported{0};
};

static_assert(sizeof(ShmHeader) == kShmHeaderSize,
              "ShmHeader must occupy exactly 1 page (4096B)");
static_assert(std::is_standard_layout_v<ShmHeader>,
              "ShmHeader must have standard layout");
static_assert(std::atomic<uint64_t>::is_always_lock_free,
              "64-bit atomic must be lock-free");

// Compile-time / runtime alignment helper
[[nodiscard]] constexpr size_t
align_up(size_t n, size_t alignment = kRecordAlign) noexcept {
  return (n + alignment - 1) & ~(alignment - 1);
}

// Compute total bytes occupied by a record in the ring buffer (Header + Payload + Padding)
[[nodiscard]] constexpr size_t frame_size(uint32_t payload_len) noexcept {
  return align_up(sizeof(RecordHeader) + static_cast<size_t>(payload_len),
                  kRecordAlign);
}

// Maximum payload size guaranteed to fit without wrap-around livelock (frame_size <= capacity / 2)
[[nodiscard]] constexpr size_t max_payload(size_t capacity) noexcept {
  return (capacity / 2 > sizeof(RecordHeader))
             ? (capacity / 2 - sizeof(RecordHeader))
             : 0;
}

[[nodiscard]] constexpr bool is_power_of_two(size_t n) noexcept {
  return n > 0 && (n & (n - 1)) == 0;
}

// Trait binding a POD event struct to its uint16_t type_id.
// Defaults to T::kTypeId; specialize EventTraits<T> for third-party types.
template <typename T> struct EventTraits {
  static constexpr uint16_t type_id() noexcept
    requires requires {
      { T::kTypeId } -> std::convertible_to<uint16_t>;
    }
  {
    return static_cast<uint16_t>(T::kTypeId);
  }
};

// Concept for strongly-typed POD log events with compile-time type_id and alignment checks.
template <typename T>
concept LogEvent =
    std::is_trivially_copyable_v<T> && std::is_default_constructible_v<T> &&
    (alignof(T) <= kRecordAlign) &&
    requires {
      { EventTraits<T>::type_id() } -> std::convertible_to<uint16_t>;
    } && (EventTraits<T>::type_id() < kReservedTypeBase);

// --- On-disk binary log (.flog) format ---
inline constexpr uint64_t kFileMagic = 0x464C4F4742494E31ULL; // "FLOGBIN1"

struct alignas(8) FileHeader {
  uint64_t magic{kFileMagic};
  uint32_t version{kProtocolVersion};
  uint32_t reserved{0};
  uint64_t created_wall_ns{0};
};
static_assert(sizeof(FileHeader) == 24);

// On-disk record header (followed tightly by payload_len bytes with no padding)
struct alignas(8) DiskRecordHeader {
  uint64_t wall_ns;      // Calibrated wall-clock timestamp (nanoseconds)
  uint32_t pid;          // Producer PID
  uint32_t payload_len;  // Payload length in bytes
  uint64_t tid;          // Producer TID
  uint16_t type_id;      // Event type ID or system reserved type
  uint16_t reserved0{0}; // Reserved for future use
  uint32_t reserved1{0}; // Reserved for future use
};
static_assert(sizeof(DiskRecordHeader) == 32);

} // namespace flatlog

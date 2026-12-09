#pragma once

// Internal: POSIX shared-memory ring ownership. Use Logger (producer) or Channel (consumer).

#include "flatlog/protocol.hpp"
#include "flatlog/tsc_clock.hpp"

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <system_error>
#include <unistd.h>
#include <utility>

#if defined(__linux__)
#include <sys/syscall.h>
#elif defined(__APPLE__)
#include <pthread.h>
#endif

namespace flatlog {

inline uint64_t current_tid() noexcept {
#if defined(__linux__)
  return static_cast<uint64_t>(syscall(SYS_gettid));
#elif defined(__APPLE__)
  uint64_t tid = 0;
  pthread_threadid_np(nullptr, &tid);
  return tid;
#else
  return 0;
#endif
}

namespace detail {

[[noreturn]] inline void throw_errno(int err, const char *what) {
  throw std::system_error(err, std::generic_category(), what);
}

// RAII owner of one shared-memory ring: its fd and its mapping.
//
// Producer liveness: the creating process holds flock(LOCK_EX) on its fd for the ring's whole
// life. The kernel releases it when that fd is closed, including when the process dies from
// any signal, so a consumer that acquires the lock knows no further commit can ever happen.
// Unlike kill(pid, 0) this cannot be fooled by PID reuse. flock locks belong to the open file
// description, so a fork()ed child that inherits the fd keeps the lock held until it exits too
// (reaping is delayed, never premature). shm_open sets FD_CLOEXEC, so exec() drops it.
//
// Moving keeps the mapping address, so pointers into the ring stay valid.
class ShmRegion {
public:
  ShmRegion() = default;
  ~ShmRegion() { reset(); }

  ShmRegion(const ShmRegion &) = delete;
  ShmRegion &operator=(const ShmRegion &) = delete;

  ShmRegion(ShmRegion &&other) noexcept
      : name_(std::move(other.name_)), fd_(std::exchange(other.fd_, -1)),
        addr_(std::exchange(other.addr_, nullptr)),
        size_(std::exchange(other.size_, 0)) {}

  ShmRegion &operator=(ShmRegion &&other) noexcept {
    if (this != &other) {
      reset();
      name_ = std::move(other.name_);
      fd_ = std::exchange(other.fd_, -1);
      addr_ = std::exchange(other.addr_, nullptr);
      size_ = std::exchange(other.size_, 0);
    }
    return *this;
  }

  // Create, lock, prefault and initialize a new ring. Returns std::nullopt if `name` already
  // exists (O_EXCL never overwrites an undrained ring); throws std::system_error otherwise.
  [[nodiscard]] static std::optional<ShmRegion>
  try_create(std::string name, size_t capacity, bool lock_memory) {
    if (!is_power_of_two(capacity) || capacity < kShmHeaderSize) {
      throw std::invalid_argument("ring capacity must be a power of 2 and >= 4096");
    }

    const int fd = shm_open(name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0660);
    if (fd < 0) {
      if (errno == EEXIST) {
        return std::nullopt;
      }
      throw_errno(errno, "shm_open(create)");
    }

    ShmRegion r;
    r.name_ = std::move(name);
    r.fd_ = fd;
    const size_t total_size = kShmHeaderSize + capacity;
    try {
      // Taken before the header is published, so any consumer that can see a valid ring
      // also sees the producer as alive.
      if (flock(fd, LOCK_EX | LOCK_NB) != 0) {
        throw_errno(errno, "flock");
      }
      if (ftruncate(fd, static_cast<off_t>(total_size)) != 0) {
        throw_errno(errno, "ftruncate");
      }
      r.map(total_size);
    } catch (...) {
      r.unlink();
      throw;
    }

    // Explicit page-by-page prefaulting to eliminate minor page faults on the hot path.
    auto *bytes = static_cast<std::byte *>(r.addr_);
    for (size_t i = 0; i < total_size; i += 4096) {
      bytes[i] = std::byte{0};
    }
    if (lock_memory) {
      // Best effort: silently skipped when RLIMIT_MEMLOCK is exceeded.
      (void)mlock(r.addr_, total_size);
    }

    const auto &cal = cached_tsc_calibration();
    auto *hdr = new (r.addr_) ShmHeader{};
    hdr->version = kProtocolVersion;
    hdr->producer_pid = static_cast<uint32_t>(getpid());
    hdr->producer_tid = current_tid();
    hdr->capacity = capacity;
    hdr->tsc_base = cal.tsc_base;
    hdr->wall_ns_base = cal.wall_ns_base;
    hdr->tsc_ghz = cal.tsc_ghz;
    // Publish magic last so open() never observes partially initialized metadata.
    hdr->magic.store(kShmMagic, std::memory_order_release);

    return std::optional<ShmRegion>(std::move(r));
  }

  // Attach to an existing ring. Throws if it is missing, still initializing, or malformed.
  [[nodiscard]] static ShmRegion open(std::string name) {
    const int fd = shm_open(name.c_str(), O_RDWR, 0);
    if (fd < 0) {
      throw_errno(errno, "shm_open(open)");
    }
    ShmRegion r;
    r.name_ = std::move(name);
    r.fd_ = fd;

    struct stat st{};
    if (fstat(fd, &st) != 0) {
      throw_errno(errno, "fstat");
    }
    const auto total_size = static_cast<size_t>(st.st_size);
    if (total_size < kShmHeaderSize * 2) {
      throw std::runtime_error("shm ring too small (not initialized yet?): " + r.name_);
    }
    r.map(total_size);

    const ShmHeader *hdr = r.header();
    if (hdr->magic.load(std::memory_order_acquire) != kShmMagic ||
        hdr->version != kProtocolVersion) {
      throw std::runtime_error("shm ring magic or version mismatch: " + r.name_);
    }
    if (!is_power_of_two(hdr->capacity) || hdr->capacity < kShmHeaderSize ||
        total_size != kShmHeaderSize + hdr->capacity || !(hdr->tsc_ghz > 0.0)) {
      throw std::runtime_error("shm ring capacity or tsc_ghz invalid: " + r.name_);
    }
    return r;
  }

  // Consumer side: true while the creating process holds its lock. Once this returns false
  // the producer can never commit again, so an empty read after it means fully drained.
  // Never call it on the producer's own region (it would downgrade the producer's lock).
  [[nodiscard]] bool producer_alive() const noexcept {
    // Success means the exclusive lock is gone; we keep the shared lock, so later calls agree.
    // EWOULDBLOCK means alive; any other error is treated as alive (never reap on doubt).
    return flock(fd_, LOCK_SH | LOCK_NB) != 0;
  }

  void unlink() noexcept {
    if (!name_.empty()) {
      shm_unlink(name_.c_str());
    }
  }

  [[nodiscard]] ShmHeader *header() noexcept {
    return static_cast<ShmHeader *>(addr_);
  }
  [[nodiscard]] const ShmHeader *header() const noexcept {
    return static_cast<const ShmHeader *>(addr_);
  }
  [[nodiscard]] std::byte *data() noexcept {
    return static_cast<std::byte *>(addr_) + kShmHeaderSize;
  }
  [[nodiscard]] const std::string &name() const noexcept { return name_; }

private:
  void map(size_t total_size) {
    void *addr =
        mmap(nullptr, total_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
    if (addr == MAP_FAILED) {
      throw_errno(errno, "mmap");
    }
    addr_ = addr;
    size_ = total_size;
  }

  // Closing the fd (never an explicit LOCK_UN) releases the producer lock only once every
  // inherited copy is closed, which is what keeps a fork()ed child from releasing it early.
  void reset() noexcept {
    if (addr_ != nullptr) {
      munmap(addr_, size_);
      addr_ = nullptr;
      size_ = 0;
    }
    if (fd_ >= 0) {
      ::close(fd_);
      fd_ = -1;
    }
  }

  std::string name_;
  int fd_{-1};
  void *addr_{nullptr};
  size_t size_{0};
};

} // namespace detail
} // namespace flatlog

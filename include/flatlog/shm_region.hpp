#pragma once

#include "flatlog/protocol.hpp"
#include "flatlog/ring_buffer.hpp"
#include "flatlog/tsc_clock.hpp"

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <new>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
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

class ShmRegion {
public:
  ShmRegion() = default;
  ~ShmRegion() { close_mapping(); }

  ShmRegion(const ShmRegion &) = delete;
  ShmRegion &operator=(const ShmRegion &) = delete;

  ShmRegion(ShmRegion &&other) noexcept
      : name_(std::move(other.name_)),
        addr_(std::exchange(other.addr_, nullptr)),
        total_size_(std::exchange(other.total_size_, 0)) {}

  ShmRegion &operator=(ShmRegion &&other) noexcept {
    if (this != &other) {
      close_mapping();
      name_ = std::move(other.name_);
      addr_ = std::exchange(other.addr_, nullptr);
      total_size_ = std::exchange(other.total_size_, 0);
    }
    return *this;
  }

  // Producer: create and initialize a new POSIX shared memory region
  // `name` must start with '/', e.g. "/flatlog_app_1234"
  static ShmRegion create(std::string name, size_t data_capacity,
                          bool try_mlock = true) {
    if (!is_power_of_two(data_capacity) || data_capacity < kShmHeaderSize) {
      throw std::invalid_argument(
          "data_capacity must be power of 2 and >= 4096");
    }

    const size_t total_size = kShmHeaderSize + data_capacity;
    // Use O_EXCL to avoid silently overwriting an un-drained crash-recovery SHM region
    const int fd = shm_open(name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0660);
    if (fd < 0) {
      throw std::runtime_error("shm_open(create) failed: " +
                               std::string(std::strerror(errno)));
    }

    if (ftruncate(fd, static_cast<off_t>(total_size)) != 0) {
      const int err = errno;
      close(fd);
      shm_unlink(name.c_str());
      throw std::runtime_error("ftruncate failed: " +
                               std::string(std::strerror(err)));
    }

    int mmap_flags = MAP_SHARED;
#ifdef MAP_POPULATE
    mmap_flags |= MAP_POPULATE;
#endif
    void *addr =
        mmap(nullptr, total_size, PROT_READ | PROT_WRITE, mmap_flags, fd, 0);
    close(fd);
    if (addr == MAP_FAILED) {
      shm_unlink(name.c_str());
      throw std::runtime_error("mmap(create) failed: " +
                               std::string(std::strerror(errno)));
    }

    // Manual prefaulting: touch every page to eliminate minor page faults on the hot path
    auto *bytes = static_cast<std::byte *>(addr);
    for (size_t i = 0; i < total_size; i += 4096) {
      bytes[i] = std::byte{0};
    }

    if (try_mlock) {
      // Best-effort physical memory pinning to prevent swapping (silently ignored if RLIMIT_MEMLOCK is exceeded)
      (void)mlock(addr, total_size);
    }

    const auto cal = calibrate_tsc();
    auto *hdr = new (addr) ShmHeader{};
    hdr->version = kProtocolVersion;
    hdr->producer_pid = static_cast<uint32_t>(getpid());
    hdr->producer_tid = current_tid();
    hdr->capacity = data_capacity;
    hdr->tsc_base = cal.tsc_base;
    hdr->wall_ns_base = cal.wall_ns_base;
    hdr->tsc_ghz = cal.tsc_ghz;
    // Publish magic last with release semantics so open_existing() never observes partially initialized metadata
    hdr->magic.store(kShmMagic, std::memory_order_release);

    return ShmRegion(std::move(name), addr, total_size);
  }

  // Consumer: attach to an existing shared memory region (requires O_RDWR to update read_bytes)
  static ShmRegion open_existing(std::string name) {
    const int fd = shm_open(name.c_str(), O_RDWR, 0);
    if (fd < 0) {
      throw std::runtime_error("shm_open(open) failed: " +
                               std::string(std::strerror(errno)));
    }

    struct stat st{};
    if (fstat(fd, &st) != 0 ||
        static_cast<size_t>(st.st_size) < kShmHeaderSize * 2) {
      close(fd);
      throw std::runtime_error("invalid shm file size");
    }

    const size_t total_size = static_cast<size_t>(st.st_size);
    void *addr =
        mmap(nullptr, total_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (addr == MAP_FAILED) {
      throw std::runtime_error("mmap(open) failed: " +
                               std::string(std::strerror(errno)));
    }

    auto *hdr = static_cast<ShmHeader *>(addr);
    if (hdr->magic.load(std::memory_order_acquire) != kShmMagic ||
        hdr->version != kProtocolVersion) {
      munmap(addr, total_size);
      throw std::runtime_error("shm header magic or version mismatch");
    }

    if (!is_power_of_two(hdr->capacity) || hdr->capacity < kShmHeaderSize ||
        total_size != kShmHeaderSize + hdr->capacity ||
        !(hdr->tsc_ghz > 0.0)) {
      munmap(addr, total_size);
      throw std::runtime_error("shm header capacity or tsc_ghz invalid");
    }

    return ShmRegion(std::move(name), addr, total_size);
  }

  // Called by the consumer after confirming the producer has exited and all data is drained
  void unlink() noexcept {
    if (!name_.empty()) {
      shm_unlink(name_.c_str());
    }
  }

  [[nodiscard]] ShmHeader *header() noexcept {
    return static_cast<ShmHeader *>(addr_);
  }
  [[nodiscard]] std::byte *data() noexcept {
    return static_cast<std::byte *>(addr_) + kShmHeaderSize;
  }

  [[nodiscard]] RingBufferProducer make_producer() noexcept {
    return RingBufferProducer(header(), data());
  }

  [[nodiscard]] RingBufferConsumer make_consumer() noexcept {
    return RingBufferConsumer(header(), data());
  }

  [[nodiscard]] const std::string &name() const noexcept { return name_; }

private:
  ShmRegion(std::string name, void *addr, size_t total_size) noexcept
      : name_(std::move(name)), addr_(addr), total_size_(total_size) {}

  void close_mapping() noexcept {
    if (addr_ != nullptr) {
      munmap(addr_, total_size_);
      addr_ = nullptr;
      total_size_ = 0;
    }
  }

  std::string name_;
  void *addr_{nullptr};
  size_t total_size_{0};
};

} // namespace flatlog
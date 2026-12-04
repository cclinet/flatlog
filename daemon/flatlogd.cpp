#include "flatlog/protocol.hpp"
#include "flatlog/shm_region.hpp"
#include "flatlog/tsc_clock.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>
#include <unordered_set>
#include <vector>

namespace fs = std::filesystem;
using namespace flatlog;

namespace {

std::atomic<bool> g_stop{false};

void handle_signal(int) noexcept {
  g_stop.store(true, std::memory_order_relaxed);
}

// 256KB user-space write buffer to amortize write() syscalls
class BufferedFileWriter {
public:
  explicit BufferedFileWriter(const std::string &path,
                              size_t buf_cap = 256 * 1024)
      : buf_cap_(buf_cap) {
    buf_.reserve(buf_cap_);
    fd_ = ::open(path.c_str(), O_CREAT | O_WRONLY | O_APPEND, 0644);
    if (fd_ < 0) {
      throw std::runtime_error("open output file failed: " +
                               std::string(std::strerror(errno)));
    }

    // Write the 24-byte FileHeader if this is a newly created file
    struct stat st{};
    if (fstat(fd_, &st) == 0 && st.st_size == 0) {
      FileHeader fh{};
      fh.created_wall_ns = wall_time_ns();
      append(&fh, sizeof(fh));
      flush();
    }
  }

  ~BufferedFileWriter() {
    flush();
    if (fd_ >= 0)
      ::close(fd_);
  }

  void append(const void *data, size_t len) {
    if (buf_.size() + len > buf_cap_) {
      flush();
    }
    if (len > buf_cap_) {
      write_all(static_cast<const std::byte *>(data), len);
      return;
    }
    const auto *p = static_cast<const std::byte *>(data);
    buf_.insert(buf_.end(), p, p + len);
  }

  void flush() {
    if (buf_.empty())
      return;
    write_all(buf_.data(), buf_.size());
    buf_.clear();
  }

private:
  void write_all(const std::byte *data, size_t len) {
    size_t written = 0;
    while (written < len) {
      ssize_t n = ::write(fd_, data + written, len - written);
      if (n < 0) {
        if (errno == EINTR)
          continue;
        throw std::runtime_error("write failed: " +
                                 std::string(std::strerror(errno)));
      }
      written += static_cast<size_t>(n);
    }
  }

  int fd_{-1};
  size_t buf_cap_;
  std::vector<std::byte> buf_;
};

// Single shared memory consumer channel with 1-record lookahead for k-way merge
struct Channel {
  std::string name;
  ShmRegion region;
  RingBufferConsumer consumer;
  bool has_pending{false};
  RecordView pending{};
  uint64_t pending_wall_ns{0};

  Channel(std::string n, ShmRegion &&r)
      : name(std::move(n)), region(std::move(r)),
        consumer(region.make_consumer()) {}

  bool peek() noexcept {
    if (has_pending)
      return true;
    if (consumer.try_read(pending)) {
      pending_wall_ns = tsc_to_wall_ns(pending.header->tsc, *region.header());
      has_pending = true;
      return true;
    }
    return false;
  }

  void consume_pending() noexcept {
    consumer.consume();
    has_pending = false;
  }

  bool is_producer_dead() noexcept {
    const pid_t pid = static_cast<pid_t>(region.header()->producer_pid);
    return (pid > 0) && (::kill(pid, 0) == -1 && errno == ESRCH);
  }
};

void scan_dev_shm(const std::string &prefix,
                  std::vector<std::unique_ptr<Channel>> &channels,
                  std::unordered_set<std::string> &attached) {
#if defined(__linux__)
  std::error_code ec;
  for (const auto &entry : fs::directory_iterator("/dev/shm", ec)) {
    if (!entry.is_regular_file(ec))
      continue;
    const std::string fname = entry.path().filename().string();
    if (!fname.starts_with(prefix))
      continue;

    const std::string shm_name = "/" + fname;
    if (attached.contains(shm_name))
      continue;

    try {
      auto region = ShmRegion::open_existing(shm_name);
      channels.push_back(
          std::make_unique<Channel>(shm_name, std::move(region)));
      attached.insert(shm_name);
      std::cerr << "[flatlogd] attached: " << shm_name << "\n";
    } catch (const std::exception &) {
      // Producer may have just created the file before finishing header init; retry on next scan
    }
  }
#else
  (void)prefix;
  (void)channels;
  (void)attached;
#endif
}

} // namespace

int main(int argc, char **argv) {
  std::string out_path = "flatlog.flog";
  std::string prefix = "flatlog_";
  std::vector<std::string> explicit_shms;

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if ((arg == "-o" || arg == "--output") && i + 1 < argc) {
      out_path = argv[++i];
    } else if ((arg == "-p" || arg == "--prefix") && i + 1 < argc) {
      prefix = argv[++i];
    } else if (arg == "--shm" && i + 1 < argc) {
      explicit_shms.emplace_back(argv[++i]);
    } else {
      std::cerr
          << "Usage: flatlogd [-o output.flog] [-p prefix] [--shm /name ...]\n";
      return 1;
    }
  }

  std::signal(SIGINT, handle_signal);
  std::signal(SIGTERM, handle_signal);

  BufferedFileWriter writer(out_path);
  std::vector<std::unique_ptr<Channel>> channels;
  std::unordered_set<std::string> attached;

  // Explicitly specified shared memory names (useful on macOS or targeted debugging)
  for (const auto &name : explicit_shms) {
    try {
      auto region = ShmRegion::open_existing(name);
      channels.push_back(std::make_unique<Channel>(name, std::move(region)));
      attached.insert(name);
      std::cerr << "[flatlogd] attached (explicit): " << name << "\n";
    } catch (const std::exception &e) {
      std::cerr << "[flatlogd] failed to open " << name << ": " << e.what()
                << "\n";
    }
  }

  auto last_scan = std::chrono::steady_clock::now() - std::chrono::seconds(1);
  uint64_t total_records = 0;
  uint32_t idle_spins = 0;

  std::cerr << "[flatlogd] started. output=" << out_path << " prefix=" << prefix
            << "\n";

  while (!g_stop.load(std::memory_order_relaxed)) {
    const auto now = std::chrono::steady_clock::now();
    if (now - last_scan >= std::chrono::milliseconds(200)) {
      scan_dev_shm(prefix, channels, attached);
      last_scan = now;
    }

    // 1. K-way merge: pick the ready channel with the smallest wall_ns timestamp
    Channel *best = nullptr;
    for (auto &ch : channels) {
      if (ch->peek()) {
        if (!best || ch->pending_wall_ns < best->pending_wall_ns) {
          best = ch.get();
        }
      }
    }

    if (best) {
      const auto *sh = best->region.header();
      DiskRecordHeader dh{};
      dh.wall_ns = best->pending_wall_ns;
      dh.pid = sh->producer_pid;
      dh.payload_len = best->pending.header->payload_len;
      dh.tid = sh->producer_tid;
      dh.type_id = best->pending.header->type_id;
      dh.flags = best->pending.header->flags;

      writer.append(&dh, sizeof(dh));
      if (dh.payload_len > 0) {
        writer.append(best->pending.payload, dh.payload_len);
      }

      best->consume_pending();
      ++total_records;
      idle_spins = 0;
      continue;
    }

    // 2. Idle path: flush buffered writes, then reap dead producers
    writer.flush();

    for (auto it = channels.begin(); it != channels.end();) {
      auto &ch = *it;
      if (!ch->peek() && ch->is_producer_dead()) {
        // Double-check to avoid missing records written in the final microsecond before exit
        if (!ch->peek()) {
          std::cerr << "[flatlogd] producer dead, draining & unlinking: "
                    << ch->name << "\n";
          ch->region.unlink();
          attached.erase(ch->name);
          it = channels.erase(it);
          continue;
        }
      }
      ++it;
    }

    // 3. Adaptive backoff: brief spin for low latency, then sleep to yield CPU
    if (++idle_spins < 1000) {
      std::this_thread::yield();
    } else {
      std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
  }

  // Graceful shutdown: drain all remaining records from active channels before exiting
  for (auto &ch : channels) {
    while (ch->peek()) {
      const auto *sh = ch->region.header();
      DiskRecordHeader dh{};
      dh.wall_ns = ch->pending_wall_ns;
      dh.pid = sh->producer_pid;
      dh.payload_len = ch->pending.header->payload_len;
      dh.tid = sh->producer_tid;
      dh.type_id = ch->pending.header->type_id;
      dh.flags = ch->pending.header->flags;

      writer.append(&dh, sizeof(dh));
      if (dh.payload_len > 0) {
        writer.append(ch->pending.payload, dh.payload_len);
      }
      ch->consume_pending();
      ++total_records;
    }
  }
  writer.flush();
  std::cerr << "[flatlogd] stopped. total_records=" << total_records << "\n";
  return 0;
}
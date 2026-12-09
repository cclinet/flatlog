#include "flatlog/channel.hpp"
#include "flatlog/protocol.hpp"
#include "flatlog/tsc_clock.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <iostream>
#include <string>
#include <sys/stat.h>
#include <system_error>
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
    fd_ = ::open(path.c_str(), O_CREAT | O_WRONLY | O_APPEND | O_CLOEXEC, 0644);
    if (fd_ < 0) {
      throw std::system_error(errno, std::generic_category(), "open " + path);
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

  BufferedFileWriter(const BufferedFileWriter &) = delete;
  BufferedFileWriter &operator=(const BufferedFileWriter &) = delete;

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
        throw std::system_error(errno, std::generic_category(), "write");
      }
      written += static_cast<size_t>(n);
    }
  }

  int fd_{-1};
  size_t buf_cap_;
  std::vector<std::byte> buf_;
};

// One attached ring plus a 1-record lookahead for the k-way merge.
struct Source {
  Channel channel;
  Record pending{};
  uint64_t pending_wall_ns{0};
  bool has_pending{false};

  bool peek() noexcept {
    if (!has_pending && channel.try_read(pending)) {
      pending_wall_ns = channel.to_wall_ns(pending.tsc());
      has_pending = true;
    }
    return has_pending;
  }

  void pop() noexcept {
    channel.consume();
    has_pending = false;
  }
};

// Drains every attached ring into one .flog file in approximate wall-clock order.
class Merger {
public:
  explicit Merger(BufferedFileWriter &out) : out_(out) {}

  [[nodiscard]] uint64_t records_written() const noexcept { return written_; }

  void attach(const std::string &name, bool report_failure) {
    if (attached_.contains(name)) {
      return;
    }
    try {
      sources_.push_back(Source{.channel = Channel::open(name)});
      attached_.insert(name);
      std::cerr << "[flatlogd] attached: " << name << "\n";
    } catch (const std::exception &e) {
      // During discovery a producer may not have published its header yet; retry next scan.
      if (report_failure) {
        std::cerr << "[flatlogd] failed to open " << name << ": " << e.what() << "\n";
      }
    }
  }

  void scan(const std::string &prefix) {
#if defined(__linux__)
    std::error_code ec;
    for (const auto &entry : fs::directory_iterator("/dev/shm", ec)) {
      const std::string fname = entry.path().filename().string();
      if (fname.starts_with(prefix) && entry.is_regular_file(ec)) {
        attach("/" + fname, /*report_failure=*/false);
      }
    }
#else
    (void)prefix;
#endif
  }

  // Write the ready record with the smallest timestamp. false if no ring has one.
  bool merge_one() {
    Source *best = nullptr;
    for (auto &s : sources_) {
      if (s.peek() && (!best || s.pending_wall_ns < best->pending_wall_ns)) {
        best = &s;
      }
    }
    if (!best) {
      return false;
    }
    const auto payload = best->pending.payload();
    write(*best, best->pending_wall_ns, best->pending.type_id(), payload.data(),
          payload.size());
    best->pop();
    return true;
  }

  // dropped_count shares a cache line with write_bytes, which the producer writes on every
  // commit, so this runs on a timer rather than per merged record.
  void report_drops() {
    for (auto &s : sources_) {
      report_drops(s);
    }
  }

  // Detach rings that are corrupted, or whose producer is gone and that are fully drained.
  void reap() {
    std::erase_if(sources_, [&](Source &s) {
      if (s.channel.corrupted()) {
        std::cerr << "[flatlogd] ring corrupted, detaching: " << s.channel.name() << "\n";
      } else if (s.channel.producer_alive() || s.peek()) {
        // Order matters: once producer_alive() is false no commit can follow, so the
        // empty peek() after it proves the ring is drained.
        return false;
      } else {
        std::cerr << "[flatlogd] producer gone, ring drained: " << s.channel.name() << "\n";
      }
      report_drops(s);
      s.channel.unlink();
      attached_.erase(s.channel.name());
      return true;
    });
  }

  // Shutdown: write everything still buffered in every ring, one ring at a time.
  void drain_all() {
    for (auto &s : sources_) {
      while (s.peek()) {
        const auto payload = s.pending.payload();
        write(s, s.pending_wall_ns, s.pending.type_id(), payload.data(), payload.size());
        s.pop();
      }
    }
    report_drops();
  }

private:
  void report_drops(Source &s) {
    const uint64_t n = s.channel.take_new_drops();
    if (n != 0) {
      write(s, wall_time_ns(), kTypeDropped, &n, sizeof(n));
    }
  }

  void write(const Source &s, uint64_t wall_ns, uint16_t type_id, const void *payload,
             size_t len) {
    DiskRecordHeader dh{};
    dh.wall_ns = wall_ns;
    dh.pid = s.channel.producer_pid();
    dh.payload_len = static_cast<uint32_t>(len);
    dh.tid = s.channel.producer_tid();
    dh.type_id = type_id;
    out_.append(&dh, sizeof(dh));
    if (len != 0) {
      out_.append(payload, len);
    }
    ++written_;
  }

  BufferedFileWriter &out_;
  std::vector<Source> sources_;
  std::unordered_set<std::string> attached_;
  uint64_t written_{0};
};

} // namespace

int main(int argc, char **argv) {
  std::string out_path = "flatlog.flog";
  std::string prefix = "flatlog_";
  std::vector<std::string> explicit_shms;

  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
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

  try {
    BufferedFileWriter out(out_path);
    Merger merger(out);

    // Explicitly named rings (useful on macOS, which has no /dev/shm to scan)
    for (const auto &name : explicit_shms) {
      merger.attach(name, /*report_failure=*/true);
    }

    std::cerr << "[flatlogd] started. output=" << out_path << " prefix=" << prefix
              << "\n";

    constexpr auto kTick = std::chrono::milliseconds(200);
    auto last_tick = std::chrono::steady_clock::now() - kTick;
    uint32_t idle_spins = 0;

    while (!g_stop.load(std::memory_order_relaxed)) {
      const auto now = std::chrono::steady_clock::now();
      if (now - last_tick >= kTick) {
        merger.scan(prefix);
        merger.report_drops();
        last_tick = now;
      }

      if (merger.merge_one()) {
        idle_spins = 0;
        continue;
      }

      // Idle: flush, then detach finished rings.
      out.flush();
      merger.reap();

      // Adaptive backoff: brief spin for low latency, then sleep to yield CPU
      if (++idle_spins < 1000) {
        std::this_thread::yield();
      } else {
        std::this_thread::sleep_for(std::chrono::microseconds(50));
      }
    }

    merger.drain_all();
    out.flush();
    std::cerr << "[flatlogd] stopped. total_records=" << merger.records_written() << "\n";
  } catch (const std::exception &e) {
    std::cerr << "[flatlogd] fatal: " << e.what() << "\n";
    return 1;
  }
  return 0;
}

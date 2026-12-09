#include "flatlog/flatlog.hpp"
#include "test_check.hpp"

#include <csignal>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

using namespace flatlog;

struct OrderEvent {
  static constexpr uint16_t kTypeId = 1;

  uint64_t order_id;
  int64_t price;
  int32_t qty;
  uint32_t side;
};
static_assert(LogEvent<OrderEvent>);

static std::string ring_name(std::string_view app, pid_t pid, unsigned n = 0) {
  return "/flatlog_" + std::string(app) + "_" + std::to_string(pid) + "_" +
         std::to_string(n);
}

// Producer killed with SIGKILL: every committed record is recoverable, and liveness flips
// to false even though nothing ran at exit.
void test_sigkill_recovery() {
  constexpr uint64_t kCount = 5000;

  int ready[2];
  CHECK(pipe(ready) == 0);
  pid_t pid = fork();
  CHECK(pid >= 0);

  if (pid == 0) {
    auto log = Logger::create("crash_test", {.capacity = 1024 * 1024});
    for (uint64_t i = 0; i < kCount; ++i) {
      CHECK(log.log(OrderEvent{.order_id = i,
                               .price = static_cast<int64_t>(10000 + i),
                               .qty = 10,
                               .side = static_cast<uint32_t>(i & 1)}));
    }
    CHECK(write(ready[1], "x", 1) == 1);
    pause(); // killed by the parent while the Logger is still alive
    _exit(1);
  }

  // Close our write end so a child that fails before signalling makes read() return 0
  // instead of hanging the test.
  close(ready[1]);
  char c = 0;
  CHECK(read(ready[0], &c, 1) == 1);
  auto channel = Channel::open(ring_name("crash_test", pid));
  CHECK(channel.producer_alive());

  kill(pid, SIGKILL);
  int status = 0;
  waitpid(pid, &status, 0);
  CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
  CHECK(!channel.producer_alive());
  CHECK(!channel.producer_alive()); // stays false on repeated checks

  Record rec;
  uint64_t read_cnt = 0;
  uint64_t last_wall_ns = 0;
  while (channel.try_read(rec)) {
    const auto ev = rec.get<OrderEvent>();
    CHECK(ev.has_value());
    CHECK(ev->order_id == read_cnt);
    CHECK(ev->price == static_cast<int64_t>(10000 + read_cnt));
    CHECK(ev->qty == 10);

    const uint64_t wall_ns = channel.to_wall_ns(rec.tsc());
    CHECK(wall_ns >= last_wall_ns);
    last_wall_ns = wall_ns;

    channel.consume();
    ++read_cnt;
  }
  CHECK(read_cnt == kCount);
  CHECK(!channel.corrupted());
  channel.unlink();
  close(ready[0]);
  std::cout << "[PASS] test_sigkill_recovery: recovered all " << read_cnt
            << " records after SIGKILL\n";
}

// Liveness must not depend on the PID: a dead producer's ring whose header names a live
// process (as after PID reuse) is still reported as gone.
void test_liveness_ignores_pid_reuse() {
  pid_t pid = fork();
  CHECK(pid >= 0);
  if (pid == 0) {
    auto log = Logger::create("pid_reuse", {.capacity = 4096, .lock_memory = false});
    CHECK(log.log_text("last words"));
    std::_Exit(0); // no destructors: the kernel alone releases the lock
  }
  int status = 0;
  waitpid(pid, &status, 0);
  CHECK(WIFEXITED(status));

  auto channel = Channel::open(ring_name("pid_reuse", pid));
  // Simulate PID reuse: the recorded producer PID now belongs to a running process.
  const int fd = shm_open(channel.name().c_str(), O_RDWR, 0);
  CHECK(fd >= 0);
  void *addr = mmap(nullptr, kShmHeaderSize, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  CHECK(addr != MAP_FAILED);
  static_cast<ShmHeader *>(addr)->producer_pid = static_cast<uint32_t>(getpid());
  munmap(addr, kShmHeaderSize);
  close(fd);
  CHECK(channel.producer_pid() == static_cast<uint32_t>(getpid()));

  CHECK(!channel.producer_alive());
  Record rec;
  CHECK(channel.try_read(rec) && rec.text() == "last words");
  channel.consume();
  CHECK(!channel.try_read(rec));
  channel.unlink();
  std::cout << "[PASS] test_liveness_ignores_pid_reuse\n";
}

void test_logger_lifecycle() {
  // Stale ring left under this process's would-be name (e.g. an undrained ring from an
  // earlier process with the same PID): create() must pick the next free index.
  const std::string stale = ring_name("lifecycle", getpid(), 0);
  {
    int fd = shm_open(stale.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    CHECK(fd >= 0);
    close(fd);
  }

  std::string name;
  {
    auto log = Logger::create("lifecycle", {.capacity = 4096, .lock_memory = false});
    name = log.name();
    CHECK(name == ring_name("lifecycle", getpid(), 1));
    CHECK(log.log_text("hello"));

    // Several Loggers per process are allowed (one per thread, for example)
    auto second = Logger::create("lifecycle", {.capacity = 4096, .lock_memory = false});
    CHECK(second.name() == ring_name("lifecycle", getpid(), 2));
    shm_unlink(second.name().c_str());

    {
      auto channel = Channel::open(name);
      CHECK(channel.producer_alive());
    }

    // A fork()ed child shares the producer's open file and keeps the ring alive until it
    // exits, so the ring is never reaped while either process could still write.
    int go[2];
    CHECK(pipe(go) == 0);
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
      char c = 0;
      (void)read(go[0], &c, 1);
      std::_Exit(0);
    }

    Logger moved = std::move(log);
    CHECK(moved.log_text("after move"));
    CHECK(moved.name() == name);

    auto channel = Channel::open(name);
    { Logger gone = std::move(moved); } // parent's copy of the fd is closed here
    CHECK(channel.producer_alive());    // child still holds it

    CHECK(write(go[1], "x", 1) == 1);
    int status = 0;
    waitpid(pid, &status, 0);
    CHECK(!channel.producer_alive());

    Record rec;
    CHECK(channel.try_read(rec) && rec.text() == "hello");
    channel.consume();
    CHECK(channel.try_read(rec) && rec.text() == "after move");
    channel.consume();
    CHECK(!channel.try_read(rec));
    channel.unlink();
    close(go[0]);
    close(go[1]);
  }
  shm_unlink(stale.c_str());

  bool threw = false;
  try {
    (void)Logger::create("bad/name");
  } catch (const std::invalid_argument &) {
    threw = true;
  }
  CHECK(threw);
  std::cout << "[PASS] test_logger_lifecycle\n";
}

// Drop reports survive a consumer restart without being repeated.
void test_drop_reporting() {
  auto log = Logger::create("drops", {.capacity = 4096, .lock_memory = false});
  std::vector<std::byte> too_big(log.max_payload() + 1);
  CHECK(!log.log_bytes(10, too_big));
  CHECK(!log.log_bytes(10, too_big));
  {
    auto channel = Channel::open(log.name());
    CHECK(channel.take_new_drops() == 2);
    CHECK(channel.take_new_drops() == 0);
  }
  CHECK(!log.log_bytes(10, too_big));
  auto restarted = Channel::open(log.name());
  CHECK(restarted.take_new_drops() == 1);
  restarted.unlink();
  std::cout << "[PASS] test_drop_reporting\n";
}

int main() {
  test_sigkill_recovery();
  test_liveness_ignores_pid_reuse();
  test_logger_lifecycle();
  test_drop_reporting();
  return 0;
}

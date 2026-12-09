#include "flatlog/shm_region.hpp"

#include <cassert>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <sys/wait.h>
#include <unistd.h>

using namespace flatlog;

struct OrderEvent {
    uint64_t order_id;
    int64_t  price;
    int32_t  qty;
    uint32_t side;
};

int main() {
    const std::string shm_name = "/flatlog_crash_test_" + std::to_string(getpid());
    constexpr size_t   kCapacity = 1024 * 1024; // 1MB
    constexpr uint64_t kCount    = 5000;

    pid_t pid = fork();
    assert(pid >= 0);

    if (pid == 0) {
        // --- Child process: simulates main trading process ---
        auto region = ShmRegion::create(shm_name, kCapacity);
        auto prod   = region.make_producer();

        for (uint64_t i = 0; i < kCount; ++i) {
            bool ok = prod.emplace_pod<OrderEvent>(
                1, rdtsc(), i, static_cast<int64_t>(10000 + i), 10, static_cast<uint32_t>(i & 1));
            assert(ok);
        }

        // Simulate sudden crash / kill -9 with zero opportunity for cleanup
        kill(getpid(), SIGKILL);
        _exit(1);
    }

    // --- Parent process: simulates standalone flatlogd daemon ---
    int status = 0;
    waitpid(pid, &status, 0);
    assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);

    // Confirm producer process is dead
    assert(kill(pid, 0) == -1 && errno == ESRCH);

    // Confirm O_EXCL prevents accidentally overwriting an un-drained SHM region
    bool threw_on_duplicate = false;
    try {
        (void)ShmRegion::create(shm_name, kCapacity);
    } catch (const std::runtime_error&) {
        threw_on_duplicate = true;
    }
    assert(threw_on_duplicate);

    // Attach to orphaned shared memory and drain all remaining records
    auto region = ShmRegion::open_existing(shm_name);
    auto cons   = region.make_consumer();

    RecordView view;
    uint64_t read_cnt = 0;
    uint64_t last_wall_ns = 0;

    while (cons.try_read(view)) {
        assert(view.header->type_id == 1);
        const auto ev = view.read_pod<OrderEvent>();
        assert(ev.order_id == read_cnt);
        assert(ev.price == static_cast<int64_t>(10000 + read_cnt));
        assert(ev.qty == 10);

        uint64_t wall_ns = tsc_to_wall_ns(view.header->tsc, *region.header());
        assert(wall_ns >= last_wall_ns);
        last_wall_ns = wall_ns;

        cons.consume();
        ++read_cnt;
    }

    assert(read_cnt == kCount);
    region.unlink(); // Clean up orphaned /dev/shm file

    std::cout << "[PASS] test_shm_crash: recovered all " << read_cnt
              << " records after SIGKILL! (last_wall_ns=" << last_wall_ns << ")\n";
    return 0;
}
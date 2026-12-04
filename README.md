# flatlog

A **C++20 lock-free, cross-process binary logging library** built for ultra-low-latency systems (high-frequency trading, real-time risk engines, and telemetry).

### Highlights
- **Nanosecond Hot Path**: Lock-free SPSC ring buffer, zero heap allocations, zero syscalls (`RDTSC` timestamps), and zero formatting overhead via in-place POD construction (`emplace_pod`).
- **Crash-Safe Zero Log Loss**: Producers write directly into POSIX shared memory (`/dev/shm`). Even if an application is terminated by `SIGKILL` or a segfault, the standalone `flatlogd` daemon detects producer death, drains every remaining record to disk, and unlinks the shared memory cleanly.
- **Compact Binary Storage & Offline/Live Decoding**: `flatlogd` performs k-way merge across channels ordered by calibrated nanosecond wall-clock timestamps into compact `.flog` files. `flatlog_cat` decodes `.flog` streams to human-readable text or JSONL with filtering and `-f` live tailing.

## Architecture

```text
+-----------------------+     +-----------------------+
| Producer Thread A     |     | Producer Thread B     |
| (emplace_pod / rdtsc) |     | (write_bytes / rdtsc) |
+-----------+-----------+     +-----------+-----------+
            |                             |
            v  POSIX SHM (mlock + prefault)
+-----------------------+     +-----------------------+
| /dev/shm/flatlog_...  |     | /dev/shm/flatlog_...  |
| [4KB ShmHeader][Ring] |     | [4KB ShmHeader][Ring] |
+-----------+-----------+     +-----------+-----------+
            \                             /
             \   acquire/release SPSC    /
              v                         v
         +-----------------------------------+
         | flatlogd (standalone log daemon)  |
         | - Auto-discovers /dev/shm/flatlog_*|
         | - K-way wall_ns merge + 256KB buf |
         | - Reaps dead PIDs & drains tail   |
         +-----------------+-----------------+
                           |
                           v
                    [ flatlog.flog ]
                           |
                           v
         +-----------------------------------+
         | flatlog_cat (offline/live decoder)|
         | - text / jsonl output             |
         | - --type / --pid / -f follow      |
         +-----------------------------------+
```

### Key Design Details
- **False-Sharing Prevention**: Producer cursors (`write_bytes`, `cached_read_bytes`, `dropped_count`) and consumer cursor (`read_bytes`) live on separate 64-byte cache lines in `ShmHeader`.
- **Skip-Sentinel Wrap-Around**: When a variable-length record does not fit in the remaining tail space, the producer first verifies total available capacity (tail + record), writes a `kTypeSkipSentinel` header at the tail, writes the real record at offset `0`, and publishes both atomically with a single `memory_order_release` store.
- **Startup TSC Calibration**: `ShmRegion::create()` samples a 20 ms window to calibrate `tsc_ghz`, `tsc_base`, and `wall_ns_base`. The hot path only executes hardware `RDTSC`; `flatlogd` reconstructs nanosecond wall-clock timestamps on the cold path.

## Project Layout

```text
flatlog/
├── include/flatlog/
│   ├── protocol.hpp       # Shared memory header, record frame, and .flog binary protocol
│   ├── tsc_clock.hpp      # Hardware RDTSC reader and startup wall-clock calibration
│   ├── ring_buffer.hpp    # Lock-free SPSC RingBufferProducer / RingBufferConsumer
│   ├── shm_region.hpp     # POSIX shared memory wrapper (prefaulting + mlock)
│   └── decoder.hpp        # Extensible streaming .flog binary decoder
├── daemon/flatlogd.cpp    # Standalone k-way merge & crash-recovery daemon
├── tools/flatlog_cat.cpp  # CLI tool to decode .flog files to text or JSONL
├── examples/demo_producer.cpp
├── benchmarks/bench_flatlog.cpp
└── tests/
    ├── test_ring_buffer.cpp
    ├── test_shm_crash.cpp # fork + SIGKILL zero-loss recovery test
    └── test_decoder.cpp
```

## Build & Test

Requirements: C++20 compiler (GCC / Clang), CMake >= 3.14, Linux (POSIX SHM).

```bash
# Release build
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

# Run all tests
ctest --test-dir build --output-on-failure -V
```

## Installation & CMake Integration

### Option 1: Install & `find_package`

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
cmake --install build --prefix /usr/local
```

Then in your project's `CMakeLists.txt`:

```cmake
find_package(flatlog CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE flatlog::flatlog)
```

### Option 2: CMake `FetchContent`

```cmake
include(FetchContent)
FetchContent_Declare(
  flatlog
  GIT_REPOSITORY https://github.com/cclinet/flatlog.git
  GIT_TAG v0.0.1
)
FetchContent_MakeAvailable(flatlog)

target_link_libraries(my_app PRIVATE flatlog::flatlog)
```

When included as a subproject, tests, tools, examples, and benchmarks are disabled by default (controllable via `FLATLOG_BUILD_TESTS`, `FLATLOG_BUILD_TOOLS`, `FLATLOG_BUILD_EXAMPLES`, `FLATLOG_BUILD_BENCHMARKS`).

### Sanitizer Verification (ASan / UBSan / TSan)

```bash
# 1. ASan + UBSan: memory bounds and alignment checks
cmake -B build-asan -DCMAKE_CXX_FLAGS="-O2 -g -fsanitize=address,undefined -fno-omit-frame-pointer"
cmake --build build-asan -j && ctest --test-dir build-asan --output-on-failure

# 2. TSan: lock-free concurrency memory-ordering verification
cmake -B build-tsan -DCMAKE_CXX_FLAGS="-O2 -g -fsanitize=thread -fno-omit-frame-pointer"
cmake --build build-tsan -j && ctest --test-dir build-tsan --output-on-failure
```

## Quick Start (End-to-End Demo)

```bash
# 1. Start the standalone log daemon in the background
./build/flatlogd -o demo.flog &
DAEMON_PID=$!

# 2. Run the demo producer (writes 12 text + POD records and exits without unlinking SHM)
./build/demo_producer

# 3. Allow flatlogd to discover, drain, and unlink the SHM, then shut down gracefully
sleep 1
kill -TERM $DAEMON_PID
wait $DAEMON_PID

# 4. Decode the binary .flog file into text or JSONL
./build/flatlog_cat demo.flog --stats
./build/flatlog_cat demo.flog --format jsonl --type 1
```

## Benchmark

```bash
./build/bench_flatlog
```

Measured on a 4.4 GHz x86_64 Linux machine (`-O3 -DNDEBUG`, 16 MB SHM, producer/consumer pinned to separate cores, in-memory SPSC drain) writing 48-byte POD payloads (64-byte frames):

| Benchmark | Result |
| :--- | :--- |
| **Paced Latency (1M msg/s, n=500,000)** | P90: `10.2 ns` / P99: `20.2 ns` / P99.9: `30.0 ns` / P99.99: `110.2 ns` |
| **Burst Throughput (2,000,000 msgs)** | **94.39 M msgs/sec** (`5761.19 MB/sec`, **10.6 ns/msg** amortized, 0 retries) |

> Note: The benchmark consumer drains in-memory without disk I/O to measure the upper bound of the hot-path lock-free shared memory queue.

## License

[MIT](LICENSE)


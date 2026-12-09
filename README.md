# flatlog

A C++20 header-only, lock-free, cross-process binary logging library for low-latency systems such as trading engines, risk engines, and telemetry.

- **Hot path in nanoseconds**: a log call is one SPSC ring-buffer write into shared memory, with an `RDTSC` timestamp, no heap allocation, no syscall, and no formatting.
- **Committed records survive crashes**: records live in POSIX shared memory (`/dev/shm`). If the application exits, segfaults, or is killed with `SIGKILL`, the `flatlogd` daemon still drains every committed record to disk.
- **Compact binary files, decoded later**: `flatlogd` merges all rings into one `.flog` file. `flatlog_cat` decodes it to text or JSON Lines, with filters and live tailing.

Requirements: Linux (POSIX shared memory), a C++20 compiler (GCC or Clang), CMake >= 3.14. The application and `flatlogd` must run on the same machine.

## Quick Start

### 1. Add flatlog to your project

With `FetchContent`:

```cmake
include(FetchContent)
FetchContent_Declare(
  flatlog
  GIT_REPOSITORY https://github.com/cclinet/flatlog.git
  GIT_TAG v0.1.0
)
FetchContent_MakeAvailable(flatlog)

target_link_libraries(my_app PRIVATE flatlog::flatlog)
```

Or install it and use `find_package`:

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
cmake --install build --prefix /usr/local   # also installs flatlogd and flatlog_cat
```

```cmake
find_package(flatlog CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE flatlog::flatlog)
```

When flatlog is included as a subproject, its tests, tools, examples, and benchmarks are not built. Turn them on with `FLATLOG_BUILD_TESTS`, `FLATLOG_BUILD_TOOLS`, `FLATLOG_BUILD_EXAMPLES`, and `FLATLOG_BUILD_BENCHMARKS`.

### 2. Log from your application

```cpp
#include <flatlog/flatlog.hpp>

// An event is a trivially copyable struct with a type ID in [0, 0xFEFF].
struct OrderNew {
  static constexpr uint16_t kTypeId = 1;
  uint64_t order_id;
  int64_t price;
};

int main() {
  // Creates /dev/shm/flatlog_engine_<pid>_0 (4 MB ring). Do this before the hot path:
  // it prefaults and mlocks the ring and calibrates the TSC (about 20 ms, once per process).
  auto log = flatlog::Logger::create("engine");

  (void)log.log_text("engine started");
  (void)log.log(OrderNew{.order_id = 10001, .price = 9950});
}
```

### 3. Run the daemon and read the log

```bash
flatlogd -o app.flog &           # discovers /dev/shm/flatlog_* rings every 200 ms
./my_app
flatlog_cat app.flog             # text
flatlog_cat app.flog --format jsonl --type 1
```

`flatlogd` keeps running across application restarts. Stop it with `SIGINT` or `SIGTERM`; it drains every ring it is attached to before exiting.

The repository includes a runnable version of these steps:

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j
./build/flatlogd -o demo.flog & DAEMON_PID=$!
./build/demo_producer             # writes 12 records and exits
sleep 1; kill -TERM $DAEMON_PID; wait $DAEMON_PID
./build/flatlog_cat demo.flog --stats
```

## Usage

### Creating a Logger

```cpp
auto log = flatlog::Logger::create("engine", {
    .capacity = 16 * 1024 * 1024, // ring size in bytes: power of 2, >= 4096 (default 4 MB)
    .lock_memory = true,          // best-effort mlock (default true)
});
```

- A `Logger` owns one ring named `/flatlog_<app>_<pid>_<n>`, where `n` is the first free index.
- Use each `Logger` from one thread only. A multi-threaded process creates one `Logger` per thread.
- `Logger` is move-only. Destroying it marks the ring as finished, and `flatlogd` then drains and removes it.
- `create()` throws `std::invalid_argument` for an empty app name, an app name containing `/`, or a bad capacity. It throws `std::system_error` when a system call fails.

### Writing records

| Call | Record |
| :--- | :--- |
| `log.log(ev)` | A `LogEvent` struct, copied as-is |
| `log.log_text(sv)` | Plain text (`kTypeRawText`) |
| `log.log_bytes(type_id, span)` | Arbitrary bytes under your own type ID |
| `log.reserve(type_id, len)` + `log.commit()` | Zero-copy: write the payload directly into the ring |

- Every call takes an optional last argument `tsc`. Pass it to reuse a timestamp you already read with `flatlog::rdtsc()`.
- Every call returns `false` when the record was dropped, either because the ring is full or because the payload is larger than `log.max_payload()` (`capacity / 2 - 16` bytes).
- A dropped record is never retried or blocked on. The drop is counted in `log.dropped()`, and `flatlogd` writes a `[DROPPED] count=N` record into the log.

Zero-copy write:

```cpp
auto buf = log.reserve(/*type_id=*/7, len);
if (buf.data() != nullptr) {      // nullptr means dropped; an empty span can be a valid len == 0
  fill_payload(buf);              // write exactly buf.size() bytes
  log.commit();                   // publishes the record
}
```

### Defining events

An event type must:

- be trivially copyable and default constructible,
- have `alignof <= 16`,
- have a type ID in `[0, 0xFEFF]`. IDs `0xFF00`–`0xFFFF` are reserved for the library.

These are checked at compile time by the `flatlog::LogEvent` concept.

For a type you cannot modify, specialize `EventTraits` instead of adding `kTypeId`:

```cpp
template <> struct flatlog::EventTraits<third_party::Tick> {
  static constexpr uint16_t type_id() noexcept { return 42; }
};
```

### Decoding events in your own tools

Without a registered formatter, `flatlog_cat` prints events as hex. To print them as fields, register a formatter for each event type with the decoder in `<flatlog/decoder.hpp>`:

```cpp
#include <flatlog/decoder.hpp>
#include <iostream>

int main(int argc, char **argv) {
  flatlog::Formatter fmt;
  fmt.on<OrderNew>([](const OrderNew &o) {
    return "order_id=" + std::to_string(o.order_id) + " price=" + std::to_string(o.price);
  });

  flatlog::FlogReader reader{std::string(argv[1])};
  flatlog::DiskRecord rec;
  while (reader.next(rec)) {
    fmt.emit(std::cout, rec, flatlog::OutputFormat::Text);
  }
}
```

- `FlogReader::next()` returns `false` at the end of the file. Calling it again after the file grows continues from the last complete record, which is how `flatlog_cat -f` works.
- `FilterOptions{.type_id = ..., .pid = ...}.matches(rec.header)` applies the same filters as `flatlog_cat`.

### Reading a ring directly

`flatlogd` covers the usual case. To consume a ring in-process, as in the tests and the benchmark, open it with `Channel`:

```cpp
auto ch = flatlog::Channel::open(log.name());
ch.poll([](const flatlog::Record &r) {
  if (auto o = r.get<OrderNew>()) { /* type ID and size both matched */ }
});
```

A ring has exactly one reader, so do not open a `Channel` on a ring that `flatlogd` is draining.

## Command-Line Tools

### `flatlogd`

| Option | Default | Meaning |
| :--- | :--- | :--- |
| `-o, --output <file>` | `flatlog.flog` | Output file. Appended to if it already exists |
| `-p, --prefix <prefix>` | `flatlog_` | Attach to `/dev/shm` entries starting with this prefix |
| `--shm <name>` | | Attach to one ring by name; repeatable. Useful for targeted debugging, or where `/dev/shm` cannot be scanned |

### `flatlog_cat <input.flog>`

| Option | Meaning |
| :--- | :--- |
| `-o, --output <file>` | Write to a file instead of stdout |
| `--format <text\|jsonl>` | Output format (default `text`) |
| `--type <id>` / `--pid <pid>` | Only records with this type ID or producer PID |
| `-n, --limit <count>` | Stop after N records |
| `--utc` | Print timestamps in UTC instead of local time |
| `-f, --follow` | Keep reading as the file grows |
| `--stats` | Print record and byte counts to stderr |

## Build and Test

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Tests use an always-on `CHECK` macro, so they are also meaningful in Release builds. CI runs them under the sanitizers too:

```bash
# ASan + UBSan: memory bounds and alignment
cmake -B build-asan -DCMAKE_CXX_FLAGS="-O2 -g -fsanitize=address,undefined -fno-omit-frame-pointer"
cmake --build build-asan -j && ctest --test-dir build-asan --output-on-failure

# TSan: memory ordering of the lock-free ring
cmake -B build-tsan -DCMAKE_CXX_FLAGS="-O2 -g -fsanitize=thread -fno-omit-frame-pointer"
cmake --build build-tsan -j && ctest --test-dir build-tsan --output-on-failure
```

## Benchmark

```bash
./build/bench_flatlog
```

Measured on a 4.4 GHz x86_64 Linux machine (`-O3 -DNDEBUG`, 16 MB ring, producer and consumer pinned to separate cores, consumer draining in memory without disk I/O) writing 48-byte POD payloads (64-byte frames):

| Benchmark | Result |
| :--- | :--- |
| Paced latency (1M msg/s, n=500,000) | P90 `10.2 ns`, P99 `20.2 ns`, P99.9 `30.0 ns`, P99.99 `110.2 ns` |
| Burst throughput (2,000,000 msgs) | 94.39 M msgs/s (5761 MB/s, 10.6 ns/msg amortized, 0 retries) |

Because the consumer never touches disk, these numbers are an upper bound for the shared-memory queue itself.

## Design

### Architecture

```text
+-----------------------+     +-----------------------+
| Process A: Logger(s)  |     | Process B: Logger(s)  |
| (log<T> / rdtsc)      |     | (log_text / bytes)    |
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
         | - Reaps rings whose producer left |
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

### Producer liveness

The creating process holds `flock(LOCK_EX)` on the ring's file descriptor for the ring's whole life. The kernel releases the lock when the `Logger` is destroyed or when the process dies from any signal.

`Channel::producer_alive()` tries to take a shared lock. Success proves that no further commit can happen, so an empty read after it means the ring is fully drained and can be unlinked. The check does not use the PID, so PID reuse cannot fool it; `producer_pid` is only record metadata.

A `fork()`ed child shares the lock until it exits. Reaping is delayed in that case, but a ring is never removed while either process could still write.

### Ring layout and wrap-around

Each ring is a 4 KB `ShmHeader` page followed by a power-of-two data buffer. Each record is a 16-byte header plus the payload, padded to 16 bytes.

- **Frame size limit**: frames are limited to `capacity / 2`. That guarantees `tail_space + frame < capacity`, so a record that has to wrap always fits once the ring is empty, and the producer can never livelock waiting for space.
- **Wrap-around**: when a record does not fit at the tail, the producer writes a skip sentinel there and the real record at offset 0. Both are published by one `memory_order_release` store of `write_bytes`.
- **False sharing**: producer cursors (`write_bytes`, `dropped_count`) and consumer cursors (`read_bytes`, `dropped_reported`) sit on separate 64-byte cache lines. The producer's cached copy of `read_bytes` is kept in process memory, not in shared memory.
- **Untrusted contents**: the consumer treats ring contents as untrusted. A frame length that does not fit the ring marks the channel corrupted, and `flatlogd` detaches it instead of reading out of bounds.

### Timestamps

`Logger::create()` calibrates the TSC once per process over a 20 ms window and stores `tsc_ghz`, `tsc_base`, and `wall_ns_base` in the ring header. The hot path only executes `RDTSC`; `flatlogd` converts ticks to wall-clock nanoseconds.

### Ordering and drops

- **Ordering**: `flatlogd` writes the ready record with the smallest timestamp across rings. Records from one ring are strictly ordered. Across rings the order is approximate, because a ring that is empty at that moment may later deliver an older record. Sort offline if you need strict global order.
- **Drops**: `flatlogd` checks drop counters every 200 ms and when it detaches a ring, not on every record. The counter shares a cache line with `write_bytes`, so reading it per record would slow the producer. Drop records are therefore timestamped when they are observed, not when the drop happened.

## Project Layout

```text
flatlog/
├── include/flatlog/
│   ├── flatlog.hpp        # Umbrella header: Logger, Channel, LogEvent protocol
│   ├── logger.hpp         # Logger: producer side of one ring (primary API)
│   ├── channel.hpp        # Channel: consumer side of one ring (flatlogd, tests)
│   ├── decoder.hpp        # FlogReader and Formatter for .flog files
│   ├── protocol.hpp       # ShmHeader, LogEvent concept, .flog binary format
│   ├── ring_buffer.hpp    # Lock-free SPSC Producer / Consumer / Record
│   ├── tsc_clock.hpp      # RDTSC and startup wall-clock calibration
│   └── shm_region.hpp     # Internal: POSIX SHM ownership, prefault, mlock, flock liveness
├── daemon/flatlogd.cpp    # Discovery, k-way merge, and crash-recovery daemon
├── tools/flatlog_cat.cpp  # .flog decoder CLI
├── examples/demo_producer.cpp
├── benchmarks/bench_flatlog.cpp
└── tests/
    ├── test_ring_buffer.cpp
    ├── test_shm_crash.cpp # SIGKILL recovery, PID-reuse-proof liveness, Logger lifecycle
    └── test_decoder.cpp
```

## License

[MIT](LICENSE)

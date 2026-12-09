#include "flatlog/flatlog.hpp"
#include "test_check.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <thread>
#include <vector>

using namespace flatlog;

struct TestOrder {
  static constexpr uint16_t kTypeId = 1;

  uint64_t order_id;
  int64_t price;
  int32_t qty;
  uint32_t pad;
};
static_assert(LogEvent<TestOrder>);

struct OtherEvent {
  static constexpr uint16_t kTypeId = 2;
  uint64_t a;
  uint64_t b;
  uint64_t c;
};
static_assert(LogEvent<OtherEvent>);

struct ReservedBadEvent {
  static constexpr uint16_t kTypeId = kTypeRawText;
  uint64_t x;
};
static_assert(!LogEvent<ReservedBadEvent>);

struct HeapRingFixture {
  alignas(kShmHeaderSize) ShmHeader header{};
  std::vector<std::byte> buffer;

  explicit HeapRingFixture(size_t capacity) : buffer(capacity) {
    header.version = kProtocolVersion;
    header.capacity = capacity;
    header.magic.store(kShmMagic, std::memory_order_release);
  }
};

// Test 1: variable-length writes + exact wrap-around boundary (leaving 16B at tail)
void test_wrap_around_exact_boundary() {
  HeapRingFixture fix(4096); // Minimum valid capacity (4KB)
  Producer prod(&fix.header, fix.buffer.data());
  Consumer cons(&fix.header, fix.buffer.data());

  // 48B per record (16B header + 32B payload)
  // 4096 = 85 * 48 + 16 -> after 85 records, exactly 16 bytes remain at tail
  std::vector<std::byte> payload32(32, std::byte{0xAB});
  for (int i = 0; i < 85; ++i) {
    CHECK(prod.log_bytes(10, payload32, static_cast<uint64_t>(i)));
  }
  CHECK(fix.header.write_bytes.load() == 85 * 48); // 4080

  // Consume 2 records to free 96 bytes at the front
  Record rec;
  for (int i = 0; i < 2; ++i) {
    CHECK(cons.try_read(rec));
    CHECK(rec.tsc() == static_cast<uint64_t>(i));
    cons.consume();
  }

  // Record #86: only 16B left at tail -> must write 16B Skip sentinel and wrap to offset 0
  CHECK(prod.log(TestOrder{.order_id = 999, .price = 10050, .qty = 10, .pad = 0},
                 85));

  // Read remaining 83 old records
  for (int i = 2; i < 85; ++i) {
    CHECK(cons.try_read(rec));
    CHECK(rec.type_id() == 10);
    CHECK(rec.tsc() == static_cast<uint64_t>(i));
    cons.consume();
  }

  // Next read should transparently skip the Skip sentinel and return TestOrder
  CHECK(cons.try_read(rec));
  CHECK(rec.type_id() == TestOrder::kTypeId);
  CHECK(rec.tsc() == 85);
  const auto got = rec.get<TestOrder>();
  CHECK(got.has_value());
  CHECK(got->order_id == 999 && got->price == 10050 && got->qty == 10);
  // Type mismatch must safely return std::nullopt even when sizeof matches
  CHECK(!rec.get<OtherEvent>().has_value());
  cons.consume();

  CHECK(!cons.try_read(rec));
  CHECK(!cons.corrupted());
  std::cout << "[PASS] test_wrap_around_exact_boundary\n";
}

// Test 2: backpressure when full, recovery, max_payload (> cap/2) rejection, and safe commit after failed reserve
void test_full_max_payload_and_recovery() {
  HeapRingFixture fix(4096);
  Producer prod(&fix.header, fix.buffer.data());
  Consumer cons(&fix.header, fix.buffer.data());

  // Payload > cap/2 - 16 must be rejected immediately (prevents wrap-around livelock)
  const size_t max_len = prod.max_payload();
  CHECK(max_len == 2048 - sizeof(RecordHeader));
  CHECK(max_len == max_payload(4096));
  std::vector<std::byte> too_big(max_len + 1, std::byte{0x11});
  CHECK(!prod.log_bytes(10, too_big, 1));
  CHECK(prod.dropped() == 1);

  // A span longer than 4 GiB must be rejected before narrowing to the uint32_t header
  // field (otherwise the truncated length passes the bound and memcpy overruns the ring).
  // The bound check fires before any byte is read, so the data pointer is never dereferenced.
  const std::span<const std::byte> huge(too_big.data(), (size_t{1} << 32) + 16);
  CHECK(!prod.log_bytes(10, huge, 1));
  CHECK(prod.dropped() == 2);

  // Failed reserve() followed by commit() must be a safe no-op
  CHECK(prod.reserve(10, max_len + 1, 2).data() == nullptr);
  prod.commit();
  CHECK(fix.header.write_bytes.load() == 0);
  CHECK(prod.dropped() == 3);

  // A zero-length reservation that succeeds is distinguishable from failure
  const auto empty_slot = prod.reserve(11, 0, 3);
  CHECK(empty_slot.data() != nullptr && empty_slot.empty());
  prod.commit();
  CHECK(fix.header.write_bytes.load() == frame_size(0));
  Record rec;
  CHECK(cons.try_read(rec) && rec.type_id() == 11 && rec.payload().empty());
  cons.consume();

  // Fill ring with TestOrder records (48B each) until full
  uint64_t accepted = 0;
  while (prod.log(TestOrder{.order_id = accepted, .price = 100, .qty = 1, .pad = 0},
                  accepted)) {
    ++accepted;
  }
  CHECK(accepted == 85);
  CHECK(prod.dropped() == 4);

  // After consuming 1 record, wrap-around succeeds
  CHECK(cons.try_read(rec));
  cons.consume();

  CHECK(prod.log(
      TestOrder{.order_id = 86, .price = 200, .qty = 2, .pad = 0}, 86));
  std::cout << "[PASS] test_full_max_payload_and_recovery\n";
}

// Test 3: consume() without a successful try_read() must never move the read cursor
// (e.g. a restarted flatlogd re-attaching to a ring that was already partly drained).
void test_stray_consume_is_noop() {
  HeapRingFixture fix(4096);
  {
    Producer prod(&fix.header, fix.buffer.data());
    Consumer cons(&fix.header, fix.buffer.data());
    std::vector<std::byte> payload32(32);
    for (int i = 0; i < 50; ++i) {
      CHECK(prod.log_bytes(10, payload32, 0));
    }
    Record rec;
    while (cons.try_read(rec)) {
      cons.consume();
    }
    cons.consume(); // already consumed: no-op
  }
  const uint64_t drained = fix.header.read_bytes.load();
  CHECK(drained == fix.header.write_bytes.load() && drained == 50 * 48);

  Consumer fresh(&fix.header, fix.buffer.data());
  fresh.consume(); // never read anything
  CHECK(fix.header.read_bytes.load() == drained);

  Record rec;
  CHECK(!fresh.try_read(rec));
  fresh.consume(); // empty ring
  CHECK(fix.header.read_bytes.load() == drained);

  // The producer must still see exactly one ring of free space
  Producer prod(&fix.header, fix.buffer.data());
  std::vector<std::byte> payload32(32);
  uint64_t accepted = 0;
  while (prod.log_bytes(10, payload32, 0)) {
    ++accepted;
  }
  CHECK(accepted == 4096 / 48); // 85 frames; the remaining 16B cannot fit a frame
  std::cout << "[PASS] test_stray_consume_is_noop\n";
}

static_assert(!std::is_copy_constructible_v<Producer>);
static_assert(!std::is_copy_constructible_v<Consumer>);
static_assert(!std::is_copy_constructible_v<Logger>);
static_assert(!std::is_copy_constructible_v<Channel>);
static_assert(std::is_nothrow_move_constructible_v<Logger>);
static_assert(std::is_nothrow_move_constructible_v<Channel>);

// Test 4: consumer detects corrupted payload_len in shared memory instead of reading out of bounds
void test_corrupted_payload_len_detection() {
  HeapRingFixture fix(4096);
  Producer prod(&fix.header, fix.buffer.data());
  Consumer cons(&fix.header, fix.buffer.data());

  CHECK(prod.log_text("ok", 1));

  // Corrupt payload_len in shared memory to exceed ring bounds
  auto *hdr = reinterpret_cast<RecordHeader *>(fix.buffer.data());
  hdr->payload_len = 1'000'000;

  Record rec;
  CHECK(!cons.try_read(rec));
  CHECK(cons.corrupted());
  std::cout << "[PASS] test_corrupted_payload_len_detection\n";
}

// Test 5: ergonomic log / log_text / poll API
void test_poll_and_text() {
  HeapRingFixture fix(4096);
  Producer prod(&fix.header, fix.buffer.data());
  Consumer cons(&fix.header, fix.buffer.data());

  CHECK(prod.log_text("engine ready", 100));
  CHECK(prod.log(TestOrder{.order_id = 42, .price = 5000, .qty = 3, .pad = 0},
                 200));

  size_t seen = 0;
  const size_t n = cons.poll(
      [&](const Record &r) {
        if (seen == 0) {
          CHECK(r.type_id() == kTypeRawText);
          CHECK(r.tsc() == 100);
          CHECK(r.text() == "engine ready");
        } else if (seen == 1) {
          CHECK(r.type_id() == TestOrder::kTypeId);
          CHECK(r.tsc() == 200);
          const auto ord = r.get<TestOrder>();
          CHECK(ord.has_value());
          CHECK(ord->order_id == 42 && ord->price == 5000 && ord->qty == 3);
        }
        ++seen;
      },
      16);

  CHECK(n == 2 && seen == 2);
  CHECK(cons.poll([](const Record &) {}) == 0);
  std::cout << "[PASS] test_poll_and_text\n";
}

// Test 6: multi-threaded SPSC variable-length stress test (TSan memory-order verification)
void test_spsc_multithread_stress() {
  HeapRingFixture fix(64 * 1024); // 64KB to force frequent wrap-arounds
  Producer prod(&fix.header, fix.buffer.data());
  Consumer cons(&fix.header, fix.buffer.data());

  constexpr uint64_t kTotalMsgs = 200'000;

  std::thread producer_thread([&] {
    std::vector<std::byte> buf(256);
    for (uint64_t seq = 0; seq < kTotalMsgs; ++seq) {
      size_t len = (seq % 200) + 1;
      buf[0] = static_cast<std::byte>(seq & 0xFF);
      if (len > 1) {
        buf[len - 1] = static_cast<std::byte>((seq >> 8) & 0xFF);
      }

      while (!prod.log_bytes(10, std::span<const std::byte>(buf.data(), len),
                             seq)) {
        std::this_thread::yield();
      }
    }
  });

  std::thread consumer_thread([&] {
    Record rec;
    for (uint64_t expected = 0; expected < kTotalMsgs; ++expected) {
      while (!cons.try_read(rec)) {
        CHECK(!cons.corrupted());
        std::this_thread::yield();
      }
      CHECK(rec.type_id() == 10);
      CHECK(rec.tsc() == expected);
      const size_t expected_len = (expected % 200) + 1;
      const auto p = rec.payload();
      CHECK(p.size() == expected_len);
      CHECK(p[0] == static_cast<std::byte>(expected & 0xFF));
      if (expected_len > 1) {
        CHECK(p[expected_len - 1] ==
              static_cast<std::byte>((expected >> 8) & 0xFF));
      }
      cons.consume();
    }
  });

  producer_thread.join();
  consumer_thread.join();
  std::cout << "[PASS] test_spsc_multithread_stress (" << kTotalMsgs
            << " msgs)\n";
}

int main() {
  test_wrap_around_exact_boundary();
  test_full_max_payload_and_recovery();
  test_stray_consume_is_noop();
  test_corrupted_payload_len_detection();
  test_poll_and_text();
  test_spsc_multithread_stress();
  return 0;
}

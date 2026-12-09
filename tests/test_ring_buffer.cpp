#include "flatlog/ring_buffer.hpp"

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <thread>
#include <vector>

using namespace flatlog;

struct TestOrder {
  uint64_t order_id;
  int64_t price;
  int32_t qty;
  uint32_t pad;
};

struct HeapRingFixture {
  alignas(kShmHeaderSize) ShmHeader header{};
  std::vector<std::byte> buffer;

  explicit HeapRingFixture(size_t capacity) : buffer(capacity) {
    header.version = kProtocolVersion;
    header.capacity = capacity;
    header.magic.store(kShmMagic, std::memory_order_release);
  }
};

// Test 1: variable-length writes + exact wrap-around boundary (leaving exactly
// 16B at tail)
void test_wrap_around_exact_boundary() {
  HeapRingFixture fix(4096); // Minimum valid capacity (4KB)
  RingBufferProducer prod(&fix.header, fix.buffer.data());
  RingBufferConsumer cons(&fix.header, fix.buffer.data());

  // 48B per record (16B header + 32B payload)
  // 4096 = 85 * 48 + 16 -> after 85 records, exactly 16 bytes remain at tail
  std::vector<std::byte> payload32(32, std::byte{0xAB});
  for (int i = 0; i < 85; ++i) {
    assert(prod.write_bytes(1, payload32, static_cast<uint64_t>(i)));
  }
  assert(fix.header.write_bytes.load() == 85 * 48); // 4080

  // Consume 2 records to free 96 bytes at the front
  RecordView view;
  for (int i = 0; i < 2; ++i) {
    assert(cons.try_read(view));
    assert(view.header->tsc == static_cast<uint64_t>(i));
    cons.consume();
  }

  // Record #86: only 16B left at tail -> must write 16B Skip sentinel and wrap
  // to offset 0
  TestOrder ord{999, 10050, 10, 0};
  assert(prod.write_pod(2, ord, 85));

  // Read remaining 83 old records
  for (int i = 2; i < 85; ++i) {
    assert(cons.try_read(view));
    assert(view.header->type_id == 1);
    assert(view.header->tsc == static_cast<uint64_t>(i));
    cons.consume();
  }

  // Next read should transparently skip the Skip sentinel and return TestOrder
  assert(cons.try_read(view));
  assert(view.header->type_id == 2);
  assert(view.header->tsc == 85);
  const auto &got = view.as_pod<TestOrder>();
  assert(got.order_id == 999 && got.price == 10050 && got.qty == 10);
  const auto got_copy = view.read_pod<TestOrder>();
  assert(got_copy.order_id == 999 && got_copy.price == 10050 &&
         got_copy.qty == 10);
  cons.consume();

  assert(!cons.try_read(view)); // Queue is empty
  std::cout << "[PASS] test_wrap_around_exact_boundary\n";
}

// Test 2: backpressure when full and recovery after consumption
void test_full_and_recovery() {
  HeapRingFixture fix(4096);
  RingBufferProducer prod(&fix.header, fix.buffer.data());
  RingBufferConsumer cons(&fix.header, fix.buffer.data());

  // Each TestOrder takes frame_size(24) = 48B; 4096 holds at most 85 records
  for (uint64_t i = 0; i < 85; ++i) {
    assert(prod.emplace_pod<TestOrder>(1, i, i, 100, 1, 0u));
  }
  // Record #86 must fail and increment dropped_count
  assert(!prod.emplace_pod<TestOrder>(1, 85, 85ULL, 100, 1, 0u));
  assert(prod.dropped_count() == 1);

  // After consuming 1 record (16B tail + 48B head = 64B >= 16B Skip + 48B
  // Frame), write succeeds
  RecordView view;
  assert(cons.try_read(view));
  cons.consume();

  assert(prod.emplace_pod<TestOrder>(1, 86, 86ULL, 200, 2, 0u));
  std::cout << "[PASS] test_full_and_recovery\n";
}

// Test 3: multi-threaded SPSC variable-length stress test (for TSan
// memory-order verification)
void test_spsc_multithread_stress() {
  HeapRingFixture fix(64 * 1024); // 64KB to force frequent wrap-arounds
  RingBufferProducer prod(&fix.header, fix.buffer.data());
  RingBufferConsumer cons(&fix.header, fix.buffer.data());

  constexpr uint64_t kTotalMsgs = 200'000;

  std::thread producer_thread([&] {
    std::vector<std::byte> buf(256);
    for (uint64_t seq = 0; seq < kTotalMsgs; ++seq) {
      // Variable length cycling between 1 and 200 bytes
      size_t len = (seq % 200) + 1;
      buf[0] = static_cast<std::byte>(seq & 0xFF);
      if (len > 1) {
        buf[len - 1] = static_cast<std::byte>((seq >> 8) & 0xFF);
      }

      while (!prod.write_bytes(10, std::span<const std::byte>(buf.data(), len),
                               seq)) {
        std::this_thread::yield();
      }
    }
  });

  std::thread consumer_thread([&] {
    RecordView view;
    for (uint64_t expected = 0; expected < kTotalMsgs; ++expected) {
      while (!cons.try_read(view)) {
        std::this_thread::yield();
      }
      assert(view.header->type_id == 10);
      assert(view.header->tsc == expected);
      size_t expected_len = (expected % 200) + 1;
      assert(view.header->payload_len == expected_len);
      assert(view.payload[0] == static_cast<std::byte>(expected & 0xFF));
      if (expected_len > 1) {
        assert(view.payload[expected_len - 1] ==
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
  test_full_and_recovery();
  test_spsc_multithread_stress();
  return 0;
}
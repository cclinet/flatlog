#include "flatlog/shm_region.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <span>
#include <string>
#include <string_view>
#include <unistd.h>

using namespace flatlog;

struct DemoOrder {
  uint64_t order_id;
  int64_t price;
  int32_t qty;
  uint32_t side; // 0 = buy, 1 = sell
  std::array<char, 16> symbol;
};
static_assert(sizeof(DemoOrder) == 40);

static void write_text(RingBufferProducer &prod, std::string_view msg) {
  const auto bytes = std::as_bytes(std::span<const char>(msg.data(), msg.size()));
  (void)prod.write_bytes(kTypeRawText, bytes, rdtsc(), record_flags::kIsText);
}

int main() {
  const std::string shm_name = "/flatlog_demo_" + std::to_string(getpid());
  constexpr size_t kCapacity = 1024 * 1024; // 1 MB

  auto region = ShmRegion::create(shm_name, kCapacity);
  auto prod = region.make_producer();

  write_text(prod, "demo_producer started");

  constexpr std::array<char, 16> kSymbol{"IF2612"};
  for (uint64_t i = 1; i <= 10; ++i) {
    (void)prod.emplace_pod<DemoOrder>(
        1, rdtsc(), i, static_cast<int64_t>(10000 + i * 5), 10,
        static_cast<uint32_t>(i & 1), kSymbol);
  }

  write_text(prod, "demo_producer finished");

  // Intentionally skip region.unlink(): flatlogd detects process exit, drains remaining logs, and unlinks SHM
  std::cout << "[demo_producer] wrote 12 records into " << shm_name << "\n";
  return 0;
}

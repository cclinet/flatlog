#include "flatlog/flatlog.hpp"

#include <array>
#include <cstdint>
#include <iostream>

using namespace flatlog;

struct DemoOrder {
  static constexpr uint16_t kTypeId = 1;

  uint64_t order_id;
  int64_t price;
  int32_t qty;
  uint32_t side; // 0 = buy, 1 = sell
  std::array<char, 16> symbol;
};
static_assert(sizeof(DemoOrder) == 40);
static_assert(LogEvent<DemoOrder>);

int main() {
  auto log = Logger::create("demo", {.capacity = 1024 * 1024});

  (void)log.log_text("demo_producer started");

  constexpr std::array<char, 16> kSymbol{"IF2612"};
  for (uint64_t i = 1; i <= 10; ++i) {
    (void)log.log(DemoOrder{
        .order_id = i,
        .price = static_cast<int64_t>(10000 + i * 5),
        .qty = 10,
        .side = static_cast<uint32_t>(i & 1),
        .symbol = kSymbol,
    });
  }

  (void)log.log_text("demo_producer finished");

  // Exiting releases the ring's producer lock; flatlogd then drains it and unlinks the SHM.
  std::cout << "[demo_producer] wrote 12 records into " << log.name() << "\n";
  return 0;
}

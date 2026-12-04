#include "flatlog/decoder.hpp"

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <sstream>
#include <string>

using namespace flatlog;

struct SampleOrder {
  uint64_t order_id;
  int64_t price;
};
static_assert(sizeof(SampleOrder) == 16);

static void append_bytes(std::string &buf, const void *p, size_t n) {
  buf.append(static_cast<const char *>(p), n);
}

static std::string build_sample_flog(bool add_truncated_tail = false) {
  std::string data;
  FileHeader fh{};
  fh.created_wall_ns = 1700000000'000'000'000ULL;
  append_bytes(data, &fh, sizeof(fh));

  // Record 1: Raw text
  {
    const std::string msg = "hello \"flatlog\"\nline2";
    DiskRecordHeader dh{};
    dh.wall_ns = 1700000000'123'456'789ULL;
    dh.pid = 1001;
    dh.tid = 2001;
    dh.type_id = kTypeRawText;
    dh.flags = record_flags::kIsText;
    dh.payload_len = static_cast<uint32_t>(msg.size());
    append_bytes(data, &dh, sizeof(dh));
    append_bytes(data, msg.data(), msg.size());
  }

  // Record 2: Binary POD (type_id = 42)
  {
    SampleOrder ord{999, 10050};
    DiskRecordHeader dh{};
    dh.wall_ns = 1700000001'000'000'001ULL;
    dh.pid = 1002;
    dh.tid = 2002;
    dh.type_id = 42;
    dh.flags = record_flags::kNone;
    dh.payload_len = sizeof(ord);
    append_bytes(data, &dh, sizeof(dh));
    append_bytes(data, &ord, sizeof(ord));
  }

  // Record 3: Unknown binary (hex fallback)
  {
    const uint8_t raw[3] = {0xDE, 0xAD, 0xBE};
    DiskRecordHeader dh{};
    dh.wall_ns = 1700000002'000'000'000ULL;
    dh.pid = 1001;
    dh.tid = 2001;
    dh.type_id = 77;
    dh.flags = record_flags::kNone;
    dh.payload_len = sizeof(raw);
    append_bytes(data, &dh, sizeof(dh));
    append_bytes(data, raw, sizeof(raw));
  }

  if (add_truncated_tail) {
    // Simulate power-loss truncation: write only a partial DiskRecordHeader
    const uint8_t partial[10] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    append_bytes(data, partial, sizeof(partial));
  }
  return data;
}

void test_text_and_custom_formatter() {
  FlogDecoder dec;
  dec.register_formatter(42, [](std::span<const std::byte> p) -> std::string {
    assert(p.size() == sizeof(SampleOrder));
    SampleOrder ord{};
    std::memcpy(&ord, p.data(), sizeof(ord));
    return "order_id=" + std::to_string(ord.order_id) +
           " price=" + std::to_string(ord.price);
  });

  std::istringstream iss(build_sample_flog(false));
  std::ostringstream oss;
  DecodeOptions opts{};
  opts.utc = true;

  const auto stats = dec.decode_stream(iss, oss, opts);
  assert(stats.total_records == 3);
  assert(stats.emitted_records == 3);
  assert(!stats.truncated_tail);

  const std::string out = oss.str();
  assert(out.find("2023-11-14 22:13:20.123456789") != std::string::npos);
  assert(out.find("hello \"flatlog\"\nline2") != std::string::npos);
  assert(out.find("order_id=999 price=10050") != std::string::npos);
  assert(out.find("0xdeadbe") != std::string::npos);
  std::cout << "[PASS] test_text_and_custom_formatter\n";
}

void test_jsonl_and_filters() {
  FlogDecoder dec;
  std::istringstream iss(build_sample_flog(true));
  std::ostringstream oss;
  DecodeOptions opts{};
  opts.format = OutputFormat::JsonLines;
  opts.utc = true;
  opts.filter_pid = 1001;

  const auto stats = dec.decode_stream(iss, oss, opts);
  assert(stats.total_records == 3);
  assert(stats.emitted_records == 2);
  assert(stats.truncated_tail);

  const std::string out = oss.str();
  assert(out.find("\"payload\":\"hello \\\"flatlog\\\"\\nline2\"") !=
         std::string::npos);
  assert(out.find("\"payload\":\"0xdeadbe\"") != std::string::npos);
  assert(out.find("\"pid\":1002") == std::string::npos);
  std::cout << "[PASS] test_jsonl_and_filters\n";
}

int main() {
  test_text_and_custom_formatter();
  test_jsonl_and_filters();
  return 0;
}

#include "flatlog/decoder.hpp"
#include "test_check.hpp"

#include <cstddef>
#include <cstdint>
#include <iostream>
#include <sstream>
#include <string>

using namespace flatlog;

struct SampleOrder {
  static constexpr uint16_t kTypeId = 42;

  uint64_t order_id;
  int64_t price;
};
static_assert(sizeof(SampleOrder) == 16);
static_assert(LogEvent<SampleOrder>);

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
    dh.type_id = SampleOrder::kTypeId;
    dh.payload_len = sizeof(ord);
    append_bytes(data, &dh, sizeof(dh));
    append_bytes(data, &ord, sizeof(ord));
  }

  // Record 3: System kTypeDropped record (delta = 17)
  {
    const uint64_t dropped_delta = 17;
    DiskRecordHeader dh{};
    dh.wall_ns = 1700000001'500'000'000ULL;
    dh.pid = 1001;
    dh.tid = 2001;
    dh.type_id = kTypeDropped;
    dh.payload_len = sizeof(dropped_delta);
    append_bytes(data, &dh, sizeof(dh));
    append_bytes(data, &dropped_delta, sizeof(dropped_delta));
  }

  // Record 4: Unknown binary (hex fallback)
  {
    const uint8_t raw[3] = {0xDE, 0xAD, 0xBE};
    DiskRecordHeader dh{};
    dh.wall_ns = 1700000002'000'000'000ULL;
    dh.pid = 1001;
    dh.tid = 2001;
    dh.type_id = 77;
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
  Formatter fmt;
  fmt.on<SampleOrder>([](const SampleOrder &ord) {
    return "order_id=" + std::to_string(ord.order_id) +
           " price=" + std::to_string(ord.price);
  });

  std::istringstream iss(build_sample_flog(false));
  FlogReader reader(iss);
  std::ostringstream oss;

  DiskRecord rec;
  uint64_t count = 0;
  while (reader.next(rec)) {
    fmt.emit(oss, rec, OutputFormat::Text, /*utc=*/true);
    ++count;
  }

  CHECK(count == 4);
  CHECK(!reader.truncated_tail());

  const std::string out = oss.str();
  CHECK(out.find("2023-11-14 22:13:20.123456789") != std::string::npos);
  CHECK(out.find("hello \"flatlog\"\nline2") != std::string::npos);
  CHECK(out.find("order_id=999 price=10050") != std::string::npos);
  CHECK(out.find("[DROPPED] count=17") != std::string::npos);
  CHECK(out.find("0xdeadbe") != std::string::npos);
  std::cout << "[PASS] test_text_and_custom_formatter\n";
}

void test_jsonl_and_filters() {
  Formatter fmt;
  std::istringstream iss(build_sample_flog(true));
  FlogReader reader(iss);
  std::ostringstream oss;

  FilterOptions filter{};
  filter.pid = 1001;

  DiskRecord rec;
  uint64_t total = 0;
  uint64_t emitted = 0;
  while (reader.next(rec)) {
    ++total;
    if (filter.matches(rec.header)) {
      fmt.emit(oss, rec, OutputFormat::JsonLines, /*utc=*/true);
      ++emitted;
    }
  }

  CHECK(total == 4);
  CHECK(emitted == 3);
  CHECK(reader.truncated_tail());

  const std::string out = oss.str();
  CHECK(out.find("\"payload\":\"hello \\\"flatlog\\\"\\nline2\"") !=
        std::string::npos);
  CHECK(out.find("\"payload\":\"[DROPPED] count=17\"") != std::string::npos);
  CHECK(out.find("\"payload\":\"0xdeadbe\"") != std::string::npos);
  CHECK(out.find("\"pid\":1002") == std::string::npos);
  std::cout << "[PASS] test_jsonl_and_filters\n";
}

// Follow mode: a record whose tail has not been written yet must be retried from its
// start once the writer finishes it, without skipping or duplicating records.
void test_follow_resumes_after_partial_record() {
  const std::string full = build_sample_flog(false);
  const size_t first_record_end =
      sizeof(FileHeader) + sizeof(DiskRecordHeader) +
      std::string("hello \"flatlog\"\nline2").size();
  // Cut in the middle of record 2's payload
  const size_t cut = first_record_end + sizeof(DiskRecordHeader) + 5;

  std::stringstream ss;
  ss << full.substr(0, cut);
  FlogReader reader(ss);

  DiskRecord rec;
  CHECK(reader.next(rec) && rec.header.type_id == kTypeRawText);
  CHECK(!reader.next(rec));
  CHECK(reader.truncated_tail());
  CHECK(!reader.next(rec)); // retrying before more data arrives stays put

  ss.clear();
  ss.seekp(0, std::ios::end);
  ss << full.substr(cut);

  CHECK(reader.next(rec) && rec.header.type_id == SampleOrder::kTypeId);
  CHECK(rec.payload.size() == sizeof(SampleOrder));
  CHECK(reader.next(rec) && rec.header.type_id == kTypeDropped);
  CHECK(reader.next(rec) && rec.header.type_id == 77);
  CHECK(!reader.next(rec));
  CHECK(!reader.truncated_tail());
  std::cout << "[PASS] test_follow_resumes_after_partial_record\n";
}

int main() {
  test_text_and_custom_formatter();
  test_jsonl_and_filters();
  test_follow_resumes_after_partial_record();
  return 0;
}

#pragma once

#include "flatlog/protocol.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <fstream>
#include <functional>
#include <istream>
#include <optional>
#include <ostream>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace flatlog {

enum class OutputFormat {
  Text,
  JsonLines,
};

struct DiskRecord {
  DiskRecordHeader header{};
  std::vector<std::byte> payload;
};

struct FilterOptions {
  std::optional<uint16_t> type_id{};
  std::optional<uint32_t> pid{};

  [[nodiscard]] bool matches(const DiskRecordHeader &hdr) const noexcept {
    if (type_id && hdr.type_id != *type_id) {
      return false;
    }
    if (pid && hdr.pid != *pid) {
      return false;
    }
    return true;
  }
};

// Format nanosecond wall-clock timestamp as "YYYY-MM-DD HH:MM:SS.nnnnnnnnn"
inline std::string format_wall_ns(uint64_t wall_ns, bool utc = false) {
  const auto sec = static_cast<std::time_t>(wall_ns / 1'000'000'000ULL);
  const uint32_t nsec = static_cast<uint32_t>(wall_ns % 1'000'000'000ULL);

  std::tm tm_buf{};
#if defined(_WIN32)
  if (utc) {
    gmtime_s(&tm_buf, &sec);
  } else {
    localtime_s(&tm_buf, &sec);
  }
#else
  if (utc) {
    gmtime_r(&sec, &tm_buf);
  } else {
    localtime_r(&sec, &tm_buf);
  }
#endif

  char buf[64];
  std::snprintf(buf, sizeof(buf), "%04d-%02d-%02d %02d:%02d:%02d.%09u",
                tm_buf.tm_year + 1900, tm_buf.tm_mon + 1, tm_buf.tm_mday,
                tm_buf.tm_hour, tm_buf.tm_min, tm_buf.tm_sec, nsec);
  return std::string(buf);
}

inline std::string to_hex(std::span<const std::byte> data) {
  static constexpr char kHex[] = "0123456789abcdef";
  std::string out;
  out.reserve(data.size() * 2);
  for (std::byte b : data) {
    const auto v = static_cast<uint8_t>(b);
    out.push_back(kHex[v >> 4]);
    out.push_back(kHex[v & 0x0F]);
  }
  return out;
}

inline std::string json_escape(std::string_view s) {
  std::string out;
  out.reserve(s.size() + 8);
  for (unsigned char c : s) {
    switch (c) {
    case '"':
      out += "\\\"";
      break;
    case '\\':
      out += "\\\\";
      break;
    case '\b':
      out += "\\b";
      break;
    case '\f':
      out += "\\f";
      break;
    case '\n':
      out += "\\n";
      break;
    case '\r':
      out += "\\r";
      break;
    case '\t':
      out += "\\t";
      break;
    default:
      if (c < 0x20) {
        char buf[8];
        std::snprintf(buf, sizeof(buf), "\\u%04x", c);
        out += buf;
      } else {
        out.push_back(static_cast<char>(c));
      }
      break;
    }
  }
  return out;
}

// Streaming reader for .flog binary files (supports both offline iteration and live follow).
class FlogReader {
public:
  explicit FlogReader(std::istream &is) : is_(&is) { read_and_validate_header(); }

  explicit FlogReader(const std::string &path)
      : owned_ifs_(path, std::ios::binary), is_(&owned_ifs_) {
    if (!owned_ifs_) {
      throw std::runtime_error("failed to open input file: " + path);
    }
    read_and_validate_header();
  }

  // is_ may point at owned_ifs_, so the reader is pinned in place.
  FlogReader(const FlogReader &) = delete;
  FlogReader &operator=(const FlogReader &) = delete;
  FlogReader(FlogReader &&) = delete;
  FlogReader &operator=(FlogReader &&) = delete;

  [[nodiscard]] const FileHeader &file_header() const noexcept { return fh_; }
  [[nodiscard]] bool truncated_tail() const noexcept { return truncated_tail_; }

  // Read the next complete record. Returns false at EOF or on a truncated trailing record.
  // Calling next() again later (follow mode) resumes at the end of the last complete record.
  [[nodiscard]] bool next(DiskRecord &out) {
    // Sequential reads stay in the stream buffer; seek only to rewind after a short read,
    // since seekg() discards the buffer and costs one read() syscall per record.
    if (resync_) {
      is_->clear();
      is_->seekg(offset_, std::ios::beg);
      resync_ = false;
    }

    DiskRecordHeader hdr{};
    is_->read(reinterpret_cast<char *>(&hdr), sizeof(hdr));
    const auto got_hdr = is_->gcount();
    if (got_hdr != static_cast<std::streamsize>(sizeof(hdr))) {
      return stop(/*truncated=*/got_hdr != 0);
    }

    // Read in bounded chunks so a corrupt payload_len at the tail cannot force a
    // multi-GiB allocation before the short read is noticed.
    constexpr size_t kChunk = 64 * 1024;
    out.payload.clear();
    for (size_t got = 0; got < hdr.payload_len;) {
      const size_t n = std::min<size_t>(hdr.payload_len - got, kChunk);
      out.payload.resize(got + n);
      is_->read(reinterpret_cast<char *>(out.payload.data() + got),
                static_cast<std::streamsize>(n));
      if (is_->gcount() != static_cast<std::streamsize>(n)) {
        return stop(/*truncated=*/true);
      }
      got += n;
    }

    out.header = hdr;
    offset_ += static_cast<std::streamoff>(sizeof(hdr) + hdr.payload_len);
    truncated_tail_ = false;
    return true;
  }

private:
  bool stop(bool truncated) noexcept {
    truncated_tail_ = truncated;
    resync_ = true;
    return false;
  }

  void read_and_validate_header() {
    is_->read(reinterpret_cast<char *>(&fh_), sizeof(fh_));
    if (is_->gcount() != static_cast<std::streamsize>(sizeof(fh_))) {
      throw std::runtime_error("file too small to contain FileHeader");
    }
    if (fh_.magic != kFileMagic) {
      throw std::runtime_error("invalid .flog file magic");
    }
    if (fh_.version != kProtocolVersion) {
      throw std::runtime_error("unsupported .flog protocol version: " +
                               std::to_string(fh_.version));
    }
    offset_ = static_cast<std::streamoff>(sizeof(fh_));
  }

  std::ifstream owned_ifs_;
  std::istream *is_{nullptr};
  FileHeader fh_{};
  std::streamoff offset_{0};
  bool truncated_tail_{false};
  bool resync_{false};
};

// Extensible formatter for DiskRecord (supports typed LogEvent callbacks, text, JSONL, and system events).
class Formatter {
public:
  using PayloadFormatter =
      std::function<std::string(std::span<const std::byte>)>;

  // Register a typed formatter for a LogEvent (auto-deduces type_id, validates size, and copies via memcpy).
  template <LogEvent T, typename Fn> void on(Fn &&fn) {
    on_raw(EventTraits<T>::type_id(),
           [f = std::forward<Fn>(fn)](
               std::span<const std::byte> data) -> std::string {
             if (data.size() != sizeof(T)) {
               return "<corrupt payload size: expected " +
                      std::to_string(sizeof(T)) + ", got " +
                      std::to_string(data.size()) + ">";
             }
             T ev{};
             std::memcpy(&ev, data.data(), sizeof(T));
             return f(ev);
           });
  }

  // Register a raw byte-span formatter for an arbitrary type_id.
  void on_raw(uint16_t type_id, PayloadFormatter fn) {
    formatters_[type_id] = std::move(fn);
  }

  [[nodiscard]] std::string format_payload(const DiskRecord &rec) const {
    const auto &hdr = rec.header;
    const std::span<const std::byte> payload = rec.payload;

    if (auto it = formatters_.find(hdr.type_id); it != formatters_.end()) {
      return it->second(payload);
    }
    if (hdr.type_id == kTypeRawText) {
      return std::string(reinterpret_cast<const char *>(payload.data()),
                         payload.size());
    }
    if (hdr.type_id == kTypeDropped) {
      if (payload.size() == sizeof(uint64_t)) {
        uint64_t delta = 0;
        std::memcpy(&delta, payload.data(), sizeof(delta));
        return "[DROPPED] count=" + std::to_string(delta);
      }
      return "[DROPPED] <corrupt payload>";
    }
    return "0x" + to_hex(payload);
  }

  void emit(std::ostream &os, const DiskRecord &rec,
            OutputFormat format = OutputFormat::Text, bool utc = false) const {
    const auto &hdr = rec.header;
    const std::string ts = format_wall_ns(hdr.wall_ns, utc);
    const std::string body = format_payload(rec);

    if (format == OutputFormat::JsonLines) {
      os << "{\"ts\":\"" << ts << "\",\"wall_ns\":" << hdr.wall_ns
         << ",\"pid\":" << hdr.pid << ",\"tid\":" << hdr.tid
         << ",\"type_id\":" << hdr.type_id << ",\"len\":" << hdr.payload_len
         << ",\"payload\":\"" << json_escape(body) << "\"}\n";
    } else {
      os << "[" << ts << "] pid=" << hdr.pid << " tid=" << hdr.tid
         << " type=" << hdr.type_id << " len=" << hdr.payload_len << " " << body
         << "\n";
    }
  }

private:
  std::unordered_map<uint16_t, PayloadFormatter> formatters_;
};

} // namespace flatlog

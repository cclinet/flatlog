#pragma once

#include "flatlog/protocol.hpp"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <fstream>
#include <functional>
#include <iomanip>
#include <ostream>
#include <span>
#include <sstream>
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

struct DecodeOptions {
  OutputFormat format{OutputFormat::Text};
  bool utc{false};
  int64_t filter_type{-1}; // < 0 means no filter
  int64_t filter_pid{-1};  // < 0 means no filter
  uint64_t limit{0};       // 0 means unlimited
};

struct DecodeStats {
  uint64_t total_records{0};
  uint64_t emitted_records{0};
  uint64_t total_payload_bytes{0};
  bool truncated_tail{false};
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

// Extensible binary .flog log decoder
class FlogDecoder {
public:
  using PayloadFormatter =
      std::function<std::string(std::span<const std::byte>)>;

  // Register a custom payload formatter for a user-defined type_id
  void register_formatter(uint16_t type_id, PayloadFormatter fn) {
    formatters_[type_id] = std::move(fn);
  }

  // Format a single record's payload
  [[nodiscard]] std::string
  format_payload(const DiskRecordHeader &hdr,
                 std::span<const std::byte> payload) const {
    if (auto it = formatters_.find(hdr.type_id); it != formatters_.end()) {
      return it->second(payload);
    }
    const bool is_text = (hdr.type_id == kTypeRawText) ||
                         ((hdr.flags & record_flags::kIsText) != 0);
    if (is_text) {
      return std::string(reinterpret_cast<const char *>(payload.data()),
                         payload.size());
    }
    return "0x" + to_hex(payload);
  }

  // Emit a single decoded record to an output stream (text or JSONL)
  void emit_record(std::ostream &os, const DiskRecordHeader &hdr,
                   std::span<const std::byte> payload,
                   const DecodeOptions &opts) const {
    const std::string ts = format_wall_ns(hdr.wall_ns, opts.utc);
    const std::string body = format_payload(hdr, payload);

    if (opts.format == OutputFormat::JsonLines) {
      os << "{\"ts\":\"" << ts << "\",\"wall_ns\":" << hdr.wall_ns
         << ",\"pid\":" << hdr.pid << ",\"tid\":" << hdr.tid
         << ",\"type_id\":" << hdr.type_id << ",\"flags\":" << hdr.flags
         << ",\"len\":" << hdr.payload_len << ",\"payload\":\""
         << json_escape(body) << "\"}\n";
    } else {
      os << "[" << ts << "] pid=" << hdr.pid << " tid=" << hdr.tid
         << " type=" << hdr.type_id << " len=" << hdr.payload_len << " " << body
         << "\n";
    }
  }

  // Read and validate the .flog FileHeader
  static FileHeader read_file_header(std::istream &is) {
    FileHeader fh{};
    is.read(reinterpret_cast<char *>(&fh), sizeof(fh));
    if (is.gcount() != static_cast<std::streamsize>(sizeof(fh))) {
      throw std::runtime_error("file too small to contain FileHeader");
    }
    if (fh.magic != kFileMagic) {
      throw std::runtime_error("invalid .flog file magic");
    }
    if (fh.version != kProtocolVersion) {
      throw std::runtime_error("unsupported .flog protocol version: " +
                               std::to_string(fh.version));
    }
    return fh;
  }

  // Stream-decode an entire input stream
  DecodeStats decode_stream(std::istream &is, std::ostream &os,
                            const DecodeOptions &opts = {}) const {
    (void)read_file_header(is);

    DecodeStats stats{};
    std::vector<std::byte> payload;

    while (true) {
      DiskRecordHeader hdr{};
      is.read(reinterpret_cast<char *>(&hdr), sizeof(hdr));
      const auto got_hdr = is.gcount();
      if (got_hdr == 0) {
        break; // Clean EOF
      }
      if (got_hdr != static_cast<std::streamsize>(sizeof(hdr))) {
        stats.truncated_tail = true;
        break;
      }

      payload.resize(hdr.payload_len);
      if (hdr.payload_len > 0) {
        is.read(reinterpret_cast<char *>(payload.data()),
                static_cast<std::streamsize>(hdr.payload_len));
        if (is.gcount() != static_cast<std::streamsize>(hdr.payload_len)) {
          stats.truncated_tail = true;
          break;
        }
      }

      ++stats.total_records;
      stats.total_payload_bytes += hdr.payload_len;

      if (opts.filter_type >= 0 &&
          hdr.type_id != static_cast<uint16_t>(opts.filter_type)) {
        continue;
      }
      if (opts.filter_pid >= 0 &&
          hdr.pid != static_cast<uint32_t>(opts.filter_pid)) {
        continue;
      }

      emit_record(os, hdr, payload, opts);
      ++stats.emitted_records;

      if (opts.limit > 0 && stats.emitted_records >= opts.limit) {
        break;
      }
    }
    return stats;
  }

  DecodeStats decode_file(const std::string &path, std::ostream &os,
                          const DecodeOptions &opts = {}) const {
    std::ifstream ifs(path, std::ios::binary);
    if (!ifs) {
      throw std::runtime_error("failed to open input file: " + path);
    }
    return decode_stream(ifs, os, opts);
  }

private:
  std::unordered_map<uint16_t, PayloadFormatter> formatters_;
};

} // namespace flatlog

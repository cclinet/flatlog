#include "flatlog/decoder.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>

using namespace flatlog;

namespace {

std::atomic<bool> g_stop{false};

void handle_signal(int) noexcept {
  g_stop.store(true, std::memory_order_relaxed);
}

struct DecodeStats {
  uint64_t total_records{0};
  uint64_t emitted_records{0};
  uint64_t total_payload_bytes{0};
  bool truncated_tail{false};
};

void print_usage(std::ostream &os) {
  os << "Usage: flatlog_cat <input.flog> [options]\n"
     << "Options:\n"
     << "  -o, --output <file>        Write output to file (default: stdout)\n"
     << "  --format <text|jsonl>      Output format (default: text)\n"
     << "  --type <id>                Filter by type_id\n"
     << "  --pid <pid>                Filter by producer PID\n"
     << "  -n, --limit <count>        Stop after emitting N records\n"
     << "  --utc                      Format timestamps in UTC\n"
     << "  -f, --follow               Follow file as new records are appended\n"
     << "  --stats                    Print summary stats to stderr\n"
     << "  -h, --help                 Show this help message\n";
}

} // namespace

int main(int argc, char **argv) {
  std::string input_path;
  std::string output_path;
  OutputFormat format = OutputFormat::Text;
  FilterOptions filter{};
  uint64_t limit = 0;
  bool utc = false;
  bool follow = false;
  bool show_stats = false;

  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "-h" || arg == "--help") {
      print_usage(std::cout);
      return 0;
    } else if ((arg == "-o" || arg == "--output") && i + 1 < argc) {
      output_path = argv[++i];
    } else if (arg == "--format" && i + 1 < argc) {
      const std::string fmt = argv[++i];
      if (fmt == "text") {
        format = OutputFormat::Text;
      } else if (fmt == "jsonl") {
        format = OutputFormat::JsonLines;
      } else {
        std::cerr << "Unknown format: " << fmt << " (expected text or jsonl)\n";
        return 1;
      }
    } else if (arg == "--type" && i + 1 < argc) {
      filter.type_id = static_cast<uint16_t>(std::stoul(argv[++i]));
    } else if (arg == "--pid" && i + 1 < argc) {
      filter.pid = static_cast<uint32_t>(std::stoul(argv[++i]));
    } else if ((arg == "-n" || arg == "--limit") && i + 1 < argc) {
      limit = std::stoull(argv[++i]);
    } else if (arg == "--utc") {
      utc = true;
    } else if (arg == "-f" || arg == "--follow") {
      follow = true;
    } else if (arg == "--stats") {
      show_stats = true;
    } else if (!arg.empty() && arg[0] != '-' && input_path.empty()) {
      input_path = arg;
    } else {
      std::cerr << "Invalid argument: " << arg << "\n";
      print_usage(std::cerr);
      return 1;
    }
  }

  if (input_path.empty()) {
    print_usage(std::cerr);
    return 1;
  }

  std::signal(SIGINT, handle_signal);
  std::signal(SIGTERM, handle_signal);

  try {
    std::ofstream ofs;
    std::ostream *out = &std::cout;
    if (!output_path.empty()) {
      ofs.open(output_path, std::ios::out | std::ios::trunc);
      if (!ofs) {
        std::cerr << "Failed to open output file: " << output_path << "\n";
        return 1;
      }
      out = &ofs;
    }

    FlogReader reader(input_path);
    Formatter formatter;
    DecodeStats stats{};
    DiskRecord rec{};

    while (!g_stop.load(std::memory_order_relaxed)) {
      if (!reader.next(rec)) {
        if (!follow) {
          stats.truncated_tail = reader.truncated_tail();
          break;
        }
        out->flush();
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        continue;
      }

      ++stats.total_records;
      stats.total_payload_bytes += rec.header.payload_len;

      if (!filter.matches(rec.header)) {
        continue;
      }

      formatter.emit(*out, rec, format, utc);
      ++stats.emitted_records;

      if (limit > 0 && stats.emitted_records >= limit) {
        break;
      }
    }
    out->flush();

    if (stats.truncated_tail) {
      std::cerr << "[flatlog_cat] warning: truncated record at EOF (ignored)\n";
    }
    if (show_stats) {
      std::cerr << "[flatlog_cat] total=" << stats.total_records
                << " emitted=" << stats.emitted_records
                << " payload_bytes=" << stats.total_payload_bytes << "\n";
    }
  } catch (const std::exception &e) {
    std::cerr << "[flatlog_cat] error: " << e.what() << "\n";
    return 1;
  }
  return 0;
}

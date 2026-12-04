#include "flatlog/decoder.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

using namespace flatlog;

namespace {

std::atomic<bool> g_stop{false};

void handle_signal(int) noexcept {
  g_stop.store(true, std::memory_order_relaxed);
}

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

DecodeStats follow_file(const std::string &path, std::ostream &os,
                        const FlogDecoder &decoder, const DecodeOptions &opts) {
  std::ifstream ifs(path, std::ios::binary);
  if (!ifs) {
    throw std::runtime_error("failed to open input file: " + path);
  }

  (void)FlogDecoder::read_file_header(ifs);
  std::streamoff offset = static_cast<std::streamoff>(sizeof(FileHeader));

  DecodeStats stats{};
  std::vector<std::byte> payload;

  while (!g_stop.load(std::memory_order_relaxed)) {
    ifs.clear();
    ifs.seekg(offset, std::ios::beg);

    DiskRecordHeader hdr{};
    ifs.read(reinterpret_cast<char *>(&hdr), sizeof(hdr));
    if (ifs.gcount() < static_cast<std::streamsize>(sizeof(hdr))) {
      os.flush();
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      continue;
    }

    payload.resize(hdr.payload_len);
    if (hdr.payload_len > 0) {
      ifs.read(reinterpret_cast<char *>(payload.data()),
               static_cast<std::streamsize>(hdr.payload_len));
      if (ifs.gcount() < static_cast<std::streamsize>(hdr.payload_len)) {
        os.flush();
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        continue;
      }
    }

    offset += static_cast<std::streamoff>(sizeof(hdr) + hdr.payload_len);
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

    decoder.emit_record(os, hdr, payload, opts);
    ++stats.emitted_records;

    if (opts.limit > 0 && stats.emitted_records >= opts.limit) {
      break;
    }
  }
  os.flush();
  return stats;
}

} // namespace

int main(int argc, char **argv) {
  std::string input_path;
  std::string output_path;
  DecodeOptions opts{};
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
        opts.format = OutputFormat::Text;
      } else if (fmt == "jsonl") {
        opts.format = OutputFormat::JsonLines;
      } else {
        std::cerr << "Unknown format: " << fmt << " (expected text or jsonl)\n";
        return 1;
      }
    } else if (arg == "--type" && i + 1 < argc) {
      opts.filter_type = std::stoll(argv[++i]);
    } else if (arg == "--pid" && i + 1 < argc) {
      opts.filter_pid = std::stoll(argv[++i]);
    } else if ((arg == "-n" || arg == "--limit") && i + 1 < argc) {
      opts.limit = std::stoull(argv[++i]);
    } else if (arg == "--utc") {
      opts.utc = true;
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

    FlogDecoder decoder;
    const DecodeStats stats =
        follow ? follow_file(input_path, *out, decoder, opts)
               : decoder.decode_file(input_path, *out, opts);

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

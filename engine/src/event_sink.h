#pragma once

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>

#include "output.h"

namespace liquiflow {

// Encodes events as one JSON object per line (NDJSON) and hands them to an
// Output. Every live event carries a global, strictly increasing `seq` and a
// wall-clock `ts` in nanoseconds so that consumers can detect gaps.
//
// Snapshot events (sent to a newly connected client) reuse the current seq
// instead of advancing it and carry "snapshot":true; the next live event is
// then seq+1, so a consumer can verify it joined without a gap.
class EventSink {
 public:
  explicit EventSink(Output& out) : out_(out) {}

  // Starts a new live event line: {"seq":N,"ts":T,"type":"<type>"
  std::string& begin(const char* type) { return start(type, ++seq_, false); }

  // Starts a snapshot event line at the current seq.
  std::string& begin_snapshot(const char* type) {
    return start(type, seq_, true);
  }

  // Closes the current event and publishes it.
  void end() {
    buf_ += "}\n";
    out_.write(buf_);
  }

  // Closes the current event and appends it to `dst` instead of publishing.
  void end_to(std::string& dst) {
    buf_ += "}\n";
    dst += buf_;
  }

  Output& output() { return out_; }
  uint64_t seq() const { return seq_; }

  static void field(std::string& b, const char* key, uint64_t v) {
    b += ",\""; b += key; b += "\":"; b += std::to_string(v);
  }
  static void field(std::string& b, const char* key, int64_t v) {
    b += ",\""; b += key; b += "\":"; b += std::to_string(v);
  }
  static void field(std::string& b, const char* key, const std::string& v) {
    b += ",\""; b += key; b += "\":\"";
    escape(b, v);
    b += '"';
  }
  static void field(std::string& b, const char* key, const char* v) {
    field(b, key, std::string(v ? v : ""));
  }

 private:
  static void escape(std::string& b, const std::string& s) {
    for (char c : s) {
      switch (c) {
        case '"': b += "\\\""; break;
        case '\\': b += "\\\\"; break;
        case '\n': b += "\\n"; break;
        case '\r': b += "\\r"; break;
        case '\t': b += "\\t"; break;
        default:
          if (static_cast<unsigned char>(c) < 0x20) {
            char tmp[8];
            std::snprintf(tmp, sizeof(tmp), "\\u%04x", c);
            b += tmp;
          } else {
            b += c;
          }
      }
    }
  }

  std::string& start(const char* type, uint64_t seq, bool snapshot) {
    buf_.clear();
    buf_ += "{\"seq\":";
    buf_ += std::to_string(seq);
    buf_ += ",\"ts\":";
    buf_ += std::to_string(now_ns());
    buf_ += ",\"type\":\"";
    buf_ += type;
    buf_ += '"';
    if (snapshot) buf_ += ",\"snapshot\":true";
    return buf_;
  }

  static int64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
  }

  Output& out_;
  std::string buf_;
  uint64_t seq_ = 0;
};

}  // namespace liquiflow

#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <string>

#include "output.h"

namespace liquiflow {

// Unix time in nanoseconds from the system clock.
inline int64_t system_wall_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// Source of event timestamps: a monotonic clock plus an offset. The offset
// makes the first value equal to the wall clock (or `at_least`, if that is
// later) and afterwards only rises, when the wall clock is ahead, for example
// after the machine was asleep. Setting the wall clock back has no effect
// until the next start, so the log stays in the order of time.
class EventClock {
 public:
  using WallFn = std::function<int64_t()>;

  explicit EventClock(WallFn wall = system_wall_ns, int64_t at_least = 0)
      : wall_(std::move(wall)),
        offset_(std::max(wall_(), at_least) - monotonic_ns()) {}

  int64_t now_ns() {
    int64_t now = monotonic_ns() + offset_;
    int64_t wall = wall_();
    if (wall > now) {
      offset_ += wall - now;
      now = wall;
    }
    return now;
  }

 private:
  static int64_t monotonic_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }

  WallFn wall_;
  int64_t offset_;
};

// Encodes events as one JSON object per line (NDJSON) and hands them to an
// Output. Every live event carries a global, strictly increasing `seq` and a
// nanosecond `ts` that never goes down, so that consumers can detect gaps.
//
// Snapshot events (sent to a newly connected client) reuse the current seq
// instead of advancing it and carry "snapshot":true; the next live event is
// then seq+1, so a consumer can verify it joined without a gap.
//
// The sink also knows the ID range of this run: the IDs of every symbol start
// at id_base + 1, and last_id is the highest one used so far.
class EventSink {
 public:
  explicit EventSink(Output& out, EventClock clock = EventClock(),
                     int64_t id_base = 0)
      : out_(out),
        clock_(std::move(clock)),
        id_base_(id_base),
        last_id_(id_base) {}

  // Starts a new live event line: {"seq":N,"ts":T,"type":"<type>"
  std::string& begin(const char* type) {
    last_live_ = std::chrono::steady_clock::now();
    return start(type, ++seq_, false);
  }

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
  // When the last live event was started.
  SteadyTime last_live() const { return last_live_; }

  int64_t id_base() const { return id_base_; }
  int64_t last_id() const { return last_id_; }
  void used_id(int64_t id) { last_id_ = std::max(last_id_, id); }

  static void field(std::string& b, const char* key, uint64_t v) {
    b += ",\""; b += key; b += "\":"; b += std::to_string(v);
  }
  static void field(std::string& b, const char* key, int64_t v) {
    b += ",\""; b += key; b += "\":"; b += std::to_string(v);
  }
  static void field(std::string& b, const char* key, const std::string& v) {
    b += ",\""; b += key; b += "\":";
    quoted(b, v);
  }
  static void field(std::string& b, const char* key, const char* v) {
    field(b, key, std::string(v ? v : ""));
  }
  // Appends v as a JSON string.
  static void quoted(std::string& b, const std::string& v) {
    b += '"';
    escape(b, v);
    b += '"';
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
    buf_ += std::to_string(clock_.now_ns());
    buf_ += ",\"type\":\"";
    buf_ += type;
    buf_ += '"';
    if (snapshot) buf_ += ",\"snapshot\":true";
    return buf_;
  }

  Output& out_;
  std::string buf_;
  EventClock clock_;
  uint64_t seq_ = 0;
  SteadyTime last_live_ = std::chrono::steady_clock::now();
  const int64_t id_base_;
  int64_t last_id_;
};

}  // namespace liquiflow

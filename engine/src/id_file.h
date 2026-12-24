#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>

namespace liquiflow {

// Largest ID the engine assigns: every ID must be exact in a JSON number.
constexpr int64_t kMaxId = (int64_t{1} << 53) - 1;

// The operating-system calls behind the ID file. Production uses this class
// as it is; tests make single steps fail or stop the process there. A step
// that fails returns false (-1) and leaves the reason in errno.
class IdFileSystem {
 public:
  virtual ~IdFileSystem() = default;
  // Type of the file system that holds dir, e.g. "ext4"; "" if unknown.
  virtual std::string type(const std::string& dir);
  // Creates path as a new file (replacing an old one), writes line and
  // returns its descriptor.
  virtual int write_new(const std::string& path, const std::string& line);
  virtual bool sync_file(int fd);
  virtual bool replace(const std::string& from, const std::string& to);
  virtual bool sync_dir(const std::string& dir);
};

// The engine's record of the highest ID that it may use, and of the random
// name of this deployment (the source).
//
//   v1 1798074020999999 k5f0c91d27ab3e84 7325323b\n
//
// The file is one line of 46 bytes: format, limit, source, and the CRC-32 of
// everything before the last space. Nothing else is accepted, and nothing
// else ever replaces a lost limit. The file is never changed in place: a new
// file is written, synced, renamed over the old one, and the directory is
// synced. After a stop at any point the old or the new line is complete.
//
// PATH.lock is locked as long as the object lives, so two engines cannot use
// one file. The constructor throws if another process has the lock, or if the
// file system is not known to keep what it has synced (ext4, XFS and APFS are).
class IdFile {
 public:
  struct Line {
    int64_t limit = 0;  // 0: no consumer has received an ID of the source
    std::string source;
  };

  IdFile(std::string path, IdFileSystem& fs);
  ~IdFile();
  IdFile(const IdFile&) = delete;
  IdFile& operator=(const IdFile&) = delete;

  // Returns the line. Throws if the file is missing or is anything else than
  // a regular file with exactly one valid line.
  Line read() const;
  // Replaces the line. The new limit counts only if this returns true;
  // otherwise error() says which step failed.
  bool write(const Line& line);
  const std::string& error() const { return error_; }

  // The setup command: creates the file with limit 0 and a new source for
  // `mode` ("kafka" or "connect"), and returns the source. If a valid file
  // exists, returns its source and changes nothing. Throws on a damaged file.
  static std::string create(const std::string& path, const std::string& mode,
                            IdFileSystem& fs);

  static std::string format(const Line& line);
  // Returns false unless text is exactly one valid line.
  static bool parse(const std::string& text, Line* line);

 private:
  std::string path_;
  std::string dir_;
  IdFileSystem& fs_;
  int lock_fd_ = -1;
  std::string error_;
};

// Hands out the ID range of one run. IDs start above everything an earlier
// run was allowed to use, and never pass a limit that the file confirms.
// Without a file, and while the file says that no consumer has received an ID
// yet, the limit exists in memory only.
class IdLimit {
 public:
  struct Options {
    int64_t clock_us = 0;      // start time of the engine
    int64_t id_base = 0;       // --id-base; only raises the first ID
    int64_t step = 1'000'000;  // how far one update raises the limit
  };

  // Throws if the file cannot be used or the first limit cannot be stored.
  IdLimit(Options options, std::unique_ptr<IdFile> file);

  int64_t base() const { return base_; }
  int64_t limit() const { return limit_; }
  // "" without an ID file.
  const std::string& source() const { return line_.source; }

  // Call before a consumer gets its first event. The first time ever for this
  // source, it stores the limit and sets *first. Returns false if that
  // failed; the consumer must then get nothing.
  bool admit_consumer(bool* first);

  // Raises the limit when less than half a step is left. A failed update is
  // repeated after a second, below the old limit. Throws if no higher ID
  // exists.
  void refill(int64_t last_id);

  // Throws if an action that uses up to `count` IDs could pass the limit.
  void require(int64_t last_id, int64_t count) const;

 private:
  bool store(int64_t limit);

  const int64_t step_;
  std::unique_ptr<IdFile> file_;
  IdFile::Line line_;  // what the file is known to contain
  int64_t base_ = 0;
  int64_t limit_ = 0;
  std::chrono::steady_clock::time_point retry_at_{};
};

// n random lower-case hex digits.
std::string random_hex(size_t n);

}  // namespace liquiflow

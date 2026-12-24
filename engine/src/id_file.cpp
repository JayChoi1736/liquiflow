#include "id_file.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __APPLE__
#include <sys/mount.h>
#include <sys/param.h>
#else
#include <sys/sysmacros.h>
#endif

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <random>
#include <sstream>
#include <stdexcept>

namespace liquiflow {

namespace {

constexpr size_t kLineSize = 46;
constexpr size_t kCheckedSize = 36;  // "v1 <limit> <source>"
constexpr size_t kLimitAt = 3, kLimitDigits = 16;
constexpr size_t kSourceAt = 20, kSourceSize = 16;

std::string directory_of(const std::string& path) {
  auto slash = path.rfind('/');
  if (slash == std::string::npos) return ".";
  return slash == 0 ? "/" : path.substr(0, slash);
}

std::string reason() { return std::strerror(errno); }

// CRC-32 as in zlib.
uint32_t crc32(const std::string& s) {
  uint32_t crc = 0xffffffffu;
  for (unsigned char c : s) {
    crc ^= c;
    for (int bit = 0; bit < 8; ++bit) crc = (crc >> 1) ^ (0xedb88320u & (0u - (crc & 1u)));
  }
  return ~crc;
}

// Asks the drive too: on macOS fsync alone can leave data in its cache.
bool full_sync(int fd) {
#ifdef F_FULLFSYNC
  return ::fcntl(fd, F_FULLFSYNC) != -1;
#else
  return ::fsync(fd) == 0;
#endif
}

bool is_source(const std::string& s) {
  if (s.size() != kSourceSize || (s[0] != 'k' && s[0] != 'c')) return false;
  return s.find_first_not_of("0123456789abcdef", 1) == std::string::npos;
}

// Reads the file. Returns false if there is none, and throws if there is one
// that the engine must not use.
bool load(const std::string& path, IdFile::Line* line) {
  int fd = ::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
  if (fd < 0) {
    if (errno == ENOENT) return false;
    if (errno == ELOOP) {
      throw std::runtime_error("ID file " + path + " is a symbolic link");
    }
    throw std::runtime_error("ID file " + path + " cannot be read: " + reason());
  }
  struct stat st{};
  char buf[kLineSize + 1];
  size_t size = 0;
  bool ok = ::fstat(fd, &st) == 0 && S_ISREG(st.st_mode);
  while (ok && size < sizeof(buf)) {
    ssize_t n = ::read(fd, buf + size, sizeof(buf) - size);
    if (n < 0 && errno == EINTR) continue;
    if (n < 0) ok = false;
    if (n <= 0) break;
    size += static_cast<size_t>(n);
  }
  ::close(fd);
  if (!ok || !IdFile::parse(std::string(buf, size), line)) {
    throw std::runtime_error("ID file " + path + " is damaged; its number is not used");
  }
  return true;
}

void require_supported(const std::string& dir, IdFileSystem& fs) {
  std::string type = fs.type(dir);
  if (type == "ext4" || type == "xfs" || type == "apfs") return;
  throw std::runtime_error("the directory of the ID file, " + dir +
                           ", must exist on ext4, XFS or APFS (found " +
                           (type.empty() ? "an unknown file system" : type) + ")");
}

}  // namespace

std::string random_hex(size_t n) {
  std::random_device random;
  std::string out;
  while (out.size() < n) out += "0123456789abcdef"[random() & 0xf];
  return out;
}

// ----------------------------------------------------------- IdFileSystem

std::string IdFileSystem::type(const std::string& dir) {
#ifdef __APPLE__
  struct statfs fs{};
  return ::statfs(dir.c_str(), &fs) == 0 ? fs.f_fstypename : "";
#else
  // statfs has one number for ext2, ext3 and ext4, so take the name from
  // the mount table: "ID parent MAJOR:MINOR root mount options ... - TYPE ...".
  struct stat st{};
  if (::stat(dir.c_str(), &st) != 0 || !S_ISDIR(st.st_mode)) return "";
  const std::string device =
      std::to_string(major(st.st_dev)) + ":" + std::to_string(minor(st.st_dev));
  std::ifstream mounts("/proc/self/mountinfo");
  std::string line;
  while (std::getline(mounts, line)) {
    std::istringstream fields(line);
    std::string id, parent, dev, field, type;
    fields >> id >> parent >> dev;
    if (dev != device) continue;
    while (fields >> field && field != "-") {}
    if (fields >> type) return type;
  }
  return "";
#endif
}

int IdFileSystem::write_new(const std::string& path, const std::string& line) {
  if (::unlink(path.c_str()) != 0 && errno != ENOENT) return -1;
  int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0644);
  if (fd < 0) return -1;
  size_t done = 0;
  while (done < line.size()) {
    ssize_t n = ::write(fd, line.data() + done, line.size() - done);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) {
      if (n == 0) errno = EIO;
      int err = errno;
      ::close(fd);
      errno = err;
      return -1;
    }
    done += static_cast<size_t>(n);
  }
  return fd;
}

bool IdFileSystem::sync_file(int fd) { return full_sync(fd); }

bool IdFileSystem::replace(const std::string& from, const std::string& to) {
  return ::rename(from.c_str(), to.c_str()) == 0;
}

bool IdFileSystem::sync_dir(const std::string& dir) {
  int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) return false;
  bool ok = full_sync(fd);
  int err = errno;
  ::close(fd);
  errno = err;
  return ok;
}

// ----------------------------------------------------------------- IdFile

IdFile::IdFile(std::string path, IdFileSystem& fs)
    : path_(std::move(path)), dir_(directory_of(path_)), fs_(fs) {
  require_supported(dir_, fs_);
  // A lock on the file itself would be lost with the first rename.
  const std::string lock = path_ + ".lock";
  lock_fd_ = ::open(lock.c_str(), O_RDWR | O_CREAT | O_NOFOLLOW | O_CLOEXEC, 0644);
  if (lock_fd_ < 0) throw std::runtime_error("open " + lock + ": " + reason());
  if (::flock(lock_fd_, LOCK_EX | LOCK_NB) != 0) {
    std::string why = errno == EWOULDBLOCK ? "another engine uses this ID file" : reason();
    ::close(lock_fd_);
    throw std::runtime_error("lock " + lock + ": " + why);
  }
}

IdFile::~IdFile() { ::close(lock_fd_); }

std::string IdFile::format(const Line& line) {
  char head[kCheckedSize + 1];
  std::snprintf(head, sizeof(head), "v1 %016lld %s",
                static_cast<long long>(line.limit), line.source.c_str());
  char crc[11];
  std::snprintf(crc, sizeof(crc), " %08x\n", crc32(head));
  return std::string(head) + crc;
}

bool IdFile::parse(const std::string& text, Line* line) {
  if (text.size() != kLineSize) return false;
  Line got;
  for (size_t i = 0; i < kLimitDigits; ++i) {
    char c = text[kLimitAt + i];
    if (c < '0' || c > '9') return false;
    got.limit = got.limit * 10 + (c - '0');
  }
  got.source = text.substr(kSourceAt, kSourceSize);
  // Comparing with the only valid spelling also covers the version, the
  // spaces, the newline and the checksum.
  if (got.limit > kMaxId || !is_source(got.source) || format(got) != text) return false;
  *line = got;
  return true;
}

IdFile::Line IdFile::read() const {
  Line line;
  if (!load(path_, &line)) {
    throw std::runtime_error("ID file " + path_ + " is missing; only the setup command (--id-file-create) creates it");
  }
  return line;
}

bool IdFile::write(const Line& line) {
  const std::string tmp = path_ + ".tmp";
  auto failed = [&](const char* step) {
    error_ = std::string(step) + ": " + reason();
    return false;
  };
  int fd = fs_.write_new(tmp, format(line));
  if (fd < 0) return failed("write new file");
  bool synced = fs_.sync_file(fd);
  int err = errno;
  ::close(fd);
  errno = err;
  if (!synced) return failed("sync new file");
  if (!fs_.replace(tmp, path_)) return failed("rename");
  if (!fs_.sync_dir(dir_)) return failed("sync directory");
  return true;
}

std::string IdFile::create(const std::string& path, const std::string& mode,
                           IdFileSystem& fs) {
  if (mode != "kafka" && mode != "connect") {
    throw std::runtime_error("--id-file-create needs kafka or connect");
  }
  require_supported(directory_of(path), fs);
  Line line;
  if (load(path, &line)) return line.source;  // an engine may be using it
  IdFile file(path, fs);
  if (load(path, &line)) return line.source;  // another setup was faster
  line.limit = 0;
  line.source = mode[0] + random_hex(kSourceSize - 1);
  if (!file.write(line)) {
    throw std::runtime_error("create ID file " + path + ": " + file.error());
  }
  return line.source;
}

// ---------------------------------------------------------------- IdLimit

IdLimit::IdLimit(Options options, std::unique_ptr<IdFile> file)
    : step_(options.step), file_(std::move(file)) {
  if (file_) line_ = file_->read();
  base_ = std::max({options.clock_us, options.id_base, line_.limit + 1});
  if (base_ > kMaxId - step_) {
    throw std::runtime_error("the first ID " + std::to_string(base_) +
                             " leaves no room below the largest ID " + std::to_string(kMaxId));
  }
  limit_ = base_ + step_;
  if (line_.limit != 0 && !store(limit_)) {
    throw std::runtime_error("the ID limit cannot be stored: " + file_->error());
  }
}

bool IdLimit::store(int64_t limit) {
  IdFile::Line line = line_;
  line.limit = limit;
  if (!file_->write(line)) {
    std::fprintf(stderr, "liquiflow-engine: ID limit %lld not stored: %s\n",
                 static_cast<long long>(limit), file_->error().c_str());
    return false;
  }
  line_ = line;
  return true;
}

bool IdLimit::admit_consumer(bool* first) {
  *first = false;
  if (!file_ || line_.limit != 0) return true;
  *first = store(limit_);
  return *first;
}

void IdLimit::refill(int64_t last_id) {
  if (limit_ - last_id >= step_ / 2) return;
  if (limit_ > kMaxId - step_) {
    throw std::runtime_error("the largest ID " + std::to_string(kMaxId) + " is reached");
  }
  if (file_ && line_.limit != 0) {
    auto now = std::chrono::steady_clock::now();
    if (now < retry_at_) return;
    if (!store(limit_ + step_)) {
      retry_at_ = now + std::chrono::seconds(1);
      return;
    }
  }
  limit_ += step_;
}

void IdLimit::require(int64_t last_id, int64_t count) const {
  if (count > limit_ - last_id) {
    throw std::runtime_error("the next action could pass the confirmed ID limit " +
                             std::to_string(limit_));
  }
}

}  // namespace liquiflow

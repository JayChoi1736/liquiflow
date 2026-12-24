// The engine program with a test clock and a file system that can stop the
// process or fail at one step of an ID file update. id_file_test.py runs it.
//
//   LF_TEST_WALL_NS  the wall clock at the start of the process
//   LF_TEST_ID_STEP  size of an ID range (1000000 in production)
//   LF_TEST_FS       name of the file system of the ID file
//   LF_TEST_STOP     STEP:before|partly|after:N, kill the process at update N
//   LF_TEST_FAIL     STEP:FROM:TO, updates FROM..TO fail with EIO at this step
//
// Steps are write, sync_file, rename and sync_dir.
#include "app.h"

#include <csignal>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <vector>
#include <unistd.h>

namespace {

std::string env(const char* name) {
  const char* v = std::getenv(name);
  return v ? v : "";
}

std::vector<std::string> split(const std::string& s) {
  std::vector<std::string> out;
  std::stringstream in(s);
  for (std::string part; std::getline(in, part, ':');) out.push_back(part);
  return out;
}

class FaultyFiles final : public liquiflow::IdFileSystem {
 public:
  std::string type(const std::string& dir) override {
    return fs_.empty() ? IdFileSystem::type(dir) : fs_;
  }
  int write_new(const std::string& path, const std::string& line) override {
    ++update_;
    stop("write", "before");
    if (stops_at("write", "partly")) {
      IdFileSystem::write_new(path, line.substr(0, line.size() / 2));
      die();
    }
    if (fails("write")) return -1;
    int fd = IdFileSystem::write_new(path, line);
    stop("write", "after");
    return fd;
  }
  bool sync_file(int fd) override {
    return step("sync_file", [&] { return IdFileSystem::sync_file(fd); });
  }
  bool replace(const std::string& from, const std::string& to) override {
    return step("rename", [&] { return IdFileSystem::replace(from, to); });
  }
  bool sync_dir(const std::string& dir) override {
    return step("sync_dir", [&] { return IdFileSystem::sync_dir(dir); });
  }

 private:
  template <class F>
  bool step(const char* name, F run) {
    stop(name, "before");
    if (fails(name)) return false;
    bool ok = run();
    stop(name, "after");
    return ok;
  }
  bool stops_at(const std::string& name, const std::string& when) const {
    return stop_.size() == 3 && stop_[0] == name && stop_[1] == when && std::stoi(stop_[2]) == update_;
  }
  void stop(const char* name, const char* when) const {
    if (stops_at(name, when)) die();
  }
  bool fails(const std::string& name) const {
    if (fail_.size() != 3 || fail_[0] != name) return false;
    if (update_ < std::stoi(fail_[1]) || update_ > std::stoi(fail_[2])) return false;
    errno = EIO;
    return true;
  }
  [[noreturn]] static void die() {
    ::kill(::getpid(), SIGKILL);
    for (;;) ::pause();
  }

  const std::string fs_ = env("LF_TEST_FS");
  const std::vector<std::string> stop_ = split(env("LF_TEST_STOP")), fail_ = split(env("LF_TEST_FAIL"));
  int update_ = 0;
};

}  // namespace

int main(int argc, char** argv) {
  FaultyFiles files;
  liquiflow::System system;
  system.id_files = &files;
  if (std::string v = env("LF_TEST_ID_STEP"); !v.empty()) system.id_step = std::stoll(v);
  if (std::string v = env("LF_TEST_WALL_NS"); !v.empty()) {
    // The first reading is the start value, so tests know the first ID.
    const int64_t start = std::stoll(v);
    auto begin = std::make_shared<std::optional<std::chrono::steady_clock::time_point>>();
    system.wall_ns = [start, begin] {
      const auto now = std::chrono::steady_clock::now();
      if (!*begin) *begin = now;
      return start + std::chrono::duration_cast<std::chrono::nanoseconds>(now - **begin).count();
    };
  }
  return liquiflow::run_app(argc, argv, system);
}

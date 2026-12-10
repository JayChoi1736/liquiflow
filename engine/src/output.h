#pragma once

#include <chrono>
#include <cstdio>
#include <functional>
#include <string>
#include <sys/socket.h>
#include <vector>

namespace liquiflow {

using SteadyTime = std::chrono::steady_clock::time_point;

// Pure TCP bind policy; callers must check every resolved address before bind.
bool bind_address_permitted(const sockaddr* addr, bool allow_external_bind);

// Destination for encoded event lines.
class Output {
 public:
  virtual ~Output() = default;
  // Queues one complete line (including the trailing newline).
  virtual void write(const std::string& line) = 0;
  // Pushes queued data out without blocking for long.
  virtual void flush() = 0;
  // Flushes, then services I/O until `deadline`. Used as the simulator's
  // pacing sleep so the network stays responsive between actions.
  virtual void wait_until(SteadyTime deadline) = 0;
  // False once the output can never be written again.
  virtual bool ok() const = 0;
};

// Writes to a stdio stream (stdout). Broken once the reader goes away.
class StdioOutput final : public Output {
 public:
  explicit StdioOutput(std::FILE* f) : f_(f) {}
  void write(const std::string& line) override {
    std::fwrite(line.data(), 1, line.size(), f_);
  }
  void flush() override { std::fflush(f_); }
  void wait_until(SteadyTime deadline) override;
  bool ok() const override { return !std::ferror(f_); }

 private:
  std::FILE* f_;
};

// Listens on a TCP ("host:port") or Unix ("unix:/path") socket and streams
// every line to all connected clients. Each new client first receives the
// lines produced by the snapshot callback (hello + current book state), then
// the live stream. Single-threaded and non-blocking: all I/O happens inside
// flush() / wait_until(). A client whose backlog exceeds max_pending bytes is
// disconnected rather than allowed to stall the engine.
class SocketPublisher final : public Output {
 public:
  using SnapshotFn = std::function<void(std::string& out)>;

  SocketPublisher(const std::string& addr, size_t max_pending,
                  bool allow_external_bind = false);
  ~SocketPublisher() override;
  SocketPublisher(const SocketPublisher&) = delete;
  SocketPublisher& operator=(const SocketPublisher&) = delete;

  void set_snapshot(SnapshotFn fn) { snapshot_ = std::move(fn); }

  void write(const std::string& line) override;
  void flush() override;
  void wait_until(SteadyTime deadline) override;
  bool ok() const override { return listen_fd_ >= 0; }

  const std::string& address() const { return addr_; }

 private:
  struct Client {
    int fd;
    std::string peer;
    std::string buf;  // pending bytes; buf[off..] not yet sent
    size_t off = 0;
    bool dead = false;
    const char* why = nullptr;

    size_t pending() const { return buf.size() - off; }
  };

  void accept_clients();
  void send_pending(Client& c);
  void drain_input(Client& c);
  void reap();

  std::string addr_;
  std::string unix_path_;  // set for unix sockets, unlinked on shutdown
  int listen_fd_ = -1;
  size_t max_pending_;
  SnapshotFn snapshot_;
  std::vector<Client> clients_;
};

}  // namespace liquiflow

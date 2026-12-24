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

// Shared-token authentication for TCP clients. A token file holds one token
// per line (blank lines and lines starting with '#' are ignored); several
// lines let an old and a new token overlap during rotation. A token is 32 to
// 256 printable ASCII characters without spaces. Returns false and sets *err
// (which never contains token text) if the content is invalid or holds no
// token.
bool parse_auth_tokens(const std::string& content,
                       std::vector<std::string>& tokens, std::string* err);
// Checks one handshake line, "AUTH <token>" without the newline (a trailing
// '\r' is ignored). Every token is compared in full, so timing does not
// reveal where a guess differs. Returns nullptr on success, else the reason
// for the engine log.
const char* check_auth_line(const std::string& line,
                            const std::vector<std::string>& tokens);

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
//
// TCP requires token_file. A TCP client must send "AUTH <token>\n" within
// kAuthTimeout; until then it receives nothing, not even the snapshot. A bad,
// malformed or missing token gets one {"type":"error",...} line and the
// connection is closed. The file is re-read for every handshake, so tokens
// can be rotated without restarting the engine. Unix sockets take no token
// (file permissions control access).
//
// In exclusive mode only one client at a time is served. Any other one is
// closed before it gets anything. After the end of a client, the next one is
// served only when the client has closed its side too: a gateway closes only
// after it has stopped answering from the data it has.
class SocketPublisher final : public Output {
 public:
  // Appends the snapshot, or returns false if the client must not be served.
  using SnapshotFn = std::function<bool(std::string& out)>;
  static constexpr std::chrono::seconds kAuthTimeout{5};
  static constexpr size_t kMaxAuthLine = 1024;

  SocketPublisher(const std::string& addr, size_t max_pending,
                  bool allow_external_bind = false,
                  const std::string& token_file = "");
  ~SocketPublisher() override;
  SocketPublisher(const SocketPublisher&) = delete;
  SocketPublisher& operator=(const SocketPublisher&) = delete;

  void set_snapshot(SnapshotFn fn) { snapshot_ = std::move(fn); }
  void set_exclusive() { exclusive_ = true; }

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
    bool authed = true;
    std::string in;  // handshake bytes received so far
    SteadyTime auth_deadline{};
    bool served = false;     // has got the snapshot
    bool peer_closed = false;
    // Exclusive mode: ended by the engine, but the client has not closed its
    // side yet and still counts as the one client.
    bool lingering = false;

    size_t pending() const { return buf.size() - off; }
  };

  void accept_clients();
  bool serve(Client& c);  // sends the snapshot, or marks c dead
  // Exclusive mode: whether a served client has not closed its side yet.
  bool has_consumer();
  void lose(Client& c, int err, const char* why);  // the connection failed
  void send_pending(Client& c);
  void drain_input(Client& c);
  void authenticate(Client& c);
  void reject(Client& c, const char* reply, const char* why);
  void expire_handshakes();
  void reap();

  std::string addr_;
  std::string unix_path_;   // set for unix sockets, unlinked on shutdown
  std::string token_file_;  // set for TCP: clients must authenticate
  int listen_fd_ = -1;
  size_t max_pending_;
  bool exclusive_ = false;
  SnapshotFn snapshot_;
  std::vector<Client> clients_;
};

// Reads and parses a token file; see parse_auth_tokens.
bool load_auth_tokens(const std::string& path, std::vector<std::string>& tokens,
                      std::string* err);

}  // namespace liquiflow

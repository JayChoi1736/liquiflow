#include "output.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <thread>

namespace liquiflow {

namespace {

[[noreturn]] void fail(const std::string& what) {
  throw std::runtime_error(what + ": " + std::strerror(errno));
}

void set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
    fail("fcntl(O_NONBLOCK)");
  }
}

void no_sigpipe(int fd) {
#ifdef SO_NOSIGPIPE
  int one = 1;
  setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#else
  (void)fd;  // SIGPIPE is ignored process-wide and MSG_NOSIGNAL is used.
#endif
}

#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;
#endif

bool is_loopback(const sockaddr* addr) {
  if (addr->sa_family == AF_INET) {
    auto* in = reinterpret_cast<const sockaddr_in*>(addr);
    return (ntohl(in->sin_addr.s_addr) >> 24) == 127;
  }
  if (addr->sa_family == AF_INET6) {
    auto* in = reinterpret_cast<const sockaddr_in6*>(addr);
    return IN6_IS_ADDR_LOOPBACK(&in->sin6_addr);
  }
  return false;  // Unknown address families must never bypass the gate.
}

std::string peer_name(const sockaddr_storage& ss) {
  char host[INET6_ADDRSTRLEN] = "?";
  int port = 0;
  if (ss.ss_family == AF_INET) {
    auto* a = reinterpret_cast<const sockaddr_in*>(&ss);
    inet_ntop(AF_INET, &a->sin_addr, host, sizeof(host));
    port = ntohs(a->sin_port);
  } else if (ss.ss_family == AF_INET6) {
    auto* a = reinterpret_cast<const sockaddr_in6*>(&ss);
    inet_ntop(AF_INET6, &a->sin6_addr, host, sizeof(host));
    port = ntohs(a->sin6_port);
  } else {
    return "unix";
  }
  return std::string(host) + ":" + std::to_string(port);
}

// Whether the error of a send or recv says that the peer has closed its side.
// On macOS a Unix socket reports ENOTCONN then.
bool closed_by_peer(int err) { return err == ECONNRESET || err == EPIPE || err == ENOTCONN; }

}  // namespace

bool bind_address_permitted(const sockaddr* addr, bool allow_external_bind) {
  if (addr->sa_family != AF_INET && addr->sa_family != AF_INET6) return false;
  return is_loopback(addr) || allow_external_bind;
}

bool parse_auth_tokens(const std::string& content,
                       std::vector<std::string>& tokens, std::string* err) {
  tokens.clear();
  std::istringstream in(content);
  std::string line;
  for (size_t n = 1; std::getline(in, line); ++n) {
    if (!line.empty() && line.back() == '\r') line.pop_back();
    if (line.empty() || line[0] == '#') continue;
    bool printable = std::all_of(line.begin(), line.end(), [](unsigned char ch) {
      return ch > 0x20 && ch < 0x7f;
    });
    if (!printable || line.size() < 32 || line.size() > 256) {
      if (err) {
        *err = "line " + std::to_string(n) +
               ": a token must be 32-256 printable characters without spaces";
      }
      tokens.clear();
      return false;
    }
    tokens.push_back(line);
  }
  if (tokens.empty()) {
    if (err) *err = "no token in file";
    return false;
  }
  return true;
}

const char* check_auth_line(const std::string& raw,
                            const std::vector<std::string>& tokens) {
  std::string_view line(raw);
  if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
  constexpr std::string_view kPrefix = "AUTH ";
  if (line.substr(0, kPrefix.size()) != kPrefix) {
    return "authentication failed: malformed handshake (expected AUTH <token>)";
  }
  std::string_view got = line.substr(kPrefix.size());
  if (got.empty()) return "authentication failed: missing token";
  bool ok = false;
  for (const auto& t : tokens) {
    unsigned diff = t.size() != got.size();
    for (size_t i = 0; i < t.size(); ++i) {
      unsigned char g = i < got.size() ? static_cast<unsigned char>(got[i]) : 0;
      diff |= static_cast<unsigned char>(t[i]) ^ g;
    }
    ok |= diff == 0;
  }
  return ok ? nullptr : "authentication failed: invalid token";
}

bool load_auth_tokens(const std::string& path, std::vector<std::string>& tokens,
                      std::string* err) {
  std::ifstream f(path, std::ios::binary);
  if (!f) {
    if (err) *err = std::string("cannot read: ") + std::strerror(errno);
    return false;
  }
  std::ostringstream content;
  content << f.rdbuf();
  return parse_auth_tokens(content.str(), tokens, err);
}

// ------------------------------------------------------------ StdioOutput

void StdioOutput::wait_until(SteadyTime deadline) {
  flush();
  std::this_thread::sleep_until(deadline);
}

// -------------------------------------------------------- SocketPublisher

SocketPublisher::SocketPublisher(const std::string& addr, size_t max_pending,
                                 bool allow_external_bind,
                                 const std::string& token_file)
    : addr_(addr), max_pending_(max_pending) {
  if (addr.rfind("unix:", 0) == 0) {
    if (!token_file.empty()) {
      throw std::runtime_error(
          "--auth-token-file applies to TCP only; access to a Unix socket is "
          "controlled by its file permissions");
    }
    unix_path_ = addr.substr(5);
    sockaddr_un sa{};
    if (unix_path_.empty() || unix_path_.size() >= sizeof(sa.sun_path)) {
      throw std::runtime_error("bad unix socket path: " + addr);
    }
    sa.sun_family = AF_UNIX;
    std::memcpy(sa.sun_path, unix_path_.c_str(), unix_path_.size() + 1);
    ::unlink(unix_path_.c_str());  // stale socket from a previous run
    listen_fd_ = ::socket(AF_UNIX, SOCK_STREAM, 0);
    if (listen_fd_ < 0) fail("socket");
    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) < 0) {
      fail("bind " + addr);
    }
  } else {
    if (token_file.empty()) {
      throw std::runtime_error(
          "TCP listen " + addr + " requires --auth-token-file; use a Unix "
          "socket (unix:/path) for unauthenticated same-host consumers");
    }
    std::vector<std::string> tokens;
    std::string err;
    if (!load_auth_tokens(token_file, tokens, &err)) {
      throw std::runtime_error("auth token file " + token_file + ": " + err);
    }
    token_file_ = token_file;
    auto colon = addr.rfind(':');
    if (colon == std::string::npos) {
      throw std::runtime_error("listen address must be host:port or unix:/path");
    }
    std::string host = addr.substr(0, colon);
    std::string port = addr.substr(colon + 1);
    if (host.size() >= 2 && host.front() == '[' && host.back() == ']') {
      host = host.substr(1, host.size() - 2);
    }
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    addrinfo* res = nullptr;
    int rc = ::getaddrinfo(host.empty() ? nullptr : host.c_str(), port.c_str(),
                           &hints, &res);
    if (rc != 0) {
      throw std::runtime_error("resolve " + addr + ": " + gai_strerror(rc));
    }
    std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)> resolved(res, ::freeaddrinfo);
    bool external = false;
    // Validate *all* resolution candidates before trying any bind. A hostname
    // with mixed local/nonlocal answers must not silently select a local one.
    for (addrinfo* ai = res; ai; ai = ai->ai_next) {
      if (!bind_address_permitted(ai->ai_addr, allow_external_bind)) {
        throw std::runtime_error("refusing non-loopback bind " + addr +
            ": engine TCP traffic, including the auth token, is not encrypted; "
            "pass --allow-external-bind only on a restricted private network "
            "or behind an encrypted tunnel");
      }
      if (!is_loopback(ai->ai_addr)) external = true;
    }
    if (external) {
      std::fprintf(stderr, "liquiflow-engine: WARNING: non-loopback bind %s; "
                   "engine TCP traffic, including the auth token, is not encrypted\n",
                   addr.c_str());
    }
    for (addrinfo* ai = res; ai; ai = ai->ai_next) {
      int fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
      if (fd < 0) continue;
      int one = 1;
      setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
      if (::bind(fd, ai->ai_addr, ai->ai_addrlen) == 0) {
        listen_fd_ = fd;
        break;
      }
      ::close(fd);
    }

    if (listen_fd_ < 0) fail("bind " + addr);
  }
  if (::listen(listen_fd_, 64) < 0) fail("listen " + addr);
  set_nonblocking(listen_fd_);
}

SocketPublisher::~SocketPublisher() {
  for (auto& c : clients_) {
    send_pending(c);  // best effort
    ::close(c.fd);
  }
  if (listen_fd_ >= 0) ::close(listen_fd_);
  if (!unix_path_.empty()) ::unlink(unix_path_.c_str());
}

void SocketPublisher::write(const std::string& line) {
  for (auto& c : clients_) {
    if (c.dead || !c.authed) continue;
    if (c.pending() + line.size() > max_pending_) {
      c.dead = true;
      // scripts/isolation.sh greps for this text; keep them in sync.
      c.why = "slow consumer (backlog limit exceeded)";
      continue;
    }
    c.buf += line;
  }
}

void SocketPublisher::accept_clients() {
  for (;;) {
    sockaddr_storage ss{};
    socklen_t len = sizeof(ss);
    int fd = ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&ss), &len);
    if (fd < 0) {
      if (errno == EINTR) continue;
      return;  // EAGAIN or a transient error; try again next round
    }
    set_nonblocking(fd);
    no_sigpipe(fd);
    // Large kernel send buffer: fewer syscalls and fewer stalls at high
    // event rates (macOS defaults to 8 KiB for Unix sockets). Best effort;
    // the kernel may clamp it.
    int sndbuf = 4 << 20;
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));
    if (ss.ss_family != AF_UNIX) {
      int one = 1;
      setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    }
    Client c{};
    c.fd = fd;
    c.peer = peer_name(ss);
    if (token_file_.empty()) {
      if (serve(c)) {
        std::fprintf(stderr, "liquiflow-engine: client connected %s (%zu clients)\n",
                     c.peer.c_str(), clients_.size() + 1);
      }
    } else {
      // No snapshot and no live data until the client authenticates.
      c.authed = false;
      c.auth_deadline = std::chrono::steady_clock::now() + kAuthTimeout;
      std::fprintf(stderr, "liquiflow-engine: client connected %s, awaiting authentication\n",
                   c.peer.c_str());
    }
    clients_.push_back(std::move(c));
  }
}

bool SocketPublisher::has_consumer() {
  for (auto& c : clients_) {
    if (!c.served) continue;
    if (!c.peer_closed) drain_input(c);  // it may have closed just now
    if (!c.peer_closed) return true;
  }
  return false;
}

bool SocketPublisher::serve(Client& c) {
  if (exclusive_ && has_consumer()) {
    c.dead = true;
    c.why = "another consumer is connected";
    return false;
  }
  if (snapshot_ && !snapshot_(c.buf)) {
    c.dead = true;
    c.why = "no snapshot";
    return false;
  }
  c.served = true;
  return true;
}

void SocketPublisher::authenticate(Client& c) {
  auto nl = c.in.find('\n');
  if (nl == std::string::npos) {
    if (c.in.size() > kMaxAuthLine) {
      reject(c, "authentication failed", "authentication failed: handshake line too long");
    }
    return;
  }
  std::string line = c.in.substr(0, nl);
  c.in.clear();
  c.in.shrink_to_fit();
  // Re-read per handshake so rotating the file needs no restart.
  std::vector<std::string> tokens;
  std::string err;
  if (!load_auth_tokens(token_file_, tokens, &err)) {
    std::fprintf(stderr, "liquiflow-engine: auth token file %s unusable: %s\n",
                 token_file_.c_str(), err.c_str());
    reject(c, "authentication failed", "authentication failed: token file unusable");
    return;
  }
  if (const char* why = check_auth_line(line, tokens)) {
    reject(c, "authentication failed", why);
    return;
  }
  c.authed = true;
  if (!serve(c)) return;
  size_t authed = 0;
  for (auto& o : clients_) authed += o.authed && !o.dead;
  std::fprintf(stderr, "liquiflow-engine: client %s authenticated (%zu clients)\n",
               c.peer.c_str(), authed);
}

void SocketPublisher::reject(Client& c, const char* reply, const char* why) {
  c.buf = std::string("{\"type\":\"error\",\"error\":\"") + reply + "\"}\n";
  c.off = 0;
  send_pending(c);  // best effort: one short line into an empty send buffer
  c.dead = true;
  c.why = why;
}

void SocketPublisher::expire_handshakes() {
  auto now = std::chrono::steady_clock::now();
  for (auto& c : clients_) {
    if (!c.dead && !c.authed && now >= c.auth_deadline) {
      reject(c, "authentication timeout",
             "authentication failed: no AUTH line within the timeout");
    }
  }
}

void SocketPublisher::send_pending(Client& c) {
  while (!c.dead && c.pending() > 0) {
    ssize_t n = ::send(c.fd, c.buf.data() + c.off, c.pending(), kSendFlags);
    if (n > 0) {
      c.off += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
    lose(c, n < 0 ? errno : 0, "send failed");
  }
  if (c.off == c.buf.size()) {
    c.buf.clear();
    c.off = 0;
  } else if (c.off > (1u << 20) && c.off > c.buf.size() / 2) {
    c.buf.erase(0, c.off);
    c.off = 0;
  }
}

void SocketPublisher::lose(Client& c, int err, const char* why) {
  c.dead = true;
  if (!c.why) c.why = why;
  if (!exclusive_ || !c.served || closed_by_peer(err)) return;
  // For example a timeout: nothing says that the client has closed its side,
  // and a later read could look as if it had.
  ::close(c.fd);
  c.fd = -1;
}

void SocketPublisher::drain_input(Client& c) {
  if (c.fd < 0) return;
  // Only the handshake line is kept; anything else clients send is ignored
  // and read only to detect disconnects.
  char tmp[512];
  for (;;) {
    ssize_t n = ::recv(c.fd, tmp, sizeof(tmp), 0);
    if (n > 0) {
      if (!c.authed && c.in.size() <= kMaxAuthLine) {
        c.in.append(tmp, std::min(static_cast<size_t>(n), kMaxAuthLine + 1 - c.in.size()));
      }
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
    if (n == 0) {
      c.dead = c.peer_closed = true;
      if (!c.why) {
        c.why = c.authed ? "closed by peer" : "authentication failed: closed before AUTH line";
      }
    } else {
      c.peer_closed = closed_by_peer(errno);
      lose(c, errno, "recv failed");
    }
    return;
  }
  if (!c.authed && !c.dead) authenticate(c);
}

void SocketPublisher::reap() {
  auto it = std::remove_if(clients_.begin(), clients_.end(), [&](Client& c) {
    if (!c.dead) return false;
    if (exclusive_ && c.served && !c.peer_closed) {
      if (!c.lingering) {
        c.lingering = true;
        c.buf = std::string();
        c.off = 0;
        ::shutdown(c.fd, SHUT_WR);
        std::fprintf(stderr, "liquiflow-engine: client %s ended: %s; no other client is served until it closes its side\n",
                     c.peer.c_str(), c.why ? c.why : "?");
      }
      return false;
    }
    if (c.fd >= 0) ::close(c.fd);
    std::fprintf(stderr, "liquiflow-engine: client %s disconnected: %s\n",
                 c.peer.c_str(), c.why ? c.why : "?");
    return true;
  });
  clients_.erase(it, clients_.end());
}

void SocketPublisher::flush() {
  accept_clients();
  // Unthrottled runs never poll, so read pending handshakes here.
  for (auto& c : clients_) {
    if ((!c.authed && !c.dead) || c.lingering) drain_input(c);
  }
  expire_handshakes();
  for (auto& c : clients_) send_pending(c);
  reap();
}

void SocketPublisher::wait_until(SteadyTime deadline) {
  std::vector<pollfd> fds;
  for (;;) {
    flush();
    auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return;
    auto wake = deadline;
    for (auto& c : clients_) {
      if (!c.authed) wake = std::min(wake, c.auth_deadline);
    }
    int timeout_ms = static_cast<int>(std::max<int64_t>(0,
        std::chrono::ceil<std::chrono::milliseconds>(wake - now).count()));

    fds.clear();
    fds.push_back({listen_fd_, POLLIN, 0});
    for (auto& c : clients_) {
      short ev = POLLIN;
      if (c.pending() > 0) ev |= POLLOUT;
      fds.push_back({c.fd, ev, 0});
    }
    int rc = ::poll(fds.data(), fds.size(), timeout_ms);
    if (rc < 0) {
      if (errno == EINTR) return;  // let the caller notice stop requests
      fail("poll");
    }
    for (size_t i = 1; i < fds.size(); ++i) {
      if (fds[i].revents & (POLLIN | POLLHUP | POLLERR)) {
        drain_input(clients_[i - 1]);
      }
    }
    // POLLOUT and new connections are handled by flush() at the loop top.
  }
}

}  // namespace liquiflow

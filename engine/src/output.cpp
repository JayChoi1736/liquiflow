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
#include <memory>
#include <stdexcept>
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

}  // namespace

bool bind_address_permitted(const sockaddr* addr, bool allow_external_bind) {
  if (addr->sa_family != AF_INET && addr->sa_family != AF_INET6) return false;
  return is_loopback(addr) || allow_external_bind;
}

// ------------------------------------------------------------ StdioOutput

void StdioOutput::wait_until(SteadyTime deadline) {
  flush();
  std::this_thread::sleep_until(deadline);
}

// -------------------------------------------------------- SocketPublisher

SocketPublisher::SocketPublisher(const std::string& addr, size_t max_pending,
                                 bool allow_external_bind)
    : addr_(addr), max_pending_(max_pending) {
  if (addr.rfind("unix:", 0) == 0) {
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
            ": engine TCP port has no authentication or encryption; "
            "pass --allow-external-bind only on a restricted private network "
            "or behind an authenticated tunnel");
      }
      if (!is_loopback(ai->ai_addr)) external = true;
    }
    if (external) {
      std::fprintf(stderr, "liquiflow-engine: WARNING: non-loopback bind %s; "
                   "engine TCP port has no authentication or encryption\n", addr.c_str());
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
    if (c.dead) continue;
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
    Client c{fd, peer_name(ss), {}};
    if (snapshot_) snapshot_(c.buf);
    std::fprintf(stderr, "liquiflow-engine: client connected %s (%zu clients)\n",
                 c.peer.c_str(), clients_.size() + 1);
    clients_.push_back(std::move(c));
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
    c.dead = true;
    c.why = "send failed";
  }
  if (c.off == c.buf.size()) {
    c.buf.clear();
    c.off = 0;
  } else if (c.off > (1u << 20) && c.off > c.buf.size() / 2) {
    c.buf.erase(0, c.off);
    c.off = 0;
  }
}

void SocketPublisher::drain_input(Client& c) {
  // Clients don't send anything; reading only detects disconnects.
  char tmp[512];
  for (;;) {
    ssize_t n = ::recv(c.fd, tmp, sizeof(tmp), 0);
    if (n > 0) continue;
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
    c.dead = true;
    c.why = n == 0 ? "closed by peer" : "recv failed";
    return;
  }
}

void SocketPublisher::reap() {
  auto it = std::remove_if(clients_.begin(), clients_.end(), [&](Client& c) {
    if (!c.dead) return false;
    ::close(c.fd);
    std::fprintf(stderr, "liquiflow-engine: client %s disconnected: %s\n",
                 c.peer.c_str(), c.why ? c.why : "?");
    return true;
  });
  clients_.erase(it, clients_.end());
}

void SocketPublisher::flush() {
  accept_clients();
  for (auto& c : clients_) send_pending(c);
  reap();
}

void SocketPublisher::wait_until(SteadyTime deadline) {
  std::vector<pollfd> fds;
  for (;;) {
    flush();
    auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return;
    int timeout_ms = static_cast<int>(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now).count());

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

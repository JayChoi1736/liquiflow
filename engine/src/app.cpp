// liquiflow-engine: runs liquibook order books fed by a synthetic order-flow
// simulator and publishes every resulting market-data event as NDJSON, either
// on stdout or to any number of clients connected over TCP / a Unix socket.
//
//   liquiflow-engine [--symbols BTC-USD:6500000,ETH-USD:350000]
//                    [--rate 200] [--max-actions N] [--seed S]
//                    [--listen 127.0.0.1:9100 --auth-token-file PATH |
//                     --listen unix:/tmp/lf.sock]
//                    [--id-file PATH]
//   liquiflow-engine --id-file PATH --id-file-create kafka|connect

#include "app.h"

#include "output.h"
#include "simulator.h"

#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>

namespace liquiflow {

namespace {

Simulator* g_sim = nullptr;

void on_signal(int) {
  if (g_sim) g_sim->stop();
}

void usage(const char* argv0) {
  std::fprintf(stderr,
      "usage: %s [options]\n"
      "  --symbols LIST     comma list of SYMBOL:START_PRICE_TICKS\n"
      "                     (default BTC-USD:6500000,ETH-USD:350000,SOL-USD:15000)\n"
      "  --rate N           order actions per second, 0 = unthrottled (default 200)\n"
      "  --max-actions N    stop after N actions, 0 = forever (default 0)\n"
      "  --seed N           RNG seed, 0 = random (default 0)\n"
      "  --listen ADDR      publish to clients on host:port or unix:/path\n"
      "                     instead of stdout (default: stdout); host:port needs\n"
      "                     --auth-token-file, and a non-loopback host also\n"
      "                     --allow-external-bind\n"
      "  --auth-token-file PATH  tokens TCP clients must present (one per line,\n"
      "                     32-256 chars; re-read on every connection)\n"
      "  --allow-external-bind  permit a non-loopback TCP bind; the traffic,\n"
      "                     including the token, is not encrypted\n"
      "  --max-backlog-mb N disconnect a client whose unsent backlog exceeds\n"
      "                     N MiB (default 64)\n"
      "  --id-file PATH     keep the highest usable ID in this file, so that IDs\n"
      "                     never go back over restarts; without it they start at\n"
      "                     the clock\n"
      "  --id-file-create kafka|connect  create the ID file for this use, print\n"
      "                     its source and exit; an existing file is not changed\n"
      "  --id-base N        start the IDs above N if the clock and the ID file\n"
      "                     are lower\n"
      "  --time-base NS     start event time at this Unix time in nanoseconds if\n"
      "                     the clock is behind it\n",
      argv0);
}

bool parse_symbols(const std::string& s, std::vector<SymbolSpec>& out) {
  std::stringstream ss(s);
  std::string item;
  while (std::getline(ss, item, ',')) {
    auto colon = item.find(':');
    if (colon == std::string::npos || colon == 0) return false;
    char* end = nullptr;
    unsigned long long px = std::strtoull(item.c_str() + colon + 1, &end, 10);
    if (*end != '\0' || px == 0) return false;
    out.push_back({item.substr(0, colon), static_cast<Price>(px)});
  }
  return !out.empty();
}

bool parse_nonnegative(const char* s, int64_t* out) {
  if (*s < '0' || *s > '9') return false;
  char* end = nullptr;
  errno = 0;
  long long v = std::strtoll(s, &end, 10);
  *out = v;
  return *end == '\0' && errno == 0;
}

}  // namespace

int run_app(int argc, char** argv, const System& system) {
  SimConfig cfg;
  std::string symbols = "BTC-USD:6500000,ETH-USD:350000,SOL-USD:15000";
  std::string listen;
  std::string token_file;
  std::string id_file;
  std::string id_file_mode;  // set: create the ID file and exit
  int64_t id_base = 0;
  int64_t time_base = 0;
  bool allow_external_bind = false;
  size_t max_backlog_mb = 64;

  for (int i = 1; i < argc; ++i) {
    auto arg = [&](const char* name) {
      if (std::strcmp(argv[i], name) != 0) return false;
      if (i + 1 >= argc) {
        std::fprintf(stderr, "missing value for %s\n", name);
        std::exit(2);
      }
      return true;
    };
    auto number = [&](int64_t* out) {
      const char* name = argv[i];
      if (parse_nonnegative(argv[++i], out)) return;
      std::fprintf(stderr, "invalid value for %s: %s\n", name, argv[i]);
      std::exit(2);
    };
    if (arg("--symbols")) symbols = argv[++i];
    else if (arg("--rate")) cfg.rate = std::atof(argv[++i]);
    else if (arg("--max-actions")) cfg.max_actions = std::strtoull(argv[++i], nullptr, 10);
    else if (arg("--seed")) cfg.seed = std::strtoull(argv[++i], nullptr, 10);
    else if (arg("--listen")) listen = argv[++i];
    else if (arg("--auth-token-file")) token_file = argv[++i];
    else if (std::strcmp(argv[i], "--allow-external-bind") == 0) allow_external_bind = true;
    else if (arg("--max-backlog-mb")) max_backlog_mb = std::strtoull(argv[++i], nullptr, 10);
    else if (arg("--id-file")) id_file = argv[++i];
    else if (arg("--id-file-create")) id_file_mode = argv[++i];
    else if (arg("--id-base")) number(&id_base);
    else if (arg("--time-base")) number(&time_base);
    else {
      usage(argv[0]);
      return std::strcmp(argv[i], "--help") == 0 ? 0 : 2;
    }
  }
  if (!id_file_mode.empty() && id_file.empty()) {
    std::fprintf(stderr, "liquiflow-engine: --id-file-create needs --id-file\n");
    return 2;
  }
  if (time_base / 1000 > kMaxId) {  // the year 2255, as for the IDs
    std::fprintf(stderr, "liquiflow-engine: --time-base %lld is too late\n",
                 static_cast<long long>(time_base));
    return 2;
  }
  if (!parse_symbols(symbols, cfg.symbols)) {
    std::fprintf(stderr, "invalid --symbols: %s\n", symbols.c_str());
    return 2;
  }
  if (listen.empty() && !token_file.empty()) {
    std::fprintf(stderr, "liquiflow-engine: --auth-token-file needs --listen host:port\n");
    return 2;
  }

  std::signal(SIGPIPE, SIG_IGN);

  try {
    if (!id_file_mode.empty()) {
      std::string source = IdFile::create(id_file, id_file_mode, *system.id_files);
      if (source[0] != id_file_mode[0]) {
        std::fprintf(stderr, "liquiflow-engine: %s already exists for the other use; it is not changed\n",
                     id_file.c_str());
      }
      std::printf("%s\n", source.c_str());
      return 0;
    }

    // The ID file comes first: until its lock is held, another engine may be
    // serving on the same socket, and nothing may be sent before the limit is
    // stored.
    IdLimit::Options ids;
    ids.clock_us = system.wall_ns() / 1000;
    ids.id_base = id_base;
    ids.step = system.id_step;
    std::unique_ptr<IdFile> file;
    if (!id_file.empty()) file = std::make_unique<IdFile>(id_file, *system.id_files);
    IdLimit limit(ids, std::move(file));

    std::unique_ptr<Output> out;
    SocketPublisher* publisher = nullptr;
    if (listen.empty()) {
      // Large stdout buffer; the simulator flushes explicitly.
      static char outbuf[1 << 16];
      std::setvbuf(stdout, outbuf, _IOFBF, sizeof(outbuf));
      out = std::make_unique<StdioOutput>(stdout);
    } else {
      auto p = std::make_unique<SocketPublisher>(
          listen, max_backlog_mb << 20, allow_external_bind, token_file);
      publisher = p.get();
      out = std::move(p);
      std::fprintf(stderr, "liquiflow-engine: listening on %s\n", listen.c_str());
    }

    EventSink sink(*out, EventClock(system.wall_ns, time_base), limit.base());
    Exchange exchange(sink);
    Simulator sim(exchange, sink, cfg, limit);
    bool unused = false;
    if (publisher) {
      publisher->set_snapshot([&](std::string& dst) {
        bool first = false;
        if (!limit.admit_consumer(&first)) return false;
        sim.write_snapshot(dst, first);
        return true;
      });
      // Without Kafka the gateway is the only record of what clients have
      // seen, so the source for that use allows one gateway at a time.
      if (!limit.source().empty() && limit.source()[0] == 'c') publisher->set_exclusive();
    } else if (!limit.admit_consumer(&unused)) {
      return 1;
    }
    g_sim = &sim;
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    sim.run(unused);
    g_sim = nullptr;
  } catch (const std::exception& e) {
    g_sim = nullptr;
    std::fprintf(stderr, "liquiflow-engine: %s\n", e.what());
    return 1;
  }
  return 0;
}

}  // namespace liquiflow

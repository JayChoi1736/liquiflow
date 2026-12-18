// liquiflow-engine: runs liquibook order books fed by a synthetic order-flow
// simulator and publishes every resulting market-data event as NDJSON, either
// on stdout or to any number of clients connected over TCP / a Unix socket.
//
//   liquiflow-engine [--symbols BTC-USD:6500000,ETH-USD:350000]
//                    [--rate 200] [--max-actions N] [--seed S]
//                    [--listen 127.0.0.1:9100 --auth-token-file PATH |
//                     --listen unix:/tmp/lf.sock]

#include "event_sink.h"
#include "output.h"
#include "simulator.h"

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <sstream>
#include <string>

namespace {

liquiflow::Simulator* g_sim = nullptr;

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
      "                     N MiB (default 64)\n",
      argv0);
}

bool parse_symbols(const std::string& s,
                   std::vector<liquiflow::SymbolSpec>& out) {
  std::stringstream ss(s);
  std::string item;
  while (std::getline(ss, item, ',')) {
    auto colon = item.find(':');
    if (colon == std::string::npos || colon == 0) return false;
    char* end = nullptr;
    unsigned long long px = std::strtoull(item.c_str() + colon + 1, &end, 10);
    if (*end != '\0' || px == 0) return false;
    out.push_back({item.substr(0, colon), static_cast<liquiflow::Price>(px)});
  }
  return !out.empty();
}

}  // namespace

int main(int argc, char** argv) {
  liquiflow::SimConfig cfg;
  std::string symbols = "BTC-USD:6500000,ETH-USD:350000,SOL-USD:15000";
  std::string listen;
  std::string token_file;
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
    if (arg("--symbols")) symbols = argv[++i];
    else if (arg("--rate")) cfg.rate = std::atof(argv[++i]);
    else if (arg("--max-actions")) cfg.max_actions = std::strtoull(argv[++i], nullptr, 10);
    else if (arg("--seed")) cfg.seed = std::strtoull(argv[++i], nullptr, 10);
    else if (arg("--listen")) listen = argv[++i];
    else if (arg("--auth-token-file")) token_file = argv[++i];
    else if (std::strcmp(argv[i], "--allow-external-bind") == 0) allow_external_bind = true;
    else if (arg("--max-backlog-mb")) max_backlog_mb = std::strtoull(argv[++i], nullptr, 10);
    else {
      usage(argv[0]);
      return std::strcmp(argv[i], "--help") == 0 ? 0 : 2;
    }
  }
  if (!parse_symbols(symbols, cfg.symbols)) {
    std::fprintf(stderr, "invalid --symbols: %s\n", symbols.c_str());
    return 2;
  }

  std::signal(SIGPIPE, SIG_IGN);

  std::unique_ptr<liquiflow::Output> out;
  liquiflow::SocketPublisher* publisher = nullptr;
  if (listen.empty()) {
    if (!token_file.empty()) {
      std::fprintf(stderr, "liquiflow-engine: --auth-token-file needs --listen host:port\n");
      return 2;
    }
    // Large stdout buffer; the simulator flushes explicitly.
    static char outbuf[1 << 16];
    std::setvbuf(stdout, outbuf, _IOFBF, sizeof(outbuf));
    out = std::make_unique<liquiflow::StdioOutput>(stdout);
  } else {
    try {
      auto p = std::make_unique<liquiflow::SocketPublisher>(
          listen, max_backlog_mb << 20, allow_external_bind, token_file);
      publisher = p.get();
      out = std::move(p);
    } catch (const std::exception& e) {
      std::fprintf(stderr, "liquiflow-engine: %s\n", e.what());
      return 1;
    }
    std::fprintf(stderr, "liquiflow-engine: listening on %s\n", listen.c_str());
  }

  liquiflow::EventSink sink(*out);
  liquiflow::Exchange exchange(sink);
  liquiflow::Simulator sim(exchange, sink, cfg);
  if (publisher) {
    publisher->set_snapshot([&sim](std::string& dst) { sim.write_snapshot(dst); });
  }
  g_sim = &sim;
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  try {
    sim.run();
  } catch (const std::exception& e) {
    std::fprintf(stderr, "liquiflow-engine: %s\n", e.what());
    return 1;
  }
  return 0;
}

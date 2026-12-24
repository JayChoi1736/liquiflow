// The full book rebuilt from a snapshot plus `level` events equals liquibook's
// own book, at every level and after every action that changed it. The same
// run checks the IDs: update and trade IDs rise by one without a gap per
// symbol, and an aggregate trade ID never spans two actions.
#include "engine.h"
#include "event_sink.h"
#include "output.h"
#include "simulator.h"

#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace {

using liquiflow::EventSink;
using liquiflow::Exchange;
using liquiflow::IdLimit;
using liquiflow::Simulator;

constexpr uint64_t kActions = 50'000;  // per seed
constexpr int64_t kIdBase = 1'798'074'011'526'000;

using Side = std::map<uint64_t, uint64_t>;  // price -> total quantity
struct BookCopy {
  int64_t u = 0;
  Side bids, asks;
  bool operator==(const BookCopy& o) const {
    return u == o.u && bids == o.bids && asks == o.asks;
  }
};

size_t find_key(const std::string& line, const std::string& key) {
  size_t at = line.find("\"" + key + "\":");
  assert(at != std::string::npos);
  return at + key.size() + 3;
}

int64_t number(const std::string& line, const std::string& key) {
  return std::strtoll(line.c_str() + find_key(line, key), nullptr, 10);
}

std::string text(const std::string& line, const std::string& key) {
  size_t from = find_key(line, key) + 1;
  return line.substr(from, line.find('"', from) - from);
}

std::vector<std::pair<uint64_t, uint64_t>> pairs(const std::string& line, const std::string& key) {
  std::vector<std::pair<uint64_t, uint64_t>> out;
  const char* p = line.c_str() + find_key(line, key) + 1;
  while (*p == '[' || *p == ',') {
    if (*p == ',') ++p;
    char* end = nullptr;
    uint64_t px = std::strtoull(p + 1, &end, 10);
    uint64_t qty = std::strtoull(end + 1, &end, 10);
    assert(*end == ']');
    out.emplace_back(px, qty);
    p = end + 1;
  }
  assert(*p == ']');
  return out;
}

// liquibook's book, summed up per price.
BookCopy engine_book(const liquiflow::Book& book, int64_t u) {
  BookCopy out;
  out.u = u;
  for (const auto& [px, order] : book.bids()) out.bids[px.price()] += order.open_qty();
  for (const auto& [px, order] : book.asks()) out.asks[px.price()] += order.open_qty();
  return out;
}

BookCopy from_snapshot(const std::string& line) {
  BookCopy out;
  out.u = number(line, "u");
  for (auto [px, qty] : pairs(line, "bids")) out.bids[px] = qty;
  for (auto [px, qty] : pairs(line, "asks")) out.asks[px] = qty;
  return out;
}

void apply(Side& side, const std::vector<std::pair<uint64_t, uint64_t>>& changes) {
  for (auto [px, qty] : changes) {
    auto it = side.find(px);
    assert((it == side.end() ? 0 : it->second) != qty);  // only real changes are listed
    if (qty == 0) {
      side.erase(it);
    } else {
      side[px] = qty;
    }
  }
}

// Follows the live stream like a consumer that joined at the start and one
// that joined at the first flush.
class Follower final : public liquiflow::Output {
 public:
  Exchange* exchange = nullptr;
  Simulator* sim = nullptr;
  uint64_t levels = 0, trades = 0, aggregates = 0, snapshots = 0;

  void write(const std::string& line) override {
    assert(number(line, "seq") == static_cast<int64_t>(++seq_));
    assert(number(line, "ts") >= ts_);
    ts_ = number(line, "ts");
    const std::string type = text(line, "type");
    // A level event is the last one of its action, and each action begins
    // with an order event.
    if (after_level_) assert(type == "order");
    after_level_ = type == "level";
    if (type == "hello") {
      assert(number(line, "id_base") == kIdBase);
      return;
    }
    Symbol& s = symbols_[text(line, "sym")];
    if (type == "trade") trade(s, line);
    if (type == "level") level(s, line);
  }

  // Between two actions, as in the real publisher.
  void flush() override {
    if (!sim) return;
    std::string lines;
    sim->write_snapshot(lines, false);
    ++snapshots;
    size_t from = 0, books = 0;
    std::string before;
    while (from < lines.size()) {
      size_t end = lines.find('\n', from);
      std::string line = lines.substr(from, end - from);
      from = end + 1;
      assert(number(line, "seq") == static_cast<int64_t>(seq_));
      const std::string type = text(line, "type");
      if (type == "book") {
        assert(before == "bbo");  // depth, bbo, book per symbol
        ++books;
        Symbol& s = symbols_[text(line, "sym")];
        BookCopy got = from_snapshot(line);
        assert(got == s.from_start);
        assert(number(line, "tid") == s.tid && number(line, "aid") == s.aid);
        if (!s.has_joined) s.joined = got;
        s.has_joined = true;
      }
      before = type;
    }
    assert(books == symbols_.size() && books == 3);
  }

  void wait_until(liquiflow::SteadyTime) override { flush(); }
  bool ok() const override { return true; }

  void check_all() {
    for (auto& [sym, s] : symbols_) {
      const BookCopy want = engine_book(exchange->market(sym)->book(), s.u);
      assert(s.from_start == want && s.joined == want);
      assert(!want.bids.empty() && !want.asks.empty());
    }
  }

 private:
  struct Symbol {
    int64_t u = kIdBase, tid = kIdBase, aid = kIdBase;
    bool in_action = false;  // a trade of the present action was seen
    std::string taker, px;
    BookCopy from_start{kIdBase, {}, {}}, joined;
    bool has_joined = false;
  };

  void trade(Symbol& s, const std::string& line) {
    ++trades;
    assert(number(line, "tid") == ++s.tid);
    const std::string taker = std::to_string(number(line, "taker"));
    const std::string px = std::to_string(number(line, "px"));
    if (!s.in_action || taker != s.taker || px != s.px) {
      ++s.aid;
      ++aggregates;
    }
    assert(number(line, "aid") == s.aid);
    s.in_action = true;
    s.taker = taker;
    s.px = px;
  }

  void level(Symbol& s, const std::string& line) {
    ++levels;
    assert(number(line, "u") == ++s.u);
    s.in_action = false;
    const auto bids = pairs(line, "bids"), asks = pairs(line, "asks");
    assert(!bids.empty() || !asks.empty());
    const BookCopy want =
        engine_book(exchange->market(text(line, "sym"))->book(), s.u);
    for (BookCopy* copy : {&s.from_start, &s.joined}) {
      if (copy == &s.joined && !s.has_joined) continue;
      copy->u = s.u;
      apply(copy->bids, bids);
      apply(copy->asks, asks);
      assert(*copy == want);
    }
  }

  uint64_t seq_ = 0;
  int64_t ts_ = 0;
  bool after_level_ = false;
  std::map<std::string, Symbol> symbols_;
};

void run(uint64_t seed) {
  Follower out;
  IdLimit::Options ids;
  ids.clock_us = kIdBase;
  ids.step = 10'000;  // raised many times during the run
  IdLimit limit(ids, nullptr);
  EventSink sink(out, liquiflow::EventClock(), limit.base());
  Exchange exchange(sink);
  liquiflow::SimConfig cfg;
  cfg.symbols = {{"BTC-USD", 6'500'000}, {"ETH-USD", 350'000}, {"SOL-USD", 15'000}};
  cfg.rate = 0;
  cfg.max_actions = kActions;
  cfg.seed = seed;
  Simulator sim(exchange, sink, cfg, limit);
  out.exchange = &exchange;
  out.sim = &sim;
  sim.run(false);
  out.check_all();
  assert(out.levels > kActions / 2 && out.trades > kActions / 10);
  assert(out.aggregates < out.trades && out.snapshots > 40);
  std::printf("seed %llu: %llu actions, %llu level events, %llu trades in %llu aggregates, %llu snapshots\n",
              static_cast<unsigned long long>(seed), static_cast<unsigned long long>(kActions),
              static_cast<unsigned long long>(out.levels), static_cast<unsigned long long>(out.trades),
              static_cast<unsigned long long>(out.aggregates),
              static_cast<unsigned long long>(out.snapshots));
}

}  // namespace

int main() {
  for (uint64_t seed : {1, 2, 3}) run(seed);
  std::puts("level-rebuild: ok");
}

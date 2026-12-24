// A market IOC buy for 5 against 3 of sell liquidity fills 3 and cancels the
// other 2. The remainder must not rest: a later sell has no IOC bid to hit.
#include "engine.h"
#include "event_sink.h"
#include "output.h"

#include <cassert>
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

namespace {

using liquiflow::Market;
using liquiflow::SimOrder;

class CaptureOutput final : public liquiflow::Output {
 public:
  void write(const std::string& line) override { lines.push_back(line); }
  void flush() override {}
  void wait_until(liquiflow::SteadyTime) override {}
  bool ok() const override { return true; }

  size_t count(const std::string& needle) const {
    size_t n = 0;
    for (const auto& l : lines) {
      if (l.find(needle) != std::string::npos) ++n;
    }
    return n;
  }

  std::vector<std::string> lines;
};

const std::string kTrade = "\"type\":\"trade\"";

// Bid side is the one resting bid at 90 x 4 and nothing else. Depth only
// tracks limit orders, so a resting market (price 0) remainder would show up
// only in the book's bid map.
void expect_bids_unchanged(Market& m) {
  const auto* bids = m.book().depth().bids();
  assert(bids[0].price() == 90);
  assert(bids[0].aggregate_qty() == 4);
  assert(bids[0].order_count() == 1);
  assert(bids[1].price() == liquibook::book::INVALID_LEVEL_PRICE);
  assert(m.book().bids().size() == 1);
}

void market_ioc_buy_partial_fill() {
  CaptureOutput out;
  liquiflow::EventSink sink(out);
  Market m("TEST", sink);

  assert(m.submit(std::make_shared<SimOrder>(1, true, 90, 4, false)));
  assert(m.submit(std::make_shared<SimOrder>(2, false, 100, 3, false)));
  expect_bids_unchanged(m);
  assert(m.resting_count() == 2);

  // Market IOC buy 5: fills 3 at 100, the other 2 are cancelled.
  out.lines.clear();
  auto ioc = std::make_shared<SimOrder>(3, true, 0, 5, true);
  assert(m.submit(ioc));
  assert(ioc->filled_qty() == 3);
  assert(out.count(kTrade) == 1);
  assert(out.count("\"type\":\"trade\",\"sym\":\"TEST\",\"px\":100,"
                   "\"qty\":3,\"aggressor\":\"buy\",\"taker\":3,"
                   "\"maker\":2,\"tid\":1,\"aid\":1}") == 1);
  assert(out.count("\"event\":\"cancel\",\"oid\":3,\"side\":\"buy\","
                   "\"px\":0,\"qty\":5,\"open\":2}") == 1);

  // The remaining 2 are not on the book.
  expect_bids_unchanged(m);
  assert(m.book().asks().empty());
  assert(m.book().depth().asks()->price() ==
         liquibook::book::INVALID_LEVEL_PRICE);
  assert(m.resting_count() == 1);  // only bid 1
  assert(!m.cancel(3));

  // A later sell finds no IOC remainder to trade against and rests.
  out.lines.clear();
  auto sell = std::make_shared<SimOrder>(4, false, 95, 2, false);
  assert(m.submit(sell));
  assert(out.count(kTrade) == 0);
  assert(sell->filled_qty() == 0);
  assert(ioc->filled_qty() == 3);
  const auto* ask = m.book().depth().asks();
  assert(ask->price() == 95);
  assert(ask->aggregate_qty() == 2);
  assert(ask->order_count() == 1);
  expect_bids_unchanged(m);
  assert(m.resting_count() == 2);
}

}  // namespace

int main() {
  market_ioc_buy_partial_fill();
  std::puts("market-ioc-partial: ok");
}

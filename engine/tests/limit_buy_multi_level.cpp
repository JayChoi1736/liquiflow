// A limit buy at 102 for 10 sweeps the asks at 100 x 3 and 101 x 4, cheapest
// first even though 101 was entered earlier, and never touches the ask at 103.
// The unfilled 3 rest as a bid at 102.
#include "engine.h"
#include "event_sink.h"
#include "output.h"

#include <cassert>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

namespace {

using liquiflow::Market;
using liquiflow::Price;
using liquiflow::Quantity;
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

struct Trade {
  Price px;
  Quantity qty;
  uint64_t taker;
  uint64_t maker;
  bool operator==(const Trade& o) const {
    return px == o.px && qty == o.qty && taker == o.taker && maker == o.maker;
  }
};

uint64_t field(const std::string& line, const std::string& key) {
  const std::string tag = "\"" + key + "\":";
  const size_t at = line.find(tag);
  assert(at != std::string::npos);
  return std::stoull(line.substr(at + tag.size()));
}

std::vector<Trade> trades(const CaptureOutput& out) {
  std::vector<Trade> result;
  for (const auto& l : out.lines) {
    if (l.find("\"type\":\"trade\"") == std::string::npos) continue;
    result.push_back({field(l, "px"), field(l, "qty"), field(l, "taker"),
                      field(l, "maker")});
  }
  return result;
}

constexpr Price kCheapPx = 100;
constexpr Price kMidPx = 101;
constexpr Price kLimit = 102;
constexpr Price kFarPx = 103;
constexpr Quantity kCheapQty = 3;
constexpr Quantity kMidQty = 4;
constexpr Quantity kFarQty = 5;
constexpr Quantity kBuyQty = 10;
constexpr Quantity kResidual = kBuyQty - kCheapQty - kMidQty;

static_assert(kCheapPx < kMidPx && kMidPx <= kLimit && kLimit < kFarPx,
              "two asks at/below the limit, one above");
static_assert(kBuyQty > kCheapQty + kMidQty,
              "buy outsizes the asks at/below its limit");

void limit_buy_sweeps_to_limit_then_rests() {
  CaptureOutput out;
  liquiflow::EventSink sink(out);
  Market m("TEST", sink);

  auto mid = std::make_shared<SimOrder>(1, false, kMidPx, kMidQty, false);
  auto cheap = std::make_shared<SimOrder>(2, false, kCheapPx, kCheapQty, false);
  auto far = std::make_shared<SimOrder>(3, false, kFarPx, kFarQty, false);
  assert(m.submit(mid));
  assert(m.submit(cheap));
  assert(m.submit(far));
  assert(m.resting_count() == 3);
  assert(m.book().bids().empty());
  assert(m.book().depth().bids()->price() ==
         liquibook::book::INVALID_LEVEL_PRICE);

  out.lines.clear();
  auto buy = std::make_shared<SimOrder>(4, true, kLimit, kBuyQty, false);
  assert(m.submit(buy));

  const std::vector<Trade> fills = trades(out);
  assert((fills == std::vector<Trade>{{kCheapPx, kCheapQty, 4, 2},
                                      {kMidPx, kMidQty, 4, 1}}));
  for (const auto& t : fills) assert(t.px <= kLimit);
  assert(cheap->filled_qty() == kCheapQty);
  assert(mid->filled_qty() == kMidQty);
  assert(far->filled_qty() == 0);
  assert(buy->filled_qty() == kCheapQty + kMidQty);
  assert(buy->open_qty() == kResidual);
  assert(out.count("\"event\":\"cancel\"") == 0);

  const auto* asks = m.book().depth().asks();
  assert(asks[0].price() == kFarPx);
  assert(asks[0].aggregate_qty() == kFarQty);
  assert(asks[0].order_count() == 1);
  assert(asks[1].price() == liquibook::book::INVALID_LEVEL_PRICE);
  assert(m.book().asks().size() == 1);
  assert(m.book().asks().begin()->second.ptr() == far);
  assert(m.book().asks().begin()->second.open_qty() == kFarQty);

  const auto* bids = m.book().depth().bids();
  assert(bids[0].price() == kLimit);
  assert(bids[0].aggregate_qty() == kResidual);
  assert(bids[0].order_count() == 1);
  assert(bids[1].price() == liquibook::book::INVALID_LEVEL_PRICE);
  assert(m.book().bids().size() == 1);
  assert(m.book().bids().begin()->first == kLimit);
  assert(m.book().bids().begin()->second.ptr() == buy);
  assert(m.book().bids().begin()->second.open_qty() == kResidual);
  assert(m.resting_count() == 2);
}

}  // namespace

int main() {
  limit_buy_sweeps_to_limit_then_rests();
  std::puts("limit-buy-multi-level: ok");
}

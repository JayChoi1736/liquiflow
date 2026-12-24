// Orders queued at the same price fill in entry order, and one queued behind
// others can still be cancelled or replaced.
// liquibook used to start its search at multimap::find(), which libc++ may
// point into the middle of an equal-price run, so such an order was reported
// "not found" while still on the book (fixed in our fork's order_book.h).
#include "engine.h"
#include "event_sink.h"
#include "output.h"

#include <cassert>
#include <cstdio>
#include <string>
#include <vector>

namespace {

using liquiflow::Market;
using liquiflow::OrderPtr;
using liquiflow::SimOrder;

class CaptureOutput final : public liquiflow::Output {
 public:
  void write(const std::string& line) override { lines.push_back(line); }
  void flush() override {}
  void wait_until(liquiflow::SteadyTime) override {}
  bool ok() const override { return true; }

  bool has(const std::string& needle) const {
    for (const auto& l : lines) {
      if (l.find(needle) != std::string::npos) return true;
    }
    return false;
  }

  std::vector<std::string> lines;
};

std::string order_event(const char* event, uint64_t oid) {
  return std::string("\"event\":\"") + event + "\",\"oid\":" +
         std::to_string(oid) + ",";
}

void expect_top_bid(Market& m, liquiflow::Price px, liquiflow::Quantity qty,
                    uint32_t count) {
  const auto* top = m.book().depth().bids();
  assert(top->price() == px);
  assert(top->aggregate_qty() == qty);
  assert(top->order_count() == count);
  // Nothing else on the book.
  assert(m.book().depth().bids()[1].price() ==
         liquibook::book::INVALID_LEVEL_PRICE);
  assert(m.book().depth().asks()->price() ==
         liquibook::book::INVALID_LEVEL_PRICE);
}

// kOrders resting bids at 100, qty 10 * id. Eight is enough for Apple
// libc++ 21 find() to land past orders 1..3, so the old search misses them.
constexpr uint64_t kOrders = 8;
constexpr liquiflow::Quantity kLevelQty = 360;  // 10 + 20 + ... + 80
std::vector<OrderPtr> fill_level(Market& m) {
  std::vector<OrderPtr> orders;
  for (uint64_t id = 1; id <= kOrders; ++id) {
    auto o = std::make_shared<SimOrder>(id, true, 100, id * 10, false);
    assert(m.submit(o));
    orders.push_back(o);
  }
  expect_top_bid(m, 100, kLevelQty, kOrders);
  assert(m.resting_count() == kOrders);
  return orders;
}

// Every order from the second onward is cancelled while order 1 (and any
// order between) stays ahead of it at the same price.
void cancel_behind_same_price() {
  for (uint64_t target = 2; target <= kOrders; ++target) {
    CaptureOutput out;
    liquiflow::EventSink sink(out);
    Market m("TEST", sink);
    fill_level(m);

    assert(m.cancel(target));
    assert(out.has(order_event("cancel", target)));
    assert(!out.has("\"event\":\"cancel_reject\""));

    expect_top_bid(m, 100, kLevelQty - target * 10, kOrders - 1);
    assert(m.resting_count() == kOrders - 1);
  }
}

// Same setup, but each later order is replaced (size -5, price unchanged).
void replace_behind_same_price() {
  for (uint64_t target = 2; target <= kOrders; ++target) {
    CaptureOutput out;
    liquiflow::EventSink sink(out);
    Market m("TEST", sink);
    auto orders = fill_level(m);

    m.book().replace(orders[target - 1], -5);
    assert(out.has(order_event("replace", target)));
    assert(!out.has("\"event\":\"replace_reject\""));

    expect_top_bid(m, 100, kLevelQty - 5, kOrders);
  }
}

// Asks A x 5 then B x 7 at 100, then a buy for 8: A fills in full before B
// gets the other 3. A has the higher id, so id order would fail too.
void same_price_fills_in_entry_order() {
  CaptureOutput out;
  liquiflow::EventSink sink(out);
  Market m("TEST", sink);

  auto a = std::make_shared<SimOrder>(2, false, 100, 5, false);
  auto b = std::make_shared<SimOrder>(1, false, 100, 7, false);
  assert(m.submit(a));
  assert(m.submit(b));
  assert(m.book().depth().asks()->aggregate_qty() == 12);
  assert(m.book().depth().asks()->order_count() == 2);

  out.lines.clear();
  auto buy = std::make_shared<SimOrder>(3, true, 100, 8, false);
  assert(m.submit(buy));

  const std::string type = "\"type\":\"trade\"";
  std::vector<std::string> trades;
  for (const auto& l : out.lines) {
    const size_t at = l.find(type);
    if (at != std::string::npos) trades.push_back(l.substr(at));
  }
  const std::string head = type + ",\"sym\":\"TEST\",\"px\":100,\"qty\":";
  const std::string taker = ",\"aggressor\":\"buy\",\"taker\":3,\"maker\":";
  assert(trades.size() == 2);
  assert(trades[0].find(head + "5" + taker + "2,\"tid\":1,\"aid\":1}") == 0);
  assert(trades[1].find(head + "3" + taker + "1,\"tid\":2,\"aid\":1}") == 0);
  assert(a->open_qty() == 0);
  assert(b->open_qty() == 4);
  assert(buy->open_qty() == 0);

  // Only B's other 4 are left at 100.
  const auto* asks = m.book().depth().asks();
  assert(asks[0].price() == 100);
  assert(asks[0].aggregate_qty() == 4);
  assert(asks[0].order_count() == 1);
  assert(asks[1].price() == liquibook::book::INVALID_LEVEL_PRICE);
  assert(m.book().asks().size() == 1);
  assert(m.book().asks().begin()->second.ptr() == b);
  assert(m.book().bids().empty());
  assert(m.resting_count() == 1);
}

}  // namespace

int main() {
  cancel_behind_same_price();
  replace_behind_same_price();
  same_price_fills_in_entry_order();
  std::puts("same-price-book: ok");
}

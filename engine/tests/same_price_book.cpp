// Cancel and replace of an order queued behind others at the same price.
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

}  // namespace

int main() {
  cancel_behind_same_price();
  replace_behind_same_price();
  std::puts("same-price-book: ok");
}

#pragma once

#include "event_sink.h"
#include "order.h"

#include <book/bbo_listener.h>
#include <book/depth_listener.h>
#include <book/depth_order_book.h>
#include <book/order_listener.h>

#include <map>
#include <memory>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

namespace liquiflow {

constexpr int kDepthLevels = 10;
using Book = liquibook::book::DepthOrderBook<OrderPtr, kDepthLevels>;

// One symbol: a liquibook depth order book plus the bookkeeping needed to
// publish its callbacks as events and to pick resting orders to cancel.
//
// One call of submit() or cancel() is one order action. Its trades carry a
// trade ID (`tid`) and an aggregate trade ID (`aid`), and if it changed the
// total quantity of any price level, its last event is a `level` event with
// the next update ID (`u`) and every changed level, at any depth.
class Market final : public liquibook::book::OrderListener<OrderPtr>,
               public Book::TypedDepthListener,
               public Book::TypedBboListener {
 public:
  Market(const std::string& symbol, EventSink& sink);

  const std::string& symbol() const { return symbol_; }
  Book& book() { return book_; }

  // Submits an order; returns false if liquibook rejected it.
  // Events for the order are emitted synchronously from inside this call.
  bool submit(const OrderPtr& order);
  // Cancels a resting order by id; returns false if it is not resting.
  bool cancel(uint64_t order_id);

  // Appends this market's current depth, bbo and full book as snapshot events.
  void write_snapshot(std::string& dst);

  size_t resting_count() const { return resting_ids_.size(); }
  // A uniformly random resting order id, or 0 if the book is empty.
  uint64_t random_resting(std::mt19937_64& rng) const;

  // liquibook OrderListener
  void on_accept(const OrderPtr& order) override;
  void on_reject(const OrderPtr& order, const char* reason) override;
  void on_fill(const OrderPtr& order, const OrderPtr& matched_order,
               Quantity fill_qty, Price fill_price) override;
  void on_cancel(const OrderPtr& order) override;
  void on_cancel_reject(const OrderPtr& order, const char* reason) override;
  void on_replace(const OrderPtr& order, const int64_t& size_delta,
                  Price new_price) override;
  void on_replace_reject(const OrderPtr& order, const char* reason) override;

  // liquibook DepthListener / BboListener
  void on_depth_change(const Book* book,
                       const Book::DepthTracker* depth) override;
  void on_bbo_change(const Book* book,
                     const Book::DepthTracker* depth) override;

 private:
  // Total resting quantity per price of one side.
  using Levels = std::map<Price, Quantity>;
  struct LevelChange {
    bool buy;
    Price px;
    Quantity before;  // total before this action, 0 if there was no level
  };

  void order_event(const char* event, const OrderPtr& order,
                   const char* reason = nullptr, bool with_open = true);
  void depth_event(const Book::DepthTracker& depth, bool snapshot);
  void bbo_event(const Book::DepthTracker& depth, bool snapshot);
  void book_event();
  void begin_action();
  void end_action();  // emits the level event
  void add_resting(const OrderPtr& order);
  void remove_resting(uint64_t id);
  // Changes the total at a resting order's price, remembering the old one.
  void change_level(const OrderPtr& order, int64_t delta);
  void next_trade_id(const OrderPtr& taker, Price px);

  std::string symbol_;
  EventSink& sink_;
  Book book_;
  std::unordered_map<uint64_t, OrderPtr> resting_;
  std::vector<uint64_t> resting_ids_;              // dense, for sampling
  std::unordered_map<uint64_t, size_t> resting_idx_;  // id -> index in ids
  bool accepted_ = false;  // set by on_accept during submit()

  Levels bids_, asks_;                 // the full aggregated book
  std::vector<LevelChange> changes_;   // levels touched by this action
  int64_t update_id_, trade_id_, agg_id_;  // last used
  bool traded_ = false;       // this action has traded
  uint64_t last_taker_ = 0;   // of the previous trade
  Price last_trade_px_ = 0;
};

class Exchange {
 public:
  explicit Exchange(EventSink& sink) : sink_(sink) {}

  Market& add_market(const std::string& symbol);
  Market* market(const std::string& symbol);
  std::vector<Market*> markets();

  uint64_t next_order_id() { return ++last_order_id_; }

 private:
  EventSink& sink_;
  std::map<std::string, std::unique_ptr<Market>> markets_;
  uint64_t last_order_id_ = 0;
};

}  // namespace liquiflow

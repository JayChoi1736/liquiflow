#include "engine.h"

#include <book/types.h>

#include <algorithm>
#include <utility>

namespace liquiflow {

namespace {

const char* side_str(bool buy) { return buy ? "buy" : "sell"; }

void levels(std::string& b, const char* key,
            const liquibook::book::DepthLevel* first,
            const liquibook::book::DepthLevel* last) {
  b += ",\"";
  b += key;
  b += "\":[";
  bool any = false;
  for (auto* lvl = first; lvl <= last; ++lvl) {
    if (lvl->price() == liquibook::book::INVALID_LEVEL_PRICE) break;
    if (any) b += ',';
    any = true;
    b += '[';
    b += std::to_string(lvl->price());
    b += ',';
    b += std::to_string(lvl->aggregate_qty());
    b += ',';
    b += std::to_string(lvl->order_count());
    b += ']';
  }
  b += ']';
}

void top_level(std::string& b, const char* key,
               const liquibook::book::DepthLevel* lvl) {
  b += ",\"";
  b += key;
  b += "\":";
  if (lvl->price() == liquibook::book::INVALID_LEVEL_PRICE) {
    b += "null";
    return;
  }
  b += "{\"px\":";
  b += std::to_string(lvl->price());
  b += ",\"qty\":";
  b += std::to_string(lvl->aggregate_qty());
  b += ",\"n\":";
  b += std::to_string(lvl->order_count());
  b += '}';
}

// Appends ,"key":[[px,qty],...] for a range of (price, quantity) pairs.
template <class It>
void totals(std::string& b, const char* key, It first, It last) {
  b += ",\"";
  b += key;
  b += "\":[";
  for (It it = first; it != last; ++it) {
    if (it != first) b += ',';
    b += '[';
    b += std::to_string(it->first);
    b += ',';
    b += std::to_string(it->second);
    b += ']';
  }
  b += ']';
}

}  // namespace

// ---------------------------------------------------------------- Market

Market::Market(const std::string& symbol, EventSink& sink)
    : symbol_(symbol),
      sink_(sink),
      book_(symbol),
      update_id_(sink.id_base()),
      trade_id_(sink.id_base()),
      agg_id_(sink.id_base()) {
  book_.set_order_listener(this);
  book_.set_depth_listener(this);
  book_.set_bbo_listener(this);
}

bool Market::submit(const OrderPtr& order) {
  liquibook::book::OrderConditions cond = 0;
  if (order->immediate_or_cancel()) {
    cond |= liquibook::book::oc_immediate_or_cancel;
  }
  begin_action();
  accepted_ = false;
  book_.add(order, cond);  // all callbacks are delivered before this returns
  // A limit, non-IOC order with quantity left after matching now rests.
  if (accepted_ && order->is_limit() && !order->immediate_or_cancel() &&
      order->open_qty() > 0) {
    add_resting(order);
    change_level(order, static_cast<int64_t>(order->open_qty()));
  }
  end_action();
  return accepted_;
}

bool Market::cancel(uint64_t order_id) {
  auto it = resting_.find(order_id);
  if (it == resting_.end()) return false;
  OrderPtr order = it->second;  // keep alive across callbacks
  begin_action();
  book_.cancel(order);
  end_action();
  return true;
}

uint64_t Market::random_resting(std::mt19937_64& rng) const {
  if (resting_ids_.empty()) return 0;
  std::uniform_int_distribution<size_t> pick(0, resting_ids_.size() - 1);
  return resting_ids_[pick(rng)];
}

void Market::add_resting(const OrderPtr& order) {
  if (resting_.count(order->id())) return;
  resting_.emplace(order->id(), order);
  resting_idx_[order->id()] = resting_ids_.size();
  resting_ids_.push_back(order->id());
}

void Market::remove_resting(uint64_t id) {
  auto it = resting_idx_.find(id);
  if (it == resting_idx_.end()) return;
  size_t idx = it->second;
  uint64_t last = resting_ids_.back();
  resting_ids_[idx] = last;
  resting_idx_[last] = idx;
  resting_ids_.pop_back();
  resting_idx_.erase(id);
  resting_.erase(id);
}

void Market::begin_action() {
  changes_.clear();
  traded_ = false;
}

void Market::change_level(const OrderPtr& order, int64_t delta) {
  const bool buy = order->is_buy();
  const Price px = order->price();
  Quantity& total = (buy ? bids_ : asks_)[px];
  auto seen = std::find_if(changes_.rbegin(), changes_.rend(),
                           [&](const LevelChange& c) { return c.buy == buy && c.px == px; });
  if (seen == changes_.rend()) changes_.push_back({buy, px, total});
  total += static_cast<Quantity>(delta);
  if (total == 0) (buy ? bids_ : asks_).erase(px);
}

void Market::end_action() {
  std::vector<std::pair<Price, Quantity>> bids, asks;
  for (const LevelChange& c : changes_) {
    const Levels& side = c.buy ? bids_ : asks_;
    auto it = side.find(c.px);
    Quantity now = it == side.end() ? 0 : it->second;
    if (now != c.before) (c.buy ? bids : asks).emplace_back(c.px, now);
  }
  if (bids.empty() && asks.empty()) return;
  std::sort(bids.rbegin(), bids.rend());
  std::sort(asks.begin(), asks.end());
  sink_.used_id(++update_id_);
  auto& b = sink_.begin("level");
  EventSink::field(b, "sym", symbol_);
  EventSink::field(b, "u", update_id_);
  totals(b, "bids", bids.begin(), bids.end());
  totals(b, "asks", asks.begin(), asks.end());
  sink_.end();
}

void Market::next_trade_id(const OrderPtr& taker, Price px) {
  sink_.used_id(++trade_id_);
  // An aggregate holds the trades of one taker order at one price and never
  // spans two actions.
  if (!traded_ || taker->id() != last_taker_ || px != last_trade_px_) {
    sink_.used_id(++agg_id_);
  }
  traded_ = true;
  last_taker_ = taker->id();
  last_trade_px_ = px;
}

void Market::order_event(const char* event, const OrderPtr& order,
                         const char* reason, bool with_open) {
  auto& b = sink_.begin("order");
  EventSink::field(b, "sym", symbol_);
  EventSink::field(b, "event", event);
  EventSink::field(b, "oid", order->id());
  EventSink::field(b, "side", side_str(order->is_buy()));
  EventSink::field(b, "px", order->price());
  EventSink::field(b, "qty", order->order_qty());
  if (with_open) EventSink::field(b, "open", order->open_qty());
  if (reason) EventSink::field(b, "reason", reason);
  sink_.end();
}

void Market::on_accept(const OrderPtr& order) {
  // Delivered before this order's own fills, so `open` is omitted here.
  accepted_ = true;
  order_event("accept", order, nullptr, false);
}

void Market::on_reject(const OrderPtr& order, const char* reason) {
  order_event("reject", order, reason);
}

void Market::on_fill(const OrderPtr& order, const OrderPtr& matched_order,
                     Quantity fill_qty, Price fill_price) {
  order->add_fill(fill_qty);
  matched_order->add_fill(fill_qty);
  next_trade_id(order, fill_price);

  auto& b = sink_.begin("trade");
  EventSink::field(b, "sym", symbol_);
  EventSink::field(b, "px", fill_price);
  EventSink::field(b, "qty", fill_qty);
  EventSink::field(b, "aggressor", side_str(order->is_buy()));
  EventSink::field(b, "taker", order->id());
  EventSink::field(b, "maker", matched_order->id());
  EventSink::field(b, "tid", trade_id_);
  EventSink::field(b, "aid", agg_id_);
  sink_.end();

  for (const OrderPtr& o : {matched_order, order}) {
    if (!resting_.count(o->id())) continue;  // never entered the book
    change_level(o, -static_cast<int64_t>(fill_qty));
    if (o->open_qty() == 0) remove_resting(o->id());
  }
}

void Market::on_cancel(const OrderPtr& order) {
  order_event("cancel", order);
  if (!resting_.count(order->id())) return;  // rest of an IOC order
  change_level(order, -static_cast<int64_t>(order->open_qty()));
  remove_resting(order->id());
}

void Market::on_cancel_reject(const OrderPtr& order, const char* reason) {
  order_event("cancel_reject", order, reason);
}

void Market::on_replace(const OrderPtr& order, const int64_t& /*size_delta*/,
                        Price /*new_price*/) {
  order_event("replace", order);
}

void Market::on_replace_reject(const OrderPtr& order, const char* reason) {
  order_event("replace_reject", order, reason);
}

void Market::depth_event(const Book::DepthTracker& depth, bool snapshot) {
  auto& b = snapshot ? sink_.begin_snapshot("depth") : sink_.begin("depth");
  EventSink::field(b, "sym", symbol_);
  levels(b, "bids", depth.bids(), depth.last_bid_level());
  levels(b, "asks", depth.asks(), depth.last_ask_level());
}

void Market::bbo_event(const Book::DepthTracker& depth, bool snapshot) {
  auto& b = snapshot ? sink_.begin_snapshot("bbo") : sink_.begin("bbo");
  EventSink::field(b, "sym", symbol_);
  top_level(b, "bid", depth.bids());
  top_level(b, "ask", depth.asks());
}

void Market::book_event() {
  auto& b = sink_.begin_snapshot("book");
  EventSink::field(b, "sym", symbol_);
  EventSink::field(b, "u", update_id_);
  EventSink::field(b, "tid", trade_id_);
  EventSink::field(b, "aid", agg_id_);
  totals(b, "bids", bids_.rbegin(), bids_.rend());
  totals(b, "asks", asks_.begin(), asks_.end());
}

void Market::on_depth_change(const Book* /*book*/,
                             const Book::DepthTracker* depth) {
  depth_event(*depth, false);
  sink_.end();
}

void Market::on_bbo_change(const Book* /*book*/,
                           const Book::DepthTracker* depth) {
  bbo_event(*depth, false);
  sink_.end();
}

void Market::write_snapshot(std::string& dst) {
  depth_event(book_.depth(), true);
  sink_.end_to(dst);
  bbo_event(book_.depth(), true);
  sink_.end_to(dst);
  book_event();
  sink_.end_to(dst);
}

// -------------------------------------------------------------- Exchange

Market& Exchange::add_market(const std::string& symbol) {
  auto& slot = markets_[symbol];
  if (!slot) slot = std::make_unique<Market>(symbol, sink_);
  return *slot;
}

Market* Exchange::market(const std::string& symbol) {
  auto it = markets_.find(symbol);
  return it == markets_.end() ? nullptr : it->second.get();
}

std::vector<Market*> Exchange::markets() {
  std::vector<Market*> out;
  out.reserve(markets_.size());
  for (auto& [_, m] : markets_) out.push_back(m.get());
  return out;
}

}  // namespace liquiflow

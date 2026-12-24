#include "simulator.h"

#include <algorithm>
#include <chrono>
#include <cmath>

namespace liquiflow {

Simulator::Simulator(Exchange& ex, EventSink& sink, SimConfig cfg, IdLimit& limit)
    : ex_(ex), sink_(sink), cfg_(std::move(cfg)), limit_(limit), run_(random_hex(16)) {
  uint64_t seed = cfg_.seed ? cfg_.seed : std::random_device{}();
  rng_.seed(seed);
  cfg_.seed = seed;
  for (auto& spec : cfg_.symbols) {
    Market& m = ex_.add_market(spec.symbol);
    states_.push_back(State{&m, static_cast<double>(spec.start_px)});
  }
}

void Simulator::hello_event(bool snapshot, bool unused) {
  auto& b = snapshot ? sink_.begin_snapshot("hello") : sink_.begin("hello");
  EventSink::field(b, "engine", "liquibook");
  EventSink::field(b, "seed", cfg_.seed);
  EventSink::field(b, "depth_levels", static_cast<uint64_t>(kDepthLevels));
  b += ",\"symbols\":[";
  for (size_t i = 0; i < cfg_.symbols.size(); ++i) {
    if (i) b += ',';
    b += '"';
    b += cfg_.symbols[i].symbol;
    b += '"';
  }
  b += ']';
  EventSink::field(b, "run", run_);
  EventSink::field(b, "id_base", sink_.id_base());
  EventSink::field(b, "last_id", sink_.last_id());
  if (!limit_.source().empty()) EventSink::field(b, "source", limit_.source());
  if (unused) b += ",\"unused\":true";
  b += ",\"instruments\":[";
  for (size_t i = 0; i < cfg_.symbols.size(); ++i) {
    if (i) b += ',';
    append_json(b, instrument_for(cfg_.symbols[i].symbol));
  }
  b += ']';
}

void Simulator::write_snapshot(std::string& dst, bool unused) {
  hello_event(true, unused);
  sink_.end_to(dst);
  for (auto& st : states_) st.market->write_snapshot(dst);
}

template <class F>
void Simulator::act(Market& m, F action) {
  // One action uses at most one update ID, and one trade ID and one aggregate
  // trade ID per resting order.
  limit_.require(sink_.last_id(),
                 std::max<int64_t>(1, static_cast<int64_t>(m.resting_count())));
  action();
  limit_.refill(sink_.last_id());
}

void Simulator::seed_book(State& st) {
  // Lay down a few levels on each side so the book starts two-sided.
  std::uniform_int_distribution<int> qty(1, 20);
  Price mid = static_cast<Price>(std::llround(st.mid));
  for (int lvl = 1; lvl <= kDepthLevels; ++lvl) {
    for (bool buy : {true, false}) {
      Price px = buy ? mid - lvl : mid + lvl;
      if (px == 0) continue;
      auto order = std::make_shared<SimOrder>(
          ex_.next_order_id(), buy, px, qty(rng_) * kQtyStep, false);
      act(*st.market, [&] { st.market->submit(order); });
    }
  }
}

void Simulator::step(State& st) {
  std::uniform_real_distribution<double> u01(0.0, 1.0);

  // Random-walk the mid (in ticks), never below 1 + depth.
  std::normal_distribution<double> drift(0.0, 0.35);
  st.mid = std::max<double>(st.mid + drift(rng_), kDepthLevels + 2.0);

  double r = u01(rng_);
  if (r < cfg_.cancel_ratio && st.market->resting_count() > 0) {
    act(*st.market, [&] { st.market->cancel(st.market->random_resting(rng_)); });
    return;
  }

  bool buy = u01(rng_) < 0.5;
  std::uniform_int_distribution<int> lots(1, 20);
  Quantity q = static_cast<Quantity>(lots(rng_)) * kQtyStep;

  if (r < cfg_.cancel_ratio + cfg_.market_ratio) {
    // Market order: price 0, IOC so any unfilled remainder is cancelled.
    auto order = std::make_shared<SimOrder>(ex_.next_order_id(), buy, 0, q, true);
    act(*st.market, [&] { st.market->submit(order); });
    return;
  }

  // Limit order: mostly passive around the mid, occasionally crossing.
  std::geometric_distribution<int> offset(0.35);
  int off = offset(rng_) + 1 - (u01(rng_) < 0.15 ? cfg_.spread_ticks + 2 : 0);
  double px = buy ? st.mid - off : st.mid + off;
  Price p = static_cast<Price>(std::max<long long>(1, std::llround(px)));
  auto order = std::make_shared<SimOrder>(ex_.next_order_id(), buy, p, q, false);
  act(*st.market, [&] { st.market->submit(order); });
}

// Waits for the time of the next action, and keeps the feed visibly alive.
void Simulator::idle_until(SteadyTime deadline) {
  Output& out = sink_.output();
  while (!stopping_ && out.ok()) {
    auto beat = sink_.last_live() + kHeartbeat;
    out.wait_until(std::min(deadline, beat));  // flushes and services I/O
    auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return;
    if (now >= beat) {
      sink_.begin("heartbeat");
      sink_.end();
      limit_.refill(sink_.last_id());  // repeats an update that has failed
    }
  }
}

void Simulator::run(bool unused) {
  hello_event(false, unused);
  sink_.end();
  for (auto& st : states_) seed_book(st);
  Output& out = sink_.output();
  out.flush();

  using clock = std::chrono::steady_clock;
  const bool throttled = cfg_.rate > 0;
  const auto interval = throttled
      ? std::chrono::nanoseconds(static_cast<int64_t>(1e9 / cfg_.rate))
      : std::chrono::nanoseconds(0);
  auto next = clock::now();

  std::uniform_int_distribution<size_t> pick(0, states_.size() - 1);
  uint64_t actions = 0;
  while (!stopping_ && out.ok() &&
         (cfg_.max_actions == 0 || actions < cfg_.max_actions)) {
    step(states_[pick(rng_)]);
    ++actions;
    if (throttled) {
      next += interval;
      auto now = clock::now();
      if (now - next > std::chrono::seconds(1)) {
        next = now;  // fell far behind (e.g. blocked pipe); don't burst
      }
      idle_until(next);
    } else if ((actions & 0x3ff) == 0) {
      out.flush();
    }
  }
  out.flush();
}

}  // namespace liquiflow

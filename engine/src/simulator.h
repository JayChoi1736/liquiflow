#pragma once

#include "engine.h"

#include <cstdint>
#include <random>
#include <string>
#include <vector>

namespace liquiflow {

struct SymbolSpec {
  std::string symbol;
  Price start_px;  // initial mid, in ticks
};

struct SimConfig {
  std::vector<SymbolSpec> symbols;
  double rate = 200;        // order actions per second; <= 0 means unthrottled
  uint64_t max_actions = 0; // 0 = run forever
  uint64_t seed = 0;        // 0 = random seed
  int spread_ticks = 2;     // typical half-spread around the mid
  double cancel_ratio = 0.30;
  double market_ratio = 0.07;
};

// Generates synthetic order flow (limit / market / cancel) around a
// per-symbol random-walk mid price and feeds it into the Exchange.
class Simulator {
 public:
  Simulator(Exchange& ex, EventSink& sink, SimConfig cfg);

  // Runs until max_actions is reached or stop() is called.
  void run();
  void stop() { stopping_ = true; }

  // Appends hello plus every market's current depth/bbo as snapshot events;
  // used to bring a newly connected consumer up to date.
  void write_snapshot(std::string& dst);

 private:
  struct State {
    Market* market;
    double mid;  // in ticks
  };

  void step(State& st);
  void seed_book(State& st);
  void hello_event(bool snapshot);

  Exchange& ex_;
  EventSink& sink_;
  SimConfig cfg_;
  std::mt19937_64 rng_;
  std::vector<State> states_;
  volatile bool stopping_ = false;
};

}  // namespace liquiflow

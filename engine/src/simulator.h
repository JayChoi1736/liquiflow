#pragma once

#include "engine.h"
#include "id_file.h"
#include "instrument.h"

#include <chrono>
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
  // A live feed that has nothing to say sends a heartbeat this often.
  static constexpr std::chrono::milliseconds kHeartbeat{100};

  // `limit` bounds the IDs of the sink's events.
  Simulator(Exchange& ex, EventSink& sink, SimConfig cfg, IdLimit& limit);

  // Runs until max_actions is reached or stop() is called. `unused` says
  // that whoever reads the output directly is the first consumer ever.
  // Throws before an action that could pass the ID limit.
  void run(bool unused);
  void stop() { stopping_ = true; }

  // Appends hello plus every market's current depth, bbo and full book as
  // snapshot events; used to bring a newly connected consumer up to date.
  void write_snapshot(std::string& dst, bool unused);

 private:
  struct State {
    Market* market;
    double mid;  // in ticks
  };

  void step(State& st);
  void seed_book(State& st);
  // Runs one order action within the ID limit.
  template <class F>
  void act(Market& m, F action);
  void idle_until(SteadyTime deadline);
  void hello_event(bool snapshot, bool unused);

  Exchange& ex_;
  EventSink& sink_;
  SimConfig cfg_;
  IdLimit& limit_;
  const std::string run_;  // identifies this process
  std::mt19937_64 rng_;
  std::vector<State> states_;
  volatile bool stopping_ = false;
};

}  // namespace liquiflow

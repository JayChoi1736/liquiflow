#pragma once

#include <cstdint>
#include <string>

namespace liquiflow {

// Orders are multiples of this many quantity units; it is the published
// quantity step and minimum.
constexpr uint64_t kQtyStep = 10;

// What a symbol trades and how its integer ticks and units are to be read.
// One tick is 10^-px_dec of the quote asset, one unit 10^-qty_dec of the base.
struct Instrument {
  std::string symbol;  // as in the events, e.g. BTC-USD
  std::string base;    // BTC
  std::string quote;   // USDT; base + quote is the name of the spot API
  int px_dec = 2;
  int qty_dec = 3;
  uint64_t min_px = 1, px_step = 1;                // ticks
  uint64_t min_qty = kQtyStep, qty_step = kQtyStep;  // units
};

// Metadata of the demo symbols; any other symbol gets 2 price decimals and 3
// quantity decimals. The quote USD is published as USDT.
Instrument instrument_for(const std::string& symbol);

// Appends the instrument as a JSON object.
void append_json(std::string& b, const Instrument& i);

}  // namespace liquiflow

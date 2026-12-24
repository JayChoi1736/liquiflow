#include "instrument.h"

#include "event_sink.h"

namespace liquiflow {

Instrument instrument_for(const std::string& symbol) {
  Instrument i;
  i.symbol = symbol;
  auto dash = symbol.rfind('-');
  i.base = symbol.substr(0, dash);
  i.quote = dash == std::string::npos ? "USD" : symbol.substr(dash + 1);
  if (i.quote == "USD") i.quote = "USDT";
  if (symbol == "BTC-USD") i.qty_dec = 5;
  if (symbol == "ETH-USD") i.qty_dec = 4;
  return i;
}

void append_json(std::string& b, const Instrument& i) {
  b += "{\"sym\":";
  EventSink::quoted(b, i.symbol);
  EventSink::field(b, "base", i.base);
  EventSink::field(b, "quote", i.quote);
  EventSink::field(b, "px_dec", static_cast<int64_t>(i.px_dec));
  EventSink::field(b, "qty_dec", static_cast<int64_t>(i.qty_dec));
  EventSink::field(b, "min_px", i.min_px);
  EventSink::field(b, "px_step", i.px_step);
  EventSink::field(b, "min_qty", i.min_qty);
  EventSink::field(b, "qty_step", i.qty_step);
  b += '}';
}

}  // namespace liquiflow

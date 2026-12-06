#pragma once

#include <book/order.h>
#include <book/types.h>

#include <cstdint>
#include <memory>
#include <string>

namespace liquiflow {

using liquibook::book::Price;
using liquibook::book::Quantity;

// Order type handed to liquibook. Prices are integer ticks (e.g. cents);
// price 0 means a market order.
class SimOrder final : public liquibook::book::Order {
 public:
  SimOrder(uint64_t id, bool buy, Price price, Quantity qty, bool ioc)
      : id_(id), buy_(buy), price_(price), qty_(qty), ioc_(ioc) {}

  // liquibook::book::Order interface
  bool is_buy() const override { return buy_; }
  Price price() const override { return price_; }
  Quantity order_qty() const override { return qty_; }
  bool immediate_or_cancel() const override { return ioc_; }

  uint64_t id() const { return id_; }
  Quantity filled_qty() const { return filled_; }
  Quantity open_qty() const { return qty_ - filled_; }
  void add_fill(Quantity q) { filled_ += q; }

 private:
  uint64_t id_;
  bool buy_;
  Price price_;
  Quantity qty_;
  bool ioc_;
  Quantity filled_ = 0;
};

using OrderPtr = std::shared_ptr<SimOrder>;

}  // namespace liquiflow

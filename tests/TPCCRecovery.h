#pragma once

#include <cstdlib>
#include <string_view>

#include "benchmark/tpcc/Transaction.h"

namespace star::tpcc {

// A fixed write set exercises the production OCC and WAL paths at each fault
// point. Keep all buffers alive until the executor has finished committing.
template <class Transaction>
class RecoveryTransaction : public Test<Transaction> {
 public:
  RecoveryTransaction(size_t host, size_t partition, Database &db, const Context &context,
                      Random &random, Partitioner &partitioner)
      : Test<Transaction>(host, partition, db, context, random, partitioner),
        home(partition),
        // Release stock first. Host 1 can overwrite it before the delayed fence.
        supply(host == 0 && std::string_view(std::getenv("XTRA_FAULT")) == "mid_unlock"
                   ? 1
                   : partition) {}

  TransactionResult execute(size_t worker) override {
    const int32_t w = home + 1;
    sk = stock::key(supply + 1, 1);
    wk = warehouse::key(w);
    dk = district::key(w, 1);
    ck = customer::key(w, 1, 1);
    auto modify = [&](size_t table, size_t partition, auto &key, auto &value) {
      this->search_for_update(table, partition, key, value);
      this->update(table, partition, key, value);
    };
    modify(stock::tableID, supply, sk, sv);
    modify(warehouse::tableID, home, wk, wv);
    modify(district::tableID, home, dk, dv);
    modify(customer::tableID, home, ck, cv);
    if (this->execute_access_requests(worker)) {
      return TransactionResult::ABORT;
    }

    ++sv.S_ORDER_CNT;
    ++wv.W_YTD;
    ++dv.D_YTD;
    ++cv.C_PAYMENT_CNT;
    const int32_t id = dv.D_NEXT_O_ID++;
    nk = new_order::key(w, 1, id);
    ok = order::key(w, 1, id);
    lk = order_line::key(w, 1, id, 1);
    hk = history::key(w, 1, w, 1, 1, Time::now());
    ov.O_OL_CNT = 1;
    lv.OL_I_ID = sk.S_I_ID;
    lv.OL_SUPPLY_W_ID = sk.S_W_ID;
    hv.H_AMOUNT = 1;
    this->insert_row(new_order::tableID, home, nk, nv, true);
    this->insert_row(order::tableID, home, ok, ov, true);
    this->insert_row(order_line::tableID, home, lk, lv, true);
    this->insert_row(history::tableID, home, hk, hv, true);
    return this->execute_access_requests(worker) ? TransactionResult::ABORT
                                                : TransactionResult::READY_TO_COMMIT;
  }

 private:
  const size_t home, supply;
  stock::key sk;
  warehouse::key wk;
  district::key dk;
  customer::key ck;
  new_order::key nk;
  order::key ok;
  order_line::key lk;
  history::key hk;
  stock::value sv{};
  warehouse::value wv{};
  district::value dv{};
  customer::value cv{};
  new_order::value nv{};
  order::value ov{};
  order_line::value lv{};
  history::value hv{};
};

}  // namespace star::tpcc

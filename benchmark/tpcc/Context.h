//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include "core/Context.h"

namespace star {
namespace tpcc {

enum class TPCCWorkloadType { TEST,
                              NEW_ORDER_ONLY,
                              PAYMENT_ONLY,
                              MIXED,
                              FIRST_TWO };

class Context : public star::Context {
 public:
  TPCCWorkloadType workloadType = TPCCWorkloadType::NEW_ORDER_ONLY;

  Context get_single_partition_context() const {
    Context c = *this;
    c.newOrderCrossPartitionProbability = 0;
    c.paymentCrossPartitionProbability = 0;
    c.operation_replication = this->operation_replication;
    c.star_sync_in_single_master_phase = false;
    return c;
  }

  Context get_cross_partition_context() const {
    Context c = *this;
    c.newOrderCrossPartitionProbability = 100;
    c.paymentCrossPartitionProbability = 100;
    c.operation_replication = false;
    c.star_sync_in_single_master_phase = this->star_sync_in_single_master_phase;
    return c;
  }

  int newOrderCrossPartitionProbability = 10;  // out of 100
  int paymentCrossPartitionProbability = 15;   // out of 100

  // When true, each Order Line independently checks remote probability (TPC-C standard).
  // When false (default), only the first Order Line can access a remote warehouse.
  bool tpcc_standard_neworder = false;
};
}  // namespace tpcc
}  // namespace star

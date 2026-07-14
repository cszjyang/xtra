//
// Created by Yi Lu on 9/7/18.
//

#pragma once

#include <unordered_set>

#include "benchmark/smallbank/Workload.h"
#include "benchmark/tatp/Workload.h"
#include "benchmark/tpcc/Workload.h"
#include "benchmark/ycsb/Workload.h"
#include "core/Defs.h"
#include "core/Executor.h"
#include "core/Manager.h"
#include "core/group_commit/Executor.h"
#include "core/group_commit/Manager.h"
#include "protocol/SundialPasha/SundialPasha.h"
#include "protocol/SundialPasha/SundialPashaExecutor.h"
#include "protocol/TwoPLPasha/TwoPLPasha.h"
#include "protocol/TwoPLPasha/TwoPLPashaExecutor.h"
#include "protocol/XTRA/XTRA.h"
#include "protocol/XTRA/XTRAExecutor.h"

namespace star {

template <class Context>
class InferType {};

template <>
class InferType<star::tpcc::Context> {
 public:
  template <class Transaction>
  using WorkloadType = star::tpcc::Workload<Transaction>;
};

template <>
class InferType<star::ycsb::Context> {
 public:
  template <class Transaction>
  using WorkloadType = star::ycsb::Workload<Transaction>;
};

template <>
class InferType<star::smallbank::Context> {
 public:
  template <class Transaction>
  using WorkloadType = star::smallbank::Workload<Transaction>;
};

template <>
class InferType<star::tatp::Context> {
 public:
  template <class Transaction>
  using WorkloadType = star::tatp::Workload<Transaction>;
};

class WorkerFactory {
 public:
  template <class Database, class Context>
  static std::vector<std::shared_ptr<Worker>> create_workers(std::size_t host_id,
                                                             Database &db, const Context &context,
                                                             std::atomic<bool> &stop_flag) {
    std::unordered_set<std::string> protocols = {"TwoPLPasha", "SundialPasha", "XTRA"};
    CHECK(protocols.count(context.protocol) == 1);

    std::vector<std::shared_ptr<Worker>> workers;

    if (context.protocol == "TwoPLPasha") {
      // n worker + 1 manager
      using TransactionType = star::TwoPLPashaTransaction;
      using WorkloadType = typename InferType<Context>::template WorkloadType<TransactionType>;

      auto manager =
          std::make_shared<Manager>(host_id, context.worker_num, context, stop_flag);

      for (auto i = 0u; i < context.worker_num; i++) {
        workers.push_back(std::make_shared<TwoPLPashaExecutor<WorkloadType>>(
            host_id, i, db, context, manager->worker_status, manager->n_completed_workers,
            manager->n_started_workers));
      }

      workers.push_back(manager);
    } else if (context.protocol == "SundialPasha") {
      // n worker + 1 manager
      using TransactionType = star::SundialPashaTransaction;
      using WorkloadType = typename InferType<Context>::template WorkloadType<TransactionType>;

      auto manager =
          std::make_shared<Manager>(host_id, context.worker_num, context, stop_flag);

      for (auto i = 0u; i < context.worker_num; i++) {
        workers.push_back(std::make_shared<SundialPashaExecutor<WorkloadType>>(
            host_id, i, db, context, manager->worker_status, manager->n_completed_workers,
            manager->n_started_workers));
      }

      workers.push_back(manager);
    } else if (context.protocol == "XTRA") {
      // n worker + 1 manager
      using TransactionType = star::XTRATransaction;
      using WorkloadType = typename InferType<Context>::template WorkloadType<TransactionType>;

      auto manager =
          std::make_shared<Manager>(host_id, context.worker_num, context, stop_flag);

      for (auto i = 0u; i < context.worker_num; i++) {
        workers.push_back(std::make_shared<XTRAExecutor<WorkloadType>>(
            host_id, i, db, context, manager->worker_status, manager->n_completed_workers,
            manager->n_started_workers));
      }

      workers.push_back(manager);
    }

    return workers;
  }
};
}  // namespace star
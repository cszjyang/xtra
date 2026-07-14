//
// Created by Yi Lu on 7/22/18.
//

#pragma once

#include <glog/logging.h>

#include <atomic>

#include "common/Message.h"

namespace star {

class Worker {
 public:
  Worker(std::size_t host_id, std::size_t id) : host_id(host_id), id(id) {
    n_commit.store(0);
    n_abort_no_retry.store(0);
    n_abort_lock.store(0);
    n_abort_read_validation.store(0);
    n_local.store(0);
    n_si_in_serializable.store(0);
    n_network_size.store(0);
  }

  virtual ~Worker() = default;

  virtual void start() = 0;

  virtual void onExit() {}

  virtual void start_hstore_master() {}

  virtual void push_master_special_message(Message *message) {}

  virtual Message *pop_master_message() { return nullptr; }

  virtual void push_master_message(Message *message) {}

  virtual void push_message(Message *message) = 0;

  virtual void push_replica_message(Message *message) = 0;

  virtual Message *pop_message() = 0;

 public:
  std::size_t host_id;
  std::size_t id;
  std::atomic<uint64_t> n_commit, n_abort_no_retry, n_abort_lock, n_abort_read_validation, n_local,
      n_si_in_serializable, n_network_size;

  std::atomic<uint64_t> n_failed_write_lock{0}, n_failed_read_lock{0}, n_failed_no_cmd{0},
      n_failed_cmd_not_ready{0};

  std::atomic<uint64_t> last_window_persistence_latency{0};
  std::atomic<uint64_t> last_window_txn_latency{0};
  std::atomic<uint64_t> last_window_queued_lock_req_latency{0};
  std::atomic<uint64_t> last_window_lock_req_latency{0};
  std::atomic<uint64_t> last_window_active_txns{0};

  // Pasha statistics
  std::atomic<uint64_t> n_local_access{0}, n_local_cxl_access{0}, n_remote_access{0},
      n_remote_access_with_req{0};

  // Distributed transaction and perfect hit statistics
  // n_dist_txn: count of transactions that accessed remote partitions (distributed_transaction flag)
  // n_perfect_hit_txn: count of dist txns where all remote accesses hit the shared region
  std::atomic<uint64_t> n_dist_txn{0}, n_perfect_hit_txn{0};

  // Distributed transaction latency breakdown statistics (in microseconds)
  // total_dist_txn_latency: sum of all distributed transaction latencies
  // total_dist_txn_remote_work_time: sum of remote work time across all distributed transactions
  std::atomic<uint64_t> total_dist_txn_latency{0}, total_dist_txn_remote_work_time{0};

  // Final latency statistics (set in onExit for global aggregation)
  // Stored as microseconds * 1000 for precision (will divide by 1000.0 when outputting)
  // P50 and P99 for final (overall), distributed, and local transactions
  std::atomic<uint64_t> final_latency_50{0}, final_latency_99{0};
  std::atomic<uint64_t> final_dist_latency_50{0}, final_dist_latency_99{0};
  std::atomic<uint64_t> final_local_latency_50{0}, final_local_latency_99{0};
};

}  // namespace star

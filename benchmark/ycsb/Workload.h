//
// Created by Yi Lu on 7/25/18.
//

#pragma once

#include "benchmark/ycsb/Database.h"
#include "benchmark/ycsb/Random.h"
#include "benchmark/ycsb/Storage.h"
#include "benchmark/ycsb/Transaction.h"
#include "core/Partitioner.h"

namespace star {

namespace ycsb {

template <class Transaction>
class Workload {
 public:
  using TransactionType = Transaction;
  using DatabaseType = Database;
  using ContextType = Context;
  using RandomType = Random;
  using StorageType = Storage;

  Workload(std::size_t host_id, DatabaseType &db, RandomType &random,
           Partitioner &partitioner)
      : host_id(host_id), db(db), random(random), partitioner(partitioner) {}

  static uint64_t next_transaction_id(uint64_t host_id, uint64_t cluster_worker_id) {
    constexpr int host_id_offset = 40;
    constexpr int worker_id_offset = 32;
    static std::atomic<int64_t> tid_static{1};
    auto tid = tid_static.fetch_add(1);
    return (host_id << host_id_offset) | (cluster_worker_id << worker_id_offset) |
           tid;
  }

  std::unique_ptr<TransactionType> next_transaction(ContextType &context, std::size_t partition_id,
                                                    std::size_t worker_id) {
    int x = random.uniform_dist(1, 100);
    std::unique_ptr<TransactionType> p;

    auto random_seed = Time::now();

    random.set_seed(random_seed);
    if (context.workloadType == YCSBWorkloadType::MIXED) {
      if (x <= 80) {
        p = std::make_unique<Scan<Transaction>>(host_id, partition_id, db, context, random,
                                                partitioner);
      } else if (x <= 90) {
        p = std::make_unique<Insert<Transaction>>(host_id, partition_id, db, context, random,
                                                  partitioner);
      } else {
        p = std::make_unique<Delete<Transaction>>(host_id, partition_id, db, context, random,
                                                  partitioner);
      }
    } else if (context.workloadType == YCSBWorkloadType::RMW) {
      p = std::make_unique<ReadModifyWrite<Transaction>>(host_id, partition_id, db, context, random,
                                                         partitioner);
    } else if (context.workloadType == YCSBWorkloadType::SCAN) {
      p = std::make_unique<Scan<Transaction>>(host_id, partition_id, db, context, random,
                                              partitioner);
    } else if (context.workloadType == YCSBWorkloadType::INSERT) {
      p = std::make_unique<Insert<Transaction>>(host_id, partition_id, db, context, random,
                                                partitioner);
    } else if (context.workloadType == YCSBWorkloadType::DELETE) {
      p = std::make_unique<Delete<Transaction>>(host_id, partition_id, db, context, random,
                                                partitioner);
    } else {
      CHECK(0);
    }
    p->txn_random_seed_start = random_seed;
    p->transaction_id = next_transaction_id(host_id, worker_id);
    return p;
  }

  std::unique_ptr<TransactionType> deserialize_from_raw(ContextType &context,
                                                        const std::string &data) {
    Decoder decoder(data);
    uint64_t seed;
    std::size_t ith_replica;
    std::size_t partition_id;
    int32_t partition_count;
    int64_t transaction_id;
    uint64_t straggler_wait_time;

    decoder >> transaction_id >> straggler_wait_time >> ith_replica >> seed >> partition_id >>
        partition_count;
    RandomType random;
    random.set_seed(seed);

    std::unique_ptr<TransactionType> p = std::make_unique<ReadModifyWrite<Transaction>>(
        host_id, partition_id, db, context, random, partitioner, ith_replica);
    p->txn_random_seed_start = seed;
    (void)partition_count;
    p->transaction_id = transaction_id;
    p->straggler_wait_time = straggler_wait_time;
    p->deserialize_lock_status(decoder);
    return p;
  }

  // this function is co-designed with the TEST workload
  void perform_correctness_test(ContextType &context) {}

 private:
  std::size_t host_id;
  DatabaseType &db;
  RandomType &random;
  Partitioner &partitioner;
};

}  // namespace ycsb
}  // namespace star

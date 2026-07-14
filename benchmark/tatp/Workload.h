//
// Created by Yi Lu on 7/25/18.
//

#pragma once

#include "benchmark/tatp/Context.h"
#include "benchmark/tatp/Database.h"
#include "benchmark/tatp/Random.h"
#include "benchmark/tatp/Storage.h"
#include "benchmark/tatp/Transaction.h"

namespace star {

namespace tatp {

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

    static std::atomic<uint64_t> tid_cnt(0);
    long long transactionId = tid_cnt.fetch_add(1);
    auto random_seed = Time::now();

    std::string transactionType;
    random.set_seed(random_seed);
    if (context.workloadType == TATPWorkloadType::MIXED) {
      // Standard TATP transaction mix: 35/35/10/14/2/2/2
      if (x <= 35) {
        // GetSubscriberData: 35%
        p = std::make_unique<GetSubscriberData<Transaction>>(
            host_id, partition_id, db, context, random, partitioner);
      } else if (x <= 70) {
        // GetAccessData: 35%
        p = std::make_unique<GetAccessData<Transaction>>(
            host_id, partition_id, db, context, random, partitioner);
      } else if (x <= 80) {
        // GetNewDestination: 10%
        p = std::make_unique<GetNewDestination<Transaction>>(
            host_id, partition_id, db, context, random, partitioner);
      } else if (x <= 94) {
        // UpdateLocation: 14%
        p = std::make_unique<UpdateLocation<Transaction>>(
            host_id, partition_id, db, context, random, partitioner);
      } else if (x <= 96) {
        // UpdateSubscriberData: 2%
        p = std::make_unique<UpdateSubscriberData<Transaction>>(
            host_id, partition_id, db, context, random, partitioner);
      } else if (x <= 98) {
        // InsertCallForwarding: 2%
        p = std::make_unique<InsertCallForwarding<Transaction>>(
            host_id, partition_id, db, context, random, partitioner);
      } else {
        // DeleteCallForwarding: 2%
        p = std::make_unique<DeleteCallForwarding<Transaction>>(
            host_id, partition_id, db, context, random, partitioner);
      }
    } else {
      CHECK(0);
    }
    p->txn_random_seed_start = random_seed;
    p->transaction_id = next_transaction_id(host_id, worker_id);
    return p;
  }

  std::unique_ptr<TransactionType> deserialize_from_raw(ContextType &context,
                                                        const std::string &data) {
    CHECK(0);
  }

  // this function is co-designed with the TEST workload
  void perform_correctness_test(ContextType &context) {}

 private:
  std::size_t host_id;
  DatabaseType &db;
  RandomType &random;
  Partitioner &partitioner;
};

}  // namespace tatp
}  // namespace star

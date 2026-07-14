//
// Created by Yi Lu on 7/22/18.
//

#pragma once

#include "benchmark/ycsb/Database.h"
#include "benchmark/ycsb/Query.h"
#include "benchmark/ycsb/Schema.h"
#include "benchmark/ycsb/Storage.h"
#include "core/Defs.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "glog/logging.h"

namespace star {
namespace ycsb {
static thread_local std::vector<Storage *> storage_cache;

static inline Storage *get_storage() {
  if (storage_cache.empty()) {
    for (size_t i = 0; i < 10; ++i) {
      storage_cache.push_back(new Storage());
    }
  }
  Storage *last = storage_cache.back();
  storage_cache.pop_back();
  return last;
}

static inline void put_storage(Storage *s) {
  storage_cache.push_back(s);
}

template <class Transaction>
class ReadModifyWrite : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  static constexpr std::size_t keys_num = 10;

  ReadModifyWrite(std::size_t host_id, std::size_t partition_id, DatabaseType &db,
                  const ContextType &context, RandomType &random, Partitioner &partitioner,
                  std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeRMWQuery<keys_num>()(context, partition_id, random, partitioner)) {
    storage = get_storage();
  }

  virtual ~ReadModifyWrite() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return 0; }

  virtual int32_t get_partition(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });
    CHECK_GT(context.keysPerTransaction, 0);
    CHECK_LE(context.keysPerTransaction, keys_num);
    const std::size_t keys_per_transaction = context.keysPerTransaction;

    int ycsbTableID = ycsb::tableID;
    DCHECK(ycsbTableID < 1);
    for (std::size_t i = 0; i < keys_per_transaction; i++) {
      auto key = query.Y_KEY[i];
      storage->ycsb_keys[i].Y_KEY = key;
      if (query.UPDATE[i]) {
        this->search_for_update(ycsbTableID, context.getPartitionID(key), storage->ycsb_keys[i],
                                storage->ycsb_values[i]);
      } else {
        this->search_for_read(ycsbTableID, context.getPartitionID(key), storage->ycsb_keys[i],
                              storage->ycsb_values[i]);
      }
    }
    for (std::size_t i = 0; i < keys_per_transaction; i++) {
      auto key = query.Y_KEY[i];
      if (query.UPDATE[i]) {
        this->update(ycsbTableID, context.getPartitionID(key), storage->ycsb_keys[i],
                     storage->ycsb_values[i]);
      }
    }
    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      return TransactionResult::ABORT;
    }
    t_local_work.reset();

    for (std::size_t i = 0; i < keys_per_transaction; i++) {
      auto key = query.Y_KEY[i];
      if (query.UPDATE[i]) {
        if (this->execution_phase) {
          fillYcsbValue(storage->ycsb_values[i], random);
        }

        // this->update(ycsbTableID, context.getPartitionID(key),
        //              storage->ycsb_keys[i], storage->ycsb_values[i]);
      }
    }

    if (this->execution_phase && context.nop_prob > 0) {
      auto x = random.uniform_dist(1, 10000);
      if (x <= context.nop_prob) {
        for (auto i = 0u; i < context.n_nop; i++) {
          asm("nop");
        }
      }
    }

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeRMWQuery<keys_num>()(context, partition_id, random, this->partitioner);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  RMWQuery<keys_num> query;
};

template <class Transaction>
class Scan : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  static constexpr std::size_t scan_num = 2;

  Scan(std::size_t host_id, std::size_t partition_id, DatabaseType &db,
       const ContextType &context, RandomType &random, Partitioner &partitioner,
       std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeScanQuery<scan_num>()(context, partition_id, random, partitioner)) {
    storage = get_storage();
  }

  virtual ~Scan() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return 0; }

  virtual int32_t get_partition(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    uint64_t scan_len = query.scan_len;

    int ycsbTableID = ycsb::tableID;
    DCHECK(ycsbTableID < 1);
    for (auto i = 0u; i < scan_num; i++) {
      auto key = query.Y_KEY[i];
      storage->ycsb_scan_min_keys[i].Y_KEY = key;
      storage->ycsb_scan_max_keys[i].Y_KEY =
          INT32_MAX - 1;  // otherwise the max key placeholder will be included
      this->scan_for_read(ycsbTableID, context.getPartitionID(key), storage->ycsb_scan_min_keys[i],
                          storage->ycsb_scan_max_keys[i], scan_len, &storage->ycsb_scan_results[i]);
    }

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      return TransactionResult::ABORT_NORETRY;
    }
    t_local_work.reset();

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeScanQuery<scan_num>()(context, partition_id, random, this->partitioner);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  ScanQuery<scan_num> query;
};

// The Insert transaction scans a range and tries to fill the first hole by inserting the missing
// tuple
template <class Transaction>
class Insert : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  static constexpr std::size_t insert_num = 1;

  Insert(std::size_t host_id, std::size_t partition_id, DatabaseType &db,
         const ContextType &context, RandomType &random, Partitioner &partitioner,
         std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeInsertQuery<insert_num>()(context, partition_id, random, partitioner)) {
    storage = get_storage();
  }

  virtual ~Insert() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return 0; }

  virtual int32_t get_partition(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    uint64_t scan_len = query.scan_len;
    CHECK(insert_num == 1);
    CHECK(scan_len == 10);

    int ycsbTableID = ycsb::tableID;
    auto key = query.Y_KEY[0];
    storage->ycsb_scan_min_keys[0].Y_KEY = key;
    storage->ycsb_scan_max_keys[0].Y_KEY =
        INT32_MAX - 1;  // otherwise the max key placeholder will be included
    this->scan_for_insert(ycsbTableID, context.getPartitionID(key), storage->ycsb_scan_min_keys[0],
                          storage->ycsb_scan_max_keys[0], scan_len, &storage->ycsb_scan_results[0]);

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      return TransactionResult::ABORT_NORETRY;
    }
    t_local_work.reset();

    // try to find a hole
    bool hole_exist = false;

    // try to find a hole by searching through the scan results
    for (int i = 0; i < storage->ycsb_scan_results[0].size(); i++) {
      auto potential_key_to_insert = key + i;
      auto cur_key = *reinterpret_cast<ycsb::key *>(storage->ycsb_scan_results[0][i].key);
      if (potential_key_to_insert == cur_key.Y_KEY) {
        continue;
      } else {
        // found a hole!
        hole_exist = true;

        // insert the missing key
        storage->ycsb_keys[0].Y_KEY = potential_key_to_insert;
        CHECK(context.getPartitionID(storage->ycsb_keys[0].Y_KEY) == context.getPartitionID(key));

        // TODO: write new value

        // the next-key is always locked already - so we do not need to lock the next key
        this->insert_row(ycsbTableID, context.getPartitionID(storage->ycsb_keys[0].Y_KEY),
                         storage->ycsb_keys[0], storage->ycsb_values[0], false);
        break;
      }
    }

    // try to find a hole by looking at the holes in the tail
    if (hole_exist == false) {
      if (storage->ycsb_scan_results[0].size() < scan_len) {
        // found a hole!
        hole_exist = true;

        // insert the missing key
        auto potential_key_to_insert = key + storage->ycsb_scan_results[0].size();
        storage->ycsb_keys[0].Y_KEY = potential_key_to_insert;
        CHECK(context.getPartitionID(storage->ycsb_keys[0].Y_KEY) == context.getPartitionID(key));

        // TODO: write new value

        // the next-key is always locked already - so we do not need to lock the next key
        this->insert_row(ycsbTableID, context.getPartitionID(storage->ycsb_keys[0].Y_KEY),
                         storage->ycsb_keys[0], storage->ycsb_values[0], false);
      }
    }

    if (hole_exist == false) {
      // abort no retry
      return TransactionResult::ABORT_NORETRY;
    }

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      return TransactionResult::ABORT;
    }
    t_local_work.reset();

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeInsertQuery<insert_num>()(context, partition_id, random, this->partitioner);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  InsertQuery<insert_num> query;
};

// The Delete transaction scans a range and deletes the first tuple within that range
template <class Transaction>
class Delete : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  static constexpr std::size_t delete_num = 1;

  Delete(std::size_t host_id, std::size_t partition_id, DatabaseType &db,
         const ContextType &context, RandomType &random, Partitioner &partitioner,
         std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeDeleteQuery<delete_num>()(context, partition_id, random, partitioner)) {
    storage = get_storage();
  }

  virtual ~Delete() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return 0; }

  virtual int32_t get_partition(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    uint64_t scan_len = query.scan_len;
    CHECK(delete_num == 1);
    CHECK(scan_len == 1);

    int ycsbTableID = ycsb::tableID;
    auto key = query.Y_KEY[0];
    storage->ycsb_scan_min_keys[0].Y_KEY = key;
    storage->ycsb_scan_max_keys[0].Y_KEY =
        INT32_MAX - 1;  // otherwise the max key placeholder will be included
    this->scan_for_delete(ycsbTableID, context.getPartitionID(key), storage->ycsb_scan_min_keys[0],
                          storage->ycsb_scan_max_keys[0], scan_len, &storage->ycsb_scan_results[0]);

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      return TransactionResult::ABORT_NORETRY;
    }
    t_local_work.reset();

    if (storage->ycsb_scan_results[0].size() > 0) {
      CHECK(storage->ycsb_scan_results[0].size() == scan_len);
      // delete the first tuple
      auto first_tuple = storage->ycsb_scan_results[0][0];
      storage->ycsb_keys[0] = *reinterpret_cast<ycsb::key *>(first_tuple.key);
      CHECK(context.getPartitionID(storage->ycsb_keys[0].Y_KEY) == context.getPartitionID(key));
      this->delete_row(ycsbTableID, context.getPartitionID(storage->ycsb_keys[0].Y_KEY),
                       storage->ycsb_keys[0]);
    } else {
      // abort no retry
      return TransactionResult::ABORT_NORETRY;
    }

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      return TransactionResult::ABORT_NORETRY;
    }
    t_local_work.reset();

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeDeleteQuery<delete_num>()(context, partition_id, random, this->partitioner);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  DeleteQuery<delete_num> query;
};

}  // namespace ycsb

}  // namespace star

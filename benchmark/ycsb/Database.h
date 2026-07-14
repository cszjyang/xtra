//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

#include "benchmark/ycsb/Context.h"
#include "benchmark/ycsb/Random.h"
#include "benchmark/ycsb/Schema.h"
#include "common/CXLMemory.h"
#include "common/CXLTableHelpers.h"
#include "core/CXLTable.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/Pasha/MigrationManager.h"

namespace star {
namespace ycsb {
class Database {
 public:
  using MetaDataType = std::atomic<uint64_t>;
  using ContextType = Context;
  using RandomType = Random;

  std::size_t get_total_table_num() {
    std::size_t table_num = 0;
    for (int i = 0; i < tbl_vecs.size(); i++)
      table_num += tbl_vecs[i].size();
    return table_num;
  }

  std::size_t get_table_num_per_partition() { return 1; }

  ITable *find_table(std::size_t table_id, std::size_t partition_id) {
    DCHECK(table_id < tbl_vecs.size());
    DCHECK(partition_id < tbl_vecs[table_id].size());
    return tbl_vecs[table_id][partition_id];
  }

  template <class InitFunc>
  void initTables(const std::string &name, InitFunc initFunc, std::size_t partitionNum,
                  std::size_t threadsNum, Partitioner *partitioner) {
    std::vector<int> all_parts;

    for (auto i = 0u; i < partitionNum; i++) {
      if (partitioner == nullptr || partitioner->is_partition_replicated_on_me(i)) {
        all_parts.push_back(i);
      }
    }

    std::vector<std::thread> v;
    auto now = std::chrono::steady_clock::now();

    for (auto threadID = 0u; threadID < threadsNum; threadID++) {
      v.emplace_back([=]() {
        for (auto i = threadID; i < all_parts.size(); i += threadsNum) {
          auto partitionID = all_parts[i];
          initFunc(partitionID);
        }
      });
    }
    for (auto &t : v) {
      t.join();
    }
    LOG(INFO) << name << " with " << all_parts.size()
              << " partitions initialization finished in "
              << std::chrono::duration_cast<std::chrono::milliseconds>(
                     std::chrono::steady_clock::now() - now)
                     .count()
              << " milliseconds.";
  }

  void initialize(const Context &context) {
    std::size_t host_id = context.host_id;
    std::size_t partitionNum = context.partition_num;
    std::size_t threadsNum = context.worker_num;

    auto partitioner = PartitionerFactory::create_partitioner(context.partitioner, host_id,
                                                              context.host_num);

    LOG(INFO) << "creating hash tables for database, partitionNum = " << partitionNum;

    auto ycsb_table_id = ycsb::tableID;

    for (auto partitionID = 0u; partitionID < partitionNum; partitionID++) {
      benchmark::create_local_btree_table<
          Context, ycsb::key, ycsb::value,
          ycsb::KeyComparator, ycsb::ValueComparator>(
          context, ycsb_table_id, partitionID, tbl_ycsb_vec);
    }

    // there is 1 table in ycsb
    tbl_vecs.resize(1);

    auto tFunc = [](std::unique_ptr<ITable> &table) { return table.get(); };

    std::transform(tbl_ycsb_vec.begin(), tbl_ycsb_vec.end(), std::back_inserter(tbl_vecs[0]),
                   tFunc);

    using std::placeholders::_1;
    initTables(
        "ycsb", [&context, this](std::size_t partitionID) { ycsbInit(context, partitionID); },
        partitionNum, threadsNum, partitioner.get());
  }

  ~Database() {}

  std::vector<std::vector<CXLTableBase *>> &create_or_retrieve_cxl_tables(const Context &context) {
    std::size_t host_id = context.host_id;
    std::size_t partitionNum = context.partition_num;
    std::size_t table_num_per_partition = get_table_num_per_partition();
    std::size_t total_table_num = table_num_per_partition * partitionNum;

    cxl_tbl_vecs.resize(table_num_per_partition);

    if (host_id == 0) {
      // host 0 is responsible for creating the CXL tables
      // cxl_table_ptrs: a flat directory of shared pointers (offset_ptr) stored in
      // CXL shared memory. Other hosts will read this directory to reconstruct
      // their local cxl_tbl_vecs view.
      boost::interprocess::offset_ptr<void> *cxl_table_ptrs =
          reinterpret_cast<boost::interprocess::offset_ptr<void> *>(
              cxl_memory.cxlalloc_malloc_wrapper(
                  sizeof(boost::interprocess::offset_ptr<void>) * total_table_num,
                  CXLMemory::INDEX_ALLOCATION));

      auto ycsbTableID = ycsb::tableID;
      // Construct cxl_tbl_vecs[ycsbTableID] entries by creating per-partition CXL indexes
      // in shared memory and recording their pointers into cxl_table_ptrs
      // (see common/CXLTableHelpers.h for details).
      benchmark::create_cxl_btree_table<Context, ycsb::key, ycsb::KeyComparator>(
          context, cxl_memory, cxl_tbl_vecs[ycsbTableID],
          cxl_table_ptrs, ycsbTableID, partitionNum, sizeof(ycsb::value), "YCSB");

      // Publish the shared pointer directory so other hosts can retrieve it
      CXLMemory::commit_shared_data_initialization(CXLMemory::cxl_data_migration_root_index,
                                                   cxl_table_ptrs);
      LOG(INFO) << "YCSB initializes data migration metadata";
    } else {
      // other hosts wait and retrieve the CXL tables
      void *tmp = NULL;
      CXLMemory::wait_and_retrieve_cxl_shared_data(CXLMemory::cxl_data_migration_root_index, &tmp);
      // Retrieve the shared directory allocated by host 0
      boost::interprocess::offset_ptr<void> *cxl_table_ptrs =
          reinterpret_cast<boost::interprocess::offset_ptr<void> *>(tmp);

      auto ycsbTableID = ycsb::tableID;
      // Populate cxl_tbl_vecs[ycsbTableID] from the shared cxl_table_ptrs directory
      // by wrapping each partition's index pointer with a local CXLTableBase
      // (see common/CXLTableHelpers.h for details).
      benchmark::retrieve_cxl_btree_table<Context, ycsb::key, ycsb::KeyComparator>(
          context, cxl_tbl_vecs[ycsbTableID],
          cxl_table_ptrs, ycsbTableID, partitionNum, sizeof(ycsb::value), "YCSB");

      LOG(INFO) << "YCSB retrieves data migration metadata";
    }

    return cxl_tbl_vecs;
  }

  void move_all_tables_into_cxl(
      std::function<migration_result(ITable *, const void *, std::tuple<MetaDataType *, void *> &,
                                     bool)>
          move_in_func) {
    for (int i = 0; i < tbl_vecs.size(); i++) {
      for (int j = 0; j < tbl_vecs[i].size(); j++) {
        tbl_vecs[i][j]->move_all_into_cxl(move_in_func);
      }
    }
  }

  void move_non_part_tables_into_cxl(
      std::function<migration_result(ITable *, const void *, std::tuple<MetaDataType *, void *> &,
                                     bool)>
          move_in_func) {
    for (int i = 0; i < tbl_vecs.size(); i++) {
      for (int j = 0; j < tbl_vecs[i].size(); j++) {
        tbl_vecs[i][j]->move_all_into_cxl(move_in_func);
      }
    }
  }

  // Returns the number of records cleared per table type (indexed by table_id)
  std::vector<std::size_t> clear_local_tables() {
    std::vector<std::size_t> cleared_counts(cxl_tbl_vecs.size(), 0);

    // Only clear tables that have been migrated to CXL (present in cxl_tbl_vecs)
    for (int i = 0; i < cxl_tbl_vecs.size() && i < tbl_vecs.size(); i++) {
      // Check if this table type has CXL tables
      if (cxl_tbl_vecs[i].empty()) {
        continue;
      }

      for (int j = 0; j < cxl_tbl_vecs[i].size() && j < tbl_vecs[i].size(); j++) {
        // Only clear if the CXL table exists for this partition
        if (cxl_tbl_vecs[i][j] != nullptr) {
          cleared_counts[i] += tbl_vecs[i][j]->clear_local_data();
        }
      }
    }
    return cleared_counts;
  }

  // void move_non_part_tables_into_cxl(
  //     std::function<migration_result(ITable *, const void *, std::tuple<MetaDataType *, void *> &,
  //                                    bool)>
  //         move_in_func) {
  //   LOG(INFO) << "[Pre-migration] Starting to migrate non-partitioned tables to CXL";
  //   cxl_memory.print_stats();

  //   uint64_t total_migrated = 0;
  //   for (int i = 0; i < tbl_vecs.size(); i++) {
  //     for (int j = 0; j < tbl_vecs[i].size(); j++) {
  //       LOG(INFO) << "[Pre-migration] Migrating table " << i << " partition " << j;

  //       // Wrap the move_in_func to count migrations
  //       uint64_t partition_count = 0;
  //       auto counting_move_in_func = [&](ITable *table, const void *key,
  //                                        std::tuple<MetaDataType *, void *> &row,
  //                                        bool inc_ref) -> bool {
  //         partition_count++;
  //         total_migrated++;

  //         // Report every 100k rows
  //         if (partition_count % 100000 == 0) {
  //           LOG(INFO) << "[Pre-migration Progress] Table " << i << " Partition " << j
  //                     << ": migrated " << partition_count << " rows (total: " << total_migrated << ")";
  //           cxl_memory.print_stats();
  //         }

  //         return move_in_func(table, key, row, inc_ref) == migration_result::SUCCESS;
  //       };

  //       tbl_vecs[i][j]->move_all_into_cxl(counting_move_in_func);

  //       LOG(INFO) << "[Pre-migration Complete] Table " << i << " Partition " << j
  //                 << ": migrated " << partition_count << " rows";
  //       cxl_memory.print_stats();
  //     }
  //   }

  //   LOG(INFO) << "[Pre-migration] Finished migrating all non-partitioned tables. Total rows: "
  //             << total_migrated;
  //   cxl_memory.print_stats();
  // }

 private:
  void ycsbInit(const Context &context, std::size_t partitionID) {
    Random random;
    ITable *table = tbl_ycsb_vec[partitionID].get();

    std::size_t keysPerPartition = context.keysPerPartition;  // 5M keys per partition
    std::size_t partitionNum = context.partition_num;
    std::size_t totalKeys = keysPerPartition * partitionNum;

    if (context.strategy == PartitionStrategy::RANGE) {
      // use range partitioning

      for (auto i = partitionID * keysPerPartition; i < (partitionID + 1) * keysPerPartition; i++) {
        DCHECK(context.getPartitionID(i) == partitionID);

        ycsb::key key(i);
        ycsb::value value;
        fillYcsbValue(value, random);

        bool success = table->insert(&key, &value);
        CHECK(success == true);
      }

    } else {
      // use round-robin hash partitioning

      for (auto i = partitionID; i < totalKeys; i += partitionNum) {
        DCHECK(context.getPartitionID(i) == partitionID);

        ycsb::key key(i);
        ycsb::value value;
        fillYcsbValue(value, random);

        bool success = table->insert(&key, &value);
        CHECK(success == true);
      }
    }

    // insert a max key that represents the upper bound (for next-key locking)
    ycsb::key max_key;
    ycsb::value dummy_value;
    max_key.Y_KEY = INT32_MAX;
    bool success = table->insert(&max_key, &dummy_value);
    CHECK(success == true);
  }

 public:
  // for correctness test
  std::atomic<uint64_t> global_total_commit{0};

 private:
  static constexpr uint64_t cxl_hashtable_bkt_cnt = 50000;

  std::vector<std::vector<ITable *>> tbl_vecs;
  std::vector<std::unique_ptr<ITable>> tbl_ycsb_vec;

  // cxl_tbl_vecs: per-process runtime view of CXL tables, organized as
  // [tableID][partitionID] -> CXL index/table object. Built from cxl_table_ptrs
  // and used locally by the protocol/runtime.
  std::vector<std::vector<CXLTableBase *>> cxl_tbl_vecs;
};
}  // namespace ycsb
}  // namespace star

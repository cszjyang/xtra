//
// Common helper functions for CXL table creation and retrieval
// Used by all benchmarks (TPCC, YCSB, SmallBank, TATP)
//

#pragma once

#include <glog/logging.h>

#include <boost/interprocess/offset_ptr.hpp>
#include <vector>

#include "common/CCHashTable.h"
#include "common/CXLMemory.h"
#include "core/CXLTable.h"
#include "core/Table.h"

namespace star {
namespace benchmark {

// Helper function to create local B+Tree table (non-CXL) based on protocol
template <typename ContextType, typename KeyType, typename ValueType, typename KeyComparator,
          typename ValueComparator>
void create_local_btree_table(const ContextType &context, std::size_t table_id,
                              std::size_t partition_id,
                              std::vector<std::unique_ptr<ITable>> &table_vec) {
  if (context.protocol == "TwoPLPasha") {
    table_vec.push_back(
        std::make_unique<TableBTreeOLC<KeyType, ValueType, KeyComparator, ValueComparator,
                                       MetaInitFuncTwoPLPasha>>(table_id, partition_id));
  } else if (context.protocol == "SundialPasha") {
    table_vec.push_back(
        std::make_unique<TableBTreeOLC<KeyType, ValueType, KeyComparator, ValueComparator,
                                       MetaInitFuncSundialPasha>>(table_id, partition_id));
  } else if (context.protocol == "XTRA") {
    table_vec.push_back(
        std::make_unique<TableBTreeOLC<KeyType, ValueType, KeyComparator, ValueComparator,
                                       MetaInitFuncXTRA>>(table_id, partition_id));
  } else {
    CHECK(false);
  }
}

// Helper function to create local Hash table (non-CXL) based on protocol
template <std::size_t BucketCount, typename ContextType, typename KeyType, typename ValueType,
          typename KeyComparator, typename ValueComparator>
void create_local_hash_table(const ContextType &context, std::size_t table_id,
                             std::size_t partition_id,
                             std::vector<std::unique_ptr<ITable>> &table_vec) {
  if (context.protocol == "TwoPLPasha") {
    table_vec.push_back(
        std::make_unique<TableHashMap<BucketCount, KeyType, ValueType, KeyComparator, ValueComparator,
                                      MetaInitFuncTwoPLPasha>>(table_id, partition_id));
  } else if (context.protocol == "SundialPasha") {
    table_vec.push_back(
        std::make_unique<TableHashMap<BucketCount, KeyType, ValueType, KeyComparator, ValueComparator,
                                      MetaInitFuncSundialPasha>>(table_id, partition_id));
  } else if (context.protocol == "XTRA") {
    table_vec.push_back(
        std::make_unique<TableHashMap<BucketCount, KeyType, ValueType, KeyComparator, ValueComparator,
                                      MetaInitFuncXTRA>>(table_id, partition_id));
  } else {
    CHECK(false);
  }
}

// Helper function to create BTree tables based on protocol
template <typename ContextType, typename KeyType, typename KeyComparator>
void create_cxl_btree_table(
    const ContextType &context,
    CXLMemory &cxl_memory,
    std::vector<CXLTableBase *> &cxl_tbl_vec,
    boost::interprocess::offset_ptr<void> *cxl_table_ptrs,
    std::size_t tableID,
    std::size_t partitionNum,
    std::size_t value_size,
    const char *benchmark_name = nullptr) {
  // Build cxl_tbl_vecs entries for this logical table: one CXL index per partition.
  // For each partition i, we allocate/construct the CXL index in shared memory,
  // store its address in the flat cxl_table_ptrs directory at [tableID * partitionNum + i],
  // and create the process-local wrapper (CXLTableBase*) stored in cxl_tbl_vec[i].
  cxl_tbl_vec.resize(partitionNum);

  if (context.protocol == "XTRA") {
    using BTreeType = typename CXLTableBTreeOLC_HCCTable<KeyType, KeyComparator>::CXLBTree;
    using TableType = CXLTableBTreeOLC_HCCTable<KeyType, KeyComparator>;

    auto btree_tables = reinterpret_cast<BTreeType *>(
        cxl_memory.cxlalloc_malloc_wrapper(
            sizeof(BTreeType) * partitionNum,
            CXLMemory::INDEX_ALLOCATION));

    for (int i = 0; i < partitionNum; i++) {
      auto cxl_table = &btree_tables[i];
      new (cxl_table) BTreeType();
      cxl_table_ptrs[tableID * partitionNum + i] = reinterpret_cast<void *>(cxl_table);
      cxl_tbl_vec[i] = new TableType(cxl_table, tableID, i, sizeof(KeyType), value_size);
    }

    if (benchmark_name) {
      LOG(INFO) << benchmark_name
                << " using CXLTableBTreeOLC_HCCTable (btreeolc_cxl_hcctable) for protocol: "
                << context.protocol;
    }
  } else {
    using BTreeType = typename CXLTableBTreeOLC<KeyType, KeyComparator>::CXLBTree;
    using TableType = CXLTableBTreeOLC<KeyType, KeyComparator>;

    auto btree_tables = reinterpret_cast<BTreeType *>(
        cxl_memory.cxlalloc_malloc_wrapper(
            sizeof(BTreeType) * partitionNum,
            CXLMemory::INDEX_ALLOCATION));

    for (int i = 0; i < partitionNum; i++) {
      auto cxl_table = &btree_tables[i];
      new (cxl_table) BTreeType();
      cxl_table_ptrs[tableID * partitionNum + i] = reinterpret_cast<void *>(cxl_table);
      cxl_tbl_vec[i] = new TableType(cxl_table, tableID, i, sizeof(KeyType), value_size);
    }

    if (benchmark_name) {
      LOG(INFO) << benchmark_name
                << " using CXLTableBTreeOLC (btreeolc_cxl) for protocol: "
                << context.protocol;
    }
  }
}

// Helper function to retrieve BTree tables on non-host0 nodes
template <typename ContextType, typename KeyType, typename KeyComparator>
void retrieve_cxl_btree_table(
    const ContextType &context,
    std::vector<CXLTableBase *> &cxl_tbl_vec,
    boost::interprocess::offset_ptr<void> *cxl_table_ptrs,
    std::size_t tableID,
    std::size_t partitionNum,
    std::size_t value_size,
    const char *benchmark_name = nullptr) {
  // Populate cxl_tbl_vecs from the shared directory cxl_table_ptrs.
  // For each partition i, fetch the shared index pointer from
  // cxl_table_ptrs[tableID * partitionNum + i] and wrap it with a process-local
  // CXLTableBase implementation stored in cxl_tbl_vec[i].
  cxl_tbl_vec.resize(partitionNum);

  if (context.protocol == "XTRA") {
    using BTreeType = typename CXLTableBTreeOLC_HCCTable<KeyType, KeyComparator>::CXLBTree;
    using TableType = CXLTableBTreeOLC_HCCTable<KeyType, KeyComparator>;

    for (int i = 0; i < partitionNum; i++) {
      auto cxl_table = reinterpret_cast<BTreeType *>(
          cxl_table_ptrs[tableID * partitionNum + i].get());
      cxl_tbl_vec[i] = new TableType(cxl_table, tableID, i, sizeof(KeyType), value_size);
    }

    if (benchmark_name) {
      LOG(INFO) << benchmark_name
                << " using CXLTableBTreeOLC_HCCTable (btreeolc_cxl_hcctable) for protocol: "
                << context.protocol;
    }
  } else {
    using BTreeType = typename CXLTableBTreeOLC<KeyType, KeyComparator>::CXLBTree;
    using TableType = CXLTableBTreeOLC<KeyType, KeyComparator>;

    for (int i = 0; i < partitionNum; i++) {
      auto cxl_table = reinterpret_cast<BTreeType *>(
          cxl_table_ptrs[tableID * partitionNum + i].get());
      cxl_tbl_vec[i] = new TableType(cxl_table, tableID, i, sizeof(KeyType), value_size);
    }

    if (benchmark_name) {
      LOG(INFO) << benchmark_name
                << " using CXLTableBTreeOLC (btreeolc_cxl) for protocol: "
                << context.protocol;
    }
  }
}

// Helper function to create HashTable tables
template <typename KeyType>
void create_cxl_hashtable(
    CXLMemory &cxl_memory,
    std::vector<CXLTableBase *> &cxl_tbl_vec,
    boost::interprocess::offset_ptr<void> *cxl_table_ptrs,
    std::size_t tableID,
    std::size_t partitionNum,
    std::size_t cxl_hashtable_bkt_cnt,
    std::size_t value_size) {
  // Build cxl_tbl_vecs for hash tables similarly: allocate/construct shared index,
  // record the pointer in cxl_table_ptrs, and keep a local wrapper per partition.
  cxl_tbl_vec.resize(partitionNum);

  CCHashTable *hashtables = reinterpret_cast<CCHashTable *>(
      cxl_memory.cxlalloc_malloc_wrapper(
          sizeof(CCHashTable) * partitionNum,
          CXLMemory::INDEX_ALLOCATION));

  for (int i = 0; i < partitionNum; i++) {
    CCHashTable *cxl_table = &hashtables[i];
    new (cxl_table) CCHashTable(cxl_hashtable_bkt_cnt);
    cxl_table_ptrs[tableID * partitionNum + i] = reinterpret_cast<void *>(cxl_table);
    cxl_tbl_vec[i] = new CXLTableHashMap<KeyType>(cxl_table, tableID, i, sizeof(KeyType), value_size);
  }
}

// Helper function to retrieve HashTable tables on non-host0 nodes
template <typename KeyType>
void retrieve_cxl_hashtable(
    std::vector<CXLTableBase *> &cxl_tbl_vec,
    boost::interprocess::offset_ptr<void> *cxl_table_ptrs,
    std::size_t tableID,
    std::size_t partitionNum,
    std::size_t value_size) {
  // Retrieve hash table pointers from cxl_table_ptrs and wrap them locally.
  cxl_tbl_vec.resize(partitionNum);

  for (int i = 0; i < partitionNum; i++) {
    CCHashTable *cxl_table = reinterpret_cast<CCHashTable *>(
        cxl_table_ptrs[tableID * partitionNum + i].get());
    cxl_tbl_vec[i] = new CXLTableHashMap<KeyType>(cxl_table, tableID, i, sizeof(KeyType), value_size);
  }
}

}  // namespace benchmark
}  // namespace star

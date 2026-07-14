//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iomanip>
#include <sstream>
#include <thread>
#include <vector>

#include "benchmark/tatp/Context.h"
#include "benchmark/tatp/Random.h"
#include "benchmark/tatp/Schema.h"
#include "common/CXLMemory.h"
#include "common/CXLTableHelpers.h"
#include "core/CXLTable.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/Pasha/MigrationManager.h"

namespace star {
namespace tatp {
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

  std::size_t get_table_num_per_partition() { return 5; }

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
    LOG(INFO) << name << " initialization finished in "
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

    auto subscriber_table_id = tatp::subscriber::tableID;
    auto sec_subscriber_table_id = tatp::sec_subscriber::tableID;
    auto access_info_table_id = tatp::access_info::tableID;
    auto special_facility_table_id = tatp::special_facility::tableID;
    auto call_forwarding_table_id = tatp::call_forwarding::tableID;

    for (auto partitionID = 0u; partitionID < partitionNum; partitionID++) {
      // subscriber table
      benchmark::create_local_hash_table<
          997, Context, tatp::subscriber::key, tatp::subscriber::value,
          tatp::subscriber::KeyComparator, tatp::subscriber::ValueComparator>(
          context, subscriber_table_id, partitionID, tbl_subscriber_vec);

      // secondary subscriber table
      benchmark::create_local_hash_table<
          997, Context, tatp::sec_subscriber::key, tatp::sec_subscriber::value,
          tatp::sec_subscriber::KeyComparator, tatp::sec_subscriber::ValueComparator>(
          context, sec_subscriber_table_id, partitionID, tbl_sec_subscriber_vec);

      // access_info table
      benchmark::create_local_hash_table<
          997, Context, tatp::access_info::key, tatp::access_info::value,
          tatp::access_info::KeyComparator, tatp::access_info::ValueComparator>(
          context, access_info_table_id, partitionID, tbl_access_info_vec);

      // special_facility table
      benchmark::create_local_hash_table<
          997, Context, tatp::special_facility::key, tatp::special_facility::value,
          tatp::special_facility::KeyComparator, tatp::special_facility::ValueComparator>(
          context, special_facility_table_id, partitionID, tbl_special_facility_vec);

      // call_forwarding table
      benchmark::create_local_hash_table<
          997, Context, tatp::call_forwarding::key, tatp::call_forwarding::value,
          tatp::call_forwarding::KeyComparator, tatp::call_forwarding::ValueComparator>(
          context, call_forwarding_table_id, partitionID, tbl_call_forwarding_vec);
    }

    // there are 5 tables in TATP
    tbl_vecs.resize(get_table_num_per_partition());

    auto tFunc = [](std::unique_ptr<ITable> &table) { return table.get(); };

    std::transform(tbl_subscriber_vec.begin(), tbl_subscriber_vec.end(),
                   std::back_inserter(tbl_vecs[0]), tFunc);
    std::transform(tbl_sec_subscriber_vec.begin(), tbl_sec_subscriber_vec.end(),
                   std::back_inserter(tbl_vecs[1]), tFunc);
    std::transform(tbl_access_info_vec.begin(), tbl_access_info_vec.end(),
                   std::back_inserter(tbl_vecs[2]), tFunc);
    std::transform(tbl_special_facility_vec.begin(), tbl_special_facility_vec.end(),
                   std::back_inserter(tbl_vecs[3]), tFunc);
    std::transform(tbl_call_forwarding_vec.begin(), tbl_call_forwarding_vec.end(),
                   std::back_inserter(tbl_vecs[4]), tFunc);

    using std::placeholders::_1;
    initTables(
        "subscriber",
        [&context, this](std::size_t partitionID) { subscriberInit(context, partitionID); },
        partitionNum, threadsNum, partitioner.get());
    initTables(
        "sec_subscriber",
        [&context, this](std::size_t partitionID) { secSubscriberInit(context, partitionID); },
        partitionNum, threadsNum, partitioner.get());
    initTables(
        "access_info",
        [&context, this](std::size_t partitionID) { accessInfoInit(context, partitionID); },
        partitionNum, threadsNum, partitioner.get());
    initTables(
        "special_facility",
        [&context, this](std::size_t partitionID) { specialFacilityInit(context, partitionID); },
        partitionNum, threadsNum, partitioner.get());
    initTables(
        "call_forwarding",
        [&context, this](std::size_t partitionID) { callForwardingInit(context, partitionID); },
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
      boost::interprocess::offset_ptr<void> *cxl_table_ptrs =
          reinterpret_cast<boost::interprocess::offset_ptr<void> *>(
              cxl_memory.cxlalloc_malloc_wrapper(
                  sizeof(boost::interprocess::offset_ptr<void>) * total_table_num,
                  CXLMemory::INDEX_ALLOCATION));

      // subscriber
      auto subscriberTableID = subscriber::tableID;
      benchmark::create_cxl_hashtable<subscriber::key>(
          cxl_memory, cxl_tbl_vecs[subscriberTableID],
          cxl_table_ptrs, subscriberTableID, partitionNum, cxl_hashtable_bkt_cnt, sizeof(subscriber::value));

      // secondary subscriber
      auto secSubscriberTableID = sec_subscriber::tableID;
      benchmark::create_cxl_hashtable<sec_subscriber::key>(
          cxl_memory, cxl_tbl_vecs[secSubscriberTableID],
          cxl_table_ptrs, secSubscriberTableID, partitionNum, cxl_hashtable_bkt_cnt, sizeof(sec_subscriber::value));

      // access_info
      auto accessInfoTableID = access_info::tableID;
      benchmark::create_cxl_hashtable<access_info::key>(
          cxl_memory, cxl_tbl_vecs[accessInfoTableID],
          cxl_table_ptrs, accessInfoTableID, partitionNum, cxl_hashtable_bkt_cnt, sizeof(access_info::value));

      // special_facility
      auto specialFacilityTableID = special_facility::tableID;
      benchmark::create_cxl_hashtable<special_facility::key>(
          cxl_memory, cxl_tbl_vecs[specialFacilityTableID],
          cxl_table_ptrs, specialFacilityTableID, partitionNum, cxl_hashtable_bkt_cnt, sizeof(special_facility::value));

      // call_forwarding
      auto callForwardingTableID = call_forwarding::tableID;
      benchmark::create_cxl_hashtable<call_forwarding::key>(
          cxl_memory, cxl_tbl_vecs[callForwardingTableID],
          cxl_table_ptrs, callForwardingTableID, partitionNum, cxl_hashtable_bkt_cnt, sizeof(call_forwarding::value));

      CXLMemory::commit_shared_data_initialization(CXLMemory::cxl_data_migration_root_index,
                                                   cxl_table_ptrs);
      LOG(INFO) << "TATP initializes data migration metadata";
    } else {
      // other hosts wait and retrieve the CXL tables
      void *tmp = NULL;
      CXLMemory::wait_and_retrieve_cxl_shared_data(CXLMemory::cxl_data_migration_root_index, &tmp);
      boost::interprocess::offset_ptr<void> *cxl_table_ptrs =
          reinterpret_cast<boost::interprocess::offset_ptr<void> *>(tmp);

      // subscriber
      auto subscriberTableID = subscriber::tableID;
      benchmark::retrieve_cxl_hashtable<subscriber::key>(
          cxl_tbl_vecs[subscriberTableID],
          cxl_table_ptrs, subscriberTableID, partitionNum, sizeof(subscriber::value));

      // secondary subscriber
      auto secSubscriberTableID = sec_subscriber::tableID;
      benchmark::retrieve_cxl_hashtable<sec_subscriber::key>(
          cxl_tbl_vecs[secSubscriberTableID],
          cxl_table_ptrs, secSubscriberTableID, partitionNum, sizeof(sec_subscriber::value));

      // access_info
      auto accessInfoTableID = access_info::tableID;
      benchmark::retrieve_cxl_hashtable<access_info::key>(
          cxl_tbl_vecs[accessInfoTableID],
          cxl_table_ptrs, accessInfoTableID, partitionNum, sizeof(access_info::value));

      // special_facility
      auto specialFacilityTableID = special_facility::tableID;
      benchmark::retrieve_cxl_hashtable<special_facility::key>(
          cxl_tbl_vecs[specialFacilityTableID],
          cxl_table_ptrs, specialFacilityTableID, partitionNum, sizeof(special_facility::value));

      // call_forwarding
      auto callForwardingTableID = call_forwarding::tableID;
      benchmark::retrieve_cxl_hashtable<call_forwarding::key>(
          cxl_tbl_vecs[callForwardingTableID],
          cxl_table_ptrs, callForwardingTableID, partitionNum, sizeof(call_forwarding::value));

      LOG(INFO) << "TATP retrieves data migration metadata";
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

 private:
  void subscriberInit(const Context &context, std::size_t partitionID) {
    Random random;
    ITable *table = tbl_subscriber_vec[partitionID].get();

    std::size_t numSubScriberPerPartition = context.numSubScriberPerPartition;
    std::size_t partitionNum = context.partition_num;

    for (auto i = partitionID * numSubScriberPerPartition;
         i < (partitionID + 1) * numSubScriberPerPartition; i++) {
      DCHECK(context.getPartitionID(i) == partitionID);

      subscriber::key key(i);
      subscriber::value value;

      std::stringstream sub_nbr;
      sub_nbr << std::setw(15) << std::setfill('0') << i;
      value.SUB_NBR.assign(sub_nbr.str());

      value.BITS.assign(random.a_string(SUBSCRIBER_BITS_SIZE, SUBSCRIBER_BITS_SIZE));
      value.HEXES.assign(random.a_string(SUBSCRIBER_HEXES_SIZE, SUBSCRIBER_HEXES_SIZE));
      value.BYTES.assign(random.a_string(SUBSCRIBER_BYTES_SIZE, SUBSCRIBER_BYTES_SIZE));
      value.MSC_LOCATION = random.uniform_dist(0, UINT32_MAX);
      value.VLR_LOCATION = random.uniform_dist(0, UINT32_MAX);

      bool success = table->insert(&key, &value);
      CHECK(success == true);
    }

    // insert a max key that represents the upper bound (for next-key locking)
    subscriber::key max_key(UINT32_MAX);
    subscriber::value dummy_value;
    bool success = table->insert(&max_key, &dummy_value);
    CHECK(success == true);
  }

  void secSubscriberInit(const Context &context, std::size_t partitionID) {
    Random random;
    ITable *table = tbl_sec_subscriber_vec[partitionID].get();

    std::size_t numSubScriberPerPartition = context.numSubScriberPerPartition;
    std::size_t partitionNum = context.partition_num;

    for (auto i = partitionID * numSubScriberPerPartition;
         i < (partitionID + 1) * numSubScriberPerPartition; i++) {
      DCHECK(context.getPartitionID(i) == partitionID);

      sec_subscriber::key key;

      std::stringstream sub_nbr;
      sub_nbr << std::setw(15) << std::setfill('0') << i;
      key.SUB_NBR.assign(sub_nbr.str());

      sec_subscriber::value value;
      value.S_ID = i;

      bool success = table->insert(&key, &value);
      CHECK(success == true);
    }

    // secondary subscriber does not need a max key
    // // insert a max key that represents the upper bound (for next-key locking)
    // sec_subscriber::key max_key;

    // std::stringstream max_sub_nbr;
    // max_sub_nbr << std::setw(15) << std::setfill('0') << UINT32_MAX;
    // max_key.SUB_NBR.assign(max_sub_nbr.str());

    // sec_subscriber::value dummy_value;
    // bool success = table->insert(&max_key, &dummy_value);
    // CHECK(success == true);
  }

  void accessInfoInit(const Context &context, std::size_t partitionID) {
    Random random;
    ITable *table = tbl_access_info_vec[partitionID].get();

    std::size_t numSubScriberPerPartition = context.numSubScriberPerPartition;
    std::size_t partitionNum = context.partition_num;

    for (auto i = partitionID * numSubScriberPerPartition;
         i < (partitionID + 1) * numSubScriberPerPartition; i++) {
      DCHECK(context.getPartitionID(i) == partitionID);

      // uint64_t record_num = random.uniform_dist(1, 4);
      uint64_t record_num = 4;  // FIXME: TATP may fail a search, but our system currently does not
                                // support failed search
      std::vector<uint8_t> used_ai_types;
      for (auto j = 0; j < record_num; j++) {
        access_info::key key;
        key.S_ID = i;

        uint64_t unique_ai_type = 0;
        while (true) {
          unique_ai_type = random.uniform_dist(1, 4);
          bool used = false;
          for (auto k = 0; k < used_ai_types.size(); k++) {
            if (unique_ai_type == used_ai_types[k]) {
              used = true;
            }
          }
          if (used == false) {
            used_ai_types.push_back(unique_ai_type);
            key.AI_TYPE = unique_ai_type;
            break;
          }
        }

        access_info::value value;
        value.DATA_1 = random.uniform_dist(0, 255);
        value.DATA_2 = random.uniform_dist(0, 255);
        value.DATA_3.assign(random.a_string(ACCESS_INFO_DATA_3_SIZE, ACCESS_INFO_DATA_3_SIZE));
        value.DATA_4.assign(random.a_string(ACCESS_INFO_DATA_4_SIZE, ACCESS_INFO_DATA_4_SIZE));

        bool success = table->insert(&key, &value);
        CHECK(success == true);
      }
    }

    // insert a max key that represents the upper bound (for next-key locking)
    access_info::key max_key(UINT32_MAX, UINT8_MAX);
    access_info::value dummy_value;
    bool success = table->insert(&max_key, &dummy_value);
    CHECK(success == true);
  }

  void specialFacilityInit(const Context &context, std::size_t partitionID) {
    Random random;
    ITable *table = tbl_special_facility_vec[partitionID].get();

    std::size_t numSubScriberPerPartition = context.numSubScriberPerPartition;
    std::size_t partitionNum = context.partition_num;

    for (auto i = partitionID * numSubScriberPerPartition;
         i < (partitionID + 1) * numSubScriberPerPartition; i++) {
      DCHECK(context.getPartitionID(i) == partitionID);

      // Each subscriber has 1-4 special facility records (using 4 for consistency)
      uint64_t record_num = 4;
      std::vector<uint8_t> used_sf_types;
      for (auto j = 0u; j < record_num; j++) {
        special_facility::key key;
        key.S_ID = i;

        uint64_t unique_sf_type = 0;
        while (true) {
          unique_sf_type = random.uniform_dist(1, 4);
          bool used = false;
          for (auto k = 0u; k < used_sf_types.size(); k++) {
            if (unique_sf_type == used_sf_types[k]) {
              used = true;
            }
          }
          if (used == false) {
            used_sf_types.push_back(unique_sf_type);
            key.SF_TYPE = unique_sf_type;
            break;
          }
        }

        special_facility::value value;
        // is_active: 85% chance of being active
        value.IS_ACTIVE = (random.uniform_dist(1, 100) <= 85) ? 1 : 0;
        value.ERROR_CNTRL = random.uniform_dist(0, 255);
        value.DATA_A = random.uniform_dist(0, 255);
        value.DATA_B.assign(random.a_string(SPECIAL_FACILITY_DATA_B_SIZE, SPECIAL_FACILITY_DATA_B_SIZE));

        bool success = table->insert(&key, &value);
        CHECK(success == true);
      }
    }

    // insert a max key that represents the upper bound (for next-key locking)
    special_facility::key max_key(UINT32_MAX, UINT8_MAX);
    special_facility::value dummy_value;
    bool success = table->insert(&max_key, &dummy_value);
    CHECK(success == true);
  }

  void callForwardingInit(const Context &context, std::size_t partitionID) {
    Random random;
    ITable *cf_table = tbl_call_forwarding_vec[partitionID].get();
    ITable *sf_table = tbl_special_facility_vec[partitionID].get();

    std::size_t numSubScriberPerPartition = context.numSubScriberPerPartition;
    std::size_t partitionNum = context.partition_num;

    for (auto i = partitionID * numSubScriberPerPartition;
         i < (partitionID + 1) * numSubScriberPerPartition; i++) {
      DCHECK(context.getPartitionID(i) == partitionID);

      // For each subscriber, iterate through SF types 1-4
      for (uint8_t sf_type = 1; sf_type <= 4; sf_type++) {
        // 0-3 call forwarding records per special facility
        // FIXME: Using fixed 3 records to avoid failed search (system does not support it)
        // uint64_t cf_count = random.uniform_dist(0, 3);
        uint64_t cf_count = 3;
        std::vector<uint8_t> used_start_times;

        for (auto j = 0u; j < cf_count; j++) {
          call_forwarding::key key;
          key.S_ID = i;
          key.SF_TYPE = sf_type;

          // Generate unique start_time (0, 8, or 16)
          uint8_t unique_start_time = 0;
          while (true) {
            unique_start_time = random.uniform_dist(0, 2) * 8;  // 0, 8, or 16
            bool used = false;
            for (auto k = 0u; k < used_start_times.size(); k++) {
              if (unique_start_time == used_start_times[k]) {
                used = true;
              }
            }
            if (used == false) {
              used_start_times.push_back(unique_start_time);
              key.START_TIME = unique_start_time;
              break;
            }
          }

          call_forwarding::value value;
          value.END_TIME = key.START_TIME + random.uniform_dist(1, 8);
          std::stringstream numberx;
          numberx << std::setw(15) << std::setfill('0') << random.uniform_dist(0, 999999999);
          value.NUMBERX.assign(numberx.str());

          bool success = cf_table->insert(&key, &value);
          CHECK(success == true);
        }
      }
    }

    // insert a max key that represents the upper bound (for next-key locking)
    call_forwarding::key max_key(UINT32_MAX, UINT8_MAX, UINT8_MAX);
    call_forwarding::value dummy_value;
    bool success = cf_table->insert(&max_key, &dummy_value);
    CHECK(success == true);
  }

 public:
  // for correctness test
  std::atomic<uint64_t> global_total_commit{0};

 private:
  static constexpr uint64_t cxl_hashtable_bkt_cnt = 500000;

  std::vector<std::vector<ITable *>> tbl_vecs;
  std::vector<std::unique_ptr<ITable>> tbl_subscriber_vec;
  std::vector<std::unique_ptr<ITable>> tbl_sec_subscriber_vec;
  std::vector<std::unique_ptr<ITable>> tbl_access_info_vec;
  std::vector<std::unique_ptr<ITable>> tbl_special_facility_vec;
  std::vector<std::unique_ptr<ITable>> tbl_call_forwarding_vec;

  std::vector<std::vector<CXLTableBase *>> cxl_tbl_vecs;
};
}  // namespace tatp
}  // namespace star

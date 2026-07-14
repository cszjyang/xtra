//
// Created by Yi Lu on 9/11/18.
//

#pragma once

#include <glog/logging.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/Operation.h"
#include "common/WALLogger.h"
#include "core/Defs.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/XTRA/XTRARWKey.h"

namespace star {

// Leaf node version info for OCC phantom detection
struct LeafNodeVersion {
  uintptr_t leaf_ptr_tagged;  // Pointer with CXL flag in LSB (0 = local, 1 = CXL)
  uint64_t version;           // Version at the time of scan

  static constexpr uintptr_t kCXLTag = 1;
  static constexpr uintptr_t kTagMask = 1;

  LeafNodeVersion(void *ptr = nullptr, uint64_t ver = 0, bool cxl = true)
      : leaf_ptr_tagged(tag_ptr(ptr, cxl)), version(ver) {}

  void *leaf_ptr() const { return reinterpret_cast<void *>(leaf_ptr_tagged & ~kTagMask); }
  bool is_cxl() const { return (leaf_ptr_tagged & kTagMask) != 0; }

 private:
  static uintptr_t tag_ptr(void *ptr, bool cxl) {
    uintptr_t v = reinterpret_cast<uintptr_t>(ptr);
    DCHECK((v & kTagMask) == 0);
    return cxl ? (v | kCXLTag) : v;
  }
};

class XTRATransaction {
 public:
  enum class AbortReason : uint8_t {
    NULL_KEY = 0,
    INVALID_TABLE,
    SEARCH_MISS,
    OCC_READ_FAIL,
    SCAN_KEY_LT_MIN,
    SCAN_OCC_READ_FAIL,
    READSET_VALIDATE_FAIL,
    LEAF_VALIDATE_FAIL,
    SCAN_TUPLE_VALIDATE_FAIL,
    WRITE_LOCK_FAIL,
    INSERT_FAIL,
    REASON_COUNT
  };

  static constexpr std::size_t kAbortReasonCount =
      static_cast<std::size_t>(AbortReason::REASON_COUNT);

  inline static constexpr const char *kAbortReasonNames[] = {
      "NULL_KEY",
      "INVALID_TABLE",
      "SEARCH_MISS",
      "OCC_READ_FAIL",
      "SCAN_KEY_LT_MIN",
      "SCAN_OCC_READ_FAIL",
      "READSET_VALIDATE_FAIL",
      "LEAF_VALIDATE_FAIL",
      "SCAN_TUPLE_VALIDATE_FAIL",
      "WRITE_LOCK_FAIL",
      "INSERT_FAIL",
  };

  static_assert(kAbortReasonCount ==
                    (sizeof(kAbortReasonNames) / sizeof(kAbortReasonNames[0])),
                "Abort reason name count mismatch");

  static constexpr uint64_t abort_reason_to_mask(AbortReason reason) {
    return 1ull << static_cast<uint64_t>(reason);
  }

  static std::string abort_reason_to_string(uint64_t mask) {
    if (mask == 0) {
      return "NONE";
    }
    std::string out;
    while (mask != 0) {
      const uint64_t idx = static_cast<uint64_t>(__builtin_ctzll(mask));
      if (!out.empty()) {
        out.push_back('|');
      }
      if (idx < kAbortReasonCount) {
        out.append(kAbortReasonNames[idx]);
      } else {
        out.append("UNKNOWN");
      }
      mask &= (mask - 1);
    }
    return out;
  }
  using MetaDataType = std::atomic<uint64_t>;

  XTRATransaction(std::size_t host_id, std::size_t partition_id,
                  Partitioner &partitioner, std::size_t ith_replica)
      : host_id(host_id),
        partition_id(partition_id),
        startTime(std::chrono::steady_clock::now()),
        partitioner(partitioner),
        ith_replica(ith_replica) {
    reset();
  }

  virtual ~XTRATransaction() = default;

  void set_logger(WALLogger *logger) { this->logger = logger; }

  WALLogger *get_logger() { return this->logger; }

  std::size_t commit_unlock_time_us = 0;
  std::size_t commit_work_time_us = 0;
  std::size_t commit_write_back_time_us = 0;
  std::size_t remote_work_time_us = 0;
  std::size_t local_work_time_us = 0;
  std::size_t stall_time_us =
      0;  // Waiting for locks (partition-level or row-level) due to conflicts

  std::size_t commit_prepare_time_us = 0;
  std::size_t commit_persistence_time_us = 0;
  std::size_t commit_replication_time_us = 0;

  // pendingResponses blocking statistics
  std::size_t pending_response_rounds = 0;  // Number of times blocked by pendingResponses
  std::size_t total_pending_responses = 0;  // Total pendingResponses across all rounds
  virtual void record_commit_replication_time(uint64_t us) { commit_replication_time_us += us; }

  virtual size_t get_commit_replication_time() { return commit_replication_time_us; }
  virtual void record_commit_persistence_time(uint64_t us) { commit_persistence_time_us += us; }

  virtual size_t get_commit_persistence_time() { return commit_persistence_time_us; }

  virtual void record_commit_prepare_time(uint64_t us) { commit_prepare_time_us += us; }

  virtual size_t get_commit_prepare_time() { return commit_prepare_time_us; }

  virtual void record_remote_work_time(uint64_t us) { remote_work_time_us += us; }

  virtual size_t get_remote_work_time() { return remote_work_time_us; }

  virtual void record_local_work_time(uint64_t us) { local_work_time_us += us; }

  virtual size_t get_local_work_time() { return local_work_time_us; }

  virtual void record_commit_work_time(uint64_t us) { commit_work_time_us += us; }

  virtual size_t get_commit_work_time() { return commit_work_time_us; }

  virtual void record_commit_write_back_time(uint64_t us) { commit_write_back_time_us += us; }

  virtual size_t get_commit_write_back_time() { return commit_write_back_time_us; }

  virtual void record_commit_unlock_time(uint64_t us) { commit_unlock_time_us += us; }

  virtual size_t get_commit_unlock_time() { return commit_unlock_time_us; }

  virtual void set_stall_time(uint64_t us) { stall_time_us = us; }

  virtual size_t get_stall_time() { return stall_time_us; }

  // Perfect hit is not tracked for XTRA, always returns false
  virtual bool is_perfect_hit() { return false; }

  virtual size_t get_pending_response_rounds() { return pending_response_rounds; }

  virtual size_t get_total_pending_responses() { return total_pending_responses; }

  virtual void deserialize_lock_status(Decoder &dec) {}

  virtual void serialize_lock_status(Encoder &enc) {}

  virtual int32_t get_partition_count() = 0;

  virtual int32_t get_partition(int i) = 0;

  virtual int32_t get_partition_granule_count(int i) = 0;

  virtual int32_t get_granule(int partition_id, int j) = 0;

  virtual bool is_single_partition() = 0;

  virtual const std::string serialize(std::size_t ith_replica = 0) = 0;

  virtual ITable *getTable(size_t tableId, size_t partitionId) {
    return get_table(tableId, partitionId);
  }

  void reset() {
    pendingResponses = 0;
    network_size = 0;
    commit_phase_request_size = 0;
    abort_lock = false;
    abort_read_validation = false;
    abort_insert = false;
    abort_delete = false;
    local_validated = false;
    si_in_serializable = false;
    distributed_transaction = false;
    execution_phase = true;
    operation.clear();
    readSet.clear();
    writeSet.clear();
    scanSet.clear();
    insertSet.clear();
    deleteSet.clear();
    leafNodeVersions.clear();
    abort_reason_mask = 0;
    abort_reason_table_id = 0;
    abort_reason_partition_id = 0;
  }

  void set_abort_reason(AbortReason reason, uint64_t table_id, uint64_t partition_id) {
    const uint64_t reason_mask = abort_reason_to_mask(reason);
    abort_reason_mask |= reason_mask;
    if (abort_reason_mask == reason_mask) {
      abort_reason_table_id = table_id;
      abort_reason_partition_id = partition_id;
    }
  }

  uint64_t get_abort_reason_mask() const { return abort_reason_mask; }
  uint64_t get_abort_reason_table_id() const { return abort_reason_table_id; }
  uint64_t get_abort_reason_partition_id() const { return abort_reason_partition_id; }

  bool should_abort() {
    return abort_lock || abort_read_validation || abort_insert || abort_delete;
  }

  virtual TransactionResult execute(std::size_t worker_id) = 0;

  virtual void reset_query() = 0;

  template <class KeyType, class ValueType>
  void search_local_index(std::size_t table_id, std::size_t partition_id, const KeyType &key,
                          ValueType &value, bool readonly, std::size_t granule_id = 0) {
    XTRARWKey readKey;

    readKey.set_table_id(table_id);
    readKey.set_partition_id(partition_id);

    readKey.set_key(&key);
    readKey.set_value(&value);

    readKey.set_local_index_read_bit();
    readKey.set_read_lock_request_bit();

    add_to_read_set(readKey);
  }

  template <class KeyType, class ValueType>
  void search_for_read(std::size_t table_id, std::size_t partition_id, const KeyType &key,
                       ValueType &value, std::size_t granule_id = 0) {
    XTRARWKey readKey;

    readKey.set_table_id(table_id);
    readKey.set_partition_id(partition_id);

    readKey.set_key(&key);
    readKey.set_value(&value);

    readKey.set_read_lock_request_bit();

    add_to_read_set(readKey);
  }

  template <class KeyType, class ValueType>
  void search_for_update(std::size_t table_id, std::size_t partition_id, const KeyType &key,
                         ValueType &value, std::size_t granule_id = 0) {
    XTRARWKey readKey;

    readKey.set_table_id(table_id);
    readKey.set_partition_id(partition_id);

    readKey.set_key(&key);
    readKey.set_value(&value);

    readKey.set_write_lock_request_bit();

    add_to_read_set(readKey);
  }

  template <class KeyType, class ValueType>
  void update(std::size_t table_id, std::size_t partition_id, const KeyType &key,
              const ValueType &value, std::size_t granule_id = 0) {
    XTRARWKey writeKey;

    writeKey.set_table_id(table_id);
    writeKey.set_partition_id(partition_id);

    writeKey.set_key(&key);
    // the object pointed by value will not be updated
    writeKey.set_value(const_cast<ValueType *>(&value));

    add_to_write_set(writeKey);
  }

  template <class KeyType>
  void scan_for_read(std::size_t table_id, std::size_t partition_id, const KeyType &min_key,
                     const KeyType &max_key, uint64_t limit, void *results,
                     std::size_t granule_id = 0) {
    XTRAScanKey scanKey;

    scanKey.set_table_id(table_id);
    scanKey.set_partition_id(partition_id);

    scanKey.set_scan_args(&min_key, &max_key, limit, results, XTRAScanKey::SCAN_FOR_READ);

    add_to_scan_set(scanKey);
  }

  template <class KeyType>
  void scan_for_update(std::size_t table_id, std::size_t partition_id, const KeyType &min_key,
                       const KeyType &max_key, uint64_t limit, void *results,
                       std::size_t granule_id = 0) {
    XTRAScanKey scanKey;

    scanKey.set_table_id(table_id);
    scanKey.set_partition_id(partition_id);

    scanKey.set_scan_args(&min_key, &max_key, limit, results, XTRAScanKey::SCAN_FOR_UPDATE);

    add_to_scan_set(scanKey);
  }

  template <class KeyType>
  void scan_for_insert(std::size_t table_id, std::size_t partition_id, const KeyType &min_key,
                       const KeyType &max_key, uint64_t limit, void *results,
                       std::size_t granule_id = 0) {
    XTRAScanKey scanKey;

    scanKey.set_table_id(table_id);
    scanKey.set_partition_id(partition_id);

    scanKey.set_scan_args(&min_key, &max_key, limit, results, XTRAScanKey::SCAN_FOR_INSERT);

    add_to_scan_set(scanKey);
  }

  template <class KeyType>
  void scan_for_delete(std::size_t table_id, std::size_t partition_id, const KeyType &min_key,
                       const KeyType &max_key, uint64_t limit, void *results,
                       std::size_t granule_id = 0) {
    XTRAScanKey scanKey;

    scanKey.set_table_id(table_id);
    scanKey.set_partition_id(partition_id);

    scanKey.set_scan_args(&min_key, &max_key, limit, results, XTRAScanKey::SCAN_FOR_DELETE);

    add_to_scan_set(scanKey);
  }

  /*
   * Insert a new row into the specified table.
   * OCC mode: No next-key locking is used. Phantom detection relies on
   * leaf node version validation during the commit phase.
   */
  template <class KeyType, class ValueType>
  void insert_row(std::size_t table_id, std::size_t partition_id, const KeyType &key,
                  ValueType &value, [[maybe_unused]] bool require_lock_next_key = false,
                  std::size_t granule_id = 0) {
    XTRARWKey insertKey;

    insertKey.set_table_id(table_id);
    insertKey.set_partition_id(partition_id);

    insertKey.set_key(&key);
    insertKey.set_value(&value);

    // OCC: No next-key locking needed; parameter kept for API compatibility
    add_to_insert_set(insertKey);
  }

  template <class KeyType>
  void delete_row(std::size_t table_id, std::size_t partition_id, const KeyType &key,
                  std::size_t granule_id = 0) {
    XTRARWKey deleteKey;

    deleteKey.set_table_id(table_id);
    deleteKey.set_partition_id(partition_id);

    deleteKey.set_key(&key);

    add_to_delete_set(deleteKey);
  }

  bool execute_access_requests(std::size_t worker_id, bool last_call_in_transaction = true) {
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    // processing read requests
    for (int i = int(readSet.size()) - 1; i >= 0; i--) {
      // early return
      if (readSet[i].get_processed() == true) {
        break;
      }

      bool success = false;
      occ_read_request_handler(readSet[i], success);

      if (success == false) {
        abort_lock = true;
        goto process_net_req_and_ret;
      }
      readSet[i].set_processed();
    }

    // processing scan requests
    for (int i = int(scanSet.size()) - 1; i >= 0; i--) {
      // early return
      if (scanSet[i].get_processed() == true) {
        break;
      }

      bool success = scan_request_handler(scanSet[i]);
      if (success == false) {
        // we fail because of failing to get locks
        this->abort_lock = true;
        goto process_net_req_and_ret;
      }
      // scan succeeds
      scanSet[i].set_processed();
    }

    // OCC does not execute insert and delete requests here, but in the commit phase
    // // processing insert requests
    // for (int i = int(insertSet.size()) - 1; i >= 0; i--) {
    //   // early return
    //   if (insertSet[i].get_processed() == true) {
    //     break;
    //   }

    //   bool success = insert_request_handler(insertSet[i]);
    //   if (success == false) {
    //     this->abort_insert = true;
    //     goto process_net_req_and_ret;
    //   }
    //   insertSet[i].set_processed();
    // }

    // // processing delete requests
    // for (int i = int(deleteSet.size()) - 1; i >= 0; i--) {
    //   // early return
    //   if (deleteSet[i].get_processed() == true) {
    //     break;
    //   }

    //   bool success = delete_request_handler(deleteSet[i]);
    //   if (success == false) {
    //     this->abort_delete = true;
    //     goto process_net_req_and_ret;
    //   }
    //   deleteSet[i].set_processed();
    // }

  process_net_req_and_ret:
    // // problem: waiting for remote responses while holding local locks
    // t_local_work.end();
    // if (pendingResponses > 0) {
    //   // Record pendingResponses blocking statistics
    //   pending_response_rounds++;
    //   total_pending_responses += pendingResponses;

    //   ScopedTimer t_remote_work([&, this](uint64_t us) { this->record_remote_work_time(us); });
    //   message_flusher();
    //   while (pendingResponses > 0) {
    //     process_incoming_messages();
    //   }
    // }

    // we may decide to abort after processing some messages
    return should_abort();
  }

  XTRARWKey *get_read_key(const void *key) {
    for (auto i = 0u; i < readSet.size(); i++) {
      if (readSet[i].get_key() == key) {
        return &readSet[i];
      }
    }

    return nullptr;
  }

  std::size_t add_to_read_set(const XTRARWKey &key) {
    readSet.push_back(key);
    return readSet.size() - 1;
  }

  std::size_t add_to_write_set(const XTRARWKey &key) {
    writeSet.push_back(key);
    return writeSet.size() - 1;
  }

  std::size_t add_to_scan_set(const XTRAScanKey &key) {
    scanSet.push_back(key);
    return scanSet.size() - 1;
  }

  std::size_t add_to_insert_set(const XTRARWKey &key) {
    insertSet.push_back(key);
    return insertSet.size() - 1;
  }

  std::size_t add_to_delete_set(const XTRARWKey &key) {
    deleteSet.push_back(key);
    return deleteSet.size() - 1;
  }

  bool is_single_key_read_only() const {
    return readSet.size() == 1 && !readSet[0].get_write_lock_request_bit() &&
           scanSet.empty() && insertSet.empty();
  }

  // Record leaf node version for OCC phantom detection
  // If the leaf is already recorded, skip (keep the first/earliest version)
  // is_cxl: true for CXL table leaf nodes, false for local table leaf nodes
  void record_leaf_node_version(void *leaf_ptr, uint64_t version, bool is_cxl = true) {
    // Check for duplicates (linear search is efficient for small vectors)
    for (const auto &entry : leafNodeVersions) {
      if (entry.leaf_ptr() == leaf_ptr) {
        return;  // Already recorded, skip
      }
    }
    leafNodeVersions.emplace_back(leaf_ptr, version, is_cxl);
  }

 public:
  std::size_t host_id, partition_id;
  std::chrono::steady_clock::time_point startTime;
  std::size_t pendingResponses;
  std::size_t network_size;
  std::size_t commit_phase_request_size;
  bool abort_lock, abort_read_validation, abort_insert, abort_delete, local_validated,
      si_in_serializable;
  bool distributed_transaction;
  bool execution_phase;

  // Handler functions with XTRARWKey/XTRAScanKey reference for better encapsulation
  // Takes complete XTRARWKey object along with key_offset for read operations
  std::function<uint64_t(XTRARWKey &, bool &)> occ_read_request_handler;
  // Takes complete XTRAScanKey object along with key_offset for scan operations
  std::function<bool(XTRAScanKey &)> scan_request_handler;
  // Takes complete XTRARWKey object along with key_offset for insert operations
  std::function<bool(XTRARWKey &)> insert_request_handler;
  // Takes complete XTRARWKey object along with key_offset for delete operations
  std::function<bool(XTRARWKey &)> delete_request_handler;
  // Process incoming messages from network queue (handles both requests and responses)
  std::function<std::size_t()> process_incoming_messages;

  std::function<void()> message_flusher;

  std::function<ITable *(std::size_t, std::size_t)> get_table;

  Partitioner &partitioner;
  std::size_t ith_replica;
  Operation operation;
  std::vector<XTRARWKey> readSet, writeSet, insertSet, deleteSet;
  std::vector<XTRAScanKey> scanSet;
  WALLogger *logger = nullptr;
  uint64_t txn_random_seed_start = 0;
  uint64_t transaction_id = 0;
  uint64_t straggler_wait_time = 0;

  std::unordered_set<std::size_t> remote_hosts_involved;

  // Leaf node versions for OCC phantom detection
  // Using vector instead of unordered_map for better cache locality
  // and lower overhead (scan typically visits only a few leaf nodes)
  std::vector<LeafNodeVersion> leafNodeVersions;

  // Abort diagnostics
  uint64_t abort_reason_mask = 0;
  uint64_t abort_reason_table_id = 0;
  uint64_t abort_reason_partition_id = 0;
};
}  // namespace star

//
// Created by Yi Lu on 9/11/18.
//

#pragma once

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <string>

#include "common/CoordDir.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/XTRA/XTRAHelper.h"
#include "protocol/XTRA/XTRAMessage.h"
#include "protocol/XTRA/XTRATransaction.h"

namespace star {

#ifdef XTRA_RECOVERY_FAULT_INJECT
enum class RecoveryEvent { Locked, Published, Unlocked, Committed };
void recovery_test_event(RecoveryEvent event, XTRATransaction &txn);
#endif

template <class Database>
class XTRA {
  struct RedoTable {
    uint32_t value_size;
    uint16_t key_size;
  };
  inline static std::array<RedoTable, 64> redo_tables{};

 public:
  using DatabaseType = Database;
  using MetaDataType = std::atomic<uint64_t>;
  using ContextType = typename DatabaseType::ContextType;
  using MessageType = XTRAMessage;
  using TransactionType = XTRATransaction;
  using AbortReason = TransactionType::AbortReason;

  using MessageFactoryType = XTRAMessageFactory;
  using MessageHandlerType = XTRAMessageHandler;

  XTRA(DatabaseType &db, const ContextType &context, Partitioner &partitioner)
      : db(db), context(context), partitioner(partitioner) {}

  // All partitions use the same schema. Populate once before creating workers.
  static void initialize_redo_tables(DatabaseType &db) {
    const auto count = db.get_table_num_per_partition();
    CHECK_LE(count, redo_tables.size());
    for (size_t t = 0; t < count; ++t) {
      auto *table = db.find_table(t, 0);
      const auto key_size = table->key_size();
      const auto value_size = table->value_size();
      CHECK_LE(key_size, UINT16_MAX);
      CHECK_LE(value_size, UINT32_MAX);
      redo_tables[t] = {static_cast<uint32_t>(value_size), static_cast<uint16_t>(key_size)};
    }
  }

  uint64_t generate_tid(TransactionType &txn) {
    auto &readSet = txn.readSet;
    auto &writeSet = txn.writeSet;

    uint64_t next_tid = 0;

    // larger than the TID of any record read or written by the transaction

    for (std::size_t i = 0; i < readSet.size(); i++) {
      uint64_t meta_word = readSet[i].get_meta_word();
      uint64_t version = CoordSlot::getVersion(meta_word);
      next_tid = std::max(next_tid, version);
    }

    // larger than the worker's most recent chosen TID

    next_tid = std::max(next_tid, max_tid);

    // increment

    next_tid++;

    // update worker's most recent chosen TID

    max_tid = next_tid;

    return next_tid;
  }

  void abort(TransactionType &txn, std::vector<std::unique_ptr<Message>> &messages) {
    uint64_t abort_reason = txn.get_abort_reason_mask();
    if (abort_reason != 0) {
      LOG_EVERY_N(WARNING, 1000)
          << "xtra_abort: reason=" << TransactionType::abort_reason_to_string(abort_reason)
          << " table_id=" << txn.get_abort_reason_table_id()
          << " partition_id=" << txn.get_abort_reason_partition_id();
    }
    // ==================== OCC Abort Handling ====================
    // In OCC mode:
    // - Execution phase: No locks are held (optimistic reads only)
    // - Validation phase: Write locks may have been acquired before abort
    // We release write locks that were successfully acquired during the locking phase.

    // ==================== 1. Rollback Inserts ====================
    rollback_inserts(txn);

    // Release all acquired write locks without advancing their versions.
    release_lock(txn, false);
  }

  bool commit(TransactionType &txn, std::vector<std::unique_ptr<Message>> &messages) {
    if (txn.should_abort()) {
      abort(txn, messages);
      return false;
    }

    // Fast path for single-key read-only point lookup transactions.
    // The execution phase has already performed OCC read validation, so we can
    // safely return without entering lock/validate/write-back pipeline.
    if (txn.is_single_key_read_only()) {
#ifdef XTRA_RECOVERY_FAULT_INJECT
      recovery_test_event(RecoveryEvent::Committed, txn);
#endif
      return true;
    }

    if (!lock_and_validate(txn)) {
      abort(txn, messages);
      return false;
    }

#ifdef XTRA_RECOVERY_FAULT_INJECT
    recovery_test_event(RecoveryEvent::Locked, txn);
#endif
    // Generate commit_tid before writing logs for integrity checking
    uint64_t commit_tid;
    {
      ScopedTimer t([&, this](uint64_t us) { txn.record_local_work_time(us); });
      // generate commit_tid
      // CXL readKey.meta_word carries the full CoordSlot snapshot.
      //       Local readKey.meta_word carries the local meta word with no lock bits.
      commit_tid = generate_tid(txn);
    }

    {
      ScopedTimer t([&, this](uint64_t us) { txn.record_commit_prepare_time(us); });
      if (context.lotus_checkpoint == LotusCheckpointScheme::COW_OFF_CHECKPOINT_OFF_LOGGING_ON) {
        write_redo_logs_staging_free(txn, commit_tid);
      } else {
        write_redo_logs_with_staging(txn, commit_tid);
      }
    }

#ifdef XTRA_RECOVERY_FAULT_INJECT
    recovery_test_event(RecoveryEvent::Published, txn);
#endif
    publish_inserts(txn);

    {
      ScopedTimer t([&, this](uint64_t us) { txn.record_commit_write_back_time(us); });
      // write and replicate
      write_and_replicate(txn, commit_tid);
    }

    // release locks
    {
      ScopedTimer t([&, this](uint64_t us) { txn.record_commit_unlock_time(us); });
      // write and replicate
      release_lock(txn, true);
    }

#ifdef XTRA_RECOVERY_FAULT_INJECT
    recovery_test_event(RecoveryEvent::Committed, txn);
#endif
    return true;
  }

  void write_and_replicate(TransactionType &txn, uint64_t commit_tid) {
    bool needs_remote_fence = false;

    auto &readSet = txn.readSet;
    for (auto i = 0u; i < readSet.size(); i++) {
      if (readSet[i].get_write_lock_bit()) {
        auto &writeKey = readSet[i];
        auto tableId = writeKey.get_table_id();
        auto partitionId = writeKey.get_partition_id();

        if (xtra_global_helper->is_table_in_cxl(tableId)) {
          auto table = db.find_table(tableId, partitionId);
          auto key = writeKey.get_key();
          auto value = writeKey.get_value();
          auto value_size = table->value_size();
          char *cxl_row = writeKey.get_cached_cxl_row();
          DCHECK(cxl_row != nullptr);
          xtra_global_helper->remote_update(cxl_row, value, value_size);
          needs_remote_fence = true;
        } else {
          DCHECK(partitioner.has_master_partition(partitionId));
          auto table = db.find_table(tableId, partitionId);
          auto value = writeKey.get_value();
          auto value_size = table->value_size();
          auto cached_row = writeKey.get_cached_local_row();
          DCHECK(std::get<0>(cached_row) != nullptr && std::get<1>(cached_row) != nullptr);
          xtra_global_helper->update(cached_row, value, value_size);
        }
      }
    }

    // apply writes for "scan for update"
    auto &scanSet = txn.scanSet;
    for (auto i = 0u; i < scanSet.size(); i++) {
      auto &scanKey = scanSet[i];
      auto tableId = scanKey.get_table_id();
      auto partitionId = scanKey.get_partition_id();
      auto requestType = scanKey.get_request_type();
      std::vector<ITable::row_entity> &scan_results =
          *reinterpret_cast<std::vector<ITable::row_entity> *>(scanKey.get_scan_res_vec());

      // Apply scan writes and deletes.
      if (requestType == XTRAScanKey::SCAN_FOR_UPDATE) {
        auto table = db.find_table(tableId, partitionId);
        if (xtra_global_helper->is_table_in_cxl(tableId)) {
          for (auto i = 0u; i < scan_results.size(); i++) {
            char *cxl_row = reinterpret_cast<char *>(scan_results[i].meta);
            auto value_size = table->value_size();
            xtra_global_helper->remote_update(cxl_row, scan_results[i].data, value_size);
            needs_remote_fence = true;
          }
        } else {
          DCHECK(partitioner.has_master_partition(partitionId));
          for (auto i = 0u; i < scan_results.size(); i++) {
            auto key = reinterpret_cast<const void *>(scan_results[i].key);
            auto value = scan_results[i].data;
            auto value_size = table->value_size();
            std::tuple<MetaDataType *, void *> row =
                std::make_tuple(scan_results[i].meta, scan_results[i].source);
            DCHECK(std::get<0>(row) != nullptr && std::get<1>(row) != nullptr);
            xtra_global_helper->update(row, value, value_size);
          }
        }
      } else if (requestType == XTRAScanKey::SCAN_FOR_DELETE) {
        DCHECK(scanKey.get_processed() == true);

        if (xtra_global_helper->is_table_in_cxl(tableId)) {
          for (auto &row : scan_results) {
            auto key = reinterpret_cast<const void *>(row.key);
            auto cxl_row = reinterpret_cast<char *>(row.meta);
            DCHECK(cxl_row != nullptr);

            xtra_global_helper->remote_set_tuple_valid(cxl_row, false);
            needs_remote_fence = true;
            bool success = xtra_global_helper->remove_cxl_row(
                tableId, partitionId, key, cxl_row);
            DCHECK(success == true);
          }
        } else {
          DCHECK(partitioner.has_master_partition(partitionId));
          auto table = db.find_table(tableId, partitionId);

          for (auto &row : scan_results) {
            auto key = reinterpret_cast<const void *>(row.key);
            MetaDataType *meta = row.meta;
            DCHECK(meta != nullptr);
            xtra_global_helper->modify_tuple_valid_bit(meta, false);
            bool success = table->remove(key);
            DCHECK(success == true);
          }
        }
      }
    }

    if (needs_remote_fence) {
      xtra_global_helper->finish_remote_updates();
    }
  }

  // XTRA does per-transaction commit; version only needs to be monotonic.
  uint64_t next_version(uint64_t cur_version) {
    return cur_version + 1;
  }

  void write_redo_logs_staging_free(TransactionType &txn, uint64_t commit_tid) {
    auto *cxl_logger = txn.get_cxl_logger();
    if (cxl_logger == nullptr) {
      if (txn.get_logger() != nullptr) {
        write_redo_logs_with_staging(txn, commit_tid);
      }
      return;
    }

    // Defer the header until the first actual write, including for empty scans.
    bool started = false;
    auto append = [&](uint32_t type, const auto &item, uint64_t word, const void *key,
                      const void *value) {
      if (!started) {
        cxl_logger->begin_frame(commit_tid);
        started = true;
      }
      const auto &table = redo_tables[item.get_table_id()];
      cxl_logger->append_redo(type, item.get_table_id(), item.get_partition_id(),
                              next_version(CoordSlot::getVersion(word)), key, table.key_size,
                              value, type == 2 ? 0 : table.value_size);
    };

    // Locked reads carry the snapshots and values installed by write_and_replicate.
    for (auto &item : txn.readSet) {
      if (item.get_write_lock_bit()) {
        append(0, item, item.get_meta_word(), item.get_key(), item.get_value());
      }
    }
    // Only scan rows are locked and deleted by XTRA. deleteSet repeats their keys
    // for staged logging without carrying the locked versions.
    for (auto &scan : txn.scanSet) {
      auto type = scan.get_request_type();
      if (type != XTRAScanKey::SCAN_FOR_UPDATE && type != XTRAScanKey::SCAN_FOR_DELETE) {
        continue;
      }
      auto &rows = *static_cast<std::vector<ITable::row_entity> *>(scan.get_scan_res_vec());
      for (auto &row : rows) {
        append(type == XTRAScanKey::SCAN_FOR_DELETE ? 2 : 0, scan, row.version, row.key, row.data);
      }
    }
    for (auto &item : txn.insertSet) {
      append(1, item, item.get_meta_word(), item.get_key(), item.get_value());
    }
    if (started) {
      cxl_logger->publish_frame();
    }
  }

  /**
   * Traditional logging with DRAM staging: marshal log records into a local DRAM
   * staging buffer before flushing them to CXL.
   */
  void write_redo_logs_with_staging(TransactionType &txn, uint64_t commit_tid) {
    auto *logger = txn.get_logger();
    uint64_t entry_count = txn.writeSet.size() + txn.insertSet.size() + txn.deleteSet.size();
    if (logger == nullptr || entry_count == 0) {
      return;  // no logging
    }

    std::string commit_record;
    commit_record.resize(sizeof(commit_tid) + sizeof(entry_count));
    char *ptr = &commit_record[0];
    memcpy(ptr, &commit_tid, sizeof(commit_tid));
    ptr += sizeof(commit_tid);
    memcpy(ptr, &entry_count, sizeof(entry_count));
    logger->write(commit_record.c_str(), commit_record.size(), false, txn.startTime);

    // Redo logging for updates
    auto &writeSet = txn.writeSet;
    for (size_t i = 0; i < writeSet.size(); ++i) {
      auto &writeKey = writeSet[i];
      auto tableId = writeKey.get_table_id();
      auto partitionId = writeKey.get_partition_id();
      auto table = db.find_table(tableId, partitionId);
      auto key_size = table->key_size();
      auto value_size = table->value_size();
      auto key = writeKey.get_key();
      auto value = writeKey.get_value();
      auto version = CoordSlot::getVersion(writeKey.get_meta_word());
      DCHECK(key);
      DCHECK(value);

      int log_type = 0;  // 0 stands for update
      uint64_t new_version = next_version(version);

      // Format: [log_type:4B] [tableId:4B] [partitionId:4B] [version:8B] [key] [value]
      std::string log_record;
      log_record.resize(sizeof(log_type) + sizeof(tableId) + sizeof(partitionId) +
                        sizeof(new_version) + key_size + value_size);
      char *ptr = &log_record[0];

      memcpy(ptr, &log_type, sizeof(log_type));
      ptr += sizeof(log_type);
      memcpy(ptr, &tableId, sizeof(tableId));
      ptr += sizeof(tableId);
      memcpy(ptr, &partitionId, sizeof(partitionId));
      ptr += sizeof(partitionId);
      memcpy(ptr, &new_version, sizeof(new_version));
      ptr += sizeof(new_version);
      memcpy(ptr, key, key_size);
      ptr += key_size;
      memcpy(ptr, value, value_size);

      logger->write(log_record.c_str(), log_record.size(), false, txn.startTime);
    }

    // Keep scan-for-update logging behavior aligned with the Tigon baseline.

    // Redo logging for inserts
    auto &insertSet = txn.insertSet;
    for (size_t i = 0; i < insertSet.size(); ++i) {
      auto &insertKey = insertSet[i];
      auto tableId = insertKey.get_table_id();
      auto partitionId = insertKey.get_partition_id();
      auto table = db.find_table(tableId, partitionId);
      auto key_size = table->key_size();
      auto value_size = table->value_size();
      auto key = insertKey.get_key();
      auto value = insertKey.get_value();
      auto version = CoordSlot::getVersion(insertKey.get_meta_word());
      DCHECK(key);
      DCHECK(value);

      int log_type = 1;  // 1 stands for insert
      uint64_t new_version = next_version(version);

      // Format: [log_type:4B] [tableId:4B] [partitionId:4B] [version:8B] [key] [value]
      std::string log_record;
      log_record.resize(sizeof(log_type) + sizeof(tableId) + sizeof(partitionId) +
                        sizeof(new_version) + key_size + value_size);
      char *ptr = &log_record[0];

      memcpy(ptr, &log_type, sizeof(log_type));
      ptr += sizeof(log_type);
      memcpy(ptr, &tableId, sizeof(tableId));
      ptr += sizeof(tableId);
      memcpy(ptr, &partitionId, sizeof(partitionId));
      ptr += sizeof(partitionId);
      memcpy(ptr, &new_version, sizeof(new_version));
      ptr += sizeof(new_version);
      memcpy(ptr, key, key_size);
      ptr += key_size;
      memcpy(ptr, value, value_size);

      logger->write(log_record.c_str(), log_record.size(), false, txn.startTime);
    }

    // Redo logging for deletes
    auto &deleteSet = txn.deleteSet;
    for (size_t i = 0; i < deleteSet.size(); ++i) {
      auto &deleteKey = deleteSet[i];
      auto tableId = deleteKey.get_table_id();
      auto partitionId = deleteKey.get_partition_id();
      auto table = db.find_table(tableId, partitionId);
      auto key_size = table->key_size();
      auto key = deleteKey.get_key();
      auto version = CoordSlot::getVersion(deleteKey.get_meta_word());
      DCHECK(key);

      int log_type = 2;  // 2 stands for delete
      uint64_t new_version = next_version(version);

      // Format: [log_type:4B] [tableId:4B] [partitionId:4B] [version:8B] [key]
      std::string log_record;
      log_record.resize(sizeof(log_type) + sizeof(tableId) + sizeof(partitionId) +
                        sizeof(new_version) + key_size);
      char *ptr = &log_record[0];

      memcpy(ptr, &log_type, sizeof(log_type));
      ptr += sizeof(log_type);
      memcpy(ptr, &tableId, sizeof(tableId));
      ptr += sizeof(tableId);
      memcpy(ptr, &partitionId, sizeof(partitionId));
      ptr += sizeof(partitionId);
      memcpy(ptr, &new_version, sizeof(new_version));
      ptr += sizeof(new_version);
      memcpy(ptr, key, key_size);

      logger->write(log_record.c_str(), log_record.size(), false, txn.startTime);
    }

    logger->write(commit_record.c_str(), commit_record.size(), true, txn.startTime);
  }

  void release_lock(TransactionType &txn, bool inc_version) {
    // ==================== OCC Lock Release ====================
    // In OCC mode, only write locks need to be released (with version increment).
    // Read operations don't hold locks, so no release is needed for read-only items.

    // ==================== 1. Release Write Locks from ReadSet ====================
    auto &readSet = txn.readSet;
    for (auto i = 0u; i < readSet.size(); i++) {
      auto &readKey = readSet[i];
      if (!readKey.get_write_lock_bit())
        continue;

      auto tableId = readKey.get_table_id();
      auto partitionId = readKey.get_partition_id();

      uint64_t new_version = INVALID_VERSION;
      if (inc_version) {
        new_version = next_version(CoordSlot::getVersion(readKey.get_meta_word()));
      }

      if (xtra_global_helper->is_table_in_cxl(tableId)) {
        char *cxl_row = readKey.get_cached_cxl_row();
        DCHECK(cxl_row != nullptr);

        xtra_global_helper->remote_write_lock_release(cxl_row, new_version,
                                                      tableId, partitionId, readKey.get_key(),
                                                      readKey.get_value(),
                                                      readKey.get_coord_slot_owner_bit());
#ifdef XTRA_RECOVERY_FAULT_INJECT
        if (inc_version && readKey.get_coord_slot_owner_bit()) {
          recovery_test_event(RecoveryEvent::Unlocked, txn);
        }
#endif
      } else {
        DCHECK(partitioner.has_master_partition(partitionId));
        auto cached_row = readKey.get_cached_local_row();
        DCHECK(std::get<0>(cached_row) != nullptr && std::get<1>(cached_row) != nullptr);
        xtra_global_helper->write_lock_release(std::get<0>(cached_row), new_version);
      }
    }

    // ==================== 2. Release Write Locks from ScanSet ====================
    auto &scanSet = txn.scanSet;
    for (auto i = 0u; i < scanSet.size(); i++) {
      auto &scanKey = scanSet[i];
      auto requestType = scanKey.get_request_type();

      // SCAN_FOR_READ: No locks to release
      if (requestType == XTRAScanKey::SCAN_FOR_READ)
        continue;

      // SCAN_FOR_UPDATE/DELETE: Release write locks with version bump
      auto tableId = scanKey.get_table_id();
      std::vector<ITable::row_entity> &scan_results =
          *reinterpret_cast<std::vector<ITable::row_entity> *>(scanKey.get_scan_res_vec());
      const bool is_cxl = xtra_global_helper->is_table_in_cxl(tableId);

      for (auto j = 0u; j < scan_results.size(); j++) {
        if (!scan_results[j].locked) {
          continue;
        }

        char *row = reinterpret_cast<char *>(scan_results[j].meta);
        DCHECK(row != nullptr);
        uint64_t new_version = INVALID_VERSION;
        if (inc_version && requestType != XTRAScanKey::SCAN_FOR_INSERT) {
          new_version = next_version(CoordSlot::getVersion(scan_results[j].version));
        }

        if (is_cxl) {
          xtra_global_helper->remote_write_lock_release(row, new_version);
        } else {
          xtra_global_helper->write_lock_release(reinterpret_cast<MetaDataType *>(row), new_version);
        }
      }

      if (scanKey.get_next_row_locked()) {
        char *row = scanKey.get_next_row_ptr();
        DCHECK(row != nullptr);
        if (is_cxl) {
          xtra_global_helper->remote_write_lock_release(row);
        } else {
          xtra_global_helper->write_lock_release(reinterpret_cast<MetaDataType *>(row));
        }
      }
    }

    // Publish the same version recorded in the WAL. Colliding inserts share
    // one release, even if an earlier entry has already unlocked the slot.
    for (auto &insertKey : txn.insertSet) {
      if (!insertKey.get_write_lock_bit()) {
        continue;
      }
      auto *row = insertKey.get_cached_cxl_row();
      DCHECK(row != nullptr);
      const auto version = inc_version ? next_version(CoordSlot::getVersion(insertKey.get_meta_word()))
                                       : INVALID_VERSION;
      xtra_global_helper->remote_write_lock_release(
          row, version, insertKey.get_table_id(), insertKey.get_partition_id(),
          insertKey.get_key(), insertKey.get_value(), insertKey.get_coord_slot_owner_bit());
    }
  }

 private:
  void rollback_inserts(TransactionType &txn) {
    // OCC: Remove inserted placeholders. No next-key locks to release.
    auto &insertSet = txn.insertSet;
    for (auto i = 0u; i < insertSet.size(); i++) {
      auto &insertKey = insertSet[i];
      if (insertKey.get_processed() == false) {
        continue;
      }

      auto tableId = insertKey.get_table_id();
      auto partitionId = insertKey.get_partition_id();
      auto key = insertKey.get_key();

      if (xtra_global_helper->is_table_in_cxl(tableId)) {
        auto cxl_row = insertKey.get_cached_cxl_row();
        DCHECK(cxl_row != nullptr);
        DCHECK(!reinterpret_cast<XTRAMetadataShared *>(cxl_row)->is_valid());
        bool success = xtra_global_helper->remove_cxl_row(tableId, partitionId, key, cxl_row);
        DCHECK(success == true);
      } else {
        DCHECK(partitioner.has_master_partition(partitionId));
        auto table = db.find_table(tableId, partitionId);
        bool success = table->remove(key);
        DCHECK(success == true);
      }
    }
  }

  bool rebase_insert_leaf_version(TransactionType &txn,
                                  const LeafVersionChange &leaf_version_change,
                                  bool is_cxl) {
    if (leaf_version_change.leaf == nullptr) {
      return true;
    }

    for (auto &leaf_entry : txn.leafNodeVersions) {
      if (leaf_entry.leaf_ptr() != leaf_version_change.leaf ||
          leaf_entry.is_cxl() != is_cxl) {
        continue;
      }

      const bool before_matches =
          is_cxl
              ? global_coord_dir->isValid(leaf_entry.version,
                                          leaf_version_change.before)
              : leaf_entry.version == leaf_version_change.before;
      if (!before_matches || leaf_version_change.after == INVALID_VERSION) {
        return false;
      }

      leaf_entry.version = leaf_version_change.after;
      return true;
    }

    return true;
  }

  bool reserve_inserts(TransactionType &txn) {
    auto &insertSet = txn.insertSet;
    const bool track_leaf_version_change =
        context.enable_phantom_detection && !txn.leafNodeVersions.empty();
    for (auto i = 0u; i < insertSet.size(); i++) {
      auto &insertKey = insertSet[i];
      DCHECK(insertKey.get_processed() == false);

      std::size_t table_id = insertKey.get_table_id();
      std::size_t partition_id = insertKey.get_partition_id();
      const void *key = insertKey.get_key();
      void *value = insertKey.get_value();
      bool insert_success = false;
      LeafVersionChange leaf_version_change;
      const bool is_cxl = xtra_global_helper->is_table_in_cxl(table_id);

      if (is_cxl) {
        // Insert into CXL table directly (shared table case)
        // The row is inserted with is_valid = false (placeholder),
        // and will be set valid during commit
        char *inserted_row = nullptr;
        insert_success = xtra_global_helper->insert_cxl_row(
            table_id, partition_id, key, value, inserted_row,
            track_leaf_version_change ? &leaf_version_change : nullptr);
        insertKey.set_cached_cxl_row(inserted_row);
      } else {
        DCHECK(partitioner.has_master_partition(partition_id));
        ITable *table = this->db.find_table(table_id, partition_id);

        // Insert with is_valid = false, will be set valid during commit
        insert_success = table->insert(
            key, value, true,
            track_leaf_version_change ? &leaf_version_change : nullptr);
      }

      if (!insert_success) {
        txn.abort_insert = true;
        return false;
      }
      insertKey.set_processed();

      if (is_cxl) {
        bool owns_coord_slot = false;
        uint64_t locked_word;
        if (!xtra_global_helper->remote_try_write_lock(
                table_id, partition_id, insertKey.get_cached_cxl_row(), INVALID_VERSION,
                owns_coord_slot, /*allow_invalid=*/true, &locked_word)) {
          txn.set_abort_reason(AbortReason::WRITE_LOCK_FAIL, table_id, partition_id);
          txn.abort_lock = true;
          return false;
        }
        insertKey.set_meta_word(locked_word);
        insertKey.set_write_lock_bit();
        if (owns_coord_slot) {
          insertKey.set_coord_slot_owner_bit();
        }
      }

      // Rebase only an exact non-split change to a leaf observed by this
      // transaction. Splits retry because the new leaf may cover the predicate.
      if (track_leaf_version_change &&
          !rebase_insert_leaf_version(txn, leaf_version_change, is_cxl)) {
        txn.set_abort_reason(AbortReason::LEAF_VALIDATE_FAIL, table_id,
                             partition_id);
        txn.abort_read_validation = true;
        return false;
      }
    }

    return true;
  }

  void publish_inserts(TransactionType &txn) {
    auto &insertSet = txn.insertSet;
    for (auto i = 0u; i < insertSet.size(); i++) {
      auto &insertKey = insertSet[i];
      DCHECK(insertKey.get_processed() == true);

      auto tableId = insertKey.get_table_id();
      auto partitionId = insertKey.get_partition_id();
      auto key = insertKey.get_key();

      if (xtra_global_helper->is_table_in_cxl(tableId)) {
        char *cxl_row = insertKey.get_cached_cxl_row();
        DCHECK(cxl_row != nullptr);
        xtra_global_helper->remote_set_tuple_valid(
            cxl_row, true, true, tableId, partitionId, key, insertKey.get_value());
      } else {
        DCHECK(partitioner.has_master_partition(partitionId));
        auto table = db.find_table(tableId, partitionId);
        // make the placeholder as valid
        MetaDataType *meta = table->search_metadata(key);  // cannot use cached row
        DCHECK(meta != nullptr);
        xtra_global_helper->modify_tuple_valid_bit(meta, true);
      }
    }
  }

  bool lock_and_validate(TransactionType &txn) {
    // ==================== Phase 1: Locking ====================
    // Acquire exclusive locks on all items in the write-set.
    // This implements the OCC locking phase where all write locks are acquired
    // before validation begins.
    //
    // Coordination Directory slot collision handling:
    // - Inter-transaction collisions: cause spurious aborts (safe but impacts performance)
    // - Intra-transaction collisions: handled by checking Host/Thread ID - if the slot
    //   is already held by current transaction, treat as reentrant lock (success)
    for (auto i = 0u; i < txn.readSet.size(); i++) {
      auto &readKey = txn.readSet[i];
      if (!readKey.get_write_lock_request_bit()) {
        continue;  // Skip read-only items
      }

      auto tableId = readKey.get_table_id();
      auto partitionId = readKey.get_partition_id();
      uint64_t expected_meta_word = readKey.get_meta_word();
      bool lock_success = false;
      bool owns_coord_slot = false;

      if (xtra_global_helper->is_table_in_cxl(tableId)) {
        char *cxl_row = readKey.get_cached_cxl_row();
        DCHECK(cxl_row != nullptr);

        // Try to acquire write lock, verify version matches execution phase
        lock_success = xtra_global_helper->remote_try_write_lock(
            tableId, partitionId, cxl_row, expected_meta_word,
            owns_coord_slot);
      } else {
        DCHECK(partitioner.has_master_partition(partitionId));
        auto cached_row = std::get<0>(readKey.get_cached_local_row());
        DCHECK(cached_row != nullptr);

        // Try to acquire write lock on local table
        lock_success = xtra_global_helper->local_try_write_lock(cached_row, expected_meta_word);
      }

      if (!lock_success) {
        // Lock acquisition failed - abort immediately to avoid write-write conflicts
        txn.set_abort_reason(AbortReason::WRITE_LOCK_FAIL, tableId, partitionId);
        txn.abort_lock = true;
        return false;
      }

      // Mark lock held for validation/release and write-back.
      readKey.set_write_lock_bit();
      if (owns_coord_slot) {
        readKey.set_coord_slot_owner_bit();
      }
    }

    // Reserve before taking scan and next-key locks. On a slot collision the
    // insert must own the release, since a gap lock alone skips the version bump.
    // Failed validation removes the still-invisible placeholders in abort().
    if (!reserve_inserts(txn)) {
      return false;
    }

    // ==================== Phase 1b: Lock ScanSet Tuples ====================
    // For range write scans (UPDATE/INSERT/DELETE), acquire write locks on
    // scanned tuples and the next-key (if recorded) before validation.
    auto &scanSet = txn.scanSet;
    for (auto i = 0u; i < scanSet.size(); i++) {
      auto &scanKey = scanSet[i];
      auto requestType = scanKey.get_request_type();

      if (requestType == XTRAScanKey::SCAN_FOR_READ) {
        continue;
      }

      auto tableId = scanKey.get_table_id();
      auto partitionId = scanKey.get_partition_id();
      std::vector<ITable::row_entity> &scan_results =
          *reinterpret_cast<std::vector<ITable::row_entity> *>(scanKey.get_scan_res_vec());
      const bool is_cxl = xtra_global_helper->is_table_in_cxl(tableId);
      bool lock_success = false;

      for (auto &row : scan_results) {
        DCHECK(row.meta != nullptr);
        bool owns_coord_slot = false;
        if (is_cxl) {
          lock_success = xtra_global_helper->remote_try_write_lock(
              tableId, partitionId, reinterpret_cast<char *>(row.meta), row.version,
              owns_coord_slot);
        } else {
          lock_success = xtra_global_helper->local_try_write_lock(row.meta, row.version);
        }
        if (!lock_success) {
          txn.set_abort_reason(AbortReason::WRITE_LOCK_FAIL, tableId, partitionId);
          txn.abort_lock = true;
          return false;
        }
        // Only the first shared-row acquisition for a CoordSlot releases it.
        // Local rows have independent metadata and always own their locks.
        row.locked = !is_cxl || owns_coord_slot;
      }

      if (context.enable_phantom_detection && scanKey.get_has_next_row()) {
        DCHECK(scanKey.get_next_row_ptr() != nullptr);
        bool owns_coord_slot = false;
        if (is_cxl) {
          lock_success = xtra_global_helper->remote_try_write_lock(
              tableId, partitionId, scanKey.get_next_row_ptr(), INVALID_VERSION,
              owns_coord_slot);
        } else {
          lock_success = xtra_global_helper->local_try_write_lock(
              reinterpret_cast<MetaDataType *>(scanKey.get_next_row_ptr()), INVALID_VERSION);
        }
        if (!lock_success) {
          txn.set_abort_reason(AbortReason::WRITE_LOCK_FAIL, tableId, partitionId);
          txn.abort_lock = true;
          return false;
        }
        if (!is_cxl || owns_coord_slot) {
          scanKey.set_next_row_locked();
        }
      }
    }

    // ==================== Phase 2: Validation ====================
    // After all write locks are acquired, validate the read-set.
    // Ensure that for every read item:
    // 1. The CD slot is not locked by other threads
    // 2. The version matches what was read during execution phase
    //
    // Note: Write-set items are already locked by us, so they don't need validation.
    for (auto i = 0u; i < txn.readSet.size(); i++) {
      auto &readKey = txn.readSet[i];

      if (readKey.get_write_lock_bit() || readKey.get_local_index_read_bit()) {
        // Write-set item: we hold the lock; no validation needed.
        // Read-only local index: no concurrent writers, skip validation.
        continue;
      }

      if (readKey.get_read_lock_request_bit()) {
        // Read-only item: validate version hasn't changed and not locked by others
        bool success = false;
        auto tableId = readKey.get_table_id();
        auto partitionId = readKey.get_partition_id();

        if (xtra_global_helper->is_table_in_cxl(tableId)) {
          char *cxl_row = readKey.get_cached_cxl_row();
          DCHECK(cxl_row != nullptr);
          success = xtra_global_helper->validate(cxl_row, readKey.get_meta_word());
        } else {
          DCHECK(partitioner.has_master_partition(partitionId));
          auto cached_row = readKey.get_cached_local_row();
          DCHECK(std::get<0>(cached_row) != nullptr);
          success = xtra_global_helper->validate_local(std::get<0>(cached_row), readKey.get_meta_word());
        }

        if (!success) {
          txn.set_abort_reason(AbortReason::READSET_VALIDATE_FAIL, tableId, partitionId);
          txn.abort_read_validation = true;
          return false;
        }
      }
    }

    // ==================== OCC Leaf Node Validation (Phantom Detection) ====================
    // Validate index leaf node versions to detect phantoms.
    // During scan, the transaction records the CD slot version of each accessed leaf node.
    // Any insertion or deletion in the scanned range inevitably updates the leaf node's version,
    // so validating these versions detects phantom reads and ensures serializability.
    if (this->context.enable_phantom_detection) {
      for (const auto &leaf_entry : txn.leafNodeVersions) {
        void *leaf_node = leaf_entry.leaf_ptr();
        uint64_t version = leaf_entry.version;

        bool valid;
        if (leaf_entry.is_cxl()) {
          // CXL leaf node: validate using CoordDir
          valid = xtra_global_helper->validate_leaf_node_version(leaf_node, version);
        } else {
          // Local leaf node: validate using btreeolc::NodeBase
          valid = xtra_global_helper->validate_local_leaf_node_version(leaf_node, version);
        }

        if (!valid) {
          // Leaf node was modified (insert/delete in range) - phantom detected
          txn.set_abort_reason(AbortReason::LEAF_VALIDATE_FAIL, 0, 0);
          txn.abort_read_validation = true;
          return false;
        }
      }
    }

    // ==================== OCC Scan Tuple Validation ====================
    // Additionally validate individual scanned tuples for correctness.
    // Note: Leaf node validation above is the primary phantom detection mechanism.
    // This tuple validation provides extra safety against concurrent modifications.
    for (auto i = 0u; i < scanSet.size(); i++) {
      auto &scanKey = scanSet[i];
      auto tableId = scanKey.get_table_id();
      auto partitionId = scanKey.get_partition_id();
      auto requestType = scanKey.get_request_type();
      std::vector<ITable::row_entity> &scan_results =
          *reinterpret_cast<std::vector<ITable::row_entity> *>(scanKey.get_scan_res_vec());

      if (requestType == XTRAScanKey::SCAN_FOR_READ) {
        // SCAN_FOR_READ: Validate all scanned tuples' versions
        // Any version change indicates potential phantom (insert/delete in range)
        if (xtra_global_helper->is_table_in_cxl(tableId)) {
          for (auto &row : scan_results) {
            char *cxl_row = reinterpret_cast<char *>(row.meta);
            DCHECK(cxl_row != nullptr);
            // Validate using the version recorded during scan
            bool valid = xtra_global_helper->validate(cxl_row, row.version);
            if (!valid) {
              txn.set_abort_reason(AbortReason::SCAN_TUPLE_VALIDATE_FAIL, tableId, partitionId);
              txn.abort_read_validation = true;
              return false;
            }
          }
        } else {
          DCHECK(partitioner.has_master_partition(partitionId));
          for (auto &row : scan_results) {
            DCHECK(row.meta != nullptr);
            bool valid = xtra_global_helper->validate_local(row.meta, row.version);
            if (!valid) {
              txn.set_abort_reason(AbortReason::SCAN_TUPLE_VALIDATE_FAIL, tableId, partitionId);
              txn.abort_read_validation = true;
              return false;
            }
          }
        }
      } else {
        // SCAN_FOR_UPDATE/INSERT/DELETE: Locks are acquired in Phase 1b.
        // No tuple validation needed here.
      }
    }

    return true;
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  Partitioner &partitioner;
  uint64_t max_tid = 0;
};
}  // namespace star

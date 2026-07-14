//
// Created by Yi Lu on 9/11/18.
//

#pragma once

#include <glog/logging.h>

#include <algorithm>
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

template <class Database>
class XTRA {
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

    // ==================== 2. Release Write Locks from ReadSet and ScanSet ====================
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
      return true;
    }

    if (!lock_and_validate(txn)) {
      abort(txn, messages);
      return false;
    }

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

    // TODO: Fix insert commit ordering bug.
    // Current flow validates read/leaf versions before insert placeholders are reserved,
    // which can miss rw-dependencies with concurrent scan/predicate transactions.
    // Refactor into reserve-before-validate and publish-after-validate:
    //   lock writes -> reserve inserts(invalid placeholders) -> validate -> publish(valid=true).
    if (!apply_inserts(txn)) {
      abort(txn, messages);
      return false;
    }

    // sync_messages(txn);

    // commit deletes (driven by scanSet)
    apply_scan_deletes(txn);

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

    return true;
  }

  void write_and_replicate(TransactionType &txn, uint64_t commit_tid) {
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
          uint64_t version = CoordSlot::getVersion(writeKey.get_meta_word());
          xtra_global_helper->remote_update(cxl_row, value, value_size, version + 1);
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
      std::vector<ITable::row_entity> &scan_results =
          *reinterpret_cast<std::vector<ITable::row_entity> *>(scanKey.get_scan_res_vec());

      // write
      if (scanKey.get_request_type() == XTRAScanKey::SCAN_FOR_UPDATE) {
        auto table = db.find_table(tableId, partitionId);
        if (xtra_global_helper->is_table_in_cxl(tableId)) {
          for (auto i = 0u; i < scan_results.size(); i++) {
            char *cxl_row = reinterpret_cast<char *>(scan_results[i].meta);
            XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(cxl_row);
            auto value_size = table->value_size();
            xtra_global_helper->remote_update(cxl_row, smeta->data, value_size);
          }
        } else {
          DCHECK(partitioner.has_master_partition(partitionId));
          for (auto i = 0u; i < scan_results.size(); i++) {
            auto key = reinterpret_cast<const void *>(scan_results[i].key);
            auto value = scan_results[i].data;
            auto value_size = table->value_size();
            std::tuple<MetaDataType *, void *> row =
                std::make_tuple(scan_results[i].meta, scan_results[i].data);
            DCHECK(std::get<0>(row) != nullptr && std::get<1>(row) != nullptr);
            xtra_global_helper->update(row, value, value_size);
          }
        }
      }
    }
  }

  // XTRA does per-transaction commit; version only needs to be monotonic.
  uint64_t next_version(uint64_t cur_version) {
    return cur_version + 1;
  }

  /**
   * Staging-free logging: write log records directly to CXL memory without DRAM staging.
   * Worker threads construct redo log records directly in-place within their assigned
   * log buffers in the shared NHCC region, bypassing local DRAM staging.
   */
  void write_redo_logs_staging_free(TransactionType &txn, uint64_t commit_tid) {
    auto *cxl_logger = reinterpret_cast<CXLWALLogger *>(txn.get_logger());
    uint64_t entry_count = txn.writeSet.size() + txn.insertSet.size() + txn.deleteSet.size();
    if (cxl_logger == nullptr || entry_count == 0) {
      return;  // no logging
    }

    cxl_logger->reset_offset();
    cxl_logger->write_begin_record(commit_tid, entry_count);

    // Redo logging for updates (log_type = 0)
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

      uint64_t new_version = next_version(version);
      // Write directly to CXL without DRAM staging
      cxl_logger->write_log_record_direct(0, tableId, partitionId, new_version, key, key_size,
                                          value, value_size);
    }

    // TODO: write log records for scan_for_update

    // Redo logging for inserts (log_type = 1)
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

      uint64_t new_version = next_version(version);
      // Write directly to CXL without DRAM staging
      cxl_logger->write_log_record_direct(1, tableId, partitionId, new_version, key, key_size,
                                          value, value_size);
    }

    // Redo logging for deletes (log_type = 2)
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

      uint64_t new_version = next_version(version);
      // Write directly to CXL without DRAM staging (no value for deletes)
      cxl_logger->write_log_record_direct(2, tableId, partitionId, new_version, key, key_size,
                                          nullptr, 0);
    }

    cxl_logger->write_begin_record(commit_tid, entry_count);
    cxl_logger->sync();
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

      // Build log record in DRAM buffer with same binary format as staging-free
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

    // TODO: write log records for scan_for_update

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

      // Build log record in DRAM buffer with same binary format as staging-free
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

      // Build log record in DRAM buffer with same binary format as staging-free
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
      auto table = db.find_table(tableId, partitionId);

      uint64_t new_version = INVALID_VERSION;
      if (inc_version) {
        new_version = next_version(CoordSlot::getVersion(readKey.get_meta_word()));
      }

      if (xtra_global_helper->is_table_in_cxl(tableId)) {
        char *cxl_row = readKey.get_cached_cxl_row();
        DCHECK(cxl_row != nullptr);

        xtra_global_helper->remote_write_lock_release(cxl_row, table->value_size(), new_version,
                                                      tableId, partitionId, readKey.get_key(),
                                                      readKey.get_value());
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
      auto partitionId = scanKey.get_partition_id();
      auto table = db.find_table(tableId, partitionId);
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
          xtra_global_helper->remote_write_lock_release(row, table->value_size(), new_version);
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
  }

  // void sync_messages(TransactionType &txn, bool wait_response = true) {
  //   flush_outgoing_messages(txn);
  //   if (wait_response) {
  //     wait_for_pending_responses(txn);
  //   }
  // }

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
        DCHECK(reinterpret_cast<XTRAMetadataShared *>(cxl_row)->get_valid_flag() == false);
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

  bool apply_inserts(TransactionType &txn) {
    // Insert placeholders first, then mark them valid after all inserts succeed.
    auto &insertSet = txn.insertSet;
    for (auto i = 0u; i < insertSet.size(); i++) {
      auto &insertKey = insertSet[i];
      DCHECK(insertKey.get_processed() == false);

      std::size_t table_id = insertKey.get_table_id();
      std::size_t partition_id = insertKey.get_partition_id();
      const void *key = insertKey.get_key();
      void *value = insertKey.get_value();
      bool insert_success = false;

      if (xtra_global_helper->is_table_in_cxl(table_id)) {
        // Insert into CXL table directly (shared table case)
        // The row is inserted with is_valid = false (placeholder),
        // and will be set valid during commit
        char *inserted_row = nullptr;
        insert_success = xtra_global_helper->insert_cxl_row(
            table_id, partition_id, key, value, inserted_row);
        insertKey.set_cached_cxl_row(inserted_row);
      } else {
        DCHECK(partitioner.has_master_partition(partition_id));
        ITable *table = this->db.find_table(table_id, partition_id);

        // Insert with is_valid = false, will be set valid during commit
        insert_success = table->insert(key, value, true);
      }

      if (!insert_success) {
        txn.abort_insert = true;
        return false;
      }
      insertKey.set_processed();
    }

    for (auto i = 0u; i < insertSet.size(); i++) {
      auto &insertKey = insertSet[i];
      DCHECK(insertKey.get_processed() == true);

      auto tableId = insertKey.get_table_id();
      auto partitionId = insertKey.get_partition_id();
      auto key = insertKey.get_key();

      if (xtra_global_helper->is_table_in_cxl(tableId)) {
        char *cxl_row = insertKey.get_cached_cxl_row();
        DCHECK(cxl_row != nullptr);
        xtra_global_helper->remote_modify_tuple_valid_bit(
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

    return true;
  }

  void apply_scan_deletes(TransactionType &txn) {
    auto &scanSet = txn.scanSet;
    for (auto i = 0u; i < scanSet.size(); i++) {
      auto &scanKey = scanSet[i];
      DCHECK(scanKey.get_processed() == true);

      if (scanKey.get_request_type() != XTRAScanKey::SCAN_FOR_DELETE) {
        continue;
      }

      auto tableId = scanKey.get_table_id();
      auto partitionId = scanKey.get_partition_id();
      std::vector<ITable::row_entity> &scan_results =
          *reinterpret_cast<std::vector<ITable::row_entity> *>(scanKey.get_scan_res_vec());
      DCHECK(scan_results.size() > 0);

      if (xtra_global_helper->is_table_in_cxl(tableId)) {
        for (auto i = 0u; i < scan_results.size(); i++) {
          auto key = reinterpret_cast<const void *>(scan_results[i].key);
          auto cxl_row = reinterpret_cast<char *>(scan_results[i].meta);
          DCHECK(cxl_row != nullptr);

          xtra_global_helper->remote_modify_tuple_valid_bit(cxl_row, false);
          bool success = xtra_global_helper->remove_cxl_row(tableId, partitionId, key, cxl_row);
          DCHECK(success == true);
        }
      } else {
        DCHECK(partitioner.has_master_partition(partitionId));
        auto table = db.find_table(tableId, partitionId);

        for (auto i = 0u; i < scan_results.size(); i++) {
          auto key = reinterpret_cast<const void *>(scan_results[i].key);
          MetaDataType *meta = scan_results[i].meta;
          DCHECK(meta != nullptr);
          xtra_global_helper->modify_tuple_valid_bit(meta, false);
          bool success = table->remove(key);
          DCHECK(success == true);
        }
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

      if (xtra_global_helper->is_table_in_cxl(tableId)) {
        char *cxl_row = readKey.get_cached_cxl_row();
        DCHECK(cxl_row != nullptr);

        // Try to acquire write lock, verify version matches execution phase
        lock_success = xtra_global_helper->remote_try_write_lock(
            tableId, partitionId, cxl_row, expected_meta_word);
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
        if (is_cxl) {
          lock_success = xtra_global_helper->remote_try_write_lock(
              tableId, partitionId, reinterpret_cast<char *>(row.meta), row.version);
        } else {
          lock_success = xtra_global_helper->local_try_write_lock(row.meta, row.version);
        }
        if (!lock_success) {
          txn.set_abort_reason(AbortReason::WRITE_LOCK_FAIL, tableId, partitionId);
          txn.abort_lock = true;
          return false;
        }
        row.locked = true;
      }

      if (context.enable_phantom_detection && scanKey.get_has_next_row()) {
        DCHECK(scanKey.get_next_row_ptr() != nullptr);
        if (is_cxl) {
          lock_success = xtra_global_helper->remote_try_write_lock(
              tableId, partitionId, scanKey.get_next_row_ptr(), INVALID_VERSION);
        } else {
          lock_success = xtra_global_helper->local_try_write_lock(
              reinterpret_cast<MetaDataType *>(scanKey.get_next_row_ptr()), INVALID_VERSION);
        }
        if (!lock_success) {
          txn.set_abort_reason(AbortReason::WRITE_LOCK_FAIL, tableId, partitionId);
          txn.abort_lock = true;
          return false;
        }
        scanKey.set_next_row_locked();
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

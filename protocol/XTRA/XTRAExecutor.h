//
// Created by Yi Lu on 9/11/18.
//

#pragma once

#include "common/CCHashTable.h"
#include "common/CCSet.h"
#include "core/Executor.h"
#include "protocol/Pasha/MigrationManager.h"
#include "protocol/Pasha/MigrationManagerFactory.h"
#include "protocol/Pasha/SCCManager.h"
#include "protocol/Pasha/SCCManagerFacrtory.h"
#include "protocol/XTRA/XTRA.h"
#include "protocol/XTRA/XTRAHelper.h"

namespace star {
template <class Workload>
class XTRAExecutor : public Executor<Workload, XTRA<typename Workload::DatabaseType>>

{
 public:
  using base_type = Executor<Workload, XTRA<typename Workload::DatabaseType>>;

  using WorkloadType = Workload;
  using ProtocolType = XTRA<typename Workload::DatabaseType>;
  using DatabaseType = typename WorkloadType::DatabaseType;
  using TransactionType = typename WorkloadType::TransactionType;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using MessageType = typename ProtocolType::MessageType;
  using MessageFactoryType = typename ProtocolType::MessageFactoryType;
  using MessageHandlerType = typename ProtocolType::MessageHandlerType;
  using AbortReason = typename TransactionType::AbortReason;

  using StorageType = typename WorkloadType::StorageType;

  XTRAExecutor(std::size_t host_id, std::size_t id, DatabaseType &db,
               const ContextType &context, std::atomic<uint32_t> &worker_status,
               std::atomic<uint32_t> &n_complete_workers,
               std::atomic<uint32_t> &n_started_workers)
      : base_type(host_id, id, db, context, worker_status, n_complete_workers,
                  n_started_workers) {
    // init CoordDirThreadId for the current worker thread
    star::InitCoordDirThreadId(context.host_id, context.worker_num, id);

    if (id == 0) {
      // create or retrieve the CXL tables
      std::vector<std::vector<CXLTableBase *>> &cxl_tbl_vecs =
          db.create_or_retrieve_cxl_tables(context);

      // init helper
      // xtra_global_helper is a per-process singleton used by all worker threads on this host.
      // It provides thread-safe helpers to: (1) access local tuples or CXL tuples,
      // (2) resolve CXL tuples via CXL indexes, and (3) take/release locks on CXL rows.
      xtra_global_helper = new XTRAHelper(host_id, context, cxl_tbl_vecs);
      DCHECK(xtra_global_helper != nullptr);

      // init migration manager
      uint64_t hw_cc_budget_per_host =
          (context.hw_cc_budget - CXL_EBR::max_ebr_retiring_memory) / context.host_num;
      LOG(INFO) << "total hardware budget = " << context.hw_cc_budget
                << " per host = " << hw_cc_budget_per_host;
      migration_manager = MigrationManagerFactory::create_migration_manager(
          context.protocol, context.migration_policy, context.host_id, context.partition_num,
          context.when_to_move_out, hw_cc_budget_per_host);

      // init software cache-coherence manager
      scc_manager = SCCManagerFactory::create_scc_manager(context.protocol, context.scc_mechanism);

      /*
       * XTRA requires its designated shared tables to be materialized in CXL
       * before workers start. This is mandatory protocol initialization, not
       * optional Pasha cache pre-migration, so "None" still initializes the
       * required non-partitioned table set. "All" remains available for the
       * existing full-table initialization mode.
       *
       * Fail before clearing local tables if any row cannot be initialized;
       * otherwise workers could observe a partially populated shared table.
       */
      std::size_t initialized_rows = 0;
      auto initialize_shared_row =
          [&](ITable *table, const void *key,
              const std::tuple<std::atomic<uint64_t> *, void *> &row,
              bool inc_ref_cnt) -> migration_result {
        auto result = migration_manager->move_row_in(table, key, row, inc_ref_cnt);
        CHECK(result == migration_result::SUCCESS)
            << "XTRA failed to initialize a required shared row"
            << ", table_id=" << table->tableID()
            << ", partition_id=" << table->partitionID()
            << ", migration_result=" << static_cast<int>(result);
        initialized_rows++;
        return result;
      };

      if (context.pre_migrate == "All") {
        LOG(INFO) << "XTRA initializes all tables in CXL shared memory";
        db.move_all_tables_into_cxl(initialize_shared_row);
      } else {
        CHECK(context.pre_migrate == "None" || context.pre_migrate == "NonPart")
            << "Unknown pre_migrate mode: " << context.pre_migrate;
        LOG(INFO) << "XTRA initializes required shared tables in CXL memory"
                  << " (mandatory; pre_migrate=" << context.pre_migrate << ")";
        db.move_non_part_tables_into_cxl(initialize_shared_row);
      }

      // Reuse the released local-table footprint for XTRA's address caches.
      auto cleared_counts = db.clear_local_tables();
      xtra_global_helper->set_cache_capacities(cleared_counts);
      LOG(INFO) << "XTRA shared-table initialization completed: " << initialized_rows
                << " rows initialized";

      // Discard any root-pointer cache line fetched while the shared indexes
      // were being initialized before allowing this process to access them.
      xtra_global_helper->refresh_index_roots();

      // Publish the initialized XTRA helper, managers, and CXL tables to other workers.
      xtra_global_helper->mark_shared_metadata_initialized();
      cxl_memory.print_stats();
    } else {
      // Non-zero workers wait until thread 0 finishes initializing the global helper and
      // related metadata so that subsequent CXL lookups/locks are safe.
      xtra_global_helper->wait_for_shared_metadata_initialization();
    }
  }

  ~XTRAExecutor() = default;

  void setupHandlers(TransactionType &txn) override {
    scan_images.reset();
    txn.scan_values = &scan_images;
    // OCC Execution Phase Handler:
    // All reads (including search_for_update) use optimistic reads without locking.
    // The version is recorded for later validation, and CXL row addresses are cached
    // for efficient locking during the validation phase.
    txn.occ_read_request_handler =
        [this, &txn](XTRARWKey &readKey, bool &success) -> uint64_t {
      // Extract fields from XTRARWKey
      std::size_t table_id = readKey.get_table_id();
      std::size_t partition_id = readKey.get_partition_id();
      const void *key = readKey.get_key();
      void *value = readKey.get_value();
      uint64_t meta_word = 0;

      if (xtra_global_helper->is_table_in_cxl(table_id)) {
        CHECK(readKey.get_local_index_read_bit() == false);

        // statistics
        this->n_remote_access.fetch_add(1);

        // multi-host transaction
        txn.distributed_transaction = true;

        char *cxl_row = nullptr;
        // OCC: Use optimistic read without locking for both read and write requests
        // Write locks will be acquired during the validation phase
        meta_word = xtra_global_helper->remote_occ_read(
            table_id, partition_id, key, value, cxl_row, success);
        CHECK(cxl_row != nullptr);
        // cache CXL row pointer for efficient locking in validation phase
        readKey.set_cached_cxl_row(cxl_row);
      } else {
        CHECK(this->partitioner->has_master_partition(partition_id) ||
              readKey.get_local_index_read_bit());

        // statistics
        this->n_local_access.fetch_add(1);

        ITable *table = this->db.find_table(table_id, partition_id);
        auto row = table->search(key);
        if (std::get<0>(row) == nullptr) {
          txn.set_abort_reason(AbortReason::SEARCH_MISS, table_id, partition_id);
          success = false;
          return 0;
        }
        readKey.set_cached_local_row(row);

        if (readKey.get_local_index_read_bit()) {
          // lock free, for read-only table
          success = true;
          return xtra_global_helper->read(
              row, value, table->value_size(), this->n_local_cxl_access);
        }

        // OCC: Use optimistic read without locking for both read and write requests
        // Write locks will be acquired during the validation phase
        meta_word = xtra_global_helper->local_occ_read(
            row, value, table->value_size(), success, this->n_local_cxl_access);
      }

      if (success) {
        readKey.set_meta_word(meta_word);
      } else {
        txn.set_abort_reason(AbortReason::OCC_READ_FAIL, table_id, partition_id);
      }

      return success ? meta_word : 0;
    };

    // OCC Scan Handler:
    // Uses optimistic reads without locking during execution phase.
    // Records version for each scanned tuple for phantom detection.
    // For write scans, we also record the next tuple to enable next-key locking
    // during the locking phase.
    txn.scan_request_handler = [this, &txn](XTRAScanKey &scanKey) -> bool {
      // Extract fields from XTRARWKey
      std::size_t table_id = scanKey.get_table_id();
      std::size_t partition_id = scanKey.get_partition_id();
      const void *min_key = scanKey.get_scan_min_key();
      const void *max_key = scanKey.get_scan_max_key();
      uint64_t limit = scanKey.get_scan_limit();
      int type = scanKey.get_request_type();
      const bool for_update = type == XTRAScanKey::SCAN_FOR_UPDATE;
      void *results = scanKey.get_scan_res_vec();
      bool lock_next_row = this->context.enable_phantom_detection && (type != XTRAScanKey::SCAN_FOR_READ);

      ITable *table = this->db.find_table(table_id, partition_id);
      std::vector<ITable::row_entity> &scan_results =
          *reinterpret_cast<std::vector<ITable::row_entity> *>(results);
      bool scan_success = true;

      auto observe_gap_leaf = [&](void *leaf_node, uint64_t leaf_version,
                                  bool is_cxl) {
        if (!scan_success) {
          return;
        }
        if (leaf_version == INVALID_VERSION) {
          txn.set_abort_reason(AbortReason::LEAF_VALIDATE_FAIL, table_id,
                               partition_id);
          scan_success = false;
          return;
        }
        if (this->context.enable_phantom_detection) {
          txn.record_leaf_node_version(leaf_node, leaf_version, is_cxl);
        }
      };

      if (xtra_global_helper->is_table_in_cxl(table_id)) {
        // OCC scan: read without locking, record leaf node versions for phantom detection
        void *last_leaf_ptr = nullptr;  // Track leaf transitions

        auto remote_scan_processor = [&](const void *key, void *cxl_row, bool is_last_tuple,
                                         void *leaf_node, uint64_t leaf_version) -> bool {
          if (!scan_success) {
            return true;  // should end
          }
          if (leaf_version == INVALID_VERSION || table->compare_key(key, min_key) < 0) {
            // OCC conflict: concurrent structural change can move smaller keys into this leaf.
            // End scan and force transaction retry instead of continuing.
            txn.set_abort_reason(AbortReason::LEAF_VALIDATE_FAIL, table_id, partition_id);
            scan_success = false;
            return true;  // should end
          }
          DCHECK(key != nullptr);
          DCHECK(cxl_row != nullptr);

          // Record leaf node version for phantom detection (CXL table)
          // Only record when we enter a new leaf node
          if (this->context.enable_phantom_detection && leaf_node != last_leaf_ptr) {
            txn.record_leaf_node_version(leaf_node, leaf_version, true);  // is_cxl = true
            last_leaf_ptr = leaf_node;
          }

          bool should_end = false;

          if (is_last_tuple == true) {
            should_end = true;
          } else if (limit != 0 && scan_results.size() == limit) {
            should_end = true;
          } else if (table->compare_key(key, max_key) > 0) {
            should_end = true;
          }

          // For read-only scans, leaf version validation is sufficient.
          // For write scans, we also capture the next tuple for next-key locking.
          if (should_end) {
            if (lock_next_row && !scanKey.get_has_next_row()) {
              scanKey.set_next_row_ptr(reinterpret_cast<char *>(cxl_row));
            }
            scan_success = true;
            return true;  // End scan
          }

          if (scan_results.size() > 0 &&
              table->compare_key(key, scan_results[scan_results.size() - 1].key) <= 0) {
            return false;
          }

          // OCC read: get version without locking
          bool read_success = false;
          auto *image = for_update ? txn.scan_values->allocate(table->value_size()) : nullptr;
          uint64_t version = xtra_global_helper->remote_occ_read(
              reinterpret_cast<char *>(cxl_row), image, table->value_size(), read_success);

          if (read_success) {
            // Record tuple with its version for later validation
            ITable::row_entity cur_row(key, table->key_size(),
                                       reinterpret_cast<ITable::MetaDataType *>(cxl_row),
                                       image ? image : static_cast<XTRAMetadataShared *>(cxl_row)->data,
                                       table->value_size(), version);
            scan_results.push_back(cur_row);
            return false;  // Continue scan
          } else {
            // OCC read failed (data being modified), abort scan
            txn.set_abort_reason(AbortReason::SCAN_OCC_READ_FAIL, table_id, partition_id);
            scan_success = false;
            return true;
          }
        };

        CXLTableBase *target_cxl_table =
            xtra_global_helper->get_cxl_table(table_id, partition_id);
        auto gap_leaf_observer = [&](void *leaf_node, uint64_t leaf_version) {
          observe_gap_leaf(leaf_node, leaf_version, true);
        };
        target_cxl_table->scanOCC(min_key, remote_scan_processor,
                                  gap_leaf_observer);

        return scan_success;
      } else {
        CHECK(this->partitioner->has_master_partition(partition_id));
        // OCC scan for local tables with leaf node version tracking
        void *last_leaf_ptr = nullptr;  // Track leaf transitions

        auto local_scan_processor = [&](const void *key, ITable::MetaDataType *meta_ptr,
                                        void *data_ptr, bool is_last_tuple,
                                        void *leaf_node, uint64_t leaf_version) -> bool {
          if (!scan_success) {
            return true;  // should end
          }
          if (leaf_version == INVALID_VERSION || table->compare_key(key, min_key) < 0) {
            // OCC conflict: concurrent structural change can move smaller keys into this leaf.
            // End scan and force transaction retry instead of continuing.
            txn.set_abort_reason(AbortReason::LEAF_VALIDATE_FAIL, table_id, partition_id);
            scan_success = false;
            return true;  // should end
          }
          DCHECK(key != nullptr);
          DCHECK(meta_ptr != nullptr);
          DCHECK(data_ptr != nullptr);

          // Record leaf node version for phantom detection (local table)
          // Only record when we enter a new leaf node
          if (this->context.enable_phantom_detection && leaf_node != nullptr &&
              leaf_node != last_leaf_ptr) {
            txn.record_leaf_node_version(leaf_node, leaf_version, false);  // is_cxl = false
            last_leaf_ptr = leaf_node;
          }

          bool should_end = false;

          if (is_last_tuple == true) {
            should_end = true;
          } else if (limit != 0 && scan_results.size() == limit) {
            should_end = true;
          } else if (table->compare_key(key, max_key) > 0) {
            should_end = true;
          }

          // For read-only scans, leaf version validation is sufficient.
          // For write scans, we also capture the next tuple for next-key locking.
          if (should_end) {
            if (lock_next_row && !scanKey.get_has_next_row()) {
              scanKey.set_next_row_ptr(reinterpret_cast<char *>(meta_ptr));
            }
            scan_success = true;
            return true;  // End scan
          }

          if (scan_results.size() > 0 &&
              table->compare_key(key, scan_results[scan_results.size() - 1].key) <= 0) {
            return false;
          }

          // OCC read: get version without locking
          std::tuple<ITable::MetaDataType *, void *> row_tuple(meta_ptr, data_ptr);
          bool read_success = false;
          auto *image = for_update ? txn.scan_values->allocate(table->value_size()) : nullptr;
          uint64_t version = xtra_global_helper->local_occ_read(
              row_tuple, image, table->value_size(), read_success, this->n_local_cxl_access);

          if (read_success) {
            // Record tuple with its version for later validation
            ITable::row_entity cur_row(key, table->key_size(), meta_ptr, data_ptr,
                                       table->value_size(), version);
            if (image) {
              cur_row.data = image;
            }
            scan_results.push_back(cur_row);
            return false;  // Continue scan
          } else {
            // OCC read failed, abort scan
            txn.set_abort_reason(AbortReason::SCAN_OCC_READ_FAIL, table_id, partition_id);
            scan_success = false;
            return true;
          }
        };

        auto gap_leaf_observer = [&](void *leaf_node, uint64_t leaf_version) {
          observe_gap_leaf(leaf_node, leaf_version, false);
        };
        table->scanOCC(min_key, local_scan_processor, gap_leaf_observer);
        return scan_success;
      }
    };

    txn.insert_request_handler = [this, &txn](XTRARWKey &insertKey) -> bool {
      return true;
    };

    txn.delete_request_handler = [this, &txn](XTRARWKey &deleteKey) -> bool {
      return true;
    };

    txn.process_incoming_messages = [this]() { return this->process_messages(); };
    txn.message_flusher = [this]() { this->flush_messages(); };
    txn.get_table = [this](std::size_t tableId, std::size_t partitionId) {
      return this->db.find_table(tableId, partitionId);
    };
    txn.set_logger(this->logger);
  }

 private:
  ScanBuffer scan_images;
};
}  // namespace star

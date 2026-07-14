//
// Created for XTRA protocol - only supports move in, no move out
//

#pragma once

#include "core/Table.h"
#include "protocol/Pasha/MigrationManager.h"
#include "stdint.h"

namespace star {

class PolicyXTRA : public MigrationManager {
 public:
  // XTRA only needs move_in function with 3 parameters
  // (no inc_ref_cnt, no migration_policy_meta)
  PolicyXTRA(std::function<migration_result(ITable *, const void *,
                                            const std::tuple<std::atomic<uint64_t> *, void *> &)>
                 move_from_partition_to_shared_region,
             const std::string when_to_move_out_str)
      : MigrationManager(
            // Wrap the 3-parameter function to match the 5-parameter interface
            [move_from_partition_to_shared_region](
                ITable *table, const void *key,
                const std::tuple<std::atomic<uint64_t> *, void *> &row, bool inc_ref_cnt,
                void *&migration_policy_meta) -> migration_result {
              return move_from_partition_to_shared_region(table, key, row);
            },
            // XTRA doesn't support move_out, provide a dummy function
            [](ITable *, const void *, const std::tuple<std::atomic<uint64_t> *, void *> &) -> bool {
              CHECK(0);
            },
            // XTRA doesn't need delete_and_update_next_key_info, provide a dummy function
            [](ITable *, const void *, bool, bool &, void *&) -> bool { CHECK(0); },
            when_to_move_out_str) {}

  // XTRA doesn't need any migration policy metadata
  void init_migration_policy_metadata(void *migration_policy_meta, ITable *table, const void *key,
                                      const std::tuple<MetaDataType *, void *> &row,
                                      uint64_t metadata_size) override {
    // Do nothing - XTRA doesn't maintain any policy metadata
    CHECK(0);
  }

  // XTRA only supports move in
  migration_result move_row_in(ITable *table, const void *key,
                               const std::tuple<MetaDataType *, void *> &row,
                               bool inc_ref_cnt) override {
    void *migration_policy_meta = nullptr;
    return move_from_partition_to_shared_region(table, key, row, inc_ref_cnt,
                                                migration_policy_meta);
  }

  // XTRA doesn't support move out - always return false
  bool move_row_out(uint64_t partition_id) override { CHECK(0); }

  // XTRA doesn't support delete and move out
  bool delete_specific_row_and_move_out(ITable *table, const void *key,
                                        bool is_delete_local) override {
    CHECK(0);
  }

  // XTRA doesn't need to track row access
  void access_row(void *migration_policy_meta, uint64_t partition_id) override {
    // Do nothing
    CHECK(0);
  }
};

}  // namespace star

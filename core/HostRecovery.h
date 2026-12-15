#pragma once

#include <atomic>
#include <chrono>
#include <map>
#include <vector>

#include "common/CXLCacheOps.h"
#include "common/CXL_EBR.h"
#include "common/CoordDir.h"
#include "common/WALLogger.h"
#include "protocol/XTRA/XTRAHelper.h"

namespace star {

inline uint64_t recovery_time_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// Only externally confirmed failures enter Fenced. No survivor infers failure
// from elapsed time. The control words, like the CoordSlots, require HCC.
struct HostRecoveryControl {
  static constexpr size_t kMaxHosts = CXL_EBR::max_host_num;
  enum State : uint64_t { Init, Ready, Alive, Fenced, Recovered };

  struct alignas(64) HostWord : std::atomic<uint64_t> {
    HostWord() : std::atomic<uint64_t>(0) {}
  };
  HostWord state[kMaxHosts];
  alignas(64) std::atomic<uint64_t> recovery_lock{0};
  HostWord fenced_at_ns[kMaxHosts];
  uint32_t hosts;
  uint32_t workers;

  HostRecoveryControl(uint32_t hosts, uint32_t workers) : hosts(hosts), workers(workers) {}

#ifdef XTRA_RECOVERY_FAULT_INJECT
  std::atomic<bool> recovery_unlocked{false};
  std::atomic<bool> done[kMaxHosts]{};
  std::atomic<bool> snapshot_taken{false};
#endif

  // Low byte is owner + 1 (zero when idle). Preserve the generation on
  // release so even a delayed contender must replace the precise observed token.
  uint64_t try_acquire(uint32_t host) {
    uint64_t observed = recovery_lock.load();
    uint32_t owner = observed & 0xff;
    if (owner && state[owner - 1].load() != Fenced) {
      return 0;
    }
    uint64_t token = ((observed & ~uint64_t(0xff)) + 256) | (host + 1);
    return recovery_lock.compare_exchange_strong(observed, token) ? token : 0;
  }

  void release(uint64_t token) {
    const uint64_t idle = token & ~uint64_t(0xff);
    CHECK(recovery_lock.compare_exchange_strong(token, idle));
  }
};

// The shared table directory is indexed by (table, partition). Bind only
// schemas whose index structure is immutable for the entire transaction run.
class RecoveryTables {
 public:
  using Row = XTRAMetadataShared;
  using Index = boost::interprocess::offset_ptr<void>;
  struct Schema {
    size_t key_size = 0;
    size_t value_size = 0;
    Row *(*lookup)(void *, const void *, uint64_t &) = nullptr;
  };

  bool is_shared(size_t table) const {
    return table < schemas.size() && schemas[table].lookup != nullptr;
  }

  template <class Table>
  void add() {
    using TreeTable = CXLTableBTreeOLC_NHCC<typename Table::key, typename Table::KeyComparator>;
    const auto id = Table::tableID;
    CHECK(!is_shared(id));
    if (id >= schemas.size()) {
      schemas.resize(id + 1);
    }
    schemas[id] = {sizeof(typename Table::key), sizeof(typename Table::value),
                   [](void *index, const void *bytes, uint64_t &plain_key) -> Row * {
                     typename Table::key key;
                     memcpy(&key, bytes, sizeof(key));
                     plain_key = key.get_plain_key();
                     typename TreeTable::BTreeOLCValue value;
                     auto *tree = static_cast<typename TreeTable::CXLBTree *>(index);
                     return tree->lookupImmutable(key, value)
                                ? static_cast<Row *>(value.row.get())
                                : nullptr;
                   }};
  }

  void attach(size_t partition_count) {
    partitions = partition_count;
    indexes = static_cast<Index *>(CXLMemory::get_root(CXLMemory::cxl_data_migration_root_index));
    CHECK(indexes);
    cxl_invalidate_range_before_read(indexes, schemas.size() * partitions * sizeof(Index));
  }

  Row *lookup(size_t table, size_t partition, const void *key, uint64_t &plain_key) const {
    CHECK(is_shared(table));
    CHECK_LT(partition, partitions);
    auto *index = indexes[table * partitions + partition].get();
    CHECK(index);
    auto *row = schemas[table].lookup(index, key, plain_key);
    CHECK(row) << "Missing shared row for table " << table << " partition " << partition;
    return row;
  }

  std::vector<Schema> schemas;
  size_t partitions = 0;
  Index *indexes = nullptr;
};

#ifdef XTRA_RECOVERY_FAULT_INJECT
void recovery_test_after_unlock(HostRecoveryControl &control, size_t slot, size_t rows);
#endif

class HostRecovery {
 public:
  using Clock = std::chrono::steady_clock;
  using Record = CXLWALLogger::RedoRecord;

  HostRecoveryControl *control = nullptr;
  CXLWALLogger *logs = nullptr;
  RecoveryTables tables;
  uint32_t host = 0;

  void poll() {
    for (uint32_t failed = 0; failed < control->hosts; ++failed) {
      if (control->state[failed].load() != HostRecoveryControl::Fenced) {
        continue;
      }
      auto detected = recovery_time_ns();
      auto token = control->try_acquire(host);
      if (!token) {
        return;
      }
      // Another survivor could have completed this failure before our CAS.
      if (control->state[failed].load() == HostRecoveryControl::Fenced) {
        recover_failed_host(failed, token, detected);
      } else {
        control->release(token);
      }
    }
  }

 private:
  struct Update {
    XTRAMetadataShared *row;
    uint64_t plain_key;
    const Record *record;
  };

  struct HeldSlot {
    uint64_t word;
    std::vector<Update> updates;
  };
  using Slots = std::map<size_t, HeldSlot>;

  void group_redo(Slots &held, const std::vector<Record> &records) {
    for (auto &record : records) {
      auto &h = record.header;
      // Private DRAM records are part of the checksummed frame but have no
      // shared row or directory ownership for a survivor to restore.
      if (!tables.is_shared(h.table)) {
        continue;
      }
      const auto &schema = tables.schemas[h.table];
      CHECK_EQ(h.key_size, schema.key_size);
      CHECK_EQ(h.value_size, h.type == 2 ? 0 : schema.value_size);
      CHECK_LE(h.version, CoordSlot::kVersionMask);

      uint64_t plain_key, word;
      auto *row = tables.lookup(h.table, h.partition, record.key, plain_key);
      auto *slot = global_coord_dir->get_slot(row, word);
      auto it = held.find(global_coord_dir->get_slot_index(slot));
      if (it == held.end()) {
        // The failed worker or an earlier recoverer already released this
        // slot. A survivor may have committed another value in the meantime.
        continue;
      }
      CHECK_EQ(word, it->second.word);
      CHECK_EQ(h.version, CoordSlot::getVersion(word) + 1);
      it->second.updates.push_back({row, plain_key, &record});
    }
  }

  void apply(const Update &update) {
    auto *row = update.row;
    auto &record = *update.record;
    auto &h = record.header;
    const auto bytes = sizeof(*row) + tables.schemas[h.table].value_size;
    cxl_invalidate_range_before_read(row, bytes);
    CHECK(row->is_valid_for(update.plain_key) || (h.type != 0 && !row->is_valid()));
    if (h.type == 2) {
      row->clear_valid();
    } else {
      memcpy(row->data, record.value, h.value_size);
      if (h.type == 1) {
        row->set_valid(update.plain_key);
      }
    }
    cxl_writeback_range_no_fence(row, bytes);
  }

  void recover_failed_host(uint32_t failed, uint64_t token, uint64_t detected) {
    const auto begin = Clock::now();
    const auto count = control->workers;
    std::vector<Slots> workers(count);
    size_t slots_held = 0, redone = 0, aborted = 0, rows = 0;
    global_coord_dir->scan_held_slots(failed, count,
                                      [&](uint32_t worker, size_t index, uint64_t word) {
                                        workers[worker].emplace(index, HeldSlot{word, {}});
                                        ++slots_held;
                                      });
    const auto scanned = Clock::now();
    for (uint32_t worker = 0; worker < count; ++worker) {
      auto &held = workers[worker];
      if (held.empty()) {
        continue;
      }
      std::vector<Record> records;
      if (logs[failed * count + worker].read_frame(records)) {
        group_redo(held, records);
      }

      for (auto &[index, slot] : held) {
        if (slot.updates.empty()) {
          CHECK(global_coord_dir->abort_unlock(index, slot.word));
          ++aborted;
          continue;
        }
        // Retain the original writer throughout replay. If we fail, the
        // next scan will find this entire group until the final CAS succeeds.
        CHECK_EQ(global_coord_dir->slot_at(index)->word.load(), slot.word);
        for (auto &update : slot.updates) {
          apply(update);
          ++rows;
        }
        _mm_sfence();
        CHECK(global_coord_dir->redo_unlock(index, slot.word));
        ++redone;
#ifdef XTRA_RECOVERY_FAULT_INJECT
        recovery_test_after_unlock(*control, index, slot.updates.size());
#endif
      }
    }
    auto fenced = control->fenced_at_ns[failed].load();
    control->state[failed].store(HostRecoveryControl::Recovered);
    control->release(token);
    const auto end = Clock::now();
    const double detection_ms = fenced ? (int64_t(detected) - int64_t(fenced)) / 1e6 : 0;
    const auto ms = [](auto d) { return std::chrono::duration<double, std::milli>(d).count(); };
    LOG(INFO) << "XTRA_HOST_RECOVERY failed_host=" << failed << " recoverer=" << host
              << " slots_held=" << slots_held << " slots_redone=" << redone
              << " slots_aborted=" << aborted << " rows_redone=" << rows
              << " fence_to_detect_ms=" << detection_ms << " cd_scan_ms=" << ms(scanned - begin)
              << " wal_redo_ms=" << ms(end - scanned) << " total_ms=" << ms(end - begin)
              << " total_takeover_ms=" << detection_ms + ms(end - begin)
              << " generation=" << (token >> 8);
  }
};

}  // namespace star

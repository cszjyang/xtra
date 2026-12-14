//
// Created by Yi Lu on 9/11/18.
//

#pragma once

#include <atomic>
#include <boost/interprocess/offset_ptr.hpp>
#include <list>
#include <limits>
#include <memory>
#include <tuple>

#include "common/CCHashTable.h"
#include "common/CCSet.h"
#include "common/CXLCacheOps.h"
#include "common/CXLMemory.h"
#include "common/CXL_EBR.h"
#include "common/KVS.h"
#include "common/CoordDir.h"
#include "common/Time.h"
#include "core/CXLTable.h"
#include "core/Context.h"
#include "core/Table.h"
#include "glog/logging.h"
#include "protocol/Pasha/MigrationManager.h"
#include "protocol/XTRA/XTRARWKey.h"

namespace star {

/**
 * XTRAMetadataLocal: OCC-style metadata for local tables
 *
 * Uses a single atomic uint64_t to store version, write lock, and valid flag.
 * This enables true OCC: lock-free reads, CAS-based write lock acquisition.
 *
 * Bit layout (version aligned with CoordSlot):
 * [version bits 63..12][unused 11..10][write lock 9][reserved 8..1][valid 0]
 *
 * Layout detail:
 * - Bits 12-63: Version counter (52 bits, same offset/mask as CoordSlot)
 * - Bits 10-11: Unused
 * - Bits 1-8 : Reserved
 * - Bit 9    : Write lock (local only)
 * - Bit 0    : Valid flag (1 = valid, 0 = invalid/placeholder)
 */
struct XTRAMetadataLocal {
  // Bit layout constants
  static constexpr uint64_t VALID_BIT_MASK = 1ULL;
  static constexpr uint64_t VERSION_SHIFT = CoordSlot::kVersionOffset;
  static constexpr uint64_t VERSION_MASK = CoordSlot::kVersionMask;

  std::atomic<uint64_t> meta_word{0};

  XTRAMetadataLocal() : meta_word(0) {}

  // Helper functions for bit manipulation
  static bool is_valid(uint64_t value) {
    return (value & VALID_BIT_MASK) != 0;
  }

  static uint64_t get_version(uint64_t value) {
    return CoordSlot::getVersion(value);
  }

  static uint64_t make_meta_word(uint64_t version, bool valid, bool write_locked) {
    uint64_t result = ((version & VERSION_MASK) << VERSION_SHIFT) |
                      (valid ? VALID_BIT_MASK : 0);
    if (write_locked) {
      result |= (1ULL << 9);  // Set write lock bit (bit 9)
    }
    return result;
  }

  // Set valid flag atomically
  // Note: Caller must hold write lock (or tuple is invisible). Order defaults to relaxed;
  // callers can request release when making an inserted tuple visible.
  void set_valid(std::memory_order order = std::memory_order_relaxed) {
    meta_word.fetch_or(VALID_BIT_MASK, order);
  }

  // Clear valid flag atomically
  // Note: Caller must hold write lock. Order defaults to relaxed because unlock publishes.
  void clear_valid(std::memory_order order = std::memory_order_relaxed) {
    meta_word.fetch_and(~VALID_BIT_MASK, order);
  }

  bool get_valid() const {
    return is_valid(meta_word.load(std::memory_order_relaxed));
  }
};

struct XTRAMetadataShared {
  // The evaluated key domains exclude this value. It marks an invalid row while
  // leaving UINT64_MAX available to workload-defined upper-bound sentinels.
  static constexpr uint64_t kInvalidRowKey =
      std::numeric_limits<uint64_t>::max() - 1;

  XTRAMetadataShared() = default;

  bool is_valid() const { return plain_key != kInvalidRowKey; }

  bool is_valid_for(uint64_t expected_plain_key) const {
    DCHECK(expected_plain_key != kInvalidRowKey);
    return plain_key == expected_plain_key;
  }

  static void check_supported_plain_key(uint64_t candidate) {
    CHECK(candidate != kInvalidRowKey)
        << "Plain key " << candidate << " is reserved for invalid XTRA shared rows";
  }

  void set_valid(uint64_t new_plain_key) {
    check_supported_plain_key(new_plain_key);
    plain_key = new_plain_key;
  }

  void clear_valid() { plain_key = kInvalidRowKey; }

  uint64_t plain_key{kInvalidRowKey};

  char data[];
};

static_assert(sizeof(XTRAMetadataShared) == sizeof(uint64_t),
              "Unexpected XTRAMetadataShared size");

uint64_t XTRAMetadataLocalInit(bool is_tuple_valid);

class XTRAHelper {
 public:
  using MetaDataType = std::atomic<uint64_t>;
  static constexpr uint64_t kReadWaitNs = 64000;

  // cxl_tbl_vecs is the process-local view mapping [tableID][partitionID]
  // to CXL index/table objects. It is built from the shared cxl_table_ptrs
  // directory during DB initialization.
  XTRAHelper(std::size_t host_id, Context context,
             std::vector<std::vector<CXLTableBase *>> &cxl_tbl_vecs)
      : host_id(host_id), context(context), cxl_tbl_vecs(cxl_tbl_vecs) {
    // Defer cache initialization - will be done by set_cache_capacities()
    // after we know the actual record counts from cleared local tables
    cxl_address_cache.resize(cxl_tbl_vecs.size());
  }

  // Set cache capacities based on cleared local table record counts
  // Should be called after clear_local_tables() returns the record counts
  // cache_capacities: per-table record counts (indexed by table_id)
  void set_cache_capacities(const std::vector<std::size_t> &cache_capacities) {
    for (size_t i = 0; i < cxl_tbl_vecs.size() && i < cache_capacities.size(); ++i) {
      if (!cxl_tbl_vecs[i].empty() && cache_capacities[i] > 0) {
        // Get value size from the first partition (all partitions have same value size)
        size_t value_size = cxl_tbl_vecs[i][0]->value_size();
        // Use the cleared record count as cache capacity (matching local DRAM that was freed)
        size_t capacity = cache_capacities[i];
        cxl_address_cache[i] = std::make_unique<ShardedF14Cache_CLOCK<uint64_t, CacheEntry>>(
            64, capacity, value_size);
#ifdef ENABLE_ADDRESS_CACHE
        cxl_address_cache[i]->reserve_address_entries(capacity * context.host_num);
#endif
        LOG(INFO) << "Set cache capacity for table " << i << " to " << capacity
                  << " entries (value_size=" << value_size << ")";
      }
    }
  }

  void refresh_index_roots() {
    for (auto &table_partitions : cxl_tbl_vecs) {
      for (CXLTableBase *table : table_partitions) {
        if (table != nullptr) {
          table->refresh_index_root();
        }
      }
    }
  }

  // Read from local table (non-shared table only)
  // This is a lock-free read for read-only tables (local index read)
  uint64_t read(const std::tuple<MetaDataType *, void *> &row, void *dest, std::size_t size,
                std::atomic<uint64_t> &local_cxl_access) {
    MetaDataType &meta = *std::get<0>(row);
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());
    void *src = std::get<1>(row);
    // Read-only table: no concurrent writes. Single read is sufficient.
    uint64_t meta_word_value = lmeta->meta_word.load(std::memory_order_relaxed);
    DCHECK(XTRAMetadataLocal::is_valid(meta_word_value));
    DCHECK(!is_write_locked(meta_word_value));

    std::memcpy(dest, src, size);
    return remove_lock_bit(meta_word_value);
  }

  // Update local table (non-shared table only)
  // Assumes write lock is already held by caller (OCC validation phase)
  void update(const std::tuple<MetaDataType *, void *> &row, const void *value,
              std::size_t value_size) {
    MetaDataType &meta = *std::get<0>(row);
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());
    void *data_ptr = std::get<1>(row);

    // Verify we hold the write lock
    DCHECK(is_write_locked(lmeta->meta_word.load(std::memory_order_relaxed)));
    DCHECK(XTRAMetadataLocal::is_valid(lmeta->meta_word.load(std::memory_order_relaxed)));

    // Update local data (no locking needed, we hold write lock)
    std::memcpy(data_ptr, value, value_size);
  }

  // Update CXL table (shared table only)
  // row: pointer to XTRAMetadataShared in CXL
  void remote_update(char *row, const void *value, std::size_t value_size) {
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(row);
    void *data_ptr = smeta->data;

    // The caller owns the corresponding CoordSlot for writing.
    DCHECK(smeta->is_valid());

    std::memcpy(data_ptr, value, value_size);
    // Defer completion so the transaction can fence all remote updates once.
    cxl_writeback_range_no_fence(row, sizeof(XTRAMetadataShared) + value_size);
  }

  void finish_remote_updates() {
    _mm_sfence();
  }

  /**
   * Local meta_word layout (matches CoordSlot version offset):
   * [version bits 63..12][unused 11..10][write lock 9][reserved 8..1][valid 0]
   */

  static bool has_reserved_meta_bits(uint64_t value) {
    return value & (RESERVED_BIT_MASK << RESERVED_BIT_OFFSET);
  }

  static bool is_write_locked(uint64_t value) {
    return value & (WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
  }

  // ==================== OCC Read Functions (Execution Phase) ====================
  // These functions read data without acquiring locks, recording version for later validation.
  // Used in the pure OCC execution phase where no locks are held until validation.

  // OCC read from local table without locking (execution phase)
  // Returns version (meta_word without lock bits) for later validation
  // This is a true lock-free OCC read - no latch/lock is acquired
  uint64_t local_occ_read(const std::tuple<MetaDataType *, void *> &row, void *dest,
                          std::size_t size, bool &success,
                          std::atomic<uint64_t> &local_cxl_access) {
    MetaDataType &meta = *std::get<0>(row);
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());
    void *src = std::get<1>(row);

    // Step 1: Read meta_word atomically (version + lock bits + valid)
    uint64_t meta_word_before = lmeta->meta_word.load(std::memory_order_acquire);

    // Check valid flag
    if (!XTRAMetadataLocal::is_valid(meta_word_before)) {
      success = false;
      return 0;
    }

    // Only execution-phase reads may wait. The writer can delete the row.
    if (context.xtra_read_wait && is_write_locked(meta_word_before)) {
      const auto deadline = Time::now() + kReadWaitNs;
      do {
        _mm_pause();
        meta_word_before = lmeta->meta_word.load(std::memory_order_acquire);
      } while (is_write_locked(meta_word_before) && Time::now() < deadline);
      if (!XTRAMetadataLocal::is_valid(meta_word_before)) {
        success = false;
        return 0;
      }
    }
    if (is_write_locked(meta_word_before)) {
      success = false;
      return 0;
    }

    // Step 2: Read the data
    if (dest != nullptr) {
      std::memcpy(dest, src, size);
    }

    // Step 3: Re-read meta_word and validate (check for concurrent modification)
    uint64_t meta_word_after = lmeta->meta_word.load(std::memory_order_acquire);

    // If write lock was acquired during our read, or version changed, fail
    if (is_write_locked(meta_word_after) || remove_lock_bit(meta_word_before) != remove_lock_bit(meta_word_after)) {
      success = false;
      return 0;
    }

    success = true;
    return remove_lock_bit(meta_word_after);
  }

  // ==================== OCC Locking Functions (Validation Phase) ====================
  // These functions acquire locks during the validation phase of OCC.

  // Try to acquire write lock on local table during validation phase using CAS
  // expected_version: version recorded during execution phase (meta_word without lock bits)
  // Returns true if lock acquired and version matches
  // This is lock-free - uses CAS to atomically validate version and acquire lock
  bool local_try_write_lock(MetaDataType *meta_ptr, uint64_t expected_version) {
    MetaDataType &meta = *meta_ptr;
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());

    // Read current meta_word - relaxed is sufficient since CAS will re-validate
    uint64_t current_meta_word = lmeta->meta_word.load(std::memory_order_relaxed);

    // Check valid flag
    if (!XTRAMetadataLocal::is_valid(current_meta_word)) {
      return false;
    }

    // Check version matches (compare without lock bits)
    if (expected_version != INVALID_VERSION &&
        expected_version != remove_lock_bit(current_meta_word)) {
      // skip version check if expected_version is INVALID_VERSION
      return false;
    }

    DCHECK(!has_reserved_meta_bits(current_meta_word));
    if (is_write_locked(current_meta_word)) {
      return false;
    }

    // Try to acquire write lock via CAS
    // expected_meta_word should be: current version + valid bit (no lock bits)
    // new_meta_word should be: same but with write lock bit set
    // Success: acquire ensures subsequent reads see data written before lock was released
    // Failure: relaxed is sufficient, we just abort
    uint64_t expected_meta_word = current_meta_word;  // Should have no lock bits
    uint64_t new_meta_word = expected_meta_word | (WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);

    if (lmeta->meta_word.compare_exchange_strong(expected_meta_word, new_meta_word,
                                                 std::memory_order_acquire,
                                                 std::memory_order_relaxed)) {
      return true;
    }

    // CAS failed - either version changed or lock was acquired by another thread
    return false;
  }

  // ==================== OCC Read for CXL (Execution Phase) ====================
  // OCC read from CXL table without locking (execution phase)
  // Returns: the full CoordSlot snapshot for later validation, or 0 if failed
  uint64_t remote_occ_read(char *row, void *dest, std::size_t size, bool &success) {
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(row);
    void *src = smeta->data;
    bool needRestart = false;
    success = false;

    std::size_t total_size = sizeof(XTRAMetadataShared) + size;

    // OCC read: get version without acquiring write lock
    uint64_t meta_word = global_coord_dir->readVersionOrRestart(
        smeta, needRestart, total_size, CoordDir::Domain::Data,
        context.xtra_read_wait ? kReadWaitNs : 0);
    if (needRestart)
      return 0;

    // Check row validity.
    if (!smeta->is_valid()) {
      return 0;
    }

    // Read the data
    if (dest != nullptr) {
      std::memcpy(dest, src, size);
    }

    // Validate version after reading to prevent TOCTOU
    global_coord_dir->validateVersionOrRestart(smeta, meta_word, needRestart);
    if (needRestart)
      return 0;

    success = true;
    return meta_word;
  }

  // ==================== OCC Locking for CXL (Validation Phase) ====================
  // Try to acquire CoordSlot writer ownership during the validation phase.
  // expected_meta_word: full CoordSlot snapshot recorded during execution
  // Returns true if writer ownership is held successfully. owns_coord_slot is
  // true only for the write-set entry responsible for the final release.
  //
  // Uses upgradeToWriteLockOrRestart for efficiency:
  // - Validates version AND acquires lock in a single atomic operation
  // - Avoids unnecessary lock acquisition if version doesn't match
  // - Handles Coordination Directory slot collisions owned by this thread
  bool remote_try_write_lock(char *row, std::size_t size,
                             uint64_t expected_meta_word,
                             bool &owns_coord_slot, bool allow_invalid = false,
                             uint64_t *locked_meta_word = nullptr) {
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(row);
    std::size_t total_size = sizeof(XTRAMetadataShared) + size;

    // Use upgradeToWriteLockOrRestart which validates version while acquiring lock
    // This is more efficient than writeLockOrRestart + manual version check
    uint64_t meta_word = expected_meta_word;
    bool needRestart = false;
    owns_coord_slot = global_coord_dir->txnUpgradeToWriteLockOrRestart(
        smeta, meta_word, needRestart, total_size);

    if (needRestart)
      return false;

    // Only the transaction reserving an insert can lock an invalid placeholder.
    if (!allow_invalid && !smeta->is_valid()) {
      if (owns_coord_slot) {
        global_coord_dir->writeUnlockAbort(smeta);
        owns_coord_slot = false;
      }
      return false;
    }

    if (locked_meta_word) {
      *locked_meta_word = meta_word;
    }
    return true;
  }

  // ==================== OCC Read with Caching for CXL (Execution Phase) ====================
  // OCC read from CXL table with caching, without acquiring locks (execution phase)
  // Caches the CXL row address for efficient validation phase locking
  // Returns: the full CoordSlot snapshot for later validation, or 0 if failed
  uint64_t remote_occ_read(std::size_t table_id, std::size_t partition_id, const void *key,
                           void *dest, char *&cxl_row, bool &success) {
    CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
    uint64_t plain_key = target_cxl_table->get_plain_key(key);
    std::size_t size = target_cxl_table->value_size();

    // Try cache first
    auto *cache = cxl_address_cache[table_id].get();
    CacheEntry cached_entry;
    using CacheLookupResult =
        ShardedF14Cache_CLOCK<uint64_t, CacheEntry>::LookupResult;
    CacheLookupResult cache_result = cache->get(plain_key, cached_entry, dest);
    bool cache_hit = cache_result != CacheLookupResult::kMiss;

    if (cache_hit) {
      cxl_row = cached_entry.address;
    } else {
      // Cache miss: search CXL table
      cxl_row = reinterpret_cast<char *>(target_cxl_table->search(key));
    }
    CHECK(cxl_row != nullptr);

    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(cxl_row);
    void *src = smeta->data;
    bool needRestart = false;
    success = false;

    // OCC read: get version without acquiring write lock
    uint64_t meta_word = global_coord_dir->readVersionOrRestart(
        smeta, needRestart, sizeof(XTRAMetadataShared) + size, CoordDir::Domain::Data,
        context.xtra_read_wait ? kReadWaitNs : 0);
    if (needRestart)
      return 0;

    // A cached address may outlive its index entry. Reject a mismatched row and
    // abort the current transaction; on retry, resolve the key through the CXL index.
    if (!smeta->is_valid_for(plain_key)) {
      if (cache_hit) {
        cache->erase(plain_key);
      }
      return 0;
    }

    // Extract version for cache
    uint64_t version = CoordSlot::getVersion(meta_word);

    // Read the data
    if (dest != nullptr) {
      bool use_cached_value =
          cache_result == CacheLookupResult::kValueCopied &&
          cached_entry.version == version;
      if (!use_cached_value) {
        // Slow path: read from CXL
        std::memcpy(dest, src, size);
        // Validate version after reading
        global_coord_dir->validateVersionOrRestart(smeta, meta_word, needRestart);
        if (needRestart)
          return 0;
        // Update cache
        cache->upsert(plain_key, CacheEntry(cxl_row, version), dest);
      }
    } else {
      // No data read, just validate version
      global_coord_dir->validateVersionOrRestart(smeta, meta_word, needRestart);
      if (needRestart)
        return 0;
      if (!cache_hit) {
        cache->upsert(plain_key, CacheEntry(cxl_row, version));
      }
    }

    success = true;
    return meta_word;
  }

  // Try to acquire write lock on CXL table with cached address (validation phase)
  // Uses cached cxl_row address from execution phase for efficiency
  bool remote_try_write_lock(std::size_t table_id, std::size_t partition_id,
                             char *cxl_row, uint64_t expected_meta_word,
                             bool &owns_coord_slot, bool allow_invalid = false,
                             uint64_t *locked_meta_word = nullptr) {
    CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
    std::size_t size = target_cxl_table->value_size();
    return remote_try_write_lock(cxl_row, size, expected_meta_word,
                                 owns_coord_slot, allow_invalid, locked_meta_word);
  }

  // Release write lock and update meta_word on local table (non-shared table only)
  // For shared tables, use remote_write_lock_release() instead
  // new_value: new version bits (without lock bits), or -1 to just clear lock bit
  void write_lock_release(MetaDataType *meta_ptr, uint64_t new_value = INVALID_VERSION) {
    MetaDataType &meta = *meta_ptr;
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());

    uint64_t old_value = lmeta->meta_word.load(std::memory_order_relaxed);
    DCHECK(!has_reserved_meta_bits(old_value));
    DCHECK(is_write_locked(old_value));

    if (new_value == INVALID_VERSION) {
      // Just clear write lock bit (abort case)
      new_value = old_value & ~(WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
    } else {
      // Preserve valid bit and replace version bits
      uint64_t valid_bit = old_value & XTRAMetadataLocal::VALID_BIT_MASK;
      uint64_t version = new_value & XTRAMetadataLocal::VERSION_MASK;
      new_value = (version << XTRAMetadataLocal::VERSION_SHIFT) | valid_bit;
    }

    DCHECK(!has_reserved_meta_bits(new_value));
    DCHECK(!is_write_locked(new_value));

    // Atomic store to release write lock
    lmeta->meta_word.store(new_value, std::memory_order_release);
  }

  // Release write lock on CXL table (shared table only)
  // new_value: version (pure version number without lock bits) to set after unlock,
  //            or -1 to abort without updating version
  void remote_write_lock_release(char *row, uint64_t new_value = INVALID_VERSION,
                                 std::size_t table_id = 0, std::size_t partition_id = 0,
                                 const void *key = nullptr, const void *value = nullptr,
                                 bool release_coord_slot = true) {
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(row);

    if (new_value != INVALID_VERSION) {
      if (key != nullptr && value != nullptr) {
        CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
        uint64_t plain_key = target_cxl_table->get_plain_key(key);
        // Cache the committed value before releasing this entry's CoordSlot.
        // new_value contains only version (no lock bits).
        cxl_address_cache[table_id]->upsert(plain_key, CacheEntry(row, new_value), value);
      }
    }

    if (!release_coord_slot) {
      return;
    }

    if (new_value != INVALID_VERSION) {
      global_coord_dir->writeUnlock(smeta);
    } else {
      global_coord_dir->writeUnlockAbort(smeta);
    }
  }

  // Validate that an optimistic CoordSlot snapshot is current.
  bool validate(char *row, uint64_t meta_word) {
    bool needRestart = false;
    global_coord_dir->validateVersionOrRestart(row, meta_word, needRestart);
    return !needRestart;
  }

  // Validate CXL B+tree leaf node version for OCC phantom detection
  // leaf_node: pointer to the CXL B+tree leaf node
  // expected_version: version recorded during scan
  // Returns true if version unchanged, false if leaf was modified (phantom detected)
  bool validate_leaf_node_version(void *leaf_node, uint64_t expected_version) {
    if (leaf_node == nullptr) {
      return true;  // No leaf node to validate
    }

    // Validate the leaf's CoordSlot snapshot selected by its CXL address.
    bool needRestart = false;
    global_coord_dir->validateVersionOrRestart(leaf_node, expected_version, needRestart,
                                               CoordDir::Domain::Index);
    return !needRestart;
  }

  // Validate local B+tree leaf node version for OCC phantom detection
  // leaf_node: pointer to the local B+tree leaf node (btreeolc::NodeBase)
  // expected_version: version recorded during scan
  // Returns true if version unchanged, false if leaf was modified (phantom detected)
  bool validate_local_leaf_node_version(void *leaf_node, uint64_t expected_version) {
    if (leaf_node == nullptr) {
      return true;  // No leaf node to validate
    }

    // Local B+tree nodes inherit from btreeolc::LatchBase which has std::atomic<uint64_t> word;
    // We can access word through the LatchBase pointer to check version
    btreeolc::LatchBase *latch = reinterpret_cast<btreeolc::LatchBase *>(leaf_node);
    uint64_t current_version = latch->word.load(std::memory_order_relaxed);

    // Version check: compare version bits (excluding reader count bits)
    // Use btreeolc::kVersionMask for consistency
    return ((expected_version ^ current_version) & btreeolc::kVersionMask) == 0;
  }

  // Validate local table version for OCC (lock-free)
  // version: version recorded during execution phase (meta_word without lock bits)
  // Returns true if version unchanged and not write-locked by another transaction
  bool validate_local(MetaDataType *meta_ptr, uint64_t version) {
    MetaDataType &meta = *meta_ptr;
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());

    // Lock-free read
    uint64_t current_meta_word = lmeta->meta_word.load(std::memory_order_acquire);

    // Fail if write locked (data may be inconsistent)
    if (is_write_locked(current_meta_word))
      return false;

    // Validate version matches
    return remove_lock_bit(current_meta_word) == version;
  }

  // Modify tuple valid bit on local table (non-shared table only)
  // For shared tables, use remote_set_tuple_valid() instead
  // Assumes write lock is held by caller, or tuple is currently invisible (insert placeholder).
  void modify_tuple_valid_bit(MetaDataType *meta_ptr, bool is_valid) {
    MetaDataType &meta = *meta_ptr;
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());

    uint64_t current_meta_word = lmeta->meta_word.load(std::memory_order_relaxed);
    DCHECK(XTRAMetadataLocal::is_valid(current_meta_word) == !is_valid);

    // Modify valid bit atomically
    if (is_valid) {
      // Publish inserted tuple: release ensures prior data writes are visible to readers.
      lmeta->set_valid(std::memory_order_release);
    } else {
      lmeta->clear_valid();
    }
  }

  void remote_set_tuple_valid(char *row, bool is_valid, bool is_insert = false,
                              std::size_t table_id = 0, std::size_t partition_id = 0,
                              const void *key = nullptr, const void *value = nullptr) {
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(row);

    // The caller owns the corresponding CoordSlot for writing.
    DCHECK(smeta->is_valid() == !is_valid);

    uint64_t plain_key = XTRAMetadataShared::kInvalidRowKey;
    if (is_valid) {
      CHECK(key != nullptr);
      CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
      plain_key = target_cxl_table->get_plain_key(key);
      smeta->set_valid(plain_key);
    } else {
      smeta->clear_valid();
      // The transaction fences the invalid header before releasing its slot.
      cxl_writeback_range_no_fence(smeta, sizeof(XTRAMetadataShared));
    }

    if (is_insert) {
      DCHECK(is_valid);
      cxl_writeback_range(smeta, sizeof(XTRAMetadataShared));
      CHECK(value != nullptr);
      // Use a conservative initial cache version; a mismatch forces a refresh.
      cxl_address_cache[table_id]->upsert(plain_key, CacheEntry(row, 0), value);
    }
  }

  static uint64_t remove_lock_bit(uint64_t value) {
    return value & ~((RESERVED_BIT_MASK << RESERVED_BIT_OFFSET) |
                     (WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET));
  }

  void mark_shared_metadata_initialized() { init_finished.store(1, std::memory_order_release); }

  void wait_for_shared_metadata_initialization() {
    while (init_finished.load(std::memory_order_acquire) == 0)
      ;
  }

  CXLTableBase *get_cxl_table(std::size_t table_id, std::size_t partition_id) {
    return cxl_tbl_vecs[table_id][partition_id];
  }

  bool is_table_in_cxl(std::size_t table_id) const {
    return table_id < cxl_tbl_vecs.size() && !cxl_tbl_vecs[table_id].empty();
  }

  std::size_t get_host_id() const { return host_id; }

  // used for modelling the overhead of always go through the CXL indexes for local search
  void model_cxl_search_overhead(const std::tuple<MetaDataType *, void *> &row,
                                 std::size_t table_id, std::size_t partition_id, const void *key) {
    CHECK(0);
  }

  bool remove_cxl_row(std::size_t table_id, std::size_t partition_id, const void *key, char *cxl_row) {
    CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
    bool success = target_cxl_table->remove(key, nullptr);
    DCHECK(success == true);

    // Remove from cache first (safe even if key doesn't exist)
    // This ensures cache consistency even in edge cases
    uint64_t plain_key = target_cxl_table->get_plain_key(key);
    cxl_address_cache[table_id]->erase(plain_key);

    // Free memory
    // Get metadata and data pointers BEFORE removing from index
    CHECK(cxl_row != nullptr);
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(cxl_row);

    // Free the entire contiguous block (metadata)
    size_t total_size = sizeof(XTRAMetadataShared) + target_cxl_table->value_size();
    cxl_memory.cxlalloc_free_wrapper(smeta, total_size, CXLMemory::METADATA_FREE);

    return success;
  }

  // Used during initialization to migrate a row from local HashMap to CXL shared region.
  // After initialization, shared tables exist only in CXL (local data is cleared).
  // Each table partition has one initializer, and transactions start only after
  // initialization completes, so row-level CoordDir ownership is unnecessary.
  migration_result move_from_hashmap_to_shared_region(ITable *table, const void *key,
                                                      const std::tuple<MetaDataType *, void *> &row) {
    MetaDataType &meta = *std::get<0>(row);
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());
    void *local_data = std::get<1>(row);
    migration_result res = migration_result::FAIL_OOM;

    // Verify initial state: during initialization, all tuples should be valid with no locks
    uint64_t local_meta_word = lmeta->meta_word.load(std::memory_order_relaxed);
    DCHECK(XTRAMetadataLocal::is_valid(local_meta_word));  // Only valid tuples exist during initialization
    DCHECK(!is_write_locked(local_meta_word));             // No locks during init
    DCHECK(!has_reserved_meta_bits(local_meta_word));      // Reserved bits remain clear

    // Allocate CXL memory: metadata with data in one contiguous block
    size_t total_size = sizeof(XTRAMetadataShared) + table->value_size();
    XTRAMetadataShared *smeta =
        reinterpret_cast<XTRAMetadataShared *>(cxl_memory.cxlalloc_malloc_wrapper(
            total_size, CXLMemory::METADATA_ALLOCATION));
    if (smeta == nullptr) {
      res = migration_result::FAIL_OOM;
      return res;
    }

    // Initialize CXL metadata with standard initial values
    new (smeta) XTRAMetadataShared();

    // Set the row key before exposing the row through the CXL index.
    smeta->set_valid(table->get_plain_key(key));

    // Copy data from local to CXL
    std::memcpy(smeta->data, local_data, table->value_size());

    // Insert into the CXL index
    CXLTableBase *target_cxl_table = cxl_tbl_vecs[table->tableID()][table->partitionID()];
    bool insert_ret = target_cxl_table->insert(key, smeta);
    DCHECK(insert_ret == true);

    cxl_writeback_range(smeta, sizeof(XTRAMetadataShared) + table->value_size());

    return migration_result::SUCCESS;
  }

  // Used during initialization to migrate a row from local BTree to CXL shared region.
  // After initialization, shared tables exist only in CXL (local data is cleared).
  // Each table partition has one initializer, and transactions start only after
  // initialization completes, so row-level CoordDir ownership is unnecessary.
  migration_result move_from_btree_to_shared_region(ITable *table, const void *key,
                                                    const std::tuple<MetaDataType *, void *> &row) {
    bool insert_ret = false;
    bool update_next_key_ret = false;
    migration_result res = migration_result::FAIL_OOM;

    auto move_in_processor = [&](const void *prev_key, void *prev_meta, void *prev_data,
                                 const void *cur_key, void *cur_meta, void *cur_data,
                                 const void *next_key, void *next_meta, void *next_data) {
      auto cur_lmeta = reinterpret_cast<XTRAMetadataLocal *>(cur_meta);

      // Verify initial state: during initialization, all tuples should be valid with no locks
      uint64_t local_meta_word = cur_lmeta->meta_word.load(std::memory_order_relaxed);
      DCHECK(XTRAMetadataLocal::is_valid(local_meta_word));  // Only valid tuples exist during init
      DCHECK(!is_write_locked(local_meta_word));             // No locks during init
      DCHECK(!has_reserved_meta_bits(local_meta_word));      // Reserved bits remain clear

      // Allocate CXL memory: metadata with data in one contiguous block
      size_t total_size = sizeof(XTRAMetadataShared) + table->value_size();
      XTRAMetadataShared *cur_smeta =
          reinterpret_cast<XTRAMetadataShared *>(cxl_memory.cxlalloc_malloc_wrapper(
              total_size, CXLMemory::METADATA_ALLOCATION));
      if (cur_smeta == nullptr) {
        res = migration_result::FAIL_OOM;
        return;
      }

      // Initialize CXL metadata with standard initial values
      new (cur_smeta) XTRAMetadataShared();

      // Set the row key before exposing the row through the CXL index.
      cur_smeta->set_valid(table->get_plain_key(cur_key));

      // Copy data from local to CXL
      std::memcpy(cur_smeta->data, cur_data, table->value_size());

      // Insert into the CXL index
      CXLTableBase *target_cxl_table = cxl_tbl_vecs[table->tableID()][table->partitionID()];
      insert_ret = target_cxl_table->insert(key, cur_smeta);
      DCHECK(insert_ret == true);

      cxl_writeback_range(cur_smeta, sizeof(XTRAMetadataShared) + table->value_size());

      res = migration_result::SUCCESS;
    };

    // Process the current key using BTree's search_and_update_next_key_info
    update_next_key_ret = table->search_and_update_next_key_info(key, move_in_processor);
    DCHECK(update_next_key_ret == true);

    return res;
  }

  migration_result move_from_partition_to_shared_region(
      ITable *table, const void *key, const std::tuple<MetaDataType *, void *> &row) {
    migration_result res = migration_result::FAIL_OOM;

    if (this->context.enable_phantom_detection == true) {
      if (table->tableType() == ITable::HASHMAP) {
        res = move_from_hashmap_to_shared_region(table, key, row);
      } else if (table->tableType() == ITable::BTREE) {
        res = move_from_btree_to_shared_region(table, key, row);
      } else {
        DCHECK(0);
      }
    } else {
      res = move_from_hashmap_to_shared_region(table, key, row);
    }

    // statistics
    if (res == migration_result::SUCCESS) {
      // LOG(INFO) << "moved in a row with key " << table->get_plain_key(key) << " from table " <<
      // table->tableID();
      num_data_move_in.fetch_add(1);
    }

    return res;
  }

  // Insert into CXL table (for shared tables)
  // OCC mode: No next-key locking needed. Phantom detection relies on
  // leaf node version validation during commit phase.
  //
  // Strategy: "allocate-then-insert" - allocate CXL memory first, then insert.
  // This minimizes B+Tree leaf node lock hold time. Although insert conflicts
  // may cause wasted allocation, they are rare in practice, making this more
  // efficient than lazy allocation which extends the lock window.
  bool insert_cxl_row(std::size_t table_id, std::size_t partition_id,
                      const void *key, const void *value, char *&inserted_row,
                      LeafVersionChange *leaf_version_change = nullptr) {
    // Get CXL table handle
    CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
    std::size_t value_size = target_cxl_table->value_size();

    // Reject a reserved identity before an invalid placeholder becomes visible
    // through the CXL index. set_valid() checks the invariant again at commit.
    XTRAMetadataShared::check_supported_plain_key(
        target_cxl_table->get_plain_key(key));

    // Step 1: Allocate CXL memory upfront (outside of B+Tree lock)
    size_t total_size = sizeof(XTRAMetadataShared) + value_size;
    XTRAMetadataShared *smeta =
        reinterpret_cast<XTRAMetadataShared *>(cxl_memory.cxlalloc_malloc_wrapper(
            total_size, CXLMemory::METADATA_ALLOCATION));
    if (smeta == nullptr) {
      return false;  // OOM
    }

    // Initialize CXL metadata
    new (smeta) XTRAMetadataShared();

    // Copy data to CXL
    std::memcpy(smeta->data, value, value_size);

    // Publish the complete row while its identity is still invalid, before the
    // CXL index can expose its address. Commit later publishes only the identity.
    cxl_writeback_range(smeta, total_size);

    // Step 2: Try to insert into B+Tree (short lock window)
    if (target_cxl_table->insert(key, smeta, false, leaf_version_change)) {
      inserted_row = reinterpret_cast<char *>(smeta);
      return true;
    }

    // Insert failed (key already exists) - free the allocated memory
    cxl_memory.cxlalloc_free_wrapper(smeta, total_size, CXLMemory::METADATA_FREE);
    return false;
  }

 public:
  static constexpr int RESERVED_BIT_OFFSET = 1;
  static constexpr uint64_t RESERVED_BIT_MASK = 0xffull;  // bits 1-8

  static constexpr int WRITE_LOCK_BIT_OFFSET = 9;
  static constexpr uint64_t WRITE_LOCK_BIT_MASK = 1ull;  // bit 9

 private:
  std::size_t host_id;

  Context context;

  // Process-local handle to CXL tables: [tableID][partitionID] -> CXLTableBase*
  std::vector<std::vector<CXLTableBase *>> &cxl_tbl_vecs;

  std::atomic<uint64_t> init_finished{0};

  // Cache entry: stores both address and version for consistency validation
  struct CacheEntry {
    char *address;
    uint64_t version;

    CacheEntry() : address(nullptr), version(0) {}
    CacheEntry(char *addr, uint64_t ver) : address(addr), version(ver) {}
  };

  // CXL address cache: per-table cache mapping plain_key -> (cxl_row_address, version)
  // All partitions of the same table_id share the same cache
  std::vector<std::unique_ptr<ShardedF14Cache_CLOCK<uint64_t, CacheEntry>>> cxl_address_cache;
};

// shared by the whole process
extern XTRAHelper *xtra_global_helper;

}  // namespace star

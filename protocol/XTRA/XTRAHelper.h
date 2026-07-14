//
// Created by Yi Lu on 9/11/18.
//

#pragma once

#include <atomic>
#include <boost/interprocess/offset_ptr.hpp>
#include <list>
#include <memory>
#include <tuple>

#include "common/CCHashTable.h"
#include "common/CCSet.h"
#include "common/CXLMemory.h"
#include "common/CXL_EBR.h"
#include "common/KVS.h"
#include "common/CoordDir.h"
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
 * [version bits 63..12][unused 11..10][write lock 9][readers 8..1][valid 0]
 *
 * Layout detail:
 * - Bits 12-63: Version counter (52 bits, same offset/mask as CoordSlot)
 * - Bits 10-11: Unused
 * - Bits 1-8 : Read lock count (local only)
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
  XTRAMetadataShared() : meta_word(0) {}

  // Valid flag
  bool get_valid_flag() { return (meta_word & VALID_BIT_MASK) != 0; }

  void set_valid_flag() { meta_word |= VALID_BIT_MASK; }

  void clear_valid_flag() { meta_word &= ~VALID_BIT_MASK; }

  uint64_t get_version() { return CoordSlot::getVersion(meta_word); }

  void set_version(uint64_t version) {
    uint64_t low_bits_mask = (1ULL << CoordSlot::kVersionOffset) - 1;
    meta_word = (meta_word & low_bits_mask) |
                ((version & CoordSlot::kVersionMask) << CoordSlot::kVersionOffset);
  }

  static constexpr uint64_t VALID_BIT_MASK = 1ull;

  uint64_t meta_word{0};

  char data[];
};

uint64_t XTRAMetadataLocalInit(bool is_tuple_valid);

class XTRAHelper {
 public:
  using MetaDataType = std::atomic<uint64_t>;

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
            16, capacity, value_size);
        LOG(INFO) << "Set cache capacity for table " << i << " to " << capacity
                  << " entries (value_size=" << value_size << ")";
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
  // version: new version to set (transaction commit timestamp)
  void remote_update(char *row, const void *value, std::size_t value_size, uint64_t version = -1) {
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(row);
    void *data_ptr = smeta->data;

    // The caller owns the corresponding CoordSlot for writing.
    DCHECK(smeta->get_valid_flag() == true);

    // Update version and data together for better cache locality
    smeta->set_version(version);
    std::memcpy(data_ptr, value, value_size);
    // Note: clwb is deferred to remote_write_lock_release for better write combining
  }

  /**
   * Local meta_word layout (matches CoordSlot version offset):
   * [version bits 63..12][unused 11..10][write lock 9][readers 8..1][valid 0]
   */

  static bool is_read_locked(uint64_t value) {
    return value & (READ_LOCK_BIT_MASK << READ_LOCK_BIT_OFFSET);
  }

  static bool is_write_locked(uint64_t value) {
    return value & (WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
  }

  static uint64_t read_lock_num(uint64_t value) {
    return (value >> READ_LOCK_BIT_OFFSET) & READ_LOCK_BIT_MASK;
  }

  void set_read_lock_num(uint64_t &value, uint64_t reader_count) {
    value &= ~(READ_LOCK_BIT_MASK << READ_LOCK_BIT_OFFSET);
    value += (reader_count << READ_LOCK_BIT_OFFSET);
  }

  static uint64_t read_lock_max() { return READ_LOCK_BIT_MASK; }

  void set_write_lock_bit(uint64_t &value) {
    value |= (WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
  }

  void clear_write_lock_bit(uint64_t &value) {
    value &= ~(WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
  }

  // Take lock (read or write) and read from local table (non-shared table only)
  // For shared tables, use remote_lock_and_read() instead
  // write_lock: true for write lock, false for read lock (OCC mode: read is lock-free)
  // Uses CAS for lock-free write lock acquisition
  uint64_t local_lock_and_read(const std::tuple<MetaDataType *, void *> &row, void *dest,
                               std::size_t size, bool write_lock, bool &success,
                               std::atomic<uint64_t> &local_cxl_access) {
    MetaDataType &meta = *std::get<0>(row);
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());
    void *src = std::get<1>(row);
    success = false;

    if (write_lock) {
      // Write lock: use CAS to atomically check and acquire
      // Initial load can be relaxed since CAS will re-validate
      uint64_t current_meta_word = lmeta->meta_word.load(std::memory_order_relaxed);

      // Check valid
      if (!XTRAMetadataLocal::is_valid(current_meta_word)) {
        return 0;
      }

      // Can't acquire if any read locks or write lock exists
      if (is_read_locked(current_meta_word) || is_write_locked(current_meta_word)) {
        return 0;
      }

      // Try CAS to acquire write lock
      // Success: acquire ensures subsequent reads see data written before lock was released
      // Failure: relaxed is sufficient, we just retry or abort
      uint64_t new_meta_word = current_meta_word | (WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
      if (!lmeta->meta_word.compare_exchange_strong(current_meta_word, new_meta_word,
                                                    std::memory_order_acquire,
                                                    std::memory_order_relaxed)) {
        return 0;  // CAS failed
      }

      // Success - read data if requested
      if (dest != nullptr) {
        std::memcpy(dest, src, size);
      }

      success = true;
      return remove_lock_bit(current_meta_word);
    } else {
      // OCC Read: lock-free optimistic read with double-check
      uint64_t meta_word_before = lmeta->meta_word.load(std::memory_order_acquire);

      // Check valid
      if (!XTRAMetadataLocal::is_valid(meta_word_before)) {
        return 0;
      }

      // OCC read: fail if write locked
      if (is_write_locked(meta_word_before)) {
        return 0;
      }

      // Read the data
      if (dest != nullptr) {
        std::memcpy(dest, src, size);
      }

      // Re-check version
      uint64_t meta_word_after = lmeta->meta_word.load(std::memory_order_acquire);
      if (is_write_locked(meta_word_after) || remove_lock_bit(meta_word_before) != remove_lock_bit(meta_word_after)) {
        return 0;
      }

      success = true;
      return remove_lock_bit(meta_word_after);
    }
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

    // OCC read: fail if write locked (data may be inconsistent)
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

    // Can't acquire if any read locks or write lock exists
    if (is_read_locked(current_meta_word) || is_write_locked(current_meta_word)) {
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

  // Read a shared CXL row using CoordSlot writer ownership or an optimistic snapshot.
  // write_lock: true to acquire writer ownership; false for an optimistic read
  // Returns: the full CoordSlot snapshot for later validation, or 0 if failed
  uint64_t remote_lock_and_read(char *row, void *dest, std::size_t size,
                                bool write_lock, bool &success) {
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(row);
    void *src = smeta->data;
    uint64_t meta_word = 0;
    bool needRestart = false;
    success = false;

    // Total size includes metadata header + data
    std::size_t total_size = sizeof(XTRAMetadataShared) + size;

    // Acquire CoordSlot writer ownership or read an optimistic snapshot.
    if (write_lock) {
      global_coord_dir->writeLockOrRestart(smeta, meta_word, needRestart, total_size);
    } else {
      meta_word = global_coord_dir->readVersionOrRestart(smeta, needRestart, total_size);
    }
    if (needRestart)
      return 0;

    // Check valid flag
    if (smeta->get_valid_flag() == false) {
      if (write_lock) {
        global_coord_dir->writeUnlockAbort(smeta);
      }
      return 0;
    }

    // Read the data
    if (dest != nullptr) {
      std::memcpy(dest, src, size);
    }

    // Validate the optimistic CoordSlot snapshot after reading to prevent TOCTOU.
    if (!write_lock) {
      global_coord_dir->validateVersionOrRestart(smeta, meta_word, needRestart);
      if (needRestart)
        return 0;
    }

    success = true;
    return meta_word;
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
    uint64_t meta_word = global_coord_dir->readVersionOrRestart(smeta, needRestart, total_size);
    if (needRestart)
      return 0;

    // Check valid flag
    if (smeta->get_valid_flag() == false) {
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
  // Returns true if writer ownership was acquired successfully
  //
  // Uses upgradeToWriteLockOrRestart for efficiency:
  // - Validates version AND acquires lock in a single atomic operation
  // - Avoids unnecessary lock acquisition if version doesn't match
  // - Handles Coordination Directory slot collisions owned by this thread
  bool remote_try_write_lock(char *row, std::size_t size, uint64_t expected_meta_word) {
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(row);
    std::size_t total_size = sizeof(XTRAMetadataShared) + size;

    // Use upgradeToWriteLockOrRestart which validates version while acquiring lock
    // This is more efficient than writeLockOrRestart + manual version check
    uint64_t meta_word = expected_meta_word;
    bool needRestart = false;
    global_coord_dir->upgradeToWriteLockOrRestart(smeta, meta_word, needRestart, total_size);

    if (needRestart)
      return false;

    // Check valid flag after acquiring lock
    if (smeta->get_valid_flag() == false) {
      global_coord_dir->writeUnlockAbort(smeta);
      return false;
    }

    return true;
  }

  // Read a shared CXL row with caching, using CoordSlot writer ownership or an
  // optimistic snapshot. Returns the full snapshot for validation, or 0 on failure.
  uint64_t remote_lock_and_read(std::size_t table_id, std::size_t partition_id, const void *key,
                                void *dest, bool write_lock, char *&cxl_row, bool &success) {
    CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
    uint64_t plain_key = target_cxl_table->get_plain_key(key);
    std::size_t size = target_cxl_table->value_size();
    std::size_t total_size = sizeof(XTRAMetadataShared) + size;

    // Try cache first
    CacheEntry cached_entry;
    void *cache_value = nullptr;
    bool cache_hit = cxl_address_cache[table_id]->get(plain_key, cached_entry, cache_value);

    if (cache_hit) {
      cxl_row = cached_entry.address;
    } else {
      // Cache miss: search CXL table
      cxl_row = reinterpret_cast<char *>(target_cxl_table->search(key));
    }
    CHECK(cxl_row != nullptr);

    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(cxl_row);
    void *src = smeta->data;
    uint64_t meta_word = 0;
    bool needRestart = false;
    success = false;

    // Acquire CoordSlot writer ownership or read an optimistic snapshot.
    if (write_lock) {
      global_coord_dir->writeLockOrRestart(smeta, meta_word, needRestart, total_size);
    } else {
      meta_word = global_coord_dir->readVersionOrRestart(smeta, needRestart, total_size);
    }
    if (needRestart)
      return 0;

    // TODO: check reclamation
    // If reclamation happened, erase the cache entry and treat as cache miss

    // Check valid flag
    if (smeta->get_valid_flag() == false) {
      if (write_lock) {
        global_coord_dir->writeUnlockAbort(smeta);
      }
      return 0;
    }

    // Extract version (pure version number without lock bits) for cache
    uint64_t version = CoordSlot::getVersion(meta_word);

    // lock only
    if (dest == nullptr) {
      if (!cache_hit) {
        // Valid row found, insert into cache
        cxl_address_cache[table_id]->upsert(plain_key, CacheEntry(cxl_row, version));
      }
      success = true;
      return meta_word;
    }

    // Read the data (if dest is provided)
    if (cache_hit && cache_value != nullptr &&
        (cached_entry.version == version || cached_entry.version >= smeta->get_version())) {
      // Fast path: cache hit with valid data
      // Case 1: cached version matches the CoordSlot version.
      // Case 2: the cached data is at least as recent as the row's data version;
      // a colliding object may have advanced this CoordSlot independently.

      // Keep the cached version aligned with the CoordSlot version.
      if (cached_entry.version != version) {
        cxl_address_cache[table_id]->upsert(plain_key, CacheEntry(cxl_row, version));
      }

      std::memcpy(dest, cache_value, size);
    } else {
      // Slow path: cache miss or version mismatch, read from CXL and update cache
      std::memcpy(dest, src, size);
      // Validate the optimistic CoordSlot snapshot after reading to prevent TOCTOU.
      if (!write_lock) {
        global_coord_dir->validateVersionOrRestart(smeta, meta_word, needRestart);
        if (needRestart)
          return 0;
      }
      // Update cache with current version and value
      cxl_address_cache[table_id]->upsert(plain_key, CacheEntry(cxl_row, version), dest);
    }

    success = true;
    return meta_word;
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
    void *cache_value = nullptr;
    bool cache_hit = cache->get(plain_key, cached_entry, cache_value);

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
    uint64_t meta_word = global_coord_dir->readVersionOrRestart(smeta, needRestart,
                                                              sizeof(XTRAMetadataShared) + size);
    if (needRestart)
      return 0;

    // Check valid flag
    if (smeta->get_valid_flag() == false) {
      return 0;
    }

    // Extract version for cache
    uint64_t version = CoordSlot::getVersion(meta_word);

    // Read the data
    if (dest != nullptr) {
      if (cache_hit && cache_value != nullptr &&
          (cached_entry.version == version || cached_entry.version >= smeta->get_version())) {
        // Fast path: use cached data
        if (cached_entry.version != version) {
          cxl_address_cache[table_id]->upsert(plain_key, CacheEntry(cxl_row, version));
        }
        std::memcpy(dest, cache_value, size);
      } else {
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
                             char *cxl_row, uint64_t expected_meta_word) {
    CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
    std::size_t size = target_cxl_table->value_size();
    return remote_try_write_lock(cxl_row, size, expected_meta_word);
  }

  // bool remote_try_write_lock_no_version(std::size_t table_id, std::size_t partition_id,
  //                                       char *cxl_row) {
  //   CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
  //   std::size_t size = target_cxl_table->value_size();
  //   return remote_try_write_lock_no_version(cxl_row, size);
  // }

  // Release read lock on local table (non-shared table only)
  // For shared tables, use remote_read_lock_release() instead
  // In OCC mode, this is a no-op since reads don't hold locks
  void read_lock_release(MetaDataType *meta_ptr) {
    // OCC: No-op - reads don't acquire locks
    return;
  }

  void remote_read_lock_release(char *row) {
    // No-op for OCC
  }

  // Release write lock and update meta_word on local table (non-shared table only)
  // For shared tables, use remote_write_lock_release() instead
  // new_value: new version bits (without lock bits), or -1 to just clear lock bit
  void write_lock_release(MetaDataType *meta_ptr, uint64_t new_value = INVALID_VERSION) {
    MetaDataType &meta = *meta_ptr;
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());

    uint64_t old_value = lmeta->meta_word.load(std::memory_order_relaxed);
    DCHECK(!is_read_locked(old_value));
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

    DCHECK(!is_read_locked(new_value));
    DCHECK(!is_write_locked(new_value));

    // Atomic store to release write lock
    lmeta->meta_word.store(new_value, std::memory_order_release);
  }

  // Release write lock on CXL table (shared table only)
  // new_value: version (pure version number without lock bits) to set after unlock,
  //            or -1 to abort without updating version
  void remote_write_lock_release(char *row, uint64_t size = 0, uint64_t new_value = INVALID_VERSION,
                                 std::size_t table_id = 0, std::size_t partition_id = 0,
                                 const void *key = nullptr, const void *value = nullptr) {
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(row);

    // DCHECK(smeta->get_valid_flag() == true);

    if (new_value != INVALID_VERSION) {
      clwb(smeta, sizeof(XTRAMetadataShared) + size);

      if (key != nullptr && value != nullptr) {
        CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
        uint64_t plain_key = target_cxl_table->get_plain_key(key);
        // Update cache with new version after write unlock
        // new_value contains only version (no lock bits)
        cxl_address_cache[table_id]->upsert(plain_key, CacheEntry(row, new_value), value);
      }
      global_coord_dir->writeUnlock(smeta);
    } else {
      global_coord_dir->writeUnlockAbort(smeta);
    }
  }

  // Validate that the CoordSlot snapshot obtained by remote_lock_and_read is current.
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
    global_coord_dir->validateVersionOrRestart(leaf_node, expected_version, needRestart);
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
  // For shared tables, use remote_modify_tuple_valid_bit() instead
  // Assumes write lock is held by caller, or tuple is currently invisible (insert placeholder).
  void modify_tuple_valid_bit(MetaDataType *meta_ptr, bool is_valid) {
    MetaDataType &meta = *meta_ptr;
    XTRAMetadataLocal *lmeta = reinterpret_cast<XTRAMetadataLocal *>(meta.load());

    // Verify write lock is held
    uint64_t current_meta_word = lmeta->meta_word.load(std::memory_order_relaxed);
    // DCHECK(is_write_locked(current_meta_word));
    DCHECK(XTRAMetadataLocal::is_valid(current_meta_word) == !is_valid);

    // Modify valid bit atomically
    if (is_valid) {
      // Publish inserted tuple: release ensures prior data writes are visible to readers.
      lmeta->set_valid(std::memory_order_release);
    } else {
      lmeta->clear_valid();
    }
  }

  void remote_modify_tuple_valid_bit(char *row, bool is_valid, bool is_insert = false,
                                     std::size_t table_id = 0, std::size_t partition_id = 0,
                                     const void *key = nullptr, const void *value = nullptr) {
    XTRAMetadataShared *smeta = reinterpret_cast<XTRAMetadataShared *>(row);

    // The caller owns the corresponding CoordSlot for writing.
    DCHECK(smeta->get_valid_flag() == !is_valid);
    if (is_valid == true) {
      smeta->set_valid_flag();
    } else {
      smeta->clear_valid_flag();
    }

    if (is_insert == true) {
      clwb(smeta, sizeof(XTRAMetadataShared));
      CHECK(key != nullptr && value != nullptr);
      CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
      uint64_t plain_key = target_cxl_table->get_plain_key(key);
      // For insert, use meta_word=0 as initial version (will be updated on commit)
      cxl_address_cache[table_id]->upsert(plain_key, CacheEntry(row, 0), value);
    }
  }

  static uint64_t remove_lock_bit(uint64_t value) {
    return value & ~(LOCK_BIT_MASK << LOCK_BIT_OFFSET);
  }

  static uint64_t remove_read_lock_bit(uint64_t value) {
    return value & ~(READ_LOCK_BIT_MASK << READ_LOCK_BIT_OFFSET);
  }

  static uint64_t remove_write_lock_bit(uint64_t value) {
    return value & ~(WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
  }

  void commit_pasha_metadata_init() { init_finished.store(1, std::memory_order_release); }

  void wait_for_pasha_metadata_init() {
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
  // Note: This is called during single-threaded initialization, so no locking needed.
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
    DCHECK(!is_read_locked(local_meta_word));              // No locks during init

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

    // Acquire CoordSlot writer ownership.
    uint64_t meta_word;
    bool needRestart;
    global_coord_dir->writeLockOrRestart(smeta, meta_word, needRestart, total_size);

    // Set valid flag (always true during initialization)
    smeta->set_valid_flag();
    // meta_word and locks are already initialized to 0/false by constructor

    // Copy data from local to CXL
    std::memcpy(smeta->data, local_data, table->value_size());

    // Insert into the CXL index
    CXLTableBase *target_cxl_table = cxl_tbl_vecs[table->tableID()][table->partitionID()];
    bool insert_ret = target_cxl_table->insert(key, smeta);
    DCHECK(insert_ret == true);

    clwb(smeta, sizeof(XTRAMetadataShared) + table->value_size());

    // Release CoordSlot writer ownership.
    global_coord_dir->writeUnlock(smeta);

    return migration_result::SUCCESS;
  }

  // Used during initialization to migrate a row from local BTree to CXL shared region.
  // After initialization, shared tables exist only in CXL (local data is cleared).
  // Note: This is called during single-threaded initialization, so no locking needed.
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
      DCHECK(!is_read_locked(local_meta_word));              // No locks during init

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

      // Acquire CoordSlot writer ownership.
      uint64_t meta_word;
      bool needRestart;
      global_coord_dir->writeLockOrRestart(cur_smeta, meta_word, needRestart, total_size);

      // Set valid flag (always true during initialization)
      cur_smeta->set_valid_flag();
      // meta_word and locks are already initialized to 0/false by constructor

      // Copy data from local to CXL
      std::memcpy(cur_smeta->data, cur_data, table->value_size());

      // Insert into the CXL index
      CXLTableBase *target_cxl_table = cxl_tbl_vecs[table->tableID()][table->partitionID()];
      insert_ret = target_cxl_table->insert(key, cur_smeta);
      DCHECK(insert_ret == true);

      clwb(cur_smeta, sizeof(XTRAMetadataShared) + table->value_size());

      // Release CoordSlot writer ownership.
      global_coord_dir->writeUnlock(cur_smeta);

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
                      const void *key, const void *value, char *&inserted_row) {
    // Get CXL table handle
    CXLTableBase *target_cxl_table = cxl_tbl_vecs[table_id][partition_id];
    std::size_t value_size = target_cxl_table->value_size();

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

    // Set valid flag to FALSE (placeholder)
    smeta->clear_valid_flag();

    // Step 2: Try to insert into B+Tree (short lock window)
    if (target_cxl_table->insert(key, smeta)) {
      inserted_row = reinterpret_cast<char *>(smeta);
      return true;
    }

    // Insert failed (key already exists) - free the allocated memory
    cxl_memory.cxlalloc_free_wrapper(smeta, total_size, CXLMemory::METADATA_FREE);
    return false;
  }

 public:
  static constexpr int LOCK_BIT_OFFSET = 1;
  static constexpr uint64_t LOCK_BIT_MASK = 0x1ffull;  // bits 1-9

  static constexpr int READ_LOCK_BIT_OFFSET = 1;
  static constexpr uint64_t READ_LOCK_BIT_MASK = 0xffull;  // bits 1-8

  static constexpr int WRITE_LOCK_BIT_OFFSET = 9;
  static constexpr uint64_t WRITE_LOCK_BIT_MASK = 1ull;  // bit 9

 private:
  static void clwb(const void *addr, uint64_t len) {
    uintptr_t start = (uintptr_t)addr;
    uintptr_t end = start + len;
    uintptr_t line_size = 64;
    uintptr_t ptr = start & ~(line_size - 1);
    while (ptr < end) {
      _mm_clwb((void *)ptr);
      ptr += line_size;
    }
    _mm_sfence();
  }

  std::size_t host_id;

  Context context;

  // Process-local handle to CXL tables: [tableID][partitionID] -> CXLTableBase*
  std::vector<std::vector<CXLTableBase *>> &cxl_tbl_vecs;

  std::atomic<uint64_t> init_finished;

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

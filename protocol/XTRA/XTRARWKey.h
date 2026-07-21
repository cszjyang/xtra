//
// Created by Xinjing on 9/12/21.
//

#pragma once

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <thread>

#include "core/Table.h"

namespace star {

class XTRARWKey {
 public:
  // local index read bit

  void set_local_index_read_bit() {
    clear_local_index_read_bit();
    bitvec |= LOCAL_INDEX_READ_BIT_MASK << LOCAL_INDEX_READ_BIT_OFFSET;
  }

  void clear_local_index_read_bit() {
    bitvec &= ~(LOCAL_INDEX_READ_BIT_MASK << LOCAL_INDEX_READ_BIT_OFFSET);
  }

  uint64_t get_local_index_read_bit() const {
    return (bitvec >> LOCAL_INDEX_READ_BIT_OFFSET) & LOCAL_INDEX_READ_BIT_MASK;
  }

  // write lock bit

  void set_write_lock_bit() {
    clear_write_lock_bit();
    bitvec |= WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET;
  }

  void clear_write_lock_bit() { bitvec &= ~(WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET); }

  uint64_t get_write_lock_bit() const {
    return (bitvec >> WRITE_LOCK_BIT_OFFSET) & WRITE_LOCK_BIT_MASK;
  }

  // Whether this entry acquired the CoordSlot ownership that must be released.
  void set_coord_slot_owner_bit() {
    bitvec |= COORD_SLOT_OWNER_BIT_MASK << COORD_SLOT_OWNER_BIT_OFFSET;
  }

  uint64_t get_coord_slot_owner_bit() const {
    return (bitvec >> COORD_SLOT_OWNER_BIT_OFFSET) & COORD_SLOT_OWNER_BIT_MASK;
  }

  // read lock request bit

  void set_read_lock_request_bit() {
    clear_read_lock_request_bit();
    bitvec |= READ_LOCK_REQUEST_BIT_MASK << READ_LOCK_REQUEST_BIT_OFFSET;
  }

  void clear_read_lock_request_bit() {
    bitvec &= ~(READ_LOCK_REQUEST_BIT_MASK << READ_LOCK_REQUEST_BIT_OFFSET);
  }

  uint64_t get_read_lock_request_bit() const {
    return (bitvec >> READ_LOCK_REQUEST_BIT_OFFSET) & READ_LOCK_REQUEST_BIT_MASK;
  }

  // write lock request bit

  void set_write_lock_request_bit() {
    clear_write_lock_request_bit();
    bitvec |= WRITE_LOCK_REQUEST_BIT_MASK << WRITE_LOCK_REQUEST_BIT_OFFSET;
  }

  void clear_write_lock_request_bit() {
    bitvec &= ~(WRITE_LOCK_REQUEST_BIT_MASK << WRITE_LOCK_REQUEST_BIT_OFFSET);
  }

  uint64_t get_write_lock_request_bit() const {
    return (bitvec >> WRITE_LOCK_REQUEST_BIT_OFFSET) & WRITE_LOCK_REQUEST_BIT_MASK;
  }

  // table id

  void set_table_id(uint64_t table_id) {
    DCHECK(table_id < (1 << 5));
    clear_table_id();
    bitvec |= table_id << TABLE_ID_OFFSET;
  }

  void clear_table_id() { bitvec &= ~(TABLE_ID_MASK << TABLE_ID_OFFSET); }

  uint64_t get_table_id() const { return (bitvec >> TABLE_ID_OFFSET) & TABLE_ID_MASK; }
  // partition id

  void set_partition_id(uint64_t partition_id) {
    DCHECK(partition_id < (1ULL << 20));
    clear_partition_id();
    bitvec |= partition_id << PARTITION_ID_OFFSET;
  }

  void clear_partition_id() { bitvec &= ~(PARTITION_ID_MASK << PARTITION_ID_OFFSET); }

  uint64_t get_partition_id() const { return (bitvec >> PARTITION_ID_OFFSET) & PARTITION_ID_MASK; }

  // granule
  void set_granule_id(uint64_t granule_id) {
    DCHECK(granule_id < (1ULL << 17));
    clear_granule_id();
    bitvec |= granule_id << GRANULE_ID_OFFSET;
  }

  void clear_granule_id() { bitvec &= ~(GRANULE_ID_MASK << GRANULE_ID_OFFSET); }

  uint64_t get_granule_id() const { return (bitvec >> GRANULE_ID_OFFSET) & GRANULE_ID_MASK; }

  // Validation meta word:
  // - CXL: full CoordSlot snapshot (ownership state + version)
  // - local: meta word without lock bits
  uint64_t get_meta_word() const { return meta_word; }

  void set_meta_word(uint64_t meta_word) { this->meta_word = meta_word; }

  // key
  void set_key(const void *key) { this->key = key; }

  const void *get_key() const { return key; }

  // value
  void set_value(void *value) { this->value = value; }

  void *get_value() const { return value; }

  void set_coord_slot_index(std::uint32_t coord_slot_index) {
    this->coord_slot_index = coord_slot_index;
  }

  int32_t get_coord_slot_index() { return coord_slot_index; }

  // processed or not
  bool get_processed() const { return this->processed; }

  void set_processed() { this->processed = true; }

  // cached rows
  std::tuple<star::ITable::MetaDataType *, void *> get_cached_local_row() {
    return this->cached_local_row;
  }

  void set_cached_local_row(std::tuple<star::ITable::MetaDataType *, void *> cached_local_row) {
    this->cached_local_row = cached_local_row;
  }

  char *get_cached_cxl_row() { return this->cached_cxl_row; }

  const char *get_cached_cxl_row() const { return this->cached_cxl_row; }

  void set_cached_cxl_row(char *cached_cxl_row) {
    this->cached_cxl_row = cached_cxl_row;
  }

 protected:
  /*
   * A bitvec is a 64-bit word.
   *
   * [ unused bits (2) | table id (5) | granule id (18) |
   *   partition id (20) | unused bits (11) | CoordSlot owner bit (1) |
   *   scan-only flags (2) |
   *   write lock request bit (1) | read lock request bit (1) |
   *   write lock bit (1) | unused bit (1) | local index read (1) ]
   *
   * Scan-only flags are defined in XTRAScanKey (offsets 5-6).
   *
   *
   * local index read  is set when the read is from a local read only index.
   * write lock bit is set when a write lock is acquired.
   * write lock request bit is set when a write lock request is needed.
   * read lock request bit is set when a read lock request is needed.
   *
   */
  const void *key = nullptr;
  void *value = nullptr;
  uint64_t bitvec = 0;
  uint64_t meta_word = 0;
  int32_t coord_slot_index = -1;

  bool processed = false;

  // local cache to avoid extra index search
  std::tuple<star::ITable::MetaDataType *, void *> cached_local_row;
  char *cached_cxl_row = nullptr;

 public:
  static constexpr uint64_t TABLE_ID_MASK = 0x1f;
  static constexpr uint64_t TABLE_ID_OFFSET = 57;

  static constexpr uint64_t GRANULE_ID_MASK = 0x3ffff;
  static constexpr uint64_t GRANULE_ID_OFFSET = 39;

  static constexpr uint64_t PARTITION_ID_MASK = 0xfffff;
  static constexpr uint64_t PARTITION_ID_OFFSET = 19;

  static constexpr uint64_t WRITE_LOCK_REQUEST_BIT_MASK = 0x1;
  static constexpr uint64_t WRITE_LOCK_REQUEST_BIT_OFFSET = 4;

  static constexpr uint64_t READ_LOCK_REQUEST_BIT_MASK = 0x1;
  static constexpr uint64_t READ_LOCK_REQUEST_BIT_OFFSET = 3;

  static constexpr uint64_t WRITE_LOCK_BIT_MASK = 0x1;
  static constexpr uint64_t WRITE_LOCK_BIT_OFFSET = 2;

  static constexpr uint64_t COORD_SLOT_OWNER_BIT_MASK = 0x1;
  static constexpr uint64_t COORD_SLOT_OWNER_BIT_OFFSET = 7;

  static constexpr uint64_t LOCAL_INDEX_READ_BIT_MASK = 0x1;
  static constexpr uint64_t LOCAL_INDEX_READ_BIT_OFFSET = 0;
};

class XTRAScanKey : public XTRARWKey {
 public:
  enum { SCAN_FOR_READ,
         SCAN_FOR_UPDATE,
         SCAN_FOR_INSERT,
         SCAN_FOR_DELETE };

  const void *get_scan_min_key() const { return this->min_key; }

  const void *get_scan_max_key() const { return this->max_key; }

  uint64_t get_scan_limit() const { return this->limit; }

  void *get_scan_res_vec() const { return this->scan_results; }

  int get_request_type() const { return this->type; }

  void set_scan_args(const void *min_key, const void *max_key, uint64_t limit, void *results,
                     int type) {
    this->min_key = min_key;
    this->max_key = max_key;
    this->limit = limit;
    this->scan_results = results;
    this->type = type;
  }

  bool get_has_next_row() const {
    return (bitvec >> NEXT_ROW_BIT_OFFSET) & NEXT_ROW_BIT_MASK;
  }

  bool get_next_row_locked() const {
    return (bitvec >> NEXT_ROW_LOCKED_BIT_OFFSET) & NEXT_ROW_LOCKED_BIT_MASK;
  }

  void set_next_row_locked() {
    bitvec |= NEXT_ROW_LOCKED_BIT_MASK << NEXT_ROW_LOCKED_BIT_OFFSET;
  }

  void set_next_row_ptr(char *next_row_ptr) {
    set_cached_cxl_row(next_row_ptr);
    bitvec |= NEXT_ROW_BIT_MASK << NEXT_ROW_BIT_OFFSET;
  }

  char *get_next_row_ptr() const {
    return const_cast<char *>(get_cached_cxl_row());
  }

 private:
  const void *min_key = nullptr;
  const void *max_key = nullptr;
  uint64_t limit = 0;
  void *scan_results = nullptr;
  int type = 0;

  static constexpr uint64_t NEXT_ROW_BIT_MASK = 0x1;
  static constexpr uint64_t NEXT_ROW_BIT_OFFSET = 5;

  static constexpr uint64_t NEXT_ROW_LOCKED_BIT_MASK = 0x1;
  static constexpr uint64_t NEXT_ROW_LOCKED_BIT_OFFSET = 6;
};
}  // namespace star

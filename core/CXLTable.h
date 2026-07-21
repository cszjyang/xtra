//
// Created by Yi Lu on 7/18/18.
//

#pragma once

#include <boost/interprocess/offset_ptr.hpp>

#include "common/CCHashTable.h"
#include "common/Version.h"
#include "common/btree_olc_cxl/BTreeOLC_CXL.h"
#include "common/btree_olc_nhcc/BTreeOLC_CXL.h"

namespace star {

class CXLTableBase {
 public:
  explicit CXLTableBase(std::size_t key_size, std::size_t value_size)
      : key_size_(key_size), value_size_(value_size) {}
  virtual ~CXLTableBase() = default;

  // Get plain key (uint64_t) from the key pointer for caching purposes
  virtual uint64_t get_plain_key(const void *key) = 0;

  // Lookup a key in the CXL-resident index and return the row pointer.
  // For B+Tree-based tables, the returned pointer is the XTRAMetadataShared* of the row.
  // For HashMap-based tables, it returns the stored row pointer.
  virtual void *search(const void *key) = 0;

  // Scan from min_key and invoke scan_processor(key_ptr, row_ptr, is_last_tuple).
  // row_ptr points to CXL-resident row (XTRAMetadataShared* for tree tables).
  virtual void scan(const void *min_key,
                    std::function<bool(const void *, void *, bool)> scan_processor) {
    CHECK(0);
  }

  // OCC scan: provides leaf node info (pointer and version) for phantom detection
  // The processor receives: key, row, is_last_tuple, leaf_node_ptr, leaf_version
  // leaf_node_ptr and leaf_version should be recorded for validation phase
  virtual void scanOCC(
      const void *min_key,
      std::function<bool(const void *, void *, bool, void *, uint64_t)> scan_processor,
      const std::function<void(void *, uint64_t)> &gap_leaf_observer = {}) {
    (void)gap_leaf_observer;
    CHECK(0);
  }

  virtual bool insert(const void *key, void *row, bool is_placeholder = false,
                      LeafVersionChange *leaf_version_change = nullptr) = 0;

  // Insert without write locks - for single-threaded initialization only
  // Default implementation falls back to regular insert
  virtual bool insertNoContention(const void *key, void *row, bool is_placeholder = false) {
    return insert(key, row, is_placeholder);
  }

  // Insert and process adjacent tuples (used by protocols with phantom detection like XTRA)
  // Default implementation just calls insert - only overridden by BTree-based tables
  virtual bool insert_and_process_adjacent_tuples(
      const void *key, void *row,
      std::function<bool(const void *prev_key, void *prev_meta, void *prev_data,
                         const void *next_key, void *next_meta, void *next_data)>
          processor,
      bool is_placeholder = false) {
    CHECK(0);
  }

  // Insert and lock next key with lazy allocation (used by 2PL protocols)
  // The processor returns {success, allocated_row} where row is only allocated on success.
  // This avoids unnecessary allocation/deallocation when next-key locking fails.
  // Default implementation returns false - only supported by BTree-based tables.
  virtual bool insert_lock_next_key_lazy(
      const void *key,
      std::function<std::pair<bool, void *>(const void *, void *, void *)> next_key_processor,
      bool is_placeholder = false) {
    CHECK(0);
  }

  // Insert with lazy allocation (used by OCC protocols like XTRA)
  // The value_allocator is called only after confirming the key doesn't exist.
  // Returns {success, allocated_row} where row is only allocated on success.
  // This is simpler than insert_lock_next_key_lazy as it doesn't do next-key locking.
  // Default implementation returns false - only supported by BTree-based tables.
  virtual bool insert_lazy(
      const void *key,
      std::function<std::pair<bool, void *>()> value_allocator,
      bool is_placeholder = false) {
    CHECK(0);
  }

  virtual bool remove(const void *key, void *row) = 0;

  // Remove and process adjacent tuples (used by protocols with phantom detection like XTRA)
  // Default implementation just calls remove - only overridden by BTree-based tables
  virtual bool remove_and_process_adjacent_tuples(
      const void *key,
      std::function<bool(const void *prev_key, void *prev_meta, void *prev_data,
                         const void *cur_key, void *cur_meta, void *cur_data,
                         const void *next_key, void *next_meta, void *next_data)>
          processor) {
    CHECK(0);
  }

  virtual std::size_t tableID() = 0;

  virtual std::size_t partitionID() = 0;

  virtual void refresh_index_root() {}

  std::size_t key_size() const { return key_size_; }

  std::size_t value_size() const { return value_size_; }

 protected:
  std::size_t key_size_;
  std::size_t value_size_;
};

template <class KeyType>
class CXLTableHashMap : public CXLTableBase {
 public:
  virtual ~CXLTableHashMap() override = default;

  CXLTableHashMap(CCHashTable *cxl_hashtable, std::size_t tableID, std::size_t partitionID,
                  std::size_t key_size, std::size_t value_size)
      : CXLTableBase(key_size, value_size),
        cxl_hashtable_(cxl_hashtable),
        tableID_(tableID),
        partitionID_(partitionID) {}

  virtual uint64_t get_plain_key(const void *key) override {
    const auto &k = *static_cast<const KeyType *>(key);
    return k.get_plain_key();
  }

  virtual void *search(const void *key) override {
    const auto &k = *static_cast<const KeyType *>(key);
    return cxl_hashtable_->search(k.get_plain_key());
  }

  virtual void scan(const void *min_key,
                    std::function<bool(const void *, void *, bool)> scan_processor) override {
    CHECK(0);
  }

  virtual bool insert(const void *key, void *row, bool is_placeholder = false,
                      LeafVersionChange * = nullptr) override {
    CHECK(is_placeholder == false);
    const auto &k = *static_cast<const KeyType *>(key);
    return cxl_hashtable_->insert(k.get_plain_key(), reinterpret_cast<char *>(row));
  }

  virtual bool remove(const void *key, void *row) override {
    const auto &k = *static_cast<const KeyType *>(key);
    return cxl_hashtable_->remove(k.get_plain_key(), reinterpret_cast<char *>(row));
  }

  virtual std::size_t tableID() override { return tableID_; }

  virtual std::size_t partitionID() override { return partitionID_; }

 private:
  CCHashTable *cxl_hashtable_;
  std::size_t tableID_;
  std::size_t partitionID_;
};

// CXLTableBTreeOLC using btreeolc_cxl (for protocols like TwoPLPasha, SundialPasha, etc.)
template <class KeyType, class KeyComparator>
class CXLTableBTreeOLC : public CXLTableBase {
 public:
  static constexpr uint64_t update_threshold = 1024;
  static constexpr uint64_t leaf_page_size = 4096;
  static constexpr uint64_t inner_page_size = 4096;

  // std::atomic has implicitly deleted copy-constructor
  // so we need to define a ValueType that supports it
  struct BTreeOLCValue {
    BTreeOLCValue() = default;

    BTreeOLCValue(const BTreeOLCValue &value) {
      this->row = value.row.get();
      this->is_valid.store(value.is_valid.load());
    }

    BTreeOLCValue &operator=(const BTreeOLCValue &value) {
      this->row = value.row.get();
      this->is_valid.store(value.is_valid.load());
      return *this;
    }

    boost::interprocess::offset_ptr<void> row{nullptr};
    std::atomic<bool> is_valid{false};
  };

  struct BTreeOLCValueComparator {
    int operator()(const BTreeOLCValue &a, const BTreeOLCValue &b) const {
      if (a.row.get() == b.row.get())
        return 0;
      else
        return 1;
    }
  };

  using CXLBTree =
      btreeolc_cxl::BPlusTree<KeyType, BTreeOLCValue, KeyComparator, BTreeOLCValueComparator,
                              update_threshold, leaf_page_size, inner_page_size>;

  virtual ~CXLTableBTreeOLC() override = default;

  CXLTableBTreeOLC(CXLBTree *cxl_btree, std::size_t tableID, std::size_t partitionID,
                   std::size_t key_size, std::size_t value_size)
      : CXLTableBase(key_size, value_size),
        cxl_btree_(cxl_btree),
        tableID_(tableID),
        partitionID_(partitionID) {}

  virtual uint64_t get_plain_key(const void *key) override {
    const auto &k = *static_cast<const KeyType *>(key);
    return k.get_plain_key();
  }

  virtual void *search(const void *key) override {
    const auto &k = *static_cast<const KeyType *>(key);

    BTreeOLCValue value;
    bool success = cxl_btree_->lookup(k, value);

    if (success == true) {
      CHECK(value.is_valid == true);
      return value.row.get();
    } else {
      return nullptr;
    }
  }

  virtual void scan(const void *min_key,
                    std::function<bool(const void *, void *, bool)> scan_processor) override {
    const auto &min_k = *static_cast<const KeyType *>(min_key);

    auto processor = [&](const KeyType &key, BTreeOLCValue &value, bool is_last_tuple) -> bool {
      bool should_end = scan_processor(&key, value.row.get(), is_last_tuple);

      if (should_end == false) {
        return false;
      } else {
        return true;
      }
    };

    cxl_btree_->scanForUpdate(min_k, processor);
  }

  // OCC scan with leaf node version tracking for phantom detection
  virtual void scanOCC(
      const void *min_key,
      std::function<bool(const void *, void *, bool, void *, uint64_t)> scan_processor,
      const std::function<void(void *, uint64_t)> &gap_leaf_observer = {}) override {
    (void)gap_leaf_observer;
    const auto &min_k = *static_cast<const KeyType *>(min_key);

    auto processor = [&](const KeyType &key, BTreeOLCValue &value, bool is_last_tuple,
                        void *leaf_node, uint64_t leaf_version) -> bool {
      bool should_end = scan_processor(&key, value.row.get(), is_last_tuple, 
                                       leaf_node, leaf_version);
      return should_end;
    };

    cxl_btree_->scanOCC(min_k, processor);
  }

  virtual bool insert(const void *key, void *row, bool is_placeholder = false,
                      LeafVersionChange * = nullptr) override {
    const auto &k = *static_cast<const KeyType *>(key);

    BTreeOLCValue value;
    value.row = row;
    if (is_placeholder == true)
      value.is_valid.store(false);
    else
      value.is_valid.store(true);

    bool success = cxl_btree_->insert(k, value);
    return success;
  }

  virtual bool insertNoContention(const void *key, void *row, bool is_placeholder = false) override {
    const auto &k = *static_cast<const KeyType *>(key);

    BTreeOLCValue value;
    value.row = row;
    if (is_placeholder == true)
      value.is_valid.store(false);
    else
      value.is_valid.store(true);

    bool success = cxl_btree_->insertNoContention(k, value);
    return success;
  }

  virtual bool remove(const void *key, void *row) override {
    const auto &k = *static_cast<const KeyType *>(key);

    bool success = cxl_btree_->remove(k);
    CHECK(success == true);

    return success;
  }

  virtual std::size_t tableID() override { return tableID_; }

  virtual std::size_t partitionID() override { return partitionID_; }

 private:
  CXLBTree *cxl_btree_;
  std::size_t tableID_;
  std::size_t partitionID_;
};

// XTRA CXL table backed by BTreeOLC nodes in NHCC memory.
template <class KeyType, class KeyComparator>
class CXLTableBTreeOLC_NHCC : public CXLTableBase {
 public:
  static constexpr uint64_t update_threshold = 1024;
  static constexpr uint64_t leaf_page_size = 4096;
  static constexpr uint64_t inner_page_size = 4096;

  // std::atomic has implicitly deleted copy-constructor
  // so we need to define a ValueType that supports it
  struct BTreeOLCValue {
    BTreeOLCValue() = default;

    BTreeOLCValue(const BTreeOLCValue &value) {
      this->row = value.row.get();
      // this->is_valid.store(value.is_valid.load());
    }

    BTreeOLCValue &operator=(const BTreeOLCValue &value) {
      this->row = value.row.get();
      // this->is_valid.store(value.is_valid.load());
      return *this;
    }

    boost::interprocess::offset_ptr<void> row{nullptr};
    // std::atomic<bool> is_valid{false};
  };

  struct BTreeOLCValueComparator {
    int operator()(const BTreeOLCValue &a, const BTreeOLCValue &b) const {
      if (a.row.get() == b.row.get())
        return 0;
      else
        return 1;
    }
  };

  using CXLBTree =
      btreeolc_nhcc::BPlusTree<KeyType, BTreeOLCValue, KeyComparator, BTreeOLCValueComparator,
                               update_threshold, leaf_page_size, inner_page_size>;

  virtual ~CXLTableBTreeOLC_NHCC() override = default;

  CXLTableBTreeOLC_NHCC(CXLBTree *cxl_btree, std::size_t tableID, std::size_t partitionID,
                        std::size_t key_size, std::size_t value_size)
      : CXLTableBase(key_size, value_size),
        cxl_btree_(cxl_btree),
        tableID_(tableID),
        partitionID_(partitionID) {}

  virtual uint64_t get_plain_key(const void *key) override {
    const auto &k = *static_cast<const KeyType *>(key);
    return k.get_plain_key();
  }

  virtual void *search(const void *key) override {
    const auto &k = *static_cast<const KeyType *>(key);

    BTreeOLCValue value;
    bool success = cxl_btree_->lookup(k, value);

    if (success == true) {
      // CHECK(value.is_valid == true);
      return value.row.get();
    } else {
      return nullptr;
    }
  }

  virtual void scan(const void *min_key,
                    std::function<bool(const void *, void *, bool)> scan_processor) override {
    const auto &min_k = *static_cast<const KeyType *>(min_key);

    auto processor = [&](const KeyType &key, BTreeOLCValue &value, bool is_last_tuple) -> bool {
      bool should_end = scan_processor(&key, value.row.get(), is_last_tuple);

      if (should_end == false) {
        return false;
      } else {
        return true;
      }
    };

    cxl_btree_->scanForUpdate(min_k, processor);
  }

  // OCC scan with leaf node version tracking for phantom detection
  virtual void scanOCC(
      const void *min_key,
      std::function<bool(const void *, void *, bool, void *, uint64_t)> scan_processor,
      const std::function<void(void *, uint64_t)> &gap_leaf_observer = {}) override {
    const auto &min_k = *static_cast<const KeyType *>(min_key);

    auto processor = [&](const KeyType &key, BTreeOLCValue &value, bool is_last_tuple,
                        void *leaf_node, uint64_t leaf_version) -> bool {
      bool should_end = scan_processor(&key, value.row.get(), is_last_tuple, 
                                       leaf_node, leaf_version);
      return should_end;
    };

    cxl_btree_->scanOCC(min_k, processor, gap_leaf_observer);
  }

  virtual bool insert(const void *key, void *row, bool is_placeholder = false,
                      LeafVersionChange *leaf_version_change = nullptr) override {
    const auto &k = *static_cast<const KeyType *>(key);

    BTreeOLCValue value;
    value.row = row;
    // if (is_placeholder == true)
    //   value.is_valid.store(false);
    // else
    //   value.is_valid.store(true);

    bool success = cxl_btree_->insert(k, value, leaf_version_change);
    return success;
  }

  virtual bool insertNoContention(const void *key, void *row, bool is_placeholder = false) override {
    const auto &k = *static_cast<const KeyType *>(key);

    BTreeOLCValue value;
    value.row = row;
    // if (is_placeholder == true)
    //   value.is_valid.store(false);
    // else
    //   value.is_valid.store(true);

    bool success = cxl_btree_->insertNoContention(k, value);
    return success;
  }

  virtual bool remove(const void *key, void *row) override {
    const auto &k = *static_cast<const KeyType *>(key);

    bool success = cxl_btree_->remove(k);
    CHECK(success == true);

    return success;
  }

  // Insert and lock next key (used by XTRA protocol)
  bool insert_lock_next_key(
      const void *key, void *row,
      std::function<bool(const void *, void *, void *)> next_key_processor,
      bool is_placeholder = false) {
    const auto &k = *static_cast<const KeyType *>(key);

    BTreeOLCValue value;
    value.row = row;
    // if (is_placeholder == true)
    //   value.is_valid.store(false);
    // else
    //   value.is_valid.store(true);

    auto processor = [&](const KeyType *key, BTreeOLCValue *value) -> bool {
      void *meta_ptr = value->row.get();
      void *data_ptr = value->row.get();

      return next_key_processor(key, meta_ptr, data_ptr);
    };

    bool success = cxl_btree_->insert_lock_next_key(k, value, processor);
    return success;
  }

  // Insert and lock next key with lazy allocation (used by 2PL protocols)
  // The processor returns {success, allocated_row} where row is only allocated on success
  bool insert_lock_next_key_lazy(
      const void *key,
      std::function<std::pair<bool, void *>(const void *, void *, void *)> next_key_processor,
      bool is_placeholder = false) override {
    const auto &k = *static_cast<const KeyType *>(key);

    auto processor = [&](const KeyType *key, BTreeOLCValue *value)
        -> std::pair<bool, BTreeOLCValue> {
      void *meta_ptr = value->row.get();
      void *data_ptr = value->row.get();

      // Call user processor to determine if should proceed and get allocated row
      std::pair<bool, void *> result = next_key_processor(key, meta_ptr, data_ptr);
      bool should_insert = result.first;
      void *allocated_row = result.second;

      if (should_insert) {
        BTreeOLCValue btree_value;
        btree_value.row = allocated_row;
        // if (is_placeholder == true)
        //   btree_value.is_valid.store(false);
        // else
        //   btree_value.is_valid.store(true);

        return {true, btree_value};
      } else {
        return {false, BTreeOLCValue()};
      }
    };

    bool success = cxl_btree_->insert_lock_next_key_lazy(k, processor);
    return success;
  }

  // Insert with lazy allocation (used by OCC protocols like XTRA)
  // The value_allocator is called only after confirming the key doesn't exist.
  // This is simpler than insert_lock_next_key_lazy as it doesn't do next-key locking.
  bool insert_lazy(
      const void *key,
      std::function<std::pair<bool, void *>()> value_allocator,
      bool is_placeholder = false) override {
    const auto &k = *static_cast<const KeyType *>(key);

    auto btree_allocator = [&]() -> std::pair<bool, BTreeOLCValue> {
      // Call user allocator to allocate the row
      std::pair<bool, void *> result = value_allocator();
      bool should_insert = result.first;
      void *allocated_row = result.second;

      if (should_insert) {
        BTreeOLCValue btree_value;
        btree_value.row = allocated_row;
        return {true, btree_value};
      } else {
        return {false, BTreeOLCValue()};
      }
    };

    bool success = cxl_btree_->insert_lazy(k, btree_allocator);
    return success;
  }

  // Insert and process adjacent tuples (used by XTRA protocol)
  bool insert_and_process_adjacent_tuples(
      const void *key, void *row,
      std::function<bool(const void *prev_key, void *prev_meta, void *prev_data,
                         const void *next_key, void *next_meta, void *next_data)>
          processor,
      bool is_placeholder = false) override {
    const auto &k = *static_cast<const KeyType *>(key);

    BTreeOLCValue value;
    value.row = row;
    // if (is_placeholder == true)
    //   value.is_valid.store(false);
    // else
    //   value.is_valid.store(true);

    auto adjacent_tuples_processor = [&](const KeyType *prev_key, BTreeOLCValue *prev_value,
                                         const KeyType *next_key,
                                         BTreeOLCValue *next_value) -> bool {
      void *prev_meta_ptr = nullptr, *next_meta_ptr = nullptr;
      void *prev_data = nullptr, *next_data = nullptr;

      if (prev_value != nullptr) {
        prev_meta_ptr = prev_value->row.get();
        prev_data = prev_value->row.get();
      }
      if (next_value != nullptr) {
        next_meta_ptr = next_value->row.get();
        next_data = next_value->row.get();
      }

      return processor(prev_key, prev_meta_ptr, prev_data, next_key, next_meta_ptr, next_data);
    };

    bool success =
        cxl_btree_->insert_and_process_adjacent_tuples(k, value, adjacent_tuples_processor);
    return success;
  }

  // Remove and process adjacent tuples (used by XTRA protocol)
  // Conditional removal based on processor's return value
  bool remove_and_process_adjacent_tuples(
      const void *key,
      std::function<bool(const void *prev_key, void *prev_meta, void *prev_data,
                         const void *cur_key, void *cur_meta, void *cur_data,
                         const void *next_key, void *next_meta, void *next_data)>
          processor) override {
    const auto &k = *static_cast<const KeyType *>(key);

    auto adjacent_tuples_processor =
        [&](const KeyType *prev_key, BTreeOLCValue *prev_value, const KeyType *cur_key,
            BTreeOLCValue *cur_value, const KeyType *next_key, BTreeOLCValue *next_value) -> bool {
      void *prev_meta = nullptr, *cur_meta = nullptr, *next_meta = nullptr;
      void *prev_data = nullptr, *cur_data = nullptr, *next_data = nullptr;

      if (prev_value != nullptr) {
        prev_meta = prev_value->row.get();
        prev_data = prev_value->row.get();
      }
      if (cur_value != nullptr) {
        cur_meta = cur_value->row.get();
        cur_data = cur_value->row.get();
      }
      if (next_value != nullptr) {
        next_meta = next_value->row.get();
        next_data = next_value->row.get();
      }

      return processor(prev_key, prev_meta, prev_data, cur_key, cur_meta, cur_data, next_key,
                       next_meta, next_data);
    };

    bool success = cxl_btree_->remove_and_process_adjacent_keys(k, adjacent_tuples_processor);
    CHECK(success == true);

    return success;
  }

  virtual std::size_t tableID() override { return tableID_; }

  virtual std::size_t partitionID() override { return partitionID_; }

  void refresh_index_root() override { cxl_btree_->refreshRoot(); }

 private:
  CXLBTree *cxl_btree_;
  std::size_t tableID_;
  std::size_t partitionID_;
};

}  // namespace star

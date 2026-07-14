#pragma once
// Adapted from https://github.com/zxjcarrot/spitfire/blob/main/include/engine/btreeolc.h
// Contributors: Jie Hou, Yilin Chen, Xinjing ZHou

// XTRA's shared-memory BTreeOLC variant uses offset_ptr for position-independent
// CXL pointers and cxlalloc for dynamic memory management. Node ownership and
// versions reside in the Coordination Directory rather than in each node.
//
// The readLockOrRestart/readUnlockOrRestart/downgradeToReadLock names are
// inherited from the BTreeOLC interface. They take or retain optimistic version
// snapshots; they do not acquire reader ownership in the Coordination Directory.

#include <immintrin.h>
#include <sched.h>

#include <atomic>
#include <boost/interprocess/offset_ptr.hpp>
#include <cassert>
#include <cstring>
#include <functional>
#include <iostream>
#include <queue>
#include <random>
#include <thread>
#include <type_traits>  // std::{enable_if,is_trivial}
#include <utility>
#include <vector>

#include "common/CXLMemory.h"
#include "common/CXL_EBR.h"
#include "common/CoordDir.h"
#include "common/atomic_offset_ptr.hpp"
#include "common/btree_olc_cxl_hcctable/EBR_CXL.h"
#include "glog/logging.h"

namespace btreeolc_cxl_hcctable {

// Import the shared Coordination Directory instance from the star namespace.
using star::global_coord_dir;

constexpr float kMergeThreshold = 0.4;
constexpr uint64_t kPageSize = 4096;
constexpr uint64_t kLeafPageSize = 4096;

/**
 * Version word structure (64-bit atomic):
 * ========================================
 *
 * Bit layout:
 * [63 ··················· 11][10][9 ······ 0]
 *        Version Counter     Lock  Readers
 *
 * - Bits [0-9]:   Reader count (for iterators that pin the node)
 * - Bit [10]:     Write lock bit (1 = locked, 0 = unlocked)
 * - Bits [11-63]: Version counter (incremented on each write)
 *
 * Key invariant: Writers increment version counter by clearing bit 10
 * (via fetch_add(kLockMask)), which has the dual effect of:
 * 1. Clearing the lock bit (1 + 1 = 0 with carry)
 * 2. Incrementing the version number (carry propagates upward)
 */
constexpr uint64_t kLockMask = 1 << 10;          // 0x400: Bit 10 is the lock bit
constexpr uint64_t kReaderMask = kLockMask - 1;  // 0x3FF: Bits 0-9 for reader count
constexpr uint64_t kVersionMask = ~kReaderMask;  // 0xFFFF_FFFF_FFFF_FC00: Bits 10-63 for version

struct LatchBase {
  std::atomic<uint64_t> word{0};
};

enum class RemovePredicateResult {
  GOOD = 0,
  VALUE_HAS_OTHER_REFERENCE,
  VALUE_NOT_SATISFYING_PREDICATE
};
enum class RemoveResult {
  GOOD = 0,
  KEY_NOT_FOUND,
  VALUE_HAS_OTHER_REFERENCE,
  VALUE_NOT_SATISFYING_PREDICATE
};

static inline void prefetch(char *ptr, size_t len) {
  // if (ptr == nullptr) return;
  // for (char *p = ptr; p < ptr + len; p += 64) {
  //     __builtin_prefetch(p);
  // }
}

/**
 * class BPlusTree
 * This implementation assumes that KeyType has properly implemented default constructor,
 * copy-constructor, assignment-constructor, destructor. This class only manages the memory occupied
 * by the KeyType object itself. Therefore, KeyType should also properly implement deep-copying and
 * destructor. It will also use move-constructor if implemented.
 * @param KeyComparator a<b -1, a==b 0, a>b 1
 * @param ValueComparator a==b 0, a!=b 1
 */
template <class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          std::size_t UpdateThreshold = 1024, uint64_t LeafPageSize = kLeafPageSize,
          uint64_t InnerPageSize = kPageSize>
class BPlusTree {
 public:
  /** this is the element type of the leaf node */
  using KeyValuePair = std::pair<KeyType, ValueType>;

  /**
   * enum class NodeType - B+ Tree node type
   */
  enum class NodeType : uint8_t { BTreeInner = 1,
                                  BTreeLeaf = 2 };

  /**
   * class NodeMetaData - Holds node metadata
   */
  class NodeMetaData {
   public:
    /** node type */
    NodeType type_;

    /** child count */
    uint16_t count_;

    /** node size in bytes - for efficient memory operations */
    uint32_t size_;

    NodeMetaData(NodeType nodeType) : type_(nodeType), count_(0), size_(nodeType == NodeType::BTreeLeaf ? sizeof(BTreeLeaf) : sizeof(BTreeInner)) {}
  };

  /**
   * Generic base for leaf and inner nodes.
   *
   * Nodes contain only tree metadata. NodeBase maps its CXL address to a
   * CoordSlot and delegates ownership, version validation, and cache freshness
   * to the shared Coordination Directory.
   */
  class alignas(8) NodeBase {
   private:
    NodeMetaData meta_;

   public:
    NodeBase(NodeType nodeType) : meta_{nodeType} {}
    NodeType getType() const { return meta_.type_; }
    uint16_t getCount() const { return meta_.count_; }
    void setCount(uint16_t count) { meta_.count_ = count; }
    size_t getSize() const { return meta_.size_; }

    // Preserve the BTreeOLC interface while delegating to the CoordDir slot
    // selected by this node's CXL address.

    inline uint64_t readLockOrRestart(bool &needRestart) {
      return global_coord_dir->readVersionOrRestart(this, needRestart, getSize());
    }

    inline void iteratorEnter(bool &needRestart) {
      global_coord_dir->iteratorEnter(this, needRestart);
    }

    inline void iteratorLeave() {
      global_coord_dir->iteratorLeave(this);
    }

    inline void writeLockOrRestart(bool &needRestart) {
      uint64_t version;
      global_coord_dir->writeLockOrRestart(this, version, needRestart, getSize());
    }

    inline void upgradeToWriteLockOrRestart(uint64_t &version, bool &needRestart) {
      global_coord_dir->upgradeToWriteLockOrRestart(this, version, needRestart, getSize());
    }

    inline void writeUnlock() {
      global_coord_dir->writeUnlock(this);
    }

    inline void readUnlockOrRestart(uint64_t startRead, bool &needRestart, bool ebr = true) {
      global_coord_dir->validateVersionOrRestart(this, startRead, needRestart);
    }

    inline void checkOrRestart(uint64_t startRead, bool &needRestart) {
      global_coord_dir->validateVersionOrRestart(this, startRead, needRestart);
    }

    inline void downgradeToReadLock(uint64_t &version) {
      global_coord_dir->writeUnlockAndGetVersion(this, version);
    }
  };

  /**
   * We use `new[]` to allocate a block of memory, then use `placement new` to
   * construct `BTreeLeaf/BTreeInner`. So when want to free the memory occupied
   * by `BTreeLeaf/BTreeInner`, should use `delete[]`.
   */
  struct Deallocator {
    void operator()(void *n) const {
      assert(((uint64_t)n) != 0xffffffffffffffffull);
      /*
       * `n` maybe `NodeType *` or `char *`. If it's `NodeType *`, NO need to
       * call its dtor manually beause there are no valid keys in that page.
       */
      memset(n, 0xff, LeafPageSize);
      // delete[] reinterpret_cast<char *>(n);  // free memory
    }
  };

  /**
   * class StackNodeElement - used when delete nodes recursively
   */
  struct StackNodeElement {
    boost::interprocess::offset_ptr<NodeBase> node;
    int pos;
    uint64_t version;
  };

  /**
   * class BTreeLeaf - leaf node
   */
  class BTreeLeaf : public NodeBase {
   public:
    static constexpr uint64_t maxEntries =
        (LeafPageSize - sizeof(NodeBase) - sizeof(boost::interprocess::offset_ptr<BTreeLeaf>) * 2) /
        (sizeof(KeyValuePair));
    static_assert(maxEntries >= 3, "maxEntries of BTreeLeaf must >= 3");

    boost::interprocess::offset_ptr<BTreeLeaf> pre_;
    boost::interprocess::offset_ptr<BTreeLeaf> next_;

    /** This is the array that we perform search on */
    KeyType keys_[maxEntries];
    ValueType values_[maxEntries];
    // KeyValuePair data_[0];

    BTreeLeaf() : NodeBase(NodeType::BTreeLeaf), pre_(nullptr), next_(nullptr) {}

    /**
     * NOTE: used by tests
     */
    int display(std::queue<NodeBase *> &nodeQueue) {
      assert(false);
      std::cout << "(";
      for (int i = 0; i < this->getCount(); i++) {
        // assert(data_[i].second != nullptr);
        // auto itr = data_[i].second->begin();
        // std::cout << data_[i].first.getValue();
        if (i != this->getCount() - 1) {
          std::cout << ",";
        }
      }
      std::cout << ") ";
      return 0;
    }

    /**
     * flag is true, erase the <key, valueList>
     * otherwise, erase the <key, value>
     *
     * return true if erase successfully
     */
    bool erase(int pos, const KeyComparator &keyComp_, const ValueComparator &valueComp_,
               bool flag) {
      // assert(keyComp_(keys_[pos], element.first) == 0);
      bool res = false;

      __adjust_elements_in_erase(pos);

      res = true;
      this->setCount(this->getCount() - 1);
      return res;
    }
    /**
     * @note Used when KeyType is trivial, e.g. `OLTPBtreeFixedLenKey`.
     */
    template <typename T = KeyType>
    typename std::enable_if<std::is_trivial<T>::value == true, void>::type
    __adjust_elements_in_erase(int pos) {
      memmove(keys_ + pos, keys_ + pos + 1, sizeof(KeyType) * (this->getCount() - pos - 1));
      // memmove(values_ + pos, values_ + pos + 1, sizeof(ValueType) * (this->getCount() - pos -
      // 1));
      for (int i = 0; i < this->getCount() - pos - 1; i++) {
        values_[pos + i] = values_[pos + 1 + i];
      }
      // for (uint16_t i = pos; i < this->getCount() - 1u; i++) {
      //     keys_[i] = keys_[i + 1];
      //     values_[i] = values_[i + 1];
      // }
      keys_[this->getCount() - 1].~KeyType();
      values_[this->getCount() - 1].~ValueType();
      // call dtor manually
    }
    /**
     * @note Used when KeyType is non-trivial, e.g. `OLTPBtreeVarlenKey`.
     */
    template <typename T = KeyType>
    typename std::enable_if<std::is_trivial<T>::value == false, void>::type
    __adjust_elements_in_erase(int pos) {
      assert(false);
      /*
       * Here wants to erase key at `pos`, should transfer the pointer first.
       */
      // char *ptr = data_[pos].first.transfer();

      // for (uint16_t i = pos; i < this->getCount() - 1u; i++) {
      //     data_[i].first = data_[i + 1].first;
      //     data_[i].second = data_[i + 1].second;
      // }
      // data_[this->getCount() - 1].~KeyValuePair();  // call dtor manually

      // /*
      //  * It is safe to delete the pointer here because already hold the
      //  * write lock of the leaf page.
      //  */
      // delete[] ptr;
    }

    bool hasEnoughSpace(int need) { return this->getCount() + need <= (int)maxEntries; }

    /**
     * merge right `sibling`
     * `sibling` need to be reclaimed
     */
    void merge(BTreeLeaf *sibling) {
      assert(hasEnoughSpace(sibling->getCount()));
      for (uint16_t i = this->getCount(); i < sibling->getCount() + this->getCount(); i++) {
        new (&keys_[i]) KeyType{sibling->keys_[i - this->getCount()]};  // Placement new
        new (&values_[i]) ValueType{sibling->values_[i - this->getCount()]};
        sibling->keys_[i - this->getCount()].~KeyType();  // call dtor manually
        sibling->values_[i - this->getCount()].~ValueType();
      }
      this->setCount(this->getCount() + sibling->getCount());
      this->next_ = sibling->next_.get();
      if (this->next_.get())
        sibling->next_->pre_ = this;
      assert(((uint64_t)sibling) != 0xffffffffffffffffull);
      star::cxl_memory.cxlalloc_free_wrapper(sibling, kLeafPageSize, star::CXLMemory::INDEX_FREE);
      star::global_ebr_meta->add_retired_object(sibling, kLeafPageSize,
                                                star::CXLMemory::INDEX_FREE);
    }

    bool needMerge() { return this->getCount() / (maxEntries + 0.0) < kMergeThreshold; }

    int getSurplus() {
      int threshold = std::ceil(maxEntries * kMergeThreshold);
      return this->getCount() - threshold;
    }

    bool isFull() { return this->getCount() == maxEntries; }

    ValueType getValue(const KeyType &k, const KeyComparator &keyComp_,
                       std::function<ValueType(void)> createValue, bool &success) {
      assert(this->getCount() < maxEntries);
      unsigned pos = -1;
      pos = lowerBound(k, keyComp_);
      if (pos < this->getCount() && keyComp_(keys_[pos], k) == 0) {
        // already exists
        success = false;
        return values_[pos];
      } else {
        if (pos == this->getCount()) {
          // Placement new
          new (&keys_[this->getCount()]) KeyType{k};
          new (&values_[this->getCount()]) ValueType{createValue()};
        } else {
          // Placement new
          new (&keys_[this->getCount()]) KeyType{keys_[this->getCount() - 1]};
          new (&values_[this->getCount()]) ValueType{values_[this->getCount() - 1]};
          for (uint16_t i = this->getCount() - 1; i > pos; i--) {
            keys_[i] = keys_[i - 1];
            values_[i] = values_[i - 1];
          }
          keys_[pos] = k;
          values_[pos] = createValue();
        }
        this->setCount(this->getCount() + 1);
        success = true;
        return values_[pos];
      }
    }

    unsigned lowerBound(const KeyType &k, const KeyComparator &keyComp_) {
      if (this->getCount() < 128) {
        int left = 0;
        while (left < this->getCount() && keyComp_(this->keys_[left], k) < 0)
          ++left;
        return left;
      } else {
        int left = 0, right = this->getCount() - 1;
        while (left <= right) {
          int mid = left + (right - left) / 2;
          int comp = keyComp_(keys_[mid], k);
          if (comp == 0)
            return mid;
          else if (comp < 0)
            left = mid + 1;
          else
            right = mid - 1;
        }
        return left;
      }
    }

    __attribute__((deprecated)) void update(const KeyType &k, ValueType p, unsigned pos) {
      assert(keyComp_(keys_[pos], k) == 0);
      values_[pos] = p;
    }

    const KeyType &max_key() {
      assert(this->getCount());
      return keys_[this->getCount() - 1];
    }

    // void insert_at(KeyType k, ValueType p, unsigned pos) {
    //     assert(keyComp_(data_[pos].first, k) == 0);
    //     if (this->getCount()) {
    //         for (uint16_t i = this->getCount(); i > pos; i--) {
    //             data_[i].first = data_[i - 1].first;
    //             data_[i].second = data_[i - 1].second;
    //         }
    //         data_[pos].first = k;
    //         data_[pos].second = p;
    //     } else {
    //         data_[0].first = k;
    //         data_[0].second = p;
    //     }
    //     setCount(this->getCount() + 1);
    // }

    /**
     * return v (in the b+tree) and false , if <k, v> already exists
     * otherwise return v and true
     */
    ValueType insert(const KeyType &k, ValueType v, const KeyComparator &keyComp_, bool &success) {
      assert(this->getCount() < maxEntries);
      unsigned pos = -1;
      pos = lowerBound(k, keyComp_);
      if (pos < this->getCount() && keyComp_(keys_[pos], k) == 0) {
        // already exists
        success = false;
        return values_[pos];
      } else {
        if (pos == this->getCount()) {
          // Placement new
          new (&keys_[this->getCount()]) KeyType{k};
          new (&values_[this->getCount()]) ValueType{v};
        } else {
          // Placement new
          new (&keys_[this->getCount()]) KeyType{keys_[this->getCount() - 1]};
          new (&values_[this->getCount()]) ValueType{values_[this->getCount() - 1]};
          for (uint16_t i = this->getCount() - 1; i > pos; i--) {
            keys_[i] = keys_[i - 1];
            values_[i] = values_[i - 1];
          }
          keys_[pos] = k;
          values_[pos] = v;
        }
        this->setCount(this->getCount() + 1);
        success = true;
        return v;
      }
    }

    /**
     * return v (in the b+tree) and false , if <k, v> already exists
     * otherwise return v and true
     */
    bool insert(const KeyType &k, const ValueType &v, const KeyComparator &keyComp_) {
      assert(this->getCount() < maxEntries);
      unsigned pos = -1;
      pos = lowerBound(k, keyComp_);
      if (pos < this->getCount() && keyComp_(keys_[pos], k) == 0) {
        // already exists
        return false;
      } else {
        if (pos == this->getCount()) {
          // Placement new
          new (&keys_[this->getCount()]) KeyType{k};
          new (&values_[this->getCount()]) ValueType{v};
        } else {
          // Placement new
          new (&keys_[this->getCount()]) KeyType{keys_[this->getCount() - 1]};
          new (&values_[this->getCount()]) ValueType{values_[this->getCount() - 1]};
          for (uint16_t i = this->getCount() - 1; i > pos; i--) {
            keys_[i] = keys_[i - 1];
            values_[i] = values_[i - 1];
          }
          keys_[pos] = k;
          values_[pos] = v;
        }
        this->setCount(this->getCount() + 1);
        return true;
      }
    }

    /**
     * split leaf node
     */
    BTreeLeaf *split(KeyType &sep) {
      char *base = reinterpret_cast<char *>(star::cxl_memory.cxlalloc_malloc_wrapper(
          LeafPageSize, star::CXLMemory::INDEX_ALLOCATION));
      BTreeLeaf *newLeaf = new (base) BTreeLeaf();  // Placement new

      newLeaf->setCount(this->getCount() - (this->getCount() / 2));
      newLeaf->next_ = next_.get();
      newLeaf->pre_ = this;

      this->setCount(this->getCount() - newLeaf->getCount());
      next_ = newLeaf;

      for (uint16_t i = 0; i < newLeaf->getCount(); i++) {
        new (&newLeaf->keys_[i]) KeyType{keys_[i + this->getCount()]};        // Placement new
        new (&newLeaf->values_[i]) ValueType{values_[i + this->getCount()]};  // Placement new
        keys_[i + this->getCount()].~KeyType();
        values_[i + this->getCount()].~ValueType();  // call dtor manually
      }

      __get_separate_key_in_split(sep);

      return newLeaf;
    }
    /**
     * @note Used when KeyType is trivial, e.g. `OLTPBtreeFixedLenKey`.
     */
    template <typename T = KeyType>
    typename std::enable_if<std::is_trivial<T>::value == true, void>::type
    __get_separate_key_in_split(KeyType &sep) {
      sep = keys_[this->getCount() - 1];
    }
    /**
     * @note Used when KeyType is non-trivial, e.g. `OLTPBtreeVarlenKey`.
     */
    template <typename T = KeyType>
    typename std::enable_if<std::is_trivial<T>::value == false, void>::type
    __get_separate_key_in_split(KeyType &sep) {
      assert(false);
      /*
       * separate key will push up to the node's parent, so here should
       * deep copy the key, because do NOT allow two non-trivial KeyType
       * share the same pointer, otherwise will cause "double free".
       */
      sep = keys_[this->getCount() - 1].deepCopy();
    }
  };
  static_assert(LeafPageSize >= sizeof(BTreeLeaf), "LeafPageSize too small");

  /**
   * BTreeInner - inner node
   */
  class BTreeInner : public NodeBase {
   public:
    static constexpr uint64_t maxEntries =
        (InnerPageSize - sizeof(NodeBase)) /
        (sizeof(KeyType) + sizeof(boost::interprocess::offset_ptr<NodeBase>));
    static_assert(maxEntries >= 3, "maxEntries of BTreeInner must >= 3");

    static constexpr uint64_t childOffset = maxEntries * sizeof(KeyType);

    /**
     * Layout of `data_`:
     *  -------------------------------------------------------------------
     *  | Key 0 | Key 1 | ... | Key N | Child 0 | Child 1 | ... | Child N |
     *  -------------------------------------------------------------------
     */
    char data_[0];

    BTreeInner() : NodeBase(NodeType::BTreeInner) {}

    KeyType &keyAt(size_t i) {
      return *reinterpret_cast<KeyType *>(reinterpret_cast<intptr_t>(data_) + i * sizeof(KeyType));
    }

    boost::interprocess::offset_ptr<NodeBase> &childAt(size_t i) {
      return *reinterpret_cast<boost::interprocess::offset_ptr<NodeBase> *>(
          reinterpret_cast<intptr_t>(data_) + childOffset +
          i * sizeof(boost::interprocess::offset_ptr<NodeBase>));
    }

    void newKey(const size_t pos, const KeyType &key) {
      new (&keyAt(pos)) KeyType{key};  // Placement new
    }

    bool isFull() { return this->getCount() == (maxEntries - 1); }

    /**
     * erase the key at `pos` and the child at `pos + 1`
     * return whether a merge opt is required
     * When the type and number of nodes are InnerNode and 0 respectively,
     * you need to change root node, old root node need to be reclaimed
     *
     * NOTE: return true, if need to change root node
     */
    bool erase(int pos) {
      __adjust_elements_in_erase(pos);

      this->setCount(this->getCount() - 1);
      return this->getCount() == 0;
    }
    /**
     * @note Used when KeyType is trivial, e.g. `OLTPBtreeFixedLenKey`.
     */
    template <typename T = KeyType>
    typename std::enable_if<std::is_trivial<T>::value == true, void>::type
    __adjust_elements_in_erase(int pos) {
      for (int i = pos; i < this->getCount() - 1; i++) {
        keyAt(i) = keyAt(i + 1);
      }
      keyAt(this->getCount() - 1).~KeyType();  // call dtor manually

      // always merge nodes to the left node, so remove the `pos + 1` child
      // memmove(&childAt(pos + 1), &childAt(pos + 2),
      // sizeof(boost::interprocess::offset_ptr<NodeBase>) * (this->getCount() - pos - 1));
      for (int i = 0; i < this->getCount() - pos - 1; i++) {
        childAt(pos + 1 + i) = childAt(pos + 2 + i).get();
      }
    }
    /**
     * @note Used when KeyType is non-trivial, e.g. `OLTPBtreeVarlenKey`.
     */
    template <typename T = KeyType>
    typename std::enable_if<std::is_trivial<T>::value == false, void>::type
    __adjust_elements_in_erase(int pos) {
      assert(false);
      /*
       * Here wants to erase key at `pos`, should transfer the pointer first.
       */
      char *ptr = keyAt(pos).transfer();

      for (int i = pos; i < this->getCount() - 1; i++) {
        keyAt(i) = keyAt(i + 1);
      }
      keyAt(this->getCount() - 1).~KeyType();  // call dtor manually

      /*
       * Because of OLC strategy, can NOT delete pointer here, should transfer
       * the pointer to EBR, it will delete the pointer safely.
       */
      assert(((uint64_t)ptr) != 0xffffffffffffffffull);
      star::cxl_memory.cxlalloc_free_wrapper(ptr, kLeafPageSize, star::CXLMemory::INDEX_FREE);
      star::global_ebr_meta->add_retired_object(ptr, kLeafPageSize, star::CXLMemory::INDEX_FREE);

      // always merge nodes to the left node, so remove the `pos + 1` child
      // memmove(&childAt(pos + 1), &childAt(pos + 2),
      // sizeof(boost::interprocess::offset_ptr<NodeBase>) * (this->getCount() - pos - 1));
      for (int i = 0; i < this->getCount() - pos - 1; i++) {
        childAt(pos + 1 + i) = childAt(pos + 2 + i).get();
      }
    }

    void merge(BTreeInner *sibling, const KeyType &subTreeMaxKey) {
      __adjust_elements_in_merge(sibling, subTreeMaxKey);

      this->setCount(this->getCount() + 1);
      this->setCount(this->getCount() + sibling->getCount());

      assert(((uint64_t)sibling) != 0xffffffffffffffffull);
      star::cxl_memory.cxlalloc_free_wrapper(sibling, kLeafPageSize, star::CXLMemory::INDEX_FREE);
      star::global_ebr_meta->add_retired_object(sibling, kLeafPageSize,
                                                star::CXLMemory::INDEX_FREE);
    }
    /**
     * @note Used when KeyType is trivial, e.g. `OLTPBtreeFixedLenKey`.
     */
    template <typename T = KeyType>
    typename std::enable_if<std::is_trivial<T>::value == true, void>::type
    __adjust_elements_in_merge(BTreeInner *sibling, const KeyType &subTreeMaxKey) {
      newKey(this->getCount(), subTreeMaxKey);

      for (uint16_t i = 0; i < sibling->getCount(); i++) {
        newKey(this->getCount() + 1 + i, sibling->keyAt(i));
        sibling->keyAt(i).~KeyType();  // call dtor manually
      }

      // memmove(&childAt(this->getCount() + 1), &sibling->childAt(0),
      // sizeof(boost::interprocess::offset_ptr<NodeBase>) * (sibling->getCount() + 1));
      for (int i = 0; i < sibling->getCount() + 1; i++) {
        childAt(this->getCount() + 1 + i) = sibling->childAt(i).get();
      }
    }
    /**
     * @note Used when KeyType is non-trivial, e.g. `OLTPBtreeVarlenKey`.
     */
    template <typename T = KeyType>
    typename std::enable_if<std::is_trivial<T>::value == false, void>::type
    __adjust_elements_in_merge(BTreeInner *sibling, const KeyType &subTreeMaxKey) {
      /*
       * Here should deep copy `subTreeMaxKey`, because do NOT allow two
       * non-trivial KeyType share the same pointer, otherwise will cause
       * "double free".
       */
      newKey(this->getCount(), subTreeMaxKey.deepCopy());

      for (uint16_t i = 0; i < sibling->getCount(); i++) {
        newKey(this->getCount() + 1 + i, sibling->keyAt(i));
        sibling->keyAt(i).~KeyType();  // call dtor manually
      }

      // memmove(&childAt(this->getCount() + 1), &sibling->childAt(0),
      // sizeof(boost::interprocess::offset_ptr<NodeBase>) * (sibling->getCount() + 1));
      for (int i = 0; i < sibling->getCount() + 1; i++) {
        childAt(this->getCount() + 1 + i) = sibling->childAt(i).get();
      }
    }

    bool hasEnoughSpace(int need) { return this->getCount() + need + 1 < (int)maxEntries; }

    unsigned lowerBound(const KeyType &k, const KeyComparator &keyComp_) {
      if (this->getCount() < 128) {
        int left = 0;
        while (left < this->getCount() && keyComp_(keyAt(left), k) < 0)
          ++left;
        return left;
      } else {
        int left = 0, right = this->getCount() - 1;
        while (left <= right) {
          int mid = left + (right - left) / 2;
          int comp = keyComp_(keyAt(mid), k);
          if (comp == 0)
            return mid;
          else if (comp < 0)
            left = mid + 1;
          else
            right = mid - 1;
        }
        return left;
      }
    }

    bool needMerge() { return this->getCount() / (maxEntries + 0.0) < kMergeThreshold; }

    int getSurplus() {
      int threshold = std::ceil(maxEntries * kMergeThreshold);
      return this->getCount() - threshold;
    }

    BTreeInner *split(KeyType &sep) {
      char *base = reinterpret_cast<char *>(star::cxl_memory.cxlalloc_malloc_wrapper(
          InnerPageSize, star::CXLMemory::INDEX_ALLOCATION));
      BTreeInner *newInner = new (base) BTreeInner();  // Placement new

      newInner->setCount(this->getCount() - (this->getCount() / 2));
      this->setCount(this->getCount() - newInner->getCount() - 1);

      sep = keyAt(this->getCount());
      /*
       * separate key will push up to the node's parent,
       * so need to destruct separate key here and NO need
       * to transfer pointer.
       */
      keyAt(this->getCount()).~KeyType();  // call dtor manually

      for (uint16_t i = 0; i < newInner->getCount(); i++) {
        newInner->newKey(i, keyAt(this->getCount() + 1 + i));
        keyAt(this->getCount() + 1 + i).~KeyType();  // call dtor manually
      }

      // memcpy(&newInner->childAt(0), &childAt(this->getCount() + 1),
      // sizeof(boost::interprocess::offset_ptr<NodeBase>) * (newInner->getCount() + 1));
      for (int i = 0; i < newInner->getCount() + 1; i++) {
        newInner->childAt(i) = childAt(this->getCount() + 1 + i).get();
      }

      return newInner;
    }

    const KeyType &max_key() {
      assert(this->getCount());
      return keyAt(this->getCount() - 1);
    }

    void insert(const KeyType &k, NodeBase *child, const KeyComparator &keyComp_) {
      assert(this->getCount() < maxEntries - 1);
      unsigned pos = lowerBound(k, keyComp_);
      if (pos == this->getCount()) {
        newKey(this->getCount(), k);
      } else {
        newKey(this->getCount(), keyAt(this->getCount() - 1));
        for (uint16_t i = this->getCount() - 1; i > pos; i--) {
          keyAt(i) = keyAt(i - 1);
        }
        keyAt(pos) = k;
      }

      // memmove(&childAt(pos + 1), &childAt(pos), sizeof(boost::interprocess::offset_ptr<NodeBase>)
      // * (this->getCount() - pos + 1));
      for (int i = this->getCount() - pos; i >= 0; i--) {
        childAt(pos + 1 + i) = childAt(pos + i).get();
      }
      childAt(pos) = child;

      std::swap(childAt(pos), childAt(pos + 1));
      this->setCount(this->getCount() + 1);
    }

    /**
     * NOTE: used by tests
     */
    int display(std::queue<NodeBase *> &nodeQueue) {
      std::cout << "[";
      for (int i = 0; i < this->getCount(); i++) {
        std::cout << keyAt(i).getValue();
        if (i != this->getCount() - 1) {
          std::cout << '|';
        }
      }
      std::cout << "] ";

      if (this->getCount()) {
        for (int i = 0; i <= this->getCount(); i++) {
          nodeQueue.push(childAt(i).get());
        }
        return this->getCount() + 1;
      } else {
        return 0;
      }
    }
  };
  static_assert(InnerPageSize > sizeof(BTreeInner), "InnerPageSize too small");

  /**
   * NOTE: developing
   */
  class BPlusTreeIterator {
    /** Enum that represents the state of the iterator */
    enum IteratorState { VALID,
                         END,
                         REND,
                         RETRY1,
                         INVALID };

    boost::interprocess::offset_ptr<BTreeLeaf> curNode_;
    int curPos_;
    IteratorState state_;

   public:
    BPlusTreeIterator() : curNode_(nullptr), curPos_(-1), state_(VALID) {}

    ~BPlusTreeIterator() {
      if (curNode_.get()) {
        curNode_->iteratorLeave();
      }
    }

    /**
     * Assuming that curNode has increase the number of readers by one
     */
    BPlusTreeIterator(BTreeLeaf *curNode, int curPos) : curNode_(curNode), curPos_(curPos) {
      if (curNode_.get() == nullptr || curNode_->getCount() == curPos) {
        setEndIterator(true);
        return;
      }
      state_ = IteratorState::VALID;
      assert(curPos >= 0);
    }

    BPlusTreeIterator &operator=(const BPlusTreeIterator &) = delete;

    void operator++(int) { forward(); }

    void operator++() { forward(); }

    void operator--(int) { backward(); }

    void operator--() { backward(); }

    /**
     * Equality operator to check if two iterators are equal
     * @param itr Iterator to be compared with this iterator
     * @return true if iterators are equal, false otherwise
     *
     * NOTE: developing
     */
    bool operator==(const BPlusTreeIterator &itr) {
      bool result =
          (curNode_.get() == itr.curNode_.get() && curPos_ == itr.curPos_ && state_ == itr.state_);
      return result;
    }

    bool operator!=(const BPlusTreeIterator &itr) {
      bool result =
          (curNode_.get() == itr.curNode_.get() && curPos_ == itr.curPos_ && state_ == itr.state_);
      return !result;
    }

    const KeyType &key() const { return curNode_->keys_[curPos_]; }

    const ValueType &value() const { return curNode_->values_[curPos_]; }

    /**
     * Resets the iterator to represent a dummy iterator.
     */
    void resetIterator(bool itrLeave) {
      if (curNode_.get() && itrLeave) {
        curNode_->iteratorLeave();
      }
      curNode_ = nullptr;
      curPos_ = -1;
    }

    /**
     * Sets the state of the iterator to END iterator
     */
    void setEndIterator(bool itrLeave = false) {
      resetIterator(itrLeave);
      state_ = IteratorState::END;
    }

    /**
     * Sets the state of the iterator to RETRY iterator
     */
    void setRetryIterator(bool itrLeave = false) {
      resetIterator(itrLeave);
      state_ = IteratorState::RETRY1;
    }

    /**
     * Returns End() iterator
     */
    static BPlusTreeIterator getEndIterator() {
      auto iterator = BPlusTreeIterator();
      iterator.setEndIterator();
      return iterator;
    }

    /**
     * Returns Retry() iterator
     */
    static BPlusTreeIterator getRetryIterator() {
      auto iterator = BPlusTreeIterator();
      iterator.setRetryIterator();
      return iterator;
    }

   private:
    /**
     * called when iterator move to the next leaf node
     */
    void forward() {
      assert(state_ == IteratorState::VALID);
      bool needRestart = false;
      curPos_++;
      // move to next leafNode
      if (curPos_ >= static_cast<int>(curNode_->getCount())) {
        if (curNode_->next_.get() == nullptr) {
          setEndIterator(true);
          return;
        }
        auto preNode = curNode_.get();
        curNode_ = curNode_->next_.get();
        curNode_->iteratorEnter(needRestart);
        if (needRestart) {
          preNode->iteratorLeave();
          setRetryIterator();
          return;
        }
        preNode->iteratorLeave();
        curPos_ = 0;
      }
    }

    /**
     * called when iterator move to the previous leaf node
     */
    void backward() {
      assert(state_ == IteratorState::VALID);
      bool needRestart = false;
      curPos_--;
      // move to previous leafNode
      if (curPos_ < 0) {
        if (curNode_->pre_.get() == nullptr) {
          setEndIterator(true);
          return;
        }
        auto preNode = curNode_.get();
        curNode_ = curNode_->pre_.get();
        curNode_->iteratorEnter(needRestart);
        if (needRestart) {
          preNode->iteratorLeave();
          setRetryIterator();
          return;
        }
        preNode->iteratorLeave();
        curPos_ = curNode_->getCount() - 1;
      }
    }
  };

  /**
   * NOTE: used by tests
   */
  void display() {
    NodeBase *node = root_.load();
    // std::cout << node->getCount() << std::endl;
    std::queue<NodeBase *> nodeQueue;

    std::cout << "++++++\n";
    int p_sum;
    if (node->getType() == NodeType::BTreeLeaf) {
      p_sum = reinterpret_cast<BTreeLeaf *>(node)->display(nodeQueue);
    } else {
      p_sum = reinterpret_cast<BTreeInner *>(node)->display(nodeQueue);
    }

    std::cout << std::endl;
    int sum = 0;
    while (nodeQueue.empty() == false) {
      for (int i = 0; i < p_sum; i++) {
        node = nodeQueue.front();
        nodeQueue.pop();

        if (node->getType() == NodeType::BTreeLeaf) {
          sum += reinterpret_cast<BTreeLeaf *>(node)->display(nodeQueue);
        } else {
          sum += reinterpret_cast<BTreeInner *>(node)->display(nodeQueue);
        }
      }
      std::cout << std::endl;
      p_sum = sum;
      sum = 0;
    }
    std::cout << "------\n";
  }

  BPlusTree(bool isUnique = false, const KeyComparator &keyComp = KeyComparator{},
            const ValueComparator &valueComp = ValueComparator{})
      : keyComp_(keyComp), valueComp_(valueComp), keyUnique_(isUnique) {
    char *base = reinterpret_cast<char *>(
        star::cxl_memory.cxlalloc_malloc_wrapper(LeafPageSize, star::CXLMemory::INDEX_ALLOCATION));
    root_.store(new (base) BTreeLeaf());  // Placement new
    stats_.leaf_nodes++;
    // std::cout << "BTreeLeaf::maxEntries = " << BTreeLeaf::maxEntries << ", "
    //           << "BTreeInner::maxEntries = " << BTreeInner::maxEntries << ".\n";
  }

  void makeRoot(const KeyType &k, NodeBase *leftChild, NodeBase *rightChild) {
    char *base = reinterpret_cast<char *>(
        star::cxl_memory.cxlalloc_malloc_wrapper(InnerPageSize, star::CXLMemory::INDEX_ALLOCATION));
    auto inner = new (base) BTreeInner();  // Placement new

    inner->setCount(1);
    inner->newKey(0, k);
    inner->childAt(0) = leftChild;
    inner->childAt(1) = rightChild;
    root_.store(inner);
  }

  void destroy(NodeBase *node) { CHECK(0); }

  ~BPlusTree() { CHECK(0); }

  int intRand(const int &min, const int &max) {
    static thread_local std::mt19937 generator;
    std::uniform_int_distribution<int> distribution(min, max);
    return distribution(generator);
  }

  /**
   * Adaptive yielding strategy for conflict resolution
   *
   * This implements exponential backoff to reduce contention when operations
   * need to restart due to concurrent modifications.
   *
   * Three-tier backoff strategy:
   *
   * Tier 1 (count ≤ 3): _mm_pause()
   *   - CPU-level hint for spin-wait loops
   *   - Reduces pipeline stalls and memory ordering violations
   *   - Improves performance of hyper-threading
   *   - Even on CPU-pinned threads, this helps with:
   *     * Reducing power consumption
   *     * Better pipeline utilization
   *     * Allowing other HT thread (if exists) to use core resources
   *
   * Tier 2 (3 < count ≤ 10): sched_yield()
   *   - System call to voluntarily yield CPU time slice
   *   - On CPU-pinned threads: Often returns immediately, but still useful:
   *     * Gives OS a scheduling point
   *     * Allows kernel threads / interrupts to run
   *     * Forces a context switch check
   *   - Lower overhead than sleep, higher than _mm_pause
   *
   * Tier 3 (count > 10 && wait=true): sleep_for(random(0-20μs))
   *   - True sleep with randomization
   *   - Randomization breaks lock-step behavior in high contention
   *   - Indicates severe contention - backing off significantly
   *   - Gives writers enough time to complete their critical sections
   *
   * @param count Number of restarts (used to determine backoff level)
   * @param wait If true, enables tier 3 (sleep) for write operations
   */
  void yield(int count, bool wait = false) {
    if (count > 10 && wait) {  // High contention: random sleep
#ifndef WINDOWS
      auto us = intRand(0, 20);
      std::this_thread::sleep_for(std::chrono::microseconds(us));
#else
      // TODO in windows
#endif
    } else if (count > 3) {  // Medium contention: yield time slice
#ifndef WINDOWS
      sched_yield();
#endif
    } else {  // Low contention: CPU pause
      _mm_pause();
    }
  }

  bool hasEnoughSpace(NodeBase *node, int count) {
    if (node->getType() == NodeType::BTreeInner) {
      return static_cast<BTreeInner *>(node)->hasEnoughSpace(count);
    } else {
      return static_cast<BTreeLeaf *>(node)->hasEnoughSpace(count);
    }
  }

  bool needMerge(NodeBase *node, int count) {
    if (node->getType() == NodeType::BTreeInner) {
      return static_cast<BTreeInner *>(node)->needMerge();
    } else {
      return static_cast<BTreeLeaf *>(node)->needMerge();
    }
  }

  int getSurplus(NodeBase *node) {
    if (node->getType() == NodeType::BTreeInner) {
      return static_cast<BTreeInner *>(node)->getSurplus();
    } else {
      return static_cast<BTreeLeaf *>(node)->getSurplus();
    }
  }
  /**
   * borrow data from sibling
   * when borrow from left, opt is 0
   * when borrow from right, opt is 1
   * `pos`: the left node pos in the parent node
   *        needed when update parent node
   */
  void reallocNode(NodeBase *left, NodeBase *right, int opt, BTreeInner *p, unsigned pos) {
    if (left->getType() == NodeType::BTreeLeaf) {
      auto a = static_cast<BTreeLeaf *>(left);
      auto b = static_cast<BTreeLeaf *>(right);
      if (opt) {
        /*
         * left borrow one from right
         *
         *        A                              C
         *      /   \                         /     \
         *  [ B ]   [ C  D ]     ==>      [ B  C ]  [ D ]
         *    |       |  |                  |  |      |
         *    b       c  d                  b  c      d
         */
        // adjust left node
        new (&a->keys_[a->getCount()]) KeyType{b->keys_[0]};        // Placement new
        new (&a->values_[a->getCount()]) ValueType{b->values_[0]};  // Placement new
        a->setCount(a->getCount() + 1);

        // adjust right node
        for (uint16_t i = 0; i < b->getCount() - 1; i++) {
          b->keys_[i] = b->keys_[i + 1];
          b->values_[i] = b->values_[i + 1];
        }
        b->keys_[b->getCount() - 1].~KeyType();  // call dtor manually
        b->values_[b->getCount() - 1].~ValueType();
        b->setCount(b->getCount() - 1);
      } else {
        /*
         * right borrow one from left
         *
         *         A                           B
         *      /     \                     /     \
         *  [ B  C ]  [ D ]     ==>      [ B ]   [ C D ]
         *    |  |      |                  |       |  |
         *    b  c      d                  b       c  d
         */
        // move right
        for (uint16_t i = b->getCount(); i > 0; i--) {
          new (&b->keys_[i]) KeyType{b->keys_[i - 1]};
          new (&b->values_[i]) ValueType{b->values_[i - 1]};
          b->keys_[i - 1].~KeyType();
          b->values_[i - 1].~ValueType();
        }
        b->setCount(b->getCount() + 1);
        a->setCount(a->getCount() - 1);
        for (int i = 0; i < 1; i++) {
          new (&b->keys_[i]) KeyType{a->keys_[a->getCount() + i]};
          new (&b->values_[i]) ValueType{a->values_[a->getCount() + i]};
          a->keys_[a->getCount() + i].~KeyType();
          a->values_[a->getCount() + i].~ValueType();
        }
      }
      // adjust parent: replace the parent key which in the `pos`
      __adjust_parent_in_reallocNode(p, pos, a->max_key());
    } else {
      auto a = static_cast<BTreeInner *>(left);
      auto b = static_cast<BTreeInner *>(right);
      if (opt) {
        /*
         * left borrow one from right
         *
         *        A                               C
         *      /   \                         /       \
         *  [ B ]   [ C  D ]     ==>      [B  A ]    [ D ]
         *  /  \    /  \  \              /  \  \     /  \
         *  a    b  c    d   e          a    b  c   d    e
         */
        // adjust left node
        a->setCount(a->getCount() + 1);
        a->newKey(a->getCount() - 1, p->keyAt(pos));
        a->childAt(a->getCount()) = b->childAt(0).get();

        // adjust parent
        p->keyAt(pos) = b->keyAt(0);

        // adjust right node
        // memmove(&b->childAt(0), &b->childAt(1), sizeof(boost::interprocess::offset_ptr<NodeBase>)
        // * (b->getCount()));
        for (int i = 0; i < b->getCount(); i++) {
          b->childAt(i) = b->childAt(1 + i).get();
        }
        for (uint16_t i = 0; i < b->getCount() - 1; i++) {
          b->keyAt(i) = b->keyAt(i + 1);
        }
        b->keyAt(b->getCount() - 1).~KeyType();  // call dtor manually
        b->setCount(b->getCount() - 1);
      } else {
        /*
         * right borrow one from left
         *
         *         A                             C
         *      /     \                       /     \
         *  [ B C ]   [ D ]      ==>      [ B ]    [ A D ]
         *  /  \  \    / \                 /  \     / / \
         *  a   b  c  d   e               a   b    c d   e
         */
        // adjust right node
        // memmove(&b->childAt(1), &b->childAt(0), sizeof(boost::interprocess::offset_ptr<NodeBase>)
        // * (b->getCount() + 1));
        for (int i = b->getCount(); i >= 0; i--) {
          b->childAt(1 + i) = b->childAt(i).get();
        }
        for (int i = b->getCount(); i > 0; i--) {
          b->newKey(i, b->keyAt(i - 1));
          b->keyAt(i - 1).~KeyType();
        }
        b->newKey(0, p->keyAt(pos));
        b->childAt(0) = a->childAt(a->getCount()).get();
        b->setCount(b->getCount() + 1);

        // adjust parent
        p->keyAt(pos) = a->keyAt(a->getCount() - 1);

        // adjust left node
        a->keyAt(a->getCount() - 1).~KeyType();
        a->setCount(a->getCount() - 1);
      }
    }
  }
  /**
   * @note Used when KeyType is trivial, e.g. `OLTPBtreeFixedLenKey`.
   */
  template <typename T = KeyType>
  typename std::enable_if<std::is_trivial<T>::value == true, void>::type
  __adjust_parent_in_reallocNode(BTreeInner *p, unsigned pos, const KeyType &key) {
    p->keyAt(pos) = key;
  }
  /**
   * @note Used when KeyType is non-trivial, e.g. `OLTPBtreeVarlenKey`.
   */
  template <typename T = KeyType>
  typename std::enable_if<std::is_trivial<T>::value == false, void>::type
  __adjust_parent_in_reallocNode(BTreeInner *p, unsigned pos, const KeyType &key) {
    assert(false);
    char *ptr = p->keyAt(pos).transfer();

    p->keyAt(pos) = key.deepCopy();

    assert(((uint64_t)ptr) != 0xffffffffffffffffull);
    star::cxl_memory.cxlalloc_free_wrapper(ptr, kLeafPageSize, star::CXLMemory::INDEX_FREE);
    star::global_ebr_meta->add_retired_object(ptr, kLeafPageSize, star::CXLMemory::INDEX_FREE);
  }

  /**
   * Insert operation with Optimistic Lock Coupling (OLC)
   *
   * Concurrency Control Strategy:
   * =============================
   * Hybrid approach: Optimistic traversal + Pessimistic modification
   *
   * Execution:
   * Phase 1 (Optimistic): Traverse using Coordination Directory versions
   * Phase 2 (Exclusive): Acquire writer ownership before modification
   *
   * Key Design Decisions:
   * 1. EAGER SPLITTING: Split full nodes during descent (not on the way back)
   *    - Simplifies locking: No need to hold locks while going back up
   *    - Trade-off: May split nodes unnecessarily if insertion path changes
   *
   * 2. Two-Level Locking for Split:
   *    - Lock parent first, then current node
   *    - Prevents deadlock: Always lock in root-to-leaf direction
   *    - Rollback on failure: Release acquired locks and restart
   *
   * 3. Minimal Locking for Non-Split:
   *    - Only lock the target leaf node
   *    - Validate parent to ensure path consistency
   *    - Release lock immediately after insertion
   *
   * @param k The key to insert
   * @param v The value to insert
   * @return true if insertion successful, false if key already exists
   */
  bool insert(const KeyType &k, const ValueType &v) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
  restart:
    // Exponential backoff with longer waits (wait=true) for write contention
    if (restartCount++)
      yield(restartCount, true);
    bool needRestart = false;

    // ===== Phase 1: Optimistic traversal (same as lookup) =====
    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);

      // ===== Eager Splitting Strategy =====
      // Check if node is full BEFORE descending further
      // This avoids having to come back up the tree to split
      if (inner->isFull()) {
        // Acquire writer ownership in root-to-leaf order: parent first.
        if (parent) {
          parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
          if (needRestart)
            goto restart;  // Another writer got there first
        }

        // Then acquire writer ownership for the current node.
        node->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
          // Rollback: Release parent lock before restarting
          if (parent)
            parent->writeUnlock();
          goto restart;
        }

        // Validation: Ensure we're still at the correct position in the tree
        // If root was split by another thread, we might not be at root anymore
        if (!parent && (node != root_.load())) {
          node->writeUnlock();
          goto restart;
        }

        // ===== Critical Section: Perform split =====
        KeyType sep;
        BTreeInner *newInner = inner->split(sep);
        stats_.inner_nodes++;

        // Update parent or create new root
        if (parent)
          parent->insert(sep, newInner, keyComp_);
        else
          makeRoot(sep, inner, newInner);  // Root split - tree grows taller

        // Release ownership and restart because the split may have changed the path.
        node->writeUnlock();
        if (parent) {
          parent->writeUnlock();
        }
        goto restart;
      }

      // Continue optimistic traversal (Hand-Over-Hand)
      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;

      // Navigate to child
      node = inner->childAt(inner->lowerBound(k, keyComp_)).get();
      // prefetch((char *)node, sizeof(NodeMetaData));
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;

      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }  // while

    // ===== Phase 2: Modify leaf node =====
    // Final validation before attempting modification
    if (parent) {
      parent->checkOrRestart(versionParent, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        goto restart;
      }
    }

    auto leaf = static_cast<BTreeLeaf *>(node);
    ValueType insertRes;
    bool success;

    // Case 1: Leaf is full - needs split
    if (leaf->getCount() == leaf->maxEntries) {
      // Preserve the parent-before-leaf writer acquisition order.
      if (parent) {
        parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
        if (needRestart) {
          goto restart;
        }
      }

      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart) {
        // Rollback parent lock
        if (parent)
          parent->writeUnlock();
        goto restart;
      }

      // Validation: Check if root changed
      if (!parent && (node != root_.load())) {
        node->writeUnlock();
        goto restart;
      }

      // ===== Critical Section: Split leaf and insert =====
      KeyType sep;
      BTreeLeaf *newLeaf = leaf->split(sep);
      stats_.leaf_nodes++;

      // Insert into appropriate leaf (old or new)
      if (keyComp_(k, sep) > 0) {
        success = newLeaf->insert(k, v, keyComp_);
      } else {
        success = leaf->insert(k, v, keyComp_);
      }

      if (success) {
        stats_.num_items++;
      }

      // Update parent or create new root
      if (parent)
        parent->insert(sep, newLeaf, keyComp_);
      else
        makeRoot(sep, leaf, newLeaf);

      // Release all locks
      node->writeUnlock();
      if (parent)
        parent->writeUnlock();

      return success;

      // Case 2: Leaf has space - simple insertion
    } else {
      // Only lock the leaf node (minimal locking)
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;

      // Validate parent one last time to ensure path consistency
      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart) {
          // Rollback leaf lock
          node->writeUnlock();
          goto restart;
        }
      }

      // ===== Critical Section: Insert into leaf =====
      success = leaf->insert(k, v, keyComp_);

      // Release lock immediately - modification complete
      node->writeUnlock();  // This increments version, invalidating concurrent readers
      // node->readUnlockOrRestart(versionParent, needRestart);
      if (success) {
        stats_.num_items++;
      }
      return success;
    }
  }

  /**
   * Insert without write locks - for single-threaded initialization only.
   * Similar to scanForUpdateNoContention, this assumes no concurrent access.
   *
   * WARNING: This function is NOT thread-safe! Only use during initialization
   * when there is guaranteed to be no concurrent access to the tree.
   *
   * Difference from regular insert:
   *    - NO write locks at all (even for splits)
   *    - Direct modification of tree structure
   *    - Assumes exclusive access to the entire tree
   *
   * @param k The key to insert
   * @param v The value to insert
   * @return true if insertion successful, false if key already exists
   */
  bool insertNoContention(const KeyType &k, const ValueType &v) {
    int restartCount = 0;
  restart:
    if (restartCount++)
      yield(restartCount);
    bool needRestart = false;

    // Current node
    NodeBase *node = root_.load();
    // Retain version checks to detect structural changes from prior restarts.
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);

      // Split eagerly if full
      if (inner->isFull()) {
        // NoContention initialization can split without writer ownership.
        // parent is null and node isn't root - check without lock
        if (!parent && (node != root_.load())) {
          goto restart;
        }

        // Split directly without acquiring locks
        KeyType sep;
        BTreeInner *newInner = inner->split(sep);
        stats_.inner_nodes++;

        if (parent)
          parent->insert(sep, newInner, keyComp_);
        else
          makeRoot(sep, inner, newInner);

        // No locks to unlock, just restart
        goto restart;
      }

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;

      node = inner->childAt(inner->lowerBound(k, keyComp_)).get();
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;

      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }

    if (parent) {
      parent->checkOrRestart(versionParent, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        goto restart;
      }
    }

    auto leaf = static_cast<BTreeLeaf *>(node);
    bool success;

    // Split leaf if full
    if (leaf->getCount() == leaf->maxEntries) {
      // NoContention initialization can split without writer ownership.
      // Check if root changed without acquiring lock
      if (!parent && (node != root_.load())) {
        goto restart;
      }

      // Split directly without write locks
      KeyType sep;
      BTreeLeaf *newLeaf = leaf->split(sep);
      stats_.leaf_nodes++;

      if (keyComp_(k, sep) > 0) {
        success = newLeaf->insert(k, v, keyComp_);
      } else {
        success = leaf->insert(k, v, keyComp_);
      }

      if (success) {
        stats_.num_items++;
      }

      if (parent)
        parent->insert(sep, newLeaf, keyComp_);
      else
        makeRoot(sep, leaf, newLeaf);

      // No write locks to unlock
      return success;

    } else {
      // Initialization has exclusive access, so no writer ownership is needed.

      // Just validate parent if it exists
      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart) {
          goto restart;
        }
      }

      // Insert directly under the initialization-only exclusivity guarantee.
      // This is safe only because we assume no concurrent access
      success = leaf->insert(k, v, keyComp_);

      // No write locks were acquired, nothing to unlock

      if (success) {
        stats_.num_items++;
      }
      return success;
    }
  }

  /**
   * Insert a key-value pair while processing the next key atomically.
   * This function acquires write locks on the target leaf and next leaf (if needed),
   * calls the user-provided processor function with the next key information,
   * and conditionally performs the insertion based on the processor's return value.
   *
   * @param k The key to insert
   * @param v The value to insert
   * @param next_key_processor Callback function that receives pointers to:
   *        - next_key: The next key in the tree after insertion position
   *        - next_value: The value associated with next_key
   *        Returns true if insertion should proceed, false otherwise
   * @return true if insertion successful, false if key already exists or processor returns false
   *
   * Writer ownership is acquired for the current leaf and then the next leaf,
   * when present. Both are retained while the callback and insertion execute.
   */
  bool insert_lock_next_key(const KeyType &k, const ValueType &v,
                            std::function<bool(const KeyType *, ValueType *)> next_key_processor) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
  restart:
    // need yield CPU when come here at second time
    if (restartCount++)
      yield(restartCount, true);
    bool needRestart = false;

    // Current node
    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);
      // Split eagerly if full
      if (inner->isFull()) {
        // Lock
        if (parent) {
          parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
          if (needRestart)
            goto restart;
        }
        node->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
          if (parent)
            parent->writeUnlock();
          goto restart;
        }
        // parent is null and node isn't root
        if (!parent && (node != root_.load())) {
          // there's a new parent
          node->writeUnlock();
          goto restart;
        }
        // Split
        KeyType sep;
        BTreeInner *newInner = inner->split(sep);
        stats_.inner_nodes++;
        if (parent)
          parent->insert(sep, newInner, keyComp_);
        else
          makeRoot(sep, inner, newInner);

        // Unlock and restart
        node->writeUnlock();
        if (parent) {
          parent->writeUnlock();
        }
        goto restart;
      }

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;

      node = inner->childAt(inner->lowerBound(k, keyComp_)).get();
      // prefetch((char *)node, sizeof(NodeMetaData));
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;

      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }  // while

    if (parent) {
      parent->checkOrRestart(versionParent, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        goto restart;
      }
    }
    auto leaf = static_cast<BTreeLeaf *>(node);
    ValueType insertRes;
    bool success;

    // Split leaf if full
    if (leaf->getCount() == leaf->maxEntries) {
      // Lock
      if (parent) {
        parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
        if (needRestart) {
          goto restart;
        }
      }
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart) {
        if (parent)
          parent->writeUnlock();
        goto restart;
      }
      if (!parent && (node != root_.load())) {
        // there's a new parent
        node->writeUnlock();
        goto restart;
      }
      // Split
      KeyType sep;
      BTreeLeaf *newLeaf = leaf->split(sep);
      stats_.leaf_nodes++;

      if (parent)
        parent->insert(sep, newLeaf, keyComp_);
      else
        makeRoot(sep, leaf, newLeaf);
      // Unlock and restart
      node->writeUnlock();
      if (parent)
        parent->writeUnlock();

      goto restart;
    } else {
      // only lock leaf node
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;
      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart) {
          node->writeUnlock();
          goto restart;
        }
      }

      BTreeLeaf *nextLeaf = nullptr;
      const KeyType *next_key;
      ValueType *next_value;
      unsigned pos = -1;
      pos = leaf->lowerBound(k, keyComp_);
      if (pos < leaf->getCount() && keyComp_(leaf->keys_[pos], k) == 0) {
        // already exists
        success = false;
      } else {
        if (pos == leaf->getCount()) {
          // the next tuple is within the next leaf
          nextLeaf = leaf->next_.get();
          CHECK(nextLeaf != nullptr);
          nextLeaf->writeLockOrRestart(needRestart);
          if (needRestart == true) {
            leaf->writeUnlock();
            goto restart;
          }
          next_key = &nextLeaf->keys_[0];
          next_value = &nextLeaf->values_[0];
        } else {
          next_key = &leaf->keys_[pos];
          next_value = &leaf->values_[pos];
        }

        // lock the next_key
        bool lock_next_key_success = next_key_processor(next_key, next_value);
        if (lock_next_key_success == true) {
          success = leaf->insert(k, v, keyComp_);
          CHECK(success == true);
        } else {
          success = false;
        }

        // unlock the next leaf if necessary
        if (nextLeaf != nullptr)
          nextLeaf->writeUnlock();
      }

      node->writeUnlock();
      // node->readUnlockOrRestart(versionParent, needRestart);
      if (success) {
        stats_.num_items++;
      }
      return success;  // success
    }
  }

  /**
   * Insert a key with lazy value allocation (OCC mode).
   * This function defers value allocation until after confirming the key doesn't exist
   * and the leaf has been write-locked, avoiding unnecessary allocation on failure.
   *
   * @param k The key to insert
   * @param value_allocator Callback that allocates and returns the value to insert.
   *        Returns a pair: {success, allocated_value}
   *        - success: true if allocation succeeded, false otherwise (e.g., OOM)
   *        - allocated_value: the ValueType to insert (only valid when success is true)
   * @return true if insertion successful, false if key already exists or allocator fails
   *
   * This is the OCC-friendly version - no next-key locking involved.
   */
  bool insert_lazy(const KeyType &k,
                   std::function<std::pair<bool, ValueType>()> value_allocator) {
    int restartCount = 0;
  restart:
    if (restartCount++)
      yield(restartCount, true);
    bool needRestart = false;

    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);
      if (inner->isFull()) {
        if (parent) {
          parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
          if (needRestart)
            goto restart;
        }
        node->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
          if (parent)
            parent->writeUnlock();
          goto restart;
        }
        if (!parent && (node != root_.load())) {
          node->writeUnlock();
          goto restart;
        }
        KeyType sep;
        BTreeInner *newInner = inner->split(sep);
        stats_.inner_nodes++;
        if (parent)
          parent->insert(sep, newInner, keyComp_);
        else
          makeRoot(sep, inner, newInner);
        node->writeUnlock();
        if (parent)
          parent->writeUnlock();
        goto restart;
      }

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;
      node = inner->childAt(inner->lowerBound(k, keyComp_)).get();
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;
      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }

    if (parent) {
      parent->checkOrRestart(versionParent, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        goto restart;
      }
    }

    auto leaf = static_cast<BTreeLeaf *>(node);
    bool success;

    if (leaf->getCount() == leaf->maxEntries) {
      if (parent) {
        parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart) {
        if (parent)
          parent->writeUnlock();
        goto restart;
      }
      if (!parent && (node != root_.load())) {
        node->writeUnlock();
        goto restart;
      }
      KeyType sep;
      BTreeLeaf *newLeaf = leaf->split(sep);
      stats_.leaf_nodes++;
      if (parent)
        parent->insert(sep, newLeaf, keyComp_);
      else
        makeRoot(sep, leaf, newLeaf);
      node->writeUnlock();
      if (parent)
        parent->writeUnlock();
      goto restart;
    } else {
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;
      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart) {
          node->writeUnlock();
          goto restart;
        }
      }

      unsigned pos = leaf->lowerBound(k, keyComp_);
      if (pos < leaf->getCount() && keyComp_(leaf->keys_[pos], k) == 0) {
        // Key already exists
        success = false;
      } else {
        // Key doesn't exist, safe to allocate and insert
        std::pair<bool, ValueType> result = value_allocator();
        if (result.first) {
          success = leaf->insert(k, result.second, keyComp_);
          CHECK(success == true);
        } else {
          success = false;  // Allocation failed
        }
      }

      node->writeUnlock();
      if (success) {
        stats_.num_items++;
      }
      return success;
    }
  }

  /**
   * Insert a key-value pair with lazy value allocation and lock next key atomically.
   * This function differs from insert_lock_next_key by deferring value allocation until
   * after the next key lock is successfully acquired, avoiding unnecessary allocation
   * and deallocation when the lock fails.
   *
   * @param k The key to insert
   * @param next_key_processor Callback function that receives pointers to:
   *        - next_key: The next key in the tree after insertion position
   *        - next_value: The value associated with next_key
   *        Returns a pair: {success, allocated_value}
   *        - success: true if insertion should proceed (next key locked), false otherwise
   *        - allocated_value: the ValueType to insert (only valid when success is true)
   * @return true if insertion successful, false if key already exists or processor returns false
   *
   * Writer ownership is acquired for the current leaf and then the next leaf,
   * when present. Allocation is deferred until both are protected.
   */
  bool insert_lock_next_key_lazy(
      const KeyType &k,
      std::function<std::pair<bool, ValueType>(const KeyType *, ValueType *)> next_key_processor) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
  restart:
    // need yield CPU when come here at second time
    if (restartCount++)
      yield(restartCount, true);
    bool needRestart = false;

    // Current node
    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);
      // Split eagerly if full
      if (inner->isFull()) {
        // Lock
        if (parent) {
          parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
          if (needRestart)
            goto restart;
        }
        node->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
          if (parent)
            parent->writeUnlock();
          goto restart;
        }
        // parent is null and node isn't root
        if (!parent && (node != root_.load())) {
          // there's a new parent
          node->writeUnlock();
          goto restart;
        }
        // Split
        KeyType sep;
        BTreeInner *newInner = inner->split(sep);
        stats_.inner_nodes++;
        if (parent)
          parent->insert(sep, newInner, keyComp_);
        else
          makeRoot(sep, inner, newInner);

        // Unlock and restart
        node->writeUnlock();
        if (parent) {
          parent->writeUnlock();
        }
        goto restart;
      }

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;

      node = inner->childAt(inner->lowerBound(k, keyComp_)).get();
      // prefetch((char *)node, sizeof(NodeMetaData));
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;

      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }  // while

    if (parent) {
      parent->checkOrRestart(versionParent, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        goto restart;
      }
    }
    auto leaf = static_cast<BTreeLeaf *>(node);
    ValueType insertRes;
    bool success;

    // Split leaf if full
    if (leaf->getCount() == leaf->maxEntries) {
      // Lock
      if (parent) {
        parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
        if (needRestart) {
          goto restart;
        }
      }
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart) {
        if (parent)
          parent->writeUnlock();
        goto restart;
      }
      if (!parent && (node != root_.load())) {
        // there's a new parent
        node->writeUnlock();
        goto restart;
      }
      // Split
      KeyType sep;
      BTreeLeaf *newLeaf = leaf->split(sep);
      stats_.leaf_nodes++;

      if (parent)
        parent->insert(sep, newLeaf, keyComp_);
      else
        makeRoot(sep, leaf, newLeaf);
      // Unlock and restart
      node->writeUnlock();
      if (parent)
        parent->writeUnlock();

      goto restart;
    } else {
      // only lock leaf node
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;
      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart) {
          node->writeUnlock();
          goto restart;
        }
      }

      BTreeLeaf *nextLeaf = nullptr;
      const KeyType *next_key;
      ValueType *next_value;
      unsigned pos = -1;
      pos = leaf->lowerBound(k, keyComp_);
      if (pos < leaf->getCount() && keyComp_(leaf->keys_[pos], k) == 0) {
        // already exists
        success = false;
      } else {
        if (pos == leaf->getCount()) {
          // the next tuple is within the next leaf
          nextLeaf = leaf->next_.get();
          CHECK(nextLeaf != nullptr);
          nextLeaf->writeLockOrRestart(needRestart);
          if (needRestart == true) {
            leaf->writeUnlock();
            goto restart;
          }
          next_key = &nextLeaf->keys_[0];
          next_value = &nextLeaf->values_[0];
        } else {
          next_key = &leaf->keys_[pos];
          next_value = &leaf->values_[pos];
        }

        // lock the next_key and allocate value lazily
        std::pair<bool, ValueType> result = next_key_processor(next_key, next_value);
        bool lock_next_key_success = result.first;
        if (lock_next_key_success == true) {
          ValueType v = result.second;
          success = leaf->insert(k, v, keyComp_);
          CHECK(success == true);
        } else {
          success = false;
        }

        // unlock the next leaf if necessary
        if (nextLeaf != nullptr)
          nextLeaf->writeUnlock();
      }

      node->writeUnlock();
      // node->readUnlockOrRestart(versionParent, needRestart);
      if (success) {
        stats_.num_items++;
      }
      return success;  // success
    }
  }

  /**
   * Insert a key-value pair and process adjacent tuples atomically.
   * This function acquires write locks on the target leaf and adjacent leaves as needed,
   * calls the user-provided processor function with adjacent tuple information,
   * and conditionally performs the insertion based on the processor's return value.
   *
   * @param k The key to insert
   * @param v The value to insert
   * @param adjacent_tuples_processor Callback function that receives pointers to:
   *        - prev_key, prev_value: Previous tuple (nullptr if none exists)
   *        - next_key, next_value: Next tuple (nullptr if none exists)
   *        Returns true if insertion should proceed, false otherwise
   * @return true if insertion successful, false if key already exists or processor returns false
   *
   * The current and required adjacent leaves retain writer ownership throughout
   * callback execution and insertion.
   */
  bool insert_and_process_adjacent_tuples(
      const KeyType &k, const ValueType &v,
      std::function<bool(const KeyType *prev_key, ValueType *prev_value, const KeyType *next_key,
                         ValueType *next_value)>
          adjacent_tuples_processor) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
  restart:
    // need yield CPU when come here at second time
    if (restartCount++)
      yield(restartCount, true);
    bool needRestart = false;

    // Current node
    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);
      // Split eagerly if full
      if (inner->isFull()) {
        // Lock
        if (parent) {
          parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
          if (needRestart)
            goto restart;
        }
        node->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
          if (parent)
            parent->writeUnlock();
          goto restart;
        }
        // parent is null and node isn't root
        if (!parent && (node != root_.load())) {
          // there's a new parent
          node->writeUnlock();
          goto restart;
        }
        // Split
        KeyType sep;
        BTreeInner *newInner = inner->split(sep);
        stats_.inner_nodes++;
        if (parent)
          parent->insert(sep, newInner, keyComp_);
        else
          makeRoot(sep, inner, newInner);

        // Unlock and restart
        node->writeUnlock();
        if (parent) {
          parent->writeUnlock();
        }
        goto restart;
      }

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;

      node = inner->childAt(inner->lowerBound(k, keyComp_)).get();
      // prefetch((char *)node, sizeof(NodeMetaData));
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;

      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }  // while

    if (parent) {
      parent->checkOrRestart(versionParent, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        goto restart;
      }
    }
    auto leaf = static_cast<BTreeLeaf *>(node);
    ValueType insertRes;
    bool success;

    // Split leaf if full
    if (leaf->getCount() == leaf->maxEntries) {
      // Lock
      if (parent) {
        parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
        if (needRestart) {
          goto restart;
        }
      }
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart) {
        if (parent)
          parent->writeUnlock();
        goto restart;
      }
      if (!parent && (node != root_.load())) {
        // there's a new parent
        node->writeUnlock();
        goto restart;
      }
      // Split
      KeyType sep;
      BTreeLeaf *newLeaf = leaf->split(sep);
      stats_.leaf_nodes++;

      if (parent)
        parent->insert(sep, newLeaf, keyComp_);
      else
        makeRoot(sep, leaf, newLeaf);
      // Unlock and restart
      node->writeUnlock();
      if (parent)
        parent->writeUnlock();

      goto restart;
    } else {
      // only lock leaf node
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;
      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart) {
          node->writeUnlock();
          goto restart;
        }
      }

      BTreeLeaf *prevLeaf = nullptr, *nextLeaf = nullptr;
      KeyType *prev_key = nullptr, *next_key = nullptr;
      ValueType *prev_value = nullptr, *next_value = nullptr;
      unsigned pos = -1;

      pos = leaf->lowerBound(k, keyComp_);
      if (pos < leaf->getCount() && keyComp_(leaf->keys_[pos], k) == 0) {
        // already exists
        success = false;
      } else {
        // get the previous key & value
        if (pos > 0) {
          // the previous tuple is within the current leaf node
          prev_key = &leaf->keys_[pos - 1];
          prev_value = &leaf->values_[pos - 1];
        } else {
          // the previous tuple is within the previous leaf node
          prevLeaf = leaf->pre_.get();
          if (prevLeaf != nullptr) {
            prevLeaf->writeLockOrRestart(needRestart);
            if (needRestart == true) {
              leaf->writeUnlock();
              goto restart;
            }
            if (prevLeaf->getCount() > 0) {
              prev_key = &prevLeaf->keys_[prevLeaf->getCount() - 1];
              prev_value = &prevLeaf->values_[prevLeaf->getCount() - 1];
            }
          }
        }

        // get the next key & value
        if (pos == leaf->getCount()) {
          // the next tuple is within the next leaf
          nextLeaf = leaf->next_.get();
          CHECK(nextLeaf != nullptr);
          nextLeaf->writeLockOrRestart(needRestart);
          if (needRestart == true) {
            if (prevLeaf)
              prevLeaf->writeUnlock();
            leaf->writeUnlock();
            goto restart;
          }
          next_key = &nextLeaf->keys_[0];
          next_value = &nextLeaf->values_[0];
        } else {
          next_key = &leaf->keys_[pos];
          next_value = &leaf->values_[pos];
        }

        // now we've taken the write locks for all the necessary leaf nodes
        bool should_insert = adjacent_tuples_processor(prev_key, prev_value, next_key, next_value);

        if (should_insert == true) {
          success = leaf->insert(k, v, keyComp_);
          CHECK(success == true);
        } else {
          success = false;
        }

        // unlock adjacent leaf nodes
        if (prevLeaf)
          prevLeaf->writeUnlock();
        if (nextLeaf)
          nextLeaf->writeUnlock();
      }

      node->writeUnlock();
      // node->readUnlockOrRestart(versionParent, needRestart);
      if (success) {
        stats_.num_items++;
      }
      return success;  // success
    }
  }

  /**
   * return v if insert successful
   * otherwise return an existing value
   */
  ValueType insert(const KeyType &k, const ValueType &v, bool *result) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
  restart:
    // need yield CPU when come here at second time
    if (restartCount++)
      yield(restartCount, true);
    bool needRestart = false;

    // Current node
    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);
      // Split eagerly if full
      if (inner->isFull()) {
        // Lock
        if (parent) {
          parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
          if (needRestart)
            goto restart;
        }
        node->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
          if (parent)
            parent->writeUnlock();
          goto restart;
        }
        // parent is null and node isn't root
        if (!parent && (node != root_.load())) {
          // there's a new parent
          node->writeUnlock();
          goto restart;
        }
        // Split
        KeyType sep;
        BTreeInner *newInner = inner->split(sep);
        stats_.inner_nodes++;
        if (parent)
          parent->insert(sep, newInner, keyComp_);
        else
          makeRoot(sep, inner, newInner);

        // Release writer ownership and retain the resulting version snapshots
        // for continued optimistic traversal.
        if (parent) {
          parent->downgradeToReadLock(versionParent);
        }

        if (keyComp_(k, sep) > 0) {
          inner->writeUnlock();
          inner = newInner;
          versionNode = newInner->readLockOrRestart(needRestart);
          if (needRestart)
            goto restart;
        } else {
          node->downgradeToReadLock(versionNode);
        }
      }

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;

      node = inner->childAt(inner->lowerBound(k, keyComp_)).get();
      // prefetch((char *)node, sizeof(NodeMetaData));
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;

      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }  // while

    auto leaf = static_cast<BTreeLeaf *>(node);
    ValueType insertRes;
    bool success;

    // Split leaf if full
    if (leaf->getCount() == leaf->maxEntries) {
      // Lock
      if (parent) {
        parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
        if (needRestart) {
          node->readUnlockOrRestart(versionNode, needRestart);
          goto restart;
        }
      }
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        if (parent)
          parent->writeUnlock();
        goto restart;
      }
      if (!parent && (node != root_.load())) {
        // there's a new parent
        node->writeUnlock();
        goto restart;
      }
      // Split
      KeyType sep;
      BTreeLeaf *newLeaf = leaf->split(sep);
      stats_.leaf_nodes++;
      if (keyComp_(k, sep) > 0) {
        insertRes = newLeaf->insert(k, v, keyComp_, success);
      } else {
        insertRes = leaf->insert(k, v, keyComp_, success);
      }

      if (parent)
        parent->insert(sep, newLeaf, keyComp_);
      else
        makeRoot(sep, leaf, newLeaf);
      // Unlock and restart
      node->writeUnlock();
      if (parent)
        parent->writeUnlock();

      if (success) {
        stats_.num_items++;
      }
      if (result)
        *result = success;
      return insertRes;  // success
    } else {
      // only lock leaf node
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        goto restart;
      }
      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart) {
          node->writeUnlock();
          goto restart;
        }
      }
      insertRes = leaf->insert(k, v, keyComp_, success);
      node->writeUnlock();
      // node->readUnlockOrRestart(versionParent, needRestart);

      if (result)
        *result = success;
      if (success) {
        stats_.num_items++;
      }
      return insertRes;  // success
    }
  }

  /**
   * return v if the <key, value> already exists
   * otherwise, create a <k, v> and return v
   */
  ValueType getValue(const KeyType &k, std::function<ValueType(void)> createValue) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
  restart:
    // need yield CPU when come here at second time
    if (restartCount++)
      yield(restartCount, true);
    bool needRestart = false;

    // Current node
    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);
      // Split eagerly if full
      if (inner->isFull()) {
        // Lock
        if (parent) {
          parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
          if (needRestart)
            goto restart;
        }
        node->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
          if (parent)
            parent->writeUnlock();
          goto restart;
        }
        // parent is null and node isn't root
        if (!parent && (node != root_.load())) {
          // there's a new parent
          node->writeUnlock();
          goto restart;
        }
        // Split
        KeyType sep;
        BTreeInner *newInner = inner->split(sep);
        stats_.inner_nodes++;
        if (parent)
          parent->insert(sep, newInner, keyComp_);
        else
          makeRoot(sep, inner, newInner);

        if (parent) {
          parent->downgradeToReadLock(versionParent);
        }

        if (keyComp_(k, sep) > 0) {
          inner->writeUnlock();
          inner = newInner;
          versionNode = newInner->readLockOrRestart(needRestart);
          if (needRestart)
            goto restart;
        } else {
          node->downgradeToReadLock(versionNode);
        }
      }

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;

      node = inner->childAt(inner->lowerBound(k, keyComp_)).get();
      // prefetch((char *)node, sizeof(NodeMetaData));
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;

      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }  // while

    auto leaf = static_cast<BTreeLeaf *>(node);
    ValueType insertRes;
    bool success;

    // Split leaf if full
    if (leaf->getCount() == leaf->maxEntries) {
      // Lock
      if (parent) {
        parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
        if (needRestart) {
          node->readUnlockOrRestart(versionNode, needRestart);
          goto restart;
        }
      }
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        if (parent) {
          parent->writeUnlock();
        }
        goto restart;
      }
      if (!parent && (node != root_.load())) {
        // there's a new parent
        node->writeUnlock();
        goto restart;
      }
      // Split
      KeyType sep;
      BTreeLeaf *newLeaf = leaf->split(sep);
      stats_.leaf_nodes++;
      if (keyComp_(k, sep) > 0) {
        insertRes = newLeaf->getValue(k, keyComp_, createValue, success);
      } else {
        insertRes = leaf->getValue(k, keyComp_, createValue, success);
      }

      if (success) {
        stats_.num_items++;
      }
      if (parent)
        parent->insert(sep, newLeaf, keyComp_);
      else
        makeRoot(sep, leaf, newLeaf);
      // Unlock and restart
      node->writeUnlock();
      if (parent)
        parent->writeUnlock();
      return insertRes;  // success
    } else {
      // only lock leaf node
      node->upgradeToWriteLockOrRestart(versionNode, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        goto restart;
      }
      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart) {
          node->writeUnlock();
          goto restart;
        }
      }
      insertRes = leaf->getValue(k, keyComp_, createValue, success);
      if (success) {
        stats_.num_items++;
      }
      node->writeUnlock();
      return insertRes;  // success
    }
  }

  /**
   * Delete key and its corresponding value if only if the value satisfies the predicate
   * return RemoveResult::GOOD if key exists and delete successfully
   *        RemoveResult::KEY_NOT_FOUND if key does not exists
   *        RemoveResult::VALUE_NOT_SATISFYING_PREDICATE if the value does not pass value_predicate
   * check
   */
  btreeolc_cxl_hcctable::RemoveResult remove(
      const KeyType &key,
      std::function<btreeolc_cxl_hcctable::RemovePredicateResult(const ValueType &)> value_predicate) {
    ValueType v;
    return _remove_with_value_predicate(std::make_pair(key, v), value_predicate);
  }

  /**
   * Delete key and its corresponding value
   * return true if key exists and delete successfully
   */
  bool remove(const KeyType &key) { return _remove(key); }

  /**
   * Delete <key, value>
   * return true if <key, value> exists and delete successfully
   */
  bool remove(const KeyType &key, ValueType value) { return _remove(key); }

  /**
   * Remove a key and process its adjacent keys atomically.
   *
   * This function removes a key while allowing the caller to access and process
   * the previous, current (to be deleted), and next keys/values atomically.
   * All necessary leaf nodes are write-locked during the processing to ensure
   * consistency.
   *
   * @param key The key to remove
   * @param adjacent_tuples_processor Callback function that receives pointers to:
   *        - prev_key, prev_value: Previous tuple (nullptr if doesn't exist)
   *        - cur_key, cur_value: Current tuple being deleted
   *        - next_key, next_value: Next tuple (nullptr if doesn't exist)
   *        The callback returns true if the key should be removed, false otherwise.
   * @return true if the key was found and removed, false otherwise
   *
   * Required leaves retain writer ownership throughout callback execution and
   * deletion. A subsequent merge is a separately validated structural step.
   */
  // Conditional removal based on processor's return value
  bool remove_and_process_adjacent_keys(
      const KeyType &key,
      std::function<bool(const KeyType *prev_key, ValueType *prev_value, const KeyType *cur_key,
                         ValueType *cur_value, const KeyType *next_key, ValueType *next_value)>
          adjacent_tuples_processor) {
    return _remove_and_process_adjacent_tuples(key, adjacent_tuples_processor);
  }

  /**
   * @param leftExist: Left interval is `[` when leftExist is true, otherwise '('
   *                   Invalid when leftExist is false
   * @param rightExist: Right interval is `]` when rightExist is true, otherwise ')'
   *                    Invalid when rightExist is false
   * @param limit: Upper bound for the number of elements
   *               unlimited if limit is 0
   *
   * @return: return true if need to retry
   *
   * NOTE: res will be clear
   */
  void scan(const KeyType &lowKey, const KeyType &highKey, bool leftExist, bool rightExist,
            uint32_t limit, std::vector<KeyValuePair> &res) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
  restart:
    res.clear();
    if (restartCount++)
      yield(restartCount);
    bool needRestart = false;

    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    // find the first leafNode
    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;
      node = inner->childAt(inner->lowerBound(lowKey, keyComp_)).get();

      // prefetch((char *)node, kPageSize);
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;
      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }
    node->checkOrRestart(versionNode, needRestart);
    if (needRestart)
      goto restart;
    auto leaf = static_cast<BTreeLeaf *>(node);
    unsigned pos = leaf->lowerBound(lowKey, keyComp_);
    if (leaf == nullptr)
      return;
    // Adjust the leaf node
    // according to the `leftExist`
    if (!leftExist && keyComp_(lowKey, leaf->keys_[pos]) == 0) {
      if ((int)pos == leaf->getCount() - 1) {
        leaf = leaf->next_.get();
        pos = 0;
      } else {
        pos++;
      }
    }
    if (leaf == nullptr)
      return;

    leaf->iteratorEnter(needRestart);
    {
      BPlusTreeIterator itr(leaf, pos);
      if (itr == retryItr())
        goto restart;

      while ((limit == 0 || res.size() < limit) && (itr != endItr()) &&
             ((!rightExist && keyComp_(itr.key(), highKey) < 0) ||
              (rightExist && keyComp_(itr.key(), highKey) <= 0))) {
        res.push_back({itr.key(), itr.value()});
        itr++;
        // needs scan again
        if (itr == retryItr())
          goto restart;
      }
    }
  }

  /**
   * OCC Range scan items starting at `startKey`.
   * Uses optimistic reads (no write locks) and provides leaf node info for validation.
   * The processor receives: key, value, is_last_tuple, leaf_node_ptr, leaf_version.
   * leaf_node_ptr and leaf_version should be recorded for validation phase.
   * The scan ends when processor returns true or all items are traversed.
   */
  void scanOCC(const KeyType &startKey,
               std::function<bool(const KeyType &, ValueType &, bool, void *, uint64_t)> processor) {
    int restartCount = 0;
    int leavesTraversed = 0;
    KeyType lowKey = startKey;
  restart_occ:
    if (restartCount++)
      yield(restartCount);
    bool needRestart = false;

    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart_occ;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    // find the first leafNode
    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart_occ;
      }

      parent = inner;
      versionParent = versionNode;
      node = inner->childAt(inner->lowerBound(lowKey, keyComp_)).get();

      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart_occ;
      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart_occ;
    }
    auto leaf = static_cast<BTreeLeaf *>(node);

    // OCC: Validate the optimistic snapshot without acquiring writer ownership.
    node->checkOrRestart(versionNode, needRestart);
    if (needRestart) {
      if (leavesTraversed == 0) {
        lowKey = startKey;
      }
      goto restart_occ;
    }
    if (parent) {
      parent->readUnlockOrRestart(versionParent, needRestart);
      if (needRestart) {
        goto restart_occ;
      }
    }

    unsigned pos = leaf->lowerBound(lowKey, keyComp_);

    bool quit = false;
    BTreeLeaf *nextLeaf = leaf->next_.get();

    // Get leaf version for OCC validation
    uint64_t leafVersion = versionNode;

    for (unsigned p = pos; p < leaf->getCount(); ++p) {
      bool lastItem = nextLeaf == nullptr && p + 1 == leaf->getCount();

      // Pass leaf node pointer and version for OCC validation
      bool end = processor(leaf->keys_[p], leaf->values_[p], lastItem,
                           static_cast<void *>(leaf), leafVersion);
      if (end) {
        quit = true;
        break;
      }

      if (keyComp_(leaf->keys_[p], lowKey) < 0) {
        // Out-of-order key indicates concurrent structural change.
        // Let the caller decide and stop the scan to trigger a abort or retry.
        processor(leaf->keys_[p], leaf->values_[p], lastItem,
                  static_cast<void *>(leaf), star::INVALID_VERSION);
        return;
      }
    }

    // Final validation of the leaf version
    node->checkOrRestart(versionNode, needRestart);
    if (needRestart) {
      processor(leaf->keys_[0], leaf->values_[0], false,
                static_cast<void *>(leaf), star::INVALID_VERSION);
      return;
    }

    leavesTraversed++;
    if (quit == false && nextLeaf != nullptr) {
      // Read the coordination version before keys_[0] to avoid a TOCTOU race.
      versionNode = nextLeaf->readLockOrRestart(needRestart);
      if (needRestart) {
        goto restart_occ;
      }
      if (nextLeaf->getCount() > 0) {
        lowKey = nextLeaf->keys_[0];
      } else {
        quit = true;
      }
    } else {
      quit = true;
    }

    if (quit == false) {
      goto restart_occ;
    }
  }

  /**
   * Range scan items starting at `startKey` for update.
   * Leaves will be write-locked.
   * The scan ends when processor returns true or all items are traversed.
   * Each leaf is processed under writer ownership before the scan advances to
   * the next leaf with a fresh optimistic traversal.
   */
  void scanForUpdate(const KeyType &startKey,
                     std::function<bool(const KeyType &, ValueType &, bool)> processor) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
    int leavesTraversed = 0;
    KeyType lowKey = startKey;
  restart:
    if (restartCount++)
      yield(restartCount);
    bool needRestart = false;

    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    // find the first leafNode
    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;
      node = inner->childAt(inner->lowerBound(lowKey, keyComp_)).get();

      // prefetch((char *)node, kPageSize);
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;
      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }
    auto leaf = static_cast<BTreeLeaf *>(node);

    node->upgradeToWriteLockOrRestart(versionNode, needRestart);
    if (needRestart) {
      if (leavesTraversed == 0) {
        lowKey = startKey;
      }
      goto restart;
    }
    if (parent) {
      parent->readUnlockOrRestart(versionParent, needRestart);
      if (needRestart) {
        node->writeUnlock();
        goto restart;
      }
    }

    unsigned pos = leaf->lowerBound(lowKey, keyComp_);

    bool quit = false;
    BTreeLeaf *nextLeaf = leaf->next_.get();
    for (unsigned p = pos; p < leaf->getCount(); ++p) {
      bool lastItem = nextLeaf == nullptr && p + 1 == leaf->getCount();
      CHECK(keyComp_(leaf->keys_[p], lowKey) >= 0);
      bool end = processor(leaf->keys_[p], leaf->values_[p], lastItem);
      if (end) {
        quit = true;
        break;
      }
    }
    node->writeUnlock();
    leavesTraversed++;
    if (quit == false && nextLeaf != nullptr) {
      versionNode = nextLeaf->readLockOrRestart(needRestart);
      if (needRestart) {
        goto restart;
      }
      if (nextLeaf->getCount() > 0) {
        lowKey = nextLeaf->keys_[0];
      } else {
        quit = true;
      }
    } else {
      quit = true;
    }

    if (quit == false) {
      // Restart from the next key after releasing the current leaf.
      goto restart;
    }
  }

  /**
   * Assume the stack contains optimistic version snapshots for all nodes.
   * 1. If there is a sibling doesn't meet the "half full" criteria,
   * try to borrow a KeyType from the sibling.
   * 2. Otherwise, try to merge a sibling, left sibling first.
   * Writer ownership is acquired in a fixed top-to-bottom, left-to-right order.
   * A cascading parent merge begins only after the current merge releases its
   * ownership and obtains a new optimistic snapshot.
   */
  bool EraseMerge(std::vector<StackNodeElement> &stack) {
    assert(stack.empty() == false);
    if (stack.size() == 1) {
      // auto e = stack.back();
      // bool needRestart = true;
      // e.node->readUnlockOrRestart(e.version, needRestart);
      return false;
    }
    // the last element of stack is a leaf Node
    StackNodeElement tope = stack[stack.size() - 1];
    NodeBase *childNode = tope.node.get();
    uint64_t childVersion = tope.version;
    unsigned childPos = tope.pos;
    {
      bool restart = false;
      childNode->checkOrRestart(childVersion, restart);
      if (restart) {
        return false;
      }
    }
    /*           R[1]
          A[1]           B[0]
      A1[2] A2[2]      B1[1]
    */
    assert(stack.size() >= 2);
    StackNodeElement parente = stack[stack.size() - 2];
    // parent node must be inner node
    BTreeInner *parentNode = static_cast<BTreeInner *>(parente.node.get());
    uint64_t parentVersion = parente.version;
    // unsigned parentPos = parente.pos;

    uint64_t siblingVersion;
    enum class MergeOperation {
      BorrowFromLeft,
      BorrowFromRight,
      LeftToRight,
      RightToLeft,  // put right on left
      NoMerge,      // no operation
    };

    MergeOperation opt = MergeOperation::NoMerge;
    // the position of left sibling or right sibling
    int siblingPos = -1;
    // If current node is the only node stored in parent
    bool single_child = false;
    auto choose_one_sibling = [&]() -> NodeBase * {
      unsigned leftSiblingPos = childPos - 1;
      unsigned rightSiblingPos = childPos + 1;
      NodeBase *leftSibling = nullptr, *rightSibling = nullptr;
      if (leftSiblingPos >= 0 && leftSiblingPos < parentNode->getCount()) {
        leftSibling = parentNode->childAt(leftSiblingPos).get();
      }
      if (rightSiblingPos > 0 && rightSiblingPos <= parentNode->getCount()) {
        rightSibling = parentNode->childAt(rightSiblingPos).get();
      }
      if (leftSibling == nullptr && rightSibling == nullptr) {
        single_child = true;
      }
      // try borrow from left sibling
      if (leftSibling) {
        bool restart = false;
        siblingVersion = leftSibling->readLockOrRestart(restart);
        if (restart == false && getSurplus(leftSibling) > 0) {
          siblingPos = leftSiblingPos;
          opt = MergeOperation::BorrowFromLeft;
          return leftSibling;
        }
      }
      // try borrow from right sibling
      if (rightSibling) {
        bool restart = false;
        siblingVersion = rightSibling->readLockOrRestart(restart);
        if (restart == false && getSurplus(rightSibling) > 0) {
          siblingPos = rightSiblingPos;
          opt = MergeOperation::BorrowFromRight;
          return rightSibling;
        }
      }

      if (leftSibling) {
        bool restart = false;
        // Read an optimistic sibling version.
        siblingVersion = leftSibling->readLockOrRestart(restart);
        // if restart is true, try right sibling
        if (restart == false) {
          if (hasEnoughSpace(leftSibling, childNode->getCount())) {
            siblingPos = leftSiblingPos;
            opt = MergeOperation::RightToLeft;
            return leftSibling;
          }
        }
      }

      if (rightSibling) {
        bool restart = false;
        // Read an optimistic sibling version.
        siblingVersion = rightSibling->readLockOrRestart(restart);
        if (restart == false) {
          if (hasEnoughSpace(rightSibling, childNode->getCount())) {
            siblingPos = rightSiblingPos;
            opt = MergeOperation::LeftToRight;
            return rightSibling;
          }
        }
        // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().leaveCritical();
      }
      return nullptr;
    };

    bool restart = false;
    NodeBase *siblingNode = choose_one_sibling();
    if (siblingNode == nullptr) {
      // if childNode is the only child of parent, try merge the parent node first so as to get more
      // "siblings".
      if (single_child && stack.size() > 2) {
        stack.pop_back();
        EraseMerge(stack);
      }
      return false;  // retry
    }

    // Lock protocol, top to bottom, left to right

    parentNode->upgradeToWriteLockOrRestart(parentVersion, restart);
    if (restart) {
      return false;
    }

    if (opt == MergeOperation::LeftToRight || opt == MergeOperation::BorrowFromRight) {
      childNode->upgradeToWriteLockOrRestart(childVersion, restart);
      if (restart) {
        parentNode->writeUnlock();
        return false;
      }
      siblingNode->upgradeToWriteLockOrRestart(siblingVersion, restart);
      if (restart) {
        childNode->writeUnlock();
        parentNode->writeUnlock();
        return false;
      }
    } else if (opt == MergeOperation::RightToLeft || opt == MergeOperation::BorrowFromLeft) {
      siblingNode->upgradeToWriteLockOrRestart(siblingVersion, restart);
      if (restart) {
        parentNode->writeUnlock();
        return false;
      }
      childNode->upgradeToWriteLockOrRestart(childVersion, restart);
      if (restart) {
        siblingNode->writeUnlock();
        parentNode->writeUnlock();
        return false;
      }
    }

    bool parentNeedMerge = false, changeRoot = false;
    if (childNode->getType() == NodeType::BTreeLeaf) {
      auto child = static_cast<BTreeLeaf *>(childNode);
      auto sibling = static_cast<BTreeLeaf *>(siblingNode);
      if (opt == MergeOperation::LeftToRight) {
        child->merge(sibling);
        stats_.leaf_nodes--;
        // KeyType siblingMaxKey = sibling->max_key();
        // parentNode->keys_[childPos] = siblingMaxKey;
        changeRoot = parentNode->erase(childPos);
        // if (changeRoot && parentNode == root_.load()) {
        if (changeRoot && parentNode == root_.load()) {
          assert(((uint64_t)parentNode) != 0xffffffffffffffffull);
          star::cxl_memory.cxlalloc_free_wrapper(parentNode, kLeafPageSize,
                                                 star::CXLMemory::INDEX_FREE);
          star::global_ebr_meta->add_retired_object(parentNode, kLeafPageSize,
                                                    star::CXLMemory::INDEX_FREE);
          root_.store(child);
          // if (parentNode == root_.load()) root_.store(child);
        }
      } else if (opt == MergeOperation::RightToLeft) {
        sibling->merge(child);
        stats_.leaf_nodes--;
        // KeyType childMaxKey = child->max_key();
        // parentNode->keys_[siblingPos] = childMaxKey;
        changeRoot = parentNode->erase(siblingPos);
        if (changeRoot && parentNode == root_.load()) {
          // if (changeRoot) {
          assert(((uint64_t)parentNode) != 0xffffffffffffffffull);
          star::cxl_memory.cxlalloc_free_wrapper(parentNode, kLeafPageSize,
                                                 star::CXLMemory::INDEX_FREE);
          star::global_ebr_meta->add_retired_object(parentNode, kLeafPageSize,
                                                    star::CXLMemory::INDEX_FREE);
          root_.store(sibling);
        }
      } else if (opt == MergeOperation::BorrowFromRight) {
        reallocNode(childNode, siblingNode, 1, parentNode, childPos);
      } else if (opt == MergeOperation::BorrowFromLeft) {
        reallocNode(siblingNode, childNode, 0, parentNode, siblingPos);
      }
    } else {
      auto child = static_cast<BTreeInner *>(childNode);
      auto sibling = static_cast<BTreeInner *>(siblingNode);
      if (opt == MergeOperation::LeftToRight) {
        const KeyType &subTreeMaxKey = _getSubTreeMaxKey(child->childAt(child->getCount()).get());
        child->merge(sibling, subTreeMaxKey);
        stats_.inner_nodes--;
        // KeyType siblingSubTreeMaxKey = _getSubTreeMaxKey(sibling);
        changeRoot = parentNode->erase(childPos);
        if (changeRoot && parentNode == root_.load()) {
          // if (changeRoot) {
          assert(((uint64_t)parentNode) != 0xffffffffffffffffull);
          star::cxl_memory.cxlalloc_free_wrapper(parentNode, kLeafPageSize,
                                                 star::CXLMemory::INDEX_FREE);
          star::global_ebr_meta->add_retired_object(parentNode, kLeafPageSize,
                                                    star::CXLMemory::INDEX_FREE);
          root_.store(child);
        }
      } else if (opt == MergeOperation::RightToLeft) {
        const KeyType &subTreeMaxKey =
            _getSubTreeMaxKey(sibling->childAt(sibling->getCount()).get());
        sibling->merge(child, subTreeMaxKey);
        stats_.inner_nodes--;
        changeRoot = parentNode->erase(siblingPos);
        if (changeRoot && parentNode == root_.load()) {
          // if (changeRoot) {
          assert(((uint64_t)parentNode) != 0xffffffffffffffffull);
          star::cxl_memory.cxlalloc_free_wrapper(parentNode, kLeafPageSize,
                                                 star::CXLMemory::INDEX_FREE);
          star::global_ebr_meta->add_retired_object(parentNode, kLeafPageSize,
                                                    star::CXLMemory::INDEX_FREE);
          root_.store(sibling);
        }
      } else if (opt == MergeOperation::BorrowFromRight) {
        reallocNode(childNode, siblingNode, 1, parentNode, childPos);
      } else if (opt == MergeOperation::BorrowFromLeft) {
        reallocNode(siblingNode, childNode, 0, parentNode, siblingPos);
      }
    }

    if (opt != MergeOperation::BorrowFromRight && opt != MergeOperation::BorrowFromLeft) {
      parentNeedMerge = parentNode->needMerge();
    }

    if (opt == MergeOperation::LeftToRight || opt == MergeOperation::BorrowFromRight) {
      siblingNode->writeUnlock();
      childNode->writeUnlock();
    } else if (opt == MergeOperation::RightToLeft || opt == MergeOperation::BorrowFromLeft) {
      childNode->writeUnlock();
      siblingNode->writeUnlock();
    }

    parentNode->writeUnlock();
    if (parentNeedMerge) {
      // Begin a separately validated cascading merge after releasing ownership.
      stack.pop_back();
      parentVersion = parentNode->readLockOrRestart(restart);
      stack.back().version = parentVersion;
      EraseMerge(stack);
    }
    return true;
  }

  /**
   * find key and all its corresponding values
   * return true if key exists
   */
  bool lookup(const KeyType &key, ValueType &result) { return _lookup(key, result); }

  /**
   * find key and all its corresponding values
   * return true if key exists
   */
  bool lookupForUpdate(const KeyType &key,
                       std::function<void(const KeyType &key, ValueType &value)> update_processor) {
    return _lookupForUpdate(key, update_processor);
  }

  /**
   * find <key, value>
   * return true if <key, value> exists and delete successfully
   * NOTE: lookup only append data to result
   */
  bool lookup(const KeyType &key, const ValueType &value, ValueType &result) {
    return _lookup({key, value}, result, false);
  }

  /**
   * Returns retryItr() iterator for the B+ Tree
   */
  BPlusTreeIterator retryItr() { return BPlusTreeIterator::getRetryIterator(); }

  /**
   * Returns endItr() iterator for the B+ Tree
   */
  BPlusTreeIterator endItr() { return BPlusTreeIterator::getEndIterator(); }

  uint64_t getInnerNodeSize() const { return InnerPageSize; }

  uint64_t getLeafNodeSize() const { return sizeof(BTreeLeaf); }

  uint64_t getNumInnerNodes() const { return stats_.inner_nodes.load(); }

  uint64_t getNumLeafNodes() const { return stats_.leaf_nodes.load(); }

  std::size_t size() const { return stats_.num_items; }

  double getAverageFillFactor() const {
    auto numLeaves = getNumLeafNodes();
    auto maximumItems = numLeaves * BTreeLeaf::maxEntries;
    return stats_.num_items / (maximumItems * 1.0);
  }

  void EBREnter() { EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical(); }

  void EBRExit() { EBR<UpdateThreshold, Deallocator>::getLocalThreadData().leaveCritical(); }

 private:
  const KeyComparator keyComp_;
  const ValueComparator valueComp_;

  /** whether key is unique */
  const int keyUnique_;

  AtomicOffsetPtr<NodeBase> root_;

  struct tree_stats {
    std::atomic<uint64_t> inner_nodes{0};
    char pad1_[64];
    std::atomic<uint64_t> leaf_nodes{0};
    char pad2_[64];
    std::atomic<uint64_t> num_items{0};
  };
  char pad_[64];
  tree_stats stats_;

  const KeyType &_getSubTreeMaxKey(NodeBase *node) {
    int restartCount = 0;
  restart:
    if (restartCount++)
      yield(restartCount);

    bool needRestart = false;
    uint64_t version = node->readLockOrRestart(needRestart);
    if (needRestart)
      goto restart;

    BTreeInner *parent = nullptr;
    uint64_t parentVersion = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);
      if (parent) {
        parent->readUnlockOrRestart(parentVersion, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      parentVersion = version;

      // get the last child
      auto pos = node->getCount();
      node = inner->childAt(pos).get();

      inner->checkOrRestart(version, needRestart);
      if (needRestart)
        goto restart;
      version = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }

    auto leaf = static_cast<BTreeLeaf *>(node);
    // int pos = leaf->getCount() ? leaf->getCount() - 1 : 0;
    const KeyType &res = leaf->max_key();
    if (parent) {
      parent->readUnlockOrRestart(parentVersion, needRestart);
      if (needRestart) {
        leaf->readUnlockOrRestart(version, needRestart);
        goto restart;
      }
    }

    node->readUnlockOrRestart(version, needRestart);
    if (needRestart)
      goto restart;
    return res;
  }

  btreeolc_cxl_hcctable::RemoveResult _remove_with_value_predicate(
      const KeyValuePair &element,
      std::function<btreeolc_cxl_hcctable::RemovePredicateResult(const ValueType &)> predicate) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
    btreeolc_cxl_hcctable::RemoveResult saved_result =
        btreeolc_cxl_hcctable::RemoveResult::VALUE_NOT_SATISFYING_PREDICATE;
    bool result_saved = false;
  restart:
    if (restartCount++)
      yield(restartCount, true);
    bool needRestart = false;
    // stores the path from root to leaf.
    // each element stores the node and the position in the parent node
    // from which the current node is derived.
    std::vector<StackNodeElement> stack;
    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || node != root_.load()) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }
    stack.push_back(StackNodeElement{node, -1, versionNode});

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      BTreeInner *inner = static_cast<BTreeInner *>(node);
      if (parent) {
        // check the version only, don't call `readUnlockOrRestart`
        parent->checkOrRestart(versionParent, needRestart);
        if (needRestart) {
          goto restart;
        }
      }
      // inner -> parent, inner -> parent.child
      parent = inner;
      versionParent = versionNode;

      unsigned pos = inner->lowerBound(element.first, keyComp_);
      node = inner->childAt(pos).get();
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart) {
        goto restart;
      }
      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart) {
        goto restart;
      }

      stack.push_back(StackNodeElement{node, int(pos), versionNode});
    }

    if (parent) {
      // check the version only, don't call `readUnlockOrRestart`
      parent->checkOrRestart(versionParent, needRestart);
      if (needRestart) {
        node->readUnlockOrRestart(versionNode, needRestart);
        assert(needRestart == false);
        goto restart;
      }
    }
    // reach the leaf node
    BTreeLeaf *leafNode = static_cast<BTreeLeaf *>(node);
    unsigned pos = leafNode->lowerBound(element.first, keyComp_);
    btreeolc_cxl_hcctable::RemoveResult result = btreeolc_cxl_hcctable::RemoveResult::GOOD;
    bool leafNeedMerge = false;
    if (pos < leafNode->getCount() && result_saved == false) {
      const KeyType &key = leafNode->keys_[pos];
      const ValueType &value = leafNode->values_[pos];
      // const KeyValuePair & kv = ;
      //  the leaf node contains the key
      if (keyComp_(key, element.first) == 0) {
        leafNode->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
          leafNode->readUnlockOrRestart(versionNode, needRestart);
          goto restart;
        }
        if (parent) {
          // check the version only, don't call `readUnlockOrRestart`
          parent->checkOrRestart(versionParent, needRestart);
          if (needRestart) {
            leafNode->writeUnlock();
            goto restart;
          }
        }
        auto predicate_result = predicate(value);

        if (predicate_result == btreeolc_cxl_hcctable::RemovePredicateResult::GOOD) {
          leafNode->erase(pos, keyComp_, valueComp_, false);
          result = btreeolc_cxl_hcctable::RemoveResult::GOOD;
          stats_.num_items--;
        } else if (predicate_result ==
                   btreeolc_cxl_hcctable::RemovePredicateResult::VALUE_HAS_OTHER_REFERENCE) {
          result = btreeolc_cxl_hcctable::RemoveResult::VALUE_HAS_OTHER_REFERENCE;
        } else {
          result = btreeolc_cxl_hcctable::RemoveResult::VALUE_NOT_SATISFYING_PREDICATE;
        }

        leafNode->downgradeToReadLock(versionNode);

        result_saved = true;
        saved_result = result;

        leafNeedMerge = leafNode->needMerge();

        // No merge if leaf is the root.
        if (stack.size() > 1 && leafNeedMerge) {
          stack.back().version = versionNode;
          auto stack_copy = stack;
          if (!EraseMerge(stack_copy)) {
            leafNode->readUnlockOrRestart(versionNode, needRestart);
            // The leaf is under-utilize and EraseMerge failed due to conflicts, retry until it
            // succeeds. We save the result of delete operation to avoid deleting a key twice.
            goto restart;
          }
        } else {
          leafNode->readUnlockOrRestart(versionNode, needRestart);
        }
        return result;
      } else {
        result = btreeolc_cxl_hcctable::RemoveResult::KEY_NOT_FOUND;
      }
      result_saved = true;
      saved_result = result;
    } else {
      result = btreeolc_cxl_hcctable::RemoveResult::KEY_NOT_FOUND;
    }

    if (result_saved == false) {
      result_saved = true;
      saved_result = result;
    }

    // Check if the leaf is under-utilized.
    leafNeedMerge = leafNode->needMerge();
    // No merge if leaf is the root.
    if (stack.size() > 1 && leafNeedMerge) {
      stack.back().version = versionNode;
      auto stack_copy = stack;
      if (!EraseMerge(stack_copy)) {
        leafNode->readUnlockOrRestart(versionNode, needRestart);
        // The leaf is under-utilize and EraseMerge failed due to conflict, retry until it succeeds.
        goto restart;
      }
    } else {
      leafNode->readUnlockOrRestart(versionNode, needRestart);
    }

    assert(result_saved);
    return saved_result;
  }

  /**
   * @param flag Delete key and all its corresponding values when flag is true
   */
  bool _remove(const KeyType &deleteKey) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
    bool saved_success = false;
    bool result_saved = false;
  restart:
    if (restartCount++)
      yield(restartCount, true);
    bool needRestart = false;
    // stores the path from root to leaf.
    // each element stores the node and the position in the parent node
    // from which the current node is derived.
    std::vector<StackNodeElement> stack;
    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || node != root_.load()) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }
    stack.push_back(StackNodeElement{node, -1, versionNode});

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      BTreeInner *inner = static_cast<BTreeInner *>(node);
      if (parent) {
        // check the version only, don't call `readUnlockOrRestart`
        parent->checkOrRestart(versionParent, needRestart);
        if (needRestart) {
          goto restart;
        }
      }
      // inner -> parent, inner -> parent.child
      parent = inner;
      versionParent = versionNode;

      unsigned pos = inner->lowerBound(deleteKey, keyComp_);
      node = inner->childAt(pos).get();
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart) {
        goto restart;
      }
      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart) {
        goto restart;
      }

      stack.push_back(StackNodeElement{node, int(pos), versionNode});
    }

    // reach the leaf node
    BTreeLeaf *leafNode = static_cast<BTreeLeaf *>(node);
    leafNode->upgradeToWriteLockOrRestart(versionNode, needRestart);
    if (needRestart) {
      goto restart;
    }
    if (parent) {
      // check the version only, don't call `readUnlockOrRestart`
      parent->checkOrRestart(versionParent, needRestart);
      if (needRestart) {
        leafNode->writeUnlock();
        goto restart;
      }
    }

    unsigned pos = leafNode->lowerBound(deleteKey, keyComp_);
    bool success = false, leafNeedMerge = false;
    if (pos < leafNode->getCount() && saved_success == false) {
      // const KeyValuePair &kv = leafNode->data_[pos];
      const KeyType &key = leafNode->keys_[pos];
      // const ValueType & value = leafNode->values_[pos];
      //  the leaf node contains the key
      if (keyComp_(key, deleteKey) == 0) {
        assert(keyComp_(leafNode->keys_[pos], deleteKey) == 0);
        success = leafNode->erase(pos, keyComp_, valueComp_, false);
        assert(success);
        if (success) {
          stats_.num_items--;
        }
        leafNeedMerge = leafNode->needMerge();

        saved_success = success;
        result_saved = true;
        // // No merge if leaf is the root.
        // if (stack.size() > 1 && leafNeedMerge) {
        //     stack.back().version = versionNode;
        //     auto stack_copy = stack;
        //     if (!EraseMerge(stack_copy)) {
        //         leafNode->readUnlockOrRestart(versionNode, needRestart);
        //         // The leaf is under-utilize and EraseMerge failed due to conflicts, retry until
        //         it succeeds.
        //         // We save the result of delete operation to avoid deleting a key twice.
        //         //goto restart;
        //         return saved_success;
        //     }
        // } else {
        //     leafNode->readUnlockOrRestart(versionNode, needRestart);
        // }
        // return success;
      }

      // Could not find the key.
      // However, we still need to check for under-utilizations.
      result_saved = true;
      saved_success = success;
    }

    if (result_saved == false) {
      result_saved = true;
      saved_success = success;
    }

    // Check if the leaf is under-utilized.
    leafNeedMerge = leafNode->needMerge();
    leafNode->writeUnlock();
    // No merge if leaf is the root.
    if (stack.size() > 1 && leafNeedMerge) {
      versionNode = leafNode->readLockOrRestart(needRestart);
      if (needRestart) {
        assert(result_saved);
        assert(saved_success);
        return saved_success;
      }
      stack.back().version = versionNode;
      auto stack_copy = stack;
      if (!EraseMerge(stack_copy)) {
        // The leaf is under-utilize and EraseMerge failed due to conflict, retry until it succeeds.
        // goto restart;
        return saved_success;
      }
    }

    assert(result_saved);
    assert(saved_success);
    return saved_success;
  }

  /**
   * Internal implementation of remove_and_process_adjacent_keys.
   *
   * This function navigates to the leaf containing the key, acquires write locks
   * on the current leaf and potentially adjacent leaves (if prev/next tuples are
   * in different leaves), then invokes the user callback with pointers to the
   * adjacent tuples. The callback decides whether to proceed with deletion.
   *
   * Concurrency control differences from standard BTreeOLC:
   * - Uses global_coord_dir for write lock acquisition via writeLockOrRestart()
   * - Uses offset_ptr for position-independent pointers (CXL shared memory)
   * - Must handle .get() calls on offset_ptr for prev_/next_ leaf pointers
   * - Writer release through the shared Coordination Directory
   *
   * @return true if key was found and successfully removed (if callback approved)
   */
  // Conditional removal based on processor's return value
  bool _remove_and_process_adjacent_tuples(
      const KeyType &deleteKey,
      std::function<bool(const KeyType *prev_key, ValueType *prev_value, const KeyType *cur_key,
                         ValueType *cur_value, const KeyType *next_key, ValueType *next_value)>
          adjacent_tuples_processor) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
    bool saved_success = false;
    bool result_saved = false;
  restart:
    if (restartCount++)
      yield(restartCount, true);
    bool needRestart = false;
    // stores the path from root to leaf.
    // each element stores the node and the position in the parent node
    // from which the current node is derived.
    std::vector<StackNodeElement> stack;
    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || node != root_.load()) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }
    stack.push_back(StackNodeElement{node, -1, versionNode});

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      BTreeInner *inner = static_cast<BTreeInner *>(node);
      if (parent) {
        // check the version only, don't call `readUnlockOrRestart`
        parent->checkOrRestart(versionParent, needRestart);
        if (needRestart) {
          goto restart;
        }
      }
      // inner -> parent, inner -> parent.child
      parent = inner;
      versionParent = versionNode;

      unsigned pos = inner->lowerBound(deleteKey, keyComp_);
      node = inner->childAt(pos).get();  // CXL version uses .get() on offset_ptr
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart) {
        goto restart;
      }
      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart) {
        goto restart;
      }

      stack.push_back(StackNodeElement{node, int(pos), versionNode});
    }

    // reach the leaf node
    BTreeLeaf *leafNode = static_cast<BTreeLeaf *>(node);
    BTreeLeaf *leaf = static_cast<BTreeLeaf *>(node);
    leafNode->upgradeToWriteLockOrRestart(versionNode, needRestart);
    if (needRestart) {
      goto restart;
    }
    if (parent) {
      // check the version only, don't call `readUnlockOrRestart`
      parent->checkOrRestart(versionParent, needRestart);
      if (needRestart) {
        leafNode->writeUnlock();
        goto restart;
      }
    }

    BTreeLeaf *prevLeaf = nullptr, *nextLeaf = nullptr;
    KeyType *prev_key = nullptr, *cur_key = nullptr, *next_key = nullptr;
    ValueType *prev_value = nullptr, *cur_value = nullptr, *next_value = nullptr;

    unsigned pos = leafNode->lowerBound(deleteKey, keyComp_);
    bool success = false, leafNeedMerge = false;

    if (pos < leafNode->getCount() && saved_success == false) {
      const KeyType &key = leafNode->keys_[pos];

      //  the leaf node contains the key
      if (keyComp_(key, deleteKey) == 0) {
        // get the current key & value
        cur_key = &leaf->keys_[pos];
        cur_value = &leaf->values_[pos];

        // get the previous key & value
        if (pos > 0) {
          // the previous tuple is within the current leaf node
          prev_key = &leaf->keys_[pos - 1];
          prev_value = &leaf->values_[pos - 1];
        } else {
          // the previous tuple is within the previous leaf node
          prevLeaf = leaf->pre_.get();  // CXL version uses .get() on offset_ptr
          if (prevLeaf != nullptr) {
            prevLeaf->writeLockOrRestart(needRestart);
            if (needRestart == true) {
              leaf->writeUnlock();
              goto restart;
            }
            if (prevLeaf->getCount() > 0) {
              prev_key = &prevLeaf->keys_[prevLeaf->getCount() - 1];
              prev_value = &prevLeaf->values_[prevLeaf->getCount() - 1];
            }
          }
        }

        // get the next key & value
        if (pos < leaf->getCount() - 1) {
          // the next tuple is within the current leaf node
          next_key = &leaf->keys_[pos + 1];
          next_value = &leaf->values_[pos + 1];
        } else {
          // the next tuple is within the next leaf node
          nextLeaf = leaf->next_.get();  // CXL version uses .get() on offset_ptr
          if (nextLeaf != nullptr) {
            nextLeaf->writeLockOrRestart(needRestart);
            if (needRestart == true) {
              leaf->writeUnlock();
              if (prevLeaf)
                prevLeaf->writeUnlock();
              goto restart;
            }
            if (nextLeaf->getCount() > 0) {
              next_key = &nextLeaf->keys_[0];
              next_value = &nextLeaf->values_[0];
            }
          }
        }

        // now we've taken the write locks for all the necessary leaf nodes
        bool should_remove = adjacent_tuples_processor(prev_key, prev_value, cur_key, cur_value,
                                                       next_key, next_value);

        if (should_remove == true) {
          assert(keyComp_(leafNode->keys_[pos], deleteKey) == 0);
          success = leafNode->erase(pos, keyComp_, valueComp_, false);
          assert(success);
          if (success) {
            stats_.num_items--;
          }
          leafNeedMerge = leafNode->needMerge();

          saved_success = success;
          result_saved = true;
        }

        // unlock adjacent leaf nodes
        if (prevLeaf)
          prevLeaf->writeUnlock();
        if (nextLeaf)
          nextLeaf->writeUnlock();
      }

      // Could not find the key.
      // However, we still need to check for under-utilizations.
      result_saved = true;
      saved_success = success;
    }

    if (result_saved == false) {
      result_saved = true;
      saved_success = success;
    }

    // Check if the leaf is under-utilized.
    leafNeedMerge = leafNode->needMerge();
    leafNode->writeUnlock();
    // No merge if leaf is the root.
    if (stack.size() > 1 && leafNeedMerge) {
      versionNode = leafNode->readLockOrRestart(needRestart);
      if (needRestart) {
        assert(result_saved);
        assert(saved_success);
        return saved_success;
      }
      stack.back().version = versionNode;
      auto stack_copy = stack;
      if (!EraseMerge(stack_copy)) {
        // The leaf is under-utilize and EraseMerge failed due to conflict, retry until it succeeds.
        // goto restart;
        return saved_success;
      }
    }

    assert(result_saved);
    assert(saved_success);
    return saved_success;
  }

  bool _lookupForUpdate(
      const KeyType &key,
      std::function<void(const KeyType &key, ValueType &value)> update_processor) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
  restart:
    if (restartCount++)
      yield(restartCount);
    bool needRestart = false;

    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;

      node = inner->childAt(inner->lowerBound(key, keyComp_)).get();
      prefetch((char *)node, sizeof(NodeMetaData));
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;
      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }
    node->checkOrRestart(versionNode, needRestart);
    if (needRestart)
      goto restart;

    auto leaf = static_cast<BTreeLeaf *>(node);
    leaf->upgradeToWriteLockOrRestart(versionNode, needRestart);
    if (needRestart) {
      goto restart;
    }
    if (parent) {
      // check the version only, don't call `readUnlockOrRestart`
      parent->checkOrRestart(versionParent, needRestart);
      if (needRestart) {
        leaf->writeUnlock();
        goto restart;
      }
    }

    unsigned pos = leaf->lowerBound(key, keyComp_);

    bool success = false;
    if ((pos < leaf->getCount()) && keyComp_(leaf->keys_[pos], key) == 0) {
      success = true;
      update_processor(leaf->keys_[pos], leaf->values_[pos]);
    }

    leaf->writeUnlock();
    return success;
  }

  /**
   * @param flag find key and it corresponding value when flag is true
   */
  bool _lookup(const KeyValuePair &element, ValueType &result, bool flag) {
    // EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical();
    // btreeolc_cxl_hcctable::DeferCode c([]() { EBR<UpdateThreshold,
    // Deallocator>::getLocalThreadData().leaveCritical(); });
    int restartCount = 0;
  restart:
    if (restartCount++)
      yield(restartCount);
    bool needRestart = false;

    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // Parent of current node
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);

      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      parent = inner;
      versionParent = versionNode;

      node = inner->childAt(inner->lowerBound(element.first, keyComp_)).get();
      prefetch((char *)node, sizeof(NodeMetaData));
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;
      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;
    }
    auto leaf = static_cast<BTreeLeaf *>(node);
    unsigned pos = leaf->lowerBound(element.first, keyComp_);
    bool success = false;
    if ((pos < leaf->getCount()) && keyComp_(leaf->keys_[pos], element.first) == 0) {
      if (flag) {
        success = true;
        result = leaf->values_[pos];
      } else {
        if (valueComp_(element.second, leaf->values_[pos]) == 0) {
          success = true;
          result = leaf->values_[pos];
        }
      }
    }
    if (parent) {
      parent->readUnlockOrRestart(versionParent, needRestart);
      if (needRestart) {
        goto restart;
      }
    }
    node->readUnlockOrRestart(versionNode, needRestart);
    if (needRestart)
      goto restart;

    return success;
  }

  /**
   * find key and it's corresponding value
   */
  /**
   * Lookup operation with Optimistic Lock Coupling (OLC)
   *
   * Concurrency Control Strategy:
   * =============================
   * Uses pure optimistic reads - no exclusive locks are acquired.
   * The algorithm maintains version numbers for "hand-over-hand" validation.
   *
   * Key Principles:
   * 1. Hold version snapshots of parent and current node during traversal
   * 2. Before using any pointer read from a node, validate that node's version
   * 3. After reading data, validate all held nodes to ensure consistency
   * 4. Restart from root if any validation fails
   *
   * Traversal Pattern (Hand-Over-Hand):
   * - Iteration N: Hold parent(v_p) + current(v_c)
   * - Read child pointer from current
   * - Validate current node (ensures pointer read was consistent)
   * - Acquire child version
   * - Validate parent node (ensures parent-current relationship is valid)
   * - Release parent, move to next level
   *
   * @param key The key to search for
   * @param result Output parameter for the found value
   * @return true if key exists, false otherwise
   */
  bool _lookup(const KeyType &key, ValueType &result) {
    int restartCount = 0;
  restart:
    // Exponential backoff: yield CPU on repeated conflicts to reduce contention
    if (restartCount++)
      yield(restartCount);
    bool needRestart = false;

    // ===== Phase 1: Acquire root node =====
    // Atomically load root pointer and get its version number
    NodeBase *node = root_.load();
    uint64_t versionNode = node->readLockOrRestart(needRestart);
    // Double-check: Ensure root didn't change (could happen if root was split)
    if (needRestart || (node != root_.load())) {
      node->readUnlockOrRestart(versionNode, needRestart);
      goto restart;
    }

    // ===== Phase 2: Traverse down the tree (Hand-Over-Hand Locking) =====
    // Maintain parent and current node versions for validation
    BTreeInner *parent = nullptr;
    uint64_t versionParent = 0;

    while (node->getType() == NodeType::BTreeInner) {
      auto inner = static_cast<BTreeInner *>(node);

      // Release grandparent after validating it
      // This is the second validation of the parent from the previous iteration
      // Purpose: Ensure parent-child relationship is still valid before releasing parent
      // Key insight: We only guarantee each hop (parent→child) is consistent,
      // not that the entire path from root remains unchanged
      if (parent) {
        parent->readUnlockOrRestart(versionParent, needRestart);
        if (needRestart)
          goto restart;
      }

      // Move down: current becomes parent
      parent = inner;
      versionParent = versionNode;

      // Read child pointer - this is the critical read that needs protection
      node = inner->childAt(inner->lowerBound(key, keyComp_)).get();
      prefetch((char *)node, sizeof(NodeMetaData));

      // FIRST VALIDATION: Ensure the child pointer we just read is valid
      // This validation protects the pointer read operation above
      // In systems without EBR, this prevents accessing freed memory
      // With prefetch latency, this validation is nearly "free"
      inner->checkOrRestart(versionNode, needRestart);
      if (needRestart)
        goto restart;

      // Acquire child node's version (optimistically)
      versionNode = node->readLockOrRestart(needRestart);
      if (needRestart)
        goto restart;

      // SECOND VALIDATION happens in the next iteration (see "Release grandparent" above)
      // This implements the Hand-Over-Hand protocol:
      // Hold parent → Acquire child → Validate parent → Release parent
    }

    // ===== Phase 3: Validate and read leaf node =====
    // Final validation before treating node as a leaf
    // Ensures node type hasn't changed between check and use (TOCTTOU protection)
    node->checkOrRestart(versionNode, needRestart);
    if (needRestart)
      goto restart;

    auto leaf = static_cast<BTreeLeaf *>(node);
    unsigned pos = leaf->lowerBound(key, keyComp_);
    bool success = false;
    if ((pos < leaf->getCount()) && keyComp_(leaf->keys_[pos], key) == 0) {
      success = true;
      // Read the value - this read is protected by the version checks below
      result = leaf->values_[pos];
    }

    // ===== Phase 4: Final validation to ensure read consistency =====
    // Validate parent (if exists) to ensure path is still valid
    if (parent) {
      parent->readUnlockOrRestart(versionParent, needRestart);
      if (needRestart) {
        // Also validate leaf before restarting
        leaf->readUnlockOrRestart(versionNode, needRestart);
        goto restart;
      }
    }

    // Critical validation: Ensure leaf version hasn't changed since we started reading
    // This guarantees that the 'result' we read is a consistent snapshot
    node->readUnlockOrRestart(versionNode, needRestart);
    if (needRestart)
      goto restart;

    return success;
  }
};

// The shared Coordination Directory instance is defined in the star namespace.
// It is imported via: using star::global_coord_dir;
// See the top of this file for the using declaration

}  // namespace btreeolc_cxl_hcctable

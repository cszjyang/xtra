#include <folly/SharedMutex.h>
#include <folly/container/F14Map.h>
#include <tbb/concurrent_unordered_map.h>

#include <glog/logging.h>

#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <vector>

// =============================================
// Thread-safe Key-Value Store Implementations
// =============================================
//
// CONCURRENCY ANALYSIS:
//
// ShardedF14KVS:
// ✓ Thread-safe: Each shard protected by SharedMutex
// ✓ Read operations use shared_lock (multiple readers allowed)
// ✓ Write operations use unique_lock (exclusive access)
// ⚠ size() may return inconsistent results during concurrent modifications
//   (shards are locked sequentially, not atomically)
//
// TbbKVS:
// ✓ Thread-safe with limitations: TBB concurrent_unordered_map provides partial synchronization
// ✓ get() is thread-safe (concurrent reads fully supported)
// ✓ upsert() is thread-safe for concurrent inserts of different keys
// ⚠ upsert() has potential race on concurrent updates to the SAME key:
//   - insert() returns iterator, then we write iterator->second
//   - If two threads update same key simultaneously, writes to iterator->second may race
//   - For most Value types this is benign (one update wins), but not guaranteed atomic
//   - If you need atomic updates to same key under high contention, use ShardedF14KVS
// ⚠ IMPORTANT: erase() requires external synchronization (uses mutex)
//   - concurrent_unordered_map does NOT support concurrent erase
//   - unsafe_erase() must be protected with a mutex
//   - All erase operations are serialized through a single mutex
//
// PERFORMANCE CONSIDERATIONS:
//
// ShardedF14KVS:
// + Excellent scalability with many shards (reduces lock contention)
// + F14FastMap has superior cache locality and performance
// + Readers don't block other readers (SharedMutex)
// - Value copy overhead in get() (consider move semantics for large values)
// - size() is O(shard_count) and may cause contention
// - Hash function quality affects load balancing across shards
//
// TbbKVS:
// + Simple interface for read/write operations
// + Good concurrent read/write performance for different keys
// + upsert() is lock-free for concurrent inserts of different keys
// ⚠ upsert() may have data race if multiple threads update SAME key concurrently
//   (Usually benign - one update wins, but not guaranteed atomic for complex Value types)
// - erase() uses global mutex, serializing ALL delete operations
//   (Performance degrades significantly with high deletion frequency)
// - May have higher contention than sharded approach at very high thread counts
// - Less control over memory layout and cache behavior
// - Value copy overhead in get()
//
// RECOMMENDATIONS:
// 1. Use ShardedF14KVS for high-contention workloads (choose shard_count = 2-4x thread count)
// 2. Use ShardedF14KVS if you have frequent erase operations (TbbKVS serializes all erases)
// 3. Use ShardedF14KVS if multiple threads frequently update the SAME keys concurrently
// 4. Use TbbKVS only for workloads where:
//    - Reads/inserts dominate, with rare deletions, AND
//    - Concurrent updates to same keys are rare, OR
//    - Value types are simple (trivially copyable) and atomic updates not required
// 5. For large Value types, consider adding move-aware APIs or return std::optional<Value>
//
// ---------------------------------------------
// 1) Sharded + SharedMutex + F14FastMap implementation
//    Thread-safe key-value store using sharding for scalability
// ---------------------------------------------
template <class Key, class Value, class MapT = folly::F14FastMap<Key, Value>>
class ShardedF14KVS {
 public:
  explicit ShardedF14KVS(size_t shard_count)
      : shard_count_(shard_count), shards_(shard_count) {}

  // Get value by key. Returns false if key doesn't exist.
  // Each shard uses SharedMutex for concurrent read/write control.
  bool get(const Key &k, Value &out) const {
    auto &s = shardOf(k);
    std::shared_lock<folly::SharedMutex> g(s.mtx);
    auto it = s.map.find(k);
    if (it == s.map.end())
      return false;
    out = it->second;
    return true;
  }

  // Upsert: insert if key doesn't exist, update if it does
  void upsert(const Key &k, const Value &v) {
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);
    s.map[k] = v;
  }

  // Remove key. Returns true if key was actually deleted.
  bool erase(const Key &k) {
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);
    return s.map.erase(k) > 0;
  }

  // Returns total number of elements across all shards.
  // Note: Result may be inconsistent under concurrent modifications
  // since shards are not locked atomically together.
  size_t size() const {
    size_t total = 0;
    for (auto &s : shards_) {
      std::shared_lock<folly::SharedMutex> g(s.mtx);
      total += s.map.size();
    }
    return total;
  }

 private:
  struct Shard {
    mutable folly::SharedMutex mtx;
    MapT map;
  };

  inline Shard &shardOf(const Key &k) const {
    // 64-bit hash -> shard index
    uint64_t h = std::hash<Key>{}(k);
    return shards_[static_cast<size_t>(h % shard_count_)];
  }

  size_t shard_count_;
  mutable std::vector<Shard> shards_;
};

// ---------------------------------------------
// 2) TBB concurrent_unordered_map wrapper
//    TBB provides internal concurrent control for insert/find only
// ---------------------------------------------
template <class Key, class Value>
class TbbKVS {
 public:
  // Get value by key. Returns false if key doesn't exist.
  // Thread-safe: concurrent reads are fully supported
  bool get(const Key &k, Value &out) const {
    auto it = map_.find(k);
    if (it == map_.end())
      return false;
    out = it->second;
    return true;
  }

  // Upsert: insert if key doesn't exist, update if it does
  // Thread-safe for concurrent inserts of different keys
  // CAVEAT: If two threads upsert the SAME key concurrently during the update phase,
  // there's a potential data race on iterator->second assignment. This is usually
  // benign (one update wins), but not guaranteed atomic for complex Value types.
  // For strict atomicity on same-key updates, use ShardedF14KVS instead.
  void upsert(const Key &k, const Value &v) {
    auto result = map_.insert({k, v});
    if (!result.second) {
      // Key already exists, update the value
      // NOTE: This write may race with other concurrent upsert() calls on same key
      result.first->second = v;
    }
  }

  // Remove key. Returns true if key was actually deleted.
  // IMPORTANT: Uses mutex because concurrent_unordered_map does NOT support
  // concurrent erase operations. All erase calls are serialized.
  bool erase(const Key &k) {
    std::lock_guard<std::mutex> lock(erase_mutex_);
    return map_.unsafe_erase(k) > 0;
  }

  // Returns total number of elements
  size_t size() const { return map_.size(); }

 private:
  mutable tbb::concurrent_unordered_map<Key, Value> map_;
  mutable std::mutex erase_mutex_;  // Protects unsafe_erase()
};

// ---------------------------------------------
// 3) Sharded S3-FIFO Cache with Memory Pool
//    Thread-safe cache using optimized S3-FIFO eviction policy
//    Based on Yang et al., SOSP 2023 "FIFO Queues Are All You Need for Cache Eviction"
// ---------------------------------------------
// DESIGN:
// - Each shard has its own memory pool (cache_size evenly distributed across shards)
// - Map stores Key -> MapValue{Value1, v2_bits}
//   * Value1: Always stored (metadata like version number, timestamp, etc.)
//   * v2_bits: Bit-packed field encoding:
//       - bit 0: valid (1=cached, 0=ghost/evicted)
//       - bits 1-7: frequency counter [0-3]
//       - bits 8-63: uint8_t* (if cached) or sequence number (if ghost)
// - S3-FIFO uses two queues: small (10% capacity) and main (90% capacity)
// - Ghost entries tracked implicitly via sequence numbers (no separate queue)
// - Memory pool uses pre-allocated buffer with free list for O(1) alloc/dealloc
//
// S3-FIFO ALGORITHM:
// - New inserts: ghost entries → main queue, others → small queue
// - Evict from small: freq > 1 → move to main, else mark as ghost
// - Evict from main: freq > 0 → decrement freq and reinsert, else mark as ghost
// - Cache hits: increment freq (max 3), no queue reordering
// - Ghost detection: (evict_sn - entry_sn) <= main_queue_size
//
// CONCURRENCY:
// ✓ Thread-safe: Each shard protected by SharedMutex
// ✓ Read operations use shared_lock (multiple readers allowed)
// ✓ Write operations use unique_lock (exclusive access)
// ✓ Frequency updates can be done lock-free (occasional lost increments acceptable)
//
// PERFORMANCE:
// + O(1) cache lookup, insert, and eviction
// + Zero-copy value storage in memory pool
// + Lock-free reads within same shard
// + Memory pool eliminates allocation overhead
// + Better hit rate than plain FIFO (S3-FIFO paper shows 6x fewer misses)
//
// USAGE:
// - Value1: Small metadata always in map (e.g., uint64_t version, timestamps)
// - Value bytes: Large data blocks (size = value_size) that may be cached (e.g., database record, file content)
template <class Key, class Value1>
class ShardedF14Cache {
 public:
  // Bit-packing constants for v2_bits field
  // Layout: [ptr/SN (shifted left 8)][freq (7 bits)][valid (1 bit)]
  static constexpr uintptr_t VALID_BIT = 0x1;   // bit 0: cached flag
  static constexpr uintptr_t FREQ_MASK = 0xFE;  // bits 1-7: frequency

  // Helper functions for bit manipulation
  static inline bool isCachedBits(uintptr_t bits) {
    return bits & VALID_BIT;
  }

  static inline uint8_t getFreq(uintptr_t bits) {
    return (bits & FREQ_MASK) >> 1;
  }

  static inline void setFreq(uintptr_t &bits, uint8_t freq) {
    bits = (bits & ~FREQ_MASK) | ((uintptr_t(freq) << 1) & FREQ_MASK);
  }

  static inline void incrementFreq(uintptr_t &bits) {
    uint8_t freq = getFreq(bits);
    if (freq < 3) {
      bits += 2;  // Increment freq by 1 (freq stored in bits 1-7)
    }
  }

  static inline void decrementFreq(uintptr_t &bits, bool clear = false) {
    if (clear) {
      bits &= ~FREQ_MASK;
    } else {
      bits -= 2;  // Decrement freq by 1 (freq stored in bits 1-7)
    }
  }

  static inline uintptr_t encodePtr(uint8_t *ptr, uint8_t freq = 0) {
    // Left shift pointer by 8 bits (safe: discards high 8 zero bits on 64-bit systems)
    // Virtual addresses on x86-64 use only 48 bits, high 16 bits are zero
    // Low 8 bits are then used for freq (7 bits) and valid (1 bit)
    return (uintptr_t(ptr) << 8) | (uintptr_t(freq) << 1) | VALID_BIT;
  }

  static inline uintptr_t encodeSN(uint64_t sn) {
    // SN in high 56 bits (bits 8-63), valid=0
    return sn << 8;
  }

  static inline uint64_t getSN(uintptr_t bits) {
    return bits >> 8;
  }

  static inline uint8_t *getPtr(uintptr_t bits) {
    // Right shift by 8 to recover original pointer
    return reinterpret_cast<uint8_t *>(bits >> 8);
  }

  struct Value {
    Value1 v1;
    uint8_t *v2_ptr;
  };

  // MapValue contains both always-stored Value1 and bit-packed v2_bits
  struct MapValue {
    Value1 v1;
    uintptr_t v2_bits;  // Bit-packed: {SN or ptr} | freq | valid

    MapValue() : v1(), v2_bits(0) {}
    MapValue(const Value1 &val1, uintptr_t bits) : v1(val1), v2_bits(bits) {}
  };

  using MapType = folly::F14FastMap<Key, MapValue>;

  ShardedF14Cache(size_t shard_count, size_t cache_size, size_t value_size)
      : shard_count_(shard_count),
        cache_size_(cache_size),
        value_size_(value_size),
        shards_(shard_count) {
    // Distribute cache capacity evenly across shards
    size_t per_shard_capacity = (cache_size + shard_count - 1) / shard_count;
    CHECK(value_size_ > 0);
    for (auto &shard : shards_) {
      shard.pool = std::make_unique<MemoryPool>(per_shard_capacity, value_size_);
      // S3-FIFO: small queue = 10% capacity, main queue = 90% capacity
      shard.small_capacity = std::max(size_t(1), per_shard_capacity / 10);
      shard.main_capacity = per_shard_capacity - shard.small_capacity;
    }
  }

  // Get: Returns Value with Value1 and pointer to cached bytes (nullptr if not cached).
  // Returns false if key doesn't exist in map.
  // Check out.v2_ptr != nullptr to see if value bytes are cached.
  // If dest != nullptr, copies cached bytes to dest (returns false if key doesn't exist or not cached).
  bool get(const Key &k, Value &out, void *dest = nullptr) const {
    auto &s = shardOf(k);
    std::shared_lock<folly::SharedMutex> g(s.mtx);
    auto it = s.map.find(k);
    if (it == s.map.end()) {
      return false;
    }
    out.v1 = it->second.v1;
    // S3-FIFO: increment frequency on cache hit
    if (isCachedBits(it->second.v2_bits)) {
      // Note: This modifies the map under shared lock, which is technically
      // a data race but acceptable for frequency counters (occasional lost
      // increments don't affect correctness)
      incrementFreq(const_cast<uintptr_t &>(it->second.v2_bits));
      out.v2_ptr = getPtr(it->second.v2_bits);
      if (dest != nullptr) {
        std::memcpy(dest, out.v2_ptr, value_size_);
        return true;
      }
    } else {
      out.v2_ptr = nullptr;
      if (dest != nullptr) {
        return false;
      }
    }
    return true;
  }

  // Upsert: Insert or update both Value1 and value bytes.
  // Value1 is always updated. Value bytes are cached using S3-FIFO algorithm.
  void upsert(const Key &k, const Value1 &v1, const void *v2) {
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);

    auto it = s.map.find(k);
    if (it != s.map.end()) {
      // Key exists - update Value1
      it->second.v1 = v1;

      if (isCachedBits(it->second.v2_bits)) {
        // Value already cached, just update it
        CHECK(v2 != nullptr);
        std::memcpy(getPtr(it->second.v2_bits), v2, value_size_);
        return;
      }
      // Value not cached, fall through to insert logic
    }

    // Need to allocate new cache entry for value bytes
    // S3-FIFO: Evict until we have space
    while (s.pool->available() == 0) {
      if (!evictOne(s)) {
        // Failed to evict (shouldn't happen with correct implementation)
        break;
      }
    }

    uint8_t *ptr = s.pool->allocate();
    if (ptr != nullptr) {
      CHECK(v2 != nullptr);
      std::memcpy(ptr, v2, value_size_);

      // S3-FIFO: Check if this is a ghost entry
      bool is_ghost = false;
      if (it != s.map.end() && !isCachedBits(it->second.v2_bits)) {
        uint64_t entry_sn = getSN(it->second.v2_bits);
        is_ghost = (s.evict_sn - entry_sn) <= s.main_capacity;
      }

      // Insert into appropriate queue
      if (is_ghost) {
        // Ghost hit: insert at head of main queue
        s.main_q.push_back(k);
      } else {
        // New entry: insert at head of small queue
        s.small_q.push_back(k);
      }

      s.map[k] = MapValue(v1, encodePtr(ptr, 0));
    } else {
      // Failed to cache value bytes, but still store Value1
      s.map[k] = MapValue(v1, 0);
    }
  }

  // Upsert Value1 only (no caching of value bytes)
  void upsertValue1(const Key &k, const Value1 &v1) {
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);

    auto it = s.map.find(k);
    if (it != s.map.end()) {
      // Key exists, update Value1 only, keep existing v2_bits
      it->second.v1 = v1;
    } else {
      // New key, insert with uncached value bytes
      s.map[k] = MapValue(v1, 0);
    }
  }

  // Update cached value bytes (assumes key exists and cache entry present)
  // Returns false if key doesn't exist or value bytes not cached
  bool updateValue2(const Key &k, const void *v2) {
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);

    auto it = s.map.find(k);
    if (it == s.map.end() || !isCachedBits(it->second.v2_bits)) {
      return false;
    }
    CHECK(v2 != nullptr);
    std::memcpy(getPtr(it->second.v2_bits), v2, value_size_);
    return true;
  }

  // Upsert cached value bytes (assumes key exists and cache entry present)
  // Returns false if key doesn't exist or value bytes not cached
  bool upsertValue2(const Key &k, const void *v2) {
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);

    auto it = s.map.find(k);
    if (it == s.map.end()) {
      return false;
    }
    CHECK(v2 != nullptr);

    if (!isCachedBits(it->second.v2_bits)) {
      // Need to allocate new cache entry for value bytes
      // S3-FIFO: Evict until we have space
      while (s.pool->available() == 0) {
        if (!evictOne(s)) {
          // Failed to evict (shouldn't happen with correct implementation)
          break;
        }
      }

      uint8_t *ptr = s.pool->allocate();
      if (ptr != nullptr) {
        // S3-FIFO: Check if this is a ghost entry
        bool is_ghost = false;
        uint64_t entry_sn = getSN(it->second.v2_bits);
        is_ghost = (s.evict_sn - entry_sn) <= s.main_capacity;

        // Insert into appropriate queue
        if (is_ghost) {
          // Ghost hit: insert at head of main queue
          s.main_q.push_back(k);
        } else {
          // New entry: insert at head of small queue
          s.small_q.push_back(k);
        }

        it->second.v2_bits = encodePtr(ptr, 0);
      } else {
        return false;
      }
    }
    std::memcpy(getPtr(it->second.v2_bits), v2, value_size_);
    return true;
  }

  // Remove key from cache and map
  bool erase(const Key &k) {
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);

    auto it = s.map.find(k);
    if (it == s.map.end()) {
      return false;
    }

    // If value bytes cached, deallocate and remove from queue
    if (isCachedBits(it->second.v2_bits)) {
      s.pool->deallocate(getPtr(it->second.v2_bits));
      // Remove from queues (O(n), but erase is typically rare)
      removeFromQueue(s.small_q, k);
      removeFromQueue(s.main_q, k);
    }

    s.map.erase(it);
    return true;
  }

  // Check if key exists in map
  bool contains(const Key &k) const {
    auto &s = shardOf(k);
    std::shared_lock<folly::SharedMutex> g(s.mtx);
    return s.map.find(k) != s.map.end();
  }

  // Check if key exists and value bytes are cached
  bool isCached(const Key &k) const {
    auto &s = shardOf(k);
    std::shared_lock<folly::SharedMutex> g(s.mtx);
    auto it = s.map.find(k);
    return it != s.map.end() && isCachedBits(it->second.v2_bits);
  }

  // Returns total number of keys in map (with or without cached value bytes)
  size_t size() const {
    size_t total = 0;
    for (auto &s : shards_) {
      std::shared_lock<folly::SharedMutex> g(s.mtx);
      total += s.map.size();
    }
    return total;
  }

  // Returns total number of entries with cached value bytes
  size_t cachedSize() const {
    size_t total = 0;
    for (auto &s : shards_) {
      std::shared_lock<folly::SharedMutex> g(s.mtx);
      total += s.small_q.size() + s.main_q.size();
    }
    return total;
  }

 private:
  // Forward declaration of Shard for use in eviction methods
  struct Shard;

  // S3-FIFO: Evict one entry from the cache
  // Called when cache is full and we need to insert a new entry
  // Returns true if an entry was successfully evicted
  bool evictOne(Shard &s) {
    // S3-FIFO algorithm: prioritize evicting from small queue if it's large enough
    if (s.small_q.size() >= s.small_capacity) {
      return evict(s, true);
    } else {
      return evict(s, false);
    }
  }

  // S3-FIFO: Evict from small or main queue
  // Returns true if an entry was successfully evicted
  bool evict(Shard &s, bool from_small = true) {
    // Iterative approach to avoid stack overflow from recursion
    auto &queue = from_small ? s.small_q : s.main_q;
    while (!queue.empty()) {
      Key evict_key = queue.front();
      queue.pop_front();

      auto it = s.map.find(evict_key);
      if (it == s.map.end() || !isCachedBits(it->second.v2_bits)) {
        // Entry already evicted or not cached, skip
        continue;
      }

      uint8_t freq = getFreq(it->second.v2_bits);
      if (freq > 1) {
        // Move to main queue, reset frequency
        s.main_q.push_back(evict_key);
        decrementFreq(it->second.v2_bits, from_small);
        // Strictly follow S3FIFO paper
        if (from_small && s.main_q.size() >= s.main_capacity) {
          evict(s, false);
        }
        continue;
      } else {
        // Evict: deallocate and mark as ghost
        s.pool->deallocate(getPtr(it->second.v2_bits));
        it->second.v2_bits = encodeSN(++s.evict_sn);
        return true;  // Successfully evicted
      }
    }

    // Queue exhausted
    return false;
  }

  // // S3-FIFO: Evict from small queue
  // // Returns true if an entry was successfully evicted
  // bool evictFromSmall(Shard& s) {
  //   // Iterative approach to avoid stack overflow from recursion
  //   while (!s.small_q.empty()) {
  //     Key evict_key = s.small_q.front();
  //     s.small_q.pop_front();

  //     auto it = s.map.find(evict_key);
  //     if (it == s.map.end() || !isCachedBits(it->second.v2_bits)) {
  //       // Entry already evicted or not cached, skip
  //       continue;
  //     }

  //     uint8_t freq = getFreq(it->second.v2_bits);
  //     if (freq > 1) {
  //       // Move to main queue, reset frequency
  //       s.main_q.push_back(evict_key);
  //       decrementFreq(it->second.v2_bits);
  //       // This doesn't free space, continue to find an entry to evict
  //       continue;
  //     } else {
  //       // Evict: deallocate and mark as ghost
  //       s.pool->deallocate(getPtr(it->second.v2_bits));
  //       it->second.v2_bits = encodeSN(++s.evict_sn);
  //       return true;  // Successfully evicted
  //     }
  //   }

  //   // Small queue exhausted, try main queue
  //   return evictFromMain(s);
  // }

  // // S3-FIFO: Evict from main queue
  // // Returns true if an entry was successfully evicted
  // bool evictFromMain(Shard& s) {
  //   // Iterative approach to avoid stack overflow from recursion
  //   size_t max_iterations = s.main_q.size() + 1;  // Prevent infinite loop

  //   for (size_t iter = 0; iter < max_iterations && !s.main_q.empty(); ++iter) {
  //     Key evict_key = s.main_q.front();
  //     s.main_q.pop_front();

  //     auto it = s.map.find(evict_key);
  //     if (it == s.map.end() || !isCachedBits(it->second.v2_bits)) {
  //       // Entry already evicted or not cached, skip
  //       continue;
  //     }

  //     uint8_t freq = getFreq(it->second.v2_bits);
  //     if (freq > 0) {
  //       // Decrement frequency and reinsert at head
  //       decrementFreq(it->second.v2_bits);
  //       s.main_q.push_back(evict_key);
  //     } else {
  //       // Evict: deallocate and mark as ghost
  //       s.pool->deallocate(getPtr(it->second.v2_bits));
  //       it->second.v2_bits = encodeSN(++s.evict_sn);
  //       return true;  // Successfully evicted
  //     }
  //   }

  //   // Main queue exhausted, try small queue if we haven't already
  //   if (!s.small_q.empty()) {
  //     return evictFromSmall(s);
  //   }

  //   return false;
  // }

  // Helper: Remove key from a deque (used for explicit erase)
  static void removeFromQueue(std::deque<Key> &queue, const Key &k) {
    for (auto it = queue.begin(); it != queue.end(); ++it) {
      if (*it == k) {
        queue.erase(it);
        return;
      }
    }
  }

  // Simple memory pool for fixed-size value byte blocks
  class MemoryPool {
   public:
    MemoryPool(size_t capacity, size_t value_size)
        : capacity_(capacity), value_size_(value_size), allocated_(0) {
      if (capacity_ > 0) {
        buffer_ = std::make_unique<uint8_t[]>(capacity_ * value_size_);
        free_list_.reserve(capacity_);
        // Initialize free list
        for (size_t i = 0; i < capacity_; ++i) {
          free_list_.push_back(buffer_.get() + i * value_size_);
        }
      }
    }

    uint8_t *allocate() {
      if (free_list_.empty()) {
        return nullptr;
      }
      uint8_t *ptr = free_list_.back();
      free_list_.pop_back();
      ++allocated_;
      return ptr;
    }

    void deallocate(uint8_t *ptr) {
      if (ptr != nullptr) {
        free_list_.push_back(ptr);
        --allocated_;
      }
    }

    size_t capacity() const { return capacity_; }
    size_t value_size() const { return value_size_; }
    size_t allocated() const { return allocated_; }
    size_t available() const { return capacity_ - allocated_; }

   private:
    size_t capacity_;
    size_t value_size_;
    size_t allocated_;
    std::unique_ptr<uint8_t[]> buffer_;
    std::vector<uint8_t *> free_list_;
  };

  struct Shard {
    mutable folly::SharedMutex mtx;
    MapType map;
    std::deque<Key> small_q;  // S3-FIFO: small queue (10% capacity)
    std::deque<Key> main_q;   // S3-FIFO: main queue (90% capacity)
    std::unique_ptr<MemoryPool> pool;
    uint64_t evict_sn = 0;  // S3-FIFO: sequence number for ghost tracking
    size_t small_capacity;  // S3-FIFO: target capacity for small queue
    size_t main_capacity;   // S3-FIFO: target capacity for main queue
  };

  inline Shard &shardOf(const Key &k) const {
    uint64_t h = std::hash<Key>{}(k);
    return shards_[static_cast<size_t>(h % shard_count_)];
  }

  size_t shard_count_;
  size_t cache_size_;
  size_t value_size_;
  mutable std::vector<Shard> shards_;
};

// // ---------------------------------------------
// // 4) Sharded CLOCK Cache with Memory Pool
// //    Thread-safe cache using CLOCK eviction policy
// // ---------------------------------------------
// // DESIGN:
// // - Each shard has its own memory pool and CLOCK data structures
// // - Map stores Key -> MapValue{Value1, slot_index}
// //   * Value1: Always stored (metadata like version number, timestamp, etc.)
// //   * slot_index: Index into circular buffer (0xFFFFFFFF if not cached)
// // - Two circular arrays for cache locality:
// //   * slots[]: Stores {Key, value_bytes} pairs in contiguous memory
// //   * access_bits[]: Bit-packed field per slot:
// //       - bit 0: valid (1=slot occupied, 0=slot free)
// //       - bit 1: access (1=recently used, 0=evict candidate)
// // - Clock hand: Points to next slot to check for eviction
// // - Memory layout: Each slot is sizeof(Key) + value_size bytes, storing Key followed by value bytes
// //
// // CLOCK ALGORITHM:
// // - Cache hit: Set access bit (bit 1) = 1
// // - Cache miss & eviction needed:
// //   * Advance clock hand, checking each slot:
// //     - If valid=0: Use this free slot
// //     - If access=0: Evict this slot
// //     - If access=1: Clear access bit and advance (second chance)
// //   * Insert new entry at evicted/free slot
// //
// // CONCURRENCY:
// // ✓ Thread-safe: Each shard protected by SharedMutex
// // ✓ Read operations use shared_lock (multiple readers allowed)
// // ✓ Write operations use unique_lock (exclusive access)
// //
// // PERFORMANCE:
// // + O(1) average-case lookup, insert, and eviction
// // + Excellent cache locality: Key and value bytes stored together in contiguous memory
// // + CPU prefetching benefits from sequential access during clock sweep
// // + Zero-copy value storage
// // + Minimal memory overhead (2 bits per slot)
// // + Simpler than S3-FIFO (no queue management overhead)
// //
// // USAGE:
// // - Value1: Small metadata always in map (e.g., uint64_t version, timestamps)
// // - Value bytes: Large data blocks (size = value_size) that may be cached (e.g., database record, file content)
// template <class Key, class Value1>
// class ShardedF14Cache_CLOCK {
//  public:
//   static constexpr uint32_t INVALID_SLOT = 0xFFFFFFFF;

//   // Bit flags for access_bits array
//   static constexpr uint8_t VALID_BIT = 0x01;   // bit 0: slot is occupied
//   static constexpr uint8_t ACCESS_BIT = 0x02;  // bit 1: recently accessed

//   // Helper functions for access_bits manipulation
//   static inline bool isValid(uint8_t bits) {
//     return (bits & VALID_BIT) != 0;
//   }

//   static inline bool isAccessed(uint8_t bits) {
//     return (bits & ACCESS_BIT) != 0;
//   }

//   static inline void setValid(uint8_t& bits) {
//     bits |= VALID_BIT;
//   }

//   static inline void setAccessed(uint8_t& bits) {
//     if (!isAccessed(bits)) {
//       bits |= ACCESS_BIT;
//     }
//   }

//   static inline void setValidAndAccessed(uint8_t& bits) {
//     bits = VALID_BIT | ACCESS_BIT;
//   }

//   static inline void clearAccessed(uint8_t& bits) {
//     bits &= ~ACCESS_BIT;
//   }

//   static inline void clearValid(uint8_t& bits) {
//     bits &= ~VALID_BIT;
//   }

//   static inline void clearAll(uint8_t& bits) {
//     bits = 0;
//   }

//   struct Value {
//     Value1 v1;
//     uint8_t* v2_ptr;
//   };

//   // MapValue contains always-stored Value1 and slot index
//   struct MapValue {
//     Value1 v1;
//     uint32_t slot_idx;  // INVALID_SLOT if not cached

//     MapValue() : v1(), slot_idx(INVALID_SLOT) {}
//     MapValue(const Value1& val1, uint32_t idx) : v1(val1), slot_idx(idx) {}
//   };

//   using MapType = folly::F14FastMap<Key, MapValue>;

//   ShardedF14Cache_CLOCK(size_t shard_count, size_t cache_size, size_t value_size)
//       : shard_count_(shard_count),
//         cache_size_(cache_size),
//         value_size_(value_size),
//         slot_size_(sizeof(Key) + value_size),
//         shards_(shard_count) {
//     // Distribute cache capacity evenly across shards
//     size_t per_shard_capacity = (cache_size + shard_count - 1) / shard_count;
//     CHECK(per_shard_capacity > 0);
//     CHECK(value_size_ > 0);
//     for (auto& shard : shards_) {
//       shard.capacity = per_shard_capacity;
//       if (per_shard_capacity > 0) {
//         // Allocate contiguous memory for {Key, value_bytes} pairs
//         shard.slots_storage =
//             std::make_unique<uint8_t[]>(per_shard_capacity * slot_size_);
//         shard.access_bits = std::make_unique<uint8_t[]>(per_shard_capacity);
//         // Initialize all slots as free (valid=0, access=0)
//         for (size_t i = 0; i < per_shard_capacity; ++i) {
//           clearAll(shard.access_bits[i]);
//         }
//       }
//       shard.clock_hand = 0;
//       shard.num_cached = 0;
//     }
//   }

//   // Get: Returns Value with Value1 and pointer to cached bytes (nullptr if not cached).
//   // Returns false if key doesn't exist in map.
//   // If dest != nullptr, copies cached bytes to dest (returns false if not cached).
//   bool get(const Key& k, Value& out, void* dest = nullptr) const {
//     auto& s = shardOf(k);
//     std::shared_lock<folly::SharedMutex> g(s.mtx);
//     auto it = s.map.find(k);
//     if (it == s.map.end()) {
//       return false;
//     }
//     out.v1 = it->second.v1;
//     if (it->second.slot_idx != INVALID_SLOT) {
//       // Value bytes are cached - set access bit (lock-free update, benign races)
//       setAccessed(const_cast<uint8_t&>(s.access_bits[it->second.slot_idx]));
//       out.v2_ptr = const_cast<uint8_t*>(slotValuePtr(s, it->second.slot_idx));
//       if (dest != nullptr) {
//         std::memcpy(dest, out.v2_ptr, value_size_);
//         return true;
//       }
//     } else {
//       out.v2_ptr = nullptr;
//       if (dest != nullptr) {
//         return false;
//       }
//     }
//     return true;
//   }

//   // Upsert: Insert or update both Value1 and value bytes.
//   // Value1 is always updated. Value bytes are cached using CLOCK algorithm.
//   void upsert(const Key& k, const Value1& v1, const void* v2) {
//     auto& s = shardOf(k);
//     std::unique_lock<folly::SharedMutex> g(s.mtx);

//     auto it = s.map.find(k);
//     if (it != s.map.end()) {
//       // Key exists - update Value1
//       it->second.v1 = v1;

//       if (it->second.slot_idx != INVALID_SLOT) {
//         // Value already cached, just update it
//         CHECK(v2 != nullptr);
//         std::memcpy(slotValuePtr(s, it->second.slot_idx), v2, value_size_);
//         // setAccessed(s.access_bits[it->second.slot_idx]);
//         return;
//       }
//       // Value bytes not cached, fall through to insert logic
//     }

//     // Need to allocate cache slot for value bytes
//     uint32_t slot_idx = allocateSlot(s, k);
//     if (slot_idx != INVALID_SLOT) {
//       // Store Key and value bytes in contiguous memory
//       *slotKeyPtr(s, slot_idx) = k;
//       CHECK(v2 != nullptr);
//       std::memcpy(slotValuePtr(s, slot_idx), v2, value_size_);
//       // setValidAndAccessed(s.access_bits[slot_idx]);
//       setValid(s.access_bits[slot_idx]);
//       s.map[k] = MapValue(v1, slot_idx);
//     } else {
//       // Failed to allocate (shouldn't happen with correct implementation)
//       s.map[k] = MapValue(v1, INVALID_SLOT);
//     }
//   }

//   // Upsert Value1 only (no caching of value bytes)
//   void upsertValue1(const Key& k, const Value1& v1) {
//     auto& s = shardOf(k);
//     std::unique_lock<folly::SharedMutex> g(s.mtx);

//     auto it = s.map.find(k);
//     if (it != s.map.end()) {
//       // Key exists, update Value1 only, keep existing slot_idx
//       it->second.v1 = v1;
//     } else {
//       // New key, insert with uncached value bytes
//       s.map[k] = MapValue(v1, INVALID_SLOT);
//     }
//   }

//   // Update cached value bytes (assumes key exists and cache entry present)
//   // Returns false if key doesn't exist or value bytes not cached
//   bool updateValue2(const Key& k, const void* v2) {
//     auto& s = shardOf(k);
//     std::unique_lock<folly::SharedMutex> g(s.mtx);

//     auto it = s.map.find(k);
//     if (it == s.map.end() || it->second.slot_idx == INVALID_SLOT) {
//       return false;
//     }
//     CHECK(v2 != nullptr);
//     std::memcpy(slotValuePtr(s, it->second.slot_idx), v2, value_size_);
//     // setAccessed(s.access_bits[it->second.slot_idx]);
//     return true;
//   }

//   // Upsert cached value bytes
//   // If key doesn't exist or value bytes not cached, allocate cache slot and insert
//   bool upsertValue2(const Key& k, const void* v2) {
//     auto& s = shardOf(k);
//     std::unique_lock<folly::SharedMutex> g(s.mtx);

//     auto it = s.map.find(k);
//     if (it == s.map.end()) {
//       return false;
//     }

//     CHECK(v2 != nullptr);

//     if (it->second.slot_idx == INVALID_SLOT) {
//       // Need to allocate cache slot
//       uint32_t slot_idx = allocateSlot(s, k);
//       if (slot_idx == INVALID_SLOT) {
//         return false;
//       }
//       *slotKeyPtr(s, slot_idx) = k;
//       std::memcpy(slotValuePtr(s, slot_idx), v2, value_size_);
//       // setValidAndAccessed(s.access_bits[slot_idx]);
//       setValid(s.access_bits[slot_idx]);
//       it->second.slot_idx = slot_idx;
//     } else {
//       // Already cached, just update
//       std::memcpy(slotValuePtr(s, it->second.slot_idx), v2, value_size_);
//       // setAccessed(s.access_bits[it->second.slot_idx]);
//     }
//     return true;
//   }

//   // Remove key from cache and map
//   bool erase(const Key& k) {
//     auto& s = shardOf(k);
//     std::unique_lock<folly::SharedMutex> g(s.mtx);

//     auto it = s.map.find(k);
//     if (it == s.map.end()) {
//       return false;
//     }

//     // If value bytes cached, free the slot
//     if (it->second.slot_idx != INVALID_SLOT) {
//       clearAll(s.access_bits[it->second.slot_idx]);
//       --s.num_cached;
//     }

//     s.map.erase(it);
//     return true;
//   }

//   // Check if key exists in map
//   bool contains(const Key& k) const {
//     auto& s = shardOf(k);
//     std::shared_lock<folly::SharedMutex> g(s.mtx);
//     return s.map.find(k) != s.map.end();
//   }

//   // Check if key exists and value bytes are cached
//   bool isCached(const Key& k) const {
//     auto& s = shardOf(k);
//     std::shared_lock<folly::SharedMutex> g(s.mtx);
//     auto it = s.map.find(k);
//     return it != s.map.end() && it->second.slot_idx != INVALID_SLOT;
//   }

//   // Returns total number of keys in map (with or without cached value bytes)
//   size_t size() const {
//     size_t total = 0;
//     for (auto& s : shards_) {
//       std::shared_lock<folly::SharedMutex> g(s.mtx);
//       total += s.map.size();
//     }
//     return total;
//   }

//   // Returns total number of entries with cached value bytes
//   size_t cachedSize() const {
//     size_t total = 0;
//     for (auto& s : shards_) {
//       std::shared_lock<folly::SharedMutex> g(s.mtx);
//       total += s.num_cached;
//     }
//     return total;
//   }

//  private:
//   struct Shard {
//     mutable folly::SharedMutex mtx;
//     MapType map;
//     std::unique_ptr<uint8_t[]> slots_storage;  // Contiguous storage for {Key, value_bytes} pairs
//     std::unique_ptr<uint8_t[]> access_bits;    // Circular array: bit0=valid, bit1=access
//     uint32_t clock_hand;                       // Current position of clock hand
//     uint32_t capacity;                         // Total number of cache slots
//     uint32_t num_cached;                       // Current number of cached entries
//   };

//   // Helper functions to access Key and value bytes in slots_storage
//   inline Key* slotKeyPtr(Shard& s, uint32_t idx) const {
//     return reinterpret_cast<Key*>(s.slots_storage.get() +
//                                    static_cast<size_t>(idx) * slot_size_);
//   }

//   inline const Key* slotKeyPtr(const Shard& s, uint32_t idx) const {
//     return reinterpret_cast<const Key*>(s.slots_storage.get() +
//                                          static_cast<size_t>(idx) * slot_size_);
//   }

//   inline uint8_t* slotValuePtr(Shard& s, uint32_t idx) const {
//     return s.slots_storage.get() + static_cast<size_t>(idx) * slot_size_ +
//            sizeof(Key);
//   }

//   inline const uint8_t* slotValuePtr(const Shard& s, uint32_t idx) const {
//     return s.slots_storage.get() + static_cast<size_t>(idx) * slot_size_ +
//            sizeof(Key);
//   }

//   // CLOCK eviction: Allocate a slot for new cache entry
//   // Returns slot index, or INVALID_SLOT if allocation fails
//   uint32_t allocateSlot(Shard& s, const Key& k) {
//     // Cache full - use CLOCK algorithm to find victim
//     for (;;) {
//       uint32_t idx = s.clock_hand;
//       s.clock_hand = (s.clock_hand + 1) % s.capacity;

//       // Found free slot
//       if (!isValid(s.access_bits[idx])) {
//         ++s.num_cached;
//         return idx;
//       }

//       // Check access bit
//       if (!isAccessed(s.access_bits[idx])) {
//         // Found victim with access bit = 0, evict it
//         const Key& victim_key = *slotKeyPtr(s, idx);
//         auto victim_it = s.map.find(victim_key);
//         if (victim_it != s.map.end()) {
//           victim_it->second.slot_idx = INVALID_SLOT;
//         }
//         // Reuse this slot (num_cached stays same)
//         return idx;
//       } else {
//         // Access bit = 1, give second chance by clearing access bit
//         clearAccessed(s.access_bits[idx]);
//       }
//     }

//     // Shouldn't reach here
//     CHECK(0);
//   }

//   inline Shard& shardOf(const Key& k) const {
//     uint64_t h = std::hash<Key>{}(k);
//     return shards_[static_cast<size_t>(h % shard_count_)];
//   }

//   size_t shard_count_;
//   size_t cache_size_;
//   size_t value_size_;
//   size_t slot_size_;  // sizeof(Key) + value_size
//   mutable std::vector<Shard> shards_;
// };

// ---------------------------------------------
// 4) Sharded CLOCK Cache with Memory Pool
//    Thread-safe cache using CLOCK eviction policy
// ---------------------------------------------
// DESIGN:
// - Each shard has its own memory pool and CLOCK data structures
// - Map stores Key -> MapValue{Value1, slot_index}
//   * Value1: Always stored (metadata like version number, timestamp, etc.)
//   * slot_index: Index into circular buffer (0xFFFFFFFF if not cached)
// - Three circular arrays optimized for CLOCK scanning:
//   * keys[]: Tightly packed Key array for efficient sequential scanning
//   * value_storage[]: Separate contiguous value bytes storage
//   * access_bits[]: Bit-packed field per slot:
//       - bit 0: valid (1=slot occupied, 0=slot free)
//       - bit 1: access (1=recently used, 0=evict candidate)
// - Clock hand: Points to next slot to check for eviction
// - Separated storage: Keys tightly packed for cache-efficient CLOCK scanning
//   (for 8-byte Key: 8 keys fit in one 64-byte cache line)
//
// CLOCK ALGORITHM:
// - Cache hit: Set access bit (bit 1) = 1
// - Cache miss & eviction needed:
//   * Advance clock hand, checking each slot:
//     - If valid=0: Use this free slot
//     - If access=0: Evict this slot
//     - If access=1: Clear access bit and advance (second chance)
//   * Insert new entry at evicted/free slot
//
// CONCURRENCY:
// ✓ Thread-safe: Each shard protected by SharedMutex
// ✓ Read operations use shared_lock (multiple readers allowed)
// ✓ Write operations use unique_lock (exclusive access)
//
// PERFORMANCE:
// + O(1) average-case lookup, insert, and eviction
// + Excellent cache locality for CLOCK scanning: tightly packed keys array
// + CPU prefetching highly effective (8-byte keys, 8 per cache line)
// + Separate value storage avoids cache pollution during scanning
// + Zero-copy value storage
// + Minimal memory overhead (2 bits per slot)
// + Simpler than S3-FIFO (no queue management overhead)
//
// USAGE:
// - Value1: Small metadata always in map (e.g., uint64_t version, timestamps)
// - Value bytes: Large data blocks (size = value_size) that may be cached (e.g., database record, file content)
template <class Key, class Value1>
class ShardedF14Cache_CLOCK {
 public:
  enum class LookupResult : uint8_t {
    kMiss,
    kMetadataHit,
    kValueCopied,
  };

  static constexpr uint32_t INVALID_SLOT = 0xFFFFFFFF;

  // Bit flags for access_bits array
  static constexpr uint8_t VALID_BIT = 0x01;   // bit 0: slot is occupied
  static constexpr uint8_t ACCESS_BIT = 0x02;  // bit 1: recently accessed

  // Helper functions for access_bits manipulation
  static inline bool isValid(uint8_t bits) {
    return (bits & VALID_BIT) != 0;
  }

  static inline bool isAccessed(uint8_t bits) {
    return (bits & ACCESS_BIT) != 0;
  }

  static inline void setValid(uint8_t &bits) {
    bits |= VALID_BIT;
  }

  static inline void setAccessed(uint8_t &bits) {
    if (!isAccessed(bits)) {
      bits |= ACCESS_BIT;
    }
  }

  static inline void setValidAndAccessed(uint8_t &bits) {
    bits = VALID_BIT | ACCESS_BIT;
  }

  static inline void clearAccessed(uint8_t &bits) {
    bits &= ~ACCESS_BIT;
  }

  static inline void clearValid(uint8_t &bits) {
    bits &= ~VALID_BIT;
  }

  static inline void clearAll(uint8_t &bits) {
    bits = 0;
  }

  // struct Value {
  //   Value1 v1;
  //   uint8_t* v2_ptr;
  // };

  // MapValue contains always-stored Value1 and slot index
  struct MapValue {
    Value1 v1;
    uint32_t slot_idx;  // INVALID_SLOT if not cached

    MapValue() : v1(), slot_idx(INVALID_SLOT) {}
    MapValue(const Value1 &val1, uint32_t idx) : v1(val1), slot_idx(idx) {}
  };

  using MapType = folly::F14FastMap<Key, MapValue>;

  ShardedF14Cache_CLOCK(size_t shard_count, size_t cache_size, size_t value_size)
      : shard_count_(shard_count),
        cache_size_(cache_size),
        value_size_(value_size),
        shards_(shard_count) {
    // Distribute cache capacity evenly across shards
    size_t per_shard_capacity = (cache_size + shard_count - 1) / shard_count;
    CHECK(per_shard_capacity > 0);
    CHECK(value_size_ > 0);
    for (auto &shard : shards_) {
      shard.capacity = per_shard_capacity;
      if (per_shard_capacity > 0) {
        // Allocate separate arrays for cache-efficient CLOCK scanning
        shard.keys = std::make_unique<Key[]>(per_shard_capacity);
        shard.value_storage =
            std::make_unique<uint8_t[]>(per_shard_capacity * value_size_);
        shard.access_bits = std::make_unique<uint8_t[]>(per_shard_capacity);
        // Initialize all slots as free (valid=0, access=0)
        for (size_t i = 0; i < per_shard_capacity; ++i) {
          clearAll(shard.access_bits[i]);
        }
      }
      shard.clock_hand = 0;
      shard.num_cached = 0;
    }
  }

  // Called before workers start sharing the cache.
  void reserve_address_entries(size_t total) {
    const auto per_shard = (total + shard_count_ - 1) / shard_count_;
    for (auto &shard : shards_) {
      shard.map.reserve(per_shard);
    }
  }

  // // Get: Returns Value with Value1 and pointer to cached bytes (nullptr if not cached).
  // // Returns false if key doesn't exist in map.
  // // If dest != nullptr, copies cached bytes to dest (returns false if not cached).
  // bool get(const Key& k, Value& out, void* dest = nullptr) const {
  //   auto& s = shardOf(k);
  //   std::shared_lock<folly::SharedMutex> g(s.mtx);
  //   auto it = s.map.find(k);
  //   if (it == s.map.end()) {
  //     return false;
  //   }
  //   out.v1 = it->second.v1;
  //   if (it->second.slot_idx != INVALID_SLOT) {
  //     // Value bytes are cached - set access bit (lock-free update, benign races)
  //     setAccessed(const_cast<uint8_t&>(s.access_bits[it->second.slot_idx]));
  //     out.v2_ptr = slotValuePtr(s, it->second.slot_idx);
  //     if (dest != nullptr) {
  //       std::memcpy(dest, out.v2_ptr, value_size_);
  //       return true;
  //     }
  //   } else {
  //     out.v2_ptr = nullptr;
  //     if (dest != nullptr) {
  //       return false;
  //     }
  //   }
  //   return true;
  // }

  bool get(const Key &k, Value1 &v1) const {
#ifndef ENABLE_ADDRESS_CACHE
    return false;
#endif
    auto &s = shardOf(k);
    std::shared_lock<folly::SharedMutex> g(s.mtx);
    auto it = s.map.find(k);
    if (it == s.map.end())
      return false;
    v1 = it->second.v1;
    return true;
  }

  // Get the metadata and, when requested, copy cached value bytes while the
  // cache slot remains protected by the shard lock.
  LookupResult get(const Key &k, Value1 &v1, void *dest) const {
#ifndef ENABLE_DATA_CACHE
    return get(k, v1) ? LookupResult::kMetadataHit : LookupResult::kMiss;
#endif
    auto &s = shardOf(k);
    std::shared_lock<folly::SharedMutex> g(s.mtx);
    auto it = s.map.find(k);
    if (it == s.map.end()) {
      return LookupResult::kMiss;
    }
    v1 = it->second.v1;
    if (it->second.slot_idx != INVALID_SLOT) {
      // Value bytes are cached - set access bit (lock-free update, benign races)
      setAccessed(const_cast<uint8_t &>(s.access_bits[it->second.slot_idx]));
      if (dest != nullptr) {
        std::memcpy(dest, slotValuePtr(s, it->second.slot_idx), value_size_);
        return LookupResult::kValueCopied;
      }
    }
    return LookupResult::kMetadataHit;
  }

  // Upsert: Insert or update both Value1 and value bytes.
  // Value1 is always updated. Value bytes are cached using CLOCK algorithm.
  void upsert(const Key &k, const Value1 &v1, const void *v2) {
#ifndef ENABLE_DATA_CACHE
    upsert(k, v1);
    return;
#endif
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);

    auto it = s.map.find(k);
    if (it != s.map.end()) {
      // Key exists - update Value1
      it->second.v1 = v1;

      if (it->second.slot_idx != INVALID_SLOT) {
        // Value already cached, just update it
        CHECK(v2 != nullptr);
        std::memcpy(slotValuePtr(s, it->second.slot_idx), v2, value_size_);
        // setAccessed(s.access_bits[it->second.slot_idx]);
        return;
      }
      // Value bytes not cached, fall through to insert logic
    }

    // Need to allocate cache slot for value bytes
    uint32_t slot_idx = allocateSlot(s, k);
    if (slot_idx != INVALID_SLOT) {
      // Store Key and value bytes in separate arrays
      s.keys[slot_idx] = k;
      CHECK(v2 != nullptr);
      std::memcpy(slotValuePtr(s, slot_idx), v2, value_size_);
      // setValidAndAccessed(s.access_bits[slot_idx]);
      setValid(s.access_bits[slot_idx]);
      s.map[k] = MapValue(v1, slot_idx);
    } else {
      // Failed to allocate (shouldn't happen with correct implementation)
      s.map[k] = MapValue(v1, INVALID_SLOT);
    }
  }

  // Upsert Value1 only (no caching of value bytes)
  void upsert(const Key &k, const Value1 &v1) {
#ifndef ENABLE_ADDRESS_CACHE
    return;
#endif
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);

    auto it = s.map.find(k);
    if (it != s.map.end()) {
      // Key exists, update Value1 only, keep existing slot_idx
      it->second.v1 = v1;
    } else {
      // New key, insert with uncached value bytes
      s.map[k] = MapValue(v1, INVALID_SLOT);
    }
  }

  // // Update cached value bytes (assumes key exists and cache entry present)
  // // Returns false if key doesn't exist or value bytes not cached
  // bool updateValue2(const Key& k, const void* v2) {
  //   auto& s = shardOf(k);
  //   std::unique_lock<folly::SharedMutex> g(s.mtx);

  //   auto it = s.map.find(k);
  //   if (it == s.map.end() || it->second.slot_idx == INVALID_SLOT) {
  //     return false;
  //   }
  //   CHECK(v2 != nullptr);
  //   std::memcpy(slotValuePtr(s, it->second.slot_idx), v2, value_size_);
  //   // setAccessed(s.access_bits[it->second.slot_idx]);
  //   return true;
  // }

  // Upsert cached value bytes
  // If key doesn't exist or value bytes not cached, allocate cache slot and insert
  bool upsert(const Key &k, const void *v2) {
#if !defined(ENABLE_ADDRESS_CACHE) || !defined(ENABLE_DATA_CACHE)
    // Cache disabled or data cache disabled: do nothing
    return false;
#endif
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);

    auto it = s.map.find(k);
    if (it == s.map.end()) {
      return false;
    }

    CHECK(v2 != nullptr);

    if (it->second.slot_idx == INVALID_SLOT) {
      // Need to allocate cache slot
      uint32_t slot_idx = allocateSlot(s, k);
      if (slot_idx == INVALID_SLOT) {
        return false;
      }
      s.keys[slot_idx] = k;
      std::memcpy(slotValuePtr(s, slot_idx), v2, value_size_);
      // setValidAndAccessed(s.access_bits[slot_idx]);
      setValid(s.access_bits[slot_idx]);
      it->second.slot_idx = slot_idx;
    } else {
      // Already cached, just update
      std::memcpy(slotValuePtr(s, it->second.slot_idx), v2, value_size_);
      // setAccessed(s.access_bits[it->second.slot_idx]);
    }
    return true;
  }

  // Remove key from cache and map
  bool erase(const Key &k) {
#ifndef ENABLE_ADDRESS_CACHE
    // Cache disabled: do nothing
    return false;
#endif
    auto &s = shardOf(k);
    std::unique_lock<folly::SharedMutex> g(s.mtx);

    auto it = s.map.find(k);
    if (it == s.map.end()) {
      return false;
    }

#ifdef ENABLE_DATA_CACHE
    // If value bytes cached, free the slot
    if (it->second.slot_idx != INVALID_SLOT) {
      clearAll(s.access_bits[it->second.slot_idx]);
      --s.num_cached;
    }
#endif

    s.map.erase(it);
    return true;
  }

  // Check if key exists in map
  bool contains(const Key &k) const {
#ifndef ENABLE_ADDRESS_CACHE
    // Cache disabled: always return false
    return false;
#endif
    auto &s = shardOf(k);
    std::shared_lock<folly::SharedMutex> g(s.mtx);
    return s.map.find(k) != s.map.end();
  }

  // Check if key exists and value bytes are cached
  bool isCached(const Key &k) const {
    auto &s = shardOf(k);
    std::shared_lock<folly::SharedMutex> g(s.mtx);
    auto it = s.map.find(k);
    return it != s.map.end() && it->second.slot_idx != INVALID_SLOT;
  }

  // Returns total number of keys in map (with or without cached value bytes)
  size_t size() const {
    size_t total = 0;
    for (auto &s : shards_) {
      std::shared_lock<folly::SharedMutex> g(s.mtx);
      total += s.map.size();
    }
    return total;
  }

  // Returns total number of entries with cached value bytes
  size_t cachedSize() const {
    size_t total = 0;
    for (auto &s : shards_) {
      std::shared_lock<folly::SharedMutex> g(s.mtx);
      total += s.num_cached;
    }
    return total;
  }

 private:
  struct Shard {
    mutable folly::SharedMutex mtx;
    MapType map;
    std::unique_ptr<Key[]> keys;               // Tightly packed keys for efficient scanning
    std::unique_ptr<uint8_t[]> value_storage;  // Separate value bytes storage
    std::unique_ptr<uint8_t[]> access_bits;    // Circular array: bit0=valid, bit1=access
    uint32_t clock_hand;                       // Current position of clock hand
    uint32_t capacity;                         // Total number of cache slots
    uint32_t num_cached;                       // Current number of cached entries
  };

  // Helper function to access value bytes in value_storage
  inline uint8_t *slotValuePtr(Shard &s, uint32_t idx) const {
    return s.value_storage.get() + static_cast<size_t>(idx) * value_size_;
  }

  inline const uint8_t *slotValuePtr(const Shard &s, uint32_t idx) const {
    return s.value_storage.get() + static_cast<size_t>(idx) * value_size_;
  }

  // CLOCK eviction: Allocate a slot for new cache entry
  // Returns slot index, or INVALID_SLOT if allocation fails
  uint32_t allocateSlot(Shard &s, const Key &k) {
    // Cache full - use CLOCK algorithm to find victim
    for (;;) {
      uint32_t idx = s.clock_hand;
      s.clock_hand = (s.clock_hand + 1) % s.capacity;

      // Found free slot
      if (!isValid(s.access_bits[idx])) {
        ++s.num_cached;
        return idx;
      }

      // Check access bit
      if (!isAccessed(s.access_bits[idx])) {
        // Found victim with access bit = 0, evict it
        const Key &victim_key = s.keys[idx];
        auto victim_it = s.map.find(victim_key);
        if (victim_it != s.map.end()) {
          victim_it->second.slot_idx = INVALID_SLOT;
        }
        // Reuse this slot (num_cached stays same)
        return idx;
      } else {
        // Access bit = 1, give second chance by clearing access bit
        clearAccessed(s.access_bits[idx]);
      }
    }

    // Shouldn't reach here
    CHECK(0);
  }

  inline Shard &shardOf(const Key &k) const {
    uint64_t h = std::hash<Key>{}(k);
    return shards_[static_cast<size_t>(h % shard_count_)];
  }

  size_t shard_count_;
  size_t cache_size_;
  size_t value_size_;
  mutable std::vector<Shard> shards_;
};

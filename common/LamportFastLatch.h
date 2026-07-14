#pragma once

/*
 * LamportFast Software Synchronization for Non-Cache-Coherent CXL Memory
 *
 * This module implements the LamportFast algorithm for protecting cache-line-
 * granularity access to shared data structures in CXL shared memory scenarios
 * without hardware cache coherence support.
 *
 * Key design points:
 * 1. Each variable (x, y) is placed in its own cache line to avoid
 *    RMW (Read-Modify-Write) conflicts on non-cache-coherent CXL memory
 * 2. x_array, y_array: Each latch has its own x and y
 * 3. flags: Configurable size per flag to balance space vs false sharing
 * 4. Intra-host optimization: Threads within the same host use atomic CAS
 *    (leveraging CPU cache coherence) to elect a winner
 *
 * Flag Size Configuration (LAMPORT_FLAG_BITS):
 *   - 1:  1 bit per flag,  512 flags/cacheline, minimum space, maximum false sharing
 *   - 8:  1 byte per flag, 64 flags/cacheline,  balanced
 *   - 64: 8 bytes per flag, 8 flags/cacheline,  maximum isolation, more space
 *
 * LamportFast Algorithm (pseudocode):
 *   shared int flag[N] = {0};  // 0: not interested, 1: interested
 *   shared int x = -1;
 *   shared int y = -1;
 *
 *   procedure lock(i):
 *       flag[i] = 1
 *       x = i
 *       if y != -1:
 *           flag[i] = 0
 *           wait until y == -1   // spin
 *           goto retry
 *       y = i
 *       if x != i:
 *           flag[i] = 0
 *           for j in 0..N-1:
 *               while flag[j] == 1:   // spin
 *                   pass
 *           if y != i:
 *               wait until y == -1    // spin
 *               goto retry
 *       // critical section
 *
 *   procedure unlock(i):
 *       y = -1
 *       flag[i] = 0
 *
 * CXL Non-Cache-Coherent Memory Access:
 *   - Write visibility: clwb + sfence after store
 *   - Read freshness: clflushopt + mfence before load
 */

// ============================================================================
// Flag Size Configuration
// ============================================================================
// Set LAMPORT_FLAG_BITS before including this header to configure flag size:
//   1  = 1 bit per flag  (512 flags per cache line, maximum density)
//   8  = 1 byte per flag (64 flags per cache line, balanced)
//   64 = 8 bytes per flag (8 flags per cache line, minimum false sharing)
#ifndef LAMPORT_FLAG_BITS
#define LAMPORT_FLAG_BITS 1
#endif

static_assert(LAMPORT_FLAG_BITS == 1 || LAMPORT_FLAG_BITS == 8 || LAMPORT_FLAG_BITS == 64,
              "LAMPORT_FLAG_BITS must be 1, 8, or 64");

#include <immintrin.h>

#include <atomic>
#include <boost/interprocess/offset_ptr.hpp>
#include <cstdint>

#include "common/CXLMemory.h"
#include "glog/logging.h"

namespace star {

// Forward declaration of thread_local host ID from CoordDir.h
// Used instead of member variable to support shared CXL memory placement
extern thread_local uint32_t CoordDirHostId;

// ============================================================================
// CXL Memory Flush Helpers
// ============================================================================

// These operations are only needed when ENABLE_LAMPORT_FAST is set,
// i.e., when CXL shared memory has no hardware cache coherence support.
// When cache coherence is available, these become no-ops.
//
// ENABLE_LAMPORT_FAST is now configured via CMake:
//   cmake -DENABLE_LAMPORT_FAST=ON ..   (non-cache-coherent CXL mode)
//   cmake -DENABLE_LAMPORT_FAST=OFF ..  (default, hardware cache coherence mode)

/**
 * Flush cache line after write to make it visible to other hosts
 * Use: store -> clwb -> sfence
 * Only effective when ENABLE_LAMPORT_FAST is enabled.
 */
inline void cxl_flush_after_write(void *addr, bool fence = true) {
#if ENABLE_LAMPORT_FAST
  _mm_clwb(addr);
  if (fence) {
    _mm_sfence();
  }
#endif
}

/**
 * Invalidate cache line before read to get fresh value from other hosts
 * Use: clflushopt -> mfence -> load
 * Only effective when ENABLE_LAMPORT_FAST is enabled.
 */
inline void cxl_invalidate_before_read(void *addr) {
#if ENABLE_LAMPORT_FAST
  _mm_clflushopt(addr);
  _mm_mfence();
#endif
}

// ============================================================================
// Constants and Aligned Data Structures
// ============================================================================

/// Cache line size for alignment
static constexpr size_t kLamportCacheLineSize = 64;

/// Maximum number of hosts supported
static constexpr size_t kMaxHosts = 8;

/// Flag configuration derived from LAMPORT_FLAG_BITS
static constexpr size_t kFlagBits = LAMPORT_FLAG_BITS;
static constexpr size_t kFlagsPerCacheLine = (kLamportCacheLineSize * 8) / kFlagBits;

/**
 * Cache-line-aligned wrapper for LamportFast variables (x, y)
 * Ensures each variable occupies its own cache line to prevent RMW conflicts.
 */
struct alignas(kLamportCacheLineSize) CacheLineAlignedInt64 {
  std::atomic<int64_t> value{-1};
  char padding[kLamportCacheLineSize - sizeof(std::atomic<int64_t>)];

  CacheLineAlignedInt64() : value(-1) {}
};

static_assert(sizeof(CacheLineAlignedInt64) == kLamportCacheLineSize,
              "CacheLineAlignedInt64 must be exactly one cache line");

// ============================================================================
// FlagCacheLine: Unified flag storage with configurable granularity
// ============================================================================

/**
 * Cache-line-aligned flag storage supporting different flag sizes.
 *
 * Template parameter FlagBits controls the size of each flag:
 *   - 1:  Bit-level flags (512 per cache line)
 *   - 8:  Byte-level flags (64 per cache line)
 *   - 64: Word-level flags (8 per cache line)
 */
template <size_t FlagBits>
struct alignas(kLamportCacheLineSize) FlagCacheLine;

// Specialization for 1-bit flags (512 flags per cache line)
template <>
struct alignas(kLamportCacheLineSize) FlagCacheLine<1> {
  static constexpr size_t kNumFlags = 512;
  std::atomic<uint64_t> words[8];

  FlagCacheLine() {
    for (size_t i = 0; i < 8; i++) {
      words[i].store(0, std::memory_order_relaxed);
    }
  }

  inline bool trySet(size_t idx) {
    size_t word_idx = idx / 64;
    uint64_t mask = 1ULL << (idx % 64);
    uint64_t old_val = words[word_idx].load(std::memory_order_relaxed);
    while ((old_val & mask) == 0) {
      if (words[word_idx].compare_exchange_weak(old_val, old_val | mask,
                                                std::memory_order_acquire,
                                                std::memory_order_relaxed)) {
        return true;
      }
    }
    return false;
  }

  inline void clear(size_t idx) {
    size_t word_idx = idx / 64;
    uint64_t mask = ~(1ULL << (idx % 64));
    words[word_idx].fetch_and(mask, std::memory_order_release);
  }

  inline bool isSet(size_t idx) const {
    size_t word_idx = idx / 64;
    uint64_t mask = 1ULL << (idx % 64);
    return (words[word_idx].load(std::memory_order_relaxed) & mask) != 0;
  }
};

// Specialization for 8-bit (1 byte) flags (64 flags per cache line)
template <>
struct alignas(kLamportCacheLineSize) FlagCacheLine<8> {
  static constexpr size_t kNumFlags = 64;
  std::atomic<uint8_t> flags[64];

  FlagCacheLine() {
    for (size_t i = 0; i < 64; i++) {
      flags[i].store(0, std::memory_order_relaxed);
    }
  }

  inline bool trySet(size_t idx) {
    uint8_t expected = 0;
    return flags[idx].compare_exchange_strong(expected, 1,
                                              std::memory_order_acquire,
                                              std::memory_order_relaxed);
  }

  inline void clear(size_t idx) {
    flags[idx].store(0, std::memory_order_release);
  }

  inline bool isSet(size_t idx) const {
    return flags[idx].load(std::memory_order_relaxed) != 0;
  }
};

// Specialization for 64-bit (8 bytes) flags (8 flags per cache line)
template <>
struct alignas(kLamportCacheLineSize) FlagCacheLine<64> {
  static constexpr size_t kNumFlags = 8;
  std::atomic<uint64_t> flags[8];

  FlagCacheLine() {
    for (size_t i = 0; i < 8; i++) {
      flags[i].store(0, std::memory_order_relaxed);
    }
  }

  inline bool trySet(size_t idx) {
    uint64_t expected = 0;
    return flags[idx].compare_exchange_strong(expected, 1,
                                              std::memory_order_acquire,
                                              std::memory_order_relaxed);
  }

  inline void clear(size_t idx) {
    flags[idx].store(0, std::memory_order_release);
  }

  inline bool isSet(size_t idx) const {
    return flags[idx].load(std::memory_order_relaxed) != 0;
  }
};

/// Type alias for the configured flag cache line
using FlagStorage = FlagCacheLine<kFlagBits>;

static_assert(sizeof(FlagStorage) == kLamportCacheLineSize,
              "FlagStorage must be exactly one cache line");

// ============================================================================
// LamportFastLatch Class
// ============================================================================

/**
 * LamportFastLatch: Software mutex for non-cache-coherent CXL memory
 *
 * This class implements the LamportFast algorithm for protecting cache-line-
 * granularity access to shared data structures. Each latch protects one
 * cache line of data.
 *
 * Memory layout (all in CXL shared memory):
 *   [x_array_: num_latches * CacheLineAlignedInt64]
 *   [y_array_: num_latches * CacheLineAlignedInt64]
 *   [flags_:   num_flag_cachelines * kMaxHosts * FlagStorage]
 *
 * where num_flag_cachelines = ceil(num_latches / kFlagsPerCacheLine)
 */
class LamportFastLatch {
 public:
  /// Result of lock acquisition attempt
  enum class LockResult {
    kSuccess,          ///< Successfully acquired the latch
    kFailedIntraHost,  ///< Failed to win intra-host CAS (another local thread won)
    kFailedInterHost   ///< Won intra-host CAS but failed LamportFast (another host won)
  };

  LamportFastLatch() = default;
  ~LamportFastLatch() = default;

  // Disable copy and move
  LamportFastLatch(const LamportFastLatch &) = delete;
  LamportFastLatch &operator=(const LamportFastLatch &) = delete;

  /**
   * Initialize LamportFastLatch with the given number of latches
   *
   * @param num_latches Number of latches (typically = data_capacity / items_per_cacheline)
   * @param num_hosts Number of hosts in the system
   *
   */

  // void init(size_t num_latches, size_t num_hosts) {
  //   num_latches_ = num_latches;
  //   num_hosts_ = num_hosts;
  //   num_flag_cachelines_ = (num_latches_ + kFlagsPerCacheLine - 1) / kFlagsPerCacheLine;

  //   CHECK_LE(num_hosts_, kMaxHosts) << "Number of hosts exceeds maximum";

  //   // Allocate x_array_ in CXL memory
  //   void* x_mem = star::cxl_memory.cxlalloc_malloc_wrapper(
  //       sizeof(CacheLineAlignedInt64) * num_latches_, star::CXLMemory::MISC_ALLOCATION);
  //   x_array_ = static_cast<CacheLineAlignedInt64*>(x_mem);

  //   // Allocate y_array_ in CXL memory
  //   void* y_mem = star::cxl_memory.cxlalloc_malloc_wrapper(
  //       sizeof(CacheLineAlignedInt64) * num_latches_, star::CXLMemory::MISC_ALLOCATION);
  //   y_array_ = static_cast<CacheLineAlignedInt64*>(y_mem);

  //   // Allocate flags_ in CXL memory
  //   // Layout: [host0_cl0][host1_cl0]...[hostN_cl0][host0_cl1][host1_cl1]...
  //   void* flag_mem = star::cxl_memory.cxlalloc_malloc_wrapper(
  //       sizeof(FlagStorage) * num_flag_cachelines_ * kMaxHosts, star::CXLMemory::MISC_ALLOCATION);
  //   flags_ = static_cast<FlagStorage*>(flag_mem);

  //   // Initialize all arrays (only one host should do this)
  //   for (size_t i = 0; i < num_latches_; i++) {
  //     new (&x_array_[i]) CacheLineAlignedInt64();
  //     new (&y_array_[i]) CacheLineAlignedInt64();
  //   }
  //   for (size_t i = 0; i < num_flag_cachelines_ * kMaxHosts; i++) {
  //     new (&flags_[i]) FlagStorage();
  //   }

  //   LOG(INFO) << "LamportFastLatch initialized: num_latches=" << num_latches_
  //             << ", num_hosts=" << num_hosts_
  //             << ", flag_bits=" << kFlagBits
  //             << ", flags_per_cacheline=" << kFlagsPerCacheLine
  //             << ", num_flag_cachelines=" << num_flag_cachelines_
  //             << ", total_flag_size=" << sizeof(FlagStorage) * num_flag_cachelines_ * kMaxHosts;
  // }

  void init(size_t num_latches, size_t num_hosts) {
    num_latches_ = num_latches;
    num_hosts_ = num_hosts;
    num_flag_cachelines_ = (num_latches_ + kFlagsPerCacheLine - 1) / kFlagsPerCacheLine;

    CHECK_LE(num_hosts_, kMaxHosts) << "Number of hosts exceeds maximum";

    // Calculate sizes for each array
    size_t x_size = sizeof(CacheLineAlignedInt64) * num_latches_;
    size_t y_size = sizeof(CacheLineAlignedInt64) * num_latches_;
    size_t flags_size = sizeof(FlagStorage) * num_flag_cachelines_ * kMaxHosts;
    size_t total_size = x_size + y_size + flags_size;

    // Allocate all memory in one call
    void *base_mem = star::cxl_memory.cxlalloc_malloc_wrapper(
        total_size, star::CXLMemory::MISC_ALLOCATION);
    CHECK(base_mem) << "Failed to allocate LamportFastLatch memory";

    // Partition the memory: [x_array][y_array][flags]
    char *ptr = static_cast<char *>(base_mem);
    x_array_ = reinterpret_cast<CacheLineAlignedInt64 *>(ptr);
    ptr += x_size;
    y_array_ = reinterpret_cast<CacheLineAlignedInt64 *>(ptr);
    ptr += y_size;
    flags_ = reinterpret_cast<FlagStorage *>(ptr);

    // Initialize all arrays (only one host should do this)
    for (size_t i = 0; i < num_latches_; i++) {
      new (&x_array_[i]) CacheLineAlignedInt64();
      new (&y_array_[i]) CacheLineAlignedInt64();
    }
    for (size_t i = 0; i < num_flag_cachelines_ * kMaxHosts; i++) {
      new (&flags_[i]) FlagStorage();
    }

    LOG(INFO) << "LamportFastLatch initialized: num_latches=" << num_latches_
              << ", num_hosts=" << num_hosts_
              << ", flag_bits=" << kFlagBits
              << ", flags_per_cacheline=" << kFlagsPerCacheLine
              << ", num_flag_cachelines=" << num_flag_cachelines_
              << ", total_size=" << total_size << " bytes (" << total_size / (1024 * 1024) << " MB)";
  }

  /**
   * Try to acquire latch using LamportFast algorithm
   *
   * Optimization: Uses intra-host atomic bit CAS first to elect a single winner
   * from threads on this host, then that winner participates in cross-host LamportFast.
   *
   * @param latch_idx Index of the latch to acquire
   * @return LockResult indicating success or failure type
   */
  LockResult tryLock(size_t latch_idx, bool retry = false) {
    CHECK_LT(latch_idx, num_latches_);

    // Get host_id from thread_local variable
    size_t host_id = CoordDirHostId;

    // Calculate flag location
    size_t flag_cl_idx = latch_idx / kFlagsPerCacheLine;  // Which cache line
    size_t flag_idx = latch_idx % kFlagsPerCacheLine;     // Index within cache line

    FlagStorage &my_flags = flags_[flag_cl_idx * kMaxHosts + host_id];
    CacheLineAlignedInt64 &x = x_array_[latch_idx];
    CacheLineAlignedInt64 &y = y_array_[latch_idx];

  retry:
    // Step 1: Intra-host CAS to elect local winner
    if (!my_flags.trySet(flag_idx)) {
      return LockResult::kFailedIntraHost;
    }

    // Step 2: LamportFast algorithm
    // flag[i] = 1 is done above, flush to make visible
    // true -> false: We can delay this flush until before we check y.
    // If y == -1, then the flush must be visible to other hosts before they store to y and check the flag.
    // If y != -1, then we will clear the flag and retry, so the flush is not strictly needed in that case.
    cxl_flush_after_write(&my_flags, false);

    // x = i
    x.value.store(host_id, std::memory_order_relaxed);
    cxl_flush_after_write(&x, false);

    // if y != -1: ...
    cxl_invalidate_before_read(&y);
    if (y.value.load(std::memory_order_relaxed) != -1) {
      my_flags.clear(flag_idx);
      cxl_flush_after_write(&my_flags, false);

      if (!retry) {
        return LockResult::kFailedInterHost;
      }

      do {
        cxl_invalidate_before_read(&y);
      } while (y.value.load(std::memory_order_relaxed) != -1);
      goto retry;
    }

    // y = i
    y.value.store(host_id, std::memory_order_relaxed);
    cxl_flush_after_write(&y, false);

    // if x != i: ...
    cxl_invalidate_before_read(&x);
    if (x.value.load(std::memory_order_relaxed) != static_cast<int64_t>(host_id)) {
      my_flags.clear(flag_idx);
      cxl_flush_after_write(&my_flags, false);

      if (!retry) {
        // if y != i: ...
        cxl_invalidate_before_read(&y);
        if (y.value.load(std::memory_order_relaxed) != static_cast<int64_t>(host_id)) {
          return LockResult::kFailedInterHost;
        }
      }

      // Wait for all hosts' flags to become 0 (batch prefetch + bitmap to avoid rechecks)
      uint64_t pending_mask = (1ULL << num_hosts_) - 1;
      pending_mask &= ~(1ULL << host_id);
      FlagStorage *flag_base = &flags_[flag_cl_idx * kMaxHosts];
      while (pending_mask != 0) {
        for (size_t j = 0; j < num_hosts_; j++) {
          if ((pending_mask & (1ULL << j)) == 0) {
            continue;
          }
          FlagStorage &other_flags = flag_base[j];
          _mm_clflushopt(&other_flags);
        }
        _mm_mfence();

        for (size_t j = 0; j < num_hosts_; j++) {
          if ((pending_mask & (1ULL << j)) == 0) {
            continue;
          }
          FlagStorage &other_flags = flag_base[j];
          if (!other_flags.isSet(flag_idx)) {
            pending_mask &= ~(1ULL << j);
          }
        }
      }

      // if y != i: ...
      cxl_invalidate_before_read(&y);
      if (y.value.load(std::memory_order_relaxed) != static_cast<int64_t>(host_id)) {
        if (!retry) {
          return LockResult::kFailedInterHost;
        }

        do {
          cxl_invalidate_before_read(&y);
        } while (y.value.load(std::memory_order_relaxed) != -1);
        goto retry;
      }
    }

    return LockResult::kSuccess;
  }

  /**
   * Release the latch
   *
   * @param latch_idx Index of the latch to release
   */
  void unlock(size_t latch_idx) {
    CHECK_LT(latch_idx, num_latches_);

    // Get host_id from thread_local variable
    size_t host_id = CoordDirHostId;

    size_t flag_cl_idx = latch_idx / kFlagsPerCacheLine;
    size_t flag_idx = latch_idx % kFlagsPerCacheLine;

    CacheLineAlignedInt64 &y = y_array_[latch_idx];
    FlagStorage &my_flags = flags_[flag_cl_idx * kMaxHosts + host_id];

    // y = -1
    y.value.store(-1, std::memory_order_relaxed);
    cxl_flush_after_write(&y, false);
    // flag[i] = 0
    my_flags.clear(flag_idx);
    cxl_flush_after_write(&my_flags, false);
  }

  // ============================================================================
  // Accessors
  // ============================================================================

  void *getXArray() const { return x_array_.get(); }
  void *getYArray() const { return y_array_.get(); }
  void *getFlags() const { return flags_.get(); }
  size_t getNumLatches() const { return num_latches_; }
  size_t getNumHosts() const { return num_hosts_; }
  size_t getNumFlagCachelines() const { return num_flag_cachelines_; }

 private:
  boost::interprocess::offset_ptr<CacheLineAlignedInt64> x_array_;
  boost::interprocess::offset_ptr<CacheLineAlignedInt64> y_array_;
  boost::interprocess::offset_ptr<FlagStorage> flags_;

  size_t num_latches_{0};
  size_t num_hosts_{0};
  size_t num_flag_cachelines_{0};
};

}  // namespace star

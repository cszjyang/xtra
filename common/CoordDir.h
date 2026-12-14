#pragma once

/*
 * XTRA Coordination and Shadow Directories
 *
 * CoordDir hashes CXL object addresses to shared CoordSlots. Each slot carries
 * the ownership and version state used for transactional conflict detection.
 * ShadowDir is a process-local directory that records which NHCC ranges have
 * been sanitized under each observed coordination version.
 *
 * In HCC mode, hosts update CoordSlots with cache-coherent atomic operations.
 * In NHCC mode, LamportFast latches protect cache-line-granularity CoordSlot
 * updates without requiring cross-host hardware cache coherence. The
 * transaction and ShadowDir protocols are otherwise shared by both modes.
 */

#include <immintrin.h>

#include <atomic>
#include <boost/interprocess/offset_ptr.hpp>
#include <cassert>
#include <cstdint>

#include "common/CXLCacheOps.h"
#include "common/CXLMemory.h"
#include "common/LamportFastLatch.h"
#include "common/Time.h"
#include "common/Version.h"
#include "cxlalloc.h"
#include "glog/logging.h"

// Set to 1 to enable Coordination Directory debugging logs.
#ifndef COORD_DIR_DEBUG
#define COORD_DIR_DEBUG 0
#endif

// Flag to enable LamportFast software synchronization for non-cache-coherent CXL
#ifndef ENABLE_LAMPORT_FAST
#define ENABLE_LAMPORT_FAST 0
#endif

namespace star {

// Per-worker identity used to encode Coordination Directory ownership.
extern thread_local uint32_t CoordDirThreadId;
// Per-worker host identity used by LamportFast in NHCC mode.
extern thread_local uint32_t CoordDirHostId;

// Global worker number per host (for multi-host systems)
// Used to calculate host_id from thread_id
extern uint32_t GlobalWorkerNumPerHost;

// Initialize CoordDirThreadId for the current thread
// @param host_id: The ID of the current host
// @param worker_num: The number of workers per host
// @param worker_id: The ID of the current worker thread (0-based)
void InitCoordDirThreadId(uint32_t host_id, uint32_t worker_num, uint32_t worker_id);

// Calculate host_id from CoordDirThreadId
// Formula: host_id = (thread_id - 1) / workers_per_host
inline uint32_t GetHostIdFromThreadId(uint32_t thread_id) {
  return (thread_id - 1) / GlobalWorkerNumPerHost;
}

#if COORD_DIR_DEBUG
#define COORD_DIR_DEBUG_LOG(...) \
  LOG(INFO) << "[CoordDir][TID:" << CoordDirThreadId << "] " << __VA_ARGS__
// VLOG(1) << "[CoordDir][TID:" << CoordDirThreadId << "] " << __VA_ARGS__
#else
#define COORD_DIR_DEBUG_LOG(...) \
  do {                      \
  } while (0)
#endif

/**
 * CoordSlot: Shared coordination state (64-bit atomic)
 *
 * Objects are hashed by CXL address, so unrelated objects may map to the same
 * slot. The slot centralizes their ownership and version state instead of
 * embedding synchronization metadata in each object.
 *
 * Bit layout:
 * [63 ··················· 12][11 ····· 6][5 ······ 0]
 *     Version Counter       Writer ID   Nested Lock Count
 *
 * - Bits [0-5]:   Additional same-owner acquisition count (0-63)
 * - Bits [6-11]:  Writer ID (0 = no writer, 1-63 = thread ID holding write lock)
 * - Bits [12-63]: Version counter (monotonically increasing, incremented on write unlock)
 *
 * A first write acquisition stores the writer ID with a zero low-bit count.
 * Nested infrastructure operations, including B+Tree updates, count balanced
 * same-owner acquisitions in the low bits. Transaction write-set collisions
 * reuse one ownership without changing this count because the complete write
 * set becomes visible before that ownership is released.
 *
 * Cache Line Alignment (when ENABLE_LAMPORT_FAST):
 * When running on non-cache-coherent CXL memory, each CoordSlot is padded
 * to occupy a full cache line (64 bytes) to avoid false sharing.
 */
struct
#if ENABLE_LAMPORT_FAST
    alignas(kCXLCacheLineSize)
#endif
        CoordSlot {
  // Bit offsets and masks (all masks are unshifted, representing field width)
  static constexpr uint64_t kNestedLockCountOffset = 0;
  static constexpr uint64_t kNestedLockCountMask = 0x3F;  // 6 bits: 0-63 nested acquisitions
  static constexpr uint64_t kWriterIdOffset = 6;
  static constexpr uint64_t kWriterIdMask = 0x3F;  // 6 bits: 0-63 thread IDs
  static constexpr uint64_t kVersionOffset = 12;
  static constexpr uint64_t kVersionMask = 0xFFFFFFFFFFFFFull;  // 52 bits for version (bits 12-63)

  // Atomic word containing all fields
  std::atomic<uint64_t> word{0};

#if ENABLE_LAMPORT_FAST
  // Padding to ensure each CoordSlot occupies a full cache line
  char padding_[kCXLCacheLineSize - sizeof(std::atomic<uint64_t>)];
#endif

  // Extract fields from word
  static inline uint64_t getNestedLockCount(uint64_t w) {
    return (w >> kNestedLockCountOffset) & kNestedLockCountMask;
  }

  static inline uint64_t getWriterId(uint64_t w) {
    return (w >> kWriterIdOffset) & kWriterIdMask;
  }

  static inline uint64_t getVersion(uint64_t w) {
    return (w >> kVersionOffset) & kVersionMask;
  }

  // Construct a new word from individual fields
  static inline uint64_t makeWord(uint64_t version, uint64_t writerId,
                                  uint64_t nestedLockCount) {
    return ((version & kVersionMask) << kVersionOffset) |
           ((writerId & kWriterIdMask) << kWriterIdOffset) |
           ((nestedLockCount & kNestedLockCountMask) << kNestedLockCountOffset);
  }

  // Check if write-locked
  static inline bool isLocked(uint64_t w) {
    return getWriterId(w) != 0;
  }

  static inline bool isLockedByAnother(uint64_t w) {
    uint64_t writer_id = getWriterId(w);
    return writer_id != 0 && writer_id != CoordDirThreadId;
  }
};

#if ENABLE_LAMPORT_FAST
static_assert(sizeof(CoordSlot) == kCXLCacheLineSize,
              "CoordSlot must be exactly one cache line when ENABLE_LAMPORT_FAST");
static_assert(alignof(CoordSlot) == kCXLCacheLineSize,
              "CoordSlot must be cache-line aligned when ENABLE_LAMPORT_FAST");
#endif  // ENABLE_LAMPORT_FAST

// Number of CoordSlots per cache line (used for LamportFast latch indexing)
static constexpr size_t kCoordSlotsPerCacheLine = kCXLCacheLineSize / sizeof(CoordSlot);

/**
 * Convert a Coordination Directory slot index to its LamportFast latch index.
 * Each latch protects one cache line of CoordSlots
 */
inline size_t slotIndexToLatchIndex(size_t slot_index) {
  return slot_index / kCoordSlotsPerCacheLine;
}

/**
 * ShadowSlot: Per-coordination-slot tracking state (process-private)
 *
 * Each ShadowSlot corresponds to one shared CoordSlot and resides in local
 * DRAM. Its tracking entries are positive evidence that an NHCC range was
 * sanitized under the recorded shadow version.
 *
 * Key fields:
 * - meta_word: shadow version, entry count, and exclusive writer bit
 * - tracking_entries: ranges sanitized under the shadow version
 *
 * A Coordination Directory version change discards the old evidence. The next
 * access sanitizes its target range before publishing new evidence.
 */
struct alignas(kCXLCacheLineSize) ShadowSlot {
  // Maximum number of tracked ranges per shadow slot.
  static constexpr int kMaxTrackingEntries = 7;

  // Packed tracking entry: address (48 bits) + size in cache lines (12 bits) + frequency (4 bits)
  // On 64-bit systems, virtual addresses only use 48 bits.
  // Size is stored in units of cache lines (64 bytes), allowing up to 4K cache lines = 256KB per entry.
  // Frequency counter (4 bits) tracks access frequency for LFU eviction (0-15).
  //
  // Bit layout of packed_entry:
  // [63 .... 60][59 .......... 48][47 .................. 0]
  //   Freq (4)   Size (12 bits)        Address (48 bits)
  static constexpr uint64_t kAddressMask = 0x0000FFFFFFFFFFFFull;  // Lower 48 bits
  static constexpr uint64_t kSizeShift = 48;
  static constexpr uint64_t kSizeMask = 0xFFFull;  // 12 bits for size
  static constexpr uint64_t kFreqShift = 60;
  static constexpr uint64_t kFreqMask = 0xFull;  // 4 bits for frequency (0-15)
  static constexpr uint64_t kMaxFreq = 8;
  // meta_word layout (matches CoordSlot version layout)
  // [63 .......... 12][11 ... 6][5 .... 1][0]
  //     Version (52)      Unused   EntryCnt  Writer
  static constexpr uint64_t kWriterBitOffset = 0;
  static constexpr uint64_t kWriterBitMask = 0x1ull;
  static constexpr uint64_t kEntryCountOffset = 1;
  static constexpr uint64_t kEntryCountMask = 0xFull;  // 4 bits (0-15)
  static constexpr uint64_t kVersionOffset = CoordSlot::kVersionOffset;
  static constexpr uint64_t kVersionMask = CoordSlot::kVersionMask;

  static_assert(kMaxTrackingEntries <= kEntryCountMask, "entry_count bits too small");
  static_assert(kEntryCountOffset + 4 <= kVersionOffset, "meta_word layout overlaps version");

  static inline uint64_t get_meta_version(uint64_t meta) {
    return (meta >> kVersionOffset) & kVersionMask;
  }

  static inline uint32_t get_entry_count(uint64_t meta) {
    return static_cast<uint32_t>((meta >> kEntryCountOffset) & kEntryCountMask);
  }

  static inline bool has_writer(uint64_t meta) {
    return (meta & (kWriterBitMask << kWriterBitOffset)) != 0;
  }

  static inline uint64_t make_meta(uint64_t version, uint32_t entry_count, bool has_writer) {
    return ((version & kVersionMask) << kVersionOffset) |
           ((static_cast<uint64_t>(entry_count) & kEntryCountMask) << kEntryCountOffset) |
           (has_writer ? (kWriterBitMask << kWriterBitOffset) : 0);
  }

  // Pack address, size, and frequency into a single 64-bit value
  static inline uint64_t pack_entry(void *addr, size_t size_bytes, uint64_t freq = 0) {
    uint64_t addr_bits = reinterpret_cast<uintptr_t>(addr) & kAddressMask;
    uint64_t size_cachelines =
        (size_bytes + kCXLCacheLineSize - 1) / kCXLCacheLineSize;
    DCHECK(size_cachelines <= kSizeMask);

    return addr_bits | (size_cachelines << kSizeShift) | (freq << kFreqShift);
  }

  // Extract address from packed entry
  static inline void *unpack_address(uint64_t packed) {
    return reinterpret_cast<void *>(packed & kAddressMask);
  }

  // Extract size in bytes from packed entry
  static inline size_t unpack_size(uint64_t packed) {
    uint64_t size_cachelines = (packed >> kSizeShift) & kSizeMask;
    return size_cachelines * kCXLCacheLineSize;
  }

  std::atomic<uint64_t> meta_word{0};  // version + entry_count + writer bit
  std::atomic<uint64_t> tracking_entries[kMaxTrackingEntries];

  static inline void try_increment_frequency(std::atomic<uint64_t> &entry,
                                             uint64_t observed) {
    if ((observed >> kFreqShift) >= kMaxFreq) {
      return;
    }

    uint64_t updated = observed + (1ull << kFreqShift);
    entry.compare_exchange_strong(observed, updated, std::memory_order_relaxed,
                                  std::memory_order_relaxed);
  }

  // Check for positive tracking evidence. Callers validate the shadow version.
  // A hit also updates the approximate replacement-frequency counter.
  bool is_address_tracked(void *addr, uint32_t entry_count) {
    uint64_t addr_bits = reinterpret_cast<uintptr_t>(addr) & kAddressMask;
    for (int i = 0; i < entry_count; i++) {
      uint64_t entry = tracking_entries[i].load(std::memory_order_relaxed);
      if ((entry & kAddressMask) == addr_bits) {
        // Frequency is approximate replacement metadata. A concurrent update
        // may be dropped, but must never overwrite a replaced tracking entry.
        try_increment_frequency(tracking_entries[i], entry);
        return true;
      }
    }
    return false;
  }

  // Add a memory range to track (must be called with writer ownership held)
  // If array is full, uses LFU (Least Frequently Used) eviction
  // Returns true if incremented entry count, false if replaced existing entry
  bool add_tracking_entry_unsafe(void *addr, uint32_t size, uint32_t entry_idx) {
    bool inc_count = true;
    if (entry_idx >= kMaxTrackingEntries) {
      // Array full - find entry with minimum frequency for LFU eviction
      uint64_t addr_bits = reinterpret_cast<uintptr_t>(addr) & kAddressMask;
      uint64_t min_freq = kFreqMask + 1;  // Initialize to max + 1
      inc_count = false;

      for (int i = 0; i < kMaxTrackingEntries; i++) {
        uint64_t entry = tracking_entries[i].load(std::memory_order_relaxed);
        if ((entry & kAddressMask) == addr_bits) {
          // Already tracked - increment frequency and return
          try_increment_frequency(tracking_entries[i], entry);
          return false;
        }

        uint64_t freq = entry >> kFreqShift;
        if (freq < min_freq) {
          min_freq = freq;
          entry_idx = i;
        }
      }

      // Subtract min_freq from all other entries' frequency counters
      // This implements frequency aging to prevent stale high-frequency entries
      for (int i = 0; i < kMaxTrackingEntries; i++) {
        if (i != entry_idx) {
          uint64_t entry = tracking_entries[i].load(std::memory_order_relaxed);
          tracking_entries[i].store(entry - (min_freq << kFreqShift),
                                    std::memory_order_relaxed);
        }
      }
    }

    // Replace the minimum frequency entry with new entry (freq = 0)
    tracking_entries[entry_idx].store(pack_entry(addr, size, 0),
                                      std::memory_order_relaxed);
    return inc_count;
  }
};

static_assert(std::atomic<uint64_t>::is_always_lock_free,
              "ShadowSlot entries require lock-free 64-bit atomics");
static_assert(sizeof(std::atomic<uint64_t>) == sizeof(uint64_t),
              "ShadowSlot atomics must remain one 64-bit word");
static_assert(sizeof(ShadowSlot) == kCXLCacheLineSize,
              "ShadowSlot must remain exactly one cache line");
static_assert(alignof(ShadowSlot) == kCXLCacheLineSize,
              "ShadowSlot must be cache-line aligned");

/**
 * ShadowDir: Process-local cache-coherence evidence
 *
 * ShadowDir maintains one local ShadowSlot for each shared CoordSlot. A
 * tracking entry is positive evidence that its NHCC range was sanitized under
 * the current shadow version; a missing entry only causes conservative
 * re-sanitization.
 *
 * The implementation intentionally uses optimistic reader synchronization
 * instead of a reader-writer lock. Readers first observe an unlocked header,
 * scan tracking entries without modifying the shared ShadowSlot header, and
 * then validate the shadow version they observed. This avoids reader-side RMW
 * operations on a contended cache line.
 *
 * A same-version replacement only forgets evidence for the evicted range; it
 * does not make that range's cached copy stale. A new tracking entry is
 * published only after its range has been sanitized. A remote update advances
 * the corresponding CoordSlot version, which is detected by OCC validation and
 * causes the ShadowSlot evidence to be rebuilt for the new version.
 *
 * ShadowDir resides in process-local DRAM, not shared CXL memory. A tracked
 * range must not be reused until its deletion advances the corresponding
 * CoordSlot version, so stale evidence cannot survive address reuse.
 */
class ShadowDir {
 public:
  explicit ShadowDir(size_t capacity) {
    // Allocate in local process memory (standard new, NOT cxlalloc)
    shadow_slots_ = new ShadowSlot[capacity];
    LOG(INFO) << "ShadowDir initialized with " << capacity
              << " entries in LOCAL PROCESS MEMORY";
  }

  ~ShadowDir() {
    delete[] shadow_slots_;
  }

  // Disable copy and move
  ShadowDir(const ShadowDir &) = delete;
  ShadowDir &operator=(const ShadowDir &) = delete;

  /**
   * Ensure that a range is coherent and record tracking evidence.
   *
   * The hit path scans optimistically and accepts an entry only after shadow
   * version validation. Reset and insertion paths hold the exclusive writer
   * bit while sanitizing the range and publishing tracking entries.
   *
   * @param slot_index Index of the corresponding Coordination Directory slot
   * @param global_version Coordination Directory snapshot for this access
   * @param node_addr Address of the range being accessed
   * @param size Size of the range
   * @return true if tracking was reset for a newer version
   */
  bool ensure_coherent(size_t slot_index, uint64_t global_version, void *node_addr, size_t size) {
    ShadowSlot &shadow_slot = shadow_slots_[slot_index];
    uint64_t global_version_bits = CoordSlot::getVersion(global_version);
    bool tracking_reset = false;

    DCHECK(node_addr != nullptr);
    DCHECK(size > 0);

    while (true) {
      uint64_t meta = shadow_slot.meta_word.load(std::memory_order_acquire);

      // A writer is resetting or installing tracking evidence.
      if (ShadowSlot::has_writer(meta)) {
        continue;
      }

      uint64_t local_version = ShadowSlot::get_meta_version(meta);
      uint32_t entry_count = ShadowSlot::get_entry_count(meta);

      // A newer coordination version invalidates all prior tracking evidence.
      if (local_version < global_version_bits) {
        uint64_t writer_meta = ShadowSlot::make_meta(global_version_bits, 0, true);
        if (!shadow_slot.meta_word.compare_exchange_weak(
                meta, writer_meta, std::memory_order_acquire,
                std::memory_order_relaxed)) {
          continue;
        }
        tracking_reset = true;

        cxl_invalidate_range_before_read(node_addr, size);
        shadow_slot.add_tracking_entry_unsafe(node_addr, size, 0);

        shadow_slot.meta_word.store(
            ShadowSlot::make_meta(global_version_bits, 1, false),
            std::memory_order_release);
        return tracking_reset;
      }

      // Optimistic reader: scan first, then validate the observed version.
      if (shadow_slot.is_address_tracked(node_addr, entry_count)) {
        uint64_t meta_after = shadow_slot.meta_word.load(std::memory_order_relaxed);
        if (ShadowSlot::get_meta_version(meta_after) == local_version) {
          return tracking_reset;
        }
        continue;
      }

      // A miss sanitizes before publishing new positive evidence.
      uint64_t writer_meta = ShadowSlot::make_meta(local_version, entry_count, true);
      if (!shadow_slot.meta_word.compare_exchange_weak(
              meta, writer_meta, std::memory_order_acquire,
              std::memory_order_relaxed)) {
        continue;
      }

      cxl_invalidate_range_before_read(node_addr, size);
      if (shadow_slot.add_tracking_entry_unsafe(node_addr, size, entry_count)) {
        entry_count++;
      }

      shadow_slot.meta_word.store(
          ShadowSlot::make_meta(local_version, entry_count, false),
          std::memory_order_release);
      return tracking_reset;
    }
  }

  /**
   * Advance the shadow version after publishing a local write.
   *
   * The writer already owns the corresponding CoordSlot, so ranges sanitized
   * by this process remain valid. Tracking entries are retained and only their
   * shadow version advances.
   *
   * @param slot_index Index of the corresponding Coordination Directory slot
   * @param new_version Version that will be visible through the CoordSlot
   */
  void advance_shadow_version(size_t slot_index, uint64_t new_version) {
    ShadowSlot &shadow_slot = shadow_slots_[slot_index];
    uint64_t new_version_bits = CoordSlot::getVersion(new_version);

    while (true) {
      uint64_t meta = shadow_slot.meta_word.load(std::memory_order_relaxed);
      if (ShadowSlot::has_writer(meta)) {
        continue;
      }

      uint32_t entry_count = ShadowSlot::get_entry_count(meta);
      uint64_t updated_meta = ShadowSlot::make_meta(new_version_bits, entry_count, false);
      if (!shadow_slot.meta_word.compare_exchange_weak(
              meta, updated_meta, std::memory_order_relaxed,
              std::memory_order_relaxed)) {
        continue;
      }

      return;
    }
  }

  /** Return the current shadow version for a Coordination Directory slot. */
  uint64_t get_local_version(size_t slot_index) const {
    ShadowSlot &shadow_slot = shadow_slots_[slot_index];
    uint64_t meta = shadow_slot.meta_word.load(std::memory_order_relaxed);
    return ShadowSlot::get_meta_version(meta);
  }

 private:
  ShadowSlot *shadow_slots_;  // Allocated in process-local DRAM.
};

extern ShadowDir *shadow_dir;

class CoordDir {
 public:
  // An insert can hold a row lock while rollback needs a tree latch.
  enum class Domain { Data, Index };

  /**
   * Construct a shared Coordination Directory.
   *
   * @param capacity Number of coordination slots
   * @param num_hosts Number of hosts in the system
   */
  explicit CoordDir(size_t capacity, size_t num_hosts)
      : capacity_(capacity), num_hosts_(num_hosts) {
    // CoordSlots are shared through the CXL memory pool.
    void *slots_mem = star::cxl_memory.cxlalloc_malloc_wrapper(
        sizeof(CoordSlot) * capacity_, star::CXLMemory::MISC_ALLOCATION);
    slots_ = static_cast<CoordSlot *>(slots_mem);

    // Initialize all coordination slots to the unlocked version-zero state.
    CoordSlot *raw_slots = slots_.get();
    for (size_t i = 0; i < capacity_; i++) {
      new (&raw_slots[i]) CoordSlot();
    }

#if ENABLE_LAMPORT_FAST
    // Initialize LamportFastLatch for non-cache-coherent CXL
    size_t num_latches = (capacity_ + kCoordSlotsPerCacheLine - 1) / kCoordSlotsPerCacheLine;
    lamport_latch_.init(num_latches, num_hosts_);
    LOG(INFO) << "CoordDir initialized with LamportFast: capacity=" << capacity_
              << ", num_latches=" << num_latches
              << ", num_hosts=" << num_hosts_;
#else   // !ENABLE_LAMPORT_FAST
    LOG(INFO) << "CoordDir initialized (no LamportFast): capacity=" << capacity_
              << ", num_hosts=" << num_hosts_;
#endif  // ENABLE_LAMPORT_FAST
  }

  ~CoordDir() {
    // Memory will be freed by cxlalloc when the CXL memory is cleaned up
    // No explicit delete needed
  }

  // Disable copy and move
  CoordDir(const CoordDir &) = delete;
  CoordDir &operator=(const CoordDir &) = delete;

  // ============================================================================
  // Basic Utility Functions
  // ============================================================================

  size_t capacity() const { return capacity_; }

  CoordSlot *slot_at(size_t index) const {
    CHECK_LT(index, capacity_);
    return slots_.get() + index;
  }

  template <class Visitor>
  void scan_held_slots(uint32_t failed_host, uint32_t workers_per_host, Visitor visit) const {
    const uint32_t first = failed_host * workers_per_host + 1;
    for (size_t index = 0; index < capacity_; ++index) {
      auto word = slots_.get()[index].word.load(std::memory_order_acquire);
      auto writer = CoordSlot::getWriterId(word);
      if (writer >= first && writer < first + workers_per_host) {
        visit(writer - first, index, word);
      }
    }
  }

  // HCC recovery retains the failed writer until this exact snapshot is released.
  bool abort_unlock(size_t index, uint64_t expected) {
    CHECK(CoordSlot::isLocked(expected));
    auto desired = CoordSlot::makeWord(CoordSlot::getVersion(expected), 0, 0);
    return slot_at(index)->word.compare_exchange_strong(expected, desired);
  }

  bool redo_unlock(size_t index, uint64_t expected) {
    CHECK(CoordSlot::isLocked(expected));
    auto desired = CoordSlot::makeWord(CoordSlot::getVersion(expected) + 1, 0, 0);
    return slot_at(index)->word.compare_exchange_strong(expected, desired);
  }

  static inline uint64_t hash_core(uint64_t key) {
    // MurmurHash3 64-bit finalizer
    key ^= key >> 33;
    key *= 0xff51afd7ed558ccdULL;
    key ^= key >> 29;
    key *= 0xc4ceb9fe1a85ec53ULL;
    key ^= key >> 32;
    return key;
  }

  inline CoordSlot *get_slot(void *node_addr, uint64_t &version,
                             Domain domain = Domain::Data) {
    uint64_t offset;
    bool success = CXLMemory::pointer_to_offset(node_addr, &offset);
    CHECK(success) << "Coordination Directory objects must reside in CXL shared memory";

    uint64_t hash = hash_core(offset);
    // Reserve one eighth of this directory for tree nodes. Tiny directories
    // (including single-slot recovery runs) retain the full data range.
    const size_t index_slots = capacity_ / 8;
    const size_t data_slots = capacity_ - index_slots;
    const size_t index = domain == Domain::Index && index_slots
                             ? data_slots + hash % index_slots
                             : hash % data_slots;
    CoordSlot *slot = &slots_.get()[index];

    // Invalidate cache before reading from CXL shared memory
    cxl_invalidate_before_read(slot);

    // Load version
    version = slot->word.load(std::memory_order_relaxed);

    return slot;
  }

  inline size_t get_slot_index(CoordSlot *slot) const {
    CoordSlot *base = slots_.get();
    return slot - base;
  }

  // ============================================================================
  // Core Validation Function
  // ============================================================================

  inline bool isValid(uint64_t startRead, uint64_t currentVersion) {
    // Extract version, writerId from start and current snapshots
    uint64_t startVersionBits = CoordSlot::getVersion(startRead);
    uint64_t startWriterId = CoordSlot::getWriterId(startRead);
    uint64_t currentVersionBits = CoordSlot::getVersion(currentVersion);
    uint64_t currentWriterId = CoordSlot::getWriterId(currentVersion);

    // Validation succeeds if any of these conditions is true:
    // 1. Version and writerId unchanged (standard case)
    // 2. Snapshot observed unlocked, now owned by this thread at the same version
    // 3. Snapshot observed this thread's ownership, now released at version+1
    return (startVersionBits == currentVersionBits && startWriterId == currentWriterId) ||
           (startVersionBits == currentVersionBits && currentWriterId == CoordDirThreadId) ||
           (currentVersionBits == startVersionBits + 1 && startWriterId == CoordDirThreadId);
  }

  // ============================================================================
  // Optimistic Read Operations
  // ============================================================================

  /**
   * Read a Coordination Directory snapshot and ensure local cache freshness.
   *
   * This path does not acquire reader ownership. The caller later validates
   * the returned snapshot with validateVersionOrRestart().
   */
  inline uint64_t readVersionOrRestart(void *node_addr, bool &needRestart, size_t size,
                                       Domain domain = Domain::Data, uint64_t wait_ns = 0) {
    uint64_t version;
    CoordSlot *slot = get_slot(node_addr, version, domain);

    if (wait_ns && CoordSlot::isLockedByAnother(version)) {
      const auto deadline = Time::now() + wait_ns;
      do {
        _mm_pause();
        // Repeat the NHCC invalidation before sampling the slot again.
        slot = get_slot(node_addr, version, domain);
      } while (CoordSlot::isLockedByAnother(version) && Time::now() < deadline);
    }
    if (CoordSlot::isLockedByAnother(version)) {
      COORD_DIR_DEBUG_LOG("readVersionOrRestart RESTART: node=" << node_addr
                                                        << ", version=" << CoordSlot::getVersion(version)
                                                        << ", writerId=" << CoordSlot::getWriterId(version)
                                                        << " (locked by other thread)");
      needRestart = true;
      return version;
    }

    // Validate or establish Shadow Directory evidence before accessing the range.
    if (size > 0) {
      size_t slot_index = get_slot_index(slot);
      shadow_dir->ensure_coherent(slot_index, version, node_addr, size);
    }

    return version;
  }

  /** Validate that an optimistic Coordination Directory snapshot is still current. */
  inline void validateVersionOrRestart(void *node_addr, uint64_t startRead, bool &needRestart,
                                       Domain domain = Domain::Data) {
    uint64_t currentVersion;
    get_slot(node_addr, currentVersion, domain);

    needRestart = !isValid(startRead, currentVersion);

    if (needRestart) {
      COORD_DIR_DEBUG_LOG("validateVersionOrRestart RESTART: node=" << node_addr
                                                          << ", startVersion=" << CoordSlot::getVersion(startRead)
                                                          << ", startWriterId=" << CoordSlot::getWriterId(startRead)
                                                          << ", currentVersion=" << CoordSlot::getVersion(currentVersion)
                                                          << ", currentWriterId=" << CoordSlot::getWriterId(currentVersion));
    }
  }

  // ============================================================================
  // Write Lock Operations
  // ============================================================================

#if ENABLE_LAMPORT_FAST
  /**
   * Upgrade to write lock using LamportFast for cache-line protection
   *
   * This version uses LamportFast to protect the critical section when
   * accessing non-cache-coherent CXL shared memory.
   *
   * Flow:
   * 1. Try to acquire LamportFast latch (protects the cache line)
   * 2. If the latch is acquired, validate and update the CoordSlot
   * 3. Release the latch after publishing the CoordSlot update
   *
   * @param node_addr Node address to lock
   * @param version Version snapshot (input/output)
   * @param needRestart Output flag, set to true if validation fails or lock unavailable
   * @param size Size of memory region for coherence tracking
   * @param count_nested_acquisition Whether a same-owner acquisition increments the nested count
   * @param owns_writer Optional output, true only when this call installs writer ownership
   */
  inline void upgradeToWriteLockOrRestart(void *node_addr, uint64_t &version,
                                          bool &needRestart, size_t size,
                                          bool count_nested_acquisition = true,
                                          bool *owns_writer = nullptr,
                                          Domain domain = Domain::Data) {
    if (owns_writer != nullptr) {
      *owns_writer = false;
    }
    uint64_t currentVersion;
    CoordSlot *slot = get_slot(node_addr, currentVersion, domain);
    size_t slot_index = get_slot_index(slot);
    size_t latch_idx = slotIndexToLatchIndex(slot_index);

    // First, check version validity without latch (read-only, safe)
    DCHECK(CoordSlot::isLocked(currentVersion) ||
           CoordSlot::getNestedLockCount(currentVersion) == 0);
    if ((version != INVALID_VERSION && !isValid(version, currentVersion)) ||
        CoordSlot::isLockedByAnother(currentVersion)) {
      COORD_DIR_DEBUG_LOG("upgradeToWriteLockOrRestart RESTART (validation failed): node=" << node_addr
                                                                                      << ", startVersion=" << CoordSlot::getVersion(version)
                                                                                      << ", currentVersion=" << CoordSlot::getVersion(currentVersion)
                                                                                      << ", currentWriterId=" << CoordSlot::getWriterId(currentVersion));
      needRestart = true;
      return;
    }

    // Try to acquire LamportFast latch
    auto latch_result = lamport_latch_.tryLock(latch_idx);
    if (latch_result != LamportFastLatch::LockResult::kSuccess) {
      // Failed to acquire latch - another thread/host is competing
      needRestart = true;
      return;
    }

    // Latch acquired - now we have exclusive access to this cache line
    // Re-read version inside critical section
    cxl_invalidate_before_read(slot);
    currentVersion = slot->word.load(std::memory_order_relaxed);

    // Re-validate after acquiring the latch.
    DCHECK(CoordSlot::isLocked(currentVersion) ||
           CoordSlot::getNestedLockCount(currentVersion) == 0);
    if ((version != INVALID_VERSION && !isValid(version, currentVersion)) ||
        CoordSlot::isLockedByAnother(currentVersion)) {
      lamport_latch_.unlock(latch_idx);
      needRestart = true;
      return;
    }

    // Infrastructure locks count same-owner nesting. Transaction write-set
    // collisions reuse the existing ownership and release it only once.
    if (CoordSlot::getWriterId(currentVersion) == CoordDirThreadId) {
      if (count_nested_acquisition) {
        uint64_t nested_count = CoordSlot::getNestedLockCount(currentVersion);
        CHECK_LT(nested_count, CoordSlot::kNestedLockCountMask)
            << "CoordSlot nested lock count overflow";
        version = CoordSlot::makeWord(CoordSlot::getVersion(currentVersion),
                                      CoordDirThreadId, nested_count + 1);
        slot->word.store(version, std::memory_order_relaxed);
      } else {
        version = currentVersion;
      }
      lamport_latch_.unlock(latch_idx);
      return;
    }

    // Acquire the write lock
    uint64_t newVersion = CoordSlot::makeWord(CoordSlot::getVersion(currentVersion), CoordDirThreadId, 0);
    slot->word.store(newVersion, std::memory_order_relaxed);
    if (owns_writer != nullptr) {
      *owns_writer = true;
    }
    // Publish first ownership before releasing the Lamport latch. Otherwise a
    // later owner could acquire the latch while still observing the prior
    // unlocked CoordSlot.
    cxl_flush_after_write(slot, true);

    // Release the latch after publishing the CoordSlot update.
    lamport_latch_.unlock(latch_idx);

    version = newVersion;

    // Check cache coherence and register access after acquiring write lock
    if (size > 0) {
      shadow_dir->ensure_coherent(slot_index, version, node_addr, size);
    }
  }

#else  // !ENABLE_LAMPORT_FAST

  /** Acquire CoordSlot writer ownership with CAS in HCC mode. */
  inline void upgradeToWriteLockOrRestart(void *node_addr, uint64_t &version,
                                          bool &needRestart, size_t size,
                                          bool count_nested_acquisition = true,
                                          bool *owns_writer = nullptr,
                                          Domain domain = Domain::Data) {
    if (owns_writer != nullptr) {
      *owns_writer = false;
    }
    uint64_t currentVersion;
    CoordSlot *slot = get_slot(node_addr, currentVersion, domain);

    while (true) {
      DCHECK(CoordSlot::isLocked(currentVersion) ||
             CoordSlot::getNestedLockCount(currentVersion) == 0);
      if ((version != INVALID_VERSION && !isValid(version, currentVersion)) ||
          CoordSlot::isLockedByAnother(currentVersion)) {
        COORD_DIR_DEBUG_LOG("upgradeToWriteLockOrRestart RESTART (validation failed): node=" << node_addr
                                                                                        << ", startVersion=" << CoordSlot::getVersion(version)
                                                                                        << ", currentVersion=" << CoordSlot::getVersion(currentVersion)
                                                                                        << ", currentWriterId=" << CoordSlot::getWriterId(currentVersion));
        needRestart = true;
        return;
      }

      // Infrastructure locks count same-owner nesting. Transaction write-set
      // collisions reuse the existing ownership and release it only once.
      if (CoordSlot::getWriterId(currentVersion) == CoordDirThreadId) {
        if (count_nested_acquisition) {
          uint64_t nested_count = CoordSlot::getNestedLockCount(currentVersion);
          CHECK_LT(nested_count, CoordSlot::kNestedLockCountMask)
              << "CoordSlot nested lock count overflow";
          version = CoordSlot::makeWord(CoordSlot::getVersion(currentVersion),
                                        CoordDirThreadId, nested_count + 1);
          slot->word.store(version, std::memory_order_relaxed);
        } else {
          version = currentVersion;
        }
        return;
      }

      // Try to acquire write lock via CAS (first time for this thread)
      uint64_t newVersion = CoordSlot::makeWord(CoordSlot::getVersion(currentVersion), CoordDirThreadId, 0);
      if (slot->word.compare_exchange_strong(currentVersion, newVersion,
                                             std::memory_order_acquire,
                                             std::memory_order_relaxed)) {
        version = newVersion;
        if (owns_writer != nullptr) {
          *owns_writer = true;
        }

        // Automatically check cache coherence and register access after acquiring write lock
        if (size > 0) {
          size_t slot_index = get_slot_index(slot);
          shadow_dir->ensure_coherent(slot_index, version, node_addr, size);
        }

        return;
      }
      // CAS failed, currentVersion is updated with current value, retry
    }
  }

#endif  // ENABLE_LAMPORT_FAST

  /**
   * Acquire transaction writer ownership without counting same-owner
   * write-set collisions. Returns true only for the acquisition responsible
   * for releasing the slot at the end of the transaction.
   */
  inline bool txnUpgradeToWriteLockOrRestart(void *node_addr, uint64_t &version,
                                             bool &needRestart, size_t size) {
    bool owns_writer = false;
    upgradeToWriteLockOrRestart(node_addr, version, needRestart, size,
                                false, &owns_writer);
    return owns_writer;
  }

  /**
   * Release one writer acquisition and return the resulting slot snapshot.
   *
   * A nonzero additional-acquisition count is consumed first. The final
   * release clears writer ownership, advances the coordination version, and
   * advances this process's shadow version for the slot. When requested, the
   * protected NHCC range is written back before either release operation.
   */
  inline void writeUnlockAndGetVersion(void *node_addr, uint64_t &version,
                                       size_t writeback_size = 0,
                                       Domain domain = Domain::Data) {
    if (writeback_size > 0) {
      cxl_writeback_range_no_fence(node_addr, writeback_size);
#if !ENABLE_LAMPORT_FAST
      // In HCC mode get_slot() does not execute a cache-maintenance fence.
      // The index node is still in NHCC memory, so complete its writeback
      // before publishing a coherent Coordination Directory update.
      _mm_sfence();
#endif
    }

    CoordSlot *slot = get_slot(node_addr, version, domain);
    DCHECK_EQ(CoordSlot::getWriterId(version), CoordDirThreadId);

    uint64_t nested_count = CoordSlot::getNestedLockCount(version);
    if (nested_count > 0) {
      // Consume one additional same-owner acquisition.
      version = CoordSlot::makeWord(CoordSlot::getVersion(version),
                                    CoordDirThreadId, nested_count - 1);
      slot->word.store(version, std::memory_order_relaxed);
    } else {
      // The final release publishes data modifications before clearing ownership.
      version = CoordSlot::makeWord(CoordSlot::getVersion(version) + 1, 0, 0);
      // Preserve this process's tracking evidence under the newly published version.
      size_t slot_index = get_slot_index(slot);
      shadow_dir->advance_shadow_version(slot_index, version);
      slot->word.store(version, std::memory_order_release);
      // Protected bytes must be published before this release. Delayed slot
      // visibility preserves the older locked state and only causes retries.
      cxl_flush_after_write(slot, false);
    }
  }

  /** Acquire writer ownership without an earlier optimistic snapshot. */
  inline void writeLockOrRestart(void *node_addr, uint64_t &version, bool &needRestart,
                                 size_t size = 0, Domain domain = Domain::Data) {
    version = INVALID_VERSION;
    upgradeToWriteLockOrRestart(node_addr, version, needRestart, size, true, nullptr, domain);
  }

  inline void writeUnlock(void *node_addr) {
    uint64_t version;
    writeUnlockAndGetVersion(node_addr, version);
  }

  inline void writeUnlockAbort(void *node_addr) {
    uint64_t version;
    CoordSlot *slot = get_slot(node_addr, version);
    DCHECK_EQ(CoordSlot::getWriterId(version), CoordDirThreadId);

    uint64_t nested_count = CoordSlot::getNestedLockCount(version);
    if (nested_count > 0) {
      // Consume one additional same-owner acquisition.
      version = CoordSlot::makeWord(CoordSlot::getVersion(version),
                                    CoordDirThreadId, nested_count - 1);
      slot->word.store(version, std::memory_order_relaxed);
    } else {
      // Final abort release preserves the version while clearing ownership.
      version = CoordSlot::makeWord(CoordSlot::getVersion(version), 0, 0);
      slot->word.store(version, std::memory_order_release);
      // Delayed visibility preserves the older locked state, so competitors
      // retry until this writeback becomes visible.
      cxl_flush_after_write(slot, false);
    }
  }

  /**
   * Verify that every Coordination Directory slot is released.
   *
   * This function checks that all slots have:
   * - writer_id == 0 (no write lock held)
   * - nested_lock_count == 0 (no additional acquisitions)
   *
   * It is called after CXL memory initialization to verify a clean state.
   *
   * @return true if all slots are released, false otherwise
   */
  inline bool verifyAllSlotsReleased() {
    CoordSlot *raw_slots = slots_.get();
    size_t locked_count = 0;

    for (size_t i = 0; i < capacity_; i++) {
      uint64_t word = raw_slots[i].word.load(std::memory_order_relaxed);
      uint64_t writer_id = CoordSlot::getWriterId(word);
      uint64_t nested_lock_count = CoordSlot::getNestedLockCount(word);

      if (writer_id != 0 || nested_lock_count != 0) {
        locked_count++;
        LOG(ERROR) << "Coordination Directory slot " << i << " is not released: "
                   << "writer_id=" << writer_id
                   << ", nested_lock_count=" << nested_lock_count
                   << ", version=" << CoordSlot::getVersion(word);
      }
    }

    if (locked_count > 0) {
      LOG(ERROR) << "Coordination Directory verification FAILED: " << locked_count
                 << " out of " << capacity_ << " slots are active!";
      return false;
    } else {
      LOG(INFO) << "Coordination Directory verification PASSED: All " << capacity_
                << " entries are released.";
      return true;
    }
  }

 private:
  size_t capacity_;
  size_t num_hosts_;
  boost::interprocess::offset_ptr<CoordSlot> slots_;
#if ENABLE_LAMPORT_FAST
  LamportFastLatch lamport_latch_;  // Embedded member, not pointer
#endif
};

// Shared Coordination Directory instance initialized by Host.
extern CoordDir *global_coord_dir;

}  // namespace star

//
// Epoch-based memory reclamation across a CXL pod
//

#pragma once

#include <glog/logging.h>

#include <algorithm>
#include <cstdint>
#include <deque>
#include <vector>

#include "common/CXLCacheOps.h"
#include "common/CXLMemory.h"

namespace star {

class CXL_EBR {
 public:
  static constexpr uint64_t max_ebr_retiring_memory = 1 * 1024 * 1024;  // 1MB

  static constexpr uint64_t max_host_num = 8;
  static constexpr uint64_t max_thread_num = 8;

  // try to advance global epoch when we have more than this number of garbage
  static constexpr uint64_t epoch_advance_threshold = 100;

  struct retired_object {
    retired_object(void *ptr, uint64_t size, uint64_t category)
        : ptr(ptr), size(size), category(category) {}

    void *ptr;
    uint64_t size;
    uint64_t category;
  };

  struct RetiredBatch {
    uint64_t epoch;
    std::vector<retired_object> objects;
  };

  struct EBRMetaLocal {
    uint64_t host_id;
    uint64_t thread_id;
    bool is_initialized = false;
    std::deque<RetiredBatch> retired;
    uint64_t pending = 0;
    uint64_t polls = 0;

    Percentile<uint64_t> garbage_size;
    uint64_t max_garbage_size = 0;
  };

  // Each worker writes back only its own line, even on non-coherent hosts.
  struct alignas(64) EBRMetaCXL {
    std::atomic<uint64_t> local_epoch{0};
  };
  static_assert(sizeof(EBRMetaCXL) == 64);

  CXL_EBR(uint64_t host_num, uint64_t thread_num)
      : host_num(host_num), thread_num(thread_num) {
    CHECK_LE(host_num, max_host_num);
    CHECK_LE(thread_num, max_thread_num);
  }

  void thread_init_ebr_meta(uint64_t host_id, uint64_t thread_id) {
    CHECK_LT(host_id, host_num);
    CHECK_LT(thread_id, thread_num);
    auto &local = get_local_ebr_meta();
    local.host_id = host_id;
    local.thread_id = thread_id;
    local.is_initialized = true;
    LOG(INFO) << "init local EBR metadata, host_id = " << host_id << " thread_id = " << thread_id;
  }

  void add_retired_object(void *ptr, uint64_t size, uint64_t category) {
    auto &local = get_local_ebr_meta();
    // Another worker may have advanced the epoch since we entered.
    const auto epoch = read_global_epoch();
    if (local.retired.empty() || local.retired.back().epoch != epoch) {
      local.retired.push_back({epoch, {}});
    }
    local.retired.back().objects.emplace_back(ptr, size, category);
    ++local.pending;
  }

  bool is_thread_initialized() { return get_local_ebr_meta().is_initialized; }

  void enter_critical_section() {
    auto &local = get_local_ebr_meta();
#if ENABLE_LAMPORT_FAST
    // Poll in batches. A single publisher avoids cross-host CAS on NHCC memory.
    if (++local.polls < epoch_advance_threshold) {
      return;
    }
    local.polls = 0;
    const bool advance = local.host_id == 0 && local.thread_id == 0;
#else
    const bool advance = local.pending >= epoch_advance_threshold;
#endif
    auto &slot = cxl_ebr_meta_vec[local.host_id][local.thread_id];
    const auto announced = slot.local_epoch.load(std::memory_order_relaxed);
    auto epoch = read_global_epoch();
    if (advance && announced == epoch && all_announced(epoch)) {
      if (global_epoch.compare_exchange_strong(epoch, epoch + 1, std::memory_order_acq_rel)) {
        ++epoch;
#if ENABLE_LAMPORT_FAST
        cxl_writeback_range(&global_epoch, sizeof(global_epoch));
#endif
      }
    }
    if (announced == epoch) {
      return;
    }
    slot.local_epoch.store(epoch, std::memory_order_release);
#if ENABLE_LAMPORT_FAST
    cxl_writeback_range(&slot, sizeof(slot));
#endif
    while (!local.retired.empty() && epoch >= local.retired.front().epoch + 2) {
      auto &batch = local.retired.front();
      uint64_t gc_size = 0;
      for (const auto &object : batch.objects) {
        cxlalloc_free(object.ptr);
        gc_size += object.size;
      }
      local.pending -= batch.objects.size();
      local.garbage_size.add(gc_size);
      local.max_garbage_size = std::max(local.max_garbage_size, gc_size);
      local.retired.pop_front();
    }
  }

  void leave_critical_section() {
    CHECK(0);  // not used
  }

  void print_statistics() {
    EBRMetaLocal &local_ebr_meta = get_local_ebr_meta();

    LOG(INFO) << "EBR Statistics for worker " << local_ebr_meta.thread_id
              << ": GC size 100% = " << local_ebr_meta.garbage_size.nth(100)
              << " 99% = " << local_ebr_meta.garbage_size.nth(99)
              << " 50% = " << local_ebr_meta.garbage_size.nth(50)
              << " avg = " << local_ebr_meta.garbage_size.avg()
              << " max = " << local_ebr_meta.max_garbage_size;
  }

 private:
  uint64_t read_global_epoch() {
#if ENABLE_LAMPORT_FAST
    cxl_invalidate_range_before_read(&global_epoch, sizeof(global_epoch));
#endif
    return global_epoch.load(std::memory_order_acquire);
  }

  bool all_announced(uint64_t epoch) {
    for (uint64_t i = 0; i < host_num; ++i) {
#if ENABLE_LAMPORT_FAST
      cxl_invalidate_range_before_read(cxl_ebr_meta_vec[i], thread_num * sizeof(EBRMetaCXL));
#endif
      for (uint64_t j = 0; j < thread_num; ++j) {
        if (cxl_ebr_meta_vec[i][j].local_epoch.load(std::memory_order_acquire) < epoch) {
          return false;
        }
      }
    }
    return true;
  }

  static EBRMetaLocal &get_local_ebr_meta() {
    static thread_local EBRMetaLocal local_ebr_meta;
    return local_ebr_meta;
  }

  uint64_t host_num{0};
  uint64_t thread_num{0};

  std::atomic<uint64_t> global_epoch{0};

  EBRMetaCXL cxl_ebr_meta_vec[max_host_num][max_thread_num];
};

extern CXL_EBR *global_ebr_meta;

}  // namespace star

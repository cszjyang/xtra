//
// Created by Yibo Huang on 8/8/24.
//

#pragma once

#include <glog/logging.h>

#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <charconv>
#include <cstdlib>
#include <string_view>

#include "core/Context.h"
#include "cxlalloc.h"

namespace star {

class CXLMemory {
 public:
  // statistics
  enum {
    TOTAL_USAGE,
    TOTAL_HW_CC_USAGE,
    INDEX_USAGE,
    METADATA_USAGE,
    DATA_USAGE,
    TRANSPORT_USAGE,
    MISC_USAGE,
    INDEX_ALLOCATION,
    METADATA_ALLOCATION,
    DATA_ALLOCATION,
    TRANSPORT_ALLOCATION,
    MISC_ALLOCATION,
    INDEX_FREE,
    METADATA_FREE,
    DATA_FREE,
    TRANSPORT_FREE,
    MISC_FREE
  };

  static constexpr uint64_t default_cxl_mem_size = (((1024 * 1024 * 1024) + 64 * 1024) * (uint64_t)63);
  // static constexpr uint64_t default_cxl_mem_size = 1024 * 1024 * 1024 * (uint64_t)32;

  static constexpr uint64_t cxl_transport_root_index = 0;
  static constexpr uint64_t cxl_data_migration_root_index = 1;
  static constexpr uint64_t cxl_lru_trackers_root_index = 2;
  static constexpr uint64_t cxl_global_logger_root_index = 3;
  static constexpr uint64_t cxl_global_ebr_meta_root_index = 4;
  static constexpr uint64_t cxl_host_recovery_root_index = 5;
  static constexpr uint64_t cxl_global_coord_dir_root_index = 6;

  void init(Context context) { this->context = context; }

  void init_cxlalloc_for_given_thread(uint64_t threads_num_per_host, uint64_t thread_id,
                                      uint64_t hosts_num, uint64_t host_id) {
    const char *backend = std::getenv("CXL_BACKEND");
    uint64_t size = default_cxl_mem_size;
    if (const char *setting = std::getenv("CXL_MEM_SIZE")) {
      auto end = setting + strlen(setting);
      auto parsed = std::from_chars(setting, end, size);
      CHECK(parsed.ec == std::errc{} && parsed.ptr == end && size >= sizeof(SharedPool) &&
            size <= INT64_MAX) << "Invalid CXL_MEM_SIZE in bytes";
    }
    if (backend && std::string_view(backend) == "shm") {
      // The bundled cxlalloc archive omits its optional shared-memory driver.
      // Local tests use a single POSIX object with the same root/offset model.
      if (!pool_) {
        map_shared_pool(size, host_id == 0 && thread_id == 0, thread_id == 0);
      }
    } else {
      CHECK(!backend || std::string_view(backend) == "ivshmem") << "Unknown CXL_BACKEND";
      cxlalloc_init_backend("ivshmem");
      cxlalloc_init("SS", size, thread_id + threads_num_per_host * host_id,
                    threads_num_per_host * hosts_num, host_id, hosts_num);
    }
    LOG(INFO) << (pool_ ? "POSIX shared memory" : "cxlalloc") << " initialized for thread "
              << thread_id
              << " (global ID = " << thread_id + threads_num_per_host * host_id << ") on host "
              << host_id;
  }

  // backward compatibility
  void *cxlalloc_malloc_wrapper(uint64_t size, int category, uint64_t metadata_size,
                                uint64_t data_size) {
    CHECK(context.protocol == "SundialPasha");
    // collect statistics
    switch (category) {
      case INDEX_ALLOCATION:
        size_total_hw_cc_usage.fetch_add(size);
        size_index_usage.fetch_add(size);
        break;
      case DATA_ALLOCATION:
        size_total_hw_cc_usage.fetch_add(metadata_size);
        size_metadata_usage.fetch_add(metadata_size);
        size_data_usage.fetch_add(data_size);
        break;
      case TRANSPORT_ALLOCATION:
        size_transport_usage.fetch_add(size);
        break;
      case MISC_ALLOCATION:
        size_total_hw_cc_usage.fetch_add(size);
        size_misc_usage.fetch_add(size);
        break;
      default:
        CHECK(0);
    }

    return allocate(size);
  }

  void cxlalloc_free_wrapper(void *ptr, uint64_t size, int category, uint64_t metadata_size,
                             uint64_t data_size) {
    CHECK(context.protocol == "SundialPasha");
    // collect statistics
    switch (category) {
      case INDEX_FREE:
        size_total_hw_cc_usage.fetch_sub(size);
        size_index_usage.fetch_sub(size);
        break;
      case DATA_FREE:
        size_total_hw_cc_usage.fetch_sub(metadata_size);
        size_metadata_usage.fetch_sub(metadata_size);
        size_data_usage.fetch_sub(data_size);
        break;
      case TRANSPORT_FREE:
        size_transport_usage.fetch_sub(size);
        break;
      case MISC_FREE:
        size_total_hw_cc_usage.fetch_sub(size);
        size_misc_usage.fetch_sub(size);
        break;
      default:
        CHECK(0);
    }
  }

  // new APIs
  void *cxlalloc_malloc_wrapper(uint64_t size, int category) {
    // collect statistics
    switch (category) {
      case INDEX_ALLOCATION:
        if (context.protocol != "XTRA") {
          size_total_hw_cc_usage.fetch_add(size);
        }
        size_index_usage.fetch_add(size);
        break;
      case METADATA_ALLOCATION:
        if (context.protocol != "XTRA") {
          if (context.migration_policy == "LRU") {
            size_total_hw_cc_usage.fetch_add(size + 24);
          } else {
            size_total_hw_cc_usage.fetch_add(size);
          }
        }
        size_metadata_usage.fetch_add(size);
        break;
      case DATA_ALLOCATION:
        if (context.enable_scc == false) {
          size_total_hw_cc_usage.fetch_add(size);
        }
        size_data_usage.fetch_add(size);
        break;
      case TRANSPORT_ALLOCATION:
        size_transport_usage.fetch_add(size);
        break;
      case MISC_ALLOCATION:
        size_total_hw_cc_usage.fetch_add(size);
        size_misc_usage.fetch_add(size);
        break;
      default:
        CHECK(0);
    }

    return allocate(size);
  }

  void cxlalloc_free_wrapper(void *ptr, uint64_t size, int category) {
    // collect statistics
    switch (category) {
      case INDEX_FREE:
        if (context.protocol != "XTRA") {
          size_total_hw_cc_usage.fetch_sub(size);
        }
        size_index_usage.fetch_sub(size);
        break;
      case METADATA_FREE:
        if (context.protocol != "XTRA") {
          if (context.migration_policy == "LRU") {
            size_total_hw_cc_usage.fetch_sub(size + 24);
          } else {
            size_total_hw_cc_usage.fetch_sub(size);
          }
        }
        size_metadata_usage.fetch_sub(size);
        break;
      case DATA_FREE:
        if (context.enable_scc == false) {
          size_total_hw_cc_usage.fetch_sub(size);
        }
        size_data_usage.fetch_sub(size);
        break;
      case TRANSPORT_FREE:
        size_transport_usage.fetch_sub(size);
        break;
      case MISC_FREE:
        size_total_hw_cc_usage.fetch_sub(size);
        size_misc_usage.fetch_sub(size);
        break;
      default:
        CHECK(0);
    }
  }

  static bool uses_shared_pool() { return pool_ != nullptr; }

  static bool pointer_to_offset(const void *ptr, uint64_t *offset) {
    if (!pool_) {
      return cxlalloc_pointer_to_offset(ptr, offset);
    }
    *offset = reinterpret_cast<uintptr_t>(ptr) - reinterpret_cast<uintptr_t>(pool_);
    return *offset >= sizeof(SharedPool) && *offset < pool_size_;
  }

  static void *offset_to_pointer(uint64_t offset) {
    if (!pool_) {
      return cxlalloc_offset_to_pointer(offset);
    }
    CHECK_GE(offset, sizeof(SharedPool));
    CHECK_LT(offset, pool_size_);
    return reinterpret_cast<char *>(pool_) + offset;
  }

  static void *get_root(uint64_t index) {
    if (!pool_) {
      return cxlalloc_get_root(index);
    }
    CHECK_LE(index, cxl_global_coord_dir_root_index);
    auto offset = pool_->roots[index].load(std::memory_order_acquire);
    return offset ? offset_to_pointer(offset) : nullptr;
  }

  static void commit_shared_data_initialization(uint64_t root_index, void *shared_data) {
    if (!pool_) {
      cxlalloc_set_root(root_index, shared_data);
      return;
    }
    uint64_t offset;
    CHECK_LE(root_index, cxl_global_coord_dir_root_index);
    CHECK(pointer_to_offset(shared_data, &offset));
    pool_->roots[root_index].store(offset, std::memory_order_release);
  }

  static void wait_and_retrieve_cxl_shared_data(uint64_t root_index, void **shared_data) {
    void *addr = NULL;
    while (true) {
      addr = get_root(root_index);
      if (addr)
        break;
    }

    *shared_data = addr;
  }

  uint64_t get_stats(int category) {
    switch (category) {
      case INDEX_USAGE:
        return size_index_usage;
      case METADATA_USAGE:
        return size_metadata_usage;
      case DATA_USAGE:
        return size_data_usage;
      case TRANSPORT_USAGE:
        return size_transport_usage;
      case MISC_USAGE:
        return size_misc_usage;
      case TOTAL_HW_CC_USAGE:
        return size_total_hw_cc_usage;
      case TOTAL_USAGE:
        return size_index_usage + size_metadata_usage + size_data_usage + size_transport_usage +
               size_misc_usage;  // does not need to be consistent
      default:
        CHECK(0);
    }
  }

  void print_stats() {
    LOG(INFO) << "local CXL memory usage:"
              << " size_index_usage: " << get_stats(INDEX_USAGE) / (1024 * 1024) << " MB"
              << " size_metadata_usage: " << get_stats(METADATA_USAGE) / (1024 * 1024) << " MB"
              << " size_data_usage: " << get_stats(DATA_USAGE) / (1024 * 1024) << " MB"
              << " size_transport_usage: " << get_stats(TRANSPORT_USAGE) / (1024 * 1024) << " MB"
              << " size_misc_usage: " << get_stats(MISC_USAGE) / (1024 * 1024) << " MB"
              << " total_size_hw_cc_usage: " << get_stats(TOTAL_HW_CC_USAGE) / (1024 * 1024) << " MB"
              << " total_usage: " << get_stats(TOTAL_USAGE) / (1024 * 1024) << " MB";
  }

 private:
  // The local pool is used for static tables. Its lifetime is one benchmark run.
  struct alignas(64) SharedPool {
    std::atomic<uint64_t> next{0};
    std::atomic<uint64_t> roots[cxl_global_coord_dir_root_index + 1]{};
  };
  static inline SharedPool *pool_ = nullptr;
  static inline uint64_t pool_size_ = 0;

  static void map_shared_pool(uint64_t size, bool create, bool wait_for_host) {
    const char *name = std::getenv("CXL_SHM_NAME");
    auto default_name = "/xtra-" + std::to_string(getuid());
    if (!name) {
      name = default_name.c_str();
    }
    int fd;
    do {
      fd = shm_open(name, O_RDWR | (create ? O_CREAT | O_EXCL : 0), 0600);
      if (fd >= 0 || create || !wait_for_host || errno != ENOENT) {
        break;
      }
      usleep(1000);
    } while (true);
    PCHECK(fd >= 0) << name;
    if (create) {
      PCHECK(ftruncate(fd, size) == 0);
    } else {
      struct stat info;
      do {
        PCHECK(fstat(fd, &info) == 0);
      } while (info.st_size == 0);
      CHECK_EQ(static_cast<uint64_t>(info.st_size), size);
    }
    void *base = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    PCHECK(base != MAP_FAILED);
    close(fd);
    pool_ = static_cast<SharedPool *>(base);
    pool_size_ = size;
    if (create) {
      new (pool_) SharedPool();
      pool_->next.store(sizeof(SharedPool), std::memory_order_release);
    } else {
      while (!pool_->next.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
    }
  }

  static void *allocate(uint64_t size) {
    if (!pool_) {
      return cxlalloc_malloc(size);
    }
    CHECK_LE(size, pool_size_);
    auto offset = pool_->next.fetch_add((size + 63) & ~uint64_t(63), std::memory_order_relaxed);
    CHECK_LE(offset, pool_size_ - size) << "Increase CXL_MEM_SIZE";
    return reinterpret_cast<char *>(pool_) + offset;
  }

  Context context;

  std::atomic<uint64_t> size_index_usage{0};
  std::atomic<uint64_t> size_metadata_usage{0};
  std::atomic<uint64_t> size_data_usage{0};
  std::atomic<uint64_t> size_transport_usage{0};
  std::atomic<uint64_t> size_misc_usage{0};

  std::atomic<uint64_t> size_total_hw_cc_usage{0};
};

extern CXLMemory cxl_memory;

}  // namespace star

#pragma once

#include <immintrin.h>

#include <cstddef>
#include <cstdint>

namespace star {

inline constexpr std::size_t kCXLCacheLineSize = 64;

/**
 * Write back a range without ordering its completion.
 *
 * This operation is unconditional because some CXL ranges remain NHCC in both
 * XTRA build modes. The caller must order these writebacks before publishing
 * dependent metadata.
 */
inline void cxl_writeback_range_no_fence(const void *addr, std::size_t size) {
  if (size == 0) {
    return;
  }

  constexpr std::uintptr_t kCacheLineMask = kCXLCacheLineSize - 1;
  std::uintptr_t cache_line =
      reinterpret_cast<std::uintptr_t>(addr) & ~kCacheLineMask;
  const std::uintptr_t end = reinterpret_cast<std::uintptr_t>(addr) + size;
  while (cache_line < end) {
    _mm_clwb(reinterpret_cast<void *>(cache_line));
    cache_line += kCXLCacheLineSize;
  }
}

/** Write back a range and wait for all cache-line writebacks to complete. */
inline void cxl_writeback_range(const void *addr, std::size_t size) {
  cxl_writeback_range_no_fence(addr, size);
  _mm_sfence();
}

/** Invalidate an NHCC range and order subsequent reads after the invalidation. */
inline void cxl_invalidate_range_before_read(void *addr, std::size_t size) {
  if (size == 0) {
    return;
  }

  constexpr std::uintptr_t kCacheLineMask = kCXLCacheLineSize - 1;
  std::uintptr_t cache_line =
      reinterpret_cast<std::uintptr_t>(addr) & ~kCacheLineMask;
  const std::uintptr_t end = reinterpret_cast<std::uintptr_t>(addr) + size;
  while (cache_line < end) {
    _mm_clflushopt(reinterpret_cast<void *>(cache_line));
    cache_line += kCXLCacheLineSize;
  }
  _mm_mfence();
}

}  // namespace star

#include "protocol/XTRA/XTRAHelper.h"

namespace star {

uint64_t XTRAMetadataLocalInit(bool is_tuple_valid) {
  auto lmeta = new XTRAMetadataLocal();
  // Initialize with valid bit set if is_tuple_valid is true, version = 0, no locks
  uint64_t initial_meta_word = XTRAMetadataLocal::make_meta_word(0, is_tuple_valid, false);
  lmeta->meta_word.store(initial_meta_word, std::memory_order_relaxed);
  return reinterpret_cast<uint64_t>(lmeta);
}

XTRAHelper *xtra_global_helper = nullptr;

}  // namespace star

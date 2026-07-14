#include "BTreeOLC_CXL.h"

namespace btreeolc_cxl {

uint32_t AllocateRWSpinLatchThreadId() {
  static std::atomic<uint32_t> RWSpinLatchThreadIdAlloc{0};
  return RWSpinLatchThreadIdAlloc.fetch_add(1) + 1;
}

thread_local uint32_t RWSpinLatchThreadId = 0;

void InitRWSpinLatchThreadId(uint32_t host_id, uint32_t worker_num, uint32_t worker_id) {
  RWSpinLatchThreadId = host_id * worker_num + worker_id + 1;
}

}  // namespace btreeolc_cxl
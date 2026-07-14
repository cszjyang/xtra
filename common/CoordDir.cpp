#include "common/CoordDir.h"

namespace star {

// Worker identity encoded in CoordSlot writer ownership.
thread_local uint32_t CoordDirThreadId = 0;

// Host ID for the current thread (used by LamportFastLatch)
thread_local uint32_t CoordDirHostId = 0;

// Global worker number per host
uint32_t GlobalWorkerNumPerHost = 0;

// Shared Coordination Directory instance.
CoordDir *global_coord_dir = nullptr;

// Process-local Shadow Directory shared by this host's worker threads.
ShadowDir *shadow_dir = nullptr;

void InitCoordDirThreadId(uint32_t host_id, uint32_t worker_num, uint32_t worker_id) {
  CoordDirThreadId = host_id * worker_num + worker_id + 1;
  CHECK(CoordDirThreadId <= CoordSlot::kWriterIdMask)
      << "CoordDirThreadId overflow: " << CoordDirThreadId
      << " exceeds writer_id capacity (" << CoordSlot::kWriterIdMask << ")";
  CoordDirHostId = host_id;
  GlobalWorkerNumPerHost = worker_num;
  LOG(INFO) << "Initialized CoordDirThreadId: " << CoordDirThreadId;
}

}  // namespace star

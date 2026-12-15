#include <charconv>
#include <iostream>

#include "core/HostRecovery.h"

// Invoke ONLY after external fail-stop confirmation (waitpid or VM termination).
// This command publishes a confirmed failure. It cannot stop a running host.
int main(int argc, char **argv) {
  using namespace star;
  google::InitGoogleLogging(argv[0]);
  FLAGS_logtostderr = true;
  if (ENABLE_LAMPORT_FAST) {
    std::cerr << "Host recovery requires an HCC build\n";
    return 1;
  }
  uint32_t args[] = {0, 8, 1};
  if (argc < 2 || argc > 4) {
    std::cerr << "Usage: cxl_fence <failed_host_id> [hosts_num] [workers_per_host]\n";
    return 1;
  }
  for (int i = 1; i < argc; ++i) {
    auto end = argv[i] + strlen(argv[i]);
    auto result = std::from_chars(argv[i], end, args[i - 1]);
    if (result.ec != std::errc{} || result.ptr != end) {
      return 1;
    }
  }
  auto [failed, hosts, workers] = args;
  if (failed >= hosts || hosts > HostRecoveryControl::kMaxHosts || workers == 0 ||
      workers > CXL_EBR::max_thread_num) {
    return 1;
  }
  // Reuse an exited worker's identity for attachment. Never initialize a new pool.
  cxl_memory.init_cxlalloc_for_given_thread(workers + 1, 1, hosts, failed);
  auto *control = static_cast<HostRecoveryControl *>(
      CXLMemory::get_root(CXLMemory::cxl_host_recovery_root_index));
  uint64_t expected = HostRecoveryControl::Alive;
  if (!control || control->hosts != hosts || control->workers != workers ||
      control->state[failed].load() != expected) {
    std::cerr << "Expected a matching active XTRA recovery group\n";
    return 1;
  }
  auto &stamp = control->fenced_at_ns[failed];
  uint64_t unset = 0;
  stamp.compare_exchange_strong(unset, recovery_time_ns());
  cxl_writeback_range(&stamp, sizeof(stamp));
  auto &state = control->state[failed];
  if (!state.compare_exchange_strong(expected, HostRecoveryControl::Fenced)) {
    return 1;
  }
  cxl_writeback_range(&state, sizeof(state));
  std::cout << "XTRA_FENCED failed_host=" << failed << " at_ns=" << stamp.load() << '\n';
}

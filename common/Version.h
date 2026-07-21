#pragma once

#include <cstdint>
#include <limits>

namespace star {

inline constexpr uint64_t INVALID_VERSION = std::numeric_limits<uint64_t>::max();

// Stack-only evidence for the leaf version change caused by one insertion.
// A split keeps `after` invalid so the transaction retries conservatively.
struct LeafVersionChange {
  void *leaf{nullptr};
  uint64_t before{INVALID_VERSION};
  uint64_t after{INVALID_VERSION};
};

}  // namespace star

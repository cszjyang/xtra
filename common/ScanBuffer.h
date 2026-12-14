#pragma once

#include <cstddef>
#include <memory>
#include <vector>

namespace star {

// One scratch area per executor. Reset preserves allocated capacity.
// Growing the slot vector does not move earlier values.
class ScanBuffer {
 public:
  char *allocate(std::size_t size) {
    if (used == values.size()) values.push_back({nullptr, 0});
    auto &value = values[used++];
    if (value.capacity < size) {
      value.data.reset(new char[size]);
      value.capacity = size;
    }
    return value.data.get();
  }
  void reset() { used = 0; }

 private:
  struct Value {
    std::unique_ptr<char[]> data;
    std::size_t capacity;
  };
  std::vector<Value> values;
  std::size_t used = 0;
};

}  // namespace star

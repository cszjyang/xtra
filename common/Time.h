//
// Created by Yi Lu on 7/22/18.
//

#pragma once

#include <chrono>
#include <functional>
#include <utility>

namespace star {

class Time {
 public:
  static uint64_t now() {
    auto now = std::chrono::steady_clock::now();
    return std::chrono::duration_cast<std::chrono::nanoseconds>(now - startTime).count();
  }

  static std::chrono::steady_clock::time_point startTime;
};

class ScopedTimer {
 public:
  inline static thread_local bool enabled = false;

  template <typename Callback>
  explicit ScopedTimer(Callback &&cb) {
    if (enabled) {
      call_on_destructor = std::forward<Callback>(cb);
      reset();
    }
  }

  void reset() {
    if (call_on_destructor) {
      startTime = std::chrono::steady_clock::now();
      ended = false;
    }
  }

  void end() {
    if (ended) {
      return;
    }
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - startTime)
                  .count();
    call_on_destructor(us);
    ended = true;
  }

  ~ScopedTimer() { end(); }

 private:
  bool ended = true;
  std::chrono::steady_clock::time_point startTime;
  std::function<void(uint64_t)> call_on_destructor;
};

}  // namespace star

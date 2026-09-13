#pragma once

#include <chrono>

namespace common {

// Derive rates from the measured duration, before any rounding for display.
inline double completion_rate(int completed, std::chrono::nanoseconds elapsed) {
  const double seconds = std::chrono::duration<double>(elapsed).count();
  return seconds > 0 ? static_cast<double>(completed) / seconds : 0.0;
}

}  // namespace common

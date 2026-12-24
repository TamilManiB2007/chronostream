#pragma once

#include <atomic>
#include <csignal>

namespace chronostream {

// Set by SIGINT/SIGTERM. Main loops check it and shut down gracefully.
inline std::atomic<bool> g_stop{false};

inline void install_stop_handlers() {
  auto handler = [](int) { g_stop.store(true); };
  std::signal(SIGINT, handler);
  std::signal(SIGTERM, handler);
}

}  // namespace chronostream

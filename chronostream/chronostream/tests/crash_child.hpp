#pragma once
// Helpers for crash tests that SIGKILL a writer process.
//
// The child is a fresh exec of this test binary (posix_spawn of /proc/self/exe), never a bare
// fork(): forking a process that has background threads (RocksDB keeps a static thread pool
// alive after a DB is closed) copies locks those threads may hold, and the child can deadlock
// forever. Found when the M3 crash test hung under AddressSanitizer.

#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <map>
#include <optional>
#include <string>
#include <thread>
#include <vector>

extern char** environ;

namespace chronostream::testing {

inline constexpr const char* kChildEnv = "CHRONOSTREAM_CRASH_CHILD";

// Starts `<this binary> --gtest_filter=<test>` with extra environment variables.
inline pid_t spawn_child(const std::string& test, const std::map<std::string, std::string>& env) {
  std::vector<std::string> vars;
  for (char** e = environ; *e; ++e) vars.emplace_back(*e);
  vars.push_back(std::string(kChildEnv) + "=1");
  for (const auto& [k, v] : env) vars.push_back(k + "=" + v);
  std::vector<char*> envp;
  for (auto& v : vars) envp.push_back(v.data());
  envp.push_back(nullptr);
  std::string exe = "/proc/self/exe";
  std::string filter = "--gtest_filter=" + test;
  char* argv[] = {exe.data(), filter.data(), nullptr};
  pid_t pid = -1;
  if (::posix_spawn(&pid, exe.c_str(), nullptr, nullptr, argv, envp.data()) != 0) return -1;
  return pid;
}

inline bool in_child() { return std::getenv(kChildEnv) != nullptr; }

inline std::string child_env(const char* name) {
  const char* v = std::getenv(name);
  return v ? v : "";
}

// Waits for the child to exit. Returns its wait status, or nullopt if it is still running
// after `timeout` (it is then killed): a hang must fail the test, not stall the suite.
inline std::optional<int> wait_child(pid_t pid, std::chrono::milliseconds timeout) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  int status = 0;
  while (std::chrono::steady_clock::now() < deadline) {
    if (::waitpid(pid, &status, WNOHANG) == pid) return status;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  ::kill(pid, SIGKILL);
  ::waitpid(pid, &status, 0);
  return std::nullopt;
}

}  // namespace chronostream::testing

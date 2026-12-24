#pragma once

#include <string>

namespace chronostream {

// Human-readable build description, e.g. "chronostream 0.1.0 (Release, librdkafka 2.3.0)".
// Filled in as components are added, so `--version` reports what the binary was built with.
std::string version_string();

}  // namespace chronostream

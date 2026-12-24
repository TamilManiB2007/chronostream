#include "chronostream/version.hpp"

#include <fmt/format.h>

#include "chronostream/build_info.hpp"

namespace chronostream {

std::string version_string() {
  return fmt::format("chronostream {} ({})", build::kVersion, build::kBuildType);
}

}  // namespace chronostream

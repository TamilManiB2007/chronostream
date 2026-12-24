#include <gtest/gtest.h>

#include "chronostream/version.hpp"

TEST(Version, NamesTheProjectAndVersion) {
  const auto v = chronostream::version_string();
  EXPECT_NE(v.find("chronostream 0.1.0"), std::string::npos) << v;
}

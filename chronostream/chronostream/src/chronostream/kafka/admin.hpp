#pragma once

#include <string>

namespace chronostream::kafka {

// Creates a topic if it doesn't exist. Returns true if it exists afterwards.
bool ensure_topic(const std::string& brokers, const std::string& topic, int partitions, int replication,
                  std::string* error = nullptr, int timeout_ms = 15'000);

}  // namespace chronostream::kafka
